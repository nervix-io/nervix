//! Endpoint pause buffer checks.
//!
//! Layer: test harness.
//! - **Owns.** Assertions about retained endpoint payloads and the active pause response policy.
//! - **Depends on.** The production quiesce control and the runtime's test fixtures.
//! - **Must not know.** Transport framing or socket delivery.

use meticulous::OptionExt as _;
use nervix_connector::IngestMetadataRow;
use nervix_models::{EndpointPauseResponse, IngestQuiesceMode, Timestamp};
use nervix_primitives::sync::Arc;

use super::{
    BufferedIngestMetadata, BufferedIngestPayload, EndpointPauseIntake, IngestorQuiesceCause,
    IngestorQuiesceIntake,
};
use crate::runtime::{
    NodeQuiesceCounters, Runtime,
    endpoint_acknowledgement::EndpointAdmissionRefusal,
    test_fixtures::{domain, named, test_ingestor_quiesce_control},
};

#[test]
fn endpoint_quiesce_buffer_rejects_overflow_without_discarding_acknowledged_payloads() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let ingestor = named("paused_ingestor");
    let control = test_ingestor_quiesce_control(
        &runtime,
        &domain,
        &ingestor,
        IngestQuiesceMode::EndpointBuffer {
            max_size: "5B".to_string(),
            response: nervix_models::EndpointPauseResponse::Immediate,
        },
    );
    control.engage(IngestorQuiesceCause::EntityHold);

    assert!(matches!(
        control.intake(
            BufferedIngestPayload::new(
                b"kept",
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(1),
            ),
            true,
        ),
        IngestorQuiesceIntake::Buffered
    ));
    assert!(matches!(
        control.intake(
            BufferedIngestPayload::new(
                b"no",
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(2),
            ),
            true,
        ),
        IngestorQuiesceIntake::Rejected
    ));
    assert_eq!(control.counters().buffered_records, 1);
    assert_eq!(control.counters().rejected_total, 1);
    assert_eq!(control.counters().dropped_total, 0);

    control.release(IngestorQuiesceCause::EntityHold);
    assert_eq!(
        control
            .take_buffered()
            .expect("the acknowledged payload must remain buffered")
            .finish()
            .payload(),
        b"kept"
    );
}

#[test]
fn a_replacement_can_still_hold_replies_under_the_pauses_original_policy() {
    let runtime = Runtime::default();
    let control = test_ingestor_quiesce_control(
        &runtime,
        &domain("default"),
        &named("paused_ingestor"),
        IngestQuiesceMode::EndpointBuffer {
            max_size: "1KiB".to_string(),
            response: EndpointPauseResponse::AfterResume,
        },
    );
    control.engage(IngestorQuiesceCause::EntityHold);
    control.update_declared_mode(
        &IngestQuiesceMode::Reject {
            retry_after: "1s".to_string(),
        },
        true,
    );

    assert!(control.has_endpoint_pause_replies());
    let metadata = IngestMetadataRow::headers(
        &nervix_connector::NoIngestHeaders,
        &nervix_connector::NoIngestMetadata(4),
    );
    let work = Arc::new(NodeQuiesceCounters::default());
    let EndpointPauseIntake::Waiting(wait) = control.pause_endpoint(
        &work,
        b"held",
        metadata,
        Timestamp::from_unix_nanos(1),
        None,
    ) else {
        panic!("the pause still holds the response");
    };
    control.release(IngestorQuiesceCause::EntityHold);
    assert!(control.has_endpoint_pause_replies(), "replay is pending");
    drop(wait);
    assert!(!control.has_endpoint_pause_replies());
}

/// A request let in live counts among its ingestor's work until its holder lets it go, whatever
/// engages meanwhile. One the quiesce keeps or refuses is no work in motion: it never touches the
/// count, so it wakes no drain that observes it.
#[test]
fn only_a_request_let_in_live_counts_among_its_ingestors_work() {
    let runtime = Runtime::default();
    let control = test_ingestor_quiesce_control(
        &runtime,
        &domain("default"),
        &named("paused_ingestor"),
        IngestQuiesceMode::EndpointBuffer {
            max_size: "5B".to_string(),
            response: EndpointPauseResponse::Immediate,
        },
    );
    let work = Arc::new(NodeQuiesceCounters::default());
    let request = |body: &[u8]| {
        control.pause_endpoint(
            &work,
            body,
            IngestMetadataRow::headers(
                &nervix_connector::NoIngestHeaders,
                &nervix_connector::NoIngestMetadata(4),
            ),
            Timestamp::from_unix_nanos(1),
            None,
        )
    };

    let EndpointPauseIntake::Live(admitted) = request(b"live") else {
        panic!("an open quiesce lets a request in");
    };
    assert_eq!(work.admitted_work(), 1, "the request is in hand");
    control.engage(IngestorQuiesceCause::EntityHold);
    assert_eq!(
        work.admitted_work(),
        1,
        "a hold that follows the request finds it still in hand"
    );
    drop(admitted);
    assert_eq!(work.admitted_work(), 0, "the request left the ingestor");

    let drain = work.admitted_count().observe();
    let mut woken = std::pin::pin!(drain.signal().notified());
    assert!(matches!(request(b"kept"), EndpointPauseIntake::Buffered));
    assert!(matches!(
        request(b"full"),
        EndpointPauseIntake::Refused {
            cause: EndpointAdmissionRefusal::PauseBufferFull,
            ..
        }
    ));
    assert_eq!(work.admitted_work(), 0, "neither request moves work");
    assert!(
        !woken.as_mut().enable(),
        "a request the quiesce keeps out woke the drain that waits for the ones let in"
    );
}

/// A request that reaches an ingestor through the stand-in of a copy that stopped inside the
/// quiesce is never let in live. While the quiesce holds, its `BUFFER` keeps the request; once the
/// quiesce has ended, an HTTP request still waits in the buffer for the ingestor's next copy, while a
/// WebSocket frame is refused so that its connection reaches that copy anew.
#[test]
fn a_stand_in_keeps_http_requests_for_the_next_copy_and_refuses_frames_once_the_quiesce_ends() {
    let runtime = Runtime::default();
    let control = test_ingestor_quiesce_control(
        &runtime,
        &domain("default"),
        &named("paused_ingestor"),
        IngestQuiesceMode::EndpointBuffer {
            max_size: "1KiB".to_string(),
            response: EndpointPauseResponse::Immediate,
        },
    );
    let metadata = IngestMetadataRow::headers(
        &nervix_connector::NoIngestHeaders,
        &nervix_connector::NoIngestMetadata(4),
    );
    control.engage(IngestorQuiesceCause::DomainPause);
    assert!(matches!(
        control.hold_endpoint(
            b"kept",
            metadata,
            Timestamp::from_unix_nanos(1),
            None,
            false
        ),
        EndpointPauseIntake::Buffered
    ));

    control.release(IngestorQuiesceCause::DomainPause);
    let replayed = control
        .take_buffered()
        .assured("the next copy replays what the quiesce kept");
    assert_eq!(replayed.finish().payload(), b"kept");
    let EndpointPauseIntake::Waiting(_waiting) =
        control.hold_endpoint(b"held", metadata, Timestamp::from_unix_nanos(2), None, true)
    else {
        panic!("an HTTP request the stand-in takes after the quiesce waits for the next copy");
    };
    assert_eq!(control.counters().buffered_records, 1);
    assert!(matches!(
        control.hold_endpoint(
            b"frame",
            metadata,
            Timestamp::from_unix_nanos(3),
            None,
            false
        ),
        EndpointPauseIntake::Refused {
            cause: EndpointAdmissionRefusal::IntakeEnded,
            retry_after: None,
        }
    ));
}

/// A stand-in whose ingestor's quiesce was removed refuses what it would have kept.
#[test]
fn a_stand_in_of_a_terminated_quiesce_refuses_requests() {
    let runtime = Runtime::default();
    let control = test_ingestor_quiesce_control(
        &runtime,
        &domain("default"),
        &named("paused_ingestor"),
        IngestQuiesceMode::EndpointBuffer {
            max_size: "1KiB".to_string(),
            response: EndpointPauseResponse::Immediate,
        },
    );
    let metadata = IngestMetadataRow::headers(
        &nervix_connector::NoIngestHeaders,
        &nervix_connector::NoIngestMetadata(4),
    );
    control.engage(IngestorQuiesceCause::DomainPause);
    control.terminate();
    assert!(matches!(
        control.hold_endpoint(b"late", metadata, Timestamp::from_unix_nanos(1), None, true),
        EndpointPauseIntake::Refused {
            cause: EndpointAdmissionRefusal::IntakeEnded,
            retry_after: None,
        }
    ));
}

/// A stand-in of an ingestor that declares `REJECT RETRY AFTER` refuses a request with the
/// declared delay, while the quiesce holds and once it has ended alike, so its sender retries and
/// reaches the ingestor's next copy.
#[test]
fn a_stand_in_of_a_rejecting_ingestor_refuses_with_the_declared_delay() {
    let runtime = Runtime::default();
    let control = test_ingestor_quiesce_control(
        &runtime,
        &domain("default"),
        &named("paused_ingestor"),
        IngestQuiesceMode::Reject {
            retry_after: "3s".to_string(),
        },
    );
    let metadata = IngestMetadataRow::headers(
        &nervix_connector::NoIngestHeaders,
        &nervix_connector::NoIngestMetadata(4),
    );
    let declared = Some(std::time::Duration::from_secs(3));
    control.engage(IngestorQuiesceCause::DomainPause);
    assert!(matches!(
        control.hold_endpoint(b"held", metadata, Timestamp::from_unix_nanos(1), None, true),
        EndpointPauseIntake::Refused {
            cause: EndpointAdmissionRefusal::Suspended,
            retry_after,
        } if retry_after == declared
    ));

    control.release(IngestorQuiesceCause::DomainPause);
    assert!(matches!(
        control.hold_endpoint(b"late", metadata, Timestamp::from_unix_nanos(2), None, true),
        EndpointPauseIntake::Refused {
            cause: EndpointAdmissionRefusal::Suspended,
            retry_after,
        } if retry_after == declared
    ));
    assert_eq!(control.counters().rejected_total, 2);
    assert_eq!(control.counters().buffered_records, 0);
}
