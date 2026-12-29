//! Endpoint pause buffer checks.
//!
//! Layer: test harness.
//! - **Owns.** Assertions about retained endpoint payloads, the active pause response policy and the
//!   entity a quiesce belongs to.
//! - **Depends on.** The production quiesce control, the domain's ingestor plans and the runtime's
//!   test fixtures.
//! - **Must not know.** Transport framing or socket delivery.

use std::time::Duration;

use meticulous::OptionExt as _;
use nervix_connector::IngestMetadataRow;
use nervix_models::{
    CreateClientSyslog, CreateClientZeroMq, CreateEndpoint, CreateIngestor, CreateVhost,
    DomainName, EndpointIngestMode, EndpointKind, EndpointPauseResponse, ErrorArms, FlushPolicy,
    HttpEndpointIngestor, IngestQuiesceMode, IngestQuiesceOverflow, IngestorEntity, IngestorInput,
    IngestorName, Model, ParseAsType, ProcessorOutputs, RateLimits, RouteParametrization,
    SyslogIngestMode, SyslogListenerIngestor, Timestamp, TransportIngestorInput, Unit,
    ZeroMqIngestMode, ZeroMqPullIngestor,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    time::Instant,
};

use super::{
    BufferedIngestMetadata, BufferedIngestPayload, EndpointPauseIntake, IngestorQuiesceCause,
    IngestorQuiesceEnd, IngestorQuiesceIntake,
};
use crate::{
    registry::IngestorStartPlan,
    runtime::{
        NodeQuiesceCounters, Runtime,
        endpoint_acknowledgement::{EndpointAdmissionRefusal, EndpointRequestOutcome},
        test_fixtures::{
            EntrypointTestDomain, domain, named, test_ingestor_quiesce_control, with_inherit_all,
        },
    },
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
        None,
    ) else {
        panic!("the pause still holds the response");
    };
    control.release(IngestorQuiesceCause::EntityHold);
    assert!(control.has_endpoint_pause_replies(), "replay is pending");
    drop(wait);
    assert!(!control.has_endpoint_pause_replies());
}

/// A request that is owed its delivery's outcome waits for it, although the `BUFFER` its ingestor
/// declares by the time its body arrived answers what it keeps at once. A request owed nothing more
/// is answered as that `BUFFER` declares.
#[test]
fn a_request_owed_an_outcome_waits_under_a_buffer_that_answers_at_once() {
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
    let work = Arc::new(NodeQuiesceCounters::default());
    let owed = Some(Instant::now() + Duration::from_secs(30));
    control.engage(IngestorQuiesceCause::EntityHold);
    for (deadline, kept_at) in [(owed, 1), (None, 2)] {
        let observed_at = Timestamp::from_unix_nanos(kept_at);
        for intake in [
            control.pause_endpoint(&work, b"sent", metadata, observed_at, deadline, None),
            control.hold_endpoint(b"sent", metadata, observed_at, deadline, None),
        ] {
            match intake {
                EndpointPauseIntake::Waiting(_) => assert!(deadline.is_some()),
                EndpointPauseIntake::Buffered => assert!(deadline.is_none()),
                EndpointPauseIntake::Live(_) | EndpointPauseIntake::Refused { .. } => {
                    panic!("the pause keeps every request its buffer has room for")
                }
            }
        }
    }
}

/// The plan of the ingestor `event_source` that reads `entity`, in a domain that has the client or
/// the endpoint each entity of these tests reads from.
fn planned_source(domain: &DomainName, entity: IngestorEntity) -> Arc<IngestorStartPlan> {
    let ingestor = named::<IngestorName>("event_source");
    let models = vec![
        Model::ClientZeroMq(CreateClientZeroMq {
            labels: Default::default(),
            name: named("sockets"),
            mount: None,
            config: Default::default(),
        }),
        Model::ClientSyslog(CreateClientSyslog {
            labels: Default::default(),
            name: named("datagrams"),
            mount: None,
            config: Default::default(),
        }),
        Model::Vhost(CreateVhost {
            labels: Default::default(),
            name: named("edge"),
            hostnames: vec!["edge.example.com".to_string()],
            tls: None,
        }),
        Model::Endpoint(CreateEndpoint {
            labels: Default::default(),
            name: named("ingress"),
            on_vhost: named("edge"),
            path: "/events".to_string(),
            kind: EndpointKind::Http,
        }),
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: ingestor.clone(),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("events")))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            input: IngestorInput::Transport(TransportIngestorInput {
                source: entity,
                codec: named("payload_codec"),
            }),
            timestamp_source: None,
            error_arms: ErrorArms::NONE,
            filter_where: None,
        }),
    ];
    EntrypointTestDomain {
        relays: &["events"],
        fields: &[("user_id", ParseAsType::I64)],
        branch_fields: &[],
    }
    .plan(domain, models)
    .ingestor(&ingestor, Unit::SINGLE)
    .cloned()
    .assured("the fixture schedules the ingestor")
}

/// What a quiesce kept was taken in as its ingestor's entity takes it, its metadata included, and
/// no other entity can deliver it. One statement can drop an ingestor and create another entity
/// under its name, so the created ingestor starts with a quiesce of its own, whichever two entities
/// they are, and what the dropped one still kept counts as dropped. An ingestor that stays the same
/// entity keeps its quiesce and what it holds.
#[test]
fn an_ingestor_created_as_another_entity_starts_with_a_quiesce_of_its_own() {
    let buffered = || IngestQuiesceMode::Buffer {
        max_size: "1KiB".to_string(),
        overflow: IngestQuiesceOverflow::DropOldest,
    };
    let pulling = || {
        IngestorEntity::from(ZeroMqPullIngestor {
            client: named("sockets"),
            mode: ZeroMqIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: buffered(),
        })
    };
    let listening = || {
        IngestorEntity::from(SyslogListenerIngestor {
            client: named("datagrams"),
            mode: SyslogIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: buffered(),
        })
    };
    let serving = || {
        IngestorEntity::from(HttpEndpointIngestor {
            endpoint: named("ingress"),
            mode: EndpointIngestMode::NoAck,
            quiesce: IngestQuiesceMode::EndpointBuffer {
                max_size: "1KiB".to_string(),
                response: EndpointPauseResponse::Immediate,
            },
        })
    };
    let domain = domain("default");
    for (dropped, created) in [
        (pulling(), listening()),
        (pulling(), serving()),
        (serving(), listening()),
    ] {
        let runtime = Runtime::default();
        let dropped = planned_source(&domain, dropped);
        let created = planned_source(&domain, created);
        let quiesce = runtime.prepare_ingestor_quiescence(&domain, &dropped.ingestor);
        quiesce.engage(IngestorQuiesceCause::EntityHold);
        assert!(matches!(
            quiesce.intake(
                BufferedIngestPayload::new(
                    b"kept",
                    BufferedIngestMetadata::without_headers(),
                    Timestamp::from_unix_nanos(1),
                ),
                false,
            ),
            IngestorQuiesceIntake::Buffered
        ));
        let restarted = runtime.prepare_ingestor_quiescence(&domain, &dropped.ingestor);
        assert!(Arc::ptr_eq(&restarted, &quiesce));
        assert_eq!(restarted.counters().buffered_records, 1);

        let own = runtime.prepare_ingestor_quiescence(&domain, &created.ingestor);
        assert!(
            !Arc::ptr_eq(&own, &quiesce),
            "{:?} goes on with the quiesce of {:?}",
            created.ingestor.declared_input.entity_kind(),
            dropped.ingestor.declared_input.entity_kind(),
        );
        assert_eq!(own.counters().buffered_records, 0);
        assert!(!own.is_quiesced());
        assert_eq!(quiesce.counters().buffered_records, 0);
        assert_eq!(quiesce.counters().dropped_total, 1);
    }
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
/// quiesce is never let in live. While the quiesce holds, its `BUFFER` keeps the request and answers
/// as `RESPOND` declares. Once the quiesce has ended, the request still waits in the buffer for the
/// ingestor's next copy, and so does a connection that opens meanwhile.
#[test]
fn a_stand_in_keeps_requests_for_the_next_copy_once_the_quiesce_ends() {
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
    assert_eq!(control.stand_in_availability(), Ok(()));
    assert!(matches!(
        control.hold_endpoint(b"kept", metadata, Timestamp::from_unix_nanos(1), None, None),
        EndpointPauseIntake::Buffered
    ));

    control.release(IngestorQuiesceCause::DomainPause);
    assert_eq!(control.stand_in_availability(), Ok(()));
    let EndpointPauseIntake::Waiting(_waiting) =
        control.hold_endpoint(b"held", metadata, Timestamp::from_unix_nanos(2), None, None)
    else {
        panic!("a request the stand-in takes after the quiesce waits for the next copy");
    };
    assert_eq!(control.counters().buffered_records, 2);
    for (kept, reply) in [(b"kept", false), (b"held", true)] {
        let replayed = control
            .take_buffered()
            .assured("the next copy replays what the ingestor kept, oldest first");
        assert_eq!(replayed.payload().payload(), kept);
        assert_eq!(replayed.reply().is_some(), reply);
        replayed.finish();
    }
    assert_eq!(control.counters().rejected_total, 0);
}

/// A quiesce that ended for good refuses the request that waited in it and the one a stand-in brings
/// it later, and both refusals say whether the ingestor only stopped or gave its input up: the
/// sender is owed an answer about the first, and the endpoint's other ingestors speak for the
/// second.
#[nervix_primitives::test]
async fn a_terminated_quiesce_refuses_what_waited_and_what_arrives_later() {
    for (end, refusal) in [
        (
            IngestorQuiesceEnd::Stopped,
            EndpointAdmissionRefusal::IntakeEnded,
        ),
        (
            IngestorQuiesceEnd::InputRetired,
            EndpointAdmissionRefusal::InputRetired,
        ),
    ] {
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
        let metadata = IngestMetadataRow::headers(
            &nervix_connector::NoIngestHeaders,
            &nervix_connector::NoIngestMetadata(4),
        );
        control.engage(IngestorQuiesceCause::DomainPause);
        let work = Arc::new(NodeQuiesceCounters::default());
        let EndpointPauseIntake::Waiting(waiting) = control.pause_endpoint(
            &work,
            b"held",
            metadata,
            Timestamp::from_unix_nanos(1),
            None,
            None,
        ) else {
            panic!("a request the pause buffer has room for waits in it");
        };
        assert_eq!(control.terminate(end), 1);
        assert_eq!(
            waiting.finish(&CancellationToken::new()).await,
            EndpointRequestOutcome::NotAdmitted(refusal)
        );
        assert!(matches!(
            control.hold_endpoint(b"late", metadata, Timestamp::from_unix_nanos(2), None, None),
            EndpointPauseIntake::Refused {
                cause,
                retry_after: None,
            } if cause == refusal
        ));
        assert_eq!(control.counters().buffered_records, 0);
        assert_eq!(control.counters().dropped_total, 1);
    }
}

/// A stand-in of an ingestor that declares `REJECT RETRY AFTER` refuses a request, or a connection
/// that opens, with the declared delay, while the quiesce holds and once it has ended alike, so its
/// sender retries and reaches the ingestor's next copy. A running copy refuses only while the
/// quiesce holds.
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
    assert_eq!(control.endpoint_availability(), Err(declared));
    assert_eq!(control.stand_in_availability(), Err(declared));
    assert!(matches!(
        control.hold_endpoint(b"held", metadata, Timestamp::from_unix_nanos(1), None, None),
        EndpointPauseIntake::Refused {
            cause: EndpointAdmissionRefusal::Suspended,
            retry_after,
        } if retry_after == declared
    ));

    control.release(IngestorQuiesceCause::DomainPause);
    assert_eq!(control.endpoint_availability(), Ok(()));
    assert_eq!(control.stand_in_availability(), Err(declared));
    assert!(matches!(
        control.hold_endpoint(b"late", metadata, Timestamp::from_unix_nanos(2), None, None),
        EndpointPauseIntake::Refused {
            cause: EndpointAdmissionRefusal::Suspended,
            retry_after,
        } if retry_after == declared
    ));
    assert_eq!(control.counters().rejected_total, 2);
    assert_eq!(control.counters().buffered_records, 0);
}
