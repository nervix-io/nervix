//! Producer tests over a loopback exchange: the test plays the server, answering each open and
//! batch the client sends and ending the exchange under it.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that an open is answered with an attached producer or a typed refusal,
//!   that only a temporary refusal is sent again, that a cancelled wait keeps its submission and
//!   credit until the outcome is taken, and that a lost exchange leaves sent batches unknown and
//!   ends the producer.
//! - **Depends on.** The client's producer operations and the loopback exchange of the parent
//!   tests.
//! - **Must not know.** A server; nothing here reaches a network.

use std::{
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use bytes::Bytes;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    ClientRequest, OpenIngestorDisposition, OpenIngestorOutcome, ProducerAdmissionChanged,
    ProducerCreditDisposition, ProducerCreditId, ProducerCreditOutcome, ProducerId, ProducerOpened,
    ReplyBody, RequestId, SubmissionOutcome, SubmitBatchRequest,
};
use nervix_models::{
    AckWindow, ClientAttachmentId, ClientEndpointContract, ClientProducerAdmission,
    ClientProducerDescription, ClientProducerGrant, ClientProducerLimits, ClientProducerPolicy,
    ClientProducerRefusal, ClientSubmissionOutcome, ClientSubmissionRefusal, IngestorName,
};
use nervix_primitives::sync::StdArc;

use super::{DEADLINE, Loopback, domain, field};
use crate::{
    ClientError, Producer, ProducerBatch, ProducerConnection, ProducerEnd, ProducerOutcome,
    ProducerReopenReason, SubmissionUncertainty,
};

fn ingestor() -> IngestorName {
    IngestorName::parse("orders_in").assured("a literal ingestor name")
}

fn limits(batches: u32) -> ClientProducerLimits {
    ClientProducerLimits {
        batches: NonZeroU32::new(batches).assured("a literal non-zero count"),
        bytes: NonZeroU64::new(4_096).assured("a literal non-zero size"),
    }
}

fn description(batches: u32) -> ClientProducerDescription {
    ClientProducerDescription {
        attachment: ClientAttachmentId::from_u128(7),
        fields: vec![field("id", nervix_models::ParseAsType::String)],
        generation: 1,
        contract: ClientEndpointContract::from_digest([3; 32]),
        policy: ClientProducerPolicy {
            window: AckWindow::Sequential,
            ack_timeout: Duration::from_secs(30),
            retry_backoff: Duration::from_millis(1),
            retry_max_backoff: Duration::from_millis(2),
        },
        grant: ClientProducerGrant {
            batches: NonZeroU32::new(batches).assured("a literal non-zero count"),
            bytes: NonZeroU64::new(4_096).assured("a literal non-zero size"),
            max_batch_bytes: NonZeroU64::new(4_096).assured("a literal non-zero size"),
            max_batch_rows: NonZeroU32::new(16).assured("a literal non-zero count"),
        },
        admission: ClientProducerAdmission::Open,
    }
}

fn batch(body: &'static [u8]) -> ProducerBatch {
    ProducerBatch::from_arrow_ipc(Bytes::from_static(body))
}

fn outcome(outcome: ClientSubmissionOutcome) -> ReplyBody {
    ReplyBody::Submission(SubmissionOutcome {
        outcome,
        message: String::new(),
    })
}

/// Opens a producer granted `batches` batches, answering its open the way the exchange's reader
/// does: the producer is followed before its waiter completes.
async fn open(loopback: &mut Loopback, batches: u32) -> Producer {
    let client = loopback.client.clone();
    let opening = nervix_primitives::task::spawn(async move {
        client
            .open_ingestor(
                domain("tenant"),
                ingestor(),
                vec![field("id", nervix_models::ParseAsType::String)],
                limits(batches),
            )
            .await
    });
    let request = loopback.next_request().await;
    let ClientRequest::OpenIngestor(open) = request.request else {
        panic!("an open is sent as an OpenIngestor request");
    };
    assert_eq!(open.domain, domain("tenant"));
    assert_eq!(open.limits, limits(batches));
    let generation = loopback
        .client
        .inner
        .exchange
        .lock()
        .await
        .generation
        .clone();
    loopback.client.inner.events.emitters.producers.opened(
        &generation,
        ProducerId::opened_by(request.request_id),
        ClientProducerAdmission::Open,
    );
    let opened = OpenIngestorOutcome {
        disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
            domain: domain("tenant"),
            ingestor: ingestor(),
            description: description(batches),
        })),
        message: "producer attached".to_string(),
    };
    loopback
        .answer(request.request_id, ReplyBody::OpenIngestor(opened))
        .await;
    nervix_primitives::time::timeout(DEADLINE, opening)
        .await
        .assured("the open is answered within the deadline")
        .assured("the open task completes")
        .assured("an answered open attaches the producer")
}

/// The next batch the producer sends, with the identity of its request. The producer first asks
/// for credit for the batch's exact bytes, which the server grants, and then sends the batch naming
/// that credit.
async fn next_batch(loopback: &mut Loopback) -> (RequestId, SubmitBatchRequest) {
    let asked = loopback.next_request().await;
    let ClientRequest::ProducerCredit(credit) = asked.request else {
        panic!("a producer asks for credit before it sends a batch");
    };
    let granted = ProducerCreditOutcome {
        disposition: ProducerCreditDisposition::Granted,
        message: String::new(),
    };
    loopback
        .answer(asked.request_id, ReplyBody::ProducerCredit(granted))
        .await;
    let request = loopback.next_request().await;
    let ClientRequest::SubmitBatch(submit) = request.request else {
        panic!("a batch is sent as a SubmitBatch request");
    };
    assert_eq!(
        submit.credit,
        ProducerCreditId::requested_by(asked.request_id)
    );
    assert_eq!(
        u64::try_from(submit.batch.len()).assured("a test batch length fits u64"),
        credit.bytes.get(),
        "the credit asks for exactly the batch's bytes"
    );
    (request.request_id, submit)
}

#[nervix_primitives::test]
async fn a_refused_open_leaves_nothing_attached() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let client = loopback.client.clone();
    let opening = nervix_primitives::task::spawn(async move {
        client
            .open_ingestor(
                domain("tenant"),
                ingestor(),
                vec![field("id", nervix_models::ParseAsType::String)],
                limits(1),
            )
            .await
    });
    let request = loopback.next_request().await;
    let refused = OpenIngestorOutcome {
        disposition: OpenIngestorDisposition::Refused {
            refusal: ClientProducerRefusal::SchemaMismatch,
            recovery: nervix_client_wire::RefusalRecovery::Retry,
        },
        message: "the expected fields differ".to_string(),
    };
    loopback
        .answer(request.request_id, ReplyBody::OpenIngestor(refused))
        .await;
    let error = opening
        .await
        .assured("the open task completes")
        .err()
        .assured("a refused open attaches nothing");
    assert!(matches!(
        error.current_context(),
        ClientError::ProducerRefused {
            refusal: ClientProducerRefusal::SchemaMismatch,
            ..
        }
    ));
}

#[nervix_primitives::test]
async fn an_inconsistent_open_reply_releases_its_server_attachment() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let client = loopback.client.clone();
    let opening = nervix_primitives::task::spawn(async move {
        client
            .open_ingestor(
                domain("tenant"),
                ingestor(),
                description(1).fields,
                limits(1),
            )
            .await
    });
    let request = loopback.next_request().await;
    let generation = loopback
        .client
        .inner
        .exchange
        .lock()
        .await
        .generation
        .clone();
    loopback.client.inner.events.emitters.producers.opened(
        &generation,
        ProducerId::opened_by(request.request_id),
        ClientProducerAdmission::Open,
    );
    loopback
        .answer(
            request.request_id,
            ReplyBody::OpenIngestor(OpenIngestorOutcome {
                disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
                    domain: domain("another"),
                    ingestor: ingestor(),
                    description: description(1),
                })),
                message: "attached".to_string(),
            }),
        )
        .await;
    let close = loopback.next_request().await;
    assert!(matches!(close.request, ClientRequest::CloseIngestor(_)));
    loopback
        .answer(
            close.request_id,
            ReplyBody::CloseIngestor(nervix_client_wire::CloseIngestorOutcome {
                disposition: nervix_client_wire::CloseIngestorDisposition::Closed,
                message: String::new(),
            }),
        )
        .await;
    let report = opening
        .await
        .assured("open task completes")
        .err()
        .assured("the inconsistent reply is refused");
    assert!(matches!(
        report.current_context(),
        ClientError::UnexpectedReply { .. }
    ));
}

#[nervix_primitives::test]
async fn only_a_temporary_refusal_is_sent_again_and_the_same_bytes_are_sent() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = StdArc::new(open(&mut loopback, 2).await);

    let sending = nervix_primitives::task::spawn({
        let producer = producer.clone();
        async move { producer.send(batch(b"first")).await }
    });
    let (first_attempt, submitted) = next_batch(&mut loopback).await;
    assert_eq!(submitted.producer, producer.id());
    assert_eq!(submitted.batch, Bytes::from_static(b"first"));
    loopback
        .answer(
            first_attempt,
            outcome(ClientSubmissionOutcome::NotAdmitted(
                ClientSubmissionRefusal::Suspended,
            )),
        )
        .await;
    let (second_attempt, resent) = next_batch(&mut loopback).await;
    assert_ne!(
        second_attempt, first_attempt,
        "a resent batch is a new request"
    );
    assert_eq!(resent.batch, Bytes::from_static(b"first"));
    loopback
        .answer(second_attempt, outcome(ClientSubmissionOutcome::Completed))
        .await;
    let completed = sending
        .await
        .assured("the send task completes")
        .assured("an open producer sends the batch");
    assert_eq!(completed, ProducerOutcome::Completed);

    let failing = nervix_primitives::task::spawn({
        let producer = producer.clone();
        async move { producer.send(batch(b"second")).await }
    });
    let (attempt, _) = next_batch(&mut loopback).await;
    loopback
        .answer(
            attempt,
            outcome(ClientSubmissionOutcome::OutcomeUnknown(
                nervix_models::ClientOutcomeUncertainty::Interrupted,
            )),
        )
        .await;
    let unknown = failing
        .await
        .assured("the send task completes")
        .assured("an open producer sends the batch");
    assert!(
        matches!(
            unknown,
            ProducerOutcome::OutcomeUnknown {
                cause: SubmissionUncertainty::Interrupted,
                ..
            }
        ),
        "an unknown outcome is reported, never replayed: {unknown:?}"
    );
}

#[nervix_primitives::test]
async fn a_cancelled_wait_keeps_its_submission_and_credit_until_the_outcome_is_taken() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = StdArc::new(open(&mut loopback, 1).await);

    let id = producer
        .submit(batch(b"held"))
        .await
        .assured("an open producer with credit takes the batch");
    let waiting = nervix_primitives::task::spawn({
        let producer = producer.clone();
        async move { producer.rejoin(id).await }
    });
    waiting.abort();
    let (attempt, _) = next_batch(&mut loopback).await;
    loopback
        .answer(attempt, outcome(ClientSubmissionOutcome::Completed))
        .await;

    // The outcome waits for the application, and so does the credit it holds.
    let blocked = nervix_primitives::task::spawn({
        let producer = producer.clone();
        async move { producer.submit(batch(b"next")).await }
    });
    let pending = nervix_primitives::time::timeout(DEADLINE, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let pending = producer.pending_submissions();
            if pending
                .iter()
                .any(|submission| submission.outcome.is_some())
            {
                return pending;
            }
            nervix_primitives::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the outcome arrives within the deadline");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, id);
    assert_eq!(pending[0].outcome, Some(ProducerOutcome::Completed));
    assert!(
        !blocked.is_finished(),
        "a batch waits for credit while an unread outcome holds it"
    );

    let rejoined = producer
        .rejoin(id)
        .await
        .assured("a held submission is rejoined");
    assert_eq!(rejoined, ProducerOutcome::Completed);
    assert!(producer.pending_submissions().is_empty());
    let next = nervix_primitives::time::timeout(DEADLINE, blocked)
        .await
        .assured("taking the outcome returns the credit the next batch waits for")
        .assured("the submit task completes")
        .assured("an open producer takes the batch");
    assert_ne!(next, id);
}

#[nervix_primitives::test]
async fn a_lost_exchange_leaves_sent_batches_unknown_and_restores_the_producer() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = StdArc::new(open(&mut loopback, 2).await);

    let sending = nervix_primitives::task::spawn({
        let producer = producer.clone();
        async move { producer.send(batch(b"in flight")).await }
    });
    let _attempt = next_batch(&mut loopback).await;
    loopback.replace_exchange().await;

    let lost = sending
        .await
        .assured("the send task completes")
        .assured("a sent batch has an outcome");
    assert!(
        matches!(
            lost,
            ProducerOutcome::OutcomeUnknown {
                cause: SubmissionUncertainty::SessionLost,
                ..
            }
        ),
        "a batch sent on a lost exchange is of unknown outcome: {lost:?}"
    );
    assert_eq!(producer.connection(), ProducerConnection::Restoring);
    let restore = loopback.next_request().await;
    let ClientRequest::OpenIngestor(open) = restore.request else {
        panic!("the desired producer is opened on the replacement exchange");
    };
    assert_eq!(open.domain, domain("tenant"));
    assert_eq!(open.ingestor, ingestor());
    assert_eq!(open.limits, limits(2));
    let generation = loopback
        .client
        .inner
        .exchange
        .lock()
        .await
        .generation
        .clone();
    loopback.client.inner.events.emitters.producers.opened(
        &generation,
        ProducerId::opened_by(restore.request_id),
        ClientProducerAdmission::Open,
    );
    let mut restored_description = description(2);
    restored_description.attachment = ClientAttachmentId::from_u128(8);
    loopback
        .answer(
            restore.request_id,
            ReplyBody::OpenIngestor(OpenIngestorOutcome {
                disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
                    domain: domain("tenant"),
                    ingestor: ingestor(),
                    description: restored_description,
                })),
                message: "producer attached".to_string(),
            }),
        )
        .await;
    let sending = nervix_primitives::task::spawn({
        let producer = producer.clone();
        async move { producer.send(batch(b"after")).await }
    });
    let (request, submitted) = next_batch(&mut loopback).await;
    assert_eq!(submitted.batch, Bytes::from_static(b"after"));
    loopback
        .answer(request, outcome(ClientSubmissionOutcome::Completed))
        .await;
    assert_eq!(
        sending
            .await
            .assured("send completes")
            .assured("restored send succeeds"),
        ProducerOutcome::Completed
    );
    assert_eq!(producer.connection(), ProducerConnection::Active);
}

#[nervix_primitives::test]
async fn a_batch_waiting_for_admission_when_the_session_ends_is_definitely_unsent() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = open(&mut loopback, 2).await;
    let generation = loopback
        .client
        .inner
        .exchange
        .lock()
        .await
        .generation
        .clone();
    loopback.client.inner.events.emitters.producers.admission(
        &generation,
        ProducerAdmissionChanged {
            producer: producer.id(),
            admission: ClientProducerAdmission::Suspended,
        },
    );
    let id = producer
        .submit(batch(b"waiting"))
        .await
        .assured("a waiting submission still obtains client credit");
    loopback.replace_exchange().await;
    let result = producer
        .rejoin(id)
        .await
        .assured("the unsent batch has a terminal outcome");
    assert!(matches!(
        result,
        ProducerOutcome::NotAdmitted {
            refusal: ClientSubmissionRefusal::ProducerEnded,
            ..
        }
    ));
    let restore = loopback.next_request().await;
    assert!(matches!(restore.request, ClientRequest::OpenIngestor(_)));
    assert!(
        loopback.requests.try_recv().is_err(),
        "the waiting batch was not replayed"
    );
}

#[nervix_primitives::test]
async fn a_new_domain_generation_requires_a_new_producer_open() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = open(&mut loopback, 2).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    let generation = loopback
        .client
        .inner
        .exchange
        .lock()
        .await
        .generation
        .clone();
    loopback.client.inner.events.emitters.producers.opened(
        &generation,
        ProducerId::opened_by(restore.request_id),
        ClientProducerAdmission::Open,
    );
    let mut changed = description(2);
    changed.generation += 1;
    loopback
        .answer(
            restore.request_id,
            ReplyBody::OpenIngestor(OpenIngestorOutcome {
                disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
                    domain: domain("tenant"),
                    ingestor: ingestor(),
                    description: changed,
                })),
                message: "attached".to_string(),
            }),
        )
        .await;
    let close = loopback.next_request().await;
    let ClientRequest::CloseIngestor(close_request) = close.request else {
        panic!("a producer with another generation is closed");
    };
    assert_eq!(close_request.producer.open_request(), restore.request_id);
    loopback
        .answer(
            close.request_id,
            ReplyBody::CloseIngestor(nervix_client_wire::CloseIngestorOutcome {
                disposition: nervix_client_wire::CloseIngestorDisposition::Closed,
                message: String::new(),
            }),
        )
        .await;
    let report = producer
        .send(batch(b"new generation"))
        .await
        .err()
        .assured("a changed generation blocks the old handle");
    assert!(matches!(
        report.current_context(),
        crate::ProducerError::Ended(ProducerEnd::ReopenRequired(
            ProducerReopenReason::GenerationChanged
        ))
    ));
    assert_eq!(producer.connection(), ProducerConnection::ReopenRequired);
}

#[nervix_primitives::test]
async fn a_removed_or_changed_ingestor_refuses_restoration_terminally() {
    for (refusal, expected) in [
        (
            ClientProducerRefusal::IngestorNotFound,
            ProducerReopenReason::EndpointRemoved,
        ),
        (
            ClientProducerRefusal::SchemaMismatch,
            ProducerReopenReason::SchemaChanged,
        ),
        (
            ClientProducerRefusal::DomainStopped,
            ProducerReopenReason::DomainStopped,
        ),
    ] {
        let mut loopback = Loopback::new(Some(domain("tenant")));
        let producer = open(&mut loopback, 2).await;
        loopback.replace_exchange().await;
        let restore = loopback.next_request().await;
        loopback
            .answer(
                restore.request_id,
                ReplyBody::OpenIngestor(OpenIngestorOutcome {
                    disposition: OpenIngestorDisposition::Refused {
                        refusal,
                        recovery: nervix_client_wire::RefusalRecovery::Retry,
                    },
                    message: "endpoint no longer matches".to_string(),
                }),
            )
            .await;
        let report = nervix_primitives::time::timeout(DEADLINE, producer.send(batch(b"blocked")))
            .await
            .assured("terminal restoration is reported promptly")
            .err()
            .assured("the old producer cannot send");
        assert!(
            matches!(report.current_context(), crate::ProducerError::Ended(ProducerEnd::ReopenRequired(reason)) if *reason == expected)
        );
    }
}

#[nervix_primitives::test]
async fn an_unexpected_producer_restoration_reply_requires_a_new_open() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = open(&mut loopback, 2).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    loopback
        .answer(restore.request_id, super::domain_list_reply())
        .await;
    let report = nervix_primitives::time::timeout(DEADLINE, producer.send(batch(b"blocked")))
        .await
        .assured("invalid restoration is reported promptly")
        .err()
        .assured("the old producer cannot send");
    assert!(matches!(
        report.current_context(),
        crate::ProducerError::Ended(ProducerEnd::ReopenRequired(
            ProducerReopenReason::ProtocolViolated
        ))
    ));
    assert!(
        loopback.requests.try_recv().is_err(),
        "invalid open is not retried"
    );
}

#[nervix_primitives::test]
async fn closing_a_producer_during_restoration_releases_its_late_open() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = open(&mut loopback, 2).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    producer
        .close()
        .await
        .assured("closing an interrupted producer succeeds");
    let generation = loopback
        .client
        .inner
        .exchange
        .lock()
        .await
        .generation
        .clone();
    loopback.client.inner.events.emitters.producers.opened(
        &generation,
        ProducerId::opened_by(restore.request_id),
        ClientProducerAdmission::Open,
    );
    loopback
        .answer(
            restore.request_id,
            ReplyBody::OpenIngestor(OpenIngestorOutcome {
                disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
                    domain: domain("tenant"),
                    ingestor: ingestor(),
                    description: description(2),
                })),
                message: "attached".to_string(),
            }),
        )
        .await;
    let close = loopback.next_request().await;
    assert!(matches!(close.request, ClientRequest::CloseIngestor(_)));
    loopback
        .answer(
            close.request_id,
            ReplyBody::CloseIngestor(nervix_client_wire::CloseIngestorOutcome {
                disposition: nervix_client_wire::CloseIngestorDisposition::Closed,
                message: String::new(),
            }),
        )
        .await;
}

/// Answers a producer restoration with a refusal of `refusal` the server promises to announce.
async fn refuse_announced(loopback: &Loopback, request: RequestId, refusal: ClientProducerRefusal) {
    loopback
        .answer(
            request,
            ReplyBody::OpenIngestor(OpenIngestorOutcome {
                disposition: OpenIngestorDisposition::Refused {
                    refusal,
                    recovery: nervix_client_wire::RefusalRecovery::Announced,
                },
                message: "the ingestor is not executing yet".to_string(),
            }),
        )
        .await;
}

/// Waits until no refused open of the loopback's exchange waits for an announcement.
async fn no_waiter_left(loopback: &Loopback) {
    loopback
        .eventually(
            "the restoration withdraws its waiter within the deadline",
            |loopback| loopback.refused_opens_waiting() == 0,
        )
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn an_announced_producer_refusal_is_opened_again_when_the_server_announces_it() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = open(&mut loopback, 2).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    assert!(matches!(restore.request, ClientRequest::OpenIngestor(_)));
    refuse_announced(
        &loopback,
        restore.request_id,
        ClientProducerRefusal::EndpointUnavailable,
    )
    .await;
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "an announced refusal is not sent again before its announcement"
    );
    assert_eq!(producer.connection(), ProducerConnection::Restoring);

    loopback.announce(
        nervix_client_wire::RefusedOpenKind::Producer,
        restore.request_id,
    );
    let again = loopback.next_request().await;
    assert!(
        matches!(again.request, ClientRequest::OpenIngestor(_)),
        "the announcement sends the open again"
    );
    assert_ne!(again.request_id, restore.request_id);
    assert_eq!(
        loopback.refused_opens_waiting(),
        1,
        "the open sent again waits for an announcement of its own"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn an_announcement_of_another_kind_leaves_a_refused_producer_waiting() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let _producer = open(&mut loopback, 2).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    refuse_announced(
        &loopback,
        restore.request_id,
        ClientProducerRefusal::TooManyProducers,
    )
    .await;
    loopback.announce(
        nervix_client_wire::RefusedOpenKind::Consumer,
        restore.request_id,
    );
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "an announcement is routed by the kind of open it names"
    );
    assert_eq!(loopback.refused_opens_waiting(), 1);
}

#[nervix_primitives::test(start_paused = true)]
async fn closing_a_producer_whose_restoration_waits_for_an_announcement_leaves_no_waiter() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let producer = open(&mut loopback, 2).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    refuse_announced(
        &loopback,
        restore.request_id,
        ClientProducerRefusal::EndpointUnavailable,
    )
    .await;
    nervix_primitives::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(loopback.refused_opens_waiting(), 1);
    producer
        .close()
        .await
        .assured("closing a restoring producer succeeds");
    no_waiter_left(&loopback).await;
    loopback.announce(
        nervix_client_wire::RefusedOpenKind::Producer,
        restore.request_id,
    );
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "a closed producer's late announcement sends nothing"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_producer_restoration_rejected_for_too_many_requests_waits_for_an_answer() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let _producer = open(&mut loopback, 2).await;
    loopback.replace_exchange().await;
    let restore = loopback.next_request().await;
    loopback
        .answer(
            restore.request_id,
            ReplyBody::Rejected(nervix_client_wire::RequestRejected {
                rejection: nervix_client_wire::RequestRejection::TooManyRequestsInFlight,
                field: None,
                message: "the session already has 64 requests in flight".to_string(),
            }),
        )
        .await;
    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert!(
        loopback.requests.try_recv().is_err(),
        "a full set of requests in flight is not retried on a timer"
    );
    loopback.answer_another_request();
    let again = loopback.next_request().await;
    assert!(
        matches!(again.request, ClientRequest::OpenIngestor(_)),
        "an answer to another request sends the open again"
    );
}
