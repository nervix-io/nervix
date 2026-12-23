//! The unsent batches of a client producer under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants a batch is held to while its session is lost and restored: at most
//!   one server admits it, it ends completed or, once it was sent, of unknown outcome, and only the
//!   end of the producer itself leaves it not admitted.
//! - **Depends on.** The producer's own submission, delivery and restoration transitions, and the
//!   loopback exchange of the client's tests.
//! - **Must not know.** A network, or how long anything takes.
//!
//! A sleep passes at once in a Shuttle build, so the silence detector that follows a restoration
//! request would end the new exchange before its answer. The model therefore stands in for the
//! client's reconnect: under the reconnect lock it ends the old exchange, publishes the new one and
//! takes each interrupted producer through the transitions of its restoration.
//!
//! Losing a session takes fewer steps than sending a batch, so a loss that could start at once
//! would come before every batch in nearly every schedule. Each schedule therefore chooses how many
//! frames the first server reads before its session is lost, and how far the restoration has come
//! when the application closes its producer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use bytes::Bytes;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    ClientFrame, ClientMessage, ClientRequest, CloseIngestorDisposition, CloseIngestorOutcome,
    EncodedFrame, OpenIngestorDisposition, OpenIngestorOutcome, OpenIngestorRequest,
    ProducerCreditDisposition, ProducerCreditOutcome, ProducerId, ProducerOpened, ReplyBody,
    SubmissionOutcome,
};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{
    AckWindow, ClientAttachmentId, ClientEndpointContract, ClientProducerAdmission,
    ClientProducerDescription, ClientProducerGrant, ClientProducerLimits, ClientProducerPolicy,
    ClientSubmissionOutcome, ClientSubmissionRefusal, DomainName, IngestorName,
};
use nervix_primitives::{
    sync::{Arc, blocking::Mutex, mpsc, watch},
    task::{JoinHandle, spawn},
};
use nervix_recovery::Discarded as _;
use shuttle::rand::{Rng as _, thread_rng};

use super::{
    Answered, Producer, ProducerBatch, ProducerConnection, ProducerInner, ProducerOutcome,
    ProducerRegistry, SubmissionUncertainty,
};
use crate::{
    Client, ClientCapabilities,
    exchange::{ExchangeRequests, PendingReplies, SESSION_LIMITS, SessionEvents},
    tests::{client_on, detached_exchange},
};

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

fn limits() -> ClientProducerLimits {
    ClientProducerLimits {
        batches: NonZeroU32::new(2).assured("a literal non-zero count"),
        bytes: NonZeroU64::new(1_024).assured("a literal non-zero size"),
    }
}

fn description() -> ClientProducerDescription {
    let ClientProducerLimits { batches, bytes } = limits();
    ClientProducerDescription {
        attachment: ClientAttachmentId::from_u128(7),
        fields: Vec::new(),
        generation: 1,
        contract: ClientEndpointContract::from_digest([3; 32]),
        policy: ClientProducerPolicy {
            window: AckWindow::Sequential,
            ack_timeout: Duration::from_secs(30),
            retry_backoff: Duration::from_millis(1),
            retry_max_backoff: Duration::from_millis(2),
        },
        grant: ClientProducerGrant {
            batches,
            bytes,
            max_batch_bytes: bytes,
            max_batch_rows: NonZeroU32::MIN,
        },
        admission: ClientProducerAdmission::Open,
    }
}

fn batch(body: &'static [u8]) -> ProducerBatch {
    ProducerBatch::from_arrow_ipc(Bytes::from_static(body))
}

fn decoded(frame: EncodedFrame<ClientFrame>) -> ClientMessage {
    let frame = frame
        .verify(&SESSION_LIMITS)
        .assured("a request the client encoded verifies");
    ClientMessage::decode(&frame).assured("a request the client encoded decodes")
}

/// The answer that opens `request` on `exchange`. The registry follows the producer from here on,
/// which the exchange's reader sees to before the answer reaches its waiter.
fn opened(
    exchange: &ExchangeRequests,
    generation: &Arc<()>,
    registry: &ProducerRegistry,
    request: OpenIngestorRequest,
) -> Answered {
    let registered = exchange
        .register_for(&ClientRequest::OpenIngestor(request.clone()))
        .assured("an exchange that has just opened takes requests");
    let request_id = registered.request_id;
    registry.opened(
        generation,
        ProducerId::opened_by(request_id),
        ClientProducerAdmission::Open,
    );
    let OpenIngestorRequest {
        domain, ingestor, ..
    } = request;
    let opened = ProducerOpened {
        domain,
        ingestor,
        description: description(),
    };
    Answered {
        request_id,
        body: ReplyBody::OpenIngestor(OpenIngestorOutcome {
            disposition: OpenIngestorDisposition::Opened(Box::new(opened)),
            message: String::new(),
        }),
    }
}

/// The server's side of one exchange.
struct Server {
    frames: mpsc::Receiver<EncodedFrame<ClientFrame>>,
    pending: Arc<Mutex<PendingReplies>>,
    /// The answer to the first batch, when the server does not admit that one.
    refusal: Option<ClientSubmissionRefusal>,
    /// How many frames the server has read. It announces a frame before it answers it, so a loss
    /// that waits for the frame races the answer.
    read: watch::Sender<usize>,
    served: Served,
}

/// What became of the batches a client sent on one exchange.
#[derive(Default)]
struct Served {
    /// Every batch sent, the refused ones and the ones the server never read included.
    sent: Vec<Bytes>,
    /// The batches that entered the graph, or may have because nobody answered them.
    admitted: Vec<Bytes>,
}

impl Served {
    fn times_sent(&self, batch: &'static [u8]) -> usize {
        self.sent.iter().filter(|sent| *sent == batch).count()
    }

    fn times_admitted(&self, batch: &'static [u8]) -> usize {
        self.admitted.iter().filter(|kept| *kept == batch).count()
    }
}

impl Server {
    fn new(
        frames: mpsc::Receiver<EncodedFrame<ClientFrame>>,
        exchange: &ExchangeRequests,
        refusal: Option<ClientSubmissionRefusal>,
    ) -> Self {
        Self {
            frames,
            pending: exchange.pending.clone(),
            refusal,
            read: watch::channel(0).0,
            served: Served::default(),
        }
    }

    /// Answers the client's requests until the exchange ends. The transport ends with it: it takes
    /// no further frame, and what it still holds was sent and gets no answer.
    async fn serve(mut self) -> Served {
        let ending = self.pending.lock().observe_end();
        if let Some(mut ending) = ending {
            loop {
                let received = nervix_primitives::select! {
                    _ = ending.changed() => break,
                    received = self.frames.recv() => received,
                };
                let Some(frame) = received else {
                    break;
                };
                self.read.send_modify(|read| {
                    *read = read
                        .checked_add(1)
                        .assured("a model sends a handful of frames");
                });
                self.answer(frame);
            }
        }
        self.frames.close();
        while let Some(frame) = self.frames.recv().await {
            if let ClientRequest::SubmitBatch(submitted) = decoded(frame).request {
                self.served.sent.push(submitted.batch.clone());
                self.served.admitted.push(submitted.batch);
            }
        }
        self.served
    }

    fn answer(&mut self, frame: EncodedFrame<ClientFrame>) {
        let ClientMessage {
            request_id,
            request,
            ..
        } = decoded(frame);
        let body = match request {
            ClientRequest::ProducerCredit(_) => ReplyBody::ProducerCredit(ProducerCreditOutcome {
                disposition: ProducerCreditDisposition::Granted,
                message: String::new(),
            }),
            ClientRequest::SubmitBatch(submitted) => {
                self.served.sent.push(submitted.batch.clone());
                let outcome = match self.refusal.take() {
                    Some(refusal) => ClientSubmissionOutcome::NotAdmitted(refusal),
                    None => {
                        self.served.admitted.push(submitted.batch);
                        ClientSubmissionOutcome::Completed
                    }
                };
                ReplyBody::Submission(SubmissionOutcome {
                    outcome,
                    message: String::new(),
                })
            }
            ClientRequest::CloseIngestor(_) => ReplyBody::CloseIngestor(CloseIngestorOutcome {
                disposition: CloseIngestorDisposition::Closed,
                message: String::new(),
            }),
            other => {
                panic!("the model opens its producer itself, and sends nothing else: {other:?}")
            }
        };
        let waiter = self.pending.lock().answer(request_id);
        if let Some(waiter) = waiter {
            waiter
                .send(body)
                .discarded("the client stopped waiting for this answer");
        }
    }
}

/// A producer attached on its client's first exchange.
struct Attached {
    client: Client,
    producer: Producer,
    server: Server,
}

/// Attaches a producer to a server that answers its first batch with `refusal`, if it has one.
fn attached(refusal: Option<ClientSubmissionRefusal>) -> Attached {
    let (frames, received) = mpsc::channel(1);
    let emitters = SessionEvents::new(ClientCapabilities::default()).emitters;
    let registry = emitters.producers.clone();
    let exchange = detached_exchange(frames, emitters);
    let requests = exchange.requests();
    let generation = exchange.generation.clone();
    let server = Server::new(received, &requests, refusal);
    let request = OpenIngestorRequest {
        domain: DomainName::parse("tenant").assured("a literal domain name"),
        ingestor: IngestorName::parse("orders_in").assured("a literal ingestor name"),
        expected_fields: Vec::new(),
        limits: limits(),
    };
    let client = client_on(exchange, None);
    let answered = opened(&requests, &generation, &registry, request.clone());
    let producer = ProducerInner::opened(
        answered,
        request,
        client.clone(),
        requests,
        generation,
        registry,
    )
    .assured("an answer that matches its request opens the producer");
    Attached {
        client,
        producer,
        server,
    }
}

/// How far the loss of a session and the restoration of its producer have come.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Recovery {
    Attached,
    Lost,
    Restoring,
    Restored,
}

/// The loss of a client's session, and the restoration of its producer on another exchange.
struct Loss {
    client: Client,
    /// How many frames the server of the session has read.
    read: watch::Receiver<usize>,
    /// How many of them it reads before the session is lost.
    after: usize,
    recovery: watch::Sender<Recovery>,
}

impl Loss {
    /// Loses the session and restores its producer, holding the reconnect lock as the client's own
    /// recovery does. Returns the task that serves the new exchange.
    async fn run(mut self) -> JoinHandle<Served> {
        let emitters = self.client.inner.events.emitters.clone();
        let (frames, received) = mpsc::channel(1);
        let replacement = detached_exchange(frames, emitters.clone());
        let requests = replacement.requests();
        let generation = replacement.generation.clone();
        let serving = spawn(Server::new(received, &requests, None).serve());

        let reached = self.read.wait_for(|read| *read >= self.after).await;
        drop(reached.assured("a server reads until its session is lost"));
        let _reconnecting = self.client.inner.reconnect_lock.lock().await;
        let lost = std::mem::replace(&mut *self.client.inner.exchange.lock().await, replacement);
        lost.close().await;
        self.recovery.send_replace(Recovery::Lost);
        for producer in emitters.producers.restorable() {
            let Some(request) = producer.begin_restore(&generation) else {
                // The application closed it.
                continue;
            };
            self.recovery.send_replace(Recovery::Restoring);
            let answered = opened(&requests, &generation, &emitters.producers, request);
            producer
                .restored(answered, requests.clone(), generation.clone())
                .await
                .assured("an answer that matches its request restores the producer");
        }
        self.recovery.send_replace(Recovery::Restored);
        serving
    }
}

/// A batch the producer still holds goes with it to the next session: whatever the loss
/// interrupted, one server at most admits the batch, and none is sent it again once its outcome is
/// unknown.
fn a_batch_racing_the_loss_of_its_session_follows_its_producer() {
    const BATCHES: [&[u8]; 2] = [b"first", b"second"];

    shuttle::future::block_on(async {
        // The first server admits every batch, or it refuses the first one as a node does whose
        // ingestor moves away, or as one does that is ending the producer.
        let mut refusals = vec![
            None,
            Some(ClientSubmissionRefusal::Draining),
            Some(ClientSubmissionRefusal::ProducerEnded),
        ];
        let refusal = refusals.swap_remove(thread_rng().gen_range(0..refusals.len()));
        // It reads a request for credit and the batch each time one is sent, and only a batch
        // refused by a move is sent there again.
        let frames = match &refusal {
            Some(ClientSubmissionRefusal::Draining) => 6,
            _ => 4,
        };
        let after = thread_rng().gen_range(0..=frames);

        let Attached {
            client,
            producer,
            server,
        } = attached(refusal);
        let loss = Loss {
            client: client.clone(),
            read: server.read.subscribe(),
            after,
            recovery: watch::channel(Recovery::Attached).0,
        };
        let losing = spawn(server.serve());
        let restoring = spawn(loss.run());
        let mut submissions = Vec::with_capacity(BATCHES.len());
        for body in BATCHES {
            let id = producer
                .submit(batch(body))
                .await
                .assured("a producer that goes on takes a batch within its grant");
            submissions.push(id);
        }
        let mut outcomes = Vec::with_capacity(BATCHES.len());
        for id in submissions {
            let outcome = producer
                .rejoin(id)
                .await
                .assured("the producer holds every submission it named");
            outcomes.push(outcome);
        }
        let serving = restoring.await.assured(CHECK_TASK_JOINS);
        assert_eq!(producer.connection(), ProducerConnection::Active);
        drop(producer);
        drop(client);
        let lost = losing.await.assured(CHECK_TASK_JOINS);
        let restored = serving.await.assured(CHECK_TASK_JOINS);

        for (body, outcome) in BATCHES.into_iter().zip(outcomes) {
            match outcome {
                ProducerOutcome::Completed => assert_eq!(
                    lost.times_admitted(body) + restored.times_admitted(body),
                    1,
                    "a completed batch entered the graph once"
                ),
                ProducerOutcome::OutcomeUnknown {
                    cause: SubmissionUncertainty::SessionLost,
                    ..
                } => {
                    assert!(
                        lost.times_sent(body) > 0,
                        "only a batch that was sent has an unknown outcome"
                    );
                    assert_eq!(
                        restored.times_sent(body),
                        0,
                        "a batch of unknown outcome was sent again"
                    );
                }
                other => panic!("a batch of a producer that goes on ended {other:?}"),
            }
        }
    });
}

/// Closing a producer ends the batch it still holds: the batch hears of the close wherever its
/// producer's restoration stands, and a batch reported not admitted entered no graph.
fn a_close_racing_the_restoration_ends_the_unsent_batch() {
    const BATCH: &[u8] = b"only";

    shuttle::future::block_on(async {
        // The first server reads at most one frame before its session is lost, the request for
        // credit or the close, so the producer still holds its batch when the loss starts.
        let after = thread_rng().gen_range(0..=1);
        let closes = [
            Recovery::Attached,
            Recovery::Lost,
            Recovery::Restoring,
            Recovery::Restored,
        ];
        let close_at = closes[thread_rng().gen_range(0..closes.len())];

        let Attached {
            client,
            producer,
            server,
        } = attached(None);
        let (recovery, mut recovered) = watch::channel(Recovery::Attached);
        let loss = Loss {
            client: client.clone(),
            read: server.read.subscribe(),
            after,
            recovery,
        };
        let losing = spawn(server.serve());
        let id = producer
            .submit(batch(BATCH))
            .await
            .assured("an attached producer takes a batch within its grant");
        let restoring = spawn(loss.run());
        let reached = recovered.wait_for(|reached| *reached >= close_at).await;
        drop(reached.assured("the restoration announces its end before it returns"));
        producer
            .close()
            .await
            .discarded("a close whose exchange ended first has nothing left to release");
        assert_eq!(producer.connection(), ProducerConnection::Closed);
        let outcome = producer
            .rejoin(id)
            .await
            .assured("a closed producer still hands out what became of its batch");
        let serving = restoring.await.assured(CHECK_TASK_JOINS);
        drop(producer);
        drop(client);
        let lost = losing.await.assured(CHECK_TASK_JOINS);
        let restored = serving.await.assured(CHECK_TASK_JOINS);

        let admitted = lost.times_admitted(BATCH) + restored.times_admitted(BATCH);
        match outcome {
            ProducerOutcome::Completed => assert_eq!(admitted, 1),
            ProducerOutcome::NotAdmitted {
                refusal: ClientSubmissionRefusal::ProducerEnded,
                ..
            } => assert_eq!(
                admitted, 0,
                "a batch reported not admitted entered the graph"
            ),
            ProducerOutcome::OutcomeUnknown {
                cause: SubmissionUncertainty::SessionLost,
                ..
            } => assert!(
                lost.times_sent(BATCH) + restored.times_sent(BATCH) > 0,
                "only a batch that was sent has an unknown outcome"
            ),
            other => panic!("closing the producer ended its batch as {other:?}"),
        }
    });
}

#[test]
fn shuttle_a_batch_racing_the_loss_of_its_session_follows_its_producer() {
    check_random_and_pct(a_batch_racing_the_loss_of_its_session_follows_its_producer);
}

#[test]
fn shuttle_a_close_racing_the_restoration_ends_the_unsent_batch() {
    check_random_and_pct(a_close_racing_the_restoration_ends_the_unsent_batch);
}
