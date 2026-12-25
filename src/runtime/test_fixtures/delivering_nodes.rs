//! A node that delivers relay batches, the runs of the nodes that receive them, and the batches.
//!
//! Layer: test harness.
//!
//! - **Owns.** Transports between the nodes over loopback, what a receiving node's application does
//!   with a batch, and batches together with everything their delivery reads.
//! - **Depends on.** Production transports, the delivering runtime's dispatcher and the runtime's
//!   other fixtures.
//! - **Must not know.** What becomes of a delivery, which the tests of its owners assert.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::net::SocketAddr;

use nervix_execution::{ExecutionConfig, MemoryBudgets, MemoryClass, OperationLimits, Reservation};
use nervix_interconnect::{
    IncomingEnvelopes, RelayAdmission, RelayAdmissionDecision, RelayPayload, RelayPayloadRoute,
    TransportOptions,
};
use nervix_models::{NodeEndpoint, RemoteAckOutcome, RemoteAckRegistration, RemoteAckTiming, Unit};
use nervix_primitives::time::timeout;
use ubyte::ByteUnit;

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        AckCompletion, Envelope, RecordMetadataColumns, RelayBoundaryFanout, RelayRecordBatch,
        RemoteDispatcher,
        relay_ask::{OutboundBatch, OutboundShares, SharedRelayBody},
        relay_boundary::{RelayDeliveryChannel, RelayOutboundSlot},
        relay_part::RelayPart,
        relay_slicing::{DeliveryEnd, OutboundDelivery},
    },
};

/// Scheduler-independent hang guard for event-driven observations.
pub(in crate::runtime) const HANG_GUARD: Duration = Duration::from_secs(30);

/// A node that delivers batches to other nodes, named `node-1`.
pub(in crate::runtime) struct DeliveringNode {
    authority: TestCertificateAuthority,
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) dispatcher: StdArc<RemoteDispatcher>,
    /// Hands the runtime the answers its transport receives, as the node's application does.
    _answers: nervix_primitives::task::JoinHandle<()>,
}

/// One run of a receiving node: its transport, and what it receives for its application.
pub(in crate::runtime) struct ReceivingRun {
    pub(in crate::runtime) transport: Transport,
    pub(in crate::runtime) received: IncomingEnvelopes,
}

/// A batch that a receiving node's application took from its transport and has yet to decide.
pub(in crate::runtime) struct TakenBatch {
    sender: ClusterNodeName,
    pub(in crate::runtime) payload: RelayPayload,
    admission: RelayAdmission,
}

/// A batch of the unparametrized relay `orders` on its way to the reader `billing` on another node,
/// with everything its delivery reads.
pub(in crate::runtime) struct LeavingBatch {
    domain: DomainName,
    relay: RelayName,
    part: RelayPart,
    pub(in crate::runtime) records: RelayRecordBatch,
    route: RelayPayloadRoute,
    body: SharedRelayBody,
    timing: RemoteAckTiming,
}

/// An address on loopback whose port the system chooses.
fn loopback() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// An executor whose whole relay memory is 288 KiB, for tests of asks too large for it.
pub(in crate::runtime) fn small_relay_memory() -> Executor {
    Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            relay: ByteUnit::Kibibyte(288),
            ..MemoryBudgets::default()
        },
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(64),
            relay_decoded_bytes: ByteUnit::Kibibyte(64),
            relay_scratch_bytes: ByteUnit::Kibibyte(16),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("the small relay memory holds two of the small relay operations")
}

impl DeliveringNode {
    pub(in crate::runtime) async fn start() -> Self {
        Self::start_with(Executor::default()).await
    }

    /// The node over `executor`, which admits everything its deliveries hold. Its transport has an
    /// executor of its own, so nothing but that memory bounds a delivery.
    pub(in crate::runtime) async fn start_with(executor: Executor) -> Self {
        Self::start_over(executor, Executor::default(), TransportOptions::default()).await
    }

    /// The node over `executor` alone, as in production, whose transport runs under `options`.
    pub(in crate::runtime) async fn start_under(
        executor: Executor,
        options: TransportOptions,
    ) -> Self {
        Self::start_over(executor.clone(), executor, options).await
    }

    async fn start_over(
        deliveries: Executor,
        transporting: Executor,
        options: TransportOptions,
    ) -> Self {
        let authority = TestCertificateAuthority::generate();
        let name = named::<ClusterNodeName>("node-1");
        let (transport, mut received) = authority
            .interconnect_at("test", &name, loopback(), options, transporting)
            .await;
        let runtime = Runtime::with_executor(deliveries);
        attach_loopback_cluster_over(&runtime, &name, transport).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("attaching the loopback cluster attaches the dispatcher");
        let resolving = runtime.clone();
        let answers = nervix_primitives::task::spawn(async move {
            while let Some(received) = received.recv().await {
                nervix_primitives::task::consume_budget().await;
                if let Envelope::Ack(resolution) = received.envelope {
                    resolving.handle_remote_ack_resolution(resolution);
                }
            }
        });
        Self {
            authority,
            runtime,
            dispatcher,
            _answers: answers,
        }
    }

    /// Starts a run of the node `receiver` under `options`. The run and this node each know where
    /// the other listens.
    pub(in crate::runtime) async fn run_of(
        &self,
        receiver: &ClusterNodeName,
        options: TransportOptions,
    ) -> ReceivingRun {
        self.run_over(receiver, Executor::default(), options).await
    }

    /// Starts a run of the node `receiver` as [`Self::run_of`] does, over `executor`.
    pub(in crate::runtime) async fn run_over(
        &self,
        receiver: &ClusterNodeName,
        executor: Executor,
        options: TransportOptions,
    ) -> ReceivingRun {
        let sending = &self.dispatcher.interconnect;
        let (transport, received) = self
            .authority
            .interconnect_at("test", receiver, loopback(), options, executor)
            .await;
        transport.register_outbound_target(
            sending.node_id().clone(),
            NodeEndpoint::from(sending.local_addr()),
        );
        sending
            .register_outbound_target(receiver.clone(), NodeEndpoint::from(transport.local_addr()));
        ReceivingRun {
            transport,
            received,
        }
    }

    /// Delivers `batch` to `receiver` on the channel `slot`, once it has the turn there, within the
    /// bound the batch's timing sets.
    pub(in crate::runtime) async fn deliver(
        &self,
        receiver: &ClusterNodeName,
        slot: &RelayOutboundSlot,
        batch: &LeavingBatch,
    ) -> DeliveryEnd {
        let _turn = slot
            .lock_for_delivery()
            .await
            .assured("the test keeps the channel open");
        self.dispatcher
            .deliver(OutboundDelivery {
                node: receiver,
                batch: batch.outbound(),
                channel: RelayDeliveryChannel::new(slot, None),
                admitted: None,
                deadline: self.dispatcher.delivery_deadline(batch.timing),
            })
            .await
    }

    /// Completes the rows that `registrations` name, as the answers of a receiver do whose graph is
    /// done with them.
    pub(in crate::runtime) fn complete_rows(
        &self,
        registrations: &[Option<RemoteAckRegistration>],
    ) {
        for registration in registrations.iter().flatten() {
            self.runtime
                .handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
        }
    }

    /// Takes all relay memory that is free on this node except `room` bytes, as other work does.
    pub(in crate::runtime) fn leave_relay_memory(&self, room: u64) -> Reservation {
        let executor = self.dispatcher.executor();
        let taken = executor
            .memory(MemoryClass::Relay)
            .available_bytes()
            .checked_sub(room)
            .assured("the default relay memory holds far more than one test batch");
        executor
            .try_reserve(MemoryClass::Relay, taken)
            .assured("the room was read as free")
    }

    /// How much relay memory this node holds.
    pub(in crate::runtime) fn relay_memory(&self) -> u64 {
        self.dispatcher
            .executor()
            .memory(MemoryClass::Relay)
            .reserved_bytes
    }

    /// Waits until this node holds `bytes` of relay memory.
    pub(in crate::runtime) async fn until_relay_memory_is(&self, bytes: u64, what: &str) {
        timeout(HANG_GUARD, async {
            while self.relay_memory() != bytes {
                nervix_primitives::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|elapsed| {
            panic!(
                "{what}: the node holds {} bytes of relay memory instead of {bytes}: {elapsed}",
                self.relay_memory()
            )
        });
    }
}

impl TakenBatch {
    /// Decides to admit the batch without telling its sender, and says whether the batch was still
    /// there to admit.
    pub(in crate::runtime) fn decide(self) -> RelayAdmissionDecision {
        self.admission.admit()
    }

    /// Hands the batch to `runtime`, which runs the graphs of the receiving node, as the node's
    /// application does.
    #[cfg(feature = "testing")]
    pub(in crate::runtime) async fn hand_to(
        self,
        runtime: &Runtime,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut routing = runtime
            .domain_routing_cache(&self.payload.domain)
            .assured("the test installed the batch's domain on the receiving node");
        runtime
            .handle_remote_stream(self.payload, self.admission, &mut routing)
            .await
    }
}

impl ReceivingRun {
    /// Takes the next batch this run receives, as the node's application does before it decides
    /// whether the batch enters its relay.
    pub(in crate::runtime) async fn take_next(&mut self) -> TakenBatch {
        let received = timeout(HANG_GUARD, self.received.recv())
            .await
            .expect("the run receives a batch")
            .expect("the transport keeps its application queue");
        let Envelope::RelayPayload(payload) = received.envelope else {
            panic!("only relay batches reach the run's application");
        };
        TakenBatch {
            sender: received.peer_node_id,
            payload,
            admission: received
                .relay_admission
                .expect("a relay batch arrives with its admission"),
        }
    }

    /// Admits `taken` and tells its sender, as the node's application does.
    pub(in crate::runtime) async fn admit(&self, taken: TakenBatch) -> RelayPayload {
        assert_eq!(taken.admission.admit(), RelayAdmissionDecision::Admitted);
        self.answer(&taken, RemoteAckOutcome::Ack).await;
        taken.payload
    }

    /// Gives `taken` back to its sender, as a node does that no longer owns the batch's relay.
    pub(in crate::runtime) async fn give_back(&self, taken: TakenBatch) {
        taken.admission.give_back();
        let refusal = RelayRefusal::OwnedElsewhere.to_string();
        self.answer(&taken, RemoteAckOutcome::NoAck(refusal)).await;
    }

    /// Refuses `taken` for good and tells its sender the reason, as a node does whose relay cannot
    /// take the batch.
    pub(in crate::runtime) async fn refuse(&self, taken: TakenBatch, reason: &str) {
        self.answer(&taken, RemoteAckOutcome::NoAck(reason.to_string()))
            .await;
    }

    /// Tells the sender of `taken` what became of the batch here.
    async fn answer(&self, taken: &TakenBatch, outcome: RemoteAckOutcome) {
        let registration = taken
            .payload
            .admission
            .as_ref()
            .expect("a relay batch carries its admission registration");
        self.transport
            .send(
                &taken.sender,
                Envelope::Ack(registration.resolution(outcome)),
            )
            .await
            .expect("the admission outcome reaches the sender");
    }

    pub(in crate::runtime) async fn admit_next(&mut self) -> RelayPayload {
        let taken = self.take_next().await;
        self.admit(taken).await
    }

    pub(in crate::runtime) async fn stop(self) {
        self.transport.shutdown(test_teardown_ceiling()).await;
    }

    /// Asserts that nothing reached the run that its test did not take, and stops the run.
    pub(in crate::runtime) async fn stop_with_nothing_more(mut self) {
        assert!(
            self.received.try_recv().is_err(),
            "the run received only what its test took"
        );
        self.stop().await;
    }
}

impl LeavingBatch {
    pub(in crate::runtime) fn new(records: RelayRecordBatch) -> Self {
        let unit =
            RelayBoundaryFanout::unparametrized_with_capacity(NonZeroUsize::MIN).unit(Unit::SINGLE);
        Self {
            domain: domain("default"),
            relay: named("orders"),
            part: RelayPart::of_relay(unit),
            records,
            route: RelayPayloadRoute::Routed(Box::new(RoutedRelayBatch {
                first: RelayMessagePosition::new([1; 16], 0),
                readers: vec![RoutedReader {
                    node: test_reader("billing"),
                    mode: AckMode::Attached,
                }],
                sessions: RoutedSessions::Served,
            })),
            body: SharedRelayBody::default(),
            timing: RemoteAckTiming::default(),
        }
    }

    /// A batch with one row for each of `acks`, which holds the row's share and has a text of
    /// `row_bytes` bytes.
    pub(in crate::runtime) fn with_shares(row_bytes: usize, acks: Vec<AckSet>) -> Self {
        let schema = test_schema(&[("value", ParseAsType::String)]);
        let mut rows = Vec::with_capacity(acks.len());
        for row in 0..acks.len() {
            let letter = ["a", "b", "c", "d"][row % 4];
            rows.push([(
                "value".to_string(),
                RuntimeValue::String(letter.repeat(row_bytes)),
            )]);
        }
        let count = rows.len();
        let batch = schema
            .batch_from_test_rows(rows)
            .assured("rows of one text form a batch of its schema");
        let watermarks = RecordMetadataColumns::from_nanos(vec![0; count], vec![0; count]);
        Self::new(
            RelayRecordBatch::from_runtime_batch(schema, None, batch, watermarks, acks)
                .assured("every row has its share and its watermarks"),
        )
    }

    /// A batch of `rows` rows with a text of `row_bytes` bytes each, for whose answers nobody
    /// waits.
    pub(in crate::runtime) fn unanswered(rows: usize, row_bytes: usize) -> Self {
        Self::with_shares(row_bytes, vec![AckSet::empty(); rows])
    }

    /// A batch of `rows` rows with a text of `row_bytes` bytes each. The source of each row waits
    /// for its answer.
    pub(in crate::runtime) fn acknowledged(
        rows: usize,
        row_bytes: usize,
    ) -> (Self, Vec<AckCompletion>) {
        let mut acks = Vec::with_capacity(rows);
        let mut answers = Vec::with_capacity(rows);
        for _ in 0..rows {
            let (share, answer) = AckSet::root();
            acks.push(share);
            answers.push(answer);
        }
        (Self::with_shares(row_bytes, acks), answers)
    }

    /// The batch as its delivery reads it. The receiver's answers resolve the batch's own shares.
    pub(in crate::runtime) fn outbound(&self) -> OutboundBatch<'_> {
        OutboundBatch {
            domain: &self.domain,
            relay: &self.relay,
            part: &self.part,
            records: &self.records,
            route: &self.route,
            shares: OutboundShares::Own(&self.records.acks),
            body: &self.body,
            timing: self.timing,
        }
    }
}
