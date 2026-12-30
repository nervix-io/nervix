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

use nervix_execution::{DataLimits, ExecutionConfig, OperationLimits};
use nervix_interconnect::{
    IncomingEnvelopes, RelayAdmission, RelayAdmissionDecision, RelayPayload, TransportOptions,
};
use nervix_models::{NodeEndpoint, RemoteAckOutcome, RemoteAckRegistration};
use nervix_primitives::time::timeout;
use ubyte::ByteUnit;

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{AckCompletion, Envelope, RecordMetadataColumns, RelayRecordBatch, RemoteDispatcher},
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

/// A batch of the unparametrized relay `orders` on its way to the reader `billing` on another node.
pub(in crate::runtime) struct LeavingBatch {
    pub(in crate::runtime) records: RelayRecordBatch,
}

/// An address on loopback whose port the system chooses.
fn loopback() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// An executor whose transfer memory holds two of the small relay operations, so a large batch goes
/// to another node in parts.
pub(in crate::runtime) fn small_relay_memory() -> Executor {
    let defaults = ExecutionConfig::default();
    Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Kibibyte(109),
            transfer_extra: ByteUnit::Kibibyte(1),
            ..defaults.data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(16),
            relay_decoded_bytes: ByteUnit::Kibibyte(15),
            relay_scratch_bytes: ByteUnit::Kibibyte(13),
            ..defaults.limits
        },
        ..defaults
    })
    .assured("the small relay memory holds two of the small relay operations")
}

impl DeliveringNode {
    pub(in crate::runtime) async fn start() -> Self {
        Self::start_with(Executor::default()).await
    }

    /// The node over `executor`, which admits everything its deliveries hold. Its transport has an
    /// executor of its own with the same operation limits, so nothing but that memory and those
    /// limits bounds a delivery.
    pub(in crate::runtime) async fn start_with(executor: Executor) -> Self {
        let transporting = Executor::new(ExecutionConfig {
            limits: *executor.limits(),
            ..ExecutionConfig::default()
        })
        .assured("default data limits hold the fixture's operation limits");
        Self::start_over(executor, transporting, TransportOptions::default()).await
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
}

impl TakenBatch {
    /// Extracts a relay batch from an envelope the receiving transport handed its application.
    #[cfg(not(feature = "shuttle"))]
    pub(in crate::runtime) fn from_received(
        received: nervix_interconnect::ReceivedEnvelope,
    ) -> Self {
        let Envelope::RelayPayload(payload) = received.envelope else {
            panic!("only relay batches reach the run's application");
        };
        Self {
            sender: received.peer_node_id,
            payload,
            admission: received
                .relay_admission
                .expect("a relay batch arrives with its admission"),
        }
    }

    /// Admits the batch and delivers its admission acknowledgement directly to `sender`.
    #[cfg(not(feature = "shuttle"))]
    pub(in crate::runtime) fn admit_to(&self, sender: &Runtime) {
        assert_eq!(self.admission.admit(), RelayAdmissionDecision::Admitted);
        let registration = self
            .payload
            .admission
            .as_ref()
            .expect("a relay batch carries its admission registration");
        sender.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
    }

    /// Decides to admit the batch without telling its sender, and says whether the batch was still
    /// there to admit.
    #[cfg(not(feature = "shuttle"))]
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
        Self { records }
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
}
