//! Answers one node sends another are small, so they are encoded and decoded in the poll that
//! handles them and never queue behind CPU-heavy work: relay status and grant answers, connection
//! answers, accepted or refused, and acks each arrive while every data-path permit of the node that
//! encodes or decodes them is held.
//!
//! Layer: test harness.
//!
//! - **Owns.** Holding every permit of a CPU semaphore around one exchange, and the owner checks
//!   that each answer arrives meanwhile without taking a data-path permit.
//! - **Depends on.** The interconnect test fixture, its two bound transports and their executors.
//! - **Must not know.** Product runtime graphs or what the answers carry for the runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use error_stack::Report;
use nervix_execution::{ADMISSION_TOKEN_BYTES, CpuSemaphore, Executor, MemoryClass};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName, NodeEndpoint,
    PrerequisiteMismatch, PrerequisiteTimings, RelayName, RemoteAckOutcome, RemoteAckRegistration,
    TimingPrerequisite,
};
use nervix_primitives::time::{Instant, timeout};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    Envelope, InterconnectRequest, JoinProgress, JoinRefusal, JoinTerms, PoolClass,
    RelayAdmissionStatus, RelayDelivery, RelayPayload, Transport, TransportError,
    TransportIdentity, TransportOptions,
    observation::ConnectionDirection,
    tests::{
        ConnectedTransports, TestCertificateAuthority, bound_transports_with_options,
        resolver::{localhost_identity, test_join_terms, test_resolver},
    },
};

/// A bulk request whose class is not preconnected, so the first one dials its own connection.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct AnswerProbe;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct AnswerProbeResponse;

impl InterconnectRequest for AnswerProbe {
    type Response = AnswerProbeResponse;

    const NAME: &'static str = "test_answer_probe";
    const CLASS: PoolClass = PoolClass::Bulk;
}

/// Two bound transports with the first dialing the second.
async fn connected_with_options(options: TransportOptions) -> ConnectedTransports {
    let transports = bound_transports_with_options(options).await;
    transports.transport_a.register_outbound_target(
        transports.node_b.clone(),
        NodeEndpoint::new("localhost", transports.transport_b.local_addr().port()),
    );
    transports
}

/// The ack registration `ack_id` that `registrar` made in its first run.
fn registration(ack_id: u64, registrar: &ClusterNodeName) -> RemoteAckRegistration {
    RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(registrar.clone(), ClusterNodeIncarnation::new(1)),
    }
}

/// Every permit of one CPU semaphore held by a job the test releases. A job the semaphore is handed
/// next waits for a permit until the hold is released.
pub(crate) struct HeldPermits {
    releases: Vec<nervix_primitives::sync::oneshot::Sender<()>>,
    jobs: Vec<nervix_primitives::task::JoinHandle<()>>,
}

impl HeldPermits {
    pub(crate) async fn hold(executor: &Executor, semaphore: CpuSemaphore) -> Self {
        let permits = executor.snapshot().semaphore(semaphore).permits;
        let mut releases = Vec::new();
        let mut jobs = Vec::new();
        for _ in 0..permits {
            let (started, has_started) = nervix_primitives::sync::oneshot::channel();
            let (release, released) = nervix_primitives::sync::oneshot::channel::<()>();
            releases.push(release);
            let charge = executor
                .try_reserve(MemoryClass::Commands, ADMISSION_TOKEN_BYTES)
                .expect("the test's bulk class has room for one byte per held job");
            let occupier = executor.clone();
            jobs.push(nervix_primitives::task::spawn(async move {
                occupier
                    .run_behind(semaphore, charge, move |_charge, _cancellation| {
                        started.send(()).expect("the test awaits each holding job");
                        released
                            .blocking_recv()
                            .expect("the test releases each holding job before it exits");
                    })
                    .await
                    .expect("a holding job takes a permit");
            }));
            has_started
                .await
                .expect("a holding job reports once it holds its permit");
        }
        Self { releases, jobs }
    }

    /// Let every holding job exit, so the jobs waiting for a permit run, and wait for the holding
    /// jobs.
    pub(crate) async fn release(self) {
        for release in self.releases {
            release
                .send(())
                .expect("each holding job waits for its release");
        }
        for job in self.jobs {
            job.await.expect("each holding job's task is joined");
        }
    }
}

/// Every data-path permit of `executor` held, and the count of data-path jobs it had admitted once
/// they were: an exchange that leaves the count unchanged took no data-path permit.
async fn hold_data_path(executor: &Executor) -> (HeldPermits, u64) {
    let held = HeldPermits::hold(executor, CpuSemaphore::DataPath).await;
    let admitted = executor.snapshot().data_path.admitted;
    (held, admitted)
}

/// Check that `executor` admitted no data-path job since it had admitted `admitted`, and that none
/// waits for a permit: what the exchange encoded or decoded there ran in the poll that handled it.
fn assert_no_data_path_job(executor: &Executor, admitted: u64, what: &str) {
    let data_path = executor.snapshot().data_path;
    assert_eq!(
        data_path.admitted, admitted,
        "{what} took no data-path permit"
    );
    assert_eq!(data_path.waiting, 0, "{what} waits for no data-path permit");
}

/// Wait until `condition` holds of `executor`, failing with `what` if it does not within a
/// generous bound.
pub(crate) async fn eventually(
    executor: &Executor,
    what: &str,
    condition: impl Fn(&Executor) -> bool,
) {
    let deadline = Instant::now()
        .checked_add(Duration::from_secs(30))
        .expect("a thirty-second bound fits the monotonic clock");
    while !condition(executor) {
        nervix_primitives::task::consume_budget().await;
        assert!(
            Instant::now() < deadline,
            "{what} never happened: {:?}",
            executor.snapshot()
        );
        nervix_primitives::time::sleep(Duration::from_millis(1)).await;
    }
}

/// One routed delivery of a single-byte batch on channel `channel`, registered by `registrar`.
fn routed_delivery(channel: u8, registrar: &ClusterNodeName) -> RelayPayload {
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [channel; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(u64::from(channel), registrar)),
    }
}

/// Send one delivery and wait for the receiver to take it in, so the connections a relay needs
/// are bound before a test fills a class their binding uses.
async fn relay_one_delivery(
    transports: &mut ConnectedTransports,
    channel: u8,
) -> Result<(), Report<TransportError>> {
    let payload = routed_delivery(channel, transports.transport_a.node_id());
    transports
        .transport_a
        .send(&transports.node_b, Envelope::RelayPayload(payload))
        .await?;
    let received = timeout(Duration::from_secs(10), transports.incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    Ok(())
}

/// The answer to a relay grant is small, so a receiver whose every data-path permit is held still
/// encodes it at once: the delivery is granted and taken in while the permits stay held.
#[nervix_primitives::test]
async fn a_relay_grant_answer_is_sent_while_its_receivers_data_path_permits_are_held() {
    let mut transports = connected_with_options(TransportOptions::default()).await;
    relay_one_delivery(&mut transports, 1)
        .await
        .expect("an idle receiver grants the first delivery");

    let executor_b = transports.transport_b.inner.executor().clone();
    let (held, admitted) = hold_data_path(&executor_b).await;
    let payload = routed_delivery(2, transports.transport_a.node_id());
    timeout(
        Duration::from_secs(10),
        transports
            .transport_a
            .send(&transports.node_b, Envelope::RelayPayload(payload)),
    )
    .await
    .expect("the delivery is granted while the receiver's permits stay held")
    .expect("the grant's answer arrives");
    let received = timeout(Duration::from_secs(10), transports.incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    assert_no_data_path_job(&executor_b, admitted, "the grant exchange");

    held.release().await;
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A grant's answer that reaches a sender whose every data-path permit is held is decoded at once,
/// and the delivery is taken in while the permits stay held.
#[nervix_primitives::test]
async fn a_relay_grant_answer_is_decoded_while_its_senders_data_path_permits_are_held() {
    let mut transports = connected_with_options(TransportOptions::default()).await;
    relay_one_delivery(&mut transports, 1)
        .await
        .expect("an idle receiver grants the first delivery");

    let executor_a = transports.transport_a.inner.executor().clone();
    let (held, admitted) = hold_data_path(&executor_a).await;
    let payload = routed_delivery(2, transports.transport_a.node_id());
    timeout(
        Duration::from_secs(10),
        transports
            .transport_a
            .send(&transports.node_b, Envelope::RelayPayload(payload)),
    )
    .await
    .expect("the delivery is sent while the sender's permits stay held")
    .expect("the grant's answer is decoded");
    let received = timeout(Duration::from_secs(10), transports.incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    assert_no_data_path_job(&executor_a, admitted, "the grant exchange");

    held.release().await;
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// Wait until the second transport holds every preconnected connection the first one dials to it,
/// so the only handshake a test still sees is the one it starts.
async fn every_preconnected_pool_bound(transports: &ConnectedTransports) {
    let deadline = Instant::now()
        .checked_add(Duration::from_secs(30))
        .expect("a thirty-second bound fits the monotonic clock");
    loop {
        nervix_primitives::task::consume_budget().await;
        let connections =
            transports.transport_b.snapshot().connections[ConnectionDirection::Inbound.index()];
        let mut bound = 0usize;
        for class in PoolClass::PRECONNECTED {
            bound = bound
                .checked_add(connections[class.index()])
                .expect("a test holds few connections");
        }
        if bound == PoolClass::preconnected_connections_per_peer() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the preconnected pools never bound: {connections:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A connection hello and the accepting node's answer are small, so an acceptor whose every
/// data-path permit is held still decodes the hello and encodes its answer at once: the connection
/// binds and its first request is answered while the permits stay held.
#[nervix_primitives::test]
async fn a_connection_answer_is_sent_while_its_acceptors_data_path_permits_are_held() {
    let transports = connected_with_options(TransportOptions::default()).await;
    transports
        .transport_b
        .register_handler::<AnswerProbe, _, _>(
            |_context, _request| async move { AnswerProbeResponse },
        )
        .expect("the bulk handler registers");
    every_preconnected_pool_bound(&transports).await;

    let executor_b = transports.transport_b.inner.executor().clone();
    let (held, admitted) = hold_data_path(&executor_b).await;
    // A bulk connection is dialed on first use, so this request starts exactly one handshake.
    let response = timeout(
        Duration::from_secs(10),
        transports
            .transport_a
            .request(&transports.node_b, AnswerProbe),
    )
    .await
    .expect("the connection binds while the acceptor's permits stay held")
    .expect("the request is answered");
    assert_eq!(response, AnswerProbeResponse);
    assert_no_data_path_job(&executor_b, admitted, "the handshake and its request");

    held.release().await;
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// Two transports of one cluster whose Raft heartbeats lie beyond each other's compatibility bound,
/// so the second refuses every hello the first sends it.
struct MismatchedTransports {
    _authority: TestCertificateAuthority,
    dialing: Transport,
    accepting: Transport,
    accepting_node: ClusterNodeName,
    accepting_executor: Executor,
}

impl MismatchedTransports {
    /// The heartbeat every test transport brings.
    const DIALING_HEARTBEAT: Duration = Duration::from_millis(250);
    /// At least twice the dialing node's heartbeat, which no node may run beside.
    const ACCEPTING_HEARTBEAT: Duration = Duration::from_secs(1);

    async fn bind(options: TransportOptions) -> Self {
        let authority = TestCertificateAuthority::new();
        let dialing_node =
            ClusterNodeName::parse("node-a").expect("test node name should be valid");
        let accepting_node =
            ClusterNodeName::parse("node-b").expect("test node name should be valid");
        let dialing_identity = localhost_identity("test-cluster", dialing_node.clone());
        assert_eq!(
            dialing_identity.join_terms.timings.raft_heartbeat_interval,
            Self::DIALING_HEARTBEAT,
            "the dialing node brings the heartbeat every test transport brings"
        );
        let shared = test_join_terms();
        let accepting_identity = TransportIdentity {
            join_terms: JoinTerms {
                durability: shared.durability,
                timings: PrerequisiteTimings {
                    raft_heartbeat_interval: Self::ACCEPTING_HEARTBEAT,
                    ..shared.timings
                },
            },
            ..localhost_identity("test-cluster", accepting_node.clone())
        };
        let (dialing, _incoming) = Transport::bind(
            "127.0.0.1:0".parse().expect("test address should be valid"),
            dialing_identity,
            authority.issue("test-cluster", &dialing_node),
            options.clone(),
            Executor::default(),
            test_resolver().await,
        )
        .await
        .expect("the dialing test transport should bind");
        let accepting_executor = Executor::default();
        let (accepting, _incoming) = Transport::bind(
            "127.0.0.1:0".parse().expect("test address should be valid"),
            accepting_identity,
            authority.issue("test-cluster", &accepting_node),
            options,
            accepting_executor.clone(),
            test_resolver().await,
        )
        .await
        .expect("the accepting test transport should bind");
        let live_nodes = BTreeSet::from([dialing_node, accepting_node.clone()]);
        dialing.replace_live_nodes(&live_nodes);
        accepting.replace_live_nodes(&live_nodes);
        Self {
            _authority: authority,
            dialing,
            accepting,
            accepting_node,
            accepting_executor,
        }
    }

    /// Start every preconnected connection the dialing node keeps to the accepting node.
    fn dial(&self) {
        self.dialing.register_outbound_target(
            self.accepting_node.clone(),
            NodeEndpoint::new("localhost", self.accepting.local_addr().port()),
        );
    }

    /// The refusal the dialing node reads once the accepting node has refused its hello.
    fn refusal(&self) -> JoinRefusal {
        JoinRefusal {
            peer: self.accepting_node.clone(),
            mismatch: PrerequisiteMismatch::Timing {
                prerequisite: TimingPrerequisite::RaftHeartbeatInterval,
                local: Self::DIALING_HEARTBEAT,
                peer: Self::ACCEPTING_HEARTBEAT,
            },
        }
    }
}

/// A refusal is the accepting node's verdict on the prerequisites the dialing node sent, and it is
/// small, so an acceptor whose every data-path permit is held still encodes it at once: the dialing
/// node reads the mismatch, which ends its join, while the permits stay held.
#[nervix_primitives::test]
async fn a_connection_refusal_is_sent_while_its_acceptors_data_path_permits_are_held() {
    let transports = MismatchedTransports::bind(TransportOptions::default()).await;
    let executor_b = transports.accepting_executor.clone();
    let (held, admitted) = hold_data_path(&executor_b).await;
    let mut progress = transports.dialing.join_progress();
    // Nothing else dials the accepting node, so these are the only handshakes it sees.
    transports.dial();
    let ended = timeout(
        Duration::from_secs(10),
        progress.wait_for(|progress| *progress != JoinProgress::Joining),
    )
    .await
    .expect("a refusal reaches the dialing node while the acceptor's permits stay held")
    .expect("the dialing transport keeps its join progress")
    .clone();
    assert_eq!(
        ended,
        JoinProgress::Refused(transports.refusal()),
        "the refusal the dialing node read names the accepting node's mismatch and ends its join"
    );
    assert_no_data_path_job(&executor_b, admitted, "the refused handshakes");

    held.release().await;
    transports
        .dialing
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .accepting
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// An ack carries the outcome of a delivery its sender already resolved, and it is small, so a
/// sender whose every data-path permit is held still encodes it at once, and the ack reaches its
/// registrar while the permits stay held.
#[nervix_primitives::test]
async fn an_ack_is_sent_while_its_senders_data_path_permits_are_held() {
    let mut transports = connected_with_options(TransportOptions::default()).await;
    let node_a = transports.transport_a.node_id().clone();
    let ack =
        |ack_id| Envelope::Ack(registration(ack_id, &node_a).resolution(RemoteAckOutcome::Ack));
    transports
        .transport_a
        .send(&transports.node_b, ack(1))
        .await
        .expect("an idle sender sends the first ack");
    let received = timeout(Duration::from_secs(10), transports.incoming_b.recv())
        .await
        .expect("the first ack reaches its registrar before the test deadline")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::Ack(_)));

    let executor_a = transports.transport_a.inner.executor().clone();
    let (held, admitted) = hold_data_path(&executor_a).await;
    timeout(
        Duration::from_secs(10),
        transports.transport_a.send(&transports.node_b, ack(2)),
    )
    .await
    .expect("the ack is sent while the sender's permits stay held")
    .expect("the ack is encoded");
    let received = timeout(Duration::from_secs(10), transports.incoming_b.recv())
        .await
        .expect("the second ack reaches its registrar before the test deadline")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::Ack(_)));
    assert_no_data_path_job(&executor_a, admitted, "the ack");

    held.release().await;
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A relay admission status is the receiver's verdict on an attempt, and it is small, so a receiver
/// whose every data-path permit is held still decodes the query and encodes its answer at once: the
/// sender receives the status while the permits stay held.
#[nervix_primitives::test]
async fn a_relay_status_answer_is_sent_while_its_receivers_data_path_permits_are_held() {
    let transports = connected_with_options(TransportOptions::default()).await;
    every_preconnected_pool_bound(&transports).await;
    // A delivery the receiver never saw has no retained attempt, so the receiver answers that it
    // knows nothing of it.
    let delivery = RelayDelivery {
        channel_incarnation: [9; 16],
        sequence: 0,
    };

    let executor_b = transports.transport_b.inner.executor().clone();
    let (held, admitted) = hold_data_path(&executor_b).await;
    let status = timeout(
        Duration::from_secs(10),
        transports.transport_a.relay_admission_status(
            &transports.node_b,
            delivery,
            nervix_models::RemoteAckTiming::default(),
        ),
    )
    .await
    .expect("the status arrives while the receiver's permits stay held")
    .expect("the status is answered");
    assert_eq!(status, RelayAdmissionStatus::Unknown);
    assert_no_data_path_job(&executor_b, admitted, "the status exchange");

    held.release().await;
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}
