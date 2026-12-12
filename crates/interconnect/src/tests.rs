//! The transport's tests: connection setup, typed requests, duplex and streamed exchanges, relay
//! delivery, pools and quotas, discovery and progress, exercised between in-process transports.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions over the transport's public operations and their limits.
//! - **Depends on.** The transport and its test certificates.
//! - **Must not know.** The runtime or control plane that uses the transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, path::PathBuf, process::Command};

use futures_util::FutureExt as _;
use nervix_execution::{CpuSemaphore, MemoryClass};
use nervix_models::{ParametrizerName, PartitionEpochNumber, RemoteAckOutcome};
use nervix_primitives::{
    sync::{
        Notify, StdArc,
        atomic::{AtomicUsize, Ordering},
        watch,
    },
    time::{Instant, timeout, timeout_at},
    unmodeled::sync::OnceLock,
};
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
    SanType,
};
use tempfile::{TempDir, tempdir};

use super::*;

#[cfg(all(
    unix,
    not(any(feature = "loom", feature = "shuttle", feature = "turmoil"))
))]
mod fips_tls;

/// Counts allocations per thread, so a test can prove that an operation allocates nothing.
#[global_allocator]
static ALLOCATIONS: alloc_count::AllocCounter = alloc_count::AllocCounter(std::alloc::System);

fn tls_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tls/dev")
        .join(name)
}

/// The admission or acknowledgement the first run of `registrar` hands out under `ack_id`.
fn registration(ack_id: u64, registrar: &ClusterNodeName) -> RemoteAckRegistration {
    registration_of_run(ack_id, registrar, 1)
}

/// The admission or acknowledgement run `incarnation` of `registrar` hands out under `ack_id`.
fn registration_of_run(
    ack_id: u64,
    registrar: &ClusterNodeName,
    incarnation: u64,
) -> RemoteAckRegistration {
    RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(
            registrar.clone(),
            ClusterNodeIncarnation::new(incarnation),
        ),
    }
}

pub(crate) fn test_tls() -> TlsConfigBundle {
    static GENERATED: OnceLock<()> = OnceLock::new();
    GENERATED.get_or_init(|| {
        let status = Command::new("bash")
            .arg("scripts/generate_dev_tls.sh")
            .current_dir(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .status()
            .expect("dev TLS generation command should run");
        assert!(status.success(), "dev TLS generation should succeed");
    });
    TlsConfigBundle::from_pem_files(
        tls_path("ca.pem"),
        tls_path("node.pem"),
        tls_path("node-key.pem"),
        TransportClock::system(),
    )
    .expect("test TLS should load")
}

pub(crate) struct TestCertificateAuthority {
    _directory: TempDir,
    certificate: rcgen::Certificate,
    key: KeyPair,
    path: PathBuf,
}

impl TestCertificateAuthority {
    pub(crate) fn new() -> Self {
        let directory = tempdir().expect("test certificate directory should be created");
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
        ];
        let key = KeyPair::generate().expect("test CA key should be generated");
        let certificate = params
            .self_signed(&key)
            .expect("test CA certificate should be generated");
        let path = directory.path().join("ca.pem");
        std::fs::write(&path, certificate.pem()).expect("test CA certificate should be written");
        Self {
            _directory: directory,
            certificate,
            key,
            path,
        }
    }

    pub(crate) fn issue(&self, cluster: &str, node: &ClusterNodeName) -> TlsConfigBundle {
        let mut params = CertificateParams::new(vec!["localhost".to_string()])
            .expect("test endpoint SAN should be valid");
        params.subject_alt_names.push(SanType::URI(
            format!("nervix://cluster/{cluster}/node/{node}")
                .try_into()
                .expect("test identity URI should be valid"),
        ));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate().expect("test node key should be generated");
        let certificate = params
            .signed_by(&key, &self.certificate, &self.key)
            .expect("test node certificate should be signed");
        let certificate_path = self
            ._directory
            .path()
            .join(format!("{node}-certificate.pem"));
        let key_path = self._directory.path().join(format!("{node}-key.pem"));
        std::fs::write(&certificate_path, certificate.pem())
            .expect("test node certificate should be written");
        std::fs::write(&key_path, key.serialize_pem()).expect("test node key should be written");
        TlsConfigBundle::from_pem_files(
            &self.path,
            certificate_path,
            key_path,
            TransportClock::system(),
        )
        .expect("test node TLS identity should load")
    }
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct EchoRequest {
    value: String,
}

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct EchoResponse {
    value: String,
    peer: ClusterNodeName,
    advertised_host: String,
}

impl InterconnectRequest for EchoRequest {
    type Response = EchoResponse;

    const NAME: &'static str = "test_echo";
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BlockingCommandRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BlockingCommandResponse;

impl InterconnectRequest for BlockingCommandRequest {
    type Response = BlockingCommandResponse;

    const NAME: &'static str = "test_blocking_command";
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BlockingBulkRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BlockingBulkResponse;

impl InterconnectRequest for BlockingBulkRequest {
    type Response = BlockingBulkResponse;

    const NAME: &'static str = "test_blocking_bulk";
    const CLASS: PoolClass = PoolClass::Bulk;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct ReplicationRequest {
    wait: bool,
}

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct ReplicationResponse;

impl InterconnectRequest for ReplicationRequest {
    type Response = ReplicationResponse;

    const NAME: &'static str = "test_replication";
    const CLASS: PoolClass = PoolClass::Replication;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct ManagementRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct ManagementResponse;

impl InterconnectRequest for ManagementRequest {
    type Response = ManagementResponse;

    const NAME: &'static str = "test_management";
    const CLASS: PoolClass = PoolClass::Management;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BlockingManagementRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BlockingManagementResponse;

impl InterconnectRequest for BlockingManagementRequest {
    type Response = BlockingManagementResponse;

    const NAME: &'static str = "test_blocking_management";
    const CLASS: PoolClass = PoolClass::Management;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct CancellationRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct CancellationResponse;

impl InterconnectRequest for CancellationRequest {
    type Response = CancellationResponse;

    const NAME: &'static str = "test_cancellation";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Cancellation;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BlockingDiscoveryRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BlockingDiscoveryResponse;

impl InterconnectRequest for BlockingDiscoveryRequest {
    type Response = BlockingDiscoveryResponse;

    const NAME: &'static str = "test_blocking_discovery";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Discovery;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BlockingProgressRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BlockingProgressResponse;

const LIVENESS_QUOTA_EVENT_FAILSAFE_SECONDS: u64 = 30;
const LIVENESS_QUOTA_EVENT_FAILSAFE: Duration =
    Duration::from_secs(LIVENESS_QUOTA_EVENT_FAILSAFE_SECONDS);

impl InterconnectRequest for BlockingProgressRequest {
    type Response = BlockingProgressResponse;

    const NAME: &'static str = "test_blocking_progress";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Progress;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct LivenessRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct LivenessResponse;

impl InterconnectRequest for LivenessRequest {
    type Response = LivenessResponse;

    const NAME: &'static str = "test_liveness";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Liveness;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct HangingRequest;

#[derive(Debug, Archive, Serialize, Deserialize)]
struct HangingResponse;

impl InterconnectRequest for HangingRequest {
    type Response = HangingResponse;

    const NAME: &'static str = "test_hanging";
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct ResourceStreamRequest;

impl InterconnectStreamRequest for ResourceStreamRequest {
    const NAME: &'static str = "test_resource_stream";
    const SUBQUOTA: RequestSubquota = RequestSubquota::Resource;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct SnapshotStreamRequest;

impl InterconnectStreamRequest for SnapshotStreamRequest {
    const NAME: &'static str = "test_snapshot_stream";
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct DeadlineStreamRequest {
    response_delay_ms: u64,
}

impl InterconnectStreamRequest for DeadlineStreamRequest {
    const NAME: &'static str = "test_deadline_stream";
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

pub(crate) struct ConnectedTransports {
    _authority: TestCertificateAuthority,
    pub(crate) transport_a: Transport,
    pub(crate) transport_b: Transport,
    node_a: ClusterNodeName,
    pub(crate) node_b: ClusterNodeName,
    /// The requester's budgets, so a test can fill a class its requests charge.
    executor_a: Executor,
    /// The responder's budgets, so a test can observe what its handlers are holding charged.
    executor_b: Executor,
    _incoming_a: mpsc::Receiver<ReceivedEnvelope>,
    pub(crate) incoming_b: mpsc::Receiver<ReceivedEnvelope>,
}

impl ConnectedTransports {
    /// New credentials for the first transport's own identity, from the fixture's authority.
    pub(crate) fn reissued_tls_a(&self) -> TlsConfigBundle {
        self._authority.issue("test-cluster", &self.node_a)
    }
}

pub(crate) async fn connected_transports() -> ConnectedTransports {
    connected_transports_with_options(TransportOptions::default()).await
}

async fn connected_transports_with_options(options: TransportOptions) -> ConnectedTransports {
    let transports = bound_transports_with_options(options).await;
    transports.transport_a.register_outbound_target(
        transports.node_b.clone(),
        NodeEndpoint::new("localhost", transports.transport_b.local_addr().port()),
    );
    transports
}

pub(crate) async fn bound_transports_with_options(
    options: TransportOptions,
) -> ConnectedTransports {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let node_b = ClusterNodeName::parse("node-b").expect("test node name should be valid");
    let executor_a = Executor::default();
    let (transport_a, incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("test-cluster", node_a.clone()),
        authority.issue("test-cluster", &node_a),
        options.clone(),
        executor_a.clone(),
        test_resolver().await,
    )
    .await
    .expect("first test transport should bind");
    let executor_b = Executor::default();
    let (transport_b, incoming_b) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("test-cluster", node_b.clone()),
        authority.issue("test-cluster", &node_b),
        options,
        executor_b.clone(),
        test_resolver().await,
    )
    .await
    .expect("second test transport should bind");
    let live_nodes = BTreeSet::from([node_a.clone(), node_b.clone()]);
    transport_a.replace_live_nodes(&live_nodes);
    transport_b.replace_live_nodes(&live_nodes);
    ConnectedTransports {
        _authority: authority,
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_a,
        executor_b,
        _incoming_a: incoming_a,
        incoming_b,
    }
}

#[nervix_primitives::test]
async fn send_waits_for_a_target_registered_after_the_operation_starts() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        mut incoming_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    let mut send =
        Box::pin(transport_a.send(&node_b, Envelope::Control(ControlEnvelope::Terminate)));

    assert!(
        send.as_mut().now_or_never().is_none(),
        "send should await the transport's target notification"
    );
    transport_a.register_outbound_target(
        node_b.clone(),
        NodeEndpoint::new("localhost", transport_b.local_addr().port()),
    );

    send.await.expect("control delivery should succeed");
    let received = incoming_b
        .recv()
        .now_or_never()
        .expect("the control is queued before the successful response")
        .expect("the peer's incoming queue should remain open");
    assert!(matches!(
        received.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A control that finds the peer's application queue full waits for room instead of being
/// refused: it is delivered, and its send succeeds, once the application takes the one before it.
#[nervix_primitives::test]
async fn a_control_waits_for_room_in_the_peers_full_application_queue() {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        mut incoming_b,
        ..
    } = connected_transports_with_options(options).await;
    transport_a
        .send(&node_b, Envelope::Control(ControlEnvelope::Terminate))
        .await
        .expect("the first control fills the peer's application queue");
    let mut second =
        Box::pin(transport_a.send(&node_b, Envelope::Control(ControlEnvelope::Terminate)));
    assert!(
        timeout(Duration::from_millis(500), second.as_mut())
            .await
            .is_err(),
        "a control must wait while the peer's application queue is full, not be refused"
    );

    for _ in 0..2 {
        let received = timeout(Duration::from_secs(2), incoming_b.recv())
            .await
            .expect("each control should reach the application")
            .expect("the peer's incoming queue should remain open");
        assert!(matches!(
            received.envelope,
            Envelope::Control(ControlEnvelope::Terminate)
        ));
    }
    timeout(Duration::from_secs(2), second)
        .await
        .expect("the waiting control should finish once the application took the first")
        .expect("the waiting control should be delivered");

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A control waiting for room in the peer's full application queue stops waiting once its sender
/// gives up and resets the stream: it holds no place, and the next control takes the room the
/// application frees.
#[nervix_primitives::test]
async fn a_control_whose_sender_resets_its_stream_stops_waiting_for_the_full_queue() {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        mut incoming_b,
        ..
    } = connected_transports_with_options(options).await;
    transport_a
        .send(&node_b, Envelope::Control(ControlEnvelope::Terminate))
        .await
        .expect("the first control fills the peer's application queue");
    let abandoned = timeout(
        Duration::from_millis(500),
        transport_a.send(&node_b, Envelope::Control(ControlEnvelope::Terminate)),
    )
    .await;
    assert!(
        abandoned.is_err(),
        "the second control must still be waiting when its sender gives up"
    );
    // Dropping the send resets its stream, and the reset reaches the peer asynchronously. Room
    // freed before it arrives goes to the waiting control, as it would to any waiter, so the
    // application frees room only after the reset had time to arrive over loopback.
    nervix_primitives::time::sleep(Duration::from_millis(500)).await;

    let first = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the first control should reach the application")
        .expect("the peer's incoming queue should remain open");
    assert!(matches!(
        first.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));
    assert!(
        timeout(Duration::from_millis(500), incoming_b.recv())
            .await
            .is_err(),
        "a control whose sender reset its stream must not be delivered"
    );

    let next = Envelope::Control(ControlEnvelope::Terminate);
    timeout(Duration::from_secs(2), transport_a.send(&node_b, next))
        .await
        .expect("the next control should find the room the application freed")
        .expect("the next control should be delivered");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the next control should reach the application")
        .expect("the peer's incoming queue should remain open");
    assert!(matches!(
        received.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));
    assert!(
        timeout(Duration::from_millis(500), incoming_b.recv())
            .await
            .is_err(),
        "only the next control is delivered, never the abandoned one"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[test]
fn invalid_transport_options_report_the_failed_contract() {
    let cases = [
        (
            "incoming_queue_capacity",
            TransportOptions {
                incoming_queue_capacity: 0,
                ..TransportOptions::default()
            },
        ),
        (
            "HTTP/2 windows",
            TransportOptions {
                initial_stream_window_bytes: 0,
                ..TransportOptions::default()
            },
        ),
        (
            "transport deadlines",
            TransportOptions {
                connection_setup_timeout: Duration::ZERO,
                ..TransportOptions::default()
            },
        ),
        (
            "max_reconnect_backoff",
            TransportOptions {
                max_reconnect_backoff: Duration::ZERO,
                ..TransportOptions::default()
            },
        ),
    ];
    for (contract, options) in cases {
        let error = options
            .validate()
            .expect_err("invalid options must be refused");
        let TransportError::InvalidOptions { reason } = error.current_context() else {
            panic!("wrong failure class: {error:?}");
        };
        assert!(reason.contains(contract), "{reason}");
    }
}

#[nervix_primitives::test]
async fn one_way_control_send_refuses_a_typed_request() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let error = transport_a
        .send(
            &node_b,
            Envelope::Control(ControlEnvelope::Request(RequestEnvelope {
                class: PoolClass::Management,
                request: "test_echo".to_string(),
                payload: Vec::new(),
            })),
        )
        .await
        .expect_err("typed requests require the request protocol");
    assert!(matches!(
        error.current_context(),
        TransportError::Decode(reason)
            if reason.contains("typed request envelopes cannot be sent as one-way controls")
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[test]
fn relay_acknowledgements_use_the_management_pool() {
    let registrar = ClusterNodeName::parse("node-a").assured("the fixture node name is valid");
    let envelope = Envelope::Ack(registration(1, &registrar).resolution(RemoteAckOutcome::Ack));

    assert_eq!(envelope.pool_class(), PoolClass::Management);
}

#[nervix_primitives::test]
async fn connection_binding_drives_response_flow_control() {
    let options = TransportOptions {
        initial_stream_window_bytes: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports_with_options(options).await;

    timeout(Duration::from_secs(2), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if transport_a.is_connected_to(&node_b) {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("binding responses should advance beyond the one-byte stream window");

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn rejected_tls_replacement_keeps_the_previous_identity_usable() {
    let ConnectedTransports {
        _authority: authority,
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let error = transport_a
        .replace_tls(authority.issue("another-cluster", &node_a))
        .await
        .expect_err("a replacement certificate for another cluster must be rejected");
    assert!(matches!(
        error.current_context(),
        TransportError::InvalidHandshake(_)
    ));
    assert!(error.contains::<TlsConfigError>());

    transport_a
        .send(&node_b, Envelope::Control(ControlEnvelope::Terminate))
        .await
        .expect("the original certificate must still authenticate the transport");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the peer should receive the control message")
        .expect("the peer should remain available");
    assert!(matches!(
        received.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

mod coordination;
mod one_way_control;
mod relay_body_queue;
mod relay_grant_capacity;
mod relay_owners;
mod relay_send_progress;
pub(crate) mod resolver;
mod stream_opening;

use resolver::{localhost_identity, test_resolver};

mod lease;
mod receive_window;
mod request_streams;

#[nervix_primitives::test]
async fn resource_streams_leave_the_reserved_snapshot_slot_responsive() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let release = watch::channel(false).0;
    let resource_executor = Executor::default();
    transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>({
            let release = release.clone();
            move |_context, _request| {
                let mut release = release.subscribe();
                let executor = resource_executor.clone();
                async move {
                    let chunk = executor
                        .charge_owned(MemoryClass::Bulk, b"resource".to_vec())
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    let chunks = futures_util::stream::once(async move {
                        if !*release.borrow() {
                            release
                                .changed()
                                .await
                                .expect("the release sender lives through the test");
                        }
                        Ok(chunk)
                    });
                    Ok(StreamingResponse::new(8, chunks))
                }
            }
        })
        .expect("resource stream handler should register");
    let snapshot_executor = Executor::default();
    transport_b
        .register_stream_handler::<SnapshotStreamRequest, _, _>(move |_context, _request| {
            let executor = snapshot_executor.clone();
            async move {
                let chunk = executor
                    .charge_owned(MemoryClass::Bulk, b"snapshot".to_vec())
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    8,
                    futures_util::stream::iter([Ok(chunk)]),
                ))
            }
        })
        .expect("snapshot stream handler should register");
    timeout(Duration::from_secs(5), async {
        while !transport_a.is_connected_to(&node_b) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the target should become ready");

    let mut first = transport_a
        .request_stream(&node_b, ResourceStreamRequest)
        .await
        .expect("first resource stream should open");
    let mut second = transport_a
        .request_stream(&node_b, ResourceStreamRequest)
        .await
        .expect("second resource stream should open");
    let mut snapshot = timeout(
        Duration::from_secs(1),
        transport_a.request_stream(&node_b, SnapshotStreamRequest),
    )
    .await
    .expect("resource streams must not occupy the snapshot slot")
    .expect("snapshot stream should open");
    let snapshot_chunk = snapshot
        .next_chunk()
        .await
        .expect("snapshot chunk should be readable")
        .expect("snapshot stream should contain one chunk");
    assert_eq!(snapshot_chunk.as_ref(), b"snapshot");
    assert!(
        snapshot
            .next_chunk()
            .await
            .expect("snapshot completion should be readable")
            .is_none()
    );

    release.send_replace(true);
    for resource in [&mut first, &mut second] {
        let chunk = resource
            .next_chunk()
            .await
            .expect("resource chunk should be readable")
            .expect("resource stream should contain one chunk");
        assert_eq!(chunk.as_ref(), b"resource");
        assert!(
            resource
                .next_chunk()
                .await
                .expect("resource completion should be readable")
                .is_none()
        );
    }

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A quiesced cut publishes new checkpoint revisions, and a replica catching up a state above the
/// bulk budget then holds the one Snapshot stream toward that state's owner for as long as the
/// transfer takes. The coordinator's section fetch to the same owner must not wait behind it.
#[nervix_primitives::test]
async fn a_held_snapshot_stream_leaves_a_backup_section_fetch_its_own_slot() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let release = watch::channel(false).0;
    let snapshot_executor = Executor::default();
    transport_b
        .register_stream_handler::<SnapshotStreamRequest, _, _>({
            let release = release.clone();
            move |_context, _request| {
                let mut release = release.subscribe();
                let executor = snapshot_executor.clone();
                async move {
                    let chunk = executor
                        .charge_owned(MemoryClass::Bulk, b"snapshot".to_vec())
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    let chunks = futures_util::stream::once(async move {
                        if !*release.borrow() {
                            release
                                .changed()
                                .await
                                .expect("the release sender lives through the test");
                        }
                        Ok(chunk)
                    });
                    Ok(StreamingResponse::new(8, chunks))
                }
            }
        })
        .expect("snapshot stream handler should register");
    let section_executor = Executor::default();
    transport_b
        .register_stream_handler::<backup::FetchCapturedSection, _, _>(move |_context, _request| {
            let executor = section_executor.clone();
            async move {
                let chunk = executor
                    .charge_owned(MemoryClass::Bulk, b"section".to_vec())
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    7,
                    futures_util::stream::iter([Ok(chunk)]),
                ))
            }
        })
        .expect("section stream handler should register");
    timeout(Duration::from_secs(5), async {
        while !transport_a.is_connected_to(&node_b) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the target should become ready");

    let mut snapshot = transport_a
        .request_stream(&node_b, SnapshotStreamRequest)
        .await
        .expect("the snapshot stream should open and hold its slot until released");
    let coordination = transport_a
        .next_coordination_identity()
        .expect("the coordinator should allocate an identity");
    // No external deadline: a fetch that waited for the held Snapshot slot would fail at its own
    // opening deadline instead of opening.
    let mut section = transport_a
        .request_stream(
            &node_b,
            backup::FetchCapturedSection {
                coordination,
                domain: DomainName::parse("default").expect("test domain should be valid"),
                path: "domains/default/state/section".to_string(),
            },
        )
        .await
        .expect("a held snapshot stream must not occupy the section fetch's slot");
    let section_chunk = section
        .next_chunk()
        .await
        .expect("the section chunk should be readable")
        .expect("the section stream should contain one chunk");
    assert_eq!(section_chunk.as_ref(), b"section");
    assert!(
        section
            .next_chunk()
            .await
            .expect("the section completion should be readable")
            .is_none()
    );

    release.send_replace(true);
    let snapshot_chunk = snapshot
        .next_chunk()
        .await
        .expect("the snapshot chunk should be readable")
        .expect("the snapshot stream should contain one chunk");
    assert_eq!(snapshot_chunk.as_ref(), b"snapshot");
    assert!(
        snapshot
            .next_chunk()
            .await
            .expect("the snapshot completion should be readable")
            .is_none()
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn streamed_response_reports_a_producer_failure_to_the_reader() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let release = StdArc::new(Notify::new());
    transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>({
            let release = StdArc::clone(&release);
            move |_context, _request| {
                let release = StdArc::clone(&release);
                async move {
                    Ok(StreamingResponse::new(
                        1,
                        futures_util::stream::once(async move {
                            release.notified().await;
                            Err(StreamHandlerError::with_cause(Report::new(
                                io::Error::other("resource read failed"),
                            )))
                        }),
                    ))
                }
            }
        })
        .expect("resource stream handler should register");
    let mut response = transport_a
        .request_stream(&node_b, ResourceStreamRequest)
        .await
        .expect("response headers should arrive before producer failure");
    release.notify_one();
    let error = timeout(Duration::from_secs(2), response.next_chunk())
        .await
        .expect("the failed producer should reset the response promptly")
        .expect_err("the reader must observe a failed stream");
    assert!(matches!(
        error.current_context(),
        RequestError::Stream { .. }
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn rejected_stream_opening_retains_the_transport_cause() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>(|_context, _request| async {
            Err::<StreamingResponse, _>(StreamHandlerError::with_cause(
                Report::new(io::Error::other("stream source unavailable"))
                    .change_context(io::Error::other("opening the stream producer failed")),
            ))
        })
        .expect("resource stream handler should register");
    timeout(Duration::from_secs(5), async {
        while !transport_a.is_connected_to(&node_b) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the target should become ready");

    let Err(error) = transport_a
        .request_stream(&node_b, ResourceStreamRequest)
        .await
    else {
        panic!("a rejected opening must fail before returning a stream");
    };
    assert!(matches!(
        error.current_context(),
        RequestError::Stream { .. }
    ));
    assert!(error.contains::<TransportError>());
    assert!(!error.contains::<RemoteOperationFailureKind>());
    let Some(TransportError::RemoteRejected { message, .. }) =
        error.downcast_ref::<TransportError>()
    else {
        panic!("the refused opening retains its remote diagnostic");
    };
    assert!(
        message.contains("stream source unavailable"),
        "the reporting boundary preserves the stream handler's underlying cause: {message}",
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn queued_replication_request_wakes_when_the_stream_slot_is_released() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let started = StdArc::new(Notify::new());
    let release = StdArc::new(Notify::new());
    transport_b
        .register_handler::<ReplicationRequest, _, _>({
            let started = StdArc::clone(&started);
            let release = StdArc::clone(&release);
            move |_context, request| {
                let started = StdArc::clone(&started);
                let release = StdArc::clone(&release);
                async move {
                    if request.wait {
                        started.notify_one();
                        release.notified().await;
                    }
                    ReplicationResponse
                }
            }
        })
        .expect("replication handler should register");
    timeout(Duration::from_secs(5), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if transport_a.is_connected_to(&node_b) {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the target should become ready");

    let first_requester = transport_a.clone();
    let first_target = node_b.clone();
    let first = nervix_primitives::task::spawn(async move {
        first_requester
            .request(&first_target, ReplicationRequest { wait: true })
            .await
    });
    timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("the first replication request should hold the only stream slot");

    let second_requester = transport_a.clone();
    let second_target = node_b.clone();
    let second_started = StdArc::new(Notify::new());
    let second_started_in_task = StdArc::clone(&second_started);
    let second = nervix_primitives::task::spawn(async move {
        second_started_in_task.notify_one();
        second_requester
            .request(&second_target, ReplicationRequest { wait: false })
            .await
    });
    second_started.notified().await;
    nervix_primitives::task::yield_now().await;
    release.notify_one();

    timeout(Duration::from_secs(2), async {
        first
            .await
            .expect("first replication request task should join")
            .expect("first replication request should succeed");
        second
            .await
            .expect("second replication request task should join")
            .expect("queued replication request should wake and succeed");
    })
    .await
    .expect("queued replication work should advance without connection churn");

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A branch placement may hold a command stream until its owner sends a complete table. That
/// table's follower must still be able to request a page when every command stream is occupied.
#[nervix_primitives::test]
async fn branch_table_page_fetch_advances_with_all_command_streams_occupied() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let started = StdArc::new(AtomicUsize::new(0));
    let (release, release_rx) = watch::channel(false);
    transport_b
        .register_handler::<BlockingCommandRequest, _, _>({
            let started = StdArc::clone(&started);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                let mut release_rx = release_rx.clone();
                async move {
                    started.fetch_add(1, Ordering::AcqRel);
                    release_rx
                        .wait_for(|released| *released)
                        .await
                        .expect("test release sender should remain open");
                    BlockingCommandResponse
                }
            }
        })
        .expect("blocking command handler should register");
    transport_b
        .register_handler::<BranchTablePageRequest, _, _>(|_context, _request| async move {
            BranchOwnershipResponse {
                result: Ok(BranchOwnershipAnswer::Table {
                    version: 1,
                    total: 0,
                    entries: Vec::new(),
                }),
            }
        })
        .expect("branch page handler should register");

    let mut blocked = Vec::new();
    for _ in 0..connection::stream_slots::COMMANDS_SHARED_STREAMS {
        let requester = transport_a.clone();
        let target = node_b.clone();
        blocked.push(nervix_primitives::task::spawn(async move {
            requester.request(&target, BlockingCommandRequest).await
        }));
    }
    timeout(Duration::from_secs(10), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if started.load(Ordering::Acquire) == connection::stream_slots::COMMANDS_SHARED_STREAMS
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("all command streams should become occupied");

    let request = BranchTablePageRequest {
        subject: BranchPartitionSubject {
            domain: DomainName::parse("test").expect("valid domain"),
            parametrizer: ParametrizerName::parse("tenants").expect("valid parametrizer"),
            unit: Unit::SINGLE,
            epoch: PartitionEpochNumber::FIRST,
        },
        version: Some(1),
        offset: 0,
    };
    let response = timeout(
        Duration::from_secs(5),
        transport_a.request(&node_b, request),
    )
    .await
    .expect("branch page request should not wait for a command stream")
    .expect("branch page request should succeed");
    assert!(matches!(
        response.result,
        Ok(BranchOwnershipAnswer::Table {
            version: 1,
            total: 0,
            entries
        }) if entries.is_empty()
    ));

    release.send_replace(true);
    for request in blocked {
        assert_eq!(
            request
                .await
                .expect("blocking command request should join")
                .expect("blocking command request should finish after release"),
            BlockingCommandResponse
        );
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn bulk_work_does_not_block_the_management_pool() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let started = StdArc::new(Notify::new());
    let release = StdArc::new(Notify::new());
    transport_b
        .register_handler::<BlockingBulkRequest, _, _>({
            let started = StdArc::clone(&started);
            let release = StdArc::clone(&release);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                let release = StdArc::clone(&release);
                async move {
                    started.notify_one();
                    release.notified().await;
                    BlockingBulkResponse
                }
            }
        })
        .expect("bulk handler should register");
    transport_b
        .register_handler::<ManagementRequest, _, _>(|_context, _request| async move {
            ManagementResponse
        })
        .expect("management handler should register");

    let requester = transport_a.clone();
    let bulk_target = node_b.clone();
    let bulk = nervix_primitives::task::spawn(async move {
        requester.request(&bulk_target, BlockingBulkRequest).await
    });
    timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("bulk handler should start");
    let management = timeout(
        Duration::from_secs(2),
        transport_a.request(&node_b, ManagementRequest),
    )
    .await
    .expect("management request should not wait for bulk work")
    .expect("management request should succeed");
    assert_eq!(management, ManagementResponse);
    release.notify_one();
    assert_eq!(
        bulk.await
            .expect("bulk request task should join")
            .expect("bulk request should succeed"),
        BlockingBulkResponse
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn slow_management_work_cannot_consume_cancellation_streams() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let started = StdArc::new(AtomicUsize::new(0));
    let (release, release_rx) = watch::channel(false);
    transport_b
        .register_handler::<BlockingManagementRequest, _, _>({
            let started = StdArc::clone(&started);
            let release_rx = release_rx.clone();
            move |_context, _request| {
                let started = StdArc::clone(&started);
                let mut release_rx = release_rx.clone();
                async move {
                    started.fetch_add(1, Ordering::AcqRel);
                    release_rx
                        .wait_for(|released| *released)
                        .await
                        .expect("test release sender should remain open");
                    BlockingManagementResponse
                }
            }
        })
        .expect("blocking management handler should register");
    transport_b
        .register_handler::<CancellationRequest, _, _>(|_context, _request| async move {
            CancellationResponse
        })
        .expect("cancellation handler should register");

    let mut blocked = Vec::new();
    for _ in 0..connection::stream_slots::MANAGEMENT_SHARED_STREAMS {
        let requester = transport_a.clone();
        let target = node_b.clone();
        blocked.push(nervix_primitives::task::spawn(async move {
            requester.request(&target, BlockingManagementRequest).await
        }));
    }
    timeout(Duration::from_secs(2), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if started.load(Ordering::Acquire)
                == connection::stream_slots::MANAGEMENT_SHARED_STREAMS
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("all shared management streams should become occupied");

    assert_eq!(
        timeout(
            Duration::from_secs(2),
            transport_a.request(&node_b, CancellationRequest),
        )
        .await
        .expect("cancellation must retain a physical management stream")
        .expect("cancellation request should succeed"),
        CancellationResponse
    );

    release.send_replace(true);
    for request in blocked {
        request
            .await
            .expect("blocking management request should join")
            .expect("blocking management request should finish after release");
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Twice as many cancellations to one peer as its connection has cancellation streams are all
/// admitted: those beyond the streams wait for one until their deadline and succeed once the first
/// ones resolve, instead of being refused as busy by a count of their own.
#[nervix_primitives::test]
async fn cancellations_beyond_a_connections_streams_wait_for_one_instead_of_being_refused() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let started = StdArc::new(AtomicUsize::new(0));
    let (release, release_rx) = watch::channel(false);
    transport_b
        .register_handler::<CancellationRequest, _, _>({
            let started = StdArc::clone(&started);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                let mut release_rx = release_rx.clone();
                async move {
                    started.fetch_add(1, Ordering::AcqRel);
                    release_rx
                        .wait_for(|released| *released)
                        .await
                        .expect("test release sender should remain open");
                    CancellationResponse
                }
            }
        })
        .expect("cancellation handler should register");

    let streams = connection::stream_slots::MANAGEMENT_CANCELLATION_STREAMS;
    let mut cancellations = Vec::new();
    for _ in 0..streams.checked_mul(2).expect("the stream count doubles") {
        let requester = transport_a.clone();
        let target = node_b.clone();
        cancellations.push(nervix_primitives::task::spawn(async move {
            requester.request(&target, CancellationRequest).await
        }));
    }
    timeout(Duration::from_secs(2), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if started.load(Ordering::Acquire) == streams {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("every cancellation stream of the connection should become occupied");

    release.send_replace(true);
    for cancellation in cancellations {
        assert_eq!(
            cancellation
                .await
                .expect("cancellation request task should join")
                .expect("every cancellation should succeed, the ones that waited included"),
            CancellationResponse
        );
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Requests without a reserved kind are admitted however many are in flight: with the incoming
/// queue declared at a single place and a request to the peer still unresolved, the next ones to
/// that peer wait for its connection's streams and succeed, instead of being refused as busy.
#[nervix_primitives::test]
async fn requests_without_a_reserved_kind_wait_for_their_peers_streams_instead_of_being_refused() {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports_with_options(options).await;
    let started = StdArc::new(AtomicUsize::new(0));
    let (release, release_rx) = watch::channel(false);
    transport_b
        .register_handler::<BlockingManagementRequest, _, _>({
            let started = StdArc::clone(&started);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                let mut release_rx = release_rx.clone();
                async move {
                    started.fetch_add(1, Ordering::AcqRel);
                    release_rx
                        .wait_for(|released| *released)
                        .await
                        .expect("test release sender should remain open");
                    BlockingManagementResponse
                }
            }
        })
        .expect("blocking management handler should register");
    transport_b
        .register_handler::<ManagementRequest, _, _>(|_context, _request| async move {
            ManagementResponse
        })
        .expect("management handler should register");

    let blocked = {
        let requester = transport_a.clone();
        let target = node_b.clone();
        nervix_primitives::task::spawn(async move {
            requester.request(&target, BlockingManagementRequest).await
        })
    };
    timeout(Duration::from_secs(2), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if started.load(Ordering::Acquire) == 1 {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the first request should reach its handler");

    let next = timeout(
        Duration::from_secs(2),
        transport_a.request(&node_b, ManagementRequest),
    )
    .await
    .expect("a request beyond the declared queue must not wait for the unresolved one")
    .expect("a request beyond the declared queue must be admitted, not refused as busy");
    assert_eq!(next, ManagementResponse);

    release.send_replace(true);
    assert_eq!(
        blocked
            .await
            .expect("blocked request task should join")
            .expect("the blocked request should succeed once released"),
        BlockingManagementResponse
    );
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

mod duplex;

mod progress;
mod tls_policy;

/// Discovery beyond the discovery streams of a connection waits for one of them instead of being
/// refused, even with the incoming queue at a single place, and never takes the management streams
/// other requests use meanwhile.
#[nervix_primitives::test]
async fn discovery_beyond_its_streams_waits_and_never_crowds_out_management_requests() {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports_with_options(options).await;
    let started = StdArc::new(AtomicUsize::new(0));
    let (release, release_rx) = watch::channel(false);
    transport_b
        .register_handler::<BlockingDiscoveryRequest, _, _>({
            let started = StdArc::clone(&started);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                let mut release_rx = release_rx.clone();
                async move {
                    started.fetch_add(1, Ordering::AcqRel);
                    release_rx
                        .wait_for(|released| *released)
                        .await
                        .expect("test release sender should remain open");
                    BlockingDiscoveryResponse
                }
            }
        })
        .expect("discovery handler should register");
    transport_b
        .register_handler::<ManagementRequest, _, _>(|_context, _request| async move {
            ManagementResponse
        })
        .expect("management handler should register");

    let mut discoveries = Vec::new();
    for _ in 0..=connection::stream_slots::MANAGEMENT_DISCOVERY_STREAMS {
        let requester = transport_a.clone();
        let target = node_b.clone();
        discoveries.push(nervix_primitives::task::spawn(async move {
            requester.request(&target, BlockingDiscoveryRequest).await
        }));
    }
    timeout(Duration::from_secs(2), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if started.load(Ordering::Acquire)
                == connection::stream_slots::MANAGEMENT_DISCOVERY_STREAMS
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("every discovery stream of the connection should become occupied");

    let management = timeout(
        Duration::from_secs(2),
        transport_a.request(&node_b, ManagementRequest),
    )
    .await
    .expect("busy discovery streams must leave the management streams to other requests")
    .expect("the management request should succeed");
    assert_eq!(management, ManagementResponse);

    release.send_replace(true);
    for discovery in discoveries {
        assert_eq!(
            discovery
                .await
                .expect("discovery request task should join")
                .expect("every discovery request should succeed, the one that waited included"),
            BlockingDiscoveryResponse
        );
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn relay_terminal_capacity_is_held_until_the_application_finishes() {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: mut incoming_a,
        mut incoming_b,
        ..
    } = connected_transports_with_options(options).await;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );
    let payload = |ack_id, sequence, registrar| RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [1; 16],
            sequence,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(ack_id, &registrar)),
    };

    let error = transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(payload(0, 0, node_b.clone())),
        )
        .await
        .expect_err("the authenticated sender must own the declared admission reply");
    assert!(matches!(
        error.current_context(),
        TransportError::RelayGrantRefused(RelayGrantRefusal::ForeignRegistrar)
    ));
    // Admission progress shares the sender's bounded application queue. Keep one update queued
    // so terminal delivery cannot assume the application has consumed every progress frame.
    transport_b
        .send(
            &node_a,
            Envelope::Ack(registration(1, &node_a).resolution(RemoteAckOutcome::Alive)),
        )
        .await
        .expect("admission progress should enter the sender application queue");
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(payload(1, 0, node_a.clone())),
        )
        .await
        .expect("the first relay should consume the sole terminal slot");
    let first = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the first relay should enter the application queue")
        .expect("the application queue should remain open");

    let error = transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(payload(2, 1, node_a.clone())),
        )
        .await
        .expect_err("a second grant must wait until the first terminal outcome is sent");
    let TransportError::RelayGrantRefused(refusal) = error.current_context() else {
        panic!("the receiver answers the second grant with a typed refusal: {error:?}");
    };
    // The channel's first batch is still unadmitted while the application holds it, so the
    // channel is busy before any other capacity is consulted; either way the refusal is temporary.
    assert_eq!(*refusal, RelayGrantRefusal::ChannelBusy);
    assert!(refusal.is_capacity());

    drop(first);
    let terminal = timeout(Duration::from_secs(2), async {
        loop {
            let received = incoming_a
                .recv()
                .await
                .expect("the sender application queue should remain open");
            if let Envelope::Ack(resolution) = &received.envelope
                && resolution.outcome.is_progress()
            {
                assert_eq!(resolution.registration, registration(1, &node_a));
                continue;
            }
            break received.envelope;
        }
    });
    let (sent, terminal) = futures_util::future::join(
        transport_b.send(
            &node_a,
            Envelope::Ack(registration(1, &node_a).resolution(RemoteAckOutcome::Ack)),
        ),
        terminal,
    )
    .await;
    sent.expect("the first relay terminal outcome should be sent");
    assert_eq!(
        terminal.expect("the terminal outcome should enter the sender application queue"),
        Envelope::Ack(registration(1, &node_a).resolution(RemoteAckOutcome::Ack))
    );
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(payload(2, 1, node_a.clone())),
        )
        .await
        .expect("the next relay grant should fit after the terminal outcome");

    timeout(Duration::from_secs(1), async {
        transport_a.shutdown(crate::test_teardown_ceiling()).await;
        transport_b.shutdown(crate::test_teardown_ceiling()).await;
    })
    .await
    .expect("redeemed grant expiry work should not delay transport shutdown");
}

/// A receiver retires an admitted relay once the delivery of its terminal outcome returns, while
/// its sender continues the relay's channel as soon as that outcome reaches the sender's
/// application. The channel's next relay can therefore ask for its grant before the receiver sees
/// that delivery return, as a loaded receiver does. It takes the channel's next position, with the
/// only queue item and terminal capacity the admitted relay held, and the channel keeps its order.
#[nervix_primitives::test]
async fn the_next_relay_on_a_channel_is_granted_before_the_outcome_of_the_one_before_returns() {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: mut incoming_a,
        mut incoming_b,
        ..
    } = connected_transports_with_options(options).await;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );
    let payload = |ack_id, sequence| RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [24; 16],
            sequence,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(ack_id, &node_a)),
    };

    transport_a
        .send(&node_b, Envelope::RelayPayload(payload(61, 0)))
        .await
        .expect("the first relay should reach the receiver");
    let first = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the first relay should enter the receiver application queue")
        .expect("the receiver application queue should remain open");
    assert_eq!(
        first
            .relay_admission
            .as_ref()
            .expect("a relay body carries its reserved admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );

    // The receiver delivers the first relay's terminal outcome, and that delivery is polled only
    // until the sender's application holds the outcome, so the receiver has not seen it return.
    let first_outcome = registration(61, &node_a).resolution(RemoteAckOutcome::Ack);
    let mut first_delivery =
        std::pin::pin!(transport_b.send(&node_a, Envelope::Ack(first_outcome.clone())));
    let delivered = nervix_primitives::select! {
        biased;
        envelope = next_non_progress_envelope(&mut incoming_a) => envelope,
        returned = first_delivery.as_mut() => panic!(
            "an outcome's delivery returns only after the sender's application queue holds it: \
             {returned:?}"
        ),
    };
    assert_eq!(delivered, Envelope::Ack(first_outcome));

    transport_a
        .send(&node_b, Envelope::RelayPayload(payload(62, 1)))
        .await
        .expect("the channel's next relay should take its position");
    let second = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the next relay should enter the receiver application queue")
        .expect("the receiver application queue should remain open");
    let Envelope::RelayPayload(received) = &second.envelope else {
        panic!("the receiver application takes the next relay's payload");
    };
    assert_eq!(
        received.delivery,
        RelayDelivery {
            channel_incarnation: [24; 16],
            sequence: 1,
        }
    );
    assert_eq!(
        second
            .relay_admission
            .as_ref()
            .expect("a relay body carries its reserved admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );

    first_delivery
        .await
        .expect("the first relay's terminal outcome should be delivered");
    let second_outcome = registration(62, &node_a).resolution(RemoteAckOutcome::Ack);
    let (sent, delivered) = futures_util::future::join(
        transport_b.send(&node_a, Envelope::Ack(second_outcome.clone())),
        next_non_progress_envelope(&mut incoming_a),
    )
    .await;
    sent.expect("the next relay's terminal outcome should be delivered");
    assert_eq!(delivered, Envelope::Ack(second_outcome));
    transport_a
        .send(&node_b, Envelope::RelayPayload(payload(63, 2)))
        .await
        .expect("the channel continues after the next relay retires");

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A relay grant for a position its channel has not reached is refused out of order, a permanent
/// refusal, and leaves the channel's next position to be granted.
#[nervix_primitives::test]
async fn a_relay_grant_that_skips_its_channels_next_position_is_refused_out_of_order() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let payload = |ack_id, sequence| RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [25; 16],
            sequence,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(ack_id, &node_a)),
    };

    transport_a
        .send(&node_b, Envelope::RelayPayload(payload(71, 0)))
        .await
        .expect("the channel's first relay should reach the receiver");
    let first = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the first relay should enter the receiver application queue")
        .expect("the receiver application queue should remain open");
    assert_eq!(
        first
            .relay_admission
            .as_ref()
            .expect("a relay body carries its reserved admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );

    let error = transport_a
        .send(&node_b, Envelope::RelayPayload(payload(72, 2)))
        .await
        .expect_err("a grant that skips its channel's next position is refused");
    let TransportError::RelayGrantRefused(refusal) = error.current_context() else {
        panic!("the receiver answers a skipped position with a typed refusal: {error:?}");
    };
    assert_eq!(*refusal, RelayGrantRefusal::OutOfOrder);
    assert!(!refusal.is_capacity());

    transport_a
        .send(&node_b, Envelope::RelayPayload(payload(73, 1)))
        .await
        .expect("the channel's next position is still granted");

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A grant the receiver's relay budget has no room for waits for that room instead of being refused
/// for capacity, and the delivery is granted and received once the room returns. Neither end
/// counts a capacity refusal.
#[nervix_primitives::test]
async fn a_grant_the_relay_budget_has_no_room_for_waits_and_is_granted_once_room_returns() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [3; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(1, &node_a)),
    };
    let relay_memory = executor_b.memory(MemoryClass::Relay);
    let room_for_no_grant = executor_b.limits().relay_scratch_bytes.as_u64();
    let room = relay_memory
        .capacity_bytes
        .checked_sub(relay_memory.reserved_bytes)
        .expect("a budget never reserves more than its capacity");
    let filled = room
        .checked_sub(room_for_no_grant)
        .expect("an idle receiver has more room than one operation's scratch");
    let occupied = executor_b
        .try_reserve(MemoryClass::Relay, filled)
        .expect("an idle receiver's relay budget takes the fill");
    let refused = |snapshot: TransportSnapshot, direction: ConnectionDirection| {
        snapshot.counters.relay_grant_refusals[direction.index()][RelayGrantRefusal::Memory.index()]
    };

    let sender = transport_a.clone();
    let sending = nervix_primitives::task::spawn(async move {
        sender.send(&node_b, Envelope::RelayPayload(payload)).await
    });
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "a receiver without room for the grant holds it back instead of refusing it"
    );

    drop(occupied);
    sending
        .await
        .expect("the sending task is joined")
        .expect("the delivery is granted once the receiver has room");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    assert_eq!(
        refused(transport_b.snapshot(), ConnectionDirection::Inbound),
        0,
        "the receiver refused no grant for capacity"
    );
    assert_eq!(
        refused(transport_a.snapshot(), ConnectionDirection::Outbound),
        0,
        "the sender was refused no grant for capacity"
    );
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[test]
fn each_relay_grant_refusal_counts_under_its_own_reason_and_fails_a_request_by_its_class() {
    use strum::{EnumCount as _, IntoEnumIterator as _};

    let observations = observation::TransportObservations::default();
    for refusal in RelayGrantRefusal::iter() {
        observations.relay_grant_refused(ConnectionDirection::Inbound, refusal);
    }
    let counters = observations.counters();
    let inbound = counters.relay_grant_refusals[ConnectionDirection::Inbound.index()];
    let outbound = counters.relay_grant_refusals[ConnectionDirection::Outbound.index()];
    assert_eq!(
        inbound,
        [1; RelayGrantRefusal::COUNT],
        "every refusal reason has a counter of its own"
    );
    assert_eq!(outbound, [0; RelayGrantRefusal::COUNT]);

    for refusal in RelayGrantRefusal::iter() {
        let class = StreamResetReason::of(&TransportError::RelayGrantRefused(refusal));
        let expected = match refusal {
            RelayGrantRefusal::Memory
            | RelayGrantRefusal::QueueItem
            | RelayGrantRefusal::TerminalOutcome
            | RelayGrantRefusal::ChannelBusy => StreamResetReason::Capacity,
            RelayGrantRefusal::SenderEpoch
            | RelayGrantRefusal::ReceiveBounds
            | RelayGrantRefusal::MissingAdmission
            | RelayGrantRefusal::ForeignRegistrar
            | RelayGrantRefusal::ContentConflict
            | RelayGrantRefusal::OutOfOrder
            | RelayGrantRefusal::AdmissionActive
            | RelayGrantRefusal::ChannelUnopened => StreamResetReason::Peer,
        };
        assert_eq!(class, expected, "{refusal}");
        assert_eq!(
            refusal.is_capacity(),
            expected == StreamResetReason::Capacity,
            "{refusal}"
        );
    }
}

#[nervix_primitives::test]
async fn terminal_relay_outcome_waits_for_application_queue_capacity() {
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: mut incoming_a,
        mut incoming_b,
        ..
    } = connected_transports_with_options(options).await;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );
    transport_b
        .send(&node_a, Envelope::Control(ControlEnvelope::Terminate))
        .await
        .expect("the general message should fill the sender application queue");

    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery: RelayDelivery {
                    channel_incarnation: [11; 16],
                    sequence: 0,
                },
                route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new(
                    [1; 16], 0,
                )),
                domain: DomainName::parse("test").expect("test domain should be valid"),
                relay: RelayName::parse("relay").expect("test relay should be valid"),
                unit: nervix_models::Unit::SINGLE,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc: Executor::default()
                    .try_charge_owned(MemoryClass::Relay, vec![1])
                    .expect("the test relay body should fit its budget"),
                metadata: Vec::new(),
                acks: Vec::new(),
                admission: Some(registration(52, &node_a)),
            }),
        )
        .await
        .expect("the relay body should reach the receiver admission queue");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the relay body should enter the receiver application queue")
        .expect("the receiver application queue should remain open");
    assert_eq!(
        received
            .relay_admission
            .expect("a relay body must carry its reserved admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );

    let outcome_sender = transport_b.clone();
    let outcome_target = node_a.clone();
    let terminal = registration(52, &node_a).resolution(RemoteAckOutcome::Ack);
    let mut outcome_task = nervix_primitives::task::spawn(async move {
        outcome_sender
            .send(&outcome_target, Envelope::Ack(terminal))
            .await
    });
    assert!(
        timeout(Duration::from_millis(100), &mut outcome_task)
            .await
            .is_err(),
        "a terminal outcome should wait while the general application queue is full"
    );
    let queued = incoming_a
        .recv()
        .await
        .expect("the sender application queue should contain the general message");
    assert!(matches!(
        queued.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));
    outcome_task
        .await
        .expect("the terminal outcome task should join")
        .expect("the terminal outcome should send after capacity becomes available");
    let outcome = incoming_a
        .recv()
        .await
        .expect("the terminal outcome must remain queued for the application");
    assert_eq!(
        outcome.envelope,
        Envelope::Ack(registration(52, &node_a).resolution(RemoteAckOutcome::Ack))
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn confirmed_cancellation_fences_attempt_before_grant_arrives() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: _,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let delivery = RelayDelivery {
        channel_incarnation: [6; 16],
        sequence: 0,
    };

    assert_eq!(
        transport_a
            .cancel_relay(&node_b, delivery, nervix_models::RemoteAckTiming::default())
            .await
            .expect("relay cancellation should be answered"),
        RelayAdmissionStatus::Cancelled
    );

    let error = transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery,
                route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new(
                    [1; 16], 0,
                )),
                domain: DomainName::parse("test").expect("test domain should be valid"),
                relay: RelayName::parse("relay").expect("test relay should be valid"),
                unit: nervix_models::Unit::SINGLE,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc: Executor::default()
                    .try_charge_owned(MemoryClass::Relay, vec![1])
                    .expect("the test relay body should fit its budget"),
                metadata: Vec::new(),
                acks: Vec::new(),
                admission: Some(registration(40, &node_a)),
            }),
        )
        .await
        .expect_err("a confirmed cancellation must fence a later grant");
    assert!(matches!(
        error.current_context(),
        TransportError::RelayCancelled
    ));
    assert!(
        timeout(Duration::from_millis(100), incoming_b.recv())
            .await
            .is_err(),
        "a delivery cancelled before its grant must never enter the application queue"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn cancelled_relay_admission_can_never_reach_runtime() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: _,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let delivery = RelayDelivery {
        channel_incarnation: [7; 16],
        sequence: 0,
    };
    let payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery,
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(41, &node_a)),
    };

    transport_a
        .send(&node_b, Envelope::RelayPayload(payload.clone()))
        .await
        .expect("the relay body should reach the receiver admission queue");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the relay body should enter the application queue")
        .expect("the application queue should remain open");

    assert_eq!(
        transport_a
            .relay_admission_status(&node_b, delivery, nervix_models::RemoteAckTiming::default())
            .await
            .expect("relay status should be answered"),
        RelayAdmissionStatus::BodyReceived
    );
    transport_a
        .send(&node_b, Envelope::RelayPayload(payload.clone()))
        .await
        .expect("a same-epoch retry should reconcile the received body");
    assert!(
        timeout(Duration::from_millis(100), incoming_b.recv())
            .await
            .is_err(),
        "reconciliation must not enqueue the same delivery twice"
    );

    assert_eq!(
        transport_a
            .cancel_relay(&node_b, delivery, nervix_models::RemoteAckTiming::default())
            .await
            .expect("relay cancellation should be answered"),
        RelayAdmissionStatus::Cancelled
    );
    assert_eq!(
        received
            .relay_admission
            .expect("a relay body must carry its reserved admission")
            .admit(),
        RelayAdmissionDecision::Cancelled
    );
    assert_eq!(
        transport_a
            .relay_admission_status(&node_b, delivery, nervix_models::RemoteAckTiming::default())
            .await
            .expect("relay status should be answered"),
        RelayAdmissionStatus::Cancelled
    );

    let error = transport_a
        .send(&node_b, Envelope::RelayPayload(payload))
        .await
        .expect_err("a cancelled delivery identity must remain fenced");
    assert!(matches!(
        error.current_context(),
        TransportError::RelayCancelled
    ));
    let next_delivery = RelayDelivery {
        channel_incarnation: [7; 16],
        sequence: 1,
    };
    let next_payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: next_delivery,
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(42, &node_a)),
    };
    transport_a
        .send(&node_b, Envelope::RelayPayload(next_payload))
        .await
        .expect("the next channel sequence should reach the receiver");
    let next_received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the next relay body should enter the application queue")
        .expect("the application queue should remain open");
    assert_eq!(
        transport_a
            .cancel_relay(
                &node_b,
                next_delivery,
                nervix_models::RemoteAckTiming::default()
            )
            .await
            .expect("the next relay cancellation should be answered"),
        RelayAdmissionStatus::Cancelled
    );
    assert_eq!(
        next_received
            .relay_admission
            .expect("the next relay body must carry its reserved admission")
            .admit(),
        RelayAdmissionDecision::Cancelled
    );

    let retired_payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [7; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(43, &node_a)),
    };
    let error = transport_a
        .send(&node_b, Envelope::RelayPayload(retired_payload.clone()))
        .await
        .expect_err("a delivery below the reconciled watermark is indeterminate");
    assert!(matches!(
        error.current_context(),
        TransportError::RelayIndeterminate
    ));
    assert!(
        timeout(Duration::from_millis(100), incoming_b.recv())
            .await
            .is_err(),
        "a cancelled relay delivery must not enter the application queue again"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn same_epoch_retry_of_admitted_relay_does_not_enqueue_twice() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: mut incoming_a,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let delivery = RelayDelivery {
        channel_incarnation: [10; 16],
        sequence: 0,
    };
    let payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery,
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(MemoryClass::Relay, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(44, &node_a)),
    };

    transport_a
        .send(&node_b, Envelope::RelayPayload(payload.clone()))
        .await
        .expect("the relay body should reach the receiver admission queue");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the relay body should enter the application queue")
        .expect("the application queue should remain open");
    assert_eq!(
        received
            .relay_admission
            .expect("a relay body must carry its reserved admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );

    transport_a
        .send(&node_b, Envelope::RelayPayload(payload))
        .await
        .expect("a same-epoch retry should reconcile the admitted delivery");
    assert!(
        timeout(Duration::from_millis(100), incoming_b.recv())
            .await
            .is_err(),
        "an admitted relay retry must not enter the application queue twice"
    );
    let outcome = timeout(Duration::from_secs(2), incoming_a.recv())
        .await
        .expect("the reconciled admission should return its terminal outcome")
        .expect("the sender application queue should remain open");
    assert_eq!(
        outcome.envelope,
        Envelope::Ack(registration(44, &node_a).resolution(RemoteAckOutcome::Ack))
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The next envelope other than admission progress, which the receiver reports while it holds a
/// reserved admission.
async fn next_non_progress_envelope(incoming: &mut mpsc::Receiver<ReceivedEnvelope>) -> Envelope {
    loop {
        nervix_primitives::task::consume_budget().await;
        let received = timeout(Duration::from_secs(2), incoming.recv())
            .await
            .expect("the next envelope should arrive")
            .expect("the application queue should remain open");
        if let Envelope::Ack(resolution) = &received.envelope
            && resolution.outcome == RemoteAckOutcome::Alive
        {
            continue;
        }
        return received.envelope;
    }
}

#[nervix_primitives::test]
async fn an_outcome_addressed_to_an_earlier_registrar_run_leaves_the_current_admission_pending() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: mut incoming_a,
        mut incoming_b,
        ..
    } = connected_transports().await;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );
    let delivery = RelayDelivery {
        channel_incarnation: [12; 16],
        sequence: 0,
    };
    let current = registration_of_run(53, &node_a, 2);
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery,
                route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new(
                    [1; 16], 0,
                )),
                domain: DomainName::parse("test").expect("test domain should be valid"),
                relay: RelayName::parse("relay").expect("test relay should be valid"),
                unit: nervix_models::Unit::SINGLE,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc: Executor::default()
                    .try_charge_owned(MemoryClass::Relay, vec![1])
                    .expect("the test relay body should fit its budget"),
                metadata: Vec::new(),
                acks: Vec::new(),
                admission: Some(current.clone()),
            }),
        )
        .await
        .expect("the relay body should reach the receiver admission queue");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the relay body should enter the application queue")
        .expect("the application queue should remain open");

    // An earlier run of the sending node registered an admission under the same number.
    let earlier = registration_of_run(53, &node_a, 1);
    transport_b
        .send(
            &node_a,
            Envelope::Ack(earlier.resolution(RemoteAckOutcome::Ack)),
        )
        .await
        .expect("the earlier run's outcome is still addressed to the node");
    assert_eq!(
        next_non_progress_envelope(&mut incoming_a).await,
        Envelope::Ack(earlier.resolution(RemoteAckOutcome::Ack)),
        "the outcome reaches the application with the run it names"
    );
    assert_eq!(
        transport_a
            .relay_admission_status(&node_b, delivery, nervix_models::RemoteAckTiming::default())
            .await
            .expect("relay status should be answered"),
        RelayAdmissionStatus::BodyReceived,
        "an outcome addressed to an earlier run must not resolve this run's admission"
    );

    assert_eq!(
        received
            .relay_admission
            .expect("a relay body must carry its reserved admission")
            .admit(),
        RelayAdmissionDecision::Admitted
    );
    transport_b
        .send(
            &node_a,
            Envelope::Ack(current.resolution(RemoteAckOutcome::Ack)),
        )
        .await
        .expect("this run's terminal outcome should be sent");
    assert_eq!(
        next_non_progress_envelope(&mut incoming_a).await,
        Envelope::Ack(current.resolution(RemoteAckOutcome::Ack))
    );
    assert_eq!(
        transport_a
            .relay_admission_status(&node_b, delivery, nervix_models::RemoteAckTiming::default())
            .await
            .expect("relay status should be answered"),
        RelayAdmissionStatus::Admitted
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn receiver_process_restart_makes_unresolved_relay_indeterminate() {
    let ConnectedTransports {
        _authority: authority,
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_a: _,
        executor_b: _,
        _incoming_a: _,
        mut incoming_b,
    } = connected_transports().await;
    let delivery = RelayDelivery {
        channel_incarnation: [8; 16],
        sequence: 0,
    };
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery,
                route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new(
                    [1; 16], 0,
                )),
                domain: DomainName::parse("test").expect("test domain should be valid"),
                relay: RelayName::parse("relay").expect("test relay should be valid"),
                unit: nervix_models::Unit::SINGLE,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc: Executor::default()
                    .try_charge_owned(MemoryClass::Relay, vec![1])
                    .expect("the test relay body should fit its budget"),
                metadata: Vec::new(),
                acks: Vec::new(),
                admission: Some(registration(45, &node_a)),
            }),
        )
        .await
        .expect("the unresolved relay should reach the receiver process");
    let unresolved = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the unresolved relay should enter the application queue")
        .expect("the application queue should remain open");

    transport_b.shutdown(crate::test_teardown_ceiling()).await;
    drop(unresolved);
    let (replacement_b, _replacement_incoming) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("test-cluster", node_b.clone()),
        authority.issue("test-cluster", &node_b),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("the replacement receiver process should bind");
    replacement_b.replace_live_nodes(&BTreeSet::from([node_a, node_b.clone()]));
    transport_a.register_outbound_target(
        node_b.clone(),
        NodeEndpoint::new("localhost", replacement_b.local_addr().port()),
    );

    assert_eq!(
        timeout(
            Duration::from_secs(5),
            transport_a.relay_admission_status(
                &node_b,
                delivery,
                nervix_models::RemoteAckTiming::default()
            ),
        )
        .await
        .expect("the sender should reconnect to the replacement process")
        .expect("the replacement process should answer relay status"),
        RelayAdmissionStatus::Indeterminate
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    replacement_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn reserved_relay_work_reports_progress_before_runtime_admission() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        _incoming_a: mut incoming_a,
        mut incoming_b,
        ..
    } = connected_transports().await;
    transport_b.register_outbound_target(
        node_a.clone(),
        NodeEndpoint::new("localhost", transport_a.local_addr().port()),
    );
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery: RelayDelivery {
                    channel_incarnation: [9; 16],
                    sequence: 0,
                },
                route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new(
                    [1; 16], 0,
                )),
                domain: DomainName::parse("test").expect("test domain should be valid"),
                relay: RelayName::parse("relay").expect("test relay should be valid"),
                unit: nervix_models::Unit::SINGLE,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc: Executor::default()
                    .try_charge_owned(MemoryClass::Relay, vec![1])
                    .expect("the test relay body should fit its budget"),
                metadata: Vec::new(),
                acks: Vec::new(),
                admission: Some(registration(51, &node_a)),
            }),
        )
        .await
        .expect("the relay body should reach the receiver admission queue");
    let _reserved = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the relay body should enter the application queue")
        .expect("the application queue should remain open");

    let progress = timeout(Duration::from_secs(1), incoming_a.recv())
        .await
        .expect("reserved relay work should report queue-time progress")
        .expect("the sender application queue should remain open");
    assert_eq!(
        progress.envelope,
        Envelope::Ack(registration(51, &node_a).resolution(RemoteAckOutcome::Alive))
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn bootstrap_rejects_a_certificate_from_another_cluster() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let node_b = ClusterNodeName::parse("node-b").expect("test node name should be valid");
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-a", node_a.clone()),
        authority.issue("cluster-a", &node_a),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("first test transport should bind");
    let (transport_b, _incoming_b) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-b", node_b.clone()),
        authority.issue("cluster-b", &node_b),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("second test transport should bind");

    let error = transport_a
        .bootstrap_target(
            PeerTarget::new(transport_b.local_addr(), "localhost"),
            BootstrapExpectation::AnyMember,
        )
        .await
        .expect_err("a peer certificate from another cluster must be rejected");
    let TransportError::IncompatiblePeer { peer, mismatch } = error.current_context() else {
        panic!("another cluster is a cluster-identity mismatch: {error:?}");
    };
    assert_eq!(peer, &node_b);
    assert_eq!(
        mismatch,
        &PrerequisiteMismatch::ClusterIdentity {
            local: "cluster-a".to_string(),
            peer: "cluster-b".to_string(),
        }
    );
    assert_eq!(
        *transport_a.join_progress().borrow(),
        JoinProgress::Refused(JoinRefusal {
            peer: node_b.clone(),
            mismatch: mismatch.clone(),
        }),
        "a bootstrap exchange that ends in a refusal ends the join"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn a_recorded_endpoint_another_clusters_node_answers_is_a_stale_route() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let recorded = ClusterNodeName::parse("node-b").expect("test node name should be valid");
    let stranger = ClusterNodeName::parse("node-x").expect("test node name should be valid");
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-a", node_a.clone()),
        authority.issue("cluster-a", &node_a),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("first test transport should bind");
    let (transport_x, _incoming_x) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-b", stranger.clone()),
        authority.issue("cluster-b", &stranger),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("the other cluster's transport should bind");
    let endpoint = PeerTarget::new(transport_x.local_addr(), "localhost");

    let error = transport_a
        .bootstrap_target(
            endpoint.clone(),
            BootstrapExpectation::RecordedMember(recorded.clone()),
        )
        .await
        .expect_err("another cluster's node never answers for a recorded member");

    let TransportError::StaleRoute {
        endpoint: stale,
        member,
    } = error.current_context()
    else {
        panic!("another cluster's node at a recorded endpoint is a stale route: {error:?}");
    };
    assert_eq!(stale, &endpoint.endpoint());
    assert_eq!(member, &recorded);
    let mut answered_by = None;
    for frame in error.frames() {
        if let Some(TransportError::IncompatiblePeer { peer, .. }) =
            frame.downcast_ref::<TransportError>()
        {
            answered_by = Some(peer.clone());
        }
    }
    assert_eq!(
        answered_by,
        Some(stranger),
        "the stale route keeps the node that answered beneath it: {error:?}"
    );
    assert_eq!(
        *transport_a.join_progress().borrow(),
        JoinProgress::Joining,
        "a stale route refuses no one, so the join goes on"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_x.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn a_recorded_member_that_moved_to_another_cluster_is_a_cluster_identity_refusal() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let recorded = ClusterNodeName::parse("node-b").expect("test node name should be valid");
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-a", node_a.clone()),
        authority.issue("cluster-a", &node_a),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("first test transport should bind");
    let (transport_b, _incoming_b) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("cluster-b", recorded.clone()),
        authority.issue("cluster-b", &recorded),
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("second test transport should bind");

    let error = transport_a
        .bootstrap_target(
            PeerTarget::new(transport_b.local_addr(), "localhost"),
            BootstrapExpectation::RecordedMember(recorded.clone()),
        )
        .await
        .expect_err("the recorded member's certificate names another cluster");

    let mismatch = PrerequisiteMismatch::ClusterIdentity {
        local: "cluster-a".to_string(),
        peer: "cluster-b".to_string(),
    };
    let TransportError::IncompatiblePeer {
        peer,
        mismatch: seen,
    } = error.current_context()
    else {
        panic!("the recorded member of another cluster is a cluster-identity mismatch: {error:?}");
    };
    assert_eq!(peer, &recorded);
    assert_eq!(seen, &mismatch);
    assert_eq!(
        *transport_a.join_progress().borrow(),
        JoinProgress::Refused(JoinRefusal {
            peer: recorded,
            mismatch,
        }),
        "the node the endpoint was recorded for names another cluster, so this node is refused"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn bootstrap_times_out_when_a_tcp_peer_never_completes_tls() {
    let authority = TestCertificateAuthority::new();
    let node_a = ClusterNodeName::parse("node-a").expect("test node name should be valid");
    let options = TransportOptions {
        connection_setup_timeout: Duration::from_millis(100),
        ..TransportOptions::default()
    };
    let (transport_a, _incoming_a) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("test-cluster", node_a.clone()),
        authority.issue("test-cluster", &node_a),
        options,
        Executor::default(),
        test_resolver().await,
    )
    .await
    .expect("test transport should bind");
    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("unresponsive TCP peer should bind");
    let error = timeout(
        Duration::from_secs(2),
        transport_a.bootstrap_target(
            PeerTarget::new(
                listener
                    .local_addr()
                    .expect("test peer should have an address"),
                "localhost",
            ),
            BootstrapExpectation::AnyMember,
        ),
    )
    .await
    .expect("bootstrap must honor its setup deadline")
    .expect_err("an unresponsive TLS peer must fail");
    assert!(matches!(
        error.current_context(),
        TransportError::ConnectionSetupTimeout { timeout, .. }
            if *timeout == Duration::from_millis(100)
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn shutdown_refuses_bootstrap_before_opening_a_connection() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    let error = transport_a
        .bootstrap_target(
            PeerTarget::new(transport_b.local_addr(), "localhost"),
            BootstrapExpectation::AnyMember,
        )
        .await
        .expect_err("shutdown must fence new bootstrap attempts");
    assert!(matches!(
        error.current_context(),
        TransportError::ShuttingDown
    ));
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn invalid_rkyv_is_rejected_before_dispatch() {
    let executor = Executor::default();
    let bytes = executor
        .try_charge_owned(MemoryClass::Commands, vec![0xff; 32])
        .expect("test payload should fit the command budget");
    let decoding = executor
        .try_reserve(MemoryClass::Commands, 32)
        .expect("the decoding room should fit the command budget");

    let result = wire::decode_rkyv_within::<ControlEnvelope>(&executor, bytes, decoding).await;

    let Err(error) = result else {
        panic!("invalid rkyv must be rejected before dispatch");
    };
    assert!(matches!(error.current_context(), TransportError::Decode(_)));
    assert!(error.contains::<rkyv::rancor::Error>());
}

#[test]
fn stream_handler_failure_keeps_its_producer_cause() {
    let cause = Report::new(io::Error::other("producer failed"));
    let error = StreamHandlerError::with_cause(cause);
    assert_eq!(error.current_context().to_string(), "producer failed");
    assert!(error.contains::<io::Error>());
}

#[nervix_primitives::test]
async fn membership_removal_cancels_an_active_request() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        ..
    } = connected_transports().await;
    let started = StdArc::new(Notify::new());
    transport_b
        .register_handler::<HangingRequest, _, _>({
            let started = StdArc::clone(&started);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                async move {
                    started.notify_one();
                    std::future::pending().await
                }
            }
        })
        .expect("hanging handler should register");
    let requester = transport_a.clone();
    let target = node_b.clone();
    let request =
        nervix_primitives::task::spawn(
            async move { requester.request(&target, HangingRequest).await },
        );
    timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("hanging request should reach its handler");

    transport_a.replace_live_nodes(&BTreeSet::from([node_a]));
    let error = timeout(Duration::from_secs(2), request)
        .await
        .expect("membership removal should cancel the request")
        .expect("request task should join")
        .expect_err("request should report target departure");
    assert!(matches!(
        error.current_context(),
        RequestError::TargetLeft { node, request }
            if node == &node_b && request == &HangingRequest::NAME
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn shutdown_cancels_an_active_request() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let started = StdArc::new(Notify::new());
    transport_b
        .register_handler::<HangingRequest, _, _>({
            let started = StdArc::clone(&started);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                async move {
                    started.notify_one();
                    std::future::pending().await
                }
            }
        })
        .expect("hanging handler should register");
    let requester = transport_a.clone();
    let target = node_b.clone();
    let request =
        nervix_primitives::task::spawn(
            async move { requester.request(&target, HangingRequest).await },
        );
    timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("hanging request should reach its handler");

    timeout(Duration::from_secs(2), transport_a.shutdown(None))
        .await
        .expect("transport shutdown ends once its requests are cancelled");
    let error = timeout(Duration::from_secs(2), request)
        .await
        .expect("shutdown should cancel the request")
        .expect("request task should join")
        .expect_err("request should report shutdown");
    assert!(matches!(
        error.current_context(),
        RequestError::ShuttingDown { node, request }
            if node == &node_b && request == &HangingRequest::NAME
    ));

    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
