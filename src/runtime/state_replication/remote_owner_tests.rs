//! Layer: test harness.
//! Owns: replica checkpoint and catalog response deadlines over a real loopback transport, and what
//! a replica's request does while membership does not list its owner or its connection to the owner
//! is lost.
//! May depend on: the runtime's remote owner, typed interconnect requests and runtime test fixtures.
//! Must not know: production scheduling or control-plane orchestration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use futures_util::FutureExt as _;
use nervix_interconnect::{
    BranchCheckpointListing, BranchCheckpointListingResponse, FetchStateCheckpoint,
    RemoteOperationFailure, RemoteOperationSubject, RequestError, RetryEnd, StateCheckpointRead,
    StateSnapshotEnvelope, StateSyncRequest, StateSyncResponse, StreamHandlerError,
    StreamingResponse, Transport,
};
use nervix_models::NodeEndpoint;
use nervix_primitives::{
    sync::atomic::AtomicUsize,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        checkpoint_server_fixtures::{CheckpointServer, PATIENCE},
        test_fixtures::{
            attach_loopback_cluster, attach_loopback_cluster_over, domain, named,
            publish_state_identity,
        },
    },
};

/// The real owner answers after the replica's polling cadence, within the operation's deadline.
const OWNER_ANSWER_DELAY: Duration = Duration::from_millis(1200);

fn rev(lsm: u64) -> nervix_models::CheckpointRevision {
    nervix_models::CheckpointRevision::new(nervix_models::CheckpointLineage::new(0), lsm)
}

#[derive(Clone, Copy)]
enum CheckpointStreamCase {
    Complete,
    ChangeLocalOnDescription,
    DescriptionNotReady,
    WrongDigest,
    WrongOpenedLength,
    InterruptedStream,
    ExcessBytes,
    UnboundedLength,
}

/// An owner reached over a real loopback transport, beside a replica that keeps what it receives in
/// the state store in the returned directory.
async fn remote_owner(
    answer_delay: Duration,
    stream_case: CheckpointStreamCase,
) -> (RemoteStateOwner, RuntimeStatePlacement, tempfile::TempDir) {
    observed_remote_owner(answer_delay, stream_case, Arc::default()).await
}

/// The same owner, counting in `opened_streams` the checkpoint streams a replica opened to it.
async fn observed_remote_owner(
    answer_delay: Duration,
    stream_case: CheckpointStreamCase,
    opened_streams: Arc<AtomicUsize>,
) -> (RemoteStateOwner, RuntimeStatePlacement, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("the replica state directory opens");
    let db = fjall::Database::builder(directory.path())
        .open()
        .expect("the replica state database opens");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("the replica runtime opens its state store");
    let node = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &node).await;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("joining the loopback cluster attaches its dispatcher");
    let transport = &dispatcher.interconnect;
    transport.register_outbound_target(node.clone(), NodeEndpoint::from(transport.local_addr()));
    let state_store = runtime
        .inner
        .state_store
        .clone()
        .expect("the loopback replica has a state store");
    transport
        .register_handler::<StateSyncRequest, _, _>(move |_context, request| {
            let state_store = state_store.clone();
            async move {
                sleep(answer_delay).await;
                if matches!(stream_case, CheckpointStreamCase::ChangeLocalOnDescription) {
                    let placement = RuntimeStatePlacement::from_remote(request.placement.clone())
                        .expect("the loopback placement decodes locally");
                    state_store
                        .persist_latest_snapshot(&placement, 8, &[4, 5, 6])
                        .expect("a newer local copy replaces the described one");
                }
                StateSyncResponse {
                    result: if matches!(stream_case, CheckpointStreamCase::DescriptionNotReady) {
                        Err(RemoteOperationFailure::not_ready(
                            RemoteOperationSubject::state(&request.placement),
                        ))
                    } else {
                        Ok(Some(StateSnapshotEnvelope {
                            lineage: nervix_models::CheckpointLineage::new(0),
                            lsm: 7,
                            length: if matches!(stream_case, CheckpointStreamCase::UnboundedLength)
                            {
                                u64::MAX
                            } else {
                                3
                            },
                            digest: if matches!(stream_case, CheckpointStreamCase::WrongDigest) {
                                [0; 32]
                            } else {
                                *blake3::hash(&[1, 2, 3]).as_bytes()
                            },
                        }))
                    },
                }
            }
        })
        .expect("the checkpoint handler registers once");
    let executor = runtime.inner.executor.clone();
    transport
        .register_stream_handler::<FetchStateCheckpoint, _, _>(move |_context, request| {
            let executor = executor.clone();
            opened_streams.fetch_add(1, Ordering::AcqRel);
            async move {
                assert_eq!(request.lsm, 7);
                assert_eq!(request.read, StateCheckpointRead::Published);
                let payload = match stream_case {
                    CheckpointStreamCase::WrongOpenedLength
                    | CheckpointStreamCase::InterruptedStream => {
                        vec![1, 2]
                    }
                    CheckpointStreamCase::ExcessBytes => vec![1, 2, 3, 4],
                    _ => vec![1, 2, 3],
                };
                let chunk = executor
                    .charge_owned(nervix_execution::MemoryClass::Bulk, payload)
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    if matches!(stream_case, CheckpointStreamCase::WrongOpenedLength) {
                        2
                    } else {
                        3
                    },
                    futures_util::stream::once(async move { Ok(chunk) }),
                ))
            }
        })
        .expect("the checkpoint stream handler registers once");
    transport
        .register_handler::<BranchCheckpointListingRequest, _, _>(
            move |_context, _request| async move {
                sleep(answer_delay).await;
                BranchCheckpointListingResponse {
                    result: Ok(BranchCheckpointListing::Absent),
                }
            },
        )
        .expect("the catalog handler registers once");
    let domain = domain("default");
    let identifier = named::<ModelName>("dedup_orders");
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::Deduplicator,
        identifier.clone(),
    );
    let placement = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::BranchLru,
            ModelKind::Deduplicator,
            identifier,
            None,
        )
        .expect("the published identity places the branch lifecycle");
    let (_, never_stops) = watch::channel(false);
    let owner = RemoteStateOwner::new(runtime, node, Arc::default(), never_stops);
    (owner, placement, directory)
}

/// An owner that a replica task asks, whose membership and whose task's stop a test decides.
struct AskedOwner {
    owner: RemoteStateOwner,
    placement: RuntimeStatePlacement,
    transport: Transport,
    /// Tells the replica task to stop.
    stop: watch::Sender<bool>,
    _directory: tempfile::TempDir,
}

impl AskedOwner {
    async fn start() -> Self {
        let (owner, placement, directory) =
            remote_owner(Duration::ZERO, CheckpointStreamCase::Complete).await;
        let transport = owner
            .runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("joining the loopback cluster attached the dispatcher")
            .interconnect
            .clone();
        let (stop, stopping) = watch::channel(false);
        Self {
            owner: RemoteStateOwner::new(
                owner.runtime.clone(),
                owner.node.clone(),
                owner.lifecycle.clone(),
                stopping,
            ),
            placement,
            transport,
            stop,
            _directory: directory,
        }
    }

    /// Takes the owner out of the live set, as membership does with a node it no longer hears.
    fn leaves(&self) {
        self.transport.replace_live_nodes(&BTreeSet::new());
    }

    /// Hears the owner again at the address it advertises, and lists it as live.
    fn returns(&self) {
        self.transport.register_outbound_target(
            self.owner.node.clone(),
            NodeEndpoint::from(self.transport.local_addr()),
        );
        self.transport
            .replace_live_nodes(&BTreeSet::from([self.owner.node.clone()]));
    }

    async fn shut_down(self) {
        self.transport
            .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
            .await;
    }
}

/// An owner that comes back has offered nothing meanwhile, so nothing else would have the replica
/// ask for the checkpoint, the lifecycle or the catalog it was asking for when the owner left.
#[nervix_primitives::test]
async fn requests_to_an_owner_that_left_are_answered_once_it_is_back() {
    let asked = AskedOwner::start().await;
    asked.leaves();
    let mut checkpoint = Box::pin(asked.owner.checkpoint_after(&asked.placement, Some(rev(6))));
    let mut lifecycle = Box::pin(asked.owner.lifecycle_after(&asked.placement, Some(rev(6))));
    let mut listing = Box::pin(asked.owner.checkpoint_listing(&asked.placement, None));
    assert!(
        checkpoint.as_mut().now_or_never().is_none(),
        "a checkpoint's fetch waits for the owner that left"
    );
    assert!(
        lifecycle.as_mut().now_or_never().is_none(),
        "a lifecycle's fetch waits for the owner that left"
    );
    assert!(
        listing.as_mut().now_or_never().is_none(),
        "a catalog's read waits for the owner that left"
    );

    asked.returns();

    let checkpoint = timeout(Duration::from_secs(30), checkpoint)
        .await
        .expect("the checkpoint's fetch goes on once the owner is back")
        .expect("the owner answers")
        .expect("the owner holds a newer checkpoint");
    assert_eq!(checkpoint.metadata().lsm, 7);
    let (lifecycle, _charge) = timeout(Duration::from_secs(30), lifecycle)
        .await
        .expect("the lifecycle's fetch goes on once the owner is back")
        .expect("the owner answers")
        .expect("the owner holds a newer lifecycle");
    assert_eq!(lifecycle.payload, [1, 2, 3]);
    let listing = timeout(Duration::from_secs(30), listing)
        .await
        .expect("the catalog's read goes on once the owner is back")
        .expect("the owner answers");
    assert_eq!(listing, OwnerCheckpointListing::Absent);
    asked.shut_down().await;
}

/// A node or domain that stops waits for its replica tasks, and an owner that is gone for good never
/// comes back to end their requests.
#[nervix_primitives::test]
async fn a_request_to_an_owner_that_left_ends_when_its_task_is_told_to_stop() {
    let asked = AskedOwner::start().await;
    asked.leaves();
    let mut fetch = Box::pin(asked.owner.checkpoint_after(&asked.placement, Some(rev(6))));
    assert!(
        fetch.as_mut().now_or_never().is_none(),
        "a checkpoint's fetch waits for the owner that left"
    );

    asked.stop.send_replace(true);

    let failure = timeout(Duration::from_secs(30), fetch)
        .await
        .expect("the stop ends the wait for the owner")
        .expect_err("nothing was fetched from an owner that left");
    assert!(
        matches!(
            failure.downcast_ref::<RequestError>(),
            Some(RequestError::TargetLeft { .. })
        ),
        "{failure:#}"
    );
    asked.shut_down().await;
}

/// A replica whose owner runs on another node and stops midway in every copy it sends.
struct OwnerOnAnotherNode {
    replica: RemoteStateOwner,
    placement: RuntimeStatePlacement,
    owner: CheckpointServer,
    /// Tells the replica task to stop.
    stop: watch::Sender<bool>,
    _directory: tempfile::TempDir,
}

impl OwnerOnAnotherNode {
    async fn start() -> Self {
        let directory = tempfile::tempdir().expect("the replica state directory opens");
        let db = fjall::Database::builder(directory.path())
            .open()
            .expect("the replica state database opens");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("the replica runtime opens its state store");
        let authority = TestCertificateAuthority::generate();
        let node = named::<ClusterNodeName>("node-1");
        let transport = authority.interconnect("test", &node).await;
        attach_loopback_cluster_over(&runtime, &node, transport.clone()).await;
        let owner = CheckpointServer::start(&authority, &transport, "node-2").await;
        owner
            .transport
            .register_handler::<StateSyncRequest, _, _>(|_context, _request| async {
                StateSyncResponse {
                    result: Ok(Some(CheckpointServer::description())),
                }
            })
            .expect("the owner describes its checkpoint once");
        let domain = domain("default");
        let identifier = named::<ModelName>("dedup_orders");
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Deduplicator,
            identifier.clone(),
        );
        let placement = runtime
            .state_placement(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Deduplicator,
                identifier,
                None,
            )
            .expect("the published identity places the branch lifecycle");
        let (stop, stopping) = watch::channel(false);
        Self {
            replica: RemoteStateOwner::new(
                runtime,
                owner.transport.node_id().clone(),
                Arc::default(),
                stopping,
            ),
            placement,
            owner,
            stop,
            _directory: directory,
        }
    }
}

/// A connection can break while an owner sends a copy, and both nodes live on. The owner offers
/// nothing new meanwhile, so the replica itself fetches the copy again, from its beginning, once
/// they are connected.
#[nervix_primitives::test]
async fn a_copy_whose_connection_is_lost_is_fetched_again() {
    let nodes = OwnerOnAnotherNode::start().await;
    let mut fetch = Box::pin(
        nodes
            .replica
            .checkpoint_after(&nodes.placement, Some(rev(6))),
    );
    nodes.owner.until_opened(fetch.as_mut()).await;

    nodes.owner.disconnect().await;
    assert!(
        fetch.as_mut().now_or_never().is_none(),
        "the replica waits for a connection to its owner"
    );
    nodes.owner.finish_streams();
    nodes.owner.connect();

    let copy = timeout(PATIENCE, fetch)
        .await
        .expect("the fetch goes on once the nodes are connected")
        .expect("the owner sends the whole copy")
        .expect("the owner holds a newer checkpoint");
    assert_eq!(
        copy.metadata().length,
        CheckpointServer::description().length
    );
    assert_eq!(nodes.owner.opened_streams(), 2);
}

/// An owner can also leave the cluster after the connection under a copy broke. Membership ends the
/// wait for a connection then, so a replica task that was told to stop ends, and whoever stops the
/// node or the domain does not wait for an owner that is gone.
#[nervix_primitives::test]
async fn a_copy_whose_owner_leaves_after_its_connection_is_lost_holds_up_no_stop() {
    let nodes = OwnerOnAnotherNode::start().await;
    let mut fetch = Box::pin(
        nodes
            .replica
            .checkpoint_after(&nodes.placement, Some(rev(6))),
    );
    nodes.owner.until_opened(fetch.as_mut()).await;
    nodes.owner.disconnect().await;
    nodes.stop.send_replace(true);
    assert!(
        fetch.as_mut().now_or_never().is_none(),
        "a replica task that stops still takes the copy of an owner that lives"
    );

    nodes.owner.leaves();

    let failure = timeout(PATIENCE, fetch)
        .await
        .expect("the owner's leaving ends the wait for a connection to it")
        .expect_err("the copy never arrived whole");
    assert_eq!(
        RetryEnd::of(&failure),
        Some(RetryEnd::MemberLeft),
        "{failure:#}"
    );
    assert_eq!(nodes.owner.opened_streams(), 1);
}

#[nervix_primitives::test]
async fn checkpoint_answer_after_the_poll_interval_uses_its_operation_deadline() {
    let (owner, placement, _directory) =
        remote_owner(OWNER_ANSWER_DELAY, CheckpointStreamCase::Complete).await;
    let checkpoint = owner
        .checkpoint_after(&placement, Some(rev(6)))
        .await
        .expect("a checkpoint answer inside its operation deadline is accepted")
        .expect("the owner holds a newer checkpoint");
    assert_eq!(checkpoint.metadata().lsm, 7);
    assert_eq!(checkpoint.metadata().length, 3);
    assert_eq!(
        checkpoint
            .install_if_newer()
            .await
            .expect("the received copy installs"),
        Some(rev(7))
    );
    assert_eq!(
        owner
            .runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the installed copy reads"),
        Some(PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 7,
            payload: vec![1, 2, 3],
        })
    );
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// A lifecycle's fetch, which decodes it at once, waits for its payload's restore metadata before it
/// opens the stream, so it
/// holds no bulk stream's slot or receive window meanwhile. Other fetches hold restore metadata
/// while they open theirs, and a stream that waited for that class could keep them from ever opening
/// one. The fetch opens its stream once room frees.
#[nervix_primitives::test]
async fn a_lifecycle_fetch_waits_for_restore_metadata_before_it_opens_its_stream() {
    let opened_streams = Arc::new(AtomicUsize::new(0));
    let (owner, placement, _directory) = observed_remote_owner(
        Duration::ZERO,
        CheckpointStreamCase::Complete,
        opened_streams.clone(),
    )
    .await;
    let executor = owner.runtime.inner.executor.clone();
    let class = nervix_execution::MemoryClass::RestoreMetadata;
    let capacity = executor.memory(class).capacity_bytes;
    // One byte free, and a charge that waits for room takes every byte its class has.
    let held = executor
        .try_reserve(
            class,
            capacity
                .checked_sub(1)
                .assured("the restore metadata class holds more than one byte"),
        )
        .assured("the test holds the restore metadata class but one byte");
    let transport = owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("joining the loopback cluster attached the dispatcher")
        .interconnect
        .clone();
    let fetch = nervix_primitives::task::spawn(async move {
        owner.lifecycle_after(&placement, Some(rev(6))).await
    });
    timeout(Duration::from_secs(30), async {
        while executor.memory(class).available_bytes() != 0 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .assured("the fetch waits for restore metadata room");
    assert_eq!(
        opened_streams.load(Ordering::Acquire),
        0,
        "a fetch that waits for restore metadata holds no open stream"
    );
    drop(held);
    let (checkpoint, _charge) = timeout(Duration::from_secs(30), fetch)
        .await
        .assured("the fetch ends once room frees")
        .assured("the fetch joins")
        .assured("the owner's checkpoint is fetched")
        .assured("the owner holds a newer checkpoint");
    assert_eq!(checkpoint.payload, [1, 2, 3]);
    assert_eq!(opened_streams.load(Ordering::Acquire), 1);
    transport
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// A replica's receive takes the one chunk it holds in memory before it opens the stream, so it holds
/// no bulk stream's slot or receive window while it waits for that room. It opens its stream once
/// room frees, and the copy it receives goes to its store.
#[nervix_primitives::test]
async fn a_checkpoint_receive_waits_for_its_chunk_before_it_opens_its_stream() {
    let opened_streams = Arc::new(AtomicUsize::new(0));
    let (owner, placement, _directory) = observed_remote_owner(
        Duration::ZERO,
        CheckpointStreamCase::Complete,
        opened_streams.clone(),
    )
    .await;
    let executor = owner.runtime.inner.executor.clone();
    let class = nervix_execution::MemoryClass::Bulk;
    let capacity = executor.memory(class).capacity_bytes;
    // One byte free, and a charge that waits for room takes every byte its class has.
    let held = executor
        .try_reserve(
            class,
            capacity
                .checked_sub(1)
                .assured("the bulk class holds more than one byte"),
        )
        .assured("the test holds the bulk class but one byte");
    let transport = owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("joining the loopback cluster attached the dispatcher")
        .interconnect
        .clone();
    let fetch = nervix_primitives::task::spawn(async move {
        owner.checkpoint_after(&placement, Some(rev(6))).await
    });
    timeout(Duration::from_secs(30), async {
        while executor.memory(class).available_bytes() != 0 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .assured("the receive waits for room for its chunk");
    assert_eq!(
        opened_streams.load(Ordering::Acquire),
        0,
        "a receive that waits for room for its chunk holds no open stream"
    );
    drop(held);
    let checkpoint = timeout(Duration::from_secs(30), fetch)
        .await
        .assured("the receive ends once room frees")
        .assured("the receive joins")
        .assured("the owner's checkpoint is received")
        .assured("the owner holds a newer checkpoint");
    assert_eq!(checkpoint.metadata().length, 3);
    assert_eq!(opened_streams.load(Ordering::Acquire), 1);
    transport
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test]
async fn checkpoint_stream_with_a_different_digest_never_becomes_installable() {
    let (owner, placement, _directory) =
        remote_owner(Duration::ZERO, CheckpointStreamCase::WrongDigest).await;
    let failure = owner
        .checkpoint_after(&placement, Some(rev(6)))
        .await
        .expect_err("a complete stream with the wrong digest cannot be installed");
    assert!(matches!(
        failure.current_context(),
        StateReplicationError::Request { .. }
    ));
    assert!(format!("{failure:?}").contains("digest verification"));
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test]
async fn checkpoint_stream_requires_the_complete_declared_byte_count() {
    for (stream_case, cause) in [
        (
            CheckpointStreamCase::WrongOpenedLength,
            Some("opened a 2-byte stream"),
        ),
        (CheckpointStreamCase::InterruptedStream, None),
        (CheckpointStreamCase::ExcessBytes, None),
        (
            CheckpointStreamCase::UnboundedLength,
            Some("described 18446744073709551615 bytes but opened a 3-byte stream"),
        ),
    ] {
        let (owner, placement, _directory) = remote_owner(Duration::ZERO, stream_case).await;
        let failure = owner
            .checkpoint_after(&placement, Some(rev(6)))
            .await
            .expect_err("a mismatched stream cannot become an installable checkpoint");
        assert!(matches!(
            failure.current_context(),
            StateReplicationError::Request { .. }
        ));
        if let Some(cause) = cause {
            assert!(format!("{failure:?}").contains(cause), "{failure:?}");
        } else {
            // The stream transport rejects a short or overlong producer before handing its
            // invalid terminal body to the checkpoint decoder.
            assert!(
                format!("{failure:?}").contains("fetch_state_checkpoint"),
                "{failure:?}"
            );
        }
        owner
            .runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("attached dispatcher")
            .interconnect
            .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
            .await;
    }
}

#[nervix_primitives::test]
async fn catalog_answer_after_the_poll_interval_uses_its_operation_deadline() {
    let (owner, placement, _directory) =
        remote_owner(OWNER_ANSWER_DELAY, CheckpointStreamCase::Complete).await;
    let listing = owner
        .checkpoint_listing(&placement, None)
        .await
        .expect("a catalog answer inside its operation deadline is accepted");
    assert_eq!(listing, OwnerCheckpointListing::Absent);
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// A forced recovery never skips a live source: one that has not answered when the recovery's
/// budget passes fails the recovery attempt, so the coordinator prepares it again rather than
/// recreating state that source may hold newer than any other.
#[nervix_primitives::test]
async fn a_live_source_that_misses_the_recovery_budget_fails_the_attempt() {
    let (owner, placement, _directory) =
        remote_owner(Duration::from_secs(6), CheckpointStreamCase::Complete).await;
    let source = owner.node.clone();
    let deadline = Instant::now() + Duration::from_millis(500);
    let failure = owner
        .runtime
        .forced_recovery_checkpoint(&placement, None, std::slice::from_ref(&source), deadline)
        .await
        .err()
        .expect("a live source that has not answered within the budget fails the attempt");
    assert!(
        matches!(
            failure.current_context(),
            OwnershipHandoffError::BudgetPassed
        ),
        "{failure:#}"
    );
    assert!(failure.current_context().is_budget_expiry());
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// A live source that is not ready to describe its copy may still hold the only current state.
/// The next attempt asks for the description again rather than resetting from an older copy.
#[nervix_primitives::test]
async fn a_live_source_that_cannot_supply_its_copy_retries_forced_recovery() {
    let (owner, placement, _directory) =
        remote_owner(Duration::ZERO, CheckpointStreamCase::DescriptionNotReady).await;
    let failure = owner
        .runtime
        .forced_recovery_checkpoint(
            &placement,
            None,
            std::slice::from_ref(&owner.node),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .err()
        .expect("a live source can still hold the only recoverable copy");
    assert!(
        matches!(
            failure.current_context(),
            OwnershipHandoffError::BudgetPassed
        ),
        "the recovery must retry while a live source has not supplied its copy: {failure:#}"
    );
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// A source whose opened stream length disagrees with its description, or whose completed bytes
/// have a bad digest, supplies a provably damaged copy. An overlong HTTP/2 body instead fails at
/// the transport boundary before the receiver can prove which copy is damaged.
/// Recovery tries another replica or records an invalid checkpoint when no intact copy remains.
#[nervix_primitives::test]
async fn a_damaged_source_copy_is_skipped_for_forced_recovery() {
    for stream_case in [
        CheckpointStreamCase::WrongOpenedLength,
        CheckpointStreamCase::WrongDigest,
    ] {
        let (owner, placement, _directory) = remote_owner(Duration::ZERO, stream_case).await;
        let recovered = owner
            .runtime
            .forced_recovery_checkpoint(
                &placement,
                None,
                std::slice::from_ref(&owner.node),
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .expect("a permanently damaged source copy cannot delay every attempt");
        assert!(
            recovered.copy.is_none(),
            "a damaged copy is not recoverable"
        );
        assert_eq!(
            recovered.reset_cause,
            OwnershipStateResetCause::InvalidCheckpoint
        );
        owner
            .runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("attached dispatcher")
            .interconnect
            .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
            .await;
    }
}

/// When an HTTP/2 stream ends before its declared byte count, the client sees a transport error:
/// it cannot prove whether the source copy is damaged or the connection simply broke. Retry the
/// selection instead of treating the copy as permanently invalid.
#[nervix_primitives::test]
async fn a_live_source_with_an_interrupted_stream_retries_forced_recovery() {
    let (owner, placement, _directory) =
        remote_owner(Duration::ZERO, CheckpointStreamCase::InterruptedStream).await;
    let failure = owner
        .runtime
        .forced_recovery_checkpoint(
            &placement,
            None,
            std::slice::from_ref(&owner.node),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .err()
        .expect("an interrupted stream does not prove its source copy is damaged");
    assert!(failure.current_context().is_budget_expiry(), "{failure:#}");
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// Another source's copy of the described revision does not make a local copy's newer replacement
/// safe to ignore. Selection must run again so it can discover that newer local revision.
#[nervix_primitives::test]
async fn a_replaced_local_copy_retries_even_when_a_peer_has_the_described_revision() {
    let (owner, placement, _directory) = remote_owner(
        Duration::ZERO,
        CheckpointStreamCase::ChangeLocalOnDescription,
    )
    .await;
    let store = owner
        .runtime
        .inner
        .state_store
        .as_ref()
        .expect("the runtime has a state store");
    store
        .persist_latest_snapshot(&placement, 7, &[1, 2, 3])
        .expect("the first local copy persists");

    let failure = owner
        .runtime
        .forced_recovery_checkpoint(
            &placement,
            None,
            std::slice::from_ref(&owner.node),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .err()
        .expect("a peer's older copy cannot replace the newer local save");
    assert!(
        failure.current_context().is_budget_expiry(),
        "the changed local selection retries recovery: {failure:#}"
    );
    assert_eq!(
        owner
            .runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the current local copy can be read")
            .expect("the current local copy still exists")
            .lsm,
        8
    );
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test]
async fn a_checkpoint_request_waits_for_an_owner_that_answers_slowly() {
    // The owner reads, admits and hashes its state before it answers. While it lives, a slow
    // answer costs the replica latency, never the checkpoint.
    let (owner, placement, _directory) =
        remote_owner(Duration::from_secs(6), CheckpointStreamCase::Complete).await;
    let checkpoint = owner
        .checkpoint_after(&placement, Some(rev(6)))
        .await
        .expect("a live owner's slow answer arrives")
        .expect("the owner holds a checkpoint after revision 6");
    assert_eq!(checkpoint.metadata().lsm, 7);
    owner
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}
