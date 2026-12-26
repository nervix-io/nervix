//! What a step of a key's claim does when a WASM guest's state was replaced on its way, or is newer
//! than the claimant's node knows.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that such a step waits for its own node, or asks the holder again, and that the
//!   refusal of replaced state differs from the lack of a revision.
//! - **Depends on.** The claim steps and what they wait for, a loopback cluster, and the runtime's
//!   state store and published state identities.
//! - **Must not know.** What replaces guest state, or how a unit runs its claims.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_interconnect::{
    FetchStateCheckpoint, RemoteOperationSubject, StateCheckpointRead, StateSnapshotEnvelope,
};
use nervix_models::{
    CheckpointLineage, DomainNodeRef, ModelName, NodeEndpoint, SchemaFingerprint,
    WasmStateGenerations,
};
use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::{
    application::test_fixtures::test_teardown_ceiling,
    runtime::{
        CheckpointOwners, RuntimeStateKind, ScheduledStateAssignment, ScheduledStateIdentity,
        install_unpaced_test_domain,
        partition_holdings::HoldingsTracker,
        state_checkpoint_transfer::envelope_of,
        state_replication::StateReplicationError,
        test_fixtures::{
            attach_loopback_cluster, domain, install_test_domain_revision, named, place_test_units,
            publish_state_identity, string_branch_key, test_execution_revision,
        },
    },
};

/// The unit that releases the key.
const HOLDER: Unit = Unit::partition(1);

/// The unit that takes it over.
const CLAIMANT: Unit = Unit::partition(5);

/// The key that moves.
fn beta() -> Option<BranchKey> {
    string_branch_key("tenant", "beta")
}

/// A key's holder can release guest state of a lifetime that the claimant's own node has yet to
/// apply. The step then waits for that node, which ends the application with an installed
/// revision. A node that can't apply a schedule only publishes its former state identities
/// again, and no revision, so the step is taken again after either.
#[nervix_primitives::test]
async fn a_step_that_found_an_unapplied_lifetime_waits_for_its_own_node() {
    let runtime = Runtime::default();
    let domain = domain("claims");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>("scorer");
    let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
    let attempts = AtomicU64::new(0);
    let ended = CancellationToken::new();
    let mut step = Box::pin(runtime.until_partition_step(&domain, &entity, &ended, || {
        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
        std::future::ready(if attempt < 2 {
            Err(Report::new(PartitionClaimError::UnappliedLifetime {
                unit: HOLDER,
                branch: BranchScope::from(&beta()),
            }))
        } else {
            Ok(attempt)
        })
    }));
    assert!(
        step.as_mut().now_or_never().is_none(),
        "the step waits for its node"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    publish_state_identity(&runtime, &domain, ModelKind::WasmProcessor, processor);
    assert!(step.as_mut().now_or_never().is_none());
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        2,
        "the state identities this node publishes take the step again"
    );

    runtime.announce_installed_revision(&domain);
    let taken = step.await;
    assert!(
        matches!(taken, Some(Ok(2))),
        "the revision this node installs takes the step again, found {taken:?}"
    );
}

/// The state a holder released can be replaced before its claimant fetched it, by a WASM state
/// reset for example. The claimant's node may know of that already, or the holder's node refuses
/// the fetch. The holder answers the release again with what it holds now, so the step asks once
/// more at once, and after that whenever the holder publishes a change.
#[nervix_primitives::test]
async fn a_step_whose_released_state_was_replaced_asks_its_holder_again() {
    let runtime = Runtime::default();
    let local = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &local).await;
    let transport = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("joining the loopback cluster attached the dispatcher")
        .interconnect
        .clone();
    let domain = domain("claims");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>("scorer");
    let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
    let mut revision = test_execution_revision(&domain, Vec::new());
    place_test_units(&mut revision, &entity, [HOLDER], &local);
    install_test_domain_revision(&runtime, &domain, revision, Default::default());

    let branch = BranchScope::from(&beta());
    let refused_fetch = || {
        let gone = RemoteOperationFailure::unavailable(RemoteOperationSubject::entity(
            &domain,
            ModelKind::WasmProcessor,
            processor.clone(),
        ));
        Report::new(gone).change_context(PartitionClaimError::Fetch {
            unit: HOLDER,
            branch,
        })
    };
    let known_here = || {
        Report::new(PartitionClaimError::ReplacedLifetime {
            unit: HOLDER,
            branch,
        })
    };
    let failures: [&dyn Fn() -> Report<PartitionClaimError>; 2] = [&refused_fetch, &known_here];
    for failure in failures {
        let attempts = AtomicU64::new(0);
        let ended = CancellationToken::new();
        let mut step = Box::pin(runtime.until_partition_step(&domain, &entity, &ended, || {
            attempts.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err::<(), _>(failure()))
        }));
        assert!(
            step.as_mut().now_or_never().is_none(),
            "the step waits for its holder"
        );
        let asked = attempts.load(Ordering::SeqCst);
        assert_eq!(
            asked, 2,
            "the holder may have changed before the step followed it, so it is asked again at once"
        );

        let _holdings = HoldingsTracker::begin(
            &runtime,
            DomainNodeUnitRef::new(entity.clone().in_domain(&domain), HOLDER),
            &UnitPartitionTransition {
                parametrizer: named("by_tenant"),
                epoch: PartitionEpochNumber::FIRST.next(),
                current: RelayPartitioning::Whole,
                previous: RelayPartitioning::Whole,
                holding: Default::default(),
                unit: HOLDER,
            },
            [],
        );
        assert!(step.as_mut().now_or_never().is_none());
        assert!(
            attempts.load(Ordering::SeqCst) > asked,
            "what the holder publishes takes the step again"
        );
        drop(step);
    }
    transport.shutdown(test_teardown_ceiling()).await;
}

/// How the fetch of a released checkpoint ended for its claim step.
#[derive(Debug, PartialEq, Eq)]
enum FetchEnd {
    Received,
    /// The holder's node does not serve the state any more, so the holder is asked again.
    Gone,
    Failed,
}

impl FetchEnd {
    fn of<T>(fetched: error_stack::Result<T, StateReplicationError>) -> Self {
        let Err(failure) = fetched else {
            return Self::Received;
        };
        let failure = failure.change_context(PartitionClaimError::Fetch {
            unit: HOLDER,
            branch: BranchScope::from(&beta()),
        });
        if released_state_is_gone(&failure) {
            Self::Gone
        } else {
            Self::Failed
        }
    }
}

/// Once a WASM state reset replaced the guest state a holder released, or the released revision is
/// no longer held, the holder's node refuses it as gone, whether the claimant runs on that node too
/// or asks for it over the interconnect. A claim step tells these precondition refusals from a real
/// integrity failure, which no later answer fixes.
#[nervix_primitives::test]
async fn a_fetch_of_replaced_guest_state_says_that_the_state_is_gone() {
    let directory = tempfile::tempdir().expect("the state directory opens");
    let db = fjall::Database::builder(directory.path())
        .open()
        .expect("the state database opens");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("the runtime opens its state store");
    let node = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &node).await;
    let transport = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("joining the loopback cluster attached the dispatcher")
        .interconnect
        .clone();
    transport.register_outbound_target(node.clone(), NodeEndpoint::from(transport.local_addr()));
    let holder = runtime.clone();
    let requester = node.clone();
    transport
        .register_stream_handler::<FetchStateCheckpoint, _, _>(move |_context, request| {
            let holder = holder.clone();
            let requester = requester.clone();
            async move { holder.stream_state_checkpoint(&requester, request).await }
        })
        .assured("the fixture registers no handler for a checkpoint's stream");

    let domain = domain("claims");
    let processor = named::<ModelName>("scorer");
    let publish = |generations: &WasmStateGenerations| {
        let owners = CheckpointOwners {
            primary: Some(node.clone()),
            executors: BTreeSet::from([node.clone()]),
            replicas: BTreeSet::new(),
        };
        for unit in [HOLDER, CLAIMANT] {
            runtime.publish_unit_state_assignment(
                DomainNodeUnitRef::new(
                    DomainNodeRef::node_in(
                        domain.clone(),
                        ModelKind::WasmProcessor,
                        processor.clone(),
                    ),
                    unit,
                ),
                ScheduledStateAssignment {
                    identity: ScheduledStateIdentity {
                        schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                        inferencer_model: None,
                        wasm_state_generations: Some(generations.clone()),
                    },
                    checkpoint_owners: Some(owners.clone()),
                    checkpoint_lineage: CheckpointLineage::new(0),
                },
            );
        }
    };
    let placement_in = |unit: Unit| {
        runtime
            .owner_state_placement_for_unit(
                &domain,
                RuntimeStateKind::WasmProcessor,
                ModelKind::WasmProcessor,
                processor.clone(),
                unit,
                beta(),
            )
            .expect("the unit has a published state identity")
    };
    let mut generations = WasmStateGenerations::first();
    publish(&generations);
    let released = placement_in(HOLDER);
    let into = placement_in(CLAIMANT);
    let store = runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store");
    store
        .persist_latest_snapshot(&released, 1, &7_u64.to_le_bytes())
        .expect("the released state is stored");
    let stored = store
        .selected_copy(&released)
        .expect("the released state reads")
        .expect("the released state was stored above");
    let described = envelope_of(stored.metadata);
    let missing_revision = StateSnapshotEnvelope {
        lsm: 9,
        ..described.clone()
    };
    let wrong_digest = StateSnapshotEnvelope {
        digest: [described.digest[0].wrapping_add(1); 32],
        ..described.clone()
    };
    let fetch_on_the_holders_node = async |descriptor: &StateSnapshotEnvelope| {
        let fetched = runtime
            .receive_released_checkpoint_into(&node, &released, &into, descriptor)
            .await;
        FetchEnd::of(fetched)
    };
    let fetch_over_the_interconnect = async |descriptor: &StateSnapshotEnvelope| {
        let fetched = runtime
            .receive_state_checkpoint(&node, &released, descriptor, StateCheckpointRead::Published)
            .await;
        FetchEnd::of(fetched)
    };

    for (descriptor, expected) in [
        (&described, FetchEnd::Received),
        (&missing_revision, FetchEnd::Gone),
        (&wrong_digest, FetchEnd::Failed),
    ] {
        assert_eq!(fetch_on_the_holders_node(descriptor).await, expected);
        assert_eq!(fetch_over_the_interconnect(descriptor).await, expected);
    }
    generations.begin_every_branch();
    publish(&generations);
    assert_eq!(
        fetch_on_the_holders_node(&described).await,
        FetchEnd::Gone,
        "the claimant's own node gave up the state it released"
    );
    assert_eq!(
        fetch_over_the_interconnect(&described).await,
        FetchEnd::Gone,
        "the other node gave up the state it released"
    );
    transport.shutdown(test_teardown_ceiling()).await;
}
