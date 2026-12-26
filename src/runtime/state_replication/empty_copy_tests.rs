//! What a replica makes of the empty copies a forced recovery leaves of the states it had to begin
//! again, because no server that survived had a copy of them.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** That a unit's list of branches without a branch, numbered 0 in the run the recovery
//!   began, takes the place of any list of an earlier run and gives way to the next one of its own
//!   run. That a copy without a byte is the whole state of a WASM guest that starts over, and is no
//!   list of branches.
//! - **Depends on.** The server of the replica-save tests, the empty copies the recovery itself
//!   makes, and the production installation of an owner's copies on a replica.
//! - **Must not know.** How a recovery looks for surviving copies, how a copy travelled, or
//!   placement decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::WasmStateGenerations;

use super::*;
use crate::runtime::{branch_lifecycle_snapshot, string_branch_key};

/// A server that replicates one unit, whose owner runs on another server in its later run.
struct Replica {
    server: SavingServer,
    /// The unit's owner, as the server asks it for copies.
    owner: RemoteStateOwner,
    /// Where the unit's list of branches is placed.
    list: RuntimeStatePlacement,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
}

/// A list of branches a replica holds.
#[derive(Debug, PartialEq, Eq)]
struct HeldList {
    revision: CheckpointRevision,
    branches: Vec<Option<BranchKey>>,
}

impl Replica {
    fn of(kind: ModelKind, name: &str) -> Self {
        let server = SavingServer::new();
        let owner = named::<ClusterNodeName>("node-1");
        let list = placement(
            RuntimeState::BranchLru {
                schema: unchanged_schema_fingerprint(),
            },
            kind,
            name,
            LATER_RUN,
        );
        let wasm_state_generations = match kind {
            ModelKind::WasmProcessor => Some(WasmStateGenerations::first()),
            _ => None,
        };
        server.runtime.publish_state_assignment(
            list.entity(),
            ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(LATER_RUN),
                identity: ScheduledStateIdentity {
                    schema_fingerprint: unchanged_schema_fingerprint(),
                    inferencer_model: None,
                    wasm_state_generations,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner.clone()]),
                    replicas: BTreeSet::from([server.local.clone()]),
                }),
            },
        );
        let lifecycle = server.runtime.replicated_branch_lifecycle(&list);
        let (_, never_stops) = watch::channel(false);
        let owner = RemoteStateOwner::new(
            server.runtime.clone(),
            owner,
            server.local.clone(),
            lifecycle.clone(),
            never_stops,
        );
        Self {
            server,
            owner,
            list,
            lifecycle,
        }
    }

    /// Installs `list` as a list the owner sent.
    async fn take(&self, list: PersistedRuntimeStateEntry) -> RuntimeStateResult<()> {
        self.server
            .runtime
            .install_replica_branch_lifecycle(&self.owner, &self.list, list, &self.lifecycle)
            .await
    }

    /// The list the server holds in memory, which is the one its store keeps.
    fn held(&self) -> Option<HeldList> {
        let held = self.lifecycle.latest().map(|list| list.snapshot().clone());
        let stored = self
            .server
            .store()
            .latest_snapshot(&self.list)
            .assured("the stored list reads back");
        assert_eq!(held, stored, "a replica holds the list its store keeps");
        let held = held?;
        let branches =
            decode_branch_lru_snapshot(&held.payload).assured("the list a replica holds decodes");
        Some(HeldList {
            revision: held.revision(),
            branches: branches.into_iter().map(|branch| branch.key).collect(),
        })
    }

    /// The list a recovery makes of a unit it begins again.
    fn begun_again(&self) -> PersistedRuntimeStateEntry {
        let list = self
            .server
            .runtime
            .empty_ownership_handoff_snapshot(&self.list)
            .assured("a list without a branch encodes");
        assert_eq!(
            list.revision(),
            revision(LATER_RUN, 0),
            "a recovery numbers the list it begins 0 in the owner's new run"
        );
        list
    }
}

fn tenant(name: &str) -> Option<BranchKey> {
    string_branch_key("tenant", name)
}

/// The list of `branches` that the owner numbered `lsm` in its run `run`.
fn list_of(run: u64, lsm: u64, branches: &[Option<BranchKey>]) -> PersistedRuntimeStateEntry {
    let mut list = branch_lifecycle_snapshot(lsm, branches);
    list.lineage = CheckpointLineage::new(run);
    list
}

/// The server that was lost comes back as a replica of the unit it had owned. Its store still keeps
/// the list of the run before, under a greater number than any list the new owner has made. The
/// empty list the recovery began takes its place all the same, on the disk too, and the branches it
/// does not name lose their copies. The next list of the new owner then replaces the empty one. A
/// replica that compared the numbers alone would go on naming branches that are gone, and would
/// refuse the new owner's lists until their number caught up.
#[nervix_primitives::test]
async fn a_replica_takes_the_empty_list_of_a_unit_that_a_recovery_began_again() {
    let replica = Replica::of(ModelKind::WindowProcessor, "recent_orders");
    let lost = [tenant("acme"), tenant("globex")];
    replica
        .take(list_of(EARLIER_RUN, 5, &lost))
        .await
        .assured("the server keeps the list of the run before");
    let window = RuntimeStatePlacement {
        branch_key: tenant("acme"),
        ..placement(
            RuntimeState::WindowProcessor {
                schema: unchanged_schema_fingerprint(),
            },
            ModelKind::WindowProcessor,
            "recent_orders",
            EARLIER_RUN,
        )
    };
    replica
        .lifecycle
        .hold_passive_checkpoint(&window, revision(EARLIER_RUN, 3));

    replica
        .take(replica.begun_again())
        .await
        .assured("the replica takes the empty list");
    assert_eq!(
        replica.held(),
        Some(HeldList {
            revision: revision(LATER_RUN, 0),
            branches: Vec::new(),
        })
    );
    assert_eq!(
        replica.lifecycle.passive_checkpoint(&window),
        None,
        "a branch the list does not name has no copy"
    );

    let first = [tenant("initech")];
    replica
        .take(list_of(LATER_RUN, 1, &first))
        .await
        .assured("the replica takes the new owner's first list");
    assert_eq!(
        replica.held(),
        Some(HeldList {
            revision: revision(LATER_RUN, 1),
            branches: first.to_vec(),
        })
    );
}

/// The same empty list on a server that never had one. It is a list like any other: a replica that
/// took its number for "no list yet" would hold nothing, and would never tell the owner that it has
/// what the owner has.
#[nervix_primitives::test]
async fn a_replica_without_a_list_takes_an_empty_one() {
    let replica = Replica::of(ModelKind::WindowProcessor, "recent_orders");
    assert_eq!(replica.held(), None);
    replica
        .take(replica.begun_again())
        .await
        .assured("the replica takes the empty list");
    assert_eq!(
        replica.held(),
        Some(HeldList {
            revision: revision(LATER_RUN, 0),
            branches: Vec::new(),
        })
    );
}

/// A list without a branch still has bytes, so a copy without any is a damaged one, whatever its
/// run and its number say. The replica refuses it and keeps the list it has. Read as a list of no
/// branches, it would have the replica let go of every copy it keeps for the unit.
#[nervix_primitives::test]
async fn a_replica_refuses_a_list_without_a_byte() {
    let replica = Replica::of(ModelKind::WindowProcessor, "recent_orders");
    let branches = [tenant("acme")];
    replica
        .take(list_of(EARLIER_RUN, 5, &branches))
        .await
        .assured("the replica takes the owner's list");
    let damaged = PersistedRuntimeStateEntry {
        lineage: CheckpointLineage::new(LATER_RUN),
        lsm: 0,
        payload: Vec::new(),
    };
    assert!(
        replica.take(damaged).await.is_err(),
        "a copy without a byte is no list"
    );
    assert_eq!(
        replica.held(),
        Some(HeldList {
            revision: revision(EARLIER_RUN, 5),
            branches: branches.to_vec(),
        })
    );
}

/// A WASM guest that a recovery starts over has saved nothing, so its copy has no byte and is whole
/// as soon as it begins. The replica files it under the new run, in place of what the guest saved in
/// the run before. A replica that waited for a first byte, or took a copy of nothing for no copy,
/// would keep the earlier save, and the next recovery would hand it to a guest that started without
/// it.
#[nervix_primitives::test]
async fn a_replica_takes_the_copy_without_a_byte_of_a_guest_that_starts_over() {
    let replica = Replica::of(ModelKind::WasmProcessor, "scored_orders");
    let runtime = &replica.server.runtime;
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .assured("the test runtime has a state store");
    let guest = placement(
        RuntimeState::WasmProcessor {
            schema: unchanged_schema_fingerprint(),
            generation: WasmStateGenerations::first().default_generation(),
        },
        ModelKind::WasmProcessor,
        "scored_orders",
        LATER_RUN,
    );
    let saved_before = PersistedRuntimeStateEntry {
        lineage: CheckpointLineage::new(EARLIER_RUN),
        lsm: 5,
        payload: b"three orders".to_vec(),
    };
    store
        .persist_captured_snapshot(&guest, &saved_before)
        .assured("the replica keeps what the guest saved in the run before");

    let nothing = runtime
        .empty_forced_branch_state_snapshot(&guest)
        .await
        .assured("a guest that starts over has a copy");
    assert_eq!(nothing.revision(), revision(LATER_RUN, 0));
    assert_eq!(
        nothing.payload,
        Vec::<u8>::new(),
        "a guest that starts over has saved nothing"
    );
    let described = CheckpointMetadata {
        lineage: nothing.lineage,
        lsm: nothing.lsm,
        length: 0,
        digest: *blake3::hash(&nothing.payload).as_bytes(),
    };
    let received = RuntimeStateStore::receive_copy(store, &guest, described)
        .await
        .assured("the replica begins to receive the copy")
        .finish()
        .await
        .assured("a copy without a byte has arrived once it begins");
    let held = runtime
        .install_replica_branch_checkpoint(
            &replica.owner,
            &guest,
            received,
            &replica.lifecycle,
            Held::Revision(saved_before.revision()),
        )
        .await
        .assured("the replica takes the copy");
    assert_eq!(held, Held::Revision(revision(LATER_RUN, 0)));
    assert_eq!(
        store
            .latest_snapshot(&guest)
            .assured("the stored copy reads back"),
        Some(nothing)
    );
}
