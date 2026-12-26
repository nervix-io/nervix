//! Places that race the planned move of their keys' partition, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the owner that keeps a partition knows every branch an asker was
//!   given, that the owner a move leaves changes nothing while the move holds a copy of its
//!   registry, and that every asker the resting owner refused is answered in the end.
//! - **Depends on.** The production freeze, copy, installation and asking of a partition, and the
//!   Shuttle runner of the model harness.
//! - **Must not know.** How the leader of a move drives its steps, in which order a node applies
//!   what a schedule changes, how a question reaches another node, or how a decision reaches the
//!   nodes that follow the partition.
//!
//! An asker needs few steps, so one that starts before the copy is nearly always answered before
//! it. A second asker therefore starts after the copy, and the move ends only once an owner
//! answered it. So in every schedule an asker meets the resting owner, and the end of the move
//! races what that asker does next: it begins to watch one thing after another that can end the
//! move, asks again after each, and then waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{CoordinationIdentity, EntityGateTargets, NodeUnitRef};
use nervix_primitives::task::JoinHandle;

use super::super::{
    tests::{at, ordered, subject, tenant},
    *,
};
use crate::runtime::decode_branch_lru_snapshot;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).expect("the check names a valid node")
}

fn coordination() -> CoordinationIdentity {
    CoordinationIdentity::new(node("node-3"), 1, 1)
}

/// A branch as an entry point was given it, or as a registry or a copy of one names it.
#[derive(Debug, PartialEq, Eq)]
struct NamedBranch {
    key: BranchKey,
    incarnation: u64,
}

/// An entry point on `node-1` that asks for a branch with the first record of a key in hand.
struct AskingEntryPoint {
    placing: JoinHandle<NamedBranch>,
    /// Whether an owner answered the entry point, whatever its answer was.
    answered: watch::Receiver<bool>,
}

impl AskingEntryPoint {
    async fn until_answered(&mut self) {
        self.answered
            .wait_for(|answered| *answered)
            .await
            .expect("the entry point asks until it has its branch");
    }

    /// The branch the entry point is given in the end. One left waiting is a deadlock, which
    /// Shuttle reports.
    async fn placed(self) -> NamedBranch {
        self.placing.await.assured(MODEL_TASK_JOINS)
    }
}

/// The two nodes of a planned move of the one partition: `node-1`, whose owner decides until the
/// move is committed, and `node-2`, whose owner decides from then on.
#[derive(Clone)]
struct MovingPartition {
    source: Runtime,
    destination: Runtime,
}

impl MovingPartition {
    fn new() -> Self {
        let nodes = Self {
            source: Runtime::default(),
            destination: Runtime::default(),
        };
        Self::install(&nodes.source, "node-1", Some(Self::owner()));
        nodes
    }

    fn entity() -> NodeRef {
        NodeRef::new(
            ModelKind::Parametrizer,
            ModelName::from(&subject().parametrizer),
        )
    }

    /// What the move holds: the partition's unit alone.
    fn targets() -> EntityGateTargets {
        EntityGateTargets::Units(vec![NodeUnitRef::new(Self::entity(), subject().unit)])
    }

    fn owner() -> ParametrizerPartition {
        ParametrizerPartition::new(
            subject(),
            Some(NonZeroUsize::new(1024).expect("the check states a positive limit")),
            std::time::Duration::from_secs(60),
            Vec::new(),
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
        )
    }

    /// Installs on `runtime` the service of a schedule that gives the partition to `scheduled`.
    fn install(runtime: &Runtime, scheduled: &str, owner: Option<ParametrizerPartition>) {
        let freeze = OwnershipHandoffFreezeState::of_unit(runtime, partition_key(&subject()));
        let subject = subject();
        let changes = runtime.parametrizer_branch_changes(&subject.domain, &subject.parametrizer);
        runtime.install_partition_service(
            &ParametrizerPartitionService::new(
                subject,
                owner,
                node(scheduled),
                RelayPartitioning::Whole,
                tenant_order(),
                runtime.next_branch_place_request(),
                freeze,
                None,
                changes,
            ),
            None,
        );
    }

    /// Asks for a branch of `key` once, at the owner that the schedule installed on `node-1` names.
    async fn ask_for_place(
        &self,
        key: &BranchKey,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        let scheduled = self.source.branch_partition_owner(&subject())?;
        let owner = if scheduled == node("node-1") {
            &self.source
        } else {
            &self.destination
        };
        let service = owner.branch_partition_service(&subject())?;
        let mut owner = owner
            .partition_owner_for_request(&service)
            .await
            .map_err(|failure| Report::new(BranchOwnershipError::Refused(failure)))?;
        Ok(owner.place(ordered(key), at(2)).incarnation)
    }

    /// Asks for a branch of `key` until an owner gives one, as an entry point on `node-1` does, and
    /// says in `answered` when an owner answered.
    async fn place(self, key: BranchKey, answered: watch::Sender<bool>) -> NamedBranch {
        loop {
            nervix_primitives::task::consume_budget().await;
            let placed = self
                .source
                .ask_partition_owner(
                    || async {
                        let answer = self.ask_for_place(&key).await;
                        answered.send_replace(true);
                        answer
                    },
                    std::future::pending(),
                )
                .await;
            match placed {
                Ok(incarnation) => return NamedBranch { key, incarnation },
                // The schedule changed between the entry point's look at it and the owner's lock.
                // The entry point asks again after its retry interval.
                Err(_) => nervix_primitives::task::yield_now().await,
            }
        }
    }

    /// The first record of the tenant `name` reaches an entry point.
    fn first_record_of(&self, name: &str) -> AskingEntryPoint {
        let (answers, answered) = watch::channel(false);
        let placing = nervix_primitives::task::spawn(self.clone().place(tenant(name), answers));
        AskingEntryPoint { placing, answered }
    }

    /// Freezes the partition's drained unit on `node-1`, as the leader of the move asks that node
    /// to.
    fn freeze(&self) {
        let subject = subject();
        let drained = self.source.freeze_drained_ownership_handoff(
            &coordination(),
            &subject.domain,
            &[],
            &Self::targets(),
        );
        assert!(
            drained.is_drained(),
            "no relay feeds a parametrizer, so its hold has nothing to wait for"
        );
    }

    /// Copies the frozen partition's registry on `node-1`, as the leader of the move asks that node
    /// to.
    async fn copy(&self) -> PersistedRuntimeStateEntry {
        let subject = subject();
        self.source
            .copy_parametrizer_partition_for_move(
                &coordination(),
                &subject.domain,
                &Self::entity(),
                subject.unit,
            )
            .await
            .expect("the move holds the unit it copies")
    }

    /// Installs the committed schedule on both nodes. `node-2` builds its owner from the copy.
    fn commit(&self, copied: &PersistedRuntimeStateEntry) {
        let mut next = Self::owner();
        for entry in decode_branch_lru_snapshot(&copied.payload).expect("the copy decodes") {
            let key = entry.key.expect("a partition's branches have keys");
            next.restore_entry(
                ordered(&key),
                entry.last_ingestion,
                entry.incarnation,
                entry.wasm,
            );
        }
        next.registry.set_version(copied.lsm);
        next.table.version = copied.lsm;
        Self::install(&self.destination, "node-2", Some(next));
        Self::install(&self.source, "node-2", None);
    }

    /// Ends the move's hold on `node-1`.
    fn release(&self) {
        let node = &self.source.inner;
        Runtime::lift_ownership_freeze(
            &node.frozen_ownership_handoff_entities,
            &node.handoff_releases,
            &subject().domain,
            &Self::targets(),
            &coordination(),
        );
    }
}

/// The branches the owner on `runtime` knows.
async fn known_branches(runtime: &Runtime) -> Vec<NamedBranch> {
    let service = runtime
        .branch_partition_service(&subject())
        .expect("the node has a service of the partition");
    let owner = service.owner.lock().await;
    let owner = owner.as_ref().expect("the node owns the partition");
    owner
        .registry
        .snapshot_entries()
        .into_iter()
        .map(|entry| NamedBranch {
            key: entry.key,
            incarnation: entry.incarnation,
        })
        .collect()
}

/// The branches the copy of a registry names.
fn copied_branches(copied: &PersistedRuntimeStateEntry) -> Vec<NamedBranch> {
    decode_branch_lru_snapshot(&copied.payload)
        .expect("the copy decodes")
        .into_iter()
        .map(|entry| NamedBranch {
            key: entry.key.expect("a partition's branches have keys"),
            incarnation: entry.incarnation,
        })
        .collect()
}

/// Two entry points ask for branches while the partition moves to another node, one of them as the
/// registry is copied and one after that. Wherever their places land against the copy and the
/// installation, the partition's next owner knows the branches they were given. The hold of the
/// move ends only after both were answered, because a node may end it only once work that waits for
/// those very places is done: the installation alone has to wake an entry point that waits.
fn a_place_racing_a_committed_move() {
    shuttle::future::block_on(async {
        let nodes = MovingPartition::new();
        nodes.freeze();
        let beside_the_copy = nodes.first_record_of("acme");
        let copied = nodes.copy().await;
        let mut after_the_copy = nodes.first_record_of("globex");
        after_the_copy.until_answered().await;
        nodes.commit(&copied);
        let placed = [
            beside_the_copy.placed().await,
            after_the_copy.placed().await,
        ];
        nodes.release();
        let known = known_branches(&nodes.destination).await;
        for branch in &placed {
            assert!(
                known.contains(branch),
                "the next owner knows every branch an entry point was given: {branch:?} is not \
                 among {known:?}"
            );
        }
    });
}

#[test]
fn shuttle_a_branch_placed_during_a_committed_move_is_known_to_the_next_owner() {
    check_interleavings(a_place_racing_a_committed_move);
}

/// Two entry points ask for branches while the partition is about to move, one of them as the
/// registry is copied and one after that, and the move is given up. The owner changes nothing while
/// the move holds a copy of its registry, so a move that is given up leaves it as it was. The end of
/// the hold then wakes an entry point that waits, and the same owner gives it its branch.
fn a_place_racing_a_move_that_is_given_up() {
    shuttle::future::block_on(async {
        let nodes = MovingPartition::new();
        nodes.freeze();
        let beside_the_copy = nodes.first_record_of("acme");
        let copied = nodes.copy().await;
        let mut after_the_copy = nodes.first_record_of("globex");
        after_the_copy.until_answered().await;
        assert_eq!(
            known_branches(&nodes.source).await,
            copied_branches(&copied),
            "the owner changes nothing while a move holds a copy of its registry"
        );
        nodes.release();
        let placed = [
            beside_the_copy.placed().await,
            after_the_copy.placed().await,
        ];
        let known = known_branches(&nodes.source).await;
        for branch in &placed {
            assert!(
                known.contains(branch),
                "the owner that stays knows every branch an entry point was given: {branch:?} is \
                 not among {known:?}"
            );
        }
    });
}

#[test]
fn shuttle_a_branch_placed_while_a_move_is_given_up_is_known_to_the_owner_that_stays() {
    check_interleavings(a_place_racing_a_move_that_is_given_up);
}
