//! A place that races the planned move of its key's partition, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the owner that keeps a partition knows every branch an asker was
//!   given, that the owner a move leaves changes nothing while the move holds a copy of its
//!   registry, and that every asker the resting owner refused is answered in the end.
//! - **Depends on.** The production freeze, copy, installation and asking of a partition, and the
//!   Shuttle runner of the model harness.
//! - **Must not know.** How the leader of a move drives its steps, how a question reaches another
//!   node, or how a decision reaches the nodes that follow the partition.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{CoordinationIdentity, EntityGateTargets, NodeUnitRef};

use super::super::{
    tests::{at, subject, tenant},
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
        Self::install(
            &nodes.source,
            "node-1",
            Some(Self::owner(BranchRegistry::new())),
        );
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

    fn owner(registry: BranchRegistry<BranchKey, ()>) -> ParametrizerPartition {
        ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(1024).expect("the check states a positive limit"),
            std::time::Duration::from_secs(60),
            Vec::new(),
            registry,
        )
    }

    /// Installs on `runtime` the service of a schedule that gives the partition to `scheduled`.
    fn install(runtime: &Runtime, scheduled: &str, owner: Option<ParametrizerPartition>) {
        let freeze = OwnershipHandoffFreezeState::of_unit(runtime, partition_key(&subject()));
        runtime.install_partition_service(&ParametrizerPartitionService::new(
            subject(),
            owner,
            node(scheduled),
            RelayPartitioning::Whole,
            runtime.next_branch_place_request(),
            freeze,
        ));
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
        Ok(owner.place(key.clone(), at(2)).incarnation)
    }

    /// Asks for a branch of `key` as an entry point on `node-1` does with the first record of the
    /// key in hand, and returns the branch it was given.
    async fn place(self, key: BranchKey) -> u64 {
        loop {
            nervix_primitives::task::consume_budget().await;
            let placed = self
                .source
                .ask_partition_owner(|| self.ask_for_place(&key))
                .await;
            match placed {
                Ok(incarnation) => return incarnation,
                // The schedule changed between the entry point's look at it and the owner's lock.
                // The entry point asks again after its retry interval.
                Err(_) => nervix_primitives::task::yield_now().await,
            }
        }
    }

    /// Freezes the partition's drained unit on `node-1` and copies its registry, as the leader of
    /// the move asks that node to.
    async fn copy(&self) -> PersistedRuntimeStateEntry {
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
        let mut next = Self::owner(BranchRegistry::new());
        for entry in decode_branch_lru_snapshot(&copied.payload).expect("the copy decodes") {
            next.restore_entry(
                entry.key.expect("a partition's branches have keys"),
                entry.last_ingestion,
                entry.incarnation,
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

/// The branch of `key` that the owner on `runtime` knows.
async fn known_branch(runtime: &Runtime, key: &BranchKey) -> Option<u64> {
    let service = runtime
        .branch_partition_service(&subject())
        .expect("the node has a service of the partition");
    let owner = service.owner.lock().await;
    let owner = owner.as_ref().expect("the node owns the partition");
    owner
        .registry
        .snapshot_entries()
        .into_iter()
        .find(|entry| entry.key == *key)
        .map(|entry| entry.incarnation)
}

/// An entry point asks for a branch while the partition moves to another node. Wherever the place
/// lands against the copy and the installation, the partition's next owner knows the branch the
/// entry point was given. The hold of the move ends only after the place was answered, because a
/// node may end it only once work that waits for that very place is done: the installation alone has
/// to wake the entry point. An entry point left waiting is a deadlock, which Shuttle reports.
fn a_place_racing_a_committed_move() {
    shuttle::future::block_on(async {
        let nodes = MovingPartition::new();
        let acme = tenant("acme");
        let placing = nervix_primitives::task::spawn(nodes.clone().place(acme.clone()));
        let copied = nodes.copy().await;
        nodes.commit(&copied);
        let placed = placing.await.assured(MODEL_TASK_JOINS);
        nodes.release();
        assert_eq!(
            known_branch(&nodes.destination, &acme).await,
            Some(placed),
            "the next owner knows every branch an entry point was given"
        );
    });
}

#[test]
fn shuttle_a_branch_placed_during_a_committed_move_is_known_to_the_next_owner() {
    check_interleavings(a_place_racing_a_committed_move);
}

/// An entry point asks for a branch while the partition is about to move, and the move is given up.
/// The owner changes nothing while the move holds a copy of its registry, so a move that is given up
/// leaves it as it was. The end of the hold then wakes the entry point, and the same owner gives it
/// its branch.
fn a_place_racing_a_move_that_is_given_up() {
    shuttle::future::block_on(async {
        let nodes = MovingPartition::new();
        let acme = tenant("acme");
        let placing = nervix_primitives::task::spawn(nodes.clone().place(acme.clone()));
        let copied = nodes.copy().await;
        let named_by_the_copy = decode_branch_lru_snapshot(&copied.payload)
            .expect("the copy decodes")
            .into_iter()
            .find(|entry| entry.key.as_ref() == Some(&acme))
            .map(|entry| entry.incarnation);
        nervix_primitives::task::yield_now().await;
        assert_eq!(
            known_branch(&nodes.source, &acme).await,
            named_by_the_copy,
            "the owner changes nothing while a move holds a copy of its registry"
        );
        nodes.release();
        let placed = placing.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            known_branch(&nodes.source, &acme).await,
            Some(placed),
            "the owner that stays knows every branch an entry point was given"
        );
    });
}

#[test]
fn shuttle_a_branch_placed_while_a_move_is_given_up_is_known_to_the_owner_that_stays() {
    check_interleavings(a_place_racing_a_move_that_is_given_up);
}
