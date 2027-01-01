//! A replica tells a sync that it holds a unit's copy only once the copy is where a failover looks
//! for it, and for a durable sync only once a power failure leaves it there.
//!
//! Layer: test harness.
//!
//! - **Owns.** What a replica answers while the copy of a unit catches up, and what its store has
//!   when it answers.
//! - **Depends on.** The production tasks and writers of an installed graph and its state store.
//! - **Must not know.** The statement behind a sync, or how a copy or the question travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::DomainOffsetPosition;
use nervix_execution::Cancellation;
use nervix_interconnect::{
    RemoteOperationFailure, RemoteOperationSubject, Transport, domain_sync::UnitCopyMarks,
};
use nervix_models::{
    CheckpointLineage, CoordinationIdentity, ModelKind, NodeEndpoint, SchemaFingerprint, Unit,
};
use nervix_primitives::{
    sync::{
        Arc,
        mpsc::{self, error::TryRecvError},
    },
    task::{JoinHandle, yield_now},
    time::timeout,
};

use super::{
    super::fixtures::{CLUSTER, OWNER, REPLICA, SyncedServer, TOPIC, WAIT, unit},
    *,
};
use crate::{
    application::test_fixtures::test_teardown_ceiling,
    runtime::{
        DescribeStateSnapshot, MaterializedGeneration, MaterializedGenerationRecord,
        ReplicatedKafkaOffsetState, ReplicatedMaterializedRelayState, RestoredMaterializedSnapshot,
        RuntimeState, StateReplicationRoles, named, state_replication::routing::ReplicatedState,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// More readings than a test leaves unread.
const UNREAD_READINGS: usize = 16;

/// How many turns a test gives the tasks beside it before it concludes that they announce nothing.
const TURNS: usize = 100;

/// More rounds than a replica finishes for a sync without repeating one: that of its first
/// synchronization, and the one the sync asked for.
const REPEATED_ROUNDS: usize = 4;

/// A state a replica can have in its memory alone until its own writer stores it: offsets it
/// copied, and a relay's rows that it read for a promotion which then failed.
#[derive(Debug, Clone, Copy)]
enum CopiedInMemory {
    Rows,
    Offsets,
}

impl CopiedInMemory {
    fn unit(self) -> NodeUnitRef {
        match self {
            Self::Rows => unit(ModelKind::Relay, "latest"),
            Self::Offsets => unit(ModelKind::Ingestor, "source"),
        }
    }

    fn kind(self) -> RuntimeStateKind {
        match self {
            Self::Rows => RuntimeStateKind::MaterializedRelay,
            Self::Offsets => RuntimeStateKind::KafkaOffset,
        }
    }
}

/// What a replica announces of the copy of one unit.
struct FollowedReadings {
    readings: mpsc::Receiver<UnitCopyStatus>,
    following: JoinHandle<()>,
}

impl FollowedReadings {
    async fn next(&mut self) -> UnitCopyStatus {
        timeout(WAIT, self.readings.recv())
            .await
            .assured("the replica announces its copy in time")
            .assured("the replica follows its copy for as long as it is asked")
    }

    /// Whether the replica announced nothing new, after everything that was ready to run did.
    async fn stays(&mut self) -> bool {
        for _ in 0..TURNS {
            nervix_primitives::task::consume_budget().await;
            yield_now().await;
        }
        matches!(self.readings.try_recv(), Err(TryRecvError::Empty))
    }
}

impl Drop for FollowedReadings {
    fn drop(&mut self) {
        self.following.abort();
    }
}

/// Wait until the replica has finished more rounds of copying than it does unless it repeats one.
async fn until_rounds_repeat(copies: &UnitCopies) {
    let mut rounds = copies.rounds.subscribe();
    for _ in 0..REPEATED_ROUNDS {
        nervix_primitives::task::consume_budget().await;
        timeout(WAIT, rounds.changed())
            .await
            .assured("the replica repeats the round in time")
            .assured("the test holds what reports the rounds");
    }
}

impl SyncedServer {
    /// Have the units' owner join the cluster, where it refuses every replica that asks for the rows
    /// of a relay. No later send of a request avoids a refusal, so the round that asked ends with it.
    async fn joined_by_refusing_owner(&self) -> Transport {
        let name = named::<ClusterNodeName>(OWNER);
        let owner = self.authority.interconnect(CLUSTER, &name).await;
        owner
            .register_handler::<DescribeStateSnapshot, _, _>(|_context, request| async move {
                let subject = RemoteOperationSubject::state(&request.placement);
                Err(RemoteOperationFailure::not_ready(subject))
            })
            .assured("the owner answers such a request in one way");
        self.transport
            .register_outbound_target(name.clone(), NodeEndpoint::from(owner.local_addr()));
        self.transport
            .replace_live_nodes(&BTreeSet::from([self.local.clone(), name]));
        owner
    }

    /// What a copy has to hold that has `changes` changes of the unit's present history.
    fn marks(&self, copied: CopiedInMemory, changes: u64) -> UnitCopyMarks {
        let unit = copied.unit();
        UnitCopyMarks {
            states: vec![StateMark {
                state: self.placement(&unit, copied.kind()).state,
                revision: CheckpointRevision::new(self.lineage(&unit), changes),
            }],
            branches: None,
        }
    }

    /// Follow this server's copy of `unit` up to `marks`, as the unit's owner asks it to.
    fn follow(&self, unit: NodeUnitRef, marks: UnitCopyMarks, durable: bool) -> FollowedReadings {
        let request = UnitCopyRequest {
            coordination: CoordinationIdentity::new(named(OWNER), 1, 1),
            domain: self.domain.clone(),
            unit,
            durable,
            marks,
        };
        let runtime = self.runtime.clone();
        let local = self.local.clone();
        let (announced, readings) = mpsc::channel(UNREAD_READINGS);
        let following = nervix_primitives::task::spawn(async move {
            let ended = runtime.follow_unit_copy(&local, &request, |status| {
                announced
                    .try_send(status)
                    .assured("the test reads what the replica announces");
            });
            let Err(error) = ended.await;
            panic!("the replica gave its copy up: {error:#}");
        });
        FollowedReadings {
            readings,
            following,
        }
    }

    /// Take the owner's copy with `changes` changes into memory alone, and finish a round of the
    /// task that copies the unit.
    fn take_copy(&self, copied: CopiedInMemory, changes: u64) {
        match copied {
            CopiedInMemory::Rows => self.take_rows(changes),
            CopiedInMemory::Offsets => self.take_offsets(changes),
        }
        self.unit_copies(&copied.unit()).finish_round();
    }

    fn take_rows(&self, changes: u64) {
        let state = self
            .state(
                &CopiedInMemory::Rows.unit(),
                RuntimeStateKind::MaterializedRelay,
            )
            .assured("the replica has room for the relay's rows");
        let ReplicatedState::MaterializedRelay(state) = state.as_ref() else {
            panic!("a relay keeps rows");
        };
        let row = test_runtime_row([(
            "tenant".to_string(),
            RuntimeValue::String("acme".to_string()),
        )]);
        let copy = RestoredMaterializedSnapshot::from_captured_generation(
            self.runtime.executor(),
            MaterializedGeneration::new(
                changes,
                changes,
                row.arrow_schema(),
                vec![MaterializedGenerationRecord {
                    _identity: None,
                    branch: None,
                    row,
                    standing: Default::default(),
                }],
            ),
        );
        ReplicatedMaterializedRelayState::current_installer(state)
            .assured("a replica installs its owner's copies")
            .install(copy)
            .assured("the replica takes the copy");
    }

    fn take_offsets(&self, changes: u64) {
        let placement = self.placement(
            &CopiedInMemory::Offsets.unit(),
            RuntimeStateKind::KafkaOffset,
        );
        let owned = Arc::new(
            ReplicatedKafkaOffsetState::new(placement.clone(), None)
                .assured("an owner without a stored save starts empty"),
        );
        let owner = ReplicatedKafkaOffsetState::bind(
            &owned,
            StateReplicationRoles::owned_by(None),
            None,
            1,
        )
        .originator
        .assured("the only server commits offsets");
        for offset in 0..changes {
            owner
                .apply_committed_offset(&DomainOffsetPosition {
                    topic: TOPIC.to_string(),
                    partition: 0,
                    offset: i64::try_from(offset).assured("a test's offset fits i64"),
                })
                .assured("the owner keeps its assignment");
        }
        let copy = owner
            .read()
            .latest_snapshot()
            .assured("the owner's offsets encode");
        self.runtime
            .replicated_kafka_offset_state(
                placement,
                Some(named(OWNER)),
                vec![named(REPLICA)],
                1,
                Some(&named(REPLICA)),
            )
            .assured("the replica has room for the offsets")
            .installer
            .assured("a replica installs its owner's copies")
            .install_cancellable_snapshot(
                copy.revision(),
                &copy.payload,
                &Cancellation::cooperative(),
            )
            .assured("the replica takes the copy");
    }

    /// Where the tasks that copy `unit` report their rounds.
    fn unit_copies(&self, unit: &NodeUnitRef) -> UnitCopies {
        self.runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the graph is installed")
            .placement_tasks
            .get(unit)
            .assured("the replica runs tasks that copy the unit")
            .copies
            .clone()
    }
}

/// A failover starts from what a replica stored. These copies are in its memory alone, and its own
/// regular save is an hour away, so the replica stores them before it answers.
#[nervix_primitives::test]
async fn a_copy_counts_once_the_replica_has_stored_it() {
    for copied in [CopiedInMemory::Rows, CopiedInMemory::Offsets] {
        nervix_primitives::task::consume_budget().await;
        let server = SyncedServer::start(REPLICA).await;
        server.install(&[REPLICA]).await;
        let marks = server.marks(copied, 5);
        let marked = marks.states[0].revision;
        let mut readings = server.follow(copied.unit(), marks, false);
        assert_eq!(readings.next().await, UnitCopyStatus::Behind);

        server.take_copy(copied, 3);
        assert!(
            readings.stays().await,
            "{copied:?}: 3 of 5 changes are too few"
        );

        server.take_copy(copied, 5);
        assert_eq!(readings.next().await, UnitCopyStatus::Held);
        assert_eq!(server.stored(&copied.unit(), copied.kind()), Some(marked));
    }
}

/// What a replica stored without forcing it is still in the memory of its operating system. For a
/// durable sync it answers once its disk has the copy. The rows of a relay are there either way,
/// because each save of them is forced for its own sake; a save of offsets is not.
#[nervix_primitives::test]
async fn only_a_durable_confirmation_leaves_the_copy_on_the_disk_when_the_power_fails() {
    for durable in [true, false] {
        for copied in [CopiedInMemory::Rows, CopiedInMemory::Offsets] {
            nervix_primitives::task::consume_budget().await;
            let server = SyncedServer::start(REPLICA).await;
            server.store().watch_disk(server.directory.path());
            server.install(&[REPLICA]).await;
            let marks = server.marks(copied, 5);
            let marked = marks.states[0].revision;
            let placement = server.placement(&copied.unit(), copied.kind());
            let mut readings = server.follow(copied.unit(), marks, durable);
            assert_eq!(readings.next().await, UnitCopyStatus::Behind);
            server.take_copy(copied, 5);
            assert_eq!(readings.next().await, UnitCopyStatus::Held);

            let restarted =
                SyncedServer::start_over(REPLICA, server.store().after_power_failure()).await;
            let left = restarted.stored_at(&placement);
            let on_the_disk = durable || matches!(copied, CopiedInMemory::Rows);
            assert_eq!(
                left,
                on_the_disk.then_some(marked),
                "{copied:?}, durable: {durable}"
            );
        }
    }
}

/// The question of a unit's owner stands while the schedule moves on: the tasks that copy the unit
/// are replaced, this server stops being one of its replicas, and becomes one again.
#[nervix_primitives::test]
async fn a_copy_is_followed_through_every_schedule_the_server_installs() {
    let server = SyncedServer::start(REPLICA).await;
    server.install(&[REPLICA]).await;
    let copied = CopiedInMemory::Rows;
    let mut readings = server.follow(copied.unit(), server.marks(copied, 5), false);
    assert_eq!(readings.next().await, UnitCopyStatus::Behind);

    server.install(&[REPLICA]).await;
    assert!(
        readings.stays().await,
        "the tasks that replaced the first ones have copied nothing yet"
    );
    server.take_copy(copied, 5);
    assert_eq!(readings.next().await, UnitCopyStatus::Held);

    server.install(&[]).await;
    assert_eq!(
        readings.next().await,
        UnitCopyStatus::Behind,
        "a server that is no replica of the unit keeps no copy for its owner"
    );
    server.install(&[REPLICA]).await;
    assert_eq!(
        readings.next().await,
        UnitCopyStatus::Held,
        "the server goes on from the copy it stored"
    );
}

/// Nothing announces when a round that failed would succeed, so a replica repeats it for as long as
/// a sync waits for the copy. The next offer of the owner can be an hour away, and the sync does not
/// wait for it. Here every round fails, because the owner refuses whatever it is asked.
#[nervix_primitives::test]
async fn a_round_that_failed_is_repeated_however_rarely_owners_offer_their_states() {
    let server = SyncedServer::start_with_hourly_offers(REPLICA).await;
    let owner = server.joined_by_refusing_owner().await;
    server.install(&[REPLICA]).await;
    let copied = CopiedInMemory::Rows;
    let mut readings = server.follow(copied.unit(), server.marks(copied, 5), false);
    assert_eq!(readings.next().await, UnitCopyStatus::Behind);

    until_rounds_repeat(&server.unit_copies(&copied.unit())).await;
    assert!(readings.stays().await, "no round brought the copy");
    owner.shutdown(test_teardown_ceiling()).await;
}

/// A replica declines an offer that comes before it has installed the schedule that names the
/// owner, one of a former owner that was cut off while another server took the unit over, and every
/// further one once a copy arrived damaged. The owner offers its state again only after the replica
/// has said that it takes offers, and nothing may ever have it say so. A sync waits for no offer: it
/// has the replica ask the unit's owner, and ask again for as long as a round fails.
#[nervix_primitives::test]
async fn a_declined_offer_keeps_no_copy_from_catching_up() {
    for offering in [OWNER, "node-3"] {
        let server = SyncedServer::start_with_hourly_offers(REPLICA).await;
        let owner = server.joined_by_refusing_owner().await;
        server.install(&[REPLICA]).await;
        let copied = CopiedInMemory::Rows;
        let marks = server.marks(copied, 5);
        let placement = server.placement(&copied.unit(), copied.kind());
        server.runtime.refuse_offers_for_good(
            &named(offering),
            &placement,
            placement.checkpoint_lineage.current(),
        );

        let mut readings = server.follow(copied.unit(), marks, false);
        assert_eq!(readings.next().await, UnitCopyStatus::Behind);
        until_rounds_repeat(&server.unit_copies(&copied.unit())).await;
        assert!(readings.stays().await, "no round brought the copy");
        owner.shutdown(test_teardown_ceiling()).await;
    }
}

/// The states of a unit's branches count together, after a round of the task that copies them that
/// left none of them behind. The reingestor keeps no state for each branch, so its own task reports
/// no such round, and those of the test are the only ones.
#[nervix_primitives::test]
async fn the_branches_of_a_unit_count_once_a_round_left_none_behind() {
    let server = SyncedServer::start(REPLICA).await;
    server.install(&[REPLICA]).await;
    let repartition = unit(ModelKind::Reingestor, "repartition");
    let catalog = BranchCheckpointCursor {
        epoch: 1,
        sequence: 8,
    };
    let marks = UnitCopyMarks {
        states: Vec::new(),
        branches: Some(catalog),
    };
    let mut readings = server.follow(repartition.clone(), marks, false);
    assert_eq!(readings.next().await, UnitCopyStatus::Behind);

    let copies = server.unit_copies(&repartition);
    let round = BranchRound {
        list: None,
        catalog: Some(catalog),
        lacking: 1,
    };
    copies.record_branches(round);
    copies.finish_round();
    assert!(readings.stays().await, "the round left a branch behind");

    copies.record_branches(BranchRound {
        lacking: 0,
        ..round
    });
    copies.finish_round();
    assert_eq!(readings.next().await, UnitCopyStatus::Held);
}

/// A change can give a unit's state another identity in its place. The unit's other tasks go on then,
/// and with them the sync that follows the copy, while another task begins to copy the branches.
/// What the first one held says nothing about them any more, so they count again after a round of
/// the second.
#[nervix_primitives::test]
async fn the_branches_of_a_unit_count_anew_once_another_task_copies_them() {
    let server = SyncedServer::start(REPLICA).await;
    server.install(&[REPLICA]).await;
    let repartition = unit(ModelKind::Reingestor, "repartition");
    let catalog = BranchCheckpointCursor {
        epoch: 1,
        sequence: 8,
    };
    let complete = BranchRound {
        list: None,
        catalog: Some(catalog),
        lacking: 0,
    };
    let copies = server.unit_copies(&repartition);
    copies.record_branches(complete);
    let marks = UnitCopyMarks {
        states: Vec::new(),
        branches: Some(catalog),
    };
    let mut readings = server.follow(repartition, marks, false);
    assert_eq!(readings.next().await, UnitCopyStatus::Held);

    copies.forget_branches();
    server.runtime.announce_installed_revision(&server.domain);
    assert_eq!(
        readings.next().await,
        UnitCopyStatus::Behind,
        "the task that copies the branches now has finished no round yet"
    );

    copies.record_branches(complete);
    copies.finish_round();
    assert_eq!(readings.next().await, UnitCopyStatus::Held);
}

/// A round says something about the branches the owner had when it saved only if it read a list and
/// a catalog that are at least as new.
#[test]
fn a_round_counts_only_with_a_list_and_a_catalog_as_new_as_the_marks() {
    let revision = |run, lsm| Some(CheckpointRevision::new(CheckpointLineage::new(run), lsm));
    let read_to = |epoch, sequence| Some(BranchCheckpointCursor { epoch, sequence });
    let marked = FollowedBranches {
        list_placement: list_placement(),
        list: revision(3, 20),
        catalog: BranchCheckpointCursor {
            epoch: 1,
            sequence: 8,
        },
    };
    let enough = BranchRound {
        list: revision(3, 20),
        catalog: read_to(1, 8),
        lacking: 0,
    };
    assert!(!marked.are_held_after(None), "no round finished yet");
    for counts in [
        enough,
        BranchRound {
            list: revision(3, 21),
            catalog: read_to(1, 9),
            ..enough
        },
        BranchRound {
            list: revision(4, 1),
            ..enough
        },
    ] {
        assert!(marked.are_held_after(Some(counts)), "{counts:?}");
    }
    for too_little in [
        BranchRound {
            lacking: 1,
            ..enough
        },
        BranchRound {
            list: revision(3, 19),
            ..enough
        },
        BranchRound {
            list: None,
            ..enough
        },
        BranchRound {
            catalog: read_to(1, 7),
            ..enough
        },
        // The owner numbers another catalog anew, so its numbers say nothing about this one.
        BranchRound {
            catalog: read_to(2, 900),
            ..enough
        },
        BranchRound {
            catalog: None,
            ..enough
        },
    ] {
        assert!(!marked.are_held_after(Some(too_little)), "{too_little:?}");
    }
}

/// Where a branch list is placed, for a check that never looks there.
fn list_placement() -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: CheckpointLineage::new(0).into(),
        domain: crate::runtime::domain("default"),
        state: RuntimeState::BranchLru {
            schema: SchemaFingerprint::from_digest([7; 32]),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("ledger"),
        unit: Unit::SINGLE,
        branch_key: None,
    }
}
