//! A server saves everything a unit holds as soon as a sync asks, long before the unit's regular
//! save, and what it saved for a durable sync outlives a power failure.
//!
//! Layer: test harness.
//!
//! - **Owns.** What the owner of a unit has stored when it answers a sync, what it waits for before
//!   it can, and for how long what it saved stands, also while the unit is about to move.
//! - **Depends on.** The production tasks of an installed graph and its state store.
//! - **Must not know.** The statement behind a sync, or how its questions travel.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{pin::pin, task::Poll};

use futures_util::poll;
use meticulous::ResultExt as _;
use nervix_models::{CheckpointLineage, CheckpointRevision, ModelName, NodeRef, Unit};
use nervix_primitives::time::timeout;

use super::{
    super::fixtures::{
        OWNER, REPLICA, StateKeeper, SyncedServer, WAIT, changed_by_work, models, placed, unit,
        until,
    },
    *,
};
use crate::runtime::{
    RuntimeState, RuntimeStatePlacement,
    branch_lifecycle_state::{BranchLifecycleCheckpoint, LifecycleReach},
    named,
    state_replication::routing::ReplicatedState,
};

/// A graph whose source listens on every server, each of which keeps the list of its own branches.
const LISTENING: [&str; 7] = [
    "CREATE SCHEMA payload (tenant STRING)",
    "CREATE WIRE JSON SCHEMA payload_wire MODE STRICT (tenant string)",
    "CREATE WIRE JSON CODEC payload_codec FROM WIRE SCHEMA payload_wire TO SCHEMA payload",
    "CREATE RELAY incoming SCHEMA payload UNPARAMETRIZED",
    "CREATE VHOST edge payloads.example.com",
    "CREATE HTTP ENDPOINT ingress ON edge PATH '/payloads'",
    "CREATE HTTP ENDPOINT INGESTOR listener FROM ingress MODE ACK MAX 8 ACK TIMEOUT 30s ON \
     QUIESCE REJECT RETRY AFTER 1s DECODE USING payload_codec TO incoming INHERIT ALL \
     UNPARAMETRIZED FLUSH IMMEDIATE",
];

/// What a server held in memory of one state when a sync asked for it.
struct HeldState {
    kind: RuntimeStateKind,
    held: Option<CheckpointRevision>,
}

/// What a server stored of one state when it answered a sync.
struct SavedState {
    placement: RuntimeStatePlacement,
    stored: CheckpointRevision,
}

impl SyncedServer {
    /// What a sync asks this server about `unit`.
    fn asked<'a>(&'a self, unit: &'a NodeUnitRef, durable: bool) -> UnitSave<'a> {
        UnitSave {
            server: &self.local,
            domain: &self.domain,
            unit,
            ownership: PartitionOwnership::OneServer {
                lineage: self.lineage(unit),
            },
            durable,
        }
    }

    /// Assert that a sync which takes `unit` for one that is owned as `ownership` says waits until it
    /// is.
    async fn assert_waits_for_owner(&self, unit: &NodeUnitRef, ownership: PartitionOwnership) {
        let mut waits = Vec::new();
        {
            let asked = UnitSave {
                ownership,
                ..self.asked(unit, false)
            };
            let mut save = pin!(self.runtime.save_unit(asked, |wait| waits.push(wait)));
            assert!(
                poll!(&mut save).is_pending(),
                "the server owns it otherwise"
            );
        }
        assert_eq!(waits, [SyncWait::Owner]);
    }

    async fn save(&self, unit: &NodeUnitRef, durable: bool) -> SavedUnit {
        let saved = self.runtime.save_unit(self.asked(unit, durable), |_| {});
        timeout(WAIT, saved)
            .await
            .assured("the unit saves in time")
            .assured("the unit saves")
    }

    /// How many keys the one branch of the deduplicator remembers.
    fn remembered_keys(&self) -> usize {
        let ledger = unit(ModelKind::Deduplicator, "ledger");
        let state = self
            .state(&ledger, RuntimeStateKind::Deduplicator)
            .assured("the deduplicator runs its branch");
        let ReplicatedState::Deduplicator(state) = state.as_ref() else {
            panic!("a deduplicator keeps the keys it has seen");
        };
        state.generations.load().value.keys.len()
    }

    /// How many rows the one branch of the reorderer said last that it holds back.
    fn rows_held_back(&self) -> u64 {
        let waiting = unit(ModelKind::Reorderer, "waiting");
        let state = self
            .state(&waiting, RuntimeStateKind::Reorderer)
            .assured("the reorderer runs its branch");
        let ReplicatedState::Reorderer(state) = state.as_ref() else {
            panic!("a reorderer keeps the rows it holds back");
        };
        match &state.generations.load().value {
            Some(held) => held.routes.iter().map(|route| route.rows).sum(),
            None => 0,
        }
    }
}

/// The regular saves are an hour apart, so what the store holds is what the sync had saved. A
/// replica is asked for no less than that. A state nobody ever changed has nothing to save, and no
/// replica is asked for a copy of it.
#[nervix_primitives::test]
async fn a_sync_saves_everything_each_unit_held_when_it_asked() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[]).await;
    server.start_ingestors().await;
    server.work().await;
    let mut synced = BTreeSet::new();
    for StateKeeper { unit, kinds } in server.state_keepers() {
        nervix_primitives::task::consume_budget().await;
        let mut asked = Vec::new();
        for kind in kinds {
            asked.push(HeldState {
                kind,
                held: server.held(&unit, kind),
            });
        }
        let saved = server.save(&unit, false).await;
        for HeldState { kind, held } in asked {
            let stored = server.stored(&unit, kind);
            let state = server.placement(&unit, kind).state;
            let marks = &saved.marks().states;
            let mark = marks.iter().find(|mark| mark.state == state);
            if !changed_by_work(&unit, kind) {
                assert_eq!(stored, None, "{kind:?} of {unit:?} never changed");
                assert!(mark.is_none(), "{kind:?} of {unit:?} has nothing to copy");
                continue;
            }
            assert!(
                stored.is_some() && stored >= held,
                "{kind:?} of {unit:?}: held {held:?}, stored {stored:?}"
            );
            if kind.is_branch_local() {
                assert!(
                    saved.marks().branches.is_some(),
                    "a replica of {unit:?} has to copy its branches"
                );
                continue;
            }
            let mark = mark.assured("a replica has to copy each state the unit keeps once");
            assert!(
                stored >= Some(mark.revision) && Some(mark.revision) >= held,
                "{kind:?} of {unit:?}: held {held:?}, marked {:?}, stored {stored:?}",
                mark.revision
            );
        }
        synced.insert(unit.node.identifier.to_string());
    }
    assert_eq!(
        synced,
        BTreeSet::from(
            [
                "intake",
                "latest",
                "ledger",
                "repartition",
                "source",
                "waiting"
            ]
            .map(String::from)
        ),
        "every node of the graph that remembers something was synced"
    );
    assert_eq!(server.remembered_keys(), 1);
}

/// A unit that forgot a key saves its list for its own server first, and tells its replicas with its
/// next regular save. A sync whose save came just before asks the replicas for the list they were
/// told of, because their owner does not give them the later one yet.
#[nervix_primitives::test]
async fn a_replica_is_asked_for_the_list_it_was_told_of_and_not_for_one_saved_here_alone() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[]).await;
    server.work().await;
    let ledger = unit(ModelKind::Deduplicator, "ledger");
    let saved = server.save(&ledger, false).await;
    let placement = server.placement(&ledger, RuntimeStateKind::BranchLru);
    let list = server
        .runtime
        .branch_lifecycle(&placement)
        .assured("the unit holds its list");
    let told = list
        .offered()
        .assured("the sync had the unit tell its replicas of its list");
    let mut later = told.snapshot().clone();
    later.lsm += 1;
    list.install_own(
        &StdArc::new(BranchLifecycleCheckpoint::new(later)),
        &placement.checkpoint_lineage,
        LifecycleReach::Node,
    );
    assert!(list.latest().map(|list| list.revision()) > Some(told.revision()));

    let marks = server
        .runtime
        .unit_copy_marks(
            server.store(),
            server.asked(&ledger, false),
            &saved.standing.states,
        )
        .assured("the store reads back")
        .assured("the server still runs the unit");
    let mark = marks
        .states
        .iter()
        .find(|mark| mark.state == placement.state)
        .assured("a replica has to copy the list");
    assert_eq!(mark.revision, told.revision());
}

/// A save that nobody forces to the disk is in the memory of the operating system, where the end of
/// this process leaves it and a power failure does not. A durable sync answers only once the disk
/// has everything, and a server that starts over from that disk goes on from it. Without that, only
/// the rows of the relay are there: each save of them is forced, for its own sake.
#[nervix_primitives::test]
async fn only_a_durable_sync_leaves_the_state_on_the_disk_when_the_power_fails() {
    for durable in [true, false] {
        nervix_primitives::task::consume_budget().await;
        let server = SyncedServer::start(OWNER).await;
        server.store().watch_disk(server.directory.path());
        server.install(&[]).await;
        server.start_ingestors().await;
        server.work().await;
        let mut keepers = server.state_keepers();
        // A forced write also leaves on the disk whatever was written before it, so the rows, which
        // are always forced, come first.
        keepers.sort_by_key(|keeper| keeper.unit.node.kind != ModelKind::Relay);
        let mut saved = Vec::new();
        for StateKeeper { unit, kinds } in keepers {
            nervix_primitives::task::consume_budget().await;
            server.save(&unit, durable).await;
            for kind in kinds {
                if !changed_by_work(&unit, kind) {
                    continue;
                }
                let placement = server.placement(&unit, kind);
                let stored = server
                    .stored_at(&placement)
                    .assured("the sync had the state saved");
                saved.push(SavedState { placement, stored });
            }
        }

        let restarted = SyncedServer::start_over(OWNER, server.store().after_power_failure()).await;
        for SavedState { placement, stored } in saved {
            let left = restarted.stored_at(&placement);
            let forced_anyway = matches!(placement.state, RuntimeState::MaterializedRelay { .. });
            if durable || forced_anyway {
                assert!(
                    left >= Some(stored),
                    "{placement:?}: saved {stored:?}, left {left:?}"
                );
            } else {
                assert_eq!(left, None, "{placement:?} was never forced to the disk");
            }
        }
        if durable {
            restarted.install(&[]).await;
            let ledger = unit(ModelKind::Deduplicator, "ledger");
            until(|| {
                restarted.holds_row(&unit(ModelKind::Relay, "latest"))
                    && restarted
                        .state(&ledger, RuntimeStateKind::Deduplicator)
                        .is_some()
            })
            .await;
            assert_eq!(restarted.remembered_keys(), 1);
        }
    }
}

/// The server a sync asks learns about a unit it is about to run after the sync does.
#[nervix_primitives::test]
async fn a_unit_this_server_does_not_run_yet_is_saved_once_it_does() {
    let server = SyncedServer::start(OWNER).await;
    let ledger = unit(ModelKind::Deduplicator, "ledger");
    let mut waits = Vec::new();
    let asked = UnitSave {
        server: &server.local,
        domain: &server.domain,
        unit: &ledger,
        ownership: PartitionOwnership::OneServer {
            lineage: CheckpointLineage::new(0),
        },
        durable: false,
    };
    {
        let mut save = pin!(server.runtime.save_unit(asked, |wait| waits.push(wait)));
        assert!(poll!(&mut save).is_pending());
        server.install(&[]).await;
        server.work().await;
        timeout(WAIT, save)
            .await
            .assured("the installed unit saves in time")
            .assured("the installed unit saves");
    }
    assert_eq!(waits.first(), Some(&SyncWait::Owner));
    assert!(
        server
            .stored(&ledger, RuntimeStateKind::Deduplicator)
            .is_some(),
        "the sync had what the unit remembers by then saved"
    );
}

/// An ingestor's unit starts after its server has installed it. Until then nothing saves its list,
/// and that says nothing about what the list holds.
#[nervix_primitives::test]
async fn an_ingestor_that_has_not_started_yet_is_waited_for() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[]).await;
    let intake = unit(ModelKind::Ingestor, "intake");
    let mut waits = Vec::new();
    {
        let asked = server.asked(&intake, false);
        let mut save = pin!(server.runtime.save_unit(asked, |wait| waits.push(wait)));
        assert!(poll!(&mut save).is_pending());
        server.start_ingestors().await;
        timeout(WAIT, save)
            .await
            .assured("the started ingestor saves in time")
            .assured("the started ingestor saves");
    }
    assert_eq!(waits.first(), Some(&SyncWait::Owner));
}

/// The committed schedule a sync reads can be ahead of the one this server installed. What the
/// server would save then belongs to an earlier history of the unit, or to another unit altogether.
#[nervix_primitives::test]
async fn a_unit_the_server_owns_otherwise_is_not_saved_for_the_sync() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[]).await;
    server.work().await;
    let latest = unit(ModelKind::Relay, "latest");
    let CheckpointLineage(installed) = server.lineage(&latest);
    let lineage = CheckpointLineage::new(
        installed
            .checked_add(1)
            .assured("a test's history is far from the last one"),
    );
    let later = PartitionOwnership::OneServer { lineage };
    server.assert_waits_for_owner(&latest, later).await;
    // A graph node can also have been replaced by one of the same name that every server runs.
    server
        .assert_waits_for_owner(&latest, PartitionOwnership::EveryServer)
        .await;
    // A server takes a later history over in two steps. After the first one the unit's assignment
    // names it already, and what the unit saves still belongs to the history before.
    let current = server
        .runtime
        .installed_assignment(&server.domain, &latest)
        .assured("the unit is installed");
    let mut assignment = current.as_ref().clone();
    assignment.checkpoint_lineage = lineage;
    server.runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(latest.node.in_domain(&server.domain), latest.unit),
        assignment,
    );
    server.assert_waits_for_owner(&latest, later).await;
    assert_eq!(
        server.stored(&latest, RuntimeStateKind::MaterializedRelay),
        None,
        "nothing of the earlier history was saved for the sync"
    );
}

/// The cluster commits one history for a unit that every server runs, that of the first server by
/// name. The other servers never learn that it changed, because nothing they run did, and each saves
/// its own part whatever that history says.
#[nervix_primitives::test]
async fn a_server_saves_its_part_of_a_unit_every_server_runs_whatever_the_first_one_began() {
    let server = SyncedServer::start(REPLICA).await;
    let graph = placed(&server.domain, models(&LISTENING), OWNER, &[REPLICA]);
    server.install_graph(graph).await;
    server.start_ingestors().await;
    let listener = NodeUnitRef::new(
        NodeRef::new(ModelKind::Ingestor, named::<ModelName>("listener")),
        Unit::SINGLE,
    );
    // Under its only history this server would have to own the whole unit.
    let alone = server.asked(&listener, true);
    {
        let mut save = pin!(server.runtime.save_unit(alone, |_| {}));
        assert!(poll!(&mut save).is_pending());
    }
    let its_part = UnitSave {
        ownership: PartitionOwnership::EveryServer,
        ..alone
    };
    timeout(WAIT, server.runtime.save_unit(its_part, |_| {}))
        .await
        .assured("the server saves its part in time")
        .assured("the server saves its part");
}

/// A processor without a parametrizer tells its replicas of its one branch as the branch appears,
/// before the list that names it is stored. An enforced stop that finds the processor at work cuts it
/// off without another save, and the next start goes on with the list this server still has in
/// memory. Nothing changes that list any more, so the start has to store it. A sync would otherwise
/// answer for a list that no disk has.
#[nervix_primitives::test]
async fn a_list_that_an_enforced_stop_left_in_memory_alone_is_stored_once_a_sync_answers() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[]).await;
    server.work().await;
    let ledger = unit(ModelKind::Deduplicator, "ledger");
    let told = server
        .held(&ledger, RuntimeStateKind::BranchLru)
        .assured("the replicas are told of the branch as it appears");
    assert_eq!(server.stored(&ledger, RuntimeStateKind::BranchLru), None);

    server.cut_off(&ledger).await;
    server.enforce_stop(&[]).await;
    server.start_again(&[]).await;
    server.save(&ledger, true).await;
    let stored = server.stored(&ledger, RuntimeStateKind::BranchLru);
    assert!(
        stored >= Some(told),
        "the replicas were told of {told:?}, and the disk holds {stored:?}"
    );
}

/// A planned move takes along none of the rows a reorderer holds back, so the branch says before
/// the move that it holds none, and says so again with its rows once the move is given up. A sync
/// that meets such a move has to wait for its end. Otherwise it would store the empty copy and
/// answer that everything is safe, and a power failure right after it would lose the rows.
#[nervix_primitives::test]
async fn a_sync_that_meets_a_planned_move_saves_the_rows_the_unit_keeps_when_it_is_given_up() {
    let server = SyncedServer::start(OWNER).await;
    server.store().watch_disk(server.directory.path());
    server.install(&[]).await;
    server.work().await;
    let waiting = unit(ModelKind::Reorderer, "waiting");
    assert_eq!(server.rows_held_back(), 1);
    let planned = server.begin_move(&waiting).await;
    server.hand_over(&waiting, &planned).await;
    assert_eq!(server.rows_held_back(), 0, "the move takes along no row");

    let (waits, mut waited) = mpsc::unbounded_channel();
    let asked = server.asked(&waiting, true);
    let save = server.runtime.save_unit(asked, move |wait| {
        waits
            .send(wait)
            .assured("the test keeps its end of the channel");
    });
    let given_up = async {
        // The sync says what it waits for, or it is over and says nothing.
        let first_wait = waited.recv().await;
        planned.give_up();
        first_wait
    };
    let (saved, first_wait) = futures_util::future::join(timeout(WAIT, save), given_up).await;
    saved
        .assured("the unit saves in time")
        .assured("the unit saves");

    let restarted = SyncedServer::start_over(OWNER, server.store().after_power_failure()).await;
    restarted.install(&[]).await;
    until(|| {
        restarted
            .state(&waiting, RuntimeStateKind::Reorderer)
            .is_some()
    })
    .await;
    assert_eq!(
        restarted.rows_held_back(),
        1,
        "the sync said that the row is on the disk"
    );
    assert_eq!(first_wait, Some(SyncWait::Owner));
}

/// A planned move can be given up while branches of its unit still hand over, and what a branch
/// publishes then holds no row. A sync that finds the move over waits for these branches too.
/// Otherwise one of them would empty the copy the sync just saved.
#[nervix_primitives::test]
async fn a_sync_waits_for_branches_that_still_hand_over_to_a_move_that_was_given_up() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[]).await;
    server.work().await;
    let waiting = unit(ModelKind::Reorderer, "waiting");
    let planned = server.begin_move(&waiting).await;
    let handing_over = planned.begin_hand_over();
    planned.give_up();

    let (waits, mut waited) = mpsc::unbounded_channel();
    let asked = server.asked(&waiting, true);
    let save = server.runtime.save_unit(asked, move |wait| {
        waits
            .send(wait)
            .assured("the test keeps its end of the channel");
    });
    let last_branch_done = async {
        // The sync says what it waits for, or it is over and says nothing.
        let first_wait = waited.recv().await;
        drop(handing_over);
        first_wait
    };
    let (saved, first_wait) =
        futures_util::future::join(timeout(WAIT, save), last_branch_done).await;
    saved
        .assured("the unit saves in time")
        .assured("the unit saves");
    assert_eq!(first_wait, Some(SyncWait::Owner));
    assert_eq!(server.rows_held_back(), 1);
}

/// What was saved before a planned move no longer says what the server stores, because the move has
/// the branches of its unit publish once more. So the unit is saved again, also when the move was
/// given up before the sync looked.
#[nervix_primitives::test]
async fn a_planned_move_ends_what_was_saved_before_it_even_if_it_is_given_up() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[REPLICA]).await;
    server.work().await;
    let waiting = unit(ModelKind::Reorderer, "waiting");
    let replicas = BTreeSet::from([named::<ClusterNodeName>(REPLICA)]);

    let unwatched = server.save(&waiting, false).await;
    server.begin_move(&waiting).await.give_up();
    {
        let mut standing = pin!(
            server
                .runtime
                .replicas_of_saved(&unwatched, Some(&replicas))
        );
        assert_eq!(
            poll!(&mut standing),
            Poll::Ready(None),
            "the move began and ended while nobody looked"
        );
    }

    let watched = server.save(&waiting, false).await;
    let mut standing = pin!(server.runtime.replicas_of_saved(&watched, Some(&replicas)));
    assert!(poll!(&mut standing).is_pending());
    let planned = server.begin_move(&waiting).await;
    assert_eq!(
        timeout(WAIT, standing)
            .await
            .assured("the server notices the move in time"),
        None
    );
    planned.give_up();
}

/// What was saved stands however often the servers that copy the unit change, and ends with the
/// unit.
#[nervix_primitives::test]
async fn what_was_saved_stands_until_the_server_gives_the_unit_up() {
    let server = SyncedServer::start(OWNER).await;
    server.install(&[REPLICA]).await;
    server.work().await;
    let latest = unit(ModelKind::Relay, "latest");
    let saved = server.save(&latest, false).await;
    let first = BTreeSet::from([named::<ClusterNodeName>(REPLICA)]);
    assert_eq!(
        server.runtime.replicas_of_saved(&saved, None).await,
        Some(first.clone())
    );
    {
        let mut changed = pin!(server.runtime.replicas_of_saved(&saved, Some(&first)));
        assert!(
            poll!(&mut changed).is_pending(),
            "nothing changed since the servers were read"
        );
        server.install(&[REPLICA, "node-3"]).await;
        let mut both = first.clone();
        both.insert(named("node-3"));
        assert_eq!(
            timeout(WAIT, changed)
                .await
                .assured("the server announces the new replica in time"),
            Some(both)
        );
    }
    server.withdraw().await;
    assert_eq!(
        server.runtime.replicas_of_saved(&saved, Some(&first)).await,
        None
    );
}
