//! Interleavings of the production Kafka domain-offset coordinator.
//!
//! Layer: test harness.
//! - **Owns.** Start-seed preservation, barrier independence, and the wake invariants of a replica's
//!   acknowledgement, removal and replacement for `ReplicatedKafkaOffsetState`.
//! - **Depends on.** The production Kafka offset state and Shuttle runner.
//! - **Must not know.** Kafka brokers, storage engines or cluster scheduling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the production Kafka domain-offset coordinator"
    )
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{sync::blocking::mpsc, thread};

use super::*;

#[test]
fn shuttle_pending_start_seeds_survive_commits_acknowledgements_and_late_candidates() {
    check_interleavings(|| {
        let mut placement = offset_placement();
        placement.unit = nervix_models::Unit::FIRST_INSTANCE;
        let state = Arc::new(
            ReplicatedKafkaOffsetState::new(placement, None)
                .assured("an empty coordinator initializes"),
        );
        let root = ReplicatedKafkaOffsetState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        )
        .originator
        .assured("the local coordinator originates");
        let positions = [0, 1, 2]
            .into_iter()
            .map(|partition| DomainOffsetPosition {
                topic: "events".to_owned(),
                partition,
                offset: 0,
            })
            .collect::<Vec<_>>();
        root.apply_canonical_start(7, positions.clone())
            .assured("the first canonical cut is installed");
        let count = std::num::NonZeroU64::new(3).assured("the layout has three units");
        let committing = thread::spawn({
            let root = root.clone();
            move || {
                root.apply_committed_offset(&DomainOffsetPosition {
                    topic: "events".to_owned(),
                    partition: 0,
                    offset: 11,
                })
                .assured("unit zero commits its own partition");
            }
        });
        let adopting = thread::spawn({
            let root = root.clone();
            move || {
                let selection = nervix_interconnect::IngestorUnitSelection {
                    unit: nervix_models::Unit::try_instance(1)
                        .assured("the fixture index fits the execution-unit range"),
                    count,
                };
                let seed = root
                    .read()
                    .capture_after(None)
                    .assured("the seed retains its partition topology")
                    .start_seed(7, selection, || Ok(()))
                    .assured("unit one retains its pending cut");
                let view = KafkaOffsetTable::decode(&seed.payload)
                    .assured("the seed loads")
                    .view();
                assert_eq!(
                    view.offsets,
                    BTreeMap::from([("events".to_owned(), BTreeMap::from([(1, 0)]))])
                );
                root.acknowledge_start_seed(7, selection)
                    .assured("unit one releases only its own seed after adoption");
            }
        });
        let retrying = thread::spawn({
            let root = root.clone();
            move || {
                let later = positions
                    .into_iter()
                    .map(|position| DomainOffsetPosition {
                        offset: 99,
                        ..position
                    })
                    .collect();
                root.apply_canonical_start(7, later)
                    .assured("a late candidate observes the accepted cut");
            }
        });
        let selection = nervix_interconnect::IngestorUnitSelection {
            unit: nervix_models::Unit::try_instance(2)
                .assured("the fixture index fits the execution-unit range"),
            count,
        };
        let before = root
            .read()
            .capture_after(None)
            .assured("the seed retains its partition topology")
            .start_seed(7, selection, || Ok(()))
            .assured("unit two's slice exists");
        thread::yield_now();
        let after = root
            .read()
            .capture_after(None)
            .assured("the seed retains its partition topology")
            .start_seed(7, selection, || Ok(()))
            .assured("unit two's slice remains pending");
        assert_eq!(
            before.payload, after.payload,
            "unrelated progress and seed acknowledgements never change an unclaimed slice"
        );
        committing
            .join()
            .assured("a failing model participant fails its execution");
        adopting
            .join()
            .assured("a failing model participant fails its execution");
        retrying
            .join()
            .assured("a failing model participant fails its execution");
        assert_eq!(root.read().next_offset("events", 0), Some(11));
        assert_eq!(root.read().next_offset("events", 2), Some(0));
        assert_eq!(root.read().applied_start_generation(), Some(7));
    });
}

/// Concurrent instances may both resolve the first start, but neither can reset offsets
/// another instance already acknowledged in that generation.
#[test]
fn shuttle_instances_apply_a_generation_start_once_without_rewinding_commits() {
    check_interleavings(|| {
        let state = Arc::new(
            ReplicatedKafkaOffsetState::new(offset_placement(), None)
                .assured("empty offsets initialize"),
        );
        let originator = ReplicatedKafkaOffsetState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        )
        .originator
        .assured("the local owner originates offsets");
        let mut instances = Vec::new();
        for partition in [0, 1] {
            let originator = originator.clone();
            instances.push(thread::spawn(move || {
                let mut starts = [0, 1]
                    .into_iter()
                    .map(|partition| DomainOffsetPosition {
                        topic: "events".into(),
                        partition,
                        offset: 0,
                    })
                    .collect::<Vec<_>>();
                if partition == 1 {
                    starts.push(DomainOffsetPosition {
                        topic: "events".into(),
                        partition: 2,
                        offset: 0,
                    });
                }
                originator
                    .apply_start(7, starts)
                    .assured("the start is assignment-qualified");
                originator
                    .apply_committed_offset(&DomainOffsetPosition {
                        topic: "events".into(),
                        partition,
                        offset: i64::from(partition) + 1,
                    })
                    .assured("each instance commits only its own partition");
            }));
        }
        for instance in instances {
            instance
                .join()
                .assured("a failing model participant fails the entire execution");
        }
        let read = originator.read();
        assert_eq!(read.applied_start_generation(), Some(7));
        assert_eq!(read.next_offset("events", 0), Some(1));
        assert_eq!(read.next_offset("events", 1), Some(2));
        assert_eq!(read.next_offset("events", 2), Some(0));
    });
}

/// The owner commits a recorded partition's offset and waits for its replica quorum while
/// another thread holds the assignment barrier, which that thread releases only after both
/// have returned. The replica reports holding the committed revision meanwhile.
fn commit_under_a_held_barrier() {
    let node_1 = ClusterNodeName::parse("node-1")
        .assured("the test node name satisfies the cluster-node grammar");
    let node_2 = ClusterNodeName::parse("node-2")
        .assured("the test node name satisfies the cluster-node grammar");
    let state = Arc::new(
        ReplicatedKafkaOffsetState::new(offset_placement(), None)
            .assured("the empty Kafka offset state is valid"),
    );
    let mut assignment = ReplicatedKafkaOffsetState::bind(
        &state,
        StateReplicationRoles::new(Some(node_1.clone()), vec![node_2.clone()], 1),
        Some(&node_1),
        2,
    );
    let originator = assignment
        .originator
        .take()
        .assured("node-1 is assigned as the owner");
    // A partition's first commit records the partition itself; the commit after it only
    // moves that partition's offset.
    originator
        .apply_committed_offset(&DomainOffsetPosition {
            topic: "events".to_string(),
            partition: 0,
            offset: 1,
        })
        .assured("the owner assignment is current");
    let (held_tx, held_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let barrier = thread::spawn({
        let state = state.clone();
        move || {
            state.assignment.serialize(|| {
                held_tx
                    .send(())
                    .assured("the model keeps the receiver until the barrier is held");
                release_rx.recv().assured(
                    "the model releases the barrier once the commit and its quorum wait returned",
                );
            });
        }
    });
    held_rx
        .recv()
        .assured("the barrier thread reports once it holds the barrier");

    // The barrier stays held until the commit and its quorum wait return, so either one
    // waiting for it would leave every thread blocked, which Shuttle reports as a deadlock.
    let committed = originator.apply_committed_offset(&DomainOffsetPosition {
        topic: "events".to_string(),
        partition: 0,
        offset: 2,
    });
    let Ok(lsm) = committed else {
        panic!("the commit was refused while the assignment barrier was held");
    };
    // The replica reports holding the committed revision while the barrier is still held,
    // and the commit's quorum wait learns of it without queueing behind the barrier.
    shuttle::future::block_on(async {
        let reporting = nervix_primitives::task::spawn({
            let state = state.clone();
            async move {
                state.replication().record(&node_2, lsm);
            }
        });
        originator.read().wait_for_replica_quorum(lsm).await;
        reporting.await.assured(MODEL_TASK_JOINS);
    });
    release_tx
        .send(())
        .assured("the barrier thread waits for its release");
    barrier.join().assured(
        "Shuttle fails the whole execution when a model thread panics, so no join observes one",
    );
}

/// Encoding a snapshot holds the assignment barrier. A commit, or the replica quorum wait
/// that follows it, that queued behind the barrier would hold the acknowledged partition
/// for the whole encode.
#[test]
fn shuttle_a_committed_offset_proceeds_while_the_assignment_barrier_is_held() {
    check_interleavings(commit_under_a_held_barrier);
}

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The owner waits for its one replica to hold a committed revision while that replica
/// reports holding it. The wait has no deadline, so it completes only by learning of the
/// report: a report that lands between the wait's read of the replicas' progress and its
/// registration for the next report would leave every task blocked, which Shuttle reports
/// as a deadlock.
fn quorum_wait_racing_its_replica_acknowledgement() {
    shuttle::future::block_on(async {
        let node_1 = ClusterNodeName::parse("node-1")
            .assured("the test node name satisfies the cluster-node grammar");
        let node_2 = ClusterNodeName::parse("node-2")
            .assured("the test node name satisfies the cluster-node grammar");
        let state = Arc::new(
            ReplicatedKafkaOffsetState::new(offset_placement(), None)
                .assured("the empty Kafka offset state is valid"),
        );
        let mut assignment = ReplicatedKafkaOffsetState::bind(
            &state,
            StateReplicationRoles::new(Some(node_1.clone()), vec![node_2.clone()], 1),
            Some(&node_1),
            2,
        );
        let originator = assignment
            .originator
            .take()
            .assured("node-1 is assigned as the owner");
        let lsm = originator
            .apply_committed_offset(&DomainOffsetPosition {
                topic: "events".to_string(),
                partition: 0,
                offset: 1,
            })
            .assured("the owner assignment is current");
        let read = originator.read().clone();
        let waiting = nervix_primitives::task::spawn(async move {
            read.wait_for_replica_quorum(lsm).await;
        });
        let reporting = nervix_primitives::task::spawn(async move {
            state.replication().record(&node_2, lsm);
        });
        reporting.await.assured(MODEL_TASK_JOINS);
        waiting.await.assured(MODEL_TASK_JOINS);
    });
}

/// A replica acknowledgement is never lost to a quorum wait, however it interleaves with
/// the wait's read and registration.
#[test]
fn shuttle_a_replica_acknowledgement_racing_the_quorum_wait_is_never_missed() {
    check_interleavings(quorum_wait_racing_its_replica_acknowledgement);
}

/// The owner waits for its one replica to confirm a committed revision while a new schedule takes
/// that replica away. The schedule leaves the owner with no replica, or names `successor` in its
/// place. The successor holds the revision and reports it before the rebind names it or after.
/// Whether the rebind lands before the wait reads its roles, between its registration and read, or
/// after it parks, the wait wakes and completes.
fn quorum_wait_racing_a_rebind(successor: Option<&'static str>) {
    shuttle::future::block_on(async {
        let node_1 = ClusterNodeName::parse("node-1")
            .assured("the test node name satisfies the cluster-node grammar");
        let node_2 = ClusterNodeName::parse("node-2")
            .assured("the test node name satisfies the cluster-node grammar");
        let successor = successor.map(|successor| {
            ClusterNodeName::parse(successor)
                .assured("the test node name satisfies the cluster-node grammar")
        });
        let state = Arc::new(
            ReplicatedKafkaOffsetState::new(offset_placement(), None)
                .assured("the empty Kafka offset state is valid"),
        );
        let mut assignment = ReplicatedKafkaOffsetState::bind(
            &state,
            StateReplicationRoles::new(Some(node_1.clone()), vec![node_2], 1),
            Some(&node_1),
            2,
        );
        let originator = assignment
            .originator
            .take()
            .assured("node-1 is assigned as the owner");
        let lsm = originator
            .apply_committed_offset(&DomainOffsetPosition {
                topic: "events".to_string(),
                partition: 0,
                offset: 1,
            })
            .assured("the owner assignment is current");
        let read = originator.read().clone();
        let unit = UnitOffsetOriginator::new(originator);
        let waiting = nervix_primitives::task::spawn(async move {
            read.wait_for_replica_quorum(lsm).await;
        });
        let roles = match &successor {
            Some(successor) => {
                StateReplicationRoles::new(Some(node_1.clone()), vec![successor.clone()], 1)
            }
            None => StateReplicationRoles::owned_by(Some(node_1.clone())),
        };
        let rebinding = nervix_primitives::task::spawn({
            let state = state.clone();
            async move {
                let _rebound = ReplicatedKafkaOffsetState::bind_running(
                    &state,
                    roles,
                    Some(&node_1),
                    2,
                    &unit,
                );
            }
        });
        if let Some(successor) = successor {
            state.replication().record(&successor, lsm);
        }
        rebinding.await.assured(MODEL_TASK_JOINS);
        waiting.await.assured(MODEL_TASK_JOINS);
    });
}

/// Removing the sole required replica while a commit waits for it always wakes the wait,
/// however the rebind interleaves with the wait's read and registration.
#[test]
fn shuttle_a_quorum_wait_wakes_when_rebind_removes_its_only_replica() {
    check_interleavings(|| quorum_wait_racing_a_rebind(None));
}

/// A replica that already holds the revision reports it only once, which can be before the schedule
/// names it here. The rebind that names it then has to wake the wait, because no report follows.
#[test]
fn shuttle_a_quorum_wait_wakes_when_a_rebind_names_a_replica_that_holds_its_position() {
    check_interleavings(|| quorum_wait_racing_a_rebind(Some("node-3")));
}
