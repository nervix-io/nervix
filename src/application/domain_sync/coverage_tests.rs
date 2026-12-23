//! Which partitions a sync covers and when one is lost, over successive committed revisions.
//!
//! Layer: test harness.
//! - **Owns.** The revisions a domain passes through while a sync runs, and what each has to ask.
//! - **Depends on.** The coverage of a sync and the shared application schedule fixtures.
//! - **Must not know.** How a server is asked, or how the statement waits and ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    DomainConfig, DomainName, DomainPace, DomainStartPoint, DomainState, EndpointIngestMode,
    HttpEndpointIngestor, IngestQuiesceMode, IngestorInput, Model, ModelKind, NodeSchedule,
    ParametrizerPartitionEpoch, PartitionEpochNumber, PartitionTransition, ResolvedParametrization,
    ResolvedParametrizerPartitions, ScheduledDomain, SchemaDefinition, Unit,
};
use nonzero_ext::nonzero;

use super::*;
use crate::application::test_fixtures::{
    named, node_named, placement_member, scheduled_node, scheduled_node_on,
};

const SERVERS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// The level most of these syncs ask for.
const ONE_REPLICA: PartitionSyncLevel = PartitionSyncLevel::Durable { replicas: 1 };

/// The domain `payments` with the graph nodes `nodes`, committed by three servers in their first
/// run. The state of every unit belongs to history one.
fn revision(nodes: Vec<NodeSchedule>) -> CommittedDomain {
    let domain = named::<DomainName>("payments");
    let scheduled = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
    let mut lineages = BTreeMap::new();
    for (unit, _) in scheduled.placement.units() {
        lineages.insert(unit, CheckpointLineage(1));
    }
    let mut runs = BTreeMap::new();
    for server in SERVERS {
        runs.insert(node_named(server), ClusterNodeIncarnation::new(1));
    }
    CommittedDomain {
        state: DomainState {
            id: domain,
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            labels: Default::default(),
            status: DomainStatus::Running,
            start_version: 4,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        },
        scheduled: Some(scheduled),
        lineages,
        runs,
        lost: BTreeSet::new(),
    }
}

/// The one unit of the deduplicator `name`.
fn deduplicator(name: &str) -> NodeUnitRef {
    NodeUnitRef::new(
        placement_member(name, ModelKind::Deduplicator),
        Unit::SINGLE,
    )
}

/// Partition `partition` of the deduplicator `name`.
fn deduplicator_partition(name: &str, partition: u32) -> NodeUnitRef {
    NodeUnitRef::new(
        placement_member(name, ModelKind::Deduplicator),
        Unit::partition(partition),
    )
}

fn unit_of<'a>(committed: &'a mut CommittedDomain, unit: &NodeUnitRef) -> &'a mut ScheduledUnit {
    committed
        .scheduled
        .as_mut()
        .expect("the fixture schedules graph nodes")
        .placement
        .unit_mut(unit)
        .expect("the fixture schedules the unit")
}

/// Puts `unit` on `server`, which starts another history of its state.
fn place(committed: &mut CommittedDomain, unit: &NodeUnitRef, server: &str) {
    let placed = unit_of(committed, unit);
    placed.primary_node = Some(node_named(server));
    placed.assigned_nodes = vec![node_named(server)];
    let history = match committed.lineages.get(unit) {
        Some(former) => former.0 + 1,
        None => 1,
    };
    committed
        .lineages
        .insert(unit.clone(), CheckpointLineage(history));
}

/// Hands `unit` over from `source` to `destination`, and records how its state went along.
fn hand_over(
    committed: &mut CommittedDomain,
    unit: &NodeUnitRef,
    source: &str,
    destination: &str,
    state_recovery: OwnershipStateRecoveryOutcome,
) {
    place(committed, unit, destination);
    unit_of(committed, unit).ownership_transition = Some(OwnershipTransition {
        id: format!("{source}-to-{destination}"),
        source: node_named(source),
        destination: node_named(destination),
        state_recovery,
        resets: Vec::new(),
    });
}

/// Takes the server away that runs `unit`, without another one in its place.
fn unplace(committed: &mut CommittedDomain, unit: &NodeUnitRef) {
    let placed = unit_of(committed, unit);
    placed.primary_node = None;
    placed.assigned_nodes = Vec::new();
    committed.lineages.remove(unit);
}

/// Starts `server` again, which ends its former run.
fn restart(committed: &mut CommittedDomain, server: &str) {
    committed
        .runs
        .insert(node_named(server), ClusterNodeIncarnation::new(2));
}

/// What `coverage` has to do about `unit`, which one server runs at a time.
fn need_of(coverage: &SyncCoverage, unit: &NodeUnitRef) -> Option<PartitionNeed> {
    let partition = CoveredPartition::Unit(unit.clone());
    for (covered, need) in coverage.partitions() {
        if *covered == partition {
            return Some(need);
        }
    }
    None
}

/// The question of the first round to `server`, which owns the state under history `lineage`.
fn asks(server: &str, lineage: u64) -> Option<PartitionNeed> {
    Some(PartitionNeed::Ask(PartitionQuestion {
        server: node_named(server),
        lineage: CheckpointLineage(lineage),
        level: ONE_REPLICA,
        round: 1,
    }))
}

fn lost(server: &str) -> Option<PartitionNeed> {
    Some(PartitionNeed::Lost {
        last: node_named(server),
    })
}

#[test]
fn a_planned_move_goes_on_with_the_new_owner_and_no_longer_needs_the_former_one() {
    let ledger = deduplicator("ledger");
    let mut committed = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);
    assert_eq!(need_of(&coverage, &ledger), asks("node-1", 1));

    hand_over(
        &mut committed,
        &ledger,
        "node-1",
        "node-2",
        OwnershipStateRecoveryOutcome::Complete,
    );
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &ledger), asks("node-2", 2));

    restart(&mut committed, "node-1");
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &ledger), asks("node-2", 2));
    assert_eq!(
        coverage.partitions().count(),
        1,
        "the unit is reported once"
    );
}

#[test]
fn a_planned_move_from_a_server_that_started_again_meanwhile_does_not_go_on() {
    let ledger = deduplicator("ledger");
    let mut committed = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);

    // The server starts again without the changes it had not saved, and hands over what it has.
    restart(&mut committed, "node-1");
    hand_over(
        &mut committed,
        &ledger,
        "node-1",
        "node-2",
        OwnershipStateRecoveryOutcome::Complete,
    );
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &ledger), lost("node-1"));
}

#[test]
fn a_move_recorded_before_the_request_says_nothing_about_a_later_owner() {
    let ledger = deduplicator("ledger");
    let mut committed = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    hand_over(
        &mut committed,
        &ledger,
        "node-1",
        "node-2",
        OwnershipStateRecoveryOutcome::Complete,
    );
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);
    assert_eq!(need_of(&coverage, &ledger), asks("node-2", 2));

    place(&mut committed, &ledger, "node-3");
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &ledger), lost("node-2"));
}

#[test]
fn a_failover_loses_the_partition_for_good() {
    for state_recovery in [
        OwnershipStateRecoveryOutcome::Unverified,
        OwnershipStateRecoveryOutcome::Reset,
    ] {
        let ledger = deduplicator("ledger");
        let mut committed = revision(vec![scheduled_node_on(
            "ledger",
            ModelKind::Deduplicator,
            "node-1",
        )]);
        let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);

        hand_over(&mut committed, &ledger, "node-1", "node-2", state_recovery);
        coverage.look(&committed);
        assert_eq!(need_of(&coverage, &ledger), lost("node-1"));

        hand_over(
            &mut committed,
            &ledger,
            "node-2",
            "node-3",
            OwnershipStateRecoveryOutcome::Complete,
        );
        coverage.look(&committed);
        assert_eq!(
            need_of(&coverage, &ledger),
            lost("node-1"),
            "a planned move of the promoted copy brings nothing back"
        );
    }
}

#[test]
fn an_owner_that_starts_again_loses_what_it_held_in_memory() {
    let ledger = deduplicator("ledger");
    let mut committed = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);

    restart(&mut committed, "node-1");
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &ledger), lost("node-1"));
}

#[test]
fn an_owner_without_a_recorded_hand_over_may_have_started_from_an_older_copy() {
    let ledger = deduplicator("ledger");
    let mut committed = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);

    place(&mut committed, &ledger, "node-2");
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &ledger), lost("node-1"));
}

#[test]
fn a_partition_without_a_server_waits_for_the_one_that_ran_it_or_for_the_first_one() {
    let ledger = deduplicator("ledger");
    let mut committed = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut given_up = SyncCoverage::of_request(ONE_REPLICA, &committed);
    unplace(&mut committed, &ledger);
    given_up.look(&committed);
    assert_eq!(
        need_of(&given_up, &ledger),
        Some(PartitionNeed::Nobody {
            last: Some(node_named("node-1"))
        })
    );

    // This one finds the unit without a server when it is requested.
    let mut never_ran = SyncCoverage::of_request(ONE_REPLICA, &committed);
    assert_eq!(
        need_of(&never_ran, &ledger),
        Some(PartitionNeed::Nobody { last: None })
    );

    let mut elsewhere = committed.clone();
    place(&mut elsewhere, &ledger, "node-2");
    never_ran.look(&elsewhere);
    assert_eq!(need_of(&never_ran, &ledger), asks("node-2", 1));

    place(&mut committed, &ledger, "node-1");
    given_up.look(&committed);
    assert_eq!(need_of(&given_up, &ledger), asks("node-1", 1));
    given_up.look(&elsewhere);
    assert_eq!(need_of(&given_up, &ledger), lost("node-1"));
}

/// An ingestor that listens on `servers`, all of them.
fn listener(name: &str, servers: &[&str]) -> NodeSchedule {
    let mut listener = scheduled_node(name, ModelKind::Ingestor);
    let Model::Ingestor(ingestor) = listener.node.config.as_mut() else {
        panic!("the fixture constructs an ingestor");
    };
    let IngestorInput::Transport(input) = &mut ingestor.input else {
        panic!("the fixture constructs a transport ingestor");
    };
    input.source = HttpEndpointIngestor {
        endpoint: named("http_intake"),
        mode: EndpointIngestMode::NoAck,
        quiesce: IngestQuiesceMode::Reject {
            retry_after: "1s".to_owned(),
        },
    }
    .into();
    let mut assigned = Vec::new();
    for server in servers {
        assigned.push(node_named(server));
    }
    // A schedule entry takes its units from the declaration it is created with, and a listener
    // declares no instances.
    NodeSchedule::new(*listener.node.config, listener.node.schema_fingerprint)
        .placed_on(Some(node_named(servers[0])), assigned)
}

/// The part `server` keeps of the listener `name`.
fn listener_part(name: &str, server: &str) -> CoveredPartition {
    CoveredPartition::ServerPart {
        unit: NodeUnitRef::new(placement_member(name, ModelKind::Ingestor), Unit::SINGLE),
        server: node_named(server),
    }
}

#[test]
fn a_node_on_every_server_is_asked_once_for_each_server_of_the_request() {
    let committed = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let mut saved = SyncCoverage::of_request(ONE_REPLICA, &committed);
    let mut copied = SyncCoverage::of_request(
        PartitionSyncLevel::InMemory {
            replicas: nonzero!(1u32),
        },
        &committed,
    );
    let joined = revision(vec![listener("intake", &["node-1", "node-2", "node-3"])]);
    saved.look(&joined);
    copied.look(&joined);

    for (coverage, saves) in [(&saved, true), (&copied, false)] {
        let mut needs = BTreeMap::new();
        for (partition, need) in coverage.partitions() {
            assert_eq!(coverage.replicas_asked(partition), 0);
            needs.insert(partition.clone(), need);
        }
        let mut expected = BTreeMap::new();
        for server in ["node-1", "node-2"] {
            let need = if saves {
                PartitionNeed::Ask(PartitionQuestion {
                    server: node_named(server),
                    lineage: CheckpointLineage(1),
                    level: PartitionSyncLevel::Durable { replicas: 0 },
                    round: 1,
                })
            } else {
                PartitionNeed::Nothing {
                    server: node_named(server),
                }
            };
            expected.insert(listener_part("intake", server), need);
        }
        assert_eq!(
            needs, expected,
            "a server that joined later keeps nothing asked for"
        );
    }
}

#[test]
fn a_server_that_starts_again_loses_only_its_own_part_of_a_node_on_every_server() {
    let mut committed = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);
    restart(&mut committed, "node-2");
    coverage.look(&committed);
    let mut lost_parts = Vec::new();
    for (partition, need) in coverage.partitions() {
        if matches!(need, PartitionNeed::Lost { .. }) {
            lost_parts.push(partition.clone());
        }
    }
    assert_eq!(lost_parts, vec![listener_part("intake", "node-2")]);
}

#[test]
fn a_server_that_leaves_a_node_on_every_server_loses_its_part_only_when_it_is_recorded_lost() {
    let both = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let mut one_left = revision(vec![listener("intake", &["node-1"])]);
    let mut needs_after = |lost: Option<&str>| {
        one_left.lost = lost.into_iter().map(node_named).collect();
        let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &both);
        coverage.look(&one_left);
        let mut needs = BTreeMap::new();
        for (partition, need) in coverage.partitions() {
            let CoveredPartition::ServerPart { server, .. } = partition else {
                panic!("the fixture schedules only a listener");
            };
            let is_lost = matches!(need, PartitionNeed::Lost { .. });
            needs.insert(server.as_str().to_owned(), is_lost);
        }
        needs
    };

    assert_eq!(
        needs_after(None),
        BTreeMap::from([("node-1".to_owned(), false)]),
        "a cordoned server saves its part as it gives it up"
    );
    assert_eq!(
        needs_after(Some("node-2")),
        BTreeMap::from([("node-1".to_owned(), false), ("node-2".to_owned(), true)]),
        "a server that never answered again saved nothing"
    );
    assert_eq!(
        needs_after(Some("node-1")),
        BTreeMap::from([("node-1".to_owned(), false)]),
        "a verdict decides nothing while the server still has its part, because it may be \
         withdrawn"
    );
}

#[test]
fn only_the_graph_nodes_of_the_request_are_covered_until_they_are_dropped() {
    let ledger = deduplicator("ledger");
    let audit = deduplicator("audit");
    let later = deduplicator("later");
    let mut committed = revision(vec![
        scheduled_node_on("ledger", ModelKind::Deduplicator, "node-1"),
        scheduled_node_on("audit", ModelKind::Deduplicator, "node-2"),
    ]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);

    restart(&mut committed, "node-2");
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &audit), lost("node-2"));

    let mut altered = revision(vec![
        scheduled_node_on("ledger", ModelKind::Deduplicator, "node-1"),
        scheduled_node_on("later", ModelKind::Deduplicator, "node-3"),
    ]);
    restart(&mut altered, "node-2");
    coverage.look(&altered);
    assert_eq!(need_of(&coverage, &ledger), asks("node-1", 1));
    assert_eq!(need_of(&coverage, &audit), None, "it was dropped");
    assert!(!coverage.covers(&CoveredPartition::Unit(audit)));
    assert_eq!(
        need_of(&coverage, &later),
        None,
        "it was created afterwards"
    );

    altered.scheduled = None;
    coverage.look(&altered);
    assert_eq!(coverage.partitions().count(), 0);
}

#[test]
fn the_reply_names_what_no_save_covers_as_long_as_the_node_exists() {
    let mut committed = revision(vec![
        scheduled_node_on("ledger", ModelKind::Deduplicator, "node-1"),
        scheduled_node_on("alerts", ModelKind::Emitter, "node-1"),
    ]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);
    assert_eq!(
        coverage.unsaved(),
        &BTreeMap::from([(
            placement_member("alerts", ModelKind::Emitter),
            BTreeSet::from([OwnershipStateComponent::EmitterUncommittedRecords]),
        )])
    );
    assert_eq!(
        coverage.partitions().count(),
        2,
        "the emitter's totals are saved like the deduplicator's state"
    );

    committed.scheduled = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )])
    .scheduled;
    coverage.look(&committed);
    assert!(coverage.unsaved().is_empty());
}

/// The deduplicator `ledger`, divided into `count` partitions of the parametrizer `tenants`, all of
/// them on `node-1`.
fn divided_ledger(count: ResolvedParametrizerPartitions) -> NodeSchedule {
    scheduled_node("ledger", ModelKind::Deduplicator)
        .with_resolved_parametrization(Some(ResolvedParametrization::Parametrized {
            parametrizer: named("tenants"),
            schema: SchemaDefinition {
                name: named("tenant_key"),
                fields: Vec::new(),
            },
            partitions: count,
        }))
        .placed_on(Some(node_named("node-1")), vec![node_named("node-1")])
}

/// A revision with [`divided_ledger`] in the partition epoch `number` of its parametrizer. Keys may
/// still lie outside their partition while `keys_move`.
fn divided_revision(count: u16, number: u64, keys_move: bool) -> CommittedDomain {
    let count = ResolvedParametrizerPartitions::Direct(
        count.try_into().expect("the fixture has a partition"),
    );
    let mut committed = revision(vec![divided_ledger(count)]);
    let scheduled = committed
        .scheduled
        .take()
        .expect("the fixture schedules graph nodes");
    let epoch = ParametrizerPartitionEpoch {
        number: PartitionEpochNumber::new(number.try_into().expect("epochs count from one")),
        partitions: count,
        transition: keys_move.then_some(PartitionTransition { previous: count }),
    };
    committed.scheduled =
        Some(scheduled.with_partition_epochs(BTreeMap::from([(named("tenants"), epoch)])));
    committed
}

/// How often a sync asks the partitions before no round is missing.
fn rounds(coverage: &mut SyncCoverage) -> u64 {
    let mut rounds = 1;
    while coverage.begin_missing_rounds() {
        rounds += 1;
    }
    rounds
}

#[test]
fn partitions_are_asked_once_more_for_each_time_their_keys_may_have_moved() {
    let settled = divided_revision(2, 3, false);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &settled);
    assert_eq!(rounds(&mut coverage), 1, "every key rests in its partition");

    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &divided_revision(2, 3, true));
    assert_eq!(rounds(&mut coverage), 2, "keys were moving at the request");
    let asked_again = PartitionNeed::Ask(PartitionQuestion {
        server: node_named("node-1"),
        lineage: CheckpointLineage(1),
        level: ONE_REPLICA,
        round: 2,
    });
    assert_eq!(
        need_of(&coverage, &deduplicator_partition("ledger", 0)),
        Some(asked_again)
    );

    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &settled);
    coverage.look(&divided_revision(2, 4, true));
    assert_eq!(rounds(&mut coverage), 2, "one change began since");
    coverage.look(&divided_revision(2, 5, false));
    assert!(
        coverage.begin_missing_rounds(),
        "and another one ended since"
    );
    assert!(!coverage.begin_missing_rounds());

    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &settled);
    coverage.look(&divided_revision(2, 1, false));
    assert_eq!(
        rounds(&mut coverage),
        1,
        "a parametrizer created anew under the same name has none of the keys"
    );
}

#[test]
fn a_retired_partition_goes_quietly_unless_it_was_lost_with_its_server() {
    let ledger = |partition| deduplicator_partition("ledger", partition);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &divided_revision(3, 1, false));
    assert_eq!(need_of(&coverage, &ledger(2)), asks("node-1", 1));
    coverage.look(&divided_revision(2, 2, false));
    assert_eq!(need_of(&coverage, &ledger(1)), asks("node-1", 1));
    assert_eq!(need_of(&coverage, &ledger(2)), None);

    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &divided_revision(3, 1, false));
    let mut committed = divided_revision(2, 2, false);
    restart(&mut committed, "node-1");
    coverage.look(&committed);
    assert_eq!(need_of(&coverage, &ledger(2)), lost("node-1"));
    coverage.look(&committed);
    assert_eq!(
        need_of(&coverage, &ledger(2)),
        lost("node-1"),
        "it stays lost"
    );
}

#[test]
fn a_domain_that_stops_or_starts_again_is_no_longer_the_one_asked_about() {
    let mut committed = revision(Vec::new());
    let coverage = SyncCoverage::of_request(ONE_REPLICA, &committed);
    for (status, runs) in [
        (DomainStatus::Running, true),
        (DomainStatus::Paused, true),
        (DomainStatus::Stopping, false),
        (DomainStatus::Stopped, false),
    ] {
        committed.state.status = status;
        let standing = &committed.state.status;
        assert_eq!(coverage.runs_on(&committed), runs, "{standing:?}");
    }
    committed.state.status = DomainStatus::Running;
    committed.state.start_version = 5;
    assert!(!coverage.runs_on(&committed));
}
