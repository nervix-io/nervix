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
    OwnershipTransition, ParametrizerPartitionEpoch, PartitionEpochNumber, PartitionTransition,
    ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain, SchemaDefinition,
    Unit,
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
/// run. The state of every unit belongs to history one, and no takeover is prepared.
fn revision(nodes: Vec<NodeSchedule>) -> DomainReading {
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
    let committed = CommittedDomain {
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
    };
    DomainReading {
        committed,
        takeovers: BTreeSet::new(),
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

fn unit_of<'a>(found: &'a mut DomainReading, unit: &NodeUnitRef) -> &'a mut ScheduledUnit {
    found
        .committed
        .scheduled
        .as_mut()
        .expect("the fixture schedules graph nodes")
        .placement
        .unit_mut(unit)
        .expect("the fixture schedules the unit")
}

/// Puts `unit` on `server`, which starts another history of its state.
fn place(found: &mut DomainReading, unit: &NodeUnitRef, server: &str) {
    let placed = unit_of(found, unit);
    placed.primary_node = Some(node_named(server));
    placed.assigned_nodes = vec![node_named(server)];
    let history = match found.committed.lineages.get(unit) {
        Some(former) => former.0 + 1,
        None => 1,
    };
    found
        .committed
        .lineages
        .insert(unit.clone(), CheckpointLineage(history));
}

/// Hands `unit` over from `source` to `destination`, and records how its state went along.
fn hand_over(
    found: &mut DomainReading,
    unit: &NodeUnitRef,
    source: &str,
    destination: &str,
    state_recovery: OwnershipStateRecoveryOutcome,
) {
    place(found, unit, destination);
    unit_of(found, unit).ownership_transition = Some(OwnershipTransition {
        id: format!("{source}-to-{destination}"),
        source: node_named(source),
        destination: node_named(destination),
        state_recovery,
        resets: Vec::new(),
    });
}

/// Takes the server away that runs `unit`, without another one in its place.
fn unplace(found: &mut DomainReading, unit: &NodeUnitRef) {
    let placed = unit_of(found, unit);
    placed.primary_node = None;
    placed.assigned_nodes = Vec::new();
    found.committed.lineages.remove(unit);
}

/// Starts `server` again, which ends its former run.
fn restart(found: &mut DomainReading, server: &str) {
    found
        .committed
        .runs
        .insert(node_named(server), ClusterNodeIncarnation::new(2));
}

/// What `coverage` has to do about `partition`.
fn need_about(coverage: &SyncCoverage, partition: &CoveredPartition) -> Option<PartitionNeed> {
    for (covered, need) in coverage.partitions() {
        if covered == partition {
            return Some(need);
        }
    }
    None
}

/// What `coverage` has to do about `unit`, which one server runs at a time.
fn need_of(coverage: &SyncCoverage, unit: &NodeUnitRef) -> Option<PartitionNeed> {
    need_about(coverage, &CoveredPartition::Unit(unit.clone()))
}

/// The question of the first round to `server`, which owns the state under history `lineage`.
fn asks(server: &str, lineage: u64) -> Option<PartitionNeed> {
    Some(PartitionNeed::Ask(PartitionQuestion {
        server: node_named(server),
        ownership: PartitionOwnership::OneServer {
            lineage: CheckpointLineage(lineage),
        },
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
    let mut found = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    assert_eq!(need_of(&coverage, &ledger), asks("node-1", 1));

    hand_over(
        &mut found,
        &ledger,
        "node-1",
        "node-2",
        OwnershipStateRecoveryOutcome::Complete,
    );
    coverage.look(&found);
    assert_eq!(need_of(&coverage, &ledger), asks("node-2", 2));

    restart(&mut found, "node-1");
    coverage.look(&found);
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
    let mut found = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);

    // The server starts again without the changes it had not saved, and hands over what it has.
    restart(&mut found, "node-1");
    hand_over(
        &mut found,
        &ledger,
        "node-1",
        "node-2",
        OwnershipStateRecoveryOutcome::Complete,
    );
    coverage.look(&found);
    assert_eq!(need_of(&coverage, &ledger), lost("node-1"));
}

#[test]
fn a_move_recorded_before_the_request_says_nothing_about_a_later_owner() {
    let ledger = deduplicator("ledger");
    let mut found = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    hand_over(
        &mut found,
        &ledger,
        "node-1",
        "node-2",
        OwnershipStateRecoveryOutcome::Complete,
    );
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    assert_eq!(need_of(&coverage, &ledger), asks("node-2", 2));

    place(&mut found, &ledger, "node-3");
    coverage.look(&found);
    assert_eq!(need_of(&coverage, &ledger), lost("node-2"));
}

#[test]
fn a_failover_loses_the_partition_for_good() {
    for state_recovery in [
        OwnershipStateRecoveryOutcome::Unverified,
        OwnershipStateRecoveryOutcome::Reset,
    ] {
        let ledger = deduplicator("ledger");
        let mut found = revision(vec![scheduled_node_on(
            "ledger",
            ModelKind::Deduplicator,
            "node-1",
        )]);
        let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);

        hand_over(&mut found, &ledger, "node-1", "node-2", state_recovery);
        coverage.look(&found);
        assert_eq!(need_of(&coverage, &ledger), lost("node-1"));

        hand_over(
            &mut found,
            &ledger,
            "node-2",
            "node-3",
            OwnershipStateRecoveryOutcome::Complete,
        );
        coverage.look(&found);
        assert_eq!(
            need_of(&coverage, &ledger),
            lost("node-1"),
            "a planned move of the promoted copy brings nothing back"
        );
    }
}

/// The present server may still answer, but the copy that the next one goes on from may be chosen
/// already. So nothing about the unit is asked until the takeover is given up, whether the sync was
/// requested before its preparation began or after. Other units of that server are asked on.
#[test]
fn a_unit_waits_as_long_as_another_server_is_prepared_to_take_it_over() {
    let ledger = deduplicator("ledger");
    let totals = deduplicator("totals");
    let settled = revision(vec![
        scheduled_node_on("ledger", ModelKind::Deduplicator, "node-1"),
        scheduled_node_on("totals", ModelKind::Deduplicator, "node-1"),
    ]);
    let mut prepared = settled.clone();
    prepared.takeovers.insert(ledger.clone());
    let mut taken_over = settled.clone();
    hand_over(
        &mut taken_over,
        &ledger,
        "node-1",
        "node-2",
        OwnershipStateRecoveryOutcome::Unverified,
    );
    let waits = Some(PartitionNeed::TakeoverPrepared {
        server: node_named("node-1"),
    });

    for (requested, when) in [
        (&settled, "requested before the preparation"),
        (&prepared, "requested during the preparation"),
    ] {
        let mut coverage = SyncCoverage::of_request(ONE_REPLICA, requested);
        coverage.look(&prepared);
        assert_eq!(need_of(&coverage, &ledger), waits, "{when}");
        assert_eq!(need_of(&coverage, &totals), asks("node-1", 1), "{when}");

        coverage.look(&settled);
        assert_eq!(
            need_of(&coverage, &ledger),
            asks("node-1", 1),
            "{when}, and given up"
        );

        coverage.look(&prepared);
        coverage.look(&taken_over);
        assert_eq!(
            need_of(&coverage, &ledger),
            lost("node-1"),
            "{when}, and applied"
        );
    }
}

/// No copy is chosen for another server before its takeover is prepared.
#[test]
fn a_server_recorded_lost_is_asked_as_long_as_no_other_one_is_prepared() {
    let ledger = deduplicator("ledger");
    let mut found = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    found.committed.lost.insert(node_named("node-1"));
    coverage.look(&found);
    assert_eq!(need_of(&coverage, &ledger), asks("node-1", 1));
}

#[test]
fn an_owner_that_starts_again_loses_what_it_held_in_memory() {
    let ledger = deduplicator("ledger");
    let mut found = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);

    restart(&mut found, "node-1");
    coverage.look(&found);
    assert_eq!(need_of(&coverage, &ledger), lost("node-1"));
}

#[test]
fn an_owner_without_a_recorded_hand_over_may_have_started_from_an_older_copy() {
    let ledger = deduplicator("ledger");
    let mut found = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);

    place(&mut found, &ledger, "node-2");
    coverage.look(&found);
    assert_eq!(need_of(&coverage, &ledger), lost("node-1"));
}

#[test]
fn a_partition_without_a_server_waits_for_the_one_that_ran_it_or_for_the_first_one() {
    let ledger = deduplicator("ledger");
    let mut found = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )]);
    let mut given_up = SyncCoverage::of_request(ONE_REPLICA, &found);
    unplace(&mut found, &ledger);
    given_up.look(&found);
    assert_eq!(
        need_of(&given_up, &ledger),
        Some(PartitionNeed::Nobody {
            last: Some(node_named("node-1"))
        })
    );

    // This one finds the unit without a server when it is requested.
    let mut never_ran = SyncCoverage::of_request(ONE_REPLICA, &found);
    assert_eq!(
        need_of(&never_ran, &ledger),
        Some(PartitionNeed::Nobody { last: None })
    );

    let mut elsewhere = found.clone();
    place(&mut elsewhere, &ledger, "node-2");
    never_ran.look(&elsewhere);
    assert_eq!(need_of(&never_ran, &ledger), asks("node-2", 1));

    place(&mut found, &ledger, "node-1");
    given_up.look(&found);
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
    let found = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let mut saved = SyncCoverage::of_request(ONE_REPLICA, &found);
    let mut copied = SyncCoverage::of_request(
        PartitionSyncLevel::InMemory {
            replicas: nonzero!(1u32),
        },
        &found,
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
                    ownership: PartitionOwnership::EveryServer,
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

/// The partitions of `coverage` that are lost.
fn lost_partitions(coverage: &SyncCoverage) -> Vec<CoveredPartition> {
    let mut lost = Vec::new();
    for (partition, need) in coverage.partitions() {
        if matches!(need, PartitionNeed::Lost { .. }) {
            lost.push(partition.clone());
        }
    }
    lost
}

#[test]
fn a_server_that_starts_again_loses_only_its_own_part_of_a_node_on_every_server() {
    let mut found = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    restart(&mut found, "node-2");
    coverage.look(&found);
    assert_eq!(
        lost_partitions(&coverage),
        vec![listener_part("intake", "node-2")]
    );
}

/// The cluster commits one history for a node on every server, that of the first one by name. It
/// changes when that server starts again, and says nothing about what the others keep.
#[test]
fn a_first_server_that_starts_again_changes_no_question_to_the_others() {
    let mut found = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    let second = listener_part("intake", "node-2");
    let asked = need_about(&coverage, &second);
    assert!(matches!(asked, Some(PartitionNeed::Ask(_))));

    restart(&mut found, "node-1");
    found
        .committed
        .lineages
        .insert(second.unit().clone(), CheckpointLineage(2));
    coverage.look(&found);
    assert_eq!(need_about(&coverage, &second), asked);
    assert_eq!(
        lost_partitions(&coverage),
        vec![listener_part("intake", "node-1")]
    );

    let later = SyncCoverage::of_request(ONE_REPLICA, &found);
    assert_eq!(
        need_about(&later, &second),
        asked,
        "a later request asks the second server the same"
    );
}

/// Nothing names the history of a node on every server until the first server has committed its run.
/// Its own part waits for it, and the others are asked all the same.
#[test]
fn a_part_whose_server_has_not_committed_its_run_yet_waits_alone() {
    let mut found = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let all_there = SyncCoverage::of_request(ONE_REPLICA, &found);
    found.committed.lineages.clear();
    found.committed.runs.remove(&node_named("node-1"));
    let coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    assert_eq!(
        need_about(&coverage, &listener_part("intake", "node-1")),
        Some(PartitionNeed::NotBegun {
            server: node_named("node-1")
        })
    );
    let second = listener_part("intake", "node-2");
    assert_eq!(
        need_about(&coverage, &second),
        need_about(&all_there, &second)
    );
}

#[test]
fn a_server_that_leaves_a_node_on_every_server_takes_its_part_with_it() {
    let both = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let without_verdict = revision(vec![listener("intake", &["node-1"])]);
    let mut recorded_lost = without_verdict.clone();
    recorded_lost.committed.lost.insert(node_named("node-2"));

    for (left, why) in [
        (recorded_lost, "a server that never answered again"),
        (
            without_verdict,
            "a server that runs no graph, which no verdict counts as lost",
        ),
    ] {
        let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &both);
        coverage.look(&left);
        assert_eq!(
            lost_partitions(&coverage),
            vec![listener_part("intake", "node-2")],
            "{why}"
        );
        assert_eq!(coverage.partitions().count(), 2, "{why}");
    }
}

/// The schedule gives such a graph node one server that stands for all of them, which changes once
/// that server is lost. Nobody else goes on from a copy of any part, so what each server saves of
/// its own stays saved.
#[test]
fn a_part_is_asked_about_whatever_becomes_of_the_unit_it_belongs_to() {
    let mut found = revision(vec![listener("intake", &["node-1", "node-2"])]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    let parts = [
        listener_part("intake", "node-1"),
        listener_part("intake", "node-2"),
    ];
    let asked = parts.each_ref().map(|part| need_about(&coverage, part));

    found.committed.lost.insert(node_named("node-1"));
    found.takeovers.insert(parts[0].unit().clone());
    coverage.look(&found);
    assert_eq!(
        parts.each_ref().map(|part| need_about(&coverage, part)),
        asked
    );
}

#[test]
fn only_the_graph_nodes_of_the_request_are_covered_until_they_are_dropped() {
    let ledger = deduplicator("ledger");
    let audit = deduplicator("audit");
    let later = deduplicator("later");
    let mut found = revision(vec![
        scheduled_node_on("ledger", ModelKind::Deduplicator, "node-1"),
        scheduled_node_on("audit", ModelKind::Deduplicator, "node-2"),
    ]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);

    restart(&mut found, "node-2");
    coverage.look(&found);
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

    altered.committed.scheduled = None;
    coverage.look(&altered);
    assert_eq!(coverage.partitions().count(), 0);
}

#[test]
fn the_reply_names_what_no_save_covers_as_long_as_the_node_exists() {
    let mut found = revision(vec![
        scheduled_node_on("ledger", ModelKind::Deduplicator, "node-1"),
        scheduled_node_on("alerts", ModelKind::Emitter, "node-1"),
    ]);
    let mut coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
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

    found.committed.scheduled = revision(vec![scheduled_node_on(
        "ledger",
        ModelKind::Deduplicator,
        "node-1",
    )])
    .committed
    .scheduled;
    coverage.look(&found);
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
fn divided_revision(count: u16, number: u64, keys_move: bool) -> DomainReading {
    let count = ResolvedParametrizerPartitions::Direct(
        count.try_into().expect("the fixture has a partition"),
    );
    let mut found = revision(vec![divided_ledger(count)]);
    let scheduled = found
        .committed
        .scheduled
        .take()
        .expect("the fixture schedules graph nodes");
    let epoch = ParametrizerPartitionEpoch {
        number: PartitionEpochNumber::new(number.try_into().expect("epochs count from one")),
        partitions: count,
        transition: keys_move.then_some(PartitionTransition { previous: count }),
    };
    found.committed.scheduled =
        Some(scheduled.with_partition_epochs(BTreeMap::from([(named("tenants"), epoch)])));
    found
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
        ownership: PartitionOwnership::OneServer {
            lineage: CheckpointLineage(1),
        },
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
    let mut found = divided_revision(2, 2, false);
    restart(&mut found, "node-1");
    coverage.look(&found);
    assert_eq!(need_of(&coverage, &ledger(2)), lost("node-1"));
    coverage.look(&found);
    assert_eq!(
        need_of(&coverage, &ledger(2)),
        lost("node-1"),
        "it stays lost"
    );
}

#[test]
fn a_domain_that_stops_or_starts_again_is_no_longer_the_one_asked_about() {
    let mut found = revision(Vec::new());
    let coverage = SyncCoverage::of_request(ONE_REPLICA, &found);
    for (status, runs) in [
        (DomainStatus::Running, true),
        (DomainStatus::Paused, true),
        (DomainStatus::Stopping, false),
        (DomainStatus::Stopped, false),
    ] {
        found.committed.state.status = status;
        let standing = &found.committed.state.status;
        assert_eq!(coverage.runs_on(&found.committed), runs, "{standing:?}");
    }
    found.committed.state.status = DomainStatus::Running;
    found.committed.state.start_version = 5;
    assert!(!coverage.runs_on(&found.committed));
}
