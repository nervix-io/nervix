//! Tests of how the owners' counts become the live branches of a parametrizer.

use std::num::NonZeroU16;

use meticulous::ResultExt as _;
use nervix_models::{
    ClusterNodeIncarnation, NodeSchedule, ParametrizerPartitionEpoch, ParametrizerPartitions,
    ResolvedParametrizerPartitions, SchemaFingerprint, SchemaName,
};
use nonzero_ext::nonzero;

use super::*;
use crate::application::test_fixtures::node_named;

const SECOND_EPOCH: PartitionEpochNumber = PartitionEpochNumber::new(nonzero!(2u64));

fn by_tenant() -> ParametrizerName {
    ParametrizerName::parse("by_tenant").assured("the test parametrizer is an accepted literal")
}

/// The parametrizer `by_tenant` in its second epoch, with a partition for each of `owners`.
fn scheduled(owners: &[Option<&str>]) -> ScheduledDomain {
    let domain = DomainName::parse("shop").assured("the test domain is an accepted literal");
    let count = u16::try_from(owners.len())
        .ok()
        .and_then(NonZeroU16::new)
        .assured("the tests place a few partitions");
    let model = Model::Parametrizer(CreateParametrizer {
        labels: Default::default(),
        name: by_tenant(),
        schema: SchemaName::parse("tenant_key").assured("the test schema is an accepted literal"),
        ttl: "10m".to_owned(),
        partitions: ParametrizerPartitions::Direct(count),
        max_branches: nonzero!(2_000u64),
    });
    let units = (0..u32::from(count.get()))
        .map(Unit::partition)
        .collect::<Vec<_>>();
    let mut node =
        NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32])).with_units(&units);
    for (unit, owner) in units.into_iter().zip(owners) {
        let owner = owner.map(node_named);
        let assigned = owner.iter().cloned().collect();
        assert!(node.placement.place_unit(unit, owner, assigned));
    }
    let epoch = ParametrizerPartitionEpoch {
        number: SECOND_EPOCH,
        partitions: ResolvedParametrizerPartitions::Direct(count),
        transition: None,
    };
    ScheduledDomain::new(domain, [node], Vec::new())
        .with_partition_epochs([(by_tenant(), epoch)].into_iter().collect())
}

/// What a server answers that owns these partitions of `by_tenant`, each with its branches.
fn answered(epoch: PartitionEpochNumber, partitions: &[(u32, u64)]) -> BranchCountAnswer {
    let mut counts = Vec::new();
    for (index, branches) in partitions {
        counts.push(PartitionBranchCount {
            parametrizer: by_tenant(),
            unit: Unit::partition(*index),
            epoch,
            branches: *branches,
        });
    }
    BranchCountAnswer::of(counts)
}

fn live_branches(
    owners: &[Option<&str>],
    answers: impl IntoIterator<Item = (&'static str, BranchCountAnswer)>,
) -> LiveBranchCount {
    let scheduled = scheduled(owners);
    let answers = answers
        .into_iter()
        .map(|(server, answer)| (node_named(server), answer))
        .collect();
    let parametrizers = ScheduledParametrizer::all_of(&scheduled);
    let [parametrizer] = parametrizers.as_slice() else {
        panic!("the test schedule holds one parametrizer");
    };
    parametrizer.count(&answers)
}

#[test]
fn the_owners_of_the_partitions_count_the_branches_between_them() {
    let counted = live_branches(
        &[Some("node-1"), Some("node-2"), Some("node-1")],
        [
            ("node-1", answered(SECOND_EPOCH, &[(0, 7), (2, 0)])),
            ("node-2", answered(SECOND_EPOCH, &[(1, 5)])),
        ],
    );
    assert_eq!(
        counted,
        LiveBranchCount::Running {
            counted: 12,
            uncounted: Vec::new(),
        }
    );
}

#[test]
fn a_partition_nobody_counted_is_named_with_the_reason() {
    let counted = live_branches(
        &[
            Some("node-1"),
            Some("node-2"),
            None,
            Some("node-2"),
            Some("node-3"),
        ],
        [
            ("node-1", answered(SECOND_EPOCH, &[(0, 7)])),
            (
                "node-2",
                BranchCountAnswer::Failed {
                    reason: "the connection closed".to_owned(),
                },
            ),
        ],
    );
    let unanswered = |server: &str, reason: &str, partitions| UncountedPartitions {
        because: Uncounted::Unanswered {
            server: node_named(server),
            reason: reason.to_owned(),
        },
        partitions,
    };
    assert_eq!(
        counted,
        LiveBranchCount::Running {
            counted: 7,
            uncounted: vec![
                UncountedPartitions {
                    because: Uncounted::WithoutServer,
                    partitions: nonzero!(1u64),
                },
                unanswered("node-2", "the connection closed", nonzero!(2u64)),
                unanswered("node-3", "the node is not live", nonzero!(1u64)),
            ],
        }
    );
}

/// No server runs as many branches, so one of the two owners counted wrongly.
#[test]
fn counts_that_pass_64_bits_leave_the_last_one_out() {
    let counted = live_branches(
        &[Some("node-1"), Some("node-2"), Some("node-3")],
        [
            ("node-1", answered(SECOND_EPOCH, &[(0, 7)])),
            ("node-2", answered(SECOND_EPOCH, &[(1, u64::MAX - 6)])),
            ("node-3", answered(SECOND_EPOCH, &[(2, 5)])),
        ],
    );
    assert_eq!(
        counted,
        LiveBranchCount::Running {
            counted: 12,
            uncounted: vec![UncountedPartitions {
                because: Uncounted::Unanswered {
                    server: node_named("node-2"),
                    reason: "its figures are too large to add to those of the other servers"
                        .to_owned(),
                },
                partitions: nonzero!(1u64),
            }],
        }
    );
}

/// The branches of a run end with it, so its count says nothing about the run that follows.
#[test]
fn a_count_is_shown_for_the_run_that_was_asked_and_for_no_other() {
    let run = |name: &str, incarnation| {
        ClusterNodeIdentity::new(node_named(name), ClusterNodeIncarnation::new(incarnation))
    };
    let answers = BranchCountAnswers {
        by_run: ["node-1", "node-2", "node-3"]
            .map(|name| (run(name, 5), answered(SECOND_EPOCH, &[(0, 7)])))
            .into_iter()
            .collect(),
    };
    // node-2 restarted after it was asked, node-3 left, and node-4 joined.
    let live = [run("node-1", 5), run("node-2", 6), run("node-4", 1)];
    let shown = answers.of_live_runs(&live);
    let joined_later = || BranchCountAnswer::Failed {
        reason: "the node joined after the live nodes were asked".to_owned(),
    };
    assert_eq!(
        shown,
        BTreeMap::from([
            (node_named("node-1"), answered(SECOND_EPOCH, &[(0, 7)])),
            (node_named("node-2"), joined_later()),
            (node_named("node-4"), joined_later()),
        ])
    );
}

/// A server that has yet to apply the committed revision answers for the partitions it still runs.
#[test]
fn only_a_partition_of_the_committed_epoch_counts() {
    let counted = live_branches(
        &[Some("node-1"), Some("node-2")],
        [
            ("node-1", answered(SECOND_EPOCH, &[(0, 7), (3, 40)])),
            ("node-2", answered(PartitionEpochNumber::FIRST, &[(1, 50)])),
        ],
    );
    assert_eq!(
        counted,
        LiveBranchCount::Running {
            counted: 7,
            uncounted: vec![UncountedPartitions {
                because: Uncounted::NotInstalled {
                    server: node_named("node-2"),
                },
                partitions: nonzero!(1u64),
            }],
        }
    );
}
