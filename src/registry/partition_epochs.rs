//! The partition epoch every parametrizer of a domain's next schedule takes.
//!
//! Layer: decisions.
//!
//! - **Owns.** Deciding each parametrizer's partition epoch from the schedule in force and the
//!   parametrizer declarations of the next one, the units a transition keeps scheduled for keys
//!   placed under the previous count, and whether a parametrizer is still in such a transition.
//! - **Depends on.** Scheduled vocabulary, parametrizations and the active graph's nodes.
//! - **Must not know.** Runtime tasks, how a key moves between units, how a transition is observed
//!   or when it retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{
    DomainSchedule, Model, ModelKind, ModelName, NodeRef, ParametrizerName,
    ParametrizerPartitionEpoch, PartitionEpochNumber, PartitionTopology,
    ResolvedParametrizerPartitions, ScheduledDomain, Unit,
};

use crate::registry::graph::ActiveNode;

/// The partition epoch each parametrizer of a domain's next schedule takes, decided from the
/// schedule in force: a parametrizer whose count is unchanged keeps its epoch, and one whose count
/// changed begins the next epoch with a transition from the count its keys were placed by.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PartitionEpochs {
    epochs: BTreeMap<ParametrizerName, ParametrizerPartitionEpoch>,
    retained: BTreeMap<ParametrizerName, BTreeSet<Unit>>,
}

impl PartitionEpochs {
    /// Reinstates captured epochs only for the layouts the restored graph actually declares.
    pub(crate) fn restored(
        snapshot: &nervix_models::PartitionTopologySnapshot,
        declared: &BTreeMap<ParametrizerName, ResolvedParametrizerPartitions>,
    ) -> Option<Self> {
        if snapshot
            .epochs
            .iter()
            .any(|(parametrizer, epoch)| declared.get(parametrizer) != Some(&epoch.partitions))
        {
            return None;
        }
        Some(Self {
            epochs: snapshot.epochs.clone(),
            retained: snapshot.holding_units.clone(),
        })
    }

    /// Decides the epoch of every parametrizer `declared` names against `existing`, the schedule in
    /// force, or none for a domain that has no schedule yet. A changed parametrizer in `keyed`,
    /// whose entities keep state per key, begins a transition from its previous count; any other
    /// changed parametrizer begins its next epoch settled, since none of its keys has state to
    /// move.
    pub(crate) fn decide(
        existing: Option<&ScheduledDomain>,
        declared: &BTreeMap<ParametrizerName, ResolvedParametrizerPartitions>,
        topology: &PartitionTopology,
        changed_sources: &BTreeSet<ParametrizerName>,
        keyed: &BTreeSet<ParametrizerName>,
    ) -> Self {
        let models = existing.map(|existing| &existing.schedule);
        let mut epochs = BTreeMap::new();
        for (parametrizer, partitions) in declared {
            let recorded = match models {
                Some(schedule) => schedule.partition_epochs.get(parametrizer),
                None => None,
            };
            let in_force = match (recorded, models) {
                (Some(epoch), _) => Some(epoch.partitions),
                (None, Some(schedule)) => scheduled_parametrizer_partitions(schedule, parametrizer),
                (None, None) => None,
            };
            let decided = match in_force {
                // A parametrizer the schedule in force does not declare begins with its first
                // count.
                None if partitions.is_inherited() => Some(ParametrizerPartitionEpoch {
                    number: PartitionEpochNumber::FIRST,
                    partitions: *partitions,
                    transition: None,
                }),
                None => None,
                Some(count)
                    if count == *partitions
                        && !changed_sources.contains(parametrizer)
                        && models.is_none_or(|schedule| {
                            schedule.partition_topology.parametrizers.get(parametrizer)
                                == topology.parametrizers.get(parametrizer)
                        }) =>
                {
                    recorded.cloned()
                }
                Some(count) if keyed.contains(parametrizer) => Some(
                    ParametrizerPartitionEpoch::changed(recorded, count, *partitions),
                ),
                Some(_) => Some(ParametrizerPartitionEpoch::settled_change(
                    recorded,
                    *partitions,
                )),
            };
            if let Some(decided) = decided {
                epochs.insert(parametrizer.clone(), decided);
            }
        }
        let mut retained = BTreeMap::new();
        for (parametrizer, epoch) in &epochs {
            if epoch.transition.is_none() {
                continue;
            }
            let mut units = epoch.holding_units().into_iter().collect::<BTreeSet<_>>();
            if let Some(existing) = existing {
                for placed in existing.nodes() {
                    if placed.node.keeps_state_per_key()
                        && placed.node.partition_parametrizer() == Some(parametrizer)
                    {
                        units.extend(
                            placed
                                .placement
                                .units
                                .keys()
                                .copied()
                                .filter(|unit| !epoch.partitions.schedules(*unit)),
                        );
                    }
                }
            }
            if !units.is_empty() {
                retained.insert(parametrizer.clone(), units);
            }
        }
        Self { epochs, retained }
    }

    /// The units every node `parametrizer` parametrizes keeps scheduled beyond its current count's
    /// units.
    pub(crate) fn holding_units(&self, parametrizer: &ParametrizerName) -> Vec<Unit> {
        if let Some(units) = self.retained.get(parametrizer) {
            return units.iter().copied().collect();
        }
        match self.epochs.get(parametrizer) {
            Some(epoch) => epoch.holding_units(),
            None => Vec::new(),
        }
    }

    /// The partitions `parametrizer` had before its current ones, while a transition still moves
    /// keys away from them.
    pub(crate) fn previous_partitions(
        &self,
        parametrizer: &ParametrizerName,
    ) -> Option<ResolvedParametrizerPartitions> {
        let transition = self.epochs.get(parametrizer)?.transition.as_ref()?;
        Some(transition.previous)
    }

    /// Every unit `node` is scheduled as: the units of its current layout, then, for a node that
    /// keeps state per key, the units its parametrizer's transition keeps for keys placed under the
    /// previous count.
    pub(crate) fn scheduled_units(&self, node: &ActiveNode) -> Vec<Unit> {
        let mut units = node.placement_units();
        if node.config.keeps_state_per_key()
            && let Some(parametrizer) = node.partition_parametrizer()
        {
            units.extend(self.holding_units(parametrizer));
        }
        units
    }

    pub(crate) fn into_map(self) -> BTreeMap<ParametrizerName, ParametrizerPartitionEpoch> {
        self.epochs
    }
}

/// The count `parametrizer` placed its keys by when `schedule` was decided, read from its
/// declaration, or none when `schedule` does not declare the parametrizer.
fn scheduled_parametrizer_partitions(
    schedule: &DomainSchedule,
    parametrizer: &ParametrizerName,
) -> Option<ResolvedParametrizerPartitions> {
    let node = schedule.nodes.get(&NodeRef::new(
        ModelKind::Parametrizer,
        ModelName::from(parametrizer),
    ))?;
    match node.config.as_ref() {
        Model::Parametrizer(declaration) => declaration.partitions.direct_layout().or_else(|| {
            schedule
                .partition_topology
                .parametrizers
                .get(parametrizer)
                .map(|layout| layout.partitions())
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        CreateParametrizer, DomainName, NodeSchedule, ParametrizerPartitionEpoch,
        PartitionEpochNumber, PartitionTransition, SchemaFingerprint,
    };

    use super::*;

    fn partitions(count: u16) -> ResolvedParametrizerPartitions {
        ResolvedParametrizerPartitions::Direct(
            NonZeroU16::new(count).assured("test counts are positive"),
        )
    }

    fn parametrizer(name: &str) -> ParametrizerName {
        ParametrizerName::parse(name).assured("test parametrizer names are valid")
    }

    fn schedule_declaring(name: &str, count: u16) -> ScheduledDomain {
        let declaration = CreateParametrizer {
            labels: Default::default(),
            name: parametrizer(name),
            schema: nervix_models::SchemaName::parse("tenant_key")
                .assured("test schema names are valid"),
            ttl: "5m".to_string(),
            partitions: nervix_models::ParametrizerPartitions::Direct(
                NonZeroU16::new(count).assured("positive test count"),
            ),
            max_branches: nonzero_ext::nonzero!(1024u64),
        };
        let node = NodeSchedule::new(
            Model::Parametrizer(declaration),
            SchemaFingerprint::from_digest([0; 32]),
        )
        .with_units(&partitions(count).units());
        ScheduledDomain::new(
            DomainName::parse("payments").assured("test domain names are valid"),
            [node],
            Vec::new(),
        )
    }

    fn declared(
        name: &str,
        count: u16,
    ) -> BTreeMap<ParametrizerName, ResolvedParametrizerPartitions> {
        BTreeMap::from([(parametrizer(name), partitions(count))])
    }

    fn keyed() -> BTreeSet<ParametrizerName> {
        BTreeSet::from([parametrizer("by_tenant")])
    }

    #[test]
    fn a_parametrizer_without_keyed_state_begins_its_next_epoch_settled() {
        let existing = schedule_declaring("by_tenant", 8);
        let decided = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 4),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &BTreeSet::new(),
        );
        let epoch = decided
            .epochs
            .get(&parametrizer("by_tenant"))
            .assured("a changed count records its epoch");
        assert_eq!(epoch.number.get(), 2);
        assert_eq!(epoch.partitions, partitions(4));
        assert_eq!(epoch.transition, None);
        assert!(decided.holding_units(&parametrizer("by_tenant")).is_empty());
    }

    #[test]
    fn a_parametrizer_without_a_schedule_in_force_records_no_epoch() {
        let decided = PartitionEpochs::decide(
            None,
            &declared("by_tenant", 4),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        assert_eq!(decided.epochs.get(&parametrizer("by_tenant")), None);
        assert!(decided.holding_units(&parametrizer("by_tenant")).is_empty());
    }

    #[test]
    fn an_unchanged_count_keeps_the_parametrizer_in_its_first_epoch() {
        let existing = schedule_declaring("by_tenant", 4);
        let decided = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 4),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        assert_eq!(decided.epochs.get(&parametrizer("by_tenant")), None);
    }

    #[test]
    fn a_growing_count_begins_epoch_two_without_holding_units() {
        let existing = schedule_declaring("by_tenant", 4);
        let decided = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 8),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        let epoch = decided
            .epochs
            .get(&parametrizer("by_tenant"))
            .assured("a changed count records its epoch");
        assert_eq!(epoch.number.get(), 2);
        assert_eq!(epoch.partitions, partitions(8));
        assert_eq!(
            epoch.transition,
            Some(PartitionTransition {
                previous: partitions(4)
            })
        );
        assert!(decided.holding_units(&parametrizer("by_tenant")).is_empty());
    }

    #[test]
    fn a_shrinking_count_holds_the_units_the_new_count_drops() {
        let existing = schedule_declaring("by_tenant", 8);
        let decided = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 4),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        assert_eq!(
            decided.holding_units(&parametrizer("by_tenant")),
            vec![
                Unit::partition(4),
                Unit::partition(5),
                Unit::partition(6),
                Unit::partition(7)
            ]
        );
    }

    #[test]
    fn growing_from_one_partition_holds_the_single_unit_and_shrinking_to_one_holds_every_partition()
    {
        let existing = schedule_declaring("by_tenant", 1);
        let grown = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 3),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        assert_eq!(
            grown.holding_units(&parametrizer("by_tenant")),
            vec![Unit::SINGLE]
        );

        let existing = schedule_declaring("by_tenant", 3);
        let shrunk = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 1),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        assert_eq!(
            shrunk.holding_units(&parametrizer("by_tenant")),
            vec![Unit::partition(0), Unit::partition(1), Unit::partition(2)]
        );
    }

    #[test]
    fn a_recorded_epoch_advances_from_its_number_and_keeps_a_settled_epoch_unchanged() {
        let mut existing = schedule_declaring("by_tenant", 8);
        existing.schedule.partition_epochs.insert(
            parametrizer("by_tenant"),
            ParametrizerPartitionEpoch {
                number: PartitionEpochNumber::FIRST.next(),
                partitions: partitions(8),
                transition: None,
            },
        );
        let kept = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 8),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        assert_eq!(
            kept.epochs.get(&parametrizer("by_tenant")),
            existing
                .schedule
                .partition_epochs
                .get(&parametrizer("by_tenant"))
        );
        let advanced = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 16),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        let epoch = advanced
            .epochs
            .get(&parametrizer("by_tenant"))
            .assured("a changed count records its epoch");
        assert_eq!(epoch.number.get(), 3);
        assert_eq!(
            epoch.transition,
            Some(PartitionTransition {
                previous: partitions(8)
            })
        );
    }

    #[test]
    fn an_unchanged_count_keeps_a_transition_in_force_until_it_retires() {
        let mut existing = schedule_declaring("by_tenant", 8);
        existing.schedule.partition_epochs.insert(
            parametrizer("by_tenant"),
            ParametrizerPartitionEpoch::changed(None, partitions(4), partitions(8)),
        );
        let kept = PartitionEpochs::decide(
            Some(&existing),
            &declared("by_tenant", 8),
            &PartitionTopology::default(),
            &BTreeSet::new(),
            &keyed(),
        );
        assert_eq!(
            kept.epochs.get(&parametrizer("by_tenant")),
            existing
                .schedule
                .partition_epochs
                .get(&parametrizer("by_tenant"))
        );
    }
}
