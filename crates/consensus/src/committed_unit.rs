//! One execution unit as the applied state has it, read without the rest of that state.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading where one unit runs beside the identity of its graph node's state and how
//!   that state is divided, all from the same applied state.
//! - **Depends on.** The committed schedule records.
//! - **Must not know.** What asks for the unit, or how a node installs it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{DomainName, NodeUnitRef, ScheduledUnit, SchemaFingerprint, StatePartitioning};

use super::Observer;
use crate::schedule_records::ScheduleRecords;

/// What the state a node has applied says of one execution unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedUnit {
    /// The runtime revision of that state.
    pub revision: u64,
    /// Nothing when the state schedules no such unit.
    pub unit: Option<CommittedUnit>,
}

/// One execution unit of a graph node, as one committed state schedules it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedUnit {
    /// The identity of the state the graph node keeps.
    pub schema: SchemaFingerprint,
    /// How the branches of that state are divided among the node's units.
    pub partitioning: StatePartitioning,
    /// Which cluster node runs the unit, and the move that brought it there.
    pub placement: ScheduledUnit,
}

impl Observer {
    /// What the state this node has applied says of `unit` in `domain`. It copies the record of
    /// that unit alone, so a caller that waits for a change can look again after each one.
    pub async fn applied_unit(&self, domain: &DomainName, unit: &NodeUnitRef) -> AppliedUnit {
        let state = self.inner.store.inner.state();
        AppliedUnit {
            revision: state.runtime_revision,
            unit: state.schedule.committed_unit(domain, unit),
        }
    }
}

impl ScheduleRecords {
    fn committed_unit(&self, domain: &DomainName, unit: &NodeUnitRef) -> Option<CommittedUnit> {
        let schedule = self.schedule(domain)?;
        let node = schedule.nodes.get(&unit.node)?;
        let record = self.unit(domain, unit)?;
        Some(CommittedUnit {
            schema: node.schema_fingerprint,
            partitioning: StatePartitioning::of(
                node.resolved_parametrization.as_ref(),
                &schedule.partition_epochs,
            ),
            placement: record.actual.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        num::{NonZeroU16, NonZeroUsize},
    };

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        ClusterNodeName, ClusterSchedule, CreateRelay, Model, NodeSchedule,
        ParametrizerPartitionEpoch, ParseAsType, PartitionEpochNumber, RelayParametrization,
        ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain, SchemaDefinition,
        SchemaField, Unit,
    };

    use super::*;

    const SCHEMA: SchemaFingerprint = SchemaFingerprint::from_digest([3; 32]);

    fn cluster_node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the test names valid cluster nodes")
    }

    fn direct(count: u16) -> ResolvedParametrizerPartitions {
        let count = NonZeroU16::new(count).assured("the test names a count of partitions");
        ResolvedParametrizerPartitions::Direct(count)
    }

    fn payments() -> DomainName {
        DomainName::parse("payments").assured("the test names a valid domain")
    }

    /// The relay `events` in the domain `payments`, whose parametrizer `by_tenant` just went from
    /// two partitions to four, or which has none.
    fn records(parametrized: bool) -> ScheduleRecords {
        let parametrizer = nervix_models::ParametrizerName::parse("by_tenant")
            .assured("the test names a valid parametrizer");
        let (declared, resolved) = if parametrized {
            let tenant = SchemaField {
                name: nervix_models::FieldName::parse("tenant")
                    .assured("the test names a valid field"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            };
            let resolved = ResolvedParametrization::Parametrized {
                parametrizer: parametrizer.clone(),
                schema: SchemaDefinition {
                    name: nervix_models::SchemaName::parse("tenant_key")
                        .assured("the test names a valid schema"),
                    fields: vec![tenant],
                },
                partitions: direct(4),
            };
            (
                RelayParametrization::parametrized_by(parametrizer.clone()),
                resolved,
            )
        } else {
            (
                RelayParametrization::Unparametrized,
                ResolvedParametrization::unparametrized(),
            )
        };
        let relay = Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: nervix_models::RelayName::parse("events").assured("the test names a valid relay"),
            schema: nervix_models::SchemaName::parse("event")
                .assured("the test names a valid schema"),
            buffer: NonZeroUsize::MIN,
            parametrization: declared,
            materialized_state: None,
        });
        let owner = cluster_node("node-1");
        let node = NodeSchedule::new(relay, SCHEMA)
            .with_resolved_parametrization(Some(resolved))
            .placed_on(Some(owner.clone()), vec![owner, cluster_node("node-2")]);
        let mut scheduled = ScheduledDomain::new(payments(), vec![node], Vec::new());
        if parametrized {
            let changed = ParametrizerPartitionEpoch::changed(None, direct(2), direct(4));
            scheduled = scheduled.with_partition_epochs(BTreeMap::from([(parametrizer, changed)]));
        }
        ScheduleRecords::from(ClusterSchedule::from_iter([scheduled]))
    }

    fn events(unit: Unit) -> NodeUnitRef {
        let relay =
            nervix_models::ModelName::parse("events").assured("the test names a valid relay");
        NodeUnitRef::new(
            nervix_models::NodeRef::new(nervix_models::ModelKind::Relay, relay),
            unit,
        )
    }

    /// What the state says of a partition is what says where its rows are, and which rows they are.
    #[test]
    fn a_partition_is_read_with_its_place_and_how_its_state_is_divided() {
        let committed = records(true)
            .committed_unit(&payments(), &events(Unit::partition(3)))
            .assured("the relay has four partitions");
        assert_eq!(committed.schema, SCHEMA);
        assert_eq!(
            committed.partitioning,
            StatePartitioning::Partitions {
                epoch: PartitionEpochNumber::FIRST.next(),
                count: direct(4),
            }
        );
        assert!(committed.placement.is_primary_on(&cluster_node("node-1")));
        assert!(committed.placement.is_assigned_to(&cluster_node("node-2")));
    }

    /// A node without a parametrizer has the one unit, which holds all of its state.
    #[test]
    fn an_unparametrized_unit_is_of_an_undivided_state() {
        let committed = records(false)
            .committed_unit(&payments(), &events(Unit::SINGLE))
            .assured("an unparametrized relay runs as one unit");
        assert_eq!(committed.partitioning, StatePartitioning::Undivided);
    }

    /// A read can name what a later state no longer has.
    #[test]
    fn a_unit_the_state_does_not_schedule_is_none() {
        let records = records(true);
        assert_eq!(
            records.committed_unit(&payments(), &events(Unit::partition(4))),
            None
        );
        let other = DomainName::parse("orders").assured("the test names a valid domain");
        assert_eq!(
            records.committed_unit(&other, &events(Unit::partition(0))),
            None
        );
    }
}
