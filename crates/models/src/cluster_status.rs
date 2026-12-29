//! What the cluster status says of the node that answered it and the cluster schedule, beside its
//! text.
//!
//! Layer: vocabulary.
//! - **Owns.** The typed result of `SHOW CLUSTER STATUS`: the node that answered, the committed
//!   graphs it loaded, the newer revision whose graphs it could not load, and the stateful
//!   scheduled units that currently hold fewer replicas than the cluster asks for.
//! - **Depends on.** Node, domain, entity, unit, schedule and serialization primitives.
//! - **Must not know.** How a node builds a graph, how the scheduler places units, or how a client
//!   shows the status.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use meticulous::ResultExt as _;
use serde::Serialize;

use crate::{
    ClusterNodeName, ClusterSchedule, DomainName, ModelKind, NodeRef, ScheduledDomain, Unit,
};

/// The typed result of `SHOW CLUSTER STATUS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClusterStatus {
    /// The node that answered.
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "the node that answered the status request")
    )]
    pub node: ClusterNodeName,
    /// The committed graphs that node loaded.
    pub graphs: NodeGraphs,
    /// Every scheduled unit that keeps replicated state and currently has fewer assigned replicas
    /// than the cluster asks for, in domain, node, and unit order.
    pub under_replicated_units: Vec<UnderReplicatedUnit>,
}

/// One scheduled unit that keeps replicated state and currently has fewer assigned replicas than
/// the cluster asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnderReplicatedUnit {
    /// The domain that owns the unit.
    pub domain: DomainName,
    /// The graph node whose unit has fewer replicas than requested.
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "the graph node whose unit is under-replicated")
    )]
    pub node: NodeRef,
    /// Which unit of that node has fewer replicas than requested.
    pub unit: Unit,
    /// How many replicas the committed schedule assigns to the unit.
    pub replicas: u32,
    /// How many replicas the cluster asks for (`RUNTIME_STATE_REPLICA_COUNT`).
    pub requested_replicas: u32,
}

/// Every unit in `scheduled` that keeps replicated state (by [`crate::ScheduledNode::keeps_replicated_state`])
/// and currently has fewer assigned replicas than `requested_replicas`, in node and unit order.
///
/// Internal parametrizer partition units (omitted from `SHOW CLUSTER STATUS`) and non-schedulable
/// declarations are excluded, as are units that keep no replicated state such as ordinary relays.
pub fn domain_under_replicated_units(
    domain: &DomainName,
    scheduled: &ScheduledDomain,
    requested_replicas: u32,
) -> Vec<UnderReplicatedUnit> {
    if requested_replicas == 0 {
        return Vec::new();
    }
    let mut units = Vec::new();
    for placed in scheduled.nodes() {
        let node = placed.node;
        if node.kind() == ModelKind::Parametrizer
            || !node.kind().is_schedulable()
            || !node.keeps_replicated_state()
        {
            continue;
        }
        for (unit, placement) in &placed.placement.units {
            let replicas = u32::try_from(placement.replica_nodes().len())
                .assured("a scheduled unit's replica count fits in u32");
            if replicas < requested_replicas {
                units.push(UnderReplicatedUnit {
                    domain: domain.clone(),
                    node: node.identity(),
                    unit: *unit,
                    replicas,
                    requested_replicas,
                });
            }
        }
    }
    units.sort_by(|left, right| {
        left.node
            .cmp(&right.node)
            .then_with(|| left.unit.cmp(&right.unit))
    });
    units
}

/// Every unit across `schedule` that keeps replicated state and currently has fewer assigned
/// replicas than `requested_replicas`, in domain, node, and unit order.
pub fn under_replicated_units(
    schedule: &ClusterSchedule,
    requested_replicas: u32,
) -> Vec<UnderReplicatedUnit> {
    if requested_replicas == 0 {
        return Vec::new();
    }
    let mut units = Vec::new();
    for (domain, scheduled) in &schedule.domains {
        units.extend(domain_under_replicated_units(
            domain,
            scheduled,
            requested_replicas,
        ));
    }
    units
}

/// The committed graphs one node loaded since it started.
///
/// A node loads the graphs of every domain of one committed revision together, so one domain that
/// does not build keeps the node from loading any graph of that revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeGraphs {
    /// The runtime revision whose graphs the node loaded last. Absent until it loads its first
    /// ones: the node runs no graph.
    pub loaded_revision: Option<u64>,
    /// The newest revision whose graphs the node could not load, until it loads the graphs of that
    /// revision or of a later one.
    pub refused: Option<RefusedGraphs>,
}

/// A committed revision whose graphs a node could not load, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RefusedGraphs {
    /// The runtime revision.
    pub revision: u64,
    /// The first domain, in name order, whose entities do not build into a graph on the node.
    pub domain: DomainName,
    /// Why they do not, as the node describes it. It names entities of the domain, never the
    /// records they carry.
    pub reason: String,
}

#[cfg(test)]
mod tests {
    use nonzero_ext::nonzero;

    use super::*;
    use crate::{
        AckMode, CreateDeduplicator, CreateParametrizer, CreateRelay, CreateSchema,
        DeduplicatorName, EntityLabels, ErrorArms, MaterializedRelayState, Model,
        NodeParametrization, NodeSchedule, ParametrizerName, ParametrizerPartitions,
        ProcessorInputs, ProcessorKey, ProcessorOutputs, RelayName, RelayParametrization,
        SchemaFingerprint, SchemaName, UnitKind,
    };

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("fixture cluster node name is valid")
    }

    fn schema_model(name: &str) -> Model {
        Model::Schema(CreateSchema {
            labels: EntityLabels::default(),
            name: SchemaName::parse(name).assured("fixture schema name is valid"),
            fields: Vec::new(),
        })
    }

    fn parametrizer_model(name: &str) -> Model {
        Model::Parametrizer(CreateParametrizer {
            labels: EntityLabels::default(),
            name: ParametrizerName::parse(name).assured("fixture parametrizer name is valid"),
            schema: SchemaName::parse("key").assured("fixture schema name is valid"),
            ttl: "1m".to_string(),
            partitions: ParametrizerPartitions::ONE,
            max_branches: nonzero!(128u64),
        })
    }

    fn relay_model(name: &str, materialized: bool) -> Model {
        Model::Relay(CreateRelay {
            labels: EntityLabels::default(),
            memory_request: None,
            name: RelayName::parse(name).assured("fixture relay name is valid"),
            schema: SchemaName::parse("row").assured("fixture schema name is valid"),
            buffer: nonzero!(64usize),
            parametrization: RelayParametrization::Unparametrized,
            materialized_state: materialized.then_some(MaterializedRelayState::LastByTimestamp),
        })
    }

    fn deduplicator_model(name: &str) -> Model {
        Model::Deduplicator(CreateDeduplicator {
            labels: EntityLabels::default(),
            memory_request: None,
            name: DeduplicatorName::parse(name).assured("fixture deduplicator name is valid"),
            from: ProcessorInputs::new(
                vec![RelayName::parse("raw").assured("fixture relay name is valid")],
                Vec::new(),
            ),
            output_routes: ProcessorOutputs::single(
                RelayName::parse("out").assured("fixture relay name is valid"),
            ),
            parametrized_by: NodeParametrization::Unparametrized,
            deduplicate_on: ProcessorKey {
                schema: SchemaName::parse("key").assured("fixture schema name is valid"),
                inherit: None,
                assignments: Vec::new(),
            },
            max_time: "1m".to_string(),
            mode: AckMode::default(),
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: ErrorArms::default(),
        })
    }

    #[test]
    fn under_replicated_units_includes_only_short_stateful_non_parametrizer_units() {
        let domain = DomainName::parse("orders").assured("fixture domain name is valid");
        let n1 = node("node-1");
        let n2 = node("node-2");
        let fp = SchemaFingerprint::from_digest([1; 32]);

        let mut raw_relay = NodeSchedule::new(relay_model("raw", false), fp);
        raw_relay
            .placement
            .place_unit(Unit::SINGLE, Some(n1.clone()), vec![n1.clone()]);

        let mut latest_relay = NodeSchedule::new(relay_model("latest", true), fp);
        latest_relay
            .placement
            .place_unit(Unit::SINGLE, Some(n1.clone()), vec![n1.clone()]);

        let mut dedup = NodeSchedule::new(deduplicator_model("ledger"), fp);
        dedup
            .placement
            .place_unit(Unit::SINGLE, Some(n1.clone()), vec![n1.clone(), n2.clone()]);

        let mut parametrizer = NodeSchedule::new(parametrizer_model("tenants"), fp);
        parametrizer
            .placement
            .place_unit(Unit::SINGLE, Some(n1.clone()), vec![n1.clone()]);

        let schema = NodeSchedule::new(schema_model("row"), fp);

        let scheduled = ScheduledDomain::new(
            domain.clone(),
            vec![raw_relay, latest_relay, dedup, parametrizer, schema],
            Vec::new(),
        );
        let mut schedule = ClusterSchedule::default();
        schedule.domains.insert(domain.clone(), scheduled);

        assert!(under_replicated_units(&schedule, 0).is_empty());

        let with_one = under_replicated_units(&schedule, 1);
        assert_eq!(
            with_one,
            vec![UnderReplicatedUnit {
                domain: domain.clone(),
                node: NodeRef::new(
                    ModelKind::Relay,
                    RelayName::parse("latest").assured("valid")
                ),
                unit: Unit::SINGLE,
                replicas: 0,
                requested_replicas: 1,
            }]
        );

        let with_two = under_replicated_units(&schedule, 2);
        assert_eq!(with_two.len(), 2);
        assert_eq!(with_two[0].node.kind, ModelKind::Deduplicator);
        assert_eq!(with_two[0].replicas, 1);
        assert_eq!(with_two[0].requested_replicas, 2);
        assert_eq!(with_two[1].node.kind, ModelKind::Relay);
        assert_eq!(with_two[1].node.identifier.as_str(), "latest");
        assert_eq!(with_two[1].unit.kind(), UnitKind::Single);
        assert_eq!(with_two[1].replicas, 0);
        assert_eq!(with_two[1].requested_replicas, 2);
    }
}
