//! Complete cluster statuses through the Python classes.

use meticulous::ResultExt as _;
use nervix_client_host as host;
use nervix_models::{
    ClusterNodeName, ClusterStatus, DomainName, ModelKind, ModelName, NodeGraphs, NodeRef,
    RefusedGraphs, UnderReplicatedUnit, Unit,
};
use pyo3::prelude::*;

/// The status of `node-3`, read after the outcome that carried it is gone.
fn status(
    loaded_revision: Option<u64>,
    refused: Option<RefusedGraphs>,
    under_replicated_units: Vec<UnderReplicatedUnit>,
) -> Option<crate::cluster_status::ClusterStatus> {
    let mut outcome = super::command_reports::completed();
    outcome.cluster_status = Some(Box::new(ClusterStatus {
        node: ClusterNodeName::parse("node-3").assured("the fixture node name is valid"),
        graphs: NodeGraphs {
            loaded_revision,
            refused,
        },
        under_replicated_units,
    }));
    host::Outcome::new(outcome)
        .cluster_status()
        .map(crate::cluster_status::ClusterStatus::new)
}

#[test]
fn a_cluster_status_names_what_the_node_loaded_and_what_it_refused() {
    let refusing = status(
        None,
        Some(RefusedGraphs {
            revision: u64::MAX,
            domain: DomainName::parse("orders").assured("the fixture domain name is valid"),
            reason: "relay 'paid' names no schema".to_string(),
        }),
        vec![
            UnderReplicatedUnit {
                domain: DomainName::parse("orders").assured("the fixture domain name is valid"),
                node: NodeRef::new(
                    ModelKind::Deduplicator,
                    ModelName::parse("ledger").assured("valid fixture model name"),
                ),
                unit: Unit::SINGLE,
                replicas: 0,
                requested_replicas: 1,
            },
            UnderReplicatedUnit {
                domain: DomainName::parse("orders").assured("the fixture domain name is valid"),
                node: NodeRef::new(
                    ModelKind::Relay,
                    ModelName::parse("latest").assured("valid fixture model name"),
                ),
                unit: Unit::partition(3),
                replicas: 1,
                requested_replicas: 2,
            },
        ],
    );
    let running = status(Some(u64::MAX), None, Vec::new());
    super::run_with(
        c"
import json

assert isinstance(refusing, nx.ClusterStatus)
assert refusing.node == 'node-3'
assert refusing.loaded_revision is None
refused = refusing.refused
assert isinstance(refused, nx.RefusedGraphs)
assert (refused.revision, refused.domain) == (2**64 - 1, 'orders')
assert refused.reason == \"relay 'paid' names no schema\"
units = refusing.under_replicated_units
assert len(units) == 2
assert isinstance(units[0], nx.UnderReplicatedUnit)
assert (units[0].domain, units[0].entity_kind, units[0].entity, units[0].unit_kind, units[0].unit_index, units[0].replicas, units[0].requested_replicas) == (
    'orders', 'DEDUPLICATOR', 'ledger', nx.InspectionUnitKind.SINGLE, None, 0, 1
)
assert (units[1].domain, units[1].entity_kind, units[1].entity, units[1].unit_kind, units[1].unit_index, units[1].replicas, units[1].requested_replicas) == (
    'orders', 'RELAY', 'latest', nx.InspectionUnitKind.PARTITION, 3, 1, 2
)
assert json.loads(refusing.json) == {
    'node': 'node-3',
    'graphs': {
        'loaded_revision': None,
        'refused': {
            'revision': 2**64 - 1,
            'domain': 'orders',
            'reason': \"relay 'paid' names no schema\",
        },
    },
    'under_replicated_units': [
        {
            'domain': 'orders',
            'node': {'kind': 'Deduplicator', 'identifier': 'ledger'},
            'unit': 'Single',
            'replicas': 0,
            'requested_replicas': 1,
        },
        {
            'domain': 'orders',
            'node': {'kind': 'Relay', 'identifier': 'latest'},
            'unit': {'Partition': 3},
            'replicas': 1,
            'requested_replicas': 2,
        },
    ],
}
assert running.loaded_revision == 2**64 - 1
assert running.refused is None
assert running.under_replicated_units == []
",
        |py, globals| {
            globals.set_item(
                "refusing",
                refusing.map(|status| Bound::new(py, status)).transpose()?,
            )?;
            globals.set_item(
                "running",
                running.map(|status| Bound::new(py, status)).transpose()?,
            )
        },
    );
}
