//! Complete cluster statuses through the Python classes.

use meticulous::ResultExt as _;
use nervix_client_host as host;
use nervix_models::{ClusterNodeName, ClusterStatus, DomainName, NodeGraphs, RefusedGraphs};
use pyo3::prelude::*;

/// The status of `node-3`, read after the outcome that carried it is gone.
fn status(
    loaded_revision: Option<u64>,
    refused: Option<RefusedGraphs>,
) -> Option<crate::cluster_status::ClusterStatus> {
    let mut outcome = super::command_reports::completed();
    outcome.cluster_status = Some(Box::new(ClusterStatus {
        node: ClusterNodeName::parse("node-3").assured("the fixture node name is valid"),
        graphs: NodeGraphs {
            loaded_revision,
            refused,
        },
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
    );
    let running = status(Some(u64::MAX), None);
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
}
assert running.loaded_revision == 2**64 - 1
assert running.refused is None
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
