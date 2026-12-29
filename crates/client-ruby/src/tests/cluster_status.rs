//! The Ruby projection of a cluster status of a node that runs its graphs and of one that runs none.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Fixture statuses, and the Ruby checks that read every fact of them.
//! - **Depends on.** The production status classes, the host view and the vocabulary's status.
//! - **Must not know.** How a node loads its graphs, or how a status travels.

use magnus::{Error, Ruby, function, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_host as host;
use nervix_models::{
    ClusterNodeName, ClusterStatus, DomainName, ModelKind, ModelName, NodeGraphs, NodeRef,
    RefusedGraphs, UnderReplicatedUnit, Unit,
};

/// The status of `node-3`, read after the outcome that carried it is gone.
fn status(
    graphs: NodeGraphs,
    under_replicated_units: Vec<UnderReplicatedUnit>,
) -> crate::cluster_status::ClusterStatus {
    let mut outcome = super::command_reports::reported_nothing();
    outcome.cluster_status = Some(Box::new(ClusterStatus {
        node: ClusterNodeName::parse("node-3").assured("the fixture node name is valid"),
        graphs,
        under_replicated_units,
    }));
    let status = host::Outcome::new(outcome)
        .cluster_status()
        .assured("the fixture's outcome carries a cluster status");
    crate::cluster_status::ClusterStatus::new(status)
}

fn refusing() -> crate::cluster_status::ClusterStatus {
    status(
        NodeGraphs {
            loaded_revision: None,
            refused: Some(RefusedGraphs {
                revision: u64::MAX,
                domain: DomainName::parse("orders").assured("the fixture domain name is valid"),
                reason: "relay 'paid' names no schema".to_string(),
            }),
        },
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
    )
}

fn running() -> crate::cluster_status::ClusterStatus {
    status(
        NodeGraphs {
            loaded_revision: Some(u64::MAX),
            refused: None,
        },
        Vec::new(),
    )
}

pub(super) fn check(ruby: &Ruby) -> Result<(), Error> {
    let fixture = ruby.define_module("RubyClusterStatusFixture")?;
    fixture.define_singleton_method("refusing", function!(refusing, 0))?;
    fixture.define_singleton_method("running", function!(running, 0))?;
    ruby.eval::<magnus::Value>(
        r#"
nx = Nervix::Client
refusing = RubyClusterStatusFixture.refusing
raise 'the status class' unless refusing.is_a?(nx::ClusterStatus)
raise 'a node without graphs' unless [refusing.node, refusing.loaded_revision] == ['node-3', nil]
refused = refusing.refused
raise 'the refusal class' unless refused.is_a?(nx::RefusedGraphs)
expected = [2**64 - 1, 'orders', "relay 'paid' names no schema"]
raise 'every fact of the refusal' unless [refused.revision, refused.domain, refused.reason] == expected
units = refusing.under_replicated_units
raise 'under-replicated count' unless units.length == 2
raise 'under-replicated class' unless units[0].is_a?(nx::UnderReplicatedUnit)
raise 'first under-replicated unit' unless [units[0].domain, units[0].entity_kind, units[0].entity, units[0].unit_kind, units[0].unit_index, units[0].replicas, units[0].requested_replicas] == ['orders', 'DEDUPLICATOR', 'ledger', nx::InspectionUnitKind::SINGLE, nil, 0, 1]
raise 'second under-replicated unit' unless [units[1].domain, units[1].entity_kind, units[1].entity, units[1].unit_kind, units[1].unit_index, units[1].replicas, units[1].requested_replicas] == ['orders', 'RELAY', 'latest', nx::InspectionUnitKind::PARTITION, 3, 1, 2]
json = %q({"node":"node-3","graphs":{"loaded_revision":null,"refused":{"revision":18446744073709551615,"domain":"orders","reason":"relay 'paid' names no schema"}},"under_replicated_units":[{"domain":"orders","node":{"kind":"Deduplicator","identifier":"ledger"},"unit":"Single","replicas":0,"requested_replicas":1},{"domain":"orders","node":{"kind":"Relay","identifier":"latest"},"unit":{"Partition":3},"replicas":1,"requested_replicas":2}]})
raise 'the lossless projection' unless refusing.json == json
running = RubyClusterStatusFixture.running
raise 'a node that runs its graphs' unless [running.loaded_revision, running.refused, running.under_replicated_units] == [2**64 - 1, nil, []]
"#,
    )?;
    Ok(())
}
