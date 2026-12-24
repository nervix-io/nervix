//! The Ruby projection of a cluster status of a node that runs its graphs and of one that runs none.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Fixture statuses, and the Ruby checks that read every fact of them.
//! - **Depends on.** The production status classes, the host view and the vocabulary's status.
//! - **Must not know.** How a node loads its graphs, or how a status travels.

use magnus::{Error, Ruby, function, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_host as host;
use nervix_models::{ClusterNodeName, ClusterStatus, DomainName, NodeGraphs, RefusedGraphs};

/// The status of `node-3`, read after the outcome that carried it is gone.
fn status(graphs: NodeGraphs) -> crate::cluster_status::ClusterStatus {
    let mut outcome = super::command_reports::reported_nothing();
    outcome.cluster_status = Some(Box::new(ClusterStatus {
        node: ClusterNodeName::parse("node-3").assured("the fixture node name is valid"),
        graphs,
    }));
    let status = host::Outcome::new(outcome)
        .cluster_status()
        .assured("the fixture's outcome carries a cluster status");
    crate::cluster_status::ClusterStatus::new(status)
}

fn refusing() -> crate::cluster_status::ClusterStatus {
    status(NodeGraphs {
        loaded_revision: None,
        refused: Some(RefusedGraphs {
            revision: u64::MAX,
            domain: DomainName::parse("orders").assured("the fixture domain name is valid"),
            reason: "relay 'paid' names no schema".to_string(),
        }),
    })
}

fn running() -> crate::cluster_status::ClusterStatus {
    status(NodeGraphs {
        loaded_revision: Some(u64::MAX),
        refused: None,
    })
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
json = %q({"node":"node-3","graphs":{"loaded_revision":null,"refused":{"revision":18446744073709551615,"domain":"orders","reason":"relay 'paid' names no schema"}}})
raise 'the lossless projection' unless refusing.json == json
running = RubyClusterStatusFixture.running
raise 'a node that runs its graphs' unless [running.loaded_revision, running.refused] == [2**64 - 1, nil]
"#,
    )?;
    Ok(())
}
