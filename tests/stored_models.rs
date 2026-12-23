//! Data a stopped node holds that a server with other validation rules committed.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Replacing one committed Model in a stopped node's database with the one a `CREATE`
//!   statement describes. No statement commits a graph its own version refuses, so this is how a
//!   scenario starts a node from data that an older or a newer version could have written.
//! - **Depends on.** The scenario world, the cluster harness and the public Plexus grammar.
//! - **Must not know.** How consensus keys or encodes a domain's Models, or what a graph refuses.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "prepares the committed Models of a stopped scenario node"
    )
)]

use std::convert::Infallible;

use cucumber::{gherkin::Step, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::ConsensusTestProbe;
use nervix_models::{DomainName, DomainSchedule, Model, RequestedResourceVersion, Statement};
use nervix_plexus::client_statement::{ClientStatement, parse_client_statements};

use crate::{
    ScenarioWorld, common::runner_offload::off_the_runner, docstring, expand_placeholders,
};

/// The Models the `CREATE` statements of `source` describe. A definition that binds a resource
/// would need a version only a running cluster resolves, so none may bind one.
fn described_models(source: &str) -> Vec<Model> {
    let statements = parse_client_statements(source)
        .unwrap_or_else(|error| panic!("'{source}' is not Plexus: {error:?}"));
    let mut models = Vec::with_capacity(statements.len());
    for statement in statements {
        let ClientStatement::Server(Statement::Create(create)) = statement else {
            panic!("a stored definition is described by a CREATE statement: {source}");
        };
        let model = create
            .body
            .try_map_resource_versions(|resource, _: RequestedResourceVersion| {
                panic!("a stored definition binds no resource, and this one binds '{resource}'")
            })
            .unwrap_or_else(|error: Infallible| match error {});
        models.push(model);
    }
    models
}

/// Puts each of `models` in place of the stored Model of the same kind and name.
fn replace_models(schedule: &mut DomainSchedule, models: Vec<Model>) {
    for model in models {
        let node = model.node_ref();
        let Some(scheduled) = schedule.nodes.get_mut(&node) else {
            panic!("the stored Models of the domain define no {node:?} to replace");
        };
        scheduled.config = Box::new(model);
    }
}

#[when(expr = "the data of stopped node {string} defines these in domain {string} instead")]
async fn when_stopped_node_data_defines(
    world: &mut ScenarioWorld,
    node_id: String,
    domain: String,
    #[step] step: &Step,
) {
    let node_id = expand_placeholders(world, &node_id);
    let domain = DomainName::parse(&expand_placeholders(world, &domain))
        .assured("the scenario names a valid domain");
    let models = described_models(&expand_placeholders(world, docstring(step)));
    world
        .cluster()
        .rewrite_stopped_domain_models(&node_id, domain, move |schedule| {
            replace_models(schedule, models);
        })
        .await
        .expect("the committed Models of a stopped node can be rewritten");
}

#[when(
    expr = "the data of exited server process node {string} defines these in domain {string} \
            instead"
)]
async fn when_exited_process_data_defines(
    world: &mut ScenarioWorld,
    node_id: String,
    domain: String,
    #[step] step: &Step,
) {
    let node_id = expand_placeholders(world, &node_id);
    let domain = DomainName::parse(&expand_placeholders(world, &domain))
        .assured("the scenario names a valid domain");
    let models = described_models(&expand_placeholders(world, docstring(step)));
    let consensus = world
        .server_process_cluster
        .as_ref()
        .verified("the preceding step started a server process cluster")
        .exited_consensus_database(&node_id)
        .unwrap_or_else(|error| panic!("the database of '{node_id}' cannot be edited: {error}"));
    off_the_runner(move || {
        ConsensusTestProbe::rewrite_stopped_domain_models(&consensus, &domain, |schedule| {
            replace_models(schedule, models);
        })
    })
    .await
    .expect("the committed Models of an exited server can be rewritten");
}
