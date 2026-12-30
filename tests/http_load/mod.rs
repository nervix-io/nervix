//! Steps that keep HTTP traffic going beside the steps that follow them.
//!
//! Layer: test harness.
//! - **Owns.** Starting the one load a scenario has against a node of an in-process cluster, a
//!   member of a real-process cluster or a single server process, waiting for what its endpoint
//!   admits, and ending it with the number of payloads the endpoint admitted.
//! - **Depends on.** The load generator, the scenario world and the clusters' addresses.
//! - **Must not know.** What a graph makes of the payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests own the traffic they put a graph under")
)]

use cucumber::{gherkin::Step, then, when};

use crate::{
    ScenarioWorld,
    common::{http_intake::HttpIntake, http_load::HttpLoad},
    docstring, expand_placeholders,
};

/// The one load of a scenario.
#[derive(Debug)]
pub(crate) enum ScenarioHttpLoad {
    /// It posts one payload after another.
    Running(HttpLoad),
    /// A step ended it, and its endpoint had admitted every payload it posted.
    Ended { admitted: u64 },
}

/// The payload templates a step lists, one per line.
fn payload_templates(world: &ScenarioWorld, step: &Step) -> Vec<String> {
    let mut templates = Vec::new();
    for line in expand_placeholders(world, docstring(step)).lines() {
        let line = line.trim();
        if !line.is_empty() {
            templates.push(line.to_string());
        }
    }
    templates
}

fn keep_load(world: &mut ScenarioWorld, started: std::io::Result<HttpLoad>) {
    let load = started.unwrap_or_else(|error| panic!("failed to start the HTTP load: {error}"));
    assert!(
        world.http_load.is_none(),
        "a scenario starts at most one HTTP load"
    );
    world.http_load = Some(ScenarioHttpLoad::Running(load));
}

fn running_load(world: &mut ScenarioWorld) -> &mut HttpLoad {
    match &mut world.http_load {
        Some(ScenarioHttpLoad::Running(load)) => load,
        Some(ScenarioHttpLoad::Ended { .. }) => panic!("a preceding step ended the HTTP load"),
        None => panic!("a preceding step starts the HTTP load"),
    }
}

/// Posts to one node of an in-process cluster.
#[when(expr = "HTTP load on node {string} begins at id {int} with host {string} path {string}")]
fn when_http_load_on_node_begins(
    world: &mut ScenarioWorld,
    node: String,
    first_id: u64,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let templates = payload_templates(world, step);
    let uri = world
        .cluster()
        .http_uri(&node, &path)
        .unwrap_or_else(|error| panic!("node {node:?} serves no HTTP endpoint: {error}"));
    let intake = HttpIntake::Admitting { uri, host };
    keep_load(world, HttpLoad::start(intake, first_id, templates));
}

/// Posts to one member of a real-process cluster.
#[when(
    expr = "HTTP load on server process node {string} begins at id {int} with host {string} path \
            {string}"
)]
fn when_http_load_on_server_process_node_begins(
    world: &mut ScenarioWorld,
    node: String,
    first_id: u64,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let templates = payload_templates(world, step);
    let uri = world
        .server_process_cluster
        .as_ref()
        .expect("a preceding step started a real-process cluster")
        .http_uri(&node, &path)
        .unwrap_or_else(|error| panic!("the HTTP load has no node to post to: {error}"));
    let intake = HttpIntake::Admitting { uri, host };
    keep_load(world, HttpLoad::start(intake, first_id, templates));
}

/// Posts to an endpoint of one member of a real-process cluster that answers once the graph has
/// completed a payload. Every payload this load counts has therefore changed all it changes.
#[when(
    expr = "acknowledged HTTP load on server process node {string} begins at id {int} with host \
            {string} path {string}"
)]
fn when_acknowledged_http_load_on_server_process_node_begins(
    world: &mut ScenarioWorld,
    node: String,
    first_id: u64,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let templates = payload_templates(world, step);
    let intake = world
        .server_process_cluster
        .as_ref()
        .expect("a preceding step started a real-process cluster")
        .acknowledging_intake(&node, &host, &path)
        .unwrap_or_else(|error| panic!("the HTTP load has no node to post to: {error}"));
    keep_load(world, HttpLoad::start(intake, first_id, templates));
}

/// Posts to a single server process.
#[when(
    expr = "HTTP load against the server process begins at id {int} with host {string} path \
            {string}"
)]
fn when_http_load_against_server_process_begins(
    world: &mut ScenarioWorld,
    first_id: u64,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let templates = payload_templates(world, step);
    let uri = world
        .server_process
        .as_ref()
        .expect("a nervix-server process must be started first")
        .http_uri(&path);
    let intake = HttpIntake::Admitting { uri, host };
    keep_load(world, HttpLoad::start(intake, first_id, templates));
}

#[then(expr = "the HTTP load admits at least {int} payloads")]
async fn then_http_load_admits_at_least(world: &mut ScenarioWorld, expected: u64) {
    running_load(world)
        .wait_for_admissions(expected)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

/// Shows that the graph still takes its input, whatever the scenario did since the load began.
#[then(expr = "the HTTP load admits {int} more payloads")]
async fn then_http_load_admits_more(world: &mut ScenarioWorld, more: u64) {
    running_load(world)
        .wait_for_more_admissions(more)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

/// Keeps how far the load came by now, for a scenario that says what must survive from here on.
#[then(expr = "the number of payloads the HTTP load got admitted is saved as placeholder {string}")]
fn then_admitted_payloads_are_saved(world: &mut ScenarioWorld, placeholder: String) {
    let admitted = running_load(world).admitted();
    world.placeholders.insert(placeholder, admitted.to_string());
}

/// Ends the load between two payloads, so its endpoint admitted every payload it posted.
#[when("the HTTP load ends")]
async fn when_http_load_ends(world: &mut ScenarioWorld) {
    let Some(ScenarioHttpLoad::Running(load)) = world.http_load.take() else {
        panic!("a preceding step starts the HTTP load, and this one ends it once");
    };
    let admitted = load.end().await.unwrap_or_else(|error| panic!("{error}"));
    world.http_load = Some(ScenarioHttpLoad::Ended { admitted });
}

impl ScenarioWorld {
    /// Whether the scenario's load still posts payloads.
    pub(crate) fn http_load_goes_on(&self) -> bool {
        matches!(self.http_load, Some(ScenarioHttpLoad::Running(_)))
    }

    /// How many payloads the scenario's load got admitted before a step ended it.
    pub(crate) fn admitted_by_ended_http_load(&self) -> u64 {
        match &self.http_load {
            Some(ScenarioHttpLoad::Ended { admitted }) => *admitted,
            Some(ScenarioHttpLoad::Running(_)) => {
                panic!("the HTTP load still posts payloads; a preceding step ends it")
            }
            None => panic!("a preceding step starts the HTTP load, and another one ends it"),
        }
    }
}
