//! Steps that keep HTTP traffic going beside the steps that follow them.
//!
//! Layer: test harness.
//! - **Owns.** Starting the one load a scenario has against its server process, and waiting for
//!   what its endpoint admits.
//! - **Depends on.** The load generator, the scenario world and the server process's address.
//! - **Must not know.** What a graph makes of the payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests own the traffic they put a graph under")
)]

use cucumber::{gherkin::Step, then, when};

use crate::{ScenarioWorld, docstring, expand_placeholders};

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
    assert!(
        world.http_load.is_none(),
        "a scenario starts at most one server process HTTP load"
    );
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let payload_templates = expand_placeholders(world, docstring(step))
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    let load = world
        .server_process
        .as_ref()
        .expect("a nervix-server process must be started first")
        .start_http_load(&host, &path, first_id, payload_templates)
        .unwrap_or_else(|error| panic!("failed to start server process HTTP load: {error}"));
    world.http_load = Some(load);
}

#[then(expr = "the server process load admits at least {int} payloads")]
async fn then_server_process_load_admits_at_least(world: &mut ScenarioWorld, expected: u64) {
    world
        .http_load
        .as_mut()
        .expect("server process HTTP load must be started first")
        .wait_for_admissions(expected)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}
