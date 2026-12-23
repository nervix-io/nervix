//! Layer: test harness.
//! - **Owns.** Reading the waiting operations of the active domain through `SHOW OPERATIONS`.
//! - **Depends on.** The scenario world, native sessions and the scenario's named clients.
//! - **Must not know.** How an operation waits or ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests own waiting operation witnesses")
)]

use super::*;

const OPERATION_WAIT: Duration = Duration::from_secs(60);

/// The ids of the active domain's operations that `output` of `SHOW OPERATIONS` lists.
fn listed_operation_ids(world: &ScenarioWorld, output: &str) -> Vec<String> {
    let domain = format!("domain={}", world.domain);
    let mut ids = Vec::new();
    for line in output.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() != Some("operation") || !line.contains(&domain) {
            continue;
        }
        let Some(id) = fields.next().and_then(|field| field.strip_prefix("id=")) else {
            continue;
        };
        ids.push(id.to_string());
    }
    ids
}

/// The ids `SHOW OPERATIONS` lists for the active domain on the leader.
async fn waiting_operation_ids(world: &ScenarioWorld) -> Result<Vec<String>, String> {
    let leader = running_leader_node(world).await;
    let mut session = world
        .cluster()
        .open_session(&leader, &world.domain)
        .await
        .map_err(|error| error.to_string())?;
    let routes = world.cluster().leader_routes();
    let output = run_command_on_held_session(&routes, &mut session, "SHOW OPERATIONS;")
        .await?
        .output()?;
    Ok(listed_operation_ids(world, &output))
}

/// The ids `SHOW OPERATIONS` lists for the active domain to the named client, which is connected to
/// the leader and reaches a cluster of real server processes as well.
async fn waiting_operation_ids_client_sees(
    world: &ScenarioWorld,
    client: &str,
) -> Result<Vec<String>, String> {
    let client = world
        .transaction_clients
        .get(client)
        .unwrap_or_else(|| panic!("client {client:?} must be connected"));
    let outcome = client
        .execute("SHOW OPERATIONS;")
        .await
        .map_err(|error| format!("{error:#}"))?;
    if !outcome.succeeded() {
        return Err(outcome.message);
    }
    Ok(listed_operation_ids(world, &outcome.message))
}

#[then(expr = "the only waiting operation id is eventually saved as placeholder {string}")]
async fn then_only_waiting_operation_id_is_saved(world: &mut ScenarioWorld, placeholder: String) {
    save_only_waiting_operation_id(world, None, placeholder).await;
}

#[then(
    expr = "the only waiting operation id client {string} sees is eventually saved as placeholder \
            {string}"
)]
async fn then_only_waiting_operation_id_client_sees_is_saved(
    world: &mut ScenarioWorld,
    client: String,
    placeholder: String,
) {
    let client = expand_placeholders(world, &client);
    save_only_waiting_operation_id(world, Some(client), placeholder).await;
}

/// Waits until exactly one operation of the active domain is listed, to the named client or, without
/// one, to a session of its own on the leader, and saves its id.
async fn save_only_waiting_operation_id(
    world: &mut ScenarioWorld,
    client: Option<String>,
    placeholder: String,
) {
    let deadline = Instant::now() + OPERATION_WAIT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let listed = match &client {
            Some(client) => waiting_operation_ids_client_sees(world, client).await,
            None => waiting_operation_ids(world).await,
        };
        if let Ok(ids) = &listed
            && let [id] = ids.as_slice()
        {
            world.placeholders.insert(placeholder, id.clone());
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the active domain never listed exactly one waiting operation, last: {listed:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}
