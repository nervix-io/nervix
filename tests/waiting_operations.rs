//! Layer: test harness.
//! - **Owns.** Reading the waiting operations of the active domain through `SHOW OPERATIONS`.
//! - **Depends on.** The scenario world and native sessions.
//! - **Must not know.** How an operation waits or ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests own waiting operation witnesses")
)]

use super::*;

const OPERATION_WAIT: Duration = Duration::from_secs(60);

/// The ids `SHOW OPERATIONS` lists for `domain` on the leader.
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
    Ok(ids)
}

#[then(expr = "the only waiting operation id is eventually saved as placeholder {string}")]
async fn then_only_waiting_operation_id_is_saved(world: &mut ScenarioWorld, placeholder: String) {
    let deadline = Instant::now() + OPERATION_WAIT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let listed = waiting_operation_ids(world).await;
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
