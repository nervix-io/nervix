//! Public Cucumber steps for cluster user directory and account inspection.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Multi-login, multi-domain, attached-transaction, completion, and typed refusal
//!   verification for `SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER`, and `SHOW CREATE USER`.
//! - **Depends on.** The public native session client and scenario cluster.
//! - **Must not know.** Password storage or consensus internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes cluster user directory behavior through public client sessions"
    )
)]

use cucumber::{gherkin::Step, then, when};
use nervix_client_core::{
    Client, CommandDisposition, CommandOutcome, UserInspection, UserInspectionRefusal,
};
use nervix_models::DomainName;

use crate::{
    ScenarioWorld, client_connect_options, current_leader_node, docstring, expand_placeholders,
};

async fn open_user_session(
    world: &ScenarioWorld,
    node: &str,
    user: &str,
    password: &str,
    domain: Option<&str>,
) -> anyhow::Result<Client> {
    let uri = world.cluster().grpc_uri(node)?;
    let options = client_connect_options(&uri)?.with_basic_auth(user, password);
    let selected = domain
        .filter(|value| !value.is_empty())
        .map(DomainName::parse)
        .transpose()
        .map_err(|error| anyhow::anyhow!("invalid domain name: {error:?}"))?;
    Client::connect_with_options(&uri, selected, options)
        .await
        .map_err(|error| anyhow::anyhow!("connect as {user} to {node}: {error:#}"))
}

#[when(
    expr = "user {string} with password {string} runs this Plexus command on node {string} in \
            domain {string}"
)]
async fn user_runs_command_in_domain(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    node: String,
    domain: String,
    #[step] step: &Step,
) -> anyhow::Result<()> {
    let node = expand_placeholders(world, &node);
    let domain = expand_placeholders(world, &domain);
    let command = expand_placeholders(world, docstring(step));
    let client = open_user_session(
        world,
        &node,
        &user,
        &password,
        (!domain.is_empty()).then_some(domain.as_str()),
    )
    .await?;
    let outcome = client
        .execute(&command)
        .await
        .map_err(|error| anyhow::anyhow!("execute {command} as {user} on {node}: {error:#}"))?;
    world.last_command_output = Some(outcome.message.clone());
    world.last_client_outcome = Some(outcome);
    Ok(())
}

#[then(expr = "the last user inspection failed with refusal {string}")]
fn last_user_inspection_refused(world: &mut ScenarioWorld, expected: String) {
    let outcome = world
        .last_client_outcome
        .as_ref()
        .expect("a command outcome was recorded");
    assert_eq!(
        outcome.disposition,
        CommandDisposition::Failed,
        "expected Failed disposition, got {:?}: {}",
        outcome.disposition,
        outcome.message
    );
    let inspection = outcome
        .user_inspection
        .as_deref()
        .expect("a user inspection refusal carries typed user_inspection");
    let UserInspection::Refused(refused) = inspection else {
        panic!("expected UserInspection::Refused, got {inspection:?}");
    };
    let expected = match expected.as_str() {
        "invalid_limit" => UserInspectionRefusal::InvalidLimit,
        "user_not_found" => UserInspectionRefusal::UserNotFound,
        "reply_too_large" => UserInspectionRefusal::ReplyTooLarge,
        other => panic!("unexpected refusal name {other}"),
    };
    assert_eq!(refused.reason, expected, "message: {}", outcome.message);
}

#[then(
    expr = "user inspection reads work beside an attached transaction in domain {string} without \
            advancing its position"
)]
async fn user_reads_beside_attached_transaction(
    world: &mut ScenarioWorld,
    domain: String,
) -> anyhow::Result<()> {
    let domain = expand_placeholders(world, &domain);
    let leader = current_leader_node(world).await;
    let client = open_user_session(
        world,
        &leader,
        "default",
        "nervix-test-password",
        Some(&domain),
    )
    .await?;
    let begun = client
        .execute("BEGIN;")
        .await
        .map_err(|error| anyhow::anyhow!("BEGIN failed: {error:#}"))?;
    assert!(begun.succeeded(), "BEGIN failed: {}", begun.message);
    let queued = client
        .execute("CREATE SCHEMA tx_keep ( id I64 );")
        .await
        .map_err(|error| anyhow::anyhow!("queue schema failed: {error:#}"))?;
    assert!(
        queued.succeeded(),
        "queue schema failed: {}",
        queued.message
    );
    let position_before = queued
        .transaction
        .as_ref()
        .expect("transaction status attached")
        .accepted_operations();
    assert_eq!(position_before.accepted_operations(), 1);

    for statement in [
        "SHOW USERS FORMAT JSON;",
        "SHOW CURRENT USER FORMAT JSON;",
        "DESCRIBE USER sam FORMAT JSON;",
        "SHOW CREATE USER sam FORMAT JSON;",
    ] {
        let outcome: CommandOutcome = client
            .execute(statement)
            .await
            .map_err(|error| anyhow::anyhow!("{statement} beside tx failed: {error:#}"))?;
        assert!(
            outcome.succeeded(),
            "{statement} beside tx failed: {}",
            outcome.message
        );
        assert!(
            outcome.user_inspection.is_some(),
            "{statement} must carry typed user_inspection"
        );
        let status = outcome
            .transaction
            .as_ref()
            .expect("attached transaction remains reported");
        assert_eq!(
            status.accepted_operations(),
            position_before,
            "{statement} must never append a transaction step"
        );
        assert_eq!(
            status.domain().as_str(),
            domain,
            "{statement} must never alter the active domain"
        );
    }

    let committed = client
        .execute("COMMIT;")
        .await
        .map_err(|error| anyhow::anyhow!("COMMIT failed: {error:#}"))?;
    assert!(
        committed.succeeded(),
        "COMMIT after user reads failed: {}",
        committed.message
    );
    Ok(())
}

#[then(expr = "completion without a domain on node {string} for {string} suggests {string}")]
async fn completion_without_domain_suggests(
    world: &mut ScenarioWorld,
    node: String,
    input: String,
    expected: String,
) -> anyhow::Result<()> {
    let node = expand_placeholders(world, &node);
    let client = open_user_session(world, &node, "default", "nervix-test-password", None).await?;
    let page = client
        .suggest(&input, input.len(), 50, None)
        .await
        .map_err(|error| anyhow::anyhow!("suggest for {input:?} failed: {error:#}"))?;
    let values: Vec<_> = page.suggestions.into_iter().map(|s| s.value).collect();
    for item in expected.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        assert!(
            values.iter().any(|value| value == item),
            "expected suggestion {item:?} for {input:?}, got {values:?}"
        );
    }
    Ok(())
}
