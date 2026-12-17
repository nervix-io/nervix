//! The cluster's continuation secret, looked for where it must never appear.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Saving each generation of the secret every node applied, and looking for every
//!   spelling of each saved secret in command output, metrics and backup archives.
//! - **Depends on.** Each node's consensus observer, the last command output, the nodes'
//!   observability endpoints and the backup steps' archive paths.
//! - **Must not know.** How a continuation is sealed or the keys derived from the secret.

use std::time::Duration;

use base64::Engine as _;
use cucumber::then;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::CONTINUATION_SECRET_LEN;

use crate::{ScenarioWorld, backup::archive_path, common::cluster::node_name};

/// How long every node has to apply a committed secret: generous for a loaded host, since a
/// healthy cluster applies it within its commit latency.
const APPLY_WAIT: Duration = Duration::from_secs(60);

/// Every spelling of `secret` a leak could take: its raw bytes, hexadecimal in either case,
/// base64 in either alphabet with and without padding, and the decimal lists Rust's `Debug` and
/// JSON print.
fn spellings(secret: &[u8; CONTINUATION_SECRET_LEN]) -> Vec<Vec<u8>> {
    let lower: String = secret.iter().map(|byte| format!("{byte:02x}")).collect();
    let upper = lower.to_uppercase();
    let decimals: Vec<String> = secret.iter().map(u8::to_string).collect();
    vec![
        secret.to_vec(),
        lower.into_bytes(),
        upper.into_bytes(),
        base64::engine::general_purpose::STANDARD
            .encode(secret)
            .into_bytes(),
        base64::engine::general_purpose::STANDARD_NO_PAD
            .encode(secret)
            .into_bytes(),
        base64::engine::general_purpose::URL_SAFE
            .encode(secret)
            .into_bytes(),
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(secret)
            .into_bytes(),
        decimals.join(", ").into_bytes(),
        decimals.join(",").into_bytes(),
    ]
}

/// Fails when `shown` holds any spelling of a secret the scenario saved, naming `what` showed it.
fn assert_shows_no_secret(world: &ScenarioWorld, shown: &[u8], what: &str) {
    let secrets = &world.inspection_observations.continuation_secrets;
    assert!(
        !secrets.is_empty(),
        "a prior step saved the cluster's continuation secrets"
    );
    for (generation, secret) in secrets {
        for spelling in spellings(secret) {
            assert!(
                !shown
                    .windows(spelling.len())
                    .any(|window| window == spelling.as_slice()),
                "{what} shows continuation secret generation {generation}"
            );
        }
    }
}

#[then(expr = "every node eventually applies the same continuation secret under generation {int}")]
async fn every_node_applies_the_secret(world: &mut ScenarioWorld, generation: u64) {
    let deadline = nervix_primitives::time::Instant::now()
        .checked_add(APPLY_WAIT)
        .assured("a scenario wait fits a monotonic instant");
    let mut applied: Option<[u8; CONTINUATION_SECRET_LEN]> = None;
    for node_id in world.cluster().node_ids() {
        let observer = world
            .fault_injection
            .consensus_observer(&node_name(&node_id));
        // Subscribed before the first read, so an apply between the read and the wait wakes it.
        let mut applies = observer.subscribe_applied();
        let secret = loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(secret) = observer.continuation_secret()
                && secret.generation().get() == generation
            {
                break secret.bytes_for_tests();
            }
            let applied_more =
                nervix_primitives::time::timeout_at(deadline, applies.changed()).await;
            assert!(
                matches!(applied_more, Ok(Ok(()))),
                "node {node_id} applies continuation secret generation {generation} within \
                 {APPLY_WAIT:?}"
            );
        };
        match &applied {
            Some(first) => assert!(
                *first == secret,
                "node {node_id} applies the secret every other node applied under generation \
                 {generation}"
            ),
            None => applied = Some(secret),
        }
    }
    let secret = applied.assured("a started cluster has at least one node");
    world
        .inspection_observations
        .continuation_secrets
        .insert(generation, secret);
}

#[then("the last command output shows no continuation secret")]
fn last_output_shows_no_secret(world: &mut ScenarioWorld) {
    let output = world
        .last_command_output
        .clone()
        .verified("a prior step of the scenario executed a command");
    assert_shows_no_secret(world, output.as_bytes(), "the last command output");
}

#[then("no node's metrics show a continuation secret")]
async fn metrics_show_no_secret(world: &mut ScenarioWorld) {
    for node_id in world.cluster().node_ids() {
        let metrics = world
            .cluster()
            .observability_metrics_text(&node_id)
            .await
            .assured("the node's observability endpoint answers");
        assert!(
            !metrics.is_empty(),
            "node {node_id} reports metrics to look in"
        );
        assert_shows_no_secret(
            world,
            metrics.as_bytes(),
            &format!("node {node_id}'s metrics"),
        );
    }
}

#[then(expr = "backup archive {string} shows no continuation secret")]
async fn archive_shows_no_secret(world: &mut ScenarioWorld, name: String) {
    let path = archive_path(world, &name);
    let archive = tokio::fs::read(&path)
        .await
        .verified("the backup step before this one wrote the archive");
    assert!(!archive.is_empty(), "archive {name} holds a backup");
    assert_shows_no_secret(world, &archive, &format!("backup archive {name}"));
}
