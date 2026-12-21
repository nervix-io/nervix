//! Layer: harness.
//! Owns: bounded public assertions for inferencer state summaries.
//! Depends on: the scenario cluster and its public command transport.
//! Must not know: runtime tensor owners or interconnect implementation details.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "observes inferencers through public sessions")
)]

use std::time::Duration;

use cucumber::{gherkin::Step, then};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::task::consume_budget;

use crate::{
    ScenarioWorld, common::phase_deadline::PhaseDeadline, docstring, expand_placeholders,
    run_plexus_commands_on_node, running_leader_node,
};

/// Waits until the leader's `DESCRIBE INFERENCER` contains the step's text, which may name saved
/// placeholders, and keeps the output it last read for later assertions. The leader is the one the
/// running nodes agree on, so the step also reads after a node stopped. A description that fails
/// is read again until the wait ends, and the failure is reported then.
#[then(expr = "within {string} DESCRIBE INFERENCER {string} on the leader node contains")]
async fn inferencer_description_contains(
    world: &mut ScenarioWorld,
    within: String,
    inferencer: String,
    #[step] step: &Step,
) {
    let duration = nervix_models::parse_duration_text(&within)
        .assured("the scenario declares a valid duration");
    let deadline = PhaseDeadline::after(duration);
    let inferencer = expand_placeholders(world, &inferencer);
    let expected = expand_placeholders(world, docstring(step));
    let expected = expected.trim();
    let command = format!("DESCRIBE INFERENCER {inferencer};");
    let mut last = String::new();
    while !deadline.has_passed() {
        consume_budget().await;
        let leader = running_leader_node(world).await;
        match run_plexus_commands_on_node(world, &leader, &command).await {
            Ok(output) => {
                if output.contains(expected) {
                    world.last_command_output = Some(output);
                    return;
                }
                last = output;
            }
            Err(error) => last = error,
        }
        deadline.pause(Duration::from_millis(50)).await;
    }
    panic!("DESCRIBE INFERENCER {inferencer} on the leader did not contain {expected}: {last}");
}

#[then(
    expr = "within {string} node {string} describes inferencer {string} with {int} branches and \
            {int} state bytes and {int} replicas"
)]
async fn inferencer_state_summary(
    world: &mut ScenarioWorld,
    within: String,
    node: String,
    inferencer: String,
    branches: u64,
    bytes: u64,
    replicas: usize,
) {
    let duration = nervix_models::parse_duration_text(&within)
        .assured("the scenario declares a valid duration");
    let deadline = PhaseDeadline::after(duration);
    let node = expand_placeholders(world, &node);
    let inferencer = expand_placeholders(world, &inferencer);
    let command = format!("DESCRIBE INFERENCER {inferencer};");
    let expected_branches = format!("branches: {branches}");
    let expected_bytes = format!("state bytes: {bytes}");
    let mut last = String::new();
    while !deadline.has_passed() {
        consume_budget().await;
        match run_plexus_commands_on_node(world, &node, &command).await {
            Ok(output) => {
                let has_branches = output.lines().any(|line| line.trim() == expected_branches);
                let has_bytes = output.lines().any(|line| line.trim() == expected_bytes);
                let progress = has_positive_revision(&output, "published revision: ")
                    && has_positive_revision(&output, "persisted revision: ");
                let mut replica_count = 0;
                let mut replicas_ready = true;
                for line in output.lines() {
                    let Some(replica) = line.trim().strip_prefix("replica ") else {
                        continue;
                    };
                    let Some((_, revision)) = replica.split_once(" replicated revision: ") else {
                        continue;
                    };
                    replica_count += 1;
                    let Ok(revision) = revision.parse::<u64>() else {
                        replicas_ready = false;
                        continue;
                    };
                    replicas_ready &= revision > 0;
                }
                replicas_ready &= replica_count == replicas;
                if has_branches && has_bytes && progress && replicas_ready {
                    world.last_command_output = Some(output);
                    return;
                }
                last = output;
            }
            Err(error) => last = error,
        }
        deadline.pause(Duration::from_millis(50)).await;
    }
    panic!(
        "inferencer summary on {node} did not report {branches} branches / {bytes} bytes / \
         {replicas} replicas with progress: {last}"
    );
}

#[then(
    expr = "within {string} every node describes inferencer {string} with {int} branches and \
            {int} state bytes and {int} replicas"
)]
async fn every_node_describes_inferencer(
    world: &mut ScenarioWorld,
    within: String,
    inferencer: String,
    branches: u64,
    bytes: u64,
    replicas: usize,
) {
    let nodes = world.cluster().node_ids();
    for node in nodes {
        consume_budget().await;
        inferencer_state_summary(
            world,
            within.clone(),
            node,
            inferencer.clone(),
            branches,
            bytes,
            replicas,
        )
        .await;
    }
}

/// Waits until every node's `DESCRIBE INFERENCER` reports a figure on its line that starts with
/// `label` between `least` and `most`, and, when `sessions` is given, that many loaded model sessions.
async fn every_node_describes_inferencer_figure(
    world: &mut ScenarioWorld,
    within: &str,
    inferencer: &str,
    sessions: Option<u64>,
    label: &str,
    bytes: std::ops::RangeInclusive<u64>,
) {
    let duration = nervix_models::parse_duration_text(within)
        .assured("the scenario declares a valid duration");
    let inferencer = expand_placeholders(world, inferencer);
    let command = format!("DESCRIBE INFERENCER {inferencer};");
    let nodes = world.cluster().node_ids();
    for node in nodes {
        let deadline = PhaseDeadline::after(duration);
        let mut last = String::new();
        let mut described = false;
        while !described && !deadline.has_passed() {
            consume_budget().await;
            match run_plexus_commands_on_node(world, &node, &command).await {
                Ok(output) => {
                    let figure = reported_count(&output, label);
                    let counted = match sessions {
                        Some(sessions) => reported_count(&output, "sessions: ") == Some(sessions),
                        None => true,
                    };
                    described = counted && figure.is_some_and(|figure| bytes.contains(&figure));
                    last = output;
                }
                Err(error) => last = error,
            }
            if !described {
                deadline.pause(Duration::from_millis(50)).await;
            }
        }
        assert!(
            described,
            "node {node} did not describe inferencer {inferencer} with {sessions:?} sessions and \
             '{label}' from {} to {} bytes: {last}",
            bytes.start(),
            bytes.end()
        );
    }
}

/// Waits until every node's `DESCRIBE INFERENCER` reports `sessions` loaded model sessions that
/// together hold from `least` to `most` bytes of their own, beside the model they use.
#[then(
    expr = "within {string} every node describes inferencer {string} with {int} sessions holding \
            from {int} to {int} bytes"
)]
async fn every_node_describes_inferencer_sessions(
    world: &mut ScenarioWorld,
    within: String,
    inferencer: String,
    sessions: u64,
    least: u64,
    most: u64,
) {
    every_node_describes_inferencer_figure(
        world,
        &within,
        &inferencer,
        Some(sessions),
        "session bytes: ",
        least..=most,
    )
    .await;
}

/// Waits until every node's `DESCRIBE INFERENCER` reports that the model its sessions run holds
/// from `least` to `most` bytes, once on its server however many sessions use it.
#[then(
    expr = "within {string} every node describes inferencer {string} with a model holding from \
            {int} to {int} bytes"
)]
async fn every_node_describes_inferencer_model(
    world: &mut ScenarioWorld,
    within: String,
    inferencer: String,
    least: u64,
    most: u64,
) {
    every_node_describes_inferencer_figure(
        world,
        &within,
        &inferencer,
        None,
        "model bytes: ",
        least..=most,
    )
    .await;
}

/// The count `output` reports on its line that starts with `label`.
fn reported_count(output: &str, label: &str) -> Option<u64> {
    for line in output.lines() {
        if let Some(value) = line.trim().strip_prefix(label) {
            return value.parse::<u64>().ok();
        }
    }
    None
}

#[then("the inferencer summary reports published and persisted revisions")]
fn inferencer_summary_has_progress(world: &mut ScenarioWorld) {
    let output = world
        .last_command_output
        .as_deref()
        .verified("the preceding summary step stored a public description");
    for label in ["published revision: ", "persisted revision: "] {
        assert!(
            has_positive_revision(output, label),
            "missing positive {label} in {output}"
        );
    }
}

fn has_positive_revision(output: &str, label: &str) -> bool {
    for line in output.lines() {
        let Some(value) = line.trim().strip_prefix(label) else {
            continue;
        };
        let Ok(revision) = value.parse::<u64>() else {
            return false;
        };
        return revision > 0;
    }
    false
}
