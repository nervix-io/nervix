//! How far the newest guest save of each branch of a WASM processor has travelled.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Polling the WASM state statement until every branch reports the revisions a scenario
//!   expects in its owner's memory, on the owner's disk and on its replicas.
//! - **Depends on.** The scenario world, command execution on a live node and the JSON rendering of
//!   the inspection.
//! - **Must not know.** Checkpoint storage, replication rounds or the envelope's encoding.

use std::time::Duration;

use cucumber::then;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, sleep};
use serde_json::Value;

use crate::{ScenarioWorld, current_leader_node, expand_placeholders, run_plexus_commands_on_node};

/// The revision a copy of a branch's newest save is expected at.
#[derive(Clone, Copy, Debug)]
enum CopyRevision {
    /// The revision the branch published last, whichever it is.
    Newest,
    At(u64),
    /// No copy of any save of the branch.
    Missing,
}

/// The replicas each branch is expected to name, and the revision each of them stored.
#[derive(Clone, Copy, Debug)]
struct ReplicaCopies {
    count: usize,
    revision: CopyRevision,
}

/// What a scenario expects every branch of one WASM processor to report of its newest save. A copy
/// the scenario leaves out is not judged.
#[derive(Clone, Copy, Debug)]
struct ExpectedSaves {
    branches: usize,
    published: CopyRevision,
    persisted: Option<CopyRevision>,
    replicas: Option<ReplicaCopies>,
}

impl CopyRevision {
    fn is(self, revision: &Value, newest: u64) -> bool {
        match self {
            Self::Newest => revision.as_u64() == Some(newest),
            Self::At(expected) => revision.as_u64() == Some(expected),
            Self::Missing => revision.is_null(),
        }
    }
}

impl ReplicaCopies {
    fn hold(self, replicas: &Value, newest: u64) -> bool {
        let Some(replicas) = replicas.as_array() else {
            return false;
        };
        replicas.len() == self.count
            && replicas
                .iter()
                .all(|replica| self.revision.is(&replica["replicated_revision"], newest))
    }
}

impl ExpectedSaves {
    fn hold(self, checkpoints: &[Value]) -> bool {
        checkpoints.len() == self.branches
            && checkpoints
                .iter()
                .all(|checkpoint| self.hold_for_branch(checkpoint))
    }

    fn hold_for_branch(self, checkpoint: &Value) -> bool {
        let Some(newest) = checkpoint["published_revision"].as_u64() else {
            return false;
        };
        if checkpoint["latest_save_failed"] != Value::Bool(false)
            || !self.published.is(&checkpoint["published_revision"], newest)
        {
            return false;
        }
        if let Some(persisted) = self.persisted
            && !persisted.is(&checkpoint["persisted_revision"], newest)
        {
            return false;
        }
        match self.replicas {
            Some(replicas) => replicas.hold(&checkpoint["replicas"], newest),
            None => true,
        }
    }

    /// Reads the processor's state until every branch reports what the scenario expects.
    async fn await_within(self, world: &mut ScenarioWorld, duration: &str, processor: &str) {
        let duration = parse_duration_text(duration).assured("the step duration is valid");
        let processor = expand_placeholders(world, processor);
        let deadline = Instant::now() + duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            // A scenario that lost a node reads through the live node its subscription uses,
            // because finding the leader waits for stopped nodes as well as live ones.
            let node = match world.active_session_node.clone() {
                Some(node) => node,
                None => current_leader_node(world).await,
            };
            let read = run_plexus_commands_on_node(
                world,
                &node,
                &format!("SHOW WASM PROCESSOR {processor} STATE FORMAT JSONL;"),
            )
            .await;
            // An owner that is failing over refuses the read until its successor serves the
            // unit, so a refusal is another sample that has not converged yet.
            let observed = match read {
                Ok(output) => {
                    if self.hold(&branch_checkpoints(&output)) {
                        return;
                    }
                    output
                }
                Err(error) => format!("refused: {error}"),
            };
            assert!(
                Instant::now() < deadline,
                "timed out waiting for WASM PROCESSOR {processor} to report {self:?}. last \
                 observation: {observed}"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The checkpoint facts of every branch record in the JSON Lines a state read printed.
fn branch_checkpoints(output: &str) -> Vec<Value> {
    let mut checkpoints = Vec::new();
    for line in output.lines() {
        let record: Value = serde_json::from_str(line)
            .unwrap_or_else(|error| panic!("bad WASM state JSON Lines record: {error}: {line}"));
        if record["type"].as_str() == Some("branch") {
            let entry = record
                .get("entry")
                .assured("a branch record carries its entry");
            checkpoints.push(entry["checkpoint"].clone());
        }
    }
    checkpoints
}

#[then(
    expr = "within {string} the {int} branches of WASM PROCESSOR {string} have revision {int} on \
            disk and on {int} replicas"
)]
async fn branches_have_revision_on_every_copy(
    world: &mut ScenarioWorld,
    duration: String,
    branches: usize,
    processor: String,
    revision: u64,
    replicas: usize,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::At(revision),
        persisted: Some(CopyRevision::Newest),
        replicas: Some(ReplicaCopies {
            count: replicas,
            revision: CopyRevision::Newest,
        }),
    }
    .await_within(world, &duration, &processor)
    .await;
}

#[then(
    expr = "within {string} the {int} branches of WASM PROCESSOR {string} have their newest \
            revision on disk and on {int} replicas"
)]
async fn branches_have_newest_revision_on_every_copy(
    world: &mut ScenarioWorld,
    duration: String,
    branches: usize,
    processor: String,
    replicas: usize,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::Newest,
        persisted: Some(CopyRevision::Newest),
        replicas: Some(ReplicaCopies {
            count: replicas,
            revision: CopyRevision::Newest,
        }),
    }
    .await_within(world, &duration, &processor)
    .await;
}

#[then(
    expr = "within {string} the {int} branches of WASM PROCESSOR {string} have published revision \
            {int}"
)]
async fn branches_have_published_revision(
    world: &mut ScenarioWorld,
    duration: String,
    branches: usize,
    processor: String,
    published: u64,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::At(published),
        persisted: None,
        replicas: None,
    }
    .await_within(world, &duration, &processor)
    .await;
}

#[then(
    expr = "within {string} the {int} branches of WASM PROCESSOR {string} have published revision \
            {int} and persisted revision {int}"
)]
async fn branches_have_published_and_persisted_revisions(
    world: &mut ScenarioWorld,
    duration: String,
    branches: usize,
    processor: String,
    published: u64,
    persisted: u64,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::At(published),
        persisted: Some(CopyRevision::At(persisted)),
        replicas: None,
    }
    .await_within(world, &duration, &processor)
    .await;
}

#[then(
    expr = "within {string} the {int} branches of WASM PROCESSOR {string} have published revision \
            {int} and {int} replicas at revision {int}"
)]
async fn branches_have_published_revision_and_replica_revisions(
    world: &mut ScenarioWorld,
    duration: String,
    branches: usize,
    processor: String,
    published: u64,
    replicas: usize,
    replicated: u64,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::At(published),
        persisted: None,
        replicas: Some(ReplicaCopies {
            count: replicas,
            revision: CopyRevision::At(replicated),
        }),
    }
    .await_within(world, &duration, &processor)
    .await;
}

#[then(
    expr = "within {string} the {int} branches of WASM PROCESSOR {string} have published revision \
            {int} and {int} replicas without a copy"
)]
async fn branches_have_published_revision_and_no_replica_copy(
    world: &mut ScenarioWorld,
    duration: String,
    branches: usize,
    processor: String,
    published: u64,
    replicas: usize,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::At(published),
        persisted: None,
        replicas: Some(ReplicaCopies {
            count: replicas,
            revision: CopyRevision::Missing,
        }),
    }
    .await_within(world, &duration, &processor)
    .await;
}
