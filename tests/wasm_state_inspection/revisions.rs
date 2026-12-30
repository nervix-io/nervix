//! How far the newest guest save of each branch of a WASM processor has travelled.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Polling the WASM state statement until every branch, or the one a scenario names,
//!   reports the revisions the scenario expects in its owner's memory, on the owner's disk and on
//!   its replicas.
//! - **Depends on.** The scenario world, command execution on a live node and the JSON rendering of
//!   the inspection.
//! - **Must not know.** Checkpoint storage, replication rounds or the envelope's encoding.

use std::time::Duration;

use cucumber::then;
use meticulous::ResultExt as _;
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
    AtLeast(u64),
    /// No copy of any save of the branch.
    Missing,
}

/// The replicas each branch is expected to name, and the revision each of them stored.
#[derive(Clone, Copy, Debug)]
struct ReplicaCopies {
    count: usize,
    revision: CopyRevision,
}

/// The branches of one WASM processor whose newest saves a scenario judges.
#[derive(Clone, Copy, Debug)]
enum JudgedBranches<'a> {
    Every,
    /// The branch of this Plexus key, such as `{ tenant = 'alpha' }`.
    Of(&'a str),
}

impl JudgedBranches<'_> {
    /// The statement that reads the `header` state table of these branches of `processor`.
    fn statement(self, processor: &str) -> String {
        let filter = match self {
            Self::Every => String::new(),
            Self::Of(key) => {
                let inner = key
                    .trim()
                    .trim_start_matches('{')
                    .trim_end_matches('}')
                    .trim();
                let predicates = inner
                    .split(',')
                    .map(str::trim)
                    .filter(|part| !part.is_empty())
                    .map(|part| format!("branch.{part}"))
                    .collect::<Vec<_>>();
                format!(" WHERE {}", predicates.join(" AND "))
            }
        };
        format!("SHOW WASM PROCESSOR {processor} STATE header{filter} FORMAT JSON;")
    }
}

/// What a scenario expects each judged branch of one WASM processor to report of its newest save.
/// A copy the scenario leaves out is not judged.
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
            Self::AtLeast(minimum) => revision.as_u64().is_some_and(|value| value >= minimum),
            Self::Missing => revision.is_null(),
        }
    }
}

impl ReplicaCopies {
    fn hold(self, checkpoint: &Value, newest: u64) -> bool {
        let Some(replica_count) = checkpoint["replica_count"].as_u64() else {
            return false;
        };
        let Some(confirmed_replicas) = checkpoint["confirmed_replicas"].as_u64() else {
            return false;
        };
        let expected_count = u64::try_from(self.count).unwrap_or(u64::MAX);
        if replica_count != expected_count {
            return false;
        }
        match self.revision {
            CopyRevision::Newest => confirmed_replicas == expected_count,
            CopyRevision::At(expected) => {
                if expected >= newest {
                    confirmed_replicas == expected_count
                } else {
                    confirmed_replicas == 0
                }
            }
            CopyRevision::AtLeast(minimum) => {
                if minimum <= newest {
                    confirmed_replicas == expected_count
                } else {
                    false
                }
            }
            CopyRevision::Missing => confirmed_replicas == 0,
        }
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
            Some(replicas) => replicas.hold(checkpoint, newest),
            None => true,
        }
    }

    /// Reads the state of the `judged` branches until each reports what the scenario expects.
    async fn await_within(
        self,
        world: &mut ScenarioWorld,
        duration: &str,
        processor: &str,
        judged: JudgedBranches<'_>,
    ) {
        let duration = parse_duration_text(duration).assured("the step duration is valid");
        let processor = expand_placeholders(world, processor);
        let statement = judged.statement(&processor);
        let deadline = Instant::now() + duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            // A scenario that lost a node reads through the live node its subscription uses,
            // because finding the leader waits for stopped nodes as well as live ones.
            let node = match world.active_session_node.clone() {
                Some(node) => node,
                None => current_leader_node(world).await,
            };
            let read = run_plexus_commands_on_node(world, &node, &statement).await;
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
                "timed out waiting for WASM PROCESSOR {processor} to report {self:?} of \
                 {judged:?}. last observation: {observed}"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Keep reading from the named node for the whole interval. A single early sample would
    /// accept the state before a replica acknowledgement that is already on its way arrives.
    async fn remain_for(
        self,
        world: &mut ScenarioWorld,
        duration: &str,
        node: &str,
        processor: &str,
    ) {
        let duration = parse_duration_text(duration).assured("the step duration is valid");
        let node = expand_placeholders(world, node);
        let processor = expand_placeholders(world, processor);
        let statement = JudgedBranches::Every.statement(&processor);
        let deadline = Instant::now() + duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            let output = run_plexus_commands_on_node(world, &node, &statement)
                .await
                .unwrap_or_else(|error| {
                    panic!("node '{node}' could not report its guest state: {error}")
                });
            assert!(
                self.hold(&branch_checkpoints(&output)),
                "node '{node}' changed the guest state it reports during {duration:?}: {output}"
            );
            if Instant::now() >= deadline {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn await_on_within(
        self,
        world: &mut ScenarioWorld,
        duration: &str,
        node: &str,
        processor: &str,
    ) {
        let duration = parse_duration_text(duration).assured("the step duration is valid");
        let node = expand_placeholders(world, node);
        let processor = expand_placeholders(world, processor);
        let statement = JudgedBranches::Every.statement(&processor);
        let deadline = Instant::now() + duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            let observed = run_plexus_commands_on_node(world, &node, &statement).await;
            if let Ok(output) = &observed
                && self.hold(&branch_checkpoints(output))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "node '{node}' did not report {self:?} for WASM PROCESSOR {processor}: \
                 {observed:?}"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The checkpoint facts of every row in the JSON `header` state table a state read printed.
fn branch_checkpoints(output: &str) -> Vec<Value> {
    let document: Value = serde_json::from_str(output)
        .unwrap_or_else(|error| panic!("bad WASM header JSON document: {error}: {output}"));
    let Some(columns) = document["columns"].as_array() else {
        return Vec::new();
    };
    let column_index = |name: &str| {
        columns
            .iter()
            .position(|column| column["display_name"].as_str() == Some(name))
            .unwrap_or_else(|| panic!("header table missing column {name}: {document}"))
    };
    let published_col = column_index("state.published_revision");
    let persisted_col = column_index("state.persisted_revision");
    let confirmed_col = column_index("state.confirmed_replicas");
    let replica_count_col = column_index("state.replica_count");
    let failed_col = column_index("state.latest_save_failed");
    let cell_u64 = |cell: &Value| -> Value {
        if cell["type"].as_str() == Some("u64") {
            cell["value"].clone()
        } else {
            Value::Null
        }
    };
    let mut checkpoints = Vec::new();
    for frame in document["frames"].as_array().into_iter().flatten() {
        for row in frame["rows"].as_array().into_iter().flatten() {
            let Some(cells) = row.as_array() else {
                continue;
            };
            let latest_save_failed = cells[failed_col]["value"].as_bool().unwrap_or(false);
            checkpoints.push(serde_json::json!({
                "published_revision": cell_u64(&cells[published_col]),
                "persisted_revision": cell_u64(&cells[persisted_col]),
                "confirmed_replicas": cell_u64(&cells[confirmed_col]),
                "replica_count": cell_u64(&cells[replica_count_col]),
                "latest_save_failed": latest_save_failed,
            }));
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
    .await_within(world, &duration, &processor, JudgedBranches::Every)
    .await;
}

#[then(
    expr = "for {string} node {string} reports the {int} branches of WASM PROCESSOR {string} at \
            revision {int} on disk while its replica confirmation remains at revision {int}"
)]
async fn branches_keep_the_previous_replica_confirmation(
    world: &mut ScenarioWorld,
    duration: String,
    node: String,
    branches: usize,
    processor: String,
    saved: u64,
    confirmed: u64,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::At(saved),
        persisted: Some(CopyRevision::Newest),
        replicas: Some(ReplicaCopies {
            count: 1,
            revision: CopyRevision::At(confirmed),
        }),
    }
    .remain_for(world, &duration, &node, &processor)
    .await;
}

#[then(
    expr = "within {string} node {string} reports the {int} branches of WASM PROCESSOR {string} \
            at revision {int} on disk while its replica confirmation remains at revision {int}"
)]
async fn branches_reach_a_new_save_without_confirming_it(
    world: &mut ScenarioWorld,
    duration: String,
    node: String,
    branches: usize,
    processor: String,
    saved: u64,
    confirmed: u64,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::At(saved),
        persisted: Some(CopyRevision::Newest),
        replicas: Some(ReplicaCopies {
            count: 1,
            revision: CopyRevision::At(confirmed),
        }),
    }
    .await_on_within(world, &duration, &node, &processor)
    .await;
}

#[then(
    expr = "within {string} branch {string} of WASM PROCESSOR {string} has revision {int} on disk \
            and on {int} replicas"
)]
async fn branch_has_revision_on_every_copy(
    world: &mut ScenarioWorld,
    duration: String,
    branch: String,
    processor: String,
    revision: u64,
    replicas: usize,
) {
    ExpectedSaves {
        branches: 1,
        published: CopyRevision::At(revision),
        persisted: Some(CopyRevision::Newest),
        replicas: Some(ReplicaCopies {
            count: replicas,
            revision: CopyRevision::Newest,
        }),
    }
    .await_within(world, &duration, &processor, JudgedBranches::Of(&branch))
    .await;
}

#[then(
    expr = "within {string} the {int} branches of WASM PROCESSOR {string} have at least revision \
            {int} on disk and on {int} replicas"
)]
async fn branches_have_at_least_revision_on_every_copy(
    world: &mut ScenarioWorld,
    duration: String,
    branches: usize,
    processor: String,
    minimum_revision: u64,
    replicas: usize,
) {
    ExpectedSaves {
        branches,
        published: CopyRevision::AtLeast(minimum_revision),
        persisted: Some(CopyRevision::Newest),
        replicas: Some(ReplicaCopies {
            count: replicas,
            revision: CopyRevision::Newest,
        }),
    }
    .await_within(world, &duration, &processor, JudgedBranches::Every)
    .await;
}

#[then(
    expr = "within {string} branch {string} of WASM PROCESSOR {string} has at least revision \
            {int} on disk and on {int} replicas"
)]
async fn branch_has_at_least_revision_on_every_copy(
    world: &mut ScenarioWorld,
    duration: String,
    branch: String,
    processor: String,
    minimum_revision: u64,
    replicas: usize,
) {
    ExpectedSaves {
        branches: 1,
        published: CopyRevision::AtLeast(minimum_revision),
        persisted: Some(CopyRevision::Newest),
        replicas: Some(ReplicaCopies {
            count: replicas,
            revision: CopyRevision::Newest,
        }),
    }
    .await_within(world, &duration, &processor, JudgedBranches::Of(&branch))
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
    .await_within(world, &duration, &processor, JudgedBranches::Every)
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
    .await_within(world, &duration, &processor, JudgedBranches::Every)
    .await;
}

/// The rest of the unit's branches are not judged, so a scenario can wait for the message of one
/// branch while others come and go.
#[then(
    expr = "within {string} branch {string} of WASM PROCESSOR {string} has published revision \
            {int}"
)]
async fn branch_has_published_revision(
    world: &mut ScenarioWorld,
    duration: String,
    branch: String,
    processor: String,
    published: u64,
) {
    ExpectedSaves {
        branches: 1,
        published: CopyRevision::At(published),
        persisted: None,
        replicas: None,
    }
    .await_within(world, &duration, &processor, JudgedBranches::Of(&branch))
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
    .await_within(world, &duration, &processor, JudgedBranches::Every)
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
    .await_within(world, &duration, &processor, JudgedBranches::Every)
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
    .await_within(world, &duration, &processor, JudgedBranches::Every)
    .await;
}
