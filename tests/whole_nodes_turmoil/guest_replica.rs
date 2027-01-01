//! The whole-node check of a WASM processor whose only replica is partitioned while it runs: every
//! row is answered as promptly as before, each branch's count only goes forward, one row at a time,
//! and once the replica returned it takes over with the newest count of every branch.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The counting graph and its producer, the reads of each branch's count and of how many
//!   of its guests' saves were copied, and the plan that partitions the replica and then loses the
//!   owner.
//! - **Depends on.** The whole-node fixture's hosts, faults and client sessions, and the
//!   branch-counting guest the external chaos runner uploads.
//! - **Must not know.** How a node saves, offers or stores a guest's state, beyond the counts the
//!   processor's description prints.

use std::{collections::BTreeMap, fs, io, path::Path, time::Duration};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use meticulous::{OptionExt as _, ResultExt as _};

use super::{
    CellView, Client, ClientProducerLimits, ClusterNodeName, Fault, FaultRequest, Instant, NODES,
    NonZeroU32, NonZeroU64, POLL, ParseAsType, Producer, ProducerOutcome, READY, SchemaField,
    SemanticTrace, StateInspectionResult, StateTableColumnScope, StdArc, command, consume_budget,
    described_owner, domain, host_name, mpsc, request, sleep, timeout, upload,
};

/// The branches whose rows take turns through the whole check.
const BRANCHES: [&str; 2] = ["alpha", "beta"];
/// How soon a row is answered, whatever the replica's link does. The partition outlasts it many
/// times over, so a step that waited for a copy would miss it.
const ANSWER_BOUND: Duration = Duration::from_secs(1);
/// The pause between two rounds of rows. Several rounds fall into each publication interval, and
/// several intervals into the partition.
const ROUND_PAUSE: Duration = Duration::from_millis(400);
/// The rounds counted before the replica is cut off, after the schedule stopped naming it, and again
/// after it returned.
const SETTLED_ROUNDS: u32 = 3;

/// The guest counts its branch's rows, emits each row with the count it reached and saves the
/// count, so a count that skips, repeats or returns shows a row lost, counted twice or taken back.
const GUEST: &str = include_str!("../../scripts/chaos/fixtures/wasm/processors/branch-counter.wat");

/// Everything runs on one node, so losing the replica's link cuts neither the rows nor their
/// output, and the group's one replica slot can only go back to the node that lost it.
const COUNTING_GRAPH: &str = "
    CREATE SCHEMA uncounted_row (
        event_id STRING, branch_name STRING, sequence I64, branch_index I64, dedup_key STRING,
        content STRING
    );
    CREATE SCHEMA counted_row (
        event_id STRING, branch_name STRING, sequence I64, branch_index I64, dedup_key STRING,
        content STRING, branch_count I64
    );
    CREATE SCHEMA counted_branch ( branch_name STRING );
    CREATE PARAMETRIZER by_name SCHEMA counted_branch TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY uncounted SCHEMA uncounted_row PARAMETRIZED BY by_name;
    CREATE RELAY chaos_counted SCHEMA counted_row PARAMETRIZED BY by_name
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE CLIENT PRODUCER INGESTOR rows_in FROM SCHEMA uncounted_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO uncounted INHERIT ALL PARAMETRIZED BY by_name SET branch_name = message.branch_name
        FLUSH IMMEDIATE;
    CREATE WASM PROCESSOR counter FROM uncounted
        USING RESOURCE counting_guest VERSION 1
        FILE 'processors/branch-counter.wat'
        MAX FUEL 100000000
        MAX MEMORY 16MiB
        MAX TABLE ELEMENTS 0
        PARAMETRIZED BY by_name
        TO chaos_counted
            SET event_id = event_id, branch_name = branch_name, sequence = sequence,
                branch_index = branch_index, dedup_key = dedup_key, content = content,
                branch_count = branch_count
        ON REJECTED STATE PRESERVE;
    CREATE PLACEMENT one_node DOMAIN WIDE REQUIRE COLOCATION;
";

/// Writes the guest into `resource_dir`, the directory the plan uploads.
pub(super) fn stage_guest(resource_dir: &Path) -> io::Result<()> {
    let processors = resource_dir.join("processors");
    fs::create_dir_all(&processors)?;
    fs::write(processors.join("branch-counter.wat"), GUEST)
}

/// Rows of two branches take turns through a counting WASM processor while its replica is
/// partitioned until the schedule names no replica, while it returns, and after the owner is lost.
pub(super) async fn guest_replica_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
    resource_dir: &Path,
) -> io::Result<()> {
    let coordinator = host_name(leader)?;
    let (_, client) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == coordinator)
        .assured("the leader is one of the simulated nodes");
    start_counting(client, coordinator, resource_dir).await?;

    let mut rows = CountedRows::open(client, BTreeMap::new()).await?;
    rows.count_rounds(READY).await?;
    let placed = CounterDescription::read(client).await?;
    let owner = placed.owner_host()?;
    let replica = placed.replica_host()?;
    wait_for_newest_copies(client, &placed.replicas).await?;
    trace.record(
        "observer",
        format!(
            "{owner} counted {:?} and {replica} holds the newest save of both branches",
            rows.counted
        ),
    );

    count_without_the_replica(&mut rows, faults, replica).await?;
    trace.record(
        "observer",
        format!(
            "the schedule names no replica any more; every row was answered, now {:?}",
            rows.counted
        ),
    );

    count_while_the_replica_returns(&mut rows, faults, owner, replica).await?;
    trace.record(
        "observer",
        format!(
            "{replica} returned and holds the newest save of both branches at {:?}",
            rows.counted
        ),
    );

    let counted = rows.counted;
    request(faults, Fault::Crash(owner)).await?;
    wait_for_owner(client, replica).await?;
    let mut rows = CountedRows::open(client, counted).await?;
    rows.count_each_branch_once(READY).await?;
    trace.record(
        "observer",
        format!(
            "{replica} took over and counted both branches on to {:?}",
            rows.counted
        ),
    );
    Ok(())
}

/// Runs the counting WASM processor on a non-leader owner node, feeds two branches, and reads both
/// the built-in `header` table and the guest-declared `counters` table with `branch.` and `state.`
/// `WHERE` filters from the non-owner leader node.
pub(super) async fn wasm_guest_state_table_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    leader: &ClusterNodeName,
    resource_dir: &Path,
) -> io::Result<()> {
    let coordinator = host_name(leader)?;
    let (_, client) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == coordinator)
        .assured("the leader is one of the simulated nodes");
    start_counting(client, coordinator, resource_dir).await?;

    let rows = CountedRows::open(client, BTreeMap::new()).await?;
    // Feed alpha twice (count=2) and beta once (count=1).
    let outcome = timeout(READY, rows.send("alpha", 1))
        .await
        .map_err(|_| io::Error::other("alpha-1 timed out"))??;
    if outcome != ProducerOutcome::Completed {
        return Err(io::Error::other(format!("alpha-1 failed: {outcome:?}")));
    }
    rows.wait_for_count("alpha", 1).await?;
    let outcome = timeout(READY, rows.send("alpha", 2))
        .await
        .map_err(|_| io::Error::other("alpha-2 timed out"))??;
    if outcome != ProducerOutcome::Completed {
        return Err(io::Error::other(format!("alpha-2 failed: {outcome:?}")));
    }
    rows.wait_for_count("alpha", 2).await?;
    let outcome = timeout(READY, rows.send("beta", 1))
        .await
        .map_err(|_| io::Error::other("beta-1 timed out"))??;
    if outcome != ProducerOutcome::Completed {
        return Err(io::Error::other(format!("beta-1 failed: {outcome:?}")));
    }
    rows.wait_for_count("beta", 1).await?;

    let placed = CounterDescription::read(client).await?;
    let owner = placed.owner_host()?;
    if owner == coordinator {
        return Err(io::Error::other(
            "expected counter to be placed on a non-leader node",
        ));
    }

    // 1. Read built-in `header` table from the non-owner leader node.
    let header_outcome = command(client, "SHOW WASM PROCESSOR counter STATE header;").await?;
    let Some(header_state) = header_outcome.state else {
        return Err(io::Error::other("header read returned no state"));
    };
    let StateInspectionResult::Table(header_table) = header_state.result else {
        return Err(io::Error::other("header read returned no table"));
    };
    if !header_table.branch_failures.is_empty() {
        return Err(io::Error::other(format!(
            "unexpected header branch failures: {:?}",
            header_table.branch_failures
        )));
    }
    if header_table.rows != 2 {
        return Err(io::Error::other(format!(
            "expected 2 header rows, got {}",
            header_table.rows
        )));
    }

    // 2. Read guest-declared `counters` table filtered by branch.branch_name = 'alpha'.
    let alpha_counts = read_guest_counters(
        client,
        "SHOW WASM PROCESSOR counter STATE counters WHERE branch.branch_name = 'alpha';",
    )
    .await?;
    let expected_alpha = BTreeMap::from([("alpha".to_string(), 2_i64)]);
    if alpha_counts != expected_alpha {
        return Err(io::Error::other(format!(
            "branch filter returned {alpha_counts:?}, expected {expected_alpha:?}"
        )));
    }

    // 3. Read guest-declared `counters` table filtered by state.branch_count >= 1 (both branches).
    let all_counts = read_guest_counters(
        client,
        "SHOW WASM PROCESSOR counter STATE counters WHERE state.branch_count >= 1;",
    )
    .await?;
    let expected_all = BTreeMap::from([("alpha".to_string(), 2_i64), ("beta".to_string(), 1_i64)]);
    if all_counts != expected_all {
        return Err(io::Error::other(format!(
            "state>=1 filter returned {all_counts:?}, expected {expected_all:?}"
        )));
    }

    // 4. Read guest-declared `counters` table filtered by state.branch_count = 1 (beta only).
    let beta_counts = read_guest_counters(
        client,
        "SHOW WASM PROCESSOR counter STATE counters WHERE state.branch_count = 1;",
    )
    .await?;
    let expected_beta = BTreeMap::from([("beta".to_string(), 1_i64)]);
    if beta_counts != expected_beta {
        return Err(io::Error::other(format!(
            "state=1 filter returned {beta_counts:?}, expected {expected_beta:?}"
        )));
    }

    trace.record(
        "observer",
        format!(
            "{coordinator} read WASM guest table counters from remote owner {owner}: \
             {all_counts:?}"
        ),
    );
    Ok(())
}

/// Runs the counting WASM processor on a non-leader owner node, feeds two branches, severs the
/// link between the coordinator and the owner while executing `DELETE WASM PROCESSOR ... STATE`,
/// repairs the link, and confirms the deleted branch restarts at 1 on its next message while the
/// sibling continues uninterrupted.
pub(super) async fn wasm_guest_state_change_owner_cut_off_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
    resource_dir: &Path,
) -> io::Result<()> {
    let coordinator = host_name(leader)?;
    let (_, client) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == coordinator)
        .assured("the leader is one of the simulated nodes");
    start_counting(client, coordinator, resource_dir).await?;

    let rows = CountedRows::open(client, BTreeMap::new()).await?;
    for (branch, seq, expected) in [("alpha", 1, 1), ("alpha", 2, 2), ("beta", 1, 1)] {
        let outcome = timeout(READY, rows.send(branch, seq))
            .await
            .map_err(|_| io::Error::other(format!("{branch}-{seq} timed out")))??;
        if outcome != ProducerOutcome::Completed {
            return Err(io::Error::other(format!(
                "{branch}-{seq} failed: {outcome:?}"
            )));
        }
        rows.wait_for_count(branch, expected).await?;
    }

    let placed = CounterDescription::read(client).await?;
    let owner = placed.owner_host()?;
    if owner == coordinator {
        return Err(io::Error::other(
            "expected counter to be placed on a non-leader node",
        ));
    }

    request(faults, Fault::Sever(coordinator, owner)).await?;
    let delete_client = client.clone();
    let deleting = super::spawn(async move {
        command(
            &delete_client,
            "DELETE WASM PROCESSOR counter STATE counters WHERE branch.branch_name = 'alpha';",
        )
        .await
    });
    sleep(Duration::from_secs(2)).await;
    if deleting.is_finished() {
        return Err(io::Error::other(
            "DELETE WASM PROCESSOR finished while its owner was cut off",
        ));
    }
    request(faults, Fault::Mend(coordinator, owner)).await?;

    let outcome = timeout(READY, deleting)
        .await
        .map_err(|_| io::Error::other("DELETE WASM PROCESSOR timed out after link repair"))?
        .map_err(io::Error::other)??;
    let Some(report) = outcome.state_change.as_deref() else {
        return Err(io::Error::other(
            "DELETE WASM PROCESSOR returned no typed state_change report",
        ));
    };
    if !report.failed_branches.shown().is_empty() {
        return Err(io::Error::other(format!(
            "unexpected failed_branches: {:?}",
            report.failed_branches
        )));
    }
    let total_changed: u64 = report
        .partitions
        .iter()
        .map(|p| p.counts.rows_changed)
        .sum();
    if total_changed != 1 {
        return Err(io::Error::other(format!(
            "expected 1 changed row for alpha, got {total_changed} in {report:?}"
        )));
    }

    // Next message to alpha sees deleted state (count = 1), while beta continues (count = 2).
    for (branch, seq, expected) in [("alpha", 3, 1), ("beta", 2, 2)] {
        let outcome = timeout(READY, rows.send(branch, seq))
            .await
            .map_err(|_| io::Error::other(format!("{branch}-{seq} timed out")))??;
        if outcome != ProducerOutcome::Completed {
            return Err(io::Error::other(format!(
                "{branch}-{seq} failed: {outcome:?}"
            )));
        }
        rows.wait_for_count(branch, expected).await?;
    }

    trace.record(
        "observer",
        format!(
            "{coordinator} completed DELETE WASM PROCESSOR across cut-off owner {owner}; alpha \
             restarted at 1 and beta continued to 2"
        ),
    );
    Ok(())
}

async fn read_guest_counters(
    client: &Client,
    statement: &str,
) -> io::Result<BTreeMap<String, i64>> {
    let outcome = command(client, statement).await?;
    let Some(state) = outcome.state else {
        return Err(io::Error::other(format!(
            "statement `{statement}` returned no state"
        )));
    };
    let StateInspectionResult::Table(table) = state.result else {
        return Err(io::Error::other(format!(
            "statement `{statement}` returned no table"
        )));
    };
    if !table.branch_failures.is_empty() {
        return Err(io::Error::other(format!(
            "statement `{statement}` reported branch_failures: {:?}",
            table.branch_failures
        )));
    }
    let branch_col = table
        .columns
        .iter()
        .position(|c| {
            c.scope == StateTableColumnScope::Branch && c.field.name.as_str() == "branch_name"
        })
        .ok_or_else(|| io::Error::other("guest counters table lacks branch.branch_name"))?;
    let count_col = table
        .columns
        .iter()
        .position(|c| {
            c.scope == StateTableColumnScope::State && c.field.name.as_str() == "branch_count"
        })
        .ok_or_else(|| io::Error::other("guest counters table lacks state.branch_count"))?;
    let mut counts = BTreeMap::new();
    for frame in &table.frames {
        for row in frame.batch().rows() {
            let (Some(CellView::String(name)), Some(CellView::I64(count))) =
                (row.get(branch_col), row.get(count_col))
            else {
                return Err(io::Error::other(
                    "guest counters row lacks branch_name or branch_count",
                ));
            };
            counts.insert(name.to_owned(), count);
        }
    }
    Ok(counts)
}

/// Starts the counting graph with one replica on the two nodes beside `leader`.
///
/// The leader takes no unit, so no node can stand in for the replica. The snapshot interval is
/// longer than the check, so a copy on the replica is one its owner offered from memory.
async fn start_counting(client: &Client, leader: &str, resource_dir: &Path) -> io::Result<()> {
    command(client, &format!("CORDON NODE {leader};")).await?;
    command(
        client,
        "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1, RUNTIME_STATE_SNAPSHOT_INTERVAL = \
         10m, NODE_UNAVAILABILITY_TIMEOUT = 4s;",
    )
    .await?;
    command(client, "CREATE UNPACED DOMAIN replay_domain;").await?;
    client.set_domain(Some(domain())).await;
    command(client, "CREATE RESOURCE counting_guest;").await?;
    upload(client, "counting_guest", resource_dir).await?;
    command(client, "BEGIN;").await?;
    command(client, COUNTING_GRAPH).await?;
    command(client, "COMMIT;").await?;
    command(client, "START;").await?;
    Ok(())
}

/// Cuts the replica's links and counts until the schedule names no replica, and a while longer.
async fn count_without_the_replica(
    rows: &mut CountedRows<'_>,
    faults: &mpsc::Sender<FaultRequest>,
    replica: &'static str,
) -> io::Result<()> {
    let partitioned = Instant::now();
    request(faults, Fault::Partition(replica)).await?;
    rows.count_until(partitioned, |placed| placed.replicas.is_empty())
        .await?;
    rows.count_rounds(ANSWER_BOUND).await
}

/// Repairs the replica's links and counts until it is a replica again, and a while longer. The
/// counter stayed where it was, and the replica is sent the newest save of both branches.
async fn count_while_the_replica_returns(
    rows: &mut CountedRows<'_>,
    faults: &mpsc::Sender<FaultRequest>,
    owner: &str,
    replica: &'static str,
) -> io::Result<()> {
    let repaired = Instant::now();
    request(faults, Fault::Repair(replica)).await?;
    rows.count_until(repaired, |placed| {
        placed.replicas.iter().any(|name| name.as_str() == replica)
    })
    .await?;
    rows.count_rounds(ANSWER_BOUND).await?;
    let returned = CounterDescription::read(rows.client).await?;
    if returned.owner_host()? != owner {
        return Err(io::Error::other(format!(
            "the counter moved from {owner} to {} although only its replica was cut off",
            returned.owner
        )));
    }
    wait_for_newest_copies(rows.client, &returned.replicas).await
}

/// Waits until the schedule gives the counter to `replica`.
async fn wait_for_owner(client: &Client, replica: &str) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(placed) = CounterDescription::read(client).await
                && placed.owner.as_str() == replica
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{replica} never took the counter over")))
}

/// The counter as `DESCRIBE WASM PROCESSOR` prints it: the node that runs it and the replicas of its
/// state, as the schedule names them, and its owner's counts of the guests' saves.
#[derive(Debug)]
struct CounterDescription {
    owner: ClusterNodeName,
    replicas: Vec<ClusterNodeName>,
    /// The branches whose guests keep state.
    branches: usize,
    /// The branches whose newest save a replica does not hold yet.
    awaiting_replicas: usize,
}

impl CounterDescription {
    async fn read(client: &Client) -> io::Result<Self> {
        let described = command(client, "DESCRIBE WASM PROCESSOR counter;").await?;
        let missing = |fact: &str| {
            io::Error::other(format!(
                "the counter's description lacks its {fact}: {}",
                described.message
            ))
        };
        let printed = |label: &str| {
            described
                .message
                .lines()
                .find_map(|line| line.trim().strip_prefix(label))
                .ok_or_else(|| missing(label))
        };
        let owner = described_owner(&described.message).ok_or_else(|| missing("owner"))?;
        let mut replicas = Vec::new();
        for name in printed("replicas: ")?.split(',').map(str::trim) {
            if name != "-" {
                replicas.push(name.parse().map_err(io::Error::other)?);
            }
        }
        Ok(Self {
            owner: owner.parse().map_err(io::Error::other)?,
            replicas,
            branches: printed("state structures: ")?
                .parse()
                .map_err(io::Error::other)?,
            awaiting_replicas: printed("checkpoints awaiting replicas: ")?
                .parse()
                .map_err(io::Error::other)?,
        })
    }

    /// Whether `replicas`, and no other node, hold the newest save of both branches.
    fn is_copied_to(&self, replicas: &[ClusterNodeName]) -> bool {
        self.replicas == replicas && self.branches == BRANCHES.len() && self.awaiting_replicas == 0
    }

    fn owner_host(&self) -> io::Result<&'static str> {
        host_name(&self.owner)
    }

    fn replica_host(&self) -> io::Result<&'static str> {
        let [replica] = self.replicas.as_slice() else {
            return Err(io::Error::other(format!(
                "the counter has {} replicas, not one",
                self.replicas.len()
            )));
        };
        host_name(replica)
    }
}

/// The producer of the counting graph's rows and how far each branch was counted.
struct CountedRows<'a> {
    client: &'a Client,
    producer: Producer,
    counted: BTreeMap<&'static str, i64>,
}

impl<'a> CountedRows<'a> {
    /// Opens a producer once the ingestor serves one, to go on after `counted`.
    async fn open(client: &'a Client, counted: BTreeMap<&'static str, i64>) -> io::Result<Self> {
        let field = |name: &str, ty| SchemaField {
            name: name.parse().assured("the fixture column name is valid"),
            ty,
            optional: false,
            sensitive: false,
        };
        let limits = ClientProducerLimits {
            batches: NonZeroU32::MIN,
            bytes: NonZeroU64::new(65_536).assured("the test permits one small Arrow batch"),
        };
        let producer = timeout(READY, async {
            loop {
                consume_budget().await;
                let fields = vec![
                    field("event_id", ParseAsType::String),
                    field("branch_name", ParseAsType::String),
                    field("sequence", ParseAsType::I64),
                    field("branch_index", ParseAsType::I64),
                    field("dedup_key", ParseAsType::String),
                    field("content", ParseAsType::String),
                ];
                let ingestor = "rows_in"
                    .parse()
                    .assured("the fixture ingestor name is valid");
                let opened = client
                    .open_ingestor(domain(), ingestor, fields, limits)
                    .await;
                if let Ok(producer) = opened {
                    return producer;
                }
                sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| io::Error::other("the counting graph's ingestor never opened"))?;
        Ok(Self {
            client,
            producer,
            counted,
        })
    }

    /// Counts [`SETTLED_ROUNDS`] rounds of rows, each row answered within `bound`.
    async fn count_rounds(&mut self, bound: Duration) -> io::Result<()> {
        for _ in 0..SETTLED_ROUNDS {
            consume_budget().await;
            self.count_each_branch_once(bound).await?;
            sleep(ROUND_PAUSE).await;
        }
        Ok(())
    }

    /// Counts rounds of rows, each answered in time, until the counter's placement satisfies
    /// `reached`, and gives up [`READY`] after `since`.
    async fn count_until(
        &mut self,
        since: Instant,
        reached: impl Fn(&CounterDescription) -> bool,
    ) -> io::Result<()> {
        loop {
            consume_budget().await;
            self.count_each_branch_once(ANSWER_BOUND).await?;
            let placed = CounterDescription::read(self.client).await?;
            if reached(&placed) {
                return Ok(());
            }
            if since.elapsed() > READY {
                return Err(io::Error::other(format!(
                    "the counter's replicas stayed {:?} for {READY:?}",
                    placed.replicas
                )));
            }
            sleep(ROUND_PAUSE).await;
        }
    }

    /// Sends one row of each branch in turn. Each is answered within `bound` and raises its
    /// branch's count by one.
    async fn count_each_branch_once(&mut self, bound: Duration) -> io::Result<()> {
        for branch in BRANCHES {
            consume_budget().await;
            let expected = self.counted.get(branch).copied().unwrap_or(0) + 1;
            let answered = timeout(bound, self.send(branch, expected))
                .await
                .map_err(|_| {
                    io::Error::other(format!(
                        "row {expected} of {branch} had no answer after {bound:?}"
                    ))
                })??;
            if answered != ProducerOutcome::Completed {
                return Err(io::Error::other(format!(
                    "row {expected} of {branch} was not completed: {answered:?}"
                )));
            }
            self.wait_for_count(branch, expected).await?;
            self.counted.insert(branch, expected);
        }
        Ok(())
    }

    /// Sends the `index`th row of `branch` and returns what became of it.
    async fn send(&self, branch: &str, index: i64) -> io::Result<ProducerOutcome> {
        let identity = format!("{branch}-{index}");
        let columns: Vec<ArrayRef> = vec![
            StdArc::new(StringArray::from(vec![identity.as_str()])),
            StdArc::new(StringArray::from(vec![branch])),
            StdArc::new(Int64Array::from(vec![index])),
            StdArc::new(Int64Array::from(vec![index])),
            StdArc::new(StringArray::from(vec![identity.as_str()])),
            StdArc::new(StringArray::from(vec!["row"])),
        ];
        let row = RecordBatch::try_new(StdArc::new(self.producer.arrow_schema()), columns)
            .map_err(io::Error::other)?;
        let batch = self
            .producer
            .batch(&row)
            .map_err(|report| io::Error::other(report.into_error()))?;
        self.producer
            .send(batch)
            .await
            .map_err(|report| io::Error::other(report.into_error()))
    }

    /// Waits until the newest output row of `branch` carries the count `expected`. A row that was
    /// counted twice or not at all leaves another count, which no further row corrects.
    async fn wait_for_count(&self, branch: &str, expected: i64) -> io::Result<()> {
        let mut seen = None;
        timeout(READY, async {
            loop {
                consume_budget().await;
                if let Ok(counts) = newest_counts(self.client).await {
                    seen = counts.get(branch).copied();
                    if seen == Some(expected) {
                        return;
                    }
                }
                sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "row {expected} of {branch} was answered, and the branch counts {seen:?}"
            ))
        })
    }
}

/// The count that the newest output row of each branch carries, by branch name.
async fn newest_counts(client: &Client) -> io::Result<BTreeMap<String, i64>> {
    let outcome = command(
        client,
        "SHOW RELAY chaos_counted MATERIALIZED STATE record;",
    )
    .await?;
    let Some(state) = outcome.state else {
        return Err(io::Error::other("the relay state read returned no state"));
    };
    let StateInspectionResult::Table(table) = state.result else {
        return Err(io::Error::other("the relay state read returned no table"));
    };
    let column = |name: &str| {
        table
            .columns
            .iter()
            .position(|column| {
                column.scope == StateTableColumnScope::State && column.field.name.as_str() == name
            })
            .ok_or_else(|| io::Error::other(format!("the relay table lacks state.{name}")))
    };
    let branch = column("branch_name")?;
    let count = column("branch_count")?;
    let mut counts = BTreeMap::new();
    for frame in &table.frames {
        for row in frame.batch().rows() {
            let (Some(CellView::String(name)), Some(CellView::I64(counted))) =
                (row.get(branch), row.get(count))
            else {
                return Err(io::Error::other(
                    "a counted row lacks its branch or its count",
                ));
            };
            counts.insert(name.to_owned(), counted);
        }
    }
    Ok(counts)
}

/// Waits until `replicas`, and no other node, hold the newest save of both branches.
async fn wait_for_newest_copies(client: &Client, replicas: &[ClusterNodeName]) -> io::Result<()> {
    let mut last = None;
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(counter) = CounterDescription::read(client).await {
                if counter.is_copied_to(replicas) {
                    return;
                }
                last = Some(counter);
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "{replicas:?} never held the newest save of both branches: {last:?}"
        ))
    })
}
