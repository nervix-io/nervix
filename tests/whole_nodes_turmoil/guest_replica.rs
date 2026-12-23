//! The whole-node check of a WASM processor whose only replica is partitioned while it runs: every
//! row is answered as promptly as before, each branch's count only goes forward, one row at a time,
//! and once the replica returned it takes over with the newest count of every branch.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The counting graph and its producer, the reads of each branch's count and of the
//!   copies of its guest's saves, and the plan that partitions the replica and then loses the owner.
//! - **Depends on.** The whole-node fixture's hosts, faults and client sessions, and the
//!   branch-counting guest the external chaos runner uploads.
//! - **Must not know.** How a node saves, offers or stores a guest's state, beyond the revisions its
//!   state inspection reports.

use std::{collections::BTreeMap, fs, io, path::Path, time::Duration};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::BranchKeyFingerprint;

use super::{
    CellView, Client, ClientProducerLimits, ClusterNodeName, Fault, FaultRequest, Instant, NODES,
    NonZeroU32, NonZeroU64, POLL, ParseAsType, Producer, ProducerOutcome, READY, SchemaField,
    SemanticTrace, StateInspectionResult, StateTableColumnScope, StdArc, command, consume_budget,
    described_owner, domain, host_name, mpsc, request, sleep, timeout,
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
    let placed = CounterPlacement::read(client).await?;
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
    let uploaded = client
        .upload_resource_from_directory("counting_guest", resource_dir, |_| {})
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    if !uploaded.succeeded() {
        return Err(io::Error::other(uploaded.message));
    }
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
    let returned = CounterPlacement::read(rows.client).await?;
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
            if let Ok(placed) = CounterPlacement::read(client).await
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

/// The node that runs the counter and the replicas of its state, as the schedule names them.
struct CounterPlacement {
    owner: ClusterNodeName,
    replicas: Vec<ClusterNodeName>,
}

impl CounterPlacement {
    async fn read(client: &Client) -> io::Result<Self> {
        let described = command(client, "DESCRIBE WASM PROCESSOR counter;").await?;
        let incomplete = || {
            io::Error::other(format!(
                "the counter's description names no placement: {}",
                described.message
            ))
        };
        let owner = described_owner(&described.message).ok_or_else(incomplete)?;
        let listed = described
            .message
            .lines()
            .find_map(|line| line.trim().strip_prefix("replicas: "))
            .ok_or_else(incomplete)?;
        let mut replicas = Vec::new();
        for name in listed.split(',').map(str::trim) {
            if name != "-" {
                replicas.push(name.parse().map_err(io::Error::other)?);
            }
        }
        Ok(Self {
            owner: owner.parse().map_err(io::Error::other)?,
            replicas,
        })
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
        reached: impl Fn(&CounterPlacement) -> bool,
    ) -> io::Result<()> {
        loop {
            consume_budget().await;
            self.count_each_branch_once(ANSWER_BOUND).await?;
            let placed = CounterPlacement::read(self.client).await?;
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
    let mut last = BTreeMap::new();
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(copies) = guest_copies(client).await {
                let held = copies.values().all(|copy| copy.is_newest_on(replicas));
                let complete = copies.len() == BRANCHES.len();
                last = copies;
                if held && complete {
                    return;
                }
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

/// The newest save of one branch's guest and what each replica holds of it.
#[derive(Debug)]
struct GuestCopies {
    published: Option<NonZeroU64>,
    replicated: BTreeMap<ClusterNodeName, Option<NonZeroU64>>,
}

impl GuestCopies {
    fn is_newest_on(&self, replicas: &[ClusterNodeName]) -> bool {
        self.published.is_some()
            && self.replicated.len() == replicas.len()
            && replicas
                .iter()
                .all(|replica| self.replicated.get(replica) == Some(&self.published))
    }
}

async fn guest_copies(
    client: &Client,
) -> io::Result<BTreeMap<Option<BranchKeyFingerprint>, GuestCopies>> {
    let outcome = command(client, "SHOW WASM PROCESSOR counter STATE;").await?;
    let Some(state) = outcome.state else {
        return Err(io::Error::other("the guest state read returned no state"));
    };
    let StateInspectionResult::Page(page) = state.result else {
        return Err(io::Error::other("the guest state read returned no page"));
    };
    let mut copies = BTreeMap::new();
    for unit in page.units {
        let Some(guests) = unit.wasm else {
            return Err(io::Error::other(
                "a unit of the counter reports no guest state",
            ));
        };
        for entry in guests.branches {
            let Some(checkpoint) = entry.checkpoint else {
                return Err(io::Error::other("a branch of the counter reports no save"));
            };
            let mut replicated = BTreeMap::new();
            for replica in checkpoint.replicas {
                replicated.insert(replica.node, replica.replicated_revision);
            }
            copies.insert(
                entry.branch,
                GuestCopies {
                    published: checkpoint.published_revision,
                    replicated,
                },
            );
        }
    }
    Ok(copies)
}
