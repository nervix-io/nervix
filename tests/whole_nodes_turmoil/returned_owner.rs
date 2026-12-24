//! The whole-node check of a replica whose acknowledgement of a stored copy never reached the owner.
//! The link between the two breaks for so long that each drops the other from its live members, which
//! ends the acknowledgement. The owner offers each revision once and has no newer one to offer, so
//! it learns of the copy only because the replica acknowledges it again once the owner is back.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The graph whose WASM processor saves its guest's state after every record, its
//!   placement on two nodes, how these part and come back together, and the plan that loses the
//!   acknowledgement of one checkpoint.
//! - **Depends on.** The whole-node fixture's faults, the harness controls of gossip and of a
//!   replica's acknowledgements, the checked-in counting guest, and client sessions.
//! - **Must not know.** How a replica acknowledges a copy or what the owner records of it.

use std::{
    io,
    num::{NonZeroU32, NonZeroU64},
    path::Path,
    time::Duration,
};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{Client, ProducerOutcome};
use nervix_models::{ClientProducerLimits, ClusterNodeName, ParseAsType, SchemaField};
use nervix_primitives::{
    sync::StdArc,
    task::consume_budget,
    time::{sleep, timeout},
};
use nervix_server::ConfiguredFaultInjection;

use super::{
    Fault, FaultRequest, NODES, POLL, READY, SemanticTrace, WORKSPACE, command, domain, host_name,
    mpsc, request, upload, wait_for_status_line,
};

/// The directory whose guest counts the records of its branch and saves that count after each. The
/// chaos suite uploads the same file, and `just test-chaos-wasm-fixture` holds it to the guest ABI.
const COUNTING_GUEST: &str = "scripts/chaos/fixtures/wasm/processors";

/// A counting guest whose state is saved after every record. The guest declares the fields of its
/// record and the name of the relay it emits to.
const COUNTING_GRAPH: &str = "
    CREATE SCHEMA event (
        event_id STRING, branch_name STRING, sequence I64, branch_index I64, dedup_key STRING,
        content STRING
    );
    CREATE SCHEMA counted_event (
        event_id STRING, branch_name STRING, sequence I64, branch_index I64, dedup_key STRING,
        content STRING, branch_count I64
    );
    CREATE SCHEMA tenant_branch ( branch_name STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
    CREATE RELAY chaos_counted SCHEMA counted_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR event_in FROM SCHEMA event
        MODE ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET branch_name = message.branch_name
        FLUSH IMMEDIATE;
    CREATE WASM PROCESSOR counter FROM events
        USING RESOURCE counting_guest VERSION 1 FILE 'branch-counter.wat'
        MAX FUEL 100000000 MAX MEMORY 16MiB MAX TABLE ELEMENTS 0
        PARAMETRIZED BY by_tenant
        TO chaos_counted
            SET event_id = event_id, branch_name = branch_name, sequence = sequence,
                branch_index = branch_index, dedup_key = dedup_key, content = content,
                branch_count = branch_count
        ON REJECTED STATE PRESERVE;
";

/// How long the plan lets the replica store everything that was on its way to it, before the link
/// breaks and once an acknowledgement ended: several round trips and synchronizations.
pub(super) const SETTLE: Duration = Duration::from_secs(3);

/// How long an exchange of gossip with the owner waits before it fails while the plan blocks it.
const GOSSIP_DELAY: Duration = Duration::from_secs(5);

/// How soon the owner must count the copy once the two nodes can reach each other again. Membership
/// lists the owner again with its next health round, and the acknowledgement then sets out at once.
pub(super) const RETURN_BOUND: Duration = Duration::from_secs(30);

/// The newest checkpoint of the counter's one branch is stored, and its one replica reported it.
const CONFIRMED: CheckpointCounts = CheckpointCounts {
    branches: 1,
    awaiting_storage: 0,
    awaiting_replicas: 0,
    failed: 0,
};

/// The newest checkpoint of the counter's one branch is stored, and its one replica has not
/// reported it.
pub(super) const UNCONFIRMED: CheckpointCounts = CheckpointCounts {
    awaiting_replicas: 1,
    ..CONFIRMED
};

pub(super) async fn returned_owner_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let nodes = CountingNodes::assign(sessions, leader)?;
    nodes.start_counting().await?;
    let CountingNodes {
        session,
        owner,
        replica,
        ref owner_node,
        ref replica_node,
        ..
    } = nodes;
    publish(session, 1).await?;
    wait_until_confirmed(session, replica, "first", READY).await?;
    trace.record(
        "observer",
        format!("the counter runs on {owner} and {replica} confirmed its first checkpoint"),
    );

    pauses.hold_replica_acknowledgements(replica_node.clone(), owner_node.clone());
    // No record waits for a copy, so this one is answered while the acknowledgement is held.
    publish(session, 2).await?;
    timeout(
        READY,
        pauses.wait_for_held_replica_acknowledgement(replica_node, owner_node),
    )
    .await
    .map_err(|_| io::Error::other(format!("{replica} never acknowledged the second record")))?;
    // The list of branches and the branch's checkpoint are acknowledged each on its own. Once both
    // are stored, the broken link can lose nothing but the acknowledgements.
    sleep(SETTLE).await;
    nodes.part(faults, pauses).await?;
    pauses.release_replica_acknowledgements(replica_node, owner_node);
    timeout(
        READY,
        pauses.wait_for_undelivered_replica_acknowledgement(replica_node, owner_node),
    )
    .await
    .map_err(|_| io::Error::other(format!("{replica}'s acknowledgement never ended")))?;
    sleep(SETTLE).await;
    let lost = CheckpointCounts::read(session).await?;
    if lost != UNCONFIRMED {
        return Err(io::Error::other(format!(
            "{owner} should still miss the acknowledgement of the second record's checkpoint, \
             which ended undelivered: {lost:?}"
        )));
    }
    trace.record(
        "observer",
        format!(
            "{replica} holds the second record's checkpoint, but its acknowledgement ended with \
             {owner}'s membership"
        ),
    );

    nodes.reunite(faults, pauses).await?;
    wait_until_confirmed(session, replica, "second", RETURN_BOUND).await?;
    trace.record(
        "observer",
        format!(
            "{replica} acknowledged the second record's checkpoint again once {owner} was back"
        ),
    );
    // The branch goes on, and the next checkpoint is acknowledged over the mended link.
    publish(session, 3).await?;
    wait_until_confirmed(session, replica, "third", READY).await?;
    trace.record(
        "observer",
        format!("{replica} acknowledged the third record's checkpoint"),
    );
    Ok(())
}

/// What each simulated node does while the counter runs: the leader takes no unit, one follower owns
/// every unit, and the other keeps the copies.
pub(super) struct CountingNodes<'a> {
    /// A session on the leader, which goes on reaching both followers.
    pub(super) session: &'a Client,
    coordinator: &'static str,
    pub(super) owner: &'static str,
    pub(super) replica: &'static str,
    pub(super) owner_node: ClusterNodeName,
    pub(super) replica_node: ClusterNodeName,
}

impl<'a> CountingNodes<'a> {
    pub(super) fn assign(
        sessions: [&'a Client; NODES.len()],
        leader: &ClusterNodeName,
    ) -> io::Result<Self> {
        let coordinator = host_name(leader)?;
        let mut others = NODES.into_iter().filter(|name| *name != coordinator);
        let (Some(owner), Some(replica), None) = (others.next(), others.next(), others.next())
        else {
            return Err(io::Error::other(format!(
                "the leader {leader} is not one of the three simulated nodes"
            )));
        };
        let session = sessions[NODES
            .into_iter()
            .position(|name| name == coordinator)
            .assured("the leader is one of the simulated nodes")];
        Ok(Self {
            session,
            coordinator,
            owner,
            replica,
            owner_node: owner.parse().assured("a fixture node name is valid"),
            replica_node: replica.parse().assured("a fixture node name is valid"),
        })
    }

    /// Starts the counter where these nodes expect it.
    pub(super) async fn start_counting(&self) -> io::Result<()> {
        start_counting_graph(self.session, self.coordinator, self.owner, self.replica).await
    }

    /// Breaks the link between the owner and its replica until each has dropped the other from its
    /// live members.
    pub(super) async fn part(
        &self,
        faults: &mpsc::Sender<FaultRequest>,
        pauses: &ConfiguredFaultInjection,
    ) -> io::Result<()> {
        request(faults, Fault::Sever(self.owner, self.replica)).await?;
        // Gossip about the owner would reach the replica through the leader, and a message to a live
        // peer waits for its link. The leader goes on hearing both, so nothing moves.
        pauses.block_gossip_for_node(self.owner_node.clone(), GOSSIP_DELAY);
        for (observer, peer) in [
            (&self.replica_node, &self.owner_node),
            (&self.owner_node, &self.replica_node),
        ] {
            consume_budget().await;
            timeout(READY, pauses.wait_until_live_targets_omit(observer, peer))
                .await
                .map_err(|_| io::Error::other(format!("{observer} never dropped {peer}")))?;
        }
        Ok(())
    }

    /// Mends the link that `part` broke, so each lists the other again with a later health round.
    pub(super) async fn reunite(
        &self,
        faults: &mpsc::Sender<FaultRequest>,
        pauses: &ConfiguredFaultInjection,
    ) -> io::Result<()> {
        request(faults, Fault::Mend(self.owner, self.replica)).await?;
        pauses.restore_gossip_for_node(&self.owner_node);
        Ok(())
    }
}

/// Uploads the counting guest and starts its graph with every unit on `owner`, so its one replica
/// is `replica`: the leader takes no unit, and the link the plan breaks carries nothing but copies.
async fn start_counting_graph(
    session: &Client,
    coordinator: &str,
    owner: &str,
    replica: &str,
) -> io::Result<()> {
    command(session, &format!("CORDON NODE {coordinator};")).await?;
    command(session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    session.set_domain(Some(domain())).await;
    command(session, "CREATE RESOURCE counting_guest;").await?;
    let guest = Path::new(WORKSPACE).join(COUNTING_GUEST);
    upload(session, "counting_guest", &guest).await?;
    command(session, "BEGIN;").await?;
    command(session, COUNTING_GRAPH).await?;
    command(session, "COMMIT;").await?;
    command(session, "START;").await?;
    for entity in [
        "INGESTOR event_in",
        "RELAY events",
        "RELAY chaos_counted",
        "WASM PROCESSOR counter",
    ] {
        consume_budget().await;
        command(
            session,
            &format!("RELOCATE {entity} ONTO NODE {owner} IGNORE PREFERENCES;"),
        )
        .await?;
    }
    let placed = [format!("owner={owner}"), format!("replicas={replica}")];
    wait_for_status_line(
        session,
        "wasm_processor",
        "counter",
        &format!("on {owner} with a replica on {replica}"),
        |fields| placed.iter().all(|field| fields.contains(&field.as_str())),
    )
    .await?;
    Ok(())
}

/// What the counter's owner reports of the newest checkpoints of its branches: how many branches
/// have one, and how many of those still miss something.
///
/// `DESCRIBE` counts them from the owner's own records. `SHOW WASM PROCESSOR counter STATE` names
/// their revisions too, but it has the guest describe its state on a scheduler of its own, which
/// cannot start inside the simulation's.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct CheckpointCounts {
    branches: u64,
    awaiting_storage: u64,
    awaiting_replicas: u64,
    failed: u64,
}

impl CheckpointCounts {
    pub(super) async fn read(session: &Client) -> io::Result<Self> {
        let described = command(session, "DESCRIBE WASM PROCESSOR counter;").await?;
        let count = |name: &str| {
            let reported = described
                .message
                .lines()
                .find_map(|line| line.trim().strip_prefix(name)?.strip_prefix(": "));
            let Some(reported) = reported else {
                return Err(io::Error::other(format!(
                    "the counter's description counts no '{name}': {}",
                    described.message
                )));
            };
            reported.parse().map_err(io::Error::other)
        };
        Ok(Self {
            branches: count("state structures")?,
            awaiting_storage: count("checkpoints awaiting local storage")?,
            awaiting_replicas: count("checkpoints awaiting replicas")?,
            failed: count("failed checkpoints")?,
        })
    }

    /// Waits for at most `bound` until the owner reports these counts. When it does not, `missing`
    /// says what did not happen, and the error adds what the owner reported last.
    async fn wait(self, session: &Client, bound: Duration, missing: String) -> io::Result<()> {
        let mut latest = None;
        let reported = timeout(bound, async {
            loop {
                consume_budget().await;
                let read = Self::read(session).await;
                if let Ok(counts) = &read
                    && *counts == self
                {
                    return;
                }
                latest = Some(read);
                sleep(POLL).await;
            }
        })
        .await;
        reported.map_err(|_| io::Error::other(format!("{missing} within {bound:?}: {latest:?}")))
    }
}

/// Waits for at most `bound` until the owner counts `replica`'s copy of the newest checkpoint, the
/// one of the `ordinal` record.
pub(super) async fn wait_until_confirmed(
    session: &Client,
    replica: &str,
    ordinal: &str,
    bound: Duration,
) -> io::Result<()> {
    let missing = format!(
        "the owner did not learn that {replica} holds the checkpoint of the {ordinal} record"
    );
    CONFIRMED.wait(session, bound, missing).await
}

/// Waits until `owner` has stored the newest checkpoint, the one of the `ordinal` record, and misses
/// nothing but its replica's copy. An owner writes its states at an interval.
pub(super) async fn wait_until_stored(
    session: &Client,
    owner: &str,
    ordinal: &str,
) -> io::Result<()> {
    let missing = format!(
        "{owner} did not report that the checkpoint of the {ordinal} record is stored and misses \
         only its replica's copy"
    );
    UNCONFIRMED.wait(session, READY, missing).await
}

/// Sends one record of the tenant `acme` and waits until it is answered.
pub(super) async fn publish(session: &Client, sequence: i64) -> io::Result<()> {
    let limits = ClientProducerLimits {
        batches: NonZeroU32::MIN,
        bytes: NonZeroU64::new(65_536).assured("the test permits one small Arrow batch"),
    };
    let field = |name: &str, ty| SchemaField {
        name: name.parse().assured("the fixture column name is valid"),
        ty,
        optional: false,
        sensitive: false,
    };
    let fields = vec![
        field("event_id", ParseAsType::String),
        field("branch_name", ParseAsType::String),
        field("sequence", ParseAsType::I64),
        field("branch_index", ParseAsType::I64),
        field("dedup_key", ParseAsType::String),
        field("content", ParseAsType::String),
    ];
    let name = "event_in"
        .parse()
        .assured("the fixture ingestor name is valid");
    let producer = session
        .open_ingestor(domain(), name, fields, limits)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let event = format!("event-{sequence}");
    let batch = RecordBatch::try_new(
        StdArc::new(producer.arrow_schema()),
        vec![
            StdArc::new(StringArray::from(vec![event.as_str()])),
            StdArc::new(StringArray::from(vec!["acme"])),
            StdArc::new(Int64Array::from(vec![sequence])),
            StdArc::new(Int64Array::from(vec![sequence])),
            StdArc::new(StringArray::from(vec![event.as_str()])),
            StdArc::new(StringArray::from(vec!["counted"])),
        ],
    )
    .map_err(io::Error::other)?;
    let batch = producer
        .batch(&batch)
        .map_err(|report| io::Error::other(report.into_error()))?;
    let outcome = producer
        .send(batch)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    if outcome != ProducerOutcome::Completed {
        return Err(io::Error::other(format!(
            "the producer did not confirm record {sequence}: {outcome:?}"
        )));
    }
    Ok(())
}
