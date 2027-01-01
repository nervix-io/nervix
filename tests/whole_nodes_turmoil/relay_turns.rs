//! The whole-node check of a branch's one place in a relay, for which senders on two other nodes
//! wait. The place goes to them in the order in which their batches reached the relay's node, a
//! broken link holds nobody else up, and every row arrives once.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The graph in which two nodes write into a relay on the third, the line their batches
//!   form while nothing reads the relay, and what the relay's reader and the senders must observe
//!   once it reads again.
//! - **Depends on.** The whole-node fixture's faults, placement and client sessions, and the seam
//!   that keeps the emitters of a domain from reading their relays.
//! - **Must not know.** How a relay keeps its line, or how a delivery waits for its place.

use std::{
    io,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use arrow_array::Int64Array;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{Client, EmitterConsumer};
use nervix_models::{ClientConsumerLimits, ClusterNodeName, ParseAsType, SchemaField};
use nervix_primitives::{
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::{sleep, timeout},
};
use nervix_server::ConfiguredFaultInjection;

use super::{
    DOMAIN, Fault, FaultRequest, NODES, READY, SemanticTrace, command, domain, host_name, mpsc,
    request,
    required_wait::{place, publish},
};

/// The schemas, the relay and its one reader. The relay declares no capacity, so each of its
/// branches has one place. The emitter sends a row at a time, and asks its relay for the next batch
/// only once the client acknowledged the row before. A parametrizer partition runs on the node that
/// owns the most relays with its keys, so the relay's node also decides about the branches.
const RELAY_GRAPH: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_branch ( tenant STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY incoming SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT CONSUMER EMITTER events_out FROM incoming TO SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE;
    CREATE PLACEMENT line FOR incoming, events_out REQUIRE NODES WHERE node.name = '{owner}';
";

/// The ingestors in the order in which they get in line, by turns on the two nodes that send. Each
/// confirms its batch only once the emitter's client acknowledged the row.
const SENDERS: [Sender; 4] = [
    Sender {
        ingestor: "near_first",
        side: Side::Near,
    },
    Sender {
        ingestor: "far_first",
        side: Side::Far,
    },
    Sender {
        ingestor: "near_second",
        side: Side::Near,
    },
    Sender {
        ingestor: "far_second",
        side: Side::Far,
    },
];

/// How long a batch gets to reach its place in the line before the next one is sent, and how long
/// the plan listens for a row that must not come: many times what a batch takes across a link.
const SETTLE: Duration = Duration::from_secs(1);

/// How long the link stays broken where the plan lets the nodes notice it: longer than a connection
/// outlives its unanswered pings. The leader reaches both nodes, so neither leaves the cluster.
const NOTICED_BREAK: Duration = Duration::from_secs(8);

struct Sender {
    ingestor: &'static str,
    side: Side,
}

impl Sender {
    /// The node the ingestor runs on, out of the two that send.
    fn node<'a>(&self, near: &'a str, far: &'a str) -> &'a str {
        match self.side {
            Side::Near => near,
            Side::Far => far,
        }
    }
}

/// The node an ingestor runs on, seen from the relay's node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    /// The leader's node, whose link to the relay's node never breaks.
    Near,
    /// The node whose link to the relay's node breaks.
    Far,
}

/// A batch in the line, and its producer's wait for its confirmation.
struct Waiting {
    value: i64,
    side: Side,
    confirmed: AbortOnDropHandle<io::Result<()>>,
}

/// The sessions through which the ingestors get their rows, each on the node that runs them.
struct Producers<'a> {
    near: &'a Client,
    far: &'a Client,
}

impl Producers<'_> {
    /// Sends `values` one after another, each through the ingestor whose turn it is, so that their
    /// batches reach the relay's node in this order.
    async fn form_line(&self, values: [i64; SENDERS.len()]) -> Vec<Waiting> {
        let mut line = Vec::with_capacity(values.len());
        for (sender, value) in SENDERS.iter().zip(values) {
            consume_budget().await;
            let session = match sender.side {
                Side::Near => self.near.clone(),
                Side::Far => self.far.clone(),
            };
            let ingestor = sender.ingestor;
            line.push(Waiting {
                value,
                side: sender.side,
                confirmed: AbortOnDropHandle::new(spawn(async move {
                    publish(&session, ingestor, "acme", value).await
                })),
            });
            sleep(SETTLE).await;
        }
        line
    }
}

pub(super) async fn relay_turns_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let near = host_name(leader)?;
    let mut others = NODES.into_iter().filter(|name| *name != near);
    let (Some(owner), Some(far), None) = (others.next(), others.next(), others.next()) else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let session_on = |node: &str| {
        sessions[NODES
            .into_iter()
            .position(|name| name == node)
            .assured("the plan names simulated nodes only")]
    };
    let leader_session = session_on(near);
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(leader_session, &RELAY_GRAPH.replace("{owner}", owner)).await?;
    for sender in &SENDERS {
        consume_budget().await;
        command(leader_session, &sender_statements(sender, near, far)).await?;
    }
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    place(leader_session, "relay", "incoming", owner).await?;
    place(leader_session, "emitter", "events_out", owner).await?;
    for sender in &SENDERS {
        consume_budget().await;
        let node = sender.node(near, far);
        place(leader_session, "ingestor", sender.ingestor, node).await?;
    }
    trace.record(
        "observer",
        format!("incoming runs on {owner}, and {near} and {far} send into it"),
    );
    let producers = Producers {
        near: leader_session,
        far: session_on(far),
    };
    let consumer = open_consumer(session_on(owner)).await?;

    pauses.hold_emitter_reads(DOMAIN);
    let line = producers.form_line([1, 2, 3, 4]).await;
    all_waiting(&line, "while nothing reads the relay")?;
    pauses.release_emitter_reads(DOMAIN);
    let mut read = Vec::new();
    read_until(&consumer, &mut read, |read| read.len() == line.len()).await?;
    in_order(&read, &line)?;
    all_confirmed(line).await?;
    trace.record(
        "observer",
        "four batches from two nodes got the branch's one place in the order they came",
    );

    pauses.hold_emitter_reads(DOMAIN);
    let line = producers.form_line([5, 6, 7, 8]).await;
    request(faults, Fault::Sever(owner, far)).await?;
    pauses.release_emitter_reads(DOMAIN);
    let mut read = Vec::new();
    // Each sending node holds at most one place in the owner's line at a time, so 5, 6 and 7 are
    // already on the owner while 8 waits on `far` behind 6's admission. While the link is severed,
    // 5, 6 and 7 drain in arrival order and 8 crosses only once the link mends.
    read_until(&consumer, &mut read, |read| read.len() == 3).await?;
    if read != [5, 6, 7] {
        return Err(io::Error::other(format!(
            "the batches already on {owner} arrived out of order: {read:?}"
        )));
    }
    let (near_line, far_line) = by_side(line);
    all_confirmed(near_line).await?;
    all_waiting(&far_line, "while the link to its producer is broken")?;
    trace.record(
        "observer",
        format!("the line kept its order while the link between {owner} and {far} was broken"),
    );
    request(faults, Fault::Mend(owner, far)).await?;
    read_until(&consumer, &mut read, |read| read.len() == SENDERS.len()).await?;
    if read != [5, 6, 7, 8] {
        return Err(io::Error::other(format!(
            "the line after mend arrived out of order: {read:?}"
        )));
    }
    all_confirmed(far_line).await?;
    trace.record(
        "observer",
        format!("{far} learned after the repair that its batches arrived"),
    );

    pauses.hold_emitter_reads(DOMAIN);
    let line = producers.form_line([9, 10, 11, 12]).await;
    request(faults, Fault::Sever(owner, far)).await?;
    sleep(NOTICED_BREAK).await;
    all_waiting(&line, "while nothing reads the relay and a link is broken")?;
    pauses.release_emitter_reads(DOMAIN);
    let mut read = Vec::new();
    read_until(&consumer, &mut read, |read| {
        read.contains(&9) && read.contains(&11)
    })
    .await?;
    trace.record(
        "observer",
        format!("the batches of {near} passed while the connection to {far} was gone"),
    );
    request(faults, Fault::Mend(owner, far)).await?;
    read_until(&consumer, &mut read, |read| {
        read.contains(&10) && read.contains(&12)
    })
    .await?;
    all_confirmed(line).await?;
    nothing_more(&consumer).await?;
    let first = read.iter().position(|value| *value == 9);
    let second = read.iter().position(|value| *value == 11);
    let mut every = read.clone();
    every.sort_unstable();
    if first > second || every != [9, 10, 11, 12] {
        return Err(io::Error::other(format!(
            "each row of the last line must arrive once, 9 before 11: read {read:?}"
        )));
    }
    trace.record(
        "observer",
        "every row of the line whose link broke arrived once",
    );
    Ok(())
}

/// An ingestor that hands every row it gets to the relay at once, as a batch of its own, and its
/// place on one of the two nodes that send.
fn sender_statements(sender: &Sender, near: &str, far: &str) -> String {
    let ingestor = sender.ingestor;
    let node = sender.node(near, far);
    format!(
        "CREATE CLIENT PRODUCER INGESTOR {ingestor} FROM SCHEMA tenant_event
            MODE ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
            ON QUIESCE SUSPEND TIMESTAMP NOW
            TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
            FLUSH IMMEDIATE;
        CREATE PLACEMENT {ingestor}_side FOR {ingestor}
            REQUIRE NODES WHERE node.name = '{node}';"
    )
}

/// Opens the relay's one reader through a session of the node that runs its emitter.
async fn open_consumer(session: &Client) -> io::Result<EmitterConsumer> {
    let field = |name: &str, ty| SchemaField {
        name: name.parse().assured("the fixture column name is valid"),
        ty,
        optional: false,
        sensitive: false,
    };
    let fields = vec![
        field("tenant", ParseAsType::String),
        field("value", ParseAsType::I64),
    ];
    let limits = ClientConsumerLimits {
        batches: NonZeroU32::MIN,
        bytes: NonZeroU64::new(1024 * 1024).assured("the window holds a delivery"),
    };
    let name = "events_out"
        .parse()
        .assured("the fixture emitter name is valid");
    session
        .subscribe_emitter(domain(), name, fields, limits)
        .await
        .map_err(|report| io::Error::other(report.into_error()))
}

/// Reads and acknowledges deliveries, and adds their values to `read` in the order they came, until
/// `enough` says that the plan has what it waits for.
async fn read_until(
    consumer: &EmitterConsumer,
    read: &mut Vec<i64>,
    enough: impl Fn(&[i64]) -> bool,
) -> io::Result<()> {
    while !enough(read) {
        consume_budget().await;
        let delivery = timeout(READY, consumer.next_batch())
            .await
            .map_err(|_| io::Error::other(format!("no row came after {read:?}")))?
            .map_err(|report| io::Error::other(report.into_error()))?
            .ok_or_else(|| io::Error::other(format!("the consumer ended after {read:?}")))?;
        let rows = delivery
            .record_batch()
            .map_err(|report| io::Error::other(report.into_error()))?;
        let values = rows
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| io::Error::other("the value column is I64"))?;
        read.extend(values.values().iter().copied());
        delivery
            .ack()
            .await
            .map_err(|report| io::Error::other(report.into_error()))?;
    }
    Ok(())
}

/// Listens for a row that must not come.
async fn nothing_more(consumer: &EmitterConsumer) -> io::Result<()> {
    match timeout(SETTLE, consumer.next_batch()).await {
        Err(_) => Ok(()),
        Ok(delivery) => Err(io::Error::other(format!(
            "the emitter delivered more than the producers sent, or ended: {}",
            delivery.is_ok()
        ))),
    }
}

/// Refuses a line of which some batch is confirmed already, although no reader took it to its end.
fn all_waiting(line: &[Waiting], when: &str) -> io::Result<()> {
    for waiting in line {
        if waiting.confirmed.is_finished() {
            return Err(io::Error::other(format!(
                "the batch with value {} was answered {when}",
                waiting.value
            )));
        }
    }
    Ok(())
}

/// Waits until the producer of every batch in `line` has its confirmation.
async fn all_confirmed(line: Vec<Waiting>) -> io::Result<()> {
    for waiting in line {
        consume_budget().await;
        timeout(READY, waiting.confirmed)
            .await
            .map_err(|_| {
                io::Error::other(format!(
                    "the producer of value {} never got its confirmation",
                    waiting.value
                ))
            })?
            .map_err(io::Error::other)??;
    }
    Ok(())
}

fn in_order(read: &[i64], line: &[Waiting]) -> io::Result<()> {
    let sent = line.iter().map(|waiting| waiting.value).collect::<Vec<_>>();
    if read != sent {
        return Err(io::Error::other(format!(
            "the batches got in line as {sent:?} and were read as {read:?}"
        )));
    }
    Ok(())
}

/// The batches of the near senders and those of the far ones.
fn by_side(line: Vec<Waiting>) -> (Vec<Waiting>, Vec<Waiting>) {
    line.into_iter()
        .partition(|waiting| waiting.side == Side::Near)
}
