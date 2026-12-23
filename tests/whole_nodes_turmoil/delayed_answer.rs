//! The whole-node check of a branch that waits for an answer from another node: its `TTL` counts
//! from the moment the answer arrives, however long the link between the two nodes held it.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** A graph that passes records on to another node, and the plan that holds the link
//!   under one record's answer for longer than the `TTL` of the branch that waits for it, while a
//!   branch that waits for nothing ends.
//! - **Depends on.** The whole-node fixture's faults, client sessions and branch descriptions.
//! - **Must not know.** How a node counts what a branch has in motion.

use std::{io, time::Duration};

use meticulous::OptionExt as _;
use nervix_primitives::time::Instant;

use super::{
    AbortOnDropHandle, Client, ClusterNodeName, Fault, FaultRequest, NODES, POLL, READY,
    SemanticTrace, branch_existence, command, consume_budget, domain, mpsc, publish_tenant_into,
    request, sleep, sleep_until, spawn, timeout, wait_for_existence,
};

/// The `TTL` of `by_sender` in [`DELAYED_ANSWER_GRAPH`].
const SENDER_TTL: Duration = Duration::from_secs(5);
/// How much later than the `TTL` the observer looks, and how much later it accepts the removal.
const MARGIN: Duration = Duration::from_secs(2);

/// A record enters a branch of `by_sender` on `{sender}`. The attached reingestor on `{receiver}`
/// passes it on into a branch of `by_receiver`, where it waits at the junction for its permit. The
/// first branch then has nothing in hand but the answer it waits for. Two relays required on
/// `{decider}` draw the partition of `by_sender` there, as a partition prefers the node that owns
/// most of the relay partitions carrying its keys, so the partition hears both other nodes while
/// the link between them is held.
const DELAYED_ANSWER_GRAPH: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_branch ( tenant STRING );
    CREATE PARAMETRIZER by_sender SCHEMA tenant_branch TTL 5s MAX BRANCHES 4 EVICT LRU;
    CREATE PARAMETRIZER by_receiver SCHEMA tenant_branch TTL 1h MAX BRANCHES 4 EVICT LRU;
    CREATE RELAY incoming SCHEMA tenant_event PARAMETRIZED BY by_sender;
    CREATE RELAY decider_anchor SCHEMA tenant_event PARAMETRIZED BY by_sender;
    CREATE RELAY second_decider_anchor SCHEMA tenant_event PARAMETRIZED BY by_sender;
    CREATE RELAY received SCHEMA tenant_event PARAMETRIZED BY by_receiver;
    CREATE RELAY permits SCHEMA tenant_event PARAMETRIZED BY by_receiver
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY permitted SCHEMA tenant_event PARAMETRIZED BY by_receiver;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 2m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO incoming INHERIT ALL PARAMETRIZED BY by_sender SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE CLIENT PRODUCER INGESTOR permit_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 2m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO permits INHERIT ALL PARAMETRIZED BY by_receiver SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE REINGESTOR pass_on FROM incoming ATTACHED
        TO received INHERIT ALL PARAMETRIZED BY by_receiver SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE JUNCTION gate FROM received PARAMETRIZED BY by_receiver
        USING MATERIALIZED STATE permits REQUIRED WAIT
        TO permitted INHERIT ALL FLUSH IMMEDIATE;
    CREATE PLACEMENT deciding FOR decider_anchor, second_decider_anchor
        REQUIRE NODES WHERE node.name = '{decider}';
    CREATE PLACEMENT sending FOR tenant_in, incoming
        REQUIRE NODES WHERE node.name = '{sender}';
    CREATE PLACEMENT receiving FOR permit_in, pass_on, received, permits, gate, permitted
        REQUIRE NODES WHERE node.name = '{receiver}';
";

/// Beta's record is answered at once, and acme's waits. Every message between the two nodes is then
/// held while the receiving node finishes acme's record, so its answer stays on the link past the
/// `TTL` of the branch that waits for it. Beta's branch expires meanwhile, so the partition can
/// decide. Acme's is still there when its answer arrives, and expires one `TTL` after that.
pub(super) async fn delayed_answer_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut others = NODES
        .into_iter()
        .zip(sessions)
        .filter(|(name, _)| *name != leader.as_str());
    let (Some((sender, sender_session)), Some((receiver, receiver_session)), None) =
        (others.next(), others.next(), others.next())
    else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let leader_session = sessions[NODES
        .into_iter()
        .position(|name| name == leader.as_str())
        .assured("the leader is one of the simulated nodes")];
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(
        leader_session,
        &DELAYED_ANSWER_GRAPH
            .replace("{decider}", leader.as_str())
            .replace("{sender}", sender)
            .replace("{receiver}", receiver),
    )
    .await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;

    publish_tenant_into(receiver_session, "permit_in", "beta", 1).await?;
    publish_tenant_into(sender_session, "tenant_in", "beta", 1).await?;
    trace.record("observer", "beta's record was answered");
    let producer = sender_session.clone();
    let sending = AbortOnDropHandle::new(spawn(async move {
        publish_tenant_into(&producer, "tenant_in", "acme", 1).await
    }));
    wait_for_existence(receiver_session, "received", "acme", "exists").await?;
    // The junction parks the record within a few ticks of its branch.
    sleep(POLL).await;
    request(faults, Fault::Hold(sender, receiver)).await?;
    let held_at = Instant::now();
    trace.record(
        "observer",
        format!(
            "{receiver} waits with acme's record; every message between {sender} and {receiver} \
             is held"
        ),
    );
    publish_tenant_into(receiver_session, "permit_in", "acme", 2).await?;
    wait_for_permitted(receiver_session, 2).await?;
    trace.record(
        "observer",
        format!("{receiver} finished acme's record, and its answer is held"),
    );

    sleep_until(held_at + SENDER_TTL + MARGIN).await;
    if branch_exists(sender_session, "beta").await? {
        return Err(io::Error::other(
            "beta's branch waits for nothing and did not expire while the link was held",
        ));
    }
    require_acme(sender_session, "while its answer was held").await?;
    if sending.is_finished() {
        return Err(io::Error::other(
            "the producer heard of its record before the answer could arrive",
        ));
    }
    trace.record(
        "observer",
        format!("beta's branch expired while {sender} still holds acme's after its TTL"),
    );
    request(faults, Fault::Release(sender, receiver)).await?;
    let released_at = Instant::now();
    timeout(READY, sending)
        .await
        .map_err(|_| io::Error::other("the producer never heard of its record"))?
        .map_err(io::Error::other)??;
    trace.record("observer", "the held answer arrived");

    sleep_until(released_at + SENDER_TTL - POLL).await;
    require_acme(sender_session, "less than one TTL after its answer arrived").await?;
    wait_for_existence(sender_session, "incoming", "acme", "not exists").await?;
    let idle = released_at.elapsed();
    if idle > SENDER_TTL + MARGIN {
        return Err(io::Error::other(format!(
            "acme's branch was still there {idle:?} after its answer was released"
        )));
    }
    trace.record(
        "observer",
        format!("{sender} removed acme's branch one TTL after the answer arrived"),
    );
    Ok(())
}

/// Whether `tenant`'s branch of `by_sender` exists.
async fn branch_exists(client: &Client, tenant: &str) -> io::Result<bool> {
    let statement = format!("DESCRIBE RELAY incoming WHERE (tenant = '{tenant}');");
    let described = command(client, &statement).await?;
    match branch_existence(&described.message) {
        Some("exists") => Ok(true),
        Some("not exists") => Ok(false),
        Some(_) | None => Err(io::Error::other(format!(
            "the relay did not say whether {tenant}'s branch exists: {}",
            described.message
        ))),
    }
}

/// Fails unless acme's branch of `by_sender` exists.
async fn require_acme(client: &Client, when: &str) -> io::Result<()> {
    if !branch_exists(client, "acme").await? {
        return Err(io::Error::other(format!("acme's branch expired {when}")));
    }
    Ok(())
}

/// Waits until the junction has passed `records` records on.
async fn wait_for_permitted(client: &Client, records: u64) -> io::Result<()> {
    let total = format!("total={records}");
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "DESCRIBE JUNCTION gate;").await
                && outcome.message.lines().any(|line| {
                    let line = line.trim_start();
                    line.starts_with("messages_total sent relay=permitted ")
                        && line.split_whitespace().any(|field| field == total)
                })
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the junction never passed acme's record on"))
}
