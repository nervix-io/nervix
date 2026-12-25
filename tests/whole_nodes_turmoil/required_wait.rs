//! The whole-node checks of a message that a `REQUIRED WAIT` read parks on a materialized relay
//! whose unit another node owns. The node holding the message keeps a question open on the owner,
//! and the owner's answer releases the message once its row is written there. This holds when the
//! link between them breaks, when the owner is lost and when the unit moves.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The graph whose deduplicator waits for each tenant's materialized row, the placement
//!   of the relay and of the deduplicator on two nodes, and the three plans that disturb the
//!   question the deduplicator's node holds on the relay's owner.
//! - **Depends on.** The whole-node fixture's faults, cluster status and client sessions.
//! - **Must not know.** How the waiting node asks the owner or what the owner reads to answer.

use std::{
    io,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{Client, ProducerOutcome};
use nervix_models::{ClientProducerLimits, ClusterNodeName, ParseAsType, SchemaField};
use nervix_primitives::{
    sync::StdArc,
    task::{AbortOnDropHandle, spawn},
    time::{Instant, sleep, timeout_at},
};

use super::{
    Fault, FaultRequest, NODES, SemanticTrace, command, domain, host_name, mpsc, request,
    wait_for_status_line,
};

/// A deduplicator on `{reader}` that passes each tenant's event on only once the tenant's row of
/// `tenant_state`, on `{owner}`, exists. Both client ingestors confirm a batch only once every row
/// of it is answered, so a parked event's batch completes only once the event is released.
const REMOTE_WAIT_GRAPH: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_branch ( tenant STRING );
    CREATE SCHEMA event_value ( value I64 );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY tenant_state SCHEMA tenant_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY incoming SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY released SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO tenant_state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE CLIENT PRODUCER INGESTOR event_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR gate FROM incoming
        DEDUPLICATE ON SCHEMA event_value INHERIT value MAX TIME 1h
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE tenant_state REQUIRED WAIT
        TO released INHERIT ALL SET value = relay_state.tenant_state.value FLUSH IMMEDIATE;
";

/// How long the plans let a parked event settle before they disturb its question, and how long
/// they watch it stay parked: long enough for the event to park, for its node to ask the owner and
/// for the owner's first answer to cross, several times over.
const SETTLE: Duration = Duration::from_secs(3);

/// How soon a parked event must be released once its row is written on a reachable owner. The old
/// wait asked the owner again once a second; the held question answers as the row is written, so
/// the release takes only the hops between the nodes.
const RELEASE_BOUND: Duration = Duration::from_secs(2);

/// How soon a parked event must be released once the broken link between its node and the owner
/// is mended. Pings find the broken connection within one ping interval and timeout, 5 s and 2.5 s
/// at the 10 s node unavailability timeout; the question is sent again over a new connection and
/// answered at once, which takes well under the rest.
const MENDED_RELEASE_BOUND: Duration = Duration::from_secs(15);

/// What the question that a parked `REQUIRED WAIT` read holds on the owner of its materialized
/// relay's unit meets before the row it waits for is written.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RemoteWaitFault {
    /// The link between the parked event's node and the owner breaks while the owner holds the
    /// question, the row is written while it is broken, and the link returns.
    LinkBreak,
    /// The owner crashes while it holds the question, failover names a new owner, and the row is
    /// written there.
    OwnerLoss,
    /// The relay's unit moves to the third node while its owner holds the question, and the row is
    /// written on the new owner.
    Relocation,
}

pub(super) async fn remote_wait_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
    fault: RemoteWaitFault,
) -> io::Result<()> {
    let coordinator = host_name(leader)?;
    let mut others = NODES.into_iter().filter(|name| *name != coordinator);
    let (Some(owner), Some(reader), None) = (others.next(), others.next(), others.next()) else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let leader_session = sessions[NODES
        .into_iter()
        .position(|name| name == coordinator)
        .assured("the leader is one of the simulated nodes")];
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(leader_session, REMOTE_WAIT_GRAPH).await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    // The rows of `tenant_state` reach it through the leader, which every plan keeps reachable from
    // the relay's owner, whichever node that is.
    for (keyword, kind, name, node) in [
        ("RELAY", "relay", "tenant_state", owner),
        ("INGESTOR", "ingestor", "tenant_in", coordinator),
        ("RELAY", "relay", "incoming", reader),
        ("RELAY", "relay", "released", reader),
        ("DEDUPLICATOR", "deduplicator", "gate", reader),
        ("INGESTOR", "ingestor", "event_in", reader),
    ] {
        command(
            leader_session,
            &format!("RELOCATE {keyword} {name} ONTO NODE {node} IGNORE PREFERENCES;"),
        )
        .await?;
        place(leader_session, kind, name, node).await?;
    }
    trace.record(
        "observer",
        format!("tenant_state runs on {owner}, the deduplicator that waits for it on {reader}"),
    );
    if fault == RemoteWaitFault::Relocation {
        // A row the move carries to the new owner.
        publish(leader_session, "tenant_in", "beta", 2).await?;
    }
    let parked = begin_parked_event(leader_session, "acme", 10);
    sleep(SETTLE).await;
    still_parked(&parked, "before any row of acme was written")?;
    trace.record(
        "observer",
        format!("acme's event is parked on {reader} while {owner} holds its question"),
    );
    match fault {
        RemoteWaitFault::LinkBreak => {
            request(faults, Fault::Sever(owner, reader)).await?;
            publish(leader_session, "tenant_in", "acme", 1).await?;
            trace.record(
                "observer",
                format!("acme's row was written on {owner} while its link to {reader} is broken"),
            );
            sleep(SETTLE).await;
            still_parked(
                &parked,
                "while the owner's answer could not cross the broken link",
            )?;
            request(faults, Fault::Mend(owner, reader)).await?;
            let mended = Instant::now();
            let took = released_within(parked, mended, MENDED_RELEASE_BOUND).await?;
            trace.record(
                "observer",
                format!("acme's event was released {took:?} after the link was mended"),
            );
        }
        RemoteWaitFault::OwnerLoss => {
            request(faults, Fault::Crash(owner)).await?;
            trace.record("observer", format!("crashed {owner}"));
            let survivors = [coordinator, reader].map(|survivor| format!("owner={survivor}"));
            let taken_over = wait_for_status_line(
                leader_session,
                "relay",
                "tenant_state",
                &format!("taken over from {owner}"),
                |fields| {
                    survivors
                        .iter()
                        .any(|survivor| fields.contains(&survivor.as_str()))
                },
            )
            .await?;
            still_parked(&parked, "before any owner held a row of acme")?;
            trace.record(
                "observer",
                format!("failover moved tenant_state: {taken_over}"),
            );
            publish(leader_session, "tenant_in", "acme", 1).await?;
            let written = Instant::now();
            let took = released_within(parked, written, RELEASE_BOUND).await?;
            trace.record(
                "observer",
                format!("acme's event was released {took:?} after its row reached the new owner"),
            );
        }
        RemoteWaitFault::Relocation => {
            command(
                leader_session,
                &format!("RELOCATE RELAY tenant_state ONTO NODE {coordinator} IGNORE PREFERENCES;"),
            )
            .await?;
            place(leader_session, "relay", "tenant_state", coordinator).await?;
            still_parked(
                &parked,
                "after the move, before any row of acme was written",
            )?;
            trace.record(
                "observer",
                format!("tenant_state moved from {owner} to {coordinator} with beta's row"),
            );
            publish(leader_session, "tenant_in", "acme", 1).await?;
            let written = Instant::now();
            let took = released_within(parked, written, RELEASE_BOUND).await?;
            trace.record(
                "observer",
                format!("acme's event was released {took:?} after its row reached the new owner"),
            );
        }
    }
    Ok(())
}

/// Waits until the leader's cluster status places the graph node `kind` `name` on `node`.
pub(super) async fn place(client: &Client, kind: &str, name: &str, node: &str) -> io::Result<()> {
    let placed = format!("owner={node}");
    wait_for_status_line(client, kind, name, &format!("placed on {node}"), |fields| {
        fields.contains(&placed.as_str())
    })
    .await?;
    Ok(())
}

/// Sends `tenant`'s event through `event_in` from a task of its own, which ends once the batch
/// completes: only once the deduplicator released the event.
fn begin_parked_event(
    session: &Client,
    tenant: &'static str,
    value: i64,
) -> AbortOnDropHandle<io::Result<()>> {
    let session = session.clone();
    AbortOnDropHandle::new(spawn(async move {
        publish(&session, "event_in", tenant, value).await
    }))
}

fn still_parked(parked: &AbortOnDropHandle<io::Result<()>>, when: &str) -> io::Result<()> {
    if parked.is_finished() {
        return Err(io::Error::other(format!(
            "acme's event was released {when}"
        )));
    }
    Ok(())
}

/// Waits for the parked event's batch to complete within `bound` of `since`, and returns how long
/// after `since` it did.
async fn released_within(
    parked: AbortOnDropHandle<io::Result<()>>,
    since: Instant,
    bound: Duration,
) -> io::Result<Duration> {
    let deadline = since
        .checked_add(bound)
        .assured("the bound after a simulated instant is representable");
    let released = timeout_at(deadline, parked).await.map_err(|_| {
        io::Error::other(format!(
            "acme's event was not released within {bound:?} of its row becoming reachable"
        ))
    })?;
    released.map_err(io::Error::other)??;
    Ok(since.elapsed())
}

/// Sends one row of `tenant` with `value` through the client ingestor `ingestor`, and waits until
/// its batch completes.
pub(super) async fn publish(
    client: &Client,
    ingestor: &str,
    tenant: &str,
    value: i64,
) -> io::Result<()> {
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
        field("tenant", ParseAsType::String),
        field("value", ParseAsType::I64),
    ];
    let name = ingestor
        .parse()
        .assured("the fixture ingestor name is valid");
    let producer = client
        .open_ingestor(domain(), name, fields, limits)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let batch = RecordBatch::try_new(
        StdArc::new(producer.arrow_schema()),
        vec![
            StdArc::new(StringArray::from(vec![tenant])),
            StdArc::new(Int64Array::from(vec![value])),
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
            "the producer did not confirm {tenant}'s batch through {ingestor}: {outcome:?}"
        )));
    }
    Ok(())
}
