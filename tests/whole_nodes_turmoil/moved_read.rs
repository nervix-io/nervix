//! The whole-node checks of a read that takes a relay's materialized state in small replies while
//! one of the relay's partitions moves. The read goes through a node that runs none of the relay. A
//! reply planned before the move goes on after it, and the read returns every row once. This holds
//! when that node learns of the move later than the partition's former owner, and when it can no
//! longer reach that former owner.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The partitioned relay whose state is read, its rows, the placement of its two
//!   partitions, and the two plans that move one of them under a reply.
//! - **Depends on.** The whole-node fixture's faults, the pauses of a reply before a page and of a
//!   relocation before its commit, cluster status and client sessions.
//! - **Must not know.** How a reply is planned again, or which node answers for a partition.

use std::{io, time::Duration};

use meticulous::OptionExt as _;
use nervix_client_core::Client;
use nervix_client_wire::{CellView, StateInspectionResult, StateTableColumnScope, StateTablePage};
use nervix_models::{ClusterNodeName, DomainNodeRef, ModelKind, StateInspectionRejection, Unit};
use nervix_primitives::{
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::{sleep, timeout},
};
use nervix_server::ConfiguredFaultInjection;

use super::{
    Fault, FaultRequest, NODES, POLL, READY, SemanticTrace, command, domain, host_name, mpsc,
    publish_tenant, request, wait_for_held_rows, wait_for_status_line,
};

/// A relay of two partitions that keeps the last event of every tenant. Its client ingestor
/// confirms a batch once the relay has applied the batch's row.
const PARTITIONED_STATE: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_key ( tenant STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;
    CREATE RELAY tenant_state SCHEMA tenant_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO tenant_state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
";

/// The partition that moves while a reply is about to ask for its rows.
const MOVING: u32 = 1;

/// How many rows one reply holds: fewer than a partition has, so the second reply begins in the
/// partition that stays and goes on in the one that moves.
const REPLY_ROWS: usize = 2;

/// How long the reply has to ask the partition's former owner and to hear that the partition moved,
/// many times over. No ping between two nodes fails in that time.
const SETTLE: Duration = Duration::from_millis(500);

/// What the node a read goes through meets while one of the relay's partitions moves.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MovedReadFault {
    /// The leader's messages to that node are held while the partition moves, so the partition's
    /// former owner knows of the move first.
    MoveLearnedLate,
    /// The link between that node and the partition's former owner breaks before the move, and
    /// returns only once the read has come to its end.
    FormerOwnerUnreachable,
}

/// One row of the relay's materialized state, with the partition that answered it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct TenantRow {
    partition: u32,
    tenant: String,
    value: i64,
}

impl TenantRow {
    fn new(partition: u32, tenant: &str, value: i64) -> Self {
        Self {
            partition,
            tenant: tenant.to_owned(),
            value,
        }
    }

    /// The rows of `page`, in its order.
    fn all_of(page: &StateTablePage) -> io::Result<Vec<Self>> {
        let column = |scope, name: &str| {
            page.columns
                .iter()
                .position(|column| column.scope == scope && column.field.name.as_str() == name)
                .ok_or_else(|| io::Error::other(format!("the state table has no column {name}")))
        };
        let partition = column(StateTableColumnScope::Partition, "partition")?;
        let tenant = column(StateTableColumnScope::Branch, "tenant")?;
        let value = column(StateTableColumnScope::State, "value")?;
        let mut rows = Vec::new();
        for frame in &page.frames {
            for row in frame.batch().rows() {
                let cells = (row.get(partition), row.get(tenant), row.get(value));
                let (
                    Some(CellView::U32(partition)),
                    Some(CellView::String(tenant)),
                    Some(CellView::I64(value)),
                ) = cells
                else {
                    return Err(io::Error::other(format!(
                        "a row holds other cells than the relay's schema: {cells:?}"
                    )));
                };
                rows.push(Self::new(partition, tenant, value));
            }
        }
        Ok(rows)
    }
}

/// One reply of the read.
struct Reply {
    rows: Vec<TenantRow>,
    continuation: Option<String>,
}

/// What a node answers when a client asks for the next reply.
enum Answer {
    Rows(Reply),
    Refused(StateInspectionRejection),
}

impl Answer {
    /// The reply, which nothing may have refused.
    fn reply(self) -> io::Result<Reply> {
        match self {
            Self::Rows(reply) => Ok(reply),
            Self::Refused(reason) => Err(io::Error::other(format!(
                "a reply that was planned before the move was refused with {reason:?}"
            ))),
        }
    }
}

pub(super) async fn moved_read_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
    fault: MovedReadFault,
) -> io::Result<()> {
    let coordinator = host_name(leader)?;
    let session_of = |node: &str| {
        let index = NODES
            .into_iter()
            .position(|name| name == node)
            .assured("the fixture opened a session on every simulated node");
        sessions[index]
    };
    let mut others = NODES.into_iter().filter(|name| *name != coordinator);
    let (Some(owner), Some(reader), None) = (others.next(), others.next(), others.next()) else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let leader_session = session_of(coordinator);
    let reader_session = session_of(reader);
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(leader_session, PARTITIONED_STATE).await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    command(
        leader_session,
        &format!("RELOCATE INGESTOR tenant_in ONTO NODE {coordinator} IGNORE PREFERENCES;"),
    )
    .await?;
    for partition in [0, MOVING] {
        command(leader_session, &moved_onto(partition, owner)).await?;
    }
    let mut expected = vec![
        TenantRow::new(0, "eta", 2),
        TenantRow::new(0, "lambda", 5),
        TenantRow::new(0, "xi", 6),
        TenantRow::new(MOVING, "beta", 1),
        TenantRow::new(MOVING, "gamma", 3),
        TenantRow::new(MOVING, "kappa", 4),
    ];
    for row in &expected {
        publish_tenant(leader_session, &row.tenant, row.value).await?;
    }
    wait_for_held_rows(
        reader_session,
        "RELAY tenant_state MATERIALIZED",
        "record",
        6,
    )
    .await?;
    trace.record(
        "observer",
        format!("both partitions of tenant_state run on {owner} and {reader} reads their rows"),
    );

    let first = next_reply(reader_session, None).await?;
    let token = first
        .continuation
        .ok_or_else(|| io::Error::other("the first reply named no place to go on from"))?;
    let relay = DomainNodeRef::node_in(
        domain(),
        ModelKind::Relay,
        "tenant_state"
            .parse::<nervix_models::ModelName>()
            .map_err(io::Error::other)?,
    );
    let moving = Unit::partition(MOVING);
    pauses.pause_state_table_page(relay.clone(), moving);
    let reply = asked_from_a_task(reader_session, &token);
    timeout(
        READY,
        pauses.wait_for_state_table_page_pause(&relay, moving),
    )
    .await
    .map_err(|_| io::Error::other("the second reply never came to the second partition"))?;
    trace.record(
        "observer",
        format!("the second reply is held on {reader} before it asks for partition {MOVING}"),
    );

    let reply = match fault {
        MovedReadFault::MoveLearnedLate => {
            // The relocation makes sure that every node is up to date before it plans the move, so
            // the messages are held only once it has.
            pauses.pause_relocation_publication(domain());
            let relocation = moved_from_a_task(leader_session, coordinator);
            timeout(
                READY,
                pauses.wait_for_relocation_publication_pause(&domain()),
            )
            .await
            .map_err(|_| io::Error::other("the relocation was never planned"))?;
            request(faults, Fault::Hold(coordinator, reader)).await?;
            pauses.release_relocation_publication_pause(&domain());
            wait_for_partition(session_of(owner), coordinator).await?;
            trace.record(
                "observer",
                format!("{owner} knows that partition {MOVING} moved, {reader} cannot know it yet"),
            );
            pauses.release_state_table_page_pause(&relay, moving);
            sleep(SETTLE).await;
            if reply.is_finished() {
                return Err(io::Error::other(
                    "the reply ended before its node could know where the partition is",
                ));
            }
            request(faults, Fault::Release(coordinator, reader)).await?;
            let reply = reply.await.map_err(io::Error::other)??.reply()?;
            relocation.await.map_err(io::Error::other)??;
            trace.record(
                "observer",
                format!("the reply went on once {reader} knew that partition {MOVING} moved"),
            );
            reply
        }
        MovedReadFault::FormerOwnerUnreachable => {
            request(faults, Fault::Sever(owner, reader)).await?;
            command(leader_session, &moved_onto(MOVING, coordinator)).await?;
            // Only the partition's new owner has this row, so a read that returns it asked there.
            expected[3].value = 11;
            publish_tenant(leader_session, "beta", 11).await?;
            pauses.release_state_table_page_pause(&relay, moving);
            let reply = reply.await.map_err(io::Error::other)??.reply()?;
            trace.record(
                "observer",
                format!("the reply went on although {reader} cannot reach {owner}"),
            );
            reply
        }
    };
    let mut rows = first.rows;
    rows.extend(reply.rows);
    if let Some(token) = reply.continuation {
        rows.extend(read_to_end(reader_session, token).await?);
    }
    same_rows(&rows, &expected)?;
    trace.record("observer", "the read returned every row once and in order");

    if fault == MovedReadFault::FormerOwnerUnreachable {
        // The partition that stayed still runs on the node the reader's node cannot reach.
        match ask(reader_session, Some(&token)).await? {
            Answer::Refused(StateInspectionRejection::OwnerUnavailable) => {}
            Answer::Refused(reason) => {
                return Err(io::Error::other(format!(
                    "a reply without a way to its partition was refused with {reason:?}"
                )));
            }
            Answer::Rows(reply) => {
                return Err(io::Error::other(format!(
                    "a reply came from a partition out of reach: {:?}",
                    reply.rows
                )));
            }
        }
        request(faults, Fault::Mend(owner, reader)).await?;
        trace.record(
            "observer",
            format!("{reader} was refused a reply from {owner}, and their link was mended"),
        );
    }
    let again = read_to_end(reader_session, token).await?;
    same_rows(&again, &expected[REPLY_ROWS..])?;
    trace.record(
        "observer",
        "the first reply's token led to the same rows after the move",
    );
    Ok(())
}

/// The statement that moves `partition` of the relay onto `node`.
fn moved_onto(partition: u32, node: &str) -> String {
    format!(
        "RELOCATE RELAY tenant_state PARTITION {partition} ONTO NODE {node} IGNORE PREFERENCES;"
    )
}

/// Moves the second partition onto `node` from a task of its own, which ends with the statement.
fn moved_from_a_task(client: &Client, node: &str) -> AbortOnDropHandle<io::Result<()>> {
    let client = client.clone();
    let statement = moved_onto(MOVING, node);
    AbortOnDropHandle::new(spawn(async move {
        command(&client, &statement).await?;
        Ok(())
    }))
}

/// Waits until the node of `client` reports the second partition on `node`.
async fn wait_for_partition(client: &Client, node: &str) -> io::Result<()> {
    let unit = format!("unit=partition:{MOVING}");
    let placed = format!("owner={node}");
    wait_for_status_line(
        client,
        "relay",
        "tenant_state",
        &format!("with partition {MOVING} on {node}"),
        |fields| fields.contains(&unit.as_str()) && fields.contains(&placed.as_str()),
    )
    .await?;
    Ok(())
}

/// Asks once for the reply after `token`, or for the first one.
async fn ask(client: &Client, token: Option<&str>) -> io::Result<Answer> {
    let after = match token {
        Some(token) => format!(" AFTER '{token}'"),
        None => String::new(),
    };
    let outcome = client
        .execute(&format!(
            "SHOW RELAY tenant_state MATERIALIZED STATE record LIMIT {REPLY_ROWS}{after};"
        ))
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let Some(state) = outcome.state else {
        return Err(io::Error::other(format!(
            "the read was answered without a state: {}",
            outcome.message
        )));
    };
    match state.result {
        StateInspectionResult::Table(page) => Ok(Answer::Rows(Reply {
            rows: TenantRow::all_of(&page)?,
            continuation: page.continuation,
        })),
        StateInspectionResult::Rejected(refusal) => Ok(Answer::Refused(refusal.reason)),
        StateInspectionResult::Page(page) => Err(io::Error::other(format!(
            "the read was answered with no table: {page:?}"
        ))),
    }
}

/// Asks for the reply after `token` from a task of its own, which ends with the answer.
fn asked_from_a_task(client: &Client, token: &str) -> AbortOnDropHandle<io::Result<Answer>> {
    let client = client.clone();
    let token = token.to_owned();
    AbortOnDropHandle::new(spawn(async move { ask(&client, Some(&token)).await }))
}

/// The reply after `token`, or the first one. A refusal that says to try again leaves the token
/// good, so the same token asks again.
async fn next_reply(client: &Client, token: Option<&str>) -> io::Result<Reply> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            match ask(client, token).await? {
                Answer::Rows(reply) => return Ok(reply),
                Answer::Refused(
                    StateInspectionRejection::NotReady | StateInspectionRejection::OwnerUnavailable,
                ) => sleep(POLL).await,
                Answer::Refused(reason) => {
                    return Err(io::Error::other(format!(
                        "the read was refused with {reason:?}"
                    )));
                }
            }
        }
    })
    .await
    .map_err(|_| io::Error::other("no node could answer the read"))?
}

/// Every row after `token`, reply by reply.
async fn read_to_end(client: &Client, token: String) -> io::Result<Vec<TenantRow>> {
    let mut rows = Vec::new();
    let mut after = token;
    loop {
        consume_budget().await;
        let reply = next_reply(client, Some(&after)).await?;
        rows.extend(reply.rows);
        match reply.continuation {
            Some(token) => after = token,
            None => return Ok(rows),
        }
    }
}

fn same_rows(returned: &[TenantRow], expected: &[TenantRow]) -> io::Result<()> {
    if returned != expected {
        return Err(io::Error::other(format!(
            "the read returned {returned:?} instead of {expected:?}"
        )));
    }
    Ok(())
}
