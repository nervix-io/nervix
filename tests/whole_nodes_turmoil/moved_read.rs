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

/// One of the three nodes, with a client session on it.
#[derive(Clone, Copy)]
struct Member<'a> {
    name: &'static str,
    session: &'a Client,
}

/// The cluster a plan runs on, by what each node does in it. Both partitions of the relay begin on
/// `owner`, the client reads through `reader`, which runs none of the relay, and the second
/// partition moves onto `leader`.
struct MovedRead<'a> {
    trace: SemanticTrace,
    faults: &'a mpsc::Sender<FaultRequest>,
    pauses: &'a ConfiguredFaultInjection,
    leader: Member<'a>,
    owner: Member<'a>,
    reader: Member<'a>,
    relay: DomainNodeRef,
}

pub(super) async fn moved_read_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
    fault: MovedReadFault,
) -> io::Result<()> {
    let plan = MovedRead::over(trace, sessions, faults, pauses, leader)?;
    plan.install_relay().await?;
    let mut expected = vec![
        TenantRow::new(0, "eta", 2),
        TenantRow::new(0, "lambda", 5),
        TenantRow::new(0, "xi", 6),
        TenantRow::new(MOVING, "beta", 1),
        TenantRow::new(MOVING, "gamma", 3),
        TenantRow::new(MOVING, "kappa", 4),
    ];
    plan.publish(&expected).await?;

    let first = next_reply(plan.reader.session, None).await?;
    let token = first
        .continuation
        .ok_or_else(|| io::Error::other("the first reply named no place to go on from"))?;
    let held = plan.hold_reply(&token).await?;
    let reply = match fault {
        MovedReadFault::MoveLearnedLate => plan.move_unknown_to_the_reader(held).await?,
        MovedReadFault::FormerOwnerUnreachable => {
            // Only the partition's new owner has this row, so a read that returns it asked there.
            expected[3].value = 11;
            plan.move_from_an_unreachable_owner(held, &expected[3])
                .await?
        }
    };
    let mut rows = first.rows;
    rows.extend(reply.rows);
    if let Some(token) = reply.continuation {
        rows.extend(read_to_end(plan.reader.session, token).await?);
    }
    same_rows(&rows, &expected)?;
    plan.observe("the read returned every row once and in order");

    if fault == MovedReadFault::FormerOwnerUnreachable {
        plan.refuse_a_reply_out_of_reach(&token).await?;
        request(plan.faults, Fault::Mend(plan.owner.name, plan.reader.name)).await?;
    }
    let again = read_to_end(plan.reader.session, token).await?;
    same_rows(&again, &expected[REPLY_ROWS..])?;
    plan.observe("the first reply's token led to the same rows after the move");
    Ok(())
}

impl<'a> MovedRead<'a> {
    /// Gives each node its part. `sessions` stand in the order of the nodes' names.
    fn over(
        trace: SemanticTrace,
        sessions: [&'a Client; NODES.len()],
        faults: &'a mpsc::Sender<FaultRequest>,
        pauses: &'a ConfiguredFaultInjection,
        leader: &ClusterNodeName,
    ) -> io::Result<Self> {
        let coordinator = host_name(leader)?;
        let mut leading = None;
        let mut following = Vec::new();
        for (name, session) in NODES.into_iter().zip(sessions) {
            let member = Member { name, session };
            if name == coordinator {
                leading = Some(member);
            } else {
                following.push(member);
            }
        }
        let (Some(leader), [owner, reader]) = (leading, following.as_slice()) else {
            return Err(io::Error::other(format!(
                "the leader {leader} is not one of the three simulated nodes"
            )));
        };
        let relay = "tenant_state"
            .parse::<nervix_models::ModelName>()
            .map_err(io::Error::other)?;
        Ok(Self {
            trace,
            faults,
            pauses,
            leader,
            owner: *owner,
            reader: *reader,
            relay: DomainNodeRef::node_in(domain(), ModelKind::Relay, relay),
        })
    }

    fn observe(&self, event: impl Into<String>) {
        self.trace.record("observer", event);
    }

    /// Starts the domain with both of the relay's partitions on their first owner.
    async fn install_relay(&self) -> io::Result<()> {
        let session = self.leader.session;
        command(session, "CREATE UNPACED DOMAIN replay_domain;").await?;
        for member in [self.leader, self.owner, self.reader] {
            member.session.set_domain(Some(domain())).await;
        }
        for statement in ["BEGIN;", PARTITIONED_STATE, "COMMIT;", "START;"] {
            command(session, statement).await?;
        }
        let ingestor = format!(
            "RELOCATE INGESTOR tenant_in ONTO NODE {} IGNORE PREFERENCES;",
            self.leader.name
        );
        command(session, &ingestor).await?;
        for partition in [0, MOVING] {
            command(session, &moved_onto(partition, self.owner.name)).await?;
        }
        Ok(())
    }

    /// Publishes `rows` and waits until the reader's node reads them all.
    async fn publish(&self, rows: &[TenantRow]) -> io::Result<()> {
        for row in rows {
            publish_tenant(self.leader.session, &row.tenant, row.value).await?;
        }
        wait_for_held_rows(
            self.reader.session,
            "RELAY tenant_state MATERIALIZED",
            "record",
            6,
        )
        .await?;
        self.observe(format!(
            "both partitions of tenant_state run on {} and {} reads their rows",
            self.owner.name, self.reader.name
        ));
        Ok(())
    }

    /// Asks for the reply after `token` and returns once that reply is about to ask for the rows
    /// of the partition that moves.
    async fn hold_reply(&self, token: &str) -> io::Result<HeldReply> {
        let moving = Unit::partition(MOVING);
        self.pauses
            .pause_state_table_page(self.relay.clone(), moving);
        let answer = asked_from_a_task(self.reader.session, token);
        timeout(
            READY,
            self.pauses
                .wait_for_state_table_page_pause(&self.relay, moving),
        )
        .await
        .map_err(|_| io::Error::other("the second reply never came to the second partition"))?;
        self.observe(format!(
            "the second reply is held on {} before it asks for partition {MOVING}",
            self.reader.name
        ));
        Ok(HeldReply { answer })
    }

    /// Lets the held reply ask for the partition's rows.
    fn release_reply(&self) {
        self.pauses
            .release_state_table_page_pause(&self.relay, Unit::partition(MOVING));
    }

    /// Moves the partition while the reader's node cannot hear of it, lets the reply go on, and
    /// lets the node hear of the move only once the reply had time to ask the former owner.
    async fn move_unknown_to_the_reader(&self, held: HeldReply) -> io::Result<Reply> {
        // The relocation makes sure that every node is up to date before it plans the move, so the
        // messages are held only once it has.
        self.pauses.pause_relocation_publication(domain());
        let relocation = moved_from_a_task(self.leader.session, self.leader.name);
        timeout(
            READY,
            self.pauses.wait_for_relocation_publication_pause(&domain()),
        )
        .await
        .map_err(|_| io::Error::other("the relocation was never planned"))?;
        request(self.faults, Fault::Hold(self.leader.name, self.reader.name)).await?;
        self.pauses.release_relocation_publication_pause(&domain());
        wait_for_partition(self.owner.session, self.leader.name).await?;
        self.observe(format!(
            "{} knows that partition {MOVING} moved, {} cannot know it yet",
            self.owner.name, self.reader.name
        ));
        self.release_reply();
        sleep(SETTLE).await;
        if held.answer.is_finished() {
            return Err(io::Error::other(
                "the reply ended before its node could know where the partition is",
            ));
        }
        request(
            self.faults,
            Fault::Release(self.leader.name, self.reader.name),
        )
        .await?;
        let reply = held.reply().await?;
        relocation.await.map_err(io::Error::other)??;
        self.observe(format!(
            "the reply went on once {} knew that partition {MOVING} moved",
            self.reader.name
        ));
        Ok(reply)
    }

    /// Breaks the link between the reader's node and the partition's owner, moves the partition,
    /// publishes `newest` to its new owner, and lets the reply go on.
    async fn move_from_an_unreachable_owner(
        &self,
        held: HeldReply,
        newest: &TenantRow,
    ) -> io::Result<Reply> {
        request(self.faults, Fault::Sever(self.owner.name, self.reader.name)).await?;
        command(self.leader.session, &moved_onto(MOVING, self.leader.name)).await?;
        publish_tenant(self.leader.session, &newest.tenant, newest.value).await?;
        self.release_reply();
        let reply = held.reply().await?;
        self.observe(format!(
            "the reply went on although {} cannot reach {}",
            self.reader.name, self.owner.name
        ));
        Ok(reply)
    }

    /// Asks for the reply after `token`, which begins in the partition that stayed on the node the
    /// reader's node cannot reach.
    async fn refuse_a_reply_out_of_reach(&self, token: &str) -> io::Result<()> {
        match ask(self.reader.session, Some(token)).await? {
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
        self.observe(format!(
            "{} was refused a reply from {}, which it cannot reach",
            self.reader.name, self.owner.name
        ));
        Ok(())
    }
}

/// A reply whose node was asked for it and has not answered yet.
struct HeldReply {
    answer: AbortOnDropHandle<io::Result<Answer>>,
}

impl HeldReply {
    /// The reply once its node answers, which nothing may have refused.
    async fn reply(self) -> io::Result<Reply> {
        let answer = self.answer.await.map_err(io::Error::other)??;
        answer.reply()
    }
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
