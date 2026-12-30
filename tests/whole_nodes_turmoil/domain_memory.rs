//! The whole-node check of what a domain holds on all its servers, described by a node that holds
//! nothing of it: the total waits for an answer the link holds back, leaves out a server that
//! crashed before it answered, names a server that is away, and never shows what a server's former
//! run held as what its new run holds.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The graph that keeps the same rows on two servers, the questions that are open while
//!   one of the two crashes and returns, and what each report must say of that server.
//! - **Depends on.** The whole-node fixture's hosts, faults and client sessions, the hold on one
//!   node's memory answer, and the typed report of `DESCRIBE DOMAIN`.
//! - **Must not know.** How a node asks the others, or how it matches an answer with a run.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeIncarnation, DomainHoldings, DomainMemory, HeldOnServer, MeasuredMemory,
    PhysicalMemoryClass, ServerDomainMemory,
};

use super::{
    AbortOnDropHandle, Client, ClusterNodeName, ConfiguredFaultInjection, Fault, FaultRequest,
    NODES, POLL, READY, SemanticTrace, command, consume_budget, domain, mpsc, publish_tenant,
    ready, request, sleep, spawn, timeout,
};

/// Two windows that keep every row until a hundred have come, which never happens here. A window
/// answers a row's share as it takes the row, so a publication ends while they keep its rows.
const GRAPH: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_key ( tenant STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY incoming SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY near_out SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY far_out SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE WINDOW PROCESSOR held_near FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO near_out SET tenant = FIRST(input.tenant), value = FIRST(input.value);
    CREATE WINDOW PROCESSOR held_far FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO far_out SET tenant = FIRST(input.tenant), value = FIRST(input.value);
";

/// The rows both windows keep, those of the two branches in turn.
const ROWS: [(&str, i64); 4] = [("acme", 1), ("beta", 1), ("acme", 2), ("beta", 2)];

/// How long the link holds a question back: many times over what an answer takes on it, and less than
/// the 2.5 s for which a ping may go unanswered at the 10 s node unavailability timeout, so the
/// connection outlasts it.
const HELD: Duration = Duration::from_secs(2);

/// How long an answer that nothing holds has to reach the node that asked, before the plan crashes
/// the server that gave it: many times over what the simulated links take.
const ARRIVAL: Duration = Duration::from_secs(1);

/// How long the windows have to save the rows they keep, which they do once a second.
const SAVED: Duration = Duration::from_secs(3);

/// The two servers that hold rows of the domain.
struct Holders {
    /// Runs every graph node but one.
    near: ClusterNodeName,
    /// Runs the window processor `held_far` alone.
    far: ClusterNodeName,
}

impl Holders {
    /// Waits until a report shows the rows of both windows. Such a report leaves nothing out.
    async fn wait_for_both(&self, session: &Client) -> io::Result<DomainMemory> {
        timeout(READY, async {
            loop {
                consume_budget().await;
                let memory = report(session).await?;
                if self.shows_both(&memory) {
                    self.require_complete(&memory)?;
                    return Ok(memory);
                }
                sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "the rows on {} and on {} were never reported together",
                self.near, self.far
            ))
        })?
    }

    fn shows_both(&self, memory: &DomainMemory) -> bool {
        let kept = [(&self.near, "held_near"), (&self.far, "held_far")];
        kept.into_iter().all(|(server, window)| {
            holdings_of(memory, server).is_ok_and(|holdings| rows_kept_by(holdings, window) > 0)
        })
    }

    /// Requires the total to be exactly what the two servers hold, and no other server to be named:
    /// the node that was asked runs no part of the graph and holds nothing for it.
    fn require_complete(&self, memory: &DomainMemory) -> io::Result<()> {
        let mut held = 0_u64;
        for server in [&self.near, &self.far] {
            held = held
                .checked_add(measured_by(holdings_of(memory, server)?)?)
                .assured("the simulated servers hold a few rows");
        }
        assert_eq!(memory.totals(), in_ram(MeasuredMemory::Exactly(held)));
        let shown = memory.servers.keys().collect::<BTreeSet<_>>();
        assert_eq!(shown, BTreeSet::from([&self.near, &self.far]));
        Ok(())
    }

    /// Requires `memory` to count what the near server holds and nothing of the far one, and gives
    /// the reason it names for that.
    fn reason_without_far<'memory>(
        &self,
        memory: &'memory DomainMemory,
    ) -> io::Result<&'memory str> {
        let reason = match memory.servers.get(&self.far) {
            Some(ServerDomainMemory::Unavailable { reason, replicas }) => {
                assert!(replicas.is_empty(), "the graph has no relay with a replica");
                reason
            }
            shown => {
                return Err(io::Error::other(format!(
                    "nobody knows what {} holds, and yet it is shown as {shown:?}",
                    self.far
                )));
            }
        };
        let near = measured_by(holdings_of(memory, &self.near)?)?;
        assert_eq!(memory.totals(), in_ram(MeasuredMemory::AtLeast(near)));
        let graph_nodes = memory.graph_nodes();
        let window = graph_nodes
            .iter()
            .find(|shown| shown.node.identifier.as_str() == "held_far")
            .ok_or_else(|| io::Error::other("the report has no line for held_far"))?;
        let on_far = window
            .servers
            .get(&self.far)
            .ok_or_else(|| io::Error::other(format!("held_far is not shown on {}", self.far)))?;
        assert!(
            on_far.planned.is_some(),
            "the rule keeps held_far on {} while it is away",
            self.far
        );
        assert_eq!(on_far.held, HeldOnServer::NotKnown);
        Ok(reason)
    }

    /// Waits until the cluster has recorded the loss of the far server. Until then it is asked, and
    /// its answer never comes.
    async fn wait_until_far_is_gone(&self, session: &Client) -> io::Result<()> {
        timeout(READY, async {
            loop {
                consume_budget().await;
                let memory = report(session).await?;
                if self.reason_without_far(&memory)? == "the node is not live" {
                    return Ok::<_, io::Error>(());
                }
                sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| io::Error::other(format!("{} was asked long after it was gone", self.far)))?
    }
}

/// The cluster as the plan drives it: the servers that hold rows, the node it asks about them, and
/// what it does to all three.
struct Observer<'plan> {
    holders: Holders,
    /// The names of the far server and of the node that is asked, as the fixture's hosts have them.
    far: &'static str,
    asked: &'static str,
    /// The session on the node that is asked.
    session: &'plan Client,
    leader_session: &'plan Client,
    trace: SemanticTrace,
    faults: &'plan mpsc::Sender<FaultRequest>,
    pauses: &'plan ConfiguredFaultInjection,
}

impl Observer<'_> {
    fn record(&self, observed: String) {
        self.trace.record("observer", observed);
    }

    /// Starts the graph with one window on each of the two servers and gives them their rows.
    ///
    /// The list of the branches stays on the node where it began, so the leader keeps it, and the
    /// server that crashes takes nothing with it but the rows of its window. The node that is
    /// asked stays cordoned.
    async fn place_graph(&self) -> io::Result<()> {
        let Self {
            far,
            asked,
            session,
            leader_session,
            ..
        } = *self;
        for node in [far, asked] {
            consume_budget().await;
            command(leader_session, &format!("CORDON NODE {node};")).await?;
        }
        command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
        for described in [leader_session, session] {
            consume_budget().await;
            described.set_domain(Some(domain())).await;
        }
        let statements = [
            "BEGIN;".to_string(),
            GRAPH.to_string(),
            "COMMIT;".to_string(),
            "START;".to_string(),
            format!("UNCORDON NODE {far};"),
            format!("RELOCATE WINDOW PROCESSOR held_far ONTO NODE {far} IGNORE PREFERENCES;"),
            // No other server may take the window while its own is away.
            format!(
                "CREATE PLACEMENT far_only FOR held_far REQUIRE NODES WHERE node.name = '{far}';"
            ),
        ];
        for statement in statements {
            consume_budget().await;
            command(leader_session, &statement).await?;
        }
        for (tenant, value) in ROWS {
            consume_budget().await;
            publish_tenant(leader_session, tenant, value).await?;
        }
        Ok(())
    }

    /// Asks while the link to the far server holds everything back, and requires the answer to
    /// wait and to be complete.
    async fn wait_for_a_held_answer(&self) -> io::Result<()> {
        let Self { far, asked, .. } = *self;
        request(self.faults, Fault::Hold(asked, far)).await?;
        let question = ask(self.session.clone());
        sleep(HELD).await;
        if question.is_finished() {
            return Err(io::Error::other(format!(
                "{asked} described the domain before {far} could answer"
            )));
        }
        request(self.faults, Fault::Release(asked, far)).await?;
        let waited = answered(question).await?;
        assert!(
            self.holders.shows_both(&waited),
            "an answer that the link held back completes the total: {waited:?}"
        );
        self.holders.require_complete(&waited)?;
        self.record(format!("{asked} waited for the held answer"));
        Ok(())
    }

    /// Crashes the far server, whose run is `former`, while one question has its answer and another
    /// one waits for it, and brings it back before the first question is answered.
    async fn lose_the_far_server(&self, former: ClusterNodeIncarnation) -> io::Result<()> {
        let Self { far, asked, .. } = *self;
        let leader = &self.holders.near;
        // One question has the far server's answer and waits for the leader's.
        self.pauses.pause_node_memory_answer(leader.clone());
        let overtaken = ask(session_on(asked).await?);
        held(self.pauses, leader).await?;
        sleep(ARRIVAL).await;
        // Another one waits for the far server's answer.
        self.pauses
            .pause_node_memory_answer(self.holders.far.clone());
        let cut_off = ask(session_on(asked).await?);
        held(self.pauses, &self.holders.far).await?;
        self.record(format!(
            "{far} answered one question of {asked} and holds its answer to another"
        ));

        request(self.faults, Fault::Crash(far)).await?;
        self.holders.reason_without_far(&answered(cut_off).await?)?;
        self.record(format!(
            "{asked} left {far} out, which crashed before it answered"
        ));
        self.holders.wait_until_far_is_gone(self.session).await?;
        self.record(format!("{asked} asks no server that is gone"));

        request(self.faults, Fault::Restart(far)).await?;
        let returned = self.holders.wait_for_both(self.session).await?;
        let current = run_of(&returned, &self.holders.far)?;
        assert!(
            current > former,
            "the rows on {far} are those of its new run: {current} after {former}"
        );
        self.record(format!(
            "{far} returned with its rows, and {asked} added them up again"
        ));

        self.pauses.release_node_memory_answer_pause(leader);
        let overtaken = answered(overtaken).await?;
        let reason = self.holders.reason_without_far(&overtaken)?;
        for named in [
            format!("incarnation {former} of the node took the reading"),
            format!("incarnation {current} as the current"),
        ] {
            assert!(reason.contains(&named), "{reason}");
        }
        self.record(format!(
            "{asked} withheld what the former run of {far} held"
        ));
        Ok(())
    }
}

pub(super) async fn domain_memory_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut followers = NODES
        .into_iter()
        .zip(sessions)
        .filter(|(name, _)| *name != leader.as_str());
    let (Some((far, _)), Some((asked, session)), None) =
        (followers.next(), followers.next(), followers.next())
    else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let leader_session = sessions[NODES
        .into_iter()
        .position(|name| name == leader.as_str())
        .assured("the leader is one of the simulated nodes")];
    let holders = Holders {
        near: leader.clone(),
        far: far
            .parse()
            .assured("the fixture's hosts are named as nodes"),
    };
    let observer = Observer {
        holders,
        far,
        asked,
        session,
        leader_session,
        trace,
        faults,
        pauses,
    };

    observer.place_graph().await?;
    let settled = observer.holders.wait_for_both(session).await?;
    let former = run_of(&settled, &observer.holders.far)?;
    observer.record(format!(
        "{asked} added up the rows on {leader} and on {far}"
    ));
    sleep(SAVED).await;
    observer.wait_for_a_held_answer().await?;
    observer.lose_the_far_server(former).await
}

/// Another session on `node`, whose questions wait for no other session's.
async fn session_on(node: &str) -> io::Result<Client> {
    let session = ready(node).await?;
    session.set_domain(Some(domain())).await;
    Ok(session)
}

/// A description of the domain that its session waits for while the plan goes on.
fn ask(session: Client) -> AbortOnDropHandle<io::Result<DomainMemory>> {
    AbortOnDropHandle::new(spawn(async move { report(&session).await }))
}

async fn answered(
    question: AbortOnDropHandle<io::Result<DomainMemory>>,
) -> io::Result<DomainMemory> {
    timeout(READY, question)
        .await
        .map_err(|_| io::Error::other("a description of the domain never came"))?
        .map_err(io::Error::other)?
}

async fn held(pauses: &ConfiguredFaultInjection, node: &ClusterNodeName) -> io::Result<()> {
    timeout(READY, pauses.wait_for_node_memory_answer_pause(node))
        .await
        .map_err(|_| io::Error::other(format!("{node} was never asked what the domain holds")))
}

async fn report(session: &Client) -> io::Result<DomainMemory> {
    let described = command(session, "DESCRIBE DOMAIN;").await?;
    match described.domain_memory {
        Some(memory) => Ok(*memory),
        None => Err(io::Error::other(
            "DESCRIBE DOMAIN gave no typed report of the domain's memory",
        )),
    }
}

fn reported<'memory>(
    memory: &'memory DomainMemory,
    server: &ClusterNodeName,
) -> io::Result<&'memory ServerDomainMemory> {
    match memory.servers.get(server) {
        Some(answer @ ServerDomainMemory::Reported { .. }) => Ok(answer),
        shown => Err(io::Error::other(format!(
            "{server} has no answer in the report: {shown:?}"
        ))),
    }
}

/// The run of `server` that took the figures `memory` shows for it.
fn run_of(memory: &DomainMemory, server: &ClusterNodeName) -> io::Result<ClusterNodeIncarnation> {
    match reported(memory, server)? {
        ServerDomainMemory::Reported { node, holdings: _ } => Ok(node.incarnation),
        ServerDomainMemory::Unavailable {
            reason,
            replicas: _,
        } => Err(io::Error::other(reason.clone())),
    }
}

fn holdings_of<'memory>(
    memory: &'memory DomainMemory,
    server: &ClusterNodeName,
) -> io::Result<&'memory DomainHoldings> {
    match reported(memory, server)? {
        ServerDomainMemory::Reported { node: _, holdings } => Ok(holdings),
        ServerDomainMemory::Unavailable {
            reason,
            replicas: _,
        } => Err(io::Error::other(reason.clone())),
    }
}

/// What a server measured for the domain, which holds everything in RAM and has no buffer that
/// nobody measures.
fn measured_by(holdings: &DomainHoldings) -> io::Result<u64> {
    match holdings.memories.as_slice() {
        [ram] if !ram.measured.is_partial() => Ok(ram.measured.known_bytes()),
        memories => Err(io::Error::other(format!(
            "the graph holds everything in RAM and all of it is measured: {memories:?}"
        ))),
    }
}

/// The bytes of the rows a window keeps. It holds them by reference, while its running parts are
/// its own, so a window without rows has none.
fn rows_kept_by(holdings: &DomainHoldings, window: &str) -> u64 {
    let mut kept = 0_u64;
    for row in &holdings.nodes {
        if row.node.identifier.as_str() == window {
            kept = kept
                .checked_add(row.holdings.shared_bytes)
                .assured("a window keeps a few rows");
        }
    }
    kept
}

fn in_ram(measured: MeasuredMemory) -> BTreeMap<PhysicalMemoryClass, MeasuredMemory> {
    BTreeMap::from([(PhysicalMemoryClass::Host, measured)])
}
