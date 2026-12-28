//! The whole-node check of how many branches a domain holds, described by a node that runs none of
//! their partitions: the count waits for an answer the link holds back, names the partitions of an
//! owner that crashed before it answered, and never shows a part of the branches as all of them.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The graph whose partitions all run on one follower, the moments at which the link to
//!   that follower and the follower itself fail, and what each count must say.
//! - **Depends on.** The whole-node fixture's hosts, faults and client sessions, and the text of
//!   `DESCRIBE DOMAIN`.
//! - **Must not know.** The message between the node that describes the domain and the one that
//!   counts its branches.

use std::{io, time::Duration};

use meticulous::OptionExt as _;

use super::{
    AbortOnDropHandle, Client, ClusterNodeName, Fault, FaultRequest, NODES, POLL, READY,
    SemanticTrace, command, consume_budget, domain, mpsc, publish_tenant_to, request, sleep, spawn,
    timeout,
};

/// A parametrizer of two partitions, in which the tenant eta falls into the first one and gamma
/// into the second.
const GRAPH: &str = "
    CREATE SCHEMA tenant_key ( tenant STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE RELAY inbound SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
";

/// The tenants that each begin a branch.
const TENANTS: [&str; 3] = ["eta", "gamma", "acme"];
const BRANCHES: u64 = 3;

/// How long the link holds a question back: many times over what an answer takes on it, and less than
/// the 2.5 s for which a ping may go unanswered at the 10 s node unavailability timeout, so the
/// connection outlasts it.
const HELD: Duration = Duration::from_secs(2);

/// What `DESCRIBE DOMAIN` says of the branches of `by_tenant`.
#[derive(Debug, PartialEq, Eq)]
enum LiveBranches {
    /// Every partition was counted.
    All(u64),
    /// Some partitions were not, each for the reason its line gives.
    AtLeast { counted: u64, missing: Vec<String> },
}

impl LiveBranches {
    fn read(description: &str) -> io::Result<Self> {
        let unread = || io::Error::other(format!("no count of live branches in: {description}"));
        let mut lines = description.lines();
        let count = lines
            .find_map(|line| line.strip_prefix("  live branches of by_tenant: "))
            .ok_or_else(unread)?
            .strip_suffix(", MAX BRANCHES 64")
            .ok_or_else(unread)?;
        let Some(counted) = count.strip_prefix("at least ") else {
            return Ok(Self::All(count.parse().map_err(io::Error::other)?));
        };
        let counted = counted.parse().map_err(io::Error::other)?;
        let mut missing = Vec::new();
        for line in lines {
            let Some(partitions) = line.strip_prefix("    ") else {
                break;
            };
            missing.push(partitions.to_owned());
        }
        Ok(Self::AtLeast { counted, missing })
    }
}

pub(super) async fn branch_count_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut followers = NODES
        .into_iter()
        .zip(sessions)
        .filter(|(name, _)| *name != leader.as_str());
    let (Some((owner, _)), Some((asked, asked_session)), None) =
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

    // Only the owner takes a part of the graph. The other nodes stay cordoned, so the partitions
    // remain the owner's while it is away.
    for node in [leader.as_str(), asked] {
        consume_budget().await;
        command(leader_session, &format!("CORDON NODE {node};")).await?;
    }
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in [leader_session, asked_session] {
        consume_budget().await;
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(leader_session, GRAPH).await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    for tenant in TENANTS {
        consume_budget().await;
        publish_tenant_to(leader_session, "tenant_in", tenant, 1).await?;
    }
    // The stop saves the branches, so the owner finds all of them again after a crash.
    command(leader_session, "STOP;").await?;
    command(leader_session, "START;").await?;
    wait_for_every_branch(asked_session).await?;
    trace.record("observer", format!("{asked} counted every branch"));

    request(faults, Fault::Hold(asked, owner)).await?;
    let question = ask(asked_session);
    sleep(HELD).await;
    if question.is_finished() {
        return Err(io::Error::other(format!(
            "{asked} described the domain before {owner} could answer"
        )));
    }
    request(faults, Fault::Release(asked, owner)).await?;
    assert_eq!(
        answered(question).await?,
        LiveBranches::All(BRANCHES),
        "an answer that the link held back completes the count"
    );
    trace.record("observer", format!("{asked} waited for the held answer"));

    request(faults, Fault::Hold(asked, owner)).await?;
    let question = ask(asked_session);
    sleep(HELD).await;
    request(faults, Fault::Crash(owner)).await?;
    let cut_off = answered(question).await?;
    let LiveBranches::AtLeast {
        counted: 0,
        missing,
    } = &cut_off
    else {
        return Err(io::Error::other(format!(
            "nobody counted the partitions of {owner}, which crashed before it answered: \
             {cut_off:?}"
        )));
    };
    let [partitions] = missing.as_slice() else {
        return Err(io::Error::other(format!(
            "both partitions of {owner} are missing for one reason: {missing:?}"
        )));
    };
    assert!(
        partitions.starts_with(&format!("2 partitions on {owner} not counted: ")),
        "{partitions}"
    );
    trace.record(
        "observer",
        format!("{asked} named the partitions of {owner}, which crashed before it answered"),
    );

    request(faults, Fault::Release(asked, owner)).await?;
    wait_until_not_asked(asked_session, owner).await?;
    trace.record("observer", format!("{asked} asks no node that is gone"));

    request(faults, Fault::Restart(owner)).await?;
    wait_for_every_branch(asked_session).await?;
    trace.record(
        "observer",
        format!("{owner} returned, and {asked} counted every branch again"),
    );
    Ok(())
}

/// A description of the domain that its session waits for while the plan goes on.
fn ask(session: &Client) -> AbortOnDropHandle<io::Result<LiveBranches>> {
    let session = session.clone();
    AbortOnDropHandle::new(spawn(async move { live_branches(&session).await }))
}

async fn answered(
    question: AbortOnDropHandle<io::Result<LiveBranches>>,
) -> io::Result<LiveBranches> {
    timeout(READY, question)
        .await
        .map_err(|_| io::Error::other("a description of the domain never came"))?
        .map_err(io::Error::other)?
}

async fn live_branches(session: &Client) -> io::Result<LiveBranches> {
    let described = command(session, "DESCRIBE DOMAIN;").await?;
    LiveBranches::read(&described.message)
}

/// Waits until a count leaves both partitions of `owner` out because the cluster recorded its loss.
/// Until then the owner is asked, and its answer never comes.
async fn wait_until_not_asked(session: &Client, owner: &str) -> io::Result<()> {
    let not_asked = LiveBranches::AtLeast {
        counted: 0,
        missing: vec![format!(
            "2 partitions on {owner} not counted: the node is not live"
        )],
    };
    timeout(READY, async {
        loop {
            consume_budget().await;
            let described = live_branches(session).await?;
            if described == not_asked {
                return Ok(());
            }
            if let LiveBranches::All(branches) = described {
                return Err(io::Error::other(format!(
                    "{branches} branches were shown as all there are while {owner} was away"
                )));
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{owner} was asked long after it was gone")))?
}

/// Waits until every partition is counted. A count may name partitions that nobody could count yet,
/// and one that names none holds every branch.
async fn wait_for_every_branch(session: &Client) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            match live_branches(session).await? {
                LiveBranches::All(BRANCHES) => return Ok(()),
                LiveBranches::All(branches) => {
                    return Err(io::Error::other(format!(
                        "{branches} branches were shown as all of the {BRANCHES} there are"
                    )));
                }
                LiveBranches::AtLeast { .. } => sleep(POLL).await,
            }
        }
    })
    .await
    .map_err(|_| io::Error::other("the partitions of the domain were never all counted"))?
}
