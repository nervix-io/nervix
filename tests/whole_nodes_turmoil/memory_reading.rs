//! The whole-node check of memory readings around a restart: three questions about every node's
//! memory stay open while one node crashes and returns, and none of them, nor any asked later,
//! shows a reading that the node's former run took as one of its new run.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The memory figures each run of a simulated node reads, the questions that are open
//!   around the restart, and what each answer must show of the node that restarted.
//! - **Depends on.** The whole-node fixture's hosts, faults and client sessions, and the hold on
//!   one node's memory answer.
//! - **Must not know.** How a node asks the others, or how it matches an answer with a run.

use std::{io, num::NonZeroU64, path::Path, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeIncarnation, InspectedNodeMemory, Measured, NodeInspection, NodeInspectionRow,
    NodeMemoryReading,
};
use nervix_server::capacity::{ControlGroupFiles, HostMemorySource, HostRam, SuppliedHostMemory};

use super::{
    AbortOnDropHandle, Client, ClusterNodeName, ConfiguredFaultInjection, Fault, FaultRequest,
    NODES, POLL, READY, SemanticTrace, command, consume_budget, host_name, mpsc, ready, request,
    sleep, spawn, timeout,
};

/// The RAM of each simulated node's server.
const SERVER_RAM_BYTES: u64 = 16 << 30;
/// How much of it is available to a node's first run and to its later ones. The two differ, so a
/// reading shows which run took it by more than the run it names.
const FIRST_RUN_AVAILABLE_BYTES: u64 = 12 << 30;
const LATER_RUN_AVAILABLE_BYTES: u64 = 6 << 30;

/// How long an answer that nothing holds has to reach the node that asked, before the plan crashes
/// the node that gave it: many times over what the simulated links take.
const ARRIVAL: Duration = Duration::from_secs(1);

/// The memory figures of the server a simulated node runs on, in place of those of the machine that
/// runs the simulation. These would change between two runs of one seed, and the length of every
/// message that carries them with them.
pub(super) fn server_memory(temp_dir: &Path, first_start: bool) -> HostMemorySource {
    HostMemorySource::Supplied(SuppliedHostMemory {
        ram: HostRam {
            total_bytes: Some(
                NonZeroU64::new(SERVER_RAM_BYTES).assured("the simulated server has RAM"),
            ),
            available_bytes: Measured::Value(if first_start {
                FIRST_RUN_AVAILABLE_BYTES
            } else {
                LATER_RUN_AVAILABLE_BYTES
            }),
        },
        // Nothing creates this directory, so the server reports no control group.
        control_groups: ControlGroupFiles::below(temp_dir.join("no-kernel-files")),
    })
}

pub(super) async fn memory_reading_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut leader_session = None;
    let mut followers = Vec::new();
    for (name, session) in NODES.into_iter().zip(sessions) {
        if name == leader.as_str() {
            leader_session = Some(session);
        } else {
            followers.push((name, session));
        }
    }
    let leader_session = leader_session.assured("the leader is one of the three nodes");
    let [(restarting_host, _), (other_host, other_session)] = followers[..] else {
        return Err(io::Error::other(format!("{leader} leads no two followers")));
    };
    let restarting: ClusterNodeName = restarting_host
        .parse()
        .assured("the fixture's hosts are named as nodes");
    let other: ClusterNodeName = other_host
        .parse()
        .assured("the fixture's hosts are named as nodes");

    let settled = inspect(leader_session).await?;
    for node in [leader, &restarting, &other] {
        let reading = reported(&settled, node)?;
        assert_eq!(
            reading.available_ram_bytes,
            Measured::Value(FIRST_RUN_AVAILABLE_BYTES),
            "{node} reads its own server's memory"
        );
    }
    let former = reported(&settled, &restarting)?.incarnation;
    trace.record("observer", "the leader showed a reading of every node");

    // The leader has the restarting node's reading and waits for the other follower's.
    pauses.pause_node_memory_answer(other.clone());
    let overtaken = ask(ready(host_name(leader)?).await?);
    held(pauses, &other).await?;
    sleep(ARRIVAL).await;
    // The other follower waits for the reading of the restarting node.
    pauses.pause_node_memory_answer(restarting.clone());
    let cut_off = ask(ready(other_host).await?);
    held(pauses, &restarting).await?;
    trace.record(
        "observer",
        format!("{restarting_host} answered {leader} and holds its answer to {other_host}"),
    );

    request(faults, Fault::Crash(restarting_host)).await?;
    let cut_off = answered(cut_off).await?;
    let memory = &row(&cut_off, &restarting)?.memory;
    assert!(
        !matches!(memory, Some(InspectedNodeMemory::Reported(_))),
        "a node that crashed before its answer left has given no reading: {memory:?}"
    );
    reported(&cut_off, leader)?;
    reported(&cut_off, &other)?;
    trace.record(
        "observer",
        format!("{other_host} answered without the reading of the node that crashed"),
    );

    timeout(READY, async {
        loop {
            consume_budget().await;
            let inspection = inspect(other_session).await?;
            let departed = row(&inspection, &restarting)?;
            if !departed.live {
                assert_eq!(departed.memory, None, "nobody asks a node that is not live");
                return Ok::<_, io::Error>(());
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{other_host} never saw {restarting_host} leave")))??;

    // The other follower asked while the restarting node was away, and waits for the leader's.
    pauses.pause_node_memory_answer(leader.clone());
    let unasked = ask(ready(other_host).await?);
    held(pauses, leader).await?;
    trace.record(
        "observer",
        format!("{other_host} asked the nodes while {restarting_host} was away"),
    );

    request(faults, Fault::Restart(restarting_host)).await?;
    let current = reading_of_the_next_run(leader_session, &restarting, former).await?;
    let seen_by_other = reading_of_the_next_run(other_session, &restarting, former).await?;
    assert_eq!(current.incarnation, seen_by_other.incarnation);
    trace.record(
        "observer",
        format!("both peers showed a reading of {restarting_host}'s new run"),
    );

    pauses.release_node_memory_answer_pause(&other);
    let overtaken = answered(overtaken).await?;
    let restarted = row(&overtaken, &restarting)?;
    assert!(restarted.live, "the new run is live: {restarted:?}");
    let reason = unavailable(restarted)?;
    assert!(
        reason.contains(&format!(
            "incarnation {former} of the node took the reading"
        )) && reason.contains(&format!(
            "incarnation {} as the current",
            current.incarnation
        )),
        "{reason}"
    );
    let late = reported(&overtaken, &other)?;
    assert_eq!(
        late.available_ram_bytes,
        Measured::Value(FIRST_RUN_AVAILABLE_BYTES)
    );
    assert!(
        late.observed_at < current.observed_at,
        "an answer that arrives late says when its node read its memory: {} and {}",
        late.observed_at,
        current.observed_at
    );
    trace.record(
        "observer",
        format!("{leader} withheld the reading {restarting_host}'s former run took"),
    );

    pauses.release_node_memory_answer_pause(leader);
    let unasked = answered(unasked).await?;
    let returned = row(&unasked, &restarting)?;
    assert!(returned.live, "the new run is live: {returned:?}");
    let reason = unavailable(returned)?;
    assert_eq!(reason, "the node joined after the live nodes were asked");
    reported(&unasked, leader)?;
    trace.record(
        "observer",
        format!("{other_host} named the node that returned after it asked"),
    );
    Ok(())
}

/// A question about every node's memory that its session waits for while the plan goes on.
fn ask(session: Client) -> AbortOnDropHandle<io::Result<NodeInspection>> {
    AbortOnDropHandle::new(spawn(async move { inspect(&session).await }))
}

async fn answered(
    question: AbortOnDropHandle<io::Result<NodeInspection>>,
) -> io::Result<NodeInspection> {
    timeout(READY, question)
        .await
        .map_err(|_| io::Error::other("a question about the nodes' memory was never answered"))?
        .map_err(io::Error::other)?
}

async fn held(pauses: &ConfiguredFaultInjection, node: &ClusterNodeName) -> io::Result<()> {
    timeout(READY, pauses.wait_for_node_memory_answer_pause(node))
        .await
        .map_err(|_| io::Error::other(format!("{node} was never asked for its memory")))
}

async fn inspect(session: &Client) -> io::Result<NodeInspection> {
    let outcome = command(session, "SHOW NODES;").await?;
    match outcome.node_inspection {
        Some(inspection) => Ok(*inspection),
        None => Err(io::Error::other("SHOW NODES gave no typed inspection")),
    }
}

/// Waits until `session`'s node shows a reading of a run of `node` after `former`. The former run
/// is gone, so a reading of it is wrong whatever the node still knows.
async fn reading_of_the_next_run(
    session: &Client,
    node: &ClusterNodeName,
    former: ClusterNodeIncarnation,
) -> io::Result<NodeMemoryReading> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            let inspection = inspect(session).await?;
            if let Some(InspectedNodeMemory::Reported(reading)) = &row(&inspection, node)?.memory {
                assert!(
                    reading.incarnation > former,
                    "{node}'s former run {former} is gone and gives no reading: {reading:?}"
                );
                assert_eq!(
                    reading.available_ram_bytes,
                    Measured::Value(LATER_RUN_AVAILABLE_BYTES)
                );
                return Ok(reading.clone());
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("no reading of {node}'s new run was ever shown")))?
}

fn row<'inspection>(
    inspection: &'inspection NodeInspection,
    node: &ClusterNodeName,
) -> io::Result<&'inspection NodeInspectionRow> {
    inspection
        .nodes
        .iter()
        .find(|row| &row.name == node)
        .ok_or_else(|| io::Error::other(format!("SHOW NODES listed no {node}")))
}

fn reported<'inspection>(
    inspection: &'inspection NodeInspection,
    node: &ClusterNodeName,
) -> io::Result<&'inspection NodeMemoryReading> {
    match &row(inspection, node)?.memory {
        Some(InspectedNodeMemory::Reported(reading)) => Ok(reading),
        memory => Err(io::Error::other(format!(
            "SHOW NODES gave no reading of {node}: {memory:?}"
        ))),
    }
}

fn unavailable(row: &NodeInspectionRow) -> io::Result<&str> {
    match &row.memory {
        Some(InspectedNodeMemory::Unavailable { reason }) => Ok(reason),
        memory => Err(io::Error::other(format!(
            "SHOW NODES gave no reason why {} has no reading: {memory:?}",
            row.name
        ))),
    }
}
