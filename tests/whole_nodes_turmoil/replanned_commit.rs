//! The whole-node check of a transaction whose plan a failover changes before its commit: the
//! server refuses that commit and applies nothing, and the client commits the same transaction once
//! it inspected the plan that stands now.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The order in which a node's loss, a transaction's statement, the leader's new
//!   schedule and the transaction's commits follow each other.
//! - **Depends on.** The whole-node fixture's graph, faults, client sessions and commit, and the
//!   harness control that holds the leader's first failover of a domain before its publication.
//! - **Must not know.** How a leader plans a failover, or what a transaction's preview covers.

use std::{io, time::Duration};

use meticulous::OptionExt as _;
use nervix_primitives::{
    task::consume_budget,
    time::{sleep, timeout},
};

use super::{
    Client, ClusterNodeName, CommandDisposition, ConfiguredFaultInjection, EVENT_KEY, Fault,
    FaultRequest, GRAPH, NODES, POLL, READY, SemanticTrace, command, commit, domain, host_name,
    mpsc, publish, request, wait_for_node_recorded_lost, wait_for_state,
};

/// How long the deduplicator's replica has to store a copy of the key before the owner is lost. A
/// changed state reaches its replica once a second, so the failover finds the last copy there.
const COPIED: Duration = Duration::from_secs(5);

/// Cuts the deduplicator's owner off, and holds the leader's new schedule back until a transaction
/// has its statement. The leader then publishes that schedule before the client commits.
pub(super) async fn replanned_commit_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    let coordinator = host_name(&leader)?;
    let (_, session) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == coordinator)
        .assured("the leader is one of the simulated nodes");
    let domain = domain();
    // Without a unit of its own, the leader stays connected and plans the failover.
    command(session, &format!("CORDON NODE {coordinator};")).await?;
    command(session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    session.set_domain(Some(domain.clone())).await;
    command(session, "BEGIN;").await?;
    command(session, GRAPH).await?;
    command(session, "COMMIT;").await?;
    command(session, "START;").await?;
    publish(session, EVENT_KEY).await?;
    let owner = host_name(&wait_for_state(session, None).await?)?;
    let (_, witness) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name != coordinator && *name != owner)
        .assured("a third node stays connected to the leader");
    witness.set_domain(Some(domain.clone())).await;
    sleep(COPIED).await;

    controls.pause_first_forced_recovery_publication(domain.clone());
    request(&faults, Fault::Partition(owner)).await?;
    wait_for_node_recorded_lost(session, owner).await?;
    timeout(
        READY,
        controls.wait_for_forced_recovery_publication_pause(&domain),
    )
    .await
    .map_err(|_| io::Error::other(format!("the leader never planned the failover of {owner}")))?;
    trace.record(
        "observer",
        format!("{owner} is cut off and recorded lost, and the leader's new schedule is held back"),
    );

    let committed = controls.consensus_observer(&leader);
    let before = committed.domain_planning_inputs(&domain).await;
    command(session, "BEGIN;").await?;
    command(session, "CREATE RELAY audited SCHEMA event UNPARAMETRIZED;").await?;
    controls.release_forced_recovery_publication(&domain);
    timeout(READY, async {
        loop {
            consume_budget().await;
            let current = committed.domain_planning_inputs(&domain).await;
            if current.scheduled() != before.scheduled() {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the leader never published the schedule it held back"))?;
    trace.record(
        "observer",
        "the leader published its new schedule after the transaction's statement",
    );

    let refused = session
        .execute("COMMIT;")
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let CommandDisposition::PreviewStale { .. } = refused.disposition else {
        return Err(io::Error::other(format!(
            "the commit planned before the failover was not refused as stale: {}",
            refused.message
        )));
    };
    // The witness knows the graph's relays, so a relay it does not know was not created.
    command(witness, "DESCRIBE RELAY deduped;").await?;
    if command(witness, "DESCRIBE RELAY audited;").await.is_ok() {
        return Err(io::Error::other("the refused commit created its relay"));
    }
    trace.record(
        "observer",
        "the server refused the commit planned before the failover and applied nothing",
    );

    commit(session).await?;
    command(witness, "DESCRIBE RELAY audited;").await?;
    trace.record(
        "observer",
        "the client inspected its transaction and committed it again, and the relay exists",
    );
    Ok(())
}
