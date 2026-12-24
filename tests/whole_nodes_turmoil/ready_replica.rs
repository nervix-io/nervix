//! The whole-node check of a replica that can take copies again while its owner is away. The replica
//! tells its owner that it can't take a copy, and the link between the two then breaks for so long
//! that each drops the other from its live members. Meanwhile the replica can take copies again, but
//! there is no owner it could tell. An owner offers nothing to a replica that isn't ready, so it
//! brings the replica up to date only if the replica tells it once it is back.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The plan in which a replica becomes ready again while its owner is away.
//! - **Depends on.** The counting graph, its placement and its checkpoint counts of the
//!   returned-owner check, the harness controls of what replicas take and the observation of what
//!   owners heard, and client sessions.
//! - **Must not know.** How a replica says whether it takes copies, or what the owner records of it.

use std::io;

use meticulous::ResultExt as _;
use nervix_client_core::Client;
use nervix_interconnect::RuntimeStateKind;
use nervix_models::{ClusterNodeName, DomainNodeRef, ModelKind};
use nervix_primitives::{
    task::{AbortOnDropHandle, spawn},
    time::{sleep, timeout},
};
use nervix_server::ConfiguredFaultInjection;

use super::{
    FaultRequest, NODES, READY, SemanticTrace, domain, mpsc,
    returned_owner::{
        CheckpointCounts, CountingNodes, RETURN_BOUND, SETTLE, UNCONFIRMED, publish,
        wait_until_confirmed,
    },
};

pub(super) async fn ready_replica_plan(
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
        ref replica_node,
        ..
    } = nodes;
    publish(session, 1).await?;
    wait_until_confirmed(session, replica, "first", READY).await?;
    trace.record(
        "observer",
        format!("the counter runs on {owner} and {replica} confirmed its first checkpoint"),
    );

    pauses.decline_state_replica_offers();
    // The record is answered only once its checkpoint is confirmed, so it is sent from a task of
    // its own.
    let waiting = {
        let session = session.clone();
        AbortOnDropHandle::new(spawn(async move { publish(&session, 2).await }))
    };
    // A replica answers for every branch of the counter at once, by the list that names them.
    let counter = DomainNodeRef::node_in(
        domain(),
        ModelKind::WasmProcessor,
        "counter"
            .parse()
            .assured("the fixture's processor name is valid"),
    );
    timeout(
        READY,
        pauses.wait_for_heard_replica_refusal(replica_node, &counter, RuntimeStateKind::BranchLru),
    )
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "{owner} never heard that {replica} can't take the second record's checkpoint"
        ))
    })?;
    nodes.part(faults, pauses).await?;
    pauses.accept_state_replica_offers();
    // Whatever the replica does about it has time to fail while the owner is away.
    sleep(SETTLE).await;
    let missed = CheckpointCounts::read(session).await?;
    if missed != UNCONFIRMED {
        return Err(io::Error::other(format!(
            "{owner} should still miss a copy of the second record's checkpoint: {missed:?}"
        )));
    }
    trace.record(
        "observer",
        format!("{replica} can take copies again, but {owner} is not a member it could tell"),
    );

    nodes.reunite(faults, pauses).await?;
    wait_until_confirmed(session, replica, "second", RETURN_BOUND).await?;
    timeout(RETURN_BOUND, waiting)
        .await
        .map_err(|_| io::Error::other("the confirmed second record was never answered"))?
        .map_err(io::Error::other)??;
    trace.record(
        "observer",
        format!("{owner} offered {replica} the second record's checkpoint once it was back"),
    );
    // The branch goes on, and its next checkpoint is offered as soon as it is there.
    publish(session, 3).await?;
    wait_until_confirmed(session, replica, "third", READY).await?;
    trace.record(
        "observer",
        format!("{replica} confirmed the third record's checkpoint"),
    );
    Ok(())
}
