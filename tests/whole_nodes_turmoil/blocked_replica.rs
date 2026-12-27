//! The whole-node check of an owner whose link to one of its two replicas is cut while the other
//! replica still reaches both. Membership keeps the unreachable replica live through the healthy
//! replica's gossip. Offers to the healthy replica must not stall behind the unreachable one, so
//! when the owner is lost the healthy replica takes over with every newest row.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The materialized relay with two replicas, the asymmetric link cut between owner and
//!   one replica, and the failover check that the surviving healthy replica holds every latest row.
//! - **Depends on.** The whole-node fixture's faults, client sessions, cluster status, and state
//!   table inspection.
//! - **Must not know.** How an owner schedules per-replica checkpoint offers internally.

use std::{collections::BTreeMap, io, time::Duration};

use meticulous::OptionExt as _;
use nervix_client_core::Client;
use nervix_client_wire::{CellView, StateInspectionResult, StateTableColumnScope};
use nervix_models::ClusterNodeName;
use nervix_primitives::time::sleep;

use super::{
    Fault, FaultRequest, NODES, SemanticTrace, command, domain, host_name, mpsc, publish_tenant,
    request, wait_for_status_line,
};

/// How long the plan waits after cutting the link between owner and blocked replica for the
/// existing HTTP/2 connection to close on its ping timeout while gossip keeps both nodes live.
const CUT_SETTLE: Duration = Duration::from_secs(12);

/// Spacing between writes during the cut so each batch persists its own checkpoint revision.
const WRITE_SPACING: Duration = Duration::from_secs(3);

/// Hold before owner crash so snapshots (1s interval) and healthy-replica catch-up finish.
const FOLLOW_HOLD: Duration = Duration::from_secs(6);

fn graph_for(owner: &str, healthy: &str) -> String {
    format!(
        "
        CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
        CREATE SCHEMA tenant_key ( tenant STRING );
        CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 64 EVICT LRU;
        CREATE RELAY tenant_state SCHEMA tenant_event PARAMETRIZED BY by_tenant
            WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
            MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
            ON QUIESCE SUSPEND TIMESTAMP NOW
            TO tenant_state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
            FLUSH IMMEDIATE;
        CREATE PLACEMENT blocked_worker DOMAIN WIDE
            PREFER NODES WHERE node.name = '{healthy}' RANK 2;
        CREATE PLACEMENT blocked_owner FOR tenant_state
            PREFER NODES WHERE node.name = '{owner}' RANK 1;
        "
    )
}

fn has_owner_and_replicas(fields: &[&str], owner: &str, replicas: &[&str]) -> bool {
    let expected_owner = format!("owner={owner}");
    if !fields.contains(&expected_owner.as_str()) {
        return false;
    }
    if replicas.is_empty() {
        return true;
    }
    let Some(found) = fields
        .iter()
        .find_map(|field| field.strip_prefix("replicas="))
    else {
        return false;
    };
    let mut actual: Vec<&str> = found.split(',').collect();
    actual.sort_unstable();
    let mut expected = replicas.to_vec();
    expected.sort_unstable();
    actual == expected
}

fn has_surviving_owner(fields: &[&str], lost_owner: &str) -> bool {
    let Some(owner) = fields
        .iter()
        .find_map(|field| field.strip_prefix("owner="))
    else {
        return false;
    };
    !owner.is_empty() && owner != "-" && owner != lost_owner
}

async fn read_materialized_values(session: &Client) -> io::Result<BTreeMap<String, i64>> {
    let outcome = command(session, "SHOW RELAY tenant_state MATERIALIZED STATE record;").await?;
    let Some(state) = outcome.state else {
        return Err(io::Error::other(
            "SHOW RELAY tenant_state MATERIALIZED STATE returned no state payload",
        ));
    };
    let StateInspectionResult::Table(page) = state.result else {
        return Err(io::Error::other(format!(
            "SHOW RELAY tenant_state MATERIALIZED STATE returned non-table result: {:?}",
            state.result
        )));
    };
    let tenant_col = page
        .columns
        .iter()
        .position(|c| c.scope == StateTableColumnScope::Branch && c.field.name.as_str() == "tenant")
        .ok_or_else(|| io::Error::other("state table has no branch column 'tenant'"))?;
    let value_col = page
        .columns
        .iter()
        .position(|c| c.scope == StateTableColumnScope::State && c.field.name.as_str() == "value")
        .ok_or_else(|| io::Error::other("state table has no state column 'value'"))?;
    let mut values = BTreeMap::new();
    for frame in &page.frames {
        for row in frame.batch().rows() {
            let (Some(CellView::String(tenant)), Some(CellView::I64(value))) =
                (row.get(tenant_col), row.get(value_col))
            else {
                return Err(io::Error::other(
                    "state table row carried unexpected cell types",
                ));
            };
            values.insert(tenant.to_owned(), value);
        }
    }
    Ok(values)
}

pub(super) async fn blocked_replica_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let healthy = host_name(leader)?;
    let mut followers = NODES.into_iter().filter(|name| *name != healthy);
    let (Some(blocked), Some(owner), None) =
        (followers.next(), followers.next(), followers.next())
    else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let session = sessions[NODES
        .into_iter()
        .position(|name| name == healthy)
        .assured("the leader is one of the simulated nodes")];

    command(session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    session.set_domain(Some(domain())).await;
    command(session, "BEGIN;").await?;
    command(session, &graph_for(owner, healthy)).await?;
    command(session, "COMMIT;").await?;
    command(session, "START;").await?;

    wait_for_status_line(
        session,
        "relay",
        "tenant_state",
        &format!("on {owner} with replicas {blocked},{healthy}"),
        |fields| has_owner_and_replicas(fields, owner, &[blocked, healthy]),
    )
    .await?;

    for branch in ["alpha", "beta"] {
        publish_tenant(session, branch, 1).await?;
    }
    sleep(FOLLOW_HOLD).await;
    trace.record(
        "observer",
        format!("initial rows written on {owner} with replicas {blocked} and {healthy}"),
    );

    request(faults, Fault::Sever(owner, blocked)).await?;
    sleep(CUT_SETTLE).await;
    // Confirm gossip through the leader kept the blocked replica live and in the schedule.
    wait_for_status_line(
        session,
        "relay",
        "tenant_state",
        &format!("still on {owner} with replicas {blocked},{healthy} after cut"),
        |fields| has_owner_and_replicas(fields, owner, &[blocked, healthy]),
    )
    .await?;

    for value in [2_i64, 3_i64, 4_i64] {
        for branch in ["alpha", "beta"] {
            publish_tenant(session, branch, value).await?;
        }
        sleep(WRITE_SPACING).await;
    }
    sleep(FOLLOW_HOLD).await;
    wait_for_status_line(
        session,
        "relay",
        "tenant_state",
        &format!("still on {owner} with replicas {blocked},{healthy} before crash"),
        |fields| has_owner_and_replicas(fields, owner, &[blocked, healthy]),
    )
    .await?;
    trace.record(
        "observer",
        format!("wrote revisions 2..=4 on {owner} while {owner}<->{blocked} remained cut"),
    );

    request(faults, Fault::Crash(owner)).await?;
    wait_for_status_line(
        session,
        "relay",
        "tenant_state",
        &format!("failed over from {owner}"),
        |fields| has_surviving_owner(fields, owner),
    )
    .await?;

    let observed = read_materialized_values(session).await?;
    let expected = BTreeMap::from([("alpha".to_owned(), 4_i64), ("beta".to_owned(), 4_i64)]);
    if observed != expected {
        return Err(io::Error::other(format!(
            "surviving replica took over with stale materialized state: expected {expected:?}, \
             observed {observed:?}"
        )));
    }
    trace.record(
        "observer",
        format!("surviving replica took over with all latest rows {observed:?}"),
    );
    Ok(())
}
