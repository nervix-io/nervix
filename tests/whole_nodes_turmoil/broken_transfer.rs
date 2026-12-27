//! The whole-node checks of a state whose transfer to another node breaks on the way: the copy a new
//! replica fetches of a deduplicator that gets no input any more, and the state of a key that moved
//! to another partition. The link between the two nodes is cut while a part of the state has
//! arrived, and it returns later. The node that fetched must ask again by itself, since nothing new
//! happens that would have it look again.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The graphs whose deduplicators keep far more than a node accepts ahead of a reader,
//!   their placement on two nodes, and the plans that cut the link under a transfer.
//! - **Depends on.** The whole-node fixture's faults, producers and status reads, and the harness
//!   control that holds a transfer once its first chunk is stored.
//! - **Must not know.** How a node fetches a state, or what decides that it asks again.

use std::{io, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::Client;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::{sleep, timeout},
};
use nervix_server::ConfiguredFaultInjection;
use ubyte::ByteUnit;

use super::{
    Fault, FaultRequest, NODES, READY, SemanticTrace, command, domain, host_name, mpsc, publish,
    publish_keyed, request, status_resets, wait_for_checkpoint_keys, wait_for_retired_transition,
    wait_for_status_line,
};

/// Which transfer the plan breaks.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BrokenTransfer {
    /// The copy a replica fetches of a graph node without input.
    ReplicaCopy,
    /// The state of a key that moved to another partition, which the partition's node fetches.
    MovedKey,
}

/// What a node accepts ahead of a reader. The smallest state the plans transfer is eight times as
/// large, so most of it is still to come once the first chunk is stored.
pub(super) const ACCEPTED_AHEAD: ByteUnit = ByteUnit::Kibibyte(64);

/// How long the link stays cut: longer than either node keeps a connection whose pings go
/// unanswered, 7.5 s at the 10 s node unavailability timeout. The leader reaches both nodes
/// throughout, so neither leaves the cluster.
const CUT: Duration = Duration::from_secs(8);

/// How many copies in a row lose their link. An owner's offer that comes while a copy is on its way
/// has the replica fetch once more after it, which would hide a replica that gives up. The owner
/// gets no input here, so its offers run out.
const COPIES_CUT: usize = 3;

/// How long the first plan lets time pass after the last record. The nodes save every second what
/// changed, so the owner has offered all it has before its replica is there.
const SAVED: Duration = Duration::from_secs(3);

/// The keys the first graph's deduplicator remembers.
const KEYS: [i64; 4] = [1, 2, 3, 4];

/// The fixture's graph with keys of 128 KiB each. The deduplicator has to run together with the
/// relay it fills, so it gets a replica as soon as a second node takes units.
const COPIED_GRAPH: &str = "
    CREATE SCHEMA event ( event_id I64 );
    CREATE SCHEMA seen_event ( event_id I64, receipt STRING );
    CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
    CREATE RELAY deduped SCHEMA event UNPARAMETRIZED;
    CREATE CLIENT PRODUCER INGESTOR ingest FROM SCHEMA event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW TO inbound INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR dedupe FROM inbound
        DEDUPLICATE ON SCHEMA seen_event INHERIT event_id SET receipt = rpad('', 131072, '.')
        MAX TIME 1h UNPARAMETRIZED
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
    CREATE PLACEMENT dedupe_with_deduped FROM dedupe TO deduped REQUIRE COLOCATION;
";

/// Eight tenants over four partitions, so some move when the count grows to eight.
const TENANTS: std::ops::RangeInclusive<i64> = 1..=8;

/// A deduplicator that remembers 512 KiB of each record, so one record makes a tenant's state.
const MOVED_GRAPH: &str = "
    CREATE SCHEMA keyed_event ( tenant I64, seq I64 );
    CREATE SCHEMA tenant_key ( tenant I64 );
    CREATE SCHEMA seen_key ( seq I64, receipt STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024
        EVICT LRU;
    CREATE RELAY keyed_inbound SCHEMA keyed_event PARAMETRIZED BY by_tenant;
    CREATE RELAY keyed_deduped SCHEMA keyed_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR keyed_ingest FROM SCHEMA keyed_event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW TO keyed_inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR keyed_dedupe FROM keyed_inbound
        DEDUPLICATE ON SCHEMA seen_key INHERIT seq SET receipt = rpad('', 524288, '.')
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO keyed_deduped INHERIT ALL FLUSH IMMEDIATE;
";

/// The two nodes a state travels between, beside the leader, which reaches both throughout.
struct Transfer<'a> {
    faults: &'a mpsc::Sender<FaultRequest>,
    pauses: &'a ConfiguredFaultInjection,
    /// The leader's session. It carries every statement and every record.
    session: &'a Client,
    /// The node that has the state.
    holder: &'static str,
    /// The node that fetches it.
    receiver: &'static str,
    receiver_node: ClusterNodeName,
}

impl<'a> Transfer<'a> {
    fn new(
        sessions: [&'a Client; NODES.len()],
        faults: &'a mpsc::Sender<FaultRequest>,
        pauses: &'a ConfiguredFaultInjection,
        leader: &ClusterNodeName,
    ) -> io::Result<Self> {
        let coordinator = host_name(leader)?;
        let mut others = NODES.into_iter().filter(|name| *name != coordinator);
        let (Some(holder), Some(receiver), None) = (others.next(), others.next(), others.next())
        else {
            return Err(io::Error::other(format!(
                "the leader {leader} is not one of the three simulated nodes"
            )));
        };
        let session = sessions[NODES
            .into_iter()
            .position(|name| name == coordinator)
            .assured("the leader is one of the simulated nodes")];
        Ok(Self {
            faults,
            pauses,
            session,
            holder,
            receiver,
            receiver_node: receiver.parse().assured("a fixture node name is valid"),
        })
    }

    /// Creates the domain and starts `graph` while `node` alone takes units.
    async fn start_on(&self, node: &str, graph: &str) -> io::Result<()> {
        for other in NODES.into_iter().filter(|name| *name != node) {
            consume_budget().await;
            command(self.session, &format!("CORDON NODE {other};")).await?;
        }
        command(self.session, "CREATE UNPACED DOMAIN replay_domain;").await?;
        self.session.set_domain(Some(domain())).await;
        command(self.session, "BEGIN;").await?;
        command(self.session, graph).await?;
        command(self.session, "COMMIT;").await?;
        command(self.session, "START;").await?;
        Ok(())
    }

    /// Holds the receiver's next transfer once its first chunk is stored.
    fn hold_next(&self) {
        self.pauses
            .pause_state_transfer_after_first_chunk_on(self.receiver_node.clone());
    }

    /// Waits until the receiver has stored the first chunk of the transfer to be held. `what` says
    /// which one it is.
    async fn wait_until_held(&self, what: &str) -> io::Result<()> {
        timeout(
            READY,
            self.pauses
                .wait_for_state_transfer_chunk_pause(&self.receiver_node),
        )
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "{} did not fetch {what} from {} within {READY:?}",
                self.receiver, self.holder
            ))
        })
    }

    /// Lets the held transfer go on.
    fn release(&self) {
        self.pauses
            .release_state_transfer_chunk_pause(&self.receiver_node);
    }

    /// Cuts the link under the held transfer until its connection has ended, and brings the link
    /// back. The transfer that follows is held as well.
    async fn cut(&self) -> io::Result<()> {
        request(self.faults, Fault::Sever(self.holder, self.receiver)).await?;
        self.release();
        sleep(CUT).await;
        self.hold_next();
        request(self.faults, Fault::Mend(self.holder, self.receiver)).await
    }
}

/// Gives a deduplicator that gets no input any more a replica, and cuts the link under each copy
/// the replica starts, several times in a row. The replica then holds a whole copy, and takes the
/// deduplicator over with every key once the owner is lost.
///
/// The deduplicator stays on the node it started on until that node is lost, so nothing but a broken
/// copy can cost it what it remembers.
pub(super) async fn broken_copy_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let transfer = Transfer::new(sessions, faults, pauses, leader)?;
    let Transfer {
        session,
        holder: owner,
        receiver: replica,
        ..
    } = transfer;
    let owner_node: ClusterNodeName = owner.parse().assured("a fixture node name is valid");
    transfer.start_on(owner, COPIED_GRAPH).await?;
    for key in KEYS {
        publish(session, key).await?;
    }
    wait_for_checkpoint_keys(session, Some(&owner_node), &KEYS).await?;
    sleep(SAVED).await;

    // A second node takes units from here on, so the deduplicator gets its first replica, whose
    // copy is the first state that node ever fetches.
    transfer.hold_next();
    command(session, &format!("UNCORDON NODE {replica};")).await?;
    let placed = [format!("owner={owner}"), format!("replicas={replica}")];
    wait_for_status_line(
        session,
        "deduplicator",
        "dedupe",
        &format!("on {owner} with a replica on {replica}"),
        |fields| placed.iter().all(|field| fields.contains(&field.as_str())),
    )
    .await?;
    transfer.wait_until_held("its first copy").await?;
    trace.record(
        "observer",
        format!("{replica} fetches its first copy of the deduplicator on {owner}"),
    );
    for cut in 1..=COPIES_CUT {
        transfer.cut().await?;
        transfer
            .wait_until_held(&format!("the copy again after cut {cut}"))
            .await?;
        trace.record(
            "observer",
            format!("{replica} fetches the copy again after cut {cut}"),
        );
    }

    // The replica acknowledges a copy only once it has stored the whole of it.
    let replica_node = &transfer.receiver_node;
    pauses.hold_replica_acknowledgements(replica_node.clone(), owner_node.clone());
    transfer.release();
    timeout(
        READY,
        pauses.wait_for_held_replica_acknowledgement(replica_node, &owner_node),
    )
    .await
    .map_err(|_| io::Error::other(format!("{replica} never stored a whole copy")))?;
    pauses.release_replica_acknowledgements(replica_node, &owner_node);
    trace.record("observer", format!("{replica} stored a whole copy"));

    request(faults, Fault::Crash(owner)).await?;
    let taken_over = [
        format!("owner={replica}"),
        format!("transition_from={owner}"),
    ];
    let line = wait_for_status_line(
        session,
        "deduplicator",
        "dedupe",
        &format!("taken over from {owner}"),
        |fields| {
            taken_over
                .iter()
                .all(|field| fields.contains(&field.as_str()))
        },
    )
    .await?;
    let resets = status_resets(&line.split_whitespace().collect::<Vec<_>>())
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if !resets.is_empty() {
        return Err(io::Error::other(format!(
            "{replica} took the deduplicator over without its state: {resets:?}"
        )));
    }
    wait_for_checkpoint_keys(session, Some(replica_node), &KEYS).await?;
    trace.record(
        "observer",
        format!("{replica} took over from {owner} with every key"),
    );
    Ok(())
}

/// Raises a partition count, so that some tenants move to partitions on another node, and cuts the
/// link while that node fetches what the deduplicator remembers of the first of them. The tenant's
/// record then passes, and the change of the partition count ends.
pub(super) async fn broken_claim_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let transfer = Transfer::new(sessions, faults, pauses, leader)?;
    let Transfer {
        session,
        holder,
        receiver: claimant,
        ..
    } = transfer;
    transfer.start_on(holder, MOVED_GRAPH).await?;
    for tenant in TENANTS {
        publish_keyed(session, &domain(), tenant, 1).await?;
    }
    // Units that exist stay where they are, so the four new partitions alone go to the claimant.
    for statement in [
        format!("UNCORDON NODE {claimant};"),
        format!("CORDON NODE {holder};"),
    ] {
        consume_budget().await;
        command(session, &statement).await?;
    }
    transfer.hold_next();
    command(session, "ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;").await?;
    trace.record(
        "observer",
        format!("eight tenants on {holder}, and the four new partitions on {claimant}"),
    );

    // The first record of a tenant that moved has the claimant fetch what the holder remembers of
    // the tenant, and waits until it has.
    let publisher = session.clone();
    let records = AbortOnDropHandle::new(spawn(async move {
        for tenant in TENANTS {
            publish_keyed(&publisher, &domain(), tenant, 2).await?;
        }
        io::Result::Ok(())
    }));
    transfer
        .wait_until_held("the state of a tenant that moved")
        .await?;
    transfer.cut().await?;
    transfer
        .wait_until_held("the state of the tenant again after the cut")
        .await?;
    trace.record(
        "observer",
        format!("{claimant} fetches the state of the tenant again after the cut"),
    );
    transfer.release();
    let passed = timeout(READY, records)
        .await
        .map_err(|_| io::Error::other("the records of the eight tenants never all passed"))?;
    passed.map_err(io::Error::other)??;
    trace.record("observer", "a record of every tenant passed after the cut");
    wait_for_retired_transition(session).await?;
    trace.record("observer", "the change of the partition count ended");
    Ok(())
}
