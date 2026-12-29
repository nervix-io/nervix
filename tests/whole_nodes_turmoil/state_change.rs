//! The whole-node checks of a statement that deletes state rows while the node that runs the units
//! it changes is cut off from the node that asked or from the one that keeps their branch lists,
//! starts again, or gives the units away, and of one that is called off while that node cannot be
//! reached.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The graph and the rows the statement finds, which node keeps the branch lists, the
//!   moment at which each fault meets the statement, and what its report and the keys it left must
//!   be.
//! - **Depends on.** The whole-node fixture's hosts, faults and client sessions, the hold before a
//!   page of a change, and the Rust client's typed report.
//! - **Must not know.** The messages between the node that asked and the node that runs the units,
//!   or how a unit finds and forgets a key.

use std::{io, time::Duration};

use meticulous::ResultExt as _;
use nervix_client_core::{Client, CommandOutcome};
use nervix_models::{
    ClusterNodeName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName,
    PartitionChangeOutcome, StateChangeCancellation, StateChangeCounts, StateChangeReport, Unit,
};
use nervix_primitives::sync::CancellationToken;

use super::{
    AbortOnDropHandle, ConfiguredFaultInjection, Fault, FaultRequest, NODES, POLL, READY,
    SemanticTrace, command, consume_budget, domain, host_name, mpsc, publish_tenant, request,
    sleep, spawn, timeout, wait_for_held_rows,
};

/// What meets a statement whose units all run on one node, while the client asked another one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum StateChangeFault {
    /// The link between the two nodes is broken from before the units are changed until after.
    LostLink,
    /// The link between the units' node and the one that keeps the branch lists of both partitions
    /// is broken from before the statement comes to the units until after. It comes to them through
    /// the leader, and changes neither before somebody can confirm the lists.
    LostLists,
    /// The units' node crashes before it changes them, and starts again with its own files.
    OwnerRestart,
    /// The units move to the third node while the link between the first two is broken, one of them
    /// after it was changed and the other one before.
    Move,
}

/// A deduplicator of two partitions, in which the tenant eta falls into the first one and gamma
/// into the second.
const GRAPH: &str = "
    CREATE SCHEMA tenant_key ( tenant STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA value_key ( value I64 );
    CREATE RELAY inbound SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY deduped SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR dedupe FROM inbound
        DEDUPLICATE ON SCHEMA value_key INHERIT value MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
";
const DEDUPLICATOR: &str = "DEDUPLICATOR dedupe";
const DELETE: &str = "DELETE DEDUPLICATOR dedupe STATE keys WHERE state.value = 20;";

/// The events each tenant's branch remembers. The statement deletes one key of each branch.
const EVENTS: [(&str, i64); 4] = [("eta", 10), ("eta", 20), ("gamma", 20), ("gamma", 30)];
const KEYS_BEFORE: u64 = 4;
const KEYS_AFTER: u64 = 2;

/// How long the plan looks on while the units wait for a list that nobody can confirm.
const UNCONFIRMED: Duration = Duration::from_secs(10);

/// What a partition counts whose one branch remembers the key the statement names.
const ONE_KEY: StateChangeCounts = StateChangeCounts {
    branches_examined: 1,
    branches_changed: 1,
    rows_changed: 1,
    rows_in_flight: 0,
};
/// What a partition counts whose one branch does not remember that key any more.
const NO_KEY: StateChangeCounts = StateChangeCounts {
    branches_examined: 1,
    branches_changed: 0,
    rows_changed: 0,
    rows_in_flight: 0,
};

/// One simulated node with the observer's session on it.
struct Host<'a> {
    name: &'static str,
    session: &'a Client,
}

/// The parts the three nodes play in a plan.
struct Hosts<'a> {
    leader: Host<'a>,
    /// The follower that runs both units of the deduplicator.
    owner: Host<'a>,
    /// The other follower, which the client asks to delete the keys. Where this one keeps the branch
    /// lists, the client asks the leader.
    asked: Host<'a>,
}

impl<'a> Hosts<'a> {
    fn around(leader: &ClusterNodeName, sessions: [&'a Client; NODES.len()]) -> io::Result<Self> {
        let leading = host_name(leader)?;
        let hosts = NODES
            .into_iter()
            .zip(sessions)
            .map(|(name, session)| Host { name, session });
        let (mut leaders, followers): (Vec<_>, Vec<_>) =
            hosts.partition(|host| host.name == leading);
        let mut followers = followers.into_iter();
        let (Some(leader), Some(owner), Some(asked)) =
            (leaders.pop(), followers.next(), followers.next())
        else {
            return Err(io::Error::other(format!(
                "the leader {leader} is not one of the three simulated nodes"
            )));
        };
        Ok(Self {
            leader,
            owner,
            asked,
        })
    }

    /// Builds the graph with the branch lists of both partitions on the node `lists`, gives both
    /// units of the deduplicator to the owner, and publishes the events whose keys its branches
    /// remember.
    ///
    /// A statement has the list of a unit confirmed before it changes the unit. So which node keeps
    /// the lists decides whether a broken link holds the statement up. A list stays on the node
    /// where it began, and only `lists` takes one while the others are cordoned.
    async fn remember_keys(&self, lists: &Host<'_>) -> io::Result<()> {
        let leader = self.leader.session;
        let hosts = [&self.leader, &self.owner, &self.asked];
        let others = hosts.into_iter().filter(|host| host.name != lists.name);
        for host in others.clone() {
            command(leader, &format!("CORDON NODE {};", host.name)).await?;
        }
        command(leader, "CREATE UNPACED DOMAIN replay_domain;").await?;
        for host in hosts {
            host.session.set_domain(Some(domain())).await;
        }
        command(leader, "BEGIN;").await?;
        command(leader, GRAPH).await?;
        command(leader, "COMMIT;").await?;
        command(leader, "START;").await?;
        for host in others {
            command(leader, &format!("UNCORDON NODE {};", host.name)).await?;
        }
        self.relocate(&self.owner).await?;
        for (tenant, value) in EVENTS {
            publish_tenant(leader, tenant, value).await?;
        }
        self.hold_keys(KEYS_BEFORE).await
    }

    /// Saves the keys with a stop, so that the owner finds all of them again after a crash, and has
    /// the cluster leave the owner its units while it is away.
    async fn outlast_a_crash(&self) -> io::Result<()> {
        let leader = self.leader.session;
        command(leader, "STOP;").await?;
        command(
            leader,
            "ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 2m;",
        )
        .await?;
        command(leader, "START;").await?;
        self.hold_keys(KEYS_BEFORE).await
    }

    /// Waits until the node that was asked sees the deduplicator remember `count` keys.
    async fn hold_keys(&self, count: u64) -> io::Result<()> {
        wait_for_held_rows(self.asked.session, DEDUPLICATOR, "keys", count).await
    }

    /// Gives both units of the deduplicator to `node`.
    async fn relocate(&self, node: &Host<'_>) -> io::Result<()> {
        let statement = format!(
            "RELOCATE {DEDUPLICATOR} ONTO NODE {} IGNORE PREFERENCES;",
            node.name
        );
        command(self.leader.session, &statement).await?;
        Ok(())
    }
}

/// The statement, on the task of the client that waits for its reply.
struct RunningDelete {
    reply: AbortOnDropHandle<io::Result<CommandOutcome>>,
    /// Calls the statement off, as Ctrl-C does in the CLI.
    calling_off: CancellationToken,
}

impl RunningDelete {
    fn begin(client: &Client) -> Self {
        let client = client.clone();
        let calling_off = CancellationToken::new();
        let called_off = calling_off.clone();
        let reply = AbortOnDropHandle::new(spawn(async move {
            let statement = client.prepare_execution(DELETE).await;
            client
                .execute_prepared_with_cancellation(&statement, &called_off)
                .await
                .map_err(|report| io::Error::other(report.into_error()))
        }));
        Self { reply, calling_off }
    }

    fn call_off(&self) {
        self.calling_off.cancel();
    }

    fn must_still_run(&self) -> io::Result<()> {
        if self.reply.is_finished() {
            return Err(io::Error::other(
                "the statement ended although it could not learn what became of its units",
            ));
        }
        Ok(())
    }

    async fn outcome(self) -> io::Result<CommandOutcome> {
        timeout(READY, self.reply)
            .await
            .map_err(|_| io::Error::other("the statement never ended after its fault"))?
            .map_err(io::Error::other)?
    }
}

/// Holds the statement's first page in each partition of the deduplicator.
struct HeldUnits<'a> {
    holds: &'a ConfiguredFaultInjection,
    first: DomainNodeUnitRef,
    second: DomainNodeUnitRef,
}

impl<'a> HeldUnits<'a> {
    fn hold(holds: &'a ConfiguredFaultInjection) -> Self {
        let name: ModelName = "dedupe"
            .parse()
            .assured("the fixture's deduplicator name is valid");
        let entity = DomainNodeRef::node_in(domain(), ModelKind::Deduplicator, name);
        let held = Self {
            holds,
            first: DomainNodeUnitRef::new(entity.clone(), Unit::partition(0)),
            second: DomainNodeUnitRef::new(entity, Unit::partition(1)),
        };
        holds.pause_state_change(held.first.clone());
        holds.pause_state_change(held.second.clone());
        held
    }

    async fn reached(&self) -> io::Result<()> {
        for unit in [&self.first, &self.second] {
            timeout(READY, self.holds.wait_for_state_change(unit))
                .await
                .map_err(|_| io::Error::other(format!("no page of {unit:?} reached its hold")))?;
        }
        Ok(())
    }

    /// Looks on for `duration`. No page may begin meanwhile, so none may come to its hold.
    async fn must_not_begin_within(&self, duration: Duration) -> io::Result<()> {
        let begun = async {
            nervix_primitives::select! {
                () = self.holds.wait_for_state_change(&self.first) => &self.first,
                () = self.holds.wait_for_state_change(&self.second) => &self.second,
            }
        };
        if let Ok(unit) = timeout(duration, begun).await {
            return Err(io::Error::other(format!(
                "a page of {unit:?} began although nobody could confirm its branch list"
            )));
        }
        Ok(())
    }

    /// Waits until the held page of the second partition gave up its hold by itself.
    async fn second_gave_up(&self) -> io::Result<()> {
        timeout(READY, self.holds.wait_until_state_change_left(&self.second))
            .await
            .map_err(|_| io::Error::other("the held page outlived what it was asked for"))
    }
}

/// A statement that was asked for, with both units held before the first page they change.
struct HeldDelete<'a> {
    hosts: &'a Hosts<'a>,
    units: HeldUnits<'a>,
    deleting: RunningDelete,
    faults: &'a mpsc::Sender<FaultRequest>,
    trace: &'a SemanticTrace,
}

impl<'a> HeldDelete<'a> {
    async fn begin(
        hosts: &'a Hosts<'a>,
        faults: &'a mpsc::Sender<FaultRequest>,
        holds: &'a ConfiguredFaultInjection,
        trace: &'a SemanticTrace,
    ) -> io::Result<Self> {
        let held = Self::ask(&hosts.asked, hosts, faults, holds, trace);
        held.units.reached().await?;
        held.trace.record(
            "observer",
            format!(
                "{} asked {} to change both partitions, and neither is changed yet",
                hosts.asked.name, hosts.owner.name
            ),
        );
        Ok(held)
    }

    /// The same while the owner can't reach the node that keeps the lists of its units. No page
    /// begins before the link is back, since a list could lack a branch that the owner has not heard
    /// of. The leader still reaches both nodes, so the statement comes to the units, and neither
    /// node leaves the cluster.
    async fn begin_without_lists(
        hosts: &'a Hosts<'a>,
        faults: &'a mpsc::Sender<FaultRequest>,
        holds: &'a ConfiguredFaultInjection,
        trace: &'a SemanticTrace,
    ) -> io::Result<Self> {
        let Hosts {
            leader,
            owner,
            asked: keeper,
        } = hosts;
        request(faults, Fault::Sever(keeper.name, owner.name)).await?;
        let held = Self::ask(leader, hosts, faults, holds, trace);
        held.units.must_not_begin_within(UNCONFIRMED).await?;
        held.deleting.must_still_run()?;
        trace.record(
            "observer",
            format!(
                "neither partition was begun while {} could not ask {} about the lists",
                owner.name, keeper.name
            ),
        );
        request(faults, Fault::Mend(keeper.name, owner.name)).await?;
        held.units.reached().await?;
        trace.record(
            "observer",
            format!(
                "{} could ask {} again, and neither partition is changed yet",
                owner.name, keeper.name
            ),
        );
        Ok(held)
    }

    fn ask(
        node: &Host<'_>,
        hosts: &'a Hosts<'a>,
        faults: &'a mpsc::Sender<FaultRequest>,
        holds: &'a ConfiguredFaultInjection,
        trace: &'a SemanticTrace,
    ) -> Self {
        Self {
            hosts,
            units: HeldUnits::hold(holds),
            deleting: RunningDelete::begin(node.session),
            faults,
            trace,
        }
    }

    /// Has `fault` meet the statement, and leaves nothing of the fault behind.
    async fn meet(&self, fault: StateChangeFault) -> io::Result<()> {
        match fault {
            StateChangeFault::LostLink => self.lose_the_link().await,
            // It met the statement before the first page, and is over.
            StateChangeFault::LostLists => {
                self.let_both_be_changed();
                Ok(())
            }
            StateChangeFault::OwnerRestart => self.restart_the_owner().await,
            StateChangeFault::Move => self.move_the_units().await,
        }
    }

    fn let_both_be_changed(&self) {
        self.units.holds.release_state_change(&self.units.first);
        self.units.holds.release_state_change(&self.units.second);
    }

    /// Both partitions are changed while nothing the owner says reaches the node that asked.
    async fn lose_the_link(&self) -> io::Result<()> {
        let Hosts {
            leader,
            owner,
            asked,
        } = self.hosts;
        request(self.faults, Fault::Sever(asked.name, owner.name)).await?;
        self.let_both_be_changed();
        wait_for_held_rows(leader.session, DEDUPLICATOR, "keys", KEYS_AFTER).await?;
        self.deleting.must_still_run()?;
        self.trace.record(
            "observer",
            format!("the keys went while nothing reached {}", asked.name),
        );
        request(self.faults, Fault::Mend(asked.name, owner.name)).await
    }

    /// The owner crashes before it changed anything, and comes back with the keys it had saved.
    async fn restart_the_owner(&self) -> io::Result<()> {
        let owner = &self.hosts.owner;
        request(self.faults, Fault::Crash(owner.name)).await?;
        request(self.faults, Fault::Restart(owner.name)).await?;
        self.trace.record(
            "observer",
            format!("{} crashed and started again", owner.name),
        );
        Ok(())
    }

    /// Both units move to the leader, the first after its partition was changed and the second
    /// before, while nothing the owner says reaches the node that asked.
    async fn move_the_units(&self) -> io::Result<()> {
        let Hosts {
            leader,
            owner,
            asked,
        } = self.hosts;
        self.change_one_partition_unheard().await?;
        self.hosts.relocate(leader).await?;
        self.units.second_gave_up().await?;
        self.deleting.must_still_run()?;
        self.trace.record(
            "observer",
            format!(
                "{} changed one partition and gave both to {}, and nothing of it reached {}",
                owner.name, leader.name, asked.name
            ),
        );
        request(self.faults, Fault::Mend(asked.name, owner.name)).await
    }

    /// The owner changes the first partition while nothing it says reaches the node that asked.
    async fn change_one_partition_unheard(&self) -> io::Result<()> {
        let Hosts {
            leader,
            owner,
            asked,
        } = self.hosts;
        request(self.faults, Fault::Sever(asked.name, owner.name)).await?;
        self.units.holds.release_state_change(&self.units.first);
        wait_for_held_rows(leader.session, DEDUPLICATOR, "keys", KEYS_BEFORE - 1).await
    }
}

/// Deletes one key from each of the two branches through a node that runs neither of their units,
/// while `fault` meets the node that does. The statement ends by itself, counts each key once, and
/// leaves the other keys alone.
pub(super) async fn state_change_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    holds: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
    fault: StateChangeFault,
) -> io::Result<()> {
    let hosts = Hosts::around(leader, sessions)?;
    let lists = match fault {
        StateChangeFault::LostLists => &hosts.asked,
        StateChangeFault::LostLink | StateChangeFault::OwnerRestart | StateChangeFault::Move => {
            &hosts.leader
        }
    };
    hosts.remember_keys(lists).await?;
    if fault == StateChangeFault::OwnerRestart {
        hosts.outlast_a_crash().await?;
    }

    let held = match fault {
        StateChangeFault::LostLists => {
            HeldDelete::begin_without_lists(&hosts, faults, holds, &trace).await?
        }
        StateChangeFault::LostLink | StateChangeFault::OwnerRestart | StateChangeFault::Move => {
            HeldDelete::begin(&hosts, faults, holds, &trace).await?
        }
    };
    held.meet(fault).await?;
    let outcome = held.deleting.outcome().await?;
    check_applied(&outcome, [ONE_KEY, ONE_KEY])?;
    hosts.hold_keys(KEYS_AFTER).await?;
    trace.record(
        "observer",
        "the statement counted one key in each partition, and the others stayed",
    );
    // A deduplicator that forgot the key takes its next copy for a first one and remembers it.
    publish_until_taken(hosts.leader.session, "eta", 20).await?;
    hosts.hold_keys(KEYS_AFTER + 1).await?;
    trace.record("observer", "the next copy of a deleted key passed");
    Ok(())
}

/// Calls the statement off after the owner changed one of the two partitions, while nothing passes
/// between the owner and the node that asked. Every other node still reaches both, so neither leaves
/// the cluster.
///
/// The statement ends although the owner cannot say what it did. The owner lets go of the other
/// partition once the link is back, and the same statement then changes exactly that one.
pub(super) async fn called_off_state_change_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    holds: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let hosts = Hosts::around(leader, sessions)?;
    let Hosts { owner, asked, .. } = &hosts;
    hosts.remember_keys(&hosts.leader).await?;

    let held = HeldDelete::begin(&hosts, faults, holds, &trace).await?;
    held.change_one_partition_unheard().await?;
    held.deleting.must_still_run()?;
    held.deleting.call_off();
    let called_off = held.deleting.outcome().await?;
    check_called_off_unheard(&called_off)?;
    trace.record(
        "observer",
        format!(
            "{} ended the statement while it could not reach {}",
            asked.name, owner.name
        ),
    );

    request(faults, Fault::Mend(asked.name, owner.name)).await?;
    held.units.second_gave_up().await?;
    hosts.hold_keys(KEYS_BEFORE - 1).await?;
    trace.record(
        "observer",
        format!("{} let go of the partition it had not changed", owner.name),
    );

    let rest = RunningDelete::begin(asked.session).outcome().await?;
    check_applied(&rest, [NO_KEY, ONE_KEY])?;
    hosts.hold_keys(KEYS_AFTER).await?;
    trace.record("observer", "the same statement deleted exactly the rest");
    Ok(())
}

/// Checks that the statement ended applied, with `counts` in the two partitions.
fn check_applied(outcome: &CommandOutcome, counts: [StateChangeCounts; 2]) -> io::Result<()> {
    let report = report_of(outcome)?;
    let counted = report.partitions.iter().map(|partition| partition.counts);
    if !outcome.succeeded() || !report.is_applied() || !counted.eq(counts) {
        return Err(io::Error::other(format!(
            "the statement did not count each key once: {report:?}"
        )));
    }
    Ok(())
}

/// Checks that the statement ended as called off in both partitions, with nothing counted that its
/// node did not hear of.
fn check_called_off_unheard(outcome: &CommandOutcome) -> io::Result<()> {
    const CALLED_OFF: PartitionChangeOutcome =
        PartitionChangeOutcome::Cancelled(StateChangeCancellation::Requested);
    let report = report_of(outcome)?;
    let mut endings = Vec::new();
    for partition in &report.partitions {
        endings.push((partition.outcome, partition.counts));
    }
    let unheard = (CALLED_OFF, StateChangeCounts::default());
    if outcome.succeeded() || endings != [unheard, unheard] {
        return Err(io::Error::other(format!(
            "the statement did not end as called off: {report:?}"
        )));
    }
    Ok(())
}

fn report_of(outcome: &CommandOutcome) -> io::Result<&StateChangeReport> {
    match &outcome.state_change {
        Some(report) => Ok(report),
        None => Err(io::Error::other(format!(
            "the statement carries no report: {}",
            outcome.message
        ))),
    }
}

/// Publishes one event, again until the graph confirms it: an ingestor whose node was away may not
/// take it at once.
async fn publish_until_taken(client: &Client, tenant: &str, value: i64) -> io::Result<()> {
    timeout(READY, async {
        while publish_tenant(client, tenant, value).await.is_err() {
            consume_budget().await;
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("the graph never took {tenant}'s event")))
}
