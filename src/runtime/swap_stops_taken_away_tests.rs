//! A swap that ends units the cluster took from this node, while rows wait in one of them until
//! another unit has taken their key over.
//!
//! Layer: test harness.
//! - **Owns.** The test that such a swap gets through, although the waiting rows take every place
//!   the unit and the relay in front of it have, and the test of which units a swap names so that
//!   nothing waits in them.
//! - **Depends on.** The production swap and materialized relay, the registry's rule for the units
//!   in which rows wait in vain, and a partition's owner on another node that says nothing.
//! - **Must not know.** How a partition decides where a key goes on, or how a unit takes a key over
//!   from another.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_branches::EpochLifetimes;
use nervix_models::{
    DomainNodeRef, MaterializedRelayState, Model, OwnershipStateRecoveryOutcome,
    OwnershipTransition, ParametrizerPartitionEpoch, PartitionEpochNumber, ScheduledDomain,
};
use nervix_primitives::time::{sleep, timeout};

use super::*;
use crate::{
    registry::StateLeftBehind,
    runtime::{
        parametrizer_partition::{
            TestBranchPartition,
            transition_tests::{changed_epoch, first_epoch, inherited},
        },
        test_fixtures::{
            SilentOwner, inherited_tenant_key,
            node_worker_stack::on_a_node_worker_stack,
            running_domain::{node_running, relay_services, swap_running_domain, tenant_window},
            scheduled_domains::scheduled_repartitioning,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for what has to happen. Only a hang takes this long.
const PATIENCE: Duration = Duration::from_secs(120);

/// The unit another node takes over. The external partition 1 is its own before and after the topic
/// grows from four partitions to eight.
const TAKEN: Unit = Unit::partition(1);

/// The lifetime of the branch of `alpha` from before the topic grew.
const FORMER_LIFETIME: u64 = 4;

/// How many looks in a row a full relay stays full before nothing in front of it moves any more.
const UNCHANGED_LOOKS: usize = 50;

fn growth() -> ParametrizerPartitionEpoch {
    changed_epoch(inherited(4), inherited(8))
}

fn materialized_relay() -> NodeRef {
    NodeRef::new(ModelKind::Relay, named::<ModelName>("incoming"))
}

/// The materialized relay `incoming` and `others`, once for each tenant, while the count of the
/// partitions is what `epoch` says. Every unit runs on node-1, and each partition belongs to node-2.
fn schedule(
    domain: &DomainName,
    epoch: &ParametrizerPartitionEpoch,
    others: impl IntoIterator<Item = Model>,
) -> ScheduledDomain {
    let kept = MaterializedRelayState::LastByTimestamp;
    let mut followers = vec![test_tenant_relay("incoming", Some(kept))];
    followers.extend(others);
    scheduled_repartitioning(domain, epoch, "node-2", followers)
}

/// Has `owner` run `unit` in `scheduled`, which the cluster took from `lost` where it names a node.
fn give(scheduled: &mut ScheduledDomain, unit: &NodeUnitRef, owner: &str, lost: Option<&str>) {
    let owner = named::<ClusterNodeName>(owner);
    let placed = scheduled
        .placement
        .unit_mut(unit)
        .assured("the fixture schedules every unit the tests give away");
    placed.primary_node = Some(owner.clone());
    placed.assigned_nodes = vec![owner.clone()];
    placed.ownership_transition = lost.map(|lost| OwnershipTransition {
        id: "taken-from-a-live-node".into(),
        source: named(lost),
        destination: owner,
        state_recovery: OwnershipStateRecoveryOutcome::Unverified,
        resets: Vec::new(),
    });
}

/// Whether a row that waits in `unit` here is given up, because a swap that runs now ends the unit.
fn gives_rows_up(runtime: &Runtime, domain: &DomainName, unit: &NodeUnitRef) -> bool {
    let unit = DomainNodeUnitRef::new(unit.node.in_domain(domain), unit.unit);
    let named = runtime.inner.units_taken_away.until_named(&unit);
    named.now_or_never().is_some()
}

/// Node-1 with the materialized relay `incoming`, in the middle of the change that the topic's
/// growth began. Its unit [`TAKEN`] has the row of `alpha` from before.
struct GrownRelay {
    runtime: Runtime,
    domain: DomainName,
    scheduled: ScheduledDomain,
    /// The owner of every partition, which tells nothing about them.
    _owner: SilentOwner,
}

impl GrownRelay {
    /// Starts the relay before the topic grows, sends it the row of `alpha`, and applies the change.
    /// For an older record, the partition of [`TAKEN`] has begun the key anew by now. This node has
    /// yet to read which partition took the branch from before over, so an older row waits.
    async fn start() -> Self {
        let node = named::<ClusterNodeName>("node-1");
        let domain = domain("default");
        let runtime = Runtime::default();
        let owner = SilentOwner::beside(&runtime).await;
        owner.take_activity();
        let scheduled = schedule(&domain, &first_epoch(inherited(4)), []);
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        runtime
            .rebuild_domain_from_schedule(&node, &domain, Some(scheduled.clone()), true)
            .await
            .assured("the fixture builds a running domain");
        let mut relay = Self {
            runtime,
            domain,
            scheduled,
            _owner: owner,
        };
        relay.name_tenant(PartitionEpochNumber::FIRST, FORMER_LIFETIME);
        let source = relay.send(PartitionEpochNumber::FIRST).await;
        assert_eq!(answer_to(source).await, AckOutcome::Ack);
        relay.until_the_row_is_kept().await;

        let growth = growth();
        let grown = schedule(&relay.domain, &growth, []);
        relay
            .swap(&grown)
            .await
            .expect("nothing keeps the partitions from growing");
        relay.scheduled = grown;
        relay.name_tenant(growth.number, EpochLifetimes::of(growth.number).first());
        relay
    }

    /// `alpha` as a record of the external partition 1 names it in `epoch`.
    fn tenant(epoch: PartitionEpochNumber) -> BranchKey {
        inherited_tenant_key("alpha", 1, epoch)
    }

    /// Has the table of [`TAKEN`]'s partition name `alpha` in `lifetime`, as this node sees it.
    fn name_tenant(&self, epoch: PartitionEpochNumber, lifetime: u64) {
        let parametrizer = DomainNodeRef::node_in(
            self.domain.clone(),
            ModelKind::Parametrizer,
            named::<ModelName>("by_tenant"),
        );
        let service = self
            .runtime
            .inner
            .parametrizer_partitions
            .get(&DomainNodeUnitRef::new(parametrizer, TAKEN))
            .assured("the fixture's schedule installs every partition of its parametrizer")
            .value()
            .clone();
        TestBranchPartition { service }.replace(1, [(Self::tenant(epoch), lifetime)]);
    }

    /// Hands a row of `alpha` to the relay's owner here. Answers with what the row's source waits
    /// for.
    async fn send(&self, epoch: PartitionEpochNumber) -> AckCompletion {
        let schema = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .relay_schemas
            .get(&named::<RelayName>("incoming"))
            .assured("the fixture declares the relay")
            .clone();
        let (sender, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema,
            Some(Self::tenant(epoch)),
            test_runtime_row([("seq".to_string(), RuntimeValue::I64(1))]),
            sender.clone(),
        )
        .assured("the row matches the schema of the relay");
        let services = relay_services(&self.runtime, &self.domain, "incoming");
        let taken = self
            .runtime
            .ingest_stream_boundary_message(&self.domain, &named("incoming"), &services, &batch)
            .await;
        assert!(
            taken.is_ok(),
            "the owner of a running relay takes every row"
        );
        sender.ack_success();
        completion
    }

    fn keeps_the_row(&self) -> bool {
        let tenant = Some(Self::tenant(PartitionEpochNumber::FIRST));
        let routing = self
            .runtime
            .domain_routing(&self.domain)
            .assured("a running domain publishes its routing")
            .load_full();
        let published = routing
            .materialized_stream_reads
            .get(&named::<RelayName>("incoming"))
            .assured("the fixture's relay is materialized");
        published
            .unit_states(TAKEN)
            .iter()
            .any(|state| state.holds_row(&tenant))
    }

    async fn until_the_row_is_kept(&self) {
        let kept = timeout(PATIENCE, async {
            while !self.keeps_the_row() {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(kept.is_ok(), "the relay keeps the last row of each tenant");
    }

    /// Sends older rows of `alpha`, which wait in [`TAKEN`], until the relay has no place left for
    /// another one. Answers with what their sources wait for, the oldest one first.
    async fn fill_with_older_rows(&self) -> Vec<AckCompletion> {
        let epoch = growth().number;
        let branch = Some(Self::tenant(epoch));
        let bound = relay_services(&self.runtime, &self.domain, "incoming")
            .bind_part(&branch, None)
            .assured("the relay has a part for the branch");
        let mut sources = Vec::new();
        let mut unchanged_looks = 0;
        let filled = timeout(PATIENCE, async {
            while unchanged_looks < UNCHANGED_LOOKS {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
                let usage = bound.part().usage();
                if usage.taken < usage.places {
                    sources.push(self.send(epoch).await);
                    unchanged_looks = 0;
                } else {
                    unchanged_looks += 1;
                }
            }
        })
        .await;
        assert!(filled.is_ok(), "rows that wait use the relay's places up");
        sources
    }

    /// Applies the change from the schedule the relay runs by to `desired`.
    async fn swap(&self, desired: &ScheduledDomain) -> error_stack::Result<(), RuntimeError> {
        let swapped = swap_running_domain(&self.runtime, &self.domain, &self.scheduled, desired);
        timeout(PATIENCE, swapped)
            .await
            .expect("a swap never waits for what it holds back itself")
    }
}

async fn answer_to(source: AckCompletion) -> AckOutcome {
    timeout(PATIENCE, source.wait())
        .await
        .expect("nothing holds a share of the row any more")
}

/// Node-1 could not be reached for a while, and the cluster gave a unit of its relay to node-2.
/// Node-1 still runs the unit, in which older rows wait until another partition's unit has the row
/// from before. Whoever takes that row over tells node-2 so, and never node-1.
///
/// The waiting rows have taken every place of the unit, so the relay's owner here could not hand on
/// what it still has, and each try of the swap would fail for that reason.
#[test]
fn a_swap_ends_a_unit_that_was_taken_away_while_older_rows_fill_it() {
    on_a_node_worker_stack(async {
        let relay = GrownRelay::start().await;
        let sources = relay.fill_with_older_rows().await;
        let unit = NodeUnitRef::new(materialized_relay(), TAKEN);
        let mut desired = relay.scheduled.clone();
        give(&mut desired, &unit, "node-2", Some("node-1"));

        let began = Instant::now();
        relay.swap(&desired).await.expect("nothing fails the swap");
        assert!(
            began.elapsed() < relay.runtime.entity_gate_deadline(),
            "the relay's owner has handed on what it had before the swap gives up waiting for that"
        );
        assert!(!gives_rows_up(&relay.runtime, &relay.domain, &unit));

        let mut answers = Vec::with_capacity(sources.len());
        for source in sources {
            answers.push(answer_to(source).await);
        }
        assert_eq!(
            answers.first(),
            Some(&AckOutcome::Ack),
            "the relay confirms a row as it hands it on, and nobody waits for what it keeps of it"
        );
        assert!(
            matches!(answers.last(), Some(AckOutcome::NoAck(_))),
            "the relay still had the row as the swap began, so its source sends it to node-2"
        );
    });
}

/// The cluster took units from two nodes that could not be reached, from this one and from node-3.
/// Only in those of this one can a row wait here.
#[test]
fn a_swap_names_the_units_that_were_taken_from_this_node() {
    on_a_node_worker_stack(async {
        let domain = domain("default");
        let ran_elsewhere = Unit::partition(2);
        let window = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("counts"));
        let keepers = [materialized_relay(), window];
        let others = [test_tenant_relay("totals", None), tenant_window()];
        let mut installed = schedule(&domain, &growth(), others);
        for keeper in &keepers {
            let unit = NodeUnitRef::new(keeper.clone(), ran_elsewhere);
            give(&mut installed, &unit, "node-3", None);
        }
        let mut desired = installed.clone();
        let mut from_here = Vec::new();
        let mut reassigned = Vec::new();
        for keeper in keepers {
            let unit = NodeUnitRef::new(keeper.clone(), TAKEN);
            give(&mut desired, &unit, "node-2", Some("node-1"));
            from_here.push(unit.clone());
            reassigned.push(unit);
            let unit = NodeUnitRef::new(keeper, ran_elsewhere);
            give(&mut desired, &unit, "node-2", Some("node-3"));
            reassigned.push(unit);
        }

        let runtime = node_running("node-1", &domain, installed.clone()).await;
        let named_now = || {
            let mut units = reassigned.clone();
            units.retain(|unit| gives_rows_up(&runtime, &domain, unit));
            units
        };
        let revision = ExecutionRevision::from_scheduled(&desired)
            .assured("the fixture schedules a complete revision");
        let state = StateLeftBehind::between(&installed, &desired, &reassigned);
        let told = runtime.tell_of_state_left_behind(&domain, &revision, &state);
        assert_eq!(named_now(), from_here);
        drop(told);
        assert!(named_now().is_empty());
    });
}
