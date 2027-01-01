//! Which branches a unit answers a page with, and where a page begins and ends among them.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** That a stored copy is walked as the branch table is, which copies of its keys a unit
//!   lists while the partitions of a parametrizer move, and that a page waits until its node has
//!   installed the unit and shows the branch tables it walks, which the page asks their owners for
//!   and which lack no branch that a unit of the node restored.
//! - **Depends on.** The branches of a page, a test node with the units it has installed and the
//!   branch tables it follows, and two test nodes of which one follows the other's partition.
//! - **Must not know.** What state a branch has, or how the pages of several units are merged.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU16, pin::pin};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Executor, MemoryClass};
use nervix_models::{
    ExternalPartition, InheritedPartitionOrigin, ModelKind, ParametrizerPartitionEpoch, RelayName,
    ResolvedParametrizerPartitions, StateTableRef,
};
use nervix_primitives::time::timeout;

use super::{
    super::fixtures::{PATIENCE, TableNode, layout, moved_here, tenant, tenant_of},
    *,
};
use crate::runtime::{
    install_unpaced_test_domain, named,
    parametrizer_partition::{
        TestBranchPartition,
        follower_tests::{OwnerAndFollower, followed_relay},
        tenant_order,
    },
    partition_claims::{KeyPartitionTarget, UnitPartitionTransition},
    partition_holdings::{MisplacedKey, MisplacedKeys, UnitHoldingsPublication},
    test_fixtures::holder_start,
};

/// What a page comes to, by the `tenant` of each branch.
#[derive(Debug, PartialEq, Eq)]
enum Came {
    Listed(String),
    Elsewhere(String),
}

fn listed(name: &str) -> Came {
    Came::Listed(name.to_owned())
}

fn elsewhere(name: &str) -> Came {
    Came::Elsewhere(name.to_owned())
}

/// Every branch `branches` comes to, in its order.
fn walk(mut branches: UnitBranches) -> Vec<Came> {
    let mut came = Vec::new();
    while let Some(next) = branches.next() {
        came.push(match next {
            NextBranch::Listed(key) => Came::Listed(tenant_of(key.key())),
            NextBranch::Elsewhere(key) => Came::Elsewhere(tenant_of(key.key())),
        });
    }
    came
}

fn table() -> StateTableRef {
    StateTableRef::Relay(named::<RelayName>("events"))
}

fn position(name: &str) -> BranchKeyPosition {
    tenant_order()
        .position(&tenant(name))
        .assured("a tenant is the whole key of a test partition")
}

/// The branches of a stored copy in the order of their keys, and the memory they are kept within.
struct OrderedCopy {
    branches: StoredBranches,
    memory: Reservation,
}

/// Orders a stored copy whose rows belong to `keys`.
fn ordered(keys: &[Option<&BranchKey>]) -> ReadResult<OrderedCopy> {
    let mut memory = Executor::default()
        .try_reserve(
            MemoryClass::Commands,
            StoredBranches::slot_bytes(keys.len())?,
        )
        .assured("an idle node has room for a few slots");
    let branches = StoredBranches::of(
        &tenant_order(),
        keys.iter().copied(),
        &mut memory,
        &Cancellation::cooperative(),
    )?;
    Ok(OrderedCopy { branches, memory })
}

/// A stopped domain has no branch table, so a read walks the keys of the stored copy instead. It
/// begins and ends at the same branches a walk of the table does, for every place a page can begin
/// and end at, those of branches that are gone included.
#[nervix_primitives::test]
async fn a_stored_copy_is_walked_as_the_branch_table_is() {
    let names = ["a", "ab", "b", "ba", "c"];
    let node = TableNode::of_tenants(Runtime::default(), ModelKind::Relay, "events", names);
    let table = table();
    let keys = ["c", "a", "ba", "ab", "b"].map(tenant);
    let stored = ordered(&keys.each_ref().map(Some)).assured("each key has the order's schema");
    let stored = Arc::new(stored.branches);

    let text = |value: &str| RuntimeValue::String(value.to_owned());
    let seeks = [
        (Vec::new(), Bound::Unbounded, Bound::Unbounded),
        (vec![text("b")], Bound::Unbounded, Bound::Unbounded),
        (
            Vec::new(),
            Bound::Excluded(text("a")),
            Bound::Included(text("ba")),
        ),
    ];
    let row = StateTableRowPosition::Sequence(7);
    let places = ["a", "aa", "ab", "b", "ba", "c", "d"];
    let mut begins = vec![None];
    for place in places {
        for rows in [
            StateTableBranchRows::All,
            StateTableBranchRows::Through(row.clone()),
        ] {
            begins.push(Some(StateTableBranchPosition {
                branch: Some(position(place)),
                rows,
            }));
        }
    }
    let mut ends = vec![None];
    ends.extend(places.map(|place| Some(position(place))));

    for (fixed, lower, upper) in seeks {
        for after in &begins {
            for until in &ends {
                let mut read = node.read(&table, &layout(&[]));
                read.seek = StateTableSeek {
                    fixed: fixed.clone(),
                    lower: lower.clone(),
                    upper: upper.clone(),
                };
                read.after = after.clone();
                read.until = until.clone();
                let branches = node
                    .runtime
                    .table_branches(read.read_unit(), read.placed)
                    .assured("the node is installed as the read names it");
                let from_table = branches
                    .published(&node.runtime, &read, &node.node)
                    .assured("the node follows its one partition");
                let from_copy = branches
                    .stored(&read, &stored)
                    .assured("the copy holds the unit's own keys");
                let continued = |page: &PageBranches| {
                    let row = page.after.as_ref()?;
                    Some((row.branch.clone(), row.row.clone()))
                };
                assert_eq!(continued(&from_copy), continued(&from_table));
                assert_eq!(
                    walk(from_copy.branches),
                    walk(from_table.branches),
                    "a page of {fixed:?}, {lower:?} to {upper:?}, after {after:?}, until {until:?}"
                );
            }
        }
    }
}

/// Every stored row belongs to a branch whose key the order takes. A copy with another key is not
/// a copy of this state.
#[test]
fn a_stored_key_of_another_schema_is_refused() {
    let other = BranchKey::from_fields([(named("region"), RuntimeValue::String("eu".to_owned()))])
        .assured("one field forms a branch key");
    for key in [None, Some(&other)] {
        let refused = ordered(&[Some(&tenant("acme")), key]).err();
        let refused = refused.assured("the second row names no branch of this state");
        assert!(matches!(
            refused.current_context(),
            ProcessorStatePageError::Branch
        ));
    }
}

/// A slot only points to the bytes its key sorts by, which are as many as the key is long. A stopped
/// domain can have stored millions of keys, so those bytes are charged beside the slots.
#[test]
fn a_stored_copy_is_charged_for_the_bytes_its_keys_sort_by() {
    let slots = StoredBranches::slot_bytes(2).assured("two slots are addressable");
    for length in [1_u32, 48, 1_000] {
        let keys = ["a", "b"].map(|letter| tenant(&letter.repeat(length.arch_into())));
        let copy = ordered(&keys.each_ref().map(Some)).assured("each key has the order's schema");
        let beside_slots = copy
            .memory
            .bytes()
            .checked_sub(slots)
            .assured("the slots stay charged");
        // Each key adds the end of its text, a count of its owners and what rounds both up.
        let texts = u64::from(length) * 2;
        assert!(
            (texts + 1..=texts + 48).contains(&beside_slots),
            "two keys of {length} bytes keep about as many beside their slots: {beside_slots}"
        );
    }
}

/// The first `count` tenants that `partitions` places in `unit`.
fn tenants_of(partitions: ResolvedParametrizerPartitions, unit: Unit, count: usize) -> Vec<String> {
    let partitioning = RelayPartitioning::of_partitions(partitions);
    (0_usize..)
        .map(|index| format!("tenant-{index:03}"))
        .filter(|name| {
            partitioning
                .unit_of(&Some(tenant(name)))
                .is_ok_and(|placed| placed == unit)
        })
        .take(count)
        .collect()
}

fn direct(partitions: u16) -> ResolvedParametrizerPartitions {
    ResolvedParametrizerPartitions::Direct(
        std::num::NonZeroU16::new(partitions).assured("a test names at least one partition"),
    )
}

/// While a parametrizer goes from two partitions to four, a key of partition 3 can still have its
/// state and its entry in partition 1. A read of the keys of partition 3 therefore walks both
/// tables, whichever of the two units answers it. A key both tables list comes once, and a key
/// that stays in partition 1 is passed. No key of partition 3 can lie in partitions 0 and 2, whose
/// tables this node does not even follow.
#[nervix_primitives::test]
async fn a_moving_key_is_found_wherever_its_entry_stands() {
    let first = Unit::partition(1);
    let third = Unit::partition(3);
    let moving = tenants_of(direct(4), third, 3);
    let staying = tenants_of(direct(4), first, 1);
    let epoch = ParametrizerPartitionEpoch::changed(None, direct(2), direct(4));
    let entries = |names: [&String; 2]| names.map(|name| tenant(name)).to_vec();
    let mut before = entries([&moving[0], &moving[1]]);
    before.push(tenant(&staying[0]));
    let tables = [(first, before), (third, entries([&moving[1], &moving[2]]))];
    let node = TableNode::of_partitions(
        Runtime::default(),
        ModelKind::Relay,
        "events",
        epoch,
        tables,
    );
    let table = table();
    for unit in [first, third] {
        let mut read = node.read(&table, &layout(&[]));
        read.unit = unit;
        read.copies = StateTableCopies::PlacedIn(third);
        let mut expected = moving.iter().map(|name| listed(name)).collect::<Vec<_>>();
        expected.push(elsewhere(&staying[0]));
        expected.sort_by_key(|came| match came {
            Came::Listed(name) | Came::Elsewhere(name) => name.clone(),
        });
        assert_eq!(walk(node.branches(&read).branches), expected);
    }

    // The keys of partition 2 come from partition 0, so a read of them needs both of those tables.
    let mut read = node.read(&table, &layout(&[]));
    read.unit = Unit::partition(2);
    read.copies = StateTableCopies::PlacedIn(Unit::partition(2));
    let refused = node
        .runtime
        .table_branches(read.read_unit(), read.placed)
        .and_then(|branches| branches.published(&node.runtime, &read, &node.node))
        .err()
        .assured("this node follows neither partition the read needs");
    assert!(matches!(
        refused.current_context(),
        ProcessorStatePageError::Unrestored
    ));
}

/// A node that was out of reach can hear that a key left partition 1 before it hears that partition
/// 3 took the key over. No table there names the key then, although the node can still have its
/// state. A read of the keys of partition 3 comes to the key all the same, once and in its place, by
/// what the table of partition 1 notes of the keys that left it.
#[nervix_primitives::test]
async fn a_key_that_no_table_names_since_it_moved_is_found() {
    let first = Unit::partition(1);
    let third = Unit::partition(3);
    let moving = tenants_of(direct(4), third, 3);
    let epoch = ParametrizerPartitionEpoch::changed(None, direct(2), direct(4));
    let transition = UnitPartitionTransition {
        parametrizer: named("test_branch"),
        epoch: epoch.number,
        current: RelayPartitioning::of_partitions(direct(4)),
        previous: RelayPartitioning::of_partitions(direct(2)),
        holding: BTreeSet::new(),
        unit: third,
    };
    let node = TableNode::of_partitions(
        Runtime::default(),
        ModelKind::Relay,
        "events",
        epoch,
        [(first, Vec::new()), (third, Vec::new())],
    );
    let follow = |unit, names: &[&String]| {
        let partition = node.install_partition(unit, transition.epoch);
        partition.replace(1, names.iter().map(|name| (tenant(name), 1)));
        partition.enter_transition(&node.runtime, &transition);
        partition
    };
    let former = follow(first, &[&moving[0], &moving[1]]);
    let _next = follow(third, &[&moving[2]]);
    former.give_away(2, &tenant(&moving[1]), 1);

    let table = table();
    for unit in [first, third] {
        let mut read = node.read(&table, &layout(&[]));
        read.unit = unit;
        read.copies = StateTableCopies::PlacedIn(third);
        let expected = moving.iter().map(|name| listed(name)).collect::<Vec<_>>();
        assert_eq!(walk(node.branches(&read).branches), expected);
    }
}

/// Every parametrizer counts its epochs from one, also one that takes the place of another. A page
/// planned while another count divided the state is therefore no page of what this node keeps,
/// although the epoch and the unit have the same numbers.
#[nervix_primitives::test]
async fn a_page_of_a_state_divided_in_another_way_is_not_answered() {
    let table = table();
    let unapplied = |node: &TableNode, partitioning| {
        let mut read = node.read(&table, &layout(&[]));
        read.partitioning = partitioning;
        match node.runtime.table_branches(read.read_unit(), read.placed) {
            Ok(_) => false,
            Err(refused) => matches!(
                refused.current_context(),
                ProcessorStatePageError::Unapplied
            ),
        }
    };
    let divided = |count| StatePartitioning::Partitions {
        epoch: PartitionEpochNumber::FIRST,
        count: direct(count),
    };
    let kind = ModelKind::Relay;
    let parametrized = TableNode::of_tenants(Runtime::default(), kind, "events", ["acme"]);
    assert!(!unapplied(&parametrized, divided(1)));
    assert!(unapplied(&parametrized, divided(2)));
    assert!(unapplied(&parametrized, StatePartitioning::Undivided));
    let whole = TableNode::unparametrized(Runtime::default(), kind, "events");
    assert!(!unapplied(&whole, StatePartitioning::Undivided));
    assert!(unapplied(&whole, divided(1)));
}

/// A page of the keys of partition 3 while a parametrizer goes from two partitions to four. A move
/// has just brought the page's unit to the node, which has yet to install it as the move places it.
/// It has installed neither partition 3 nor partition 1, where those keys may still lie.
pub(super) struct AwaitedPage {
    pub(super) node: TableNode,
    epoch: PartitionEpochNumber,
    /// How the committed state places the page's unit.
    placed: ScheduledUnit,
    /// Two tenants of partition 3, in the order of their keys.
    pub(super) moving: Vec<String>,
}

impl AwaitedPage {
    pub(super) const FORMER: Unit = Unit::partition(1);
    pub(super) const CURRENT: Unit = Unit::partition(3);

    /// The runtime revision of the committed state that places the page's unit on the node.
    pub(super) const REVISION: u64 = 2;

    pub(super) fn planned() -> Self {
        Self::planned_on(Runtime::default())
    }

    pub(super) fn planned_on(runtime: Runtime) -> Self {
        let epoch = ParametrizerPartitionEpoch::changed(None, direct(2), direct(4));
        let number = epoch.number;
        let kind = ModelKind::Relay;
        let node = TableNode::of_partitions(runtime, kind, "events", epoch, std::iter::empty());
        Self {
            node,
            epoch: number,
            placed: moved_here("the move the page was planned after"),
            moving: tenants_of(direct(4), Self::CURRENT, 2),
        }
    }

    /// The same page once the node has taken its unit over.
    fn taken_over() -> Self {
        let page = Self::planned();
        page.take_over();
        page
    }

    /// Installs the domain's next revision, in which the node runs the page's unit.
    pub(super) fn take_over(&self) {
        self.node.install_unit(Self::CURRENT, &self.placed);
    }

    /// Installs partition `unit`, whose table is still to come.
    pub(super) fn install(&self, unit: Unit) -> TestBranchPartition {
        self.node.install_partition(unit, self.epoch)
    }

    fn read<'a>(&'a self, table: &'a StateTableRef) -> StateTableRead<'a> {
        let mut read = self.node.read(table, &layout(&[]));
        read.unit = Self::CURRENT;
        read.placed = &self.placed;
        read.copies = StateTableCopies::PlacedIn(Self::CURRENT);
        read
    }

    /// Waits as the page does before it takes any memory.
    pub(super) async fn follow(&self) {
        let table = table();
        let read = self.read(&table);
        self.node
            .runtime
            .follow_read_unit(read.read_unit(), read.placed, Self::REVISION)
            .await;
    }

    /// Why the page finds no tables to walk.
    fn refused(&self) -> Report<ProcessorStatePageError> {
        let table = table();
        let read = self.read(&table);
        let runtime = &self.node.runtime;
        runtime
            .table_branches(read.read_unit(), read.placed)
            .and_then(|branches| branches.published(runtime, &read, &self.node.node))
            .err()
            .assured("a table the page walks is missing")
    }

    /// Checks that the page comes to the branches of `tenants` in the tables its node shows, and to
    /// no other.
    pub(super) fn assert_comes_to(&self, tenants: &[String]) {
        let table = table();
        let came = walk(self.node.branches(&self.read(&table)).branches);
        let expected = tenants.iter().map(|name| listed(name));
        assert_eq!(came, expected.collect::<Vec<_>>());
    }
}

/// A unit that has just moved to a node may stand there as the node had it before, or as nothing at
/// all, until the node has installed the committed state. A page is refused then, and one that waits
/// goes on when the node has taken the unit over.
#[nervix_primitives::test]
async fn a_page_waits_until_its_node_has_taken_its_unit_over() {
    let page = AwaitedPage::planned();
    page.install(AwaitedPage::FORMER)
        .replace(1, [(tenant(&page.moving[0]), 1)]);
    page.install(AwaitedPage::CURRENT)
        .replace(1, [(tenant(&page.moving[1]), 1)]);
    let table = table();
    let read = page.read(&table);
    let refused = page
        .node
        .runtime
        .table_branches(read.read_unit(), read.placed)
        .err()
        .assured("the node has the unit from before the move");
    assert!(matches!(
        refused.current_context(),
        ProcessorStatePageError::Unapplied
    ));

    let mut followed = pin!(page.follow());
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    page.node
        .install_unit(AwaitedPage::CURRENT, &moved_here("an earlier move"));
    assert!(
        futures_util::poll!(followed.as_mut()).is_pending(),
        "the unit is there as an earlier move brought it"
    );
    page.take_over();
    timeout(PATIENCE, followed)
        .await
        .assured("the node runs the unit as the committed state has it");
    page.assert_comes_to(&page.moving);
}

/// A rebuild of the domain takes everything it runs away before it installs the next graph.
#[nervix_primitives::test]
async fn a_page_waits_while_its_domain_is_rebuilt() {
    let page = AwaitedPage::taken_over();
    page.install(AwaitedPage::FORMER)
        .replace(1, [(tenant(&page.moving[0]), 1)]);
    page.install(AwaitedPage::CURRENT).replace(1, []);
    let executions = &page.node.runtime.inner.executions;
    let (domain, rebuilt) = executions
        .remove(&page.node.domain)
        .assured("the fixture installed the domain");
    let mut followed = pin!(page.follow());
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    executions.insert(domain, rebuilt);
    page.node
        .runtime
        .announce_installed_revision(&page.node.domain);
    timeout(PATIENCE, followed)
        .await
        .assured("the node runs the domain again");
    page.assert_comes_to(&page.moving[..1]);
}

/// A node that has just started has none of its domains yet. It gets them with the first committed
/// state it applies, and a page that comes before that waits for it.
#[nervix_primitives::test]
async fn a_page_waits_until_its_node_has_started() {
    let kind = ModelKind::Relay;
    let running = TableNode::unparametrized(Runtime::default(), kind, "events");
    let table = table();
    let read = running.read(&table, &layout(&[]));
    let started = Runtime::default();
    let followed = started.follow_read_unit(read.read_unit(), read.placed, AwaitedPage::REVISION);
    let mut followed = pin!(followed);
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    install_unpaced_test_domain(&started, &running.domain);
    assert!(
        futures_util::poll!(followed.as_mut()).is_pending(),
        "the node has the domain and none of what it runs"
    );
    let _node = TableNode::unparametrized(started.clone(), kind, "events");
    started.announce_installed_revision(&running.domain);
    timeout(PATIENCE, followed)
        .await
        .assured("the node runs the unit");
}

/// Nothing says when an application that failed will succeed, so a page does not wait for it. One
/// that already waits is told of the failure, whichever domain failed. An earlier revision that
/// failed says nothing about the one that brings the page's unit.
#[nervix_primitives::test]
async fn a_page_waits_for_no_application_that_failed() {
    let page = AwaitedPage::planned();
    let runtime = &page.node.runtime;
    let mut followed = pin!(page.follow());
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    runtime.record_failed_runtime_application(1);
    assert!(
        futures_util::poll!(followed.as_mut()).is_pending(),
        "the page's revision has yet to be applied"
    );
    runtime.record_failed_runtime_application(AwaitedPage::REVISION);
    timeout(PATIENCE, followed)
        .await
        .assured("the failure ends the wait");
    assert!(matches!(
        page.refused().current_context(),
        ProcessorStatePageError::Unapplied
    ));
    timeout(PATIENCE, page.follow())
        .await
        .assured("a page that comes later finds the failure");
}

/// A node that runs no graph passes a revision over, because it has nothing to change for it. No
/// unit comes to it then, and a page says so at once.
#[nervix_primitives::test]
async fn a_page_waits_for_no_unit_of_a_node_that_runs_no_graph() {
    let page = AwaitedPage::planned();
    let table = table();
    let read = page.read(&table);
    let without_graphs = Runtime::default();
    let revision = AwaitedPage::REVISION;
    let mut followed =
        pin!(without_graphs.follow_read_unit(read.read_unit(), read.placed, revision));
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    without_graphs.pass_over_runtime_revision(revision);
    timeout(PATIENCE, followed)
        .await
        .assured("the node has passed the page's revision over");
}

/// A node shows no branch of a partition it has just installed until the partition's owner has sent
/// its table. A page waits for every table it walks, and then comes to the branches of them all.
#[nervix_primitives::test]
async fn a_page_waits_until_its_node_shows_the_tables_it_walks() {
    let page = AwaitedPage::taken_over();
    let former = page.install(AwaitedPage::FORMER);
    let current = page.install(AwaitedPage::CURRENT);
    let mut followed = pin!(page.follow());
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    current.replace(1, [(tenant(&page.moving[1]), 1)]);
    assert!(
        futures_util::poll!(followed.as_mut()).is_pending(),
        "a key of the page may still lie in the former partition"
    );
    former.replace(1, [(tenant(&page.moving[0]), 1)]);
    timeout(PATIENCE, followed)
        .await
        .assured("the node shows both tables");
    page.assert_comes_to(&page.moving);
}

/// A node that was out of reach goes on with the table it had, and does not know what it missed. A
/// unit that restores branches there can run one that the table lacks. A page that went by the table
/// would leave the branch's rows out, so it waits until the table is the owner's again, also when
/// the unit asked only after the page's own wait.
#[nervix_primitives::test]
async fn a_page_leaves_out_no_restored_branch_that_its_nodes_table_lacks() {
    let page = AwaitedPage::taken_over();
    page.install(AwaitedPage::FORMER).replace(1, []);
    let current = page.install(AwaitedPage::CURRENT);
    current.replace(1, [(tenant(&page.moving[0]), 1)]);
    timeout(PATIENCE, page.follow())
        .await
        .assured("the node shows both tables, and no unit restored a branch");
    page.assert_comes_to(&page.moving[..1]);

    page.node.restore_branches_of(AwaitedPage::CURRENT);
    assert!(matches!(
        page.refused().current_context(),
        ProcessorStatePageError::Unlisted
    ));
    let mut followed = pin!(page.follow());
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    let present = page.moving.iter().map(|name| (tenant(name), 1));
    current.receive_complete_table(2, present).await;
    timeout(PATIENCE, followed)
        .await
        .assured("the table is the owner's again");
    page.assert_comes_to(&page.moving);
}

/// Waits on the follower of `nodes` as a page of a relay's unit there does.
async fn follow_beside_the_owner(nodes: &OwnerAndFollower) {
    let relay = followed_relay();
    let placed = relay
        .placement
        .unit(Unit::SINGLE)
        .assured("the relay has one unit");
    let parametrization = relay.node.resolved_parametrization.as_ref();
    let table = StateTableRef::Relay(named("tenant_events"));
    let read = ReadUnit {
        domain: &named("default"),
        table: &table,
        unit: Unit::SINGLE,
        schema: relay.node.schema_fingerprint,
        partitioning: StatePartitioning::of(parametrization, &BTreeMap::new()),
        copies: StateTableCopies::Held,
    };
    let runtime = &nodes.follower.runtime;
    let followed = runtime.follow_read_unit(read, placed, AwaitedPage::REVISION);
    timeout(PATIENCE, followed)
        .await
        .assured("the owner answers the page that asks it about its table");
}

/// The owner of a partition tells a node that begins to follow it nothing before its next decision
/// or its next look at its followers. A unit that moved there has all of its state long before
/// that. So a page of the unit asks the owner for the table.
#[nervix_primitives::test]
async fn a_page_asks_the_owner_of_a_quiet_partition_for_its_table() {
    let nodes = OwnerAndFollower::start().await;
    nodes.place("acme", 1).await;
    nodes.follower_begins_anew();
    follow_beside_the_owner(&nodes).await;
    nodes.assert_follower_knows_what_was_decided().await;
}

/// The unit that needs the owner's word about its node's table can end before it asked for it.
/// Nobody else would ask, so a page that waits for the word does. The owner has nothing to send when
/// the table is its own, and its word alone lets the page go on.
#[nervix_primitives::test]
async fn a_page_asks_the_owner_whether_its_nodes_table_is_still_the_owners() {
    let nodes = OwnerAndFollower::start().await;
    nodes.place("acme", 1).await;
    let runtime = &nodes.follower.runtime;
    let parametrizer = named("by_tenant");
    let domain = named("default");
    let tables = runtime.followed_partition_tables(&domain, &parametrizer, Unit::SINGLE, None);
    assert!(!tables.own.are_current());
    follow_beside_the_owner(&nodes).await;
    assert!(tables.own.are_current(), "the page got the owner's word");
}

/// A move to another node puts another partition in the place of the one whose table a page waits
/// for, before the node installs the rest of the move's schedule. The page then waits for the table
/// of the partition that is there.
#[nervix_primitives::test]
async fn a_page_waits_for_the_table_of_the_partition_that_is_there_now() {
    let page = AwaitedPage::taken_over();
    page.install(AwaitedPage::FORMER).replace(1, []);
    // Whoever still holds the replaced partition keeps its announcements open, and none comes.
    let _replaced = page.install(AwaitedPage::CURRENT);
    let mut followed = pin!(page.follow());
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    let current = page.install(AwaitedPage::CURRENT);
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    current.replace(1, [(tenant(&page.moving[0]), 1)]);
    timeout(PATIENCE, followed)
        .await
        .assured("the node shows the table of the partition it has now");
    page.assert_comes_to(&page.moving[..1]);
}

/// A page waits for the tables first and for its memory afterwards. A move can put another partition
/// in place between the two. The page then says that a table is missing, so it goes back to its wait
/// and is not refused, and it comes to the branches of the table that arrives.
#[nervix_primitives::test]
async fn a_page_whose_table_is_gone_after_its_wait_waits_for_the_next_one() {
    let page = AwaitedPage::taken_over();
    page.install(AwaitedPage::FORMER).replace(1, []);
    page.install(AwaitedPage::CURRENT).replace(1, []);
    timeout(PATIENCE, page.follow())
        .await
        .assured("the node shows both tables");

    let current = page.install(AwaitedPage::CURRENT);
    assert!(matches!(
        page.refused().current_context(),
        ProcessorStatePageError::Unlisted
    ));
    let mut followed = pin!(page.follow());
    assert!(futures_util::poll!(followed.as_mut()).is_pending());
    current.replace(1, [(tenant(&page.moving[0]), 1)]);
    timeout(PATIENCE, followed)
        .await
        .assured("the node shows the table of the partition it has now");
    page.assert_comes_to(&page.moving[..1]);
}

/// Waiting brings no table of a partition this node has not installed. A page asks for the branches
/// at once then, so that its reader learns what is missing, or reads what a stopped domain stored.
#[nervix_primitives::test]
async fn a_page_waits_for_no_partition_its_node_has_not_installed() {
    let page = AwaitedPage::taken_over();
    timeout(PATIENCE, page.follow())
        .await
        .assured("the node follows neither partition");
    assert!(matches!(
        page.refused().current_context(),
        ProcessorStatePageError::Unrestored
    ));

    let stopped = TableNode::without_partition(Runtime::default(), ModelKind::Relay, "events");
    let table = table();
    let read = stopped.read(&table, &layout(&[]));
    let followed =
        stopped
            .runtime
            .follow_read_unit(read.read_unit(), read.placed, AwaitedPage::REVISION);
    timeout(PATIENCE, followed)
        .await
        .assured("a stopped domain has no branch table");
}

/// The key `name` of an inherited parametrizer, which its producer sent to `partition` in `epoch`.
fn inherited(name: &str, partition: u32, epoch: PartitionEpochNumber, unit: Unit) -> BranchKey {
    let origin = InheritedPartitionOrigin {
        partition: ExternalPartition::new(partition),
        epoch,
        unit,
    };
    BranchKey::from_inherited_fields(
        [(named("tenant"), RuntimeValue::String(name.to_owned()))],
        origin,
    )
    .assured("one field forms a branch key")
}

/// The keys of an inherited parametrizer lie where their producer sends them, so only the unit
/// that holds a key can say whether input of this epoch has claimed it. A unit lists the two kinds
/// apart, and it names an unclaimed one by its own copy of the key, which says how old that copy
/// is. The branch table can already hold the key the claim brought.
#[nervix_primitives::test]
async fn a_unit_tells_the_keys_it_claimed_from_those_it_held_before() {
    let inherits = |partitions: u16| {
        ResolvedParametrizerPartitions::Inherited(
            std::num::NonZeroU16::new(partitions).assured("a test names at least one partition"),
        )
    };
    let epoch = ParametrizerPartitionEpoch::changed(None, inherits(1), inherits(2));
    let number = epoch.number;
    let (first, second) = (Unit::partition(0), Unit::partition(1));
    let old = inherited("held", 0, PartitionEpochNumber::FIRST, Unit::SINGLE);
    let new = inherited("held", 1, number, second);
    let claimed = inherited("claimed", 0, number, first);
    let node = TableNode::of_partitions(
        Runtime::default(),
        ModelKind::Relay,
        "events",
        epoch,
        [
            (Unit::SINGLE, vec![]),
            (first, vec![claimed]),
            (second, vec![new]),
        ],
    );
    let mut misplaced = MisplacedKeys::default();
    misplaced.insert(
        old.fingerprint(),
        MisplacedKey {
            key: old.clone(),
            incarnation: None,
            standing: nervix_models::InheritedCopyStanding::Retained,
            target: KeyPartitionTarget::Unknown,
            status: crate::runtime::partition_holdings::HoldingStatus::Present,
        },
    );
    let _holdings = UnitHoldingsPublication::register(
        &node.runtime,
        DomainNodeUnitRef::new(
            DomainNodeRef::new(node.domain.clone(), node.node.clone()),
            first,
        ),
        UnitHoldings {
            parametrizer: named("test_branch"),
            epoch: number,
            start: holder_start(1),
            misplaced,
            claimed: 1,
            claiming: 0,
            waiting: 0,
            revision: 0,
        },
    );
    let table = table();
    let mut read = node.read(&table, &layout(&[]));
    read.unit = first;
    read.copies = StateTableCopies::Claimed;
    let came = walk(node.branches(&read).branches);
    assert_eq!(came, [listed("claimed"), elsewhere("held")]);

    read.copies = StateTableCopies::AwaitingClaim;
    let mut branches = node.branches(&read).branches;
    let passed = branches.next().assured("the tables list two branches");
    assert!(matches!(passed, NextBranch::Elsewhere(key) if tenant_of(key.key()) == "claimed"));
    let Some(NextBranch::Listed(held)) = branches.next() else {
        panic!("the unit holds the second branch since before the epoch");
    };
    let own = held.key().and_then(BranchKey::inherited_origin);
    assert_eq!(own, old.inherited_origin());
    assert!(branches.next().is_none());
}

/// A unit that has not said yet which keys it holds outside their partition cannot tell its two
/// kinds of copies apart, so its reader asks again.
#[nervix_primitives::test]
async fn a_unit_without_its_holdings_refuses_to_tell_its_copies_apart() {
    let epoch = ParametrizerPartitionEpoch::changed(None, direct(1), direct(2));
    let units = [Unit::SINGLE, Unit::partition(0), Unit::partition(1)];
    let node = TableNode::of_partitions(
        Runtime::default(),
        ModelKind::Relay,
        "events",
        epoch,
        units.map(|unit| (unit, Vec::new())),
    );
    let table = table();
    for copies in [StateTableCopies::AwaitingClaim, StateTableCopies::Claimed] {
        let mut read = node.read(&table, &layout(&[]));
        read.unit = Unit::partition(0);
        read.copies = copies;
        let refused = node
            .runtime
            .table_branches(read.read_unit(), read.placed)
            .and_then(|branches| branches.published(&node.runtime, &read, &node.node))
            .err()
            .assured("the unit has published no holdings");
        assert!(matches!(
            refused.current_context(),
            ProcessorStatePageError::Unrestored
        ));
    }
}

/// After an inherited topic grows twice from one partition (`1 -> 4 -> 8`), the original single
/// partition stays scheduled as a lingering holding unit belonging to neither the current nor the
/// previous count. State reads must still walk its table so an idle branch kept there stays
/// visible.
#[nervix_primitives::test]
async fn a_state_read_walks_a_lingering_holding_unit_from_an_earlier_layout() {
    let inherited = |count: u16| {
        ResolvedParametrizerPartitions::Inherited(
            NonZeroU16::new(count).assured("the test partition counts are positive"),
        )
    };
    let grown_once = ParametrizerPartitionEpoch::changed(None, inherited(1), inherited(4));
    let grown_twice =
        ParametrizerPartitionEpoch::changed(Some(&grown_once), inherited(4), inherited(8));
    let quiet = tenant("quiet");
    let gamma = tenant("gamma");
    let mut tables = vec![(Unit::SINGLE, vec![quiet])];
    for index in 0..8 {
        let keys = if index == 6 {
            vec![gamma.clone()]
        } else {
            Vec::new()
        };
        tables.push((Unit::partition(index), keys));
    }
    let node = TableNode::of_partitions(
        Runtime::default(),
        ModelKind::Relay,
        "events",
        grown_twice,
        tables,
    );
    let table = table();
    let mut read = node.read(&table, &layout(&[]));
    read.unit = Unit::SINGLE;
    read.copies = StateTableCopies::Held;
    assert_eq!(
        walk(node.branches(&read).branches),
        [listed("gamma"), listed("quiet")]
    );
}
