//! What the table of a partition holds, and what a node makes of the records it gets of it.
//!
//! Layer: test harness.
//! - **Owns.** The claims that a partition's table holds the branches of its registry in the order
//!   of their keys whatever happens to them, that a node which takes every change and one which
//!   reads the whole table hold the same, that only a claim keeps a branch beyond the partition's
//!   share, that an answered forget withdraws no other one that the table owes for the branch, and
//!   that no view takes a key its parametrizer does not declare.
//! - **Depends on.** The production owner in a partition transition, the views made from its
//!   changes and its table, and their encoded peer records.
//! - **Must not know.** How a change reaches a follower, or what reads a view.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_branches::NodeWork;
use nervix_models::{
    ExternalPartition, InheritedPartitionOrigin, ParametrizerPartitionEpoch, ParseAsType,
    RemoteBranchKey, RemoteRuntimeField, RemoteRuntimeValue, SchemaField,
};
use nervix_primitives::sync::Arc;
use nonzero_ext::nonzero;

use super::{
    expiry::AskedBranch,
    linked_branches::{LinkedBranches, LinkedViewBranches},
    tests::{at, clock_at, subject},
    transition_tests::{begin_transition, changed_epoch, first_epoch, inherited},
    *,
};
use crate::{
    runtime::test_fixtures::{named, string_branch_key},
    runtime_schema::RuntimeValue,
};

/// The tenants and areas of the test's customers, each in the order of their values. The text of
/// the areas sorts another way, and one tenant's name begins the next one's.
const TENANTS: [&str; 3] = ["acme", "acme\0", "beta"];
const AREAS: [i64; 3] = [-10, 9, 10];
const CUSTOMERS: usize = 9;

/// How many branches the partition keeps, and for how many milliseconds without a record.
const LIMIT: NonZeroUsize = nonzero!(4_usize);
const TTL: u8 = 3;

/// The partition of these tests, the one it takes branches over from, and the one that takes
/// branches over from it.
const PARTITION: Unit = Unit::partition(1);
const FORMER: Unit = Unit::partition(3);
const NEXT: Unit = Unit::partition(2);

/// A customer with a branch of its own. Two of them compare as their keys do: by the tenant first,
/// which the schema declares first, although `area` comes first by name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Customer {
    tenant: &'static str,
    area: i64,
}

impl Customer {
    fn numbered(number: usize) -> Self {
        Self {
            tenant: TENANTS[number / AREAS.len()],
            area: AREAS[number % AREAS.len()],
        }
    }

    fn all() -> impl Iterator<Item = Self> {
        (0..CUSTOMERS).map(Self::numbered)
    }

    /// The customer whose key is `key`.
    fn of(key: &BranchKey) -> Self {
        Self::all()
            .find(|customer| customer.key_in_partition(0, PartitionEpochNumber::FIRST) == *key)
            .assured("the tests place no other keys")
    }

    /// This customer's key in a record of the topic's partition `partition`, which arrived in
    /// `epoch`.
    fn key_in_partition(self, partition: u32, epoch: PartitionEpochNumber) -> BranchKey {
        BranchKey::from_inherited_fields(
            [
                (
                    named("tenant"),
                    RuntimeValue::String(self.tenant.to_owned()),
                ),
                (named("area"), RuntimeValue::I64(self.area)),
            ],
            InheritedPartitionOrigin {
                partition: ExternalPartition::new(partition),
                epoch,
                unit: PARTITION,
            },
        )
        .assured("two fields form a branch key")
    }
}

/// The fields of a customer's key.
fn key_fields() -> [SchemaField; 2] {
    let field = |name: &str, ty: ParseAsType| SchemaField {
        name: named(name),
        ty,
        optional: false,
        sensitive: false,
    };
    [
        field("tenant", ParseAsType::String),
        field("area", ParseAsType::I64),
    ]
}

fn order() -> BranchKeyOrder {
    BranchKeyOrder::of(&key_fields())
}

fn ordered(key: BranchKey) -> OrderedBranchKey {
    order()
        .ordered(key)
        .assured("a customer's key is of the declared schema")
}

#[test]
fn a_completed_forget_finds_the_next_pending_key_in_table_order() {
    let mut table = BranchTable::empty(order());
    let keys = Customer::all()
        .take(4)
        .map(|customer| customer.key_in_partition(0, PartitionEpochNumber::FIRST))
        .collect::<Vec<_>>();
    for (position, key) in keys.iter().enumerate() {
        let pending = if position == 1 || position == 3 {
            Some(Arc::new(OwedForget {
                holders: vec![FORMER],
                since: 1,
            }))
        } else {
            None
        };
        table.admit(ordered(key.clone()), 1, pending);
    }

    let (first, _) = table
        .next_owed_forget_after(&keys[0])
        .assured("the second key still owes a forget");
    let (second, _) = table
        .next_owed_forget_after(&first)
        .assured("the fourth key still owes a forget");
    assert_eq!(first, keys[1]);
    assert_eq!(second, keys[3]);
    assert!(table.next_owed_forget_after(&second).is_none());
}

/// The partition a branch came from can have a copy of it again before it answered that it forgot
/// the last one. The forget owed for the new copy names the same partition and the same revision,
/// and still waits for an answer of its own.
#[test]
fn an_answered_forget_leaves_the_one_that_is_owed_since() {
    let key = Customer::numbered(0).key_in_partition(0, PartitionEpochNumber::FIRST);
    let owed = || {
        Arc::new(OwedForget {
            holders: vec![FORMER],
            since: 1,
        })
    };
    let answered = owed();
    let mut table = BranchTable::empty(order());
    table.admit(ordered(key.clone()), 1, Some(answered.clone()));
    let owed_since = owed();
    table.owe_forget(&key, Some(owed_since.clone()));

    table.confirm_forgotten(&key, &answered);
    assert_eq!(
        table.owed_forget(&key),
        Some(&owed_since),
        "nobody answered for the new copy"
    );
    table.confirm_forgotten(&key, &owed_since);
    assert_eq!(table.owed_forget(&key), None);
}

/// The node that owns the partition.
fn owning() -> ClusterNodeName {
    named("node-1")
}

/// One branch as a table shows it.
#[derive(Clone, Debug, PartialEq)]
struct Shown {
    customer: Customer,
    /// Which partition of the topic its last record came from, and when.
    origin: Option<InheritedPartitionOrigin>,
    incarnation: u64,
    standing: BranchTableStanding,
}

/// The branches of an owner's `table` in the order it holds them.
fn shown_table(table: &LinkedBranches<BranchTableEntry>) -> Vec<Shown> {
    let mut branches = Vec::new();
    for (key, entry) in table.checked() {
        branches.push(Shown {
            customer: Customer::of(key),
            origin: key.inherited_origin(),
            incarnation: entry.incarnation,
            standing: entry.standing,
        });
    }
    branches
}

/// The decided branches of a view's `table` in the order it holds them.
fn shown_view(table: &LinkedViewBranches) -> Vec<Shown> {
    let mut branches = Vec::new();
    for (key, entry) in table.checked() {
        let entry = entry
            .decision()
            .assured("every key in the view's order is decided");
        branches.push(Shown {
            customer: Customer::of(key),
            origin: key.inherited_origin(),
            incarnation: entry.incarnation,
            standing: entry.standing,
        });
    }
    branches
}

fn view_of(table: &BranchTable, owner: ClusterNodeName) -> BranchTableView {
    let former = FormerViews::default();
    let clock = clock_at(at(0));
    let counts = ViewCounts {
        view: ViewGeneration(1),
        clock: &clock,
        former: &former,
        unnamed: counted_view::UnnamedLifetimes::OverOncePassed,
    };
    BranchTableView::empty(table.branches.order().clone())
        .following(
            &OwnersTable {
                owner,
                start: test_fixtures::test_table_start(),
                table: table.clone(),
            },
            &counts,
        )
        .view
}

fn apply_change(
    view: &BranchTableView,
    change: &BranchTablePublication,
) -> Option<BranchTableView> {
    let former = FormerViews::default();
    let clock = clock_at(at(0));
    let counts = ViewCounts {
        view: ViewGeneration(1),
        clock: &clock,
        former: &former,
        unnamed: counted_view::UnnamedLifetimes::OverOncePassed,
    };
    Some(view.apply(change, &counts)?.view)
}

/// `change` as the node it is sent to gets it.
fn sent_change(change: &BranchTablePublication) -> BranchTablePublication {
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(change).assured("a small change encodes");
    rkyv::from_bytes::<BranchTablePublication, rkyv::rancor::Error>(&bytes)
        .assured("an encoded change decodes")
}

/// `entries` as the node that asked for them gets them.
fn sent_entries(entries: Vec<BranchTableEntryWire>) -> Vec<BranchTableEntryWire> {
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&entries).assured("a small table encodes");
    rkyv::from_bytes::<Vec<BranchTableEntryWire>, rkyv::rancor::Error>(&bytes)
        .assured("an encoded table decodes")
}

/// One thing that happens to a customer's branch, or to all of them.
#[derive(Clone, Copy, Debug, bolero::TypeGenerator)]
enum Step {
    /// A record of the customer arrives from a partition of the topic. The entry point asks for a
    /// place, or reports the record for the branch it already knows.
    Record {
        #[generator(0..CUSTOMERS)]
        customer: usize,
        #[generator(0..3_u32)]
        partition: u32,
        asks: bool,
    },
    /// [`NEXT`] takes the customer's branch over, if this partition held it since before the
    /// topic got more partitions.
    Release {
        #[generator(0..CUSTOMERS)]
        customer: usize,
    },
    /// [`NEXT`] goes on with the customer's branch, and has this partition forget it.
    Forget {
        #[generator(0..CUSTOMERS)]
        customer: usize,
    },
    /// This partition takes the customer's branch over from [`FORMER`].
    Claim {
        #[generator(0..CUSTOMERS)]
        customer: usize,
        #[generator(1..1_000_u64)]
        incarnation: u64,
    },
    /// [`FORMER`] forgot the customer's branch.
    Forgotten {
        #[generator(0..CUSTOMERS)]
        customer: usize,
    },
    /// Time passes, and the branches without records end.
    Expire,
}

/// The branches a partition holds when its topic gets more partitions, and what happens then.
#[derive(Clone, Debug, bolero::TypeGenerator)]
struct History {
    #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=6))]
    held: Vec<u8>,
    #[generator(bolero::generator::produce_with::<Vec<Step>>().len(0_usize..=32))]
    steps: Vec<Step>,
}

/// A partition whose topic got more partitions, and a node that takes each of its changes.
struct Partition {
    /// The owner publishes what it holds for other partitions here, for as long as the node runs.
    _node: Runtime,
    owner: ParametrizerPartition,
    epoch: ParametrizerPartitionEpoch,
    follower: BranchTableView,
    /// The customers whose branches another partition took over, and this one has yet to forget.
    given: BTreeSet<Customer>,
    /// The customers whose branches are draining for expiry in this partition.
    draining: BTreeSet<Customer>,
    /// The customers whose branches this partition took over, and [`FORMER`] has yet to forget.
    taken: BTreeSet<Customer>,
    now: i64,
}

impl Partition {
    fn holding(held: &[u8]) -> Self {
        let node = Runtime::default();
        let before = first_epoch(inherited(2));
        let subject = BranchPartitionSubject {
            unit: PARTITION,
            ..subject()
        };
        let owner = ParametrizerPartition::new(
            subject,
            Some(LIMIT),
            std::time::Duration::from_millis(TTL.into()),
            Vec::new(),
            order(),
            nervix_models::CheckpointLineage::new(1).into(),
        );
        let follower = view_of(&owner.table, owning());
        let mut partition = Self {
            _node: node,
            owner,
            epoch: changed_epoch(inherited(2), inherited(4)),
            follower,
            given: BTreeSet::new(),
            draining: BTreeSet::new(),
            taken: BTreeSet::new(),
            now: 0,
        };
        for number in held {
            let customer = Customer::numbered(usize::from(*number) % CUSTOMERS);
            // The topic's partition 3 lay in this partition until the topic had more than two.
            let key = customer.key_in_partition(3, before.number);
            partition.now += 1;
            let placed = partition.owner.place(ordered(key), at(partition.now));
            partition.publish(placed.publication);
        }
        partition.owner.subject.epoch = partition.epoch.number;
        begin_transition(
            &partition._node,
            &mut partition.owner,
            inherited(2),
            inherited(4),
        );
        partition
    }

    fn take(&mut self, step: Step) {
        self.now += 1;
        let change = match step {
            Step::Record {
                customer,
                partition,
                asks,
            } => self.record(Customer::numbered(customer), partition, asks),
            Step::Release { customer } => {
                let customer = Customer::numbered(customer);
                let (_, change) = self.owner.release(&self.key(customer), NEXT);
                if change.is_some() {
                    self.draining.remove(&customer);
                    self.given.insert(customer);
                }
                change
            }
            Step::Forget { customer } => {
                let customer = Customer::numbered(customer);
                let change = self.owner.forget(&self.key(customer));
                if change.is_some() {
                    self.given.remove(&customer);
                }
                change
            }
            Step::Claim {
                customer,
                incarnation,
            } => {
                let customer = Customer::numbered(customer);
                let key = self.key(customer);
                if self.owner.registry.contains_key(&key) {
                    None
                } else {
                    self.taken.insert(customer);
                    let key = ordered(key);
                    let last = at(self.now);
                    let holders = vec![FORMER];
                    Some(self.owner.admit_claimed(key, last, incarnation, holders))
                }
            }
            Step::Forgotten { customer } => {
                let customer = Customer::numbered(customer);
                let key = self.key(customer);
                if let Some(owed) = self.owner.table.owed_forget(&key).cloned() {
                    self.owner.confirm_forgotten(&key, &owed);
                }
                self.taken.remove(&customer);
                // The partition looks at its share again from time to time.
                self.owner.trim_to_limit(None)
            }
            Step::Expire => {
                self.now += i64::from(TTL);
                let draining = self.owner.draining_branches();
                if !draining.is_empty() {
                    let done = NodeWork {
                        draining: true,
                        ..NodeWork::UNKNOWN
                    };
                    let settled = self
                        .owner
                        .settle_draining_branches(draining.into_iter().map(|branch| {
                            (
                                AskedBranch {
                                    branch: branch.clone(),
                                    answers: vec![done],
                                },
                                AskedBranch {
                                    branch,
                                    answers: vec![done],
                                },
                            )
                        }));
                    self.publish(settled.removal);
                }
                let quiet = self
                    .owner
                    .quiet_branches(at(self.now))
                    .into_iter()
                    .map(|branch| AskedBranch {
                        branch,
                        answers: vec![NodeWork::UNKNOWN],
                    })
                    .collect();
                let (drained, change) = self.owner.drain_idle_branches(at(self.now), quiet);
                for asked in drained {
                    self.draining.insert(Customer::of(&asked.branch.key));
                }
                change
            }
        };
        self.publish(change);
    }

    /// The key a record of `customer` names now.
    fn key(&self, customer: Customer) -> BranchKey {
        customer.key_in_partition(1, self.epoch.number)
    }

    fn record(
        &mut self,
        customer: Customer,
        partition: u32,
        asks: bool,
    ) -> Option<BranchTablePublication> {
        if self.given.contains(&customer) || self.draining.contains(&customer) {
            // The entry point holds the record until a released or draining branch leaves here.
            return None;
        }
        // The topic's partitions 1, 5 and 9 lie in this partition once the topic has four.
        let key = customer.key_in_partition(1 + 4 * partition, self.epoch.number);
        let now = at(self.now);
        match self.owner.registry.incarnation_of(&key) {
            Some(incarnation) if !asks => {
                let (_, reported) = self.owner.report(&key, incarnation, now);
                // A branch that a claim kept counts again now. The partition makes room for it with
                // its next look at its share.
                self.owner.append_limit_removals(reported, None)
            }
            _ => self.owner.place(ordered(key), now).publication,
        }
    }

    /// Sends the owner's `change` to the node that follows it, and compares what everybody holds.
    fn publish(&mut self, change: Option<BranchTablePublication>) {
        if let Some(change) = change {
            for item in &change.changes {
                if item.kind == BranchDecisionKind::Remove
                    && let Ok(Some(key)) = BranchKey::from_remote_key(item.key.clone())
                {
                    let customer = Customer::of(&key);
                    self.draining.remove(&customer);
                }
            }
            self.follower = apply_change(&self.follower, &sent_change(&change))
                .assured("the follower took every change before this one");
        }
        self.assert_only_claims_keep_branches_beyond_the_share();
        self.assert_every_table_holds_the_registry();
    }

    /// Asserts that the partition holds more than its share only where another partition has yet to
    /// forget a branch, or to have it forgotten here.
    fn assert_only_claims_keep_branches_beyond_the_share(&self) {
        let registry = &self.owner.registry;
        assert!(registry.unpinned_len() <= LIMIT.get());
        for key in registry.pinned_keys(|_| true) {
            let customer = Customer::of(&key);
            assert!(self.given.contains(&customer) || self.taken.contains(&customer));
        }
        for customer in &self.given {
            let given = self.key(*customer);
            let pinned = registry.pinned_keys(|key| *key == given).len();
            assert_eq!(pinned, 1, "{customer:?} goes on elsewhere");
        }
    }

    /// Asserts that the owner's table, the one of the node that took every change and the one of a
    /// node that reads it as a whole hold the registry's branches in the order of their keys.
    fn assert_every_table_holds_the_registry(&self) {
        let table = &self.owner.table;
        let mut registered = BTreeMap::new();
        for branch in self.owner.registry.snapshot_entries() {
            let customer = Customer::of(&branch.key);
            let standing = if self.given.contains(&customer) {
                BranchTableStanding::Released
            } else if self.draining.contains(&customer) {
                BranchTableStanding::Draining
            } else {
                BranchTableStanding::Living
            };
            registered.insert(
                customer,
                Shown {
                    customer,
                    origin: branch.key.inherited_origin(),
                    incarnation: branch.incarnation,
                    standing,
                },
            );
        }
        for customer in Customer::all() {
            let key = self.key(customer);
            let entry = table.entry(&key).map(|entry| entry.incarnation);
            let held = registered.get(&customer).map(|held| held.incarnation);
            assert_eq!(entry, held, "the incarnation of {customer:?}");
            assert_eq!(table.is_released(&key), self.given.contains(&customer));
            let owed = table.owed_forget(&key).is_some();
            assert_eq!(owed, self.taken.contains(&customer));
        }

        let registered = registered.into_values().collect::<Vec<_>>();
        assert_eq!(
            shown_table(&table.branches),
            registered,
            "the owner's table"
        );
        assert_eq!(self.follower.version, table.version);
        assert_eq!(
            shown_view(&self.follower.branches),
            registered,
            "the table of the node that took every change"
        );
        let own = view_of(table, owning());
        let mut entries = Vec::new();
        while entries.len() < own.branches.len() {
            let page = own.wire_entries(entries.len(), 3);
            assert!((1..=3).contains(&page.len()), "a page brings the read on");
            entries.extend(sent_entries(page));
        }
        assert!(own.wire_entries(entries.len(), 3).is_empty());
        let read_table = BranchTable::from_wire(order(), table.version, entries)
            .assured("the owner's table holds keys of its own schema");
        let read = view_of(&read_table, owning());
        assert_eq!(read.version, table.version);
        assert_eq!(read.owner, Some(owning()));
        assert_eq!(
            shown_view(&read.branches),
            registered,
            "the table of a node that reads all of it"
        );
    }
}

/// Whatever happens to a partition's branches, its table holds exactly those of its registry, in
/// the order of their keys. So does the table of a node that took every change of it, and the one
/// of a node that reads it as a whole.
#[test]
fn bolero_every_table_holds_the_registrys_branches_in_the_order_of_their_keys() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<History>()
        .for_each(|history| {
            let mut partition = Partition::holding(&history.held);
            for step in &history.steps {
                partition.take(*step);
            }
        });
}

/// The canonical texts of the keys of `table`, in the order it holds them.
fn listed<E: Clone>(table: &LinkedBranches<E>) -> Vec<String> {
    let mut keys = Vec::new();
    for (key, _) in table.checked() {
        keys.push(key.as_str().to_owned());
    }
    keys
}

/// The canonical texts of the decided keys of a view's `table`, in the order it holds them.
fn listed_view(table: &LinkedViewBranches) -> Vec<String> {
    let mut keys = Vec::new();
    for (key, _) in table.checked() {
        keys.push(key.as_str().to_owned());
    }
    keys
}

/// A partition of many branches, which both maps of its table keep in more than one of their nodes,
/// holds them in the order of their keys while others take their places and while they expire.
#[test]
fn a_table_of_many_branches_keeps_their_order_while_most_of_them_go() {
    const BRANCHES: usize = 700;
    let mut owner = ParametrizerPartition::new(
        subject(),
        Some(nonzero!(BRANCHES)),
        std::time::Duration::from_millis(500),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let mut follower = view_of(&owner.table, owning());
    let assert_ordered = |owner: &ParametrizerPartition, follower: &BranchTableView| {
        let mut registered = Vec::new();
        for branch in owner.registry.snapshot_entries() {
            assert!(owner.table.entry(&branch.key).is_some());
            registered.push(branch.key.as_str().to_owned());
        }
        registered.sort_unstable();
        assert_eq!(listed(&owner.table.branches), registered);
        assert_eq!(listed_view(&follower.branches), registered);
        registered.len()
    };
    let mut now = 0;
    // Half of the branches of each round are there already, and the others take the places of those
    // without a record for longest.
    for round in 0..3 {
        for step in 0..BRANCHES {
            // The stride and the count share no divisor, so neighbours in the order arrive apart.
            let number = round * BRANCHES / 2 + step * 37 % BRANCHES;
            let key = string_branch_key("tenant", &number.to_string())
                .assured("one text forms a branch key");
            let key = tenant_order()
                .ordered(key)
                .assured("a tenant is a key of the declared schema");
            now += 1;
            if let Some(change) = owner.place(key, at(now)).publication {
                follower = apply_change(&follower, &change)
                    .assured("the follower took every change before this one");
            }
        }
        assert_eq!(assert_ordered(&owner, &follower), BRANCHES);
    }
    let quiet = owner
        .quiet_branches(at(now + 200))
        .into_iter()
        .map(|branch| AskedBranch {
            branch,
            answers: vec![NodeWork::UNKNOWN],
        })
        .collect();
    let (draining, drained_change) = owner.drain_idle_branches(at(now + 200), quiet);
    let drained_change =
        drained_change.assured("the branches of the first records are past their time");
    follower = apply_change(&follower, &drained_change)
        .assured("the follower took every change before this one");
    let done = NodeWork {
        draining: true,
        ..NodeWork::UNKNOWN
    };
    let settled = owner.settle_draining_branches(draining.into_iter().map(|asked| {
        let branch = asked.branch;
        (
            AskedBranch {
                branch: branch.clone(),
                answers: vec![done],
            },
            AskedBranch {
                branch,
                answers: vec![done],
            },
        )
    }));
    let removal = settled
        .removal
        .assured("the draining branches finish and leave");
    let follower =
        apply_change(&follower, &removal).assured("the follower took every change before this one");
    let left = assert_ordered(&owner, &follower);
    assert!((1..BRANCHES).contains(&left), "{left} branches are left");
}

/// A customer's key as a peer may send it: often with one thing wrong about it.
fn peer_key(arbitrary: &mut Arbitrary<'_>) -> RemoteBranchKey {
    let customer = Customer::numbered(arbitrary.entropy().count(CUSTOMERS - 1));
    let key = customer.key_in_partition(1, PartitionEpochNumber::FIRST);
    let origin = key.inherited_origin();
    let parts = BranchKey::to_remote_key(&Some(key)).into_parts();
    let (fields, _) = parts.assured("a customer has a key");
    let mut fields = fields.into_vec();
    // Any value a peer could write, often of another type.
    let any = match arbitrary.remote_branch_key().into_parts() {
        Some((others, _)) => others[0].value.clone(),
        None => RemoteRuntimeValue::Bool(true),
    };
    let changed = arbitrary.entropy().count(fields.len() - 1);
    match arbitrary.entropy().byte() % 8 {
        0 => return RemoteBranchKey::Unparametrized,
        1 => {
            fields.remove(changed);
        }
        2 => fields.push(RemoteRuntimeField {
            name: "zone".to_owned(),
            value: any,
        }),
        3 => {
            let name = arbitrary.entropy().pick(["zone", "TENANT", "", "no name"]);
            fields[changed].name = name.to_owned();
        }
        4 => {
            let unreadable = [
                RemoteRuntimeValue::Datetime("no time".to_owned()),
                RemoteRuntimeValue::F64(f64::NAN),
            ];
            fields[changed].value = arbitrary.entropy().pick(unreadable);
        }
        5 => fields.clear(),
        6 => fields[changed].value = any,
        _ => {}
    }
    RemoteBranchKey::parametrized(fields.into_boxed_slice(), origin)
}

/// A view takes a key a peer sends exactly when the parametrizer declares such keys. One that it
/// does not take keeps the whole change, or the whole table, out of the view.
#[test]
fn bolero_a_view_takes_exactly_the_keys_its_parametrizer_declares() {
    let first = Customer::numbered(0).key_in_partition(1, PartitionEpochNumber::FIRST);
    let last = Customer::numbered(CUSTOMERS - 1).key_in_partition(1, PartitionEpochNumber::FIRST);
    let entry = |key: RemoteBranchKey| BranchTableEntryWire {
        key,
        incarnation: 7,
        standing: BranchTableStanding::Living,
        wasm: BranchWasmStates::none(),
    };
    let sent = |key: &BranchKey| entry(BranchKey::to_remote_key(&Some(key.clone())));
    let of_entries = |entries| BranchTable::from_wire(order(), 1, sent_entries(entries));
    let table = of_entries(vec![sent(&first)]).assured("the key is a customer's");
    bolero::check!()
        .with_iterations(512)
        .with_max_len(512)
        .for_each(|bytes: &[u8]| {
            let view = view_of(&table, owning());
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let key = peer_key(&mut arbitrary);
            let read = BranchKey::from_remote_key(key.clone()).ok().flatten();
            let declared = read.filter(|key| key.conform_to(&key_fields()).is_ok());

            let table = of_entries(vec![sent(&first), entry(key.clone()), sent(&last)]);
            assert_eq!(table.is_some(), declared.is_some(), "{key:?}");
            for kind in [
                BranchDecisionKind::Create,
                BranchDecisionKind::Keep,
                BranchDecisionKind::Drain,
                BranchDecisionKind::Release,
                BranchDecisionKind::Record,
                BranchDecisionKind::Remove,
            ] {
                let change = |key: RemoteBranchKey, kind| BranchDecisionChange {
                    key,
                    incarnation: 7,
                    kind,
                    wasm: BranchWasmStates::none(),
                };
                let publication = BranchTablePublication {
                    subject: subject(),
                    follows: 1,
                    version: 2,
                    changes: vec![
                        change(sent(&last).key, BranchDecisionKind::Create),
                        change(key.clone(), kind),
                    ],
                };
                let taken = apply_change(&view, &sent_change(&publication));
                // A decision about a branch that goes on needs that branch.
                let holds = |key: &BranchKey| *key == first || *key == last;
                let applies = match kind {
                    BranchDecisionKind::Create | BranchDecisionKind::Remove => declared.is_some(),
                    BranchDecisionKind::Keep
                    | BranchDecisionKind::Drain
                    | BranchDecisionKind::Release
                    | BranchDecisionKind::Record => declared.as_ref().is_some_and(holds),
                };
                assert_eq!(taken.is_some(), applies, "{kind:?} of {key:?}");
            }
        });
}

#[test]
fn wire_entries_within_budget_pages_large_keys_without_overbuilding() {
    let mut entries = Vec::new();
    for index in 0..10_u64 {
        let key = BranchKey::from_fields([
            (
                named("tenant"),
                RuntimeValue::String(format!("key-{index:02}-{}", "x".repeat(4096))),
            ),
            (
                named("area"),
                RuntimeValue::I64(i64::try_from(index).expect("small test index")),
            ),
        ])
        .assured("two fields form a branch key");
        entries.push(BranchTableEntryWire {
            key: BranchKey::to_remote_key(&Some(key)),
            incarnation: index + 1,
            standing: BranchTableStanding::Living,
            wasm: nervix_models::BranchWasmStates::none(),
        });
    }
    let view = BranchTableView::of_ordered_test_table(order(), owning(), entries.clone());

    let mut gathered = Vec::new();
    let mut pages = 0_usize;
    while gathered.len() < entries.len() {
        let page = view.wire_entries_within_budget(gathered.len(), entries.len(), 12 * 1024);
        assert!(
            (1..=3).contains(&page.len()),
            "each 12 KiB page carries at most three 4 KiB keys, got {}",
            page.len()
        );
        gathered.extend(page);
        pages += 1;
    }
    assert!(pages >= 4, "paging splits 40 KiB of keys across pages");
    assert_eq!(gathered, entries);

    // Even a budget smaller than one key still returns one entry so the caller can enforce limits.
    let single = view.wire_entries_within_budget(0, entries.len(), 64);
    assert_eq!(single.len(), 1);
}
