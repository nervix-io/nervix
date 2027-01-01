//! One parametrizer partition's branch table, measured through its production owners.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** A populated partition, the schema and values of its keys, and the operations a
//!   measurement repeats.
//! - **Depends on.** The partition's owner, its published view and the branch key they hold.
//! - **Must not know.** How the table finds its keys, networks or external services.

use std::num::NonZeroUsize;

use nervix_branches::NodeWork;
use nervix_interconnect::{BranchPartitionSubject, BranchTableEntryWire, BranchTablePublication};
use nervix_models::{FieldName, ParseAsType, PartitionEpochNumber, SchemaField};

use super::{
    branch_key_order::BranchKeyOrder,
    branch_work::ViewGeneration,
    domain_clock::DomainClockLifecycle,
    parametrizer_partition::{
        AskedBranch, BranchTable, BranchTableView, FormerViews, OwnersTable, ParametrizerPartition,
        ParametrizerPartitionService, ServiceOrigin, UnnamedLifetimes, ViewCounts,
    },
    *,
};

/// The keys a partition is filled with. Each shape places what tells its keys apart elsewhere.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BranchTableKeys {
    /// One short text: `tenant-7`.
    Tenant,
    /// Two texts, whose first repeats across keys: `tenant-7`, `user-0000104`.
    TenantUser,
    /// One text whose keys share their first characters: `customer-account-0000000007`.
    SharedPrefix,
    /// One random identifier written as text.
    Identifier,
    /// Two identifiers, whose first repeats across keys: a tenant's and a user's.
    TwoIdentifiers,
    /// Three identifiers, whose first two repeat across keys: a tenant's, a site's and a device's.
    /// Keys of one site differ only behind their first 72 characters.
    ThreeIdentifiers,
    /// One `U64`.
    Number,
}

pub const BRANCH_TABLE_KEYS: [BranchTableKeys; 7] = [
    BranchTableKeys::Tenant,
    BranchTableKeys::TenantUser,
    BranchTableKeys::SharedPrefix,
    BranchTableKeys::Identifier,
    BranchTableKeys::TwoIdentifiers,
    BranchTableKeys::ThreeIdentifiers,
    BranchTableKeys::Number,
];

/// Spreads neighbouring numbers over the whole `u64` range, the same way on every run. The products
/// wrap, as this mixer defines.
fn spread(number: u64) -> u64 {
    let mixed = (number ^ (number >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

/// The identifier of what has `number`, written as text.
fn identifier(number: u64) -> RuntimeValue {
    let high = spread(number.wrapping_add(1));
    let low = spread(number.wrapping_add(0x9e37_79b9_7f4a_7c15));
    RuntimeValue::String(format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        high >> 32,
        (high >> 16) & 0xffff,
        high & 0xffff,
        low >> 48,
        low & 0xffff_ffff_ffff,
    ))
}

impl BranchTableKeys {
    /// The order of the keys, as the parametrizer's key schema declares their fields.
    fn order(self) -> BranchKeyOrder {
        let field = |name: &str, ty: ParseAsType| SchemaField {
            name: FieldName::parse(name).assured("the fixture's field is valid"),
            ty,
            optional: false,
            sensitive: false,
        };
        let fields = match self {
            Self::Tenant | Self::SharedPrefix | Self::Identifier => {
                vec![field("tenant", ParseAsType::String)]
            }
            Self::TenantUser | Self::TwoIdentifiers => vec![
                field("tenant", ParseAsType::String),
                field("user_id", ParseAsType::String),
            ],
            Self::ThreeIdentifiers => vec![
                field("tenant", ParseAsType::String),
                field("site", ParseAsType::String),
                field("device", ParseAsType::String),
            ],
            Self::Number => vec![field("tenant", ParseAsType::U64)],
        };
        BranchKeyOrder::of(&fields)
    }

    fn fields(self, number: u64) -> Vec<(FieldName, RuntimeValue)> {
        let named = |name: &str| FieldName::parse(name).assured("the fixture's field is valid");
        let tenant = |value: RuntimeValue| vec![(named("tenant"), value)];
        match self {
            Self::Tenant => tenant(RuntimeValue::String(format!("tenant-{number}"))),
            Self::TenantUser => vec![
                (
                    named("tenant"),
                    RuntimeValue::String(format!("tenant-{}", number % 97)),
                ),
                (
                    named("user_id"),
                    RuntimeValue::String(format!("user-{number:07}")),
                ),
            ],
            Self::SharedPrefix => tenant(RuntimeValue::String(format!(
                "customer-account-{number:010}"
            ))),
            Self::Identifier => tenant(identifier(number)),
            Self::TwoIdentifiers => vec![
                (named("tenant"), identifier(number % 97)),
                (named("user_id"), identifier(number)),
            ],
            Self::ThreeIdentifiers => {
                let site = number % 97;
                vec![
                    (named("tenant"), identifier(site % 7)),
                    (named("site"), identifier(site)),
                    (named("device"), identifier(number)),
                ]
            }
            Self::Number => tenant(RuntimeValue::U64(spread(number))),
        }
    }

    fn key(self, number: u64) -> BranchKey {
        BranchKey::from_fields(self.fields(number)).assured("every fixture key has a field")
    }
}

/// The values records carry for their keys, read from their columns but not yet made into keys.
pub struct RecordKeys(Vec<Vec<(FieldName, RuntimeValue)>>);

/// Keys that reach the partition's owner to be placed.
pub struct NewKeys(Vec<BranchKey>);

/// What the partition's owner decided, as every other node that follows the partition hears it.
pub struct Decisions(Vec<BranchTablePublication>);

/// A partition this node owns, filled with `branches` keys, the view its followers read, and the
/// view another node keeps of it.
pub struct BranchTableBenchmark {
    keys: BranchTableKeys,
    service: Arc<ParametrizerPartitionService>,
    follower: Arc<ParametrizerPartitionService>,
    accepted: i64,
}

impl BranchTableBenchmark {
    fn node() -> ClusterNodeName {
        ClusterNodeName::parse("node-1").assured("the fixture's node is valid")
    }

    fn owner(keys: BranchTableKeys, limit: usize) -> ParametrizerPartition {
        let subject = BranchPartitionSubject {
            domain: DomainName::parse("branch_table").assured("the fixture's domain is valid"),
            parametrizer: ParametrizerName::parse("tenants")
                .assured("the fixture's parametrizer is valid"),
            unit: Unit::SINGLE,
            epoch: PartitionEpochNumber::FIRST,
        };
        ParametrizerPartition::new(
            subject,
            Some(NonZeroUsize::new(limit).assured("a measured partition admits branches")),
            Duration::from_secs(3_600),
            Vec::new(),
            keys.order(),
            nervix_models::CheckpointLineage::new(1).into(),
        )
    }

    /// The order the first `branches` keys arrive in: every key once, far from its neighbours.
    fn arrivals(branches: u64) -> impl Iterator<Item = u64> {
        // A step that shares no factor with the count visits every number once.
        let mut step = (branches / 2).max(1) | 1;
        while greatest_common_divisor(step, branches) != 1 {
            step += 2;
        }
        (0..branches).map(move |index| (index * step) % branches)
    }

    fn clock() -> DomainClockLifecycle {
        let clock = DomainClockLifecycle::new(
            DomainName::parse("branch_table").assured("the fixture's domain is valid"),
        );
        clock.install_held(Timestamp::from_unix_nanos(0));
        clock
    }

    /// Fills a partition that admits any number of branches with the first `branches` keys.
    pub fn new(keys: BranchTableKeys, branches: u64) -> Self {
        let owner = Self::owner(keys, usize::MAX);
        let follower = ParametrizerPartitionService::new(
            owner.subject.clone(),
            None,
            Self::node(),
            keys.order(),
            1,
            Self::clock(),
            ServiceOrigin::default(),
        );
        let service = ParametrizerPartitionService::new(
            owner.subject.clone(),
            Some(owner),
            Self::node(),
            keys.order(),
            1,
            Self::clock(),
            ServiceOrigin::default(),
        );
        let mut benchmark = Self {
            keys,
            service,
            follower,
            accepted: 0,
        };
        let present = NewKeys(
            Self::arrivals(branches)
                .map(|number| keys.key(number))
                .collect(),
        );
        drop(benchmark.place(present));
        {
            let guard = benchmark
                .service
                .owner
                .try_lock()
                .assured("only the measuring thread uses the partition");
            let owner = guard.as_ref().assured("the fixture owns its partition");
            benchmark
                .follower
                .view
                .store(StdArc::new(Self::fetched(keys, owner)));
        }
        benchmark
    }

    /// The view of a node that fetched the complete table of `owner`.
    fn fetched(keys: BranchTableKeys, owner: &ParametrizerPartition) -> BranchTableView {
        let entries = owner
            .table
            .branches
            .iter()
            .map(|(key, entry)| BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation: entry.incarnation,
                standing: entry.standing,
                wasm: entry.wasm.clone(),
            })
            .collect();
        let table = BranchTable::from_wire(keys.order(), owner.table.version, entries)
            .assured("the fixture's table holds valid keys");
        let former = FormerViews::default();
        let clock = Self::clock();
        let counts = ViewCounts {
            view: ViewGeneration(1),
            clock: &clock,
            former: &former,
            unnamed: UnnamedLifetimes::OverOncePassed,
        };
        BranchTableView::empty(keys.order())
            .following(
                &OwnersTable {
                    owner: Self::node(),
                    start: owner.start,
                    table,
                },
                &counts,
            )
            .view
    }

    pub fn record_keys(&self, numbers: impl IntoIterator<Item = u64>) -> RecordKeys {
        RecordKeys(
            numbers
                .into_iter()
                .map(|number| self.keys.fields(number))
                .collect(),
        )
    }

    pub fn new_keys(&self, numbers: impl IntoIterator<Item = u64>) -> NewKeys {
        NewKeys(
            numbers
                .into_iter()
                .map(|number| self.keys.key(number))
                .collect(),
        )
    }

    /// Makes each record's key and finds its branch in this node's view, as an entry point does.
    /// Returns how many records named a branch the partition holds.
    pub fn resolve(&self, records: RecordKeys) -> usize {
        let mut found = 0_usize;
        for fields in records.0 {
            let key = BranchKey::from_fields(fields).assured("every fixture key has a field");
            let view = self.service.view.load();
            if view.living(&key).is_some() {
                found += 1;
            }
        }
        found
    }

    /// Only makes each record's key, which [`Self::resolve`] does before it looks the key up.
    pub fn make_keys(&self, records: RecordKeys) -> usize {
        let mut made = 0_usize;
        for fields in records.0 {
            let key = BranchKey::from_fields(fields).assured("every fixture key has a field");
            made += std::hint::black_box(&key).field_count();
        }
        made
    }

    /// Lowers the partition's limit to the branches it holds, so that every new key placed from
    /// now on first retires the least recently active branch.
    pub fn close_to_new_branches(&mut self) {
        let mut guard = self
            .service
            .owner
            .try_lock()
            .assured("only the measuring thread uses the partition");
        let owner = guard.as_mut().assured("the fixture owns its partition");
        owner.limit = Some(
            NonZeroUsize::new(owner.registry.len()).assured("a measured partition holds branches"),
        );
    }

    /// Places each key with the owner and shows the decision to this node's followers.
    pub fn place(&mut self, keys: NewKeys) -> Decisions {
        let mut guard = self
            .service
            .owner
            .try_lock()
            .assured("only the measuring thread uses the partition");
        let owner = guard.as_mut().assured("the fixture owns its partition");
        let mut decisions = Vec::with_capacity(keys.0.len());
        for key in keys.0 {
            self.accepted += 1;
            let key = owner
                .table
                .ordered(key)
                .assured("the fixture's schema declares its keys");
            let placed = owner.place(key, Timestamp::from_unix_nanos(self.accepted));
            if let Some(publication) = placed.publication {
                assert!(
                    self.service.publish(&publication, &FormerViews::default()),
                    "the owner's view misses no decision"
                );
                decisions.push(publication);
            }
        }
        Decisions(decisions)
    }

    /// Expires every branch but the `kept` most recently active ones, as one decision.
    pub fn expire_all_but(&mut self, kept: i64) -> Decisions {
        let mut guard = self
            .service
            .owner
            .try_lock()
            .assured("only the measuring thread uses the partition");
        let owner = guard.as_mut().assured("the fixture owns its partition");
        let lifetime = i64::try_from(owner.ttl.as_nanos()).assured("the fixture's TTL is one hour");
        // A branch is idle once its last activity lies a whole lifetime back.
        let now = Timestamp::from_unix_nanos(self.accepted - kept + lifetime);
        let mut decisions = Vec::new();
        let quiet = owner
            .quiet_branches(now)
            .into_iter()
            .map(|branch| AskedBranch {
                branch,
                answers: vec![NodeWork::UNKNOWN],
            })
            .collect();
        let (draining, drained) = owner.drain_idle_branches(now, quiet);
        if let Some(publication) = drained {
            assert!(
                self.service.publish(&publication, &FormerViews::default()),
                "the owner's view misses no decision"
            );
            decisions.push(publication);
        }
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
        if let Some(publication) = settled.removal {
            assert!(
                self.service.publish(&publication, &FormerViews::default()),
                "the owner's view misses no decision"
            );
            decisions.push(publication);
        }
        Decisions(decisions)
    }

    /// Applies the owner's decisions on the other node that follows the partition.
    pub fn follow(&self, decisions: Decisions) {
        let former = FormerViews::default();
        for publication in decisions.0 {
            assert!(
                self.follower.publish(&publication, &former),
                "the owner's decision continues the table its follower holds"
            );
        }
    }

    /// How many branches the view on the owner's node holds, once the other node holds as many.
    pub fn branches(&self) -> u64 {
        let own = self.service.view.load().len();
        assert_eq!(self.follower.view.load().len(), own);
        own.arch_into()
    }

    /// What `measure` finds retained by an owner's registry and table filled with the first
    /// `branches` keys, then by a follower's view of the same table.
    pub fn retained(
        keys: BranchTableKeys,
        branches: u64,
        mut measure: impl FnMut() -> i64,
    ) -> RetainedBranchTable {
        let mut owner = Self::owner(keys, branches.arch_into());
        let before = measure();
        for (index, number) in Self::arrivals(branches).enumerate() {
            let at = i64::try_from(index).assured("the fixture's branches fit i64");
            let key = owner
                .table
                .ordered(keys.key(number))
                .assured("the fixture's schema declares its keys");
            drop(owner.place(key, Timestamp::from_unix_nanos(at)));
        }
        let owned = measure() - before;
        let before = measure();
        let view = Self::fetched(keys, &owner);
        let followed = measure() - before;
        drop(view);
        RetainedBranchTable { owned, followed }
    }
}

/// The bytes one filled partition keeps allocated.
#[derive(Clone, Copy, Debug)]
pub struct RetainedBranchTable {
    /// By its owner: the registry, the published table and their keys.
    pub owned: i64,
    /// By each node that follows it: the view and its own keys.
    pub followed: i64,
}

fn greatest_common_divisor(mut left: u64, mut right: u64) -> u64 {
    while right != 0 {
        (left, right) = (right, left % right);
    }
    left
}
