//! One pass over the branches that published tables hold, in the order of their keys.
//!
//! Layer: data plane.
//!
//! - **Owns.** Where a read stands among the branches of the tables it was given, and whether it
//!   also passes the ones that left a table's partition.
//! - **Depends on.** The published views of branch tables, what they note of the branches that left
//!   while the partition count changes, and the places between two keys.
//! - **Must not know.** What state a branch has, which of its rows a condition selects or who
//!   reads them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns one read's place among the branches of published tables"
    )
)]

use equivalent::Comparable;
use nervix_primitives::sync::StdArc;

use super::{
    super::{
        BranchKey,
        branch_key_order::{AfterKey, BranchSortKey, KeyRange},
    },
    BranchTableView,
};

/// One branch of a walk: its key, and what that key sorts by.
#[derive(Clone)]
pub(in crate::runtime) struct WalkedBranch {
    pub(in crate::runtime) sort_key: BranchSortKey,
    pub(in crate::runtime) key: BranchKey,
}

/// The branches of some published tables whose keys lie in one range, each once, in key order.
///
/// A walk keeps each table as it was when the walk began and one key of it. It finds the key that
/// follows in the table itself, so it lists no keys and holds nothing back while it waits.
#[derive(Clone)]
pub(in crate::runtime) struct BranchWalk {
    tables: Vec<WalkedTable>,
    keys: KeyRange,
    passed: PassedBranches,
}

/// Which of the branches that its tables tell of a walk passes.
#[derive(Clone, Copy)]
enum PassedBranches {
    /// The ones a table names.
    Named,
    /// Also the ones that left a table's partition and may go on in another one.
    NamedOrLeft,
}

#[derive(Clone)]
struct WalkedTable {
    view: StdArc<BranchTableView>,
    /// The table's first branch the walk has not passed, until none is left in the range.
    next: Option<WalkedBranch>,
}

impl BranchWalk {
    /// The branches that `views` name.
    pub(in crate::runtime) fn over(
        views: impl IntoIterator<Item = StdArc<BranchTableView>>,
        keys: KeyRange,
    ) -> Self {
        Self::passing(PassedBranches::Named, views, keys)
    }

    /// The branches that `views` tell of while the partition count changes: the ones they name, and
    /// the ones that left one of these partitions and may go on in another one. A node can hear
    /// that a branch left before it hears where the branch went. No table on the node names the
    /// branch then, although the node can still have its state.
    pub(in crate::runtime) fn across_change(
        views: impl IntoIterator<Item = StdArc<BranchTableView>>,
        keys: KeyRange,
    ) -> Self {
        Self::passing(PassedBranches::NamedOrLeft, views, keys)
    }

    fn passing(
        passed: PassedBranches,
        views: impl IntoIterator<Item = StdArc<BranchTableView>>,
        keys: KeyRange,
    ) -> Self {
        let mut tables = Vec::new();
        for view in views {
            let next = view.branch_following(keys.start(), &keys, passed);
            tables.push(WalkedTable { view, next });
        }
        Self {
            tables,
            keys,
            passed,
        }
    }
}

impl Iterator for BranchWalk {
    type Item = WalkedBranch;

    fn next(&mut self) -> Option<WalkedBranch> {
        let first = self
            .tables
            .iter()
            .filter_map(|table| table.next.as_ref())
            .min_by(|left, right| left.sort_key.cmp(&right.sort_key))?
            .clone();
        for table in &mut self.tables {
            let stands_there = table
                .next
                .as_ref()
                .is_some_and(|next| next.sort_key == first.sort_key);
            if stands_there {
                table.next = table.view.branch_following(
                    &AfterKey(&first.sort_key),
                    &self.keys,
                    self.passed,
                );
            }
        }
        Some(first)
    }
}

impl BranchTableView {
    /// The first branch after `place` of those this table tells of and a walk passes, when it still
    /// lies in `keys`.
    fn branch_following(
        &self,
        place: &impl Comparable<BranchSortKey>,
        keys: &KeyRange,
        passed: PassedBranches,
    ) -> Option<WalkedBranch> {
        let named = self.branches.following(place);
        let left = match (passed, &self.departures) {
            (PassedBranches::NamedOrLeft, Some(departures)) => departures.following(place),
            (PassedBranches::NamedOrLeft, None) | (PassedBranches::Named, _) => None,
        };
        // A table can name a later branch of a key whose earlier one left. The key is passed once.
        let (sort_key, key) = match (named, left) {
            (Some(named), Some(left)) if left.0 < named.0 => left,
            (Some(named), _) => named,
            (None, left) => left?,
        };
        if !keys.reaches(sort_key) {
            return None;
        }
        Some(WalkedBranch {
            sort_key: sort_key.clone(),
            key: key.clone(),
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::ops::Bound;

    use nervix_interconnect::{BranchDecisionKind, BranchTableEntryWire, BranchTableStanding};
    use nervix_models::{
        ClusterNodeName, FieldName, ParseAsType, PartitionEpochNumber, SchemaField, Unit,
    };

    use super::{
        super::{tenant_order, tests::tenant, transition_tests::inherited},
        *,
    };
    use crate::{
        runtime::{
            RelayPartitioning, Runtime,
            branch_key_order::{BranchKeyOrder, KeyEdge},
            partition_claims::UnitPartitionTransition,
            test_fixtures::{domain, named},
        },
        runtime_schema::RuntimeValue,
    };

    /// The order of keys of two fields, `tenant` before `area`, whose names sort the other way.
    fn order() -> BranchKeyOrder {
        let field = |name: &str, ty: ParseAsType| SchemaField {
            name: FieldName::parse(name).expect("a valid test field"),
            ty,
            optional: false,
            sensitive: false,
        };
        BranchKeyOrder::of(&[
            field("tenant", ParseAsType::String),
            field("area", ParseAsType::U32),
        ])
    }

    fn key((tenant, area): (&str, u32)) -> BranchKey {
        let named = |name: &str| FieldName::parse(name).expect("a valid test field");
        BranchKey::from_fields([
            (named("tenant"), RuntimeValue::String(tenant.to_owned())),
            (named("area"), RuntimeValue::U32(area)),
        ])
        .expect("two fields form a branch key")
    }

    fn table<'a>(keys: impl IntoIterator<Item = (&'a str, u32)>) -> StdArc<BranchTableView> {
        let entries = keys
            .into_iter()
            .map(|fields| BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key(fields))),
                incarnation: 1,
                standing: BranchTableStanding::Living,
                wasm: nervix_models::BranchWasmStates::none(),
            })
            .collect();
        let owner = ClusterNodeName::parse("node-1").expect("a valid test node");
        StdArc::new(BranchTableView::of_ordered_test_table(
            order(),
            owner,
            entries,
        ))
    }

    fn whole() -> KeyRange {
        order()
            .range(&[], Bound::Unbounded, Bound::Unbounded)
            .expect("a range without values names every key")
    }

    #[test]
    fn a_walk_passes_the_keys_of_all_its_tables_once_in_their_order() {
        let first = table([("beta", 1), ("acme", 2), ("acme", 10)]);
        let second = table([("acme", 9), ("acme", 10), ("carol", 1)]);
        assert_eq!(
            passed(BranchWalk::over([first, second, table([])], whole())),
            [
                ("acme", 2),
                ("acme", 9),
                ("acme", 10),
                ("beta", 1),
                ("carol", 1)
            ]
            .map(key)
        );
        assert!(BranchWalk::over([], whole()).next().is_none());
    }

    #[test]
    fn a_walk_begins_and_ends_with_its_range() {
        let view = table([
            ("acme", 1),
            ("acme", 2),
            ("acme", 3),
            ("acme", 4),
            ("beta", 2),
        ]);
        let acme = RuntimeValue::String("acme".to_owned());
        let (low, high) = (RuntimeValue::U32(2), RuntimeValue::U32(3));
        let range = order()
            .range(&[acme], Bound::Included(&low), Bound::Included(&high))
            .expect("the values are of the key's fields");
        assert_eq!(
            passed(BranchWalk::over([view.clone()], range.clone())),
            [("acme", 2), ("acme", 3)].map(key)
        );
        // A place inside the range, whether or not the table still holds a key there.
        let position = order()
            .position(&key(("acme", 2)))
            .expect("the key is of the schema");
        for (table, edge, left) in [
            (&view, KeyEdge::after(&position), vec![("acme", 3)]),
            (
                &view,
                KeyEdge::before(&position),
                vec![("acme", 2), ("acme", 3)],
            ),
            (
                &self::table([("acme", 1), ("acme", 3)]),
                KeyEdge::before(&position),
                vec![("acme", 3)],
            ),
        ] {
            let walk = BranchWalk::over([table.clone()], range.clone().starting_at(edge));
            let left = left.into_iter().map(key).collect::<Vec<_>>();
            assert_eq!(passed(walk), left);
        }
    }

    /// The keys that `walk` passes.
    fn passed(walk: BranchWalk) -> Vec<BranchKey> {
        walk.map(|branch| branch.key).collect()
    }

    /// While the partition count changes, a node can hear that a branch left its partition before
    /// it hears where the branch went. A walk that covers the change passes such a branch in its
    /// place, and once, whatever else tells of its key: another partition's table, or a later branch
    /// that the same partition began for it. A walk of the branches the tables name leaves it out.
    #[nervix_primitives::test]
    async fn a_walk_across_a_change_also_passes_the_branches_that_left() {
        let runtime = Runtime::default();
        let transition = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST,
            current: RelayPartitioning::of_partitions(inherited(4)),
            previous: RelayPartitioning::of_partitions(inherited(2)),
            holding: Default::default(),
            unit: Unit::partition(0),
        };
        let install = |unit, names: &[&str]| {
            let partition = runtime.install_test_branch_partition(
                &domain("default"),
                &named("by_tenant"),
                unit,
                named("node-2"),
                names.iter().map(|name| (tenant(name), 1)),
            );
            partition.enter_transition(&runtime, &transition);
            partition
        };
        let former = install(Unit::partition(0), &["acme", "beta", "carol", "delta"]);
        let next = install(Unit::partition(2), &["beta", "ceta"]);
        for (version, name) in [(2, "beta"), (3, "carol"), (4, "delta")] {
            former.give_away(version, &tenant(name), 1);
        }
        former.publish(5, [(tenant("carol"), 2, BranchDecisionKind::Create)]);
        let views = [&former, &next].map(|partition| partition.service.view.load_full());
        let every_key = || {
            tenant_order()
                .range(&[], Bound::Unbounded, Bound::Unbounded)
                .expect("a range without values names every key")
        };
        let keys = |names: &[&str]| names.iter().copied().map(tenant).collect::<Vec<_>>();

        assert_eq!(
            passed(BranchWalk::over(views.clone(), every_key())),
            keys(&["acme", "beta", "carol", "ceta"])
        );
        assert_eq!(
            passed(BranchWalk::across_change(views.clone(), every_key())),
            keys(&["acme", "beta", "carol", "ceta", "delta"])
        );
        let position = tenant_order()
            .position(&tenant("beta"))
            .expect("a tenant is the whole key");
        let behind = every_key().starting_at(KeyEdge::after(&position));
        assert_eq!(
            passed(BranchWalk::across_change(views.clone(), behind)),
            keys(&["carol", "ceta", "delta"])
        );

        former.leave_transition();
        next.leave_transition();
        let views = [&former, &next].map(|partition| partition.service.view.load_full());
        assert_eq!(
            passed(BranchWalk::across_change(views, every_key())),
            keys(&["acme", "beta", "carol", "ceta"]),
            "after the change a branch that left its partition has ended"
        );
    }

    #[test]
    fn a_walk_reads_its_tables_as_they_were_when_it_began() {
        let view = table([("acme", 1), ("acme", 2)]);
        let mut walk = BranchWalk::over([view.clone()], whole());
        let first = walk.next().expect("the table holds two branches");
        assert_eq!(first.key, key(("acme", 1)));
        // A copy of a walk goes on by itself from where the walk stood.
        let copy = walk.clone();
        assert_eq!(walk.next().map(|branch| branch.key), Some(key(("acme", 2))));
        assert!(walk.next().is_none());
        assert_eq!(passed(copy).len(), 1);
    }
}
