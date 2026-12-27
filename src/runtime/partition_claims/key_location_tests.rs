//! Which copies of a key a lookup finds, and in which order they are forgotten.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a lookup orders a key's copies from the newest to the oldest,
//!   ranks same-epoch copies by standing (`Claimed > Begun > Retained`) with a deterministic unit
//!   tie-breaker, and forgets older copies first.
//! - **Depends on.** One node that runs every unit of a processor whose topic grew three times.
//! - **Must not know.** How a claimant takes a key over, or how a request travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_models::{
    DomainNodeUnitRef, InheritedCopyStanding, ModelKind, ModelName, ParametrizerName,
    ParametrizerPartitionEpoch, ResolvedParametrizerPartitions,
};
use nervix_primitives::sync::Arc;
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    RelayPartitioning,
    partition_holdings::HoldingsTracker,
    test_fixtures::{
        domain, inherited_tenant_key, install_test_domain_revision, named, place_test_units,
        test_execution_revision,
    },
};

/// Whoever looks for a key while its copies are forgotten one by one finds the newest one as
/// long as an outdated one is left. The claimant keeps its own, whichever it was.
#[test]
fn a_keys_copies_are_forgotten_from_the_oldest_to_the_newest() {
    let [newest, older, oldest, claimant] = [1, 2, 3, 5].map(Unit::partition);
    let copies = LocatedKey {
        holder: newest,
        outdated: vec![older, oldest],
    };
    assert_eq!(
        copies.clone().into_forget_order(claimant),
        vec![oldest, older, newest]
    );
    assert_eq!(
        copies.clone().into_forget_order(older),
        vec![oldest, newest]
    );
    assert_eq!(
        copies.clone().into_forget_order(newest),
        vec![oldest, older]
    );

    let left = copies
        .without_newest()
        .assured("two older copies are left once the newest is gone");
    assert_eq!(left.holder, older);
    assert_eq!(left.outdated, vec![oldest]);
    assert_eq!(LocatedKey::only_in(newest).without_newest(), None);
}

/// A processor on one node whose topic grew three times, so its parametrizer is in its fourth
/// epoch, with eight partitions.
struct GrownTopic {
    runtime: Runtime,
    domain: DomainName,
    processor: NodeRef,
    /// The transition of the unit that looks for keys.
    transition: UnitPartitionTransition,
    /// What each unit has, for as long as it takes part in the transition.
    _holdings: Vec<HoldingsTracker>,
}

impl GrownTopic {
    /// Each of `copies` says which partition has a copy of `acme`, in which epoch a record placed
    /// the key there, and what standing that copy holds in that epoch.
    fn with_copies_of_acme(copies: &[(u32, PartitionEpochNumber, InheritedCopyStanding)]) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        crate::runtime::install_unpaced_test_domain(&runtime, &domain);
        let [first, second, third, fourth] = [
            nonzero!(2u16),
            nonzero!(4u16),
            nonzero!(6u16),
            nonzero!(8u16),
        ]
        .map(ResolvedParametrizerPartitions::Inherited);
        let mut epoch = ParametrizerPartitionEpoch::changed(None, first, second);
        for (from, to) in [(second, third), (third, fourth)] {
            epoch = ParametrizerPartitionEpoch::changed(Some(&epoch), from, to);
        }
        let processor = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("unique"));
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut revision, &processor, fourth.units(), &named("node-1"));
        let parametrizer = named::<ParametrizerName>("by_tenant");
        Arc::get_mut(&mut revision)
            .assured("the revision was built here and is not shared yet")
            .partition_epochs
            .insert(parametrizer.clone(), epoch.clone());
        install_test_domain_revision(&runtime, &domain, revision, Default::default());

        let transition = |unit| UnitPartitionTransition {
            parametrizer: parametrizer.clone(),
            epoch: epoch.number,
            current: RelayPartitioning::of_partitions(fourth),
            previous: RelayPartitioning::of_partitions(third),
            holding: Default::default(),
            unit,
        };
        let mut holdings = Vec::new();
        for unit in fourth.units() {
            let mut held = Vec::new();
            for (partition, placed_in, standing) in copies {
                if unit == Unit::partition(*partition) {
                    held.push((
                        Some(inherited_tenant_key("acme", *partition, *placed_in)),
                        *standing,
                    ));
                }
            }
            let unit_ref = DomainNodeUnitRef::new(processor.clone().in_domain(&domain), unit);
            holdings.push(HoldingsTracker::begin(
                &runtime,
                unit_ref,
                &transition(unit),
                held,
            ));
        }
        Self {
            transition: transition(Unit::partition(7)),
            runtime,
            domain,
            processor,
            _holdings: holdings,
        }
    }

    /// Where partition 7 finds the copies of the tenant `name`.
    async fn locate(
        &self,
        name: &str,
    ) -> error_stack::Result<Option<LocatedKey>, PartitionClaimError> {
        let key = inherited_tenant_key(name, 7, self.transition.epoch);
        self.runtime
            .locate_partition_key(&self.domain, &self.processor, &self.transition, &key)
            .await
    }
}

/// A key that moved each time its topic grew can have a copy in every unit it was in. The epoch
/// in which a record placed the key in a unit tells how new that unit's copy is, whatever order
/// the units answer in, and a newer epoch always outranks a higher standing from an earlier epoch.
#[nervix_primitives::test]
async fn a_lookup_names_a_keys_copies_from_the_newest_to_the_oldest() {
    let first = PartitionEpochNumber::FIRST;
    let second = first.next();
    let third = second.next();
    let topic = GrownTopic::with_copies_of_acme(&[
        (0, first, InheritedCopyStanding::Claimed),
        (1, third, InheritedCopyStanding::Retained),
        (2, second, InheritedCopyStanding::Claimed),
    ]);
    assert_eq!(
        topic
            .locate("acme")
            .await
            .expect("every unit says what it has"),
        Some(LocatedKey {
            holder: Unit::partition(1),
            outdated: vec![Unit::partition(2), Unit::partition(0)],
        })
    );
    assert_eq!(
        topic
            .locate("nobody")
            .await
            .expect("every unit says what it has"),
        None
    );
}

/// Within one epoch, copies rank `Claimed > Begun > Retained` regardless of partition number, so
/// after a second growth a third partition always continues from the new-partitioning branch of the
/// first growth:
/// - Case A: the partition that claimed the branch in epoch 2 outranks the former partition that
///   began a fresh branch in epoch 2.
/// - Case B: the partition that began a fresh branch in epoch 2 outranks the former partition that
///   retained its epoch-1 branch in place.
#[nervix_primitives::test]
async fn a_lookup_ranks_same_epoch_copies_by_standing() {
    let first = PartitionEpochNumber::FIRST;
    let second = first.next();

    // Case A: Claimed in lower-numbered partition 1 still beats Begun in higher-numbered partition 5.
    let case_a = GrownTopic::with_copies_of_acme(&[
        (0, first, InheritedCopyStanding::Begun),
        (1, second, InheritedCopyStanding::Claimed),
        (5, second, InheritedCopyStanding::Begun),
    ]);
    assert_eq!(
        case_a
            .locate("acme")
            .await
            .expect("same-epoch Claimed beats Begun"),
        Some(LocatedKey {
            holder: Unit::partition(1),
            outdated: vec![Unit::partition(5), Unit::partition(0)],
        })
    );

    // Case B: Begun in lower-numbered partition 2 still beats Retained in higher-numbered partition 5.
    let case_b = GrownTopic::with_copies_of_acme(&[
        (2, second, InheritedCopyStanding::Begun),
        (5, second, InheritedCopyStanding::Retained),
    ]);
    assert_eq!(
        case_b
            .locate("acme")
            .await
            .expect("same-epoch Begun beats Retained"),
        Some(LocatedKey {
            holder: Unit::partition(2),
            outdated: vec![Unit::partition(5)],
        })
    );

    // All three standings in the same epoch order Claimed > Begun > Retained.
    let all_three = GrownTopic::with_copies_of_acme(&[
        (5, second, InheritedCopyStanding::Retained),
        (1, second, InheritedCopyStanding::Claimed),
        (3, second, InheritedCopyStanding::Begun),
    ]);
    assert_eq!(
        all_three
            .locate("acme")
            .await
            .expect("three same-epoch standings have a strict order"),
        Some(LocatedKey {
            holder: Unit::partition(1),
            outdated: vec![Unit::partition(3), Unit::partition(5)],
        })
    );
}

/// Two copies in the same epoch with identical standing break ties deterministically by unit
/// identity (higher unit wins) rather than failing the lookup.
#[nervix_primitives::test]
async fn a_lookup_breaks_equal_epoch_and_standing_ties_deterministically_by_unit() {
    let first = PartitionEpochNumber::FIRST;
    let second = first.next();
    let topic = GrownTopic::with_copies_of_acme(&[
        (0, first, InheritedCopyStanding::Begun),
        (1, second, InheritedCopyStanding::Begun),
        (4, second, InheritedCopyStanding::Begun),
    ]);
    assert_eq!(
        topic
            .locate("acme")
            .await
            .expect("equal epoch and standing resolve deterministically"),
        Some(LocatedKey {
            holder: Unit::partition(4),
            outdated: vec![Unit::partition(1), Unit::partition(0)],
        })
    );
}
