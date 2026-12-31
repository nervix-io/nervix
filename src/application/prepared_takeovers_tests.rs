//! When a unit is listed as being taken over, and whom a change of the list wakes.
//!
//! Layer: test harness.
//! - **Owns.** Rounds of preparations that begin and end beside a reader of the list.
//! - **Depends on.** The list of prepared takeovers alone.
//! - **Must not know.** How a server prepares a takeover, or what a reader does with the list.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_models::{ModelKind, Unit};

use super::*;
use crate::application::test_fixtures::{named, node_named, placement_member};

/// The one unit of the deduplicator `name`.
fn deduplicator(name: &str) -> NodeUnitRef {
    NodeUnitRef::new(
        placement_member(name, ModelKind::Deduplicator),
        Unit::SINGLE,
    )
}

/// The round `number` of the leader `node-1`.
fn round(number: u64) -> CoordinationIdentity {
    CoordinationIdentity::new(node_named("node-1"), 1, number)
}

#[test]
fn a_unit_is_listed_from_the_beginning_of_its_round_to_its_end() {
    let takeovers = PreparedTakeovers::default();
    let payments = named::<DomainName>("payments");
    let orders = named::<DomainName>("orders");
    let ledger = BTreeSet::from([deduplicator("ledger")]);
    let mut watch = takeovers.watch();
    assert_eq!(watch.units_of(&payments), BTreeSet::new());

    let begun = takeovers.begin(round(1), payments.clone(), ledger.clone());
    assert_eq!(watch.units_of(&payments), ledger);
    assert_eq!(
        watch.units_of(&orders),
        BTreeSet::new(),
        "a unit of another domain may have the same name"
    );
    assert_eq!(
        takeovers.watch().units_of(&payments),
        ledger,
        "a reader that comes later finds it too"
    );

    drop(begun);
    assert_eq!(watch.units_of(&payments), BTreeSet::new());
}

#[test]
fn the_end_of_one_round_leaves_the_units_of_another_listed() {
    let takeovers = PreparedTakeovers::default();
    let payments = named::<DomainName>("payments");
    let ledger = deduplicator("ledger");
    let totals = deduplicator("totals");
    let both = BTreeSet::from([ledger.clone(), totals]);
    let mut watch = takeovers.watch();

    let first = takeovers.begin(round(1), payments.clone(), both.clone());
    let second = takeovers.begin(round(2), payments.clone(), BTreeSet::from([ledger.clone()]));
    assert_eq!(watch.units_of(&payments), both);

    drop(first);
    assert_eq!(watch.units_of(&payments), BTreeSet::from([ledger]));
    drop(second);
    assert_eq!(watch.units_of(&payments), BTreeSet::new());
}

#[test]
fn a_reader_wakes_for_every_round_that_begins_or_ends_after_its_last_read() {
    let takeovers = PreparedTakeovers::default();
    let payments = named::<DomainName>("payments");
    let ledger = BTreeSet::from([deduplicator("ledger")]);
    let mut watch = takeovers.watch();
    watch.units_of(&payments);
    assert_eq!(watch.changed().now_or_never(), None, "nothing changed");

    let begun = takeovers.begin(round(1), payments.clone(), ledger);
    assert_eq!(watch.changed().now_or_never(), Some(()), "a round began");
    watch.units_of(&payments);
    assert_eq!(watch.changed().now_or_never(), None, "it was read since");

    drop(begun);
    assert_eq!(watch.changed().now_or_never(), Some(()), "the round ended");
}
