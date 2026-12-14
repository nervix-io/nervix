//! Owner checks of the published link to each member.
//!
//! Layer: test harness.
//!
//! - **Owns.** The subscription, publication, coalescing and forgetting contracts of the link
//!   owner.
//! - **Depends on.** The production link owner.
//! - **Must not know.** Sockets, connections or what a request asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::ClusterNodeName;

use super::{MemberLink, MemberLinks};
use crate::PoolClass;

const CLASS: PoolClass = PoolClass::Management;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test's node names are valid")
}

/// `previous` with `CLASS` usable or not, as a slot reading gives it.
fn read(previous: MemberLink, usable: bool) -> MemberLink {
    let mut link = previous;
    link.set_usable(CLASS, usable);
    link
}

#[nervix_primitives::test]
async fn a_subscription_starts_from_the_link_the_slots_hold_and_has_seen_it() {
    let links = MemberLinks::default();
    let subscription = links.subscribe(&node("node-b"), || read(MemberLink::default(), true));

    assert!(subscription.borrow().is_usable(CLASS));
    assert!(!subscription.borrow().is_usable(PoolClass::Bulk));
    assert!(
        !subscription
            .has_changed()
            .assured("the owner holds the publication"),
        "a new subscription has seen the link it starts from"
    );
}

#[nervix_primitives::test]
async fn a_burst_of_publications_costs_a_waiter_one_wake_and_ends_on_the_last() {
    let links = MemberLinks::default();
    let member = node("node-b");
    let mut subscription = links.subscribe(&member, || read(MemberLink::default(), false));
    let sent = *subscription.borrow_and_update();

    links.publish(&member, Some(CLASS), |previous| read(previous, true));
    links.publish(&member, None, |previous| read(previous, false));
    links.publish(&member, Some(CLASS), |previous| read(previous, true));

    subscription
        .changed()
        .await
        .assured("the owner holds the publication");
    let current = *subscription.borrow_and_update();
    assert!(current.is_usable(CLASS));
    assert!(current.established_since(&sent, CLASS));
    assert!(
        !subscription
            .has_changed()
            .assured("the owner holds the publication"),
        "three publications before the waiter read cost it one wake"
    );
}

#[nervix_primitives::test]
async fn a_reading_that_changes_nothing_wakes_no_one() {
    let links = MemberLinks::default();
    let member = node("node-b");
    let subscription = links.subscribe(&member, || read(MemberLink::default(), true));

    links.publish(&member, None, |previous| read(previous, true));

    assert!(
        !subscription
            .has_changed()
            .assured("the owner holds the publication")
    );
}

#[nervix_primitives::test]
async fn a_connection_established_beside_a_usable_one_counts_as_new() {
    let links = MemberLinks::default();
    let member = node("node-b");
    let mut subscription = links.subscribe(&member, || read(MemberLink::default(), true));
    let sent = *subscription.borrow_and_update();

    links.publish(&member, Some(CLASS), |previous| read(previous, true));

    let current = *subscription.borrow_and_update();
    assert!(current.established_since(&sent, CLASS));
    assert!(!current.established_since(&sent, PoolClass::Relay));
}

#[nervix_primitives::test]
async fn a_link_no_one_waits_on_is_neither_published_nor_kept() {
    let links = MemberLinks::default();
    let member = node("node-b");

    links.publish(&member, Some(CLASS), |previous| read(previous, true));
    assert_eq!(links.published(), 0, "a publication creates no link");

    let subscription = links.subscribe(&member, || read(MemberLink::default(), true));
    links.prune(|_| false);
    assert_eq!(links.published(), 1, "a link someone waits on stays");

    drop(subscription);
    links.prune(|kept| kept == &member);
    assert_eq!(
        links.published(),
        1,
        "the link of a member with a target stays"
    );

    links.prune(|_| false);
    assert_eq!(
        links.published(),
        0,
        "a cancelled waiter leaves nothing behind"
    );
}
