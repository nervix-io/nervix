//! A peer's announcement racing the dials by its name, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The lost-wakeup invariants of the wait for an announced address and of the wait that
//!   ends a dial to an address the peer has left.
//! - **Depends on.** The production announcement, the production waits over it and the interconnect
//!   Shuttle runner.
//! - **Must not know.** Sockets, name resolution, or what a dial does with an address.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, net::SocketAddr};

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::ClusterNodeIncarnation;
use nervix_primitives::{sync::watch, task};

use super::{AnnouncedAddress, NameTrail, PeerAnnouncement};

/// An address of the peer. Each `host` is another one.
fn address(host: u8) -> SocketAddr {
    SocketAddr::from(([192, 0, 2, host], 47_395))
}

/// A peer announces its address while a dial by its name fails. Whichever comes first, and wherever
/// either lands between the slot's reads and its wait, the slot dials the address. A lost change
/// would leave the slot waiting forever, and Shuttle would report the deadlock.
fn an_announcement_racing_the_failure_of_the_name_is_dialled() {
    shuttle::future::block_on(async {
        let announcement = PeerAnnouncement::unknown();
        let trail = watch::Sender::new(NameTrail::Untested);
        let mut announced = AnnouncedAddress::new(announcement.follow(), trail.subscribe());
        let slot = task::spawn(async move { announced.wanted().await });
        let peer = task::spawn({
            let announcement = announcement.clone();
            async move { announcement.announce(address(1)) }
        });
        trail.send_replace(NameTrail::LedNowhere {
            dialled: BTreeSet::new(),
        });
        peer.await.assured("announcing an address never panics");
        assert_eq!(
            slot.await.assured("waiting for an address never panics"),
            address(1)
        );
    });
}

#[test]
fn shuttle_an_announcement_racing_the_failure_of_the_name_is_dialled() {
    check_random_and_pct(an_announcement_racing_the_failure_of_the_name_is_dialled);
}

/// A peer that moved announces its new address while a slot dials the earlier one and another
/// member still reports that one. The slot leaves the earlier address and dials the new one,
/// wherever the announcement lands: before the slot reads which address to dial, between that read
/// and its wait, or during the wait, and before or after the late report.
fn a_moved_peers_announcement_ends_the_dials_to_its_earlier_address() {
    shuttle::future::block_on(async {
        let announcement = PeerAnnouncement::unknown();
        let earlier_run = ClusterNodeIncarnation::new(1);
        announcement.report(earlier_run, address(1));
        let trail = watch::Sender::new(NameTrail::LedNowhere {
            dialled: BTreeSet::new(),
        });
        let mut announced = AnnouncedAddress::new(announcement.follow(), trail.subscribe());
        let slot = task::spawn(async move {
            loop {
                task::consume_budget().await;
                let dialled = announced.wanted().await;
                if dialled == address(2) {
                    return;
                }
                announced.moved_from(dialled).await;
            }
        });
        let peer = task::spawn({
            let announcement = announcement.clone();
            async move { announcement.announce(address(2)) }
        });
        announcement.report(earlier_run, address(1));
        peer.await.assured("announcing an address never panics");
        slot.await.assured("waiting for an address never panics");
    });
}

#[test]
fn shuttle_a_moved_peers_announcement_ends_the_dials_to_its_earlier_address() {
    check_random_and_pct(a_moved_peers_announcement_ends_the_dials_to_its_earlier_address);
}
