//! When the address announced for a peer is the one to dial beside its name.
//!
//! Layer: test harness.
//!
//! - **Owns.** Whose word about a peer's address counts, which failed dials by name give a slot an
//!   address to dial, and what ends a dial to it.
//! - **Depends on.** The production announcement and the production waits over it.
//! - **Must not know.** Sockets, name resolution, back-off, or who delivers an announcement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::net::SocketAddr;

use futures_util::FutureExt as _;
use nervix_primitives::sync::watch;

use super::{AnnouncedAddress, NameTrail, PeerAnnouncement};

/// A slot that follows what is announced for its peer and what its own dials by name lead to.
struct FollowingSlot {
    announcement: PeerAnnouncement,
    trail: watch::Sender<NameTrail>,
    announced: AnnouncedAddress,
}

impl FollowingSlot {
    fn new() -> Self {
        let announcement = PeerAnnouncement::unknown();
        let trail = watch::Sender::new(NameTrail::Untested);
        let announced = AnnouncedAddress::new(announcement.follow(), trail.subscribe());
        Self {
            announcement,
            trail,
            announced,
        }
    }

    /// A dial by name fails after it tried `dialled`.
    fn fail_by_name<const DIALLED: usize>(&self, dialled: [SocketAddr; DIALLED]) {
        self.trail.send_replace(NameTrail::LedNowhere {
            dialled: dialled.into(),
        });
    }

    /// The address to dial beside the name now, or `None` while the slot waits for one.
    fn wanted(&mut self) -> Option<SocketAddr> {
        self.announced.wanted().now_or_never()
    }

    /// Whether another address than `address` is announced by now.
    fn moved_from(&mut self, address: SocketAddr) -> bool {
        self.announced.moved_from(address).now_or_never().is_some()
    }
}

/// An address of the peer. Each `host` is another one.
fn address(host: u8) -> SocketAddr {
    SocketAddr::from(([192, 0, 2, host], 47_395))
}

#[nervix_primitives::test]
async fn an_announced_address_waits_until_a_dial_by_name_has_failed() {
    let mut slot = FollowingSlot::new();
    slot.announcement.announce(address(1));
    assert_eq!(slot.wanted(), None, "the name has the first dial");

    slot.fail_by_name([]);
    assert_eq!(slot.wanted(), Some(address(1)));
}

#[nervix_primitives::test]
async fn a_failed_name_waits_until_an_address_is_announced() {
    let mut slot = FollowingSlot::new();
    slot.fail_by_name([]);
    assert_eq!(slot.wanted(), None, "nobody said where else the peer is");

    slot.announcement.announce(address(1));
    assert_eq!(slot.wanted(), Some(address(1)));
}

#[nervix_primitives::test]
async fn an_address_the_dial_by_name_tried_is_not_dialled_a_second_time() {
    let mut slot = FollowingSlot::new();
    slot.announcement.announce(address(1));
    slot.fail_by_name([address(1), address(2)]);
    assert_eq!(slot.wanted(), None);

    slot.fail_by_name([address(2)]);
    assert_eq!(
        slot.wanted(),
        Some(address(1)),
        "the name no longer leads to the announced address"
    );
}

#[nervix_primitives::test]
async fn a_dial_ends_once_another_address_is_announced() {
    let mut slot = FollowingSlot::new();
    slot.announcement.announce(address(1));
    slot.fail_by_name([address(3)]);
    assert_eq!(slot.wanted(), Some(address(1)));

    slot.announcement.announce(address(1));
    assert!(
        !slot.moved_from(address(1)),
        "a repeated announcement changes nothing"
    );

    slot.announcement.announce(address(2));
    assert!(slot.moved_from(address(1)));
    assert_eq!(slot.wanted(), Some(address(2)));
}

#[nervix_primitives::test]
async fn a_name_that_leads_to_the_announced_address_ends_no_dial_under_way() {
    let mut slot = FollowingSlot::new();
    slot.announcement.announce(address(1));
    slot.fail_by_name([]);
    assert_eq!(slot.wanted(), Some(address(1)));

    slot.fail_by_name([address(1)]);
    assert!(
        !slot.moved_from(address(1)),
        "the peer may have refused the dial by name because this one arrived first"
    );
    assert_eq!(slot.wanted(), None, "the next dial is the name's again");
}

#[nervix_primitives::test]
async fn what_the_peer_says_itself_outranks_what_other_members_report() {
    let mut slot = FollowingSlot::new();
    slot.fail_by_name([]);
    slot.announcement.report(address(1));
    assert_eq!(slot.wanted(), Some(address(1)));
    slot.announcement.report(address(2));
    assert!(
        slot.moved_from(address(1)),
        "a later report replaces an earlier one"
    );

    slot.announcement.announce(address(3));
    assert_eq!(slot.wanted(), Some(address(3)));
    slot.announcement.report(address(2));
    assert!(
        !slot.moved_from(address(3)),
        "the other members may still report the address of an earlier run"
    );
    slot.announcement.announce(address(4));
    assert_eq!(slot.wanted(), Some(address(4)));
}

#[nervix_primitives::test]
async fn a_reported_address_the_peer_confirms_ends_no_dial_and_takes_no_other_report() {
    let mut slot = FollowingSlot::new();
    slot.fail_by_name([]);
    slot.announcement.report(address(1));
    assert_eq!(slot.wanted(), Some(address(1)));

    slot.announcement.announce(address(1));
    slot.announcement.report(address(2));
    assert!(!slot.moved_from(address(1)));
}

#[nervix_primitives::test]
async fn a_slot_whose_peer_was_retired_goes_on_waiting() {
    let FollowingSlot {
        announcement,
        trail,
        mut announced,
    } = FollowingSlot::new();
    announcement.announce(address(1));
    trail.send_replace(NameTrail::LedNowhere {
        dialled: [address(1)].into(),
    });
    drop(announcement);
    drop(trail);
    assert_eq!(announced.wanted().now_or_never(), None);
}
