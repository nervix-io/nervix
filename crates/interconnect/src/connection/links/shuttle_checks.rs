//! A request or an envelope waiting to be sent again racing its member's link and membership,
//! explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The lost-wakeup and cleanup invariants of the published link, of the wait between
//!   two sends of a retried request, the dial that wait owes a replaced target included, and of an
//!   envelope's sends.
//! - **Depends on.** The production link owner, the production wait between two sends, the
//!   production sends of an envelope, the production membership waits and the interconnect
//!   Shuttle runner.
//! - **Must not know.** Sockets, connections or what a request asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, io};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    publication::ArcSwap,
    sync::{
        Arc, CancellationToken, StdArc,
        atomic::{AtomicBool, Ordering},
    },
};

use super::{MemberLink, MemberLinks};
use crate::{
    PoolClass, TransportError, TransportOptions,
    observation::TransportObservations,
    request::RequestState,
    retry::{EnvelopeSends, NextSend, RetryBackoff, RetryEnd, until_usable, wait_to_send_again},
};

const CLASS: PoolClass = PoolClass::Management;
/// A class the transport opens only for a request.
const REQUESTED: PoolClass = PoolClass::Bulk;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the check's node names are valid")
}

/// The dial of a class the transport connects ahead of any request.
fn dialed() {}

/// The one slot of `CLASS` a member's link is read from. A connection is stored in it before
/// its link is published, as the transport registers a connection before it publishes.
struct Slot {
    connected: AtomicBool,
}

impl Slot {
    fn read(&self, previous: MemberLink) -> MemberLink {
        let mut link = previous;
        link.set_usable(CLASS, self.connected.load(Ordering::SeqCst));
        link
    }
}

struct Fixture {
    links: Arc<MemberLinks>,
    slot: Arc<Slot>,
    member: ClusterNodeName,
}

impl Fixture {
    /// A member whose connection broke under a request that is waiting to be sent again.
    fn disconnected() -> Self {
        Self {
            links: Arc::new(MemberLinks::default()),
            slot: Arc::new(Slot {
                connected: AtomicBool::new(false),
            }),
            member: node("node-b"),
        }
    }

    /// Spawns the slot establishing a connection and publishing the member's link.
    fn connect(&self) -> nervix_primitives::task::JoinHandle<()> {
        let links = Arc::clone(&self.links);
        let slot = Arc::clone(&self.slot);
        let member = self.member.clone();
        nervix_primitives::task::spawn(async move {
            slot.connected.store(true, Ordering::SeqCst);
            links.publish(&member, Some(CLASS), |previous| slot.read(previous));
        })
    }
}

/// A request that failed while its member had no connection waits to be sent again, while a slot
/// establishes a connection and publishes the link. The connection may land before the waiter
/// subscribes, between its read and its wait, or during the wait: in every order the wait ends
/// with the request sent again over the new connection. A lost publication would leave the
/// waiter waiting forever, and Shuttle would report the deadlock.
fn a_connection_established_around_the_wait_sends_the_request_again() {
    shuttle::future::block_on(async {
        let fixture = Fixture::disconnected();
        let waiter = nervix_primitives::task::spawn({
            let links = Arc::clone(&fixture.links);
            let slot = Arc::clone(&fixture.slot);
            let member = fixture.member.clone();
            async move {
                let mut subscription =
                    links.subscribe(&member, || slot.read(MemberLink::default()));
                let sent = MemberLink::default();
                let options = TransportOptions::default();
                let mut backoff = RetryBackoff::new(&options);
                let next = wait_to_send_again(
                    &mut subscription,
                    &sent,
                    CLASS,
                    dialed,
                    &mut backoff,
                    &options,
                    std::future::pending(),
                )
                .await;
                assert_eq!(
                    next,
                    NextSend::Now,
                    "nothing ends these retries but the link's return"
                );
                assert!(
                    slot.connected.load(Ordering::SeqCst),
                    "the request was sent again before a connection was established"
                );
            }
        });
        let connection = fixture.connect();
        connection.await.assured("publishing a link never panics");
        waiter
            .await
            .assured("the waiter panics only on a violated invariant, which fails the check");
    });
}

#[test]
fn shuttle_a_connection_established_around_the_wait_sends_the_request_again() {
    check_random_and_pct(a_connection_established_around_the_wait_sends_the_request_again);
}

/// One target of a member: the connection of `CLASS` it dials by itself, and the slot of `REQUESTED`
/// it dials once it is asked to.
#[derive(Default)]
struct Target {
    ahead: AtomicBool,
    requested: AtomicBool,
    dialed: AtomicBool,
}

/// A member whose target can be replaced while its link is followed.
struct MovingMember {
    links: MemberLinks,
    name: ClusterNodeName,
    target: ArcSwap<Target>,
}

impl MovingMember {
    fn read(&self, previous: MemberLink) -> MemberLink {
        let target = self.target.load();
        let mut link = previous;
        link.set_usable(CLASS, target.ahead.load(Ordering::SeqCst));
        link.set_usable(REQUESTED, target.requested.load(Ordering::SeqCst));
        link
    }

    fn publish(&self, established: Option<PoolClass>) {
        self.links
            .publish(&self.name, established, |previous| self.read(previous));
    }

    /// Replaces the member's target, in the order the transport does: the target is published, then
    /// the member's link, and then the target connects the class it dials by itself.
    fn move_away(&self) {
        let target = StdArc::new(Target::default());
        self.target.store(StdArc::clone(&target));
        self.publish(None);
        target.ahead.store(true, Ordering::SeqCst);
        self.publish(Some(CLASS));
    }

    /// Dials the `REQUESTED` slot of the member's target unless it was dialed already, as the
    /// transport does: the slot claims its worker once.
    fn dial(member: &Arc<Self>) {
        let target = member.target.load_full();
        if target.dialed.swap(true, Ordering::SeqCst) {
            return;
        }
        let member = Arc::clone(member);
        drop(nervix_primitives::task::spawn(async move {
            target.requested.store(true, Ordering::SeqCst);
            member.publish(Some(REQUESTED));
        }));
    }
}

/// A request waits to be sent again while its member's target is replaced. The replaced target was
/// asked for the request's class, and none of its connections comes back. Nothing but the wait asks
/// the target that came. It may come before the wait reads the link, between that reading and the
/// dial, or while the request waits: in every order the wait dials it, and the request is sent again
/// over its connection. A dial that missed it would leave the request waiting forever, and Shuttle
/// would report the deadlock.
fn a_target_replaced_around_the_wait_is_dialed_for_the_request() {
    shuttle::future::block_on(async {
        let left = Target::default();
        left.dialed.store(true, Ordering::SeqCst);
        let member = Arc::new(MovingMember {
            links: MemberLinks::default(),
            name: node("node-b"),
            target: ArcSwap::from_pointee(left),
        });
        let waiter = nervix_primitives::task::spawn({
            let member = Arc::clone(&member);
            async move {
                let mut subscription = member
                    .links
                    .subscribe(&member.name, || member.read(MemberLink::default()));
                let options = TransportOptions::default();
                let mut backoff = RetryBackoff::new(&options);
                let next = wait_to_send_again(
                    &mut subscription,
                    &MemberLink::default(),
                    REQUESTED,
                    || MovingMember::dial(&member),
                    &mut backoff,
                    &options,
                    std::future::pending(),
                )
                .await;
                assert_eq!(
                    next,
                    NextSend::Now,
                    "nothing ends these retries but the link's return"
                );
                assert!(
                    member.target.load().requested.load(Ordering::SeqCst),
                    "the request was sent again before its member's target could carry it"
                );
            }
        });
        let replacement = nervix_primitives::task::spawn({
            let member = Arc::clone(&member);
            async move { member.move_away() }
        });
        replacement.await.assured("replacing a target never panics");
        waiter
            .await
            .assured("the waiter panics only on a violated invariant, which fails the check");
    });
}

#[test]
fn shuttle_a_target_replaced_around_the_wait_is_dialed_for_the_request() {
    check_random_and_pct(a_target_replaced_around_the_wait_is_dialed_for_the_request);
}

/// A request that requires its member live waits for the member's link, while membership drops
/// the member and a slot may establish a connection. The wait ends either way: sent again over
/// the connection, or ended because the member left, and never both lost.
fn a_member_leaving_ends_a_request_waiting_for_its_link() {
    shuttle::future::block_on(async {
        let fixture = Fixture::disconnected();
        let requests = Arc::new(RequestState::new(
            Arc::new(TransportObservations::default()),
        ));
        let local = node("node-a");
        requests.replace_live_nodes(&BTreeSet::from([local.clone(), fixture.member.clone()]));
        let waiter = nervix_primitives::task::spawn({
            let links = Arc::clone(&fixture.links);
            let slot = Arc::clone(&fixture.slot);
            let member = fixture.member.clone();
            let requests = Arc::clone(&requests);
            async move {
                let mut subscription =
                    links.subscribe(&member, || slot.read(MemberLink::default()));
                let options = TransportOptions::default();
                let mut backoff = RetryBackoff::new(&options);
                let member_left = async {
                    requests.target_left(&member).await;
                    RetryEnd::MemberLeft
                };
                let waited = wait_to_send_again(
                    &mut subscription,
                    &MemberLink::default(),
                    CLASS,
                    dialed,
                    &mut backoff,
                    &options,
                    member_left,
                )
                .await;
                match waited {
                    NextSend::Now => assert!(
                        slot.connected.load(Ordering::SeqCst),
                        "the request was sent again before a connection was established"
                    ),
                    NextSend::Ended(end) => {
                        assert_eq!(end, RetryEnd::MemberLeft);
                        assert!(
                            !requests.target_is_live(&member),
                            "the wait ended for a member membership still lists"
                        );
                    }
                }
            }
        });
        let membership = nervix_primitives::task::spawn({
            let requests = Arc::clone(&requests);
            async move {
                let returned = requests.replace_live_nodes(&BTreeSet::from([local]));
                assert!(returned.is_empty(), "a member leaving returns no member");
            }
        });
        let connection = fixture.connect();
        membership
            .await
            .assured("publishing membership never panics");
        connection.await.assured("publishing a link never panics");
        waiter
            .await
            .assured("the waiter panics only on a violated invariant, which fails the check");
    });
}

#[test]
fn shuttle_a_member_leaving_ends_a_request_waiting_for_its_link() {
    check_random_and_pct(a_member_leaving_ends_a_request_waiting_for_its_link);
}

/// A waiter for a member's link is cancelled while a slot publishes the link. Once the waiter has
/// ended, forgetting the links of members without a target leaves none: a cancelled waiter
/// leaves nothing behind, whichever of its end and the publication came first.
fn a_cancelled_waiter_leaves_no_link_behind() {
    shuttle::future::block_on(async {
        let fixture = Fixture::disconnected();
        let stop = CancellationToken::new();
        let waiter = nervix_primitives::task::spawn({
            let links = Arc::clone(&fixture.links);
            let slot = Arc::clone(&fixture.slot);
            let member = fixture.member.clone();
            let stop = stop.clone();
            async move {
                let mut subscription =
                    links.subscribe(&member, || slot.read(MemberLink::default()));
                nervix_primitives::select! {
                    _ = stop.cancelled() => {}
                    usable = until_usable(&mut subscription, CLASS, dialed) => {
                        assert!(usable, "the owner holds every publication a waiter reads");
                    }
                }
            }
        });
        let connection = fixture.connect();
        stop.cancel();
        waiter
            .await
            .assured("the waiter panics only on a violated invariant, which fails the check");
        connection.await.assured("publishing a link never panics");
        fixture.links.prune(|_| false);
        assert_eq!(
            fixture.links.published(),
            0,
            "an ended waiter left its member's link published"
        );
        let usable = fixture
            .links
            .subscribe(&fixture.member, || fixture.slot.read(MemberLink::default()))
            .borrow()
            .is_usable(CLASS);
        assert!(
            usable,
            "a later subscriber reads the connection the slot holds"
        );
    });
}

#[test]
fn shuttle_a_cancelled_waiter_leaves_no_link_behind() {
    check_random_and_pct(a_cancelled_waiter_leaves_no_link_behind);
}

fn reset() -> Report<TransportError> {
    Report::new(TransportError::Io(io::Error::from(
        io::ErrorKind::ConnectionReset,
    )))
}

/// An envelope whose connection broke under its first send follows its member's link only from
/// that failure on, while a slot establishes a connection. The connection may land before the
/// envelope subscribes, between its read and its wait, or during the wait: in every order the
/// envelope is sent again exactly once, over the new connection. A lost publication would leave
/// it waiting forever, and Shuttle would report the deadlock.
fn an_envelope_whose_connection_broke_goes_again_once_over_the_new_connection() {
    shuttle::future::block_on(async {
        let fixture = Fixture::disconnected();
        let sender = nervix_primitives::task::spawn({
            let links = Arc::clone(&fixture.links);
            let slot = Arc::clone(&fixture.slot);
            let member = fixture.member.clone();
            async move {
                let options = TransportOptions::default();
                let mut sends = 0_u32;
                EnvelopeSends {
                    node: &member,
                    envelope: "ack",
                    class: CLASS,
                    options: &options,
                }
                .until_delivered(
                    || links.subscribe(&member, || slot.read(MemberLink::default())),
                    std::future::pending(),
                    || {
                        sends = sends
                            .checked_add(1)
                            .assured("the check sends an envelope twice");
                        let first = sends == 1;
                        let connected = slot.connected.load(Ordering::SeqCst);
                        async move {
                            if first {
                                return Err(reset());
                            }
                            assert!(
                                connected,
                                "the envelope was sent again before a connection was established"
                            );
                            Ok(())
                        }
                    },
                )
                .await
                .assured("nothing ends these sends but the envelope's delivery");
                assert_eq!(sends, 2, "the envelope was sent again exactly once");
            }
        });
        let connection = fixture.connect();
        connection.await.assured("publishing a link never panics");
        sender
            .await
            .assured("the sender panics only on a violated invariant, which fails the check");
    });
}

#[test]
fn shuttle_an_envelope_whose_connection_broke_goes_again_once_over_the_new_connection() {
    check_random_and_pct(
        an_envelope_whose_connection_broke_goes_again_once_over_the_new_connection,
    );
}

/// An envelope whose first send failed is sent again over a connection a slot may establish, and
/// that send waits for as long as its connection lives, while membership drops the member. The
/// member's departure ends the sends whether it comes before the first send, while the envelope
/// waits for its link, or while the second send waits, and never for a member membership lists.
fn a_member_leaving_ends_an_envelope_sent_or_waiting_to_be_sent_again() {
    shuttle::future::block_on(async {
        let fixture = Fixture::disconnected();
        let requests = Arc::new(RequestState::new(
            Arc::new(TransportObservations::default()),
        ));
        let local = node("node-a");
        requests.replace_live_nodes(&BTreeSet::from([local.clone(), fixture.member.clone()]));
        let sender = nervix_primitives::task::spawn({
            let links = Arc::clone(&fixture.links);
            let slot = Arc::clone(&fixture.slot);
            let member = fixture.member.clone();
            let requests = Arc::clone(&requests);
            async move {
                let options = TransportOptions::default();
                let member_left = async {
                    requests.target_left(&member).await;
                    RetryEnd::MemberLeft
                };
                let mut sends = 0_u32;
                let delivered = EnvelopeSends {
                    node: &member,
                    envelope: "ack",
                    class: CLASS,
                    options: &options,
                }
                .until_delivered(
                    || links.subscribe(&member, || slot.read(MemberLink::default())),
                    member_left,
                    || {
                        sends = sends
                            .checked_add(1)
                            .assured("the check sends an envelope twice");
                        let first = sends == 1;
                        async move {
                            if first {
                                return Err(reset());
                            }
                            // A send that waits for its connection for as long as that
                            // connection lives.
                            std::future::pending().await
                        }
                    },
                )
                .await;
                let ended = delivered
                    .err()
                    .assured("only the member's departure ends these sends");
                assert_eq!(ended.end, RetryEnd::MemberLeft);
                assert!(
                    !requests.target_is_live(&member),
                    "the sends ended for a member membership still lists"
                );
            }
        });
        let membership = nervix_primitives::task::spawn({
            let requests = Arc::clone(&requests);
            async move {
                let returned = requests.replace_live_nodes(&BTreeSet::from([local]));
                assert!(returned.is_empty(), "a member leaving returns no member");
            }
        });
        let connection = fixture.connect();
        membership
            .await
            .assured("publishing membership never panics");
        connection.await.assured("publishing a link never panics");
        sender
            .await
            .assured("the sender panics only on a violated invariant, which fails the check");
    });
}

#[test]
fn shuttle_a_member_leaving_ends_an_envelope_sent_or_waiting_to_be_sent_again() {
    check_random_and_pct(a_member_leaving_ends_an_envelope_sent_or_waiting_to_be_sent_again);
}
