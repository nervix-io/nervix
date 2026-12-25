//! The link this node holds to each member: whether a connection that can carry a new request of
//! each pool class exists, published per member for the requests that wait for it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One published link per member someone waits on, its publication at every
//!   connection a slot establishes or loses and at every change of the member's target, and a test
//!   transport's armed link breaks.
//! - **Depends on.** The transport's targets and the connections their slots hold.
//! - **Must not know.** Why a request is sent, or whether its peer lives: pings, health probes and
//!   membership alone decide that, and the link only reports the connections they govern.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use super::*;

/// What this node's connections to one member can carry now, as the transport publishes it.
///
/// It says nothing about whether the member's process is healthy, and it never changes a health
/// verdict, an availability view or a membership decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemberLink {
    classes: [ClassLink; PoolClass::COUNT],
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ClassLink {
    /// Whether one of the member's connections of the class can take a new request.
    usable: bool,
    /// How many connections of the class this node established to the member while the link was
    /// published.
    established: u64,
}

impl MemberLink {
    /// Whether a connection to the member that can carry a new request of `class` exists.
    pub fn is_usable(&self, class: PoolClass) -> bool {
        self.classes[class.index()].usable
    }

    /// Whether a connection of `class` to the member was established after `earlier` was read.
    pub fn established_since(&self, earlier: &Self, class: PoolClass) -> bool {
        self.classes[class.index()].established != earlier.classes[class.index()].established
    }

    /// Records whether a connection of `class` can carry a new request.
    pub(crate) fn set_usable(&mut self, class: PoolClass, usable: bool) {
        self.classes[class.index()].usable = usable;
    }

    fn count_established(&mut self, class: PoolClass) {
        let link = &mut self.classes[class.index()];
        link.established = link
            .established
            .checked_add(1)
            .assured("a process cannot establish u64::MAX connections to one member");
    }
}

/// The published link of each member someone waits on: one value per member, and no queue.
///
/// A waiter subscribes before it reads, so a publication between its read and its wait wakes it,
/// and the publications it has not read yet cost it one wake together.
#[derive(Default)]
pub(crate) struct MemberLinks {
    members: DashMap<ClusterNodeName, watch::Sender<MemberLink>, RandomState>,
}

impl MemberLinks {
    /// Subscribes to `node`'s link. When no one waits on it yet, `read` reads it from the slots,
    /// under the member's entry, so a connection that changes meanwhile either is in that reading
    /// or publishes to the entry once it exists. The subscription has seen the link it starts
    /// from.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter subscribes to its member's link once, when it starts to follow it"
        )
    )]
    pub(crate) fn subscribe(
        &self,
        node: &ClusterNodeName,
        read: impl FnOnce() -> MemberLink,
    ) -> watch::Receiver<MemberLink> {
        match self.members.entry(node.clone()) {
            Entry::Occupied(entry) => entry.get().subscribe(),
            Entry::Vacant(entry) => {
                let (publication, subscription) = watch::channel(read());
                entry.insert(publication);
                subscription
            }
        }
    }

    /// Publishes `node`'s link again after one of its connections or its target changed: `read`
    /// reads it from the slots, keeping the counts of the link it is given, and `established`
    /// names the class of a connection a slot has just established. A link no one waits on is
    /// not published, and a reading that changes nothing wakes no one.
    pub(crate) fn publish(
        &self,
        node: &ClusterNodeName,
        established: Option<PoolClass>,
        read: impl FnOnce(MemberLink) -> MemberLink,
    ) {
        let Some(publication) = self.members.get(node) else {
            return;
        };
        publication.send_if_modified(|link| {
            let mut next = read(*link);
            if let Some(class) = established {
                next.count_established(class);
            }
            let changed = next != *link;
            *link = next;
            changed
        });
    }

    /// Forgets the link of every member that `keep` does not keep and that no one waits on.
    pub(crate) fn prune(&self, mut keep: impl FnMut(&ClusterNodeName) -> bool) {
        self.members
            .retain(|node, publication| keep(node) || publication.receiver_count() > 0);
    }

    /// How many members' links are published, for the owner tests and the Shuttle checks.
    #[cfg(all(test, not(feature = "turmoil")))]
    pub(crate) fn published(&self) -> usize {
        self.members.len()
    }
}

impl SlotControl {
    /// Whether this slot holds a connection a new request can lease.
    fn carries_requests(&self) -> bool {
        if self.cancel.is_cancelled() {
            return false;
        }
        let connection = self.connection.load();
        match connection.as_ref() {
            Some(connection) => {
                !connection.closed.is_cancelled() && !connection.retiring.is_cancelled()
            }
            None => false,
        }
    }
}

impl TransportState {
    /// Subscribes to `node`'s link; the subscription starts from the link as it is now.
    pub(crate) fn subscribe_link(&self, node: &ClusterNodeName) -> watch::Receiver<MemberLink> {
        self.links
            .subscribe(node, || self.read_link(node, MemberLink::default()))
    }

    /// Publishes `node`'s link again after one of its connections or its target changed.
    /// `established` names the class of a connection a slot has just established.
    pub(super) fn publish_link(&self, node: &ClusterNodeName, established: Option<PoolClass>) {
        self.links
            .publish(node, established, |previous| self.read_link(node, previous));
    }

    /// `node`'s link as the slots of its target hold it now, with the counts of `previous`.
    fn read_link(&self, node: &ClusterNodeName, previous: MemberLink) -> MemberLink {
        let mut link = previous;
        let targets = self.targets.load();
        let target = targets.get(node);
        for class in PoolClass::ALL {
            let mut usable = false;
            if let Some(target) = target {
                for slot in target.slots(class) {
                    if slot.carries_requests() {
                        usable = true;
                        break;
                    }
                }
            }
            link.set_usable(class, usable);
        }
        link
    }

    /// Starts dialing the slots of `class` to `node` that only a request dials, so a wait for a
    /// link of that class can end.
    pub(crate) fn ensure_link_slots(&self, node: &ClusterNodeName, class: PoolClass) {
        let target = self.targets.load().get(node).cloned();
        if let Some(target) = target {
            self.ensure_class_slots(&target, class);
        }
    }

    /// Forgets the link of every member that has no target and that no one waits on.
    pub(super) fn prune_links(&self) {
        let targets = self.targets.load();
        self.links.prune(|node| targets.contains_key(node));
    }
}

/// The name a test transport's armed link break gives a record acknowledgement, which travels as
/// an envelope rather than as a typed request with a name of its own.
#[cfg(feature = "testing")]
pub(crate) const ACKNOWLEDGEMENT_LINK_BREAK: &str = "record_acknowledgement";

/// A test transport's armed link break: the next request of one kind to one node closes the
/// connection it leased before it is sent, as a link that breaks while the request is on its way.
#[cfg(feature = "testing")]
#[derive(Default)]
pub(crate) struct LinkFaults {
    armed: ArcSwapOption<ArmedLinkBreak>,
}

#[cfg(not(feature = "testing"))]
#[derive(Default)]
pub(crate) struct LinkFaults {}

#[cfg(feature = "testing")]
struct ArmedLinkBreak {
    node: ClusterNodeName,
    request: &'static str,
    /// Cancelled once the connection the request leased has closed.
    broken: CancellationToken,
}

#[cfg(feature = "testing")]
impl TransportState {
    /// Arms the next request named `request` to `node` to close the connection it leases before
    /// it is sent. A later arm replaces one that no request took yet.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one test transport, peer and request name",
            bound = "one fault arm per test call, consumed by one matching request",
            reason = "the test harness installs one bounded link break"
        )
    )]
    pub(crate) fn break_link_on_next_request_for_test(
        &self,
        node: ClusterNodeName,
        request: &'static str,
        broken: CancellationToken,
    ) {
        self._link_faults
            .armed
            .store(Some(StdArc::new(ArmedLinkBreak {
                node,
                request,
                broken,
            })));
    }

    /// Closes `lease`'s connection when the armed link break names `node` and `request`, and
    /// waits until it has closed, so the request finds its link broken.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one test transport, peer and request name",
            bound = "one armed break, taken by the first matching request",
            reason = "the test harness breaks one link a request holds"
        )
    )]
    pub(crate) async fn break_armed_link_for_test(
        &self,
        node: &ClusterNodeName,
        request: &'static str,
        lease: &StreamLease,
    ) {
        let armed = self._link_faults.armed.load_full();
        let Some(fault) = armed.as_ref() else {
            return;
        };
        if fault.node != *node || fault.request != request {
            return;
        }
        // Take exactly this arm, unless another request took it or a later arm replaced it first.
        let mut taken_this_arm = false;
        self._link_faults.armed.rcu(|current| {
            taken_this_arm = false;
            match current {
                Some(current) if StdArc::ptr_eq(current, fault) => {
                    taken_this_arm = true;
                    None
                }
                other => other.clone(),
            }
        });
        if !taken_this_arm {
            return;
        }
        lease.break_link_for_test().await;
        fault.broken.cancel();
    }
}

#[cfg(feature = "testing")]
impl StreamLease {
    /// Closes the leased connection, as a link that breaks does, and returns once it has closed.
    pub(super) async fn break_link_for_test(&self) {
        self.connection.cancel.cancel();
        self.connection.closed.cancelled().await;
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks;
