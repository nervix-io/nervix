//! Receiver attachments to one node's installed clock authorities.
//!
//! Layer: control plane.
//! - **Owns.** Per-domain attachment lifetimes, revision fences, the requests kept until this
//!   authority installs the revision they name or runs the clock they address, and producer
//!   notifications.
//! - **Depends on.** Typed clock requests, committed authority specifications, membership and the
//!   receiver runs the interconnect's connections bound.
//! - **Must not know.** Gossip keys, graph preparation, sockets or record processing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns receiver-opened clock delivery lifetimes"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use ahash::HashMap;
use meticulous::ResultExt as _;
use nervix_interconnect::{DomainClockAttachReceipt, DomainClockAttachRequest};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName, DomainName};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, CancellationToken, StdArc, watch},
};

use super::DomainClockTaskSpec;

#[derive(Clone)]
pub(super) struct DomainClockAttachmentTarget {
    pub identity: ClusterNodeIdentity,
    pub revision: u64,
    pub peer_process_epoch: u64,
    pub lifetime: CancellationToken,
}

struct AttachedClock {
    spec: DomainClockTaskSpec,
    minimum_revision: u64,
    targets: BTreeMap<ClusterNodeName, DomainClockAttachmentTarget>,
    observation: ObservationPhase,
}

/// Whether the producer is reading membership and receiver runs for an observation, and whether
/// an attachment arrived during that read.
enum ObservationPhase {
    Idle,
    Reading,
    Invalidated,
}

impl AttachedClock {
    fn invalidate_observation(&mut self) -> bool {
        match self.observation {
            ObservationPhase::Reading => {
                self.observation = ObservationPhase::Invalidated;
                true
            }
            ObservationPhase::Idle | ObservationPhase::Invalidated => false,
        }
    }

    fn end(&self) {
        for target in self.targets.values() {
            target.lifetime.cancel();
        }
    }

    /// Evaluates `request`, sent by the receiver run with process epoch `peer_process_epoch`,
    /// against this installed clock, and records it as a target when it is accepted. Answers
    /// `None` when this is not the clock the request addressed, and otherwise the receipt and
    /// whether the producer must be woken.
    fn admit(
        &mut self,
        request: &DomainClockAttachRequest,
        peer_process_epoch: u64,
    ) -> Option<(DomainClockAttachReceipt, bool)> {
        use DomainClockAttachReceipt as Receipt;

        if !self.spec.addresses(request) {
            return None;
        }
        let previous = self.targets.get(request.target.node_id());
        if previous
            .is_some_and(|target| target.identity.incarnation() > request.target.incarnation())
        {
            return Some((Receipt::SupersededTarget, false));
        }
        if request.installed_revision < self.minimum_revision
            || previous.is_some_and(|target| {
                target.identity == request.target && request.installed_revision < target.revision
            })
        {
            return Some((Receipt::StaleRevision, false));
        }
        if let Some(previous) = previous {
            if previous.identity == request.target
                && previous.revision == request.installed_revision
                && previous.peer_process_epoch == peer_process_epoch
            {
                // A repeated acceptance must invalidate a snapshot being read, even though it
                // keeps this exact target and lifetime. Further duplicates need no wake.
                return Some((Receipt::Accepted, self.invalidate_observation()));
            }
            // End the preceding lifetime before publishing its replacement.
            previous.lifetime.cancel();
        }
        self.targets.insert(
            request.target.node_id().clone(),
            DomainClockAttachmentTarget {
                identity: request.target.clone(),
                revision: request.installed_revision,
                peer_process_epoch,
                lifetime: CancellationToken::new(),
            },
        );
        self.invalidate_observation();
        Some((Receipt::Accepted, true))
    }
}

#[derive(Clone)]
struct DomainClockAttachmentSlot {
    state: watch::Sender<Option<AttachedClock>>,
}

impl DomainClockAttachmentSlot {
    fn end(&self) {
        self.state.send_modify(|state| {
            if let Some(clock) = state.take() {
                clock.end();
            }
        });
    }

    /// Evaluates `request` against this slot's clock as [`AttachedClock::admit`] does, waking the
    /// producer when the clock's targets changed.
    fn admit(
        &self,
        request: &DomainClockAttachRequest,
        peer_process_epoch: u64,
    ) -> Option<DomainClockAttachReceipt> {
        let mut receipt = None;
        self.state.send_if_modified(|state| {
            let Some(clock) = state else {
                return false;
            };
            let Some((admitted, wake)) = clock.admit(request, peer_process_epoch) else {
                return false;
            };
            receipt = Some(admitted);
            wake
        });
        receipt
    }
}

impl DomainClockTaskSpec {
    /// Whether `request` addresses this clock: its generation, authority revision and authority.
    fn addresses(&self, request: &DomainClockAttachRequest) -> bool {
        self.generation == request.generation
            && self.authority_revision == request.authority_revision
            && self.authority == request.authority
    }
}

/// A request kept until this authority installs the revision it names, or the clock it addresses,
/// with the receiver run that sent it.
struct Registration {
    request: DomainClockAttachRequest,
    peer_process_epoch: u64,
}

/// What this authority last installed its clocks for, and the requests that name a later revision
/// or a clock it does not run yet.
#[derive(Default)]
struct Registrations {
    /// The committed runtime revision this authority last installed its clocks for, once it did.
    installed: Option<u64>,
    /// The clocks committed to this authority at that revision that it does not run yet, by
    /// domain: its runtime has not installed their assignment, or a retiring producer still runs.
    waiting: BTreeMap<DomainName, DomainClockTaskSpec>,
    /// At most one request per domain and receiver node: a newer request of the node replaces it.
    kept: BTreeMap<DomainName, BTreeMap<ClusterNodeName, Registration>>,
}

impl Registrations {
    /// Answers `request` from the receiver run with process epoch `peer_process_epoch`: accepts
    /// it into the installed clock it addresses, refuses it for good, or keeps it when it names a
    /// revision this authority has not installed yet or a clock it does not run yet.
    fn decide(
        &mut self,
        domains: &BTreeMap<DomainName, DomainClockAttachmentSlot>,
        request: &DomainClockAttachRequest,
        peer_process_epoch: u64,
    ) -> DomainClockAttachReceipt {
        use DomainClockAttachReceipt as Receipt;

        let node = request.target.node_id();
        if let Some(kept) = self
            .kept
            .get(&request.domain_id)
            .and_then(|kept| kept.get(node))
        {
            if kept.request.target.incarnation() > request.target.incarnation() {
                return Receipt::SupersededTarget;
            }
            if kept.request.target == request.target
                && request.installed_revision < kept.request.installed_revision
            {
                return Receipt::StaleRevision;
            }
        }
        // This request is the node's newest for the domain, whatever it is answered.
        self.withdraw(&request.domain_id, node);
        if let Some(receipt) = domains
            .get(&request.domain_id)
            .and_then(|slot| slot.admit(request, peer_process_epoch))
        {
            return receipt;
        }
        let waits_for_its_clock = self
            .waiting
            .get(&request.domain_id)
            .is_some_and(|spec| spec.addresses(request));
        if !waits_for_its_clock
            && self
                .installed
                .is_some_and(|installed| installed >= request.installed_revision)
        {
            // This authority installed the revision the request names and neither holds nor
            // waits to run a clock at its fence: the fence has moved on.
            return Receipt::SupersededAuthority;
        }
        self.kept
            .entry(request.domain_id.clone())
            .or_default()
            .insert(
                node.clone(),
                Registration {
                    request: request.clone(),
                    peer_process_epoch,
                },
            );
        Receipt::Registered
    }

    fn withdraw(&mut self, domain: &DomainName, node: &ClusterNodeName) {
        if let Some(kept) = self.kept.get_mut(domain) {
            kept.remove(node);
            if kept.is_empty() {
                self.kept.remove(domain);
            }
        }
    }

    /// Records that this authority installed its clocks for `revision`, accepts every kept
    /// request that revision reaches into the clock it addresses, as if the request arrived now,
    /// keeps those that address a clock it waits to run, and drops the others it reaches. Their
    /// receivers send their next request when they install a later revision.
    fn settle(&mut self, domains: &BTreeMap<DomainName, DomainClockAttachmentSlot>, revision: u64) {
        self.installed = Some(revision);
        let waiting = &self.waiting;
        self.kept.retain(|domain, kept| {
            let waiting = waiting.get(domain);
            kept.retain(|_, registration| {
                if registration.request.installed_revision > revision {
                    return true;
                }
                if let Some(slot) = domains.get(domain)
                    && slot
                        .admit(&registration.request, registration.peer_process_epoch)
                        .is_some()
                {
                    return false;
                }
                waiting.is_some_and(|spec| spec.addresses(&registration.request))
            });
            !kept.is_empty()
        });
    }
}

struct AttachmentIndex {
    identity: ClusterNodeIdentity,
    domains: ArcSwap<BTreeMap<DomainName, DomainClockAttachmentSlot>>,
    /// Orders every attachment decision with every installation: a request kept here is settled
    /// by the next installation, and one decided after an installation sees what it installed.
    registrations: watch::Sender<Registrations>,
}

#[derive(Clone)]
pub(crate) struct DomainClockAttachments {
    index: Arc<AttachmentIndex>,
}

/// The clock controller alone publishes domain slots; a producer retains its exact slot.
pub(crate) struct DomainClockAttachmentInstaller {
    attachments: DomainClockAttachments,
    domains: BTreeMap<DomainName, DomainClockAttachmentSlot>,
}

pub(super) struct DomainClockAttachmentObserver {
    slot: DomainClockAttachmentSlot,
    changes: watch::Receiver<Option<AttachedClock>>,
}

pub(super) enum DomainClockAttachmentObservation {
    Superseded,
    Refresh,
    Current(BTreeMap<ClusterNodeIdentity, DomainClockAttachmentTarget>),
}

impl DomainClockAttachments {
    pub(crate) fn new(identity: ClusterNodeIdentity) -> (Self, DomainClockAttachmentInstaller) {
        let attachments = Self {
            index: Arc::new(AttachmentIndex {
                identity,
                domains: ArcSwap::from_pointee(BTreeMap::new()),
                registrations: watch::channel(Registrations::default()).0,
            }),
        };
        let installation = DomainClockAttachmentInstaller {
            attachments: attachments.clone(),
            domains: BTreeMap::new(),
        };
        (attachments, installation)
    }

    /// Answers the attachment `request` that the receiver run with process epoch
    /// `peer_process_epoch` sent over a connection authenticated as `authenticated_node`. The
    /// connection proves that the run lives; no view of availability is read.
    pub(crate) fn attach(
        &self,
        authenticated_node: &ClusterNodeName,
        peer_process_epoch: u64,
        request: &DomainClockAttachRequest,
    ) -> DomainClockAttachReceipt {
        use DomainClockAttachReceipt as Receipt;

        if authenticated_node != request.target.node_id() {
            return Receipt::ForeignTarget;
        }
        if request.authority != self.index.identity {
            return Receipt::SupersededAuthority;
        }
        let mut receipt = Receipt::SupersededAuthority;
        self.index.registrations.send_if_modified(|registrations| {
            receipt = registrations.decide(&self.index.domains.load(), request, peer_process_epoch);
            false
        });
        receipt
    }

    pub(super) fn observer(
        &self,
        domain: &DomainName,
        spec: &DomainClockTaskSpec,
    ) -> Option<DomainClockAttachmentObserver> {
        let index = self.index.domains.load();
        let slot = index.get(domain)?.clone();
        let changes = slot.state.subscribe();
        if !changes
            .borrow()
            .as_ref()
            .is_some_and(|clock| clock.spec == *spec)
        {
            return None;
        }
        Some(DomainClockAttachmentObserver { slot, changes })
    }
}

impl DomainClockAttachmentInstaller {
    /// Installs the clocks this authority runs at the committed runtime `revision`, records those
    /// committed to it there that it does not run yet, `waiting`, and settles the requests kept
    /// until that revision or until one of those clocks runs.
    pub(super) fn install(
        &mut self,
        desired: &HashMap<DomainName, DomainClockTaskSpec>,
        waiting: &HashMap<DomainName, DomainClockTaskSpec>,
        revision: u64,
    ) {
        let index = self.attachments.index.clone();
        index.registrations.send_if_modified(|registrations| {
            let mut changed = false;
            self.domains.retain(|domain, slot| {
                let keep = slot.state.borrow().as_ref().is_some_and(|clock| {
                    desired.get(domain).is_some_and(|spec| *spec == clock.spec)
                });
                if !keep {
                    slot.end();
                    changed = true;
                }
                keep
            });
            for (domain, spec) in desired {
                if self.domains.contains_key(domain) {
                    continue;
                }
                let (state, _) = watch::channel(Some(AttachedClock {
                    spec: spec.clone(),
                    minimum_revision: revision,
                    targets: BTreeMap::new(),
                    observation: ObservationPhase::Idle,
                }));
                self.domains
                    .insert(domain.clone(), DomainClockAttachmentSlot { state });
                changed = true;
            }
            if changed {
                // StdArc is confined to the publication API, which requires the standard type.
                index.domains.store(StdArc::new(self.domains.clone()));
            }
            registrations.waiting = waiting
                .iter()
                .map(|(domain, spec)| (domain.clone(), spec.clone()))
                .collect();
            registrations.settle(&self.domains, revision);
            false
        });
    }

    pub(crate) fn clear(&mut self) {
        let index = self.attachments.index.clone();
        index.registrations.send_if_modified(|registrations| {
            for slot in self.domains.values() {
                slot.end();
            }
            self.domains.clear();
            index.domains.store(StdArc::new(BTreeMap::new()));
            *registrations = Registrations::default();
            false
        });
    }
}

impl Drop for DomainClockAttachmentInstaller {
    fn drop(&mut self) {
        self.clear();
    }
}

impl DomainClockAttachmentObserver {
    pub(super) fn prepare_observation(&mut self) {
        // Register before the caller reads membership and receiver runs. An attachment accepted
        // during those reads must keep its notification and cannot be pruned by their snapshots.
        let changes = &mut self.changes;
        self.slot.state.send_if_modified(|state| {
            // Marking the version without borrowing the value keeps registration and the read
            // phase under one guard, with no additional lock or receiver allocation.
            changes.mark_unchanged();
            if let Some(clock) = state {
                clock.observation = ObservationPhase::Reading;
            }
            false
        });
    }

    /// Ends the attachments whose receiver run ended and answers the rest. `members` is the
    /// membership read since [`Self::prepare_observation`], and `run` reads the run of a
    /// receiver's node that the interconnect's connections bound, if any. Another run of the node
    /// ends an attachment, and so does membership no longer listing the node while no run of it
    /// is connected.
    pub(super) fn observe(
        &mut self,
        members: &BTreeSet<ClusterNodeName>,
        run: impl Fn(&ClusterNodeName) -> Option<u64>,
    ) -> DomainClockAttachmentObservation {
        let mut observation = DomainClockAttachmentObservation::Superseded;
        self.slot.state.send_if_modified(|state| {
            let Some(clock) = state else {
                return false;
            };
            clock.observation = ObservationPhase::Idle;
            // This check runs under the same value guard as attachment insertion. Its version
            // therefore covers every target that this snapshot could otherwise discard.
            if self
                .changes
                .has_changed()
                .assured("an observer retains its exact slot's sender")
            {
                observation = DomainClockAttachmentObservation::Refresh;
                return false;
            }
            let mut changed = false;
            clock.targets.retain(|node, target| {
                let keep = match run(node) {
                    Some(epoch) => epoch == target.peer_process_epoch,
                    None => members.contains(node),
                };
                if !keep {
                    target.lifetime.cancel();
                    changed = true;
                }
                keep
            });
            observation = DomainClockAttachmentObservation::Current(
                clock
                    .targets
                    .values()
                    .map(|target| (target.identity.clone(), target.clone()))
                    .collect(),
            );
            changed
        });
        observation
    }

    pub(super) async fn changed(&mut self) {
        // This observer retains the sender of its exact slot, including its terminal state.
        self.changes
            .changed()
            .await
            .assured("an observer retains its exact slot's sender");
    }
}

#[cfg(test)]
mod tests;
