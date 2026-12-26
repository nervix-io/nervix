//! Published channel handles belonging to the lifetimes of branches on a relay.
//!
//! Layer: data plane.
//! - **Owns.** Single-winner binding, routing generations and exact channel retirement.
//! - **Depends on.** Primitive publication, subscription identities and ordered relay slots.
//! - **Must not know.** Payloads, transport admission, graph planning or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "relay producers retain branch channels and observe immutable routing \
                  publications"
    )
)]

use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};

use super::*;
use crate::runtime::{AdvertisedSubscriptionInterest, SubscriptionInterestIndex};

type Branches =
    GenericHashMap<Option<BranchKey>, StdArc<RelayBranchChannels>, RandomState, DefaultSharedPtr>;
type Destinations =
    GenericHashMap<RelayOutboundChannel, StdArc<RelayOutboundSlot>, RandomState, DefaultSharedPtr>;
type ConsumerWithdrawals =
    GenericHashMap<RelayOutboundChannel, CancellationToken, RandomState, DefaultSharedPtr>;

#[derive(Clone, Copy)]
enum RelayBranchBinding {
    Producer,
    Relay,
}

/// The relay's own channel use ends through its branch owner, independently of local producers.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the value below retirement marks relay ownership without counting a producer"
    )
)]
const RETAINED_BY_RELAY: usize = usize::MAX - 1;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the maximum count value is reserved for an allocation that can no longer bind"
    )
)]
const RETIRED_BINDINGS: usize = usize::MAX;

#[derive(Debug)]
pub(super) struct RelayChannels {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "relay membership or channel routing keeps its own branch collection; use the branch's relay channel in https://app.clickup.com/t/86bd1z226"
        )
    )]
    branches: ArcSwap<Branches>,
    closed: CancellationToken,
    routing: RoutingGenerations,
}

/// The routing generation of each unit of one relay. The units are fixed when the relay's channels
/// are created, so a branch binds the generation of the unit that owns it once, and a change of one
/// unit's owner retires only the channels of the branches that unit owns.
#[derive(Debug)]
struct RoutingGenerations {
    by_unit: BTreeMap<Unit, StdArc<ArcSwap<RoutingGeneration>>>,
}

/// One routing generation of a unit: what ends its channels, and which of their receivers a
/// forced swap replaced.
#[derive(Debug)]
struct RoutingGeneration {
    /// Cancelled when the generation ends, whether a successor replaces it or it ends without one.
    ended: CancellationToken,
    /// Cancelled before `ended` when a forced schedule swap moves the unit away from the owner the
    /// generation names: failover replaced that owner. A generation a successor replaces, and one
    /// that ends because the relay's channels retire, never cancel it.
    withdrawn: CancellationToken,
    /// Cancelled when a forced schedule swap moves the unit away from its owner on this node. That
    /// owner delivers to no receiver after it, so every consumer and subscriber node is withdrawn
    /// from it, while the generation lives on: the owner first hands on what it holds along it.
    receivers_withdrawn: CancellationToken,
    /// One withdrawal signal per routed destination, shared by all branches of this unit, each a
    /// child of `receivers_withdrawn`. A forced swap can withdraw the exact destination before or
    /// after a branch first binds it.
    consumer_withdrawals: ArcSwap<ConsumerWithdrawals>,
}

impl Default for RoutingGeneration {
    fn default() -> Self {
        Self {
            ended: CancellationToken::new(),
            withdrawn: CancellationToken::new(),
            receivers_withdrawn: CancellationToken::new(),
            consumer_withdrawals: ArcSwap::from_pointee(ConsumerWithdrawals::default()),
        }
    }
}

impl RoutingGeneration {
    fn consumer_withdrawal(&self, channel: &RelayOutboundChannel) -> CancellationToken {
        if let Some(withdrawal) = self.consumer_withdrawals.load().get(channel) {
            return withdrawal.clone();
        }
        self.consumer_withdrawals.rcu(|current| {
            if current.contains_key(channel) {
                return current.clone();
            }
            let mut next = (**current).clone();
            next.insert(channel.clone(), self.receivers_withdrawn.child_token());
            StdArc::new(next)
        });
        self.consumer_withdrawals
            .load()
            .get(channel)
            .assured("the generation keeps each withdrawal signal it publishes")
            .clone()
    }
}

impl RoutingGenerations {
    fn for_units(units: &[Unit]) -> Self {
        Self {
            by_unit: units
                .iter()
                .map(|unit| {
                    (
                        *unit,
                        StdArc::new(ArcSwap::from_pointee(RoutingGeneration::default())),
                    )
                })
                .collect(),
        }
    }

    /// The generation slot of `unit`, or `None` for a unit the relay is not scheduled as.
    fn of(&self, unit: Unit) -> Option<StdArc<ArcSwap<RoutingGeneration>>> {
        self.by_unit.get(&unit).cloned()
    }

    /// Ends the current generation of each of `units` without publishing a successor.
    fn fence(&self, units: &[Unit]) {
        for unit in units {
            if let Some(routing) = self.by_unit.get(unit) {
                routing.load().ended.cancel();
            }
        }
    }

    /// Withdraws the current generation of each of `units` from the owner it names, then ends it
    /// without publishing a successor. A channel's holder that sees the generation end therefore
    /// already sees it withdrawn.
    fn withdraw(&self, units: &[Unit]) {
        for unit in units {
            if let Some(routing) = self.by_unit.get(unit) {
                let generation = routing.load();
                generation.withdrawn.cancel();
                generation.ended.cancel();
            }
        }
    }

    /// Withdraws every receiver of the current generation of each of `units` from the owner on this
    /// node, and leaves the generation open.
    fn withdraw_receivers(&self, units: &BTreeSet<Unit>) {
        for unit in units {
            if let Some(routing) = self.by_unit.get(unit) {
                routing.load().receivers_withdrawn.cancel();
            }
        }
    }

    /// Ends the current generation of each of `units` and publishes its successor.
    fn replace(&self, units: &[Unit]) {
        for unit in units {
            if let Some(routing) = self.by_unit.get(unit) {
                routing.load().ended.cancel();
                routing.store(StdArc::new(RoutingGeneration::default()));
            }
        }
    }

    fn units(&self) -> Vec<Unit> {
        self.by_unit.keys().copied().collect()
    }
}

/// This handle names a branch incarnation. Its routing publisher can replace channels without
/// allowing an evicted producer to attach to a recreated incarnation of the same branch key.
#[derive(Debug)]
pub(super) struct RelayBranchChannels {
    bindings: AtomicUsize,
    retired: CancellationToken,
    closed: CancellationToken,
    routing: StdArc<ArcSwap<RoutingGeneration>>,
    routes: ArcSwap<BranchRoutes>,
}

#[derive(Debug)]
struct BranchRoutes {
    generation: StdArc<RoutingGeneration>,
    lifetime: CancellationToken,
    ingress: StdArc<RelayOutboundSlot>,
    destinations: ArcSwap<Destinations>,
    subscriptions: ArcSwap<SubscriptionChannels>,
}

#[derive(Debug)]
pub(in crate::runtime) struct SubscriptionChannels {
    snapshot: Option<StdArc<SubscriptionInterestIndex>>,
    interests: Option<BTreeMap<ClusterNodeName, AdvertisedSubscriptionInterest>>,
    lifetime: CancellationToken,
    slots: Destinations,
}

impl Default for RelayChannels {
    fn default() -> Self {
        Self::for_units(&[Unit::SINGLE])
    }
}

impl RelayChannels {
    /// The channels of a relay scheduled as `units`.
    pub(super) fn for_units(units: &[Unit]) -> Self {
        Self {
            branches: ArcSwap::from_pointee(Branches::default()),
            closed: CancellationToken::new(),
            routing: RoutingGenerations::for_units(units),
        }
    }

    /// Retains the channels for the relay's own use until its branch owner retires the key.
    pub(super) fn bind_relay(
        &self,
        key: &Option<BranchKey>,
        unit: Unit,
    ) -> StdArc<RelayBranchChannels> {
        self.bind(key, unit, RelayBranchBinding::Relay)
    }

    pub(super) fn bind_producer(
        &self,
        key: &Option<BranchKey>,
        unit: Unit,
    ) -> StdArc<RelayBranchChannels> {
        self.bind(key, unit, RelayBranchBinding::Producer)
    }

    pub(super) fn release_producer(
        &self,
        key: &Option<BranchKey>,
        branch: &StdArc<RelayBranchChannels>,
    ) {
        if branch.release_producer() {
            self.retire(key, branch);
        }
    }

    /// The channels of branch `key`, which `unit` of the relay owns.
    ///
    /// A unit the relay is not scheduled as has no routing generation, so its channels are bound
    /// already retired and refuse every delivery.
    fn bind(
        &self,
        key: &Option<BranchKey>,
        unit: Unit,
        binding: RelayBranchBinding,
    ) -> StdArc<RelayBranchChannels> {
        let Some(routing) = self.routing.of(unit) else {
            let retired = StdArc::new(RelayBranchChannels::new(
                StdArc::new(ArcSwap::from_pointee(RoutingGeneration::default())),
                self.closed.clone(),
                binding,
            ));
            retired.retire();
            return retired;
        };
        let mut current = self.branches.load_full();
        let mut candidate = None;
        loop {
            if self.closed.is_cancelled() {
                let branch = candidate.unwrap_or_else(|| {
                    StdArc::new(RelayBranchChannels::new(
                        routing,
                        self.closed.clone(),
                        binding,
                    ))
                });
                branch.retire();
                return branch;
            }
            if let Some(branch) = current.get(key) {
                if branch.retain(binding) {
                    return branch.clone();
                }
                // Finish withdrawing this exact allocation if the last producer has already
                // ended it. A racing binder must never revive its slots.
                self.retire(key, branch);
                current = self.branches.load_full();
                continue;
            }
            let branch = candidate.get_or_insert_with(|| {
                StdArc::new(RelayBranchChannels::new(
                    routing.clone(),
                    self.closed.clone(),
                    binding,
                ))
            });
            // A persistent map copies only this key's path, independently of sibling branches.
            #[cfg_attr(
                nervix_lint,
                expect(
                    nervix::branch_inversion,
                    reason = "relay membership or channel routing keeps its own branch collection; use the branch's relay channel in https://app.clickup.com/t/86bd1z226"
                )
            )]
            let mut next = (*current).clone();
            next.insert(key.clone(), branch.clone());
            let observed = self.branches.compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                if self.closed.is_cancelled() {
                    self.retire(key, branch);
                }
                return branch.clone();
            }
            current = StdArc::clone(&observed);
        }
    }

    pub(super) fn retire_branch(&self, key: &Option<BranchKey>) {
        if let Some(branch) = self.branches.load_full().get(key) {
            self.retire(key, branch);
        }
    }

    fn retire(&self, key: &Option<BranchKey>, branch: &StdArc<RelayBranchChannels>) {
        branch.retire();
        let mut current = self.branches.load_full();
        loop {
            let Some(published) = current.get(key) else {
                return;
            };
            if !StdArc::ptr_eq(published, branch) {
                return;
            }
            #[cfg_attr(
                nervix_lint,
                expect(
                    nervix::branch_inversion,
                    reason = "relay membership or channel routing keeps its own branch collection; use the branch's relay channel in https://app.clickup.com/t/86bd1z226"
                )
            )]
            let mut next = (*current).clone();
            next.remove(key);
            let observed = self.branches.compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                return;
            }
            current = StdArc::clone(&observed);
        }
    }

    /// End the current routing generation of each of `units` without publishing a successor,
    /// first withdrawing the generation of each of `moved_owners`, the units among them whose owner
    /// the swap moves, and withdrawing the routed destinations it removes. A forced schedule swap
    /// does this after closing dispatch gates. Any delivery still waiting to learn what its exact
    /// former receiver admitted can then end if this node cannot reach that receiver.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed forced move retires the preceding routes of the units it moved"
        )
    )]
    pub(super) fn fence_routing_of(
        &self,
        units: &[Unit],
        moved_owners: &[Unit],
        removed_consumers: &[(Unit, RelayOutboundChannel)],
    ) {
        for (unit, channel) in removed_consumers {
            if let Some(routing) = self.routing.by_unit.get(unit) {
                routing.load().consumer_withdrawal(channel).cancel();
            }
        }
        self.routing.withdraw(moved_owners);
        self.routing.fence(units);
    }

    /// Withdraws every consumer and subscriber node of `units` from their owners on this node,
    /// which a forced schedule swap ends once each has handed on what it holds. The units' routing
    /// generations stay open for that. A delivery to one of those receivers ends once it has failed
    /// this node's probes for the whole node-unavailability interval, and until then waits for a
    /// consumer's node that membership lists as gone.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed forced move withdraws the receivers of the owners it ends here"
        )
    )]
    pub(super) fn withdraw_receivers_of(&self, units: &BTreeSet<Unit>) {
        self.routing.withdraw_receivers(units);
    }

    /// Lifecycle writers are serialized by schedule application and its dispatch fence. Cancelling
    /// the parent also fences a first-use candidate created concurrently from this generation.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule publication installs the successor routing generation"
        )
    )]
    pub(super) fn replace_owner_of(&self, units: &[Unit]) {
        if self.closed.is_cancelled() {
            return;
        }
        self.routing.replace(units);
    }

    #[cfg(test)]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the test harness replaces every currently bound route"
        )
    )]
    pub(super) fn replace_destinations(&self) {
        self.replace_owner_of(&self.routing.units());
    }

    pub(super) fn retire_all(&self) {
        self.closed.cancel();
        self.routing.fence(&self.routing.units());
        for branch in self.branches.load().values() {
            branch.retire();
        }
        self.branches.store(StdArc::new(Branches::default()));
    }
}

impl Drop for RelayChannels {
    fn drop(&mut self) {
        self.retire_all();
    }
}

impl BranchRoutes {
    fn new(generation: StdArc<RoutingGeneration>) -> Self {
        let lifetime = generation.ended.child_token();
        Self {
            // Only the ingress delivers to the owner the generation names, so only its holder
            // learns that failover replaced that owner.
            ingress: StdArc::new(RelayOutboundSlot::with_route_withdrawal(
                lifetime.child_token(),
                generation.withdrawn.clone(),
            )),
            destinations: ArcSwap::from_pointee(Destinations::default()),
            subscriptions: ArcSwap::from_pointee(SubscriptionChannels {
                snapshot: None,
                interests: None,
                lifetime: lifetime.child_token(),
                slots: Destinations::default(),
            }),
            generation,
            lifetime,
        }
    }
}

impl RelayBranchChannels {
    fn new(
        routing: StdArc<ArcSwap<RoutingGeneration>>,
        closed: CancellationToken,
        binding: RelayBranchBinding,
    ) -> Self {
        let routes = ArcSwap::from_pointee(BranchRoutes::new(routing.load_full()));
        Self {
            bindings: AtomicUsize::new(match binding {
                RelayBranchBinding::Producer => 1,
                RelayBranchBinding::Relay => RETAINED_BY_RELAY,
            }),
            retired: CancellationToken::new(),
            closed,
            routing,
            routes,
        }
    }

    fn retain(&self, binding: RelayBranchBinding) -> bool {
        if self.bindings.load(Ordering::Relaxed) == RETAINED_BY_RELAY {
            return true;
        }
        self.bindings
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                match (current, binding) {
                    (RETIRED_BINDINGS, _) => None,
                    (RETAINED_BY_RELAY, _) | (_, RelayBranchBinding::Relay) => {
                        Some(RETAINED_BY_RELAY)
                    }
                    (count, RelayBranchBinding::Producer) => Some(
                        count
                            .checked_add(1)
                            .filter(|next| *next < RETAINED_BY_RELAY)
                            .assured("each relay producer occupies memory"),
                    ),
                }
            })
            .is_ok()
    }

    /// The last release and the next binding compete on this one scalar. After retirement,
    /// retained handles may only finish cancelling and withdrawing this allocation.
    fn release_producer(&self) -> bool {
        self.bindings.try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |current| match current {
                RETIRED_BINDINGS | RETAINED_BY_RELAY => None,
                1 => Some(RETIRED_BINDINGS),
                count => Some(
                    count
                        .checked_sub(1)
                        .assured("only a retained producer releases a binding"),
                ),
            },
        ) == Ok(1)
    }

    pub(super) fn is_retired(&self) -> bool {
        self.retired.is_cancelled()
            || self.closed.is_cancelled()
            || self.routing.load().ended.is_cancelled()
    }

    /// Whether this branch incarnation still lives: neither evicted nor closed with its relay. A
    /// live branch whose channel ended lost only that channel's route.
    pub(super) fn is_live(&self) -> bool {
        !self.retired.is_cancelled() && !self.closed.is_cancelled()
    }

    fn routes(&self) -> StdArc<BranchRoutes> {
        let mut current = self.routes.load_full();
        loop {
            if self.is_retired() {
                current.lifetime.cancel();
                return current;
            }
            let generation = self.routing.load_full();
            if StdArc::ptr_eq(&current.generation, &generation) {
                return current;
            }
            let next = StdArc::new(BranchRoutes::new(generation));
            let observed = self.routes.compare_and_swap(&current, next.clone());
            if StdArc::ptr_eq(&current, &observed) {
                // Retirement may have loaded the preceding value before this CAS won.
                if self.is_retired() {
                    next.lifetime.cancel();
                }
                return next;
            }
            current = StdArc::clone(&observed);
        }
    }

    pub(super) fn ingress(&self) -> StdArc<RelayOutboundSlot> {
        self.routes().ingress.clone()
    }

    pub(super) fn outbound(&self, channel: RelayOutboundChannel) -> StdArc<RelayOutboundSlot> {
        let routes = self.routes();
        let mut current = routes.destinations.load_full();
        if let Some(slot) = current.get(&channel) {
            return slot.clone();
        }
        let slot = StdArc::new(RelayOutboundSlot::with_route_withdrawal(
            routes.lifetime.child_token(),
            routes.generation.consumer_withdrawal(&channel),
        ));
        loop {
            if let Some(winner) = current.get(&channel) {
                return winner.clone();
            }
            if routes.lifetime.is_cancelled() {
                return slot;
            }
            let mut next = (*current).clone();
            next.insert(channel.clone(), slot.clone());
            let observed = routes
                .destinations
                .compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                return slot;
            }
            current = StdArc::clone(&observed);
        }
    }

    /// A changed gossip snapshot is a cold publication event. Equal advertisements preserve slots;
    /// withdrawal or incarnation/version replacement cancels the complete subscription generation.
    /// The selected table contains only live advertised peers, bounding retained churn state.
    pub(super) fn subscriptions(
        &self,
        snapshot: StdArc<SubscriptionInterestIndex>,
        domain: &DomainName,
        relay: &RelayName,
    ) -> StdArc<SubscriptionChannels> {
        let routes = self.routes();
        let mut current = routes.subscriptions.load_full();
        loop {
            if current
                .snapshot
                .as_ref()
                .is_some_and(|selected| StdArc::ptr_eq(selected, &snapshot))
            {
                return current;
            }
            let interests = snapshot.nodes(domain.as_str(), relay.as_str());
            let same = current.interests.as_ref() == interests;
            let lifetime = if same {
                current.lifetime.clone()
            } else {
                current.lifetime.cancel();
                routes.lifetime.child_token()
            };
            let slots = if same {
                current.slots.clone()
            } else {
                interests
                    .into_iter()
                    .flat_map(|nodes| nodes.keys())
                    .map(|node_id| {
                        (
                            RelayOutboundChannel {
                                node_id: node_id.clone(),
                                relay: relay.clone(),
                                kind: RelayPayloadKind::SubscriptionFanout,
                            },
                            StdArc::new(RelayOutboundSlot::with_route_withdrawal(
                                lifetime.child_token(),
                                routes.generation.receivers_withdrawn.clone(),
                            )),
                        )
                    })
                    .collect()
            };
            let next = StdArc::new(SubscriptionChannels {
                snapshot: Some(snapshot.clone()),
                interests: interests.cloned(),
                lifetime,
                slots,
            });
            let observed = routes
                .subscriptions
                .compare_and_swap(&current, next.clone());
            if StdArc::ptr_eq(&current, &observed) {
                return next;
            }
            current = StdArc::clone(&observed);
        }
    }

    fn retire(&self) {
        self.bindings.store(RETIRED_BINDINGS, Ordering::Relaxed);
        self.retired.cancel();
        self.routes.load().lifetime.cancel();
    }
}

impl SubscriptionChannels {
    /// Whether any node announced a session that reads the relay when these channels were selected.
    pub(in crate::runtime) fn lead_to_subscribers(&self) -> bool {
        self.interests.is_some()
    }

    /// The nodes that announced a session that reads the relay, this one included.
    pub(in crate::runtime) fn subscribers(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.interests.iter().flat_map(BTreeMap::keys)
    }

    pub(in crate::runtime) fn slot(
        &self,
        node_id: &ClusterNodeName,
        relay: &RelayName,
    ) -> Option<StdArc<RelayOutboundSlot>> {
        self.slots
            .get(&RelayOutboundChannel {
                node_id: node_id.clone(),
                relay: relay.clone(),
                kind: RelayPayloadKind::SubscriptionFanout,
            })
            .cloned()
    }
}

#[cfg(test)]
#[path = "relay_channels_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_channels_shuttle_tests.rs"]
mod shuttle_tests;
