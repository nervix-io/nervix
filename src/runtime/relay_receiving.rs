//! A batch that another node delivers, on its way into the relay here.
//!
//! Layer: data plane.
//!
//! - **Owns.** How long a delivery is held before this node takes its batch in, the one step that
//!   takes it in, and the answer its sender gets. A delivery holds all the relay memory it needs
//!   when it comes here, and no step here asks for more.
//! - **Depends on.** The steps into a branch's part, the sessions' inboxes, the decoded payload and
//!   the sender's admission record.
//! - **Must not know.** How a payload travelled, how its acknowledgements travel back, or where the
//!   relay's readers on other nodes run.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch another node delivers is held, taken in and answered here"
    )
)]

use error_stack::ResultExt as _;
use nervix_interconnect::{RemoteAckWatchCharge, SessionHandOver};
use nervix_relay_channel::Places;

#[cfg(feature = "testing")]
use super::relay_sending::PausedRoutedEntry;
use super::{
    relay_part::{PartUse, RelayEnd},
    relay_readers::{SessionInbox, StoredBatch},
    relay_sending::{Entered, Entering, Entrance, NotEntered, Reached, Sender},
    relay_unit::OwnerRoute,
    remote_dispatch::{
        RemoteAckWatch, RemoteRelayDecodeError, RemoteRelayTarget, trace_relay_admission_step,
    },
    *,
};
use crate::metrics::SenderWait;

/// Who delivers a batch, and the name under which it waits for the answer.
#[derive(Clone, Copy)]
struct Delivery<'a> {
    sender: Sender<'a>,
    /// A test that hands a payload over itself waits for no answer.
    registration: Option<&'a RemoteAckRegistration>,
}

/// A relay delivery as its grant left it. The grant's one charge covers everything the delivery
/// needs of the relay memory: a step here that asked for more would wait behind the deliveries that
/// wait for this one's.
pub(super) struct GrantedDelivery {
    /// Its body holds the charge that also pays for its decoding.
    payload: RelayPayload,
    /// The charge of what reports the rows whose senders wait for an answer. Nothing when none
    /// does.
    ack_watches: Option<RemoteAckWatchCharge>,
}

/// A delivered batch that this node decoded and holds for its turn. It is still its sender's.
struct Arrival {
    batch: RelayRecordBatch,
    /// The lifetime of the batch's branch that its sender read. Records of an unparametrized relay
    /// belong to no branch.
    incarnation: Option<u64>,
    /// The positions the messages got when the batch entered the relay on another node. A batch
    /// that enters it here gets them then.
    span: Option<RelayMessageSpan>,
    /// Report what becomes of the rows, from the moment this node took them in.
    watches: Vec<RemoteAckWatch>,
}

impl Arrival {
    /// What the batch is to the part it enters while `route` is the way to the unit's owner.
    fn entering<'a>(
        &self,
        remote: &'a RelayPayload,
        route: &'a StdArc<OwnerRoute>,
    ) -> Entering<'a> {
        if let RelayPayloadRoute::Routed(routed) = &remote.route
            && let Some(span) = self.span
        {
            return Entering::Readers {
                span,
                readers: &routed.readers,
                sessions: routed.sessions,
            };
        }
        Entering::Relay { route }
    }
}

/// How a delivered batch became this node's.
enum TakenIn {
    /// It is in its branch's part of the relay.
    Entered(Entered),
    /// A drop destroyed the relay and released what the relay held as done, and the batch goes the
    /// same way.
    Released,
}

impl TakenIn {
    fn reached(&self) -> Reached {
        match self {
            Self::Entered(entered) => entered.reached,
            Self::Released => Reached::All,
        }
    }

    fn state_left_behind(&self) -> bool {
        match self {
            Self::Entered(entered) => entered.state_left_behind,
            Self::Released => false,
        }
    }
}

/// A routed batch paused after taking its turn and confirming receipt, before entering reader
/// inboxes (exercised only when `pause_remote_relay_dispatch_if_armed` is active in tests).
#[cfg(feature = "testing")]
struct PausedRouted {
    part: PartUse,
    paused: PausedRoutedEntry,
}

/// The relay as an execution runs it here.
struct RunningRelay {
    target: RemoteRelayTarget,
    /// The way to the owner of the delivery's unit. A relay that a drop destroyed has none, and
    /// neither has one that the installed graph divides into other units.
    route: Option<StdArc<OwnerRoute>>,
}

impl RunningRelay {
    /// Whether a batch that enters the relay itself does so here: this node owns the batch's unit,
    /// or a drop destroyed the relay, and the batch is done as what the relay held is.
    fn is_entered_here(&self) -> bool {
        let services = &self.target.services;
        if services.is_dropped() {
            return true;
        }
        match &self.route {
            Some(route) => route.is_local(services.local_node()),
            None => false,
        }
    }
}

/// How long this node holds a delivery it cannot take in yet.
struct HeldDelivery<'a> {
    runtime: &'a Runtime,
    sender: Sender<'a>,
    /// Whether the delivery found the relay running here. Until then it is held for the execution
    /// that comes to run the relay. From then on it ends with that execution, as every batch that
    /// waits for its turn there does.
    ///
    /// Holding it for the execution after that would hold the node that sent it, whose own stop
    /// waits for the answer. When both nodes take the domain down at once, each would wait for the
    /// other to begin again.
    found_relay: bool,
    /// The delivery's own admission bound.
    deadline: Instant,
    waits: RuntimeReconnectBackoff,
    /// Counts the sender among those that wait for the relay here while the delivery is held.
    waiting: Option<SenderWait>,
}

impl<'a> HeldDelivery<'a> {
    fn new(
        runtime: &'a Runtime,
        sender: Sender<'a>,
        timing: nervix_models::RemoteAckTiming,
    ) -> Self {
        Self {
            runtime,
            sender,
            found_relay: false,
            deadline: Instant::now()
                .checked_add(timing.remote_relay_total_timeout)
                .assured("a validated total admission budget fits the monotonic clock"),
            waits: RuntimeReconnectBackoff {
                initial: timing.retry_interval(),
                next: timing.retry_interval(),
                max: timing.retry_ceiling(),
                settings: nervix_connector::RetryBackoffSettings::default(),
            },
            waiting: None,
        }
    }

    /// Counts the sender of `remote` among those that wait for the relay here, until the delivery
    /// is held no longer. A batch that entered the relay at its owner on another node has its place
    /// there.
    fn begin_to_wait(&mut self, remote: &RelayPayload) {
        if self.waiting.is_none()
            && let RelayPayloadRoute::Ingress { .. } = &remote.route
        {
            self.waiting = Some(self.runtime.begin_wait_for_relay_unit(
                &remote.domain,
                &remote.relay,
                remote.unit,
            ));
        }
    }

    /// Waits until this node's installation is worth another look, at the delivery's retry cadence.
    /// Answers whether the sender still wants the batch taken in, or `missing` once the delivery's
    /// admission bound passes.
    async fn look_again(
        &mut self,
        remote: &RelayPayload,
        missing: Report<RuntimeError>,
    ) -> error_stack::Result<bool, RuntimeError> {
        let now = Instant::now();
        if now >= self.deadline {
            return Err(missing);
        }
        self.begin_to_wait(remote);
        let ask_again = now
            .checked_add(self.waits.take_next_delay())
            .assured("a wait bounded by the retry ceiling fits the monotonic clock")
            .min(self.deadline);
        nervix_primitives::select! {
            biased;
            () = self.sender.gone() => Ok(false),
            () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Held delivery waits for its relay to be instantiated. https://app.clickup.com/t/86bd8220c", sleep_until(ask_again)) => Ok(true),
        }
    }

    /// The relay, once this node runs it and, for a batch that enters the relay itself, owns the
    /// relay's unit. Nothing when the sender took the batch back.
    async fn relay_here(
        &mut self,
        remote: &RelayPayload,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<Option<RemoteRelayTarget>, RuntimeError> {
        let Some(running) = self.running_relay(remote, routing).await? else {
            return Ok(None);
        };
        if let RelayPayloadRoute::Ingress { installed_by } = &remote.route
            && !running.is_entered_here()
        {
            return nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "only a delivery that crosses a graph change on its way waits for an installation",
                self.owned_relay(remote, *installed_by, routing)
            )
            .await;
        }
        self.found_relay = true;
        Ok(Some(running.target))
    }

    /// The relay, once an execution runs it here. Nothing when the sender took the batch back.
    ///
    /// A delivery can reach this node before the installation that instantiates its relay. Nothing
    /// went wrong with its batch, so it is held with the room its grant reserved, until that
    /// installation or until its sender takes it back.
    async fn running_relay(
        &mut self,
        remote: &RelayPayload,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<Option<RunningRelay>, RuntimeError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let found =
                self.runtime
                    .remote_stream_target(routing.load(), &remote.domain, &remote.relay);
            let missing = match found {
                Ok(target) => {
                    let unit = match target.services.is_dropped() {
                        true => None,
                        false => target.services.unit(remote.unit),
                    };
                    let Some(unit) = unit else {
                        return Ok(Some(RunningRelay {
                            target,
                            route: None,
                        }));
                    };
                    let route = unit.owner_route();
                    if !route.ended().is_cancelled() {
                        return Ok(Some(RunningRelay {
                            target,
                            route: Some(route),
                        }));
                    }
                    if !unit.is_current_route(&route) {
                        continue;
                    }
                    // A route is replaced before it ends, except at the end of the relay here. The
                    // execution that runs the relay next installs another one.
                    Self::not_running(remote)
                }
                Err(missing) => missing,
            };
            if !self.wait_for_execution(remote, missing).await? {
                return Ok(None);
            }
        }
    }

    /// The relay, once this node owns the unit that the batch enters, for a delivery that found this
    /// node not to be the owner. Nothing when the sender took the batch back.
    ///
    /// Every node installs a graph change on its own, so for a while two nodes can name different
    /// owners. `followed` is the revision behind the route the delivery came along, and it tells which
    /// of the two nodes is behind.
    ///
    /// - When this node is, the delivery is held with the room its grant reserved until this node
    ///   installed the change. It is held as well while this node cannot tell whose the unit is: no
    ///   route is installed yet, or the owner it names left the cluster and its failover is still to
    ///   come. The hold ends at the latest with the delivery, when its sender takes the batch back.
    /// - When the sender is, the delivery is given back at once, and the sender sends the batch
    ///   along its own next route. Held here, it could keep its node from installing that route: a
    ///   part that a change replaces delivers what it has left before it stops.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "only a delivery that crosses a graph change on its way waits for an \
                      installation"
        )
    )]
    async fn owned_relay(
        &mut self,
        remote: &RelayPayload,
        followed: Option<u64>,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<Option<RemoteRelayTarget>, RuntimeError> {
        let mut revisions = self.runtime.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // A node installs a revision's routes before it counts the revision as applied, so the
            // route read after this shows every change that `applied` counts.
            let applied = revisions.borrow_and_update().latest();
            let Some(running) = self.running_relay(remote, routing).await? else {
                return Ok(None);
            };
            if running.is_entered_here() {
                self.found_relay = true;
                return Ok(Some(running.target));
            }
            let RunningRelay { target, route } = running;
            let Some(route) = route else {
                if applied >= followed {
                    // The check of the decoded batch against its unit names the unit it was sent to.
                    return Ok(Some(target));
                }
                // The graph that divides the relay into this unit is not installed here yet.
                if !self.look_again(remote, Self::not_running(remote)).await? {
                    return Ok(None);
                }
                continue;
            };
            let departed = match (&target.services.remote_dispatcher, route.owner()) {
                (Some(dispatcher), Some(owner))
                    if !dispatcher.interconnect.target_is_live(owner) =>
                {
                    Some((dispatcher, owner))
                }
                _ => None,
            };
            if departed.is_none() && route.is_installed() && !route.is_behind(followed, applied) {
                return Err(Report::new(RelayRefusal::OwnedElsewhere)
                    .change_context(Self::not_taken_in(remote)));
            }
            let owner_returned = async {
                match departed {
                    Some((dispatcher, owner)) => {
                        dispatcher.interconnect.target_returned(owner).await
                    }
                    None => std::future::pending().await,
                }
            };
            self.begin_to_wait(remote);
            nervix_primitives::select! {
                biased;
                () = self.sender.gone() => return Ok(None),
                () = route.ended().cancelled() => {}
                () = route.replaced().cancelled() => {}
                () = owner_returned => {}
                changed = revisions.changed() => {
                    changed.assured("the runtime that owns the sender outlives this borrow of it");
                }
            }
        }
    }

    /// Waits for an execution that runs the relay here, as [`Self::look_again`] does for `missing`.
    /// A delivery whose execution ended waits for no other one.
    async fn wait_for_execution(
        &mut self,
        remote: &RelayPayload,
        missing: Report<RuntimeError>,
    ) -> error_stack::Result<bool, RuntimeError> {
        if self.found_relay {
            return Err(Report::new(RelayRefusal::ServiceLifetimeEnded)
                .change_context(Self::not_taken_in(remote)));
        }
        self.look_again(remote, missing).await
    }

    /// What a delivery that is held for its relay fails with once its admission bound passes.
    fn not_running(remote: &RelayPayload) -> Report<RuntimeError> {
        Report::new(RuntimeError::relay_not_instantiated(
            &remote.domain,
            &remote.relay,
        ))
    }

    /// The failure of a delivery that this node never takes in.
    fn not_taken_in(remote: &RelayPayload) -> RuntimeError {
        RuntimeError::DispatchRemoteRelay {
            domain: remote.domain.clone(),
            relay: remote.relay.clone(),
        }
    }

    /// Uses the part of the batch's branch, or nothing while this node does not know the branch's
    /// partition.
    async fn bind(
        &self,
        remote: &RelayPayload,
        arrival: &Arrival,
        services: &RelayBoundaryServices,
    ) -> error_stack::Result<PartUse, RelayRefusal> {
        let key = &arrival.batch.key;
        if let Some(key) = key
            && let Some(incarnation) = arrival.incarnation
            && let Some(unit) = services.unit(remote.unit)
            && let Some(branches) = unit.branches()
        {
            nervix_primitives::select! {
                biased;
                () = self.sender.gone() => {}
                () = branches.learn_lifetime(key, incarnation) => {}
            }
        }
        services.bind_part(key, arrival.incarnation)
    }

    /// Takes the batch into its branch's part of the relay, however often this node's installation
    /// changes while the batch waits. Nothing when the sender took the batch back.
    async fn enter(
        &mut self,
        remote: &RelayPayload,
        arrival: &Arrival,
        mut target: RemoteRelayTarget,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<Option<TakenIn>, RuntimeError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if target.services.is_dropped() {
                if self.sender.admit() {
                    return Ok(Some(TakenIn::Released));
                }
                return Ok(None);
            }
            Runtime::check_remote_unit(&target.services, &arrival.batch.key, remote.unit)
                .change_context_lazy(|| {
                    RuntimeError::decode_remote_relay(&remote.domain, &remote.relay)
                })?;
            match self.bind(remote, arrival, &target.services).await {
                Ok(part) => {
                    self.waiting = None;
                    let route = part.part().unit().owner_route();
                    let entering = arrival.entering(remote, &route);
                    // The owner may have moved on since this node was found to be it.
                    let is_here = match &entering {
                        Entering::Relay { route } => route.is_local(target.services.local_node()),
                        Entering::Readers { .. } => true,
                    };
                    let passed = if is_here {
                        let entrance = Entrance {
                            runtime: self.runtime,
                            domain: &remote.domain,
                            relay: &remote.relay,
                            part: part.part(),
                            batch: &arrival.batch,
                            entering,
                            sender: self.sender,
                        };
                        entrance.pass(&target.services).await
                    } else {
                        Err(NotEntered::RouteChanged)
                    };
                    let refusal = match passed {
                        Ok(entered) => return Ok(Some(TakenIn::Entered(entered))),
                        Err(NotEntered::SenderGone) => return Ok(None),
                        // The next look finds where the unit is now. A drop marks the relay before
                        // it ends the parts, so it finds a dropped relay too.
                        Err(
                            NotEntered::RouteChanged | NotEntered::RelayEnded(RelayEnd::Dropped),
                        ) => None,
                        Err(NotEntered::RelayEnded(RelayEnd::Stopped)) => {
                            Some(RelayRefusal::ServiceLifetimeEnded)
                        }
                        Err(NotEntered::NoReader) => Some(RelayRefusal::NoAttachedConsumerOnNode),
                        Err(NotEntered::ReaderGone) => Some(RelayRefusal::ReaderEnded),
                    };
                    if let Some(refusal) = refusal {
                        return Err(Report::new(refusal).change_context(Self::not_taken_in(remote)));
                    }
                }
                Err(refusal) => {
                    let missing = refusal.change_context(Self::not_taken_in(remote));
                    if arrival.batch.key.is_none() {
                        return Err(missing);
                    }
                    // The partition of the batch's branch is not installed here now.
                    if !self.look_again(remote, missing).await? {
                        return Ok(None);
                    }
                }
            }
            let Some(found) = self.relay_here(remote, routing).await? else {
                return Ok(None);
            };
            if found.schema != target.schema {
                // The batch was decoded as a record type the relay no longer has.
                return Err(Report::new(RelayRefusal::ChannelRetired)
                    .change_context(Self::not_taken_in(remote)));
            }
            target = found;
        }
    }

    /// Takes a routed batch's FIFO turn and admits it before pausing at the test-only
    /// `pause_remote_relay_dispatch_if_armed` seam.
    #[cfg(feature = "testing")]
    async fn enter_routed_before_pause(
        &mut self,
        remote: &RelayPayload,
        arrival: &Arrival,
        mut target: RemoteRelayTarget,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<Option<Result<PausedRouted, TakenIn>>, RuntimeError> {
        let (RelayPayloadRoute::Routed(routed), Some(span)) = (&remote.route, arrival.span) else {
            return Ok(self.enter(remote, arrival, target, routing).await?.map(Err));
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            if target.services.is_dropped() {
                if self.sender.admit() {
                    return Ok(Some(Err(TakenIn::Released)));
                }
                return Ok(None);
            }
            Runtime::check_remote_unit(&target.services, &arrival.batch.key, remote.unit)
                .change_context_lazy(|| {
                    RuntimeError::decode_remote_relay(&remote.domain, &remote.relay)
                })?;
            match self.bind(remote, arrival, &target.services).await {
                Ok(part) => {
                    let entrance = Entrance {
                        runtime: self.runtime,
                        domain: &remote.domain,
                        relay: &remote.relay,
                        part: part.part(),
                        batch: &arrival.batch,
                        entering: Entering::Readers {
                            span,
                            readers: &routed.readers,
                            sessions: routed.sessions,
                        },
                        sender: self.sender,
                    };
                    let refusal = match entrance.enter_routed_before_pause(span).await {
                        Ok(paused) => return Ok(Some(Ok(PausedRouted { part, paused }))),
                        Err(NotEntered::SenderGone) => return Ok(None),
                        Err(
                            NotEntered::RouteChanged | NotEntered::RelayEnded(RelayEnd::Dropped),
                        ) => None,
                        Err(NotEntered::RelayEnded(RelayEnd::Stopped)) => {
                            Some(RelayRefusal::ServiceLifetimeEnded)
                        }
                        Err(NotEntered::NoReader) => Some(RelayRefusal::NoAttachedConsumerOnNode),
                        Err(NotEntered::ReaderGone) => Some(RelayRefusal::ReaderEnded),
                    };
                    if let Some(refusal) = refusal {
                        return Err(Report::new(refusal).change_context(Self::not_taken_in(remote)));
                    }
                }
                Err(refusal) => {
                    let missing = refusal.change_context(Self::not_taken_in(remote));
                    if arrival.batch.key.is_none() {
                        return Err(missing);
                    }
                    if !self.look_again(remote, missing).await? {
                        return Ok(None);
                    }
                }
            }
            let Some(found) = self.relay_here(remote, routing).await? else {
                return Ok(None);
            };
            if found.schema != target.schema {
                return Err(Report::new(RelayRefusal::ChannelRetired)
                    .change_context(Self::not_taken_in(remote)));
            }
            target = found;
        }
    }
}

impl Runtime {
    /// Takes in the batch another node delivers with `payload`, or tells that node why this one
    /// never will. The sender keeps the batch until `admission` says this node has it.
    pub(crate) async fn handle_remote_stream(
        &self,
        payload: RelayPayload,
        mut admission: RelayAdmission,
        routing: &mut DomainRoutingCache,
    ) -> Result<(), Report<RuntimeError>> {
        let Some(registration) = payload.admission.clone() else {
            let error = Report::new(RemoteRelayDecodeError::MissingAdmission).change_context(
                RuntimeError::decode_remote_relay(&payload.domain, &payload.relay),
            );
            return Err(error);
        };
        let granted = GrantedDelivery {
            payload,
            ack_watches: admission.take_ack_watches(),
        };
        let delivery = Delivery {
            sender: Sender::Delivery(&admission),
            registration: Some(&registration),
        };
        let received = self.receive(granted, delivery, routing).await;
        // Every failure lies before the admission: what a batch that is in the relay runs into is
        // told through its acknowledgements.
        let Err(error) = &received else {
            return received;
        };
        let given_back = matches!(
            error.downcast_ref::<RelayRefusal>(),
            Some(RelayRefusal::OwnedElsewhere)
        );
        if given_back {
            // The answer below finds this verdict chosen and leaves it, so the sender learns that it
            // may send the batch along another route.
            admission.give_back();
        }
        self.send_remote_relay_admission_outcome(
            &registration,
            RemoteAckOutcome::NoAck(format!("{error:#}")),
        )
        .await;
        if given_back {
            // Nothing failed. The sender's node has yet to install the graph this node runs.
            debug!(
                target: "nervix_relay_admission",
                error = %format_args!("{error:#}"),
                "relay delivery given back to its sender"
            );
            return Ok(());
        }
        received
    }

    /// Takes in `remote` as [`Self::handle_remote_stream`] does, for a test that delivers it itself
    /// and never takes it back.
    #[cfg(test)]
    pub(super) async fn receive_from_test(
        &self,
        remote: RelayPayload,
    ) -> error_stack::Result<(), RuntimeError> {
        self.receive_granted_from_test(self.granted_delivery(remote))
            .await
    }

    #[cfg(test)]
    pub(super) async fn receive_granted_from_test(
        &self,
        granted: GrantedDelivery,
    ) -> error_stack::Result<(), RuntimeError> {
        let Some(mut routing) = self.domain_routing_cache(&granted.payload.domain) else {
            return Err(Report::new(RuntimeError::relay_not_instantiated(
                &granted.payload.domain,
                &granted.payload.relay,
            )));
        };
        let delivery = Delivery {
            sender: Sender::Producer(None),
            registration: None,
        };
        self.receive(granted, delivery, &mut routing).await
    }

    /// `payload` as its grant leaves it: its body under the grant's charge, beside the charge of the
    /// watches of the rows it registers.
    #[cfg(test)]
    pub(super) fn granted_delivery(&self, mut payload: RelayPayload) -> GrantedDelivery {
        let body = payload.batch_ipc.to_vec();
        payload.batch_ipc = crate::runtime_schema::granted_relay_body(self.executor(), body);
        let watches = NonZeroUsize::new(payload.acks.iter().flatten().count());
        let ack_watches = watches.map(|watches| self.charged_ack_watches(watches));
        GrantedDelivery {
            payload,
            ack_watches,
        }
    }

    /// The charge of `watches` acknowledgement watches, as the grant of their delivery takes it.
    #[cfg(test)]
    pub(super) fn charged_ack_watches(&self, watches: NonZeroUsize) -> RemoteAckWatchCharge {
        let bytes = RemoteAckWatchCharge::bytes(watches);
        let charge = self
            .executor()
            .try_reserve(nervix_execution::DataKind::Arriving, bytes)
            .assured("the fixture grants its delivery while the node's Data total has room");
        let (ack_watches, rest) = RemoteAckWatchCharge::split_from(charge, watches)
            .assured("the charge covers exactly the watches");
        assert_eq!(rest.bytes(), 0);
        ack_watches
    }

    async fn receive(
        &self,
        granted: GrantedDelivery,
        delivery: Delivery<'_>,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<(), RuntimeError> {
        let hand_over = match &granted.payload.route {
            RelayPayloadRoute::Ingress { .. } | RelayPayloadRoute::Routed(_) => {
                return self.receive_into_relay(granted, delivery, routing).await;
            }
            RelayPayloadRoute::SubscriptionFanout(hand_over) => *hand_over,
        };
        self.receive_for_sessions(granted.payload, hand_over, delivery, routing)
            .await
    }

    /// Takes a batch into its branch's part of the relay, as the relay unit's owner or for readers
    /// of the unit here.
    async fn receive_into_relay(
        &self,
        granted: GrantedDelivery,
        delivery: Delivery<'_>,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<(), RuntimeError> {
        let GrantedDelivery {
            payload: mut remote,
            ack_watches,
        } = granted;
        let mut held = HeldDelivery::new(self, delivery.sender, remote.ack_timing);
        let target =
            trace_relay_admission_step("relay target", held.relay_here(&remote, routing)).await?;
        let Some(target) = target else {
            return Ok(());
        };
        held.waiting = None;
        // The delivery reached its relay: its body, the rows it decodes into and the watches of
        // those rows count for the relay from here on. Until now they counted for the node alone.
        let executor = target.services.executor_for_relay(self.executor());
        remote.batch_ipc = remote.batch_ipc.counted_for(&executor);
        let ack_watches = ack_watches.map(|watches| watches.counted_for(&executor));
        let domain_clock = target.services.domain_clock.clone();
        let dispatcher = self.inner.remote_dispatcher.load_full();
        if let Some(dispatcher) = &dispatcher
            && ack_watches.is_some()
        {
            self.inner
                .fault_injection
                .fill_transfer_room_before_decoding_if_armed(
                    dispatcher.local_node_id(),
                    dispatcher.executor(),
                );
        }
        let Some(arrival) = self
            .decode_arrival(&executor, &mut remote, &target, delivery.sender)
            .await?
        else {
            return Ok(());
        };
        self.pause_before_admission(&remote, &arrival.batch).await;
        #[cfg(feature = "testing")]
        if matches!(remote.route, RelayPayloadRoute::Routed(_))
            && self
                .inner
                .fault_injection
                .has_remote_relay_dispatch_pause(&remote.domain)
        {
            let outcome = trace_relay_admission_step(
                "relay entry",
                held.enter_routed_before_pause(&remote, &arrival, target, routing),
            )
            .await?;
            let Some(outcome) = outcome else {
                debug!(target: "nervix_relay_admission", "relay delivery cancelled before admission");
                return Ok(());
            };
            debug!(target: "nervix_relay_admission", "relay delivery admitted");
            let Arrival {
                batch,
                watches,
                span,
                ..
            } = arrival;
            if let Some(dispatcher) = dispatcher
                && !watches.is_empty()
            {
                let charge = ack_watches
                    .assured("a grant charges the watches of every row its delivery registers");
                self.spawn_remote_ack_watchers(
                    remote.domain.clone(),
                    domain_clock,
                    dispatcher,
                    watches,
                    charge,
                    remote.ack_timing,
                );
            }
            self.answer_admitted(delivery).await;
            self.inner
                .fault_injection
                .pause_remote_relay_dispatch_if_armed(&remote.domain, true)
                .await;
            let taken_in = match outcome {
                Ok(PausedRouted { part, paused }) => {
                    let (RelayPayloadRoute::Routed(routed), Some(span)) = (&remote.route, span)
                    else {
                        unreachable!("PausedRouted is only built for routed deliveries");
                    };
                    let entrance = Entrance {
                        runtime: self,
                        domain: &remote.domain,
                        relay: &remote.relay,
                        part: part.part(),
                        batch: &batch,
                        entering: Entering::Readers {
                            span,
                            readers: &routed.readers,
                            sessions: routed.sessions,
                        },
                        sender: Sender::Producer(None),
                    };
                    match entrance
                        .finish_routed_after_pause(paused, &routed.readers, routed.sessions)
                        .await
                    {
                        Ok(entered) => TakenIn::Entered(entered),
                        Err(NotEntered::RelayEnded(RelayEnd::Dropped)) => TakenIn::Released,
                        Err(
                            NotEntered::SenderGone
                            | NotEntered::RouteChanged
                            | NotEntered::RelayEnded(RelayEnd::Stopped),
                        ) => {
                            let reason = RelayRefusal::ServiceLifetimeEnded.to_string();
                            for acks in &batch.acks {
                                acks.no_ack(reason.clone());
                            }
                            return Ok(());
                        }
                        Err(NotEntered::NoReader) => {
                            let reason = RelayRefusal::NoAttachedConsumerOnNode.to_string();
                            for acks in &batch.acks {
                                acks.no_ack(reason.clone());
                            }
                            return Ok(());
                        }
                        Err(NotEntered::ReaderGone) => {
                            let reason = RelayRefusal::ReaderEnded.to_string();
                            for acks in &batch.acks {
                                acks.no_ack(reason.clone());
                            }
                            return Ok(());
                        }
                    }
                }
                Err(taken_in) => taken_in,
            };
            self.finish_received_acks(&remote, &batch, taken_in);
            return Ok(());
        }
        let taken_in = trace_relay_admission_step(
            "relay entry",
            held.enter(&remote, &arrival, target, routing),
        )
        .await?;
        let Some(taken_in) = taken_in else {
            debug!(target: "nervix_relay_admission", "relay delivery cancelled before admission");
            return Ok(());
        };
        debug!(target: "nervix_relay_admission", "relay delivery admitted");
        let Arrival { batch, watches, .. } = arrival;
        // A node that has not joined a cluster has nobody to report an acknowledgement to.
        if let Some(dispatcher) = dispatcher
            && !watches.is_empty()
        {
            let charge = ack_watches
                .assured("a grant charges the watches of every row its delivery registers");
            self.spawn_remote_ack_watchers(
                remote.domain.clone(),
                domain_clock,
                dispatcher,
                watches,
                charge,
                remote.ack_timing,
            );
        }
        self.answer_admitted(delivery).await;
        self.inner
            .fault_injection
            .pause_remote_relay_dispatch_if_armed(
                &remote.domain,
                matches!(remote.route, RelayPayloadRoute::Routed(_)),
            )
            .await;
        self.finish_received_acks(&remote, &batch, taken_in);
        Ok(())
    }

    fn finish_received_acks(
        &self,
        remote: &RelayPayload,
        batch: &RelayRecordBatch,
        taken_in: TakenIn,
    ) {
        // The delivery's own share of each row goes last, so that no row completes before its
        // sender heard that this node has it.
        if taken_in.state_left_behind() {
            let reason = RelayRefusal::StateLeftBehind.to_string();
            for acks in &batch.acks {
                acks.no_ack(reason.clone());
            }
        } else {
            match taken_in.reached() {
                Reached::All => {
                    for acks in &batch.acks {
                        acks.ack_success();
                    }
                }
                Reached::SomeAreMissing => {
                    let refusal = RelayRefusal::NoAttachedConsumerOnNode;
                    warn!(
                        domain = remote.domain.as_str(),
                        relay = remote.relay.as_str(),
                        scope = %BranchScope::from(&batch.key),
                        reason = %refusal,
                        "a relay batch did not reach every reader it was sent here for"
                    );
                    for acks in &batch.acks {
                        acks.no_ack(refusal.to_string());
                    }
                }
            }
        }
        // The relay counted the batch until here, so a stop that finds it gone finds these answers.
        drop(taken_in);
    }

    /// Decodes the batch of a delivery and prepares what reports its rows. Returns `Ok(None)` if
    /// the sender withdrew the delivery while waiting to bind the branch's work count.
    async fn decode_arrival(
        &self,
        executor: &Executor,
        remote: &mut RelayPayload,
        target: &RemoteRelayTarget,
        sender: Sender<'_>,
    ) -> error_stack::Result<Option<Arrival>, RuntimeError> {
        let not_decoded = RuntimeError::decode_remote_relay(&remote.domain, &remote.relay);
        let incarnation = remote.branch.map(|branch| branch.incarnation);
        let decoded = trace_relay_admission_step(
            "relay row decode",
            self.decode_remote_rows(executor, &target.schema, remote),
        )
        .await;
        let decoded = match decoded {
            Ok(decoded) => decoded,
            Err(report) => return Err(report.change_context(not_decoded)),
        };
        let span = match &remote.route {
            RelayPayloadRoute::Routed(routed) => {
                let rows = decoded.batch.batch().num_rows().arch_into();
                let Some(span) = routed.first.span(rows) else {
                    return Err(Report::new(RemoteRelayDecodeError::MessageSpan { rows })
                        .change_context(not_decoded));
                };
                Some(span)
            }
            RelayPayloadRoute::Ingress { .. } | RelayPayloadRoute::SubscriptionFanout(_) => None,
        };
        // The sender counts the rows in their branch until this node has admitted them, so this
        // node counts them before it does. From then on it counts them, and each row's answer until
        // the sender has it.
        let branch = nervix_primitives::select! {
            biased;
            () = sender.gone() => return Ok(None),
            branch = trace_relay_admission_step(
                "branch of the rows",
                self.branch_of_received_rows(
                    remote,
                    target.parametrizer.as_ref(),
                    decoded.key.as_ref(),
                ),
            ) => branch,
        };
        let work = branch
            .zip(remote.branch)
            .map(|(branch, rows)| branch.carry_on(rows.origin.into()));
        let mut watches = Vec::with_capacity(remote.acks.iter().flatten().count());
        let mut acks = Vec::with_capacity(remote.acks.len());
        for registration in std::mem::take(&mut remote.acks) {
            let Some(registration) = registration else {
                acks.push(AckSet::empty());
                continue;
            };
            // The row is finished for a stop only once the node that forwarded it took its outcome,
            // so its root stays counted here until the watch that sends the outcome ends.
            let (record_acks, completion) =
                AckSet::answered_root(target.services.domain_ack_tracker.clone(), work.as_ref());
            watches.push(RemoteAckWatch::new(
                completion,
                registration,
                remote.ack_timing,
            ));
            acks.push(record_acks);
        }
        let batch = RelayRecordBatch::from_runtime_batch(
            target.schema.clone(),
            decoded.key,
            decoded.batch,
            RecordMetadataColumns::from_remote(std::mem::take(&mut remote.metadata)),
            RowAcks::new(acks, work),
        )
        .change_context(RemoteRelayDecodeError::Batch)
        .change_context(not_decoded)?;
        Ok(Some(Arrival {
            batch,
            incarnation,
            span,
            watches,
        }))
    }

    /// Hands a batch to the session subscriptions here, on a node that runs no reader of the relay's
    /// unit.
    ///
    /// Such a node keeps nothing of the batch's branch, so the batch is admitted as it is handed
    /// over and the answer says when the sessions are done with it. A sender that stops waiting
    /// learns that the batch is here, and what a session has not taken by then is offered to it, so
    /// no session gets a batch twice.
    async fn receive_for_sessions(
        &self,
        mut remote: RelayPayload,
        hand_over: SessionHandOver,
        delivery: Delivery<'_>,
        routing: &mut DomainRoutingCache,
    ) -> error_stack::Result<(), RuntimeError> {
        let RemoteRelayTarget {
            services,
            schema,
            parametrizer,
        } = self.remote_stream_target(routing.load(), &remote.domain, &remote.relay)?;
        let not_decoded = RuntimeError::decode_remote_relay(&remote.domain, &remote.relay);
        if remote.acks.iter().any(Option::is_some) {
            return Err(
                Report::new(RemoteRelayDecodeError::SubscriptionAcks).change_context(not_decoded)
            );
        }
        let executor = services.executor_for_relay(self.executor());
        remote.batch_ipc = remote.batch_ipc.counted_for(&executor);
        let decoded = match self
            .decode_remote_rows(&executor, &schema, &mut remote)
            .await
        {
            Ok(decoded) => decoded,
            Err(report) => return Err(report.change_context(not_decoded)),
        };
        // Before this node admits the rows, because the sender tells it of their branch's end next.
        let branch =
            self.branch_of_session_rows(&remote, parametrizer.as_ref(), decoded.key.as_ref());
        let rows = RowAcks::unanswered(remote.acks.len(), branch);
        let batch = RelayRecordBatch::from_runtime_batch(
            schema,
            decoded.key,
            decoded.batch,
            RecordMetadataColumns::from_remote(std::mem::take(&mut remote.metadata)),
            rows,
        )
        .change_context(RemoteRelayDecodeError::Batch)
        .change_context(not_decoded)?;
        self.pause_before_admission(&remote, &batch).await;
        if !delivery.sender.admit() {
            return Ok(());
        }
        // The batch is the sessions' now. One that does not read keeps none of this node's room for
        // deliveries.
        drop(remote);
        match hand_over {
            SessionHandOver::Awaited => {
                Self::hand_to_reading_sessions(&services, batch, delivery.sender).await;
            }
            SessionHandOver::Offered => {
                for session in services.shared().subscriptions().sessions().values() {
                    session.offer(batch.clone());
                }
            }
        }
        self.answer_admitted(delivery).await;
        Ok(())
    }

    /// Hands `batch` to every session here and waits until each has taken it or left. Once `sender`
    /// waits no longer, or the batch's branch drains, what a session has not taken is offered to it
    /// instead.
    async fn hand_to_reading_sessions(
        services: &RelayBoundaryServices,
        batch: RelayRecordBatch,
        sender: Sender<'_>,
    ) {
        let line = Places::new(NonZeroUsize::MIN);
        let place = line
            .take()
            .await
            .assured("nobody else closes or takes a place of the line made here")
            .occupy();
        let branch_work = batch.acks.branch().cloned();
        let mut shares = Vec::new();
        {
            let stored = StoredBatch::new(batch, None);
            for session in services.shared().subscriptions().sessions().values() {
                let share = SessionInbox::hand_over(session, stored.clone(), Some(place.clone()));
                shares.extend(share);
            }
        }
        drop(place);
        let branch_drains = async {
            match branch_work {
                Some(branch) => branch.drains().await,
                None => std::future::pending().await,
            }
        };
        nervix_primitives::select! {
            biased;
            all_taken = line.take() => {
                let _ = all_taken.assured("nobody else closes the line made here");
            }
            () = branch_drains => {
                for share in &shares {
                    drop(share.offer());
                }
            }
            () = sender.gone() => {
                for share in &shares {
                    drop(share.offer());
                }
            }
        }
    }

    async fn pause_before_admission(&self, remote: &RelayPayload, batch: &RelayRecordBatch) {
        self.inner
            .fault_injection
            .pause_remote_relay_admission_if_armed(
                &remote.domain,
                batch.key.as_ref().map(BranchKey::as_str),
            )
            .await;
    }

    /// Tells the sender of an admitted batch that this node has it.
    async fn answer_admitted(&self, delivery: Delivery<'_>) {
        let Some(registration) = delivery.registration else {
            return;
        };
        trace_relay_admission_step(
            "admission reply",
            self.send_remote_relay_admission_outcome(registration, RemoteAckOutcome::Ack),
        )
        .await;
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_receiving_shuttle_tests.rs"]
mod shuttle_tests;
