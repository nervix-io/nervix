//! How a batch enters its branch's part of a relay.
//!
//! Layer: data plane.
//!
//! - **Owns.** The one order of steps in which every batch enters a part, whether a producer here
//!   made it or another node delivered it: its turn in the branch's line, the permits of the
//!   relay's gates, the check that its way in still holds, and storing it. And the way of a
//!   producer's batch to its relay unit's owner, here or on another node, whichever it is by then.
//! - **Depends on.** The relay's part and its unit's gates and routes, the delivery to an owner on
//!   another node, and the relay's held-message ranges.
//! - **Must not know.** What a reader does with a batch, how a payload travels, or placement policy.
//!
//! A sender never holds a permit while it waits. It takes its turn first. One that then finds a gate
//! closed gives back the permits it took, keeps its turn and waits for the gate. So a hold waits
//! for no sender that waits, and a hold costs no sender its turn. From the last permit to the stored
//! batch nothing waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch enters its relay through these steps on the handle its sender bound"
    )
)]

use nervix_interconnect::{RelayAdmission, RelayAdmissionDecision, RoutedReader, RoutedSessions};
use nervix_relay_channel::{PlacesClosed, Reserved, TryTake};

use super::{
    relay_boundary::OwnerDelivery,
    relay_held_messages::RelayHeldMessages,
    relay_part::{Audience, RelayEnd, RelayPart},
    relay_transit::RelayTransitStay,
    relay_unit::{GatePermits, OwnerRoute},
    *,
};

/// Tells the producer of a batch that the batch waits for nothing of its relay on this node any
/// more: the relay holds it here, or it is on its way to the relay's owner on another node.
///
/// Until then the batch waits for its place, or for its turn on its branch's way to that owner, or at
/// a closed gate. A batch that never gets past them announces nothing. Its sending ends.
#[derive(Debug, Clone)]
pub(super) struct Departure(CancellationToken);

impl Departure {
    pub(super) fn new() -> Self {
        Self(CancellationToken::new())
    }

    fn announce(&self) {
        self.0.cancel();
    }

    /// Resolves once the batch departed.
    pub(super) async fn announced(&self) {
        self.0.cancelled().await;
    }
}

/// A batch that a producer on this node sends into its branch's part of a relay.
#[derive(Clone, Copy)]
pub(super) struct Sending<'a> {
    pub(super) runtime: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    pub(super) part: &'a RelayPart,
    pub(super) batch: &'a RelayRecordBatch,
    /// Ends the batch's waits when the producer has a lifetime of its own.
    pub(super) producer: Option<&'a CancellationToken>,
    /// Told when the batch departs, for a producer that takes nothing further until then.
    pub(super) departure: Option<&'a Departure>,
}

impl Sending<'_> {
    /// Tells the producer, if it asked, that the batch waits here no longer.
    pub(super) fn depart(&self) {
        if let Some(departure) = self.departure {
            departure.announce();
        }
    }
}

/// A batch on its way into a part of this node.
#[derive(Clone, Copy)]
pub(super) struct Entrance<'part, 'a> {
    pub(super) runtime: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    pub(super) part: &'part RelayPart,
    pub(super) batch: &'a RelayRecordBatch,
    pub(super) entering: Entering<'a>,
    pub(super) sender: Sender<'a>,
}

/// What a batch is to the part it enters.
#[derive(Clone, Copy)]
pub(super) enum Entering<'a> {
    /// It enters the relay, whose unit this node owns while `route` is the unit's route. Its
    /// messages get their positions here, and every reader of the branch gets it.
    Relay { route: &'a StdArc<OwnerRoute> },
    /// It entered the relay at the unit's owner on another node, where its messages got the
    /// positions of `span`. That node sent it on to `readers`, which run here.
    Readers {
        span: RelayMessageSpan,
        readers: &'a [RoutedReader],
        sessions: RoutedSessions,
    },
}

/// Who sends a batch, whose end also ends the batch's waits.
#[derive(Clone, Copy)]
pub(super) enum Sender<'a> {
    /// A producer on this node, which may have a lifetime of its own.
    Producer(Option<&'a CancellationToken>),
    /// Another node delivers the batch, and can take it back until this node admits it.
    Delivery(&'a RelayAdmission),
}

impl Sender<'_> {
    /// Resolves once nobody sends the batch any more. The node that delivers a batch can also give
    /// up its wait for the answer after this node admitted the batch.
    pub(super) async fn gone(self) {
        match self {
            Self::Producer(Some(lifetime)) => lifetime.cancelled().await,
            Self::Producer(None) => std::future::pending().await,
            Self::Delivery(admission) => admission.cancelled().await,
        }
    }

    /// Makes the batch this node's for good, unless its sender took it back before.
    pub(super) fn admit(self) -> bool {
        match self {
            Self::Producer(_) => true,
            Self::Delivery(admission) => admission.admit() == RelayAdmissionDecision::Admitted,
        }
    }
}

/// Why a batch did not enter a part. Its sender was told nothing yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NotEntered {
    /// The producer ended, or the node that delivered the batch took it back.
    SenderGone,
    /// Another route replaced the one by which this node owned the relay's unit.
    RouteChanged,
    /// None of the readers the batch was sent to runs here.
    NoReader,
    /// An attached reader of the relay ended here although no drop destroyed it, so the batch's
    /// records would never be done.
    ReaderGone,
    /// The relay ended here.
    RelayEnded(RelayEnd),
}

/// Whether everyone a batch's records wait for got the batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reached {
    All,
    /// The owner on another node also named an attached reader that does not run here.
    SomeAreMissing,
}

/// A batch that is in its part.
///
/// Whoever brought the batch holds one share of its records and answers it once the batch is in. It
/// lets go of this only afterwards, unless something else of this node counts it until then: a stop
/// that finds the batch gone from the relay finds that answer on its way.
#[derive(Debug)]
#[must_use = "the relay counts the batch until this is dropped, for the answer of its sender"]
pub(super) struct Entered {
    pub(super) reached: Reached,
    _transit: Arc<RelayTransitStay>,
}

/// A batch's turn in a part, with the permits of every gate it passes.
pub(super) struct Entry<'part> {
    place: Reserved,
    _permits: GatePermits<'part>,
    /// Counts the batch among what waits for room, from its first wait until the relay counts it.
    _waiting: Option<nervix_execution::HeldBytes>,
}

impl<'part> Entrance<'part, '_> {
    /// Takes the batch through every step into the part.
    pub(super) async fn pass(
        &self,
        services: &RelayBoundaryServices,
    ) -> Result<Entered, NotEntered> {
        let entry = self.enter().await?;
        self.store(services, entry)
    }

    /// Waits for the batch's turn and then for the gates.
    pub(super) async fn enter(&self) -> Result<Entry<'part>, NotEntered> {
        let unit = self.part.unit();
        let held_messages = unit.relay().held_messages();
        let mut waiting = None;
        let place = match self.part.try_take_turn() {
            TryTake::Reserved(place) => place,
            TryTake::Taken => {
                waiting = Some(held_messages.wait_for_room(self.batch));
                match self.while_wanted(self.part.take_turn()).await? {
                    Ok(place) => place,
                    Err(PlacesClosed) => return Err(self.relay_ended()),
                }
            }
            TryTake::Closed => return Err(self.relay_ended()),
        };
        if let Entering::Relay { .. } = self.entering {
            let faults = &self.runtime.inner.fault_injection;
            faults.pause_owner_relay_fanout_if_armed(self.domain).await;
            faults
                .pause_owner_relay_partition_fanout_if_armed(self.domain, self.relay, unit.unit())
                .await;
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let passed = match self.entering {
                Entering::Relay { .. } => unit.try_pass_gates(self.part.fingerprint_of(self.batch)),
                Entering::Readers { .. } => unit.try_pass_arrival_gates(),
            };
            let closed = match passed {
                Ok(permits) => {
                    // Whoever moves the unit closes these gates and waits for their permits first,
                    // so what the permits find stays so until the batch is stored. The end of the
                    // relay here waits for no permit: the parts it finds take nothing more, and a
                    // sender whose part it missed finds the route ended.
                    if let Entering::Relay { route } = self.entering
                        && (!unit.is_current_route(route) || route.ended().is_cancelled())
                    {
                        return Err(NotEntered::RouteChanged);
                    }
                    return Ok(Entry {
                        place,
                        _permits: permits,
                        _waiting: waiting,
                    });
                }
                Err(closed) => closed,
            };
            if waiting.is_none() {
                waiting = Some(held_messages.wait_for_room(self.batch));
            }
            self.while_wanted(closed.wait_open()).await?;
        }
    }

    /// Runs `wait` for as long as the batch's sender still wants it here and its way in holds.
    async fn while_wanted<T>(
        &self,
        wait: impl std::future::Future<Output = T>,
    ) -> Result<T, NotEntered> {
        let route_ended = async {
            match self.entering {
                Entering::Relay { route } => route.ended().cancelled().await,
                Entering::Readers { .. } => std::future::pending().await,
            }
        };
        nervix_primitives::select! {
            biased;
            () = self.sender.gone() => Err(NotEntered::SenderGone),
            () = route_ended => Err(NotEntered::RouteChanged),
            outcome = wait => Ok(outcome),
        }
    }

    fn relay_ended(&self) -> NotEntered {
        NotEntered::RelayEnded(
            self.part
                .ended()
                .verified("a part closes its line only once it knows how the relay ended"),
        )
    }

    /// Stores the batch. A batch another node delivered is admitted in the same step, so it is
    /// admitted exactly when it is stored.
    pub(super) fn store(
        &self,
        services: &RelayBoundaryServices,
        entry: Entry<'part>,
    ) -> Result<Entered, NotEntered> {
        let unit = self.part.unit();
        let reached = self.who_gets_it()?;
        let held_messages = unit.relay().held_messages();
        held_messages.claim_borrowed(self.batch);
        let bytes = self.batch.held_bytes();
        let hold = match self.entering {
            Entering::Relay { .. } => {
                RelayHeldMessages::admit_local(held_messages, self.batch.message_count(), bytes)
            }
            Entering::Readers { span, .. } => {
                RelayHeldMessages::admit_routed(held_messages, span, bytes)
            }
        };
        let Some(hold) = hold else {
            return Err(NotEntered::RelayEnded(RelayEnd::Dropped));
        };
        // A drain that reads the relay after the sender heard that the relay took the batch finds
        // it counted, here or in what counts it next.
        let transit = Arc::new(RelayTransitStay::begin(unit.transit().clone()));
        let entered = Entered {
            reached,
            _transit: transit.clone(),
        };
        let runs = match self.entering {
            Entering::Relay { .. } => {
                let subscribers = services.subscribed_nodes(self.domain, self.relay);
                self.part.publish(
                    entry.place,
                    self.batch,
                    hold,
                    transit,
                    self.sender,
                    Audience::Everyone {
                        subscribers: &subscribers,
                    },
                )?
            }
            Entering::Readers {
                readers, sessions, ..
            } => self.part.publish(
                entry.place,
                self.batch,
                hold,
                transit,
                self.sender,
                Audience::Named { readers, sessions },
            )?,
        };
        services.start_forwards(self.domain, self.relay, self.part, runs);
        if let Entering::Relay { .. } = self.entering {
            self.observe();
            self.runtime
                .inner
                .fault_injection
                .mark_owner_relay_fanout_complete(self.domain);
        }
        Ok(entered)
    }

    /// Whether the batch reaches everyone its records wait for. It is asked under the permits, so no
    /// reader moves before the batch is stored. A reader that a drop destroyed here counts as one
    /// that got the batch, and the records wait for no detached one.
    fn who_gets_it(&self) -> Result<Reached, NotEntered> {
        let unit = self.part.unit();
        let of_unit = unit.readers().load();
        let of_relay = unit.relay().readers().load();
        let Entering::Readers { readers, .. } = self.entering else {
            let mut a_detached_one_is_gone = false;
            for (_, reader) in of_relay.readers().chain(of_unit.readers()) {
                if !reader.registration.is_gone() {
                    continue;
                }
                match reader.mode {
                    // The source sends the records again, so no other reader gets them before.
                    AckMode::Attached => return Err(NotEntered::ReaderGone),
                    AckMode::Detached => a_detached_one_is_gone = true,
                }
            }
            if a_detached_one_is_gone {
                warn!(
                    domain = self.domain.as_str(),
                    relay = self.relay.as_str(),
                    "detached runtime consumer receiver is unavailable"
                );
            }
            return Ok(Reached::All);
        };
        let mut here = false;
        let mut missing = false;
        for reader in readers {
            if of_unit.knows(&reader.node) || of_relay.knows(&reader.node) {
                here = true;
            } else if reader.mode == AckMode::Attached {
                missing = true;
            }
        }
        match (here, missing) {
            (true, false) => Ok(Reached::All),
            (true, true) => Ok(Reached::SomeAreMissing),
            (false, _) => Err(NotEntered::NoReader),
        }
    }

    /// Records the batch in the metric series of its branch and of the relay's unit.
    fn observe(&self) {
        let Some(metrics) = self.part.metrics(&self.runtime.inner.metrics) else {
            return;
        };
        metrics.observe_batch(
            self.batch.message_count(),
            self.batch.estimated_bytes(),
            self.batch.domain_timestamp(),
        );
        let usage = self.part.usage();
        metrics.observe_buffer(usage.taken, usage.capacity.get());
    }
}

impl RelayBoundaryServices {
    /// Sends a producer's batch into the relay, through this node's part when this node owns the
    /// relay's unit and to the unit's owner otherwise. A route that changes while the batch waits
    /// sends it on to the owner it names now.
    ///
    /// The producer keeps its own share of every acknowledgement and answers it once the batch is
    /// in the relay. The rows of a refusal are answered already.
    pub(super) async fn send(&self, sending: Sending<'_>) -> RelayDispatchResult {
        // The rows still on their way, once an owner took the others before its route ended.
        let mut left: Option<Box<RelayRecordBatch>> = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let batch = left.as_deref().unwrap_or(sending.batch);
            if self.is_dropped() {
                return Ok(());
            }
            let unit = sending.part.unit();
            let route = unit.owner_route();
            if route.ended().is_cancelled() && unit.is_current_route(&route) {
                // A route is replaced before it ends, except at the end of the relay here.
                return RelayRejection::refuse(batch, RelayRefusal::ServiceLifetimeEnded);
            }
            if !route.is_local(self.local_node()) {
                // A delivery to another node is one allocation of its own, so that a batch that stays
                // here does not carry its size through every step that sends it.
                let delivery =
                    Box::pin(self.deliver_to_owner(Sending { batch, ..sending }, &route));
                // An owner reports a record alive to its source from its admission until it answers
                // it. The producer's share of the record goes on until the last row of the batch is
                // in the relay, though, and nobody but this node can speak for it. So this node
                // reports every row of the producer's batch, those included that an owner took
                // already. An ingestor's `ACK TIMEOUT` therefore measures how long a record makes no
                // progress, not how long its batch takes to reach its owner.
                let delivery = self
                    .remote_ack_timing
                    .keep_alive_while_pending(sending.batch, delivery);
                match delivery.await {
                    OwnerDelivery::Admitted => return Ok(()),
                    OwnerDelivery::Failed(rejection) => return Err(rejection),
                    OwnerDelivery::Rerouted(rows) => left = Some(rows),
                }
                continue;
            }
            if self.remote_dispatcher.is_none() && !unit.remote_readers().is_empty() {
                return RelayRejection::refuse(batch, RelayRefusal::RemoteDispatcherUnavailable);
            }
            let entrance = Entrance {
                runtime: sending.runtime,
                domain: sending.domain,
                relay: sending.relay,
                part: sending.part,
                batch,
                entering: Entering::Relay { route: &route },
                sender: Sender::Producer(sending.producer),
            };
            let mut entry = std::pin::pin!(entrance.pass(self));
            let entered = if left.is_some() {
                // The unit moved here after its former owner took the batch's other rows. The
                // producer's share of those goes on as well until the rest has its place, and
                // nobody but this node can speak for it.
                self.remote_ack_timing
                    .keep_alive_while_pending(sending.batch, entry.as_mut())
                    .await
            } else {
                entry.await
            };
            let refusal = match entered {
                // The producer counts the batch among its own work until it answered its share.
                Ok(_) => {
                    sending.depart();
                    return Ok(());
                }
                Err(NotEntered::RelayEnded(RelayEnd::Dropped)) => return Ok(()),
                Err(NotEntered::RouteChanged) => continue,
                Err(NotEntered::SenderGone) => RelayRefusal::ProducerLifetimeEnded,
                Err(NotEntered::RelayEnded(RelayEnd::Stopped)) => {
                    RelayRefusal::ServiceLifetimeEnded
                }
                Err(NotEntered::NoReader) => RelayRefusal::NoAttachedConsumerOnNode,
                Err(NotEntered::ReaderGone) => RelayRefusal::ReaderEnded,
            };
            return RelayRejection::refuse(batch, refusal);
        }
    }

    /// The name of this node, when it is part of a cluster.
    pub(super) fn local_node(&self) -> Option<&ClusterNodeName> {
        self.remote_dispatcher
            .as_deref()
            .map(RemoteDispatcher::local_node_id)
    }

    /// The other nodes on which a session reads the relay.
    pub(super) fn subscribed_nodes(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> Vec<ClusterNodeName> {
        let Some(dispatcher) = &self.remote_dispatcher else {
            return Vec::new();
        };
        let interest = dispatcher.cluster.subscription_interest_index();
        let Some(nodes) = interest.nodes(domain.as_str(), relay.as_str()) else {
            return Vec::new();
        };
        let mut others = Vec::with_capacity(nodes.len());
        for node in nodes.keys() {
            if node != dispatcher.local_node_id() {
                others.push(node.clone());
            }
        }
        others
    }
}
