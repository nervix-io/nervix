//! A relay owner's hand-on of one batch: to this node's audiences at once (sessions and runtime
//! consumers side by side), and to the batch's remote consumers once it holds each destination's
//! delivery channel, on a task of its own.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which sessions read a batch, handing it to them and to runtime consumers side by
//!   side, taking a batch's remote delivery channels in the order its owner buffer holds the
//!   batches, the delivery that keeps the batch's hand-on permits and the owner's count of it until
//!   the remote consumers admitted it, the parts a batch is handed on in, in order, when this node
//!   can never hold all of its delivery to a remote consumer at once, the owner's refusal of the
//!   rows of a unit whose state was left behind, when the batch is answered and stops keeping its
//!   branch alive, and what follows the batch's whole fan-out.
//! - **Depends on.** The relay boundary's services, its remote consumer channels, subscription
//!   channels, the owner's branch state, and the orders and the tenure the owner follows.
//! - **Must not know.** Plexus text, transactions, consensus operations, session queues, or
//!   connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "relay membership and channel installation establish retained branch and \
                  delivery handles"
    )
)]

use super::{routed::RoutedDeliveryTurns, *};
use crate::runtime::{
    relay_batch::CutRelayBatch,
    relay_batch_parts::{PartsOut, SentPart},
    remote_dispatch::RemoteDispatchError,
};

/// Whom a batch is handed on to.
#[derive(Debug, Clone, Copy)]
enum HandOn<'a> {
    /// The relay's owner hands on what it took, to every reader in the cluster.
    ToCluster {
        domain: &'a DomainName,
        relay: &'a RelayName,
        /// What the deliveries to other nodes' sessions reserve through.
        executor: &'a Executor,
    },
    /// The owner on another node routed the batch here, for the readers of this node.
    ToThisNode,
}

/// What the sessions that read a relay get of one batch.
struct SessionRows<'a> {
    /// The rows without their acknowledgements, which keep no branch alive.
    rows: RelayRecordBatch,
    /// The other nodes with sessions that read the relay, if any has one.
    elsewhere: Option<SubscribedNodes<'a>>,
}

/// The other nodes with sessions that read a relay, and how one batch goes to them.
pub(in crate::runtime) struct SubscribedNodes<'a> {
    pub(in crate::runtime) domain: &'a DomainName,
    pub(in crate::runtime) relay: &'a RelayName,
    pub(in crate::runtime) channels: StdArc<SubscriptionChannels>,
    /// The executor the deliveries reserve through.
    pub(in crate::runtime) executor: &'a Executor,
}

/// What a relay's owner is told while it runs. It asks again for each part of a batch, since the
/// answer can change between two of them.
#[derive(Clone, Copy)]
pub(super) struct ToldOwner<'a> {
    /// Whether it hands on in spite of a hold that keeps hand-on back.
    pub(super) orders: &'a watch::Receiver<RelayOwnerOrder>,
    /// Whether the state the relay's rows end in here is left behind.
    pub(super) tenure: &'a watch::Receiver<UnitTenure>,
    /// The relay unit's executor, which deliveries to remote consumers reserve through.
    pub(super) executor: &'a Executor,
    /// What deliveries to other nodes' sessions reserve through: it counts for the same unit,
    /// outside whatever quiesce holds that unit.
    pub(super) session_executor: &'a Executor,
}

/// Rows of one batch whose turn it is to be handed on.
pub(super) enum RowsToHandOn {
    /// A whole batch, of which no audience has anything yet.
    Batch(RelayRecordBatch),
    /// The rows of a batch in parts that no part has taken yet.
    Rest(RelayRecordBatch),
}

impl RowsToHandOn {
    pub(super) fn batch(&self) -> &RelayRecordBatch {
        match self {
            Self::Batch(batch) | Self::Rest(batch) => batch,
        }
    }

    fn into_batch(self) -> RelayRecordBatch {
        match self {
            Self::Batch(batch) | Self::Rest(batch) => batch,
        }
    }
}

/// What handing a batch on to this node's audiences left to do.
pub(super) struct OwnerHandOn {
    /// What became of the rows that were handed on: the whole batch, or its first part.
    pub(super) part: PartHandOn,
    /// The rows after that part, which no audience has yet, when this node can never hold the
    /// batch's delivery to each of its remote consumers.
    pub(super) rest: Option<RelayRecordBatch>,
    /// What any remote consumer still has to answer for this part when the batch goes in parts
    /// and sessions read the relay beside those consumers.
    sent: SentPart,
    /// Whether sessions read this part, so the owner checks whether their branch has ended.
    left_to_sessions: bool,
}

/// Which relay unit's batch is being finished in parts, and which branch to report ended if its
/// sessions read a part.
pub(super) struct OwnerPartTarget<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    pub(super) unit: Unit,
    pub(super) fault_injection: &'a ConfiguredFaultInjection,
    pub(super) ended: Option<EndedBranchNotice<'a>>,
}

/// What finishing a batch in parts needs to tell nodes with sessions if the branch ends.
#[derive(Clone, Copy)]
pub(super) struct EndedBranchNotice<'a> {
    runtime: &'a Runtime,
    parametrizer: &'a ParametrizerName,
    key: &'a BranchKey,
    branch: &'a crate::runtime::branch_work::BranchWork,
}

/// How far rows a hand-on took have come.
pub(super) enum PartHandOn {
    /// The rows were handed on, or refused, here, and none of them is on its way.
    Done(RelayDispatchResult),
    /// The rows still go to the remote consumers whose delivery channels the hand-on took.
    Remote(Box<RemoteHandOn>),
    /// An active consumer of the unit is unplaced while the domain is stopping on this node, so
    /// the owner task holds these rows until placement returns or teardown cuts them.
    HoldWhileStopping(RelayRecordBatch),
}

/// The delivery of rows to the remote consumers of their unit, once their hand-on took the
/// delivery channel of each destination. It keeps the hand-on permits until those consumers
/// admitted the rows, so a fence that waits for the relay's hand-on waits for this delivery.
pub(super) struct RemoteHandOn {
    domain: DomainName,
    unit: Unit,
    rows: OwnedRows,
    _permits: OwnerHandOnPermits,
    channels: RemoteDeliveryChannels,
    executor: Executor,
}

/// Rows the owner hands on, with what it answers for them itself once every reader has them.
struct OwnedRows {
    rows: RelayRecordBatch,
    /// The shares of the rows that a unit whose state was left behind refuses.
    refused: Option<Vec<AckSet>>,
}

impl OwnedRows {
    /// The rows, as an owner of `tenure` answers for them from now on.
    ///
    /// Another node can have gone on without the state these rows end in here. They still reach
    /// every reader, and beside the answers of those this owner gives one of its own, a refusal:
    /// each row's source sends it again, and it reaches the state that goes on.
    fn under(tenure: &watch::Receiver<UnitTenure>, rows: RelayRecordBatch) -> Self {
        let refused = UnitTenure::loses_state(tenure).then(|| rows.attached_acks());
        Self { rows, refused }
    }

    /// Answers the owner's shares of the rows, which every reader has by now.
    fn answer(self) {
        let Self { rows, refused } = self;
        rows.ack_success();
        let Some(refused) = refused else {
            return;
        };
        let reason = RelayRefusal::StateLeftBehind.to_string();
        for ack in &refused {
            ack.no_ack(reason.clone());
        }
    }
}

/// What handing a batch of the owner buffer on left to do.
pub(super) enum RelayOwnerBatchHandOn {
    /// Nothing of the batch is on its way any more.
    Done(RelayDispatchResult),
    /// The batch still goes to remote consumers.
    Remote(RelayOwnerRemoteHandOn),
    /// An active consumer of the unit is unplaced while the domain is stopping on this node, so
    /// the owner task holds this batch until placement returns or teardown cuts it.
    HoldWhileStopping(RelayRecordBatch),
}

/// A batch of the owner buffer, of a branch the partition holds or of unparametrized work, on its
/// way to remote consumers.
pub(super) struct RelayOwnerRemoteHandOn {
    remote: Box<RemoteHandOn>,
}

impl RelayOwnerRemoteHandOn {
    /// Delivers the batch to its remote consumers and finishes its fan-out.
    pub(super) async fn deliver(
        self,
        runtime: &Runtime,
        services: &RelayBoundaryServices,
    ) -> RelayDispatchResult {
        let domain = self.remote.domain.clone();
        let result = self.remote.deliver(services, None).await;
        runtime.finish_owner_batch(&domain, services, &None);
        result
    }
}

/// One delivery of the owner's to remote consumers, on a task of its own.
pub(super) struct RelayOwnerDelivery;

impl RelayOwnerDelivery {
    /// Delivers the batch of `remote` and keeps `completion`, the owner's count of the batch, until
    /// it ends, so a drain sees the batch while it is on its way.
    pub(super) async fn run(
        remote: RelayOwnerRemoteHandOn,
        runtime: Runtime,
        services: Arc<RelayBoundaryServices>,
        completion: RelayOwnerBatchCompletion,
    ) {
        remote.deliver(&runtime, &services).await.discarded(
            "the batch is acknowledged inside the fanout, and the owner task has no second \
             consumer for a rejected copy",
        );
        drop(completion);
    }
}

impl RemoteHandOn {
    /// Delivers the rows whose channels this hand-on took, and then answers the owner's share of
    /// them, as the owner's fan-out does once every audience has them. `part`, given for the rows of
    /// a batch in parts, gets what each consumer was sent and has to answer.
    pub(super) async fn deliver(
        self,
        services: &RelayBoundaryServices,
        part: Option<&mut SentPart>,
    ) -> RelayDispatchResult {
        let Self {
            domain,
            unit,
            rows,
            _permits,
            channels,
            executor,
        } = self;
        let result = services
            .deliver_through_channels(&domain, unit, &rows.rows, channels, &executor, part)
            .await;
        rows.answer();
        result
    }
}

impl PartHandOn {
    /// Delivers the rows as [`RemoteHandOn::deliver`] does, when any of them is on its way.
    async fn deliver(
        self,
        services: &RelayBoundaryServices,
        part: Option<&mut SentPart>,
    ) -> RelayDispatchResult {
        match self {
            Self::Done(result) => result,
            Self::Remote(remote) => remote.deliver(services, part).await,
            Self::HoldWhileStopping(_) => {
                unreachable!("finish_owner_hand_on never receives a held-for-stopping part")
            }
        }
    }
}

impl RelayBoundaryServices {
    /// Hands the rows of `next` on to this node's subscriptions and runtime consumers, and takes the
    /// delivery channel of each remote consumer destination of their unit, in the order the
    /// destinations are listed. A later batch of the same branch therefore reaches each destination
    /// after this one, whenever the delivery to the remote consumers runs.
    ///
    /// When sessions read the relay, sessions and runtime consumers receive the rows side by side:
    /// a session with room sees what a runtime consumer has no room for yet, and neither the
    /// consumers nor the rows' branch wait for a session that stopped reading.
    ///
    /// When this node can never hold the batch's delivery to one of its remote consumers, only its
    /// first rows are handed on, to every audience alike, and the rows after them come back:
    /// [`Self::finish_owner_hand_on`] hands them on.
    pub(super) async fn hand_owner_batch_on(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        next: RowsToHandOn,
        fault_injection: &ConfiguredFaultInjection,
        told: ToldOwner<'_>,
    ) -> OwnerHandOn {
        self.hand_owner_batch_on_with_stopping(
            OwnerFanoutTarget {
                domain,
                relay,
                unit,
            },
            next,
            fault_injection,
            told,
            None,
        )
        .await
    }

    /// Hands `next` on, pausing via backpressure (without holding hand-on permits) while an active
    /// consumer of `unit` has no assigned cluster node, or yielding
    /// [`PartHandOn::HoldWhileStopping`] when `domain_stopping` signals a stop on this node so the
    /// owner task can drain blocked upstream routes into its held queue.
    pub(super) async fn hand_owner_batch_on_with_stopping(
        &self,
        target: OwnerFanoutTarget<'_>,
        next: RowsToHandOn,
        fault_injection: &ConfiguredFaultInjection,
        told: ToldOwner<'_>,
        mut domain_stopping: Option<&mut watch::Receiver<DomainStopping>>,
    ) -> OwnerHandOn {
        let OwnerFanoutTarget {
            domain,
            relay,
            unit,
        } = target;
        fault_injection
            .pause_owner_relay_fanout_if_armed(domain)
            .await;
        fault_injection
            .pause_owner_relay_partition_fanout_if_armed(domain, relay, unit)
            .await;
        let permits = loop {
            nervix_primitives::task::consume_budget().await;
            let permits = self.acquire_hand_on(unit, told.orders).await;
            if self.is_dropped() {
                next.into_batch().ack_success();
                return OwnerHandOn {
                    part: PartHandOn::Done(Ok(())),
                    rest: None,
                    sent: SentPart::default(),
                    left_to_sessions: false,
                };
            }
            if !self.fanout.has_unplaced_consumer(unit) {
                break permits;
            }
            // Subscribe and mark unchanged before dropping the hand-on permits so a schedule swap
            // that places or drops the consumer immediately after the gate opens cannot be missed.
            let mut unplaced_changes = self.fanout.subscribe_unplaced_consumers();
            unplaced_changes.mark_unchanged();
            drop(permits);
            match self
                .wait_unplaced_consumer_or_stop(
                    &mut unplaced_changes,
                    told.orders,
                    domain_stopping.as_deref_mut(),
                    next.batch(),
                )
                .await
            {
                UnplacedWaitOutcome::ConsumersChanged => {}
                UnplacedWaitOutcome::DomainStopping => {
                    return OwnerHandOn {
                        part: PartHandOn::HoldWhileStopping(next.into_batch()),
                        rest: None,
                        sent: SentPart::default(),
                        left_to_sessions: false,
                    };
                }
                UnplacedWaitOutcome::OwnerStopped => {
                    let batch = next.into_batch();
                    if self.is_dropped() {
                        batch.ack_success();
                        return OwnerHandOn {
                            part: PartHandOn::Done(Ok(())),
                            rest: None,
                            sent: SentPart::default(),
                            left_to_sessions: false,
                        };
                    }
                    let refused = RelayRejection::refuse(&batch, RelayRefusal::ConsumerUnplaced);
                    batch.ack_success();
                    return OwnerHandOn {
                        part: PartHandOn::Done(refused),
                        rest: None,
                        sent: SentPart::default(),
                        left_to_sessions: false,
                    };
                }
            }
        };
        // The permits keep the routes to the remote consumers, so what is decided for them here
        // holds for the whole hand-on, and every audience gets the same rows from it.
        let at_once = self.rows_handed_on_at_once(domain, unit, &next).await;
        let in_parts = matches!(next, RowsToHandOn::Rest(_));
        let mut batch = next.into_batch();
        // Only sessions read the relay when it took the batch, and a change has given it a
        // consumer since.
        if batch.is_left_to_sessions() && !self.only_sessions_read(unit) {
            batch.return_to_branch();
        }
        let (rows, rest) = if at_once < batch.acks.len() {
            let CutRelayBatch { first, rest } = batch.cut_after(at_once);
            debug!(
                domain = domain.as_str(),
                relay = relay.as_str(),
                scope = %BranchScope::from(&first.key),
                rows = at_once,
                rows_after = rest.acks.len(),
                "relay batch goes to its consumers in parts, as this node can never hold all of it \
                 at once"
            );
            (first, Some(rest))
        } else {
            (batch, None)
        };
        let in_parts = in_parts || rest.is_some();
        let mut owned = OwnedRows::under(told.tenure, rows);
        // A consumer here without room for these rows, or an earlier delivery of the branch that
        // holds a channel, can keep them for long. The owner holds the rows after them meanwhile
        // too, so it reports those alive to their sources.
        let after: &[AckSet] = match &rest {
            Some(rest) => &rest.acks,
            None => &[],
        };
        let to_cluster = HandOn::ToCluster {
            domain,
            relay,
            executor: told.session_executor,
        };
        let sessions = self.rows_for_sessions(to_cluster, unit, &owned.rows);
        let left_to_sessions = sessions.is_some();
        let mut sent = SentPart::default();
        let part = match sessions {
            None => {
                let handed_on_here = {
                    let handing_on = std::pin::pin!(async {
                        let rows = &owned.rows;
                        self.dispatch_local_runtime_consumers(unit, rows).await?;
                        Ok(self.take_remote_delivery_channels(unit, rows).await)
                    });
                    self.remote_ack_timing
                        .keep_alive_while_pending(after, handing_on)
                        .await
                };
                match handed_on_here {
                    Ok(Some(channels)) => PartHandOn::Remote(Box::new(RemoteHandOn {
                        domain: domain.clone(),
                        unit,
                        rows: owned,
                        _permits: permits,
                        channels,
                        executor: told.executor.clone(),
                    })),
                    Ok(None) => {
                        owned.answer();
                        PartHandOn::Done(Ok(()))
                    }
                    Err(failed) => {
                        owned.answer();
                        PartHandOn::Done(Err(failed))
                    }
                }
            }
            Some(sessions) => {
                let _permits = permits;
                let dispatched = {
                    let handing_on = std::pin::pin!(async {
                        let consumers = async {
                            let dispatched = self
                                .hand_cluster_runtime_consumers(
                                    domain,
                                    unit,
                                    &owned.rows,
                                    told.executor,
                                    in_parts.then_some(&mut sent),
                                )
                                .await
                                .map_err(RelayRejection::uncounted);
                            owned.rows.leave_to_sessions();
                            if let Some(refused) = &mut owned.refused {
                                for ack in refused {
                                    ack.leave_to_readers();
                                }
                            }
                            dispatched
                        };
                        // Few relays are read by a session, and the tasks of the others keep no
                        // room for it.
                        let sessions = Box::pin(self.hand_to_sessions(unit, sessions, None));
                        let ((), dispatched) =
                            futures_util::future::join(sessions, consumers).await;
                        dispatched
                    });
                    self.remote_ack_timing
                        .keep_alive_while_pending(after, handing_on)
                        .await
                };
                owned.answer();
                PartHandOn::Done(dispatched)
            }
        };
        OwnerHandOn {
            part,
            rest,
            sent,
            left_to_sessions,
        }
    }

    /// Finishes `hand_on`: delivers the rows it left on their way to their remote consumers and
    /// then hands on the rows after them, part by part, until none is left. The result is that of
    /// the first part that failed.
    ///
    /// Each part is a hand-on of its own, with the routes of its moment. A part that failed refuses
    /// its own rows only, and the rows after it go on as the owner's next batch would. Two parts are
    /// out at once, and the next one is handed on once the last row of either was answered, see
    /// [`PartsOut`], so a batch in parts never keeps more of this node's relay memory than the
    /// records of two parts take. Until then the rows after them hold no gate, no channel and no
    /// relay memory, and a swap passes between two parts.
    ///
    /// The rows after the parts wait for as long as rows of those are answered. Once none was for
    /// as long as a delivery may take, they fail, and the owner goes on with its next batch.
    pub(super) async fn finish_owner_hand_on(
        &self,
        target: OwnerPartTarget<'_>,
        hand_on: OwnerHandOn,
        told: ToldOwner<'_>,
    ) -> RelayDispatchResult {
        let OwnerPartTarget {
            domain,
            relay,
            unit,
            fault_injection,
            ended,
        } = target;
        let OwnerHandOn {
            mut part,
            mut rest,
            mut sent,
            mut left_to_sessions,
        } = hand_on;
        // A batch in parts leaves rows after its first one, and its last one is a part as well.
        let in_parts = rest.is_some();
        let mut out = PartsOut::default();
        let mut handed_on = Ok(());
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(after) = rest else {
                let last = part.deliver(self, in_parts.then_some(&mut sent)).await;
                if left_to_sessions && let Some(notice) = ended {
                    notice
                        .runtime
                        .tell_readers_of_ended_branch(
                            domain,
                            relay,
                            unit,
                            Some(notice.parametrizer),
                            Some(notice.key),
                            Some(notice.branch),
                        )
                        .await;
                }
                return handed_on.and(last);
            };
            // The owner holds the rows after the part until it hands them on, so it reports them
            // alive to their sources while the part is on its way and while they wait for it.
            let (delivered, waited) = {
                let turn = std::pin::pin!(async {
                    let delivered = part.deliver(self, Some(&mut sent)).await;
                    if left_to_sessions && let Some(notice) = ended {
                        notice
                            .runtime
                            .tell_readers_of_ended_branch(
                                domain,
                                relay,
                                unit,
                                Some(notice.parametrizer),
                                Some(notice.key),
                                Some(notice.branch),
                            )
                            .await;
                    }
                    self.show_that_a_part_left(unit, told.orders);
                    out.add(std::mem::take(&mut sent));
                    let waited = self.until_next_part(unit, &mut out, told.orders).await;
                    (delivered, waited)
                });
                self.remote_ack_timing.keep_alive_while(&after, turn).await
            };
            handed_on = handed_on.and(delivered);
            if self.is_dropped() {
                // A drop removed the relay with every consumer of it, so the rows no part took yet
                // are released as done, like everything else its owner still held.
                after.ack_success();
                return handed_on;
            }
            if let Err(unanswered) = waited {
                warn!(
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    scope = %BranchScope::from(&after.key),
                    rows = after.acks.len(),
                    error = %format_args!("{unanswered:#}"),
                    "failed the rest of a relay batch that goes to its consumers in parts"
                );
                let refused = RelayRejection::undelivered(
                    after,
                    unanswered,
                    RelayRefusal::RemoteAcknowledgements,
                );
                return handed_on.and(Err(refused));
            }
            let next = RowsToHandOn::Rest(after);
            let hand_on = self
                .hand_owner_batch_on(domain, relay, unit, next, fault_injection, told)
                .await;
            part = hand_on.part;
            rest = hand_on.rest;
            sent = hand_on.sent;
            left_to_sessions = hand_on.left_to_sessions;
        }
    }

    /// Shows whoever waits for this owner, or for the relay, that a part of a batch left it. A swap
    /// allows an owner it ends, and a relay it has yet to hold, a set time for each batch, and a
    /// batch in parts can take longer than that in all.
    fn show_that_a_part_left(&self, unit: Unit, orders: &watch::Receiver<RelayOwnerOrder>) {
        self.transit_for_unit(unit).hand_on_part();
        RelayOwnerOrder::part_left(orders);
    }

    /// Waits until the rows after the parts `out` can be handed on: until those parts let them go,
    /// and the owner may hand on. It fails when the parts are answered no more.
    ///
    /// An owner told to hand on what it holds, or to end, waits for the parts as well. Every reader
    /// of the relay runs until the owner holds nothing any more, so the answers still come.
    async fn until_next_part(
        &self,
        unit: Unit,
        out: &mut PartsOut,
        orders: &watch::Receiver<RelayOwnerOrder>,
    ) -> Result<(), Report<RemoteDispatchError>> {
        let bound = self.remote_ack_timing.load().remote_relay_total_timeout;
        out.until_next_may_go(bound).await?;
        // The next part takes permits of its own, which it holds only while it is handed on.
        drop(self.acquire_hand_on(unit, orders).await);
        Ok(())
    }

    /// Takes the hand-on permits of `unit`'s gate and of the relay's gate for the relay's owner:
    /// once no hold keeps hand-on back, or in spite of one that `orders` have it hand on under.
    async fn acquire_hand_on(
        &self,
        unit: Unit,
        orders: &watch::Receiver<RelayOwnerOrder>,
    ) -> OwnerHandOnPermits {
        nervix_primitives::select! {
            biased;
            permits = self.acquire_owner_hand_on(unit) => permits,
            permits = self.acquire_ordered_hand_on(unit, orders) => permits,
        }
    }

    /// Hands a routed `batch` on to this node's sessions and runtime consumers side by side,
    /// honouring any turns taken before transport admission was acknowledged, and answers it.
    pub(super) async fn hand_routed_to_this_node(
        &self,
        unit: Unit,
        batch: &mut RelayRecordBatch,
        turns: Option<RoutedDeliveryTurns>,
    ) -> RelayDispatchResult {
        let (subscription_turn, attached_turn, detached_turn) = match turns {
            Some(turns) => (
                Some(turns.subscriptions),
                Some(turns.attached),
                Some(turns.detached),
            ),
            None => (None, None, None),
        };
        let sessions = self.rows_for_sessions(HandOn::ToThisNode, unit, batch);
        let read_by_sessions = sessions.is_some();
        let consumers = async {
            let dispatched = self
                .dispatch_routed_runtime_consumers(unit, batch, attached_turn, detached_turn)
                .await
                .map_err(RelayRejection::uncounted);
            if read_by_sessions {
                batch.leave_to_sessions();
            }
            dispatched
        };
        let dispatched = match sessions {
            None => {
                drop(subscription_turn);
                consumers.await
            }
            Some(sessions) => {
                let sessions = Box::pin(self.hand_to_sessions(unit, sessions, subscription_turn));
                let ((), dispatched) = futures_util::future::join(sessions, consumers).await;
                dispatched
            }
        };
        batch.ack_success();
        dispatched
    }

    /// Hands `batch` to this node's runtime consumers and then to the unit's remote consumers.
    async fn hand_cluster_runtime_consumers(
        &self,
        domain: &DomainName,
        unit: Unit,
        batch: &RelayRecordBatch,
        executor: &Executor,
        part: Option<&mut SentPart>,
    ) -> RelayDispatchResult {
        self.dispatch_local_runtime_consumers(unit, batch).await?;
        self.dispatch_remote_runtime_consumers_part(domain, unit, batch, executor, part)
            .await
    }

    /// What the sessions that read the relay now get of `batch`, or nothing while none does.
    fn rows_for_sessions<'a>(
        &self,
        to: HandOn<'a>,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> Option<SessionRows<'a>> {
        let elsewhere = match to {
            HandOn::ToCluster {
                domain,
                relay,
                executor,
            } => self.subscribed_nodes(domain, relay, unit, &batch.key, executor),
            HandOn::ToThisNode => None,
        };
        if elsewhere.is_none() && self.fanout.subscriptions().receiver_count() == 0 {
            return None;
        }
        Some(SessionRows {
            rows: batch.for_sessions(),
            elsewhere,
        })
    }

    /// The nodes the cluster knows to have a session that reads `relay`, with this node's channels
    /// to them for the branch of `key`.
    fn subscribed_nodes<'a>(
        &self,
        domain: &'a DomainName,
        relay: &'a RelayName,
        unit: Unit,
        key: &Option<BranchKey>,
        executor: &'a Executor,
    ) -> Option<SubscribedNodes<'a>> {
        let interests = self.remote_dispatcher.as_ref()?.subscription_interests();
        let channels = self.subscription_channels(key, unit, interests, domain, relay);
        channels.lead_to_subscribers().then_some(SubscribedNodes {
            domain,
            relay,
            channels,
            executor,
        })
    }

    /// Hands `sessions` their rows: those on this node first, then those on every other node.
    async fn hand_to_sessions(
        &self,
        unit: Unit,
        sessions: SessionRows<'_>,
        subscription_turn: Option<RelayTurn<RelayRecordBatch>>,
    ) {
        let SessionRows { rows, elsewhere } = sessions;
        if let Some(turn) = subscription_turn {
            self.fanout_local_subscriptions_with_turn(&rows, turn).await;
        } else {
            self.fanout_local_subscriptions(&rows).await;
        }
        if let Some(nodes) = elsewhere {
            self.fanout_remote_subscriptions(&nodes, unit, &rows).await;
        }
    }
}

impl Runtime {
    /// Hands one batch of the owner buffer on, as [`Self::fanout_relay_owner_batch`] does, up to
    /// its delivery to remote consumers, which it leaves to the caller once it took their channels.
    ///
    /// Two batches it finishes itself, so the owner takes no other batch before their last row was
    /// handed on: one of a branch the partition has removed, whose end retires the branch's
    /// channels, and one that goes in parts, whose rows the next batch must not overtake.
    pub(super) async fn hand_relay_owner_batch_on(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: &RelayBoundaryServices,
        branches: &mut RelayOwnerBranchState,
        batch: RelayRecordBatch,
    ) -> RelayOwnerBatchHandOn {
        self.hand_relay_owner_batch_on_with_stopping(
            OwnerFanoutTarget {
                domain,
                relay,
                unit,
            },
            services,
            branches,
            batch,
            None,
        )
        .await
    }

    pub(super) async fn hand_relay_owner_batch_on_with_stopping(
        &self,
        target: OwnerFanoutTarget<'_>,
        services: &RelayBoundaryServices,
        branches: &mut RelayOwnerBranchState,
        batch: RelayRecordBatch,
        domain_stopping: Option<&mut watch::Receiver<DomainStopping>>,
    ) -> RelayOwnerBatchHandOn {
        let OwnerFanoutTarget {
            domain,
            relay,
            unit,
        } = target;
        // A drop removed the relay with every consumer of it, so what its owner still holds is
        // released as done rather than handed on.
        if services.is_dropped() {
            batch.ack_success();
            return RelayOwnerBatchHandOn::Done(Ok(()));
        }
        let branch = match batch.key.as_ref() {
            Some(key) => self.follow_relay_owner_branch(domain, relay, unit, branches, key),
            None => RelayOwnerBatchBranch::Unparametrized,
        };
        let metrics = match &branch {
            RelayOwnerBatchBranch::Held(recorders) => {
                RelayMetricsHandle::from_recorders(recorders.clone())
            }
            RelayOwnerBatchBranch::Removed | RelayOwnerBatchBranch::Unparametrized => {
                branches.global_metrics.clone()
            }
        };
        metrics.observe_batch(
            batch.message_count(),
            batch.estimated_bytes(),
            batch.domain_timestamp(),
        );
        services.observe_owner_buffer_length(unit, &metrics);
        let removed = match branch {
            RelayOwnerBatchBranch::Removed => batch.key.clone(),
            RelayOwnerBatchBranch::Held(_) | RelayOwnerBatchBranch::Unparametrized => None,
        };
        let session_branch = branches
            .parametrizer
            .as_ref()
            .and_then(|_| Some((batch.key.clone()?, batch.acks.branch()?.clone())));
        let told = ToldOwner {
            orders: &branches.orders,
            tenure: &branches.tenure,
            executor: &branches.executor,
            session_executor: &branches.session_executor,
        };
        let faults = &self.inner.fault_injection;
        let whole = RowsToHandOn::Batch(batch);
        let hand_on = services
            .hand_owner_batch_on_with_stopping(target, whole, faults, told, domain_stopping)
            .await;
        match hand_on {
            OwnerHandOn {
                part: PartHandOn::HoldWhileStopping(held),
                rest: None,
                ..
            } => RelayOwnerBatchHandOn::HoldWhileStopping(held),
            OwnerHandOn {
                part: PartHandOn::Remote(remote),
                rest: None,
                ..
            } if removed.is_none() => {
                RelayOwnerBatchHandOn::Remote(RelayOwnerRemoteHandOn { remote })
            }
            OwnerHandOn {
                part: PartHandOn::Done(result),
                rest: None,
                left_to_sessions,
                ..
            } => {
                self.finish_owner_batch(domain, services, &removed);
                if left_to_sessions && let Some((key, branch)) = &session_branch {
                    self.tell_readers_of_ended_branch(
                        domain,
                        relay,
                        unit,
                        branches.parametrizer.as_ref(),
                        Some(key),
                        Some(branch),
                    )
                    .await;
                }
                RelayOwnerBatchHandOn::Done(result)
            }
            // Few batches get here, so what is left of one waits on the heap, and the task of every
            // owner keeps no room for it.
            hand_on => {
                let ended = branches
                    .parametrizer
                    .as_ref()
                    .zip(session_branch.as_ref())
                    .map(|(parametrizer, (key, branch))| EndedBranchNotice {
                        runtime: self,
                        parametrizer,
                        key,
                        branch,
                    });
                let target = OwnerPartTarget {
                    domain,
                    relay,
                    unit,
                    fault_injection: faults,
                    ended,
                };
                let result = Box::pin(services.finish_owner_hand_on(target, hand_on, told)).await;
                self.finish_owner_batch(domain, services, &removed);
                RelayOwnerBatchHandOn::Done(result)
            }
        }
    }

    /// What follows a batch's whole fan-out: the test hook that observes its end and, for a batch
    /// of `removed`, a branch the partition removed, the end of the channels its delivery bound
    /// here, which wait for no removal this owner has already seen.
    fn finish_owner_batch(
        &self,
        domain: &DomainName,
        services: &RelayBoundaryServices,
        removed: &Option<BranchKey>,
    ) {
        self.inner
            .fault_injection
            .mark_owner_relay_fanout_complete(domain);
        if removed.is_some() {
            services.remove_branch_slots(removed);
        }
    }
}
