//! Delivering a relay's batches to the other nodes that read them.
//!
//! Layer: data plane.
//!
//! - **Owns.** The run that delivers one branch's batches to one other node, one after another, and
//!   what becomes of the rows the other node did not take.
//! - **Depends on.** The relay's part, which queues the batches and moves them on when their readers
//!   move, and the remote dispatcher, which delivers a batch and says how many of its rows the other
//!   node admitted.
//! - **Must not know.** How a batch got into the relay, who reads it on the other node, or placement
//!   policy.
//!
//! A batch that a run took holds no place in the relay any more. It is the run's until the other
//! node admitted it, and that node's afterwards. A batch the other node certainly did not take goes
//! back to the head of its queue when it has another way to go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch for a reader on another node is delivered by its branch's run"
    )
)]

use std::ops::Range;

use nervix_interconnect::{
    RelayDelivery, RelayPayloadRoute, RoutedReader, RoutedRelayBatch, SessionHandOver,
};
use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

use super::{
    reconnect_backoff::AcknowledgementKeepalive,
    relay_batch_delivery::{BatchDelivery, DeliveryEnd},
    relay_batch_parts::{PartsOut, SentPart},
    relay_boundary::{RelayDeliveryChannel, StandstillEnd, payload_branch},
    relay_delivery_charge::{DeliveryCourse, PayloadOf},
    relay_part::{
        Forward, ForwardKind, ForwardTarget, ForwardedBatch, NextForward, PartUse, Recipients,
        RelayEnd, RelayPart, RunsToStart,
    },
    relay_slicing::{EncodedRelayBody, OutboundRelayBody},
    remote_dispatch::RemoteDispatchError,
    *,
};

/// How many of a batch's leading rows its receiver has admitted so far.
#[derive(Debug, Default)]
struct AdmittedRows(AtomicUsize);

impl AdmittedRows {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    fn are_now(&self, rows: usize) {
        self.0.store(rows, Ordering::Relaxed);
    }
}

/// The rows of a batch that its receiver has not admitted yet — plus any attached batches queued
/// behind it in the same branch's forwarding queue — reported alive while the delivery waits.
struct UnadmittedRows<'a> {
    batch: &'a RelayRecordBatch,
    admitted: &'a AdmittedRows,
    part: &'a RelayPart,
    target: &'a ForwardTarget,
}

impl AcknowledgementKeepalive for UnadmittedRows<'_> {
    fn needs_keepalive(&self) -> bool {
        self.batch.needs_keepalive() || self.part.has_waiting_keepalive(self.target)
    }

    fn keep_alive(&self) {
        for acks in &self.batch.acks[self.admitted.count()..] {
            acks.ack_alive();
        }
        self.part.keep_alive_waiting(self.target);
    }
}

/// Delivers one branch's batches to one other node in the order the branch's part stored them. It
/// ends when the queue is empty or its route was withdrawn.
struct ForwardRun {
    dispatcher: StdArc<RemoteDispatcher>,
    timing: SharedRemoteAckTiming,
    domain: DomainName,
    relay: RelayName,
    target: ForwardTarget,
    /// Keeps the part while the run works on it.
    part: PartUse,
}

/// What becomes of the rows the other node did not take.
enum LeftOver {
    /// They go back to the head of their queue: whoever withdrew their route moves them on, or the
    /// node they were for came back to the cluster.
    GoesBack,
    /// Nobody waits any longer until the sessions there take them.
    GoesBackOffered,
    /// The delivery failed for good.
    Fails(Report<RemoteDispatchError>),
}

impl RelayBoundaryServices {
    /// Starts the runs that `part` found missing when it queued batches for other nodes.
    pub(super) fn start_forwards(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        part: &RelayPart,
        runs: RunsToStart,
    ) {
        for target in runs.0 {
            let dispatcher = self
                .remote_dispatcher
                .as_ref()
                .verified("a batch is queued for another node only on a node that is in a cluster");
            let Some(part) = part.begin_use() else {
                // The relay ended meanwhile, and answered what was queued.
                return;
            };
            let run = ForwardRun {
                dispatcher: dispatcher.clone(),
                timing: self.remote_ack_timing.clone(),
                domain: domain.clone(),
                relay: relay.clone(),
                target,
                part,
            };
            self.shared().forwards().spawn(run.run());
        }
    }
}

impl ForwardRun {
    async fn run(self) {
        let part = self.part.part();
        loop {
            nervix_primitives::task::consume_budget().await;
            self.dispatcher
                .fault_injection
                .wait_while_relay_forwards_are_held(&self.domain)
                .await;
            let Forward {
                batch,
                slot,
                under_way,
            } = match part.next_forward(&self.target) {
                NextForward::Deliver(forward) => forward,
                NextForward::After(next_left) => {
                    next_left.cancelled().await;
                    continue;
                }
                NextForward::Nothing => return,
            };
            if let Some(left) = self.deliver(batch, &slot).await {
                part.return_forward(&self.target, left);
            }
            // Whoever withdraws the batch's route waits for this. The other node has the batch by
            // now, or it is back in its queue.
            drop(under_way);
        }
    }

    /// Delivers `batch`, and gives back the rows that have another way to go.
    async fn deliver(
        &self,
        batch: ForwardedBatch,
        slot: &RelayOutboundSlot,
    ) -> Option<ForwardedBatch> {
        match &batch.recipients {
            Recipients::Readers { .. } => match batch.recipients.mode() {
                // The other node reports the records alive to their sources once it admitted them,
                // and not before, so this node does while their delivery waits.
                AckMode::Attached => {
                    let stored = batch.stored.clone();
                    let admitted = AdmittedRows::default();
                    let unadmitted = UnadmittedRows {
                        batch: stored.batch(),
                        admitted: &admitted,
                        part: self.part.part(),
                        target: &self.target,
                    };
                    self.timing
                        .keep_alive_while_pending(
                            &unadmitted,
                            self.send(batch, slot, Some(&admitted)),
                        )
                        .await
                }
                AckMode::Detached => self.send(batch, slot, None).await,
            },
            // A node that withdrew its interest takes nothing more, so its delivery is given up
            // where it stands. The transport asks that node on its own to cancel what the delivery
            // started there.
            Recipients::Sessions(_) => {
                let withdrawn = self.dispatcher.subscription_interest.until_withdrawn(
                    &self.target.node,
                    self.domain.as_str(),
                    self.relay.as_str(),
                );
                nervix_primitives::select! {
                    biased;
                    () = withdrawn => {
                        debug!(
                            target_node = %self.target.node,
                            domain = self.domain.as_str(),
                            relay = self.relay.as_str(),
                            "a subscriber node withdrew its interest in the relay, so the delivery to it ended"
                        );
                        None
                    }
                    left = self.send(batch, slot, None) => left,
                }
            }
        }
    }

    async fn send(
        &self,
        batch: ForwardedBatch,
        slot: &RelayOutboundSlot,
        admitted_so_far: Option<&AdmittedRows>,
    ) -> Option<ForwardedBatch> {
        let stored = batch.stored.clone();
        let records = stored.batch();
        let Some(hold) = &records.relay_hold else {
            // A drop destroyed the relay while part of this batch was on its way, and reported the
            // rest.
            batch.settle(RelayEnd::Dropped);
            return None;
        };
        let first_message = hold.first();
        let base_route = match &batch.recipients {
            Recipients::Readers {
                readers, sessions, ..
            } => {
                let mut named = Vec::with_capacity(readers.len());
                for (node, mode) in readers.iter() {
                    named.push(RoutedReader {
                        node: node.clone(),
                        mode: *mode,
                    });
                }
                RelayPayloadRoute::Routed(Box::new(RoutedRelayBatch {
                    first: first_message,
                    readers: named,
                    sessions: *sessions,
                }))
            }
            Recipients::Sessions(hand_over) => RelayPayloadRoute::SubscriptionFanout(*hand_over),
        };
        let part = self.part.part();
        let owned = part.unit().owned_metrics();
        let fallback_executor;
        let executor = match (&batch.recipients, owned.as_deref()) {
            (Recipients::Readers { .. }, Some(owned)) => &owned.executor,
            (Recipients::Sessions(_), Some(owned)) => &owned.session_executor,
            (_, None) => {
                fallback_executor = self
                    .dispatcher
                    .executor()
                    .counting_for(part.unit().relay().held_messages().memory());
                &fallback_executor
            }
        };
        let channel = RelayDeliveryChannel::new(slot, None, executor);
        let timing = self.dispatcher.registry.timing();
        let unit = part.unit().unit();
        let branch = payload_branch(records);
        let key = BranchKey::to_remote_key(&records.key);
        let attached = batch.recipients.mode() == AckMode::Attached;
        let payload_of = |rows: Range<usize>,
                          encoded: EncodedRelayBody,
                          acks: Vec<Option<RemoteAckRegistration>>,
                          delivery: RelayDelivery| {
            let route = match &base_route {
                RelayPayloadRoute::Routed(routed) => {
                    let first = routed
                        .first
                        .offset(rows.start.arch_into())
                        .assured("a relay numbers every message of a batch before forwarding it");
                    RelayPayloadRoute::Routed(Box::new(RoutedRelayBatch {
                        first,
                        readers: routed.readers.clone(),
                        sessions: routed.sessions,
                    }))
                }
                other => other.clone(),
            };
            RelayPayload {
                ack_timing: timing,
                decoded_bytes: encoded.decoded_bytes,
                delivery,
                route,
                domain: self.domain.clone(),
                relay: self.relay.clone(),
                unit,
                branch,
                key: key.clone(),
                batch_ipc: encoded.batch_ipc,
                metadata: records.metadata.slice(rows.start, rows.len()).to_remote(),
                acks,
                admission: None,
            }
        };

        let total_rows = records.acks.len();
        let mut whole_outbound = OutboundRelayBody::new(&records.batch);
        let shares_slice: &[AckSet] = if attached { &records.acks } else { &[] };
        let delivers_whole = self
            .dispatcher
            .delivers_whole(
                &self.target.node,
                &whole_outbound,
                shares_slice,
                &payload_of,
            )
            .await;

        if delivers_whole {
            let Some(turn) = slot.lock_for_delivery().await else {
                return Some(batch);
            };
            let deadline = self.dispatcher.delivery_deadline(timing);
            let course = DeliveryCourse {
                node: &self.target.node,
                channel,
                deadline,
                timing,
                parts_memory: None,
            };
            let refused_state =
                (attached && part.unit().loses_state()).then(|| records.attached_acks());
            let shares = attached.then(|| records.acks.to_vec());
            let end = self
                .dispatcher
                .deliver_batch(course, &mut whole_outbound, shares, &payload_of)
                .await;
            drop(turn);
            let admitted_in_part = match &end {
                BatchDelivery::Admitted(_) => total_rows,
                BatchDelivery::Ended(undelivered) => undelivered.records.admitted_rows(),
            };
            refuse_state_left_behind(refused_state, admitted_in_part);
            let left = self
                .finish_delivery(batch, 0, end, channel, deadline, admitted_so_far)
                .await;
            if left.is_none() && self.target.kind == ForwardKind::Sessions {
                self.tell_if_branch_ended(records).await;
            }
            return left;
        }

        // Large batch whose row records exceed this node's transfer memory: deliver in parts of
        // `rows_in_a_part` rows, keeping at most `PARTS_OUT` parts in flight simultaneously.
        self.send_in_parts(
            batch,
            attached,
            channel,
            timing,
            admitted_so_far,
            &payload_of,
        )
        .await
    }

    async fn send_in_parts(
        &self,
        batch: ForwardedBatch,
        attached: bool,
        channel: RelayDeliveryChannel<'_>,
        timing: nervix_models::RemoteAckTiming,
        admitted_so_far: Option<&AdmittedRows>,
        payload_of: &PayloadOf<'_>,
    ) -> Option<ForwardedBatch> {
        let part = self.part.part();
        let stored = batch.stored.clone();
        let records = stored.batch();
        let total_rows = records.acks.len();
        let part_size = self.dispatcher.rows_in_a_part([&self.target.node]);
        let mut offset = 0_usize;
        let mut out = PartsOut::default();
        while offset < total_rows {
            nervix_primitives::task::consume_budget().await;
            let count = part_size.min(total_rows - offset);
            let part_end = offset
                .checked_add(count)
                .assured("part offsets stay within the batch");
            let sliced = match records.batch.slice(offset, count) {
                Ok(sliced) => sliced,
                Err(error) => {
                    let failure = error.change_context(RemoteDispatchError::Send {
                        target: self.target.node.clone(),
                    });
                    self.fail(&batch, offset, &failure);
                    return None;
                }
            };
            let mut outbound = OutboundRelayBody::of_part(&sliced, offset);
            let refused_state = (attached && part.unit().loses_state()).then(|| {
                records.acks[offset..part_end]
                    .iter()
                    .map(AckSet::attached)
                    .collect::<Vec<_>>()
            });
            let shares = attached.then(|| records.acks[offset..part_end].to_vec());
            let Some(turn) = channel.slot.lock_for_delivery().await else {
                return batch.rest_after(offset);
            };
            let deadline = self.dispatcher.delivery_deadline(timing);
            let course = DeliveryCourse {
                node: &self.target.node,
                channel,
                deadline,
                timing,
                parts_memory: Some(self.dispatcher.interconnect.relay_parts_memory()),
            };
            let end = self
                .dispatcher
                .deliver_batch(course, &mut outbound, shares, payload_of)
                .await;
            drop(outbound);
            drop(turn);
            match end {
                BatchDelivery::Admitted(part_records) => {
                    refuse_state_left_behind(refused_state, count);
                    part.unit().transit().hand_on_part();
                    offset = part_end;
                    if let Some(admitted) = admitted_so_far {
                        admitted.are_now(offset);
                    }
                    let mut sent = SentPart::default();
                    for returned in part_records.returns() {
                        sent.add(&self.dispatcher.registry, &self.target.node, returned);
                    }
                    drop(part_records);
                    out.add(sent);
                    if offset < total_rows {
                        let bound = timing.remote_relay_total_timeout;
                        nervix_primitives::select! {
                            biased;
                            () = channel.cancelled() => return batch.rest_after(offset),
                            waited = out.until_next_may_go(bound) => {
                                if let Err(unanswered) = waited {
                                    self.fail(&batch, offset, &unanswered);
                                    return None;
                                }
                            }
                        }
                    }
                }
                BatchDelivery::Ended(undelivered) => {
                    let admitted_in_part = undelivered.records.admitted_rows();
                    refuse_state_left_behind(refused_state, admitted_in_part);
                    let admitted = offset
                        .checked_add(admitted_in_part)
                        .assured("admitted rows stay within the batch");
                    let part_failure = match undelivered.end {
                        DeliveryEnd::Unprepared { failure, .. } => Some(failure),
                        DeliveryEnd::Refused(error) => {
                            match self
                                .left_over(&batch.recipients, error, channel, deadline)
                                .await
                            {
                                LeftOver::GoesBack => {
                                    // A forwarded batch owns only its single delivery share;
                                    // clearing unadmitted correlations leaves that share intact
                                    // for the returned remainder rather than acknowledging it.
                                    undelivered.records.clear_unadmitted(&self.dispatcher);
                                    if let Some(counter) = admitted_so_far {
                                        counter.are_now(admitted);
                                    }
                                    return batch.rest_after(admitted);
                                }
                                LeftOver::GoesBackOffered => {
                                    undelivered.records.clear_unadmitted(&self.dispatcher);
                                    if let Some(counter) = admitted_so_far {
                                        counter.are_now(admitted);
                                    }
                                    let mut offered = batch;
                                    offered.recipients =
                                        Recipients::Sessions(SessionHandOver::Offered);
                                    return offered.rest_after(admitted);
                                }
                                LeftOver::Fails(error) => Some(error),
                            }
                        }
                        DeliveryEnd::Cancelled => {
                            undelivered.records.clear_unadmitted(&self.dispatcher);
                            if let Some(counter) = admitted_so_far {
                                counter.are_now(admitted);
                            }
                            return batch.rest_after(admitted);
                        }
                    };
                    if let Some(error) = part_failure {
                        let keep_going = !matches!(
                            error.current_context(),
                            RemoteDispatchError::AdmissionTotalTimeout { .. }
                                | RemoteDispatchError::ReceiverLeftWhileStopping { .. }
                        );
                        let part_records = undelivered.records;
                        if !keep_going {
                            part_records.clear_unadmitted(&self.dispatcher);
                            if let Some(counter) = admitted_so_far {
                                counter.are_now(admitted);
                            }
                            self.fail(&batch, admitted, &error);
                            return None;
                        }
                        let mut sent = SentPart::default();
                        if admitted_in_part > 0 {
                            part.unit().transit().hand_on_part();
                            for returned in part_records.returns() {
                                sent.add(&self.dispatcher.registry, &self.target.node, returned);
                            }
                            out.add(sent);
                        }
                        part_records.clear_unadmitted(&self.dispatcher);
                        self.fail_range(&batch, admitted..part_end, &error);
                        offset = part_end;
                        if let Some(counter) = admitted_so_far {
                            counter.are_now(offset);
                        }
                        if offset < total_rows {
                            let bound = timing.remote_relay_total_timeout;
                            nervix_primitives::select! {
                                biased;
                                () = channel.cancelled() => return batch.rest_after(offset),
                                waited = out.until_next_may_go(bound) => {
                                    if let Err(unanswered) = waited {
                                        self.fail(&batch, offset, &unanswered);
                                        return None;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        if self.target.kind == ForwardKind::Sessions {
            self.tell_if_branch_ended(records).await;
        }
        None
    }

    async fn finish_delivery(
        &self,
        mut batch: ForwardedBatch,
        prior_admitted: usize,
        delivery: BatchDelivery,
        channel: RelayDeliveryChannel<'_>,
        deadline: nervix_primitives::time::Instant,
        admitted_so_far: Option<&AdmittedRows>,
    ) -> Option<ForwardedBatch> {
        let BatchDelivery::Ended(undelivered) = delivery else {
            return None;
        };
        let admitted = prior_admitted
            .checked_add(undelivered.records.admitted_rows())
            .assured("admitted rows stay within the batch");
        if let Some(counter) = admitted_so_far {
            counter.are_now(admitted);
        }
        let records = undelivered.records;
        match undelivered.end {
            DeliveryEnd::Cancelled => {
                // A forwarded batch owns only its single delivery share; clearing unadmitted
                // correlations leaves that share intact for the returned remainder.
                records.clear_unadmitted(&self.dispatcher);
                batch.rest_after(admitted)
            }
            DeliveryEnd::Unprepared { failure, .. } => {
                records.clear_unadmitted(&self.dispatcher);
                self.fail(&batch, admitted, &failure);
                None
            }
            DeliveryEnd::Refused(error) => {
                match self
                    .left_over(&batch.recipients, error, channel, deadline)
                    .await
                {
                    LeftOver::GoesBack => {
                        records.clear_unadmitted(&self.dispatcher);
                        batch.rest_after(admitted)
                    }
                    LeftOver::GoesBackOffered => {
                        records.clear_unadmitted(&self.dispatcher);
                        batch.recipients = Recipients::Sessions(SessionHandOver::Offered);
                        batch.rest_after(admitted)
                    }
                    LeftOver::Fails(error) => {
                        records.clear_unadmitted(&self.dispatcher);
                        self.fail(&batch, admitted, &error);
                        None
                    }
                }
            }
        }
    }

    /// Decides what becomes of the rows a delivery that ended with `error` had left.
    async fn left_over(
        &self,
        recipients: &Recipients,
        error: Report<RemoteDispatchError>,
        channel: RelayDeliveryChannel<'_>,
        deadline: nervix_primitives::time::Instant,
    ) -> LeftOver {
        if let RemoteDispatchError::AdmissionTotalTimeout { .. } = error.current_context()
            && let Recipients::Sessions(SessionHandOver::Awaited) = recipients
        {
            // The delivery never got to the sessions there, and nothing holds the branch's place
            // for them any longer. A session without room learns how many rows it did not get.
            return LeftOver::GoesBackOffered;
        }
        if !error.current_context().leaves_rows_unadmitted() {
            return LeftOver::Fails(error);
        }
        if channel.slot.cancellation().is_cancelled() {
            return LeftOver::GoesBack;
        }
        if !RemoteDispatchError::receiver_left(&error) {
            return LeftOver::Fails(error);
        }
        // The other node left the cluster and holds nothing of these rows. The routes that name
        // another node for its readers are on their way, or it comes back.
        match self
            .dispatcher
            .wait_for_departed_receiver(&self.target.node, channel, deadline)
            .await
        {
            StandstillEnd::ChannelEnded | StandstillEnd::ReceiverCanTakeThem => LeftOver::GoesBack,
            StandstillEnd::NodeStopping => LeftOver::Fails(error.change_context(
                RemoteDispatchError::ReceiverLeftWhileStopping {
                    target: self.target.node.clone(),
                },
            )),
            StandstillEnd::BoundPassed => {
                let timeout = self.dispatcher.registry.timing().remote_relay_total_timeout;
                LeftOver::Fails(
                    error.change_context(RemoteDispatchError::AdmissionTotalTimeout {
                        target: self.target.node.clone(),
                        timeout,
                    }),
                )
            }
        }
    }

    /// Tells other nodes with sessions reading this relay if the branch of `records` is no longer
    /// living, so a `BLOCKING` session on another node does not wait on rows of a drained branch
    /// that arrived after the partition owner's initial notice.
    async fn tell_if_branch_ended(&self, records: &RelayRecordBatch) {
        let Some(branch) = records.acks.branch() else {
            return;
        };
        if branch.is_living() {
            return;
        }
        let unit = self.part.part().unit();
        let Some(branches) = unit.branches() else {
            return;
        };
        let owner = branches.owner();
        let Some(runtime) = owner.runtime() else {
            return;
        };
        runtime
            .tell_readers_of_ended_branch(
                &self.domain,
                &self.relay,
                unit.unit(),
                Some(owner.parametrizer()),
                records.key.as_ref(),
                Some(branch),
            )
            .await;
    }

    /// Answers the rows after the first `admitted` as not processed, because their delivery failed
    /// with `error`.
    fn fail(&self, batch: &ForwardedBatch, admitted: usize, error: &Report<RemoteDispatchError>) {
        let len = batch.stored.batch().acks.len();
        self.fail_range(batch, admitted..len, error);
    }

    /// Answers the rows in `rows` as not processed, because their delivery failed with `error`.
    fn fail_range(
        &self,
        batch: &ForwardedBatch,
        rows: Range<usize>,
        error: &Report<RemoteDispatchError>,
    ) {
        let records = batch.stored.batch();
        warn!(
            domain = self.domain.as_str(),
            relay = self.relay.as_str(),
            scope = %BranchScope::from(&records.key),
            target_node = %self.target.node,
            error = %format_args!("{error:#}"),
            "failed to deliver a relay batch to the node that reads it"
        );
        if batch.recipients.mode() == AckMode::Detached {
            return;
        }
        let reason = format!("{error:#}");
        for acks in &records.acks[rows] {
            acks.no_ack(reason.clone());
        }
    }
}

/// Refuses the extra shares held when this unit's state was already left behind before a batch or
/// part went out, so every reader still receives the rows while their source is told to resend.
fn refuse_state_left_behind(refused: Option<Vec<AckSet>>, admitted_in_part: usize) {
    let Some(refused) = refused else {
        return;
    };
    let (admitted, rest) = refused.split_at(admitted_in_part.min(refused.len()));
    let reason = RelayRefusal::StateLeftBehind.to_string();
    for ack in admitted {
        ack.no_ack(reason.clone());
    }
    for ack in rest {
        ack.ack_success();
    }
}
