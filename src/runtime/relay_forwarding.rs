//! Delivering a relay's batches to the other nodes that read them.
//!
//! Layer: data plane.
//!
//! - **Owns.** The run that delivers one branch's batches to one other node, one after another; the
//!   body that every delivery of a batch shares; and what becomes of the rows the other node did not
//!   take.
//! - **Depends on.** The relay's part, which queues the batches and moves them on when their readers
//!   move, and the remote dispatcher, which says whether a delivery reached its receiver.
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

use error_stack::ResultExt as _;
use nervix_interconnect::{RelayPayloadRoute, RoutedReader, RoutedRelayBatch, SessionHandOver};
use nervix_primitives::sync::OnceCell;

use super::{
    relay_boundary::{DepartedReceiverWait, RelayDeliveryChannel},
    relay_part::{
        Forward, ForwardedBatch, NextForward, PartUse, Recipients, RelayEnd, RelayPart, RunsToStart,
    },
    relay_payload::OutboundBatch,
    remote_dispatch::{RemoteAckStorage, RemoteDispatchError},
    *,
};

/// A batch in the form every other node gets it. The first delivery that needs it encodes it.
#[derive(Debug, Default)]
pub(super) struct ForwardedBody(OnceCell<EncodedBody>);

#[derive(Debug)]
struct EncodedBody {
    ipc: ChargedBytes,
    decoded_bytes: u64,
}

impl ForwardedBody {
    async fn of(
        &self,
        records: &RelayRecordBatch,
        dispatcher: &RemoteDispatcher,
    ) -> error_stack::Result<&EncodedBody, RelayRefusal> {
        self.0
            .get_or_try_init(|| async {
                let ipc = records
                    .batch
                    .encode_arrow_ipc(dispatcher.executor())
                    .await
                    .change_context(RelayRefusal::RemoteEncoding)?;
                Ok(EncodedBody {
                    ipc: ipc.held_as(&dispatcher.held_deliveries),
                    decoded_bytes: crate::runtime_schema::batch_payload_bytes(
                        records.batch.batch(),
                    ),
                })
            })
            .await
    }
}

/// Delivers one branch's batches to one other node in the order the branch's part stored them. It
/// ends when the queue is empty or its route was withdrawn.
struct ForwardRun {
    dispatcher: StdArc<RemoteDispatcher>,
    timing: SharedRemoteAckTiming,
    domain: DomainName,
    relay: RelayName,
    target: ClusterNodeName,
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
                    self.timing
                        .keep_alive_while_pending(stored.batch(), self.send(batch, slot))
                        .await
                }
                AckMode::Detached => self.send(batch, slot).await,
            },
            // A node that withdrew its interest takes nothing more, so its delivery is given up
            // where it stands. The transport asks that node on its own to cancel what the delivery
            // started there.
            Recipients::Sessions(_) => {
                let withdrawn = self.dispatcher.subscription_interest.until_withdrawn(
                    &self.target,
                    self.domain.as_str(),
                    self.relay.as_str(),
                );
                nervix_primitives::select! {
                    biased;
                    () = withdrawn => {
                        debug!(
                            target_node = %self.target,
                            domain = self.domain.as_str(),
                            relay = self.relay.as_str(),
                            "a subscriber node withdrew its interest in the relay, so the delivery to it ended"
                        );
                        None
                    }
                    left = self.send(batch, slot) => left,
                }
            }
        }
    }

    async fn send(
        &self,
        mut batch: ForwardedBatch,
        slot: &RelayOutboundSlot,
    ) -> Option<ForwardedBatch> {
        let stored = batch.stored.clone();
        let records = stored.batch();
        let Some(hold) = &records.relay_hold else {
            // A drop destroyed the relay while part of this batch was on its way, and reported the
            // rest.
            batch.settle(RelayEnd::Dropped);
            return None;
        };
        let route = match &batch.recipients {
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
                    first: hold.first(),
                    readers: named,
                    sessions: *sessions,
                }))
            }
            Recipients::Sessions(hand_over) => RelayPayloadRoute::SubscriptionFanout(*hand_over),
        };
        let channel = RelayDeliveryChannel::new(slot, None);
        let Some(_turn) = slot.lock_for_delivery().await else {
            return Some(batch);
        };
        // The records are stored before the body is encoded, so a delivery that waits for room to
        // store them holds no encoded body meanwhile.
        let timing = self.dispatcher.registry.timing();
        let deadline = self.dispatcher.delivery_deadline(timing);
        let shares = match batch.recipients.mode() {
            AckMode::Attached => records.acks.clone(),
            AckMode::Detached => vec![AckSet::empty(); records.acks.len()],
        };
        let storage = self
            .dispatcher
            .store_pending_acks(&self.target, shares, deadline, timing, channel.cancelled())
            .await;
        let mut remote_acks = match storage {
            Ok(RemoteAckStorage::Stored(remote_acks)) => remote_acks,
            // The shares the delivery handed over are the batch's own, which goes back with them.
            Ok(RemoteAckStorage::Cancelled { .. }) => return Some(batch),
            Err(error) => {
                self.fail(&batch, 0, &error);
                return None;
            }
        };
        let body = nervix_primitives::select! {
            biased;
            () = channel.cancelled() => None,
            body = batch.body.of(records, &self.dispatcher) => Some(body),
        };
        let body = match body {
            Some(Ok(body)) => body,
            Some(Err(error)) => {
                remote_acks.withdraw_unadmitted();
                self.fail(&batch, 0, &error);
                return None;
            }
            None => {
                remote_acks.withdraw_unadmitted();
                return Some(batch);
            }
        };
        let payload = OutboundBatch {
            domain: &self.domain,
            relay: &self.relay,
            part: self.part.part(),
            batch: records,
            batch_ipc: body.ipc.clone(),
            decoded_bytes: body.decoded_bytes,
            route,
            delivery: slot.next_delivery_with_policy(remote_acks.timing()),
            ack_timing: remote_acks.timing(),
            acks: remote_acks.registrations().to_vec(),
        }
        .into_payload();
        let sent = self
            .dispatcher
            .dispatch_sliced_relay_payload(
                &self.target,
                payload,
                &records.batch,
                channel,
                deadline,
                Some(&mut remote_acks),
            )
            .await;
        let Err(error) = sent else {
            return None;
        };
        let admitted = remote_acks.admitted_rows();
        remote_acks.withdraw_unadmitted();
        match self
            .left_over(&batch.recipients, error, channel, deadline)
            .await
        {
            LeftOver::GoesBack => batch.rest_after(admitted),
            LeftOver::GoesBackOffered => {
                batch.recipients = Recipients::Sessions(SessionHandOver::Offered);
                batch.rest_after(admitted)
            }
            LeftOver::Fails(error) => {
                self.fail(&batch, admitted, &error);
                None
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
        if !error.current_context().nothing_admitted() {
            return LeftOver::Fails(error);
        }
        if channel.is_cancelled() {
            return LeftOver::GoesBack;
        }
        if !RemoteDispatchError::receiver_left(&error) {
            return LeftOver::Fails(error);
        }
        // The other node left the cluster before anything of the delivery reached it. The routes
        // that name another node for its readers are on their way, or it comes back.
        match self
            .dispatcher
            .wait_for_departed_receiver(&self.target, channel, deadline)
            .await
        {
            DepartedReceiverWait::ChannelEnded | DepartedReceiverWait::ReceiverReturned => {
                LeftOver::GoesBack
            }
            DepartedReceiverWait::NodeStopping => LeftOver::Fails(error.change_context(
                RemoteDispatchError::ReceiverLeftWhileStopping {
                    target: self.target.clone(),
                },
            )),
            DepartedReceiverWait::BoundPassed => {
                let timeout = self.dispatcher.registry.timing().remote_relay_total_timeout;
                LeftOver::Fails(
                    error.change_context(RemoteDispatchError::AdmissionTotalTimeout {
                        target: self.target.clone(),
                        timeout,
                    }),
                )
            }
        }
    }

    /// Answers the rows after the first `admitted` as not processed, because their delivery failed
    /// with `error`.
    fn fail<C>(&self, batch: &ForwardedBatch, admitted: usize, error: &Report<C>) {
        let records = batch.stored.batch();
        warn!(
            domain = self.domain.as_str(),
            relay = self.relay.as_str(),
            scope = %BranchScope::from(&records.key),
            target_node = %self.target,
            error = %format_args!("{error:#}"),
            "failed to deliver a relay batch to the node that reads it"
        );
        if batch.recipients.mode() == AckMode::Detached {
            return;
        }
        let reason = format!("{error:#}");
        for acks in &records.acks[admitted..] {
            acks.no_ack(reason.clone());
        }
    }
}

#[cfg(test)]
#[path = "relay_forwarding_tests.rs"]
mod tests;
