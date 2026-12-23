//! Delivering one subscription generation's rows to its session.
//!
//! Layer: control plane.
//!
//! - **Owns.** One generation's delivery from the moment it attaches: holding its rows back until
//!   the reply that announces it is queued, selecting and encoding the rows of each relay batch,
//!   queueing them as its delivery behavior asks, reporting the rows it skipped or dropped, ending
//!   it with a typed reason when its relay closes, and releasing the relay receiver and the
//!   interest lease it holds.
//! - **Depends on.** The runtime's relay receiver, subscription predicate, domain time and executor,
//!   the Row encoder, the session's subscription lane, the interest lease, and the schedule it reads an
//!   end reason from.
//! - **Must not know.** Requests, replies, or how a transport writes frames.
//!
//! A generation stops in exactly one of three ways, and each releases the relay receiver and the
//! interest lease before anything waits on the client:
//!
//! - it is never announced, because the reply that opened it was not queued, and it sends nothing;
//! - it is withdrawn, because its client deleted it or its session ended, and it sends nothing
//!   more;
//! - its relay closes, because the relay was redefined or removed, and it sends a
//!   `SubscriptionEnded` naming why as the last frame of the generation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::num::NonZeroU64;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    EncodedFrame, ServerFrame, SessionLimits, SubscriptionDeliveryLost, SubscriptionEndReason,
    SubscriptionEnded, SubscriptionHandle, SubscriptionRowsSkipped, WireEncodeError,
};
use nervix_execution::Executor;
use nervix_models::{DomainName, RelayName, SubscriptionDeliveryBehavior};
use nervix_primitives::sync::oneshot;
use nervix_recovery::NoReceiver as _;
use tracing::debug;

use super::{
    SkippedRows, SubscriptionSelection, interest::SubscriptionInterestLease,
    select_subscription_rows,
};
use crate::{
    application::{
        session::outbound::{LaneClosed, LaneRefusal, SubscriptionLane},
        session_service::SessionServiceImpl,
    },
    runtime::{
        CompiledSubscriptionPredicate, RelayRecordBatch, RelaySubscriptionReceiver, SubscribedBatch,
    },
    subscription_row::{SubscriptionRowEncoder, SubscriptionRowFrame, SubscriptionRowSelection},
};

/// Everything one generation's delivery owns.
pub(super) struct SubscriptionDelivery {
    pub(super) handle: SubscriptionHandle,
    pub(super) domain: DomainName,
    pub(super) relay: RelayName,
    pub(super) predicate: Option<CompiledSubscriptionPredicate>,
    pub(super) behavior: SubscriptionDeliveryBehavior,
    pub(super) batch_sample_rate: Option<f64>,
    pub(super) receiver: RelaySubscriptionReceiver,
    pub(super) encoder: SubscriptionRowEncoder,
    pub(super) lane: SubscriptionLane,
    pub(super) limits: SessionLimits,
    pub(super) lease: SubscriptionInterestLease,
    /// The runtime the predicate reads domain time from, and the schedule an end reason is read
    /// from.
    pub(super) service: SessionServiceImpl,
}

/// How the wait for a generation's announcement ended.
enum Announcement {
    /// The reply that opens the generation is queued.
    Announced,
    /// The reply is queued, but the relay closed while it was on its way.
    AnnouncedClosed,
    /// The reply was not queued, or the generation was withdrawn before it was.
    Abandoned,
}

/// Why an announced generation stopped delivering.
enum DeliveryStop {
    /// The generation was withdrawn, or its session ended or stopped taking frames.
    Withdrawn,
    /// The relay closed the generation's receiver.
    RelayClosed,
}

/// The part of a generation's delivery that outlives its relay receiver and interest lease.
struct ActiveDelivery {
    executor: Executor,
    clock: Result<
        crate::runtime::DomainClockLifecycle,
        Report<crate::runtime::DomainClockAccessError>,
    >,
    domain: DomainName,
    relay: RelayName,
    predicate: Option<CompiledSubscriptionPredicate>,
    batch_sample_rate: Option<f64>,
    encoder: SubscriptionRowEncoder,
    service: SessionServiceImpl,
    sender: SubscriptionSender,
}

impl SubscriptionDelivery {
    /// Delivers the generation until it stops. `announced` fires once the reply that opens it is
    /// queued; dropping it instead abandons the generation.
    pub(super) async fn run(self, announced: oneshot::Receiver<()>) {
        let Self {
            handle,
            domain,
            relay,
            predicate,
            behavior,
            batch_sample_rate,
            mut receiver,
            encoder,
            lane,
            limits,
            lease,
            service,
        } = self;
        let announcement = wait_for_announcement(&lane, &mut receiver, announced).await;
        let losses = DeliveryLosses {
            dropped: service
                .inner
                .runtime
                .metrics()
                .session_subscription_dropped_rows(&domain, &relay),
        };
        let clock = service.inner.runtime.domain_clock_lifecycle(&domain);
        let executor = service.inner.runtime.executor().clone();
        let mut delivery = ActiveDelivery {
            executor,
            clock,
            domain,
            relay,
            predicate,
            batch_sample_rate,
            encoder,
            service,
            sender: SubscriptionSender {
                handle,
                lane,
                limits,
                behavior,
                dropped_rows: 0,
                losses,
            },
        };
        let stop = match announcement {
            Announcement::Abandoned => DeliveryStop::Withdrawn,
            Announcement::AnnouncedClosed => DeliveryStop::RelayClosed,
            Announcement::Announced => delivery.deliver(&mut receiver).await,
        };
        drop(receiver);
        lease.release().await;
        if let DeliveryStop::RelayClosed = stop {
            delivery.report_end().await;
        }
    }
}

/// Waits until the reply that opens the generation is queued.
///
/// Rows published before then are not the generation's rows, since nothing has told the client
/// their schema yet. They are taken and dropped, so the relay never waits on a subscription that
/// does not deliver yet.
async fn wait_for_announcement(
    lane: &SubscriptionLane,
    receiver: &mut RelaySubscriptionReceiver,
    mut announced: oneshot::Receiver<()>,
) -> Announcement {
    let mut relay_open = true;
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            _ = lane.withdrawn() => return Announcement::Abandoned,
            released = &mut announced => {
                if released.is_err() {
                    return Announcement::Abandoned;
                }
                if relay_open {
                    return Announcement::Announced;
                }
                return Announcement::AnnouncedClosed;
            }
            batch = receiver.next(), if relay_open => {
                if batch.is_none() {
                    relay_open = false;
                }
            }
        }
    }
}

impl ActiveDelivery {
    /// Delivers every batch the relay publishes until the generation is withdrawn or the relay
    /// closes.
    async fn deliver(&mut self, receiver: &mut RelaySubscriptionReceiver) -> DeliveryStop {
        loop {
            nervix_primitives::task::consume_budget().await;
            // A blocking subscription loses only what branches that ended left it, and says so as
            // soon as there is room. A dropping one says so before its next rows.
            if self.sender.behavior == SubscriptionDeliveryBehavior::Blocking
                && self.report_lost(receiver).await.is_err()
            {
                return DeliveryStop::Withdrawn;
            }
            let batch = nervix_primitives::select! {
                biased;
                _ = self.sender.lane.withdrawn() => return DeliveryStop::Withdrawn,
                batch = receiver.next() => batch,
            };
            let delivered = match batch {
                Some(SubscribedBatch::Due(batch)) => self.deliver_batch(&batch, receiver).await,
                Some(SubscribedBatch::Offered(batch)) => self.deliver_offered(&batch).await,
                None => return DeliveryStop::RelayClosed,
            };
            if delivered.is_err() {
                return DeliveryStop::Withdrawn;
            }
        }
    }

    /// Selects, encodes and queues the rows of one batch. An error means the generation can no
    /// longer deliver.
    async fn deliver_batch(
        &mut self,
        batch: &RelayRecordBatch,
        receiver: &mut RelaySubscriptionReceiver,
    ) -> Result<(), LaneClosed> {
        let selection = self.select(batch).await;
        if let Some(skipped) = selection.skipped {
            self.report_skipped(skipped, receiver).await?;
        }
        let frames = match self.encode(batch, &selection.rows) {
            Ok(frames) => frames,
            Err(skipped) => return self.report_skipped(skipped, receiver).await,
        };
        for frame in frames {
            nervix_primitives::task::consume_budget().await;
            match self.sender.behavior {
                SubscriptionDeliveryBehavior::Blocking => {
                    self.report_lost(receiver).await?;
                    self.queue(frame.frame, receiver).await?;
                }
                SubscriptionDeliveryBehavior::Dropping => self.sender.offer_rows(frame)?,
            }
        }
        Ok(())
    }

    /// Delivers the rows of a batch whose branch ended, as far as the lane has room for them now.
    /// The rest is lost, whichever way the subscription delivers: nothing of a branch that ended
    /// waits for a client.
    async fn deliver_offered(&mut self, batch: &RelayRecordBatch) -> Result<(), LaneClosed> {
        let selection = self.select(batch).await;
        if let Some(skipped) = selection.skipped {
            self.sender.offer_skipped(skipped)?;
        }
        let frames = match self.encode(batch, &selection.rows) {
            Ok(frames) => frames,
            Err(skipped) => return self.sender.offer_skipped(skipped),
        };
        for frame in frames {
            nervix_primitives::task::consume_budget().await;
            self.sender.offer_rows(frame)?;
        }
        Ok(())
    }

    async fn select(&self, batch: &RelayRecordBatch) -> SubscriptionSelection {
        select_subscription_rows(
            &self.executor,
            batch,
            self.predicate.as_ref(),
            self.batch_sample_rate,
            &self.service.inner.subscription_sampler,
            &self.clock,
        )
        .await
    }

    /// The frames that carry `rows` of `batch`, or why the client gets none of them.
    fn encode(
        &self,
        batch: &RelayRecordBatch,
        rows: &[usize],
    ) -> Result<Vec<SubscriptionRowFrame>, SkippedRows> {
        let Some(row_count) = NonZeroU64::new(
            u64::try_from(rows.len())
                .assured("supported targets have a pointer width no larger than u64"),
        ) else {
            return Ok(Vec::new());
        };
        self.encoder
            .encode(
                batch.record_batch(),
                batch.branch_keys(),
                SubscriptionRowSelection::Rows(rows),
            )
            .map_err(|error| SkippedRows {
                cause: nervix_client_wire::RowsSkippedCause::EncodingFailed,
                rows: row_count,
                message: format!(
                    "session subscription '{}' could not encode rows of relay '{}': {error}",
                    self.sender.handle.name, self.relay,
                ),
            })
    }

    /// Queues `frame` once the lane has room for it. Meanwhile the relay may offer batches of
    /// branches that ended. Their rows come after those of `frame`, so there is no room for them
    /// either: they are lost, and the client learns how many before its next rows.
    async fn queue(
        &mut self,
        frame: EncodedFrame<ServerFrame>,
        receiver: &mut RelaySubscriptionReceiver,
    ) -> Result<(), LaneClosed> {
        let mut lost = 0_u64;
        let queued = {
            let mut offers = true;
            let sending = self.sender.lane.send(frame);
            let mut sending = std::pin::pin!(sending);
            loop {
                nervix_primitives::task::consume_budget().await;
                let offered = nervix_primitives::select! {
                    biased;
                    queued = &mut sending => break queued,
                    offered = receiver.next_offered(), if offers => offered,
                };
                match offered {
                    Some(batch) => {
                        lost = lost.checked_add(self.selected_rows(&batch).await).assured(
                            "the rows of batches this node held in memory number fewer than 2^64",
                        );
                    }
                    None => offers = false,
                }
            }
        };
        self.sender.count_dropped(lost);
        queued
    }

    /// How many rows of `batch` the subscription selects or could not evaluate, which are those its
    /// client would have heard of.
    async fn selected_rows(&self, batch: &RelayRecordBatch) -> u64 {
        let selection = self.select(batch).await;
        let selected = u64::try_from(selection.rows.len())
            .assured("supported targets have a pointer width no larger than u64");
        match selection.skipped {
            Some(skipped) => selected
                .checked_add(skipped.rows.get())
                .assured("a batch holds fewer than 2^64 rows"),
            None => selected,
        }
    }

    /// Tells the client how many rows it lost since it was last told, once the lane has room.
    async fn report_lost(
        &mut self,
        receiver: &mut RelaySubscriptionReceiver,
    ) -> Result<(), LaneClosed> {
        // More may be lost while the report waits for room, and the client hears of those as well
        // before its next rows.
        while let Some(report) = self.sender.take_loss_report() {
            nervix_primitives::task::consume_budget().await;
            self.queue(report, receiver).await?;
        }
        Ok(())
    }

    async fn report_skipped(
        &mut self,
        skipped: SkippedRows,
        receiver: &mut RelaySubscriptionReceiver,
    ) -> Result<(), LaneClosed> {
        match self.sender.skipped_notice(skipped) {
            Some(notice) => self.queue(notice, receiver).await,
            None => Ok(()),
        }
    }

    /// Tells the client why the server ended the generation. It is the generation's last frame.
    async fn report_end(&self) {
        let reason = self.end_reason().await;
        let message = match reason {
            SubscriptionEndReason::RelayRemoved => format!(
                "session subscription '{}' ended because relay '{}' in domain '{}' no longer \
                 exists",
                self.sender.handle.name, self.relay, self.domain,
            ),
            SubscriptionEndReason::RelayChanged => format!(
                "session subscription '{}' ended because relay '{}' in domain '{}' was redefined; \
                 subscribe again to receive its rows under the current schema",
                self.sender.handle.name, self.relay, self.domain,
            ),
        };
        self.sender
            .report_end(reason, message)
            .await
            .means_peer_left("the session subscription's client");
    }

    /// Why the relay closed the generation's receiver. The runtime closes a subscriber only when
    /// the relay is withdrawn or declared with a different definition, so a relay the schedule
    /// still holds was redefined, or removed and declared again.
    async fn end_reason(&self) -> SubscriptionEndReason {
        let target = self
            .service
            .subscription_target_from_schedule(&self.domain, &self.relay)
            .await;
        match target {
            Ok(None) => SubscriptionEndReason::RelayRemoved,
            Ok(Some(_)) | Err(_) => SubscriptionEndReason::RelayChanged,
        }
    }
}

/// Queues one generation's frames on its session's subscription lane.
struct SubscriptionSender {
    handle: SubscriptionHandle,
    lane: SubscriptionLane,
    limits: SessionLimits,
    behavior: SubscriptionDeliveryBehavior,
    /// Rows the subscription lost that its client has not been told about yet: those a dropping
    /// one discarded, and those of ended branches it had no room for.
    dropped_rows: u64,
    losses: DeliveryLosses,
}

/// Where a subscription records the rows it lost, for the node's operators.
struct DeliveryLosses {
    dropped: prometheus::IntCounter,
}

impl SubscriptionSender {
    /// The frame of a notice about the generation, or nothing when it does not fit a session frame.
    fn notice(
        &self,
        frame: Result<EncodedFrame<ServerFrame>, Report<WireEncodeError>>,
    ) -> Option<EncodedFrame<ServerFrame>> {
        match frame {
            Ok(frame) => Some(frame),
            Err(error) => {
                debug!(
                    subscription = %self.handle.name,
                    error = %format_args!("{error:#}"),
                    "a subscription notice does not fit a session frame"
                );
                None
            }
        }
    }

    fn skipped_notice(&self, skipped: SkippedRows) -> Option<EncodedFrame<ServerFrame>> {
        self.notice(
            SubscriptionRowsSkipped {
                subscription: self.handle.clone(),
                cause: skipped.cause,
                skipped_rows: skipped.rows,
                message: skipped.message,
            }
            .encode(&self.limits),
        )
    }

    /// The report of the rows lost since the last one, which starts a new count.
    fn take_loss_report(&mut self) -> Option<EncodedFrame<ServerFrame>> {
        let dropped_rows = NonZeroU64::new(std::mem::take(&mut self.dropped_rows))?;
        self.notice(
            SubscriptionDeliveryLost {
                subscription: self.handle.clone(),
                dropped_rows,
            }
            .encode(&self.limits),
        )
    }

    async fn report_end(
        &self,
        reason: SubscriptionEndReason,
        message: String,
    ) -> Result<(), LaneClosed> {
        let frame = SubscriptionEnded {
            subscription: self.handle.clone(),
            reason,
            message,
        }
        .encode(&self.limits);
        match self.notice(frame) {
            Some(frame) => self.lane.send(frame).await,
            None => Ok(()),
        }
    }

    /// Queues a notice of rows the client does not get, if the lane has room for it. Without room
    /// the rows count as lost.
    fn offer_skipped(&mut self, skipped: SkippedRows) -> Result<(), LaneClosed> {
        let rows = skipped.rows.get();
        let Some(notice) = self.skipped_notice(skipped) else {
            return Ok(());
        };
        match self.lane.try_send(notice) {
            Ok(()) => Ok(()),
            Err(LaneRefusal::Full) => {
                self.count_dropped(rows);
                Ok(())
            }
            Err(LaneRefusal::Closed) => Err(LaneClosed),
        }
    }

    /// Queues one frame of rows if the lane has room for it, after the report of what was lost
    /// before it. Without room the rows are lost, and the client learns so before the next rows it
    /// gets.
    fn offer_rows(&mut self, frame: SubscriptionRowFrame) -> Result<(), LaneClosed> {
        let SubscriptionRowFrame { frame, rows } = frame;
        let rows = u64::try_from(rows.get())
            .assured("supported targets have a pointer width no larger than u64");
        let unreported = self.dropped_rows;
        if let Some(report) = self.take_loss_report() {
            match self.lane.try_send(report) {
                Ok(()) => {}
                // The loss is still unreported, so these rows cannot go ahead of it.
                Err(LaneRefusal::Full) => {
                    self.dropped_rows = unreported;
                    self.count_dropped(rows);
                    return Ok(());
                }
                Err(LaneRefusal::Closed) => return Err(LaneClosed),
            }
        }
        match self.lane.try_send(frame) {
            Ok(()) => Ok(()),
            Err(LaneRefusal::Full) => {
                self.count_dropped(rows);
                Ok(())
            }
            Err(LaneRefusal::Closed) => Err(LaneClosed),
        }
    }

    fn count_dropped(&mut self, rows: u64) {
        self.dropped_rows = self.dropped_rows.checked_add(rows).assured(
            "the count restarts at every report, and no session drops 2^64 rows between two: at a \
             billion rows a second that takes centuries",
        );
        self.losses.dropped.inc_by(rows);
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use arrow_array::{RecordBatch, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use nervix_client_wire::{
        RowSchema, RowsSkippedCause, ServerEvent, ServerMessage, SubscriptionHandle, VerifiedFrame,
    };
    use nervix_models::{DomainName, RelayName, SchemaField, SubscriptionName};
    use nervix_primitives::{
        sync::{CancellationToken, StdArc},
        time::timeout,
    };

    use super::*;
    use crate::{
        application::{
            session::outbound::{self, SessionFrames},
            test_fixtures::named,
        },
        subscription_row::SubscriptionRowOpening,
    };

    /// Generously longer than any step here takes, so only a hang reaches it.
    const WAIT: Duration = Duration::from_secs(30);

    fn handle() -> SubscriptionHandle {
        SubscriptionHandle {
            name: named::<SubscriptionName>("sampled_events"),
            generation: NonZeroU64::MIN,
        }
    }

    fn encoder() -> SubscriptionRowEncoder {
        let schema = RowSchema {
            fields: vec![SchemaField {
                name: named("user_id"),
                ty: nervix_models::ParseAsType::U32,
                optional: false,
                sensitive: false,
            }],
            parametrization: None,
        };
        let (_, encoder) = SubscriptionRowOpening::new(
            handle(),
            schema,
            SessionLimits::DEFAULT,
            NonZeroUsize::new(256).assured("a literal row limit is non-zero"),
        )
        .assured("the test row limit fits the default collection limit")
        .open(named::<DomainName>("default"), named::<RelayName>("events"));
        encoder
    }

    /// One frame holding a row for each of `user_ids`, as the subscription's encoder writes it.
    fn row_frame(encoder: &SubscriptionRowEncoder, user_ids: &[u32]) -> SubscriptionRowFrame {
        let schema = Schema::new(vec![Field::new("user_id", DataType::UInt32, false)]);
        let column = UInt32Array::from(user_ids.to_vec());
        let batch = RecordBatch::try_new(StdArc::new(schema), vec![StdArc::new(column)])
            .assured("the column matches the one-field schema");
        let unparametrized = vec![None; user_ids.len()];
        let frames = encoder
            .encode(&batch, &unparametrized, SubscriptionRowSelection::All)
            .assured("the test rows match the subscription's row schema");
        let Ok([frame]) = <[SubscriptionRowFrame; 1]>::try_from(frames) else {
            panic!("a handful of rows fits one frame");
        };
        frame
    }

    fn sender(
        behavior: SubscriptionDeliveryBehavior,
    ) -> (SubscriptionSender, SessionFrames, outbound::SessionOutbound) {
        let (outbound, frames) = outbound::channel(
            CancellationToken::new(),
            &nervix_models::SessionCapabilities::default(),
        );
        let sender = SubscriptionSender {
            handle: handle(),
            lane: outbound.subscription_lane(),
            limits: SessionLimits::DEFAULT,
            behavior,
            dropped_rows: 0,
            losses: DeliveryLosses {
                dropped: crate::runtime::Runtime::default()
                    .metrics()
                    .session_subscription_dropped_rows(
                        &named::<DomainName>("default"),
                        &named::<RelayName>("events"),
                    ),
            },
        };
        (sender, frames, outbound)
    }

    /// The next frame the transport would write, decoded.
    async fn next_event(frames: &mut SessionFrames) -> ServerEvent {
        let frame = timeout(WAIT, frames.next())
            .await
            .assured("the sender queues its frames before the test reads them")
            .assured("the test holds the session's producers");
        let frame = VerifiedFrame::verify(frame.into_bytes(), &SessionLimits::DEFAULT)
            .assured("the server encodes frames the session limits admit");
        let ServerMessage::Event(event) = ServerMessage::decode(&frame).assured("a frame decodes")
        else {
            panic!("a subscription sends only events");
        };
        event
    }

    fn delivered_rows(event: ServerEvent) -> usize {
        let ServerEvent::SubscriptionRows(rows) = event else {
            panic!("expected subscription rows, found {event:?}");
        };
        rows.batch().len()
    }

    #[nervix_primitives::test]
    async fn a_dropping_subscription_reports_what_it_dropped_before_its_next_rows() {
        let encoder = encoder();
        let (mut sender, mut frames, _outbound) = sender(SubscriptionDeliveryBehavior::Dropping);
        for _ in 0..nervix_models::SessionCapabilities::default().queue_capacity() {
            sender
                .offer_rows(row_frame(&encoder, &[1]))
                .assured("the lane has room until it is full");
        }
        sender
            .offer_rows(row_frame(&encoder, &[2, 3]))
            .assured("a full lane drops rows rather than closing");
        assert_eq!(sender.dropped_rows, 2, "a full lane drops the frame");
        // The loss is still unreported and finds no room either, so these rows are dropped too.
        sender
            .offer_rows(row_frame(&encoder, &[4]))
            .assured("a full lane drops rows rather than closing");
        assert_eq!(sender.dropped_rows, 3);

        // Room for the loss report and the rows that follow it.
        assert_eq!(delivered_rows(next_event(&mut frames).await), 1);
        assert_eq!(delivered_rows(next_event(&mut frames).await), 1);
        sender
            .offer_rows(row_frame(&encoder, &[5]))
            .assured("the lane has room again");
        for _ in 2..nervix_models::SessionCapabilities::default().queue_capacity() {
            assert_eq!(delivered_rows(next_event(&mut frames).await), 1);
        }
        let ServerEvent::SubscriptionDeliveryLost(lost) = next_event(&mut frames).await else {
            panic!("the loss is reported before the rows that follow it");
        };
        assert_eq!(lost.subscription, handle());
        assert_eq!(lost.dropped_rows.get(), 3);
        assert_eq!(sender.dropped_rows, 0, "a reported loss starts a new count");
        assert_eq!(delivered_rows(next_event(&mut frames).await), 1);

        sender.lane.withdrawal().withdraw();
        assert_eq!(
            sender.offer_rows(row_frame(&encoder, &[6])),
            Err(LaneClosed),
            "rows of a withdrawn subscription end its delivery"
        );
    }

    #[nervix_primitives::test]
    async fn skipped_rows_are_reported_with_their_cause_and_count() {
        let (mut sender, mut frames, _outbound) = sender(SubscriptionDeliveryBehavior::Blocking);
        let skipped = SkippedRows {
            cause: RowsSkippedCause::FilterFailed,
            rows: NonZeroU64::new(2).assured("two is non-zero"),
            message: "session subscription predicate failed: division by zero".to_string(),
        };

        sender.offer_skipped(skipped).assured("the lane has room");

        let ServerEvent::SubscriptionRowsSkipped(reported) = next_event(&mut frames).await else {
            panic!("skipped rows are reported as such");
        };
        assert_eq!(reported.subscription, handle());
        assert_eq!(reported.cause, RowsSkippedCause::FilterFailed);
        assert_eq!(reported.skipped_rows.get(), 2);
        assert_eq!(
            reported.message,
            "session subscription predicate failed: division by zero"
        );
        sender.lane.withdrawal().withdraw();
        let gone = SkippedRows {
            cause: RowsSkippedCause::EncodingFailed,
            rows: NonZeroU64::MIN,
            message: "rows could not be encoded".to_string(),
        };
        assert_eq!(
            sender.offer_skipped(gone),
            Err(LaneClosed),
            "a report for a withdrawn subscription ends its delivery"
        );
    }
}
