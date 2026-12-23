//! How an ingestor host admits each payload through its unit's `RATE LIMIT` allowance: the
//! charges a payload costs, admitting it or consuming it as a rate-limit rejection, and holding
//! an on-demand intake back until the allowance has room.
//!
//! Layer: data plane.
//!
//! - **Owns.** Turning a payload's cost into charges, asking the unit's allowance to admit them,
//!   consuming a rejected or throttled payload through the ingestor's own error arms, and the hold
//!   that waits for room while an on-demand transport stays serviced and the open group is flushed
//!   when due.
//! - **Depends on.** The unit's bound rate limit and its counters, the ingestor host's transport
//!   maintenance, flush and acknowledgement roots.
//! - **Must not know.** A connector driver, how a clause measures a payload, or the graph past the
//!   ingest group.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_models::RateLimitHandling;

use super::*;

/// What a unit's allowance decided on one payload it costs.
pub(super) enum PayloadAdmission {
    /// The allowance admitted the payload, which the host takes in.
    Admitted,
    /// The payload is consumed as this rate-limit rejection.
    Rejected(RateLimitRejection),
    /// The allowance has no room for the payload before this instant.
    HoldUntil(Instant),
}

impl RuntimeIngestorHost {
    /// The charges of a payload `cost` describes, or the rejection of a payload whose measure
    /// failed, which the payload names by `metadata`.
    pub(super) fn payload_charges(
        cost: PayloadCost,
        metadata: &IngestMetadataRow<'_>,
    ) -> Result<Vec<nervix_rate_limit::Charge>, RateLimitRejection> {
        match cost {
            PayloadCost::Charges(charges) => Ok(charges),
            PayloadCost::Rejected { clause, cause } => Err(RateLimitRejection::new(
                clause,
                cause,
                metadata,
                actual_utc_now(),
            )),
        }
    }

    /// Admits the payload `metadata` names, which costs `charges`, through this unit's allowance.
    pub(super) fn admit_payload(
        &mut self,
        charges: &[nervix_rate_limit::Charge],
        metadata: &IngestMetadataRow<'_>,
    ) -> IngestorIntakeResult<PayloadAdmission> {
        let allowance = self
            .allowance
            .as_mut()
            .verified("only an ingestor with a RATE LIMIT allowance costs its payloads");
        let decision = allowance
            .admit(charges)
            .change_context(IngestorIntakeError::RateLimit)?;
        match decision {
            AllowanceDecision::Admitted => Ok(PayloadAdmission::Admitted),
            AllowanceDecision::WaitUntil {
                clause,
                until,
                retry_after,
            } => {
                match allowance.handling() {
                    RateLimitHandling::Hold => Ok(PayloadAdmission::HoldUntil(until)),
                    RateLimitHandling::Throttle => Ok(PayloadAdmission::Rejected(
                        allowance.throttled(clause, retry_after, metadata, actual_utc_now()),
                    )),
                }
            }
            AllowanceDecision::AboveBurst {
                clause,
                cost,
                burst,
            } => Ok(PayloadAdmission::Rejected(RateLimitRejection::new(
                clause,
                RateLimitRejectionCause::AboveBurst { cost, burst },
                metadata,
                actual_utc_now(),
            ))),
        }
    }

    /// Consumes `message` as `rejection`, once the ingestor's own arms have handled it: `acks`
    /// resolves once what they send of it is accepted.
    pub(super) async fn reject_rate_limited(
        &self,
        rejection: &RateLimitRejection,
        message: &IngestorIntakeMessage<'_>,
        acks: AckSet,
    ) {
        let allowance = self
            .allowance
            .as_ref()
            .verified("only an ingestor with a RATE LIMIT allowance costs its payloads");
        let bytes = match allowance.refused_bytes() {
            RefusedPayloadBytes::Keep => Some(bytes::Bytes::copy_from_slice(message.payload)),
            RefusedPayloadBytes::Discard => None,
        };
        allowance
            .reject(
                rejection,
                RefusedPayload {
                    bytes,
                    metadata: Some(&message.metadata),
                    acks,
                },
            )
            .await;
    }

    /// Consumes `message` of an acknowledged batch as `rejection`: its root, which joins the
    /// batch's acknowledgement, waits for what the ingestor's own arms send of it.
    pub(super) async fn reject_acknowledged(
        &self,
        rejection: &RateLimitRejection,
        message: &IngestorIntakeMessage<'_>,
        acknowledgement: &mut Option<RuntimeBatchAcknowledgement>,
    ) {
        let mut roots = BatchRoots::new(&self.ack_root_trackers, 1);
        let root = roots.dispatched();
        self.reject_rate_limited(rejection, message, root).await;
        join_run(acknowledgement, self.batch_acknowledgement(roots));
    }

    /// Holds this intake back until `until`, when the unit's allowance has room for the payload
    /// it holds back again, and counts the hold. The open ingest group is flushed whenever its
    /// cadence falls due meanwhile, and at once when the unit is quiesced. A stop ends the hold and
    /// the intake: nothing the host had not yet taken in is dispatched.
    ///
    /// No operation that suspends the ingestor waits for the allowance, so the loop's read is not
    /// underway while the hold lasts. It is again once the allowance has room, because what the hold
    /// kept back then enters the graph.
    pub(super) async fn hold_intake(
        &mut self,
        until: Instant,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        enum HoldWake {
            FlushOrSignalChanged,
            Stopped,
            TransportFailed(Report<IngestorError>),
        }

        let started = Instant::now();
        if let Some(allowance) = &self.allowance {
            allowance.record_hold_started();
        }
        self.loop_read.end();
        let mut retry = self.retry.clone();
        let mut retry_after = None;
        // Observed before the group's flush is read, so a quiesce that makes it due wakes the hold.
        let mut decided = self.quiesce.observation();
        let ended = 'hold: loop {
            let transport = reborrow_maintenance(&mut maintenance);
            let mut servicing = pin!(async move {
                if let Some(delay) = retry_after {
                    nervix_primitives::declare_timer!(
                        retry,
                        "Retries transport maintenance after a failed attempt while an ingestor holds input",
                        setting = "ingestor RETRY POLICY" => sleep(delay)
                    )
                    .await;
                }
                maintain_held_transport(transport, Some(until)).await
            });
            loop {
                nervix_primitives::task::consume_budget().await;
                // A stop an earlier wait already saw on this receiver changes it no more.
                if *self.delivery_stop.borrow() {
                    break 'hold Err(Report::new(IngestorIntakeError::Stopped));
                }
                let next_flush = self.next_flush();
                let delivery_stop = &mut self.delivery_stop;
                let interrupted = async {
                    nervix_primitives::select! {
                        changed = delivery_stop.changed() => {
                            if changed.is_err() {
                                HoldWake::Stopped
                            } else {
                                HoldWake::FlushOrSignalChanged
                            }
                        }
                        () = self.quiesce.wait_for_change_since(&mut decided) => {
                            HoldWake::FlushOrSignalChanged
                        }
                        () = wait_for_flush(next_flush) => HoldWake::FlushOrSignalChanged,
                        error = &mut servicing => HoldWake::TransportFailed(error),
                    }
                };
                // The deadline is the boundary's timer. Once it passes, the caller asks the
                // allowance again.
                let Ok(wake) = nervix_primitives::declare_timer!(
                    pacing,
                    "Returns to intake when the rate allowance can be checked again",
                    timeout_at(until, interrupted)
                )
                .await
                else {
                    break 'hold Ok(());
                };
                match wake {
                    HoldWake::Stopped => {
                        break 'hold Err(Report::new(IngestorIntakeError::Stopped));
                    }
                    HoldWake::FlushOrSignalChanged => {}
                    HoldWake::TransportFailed(error) => {
                        // A control failure judged none of this batch's records. Retry the
                        // control work while the records keep their ordinary allowance and
                        // settlement.
                        let delay = retry.take_wait().after(&error);
                        self.record_transport_failure(&error, delay);
                        self.report_error(format!("{error:#}"));
                        retry_after = Some(delay);
                        break;
                    }
                }
                // The stop signal changed, which the next turn reads, the quiesce state changed, or
                // a flush fell due.
                if self.next_flush().is_some_and(|due| due <= Instant::now())
                    && let Err(error) = self.flush().await
                {
                    break 'hold Err(error);
                }
            }
        };
        if let Some(allowance) = &self.allowance {
            allowance.record_hold_ended(started.elapsed());
        }
        if ended.is_ok() {
            self.loop_read.count();
        }
        ended
    }
}
