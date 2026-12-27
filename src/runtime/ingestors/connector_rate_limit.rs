//! How an ingestor host checks each read payload against its unit's `RATE LIMIT` allowance and
//! consumes a refused payload through the ingestor's error arms.
//!
//! Layer: data plane.
//!
//! - **Owns.** Turning a payload's cost into charges, asking the unit's allowance to admit them,
//!   consuming a rejected or throttled payload through the ingestor's own error arms.
//! - **Depends on.** The unit's bound rate limit and its counters and the ingestor host's
//!   acknowledgement roots.
//! - **Must not know.** A connector driver, how a clause measures a payload, or the graph past the
//!   ingest group.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl RuntimeIngestorHost {
    /// Admits the payload through this unit's allowance, or stamps its refusal at intake.
    pub(super) fn admit_payload(
        &mut self,
        cost: PayloadCost,
        metadata: &IngestMetadataRow<'_>,
    ) -> IngestorIntakeResult<Option<RateLimitRejection>> {
        let allowance = self
            .allowance
            .as_mut()
            .verified("only an ingestor with a RATE LIMIT allowance costs its payloads");
        let decision = allowance
            .admit(cost)
            .change_context(IngestorIntakeError::RateLimit)?;
        let rejection = match decision {
            AllowanceDecision::Admitted => None,
            AllowanceDecision::Rejected { clause, cause } => Some(RateLimitRejection::new(
                clause,
                cause,
                metadata,
                actual_utc_now(),
            )),
            AllowanceDecision::Pause { .. } => {
                return Err(Report::new(IngestorIntakeError::RateLimit));
            }
        };
        Ok(rejection)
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
}
