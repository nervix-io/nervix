//! What the emitter host does with the records a transfer that broke had already written.
//!
//! Layer: data plane.
//! - **Owns.** Settling the source rows of the records a connector reported written on a transfer
//!   that broke, by the action the emitter's `ON LOST IN FLIGHT` declares: `RESEND` leaves them
//!   unresolved for the retry policy, `ASSUME DELIVERED` resolves them as delivered, and `FAIL`
//!   gives each an `unavailable` message error saying its outcome is unknown. Observing each
//!   occurrence: its count by action, the latest one for `DESCRIBE EMITTER`, and a `debug` event.
//! - **Depends on.** The emitter's buffered batches and the state of their rows, the action its
//!   plan carries, the node's message-error delivery and the emitter's interaction metrics.
//! - **Must not know.** Which connector wrote the records or how it framed them, how a payload is
//!   retained, or when the emitter retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::EmitterRecordPosition;
use nervix_models::LostInFlightAction;

use super::*;

/// The message of every error `FAIL` gives a record. It names no value of the record.
const OUTCOME_UNKNOWN: &str = "the transfer that carried this message broke after the message was \
                               written, so whether the destination received it is unknown";

/// The source rows of the records one write's broken transfer had at least partly written, and the
/// action the emitter's statement declares for them.
#[derive(Debug)]
pub(super) struct LostInFlightRows {
    action: LostInFlightAction,
    /// The rows, in the order the transfer wrote the records that carry them.
    rows: Vec<EmitterRecordPosition>,
}

impl LostInFlightRows {
    pub(super) fn new(action: LostInFlightAction, rows: Vec<EmitterRecordPosition>) -> Self {
        Self { action, rows }
    }

    /// The action a write that reported `records` records lost in flight settles them with: the
    /// one the emitter `declared`. A connector reports records lost in flight only where its
    /// entity, mode and client transport can break a transfer partway, which the registry made the
    /// emitter declare, so a report without a declared action breaks the connector contract.
    pub(super) fn declared_action(
        declared: Option<LostInFlightAction>,
        records: usize,
    ) -> EmitterRuntimeResult<LostInFlightAction> {
        let Some(action) = declared else {
            return Err(Report::new(EmitterRuntimeError::UndeclaredLostInFlight {
                records,
            }));
        };
        Ok(action)
    }

    /// Resolves the rows as delivered when the emitter assumes them delivered, with
    /// `acknowledgements` saying who acknowledges them, exactly as for rows the destination
    /// confirmed; it changes nothing under any other action. A row resolves once, so a row the
    /// write's payload already resolved stays as it is. It runs before anything is awaited, so a
    /// stop that cuts the write's settlement short never leaves these rows unresolved and carried by
    /// no payload.
    pub(super) fn deliver_assumed(
        &self,
        batches: &mut [EmitterPublishBatch],
        acknowledgements: DeliveredAcknowledgements,
    ) -> EmitterRuntimeResult<()> {
        if self.action != LostInFlightAction::AssumeDelivered {
            return Ok(());
        }
        for EmitterRecordPosition {
            batch_index,
            row_index,
        } in &self.rows
        {
            let batch = batches.get_mut(*batch_index).ok_or_else(|| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "a record lost in flight references missing emitter batch {batch_index}"
                ))
            })?;
            batch.mark_delivered(*row_index, acknowledgements)?;
        }
        Ok(())
    }

    /// Counts the occurrence under its action, publishes it as the emitter's latest, and reports
    /// it at `debug`. Its time is the execution time of the batch the first row came from, which
    /// every error `FAIL` gives these rows carries too.
    pub(super) fn observe(
        &self,
        context: &EmitterConnectorContext,
        batches: &[EmitterPublishBatch],
    ) -> EmitterRuntimeResult<()> {
        let first = self
            .rows
            .first()
            .verified("a transfer reports records lost in flight only once it wrote one");
        let batch = batches.get(first.batch_index).ok_or_else(|| {
            Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                "a record lost in flight references missing emitter batch {}",
                first.batch_index
            ))
        })?;
        let at = batch.execution_now();
        let messages: u64 = self.rows.len().arch_into();
        context
            .interactions
            .record_lost_in_flight(self.action, messages, at);
        tracing::debug!(
            domain = %context.domain,
            emitter = %context.emitter,
            action = self.action.label(),
            messages,
            "a transfer broke after writing records whose outcome is unknown; the emitter settles \
             them by its ON LOST IN FLIGHT"
        );
        Ok(())
    }

    /// Gives every row an `unavailable` error of the `publish` operation saying its outcome is
    /// unknown, with no code of the outside system, and hands it to the emitter's error arms,
    /// counting each row it resolves as failed; it changes nothing under any other action.
    pub(super) async fn fail(
        self,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
    ) -> EmitterRuntimeResult<()> {
        if self.action != LostInFlightAction::Fail {
            return Ok(());
        }
        let mut outcomes = context.interactions.record_outcomes();
        for position in self.rows {
            nervix_primitives::task::consume_budget().await;
            let execution_now = row_execution_time(batches, position)?;
            let error = raised_message_error(
                execution_now,
                MessageErrorClass::UNAVAILABLE,
                OUTCOME_UNKNOWN.to_string(),
                MessageErrorOperation::Publish,
                None,
                std::iter::empty(),
            );
            let newly_failed = route_row_error(context, batches, position, error).await?;
            if newly_failed {
                outcomes.fail();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "emitter_lost_in_flight_tests.rs"]
mod tests;
