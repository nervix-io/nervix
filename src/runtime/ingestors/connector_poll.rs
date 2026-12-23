//! A paced poll's intake: how the messages one poll returned enter the graph in bounded batches, or
//! as they arrive.
//!
//! Layer: data plane.
//!
//! - **Owns.** Reporting the records a poll could not read, counting header values its connector
//!   dropped, splitting the messages it did read into intake batches no larger than the bound the
//!   ingestor's entity declares, starting an ingest group of its own for each batch, handing an
//!   answer that arrives as it is read to its arriving intake, and offering an answer the outside
//!   system refused to the ingestor's own error arms.
//! - **Depends on.** The connector ingestor contract's poll result and the ingestor host's
//!   unacknowledged intake, quiesce control and ingest group flush.
//! - **Must not know.** A connector driver, the domain cadence that schedules the poll, or the
//!   paced loop's readiness and retry decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{IngestorPollAnswer, IngestorPollMessage, RefusedPollAnswer};

use super::*;

/// What taking in one poll's answer did.
#[derive(Debug)]
pub(super) struct PollIntake {
    /// Whether any message entered an ingest group. The caller flushes the group holding the last.
    pub(super) entered: bool,
    /// How an answer read as it arrived ended, which decides the poll's outcome; none for
    /// messages read whole, whose outcome was known when the poll returned.
    pub(super) arriving: Option<ArrivingAnswerEnd>,
}

/// The intake batches one poll's messages enter the graph in: consecutive runs of at most `bound`
/// messages, in the order the ingestor returned them, each observed at the poll's instant.
pub(super) struct PollIntakeBatches {
    messages: std::vec::IntoIter<IngestorPollMessage>,
    bound: NonZeroUsize,
    observed_at: Timestamp,
}

impl PollIntakeBatches {
    pub(super) fn new(
        messages: Vec<IngestorPollMessage>,
        bound: NonZeroUsize,
        observed_at: Timestamp,
    ) -> Self {
        Self {
            messages: messages.into_iter(),
            bound,
            observed_at,
        }
    }
}

impl Iterator for PollIntakeBatches {
    type Item = BufferedIngestPayload;

    fn next(&mut self) -> Option<Self::Item> {
        let entries: Vec<_> = self
            .messages
            .by_ref()
            .take(self.bound.get())
            .map(|message| {
                let metadata = BufferedIngestMetadata::polled(message.metadata, message.headers);
                (message.payload, metadata)
            })
            .collect();
        if entries.is_empty() {
            return None;
        }
        Some(BufferedIngestPayload::batch(entries, self.observed_at))
    }
}

impl RuntimeIngestorHost {
    /// Takes in what `poll` answered: messages read whole in intake batches of at most
    /// `intake_batch` messages, or one answer as it arrives. Each batch after the first starts an
    /// ingest group of its own: the group holding the batch before it flushes first, so a large
    /// poll is never one group of any size.
    ///
    /// Everything the poll answered counts as work the unit admitted until it was taken in, and the
    /// rows it left in the open group count until a flush hands them on.
    pub(super) async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<PollIntake> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
        let IngestorPoll {
            answer,
            undecodable,
            dropped_header_values,
            observed_at,
        } = poll;
        // Messages read whole count, undecoded, from now on, and each intake batch takes its
        // messages' count with it. An answer read as it arrives counts what it holds as it reads it.
        let mut held = self.held_payloads.hold(0);
        if let IngestorPollAnswer::Messages(messages) = &answer {
            let bytes =
                raw_payload_bytes(messages.iter().map(|message| message.payload.as_slice()));
            self.interactions.reads.payloads(messages.len(), bytes);
            held.resize(bytes);
        }
        if dropped_header_values > 0 {
            self.interactions
                .header_values_dropped
                .inc_by(dropped_header_values.arch_into());
        }
        // The source would answer the same message the same way on the next poll, so each message
        // the connector could not decode is consumed as a decode rejection, and the rest of the
        // poll goes on.
        for undecodable in &undecodable {
            nervix_primitives::task::consume_budget().await;
            self.consume_undecodable(undecodable, observed_at).await;
        }
        let messages = match answer {
            IngestorPollAnswer::Messages(messages) => messages,
            IngestorPollAnswer::Refused(refused) => {
                // The outside system answered, so the poll is over: an answer that refuses it, or
                // that the statement's arms cannot read, is an error of the ingestor's own, and
                // nothing of it enters the graph.
                self.consume_refused_poll(refused, observed_at).await;
                return Ok(PollIntake {
                    entered: false,
                    arriving: None,
                });
            }
            IngestorPollAnswer::Arriving(arriving) => {
                let intake = self.intake_arriving(arriving, in_hand).await?;
                self.interactions
                    .reads
                    .payloads(1, intake.end.bytes().arch_into());
                return Ok(PollIntake {
                    entered: intake.entered,
                    arriving: Some(intake.end),
                });
            }
        };
        let batches = PollIntakeBatches::new(messages, intake_batch, observed_at);
        let entered = self.intake_poll_batches(batches, held).await;
        self.collector.count_until_flushed(in_hand);
        Ok(PollIntake {
            entered: entered?,
            arriving: None,
        })
    }

    /// Takes in the messages of one poll batch by batch, whose bytes `held` counts, and answers
    /// whether any message entered an ingest group.
    async fn intake_poll_batches(
        &mut self,
        batches: PollIntakeBatches,
        mut held: nervix_execution::HeldBytes,
    ) -> IngestorIntakeResult<bool> {
        let mut entered = false;
        for payload in batches {
            nervix_primitives::task::consume_budget().await;
            if entered {
                self.flush().await?;
            }
            // The batch takes its messages' count off the poll's hold, which counted every message
            // once, and carries it wherever it goes: its delivery ends it once its rows are
            // decoded, a drop policy ends it with the batch, and the pause buffer that retains the
            // batch takes it over. So the messages count once at every moment of the hand-over.
            let taken: u64 = payload.byte_len().arch_into();
            let payload = payload.counted_by(held.split_off(taken));
            // A paced ingestor's transport needs no service between polls.
            if self.intake_unacknowledged_payload(payload, None).await? {
                entered = true;
            }
        }
        Ok(entered)
    }

    /// Offers the answer `refused` of a poll observed at `observed_at` to the ingestor's own arms,
    /// as an error of the operation `poll` and of the answer's class: the one the statement gives
    /// it, or why the statement's arms cannot read it.
    async fn consume_refused_poll(&self, refused: RefusedPollAnswer, observed_at: Timestamp) {
        let RefusedPollAnswer {
            class,
            cause,
            external_code,
            payload,
            headers,
            metadata,
        } = refused;
        let error = RaisedMessageError {
            reference: nervix_primitives::time::uuid_v7(),
            class: MessageErrorClass::Rejected(class),
            message: format!("refused poll: {cause:#}"),
            operation: MessageErrorOperation::Poll,
            operation_index: None,
            fields: SortedSet::new(),
            occurred_at: observed_at,
            external_code,
            retry_after: None,
        };
        let buffered = BufferedIngestMetadata::polled(metadata, headers);
        let row = buffered.row();
        self.decode_rejections
            .consume_refused_poll(
                &self.runtime,
                &self.domain,
                &self.ingestor,
                error,
                RefusedPoll {
                    body: payload,
                    row: &row,
                },
            )
            .await;
    }

    /// Consumes one message a paced poll read and its connector could not decode, for the typed
    /// cause `report`, as a decode rejection of the poll observed at `observed_at`.
    async fn consume_undecodable(
        &self,
        report: &Report<nervix_connector::IngestorError>,
        observed_at: Timestamp,
    ) {
        let rejection = DecodeRejection::undecodable(self.connector, report, observed_at);
        // The connector kept neither the message's bytes nor its transport facts, so its arms read
        // only the error.
        self.decode_rejections
            .consume(
                &self.runtime,
                &self.domain,
                &self.ingestor,
                rejection,
                RefusedPayload {
                    bytes: None,
                    metadata: None,
                    acks: AckSet::empty(),
                },
            )
            .await;
    }
}
