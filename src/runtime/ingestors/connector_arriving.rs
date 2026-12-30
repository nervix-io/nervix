//! A paced poll's answer read as it arrives: how its messages enter the graph while the rest of
//! the answer is still on its way.
//!
//! Layer: data plane.
//!
//! - **Owns.** Deciding, before an arriving answer's body is read, whether it is decoded as it
//!   arrives, read whole for a pause that retains payloads, or dropped; reading its body only as
//!   its decoding needs bytes; accepting its messages into ingest groups as they are decoded and
//!   moving them on while the answer goes on; and how its reading ended.
//! - **Depends on.** The connector ingestor contract's arriving answer, the arriving decoding, and
//!   the ingestor host's quiesce control, ingest group, flush and decode rejections.
//! - **Must not know.** A connector driver, the domain cadence that schedules the poll, or the
//!   paced loop's readiness and retry decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use bytes::Bytes;
use futures_util::FutureExt as _;
use nervix_connector::{ArrivingPollMessage, IngestRowHeaders, IngestorPollBody};

use super::*;
use crate::runtime::{
    ingest_decoding::{ArrivingDecoding, ArrivingEvent},
    ingestor_quiesce::ArrivingQuiesceIntake,
};

/// How reading an answer that arrived as it was read ended.
#[derive(Debug)]
pub(super) enum ArrivingAnswerEnd {
    /// The answer was read to its end, or until its codec refused it, `bytes` bytes of it.
    Read { bytes: usize },
    /// A pause dropped or rejected the answer before any of its body was read, or the answer was
    /// larger than a pause that retains payloads could ever hold, after `bytes` bytes of it.
    NotTaken { bytes: usize },
    /// The transport failed before the answer ended, after `bytes` bytes of it: what was decoded
    /// before the failure was taken in.
    Failed {
        bytes: usize,
        failure: Report<IngestorError>,
    },
}

impl ArrivingAnswerEnd {
    /// The bytes of the answer that arrived.
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Read { bytes } | Self::NotTaken { bytes } | Self::Failed { bytes, .. } => *bytes,
        }
    }
}

/// What taking in an arriving answer did.
#[derive(Debug)]
pub(super) struct ArrivingIntake {
    /// Whether any message entered an ingest group.
    pub(super) entered: bool,
    pub(super) end: ArrivingAnswerEnd,
}

/// What a wait for the next bytes of an arriving answer ended with.
enum ArrivalWait {
    /// The transport delivered bytes, ended the answer, or failed.
    Read(IngestorResult<Option<Bytes>>),
    /// The open group is due to be flushed.
    Flush,
    /// The instance stops.
    Stopped,
}

impl RuntimeIngestorHost {
    /// Takes in an answer whose body arrives as it is read, which `in_hand` counts, behind
    /// everything the quiesce still retains and under the quiesce decision in effect before any of
    /// its body is read. Each run of its messages is taken in at the instant it is accepted, as the
    /// answer arrives, and an answer read whole at the instant it was read.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host takes in each arriving answer a paced poll returns"
        )
    )]
    pub(super) async fn intake_arriving(
        &mut self,
        answer: ArrivingPollMessage,
        in_hand: NodeQuiesceWorkGuard,
    ) -> IngestorIntakeResult<ArrivingIntake> {
        // A paced ingestor's transport needs no service between polls.
        let decided = self.decide_behind_retained(None).await?;
        match self.quiesce.arriving_intake(&decided) {
            ArrivingQuiesceIntake::Stream => {
                let taken = self.stream_arriving(answer).await;
                self.collector.count_until_flushed(in_hand);
                taken
            }
            ArrivingQuiesceIntake::Retain { max_size } => {
                // The pause keeps the answer, so nothing that drains under it waits for the sender.
                drop(in_hand);
                self.retain_arriving(answer, max_size).await
            }
            ArrivingQuiesceIntake::Dropped | ArrivingQuiesceIntake::Rejected => {
                Ok(ArrivingIntake {
                    entered: false,
                    end: ArrivingAnswerEnd::NotTaken { bytes: 0 },
                })
            }
        }
    }

    /// Decodes an answer as it arrives and moves its messages on as they are decoded.
    ///
    /// The answer is work in motion from its start, which its caller counts and a pause or stop
    /// waits for: only the instance's stop ends it, which drops the messages decoded and not
    /// accepted yet. The body is read only once the decoding needs its next bytes, so what the
    /// host holds of it is a value that has not ended and the bytes that arrived with its last
    /// part, which the value limit bounds. While it waits for bytes, the open group is flushed when
    /// it is due, so messages move on while the sender is silent. A value the codec refuses is
    /// consumed as a decode rejection after the messages before it, and nothing after it is read.
    async fn stream_arriving(
        &mut self,
        answer: ArrivingPollMessage,
    ) -> IngestorIntakeResult<ArrivingIntake> {
        let ArrivingPollMessage {
            headers,
            metadata,
            mut body,
        } = answer;
        let row = IngestMetadataRow {
            fields: &metadata,
            headers: IngestRowHeaders::Borrowed(&headers),
            position: None,
        };
        let limit = self.intake.value_limit.verified(
            "a poll answers with an arriving body only to a plan whose codec reads it value by \
             value, and that plan bounds each value",
        );
        let decoding = ArrivingDecoding::new(
            &self.codec,
            limit,
            self.group_row_bound(),
            self.refused_bytes(),
            &self.held_payloads,
        );
        let mut decoding = match decoding {
            Ok(decoding) => decoding,
            Err(report) => {
                // Nothing of the answer was read, and nothing waits on an unacknowledged poll.
                self.consume_refused(&row, &report, actual_utc_now(), None, AckSet::empty())
                    .await;
                return Ok(ArrivingIntake {
                    entered: false,
                    end: ArrivingAnswerEnd::NotTaken { bytes: 0 },
                });
            }
        };
        let mut runs = Vec::new();
        let mut entered = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let next = decoding.next(self.handles.executor(), &mut self.collector);
            let event = match until_stopped(&mut self.delivery_stop, next).await {
                Some(Ok(event)) => event,
                Some(Err(refusal)) => {
                    // A wait for a place ends in a refusal only once the node's executor admits no
                    // more work, which happens only as the node stops.
                    self.collector.discard_unaccepted();
                    return Err(refusal.change_context(IngestorIntakeError::Stopped));
                }
                None => {
                    self.collector.discard_unaccepted();
                    self.report_stopped_delivery();
                    return Err(Report::new(IngestorIntakeError::Stopped));
                }
            };
            match event {
                ArrivingEvent::Run { messages } => runs.push(IngestRun {
                    metadata: row,
                    acks: AckSet::empty(),
                    messages,
                }),
                ArrivingEvent::GroupFull => {
                    let accepted = std::mem::take(&mut runs);
                    entered |= self
                        .accept_unacknowledged(accepted, actual_utc_now())
                        .await?;
                    self.flush().await?;
                }
                ArrivingEvent::NeedsInput => {
                    let accepted = std::mem::take(&mut runs);
                    entered |= self
                        .accept_unacknowledged(accepted, actual_utc_now())
                        .await?;
                    if let Some(failure) = self.next_arrival(&mut body, &mut decoding).await? {
                        return Ok(ArrivingIntake {
                            entered,
                            end: ArrivingAnswerEnd::Failed {
                                bytes: decoding.arrived(),
                                failure,
                            },
                        });
                    }
                }
                ArrivingEvent::Ended => {
                    let accepted = std::mem::take(&mut runs);
                    entered |= self
                        .accept_unacknowledged(accepted, actual_utc_now())
                        .await?;
                    return Ok(ArrivingIntake {
                        entered,
                        end: ArrivingAnswerEnd::Read {
                            bytes: decoding.arrived(),
                        },
                    });
                }
                ArrivingEvent::Failed { report, bytes } => {
                    let accepted = std::mem::take(&mut runs);
                    entered |= self
                        .accept_unacknowledged(accepted, actual_utc_now())
                        .await?;
                    // Nothing waits on an unacknowledged poll, so nothing waits on its arms.
                    self.consume_refused(&row, &report, actual_utc_now(), bytes, AckSet::empty())
                        .await;
                    return Ok(ArrivingIntake {
                        entered,
                        end: ArrivingAnswerEnd::Read {
                            bytes: decoding.arrived(),
                        },
                    });
                }
            }
        }
    }

    /// Hands `decoding` the bytes `body` delivers next, or tells it the answer ended, and answers
    /// the transport's failure, when it failed.
    ///
    /// Bytes the transport has ready are handed over at once. When it has none, a decoding that
    /// waits for more bytes than arrived reads what arrived first, so a value that is complete
    /// moves on before the sender sends more. Otherwise the open group is flushed whenever it is
    /// due while the wait goes on; only the instance's stop ends the wait early. A wait that ends
    /// early drops the transport's call, which loses no byte of the answer.
    async fn next_arrival(
        &mut self,
        body: &mut Box<dyn IngestorPollBody>,
        decoding: &mut ArrivingDecoding,
    ) -> IngestorIntakeResult<Option<Report<IngestorError>>> {
        if let Some(read) = body.next_bytes().now_or_never() {
            return Ok(arrived(decoding, read));
        }
        if decoding.sender_paused() {
            return Ok(None);
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let next_flush = self.collector.next_flush();
            let stop = &mut self.delivery_stop;
            let waited = nervix_primitives::select! {
                biased;
                _ = stop.wait_for(|stop| *stop) => ArrivalWait::Stopped,
                read = body.next_bytes() => ArrivalWait::Read(read),
                () = wait_for_flush(next_flush) => ArrivalWait::Flush,
            };
            match waited {
                ArrivalWait::Read(read) => return Ok(arrived(decoding, read)),
                ArrivalWait::Flush => self.flush().await?,
                ArrivalWait::Stopped => {
                    self.collector.discard_unaccepted();
                    self.report_stopped_delivery();
                    return Err(Report::new(IngestorIntakeError::Stopped));
                }
            }
        }
    }

    /// Reads an answer whole for a pause that retains payloads, at most `max_size` bytes, the
    /// most its buffer ever holds, and hands it to the quiesce control as any payload read whole,
    /// under the decision in effect once it was read. An answer larger than that is dropped and
    /// counted once that many bytes arrived, and the rest of it is not read.
    async fn retain_arriving(
        &mut self,
        answer: ArrivingPollMessage,
        max_size: usize,
    ) -> IngestorIntakeResult<ArrivingIntake> {
        let ArrivingPollMessage {
            headers,
            metadata,
            mut body,
        } = answer;
        let mut whole = Vec::new();
        // The answer's bytes count, undecoded, from their arrival, and the answer carries their
        // count into the quiesce control: the pause buffer that retains it takes the count over,
        // and an answer it lets through carries it while it waits to be decoded.
        let mut counted = self.held_payloads.hold(0);
        loop {
            nervix_primitives::task::consume_budget().await;
            let read = match until_stopped(&mut self.delivery_stop, body.next_bytes()).await {
                Some(read) => read,
                None => return Err(Report::new(IngestorIntakeError::Stopped)),
            };
            let bytes = match read {
                Ok(Some(bytes)) => bytes,
                Ok(None) => break,
                Err(failure) => {
                    return Ok(ArrivingIntake {
                        entered: false,
                        end: ArrivingAnswerEnd::Failed {
                            bytes: whole.len(),
                            failure,
                        },
                    });
                }
            };
            let arrived = whole
                .len()
                .checked_add(bytes.len())
                .assured("an answer read whole is held within MAX SIZE, far below usize::MAX");
            if arrived > max_size {
                self.quiesce.record_dropped(1);
                return Ok(ArrivingIntake {
                    entered: false,
                    end: ArrivingAnswerEnd::NotTaken { bytes: arrived },
                });
            }
            whole.extend_from_slice(&bytes);
            counted.resize(whole.len().arch_into());
        }
        let bytes = whole.len();
        let metadata = BufferedIngestMetadata::polled(metadata.retained(bytes), headers);
        let payload = BufferedIngestPayload::batch(vec![(whole, metadata)], actual_utc_now())
            .counted_by(counted);
        // The pause may have ended while the answer arrived, so its payload can go on to the graph.
        let in_hand = self.count_in_hand();
        // A paced ingestor's transport needs no service between polls.
        let entered = self.intake_unacknowledged_payload(payload, None).await;
        self.collector.count_until_flushed(in_hand);
        Ok(ArrivingIntake {
            entered: entered?,
            end: ArrivingAnswerEnd::Read { bytes },
        })
    }
}

/// Hands `decoding` what one read of the transport returned, and answers its failure.
fn arrived(
    decoding: &mut ArrivingDecoding,
    read: IngestorResult<Option<Bytes>>,
) -> Option<Report<IngestorError>> {
    match read {
        Ok(Some(bytes)) => {
            decoding.received(&bytes);
            None
        }
        Ok(None) => {
            decoding.input_ended();
            None
        }
        Err(failure) => Some(failure),
    }
}
