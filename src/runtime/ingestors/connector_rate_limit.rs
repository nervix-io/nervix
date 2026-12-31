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

    /// Takes in a batch as [`IngestorLoopServices::intake_unacknowledged`] does, each payload once
    /// the unit's allowance admits it. An excess payload is refused before decoding.
    pub(super) async fn admit_and_take_in_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.handles.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata_rows(&messages), None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => {
                return self
                    .take_in_unacknowledged(messages, maintenance, in_hand)
                    .await;
            }
        };
        let mut run = Vec::with_capacity(messages.len());
        for (message, cost) in messages.into_iter().zip(costs) {
            nervix_primitives::task::consume_budget().await;
            if let Some(rejection) = self.admit_payload(cost, &message.metadata)? {
                self.reject_rate_limited(&rejection, &message, AckSet::empty())
                    .await;
            } else {
                run.push(message);
            }
        }
        if run.is_empty() {
            return Ok(());
        }
        self.take_in_unacknowledged(run, maintenance, in_hand).await
    }

    /// Takes in a batch as [`IngestorLoopServices::intake_acknowledged`] does, each payload once
    /// the unit's allowance admits it. An excess payload is refused before decoding.
    pub(super) async fn admit_and_take_in_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.handles.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata_rows(&messages), None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => {
                let acknowledgement = self
                    .take_in_acknowledged(messages, maintenance, in_hand)
                    .await?;
                return Ok(IngestorBatchAcknowledgement::new(acknowledgement));
            }
        };
        let mut acknowledgement: Option<RuntimeBatchAcknowledgement> = None;
        let mut run = Vec::with_capacity(messages.len());
        for (message, cost) in messages.into_iter().zip(costs) {
            nervix_primitives::task::consume_budget().await;
            if let Some(rejection) = self.admit_payload(cost, &message.metadata)? {
                self.reject_acknowledged(&rejection, &message, &mut acknowledgement)
                    .await;
            } else {
                run.push(message);
            }
        }
        if !run.is_empty() {
            let taken = self.take_in_acknowledged(run, maintenance, in_hand).await?;
            join_run(&mut acknowledgement, taken);
        }
        let acknowledgement = match acknowledgement {
            Some(acknowledgement) => acknowledgement,
            None => self.batch_acknowledgement(BatchRoots::new(&self.ack_root_trackers, 0)),
        };
        Ok(IngestorBatchAcknowledgement::new(acknowledgement))
    }

    /// Takes in an unacknowledged batch on a returning transport, judging each payload in order
    /// via `split_batch` and stopping at the first `PAUSE` refusal.
    pub(super) async fn admit_and_take_in_unacknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorRateLimitSplit> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
        let total = messages.len();
        let metadata = metadata_rows(&messages);
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.handles.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata, None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => {
                self.take_in_unacknowledged(messages, maintenance, in_hand)
                    .await?;
                return Ok(IngestorRateLimitSplit {
                    consumed: total,
                    pause_until: None,
                });
            }
        };
        let split = self
            .allowance
            .as_mut()
            .verified("allowance was checked above")
            .split_batch(costs, &metadata, actual_utc_now())
            .change_context(IngestorIntakeError::RateLimit)?;
        let consumed = split.prefix_len();
        let pause_until = split.returned.map(|suffix| suffix.pause);
        let mut slots: Vec<Option<IngestorIntakeMessage<'_>>> =
            messages.into_iter().map(Some).collect();
        for skipped in &split.skipped {
            nervix_primitives::task::consume_budget().await;
            let message = slots
                .get(skipped.index)
                .and_then(Option::as_ref)
                .verified("split_read skipped index is within the batch");
            self.reject_rate_limited(&skipped.refusal, message, AckSet::empty())
                .await;
        }
        let mut run = Vec::with_capacity(split.accepted.len());
        for index in split.accepted {
            let message = slots
                .get_mut(index)
                .and_then(Option::take)
                .verified("split_read accepted index is unique and within the batch");
            run.push(message);
        }
        if !run.is_empty() {
            self.take_in_unacknowledged(run, maintenance, in_hand)
                .await?;
        }
        Ok(IngestorRateLimitSplit {
            consumed,
            pause_until,
        })
    }

    /// Takes in an acknowledged batch on a returning transport, judging each payload in order via
    /// `split_batch` and stopping at the first `PAUSE` refusal.
    pub(super) async fn admit_and_take_in_acknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<SplitAcknowledgedIntake> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
        let total = messages.len();
        let metadata = metadata_rows(&messages);
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.handles.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata, None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => {
                let acknowledgement = self
                    .take_in_acknowledged(messages, maintenance, in_hand)
                    .await?;
                return Ok(SplitAcknowledgedIntake {
                    split: IngestorRateLimitSplit {
                        consumed: total,
                        pause_until: None,
                    },
                    acknowledgement: Some(IngestorBatchAcknowledgement::new(acknowledgement)),
                });
            }
        };
        let split = self
            .allowance
            .as_mut()
            .verified("allowance was checked above")
            .split_batch(costs, &metadata, actual_utc_now())
            .change_context(IngestorIntakeError::RateLimit)?;
        let consumed = split.prefix_len();
        let pause_until = split.returned.map(|suffix| suffix.pause);
        if consumed == 0 {
            return Ok(SplitAcknowledgedIntake {
                split: IngestorRateLimitSplit {
                    consumed: 0,
                    pause_until,
                },
                acknowledgement: None,
            });
        }
        let mut acknowledgement: Option<RuntimeBatchAcknowledgement> = None;
        let mut slots: Vec<Option<IngestorIntakeMessage<'_>>> =
            messages.into_iter().map(Some).collect();
        for skipped in &split.skipped {
            nervix_primitives::task::consume_budget().await;
            let message = slots
                .get(skipped.index)
                .and_then(Option::as_ref)
                .verified("split_read skipped index is within the batch");
            self.reject_acknowledged(&skipped.refusal, message, &mut acknowledgement)
                .await;
        }
        let mut run = Vec::with_capacity(split.accepted.len());
        for index in split.accepted {
            let message = slots
                .get_mut(index)
                .and_then(Option::take)
                .verified("split_read accepted index is unique and within the batch");
            run.push(message);
        }
        if !run.is_empty() {
            let taken = self.take_in_acknowledged(run, maintenance, in_hand).await?;
            join_run(&mut acknowledgement, taken);
        }
        let acknowledgement = match acknowledgement {
            Some(acknowledgement) => acknowledgement,
            None => self.batch_acknowledgement(BatchRoots::new(&self.ack_root_trackers, 0)),
        };
        Ok(SplitAcknowledgedIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until,
            },
            acknowledgement: Some(IngestorBatchAcknowledgement::new(acknowledgement)),
        })
    }

    /// Takes in an independently settled acknowledged batch on a returning transport, judging each
    /// payload once via `split_batch` and returning one settlement outcome per consumed message in
    /// `0..consumed` while stopping at the first `PAUSE` refusal.
    pub(super) async fn admit_and_take_in_individual_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<SplitIndividualIntake> {
        self.pause_before_intake_if_armed().await;
        let total = messages.len();
        let (consumed, pause_until, rejections) = if self.allowance.is_some() {
            let metadata = metadata_rows(&messages);
            let run = ProgramRun {
                executor: self.handles.executor(),
                now: actual_utc_now(),
                ack_timing: self.handles.remote_ack_timing(),
            };
            let costs = self
                .allowance
                .as_ref()
                .verified("allowance was checked above")
                .costs(run, &metadata, None)
                .await
                .change_context(IngestorIntakeError::RateLimit)?;
            let split = self
                .allowance
                .as_mut()
                .verified("allowance was checked above")
                .split_batch(costs, &metadata, actual_utc_now())
                .change_context(IngestorIntakeError::RateLimit)?;
            let consumed = split.prefix_len();
            let pause_until = split.returned.map(|suffix| suffix.pause);
            let mut rejections: Vec<Option<RateLimitRejection>> =
                (0..consumed).map(|_| None).collect();
            for skipped in split.skipped {
                *rejections
                    .get_mut(skipped.index)
                    .verified("split_batch skipped index is within the consumed prefix") =
                    Some(skipped.refusal);
            }
            (consumed, pause_until, rejections)
        } else {
            (total, None, (0..total).map(|_| None).collect())
        };
        if consumed == 0 {
            return Ok(SplitIndividualIntake {
                split: IngestorRateLimitSplit {
                    consumed: 0,
                    pause_until,
                },
                outcomes: Vec::new(),
            });
        }
        let mut outcomes = Vec::with_capacity(consumed);
        for (index, (message, rejection)) in messages
            .into_iter()
            .take(consumed)
            .zip(rejections)
            .enumerate()
        {
            nervix_primitives::task::consume_budget().await;
            if let Some(refusal) = rejection {
                let mut acknowledgement = None;
                self.reject_acknowledged(&refusal, &message, &mut acknowledgement)
                    .await;
                let acknowledgement = acknowledgement.unwrap_or_else(|| {
                    self.batch_acknowledgement(BatchRoots::new(&self.ack_root_trackers, 0))
                });
                outcomes.push(IndividualIntakeOutcome::Acknowledged(
                    IngestorBatchAcknowledgement::new(acknowledgement),
                ));
                continue;
            }
            let in_hand = self.count_in_hand();
            match self
                .take_in_acknowledged(
                    vec![message],
                    reborrow_maintenance(&mut maintenance),
                    in_hand,
                )
                .await
            {
                Ok(acknowledgement) => outcomes.push(IndividualIntakeOutcome::Acknowledged(
                    IngestorBatchAcknowledgement::new(acknowledgement),
                )),
                Err(error) if error.current_context().stopped() => {
                    for _ in index..consumed {
                        outcomes.push(IndividualIntakeOutcome::Stopped);
                    }
                    break;
                }
                Err(error) => {
                    self.report_error(format!("{error:#}"));
                    outcomes.push(IndividualIntakeOutcome::IntakeRefused);
                }
            }
        }
        Ok(SplitIndividualIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until,
            },
            outcomes,
        })
    }
}
