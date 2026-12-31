//! What a pause retained for an ingestor unit, ahead of everything the unit's loop read after it.
//!
//! Layer: data plane.
//!
//! - **Owns.** The order between what the quiesce retained and the input a loop has in hand: the
//!   decision that input is taken in under is read only once nothing retained could still go behind
//!   it. And what becomes of unacknowledged input in hand when the copy stops, which joins what is
//!   retained, for the unit's next copy.
//! - **Depends on.** The ingestor host's delivery of one retained payload, its flush, its quiesce
//!   control, its stop and the service of a transport whose payload waits.
//! - **Must not know.** A connector driver, how a payload is decoded, or which loop drives the
//!   host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl RuntimeIngestorHost {
    /// The quiesce decision the input in the loop's hands is taken in under, read once everything
    /// the quiesce retained went ahead of it. `maintenance` services the transport meanwhile.
    ///
    /// The loop replays what a pause retained before it reads on, but a pause can also end while
    /// the loop has input in hand. It read that input last, so what is retained goes first. A pause
    /// that begins meanwhile ends the replay, and decides on the input behind what is still
    /// retained. The stop ends the replay too, and the input is then not taken in.
    pub(super) async fn decide_behind_retained(
        &mut self,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorQuiesceObservation> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let decided = self.quiesce.observation();
            if !decided.allows_replay() || !self.quiesce.retains_payloads() {
                return Ok(decided);
            }
            if *self.shutdown.borrow() {
                return Err(Report::new(IngestorIntakeError::Stopped));
            }
            // Boxed, because only the intake that meets the end of a pause replays anything, and
            // the future of every intake would carry the replay's otherwise.
            Box::pin(self.replay_retained(reborrow_maintenance(&mut maintenance))).await?;
        }
    }

    /// Delivers what the quiesce retained, oldest first, until nothing is left of it, a new pause
    /// begins or the copy stops, while `maintenance` services the transport. A payload the graph
    /// refuses is reported, as where the loop replays it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host replays what a pause retained ahead of the input its loop \
                      has in hand"
        )
    )]
    async fn replay_retained(
        &mut self,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        // The delivery of a retained payload takes the whole host, so the transport's service has
        // handles of its own.
        let runtime = self.runtime.clone();
        let domain = self.domain.clone();
        let ingestor = self.ingestor.clone();
        let status = self.status.clone();
        let mut transport = WaitingTransport {
            maintenance: reborrow_maintenance(&mut maintenance),
            runtime: &runtime,
            domain: &domain,
            ingestor: &ingestor,
            status: &status,
            retry: self.retry.clone(),
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let delivered = transport.serve(pin!(self.deliver_retained())).await;
            match delivered {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                Err(error) if error.current_context().stopped() => return Err(error),
                Err(error) => self.report_error(format!("{error:#}")),
            }
        }
    }

    /// Hands on the rows a replay left in the open ingest group, ahead of a batch that is a group
    /// of its own.
    pub(super) async fn flush_replayed(&mut self) {
        if self.collector.is_empty() {
            return;
        }
        if let Err(error) = self.flush().await {
            self.report_error(format!("{error:#}"));
        }
    }

    /// Leaves `payload`, which the loop has in hand as this copy stops, to the unit's next copy.
    ///
    /// Nothing acknowledges the payload, so no transport is sure to present it again. The quiesce
    /// takes it over as it does during a pause: behind everything it retains, and within what the
    /// ingestor's `ON QUIESCE` lets it buffer. An ingestor that buffers nothing drops the payload,
    /// and its intake ends as `stopped`.
    pub(super) fn leave_to_next_copy(
        &self,
        payload: BufferedIngestPayload,
        stopped: Report<IngestorIntakeError>,
    ) -> IngestorIntakeResult<()> {
        match self.quiesce.retain_for_next_copy(payload) {
            IngestorQuiesceIntake::Buffered
            | IngestorQuiesceIntake::Dropped
            | IngestorQuiesceIntake::Rejected => Ok(()),
            IngestorQuiesceIntake::Dispatch(_) => {
                self.report_stopped_delivery();
                Err(stopped)
            }
        }
    }

    /// Delivers the oldest payload this instance's quiesce buffer retained, and answers whether it
    /// delivered one.
    ///
    /// Its sender gave the buffer ownership of a retained payload. Its decoding waits for a permit
    /// of the node's data-path semaphore, and for room in the node's total, rather than being
    /// refused, and the payload stays retained, counted with its bytes, until its first run of
    /// messages is decoded. A shutdown or a new quiesce before then ends that wait and leaves the
    /// payload at the front of the buffer, so it is delivered first when this copy of the unit, or
    /// its next one, drains the buffer again.
    /// From its first run on the payload leaves the buffer and is work in motion: nothing else holds
    /// it, so a stop waits until all of it is delivered, and only an enforced stop's cut ends it. A
    /// payload its codec refused leaves the buffer as a decode rejection, after the messages before
    /// the failure.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host delivers one retained payload on each loop turn while its \
                      buffer drains"
        )
    )]
    pub(super) async fn deliver_retained(&mut self) -> IngestorIntakeResult<bool> {
        let Some(retained) = self.quiesce.take_buffered() else {
            return Ok(false);
        };
        let row_bound = self.group_row_bound();
        // The pause buffer already counts this retained payload in the node's total until
        // delivery finishes, so its decoding is accepted work and does not reserve its raw bytes
        // a second time.
        let mut decoding = BatchDecoding::new(
            &self.codec,
            retained.payload().kept_payloads(),
            row_bound,
            self.refused_bytes(),
        )
        .with_value_limit(self.intake.value_limit)
        .reserving_as(nervix_execution::DataKind::Completion)
        .already_held()
        .held_in(self.held_payloads.clone());
        let mut decoded = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let next = decoding.next(&self.runtime, self.handles.executor(), &mut self.collector);
            let Some(event) = retained.run_until_interrupted(&self.shutdown, next).await else {
                // Dropping returns the payload to the front or removes an abandoned request. In the
                // latter case the host can continue draining under the same pause decision.
                self.collector.discard_unaccepted();
                return Ok(retained
                    .reply()
                    .is_some_and(endpoint_pause::EndpointPauseReply::abandoned));
            };
            let event = match event {
                Ok(event) => event,
                Err(refusal) => {
                    // A wait for a place ends in a refusal only once the node's executor admits no
                    // more work, which happens only as the node stops. The refusal judged nothing,
                    // so the payload stays retained.
                    self.collector.discard_unaccepted();
                    return Err(refusal.change_context(IngestorIntakeError::Stopped));
                }
            };
            if matches!(event, DecodeEvent::GroupFull)
                && !decoded
                    .iter()
                    .any(|seen| matches!(seen, DecodeEvent::Run { .. }))
            {
                // Flush rows already held in the shared open collector from earlier payloads
                // before retrying this retained payload, without marking it in motion yet.
                self.runtime
                    .flush_ingest_collector(
                        &self.domain,
                        &self.ingestor,
                        &self.parametrized_senders,
                        &mut self.collector,
                    )
                    .await
                    .change_context(IngestorIntakeError::Flush)?;
                continue;
            }
            let starts = decoding.in_motion_after(&event);
            decoded.push(event);
            if starts {
                break;
            }
        }
        // From here on the payload is work in motion. A quiesce published before it was counted may
        // have found nothing in hand, so the payload stays retained while replay is paused.
        let in_hand = self.count_in_hand();
        if !self.quiesce.allows_replay() {
            self.collector.discard_unaccepted();
            return Ok(false);
        }
        if retained.is_endpoint() {
            if retained.reply().is_some_and(|reply| !reply.admit()) {
                self.collector.discard_unaccepted();
                if let Some(reply) = retained.refuse_endpoint() {
                    reply.answer(endpoint_pause::EndpointPauseOutcome::Finished(
                        EndpointRequestOutcome::NotAdmitted(
                            endpoint_acknowledgement::EndpointAdmissionRefusal::PauseExpired,
                        ),
                    ));
                }
                return Ok(true);
            }
            let mut delivery = retained.into_endpoint(&self.quiesce);
            let delivered = if let Some(reply) = delivery.reply.take() {
                self.deliver_waiting_endpoint(&delivery.payload, decoding, decoded, reply)
                    .await
            } else {
                self.dispatch_retained_payload(&delivery.payload, decoding, decoded)
                    .await
            };
            self.collector.count_until_flushed(in_hand);
            delivered?;
            return Ok(true);
        }
        // The payload's first run is decoded, so it leaves the buffer before the group accepts
        // its messages.
        let payload = retained.finish();
        let delivered = self
            .dispatch_retained_payload(&payload, decoding, decoded)
            .await;
        self.collector.count_until_flushed(in_hand);
        delivered?;
        Ok(true)
    }
}
