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
            match transport.serve(self.deliver_retained()).await {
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
}
