//! How an ingestor's quiesce takes input from a listener between graph copies.
//!
//! Layer: data plane.
//! - **Owns.** The pause mode applied between copies, bounded retention, and how teardown ends
//!   the unit's listener and clears retained payloads.
//! - **Depends on.** The publication and payload buffer of the unit's quiesce.
//! - **Must not know.** The connector's transport, the graph's routes, or its decoder.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the quiesce decision during a listener handoff"
    )
)]

use super::*;

impl IngestorQuiesceControl {
    /// Only connected pause modes give the retiring graph copy's listener to the next copy.
    pub(in crate::runtime) fn listener_replacement_mode(&self) -> Option<IngestQuiesceMode> {
        let publication = self.published.load();
        let mode = &publication.modes.active;
        (matches!(
            mode,
            IngestQuiesceMode::Buffer { .. } | IngestQuiesceMode::Drop
        ) && publication.modes.active_supported_by_connector
            && !publication
                .decision
                .cause()
                .is_some_and(IngestorQuiesceCause::stops_intake_regardless_of_mode))
        .then(|| mode.clone())
    }

    pub(in crate::runtime) fn buffers_during_replacement(&self, mode: &IngestQuiesceMode) -> bool {
        matches!(mode, IngestQuiesceMode::Buffer { .. }) && !self.paused_by_memory_pressure()
    }

    /// An ownership handoff, domain stop or shutdown ends a parked listener even when
    /// graph activation never starts the next copy.
    pub(in crate::runtime) async fn wait_until_listener_stops(&self) {
        let mut observation = self.observation();
        while !observation
            .publication
            .decision
            .cause()
            .is_some_and(IngestorQuiesceCause::stops_intake_regardless_of_mode)
        {
            nervix_primitives::task::consume_budget().await;
            self.wait_for_change_since(&mut observation).await;
        }
    }

    /// Takes in what the original listener read after its graph copy ended. The old pause mode
    /// governs those arrivals even if the pause reached its deadline or the next copy changed it.
    pub(in crate::runtime) fn retain_during_replacement(
        &self,
        mode: &IngestQuiesceMode,
        payload: BufferedIngestPayload,
    ) {
        if let IngestorQuiesceHandling::Buffer { max_size, overflow } =
            IngestorQuiesceHandling::declared_by(mode)
            && !self.paused_by_memory_pressure()
        {
            self.retain(payload, max_size, RetentionOverflow::Declared(overflow));
        } else {
            self.record_dropped(1);
        }
    }

    #[cfg(test)]
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "tests terminate the installed quiesce once")
    )]
    pub(in crate::runtime) fn terminate(&self, end: IngestorQuiesceEnd) -> usize {
        let (dropped, close) = self.terminate_and_take_listener(end);
        drop(close);
        dropped
    }

    /// Ends admission and drops retained payloads immediately. Await the returned close before
    /// teardown finishes so a later start cannot pass the old listener's close.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an installed ingestor's quiesce ends once at teardown"
        )
    )]
    pub(in crate::runtime) fn terminate_and_take_listener(
        &self,
        end: IngestorQuiesceEnd,
    ) -> (usize, impl Future<Output = ()> + use<>) {
        let close = self.listener_replacement.terminate();
        let dropped = {
            let mut buffer = self.buffer.lock();
            let dropped = buffer.retained_records();
            buffer.end(end);
            self.buffered_records.store(0, Ordering::SeqCst);
            self.buffered_bytes.store(0, Ordering::Relaxed);
            dropped
        };
        self.sync_buffered_metrics();
        self.record_dropped(dropped.arch_into());
        (dropped, close)
    }
}
