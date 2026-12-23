//! The reads an ingestor's loops have underway, which decide when an ingestor has stopped
//! admitting.
//!
//! Layer: data plane.
//! - **Owns.** Counting each read from before its loop asks the transport until the host took in
//!   everything the read returned, which reads a quiesce decision still lets begin, and when an
//!   ingestor has stopped admitting.
//! - **Depends on.** The ingestor's published quiesce decision and the drain count.
//! - **Must not know.** A transport or its driver, how a host takes in what a read returned, or
//!   which operation waits for the ingestor.
//!
//! A suspended ingestor still sends on what it had already read, so its published decision alone
//! says nothing about a loop that has yet to see it. The loop counts its read and then looks at the
//! decision, while whoever suspends the ingestor publishes the decision and then looks at the
//! count. So either the read shows in the count, or the loop finds the decision and reads nothing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above"),
    nervix::context(
        recurring,
        reason = "an ingestor's loop counts every read and poll it begins"
    )
)]

use super::*;

impl IngestorQuiesceControl {
    /// Whether nothing the ingestor reads enters its graph any more. A suspended ingestor stops
    /// once every read it began before the suspension ended. Any other quiesced one stops at once,
    /// because its decision keeps what the ingestor goes on reading out of the graph.
    pub(in crate::runtime) fn has_stopped_admitting(&self) -> bool {
        let decision = self.decision();
        decision.cause().is_some() && self.unfinished_reads(decision) == 0
    }

    /// The reads a suspended ingestor began before its suspension and has yet to end. Whatever they
    /// return still enters the graph.
    pub(in crate::runtime) fn finishing_reads(&self) -> usize {
        self.unfinished_reads(self.decision())
    }

    /// The reads that end before an ingestor under `decision` has stopped admitting: those underway
    /// once it is suspended, and none of an ingestor that goes on reading.
    fn unfinished_reads(&self, decision: IngestorQuiesceDecision) -> usize {
        if !decision.suspends_intake() {
            return 0;
        }
        self.reads.read()
    }

    /// The count a drain registers with, so a read that ends wakes it.
    pub(in crate::runtime) fn reads_underway(&self) -> &DrainCount {
        &self.reads
    }
}

/// The read of one ingestor loop, counted in its ingestor's control while it is underway. A loop
/// whose task ends inside a read ends it by dropping this.
#[derive(Debug)]
pub(in crate::runtime) struct IngestorLoopRead {
    /// Outlives the loop, which counts its reads here for the operations that hold the ingestor.
    control: Arc<IngestorQuiesceControl>,
    underway: bool,
}

impl IngestorLoopRead {
    pub(in crate::runtime) fn none_underway(control: Arc<IngestorQuiesceControl>) -> Self {
        Self {
            control,
            underway: false,
        }
    }

    /// Begins a read unless the ingestor is suspended, and answers whether it began.
    pub(in crate::runtime) fn begin(&mut self) -> bool {
        self.begin_unless(IngestorQuiesceControl::should_suspend_intake)
    }

    /// Begins a poll unless the ingestor's decision skips its polls, and answers whether it began.
    pub(in crate::runtime) fn begin_poll(&mut self) -> bool {
        self.begin_unless(IngestorQuiesceControl::should_skip_poll)
    }

    /// Counts the read before it asks whether the ingestor's decision refuses it. Asked first, a
    /// suspension could be published and find no read between the two.
    fn begin_unless(&mut self, refused: fn(&IngestorQuiesceControl) -> bool) -> bool {
        self.count();
        if refused(&self.control) {
            self.end();
        }
        self.underway
    }

    /// Counts the read as underway, whatever the ingestor's decision.
    pub(in crate::runtime) fn count(&mut self) {
        if self.underway {
            return;
        }
        self.control.reads.add(1);
        self.underway = true;
    }

    /// Ends the read, if one is underway.
    pub(in crate::runtime) fn end(&mut self) {
        if !self.underway {
            return;
        }
        self.control.reads.subtract(1);
        self.underway = false;
    }
}

impl Drop for IngestorLoopRead {
    fn drop(&mut self) {
        self.end();
    }
}

#[cfg(all(test, feature = "loom"))]
#[path = "ingestor_quiesce_reads_loom_models.rs"]
mod loom_models;
