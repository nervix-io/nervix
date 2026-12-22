//! The memory-ordering claim of the client batch admission fence, explored by Loom over the
//! production quiesce control and acknowledgement trackers.
//!
//! Layer: test harness.
//!
//! - **Owns.** The admission-fence invariant: a client batch whose admission races a quiesce is
//!   either counted by the drain that follows the quiesce, or refused before anything is
//!   dispatched under it.
//! - **Depends on.** `IngestorQuiesceControl::track_client_batch`, the ingestor's acknowledgement
//!   root trackers and work counts, and the Loom runner of `nervix-model-harness`.
//! - **Must not know.** The endpoint task, producers, the admission worker, or what a batch holds.
//!
//! One thread admits a batch and the other engages a quiesce and reads the counts a drain reads,
//! so the only synchronization between them is the fence's own. The quiesce decision is a real
//! publication outside every model: Loom runs its loads and replacements in the order it schedules
//! the threads, and it schedules a thread only at its own operations, exploring the orders of those
//! that touch the same location. The draining thread therefore reads the root count once before it
//! engages, as a drain that polls does. That read touches the count the admission raises, so Loom
//! also explores running the whole admission, including its real read of the decision, before the
//! engagement publishes. The model then observes whether the counts' own orderings close the race.
//! It reads the ingestor's work, all a stop's drain reads, before the roots: a read-modify-write of a
//! root count that the admission raised would acquire the admission and hide a stale read of the work.
//! A yield would not do in place of the read before the engagement: after a thread yields, Loom never
//! lets its loads return a value the thread saw before the yield, which hides exactly the stale read
//! the race needs. `just test-loom` runs the model, and `just test-loom-qualification` shows that a
//! drain loading any of the counts instead of reading it by read-modify-write makes it fail.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_models::{DomainName, IngestorName};
use nervix_primitives::sync::Arc;

use super::{
    IngestQuiesceMode, IngestorAckRootTrackers, IngestorQuiesceCause, IngestorQuiesceControl,
    NodeQuiesceCounters, RuntimeMetrics,
};

const ADMISSION_FENCE: InvariantId = InvariantId::new("runtime.client-ingestor.admission-fence");

#[test]
fn loom_a_client_batch_racing_a_quiesce_is_counted_by_its_drain_or_refused() {
    explore(ADMISSION_FENCE, || {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("tenant").assured("a literal domain name");
        let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
        let metric_labels = metrics.register_ingestor_quiesce(
            &domain,
            &ingestor,
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Client(
                nervix_models::ClientIngestorEntity::Producer,
            ),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Suspend,
            metrics,
            metric_labels,
        ));
        let trackers = Arc::new(IngestorAckRootTrackers::detached());
        let counters = Arc::new(NodeQuiesceCounters::default());
        let admitting_control = Arc::clone(&control);
        let admitting_trackers = Arc::clone(&trackers);
        let admitting_counters = Arc::clone(&counters);
        // An admitted batch keeps its root unresolved and its work counted past the join, as one on
        // its way into the graph does.
        let admission = spawn(move || {
            admitting_control
                .track_client_batch(&admitting_trackers, &admitting_counters)
                .ok()
        });

        // The read a polling drain makes before the quiesce, which lets the admission run first:
        // see the module documentation. Nothing is decided on it.
        let held_before_the_quiesce = trackers.ingestor_outstanding();
        control.engage(IngestorQuiesceCause::OwnershipHandoff);
        let work_held = counters.admitted_work();
        let held = trackers.ingestor_outstanding();
        let held_for_handoff = trackers.ingestor_outstanding_for_ownership_handoff();
        // Every decision was taken before the join below, which orders nothing either side read.
        let admitted = admission
            .join()
            .assured("the admitting side only counts and decides one batch");
        if admitted.is_some() {
            assert!(
                work_held != 0 && held != 0 && held_for_handoff != 0,
                "a client batch was admitted after a quiesce whose drain did not count it"
            );
        }
        assert!(
            held_before_the_quiesce <= 1,
            "one admission tracks one root"
        );
    });
}
