//! The memory-ordering claims of the client batch admission fence, explored by Loom over the
//! production quiesce control, acknowledgement trackers and node work counts.
//!
//! Layer: test harness.
//!
//! - **Owns.** The admission-fence invariants: a client batch whose admission races a quiesce is
//!   either counted by the drain that follows the quiesce, or refused before anything is
//!   dispatched under it. One invariant holds for a drain that waits for every acknowledgement
//!   root, and one for a stop's drain, which waits for no root that has yet to resolve and so
//!   learns of the batch from the ingestor's work alone.
//! - **Depends on.** `IngestorQuiesceControl::track_client_batch`, the ingestor's acknowledgement
//!   root trackers and work counts, and the Loom runner of `nervix-model-harness`.
//! - **Must not know.** The endpoint task, producers, the admission worker, or what a batch holds.
//!
//! One thread admits a batch and the other engages a quiesce and reads the counts a drain reads,
//! so the only synchronization between them is the fence's own. The quiesce decision is a real
//! publication outside every model: Loom runs its loads and replacements in the order it schedules
//! the threads, and it schedules a thread only at its own operations, exploring the orders of those
//! that touch the same location. The draining thread therefore reads a count once before it
//! engages, as a drain that polls does. That read touches the count the admission raises, so Loom
//! also explores running the whole admission, including its real read of the decision, before the
//! engagement publishes. The model then observes whether the counts' own orderings close the race.
//! A yield would not do: after a thread yields, Loom never lets its loads return a value the thread
//! saw before the yield, which hides exactly the stale read the race needs.
//!
//! Each kind of drain has a model of its own. The admission raises the work last, so a drain that
//! read the work by read-modify-write and then the roots would acquire the whole admission with the
//! first read, and the model could no longer show that the roots need theirs. `just test-loom` runs
//! the models, and `just test-loom-qualification` shows that a drain loading any of the counts
//! instead of reading it by read-modify-write makes its model fail.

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
const STOP_FENCE: InvariantId = InvariantId::new("runtime.client-ingestor.stop-fence");

/// What one client ingestor's admissions and drains share.
#[derive(Clone)]
struct ClientIntake {
    control: Arc<IngestorQuiesceControl>,
    trackers: Arc<IngestorAckRootTrackers>,
    work: Arc<NodeQuiesceCounters>,
}

impl ClientIntake {
    fn open() -> Self {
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
        Self {
            control: Arc::new(IngestorQuiesceControl::new(
                IngestQuiesceMode::Suspend,
                metrics,
                metric_labels,
            )),
            trackers: Arc::new(IngestorAckRootTrackers::detached()),
            work: Arc::new(NodeQuiesceCounters::default()),
        }
    }
}

#[test]
fn loom_a_client_batch_racing_a_quiesce_is_counted_by_its_drain_or_refused() {
    explore(ADMISSION_FENCE, || {
        let intake = ClientIntake::open();
        let admitting = intake.clone();
        // An admitted batch keeps its root unresolved past the join, as one dispatched is.
        let admission = spawn(move || {
            admitting
                .control
                .track_client_batch(&admitting.trackers, &admitting.work)
                .ok()
        });

        // The read a polling drain makes before the quiesce, which lets the admission run first:
        // see the module documentation. Nothing is decided on it.
        let held_before_the_quiesce = intake.trackers.ingestor_outstanding();
        intake
            .control
            .engage(IngestorQuiesceCause::OwnershipHandoff);
        let held = intake.trackers.ingestor_outstanding();
        let held_for_handoff = intake.trackers.ingestor_outstanding_for_ownership_handoff();
        // Every decision was taken before the join below, which orders nothing either side read.
        let admitted = admission
            .join()
            .assured("the admitting side only counts and decides one batch");
        if admitted.is_some() {
            assert!(
                held != 0 && held_for_handoff != 0,
                "a client batch was admitted after a quiesce whose drain did not count it"
            );
        }
        assert!(
            held_before_the_quiesce <= 1,
            "one admission tracks one root"
        );
    });
}

#[test]
fn loom_a_client_batch_racing_a_stop_is_work_its_drain_counts_or_refused() {
    explore(STOP_FENCE, || {
        let intake = ClientIntake::open();
        let admitting = intake.clone();
        // An admitted batch keeps its work counted past the join, as one on its way into the graph
        // does.
        let admission = spawn(move || {
            admitting
                .control
                .track_client_batch(&admitting.trackers, &admitting.work)
                .ok()
        });

        // As in the model above, this read lets the admission run first.
        let held_before_the_stop = intake.work.admitted_work();
        intake.control.engage(IngestorQuiesceCause::DomainStop);
        let held = intake.work.admitted_work_after_quiesce();
        let admitted = admission
            .join()
            .assured("the admitting side only counts and decides one batch");
        if admitted.is_some() {
            assert!(
                held != 0,
                "a client batch was admitted after a stop whose drain did not count its work"
            );
        }
        assert!(held_before_the_stop <= 1, "one admission counts one batch");
    });
}
