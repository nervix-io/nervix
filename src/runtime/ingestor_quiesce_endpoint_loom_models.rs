//! The memory-ordering claim of an endpoint request's admission fence, explored by Loom over the
//! production quiesce control and node work counts.
//!
//! Layer: test harness.
//!
//! - **Owns.** The admission-fence invariant: an endpoint request whose admission races a quiesce is
//!   either counted by the drain that follows the quiesce, or kept out of the graph.
//! - **Depends on.** `IngestorQuiesceControl::pause_endpoint`, the ingestor's work counts, and the
//!   Loom runner of `nervix-model-harness`.
//! - **Must not know.** Transports, decoding, or the route a request takes into the graph.
//!
//! One thread admits a request and the other engages a quiesce and reads the count a stop's drain
//! reads, so the only synchronization between them is the fence's own. The quiesce decision is a
//! real publication outside every model: Loom runs its loads and replacements in the order it
//! schedules the threads, and it schedules a thread only at its own operations. A request looks at
//! the decision before it counts itself, and one that finds the quiesce engaged never reaches the
//! count, so a model that ran the drain first would hold no race for Loom to explore. The admission
//! therefore runs in the model's body, which Loom keeps running until it waits for the other thread.
//! The first execution takes the whole admission before the engagement publishes, and the count both
//! threads reach makes Loom also explore the engagement between the request's two looks.
//! `just test-loom` runs the model, and `just test-loom-qualification` shows that a drain loading
//! the count instead of reading it by read-modify-write makes it fail.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{NoIngestHeaders, NoIngestMetadata};
use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_models::{DomainName, HttpIngestorEntity, IngestorEntityKind, IngestorName, Unit};

use super::*;

const ADMISSION_FENCE: InvariantId = InvariantId::new("runtime.endpoint-request.admission-fence");

#[test]
fn loom_an_endpoint_request_racing_a_quiesce_is_counted_by_its_drain_or_kept_out() {
    explore(ADMISSION_FENCE, || {
        let metrics = RuntimeMetrics::default();
        let metric_labels = metrics.register_ingestor_quiesce(
            &DomainName::parse("tenant").assured("a literal domain name"),
            &IngestorName::parse("orders_in").assured("a literal ingestor name"),
            Unit::SINGLE,
            None,
            IngestorEntityKind::Http(HttpIngestorEntity::Endpoint),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Reject {
                retry_after: "1s".to_string(),
            },
            metrics,
            metric_labels,
        ));
        let work = Arc::new(NodeQuiesceCounters::default());
        let stopping_control = Arc::clone(&control);
        let stopping_work = Arc::clone(&work);
        let stop = spawn(move || {
            stopping_control.engage(IngestorQuiesceCause::DomainStop);
            stopping_work.admitted_work_after_quiesce()
        });

        let intake = control.pause_endpoint(
            &work,
            b"order",
            IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(5)),
            Timestamp::from_unix_nanos(1),
            None,
            None,
        );
        // A request let in stays counted past the join, as one on its way into the graph is.
        let admitted = match intake {
            EndpointPauseIntake::Live(admitted) => Some(admitted),
            EndpointPauseIntake::Refused { .. } => None,
            EndpointPauseIntake::Buffered | EndpointPauseIntake::Waiting(_) => {
                panic!("a rejecting quiesce keeps no request")
            }
        };
        // Every decision was taken before this join, which orders nothing either side read.
        let held = stop
            .join()
            .assured("the stopping side only engages the quiesce and reads one count");
        if admitted.is_some() {
            assert!(
                held != 0,
                "an endpoint request was let in after a quiesce whose drain did not count it"
            );
        }
    });
}
