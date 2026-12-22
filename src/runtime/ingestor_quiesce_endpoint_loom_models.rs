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
//! One thread admits a request and the other engages a quiesce and reads the count a drain reads, so
//! the only synchronization between them is the fence's own. The quiesce decision is a real
//! publication outside every model, so the draining thread reads the count once before it engages,
//! for the reason the client batch's admission fence in `client_ingestor_loom_models.rs` gives: Loom
//! then also explores running the whole admission before the engagement publishes. `just test-loom`
//! runs the model, and `just test-loom-qualification` shows that a drain loading the count instead of
//! reading it by read-modify-write makes it fail.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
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
        let admitting_control = Arc::clone(&control);
        let admitting_work = Arc::clone(&work);
        // A request let in stays counted past the join, as one on its way into the graph is.
        let admission = spawn(move || {
            let intake = admitting_control.pause_endpoint(
                &admitting_work,
                b"order",
                IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(5)),
                Timestamp::from_unix_nanos(1),
                None,
            );
            match intake {
                EndpointPauseIntake::Live(admitted) => Some(admitted),
                EndpointPauseIntake::Refused { .. } => None,
                EndpointPauseIntake::Buffered | EndpointPauseIntake::Waiting(_) => {
                    panic!("a rejecting quiesce keeps no request")
                }
            }
        });

        // The read a polling drain makes before the quiesce, which lets the admission run first: see
        // the module documentation. Nothing is decided on it.
        let held_before_the_quiesce = work.admitted_work();
        control.engage(IngestorQuiesceCause::DomainStop);
        let held = work.admitted_work();
        // Every decision was taken before the join below, which orders nothing either side read.
        let admitted = admission
            .join()
            .assured("the admitting side only counts and decides one request");
        if admitted.is_some() {
            assert!(
                held != 0,
                "an endpoint request was let in after a quiesce whose drain did not count it"
            );
        }
        assert!(
            held_before_the_quiesce <= 1,
            "one admission counts one request"
        );
    });
}
