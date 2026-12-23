//! The memory-ordering claim of an ingestor loop's read, explored by Loom over the production
//! quiesce control.
//!
//! Layer: test harness.
//!
//! - **Owns.** The suspension-fence invariant: a read that a loop begins while its ingestor is being
//!   suspended is either counted by the drain that follows the suspension, or never begins.
//! - **Depends on.** `IngestorLoopRead::begin`, `IngestorQuiesceControl::has_stopped_admitting`, and
//!   the Loom runner of `nervix-model-harness`.
//! - **Must not know.** Transports, what a read returns, or which operation suspends the ingestor.
//!
//! One thread begins a read. The other suspends the ingestor and asks whether it has stopped
//! admitting, so the only synchronization between them is the fence's own. The quiesce decision is
//! a real publication outside every model, as in the model of an endpoint request's admission, and
//! the loop's side runs in the model's body for the reason given there: the first execution begins
//! the read before the suspension is published, and the count both threads reach makes Loom also
//! explore a suspension published before the loop counts its read. `just test-loom` runs the model,
//! and `just test-loom-qualification` shows that a drain loading the count instead of reading it by
//! read-modify-write makes it fail.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_models::{DomainName, IngestorEntityKind, IngestorName, KafkaIngestorEntity, Unit};

use super::*;

const SUSPENSION_FENCE: InvariantId = InvariantId::new("runtime.ingestor-read.suspension-fence");

#[test]
fn loom_a_read_racing_a_suspension_is_counted_by_its_drain_or_never_begins() {
    explore(SUSPENSION_FENCE, || {
        let metrics = RuntimeMetrics::default();
        let metric_labels = metrics.register_ingestor_quiesce(
            &DomainName::parse("tenant").assured("a literal domain name"),
            &IngestorName::parse("orders_in").assured("a literal ingestor name"),
            Unit::SINGLE,
            None,
            IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Suspend,
            metrics,
            metric_labels,
        ));
        let suspended_control = Arc::clone(&control);
        let suspension = spawn(move || {
            suspended_control.engage(IngestorQuiesceCause::DomainStop);
            suspended_control.has_stopped_admitting()
        });

        // A read that began stays underway past the join, as one that waits for its transport does.
        let mut read = IngestorLoopRead::none_underway(control);
        let began = read.begin();
        // Both sides decided before this join, which orders nothing either of them read.
        let stopped_admitting = suspension
            .join()
            .assured("the suspending side only suspends the ingestor and asks one question");
        assert!(
            !(began && stopped_admitting),
            "a read began although the drain that followed its ingestor's suspension found none"
        );
    });
}
