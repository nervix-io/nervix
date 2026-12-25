//! The memory-ordering claims of a drain observation, explored by Loom over the production
//! observation order.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants that a drain observation acquires what moving work released: a batch
//!   a node publishes into a relay, a batch a reader takes from a relay, a batch a relay hands on
//!   to its reader, and a row an ingestor takes in from a read are each visible to an observation
//!   that saw the move's source let it go, a message a force flush resumed is visible to an
//!   observation that saw the flush complete, a row on its way through a WASM guest is visible to a
//!   planned move's observation at one of the places it passes, and a batch that reached what a
//!   node keeps until a flush is counted for an observation made after it did.
//! - **Depends on.** The production observation order, the relay's transit and its readers' unread
//!   batches, node quiesce counters, and the Loom runner of `nervix-model-harness`.
//! - **Must not know.** What the work is, which relay or node holds it, or why the node drains.
//!
//! One thread moves the work and the main thread observes, so the only synchronization between
//! them is the counts' own. A reader's inbox is behind a real lock outside the model, which only
//! the moving thread takes; the counts the observation reads beside it are Loom's.
//! `just test-loom` runs the models, and `just test-loom-qualification` shows that weakening the
//! release or the acquire each model depends on makes it fail.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::{
    InvariantId,
    loom::{explore, spawn},
};
use nervix_models::{IngestorEntityKind, KafkaIngestorEntity, Unit};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::yield_now,
};

use super::{
    BranchQuiesceGauges, IngestQuiesceMode, IngestorQuiesceCause, IngestorQuiesceControl,
    LocalDomainDrainStatus, NodeQuiesceWorkGuard, OneRelayAndNode, OutputBufferQuiesceGauge,
    RuntimeMetrics, domain, ingestor_quiesce::IngestorLoopRead, named,
};
use crate::runtime::{entity_gate::BranchQuiesceDepths, relay_transit::RelayTransitStay};

const MOVING_BATCH: InvariantId = InvariantId::new("runtime.local-drain.moving-batch");
const TAKEN_BATCH: InvariantId = InvariantId::new("runtime.local-drain.taken-batch");
const HANDED_ON_BATCH: InvariantId = InvariantId::new("runtime.local-drain.handed-on-batch");
const TAKEN_IN_ROW: InvariantId = InvariantId::new("runtime.local-drain.taken-in-row");
const HANDOFF_FLUSH_COMPLETION: InvariantId =
    InvariantId::new("runtime.ownership-handoff.flush-completion");
const UNFLUSHED_INPUT: InvariantId = InvariantId::new("runtime.ownership-handoff.unflushed-input");
const FLUSH_COMPLETION: InvariantId = InvariantId::new("runtime.local-drain.flush-completion");
const BUFFERED_ARRIVAL: InvariantId = InvariantId::new("runtime.local-drain.buffered-arrival");
const KEPT_ARRIVAL: InvariantId = InvariantId::new("runtime.local-drain.kept-arrival");

#[test]
fn loom_a_batch_published_while_a_drain_observes_is_never_missing_from_it() {
    explore(MOVING_BATCH, || {
        let sources = Arc::new(OneRelayAndNode::new());
        let mut output = OutputBufferQuiesceGauge::new(sources.counters.clone());
        output.add_batch();
        let publishing_sources = Arc::clone(&sources);
        let publishing = spawn(move || {
            let stay = RelayTransitStay::begin(publishing_sources.fanout.transit().clone());
            output.remove_batches(1);
            stay
        });
        let status = LocalDomainDrainStatus::observe(domain("default"), &*sources);
        let stay = publishing
            .join()
            .assured("the publishing side only moves one batch into the relay");
        assert!(
            status.holds_admitted_work(),
            "a drain observation reported no work while a batch moved from a node into a relay"
        );
        drop(stay);
    });
}

#[test]
fn loom_a_batch_a_reader_takes_while_a_drain_observes_is_never_missing_from_it() {
    explore(TAKEN_BATCH, || {
        let sources = Arc::new(OneRelayAndNode::new());
        let mut reader = sources.attach_reader();
        sources.hand_to_readers();
        let counters = Arc::clone(&sources.counters);
        let taking = spawn(move || {
            let taken = reader.try_recv_with_quiesce(Some(&counters));
            (reader, taken)
        });
        let status = LocalDomainDrainStatus::observe(domain("default"), &*sources);
        let taken = taking
            .join()
            .assured("the reading side only takes one batch");
        assert!(
            status.holds_admitted_work(),
            "a drain observation reported no work while a reader took a batch from a relay"
        );
        drop(taken);
    });
}

#[test]
fn loom_a_batch_a_relay_hands_on_while_a_drain_observes_is_never_missing_from_it() {
    explore(HANDED_ON_BATCH, || {
        let sources = Arc::new(OneRelayAndNode::new());
        let reader = sources.attach_reader();
        let stay = RelayTransitStay::begin(sources.fanout.transit().clone());
        let relay_sources = Arc::clone(&sources);
        let handing_on = spawn(move || {
            relay_sources.hand_to_readers();
            drop(stay);
        });
        let status = LocalDomainDrainStatus::observe(domain("default"), &*sources);
        handing_on
            .join()
            .assured("the relay only hands one batch on");
        assert!(
            status.holds_admitted_work(),
            "a drain observation reported no work while a relay handed a batch on to its reader"
        );
        drop(reader);
    });
}

#[test]
fn loom_a_row_an_ingestor_takes_in_while_a_drain_observes_is_never_missing_from_it() {
    explore(TAKEN_IN_ROW, || {
        let metrics = RuntimeMetrics::default();
        let metric_labels = metrics.register_ingestor_quiesce(
            &domain("default"),
            &named("orders_in"),
            Unit::SINGLE,
            None,
            IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Suspend,
            metrics,
            metric_labels,
        ));
        let sources = Arc::new(OneRelayAndNode::behind_ingestor(Arc::clone(&control)));
        let mut read = IngestorLoopRead::none_underway(Arc::clone(&control));
        assert!(read.begin(), "an ingestor that nothing quiesces reads");
        control.engage(IngestorQuiesceCause::Shutdown);
        let counters = Arc::clone(&sources.counters);
        let taking_in = spawn(move || {
            let in_hand = NodeQuiesceWorkGuard::begin(counters);
            read.end();
            in_hand
        });
        let status = LocalDomainDrainStatus::observe(domain("default"), &*sources);
        let in_hand = taking_in
            .join()
            .assured("the reading side only takes one row in and ends its read");
        assert!(
            status.holds_admitted_work(),
            "a drain observation reported no work while an ingestor took a row in from its read"
        );
        drop(in_hand);
    });
}

#[test]
fn loom_a_message_a_flush_resumed_is_seen_by_a_drain_that_sees_the_flush_complete() {
    explore(FLUSH_COMPLETION, || {
        let sources = Arc::new(OneRelayAndNode::new());
        sources.counters.begin_force_flush_obligation();
        let mut message = NodeQuiesceWorkGuard::begin(sources.counters.clone());
        message.park_for_required_materialized_state();
        let flushing_sources = Arc::clone(&sources);
        let flushing = spawn(move || {
            message.resume_from_required_materialized_state();
            flushing_sources.counters.complete_force_flush_obligation();
            message
        });
        let status = LocalDomainDrainStatus::observe(domain("default"), &*sources);
        let resumed = flushing
            .join()
            .assured("the flushing side only resumes one message and completes its flush");
        assert!(
            status.force_flush_obligations != 0 || status.holds_admitted_work(),
            "a drain observation saw the flush complete without the message the flush resumed"
        );
        drop(resumed);
    });
}

#[test]
fn loom_an_ownership_handoff_drain_sees_work_resumed_before_flush_completion() {
    explore(HANDOFF_FLUSH_COMPLETION, || {
        let sources = Arc::new(OneRelayAndNode::new());
        sources.counters.begin_force_flush_obligation();
        let mut message = NodeQuiesceWorkGuard::begin(sources.counters.clone());
        message.park_for_required_materialized_state();
        let flushing_sources = Arc::clone(&sources);
        let flushing = spawn(move || {
            message.resume_from_required_materialized_state();
            flushing_sources.counters.complete_force_flush_obligation();
            message
        });
        let work = sources
            .counters
            .outstanding_work_for(nervix_interconnect::EntityGatePurpose::OwnershipHandoff);
        let resumed = flushing
            .join()
            .assured("the flushing side only resumes one message and completes its flush");
        assert!(
            work != 0,
            "an ownership drain must see either the outstanding flush or the work it resumed"
        );
        drop(resumed);
    });
}

/// A row goes from its node's hands to a WASM guest, which can keep it where only the count of
/// unflushed guests shows it, and a flush brings what the guest makes of it into a route's buffer.
/// The branch publishes what it holds at each place before it lets go of the last one. The flush
/// itself counts as owed while it runs, which the model leaves out: the two counts have to show the
/// row without it.
#[test]
fn loom_an_ownership_handoff_drain_sees_a_row_on_its_way_through_a_guest() {
    explore(UNFLUSHED_INPUT, || {
        let sources = Arc::new(OneRelayAndNode::new());
        let in_hand = NodeQuiesceWorkGuard::begin(sources.counters.clone());
        let mut branch = BranchQuiesceGauges::new(sources.counters.clone());
        let passing = spawn(move || {
            branch.publish(BranchQuiesceDepths {
                unflushed_guest: true,
                ..BranchQuiesceDepths::default()
            });
            drop(in_hand);
            branch.publish(BranchQuiesceDepths {
                output_buffers: 1,
                ..BranchQuiesceDepths::default()
            });
            branch
        });
        let work = sources
            .counters
            .outstanding_work_for(nervix_interconnect::EntityGatePurpose::OwnershipHandoff);
        let branch = passing
            .join()
            .assured("the branch only passes one row through its guest");
        assert!(
            work != 0,
            "an ownership drain missed a row on its way through a guest"
        );
        drop(branch);
    });
}

/// A batch a route takes into its flush buffer while a drain observes the node's admitted work,
/// after the drain's flush ran, and whose arrival ends before the drain arms its next wake: the
/// window between two of a drain's passes, in which no wake of it is armed, so the arrival's
/// announcement reaches nothing. The drain registers as the domain drain does, with the node's
/// admitted work and then the relay's transit, and synchronizes each count before it reads. Its
/// reading holds the batch, and when the arrival saw the registration, it reads the arrival's
/// count too: the arrival counts itself before it publishes the arrival with a second update of the
/// work-count word, which the drain's synchronization acquires. Notification is outside every Loom
/// model, so the model holds the arrival in that window rather than relying on its wake, and builds
/// the node's counts on a thread of their own, so the drain's thread first sees a count when it
/// reads it.
#[test]
fn loom_an_arrival_in_a_flushed_buffer_is_counted_by_a_drain_or_wakes_it() {
    explore(BUFFERED_ARRIVAL, || {
        let sources = spawn(|| Arc::new(OneRelayAndNode::new()))
            .join()
            .assured("building one relay and one node's counts only allocates them");
        let arrived = Arc::new(AtomicBool::new(false));
        let mut output = OutputBufferQuiesceGauge::new(sources.counters.clone());
        let arrival_ended = Arc::clone(&arrived);
        let arriving = spawn(move || {
            output.add_batch();
            // Orders nothing: it only lets the drain arm its next wake once the arrival ended.
            arrival_ended.store(true, Ordering::Relaxed);
            output
        });
        let admitted = sources.counters.admitted_count().observe();
        let transit = sources.fanout.transit().drain_count().observe();
        while !arrived.load(Ordering::Relaxed) {
            yield_now();
        }
        let woken = admitted.signal().notified();
        let mut woken = std::pin::pin!(woken);
        let transit_woken = transit.signal().notified();
        admitted.synchronize();
        transit.synchronize();
        let held = sources.counters.admitted_work() != 0;
        let counted = sources.counters.buffered_admissions() != 0;
        let mut output = arriving
            .join()
            .assured("the arriving side only takes one batch into its buffer");
        let waker = std::task::Waker::noop();
        let announced = woken
            .as_mut()
            .poll(&mut std::task::Context::from_waker(waker))
            .is_ready();
        let observed_arrival = sources.counters.buffered_admissions() != 0;
        assert!(
            held || announced,
            "a drain's reading held no arrival in a flushed buffer and the arrival woke no drain"
        );
        assert!(
            !held || !observed_arrival || counted || announced,
            "a drain read an arrival that saw it registered without its count, and was not woken"
        );
        drop(transit_woken);
        output.remove_batches(1);
    });
}

/// A batch a node took in from a relay leaves the node's hands while a drain observes the node's
/// admitted work, for a place whose content no count may show, and has left them before the drain
/// arms its next wake. The drain's synchronized reading then holds the batch no more, and when the
/// leaving saw the registration, it reads the arrival's count: the arrival counts itself before it
/// publishes itself with a second update of the work-count word, which the drain's synchronization
/// acquires. A batch that left before the drain registered is in place for the drain's first flush.
/// The model holds the leaving in the window between two passes for the reason the buffered arrival
/// above is held there.
#[test]
fn loom_a_batch_that_left_a_nodes_hands_is_counted_for_the_drain_that_reads_after_it() {
    explore(KEPT_ARRIVAL, || {
        let sources = spawn(|| Arc::new(OneRelayAndNode::new()))
            .join()
            .assured("building one relay and one node's counts only allocates them");
        let kept = Arc::new(AtomicBool::new(false));
        let in_hand = NodeQuiesceWorkGuard::begin(sources.counters.clone()).for_taken_in_batch();
        let leaving_ended = Arc::clone(&kept);
        let keeping = spawn(move || {
            drop(in_hand);
            // Orders nothing: it only lets the drain arm its next wake once the batch left.
            leaving_ended.store(true, Ordering::Relaxed);
        });
        let admitted = sources.counters.admitted_count().observe();
        while !kept.load(Ordering::Relaxed) {
            yield_now();
        }
        let woken = admitted.signal().notified();
        let mut woken = std::pin::pin!(woken);
        admitted.synchronize();
        let held = sources.counters.admitted_work() != 0;
        let counted = sources.counters.buffered_admissions() != 0;
        keeping
            .join()
            .assured("the keeping side only lets one batch go");
        let waker = std::task::Waker::noop();
        let announced = woken
            .as_mut()
            .poll(&mut std::task::Context::from_waker(waker))
            .is_ready();
        let observed_arrival = sources.counters.buffered_admissions() != 0;
        assert!(
            !observed_arrival || counted || held || announced,
            "a drain read past a batch that left its node's hands without its arrival"
        );
    });
}
