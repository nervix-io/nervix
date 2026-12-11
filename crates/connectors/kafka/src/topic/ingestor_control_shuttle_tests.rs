//! Cancellation of a read while its Kafka group assignment is being applied.
//!
//! Layer: test harness.
//! - **Owns.** Proof that a later read waits for a native mutation started by a cancelled read.
//! - **Depends on.** KafkaControl and the modeled executor and synchronization primitives.
//! - **Must not know.** Kafka wire messages, actual broker behavior or domain scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models one Kafka consumer control job")
)]

use std::{
    future::{Future as _, poll_fn},
    task::Poll,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{Arc, blocking::Mutex, oneshot};
use rdkafka::config::ClientConfig;

use super::KafkaControl;

struct NativeAssignment {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    applied: oneshot::Sender<()>,
}

#[test]
fn shuttle_a_cancelled_read_leaves_its_rebalance_ordered_before_the_next_read() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let mut control = KafkaControl::new(&ClientConfig::new(), Executor::default())
                .assured("the driver has a valid default control timeout");
            let (entered, running) = oneshot::channel();
            let (release, released) = oneshot::channel();
            let (applied, mut completed) = oneshot::channel();
            let driver = Arc::new(Mutex::new(Some(NativeAssignment {
                entered,
                release: released,
                applied,
            })));
            control.rebalance_pending = true;

            let mut apply = Box::pin(control.finish_rebalance_with(&driver, queued, execute));
            nervix_primitives::select! {
                biased;
                _ = &mut apply => panic!("the native assignment is held"),
                started = running => started.assured("the worker took the assignment"),
            }
            drop(apply);

            let mut next = Box::pin(control.finish_rebalance_with(&driver, queued, execute));
            let waiting = poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await;
            release
                .send(())
                .assured("the worker still holds the native mutation");
            assert!(
                waiting,
                "the next read cannot pass an unfinished native assignment"
            );
            next.await
                .assured("the next read may proceed after the native reply");
            completed
                .try_recv()
                .assured("the native assignment ended before the read");
            assert_eq!(control.executor.connector_blocking().submitted, 1);
        })
    });
}

fn queued(driver: &Arc<Mutex<Option<NativeAssignment>>>) -> bool {
    driver.lock().is_some()
}

fn execute(driver: &Arc<Mutex<Option<NativeAssignment>>>) {
    let work = driver.lock().take().assured("a native mutation runs once");
    work.entered
        .send(())
        .assured("the reader observes native admission");
    work.release
        .blocking_recv()
        .assured("the native answer arrives");
    work.applied
        .send(())
        .assured("the reader observes the native answer");
}
