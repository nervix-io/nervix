//! A record's handoff to its worker racing the worker's retirement, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that every record handed to a buffered worker a later revision retires
//!   is published exactly once and resolves its row as handled: by the worker, which drains what it
//!   took, or by the row that raised it, which gets back what the worker did not take.
//! - **Depends on.** The production worker, its handoff, the relay owner and the Shuttle runner.
//! - **Must not know.** Which arm sends a record, or how a revision chooses the workers it retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::{check_pct, check_random};

use super::{
    tests::{test_delivery, test_plan, test_task},
    *,
};

const JOIN: &str = "Shuttle fails the whole execution when a model task panics";

/// The schedules each scheduler explores. The domain clock the worker waits on selects among its
/// wakeups at random, which the depth-first scheduler cannot explore.
const ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

/// A Shuttle build completes every sleep at once, unless it is due in more than a year. A wait of
/// the model is either for an event of the model or for this, which never comes.
const NEVER: Duration = Duration::from_secs(2 * 366 * 86_400);

/// Two records are handed to a worker with room for one, while the next revision retires it.
fn every_record_is_published_once_and_its_row_is_handled() {
    shuttle::future::block_on(async {
        // Nothing flushes on this cadence, so only the retirement drains the worker.
        let cadence = RuntimeFlushPolicy::Each {
            interval: NEVER,
            max_batch_size: u64::MAX,
        };
        let (task, owner) = test_task(
            cadence,
            RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        );
        let runtime = task.runtime.clone();
        let plan = test_plan(task.route.clone(), task.target.clone(), cadence);
        for timing in [
            runtime.remote_ack_timing(),
            &plan.target.services.remote_ack_timing,
        ] {
            timing.install(nervix_models::RemoteAckTiming {
                remote_ack_alive_interval: NEVER,
                ..nervix_models::RemoteAckTiming::default()
            });
        }
        let mut published = plan.target.services.subscription_receiver();
        let worker = runtime.install_message_error_route(&plan);
        let (first, first_row) = test_delivery();
        let (second, second_row) = test_delivery();

        let sending = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            let plan = plan.clone();
            let worker = worker.clone();
            async move {
                for delivery in [first, second] {
                    runtime
                        .buffer_message_error_delivery(runtime.executor(), &plan, &worker, delivery)
                        .await
                        .assured("the relay accepts every record of the model");
                }
            }
        });
        let retiring = nervix_primitives::task::spawn(async move { worker.shutdown().await });
        sending.await.assured(JOIN);
        retiring.await.assured(JOIN);

        assert_eq!(first_row.wait().await, AckOutcome::Ack);
        assert_eq!(second_row.wait().await, AckOutcome::Ack);
        let mut records = 0;
        while records < 2 {
            nervix_primitives::task::consume_budget().await;
            let batch = published
                .recv()
                .await
                .assured("the relay keeps its subscriber until the model stops its owner");
            records += batch.batch.batch().num_rows();
        }
        assert_eq!(records, 2, "each record is published exactly once");
        owner
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .assured("the relay owner ends with the model");
        assert!(
            !matches!(published.try_recv(), RelayTryRecv::Batch(_)),
            "no record is published a second time"
        );
    });
}

#[test]
fn shuttle_a_record_racing_its_workers_retirement_is_published_once_and_handles_its_row() {
    check_random(
        every_record_is_published_once_and_its_row_is_handled,
        ITERATIONS,
    );
    check_pct(
        every_record_is_published_once_and_its_row_is_handled,
        ITERATIONS,
        PCT_DEPTH,
    );
}
