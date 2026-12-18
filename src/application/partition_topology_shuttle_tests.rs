//! The topology watcher supervisor's wait, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The checks that the supervisor's wait ends on a leadership change or a watcher's end
//!   that races its pass, and that a watcher's end and an election arriving together cost one pass.
//! - **Depends on.** The production supervisor wait, its watcher bookkeeping, watch channels and
//!   Shuttle.
//! - **Must not know.** How a watcher observes a broker or publishes a topology.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, future::Future};

use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{DomainName, IngestorName};
use nervix_primitives::{
    sync::{CancellationToken, watch},
    task,
};
use shuttle::future::block_on;

use super::{
    LeadershipChanges, ObservationSubject, Watcher, WatcherKey, WatcherSpec,
    wait_for_supervisor_inputs,
};
use crate::application::background_task::BackgroundTask;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// Leadership as a watch announces it, in place of Raft's.
struct Elections(watch::Receiver<u64>);

impl LeadershipChanges for Elections {
    fn changed(&mut self) -> impl Future<Output = bool> + Send + '_ {
        async move { self.0.changed().await.is_ok() }
    }
}

fn key() -> WatcherKey {
    WatcherKey {
        domain: DomainName::parse("payments").assured("the model domain name is valid"),
        subject: ObservationSubject::Readers(
            IngestorName::parse("orders").assured("the model ingestor name is valid"),
        ),
    }
}

/// A watcher whose task ends as soon as it runs.
fn ending_watcher() -> Watcher {
    Watcher {
        spec: WatcherSpec {
            key: key(),
            sources: Vec::new(),
        },
        task: BackgroundTask {
            cancel: CancellationToken::new(),
            handle: task::spawn(async {}),
        },
    }
}

/// Registers for the schedule and the elections, as a pass does before it reads them.
fn registered() -> (
    watch::Sender<u64>,
    watch::Receiver<u64>,
    watch::Sender<u64>,
    Elections,
) {
    let (schedule_publisher, mut schedule) = watch::channel(0);
    let (election_publisher, mut elections) = watch::channel(0);
    schedule.mark_unchanged();
    elections.mark_unchanged();
    (
        schedule_publisher,
        schedule,
        election_publisher,
        Elections(elections),
    )
}

#[test]
fn shuttle_an_election_racing_the_supervisor_pass_ends_its_wait() {
    check_random_and_pct(|| {
        block_on(async {
            let (_schedule_publisher, mut schedule, election_publisher, mut elections) =
                registered();
            let electing = task::spawn(async move {
                election_publisher.send_replace(1);
                election_publisher
            });
            let mut watchers = BTreeMap::new();
            let wake =
                wait_for_supervisor_inputs(&mut schedule, &mut elections, &mut watchers).await;
            assert!(!wake.closed, "the election closed the wait");
            assert!(wake.ended.is_empty(), "no watcher ran, yet one ended");
            let _publisher = electing.await.assured(MODEL_TASK_JOINS);
        });
    });
}

#[test]
fn shuttle_a_watcher_ending_during_the_supervisor_pass_ends_its_wait_and_leaves_the_map() {
    check_random_and_pct(|| {
        block_on(async {
            let (_schedule_publisher, mut schedule, _election_publisher, mut elections) =
                registered();
            let mut watchers = BTreeMap::from([(key(), ending_watcher())]);
            let wake =
                wait_for_supervisor_inputs(&mut schedule, &mut elections, &mut watchers).await;
            assert_eq!(
                wake.ended,
                vec![key()],
                "the watcher's end did not wake the wait"
            );
            assert!(watchers.is_empty(), "the ended watcher stayed in the map");
        });
    });
}

#[test]
fn shuttle_a_watchers_end_and_an_election_arriving_together_cost_one_supervisor_pass() {
    check_random_and_pct(|| {
        block_on(async {
            let (_schedule_publisher, mut schedule, election_publisher, mut elections) =
                registered();
            let watcher = ending_watcher();
            // Both arrive before the wait: the watcher's task ends and an election is announced.
            while !watcher.task.handle.is_finished() {
                task::yield_now().await;
            }
            election_publisher.send_replace(1);
            let mut watchers = BTreeMap::from([(key(), watcher)]);
            let wake =
                wait_for_supervisor_inputs(&mut schedule, &mut elections, &mut watchers).await;
            assert_eq!(wake.ended, vec![key()], "the watcher's end was not taken");
            assert!(!wake.closed, "the inputs closed the wait");
            // The pass both inputs woke reads them anew; no second pass follows.
            schedule.mark_unchanged();
            assert!(
                wait_for_supervisor_inputs(&mut schedule, &mut elections, &mut watchers)
                    .now_or_never()
                    .is_none(),
                "inputs that arrived together cost a second pass"
            );
        });
    });
}
