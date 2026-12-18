//! A node file reload's request handling, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** That requests made while an attempt runs cost exactly one more attempt however they
//!   interleave with it, and that a stop racing requests and an attempt ends the owner and never
//!   leaves an apply half done.
//! - **Depends on.** The production reload owner, a scripted attempt, and Shuttle's scheduler.
//! - **Must not know.** What a real attempt reads or applies.
//!
//! The attempt stands in for the five participants: its check and its apply each wait at a gate the
//! check releases, and its apply records two halves so a check sees whether one was left half done.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::ClusterNodeName;
use nervix_primitives::{sync::watch, task};
use shuttle::future::block_on;

use super::{FileReloadPass, FileReloadRequests, NodeFileReload, ReloadOutcome};
use crate::application::shutdown::ShutdownCoordinator;

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

/// Explores `invariant` under random and PCT schedules. The owner selects among its inputs, which
/// takes random data from the scheduler, and a depth-first search refuses to supply any.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

/// What the scripted attempts did: how many checks began, and how many applies began and finished.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Record {
    checks: u64,
    applies_begun: u64,
    applies_finished: u64,
}

/// An attempt whose check waits until the test releases it, and whose apply takes two steps.
struct ScriptedPass {
    record: watch::Sender<Record>,
    released: watch::Receiver<bool>,
}

impl FileReloadPass for ScriptedPass {
    type Checked = ();

    async fn check(&self) {
        self.record
            .send_modify(|record| record.checks = record.checks.saturating_add(1));
        self.released
            .clone()
            .wait_for(|released| *released)
            .await
            .assured("the check keeps the release sender");
    }

    async fn apply(&mut self, (): ()) -> ReloadOutcome {
        self.record
            .send_modify(|record| record.applies_begun = record.applies_begun.saturating_add(1));
        task::yield_now().await;
        self.record.send_modify(|record| {
            record.applies_finished = record.applies_finished.saturating_add(1);
        });
        ReloadOutcome::Applied {
            changed: Vec::new(),
        }
    }
}

struct Model {
    requests: FileReloadRequests,
    shutdown: ShutdownCoordinator,
    record: watch::Sender<Record>,
    release: watch::Sender<bool>,
    serving: task::JoinHandle<()>,
}

impl Model {
    fn start() -> Self {
        let requests = FileReloadRequests::default();
        let shutdown = ShutdownCoordinator::default();
        let record = watch::Sender::new(Record::default());
        let (release, released) = watch::channel(false);
        let pass = ScriptedPass {
            record: record.clone(),
            released,
        };
        let node_id = ClusterNodeName::parse("node-1").assured("the model node name is valid");
        let owner = NodeFileReload::new(node_id, pass, &requests, shutdown.clone());
        let serving = task::spawn(owner.serve());
        Self {
            requests,
            shutdown,
            record,
            release,
            serving,
        }
    }
}

#[test]
fn shuttle_requests_made_while_an_attempt_runs_cost_exactly_one_more_attempt() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            model.requests.request();
            model
                .record
                .subscribe()
                .wait_for(|record| record.checks == 1)
                .await
                .assured("the model keeps its record");
            let requester = model.requests.clone();
            let more = task::spawn(async move {
                for _ in 0..3 {
                    requester.request();
                    task::yield_now().await;
                }
            });
            more.await.assured("the requester ends");
            model.release.send_replace(true);
            model
                .record
                .subscribe()
                .wait_for(|record| record.applies_finished == 2)
                .await
                .assured("the model keeps its record");
            model.shutdown.request_stop();
            let record = model.record.clone();
            model.serving.await.assured("the owner ends at the stop");
            let record = *record.borrow();
            assert_eq!(record.checks, 2, "{record:?}");
        });
    });
}

#[test]
fn shuttle_a_stop_racing_requests_and_an_attempt_ends_the_owner_with_no_apply_half_done() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            model.release.send_replace(true);
            let requester = model.requests.clone();
            let requesting = task::spawn(async move {
                for _ in 0..2 {
                    requester.request();
                    task::yield_now().await;
                }
            });
            let shutdown = model.shutdown.clone();
            let stopping = task::spawn(async move {
                task::yield_now().await;
                shutdown.request_stop();
            });
            requesting.await.assured("the requester ends");
            stopping.await.assured("the stop is requested");
            let record = model.record.clone();
            model.serving.await.assured("the owner ends at the stop");
            let record = *record.borrow();
            assert_eq!(
                record.applies_begun, record.applies_finished,
                "an apply was left half done: {record:?}"
            );
        });
    });
}
