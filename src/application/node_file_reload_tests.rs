//! The owner tests of a node file reload's request handling.
//!
//! Layer: test harness.
//! - **Owns.** That requests made during an attempt are served by one more attempt, that a request
//!   made before the node serves requests is held, that a stop abandons an attempt still reading,
//!   and that an attempt applying when a stop arrives finishes.
//! - **Depends on.** The production reload owner and a scripted attempt.
//! - **Must not know.** What a real attempt reads or applies.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::watch;

use super::{FileReloadPass, FileReloadRequests, NodeFileReload, ReloadOutcome};
use crate::application::shutdown::ShutdownCoordinator;

/// How far one step of the scripted attempts has gone, and how far the test lets it go.
#[derive(Clone)]
pub(super) struct Gate {
    /// How many attempts reached the step.
    reached: watch::Sender<u64>,
    /// How many attempts the test released through the step.
    released: watch::Sender<u64>,
}

impl Gate {
    pub(super) fn new() -> Self {
        Self {
            reached: watch::Sender::new(0),
            released: watch::Sender::new(0),
        }
    }

    /// Records that the next attempt reached the step and waits until the test released it.
    async fn pass(&self) -> u64 {
        let mut attempt = 0;
        self.reached.send_modify(|reached| {
            *reached = reached
                .checked_add(1)
                .assured("a test makes far fewer attempts than a u64 counts");
            attempt = *reached;
        });
        self.released
            .subscribe()
            .wait_for(|released| *released >= attempt)
            .await
            .assured("the gate keeps its release sender");
        attempt
    }

    /// Lets every attempt so far, and those up to `count`, through the step.
    pub(super) fn release(&self, count: u64) {
        self.released.send_replace(count);
    }

    /// Waits until `count` attempts reached the step.
    pub(super) async fn reached(&self, count: u64) {
        self.reached
            .subscribe()
            .wait_for(|reached| *reached >= count)
            .await
            .assured("the gate keeps its reach sender");
    }

    pub(super) fn reached_now(&self) -> u64 {
        *self.reached.borrow()
    }
}

/// An attempt whose check and apply each wait at a gate, and which records each apply's two halves
/// so a test can see whether one was left half done.
pub(super) struct ScriptedPass {
    pub(super) check: Gate,
    pub(super) apply: Gate,
    pub(super) applied_halves: watch::Sender<(u64, u64)>,
}

impl ScriptedPass {
    pub(super) fn new() -> Self {
        Self {
            check: Gate::new(),
            apply: Gate::new(),
            applied_halves: watch::Sender::new((0, 0)),
        }
    }

    /// A pass that shares this one's gates and records.
    pub(super) fn sharing(&self) -> Self {
        Self {
            check: self.check.clone(),
            apply: self.apply.clone(),
            applied_halves: self.applied_halves.clone(),
        }
    }
}

impl FileReloadPass for ScriptedPass {
    type Checked = u64;

    async fn check(&self) -> u64 {
        self.check.pass().await
    }

    async fn apply(&mut self, _attempt: u64) -> ReloadOutcome {
        self.applied_halves
            .send_modify(|(first, _)| *first = first.saturating_add(1));
        self.apply.pass().await;
        self.applied_halves
            .send_modify(|(_, second)| *second = second.saturating_add(1));
        ReloadOutcome::Applied {
            changed: Vec::new(),
        }
    }
}

pub(super) fn owner(
    pass: ScriptedPass,
    requests: &FileReloadRequests,
    shutdown: &ShutdownCoordinator,
) -> NodeFileReload<ScriptedPass> {
    let node_id = ClusterNodeName::parse("node-1").assured("a valid node name");
    NodeFileReload::new(node_id, pass, requests, shutdown.clone())
}

#[nervix_primitives::test]
async fn requests_made_during_an_attempt_are_served_by_one_more_attempt() {
    let requests = FileReloadRequests::default();
    let shutdown = ShutdownCoordinator::default();
    let pass = ScriptedPass::new();
    let script = pass.sharing();
    let serving = nervix_primitives::task::spawn(owner(pass, &requests, &shutdown).serve());

    requests.request();
    script.check.reached(1).await;
    for _ in 0..3 {
        requests.request();
    }
    script.apply.release(u64::MAX);
    script.check.release(2);
    script.check.reached(2).await;
    script.apply.reached(2).await;
    script
        .applied_halves
        .subscribe()
        .wait_for(|halves| halves.1 == 2)
        .await
        .assured("open");
    shutdown.request_stop();
    serving.await.assured("the owner ends at the stop");
    assert_eq!(
        script.check.reached_now(),
        2,
        "three requests during one attempt cost one more"
    );
}

#[nervix_primitives::test]
async fn a_request_made_before_the_node_serves_requests_is_held_until_it_does() {
    let requests = FileReloadRequests::default();
    requests.request();
    let shutdown = ShutdownCoordinator::default();
    let pass = ScriptedPass::new();
    let script = pass.sharing();
    script.check.release(u64::MAX);
    script.apply.release(u64::MAX);
    let serving = nervix_primitives::task::spawn(owner(pass, &requests, &shutdown).serve());

    script
        .applied_halves
        .subscribe()
        .wait_for(|halves| halves.1 == 1)
        .await
        .assured("open");
    shutdown.request_stop();
    serving.await.assured("the owner ends at the stop");
    assert_eq!(script.check.reached_now(), 1);
}

#[nervix_primitives::test]
async fn a_stop_abandons_an_attempt_still_reading_and_admits_no_more() {
    let requests = FileReloadRequests::default();
    let shutdown = ShutdownCoordinator::default();
    let pass = ScriptedPass::new();
    let script = pass.sharing();
    let serving = nervix_primitives::task::spawn(owner(pass, &requests, &shutdown).serve());

    requests.request();
    script.check.reached(1).await;
    shutdown.request_stop();
    serving
        .await
        .assured("the owner ends at the stop though its read never returned");
    requests.request();
    assert_eq!(
        *script.applied_halves.borrow(),
        (0, 0),
        "an abandoned attempt applies nothing"
    );
}

#[nervix_primitives::test]
async fn an_attempt_applying_when_the_stop_arrives_finishes_its_apply() {
    let requests = FileReloadRequests::default();
    let shutdown = ShutdownCoordinator::default();
    let pass = ScriptedPass::new();
    let script = pass.sharing();
    script.check.release(u64::MAX);
    let serving = nervix_primitives::task::spawn(owner(pass, &requests, &shutdown).serve());

    requests.request();
    script.apply.reached(1).await;
    shutdown.request_stop();
    script.apply.release(1);
    serving
        .await
        .assured("the owner ends once its apply finished");
    assert_eq!(
        *script.applied_halves.borrow(),
        (1, 1),
        "a started apply finishes whole"
    );
}
