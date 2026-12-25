//! Installations whose callers go away or whose node stops, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariant that an installation section that took the node's installation turn
//!   runs to its end whatever happens to the caller that began it, that sections run one at a
//!   time, that the runtime's stop follows the last of them, and that a stopping node's save lets
//!   them begin until the node rests, and none afterwards, so that it stops all they installed and
//!   no domain in which a record is still in motion.
//! - **Depends on.** The production runtime admission's installation turn, the node's save that
//!   ends it, and the model harness's Shuttle runner.
//! - **Must not know.** What a section installs, or which caller begins it.
//!
//! A caller that goes away is a select that another task's cancellation wins, which drops the
//! caller's future wherever it then waits, as the interconnect server drops a request handler whose
//! requester reset the stream. Terminal teardown is the task that ends drain support and then takes
//! the turn for good before it stops the runtime. A caller can check the shutdown just before drain
//! support ends and ask for the turn only after teardown took it, so the turn is never given back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName};
use nervix_primitives::{
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task,
};
use shuttle::future::block_on;

use super::{
    RuntimeAdmission,
    tests::{admitted_state, revision_its_models_name},
};
use crate::runtime::{
    DomainsElsewhere, RecordInMotion, Runtime, RuntimeStopStep, let_the_raced_work_go_on,
};

const MODEL_TASKS_JOIN: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
const MODEL_SECTIONS_END: &str = "the model's executor keeps every section's task until it ends";
const PCT_DEPTH: usize = 3;
const PCT_ITERATIONS: usize = 1_000;
const RANDOM_ITERATIONS: usize = 1_000;

/// What the sections and the runtime's stop did, as the model ran them.
#[derive(Default)]
struct Installations {
    /// A section is under way.
    running: AtomicBool,
    began: AtomicUsize,
    ended: AtomicUsize,
    /// Terminal teardown took the installation turn and stopped the runtime.
    runtime_stopped: AtomicBool,
}

/// One installation section: it starts, lets every other task run, and ends.
async fn section(installations: Arc<Installations>) {
    assert!(
        !installations.runtime_stopped.load(Ordering::SeqCst),
        "an installation began after the runtime stopped"
    );
    assert!(
        !installations.running.swap(true, Ordering::SeqCst),
        "two installations ran at once"
    );
    installations.began.fetch_add(1, Ordering::SeqCst);
    task::yield_now().await;
    installations.ended.fetch_add(1, Ordering::SeqCst);
    installations.running.store(false, Ordering::SeqCst);
}

/// Takes the installation turn unless drain support has ended, and runs one section under it.
/// Once `gives_up` is cancelled the caller goes away, wherever it then waits.
async fn caller(
    admission: Arc<RuntimeAdmission>,
    drain_support: CancellationToken,
    gives_up: CancellationToken,
    installations: Arc<Installations>,
) {
    let installing = async {
        let Some(turn) = admission.begin_installation(&drain_support).await else {
            return;
        };
        let outcome = turn.run(section(installations.clone())).await;
        assert!(
            outcome.is_some(),
            "the model's executor keeps every section's task until it ends"
        );
    };
    nervix_primitives::select! {
        () = gives_up.cancelled() => {}
        () = installing => {}
    }
}

/// Two callers, one of which goes away at any moment, race terminal teardown.
fn callers_that_go_away_racing_the_runtime_stop() {
    block_on(async {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").assured("the model node name is a valid literal"),
            ClusterNodeIncarnation::new(1),
        );
        let admission = Arc::new(RuntimeAdmission::new(
            identity,
            Duration::from_millis(500),
            Arc::new(crate::registry::Registry::new()),
            crate::ConfiguredFaultInjection::default(),
        ));
        let drain_support = CancellationToken::new();
        let installations = Arc::new(Installations::default());
        let gives_up = CancellationToken::new();

        let leaving = task::spawn(caller(
            admission.clone(),
            drain_support.clone(),
            gives_up.clone(),
            installations.clone(),
        ));
        let staying = task::spawn(caller(
            admission.clone(),
            drain_support.clone(),
            CancellationToken::new(),
            installations.clone(),
        ));
        let requester = task::spawn(async move { gives_up.cancel() });
        let teardown = task::spawn({
            let admission = admission.clone();
            let installations = installations.clone();
            async move {
                drain_support.cancel();
                admission.finish_installations().await;
                assert!(
                    !installations.running.load(Ordering::SeqCst),
                    "the runtime stopped while an installation was under way"
                );
                assert_eq!(
                    installations.began.load(Ordering::SeqCst),
                    installations.ended.load(Ordering::SeqCst),
                    "an installation that began did not end before the runtime stopped"
                );
                installations.runtime_stopped.store(true, Ordering::SeqCst);
            }
        });

        leaving.await.assured(MODEL_TASKS_JOIN);
        staying.await.assured(MODEL_TASKS_JOIN);
        requester.await.assured(MODEL_TASKS_JOIN);
        teardown.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(
            installations.began.load(Ordering::SeqCst),
            installations.ended.load(Ordering::SeqCst),
            "an installation whose caller went away was cut short"
        );
    });
}

#[test]
fn shuttle_an_installation_whose_caller_goes_away_ends_before_the_next_turn_and_the_runtime_stop() {
    check_random(
        callers_that_go_away_racing_the_runtime_stop,
        RANDOM_ITERATIONS,
    );
    check_pct(
        callers_that_go_away_racing_the_runtime_stop,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}

/// A stopping node's save races the installation of three revisions.
///
/// The record the node holds goes on only once the node installed the first one. The second brings a
/// domain with a record of its own, and its installation can still be under way when the save finds
/// the node at rest, so the save has to look again once it has the turn. It looks twice under the
/// turn, before and after it closes the sources, and either look finds that record here. The owner
/// tests of the save tell the two looks apart. The third revision comes once the save told every
/// domain to stop, so the node may not install it any more.
fn installations_racing_the_save_of_a_stopping_node() {
    block_on(async {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").assured("the model node name is a valid literal"),
            ClusterNodeIncarnation::new(1),
        );
        let admission = Arc::new(RuntimeAdmission::new(
            identity,
            Duration::from_millis(500),
            Arc::new(crate::registry::Registry::new()),
            crate::ConfiguredFaultInjection::default(),
        ));
        let runtime = Runtime::default();
        let drain_support = CancellationToken::new();
        let waiting = RecordInMotion::run(
            &runtime,
            &DomainName::parse("waiting").assured("the model domain name is a valid literal"),
        );
        let mut stopping = runtime.stop_steps();

        // The save is spawned first, so that it can take the turn before any installation does.
        let save = task::spawn({
            let admission = admission.clone();
            let runtime = runtime.clone();
            let drain_support = drain_support.clone();
            async move {
                let save = runtime.begin_local_save(DomainsElsewhere::Every);
                admission
                    .save_ending_installations(save, &drain_support)
                    .await;
                assert!(
                    runtime.installed_revision_digests().is_empty(),
                    "the save left a domain running that an installation brought"
                );
            }
        });
        let installing = task::spawn({
            let admission = admission.clone();
            let drain_support = drain_support.clone();
            async move {
                let turn = admission.begin_installation(&drain_support).await.assured(
                    "the save keeps the turn only once this record left, and drain support \
                     outlasts the save",
                );
                turn.run(async move { waiting.apply(1) })
                    .await
                    .assured(MODEL_SECTIONS_END);
                let Some(turn) = admission.begin_installation(&drain_support).await else {
                    return;
                };
                let brought = DomainName::parse("brought")
                    .assured("the model domain name is a valid literal");
                let record = turn
                    .run({
                        let runtime = runtime.clone();
                        let brought = brought.clone();
                        async move {
                            let_the_raced_work_go_on().await;
                            RecordInMotion::installed_by(&runtime, &brought, 2)
                        }
                    })
                    .await
                    .assured(MODEL_SECTIONS_END);
                let_the_raced_work_go_on().await;
                assert!(
                    runtime.installed_revision_digests().contains_key(&brought),
                    "the save stopped a domain while a record was in motion in it"
                );
                drop(record);
            }
        });
        let late = task::spawn({
            let admission = admission.clone();
            let drain_support = drain_support.clone();
            async move {
                stopping
                    .wait_for(|step| matches!(step, RuntimeStopStep::Execution { .. }))
                    .await
                    .assured("the save publishes this step before its runtime is dropped");
                assert!(
                    admission.begin_installation(&drain_support).await.is_none(),
                    "an installation began after the save told the domains to stop"
                );
            }
        });

        save.await.assured(MODEL_TASKS_JOIN);
        drain_support.cancel();
        admission.finish_installations().await;
        installing.await.assured(MODEL_TASKS_JOIN);
        late.await.assured(MODEL_TASKS_JOIN);
    });
}

#[test]
fn shuttle_a_save_lets_installations_begin_until_its_node_rests_and_none_afterwards() {
    check_random(
        installations_racing_the_save_of_a_stopping_node,
        RANDOM_ITERATIONS,
    );
    check_pct(
        installations_racing_the_save_of_a_stopping_node,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}

/// Two installers of different revisions race a reader that waits for the first view.
fn installers_of_two_revisions_racing_a_reader() {
    block_on(async {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").assured("the model node name is a valid literal"),
            ClusterNodeIncarnation::new(1),
        );
        let admission = Arc::new(RuntimeAdmission::new(
            identity,
            Duration::from_millis(500),
            Arc::new(crate::registry::Registry::new()),
            crate::ConfiguredFaultInjection::default(),
        ));
        let parameters = nervix_models::ClusterParameterRecord {
            revision: std::num::NonZeroU64::MIN,
            values: nervix_models::ClusterParameterValues::default(),
        };

        let reader = task::spawn({
            let admission = admission.clone();
            async move {
                let first = admission.admitted_registry_view().await;
                let mut seen = first.revision().runtime();
                assert_eq!(
                    revision_its_models_name(&first),
                    seen,
                    "a published view mixes the Models of two revisions"
                );
                for _ in 0..3 {
                    task::yield_now().await;
                    let view = admission
                        .registry_view()
                        .assured("a published view is never withdrawn");
                    let revision = view.revision().runtime();
                    assert!(
                        revision >= seen,
                        "the view of revision {revision} replaced the view of revision {seen}"
                    );
                    assert_eq!(
                        revision_its_models_name(&view),
                        revision,
                        "a published view mixes the Models of two revisions"
                    );
                    seen = revision;
                }
            }
        });
        let older = task::spawn({
            let admission = admission.clone();
            async move {
                admission
                    .install_registry_view(&admitted_state(2), &parameters)
                    .await
                    .assured("the model revision builds");
            }
        });
        let newer = task::spawn({
            let admission = admission.clone();
            async move {
                admission
                    .install_registry_view(&admitted_state(3), &parameters)
                    .await
                    .assured("the model revision builds");
            }
        });

        older.await.assured(MODEL_TASKS_JOIN);
        newer.await.assured(MODEL_TASKS_JOIN);
        reader.await.assured(MODEL_TASKS_JOIN);
        let published = admission
            .registry_view()
            .assured("both installers ran, so a view is published");
        assert_eq!(
            published.revision().runtime(),
            3,
            "the view of the older revision replaced the newer one"
        );
        assert_eq!(revision_its_models_name(&published), 3);
    });
}

#[test]
fn shuttle_registry_views_installed_concurrently_never_go_back_and_a_waiting_reader_sees_one() {
    check_random(
        installers_of_two_revisions_racing_a_reader,
        RANDOM_ITERATIONS,
    );
    check_pct(
        installers_of_two_revisions_racing_a_reader,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}
