//! The sweep of forwarded record acknowledgements, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The single-resolution invariants the production registry of forwarded
//!   acknowledgements is held to while its sweep, which gives up the shares of receiver runs that
//!   membership ended, races reports and terminal outcomes, reporting to a newly admitted
//!   registrar before its live view catches up, and telling a delivery that its records returned.
//! - **Depends on.** The remote dispatch registry, acknowledgement roots, and the server Shuttle
//!   runner.
//! - **Must not know.** Relays, deliveries, the interconnect, or what the acknowledged records are.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{DataKind, Executor};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ClusterNodeName, RemoteAckTiming};
use nervix_primitives::{sync::Arc, thread, time::Instant};

use crate::{
    runtime::{
        remote_ack_owner::{RemoteDispatchRegistry, TestMembership},
        remote_dispatch::RelayAdmissionUpdate,
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
};

/// The process epoch of the receiver run that admits the checks' records.
const RECEIVER_RUN: u64 = 5;

const JOINED: &str =
    "a modeled thread's panic fails the Shuttle execution before its joiner resumes";

#[test]
fn shuttle_a_new_registrar_keeps_its_terminal_ack_while_its_live_view_publication_catches_up() {
    use nervix_models::{
        ClusterNodeIdentity, ClusterNodeIncarnation, RemoteAckOutcome, RemoteAckRegistration,
    };
    use nervix_primitives::{publication::ArcSwapOption, sync::StdArc};

    use super::{RemoteAckWatch, RemoteAckWatchReport};

    nervix_model_harness::shuttle::check_dfs(
        || {
            let prior = ClusterNodeIncarnation::new(6);
            let current = ClusterNodeIncarnation::new(7);
            let view = Arc::new(ArcSwapOption::from(Some(StdArc::new(prior))));
            let writing = view.clone();
            let publish = thread::spawn(move || writing.store(Some(StdArc::new(current))));
            let reading = view.clone();
            let report = thread::spawn(move || {
                let (acks, mut completion) = AckSet::root();
                acks.ack_success();
                let progress = completion
                    .wait_for_progress()
                    .now_or_never()
                    .assured("the actual root is complete");
                let registration = RemoteAckRegistration {
                    ack_id: 1,
                    registrar: ClusterNodeIdentity::new(receiver(), current),
                };
                let mut watch = RemoteAckWatch::new(
                    completion,
                    registration,
                    nervix_models::RemoteAckTiming::default(),
                );
                let live = reading.load().as_deref().copied();
                assert!(
                    matches!(
                        watch.next_report(Some(progress), live, true, false, Instant::now()),
                        RemoteAckWatchReport::Send(RemoteAckOutcome::Ack)
                    ),
                    "a delayed preceding incarnation never retires the admitted registrar's \
                     terminal ACK"
                );
            });
            publish.join().assured(JOINED);
            report.join().assured(JOINED);
        },
        Some(1000),
    );
}

/// Installing `DomainStatus::Stopped` before tearing down a held `AckSet` happens-before the
/// remote acknowledgement watcher receives that teardown outcome, so every interleaving sees
/// `generation_stopped()` and emits `RemoteAckOutcome::Stopped` rather than a spurious `NoAck`.
#[test]
fn shuttle_a_stopped_domain_teardown_reports_stopped_never_no_ack() {
    use nervix_models::{
        ClusterNodeIdentity, ClusterNodeIncarnation, DomainClockAuthority, DomainName,
        DomainStatus, RemoteAckOutcome, RemoteAckRegistration,
    };

    use super::{RemoteAckWatch, RemoteAckWatchReport};
    use crate::runtime::{
        DomainClockLifecycle,
        test_fixtures::{named, unpaced_domain_state},
    };

    for drop_share in [false, true] {
        nervix_model_harness::shuttle::check_dfs(
            move || {
                let domain = named::<DomainName>("default");
                let authority = DomainClockAuthority::initial();
                let lifecycle = DomainClockLifecycle::new(domain.clone());
                let mut state = unpaced_domain_state(domain.as_str());
                state.status = DomainStatus::Running;
                lifecycle.synchronize(&state, &authority);
                let clock = lifecycle.bind().assured("running domain binds its clock");

                let (acks, completion) = AckSet::root();
                let registration = RemoteAckRegistration {
                    ack_id: 1,
                    registrar: ClusterNodeIdentity::new(receiver(), ClusterNodeIncarnation::new(1)),
                };

                let teardown = thread::spawn(move || {
                    state.status = DomainStatus::Stopped;
                    lifecycle.synchronize(&state, &authority);
                    if drop_share {
                        drop(acks);
                    } else {
                        acks.no_ack("emitter dropped buffered batch");
                    }
                });

                let watcher = thread::spawn(move || {
                    let mut watch = RemoteAckWatch::new(
                        completion,
                        registration,
                        nervix_models::RemoteAckTiming::default(),
                    );
                    let progress = shuttle::future::block_on(watch.completion.wait_for_progress());
                    let domain_stopped = clock.generation_stopped();
                    let report = watch.next_report(
                        Some(progress),
                        Some(ClusterNodeIncarnation::new(1)),
                        true,
                        domain_stopped,
                        Instant::now(),
                    );
                    assert!(
                        matches!(
                            report,
                            RemoteAckWatchReport::Send(RemoteAckOutcome::Stopped)
                        ),
                        "teardown after installing DomainStatus::Stopped must report Stopped"
                    );
                });

                teardown.join().assured(JOINED);
                watcher.join().assured(JOINED);
            },
            Some(1000),
        );
    }
}

fn receiver() -> ClusterNodeName {
    ClusterNodeName::parse("node-3").assured("the fixture node name is valid")
}

/// A registry holding one forwarded acknowledgement of an admitted delivery whose receiver run a
/// newer run replaced, so the next sweep gives it up, with the number it is registered under, the
/// membership that ended the run and the completion of the root it stands for.
struct OneSweepFromFailing {
    registry: Arc<RemoteDispatchRegistry>,
    membership: Arc<TestMembership>,
    ack_id: u64,
    completion: AckCompletion,
}

impl OneSweepFromFailing {
    fn new() -> Self {
        let registry = Arc::new(RemoteDispatchRegistry::new(2));
        let executor = Executor::default();
        let membership = Arc::new(TestMembership::default());
        let (acks, completion) = AckSet::root();
        let ack_id = registry
            .register_ack(&executor, receiver(), acks)
            .assured("the fixture has free correlation capacity");
        registry.admit_ack(ack_id, RECEIVER_RUN);
        assert!(
            registry.sweep_pending_acks_once(&*membership).is_empty(),
            "a share whose receiver run lives is never given up"
        );
        membership.replace_run(&receiver(), RECEIVER_RUN);
        Self {
            registry,
            membership,
            ack_id,
            completion,
        }
    }

    /// The outcome the root delivered, or `None` while it is unresolved.
    fn outcome(self) -> Option<AckOutcome> {
        self.completion.wait().now_or_never()
    }
}

/// The receiver's terminal outcome arrives while the sweep that would fail the share runs. Exactly
/// one of them takes the share out of the registry, and the root delivers the winner's outcome.
#[test]
fn shuttle_a_terminal_outcome_racing_the_final_sweep_resolves_the_share_once() {
    check_interleavings(|| {
        let model = OneSweepFromFailing::new();
        let sweeping = model.registry.clone();
        let membership = model.membership.clone();
        let sweep = thread::spawn(move || sweeping.sweep_pending_acks_once(&*membership));
        let resolving = model.registry.clone();
        let ack_id = model.ack_id;
        let resolve = thread::spawn(move || resolving.resolve_ack(ack_id, AckOutcome::Ack));

        let failed = sweep.join().assured(JOINED);
        let resolved = resolve.join().assured(JOINED);

        let failed_by_sweep = failed.get(&receiver()) == Some(&1);
        assert_ne!(
            failed_by_sweep, resolved,
            "exactly one of the sweep and the terminal outcome must take the share"
        );
        assert!(
            !model.registry.holds_ack(ack_id),
            "whichever resolved the share must have removed it"
        );
        match model.outcome() {
            Some(AckOutcome::Ack) => assert!(
                resolved,
                "the root may succeed only through the terminal outcome"
            ),
            Some(AckOutcome::NoAck(_)) => {
                assert!(failed_by_sweep, "the root may fail only through the sweep")
            }
            Some(AckOutcome::Stopped) => {
                panic!("neither the sweep nor an Ack resolution produces Stopped")
            }
            None => panic!("a share taken out of the registry must resolve its root"),
        }
    });
}

/// A report sent before its receiver run ended arrives while the sweep that gives the share up runs.
/// A report never keeps the share of a run membership ended: the sweep fails the share once,
/// whether the report reached it first or found it already removed.
#[test]
fn shuttle_a_report_racing_the_sweep_of_an_ended_run_never_keeps_its_share() {
    check_interleavings(|| {
        let model = OneSweepFromFailing::new();
        let sweeping = model.registry.clone();
        let membership = model.membership.clone();
        let sweep = thread::spawn(move || sweeping.sweep_pending_acks_once(&*membership));
        let reporting = model.registry.clone();
        let ack_id = model.ack_id;
        let report = thread::spawn(move || reporting.report_ack(ack_id));

        let failed = sweep.join().assured(JOINED);
        report.join().assured(JOINED);

        assert_eq!(
            failed.get(&receiver()),
            Some(&1),
            "the sweep gives up the share of an ended run once"
        );
        assert!(!model.registry.holds_ack(ack_id));
        assert!(
            matches!(model.outcome(), Some(AckOutcome::NoAck(_))),
            "the sweep must fail the root of the share it removed"
        );
    });
}

/// A delivery claims its position for the first time while a sweep runs, for a receiver run that
/// membership already ended. The sweep bounds its scan by the positions claimed so far, so it
/// gives the new share up or leaves it to the next sweep, and no later sweep skips it.
#[test]
fn shuttle_a_first_claim_racing_a_sweep_is_counted_by_that_sweep_or_the_next() {
    check_interleavings(|| {
        let registry = Arc::new(RemoteDispatchRegistry::new(1));
        let executor = Executor::default();
        let membership = Arc::new(TestMembership::default());
        membership.replace_run(&receiver(), RECEIVER_RUN);
        let (acks, completion) = AckSet::root();
        let registering = registry.clone();
        let registering_executor = executor.clone();
        let registration = thread::spawn(move || {
            let ack_id = registering
                .register_ack(&registering_executor, receiver(), acks)
                .assured("the fixture has free correlation capacity");
            registering.admit_ack(ack_id, RECEIVER_RUN);
            ack_id
        });
        let sweeping = registry.clone();
        let sweeping_membership = membership.clone();
        let sweep = thread::spawn(move || sweeping.sweep_pending_acks_once(&*sweeping_membership));

        let ack_id = registration.join().assured(JOINED);
        let racing = sweep.join().assured(JOINED);
        if racing.is_empty() {
            assert_eq!(
                registry
                    .sweep_pending_acks_once(&*membership)
                    .get(&receiver()),
                Some(&1),
                "the sweep after the racing one gives the share up"
            );
        } else {
            assert_eq!(racing.get(&receiver()), Some(&1));
        }
        assert!(!registry.holds_ack(ack_id));
        assert!(matches!(
            completion.wait().now_or_never(),
            Some(AckOutcome::NoAck(_))
        ));
    });
}

/// A sweep takes guards only for positions a side has claimed. A position no registrar has claimed
/// never held a correlation, so while that position's guard is held elsewhere a sweep and the
/// report it races both complete, and the reported share stays pending.
#[test]
fn shuttle_a_sweep_waits_for_no_position_a_side_has_not_claimed() {
    check_interleavings(|| {
        let registry = Arc::new(RemoteDispatchRegistry::new(2));
        let executor = Executor::default();
        let (acks, completion) = AckSet::root();
        let ack_id = registry
            .register_ack(&executor, receiver(), acks)
            .assured("the fixture has free correlation capacity");
        registry.admit_ack(ack_id, RECEIVER_RUN);
        // The registration claimed the first delivery position. The second delivery position is
        // unclaimed, and so are both admission positions after it.
        let unclaimed_delivery = 1;
        let sweeping = registry.clone();
        let reporting = registry.clone();
        // A sweep that waited for the held position would never return, which the scheduler
        // reports as a deadlock of this execution.
        let (failed, reached) = registry.while_position_is_held(unclaimed_delivery, || {
            let sweep =
                thread::spawn(move || sweeping.sweep_pending_acks_once(&TestMembership::default()));
            let report = thread::spawn(move || reporting.report_ack(ack_id));
            (sweep.join().assured(JOINED), report.join().assured(JOINED))
        });
        assert!(
            failed.is_empty(),
            "a sweep never gives up the share of a live receiver run"
        );
        assert!(reached, "a report must reach the share that is pending");
        assert!(registry.holds_ack(ack_id));
        assert!(
            completion.wait().now_or_never().is_none(),
            "a pending share must leave its root unresolved"
        );
    });
}

#[test]
fn shuttle_delayed_events_cannot_resolve_a_reused_delivery_position() {
    check_interleavings(|| {
        let registry = Arc::new(RemoteDispatchRegistry::new(1));
        let executor = Executor::default();
        let (first, first_completion) = AckSet::root();
        let first = registry
            .register_ack(&executor, receiver(), first)
            .assured("the first delivery fits");
        assert!(registry.resolve_ack(first, AckOutcome::Ack));
        let (current, current_completion) = AckSet::root();
        let current = registry
            .register_ack(&executor, receiver(), current)
            .assured("the completed delivery returned its position");
        assert_ne!(first, current);
        let delayed = registry.clone();
        let stale = thread::spawn(move || {
            assert!(!delayed.progress_ack(first, 1, true));
            assert!(!delayed.resolve_ack(
                first,
                AckOutcome::NoAck("delayed terminal reply".to_string())
            ));
        });
        let resolving = registry.clone();
        let resolve =
            thread::spawn(move || assert!(resolving.resolve_ack(current, AckOutcome::Ack)));
        stale.join().assured(JOINED);
        resolve.join().assured(JOINED);
        assert_eq!(
            first_completion.wait().now_or_never(),
            Some(AckOutcome::Ack)
        );
        assert_eq!(
            current_completion.wait().now_or_never(),
            Some(AckOutcome::Ack)
        );
        assert!(!registry.holds_ack(current));
    });
}

#[test]
fn shuttle_registration_racing_shutdown_leaves_no_unresolved_accepted_share() {
    check_interleavings(|| {
        let registry = Arc::new(RemoteDispatchRegistry::new(1));
        let executor = Executor::default();
        let (acks, completion) = AckSet::root();
        let registering = registry.clone();
        let registering_executor = executor.clone();
        let registration = thread::spawn(move || {
            if registering
                .register_ack(&registering_executor, receiver(), acks.clone())
                .is_err()
            {
                acks.no_ack("registration was refused");
            }
        });
        let ending = registry.clone();
        let shutdown = thread::spawn(move || ending.shutdown());
        registration.join().assured(JOINED);
        shutdown.join().assured(JOINED);
        assert!(matches!(
            completion.wait().now_or_never(),
            Some(AckOutcome::NoAck(_))
        ));
        assert!(registry.register_admission().is_err());
    });
}

#[test]
fn shuttle_a_departed_admission_waiter_racing_its_reply_returns_one_position() {
    check_interleavings(|| {
        let registry = Arc::new(RemoteDispatchRegistry::new(1));
        let (id, updates) = registry
            .register_admission()
            .assured("the fixture has admission room");
        let dropping = registry.clone();
        let departure = thread::spawn(move || {
            drop(updates);
            dropping.sweep_pending_acks_once(&TestMembership::default());
        });
        let replying = registry.clone();
        let reply = thread::spawn(move || replying.resolve_ack(id, AckOutcome::Ack));
        departure.join().assured(JOINED);
        reply.join().assured(JOINED);
        let (current, updates) = registry
            .register_admission()
            .assured("the departed admission returned exactly one position");
        assert_ne!(id, current);
        assert!(!registry.resolve_ack(id, AckOutcome::NoAck("delayed reply".to_string())));
        assert!(registry.holds_ack(current));
        assert!(registry.resolve_ack(current, AckOutcome::Ack));
        assert!(matches!(*updates.borrow(), RelayAdmissionUpdate::Admitted));
    });
}

#[test]
fn shuttle_retained_deliveries_keep_their_policy_and_late_sweeps_skip_missed_ticks() {
    check_interleavings(|| {
        crate::runtime::remote_ack_owner::policy_tests::policy_epochs();
        let registry = Arc::new(RemoteDispatchRegistry::new(1));
        let executor = Executor::default();
        let short = nervix_models::RemoteAckTiming {
            remote_ack_alive_interval: std::time::Duration::from_millis(1),
            remote_ack_sweep_interval: std::time::Duration::from_millis(10),
            remote_relay_total_timeout: std::time::Duration::from_millis(50),
        };
        short.validate().assured("the short policy is coherent");
        registry.install_timing(short);
        let bound = short.admission_sweeps();
        // The delivery never reports its admission, so it is given up at its captured bound.
        let (acks, completion) = AckSet::root();
        let id = registry
            .register_ack(&executor, receiver(), acks)
            .assured("the position is free");
        let changing = registry.clone();
        let update = thread::spawn(move || {
            let mut later = short;
            later.remote_relay_total_timeout *= 2;
            later.validate().assured("the later revision is coherent");
            changing.install_timing(later);
        });
        let sweeping = registry.clone();
        let sweep = thread::spawn(move || {
            for _ in 0..=bound {
                sweeping.sweep_pending_acks_once(&TestMembership::default());
            }
        });
        update.join().assured(JOINED);
        sweep.join().assured(JOINED);
        assert!(
            matches!(completion.wait().now_or_never(), Some(AckOutcome::NoAck(_))),
            "a racing longer policy cannot extend the retained cohort's admission bound"
        );
        assert!(!registry.holds_ack(id));
        registry.shutdown();
    });
}

#[test]
fn shuttle_registration_deadlines_survive_a_racing_sweep() {
    check_interleavings(|| {
        let registry = Arc::new(RemoteDispatchRegistry::new(2));
        let executor = Executor::default();
        let start = Instant::now();
        let (prior, _prior_completion) = AckSet::root();
        let prior = registry
            .register_ack_with_clock(&executor, receiver(), prior, || start)
            .assured("first free position");
        let mut faster = registry.timing();
        faster.remote_ack_sweep_interval = std::time::Duration::from_millis(1);
        faster.validate().assured("coherent shorter sweep");
        registry.install_timing(faster);
        let (arriving, _arriving_completion) = AckSet::root();
        let registering = registry.clone();
        let registering_executor = executor.clone();
        let registration = thread::spawn(move || {
            registering
                .register_ack_with_clock(&registering_executor, receiver(), arriving, move || start)
                .assured("second free position")
        });
        let sweeping = registry.clone();
        let sweep = thread::spawn(move || {
            sweeping.sweep_pending_acks_once(&TestMembership::default());
        });
        let arriving = registration.join().assured(JOINED);
        sweep.join().assured(JOINED);
        assert!(registry.holds_ack(prior));
        assert!(registry.holds_ack(arriving));
        crate::runtime::remote_ack_owner::policy_tests::assert_announced_deadline_covers_retained_records(&registry);
        registry.shutdown();
    });
}

/// A registry holding one delivery of two admitted records, and what may end them.
struct TwoRecords {
    registry: Arc<RemoteDispatchRegistry>,
    executor: Executor,
    membership: Arc<TestMembership>,
    ids: [u64; 2],
}

impl TwoRecords {
    fn new() -> Self {
        let registry = Arc::new(RemoteDispatchRegistry::new(1));
        let executor = Executor::default();
        let acks: Vec<_> = (0..2).map(|_| AckSet::root().0).collect();
        let bytes = RemoteDispatchRegistry::record_storage_bytes(&receiver(), &acks)
            .assured("one delivery numbers two rows")
            .assured("both rows wait for their acknowledgement");
        let memory = executor
            .try_reserve(DataKind::Transfer, bytes)
            .assured("an idle transfer budget holds two records");
        let ids: Vec<_> = registry
            .store_charged_acks(receiver(), acks, memory, None, RemoteAckTiming::default())
            .assured("the fixture has a free delivery position")
            .into_iter()
            .flatten()
            .collect();
        for id in &ids {
            registry.admit_ack(*id, RECEIVER_RUN);
        }
        Self {
            registry,
            executor,
            membership: Arc::new(TestMembership::default()),
            ids: ids.try_into().assured("both rows have a record"),
        }
    }
}

/// How the last of a delivery's records ends.
#[derive(Clone, Copy)]
enum LastRecordEnd {
    /// The receiver answers its row.
    Answer,
    /// The sweep gives it up, because the receiver's run ended.
    Sweep,
    /// The registry shuts down.
    Shutdown,
}

/// A delivery asks for the return of its records while the last two of them end, one by its
/// receiver's answer and the other in every way a record can. The delivery always learns that they
/// returned, and never before both have ended. A wait nobody ends would leave its thread blocked,
/// which fails the exploration.
#[test]
fn shuttle_a_delivery_learns_that_its_records_returned_however_the_last_one_ends() {
    for last in [
        LastRecordEnd::Answer,
        LastRecordEnd::Sweep,
        LastRecordEnd::Shutdown,
    ] {
        check_interleavings(move || {
            let records = TwoRecords::new();
            let [first, second] = records.ids;
            let answering = records.registry.clone();
            let answer = thread::spawn(move || answering.resolve_ack(first, AckOutcome::Ack));
            let ending = records.registry.clone();
            let membership = records.membership.clone();
            let end = thread::spawn(move || match last {
                LastRecordEnd::Answer => {
                    assert!(ending.resolve_ack(second, AckOutcome::Ack));
                }
                LastRecordEnd::Sweep => {
                    membership.replace_run(&receiver(), RECEIVER_RUN);
                    ending.sweep_pending_acks_once(&*membership);
                }
                LastRecordEnd::Shutdown => ending.shutdown(),
            });
            let asking = records.registry.clone();
            let delivery = thread::spawn(move || {
                if let Some(mut returning) = asking.records_return(first) {
                    shuttle::future::block_on(returning.returned());
                }
                assert!(!asking.holds_ack(first), "the first record has ended");
                assert!(!asking.holds_ack(second), "the second record has ended");
            });
            answer.join().assured(JOINED);
            end.join().assured(JOINED);
            delivery.join().assured(JOINED);
            let memory = records.executor.data_memory();
            assert_eq!(memory.total_bytes, 0, "the records gave back their room");
        });
    }
}
