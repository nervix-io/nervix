//! The save of everything a stopping node holds.
//!
//! Layer: data plane.
//!
//! - **Owns.** A stopping node's save: closing its intake, marking every domain clock it holds as
//!   running on a saving node, draining each domain it runs until the domain's work in motion
//!   rests, the look that finds it still at rest once no installation can begin, the cut of the
//!   held work that has no saved form yet, and the final writes of stopping each domain's
//!   execution.
//! - **Depends on.** The stop's view and cut rules of a stopping domain, the local intake
//!   boundary, the domain force-flush coordinator, the count of ended applications of a revision,
//!   the acknowledgement roots its ingestors still confirm, and the teardown of a domain
//!   execution.
//! - **Must not know.** Consensus, ownership moves, what keeps installations from beginning, the
//!   shutdown timeout, or how the cut is presented.
//!
//! The save drains by the rule a domain stop drains by: it waits for work in motion and never for
//! held work, which only a timer or further input could move. Every domain clock reads as stopping
//! from the moment the save begins, so an emitter that cannot deliver a record hands it to its
//! retry schedule instead of retrying inline. A domain rests only once a generation requested with
//! no work in motion visible completes with none visible still, and with no admission or hand-on
//! counted since it was requested. The save puts no limit on that wait: work in motion ends on its
//! own, and a save that never ends is ended by the platform supervising the node.
//!
//! The save looks at its domains again only when an owner of their work announces that work left,
//! as a held domain question does, and never on a timer. While a domain holds work in motion it
//! releases it with a force-flush generation, and with another only once work moved since it
//! requested the previous one, so a publish on the wire costs the save one generation rather than
//! one for each look.
//!
//! The node goes on installing committed state while its save drains, because work in motion can
//! wait for an installation: a record whose partition moved asks the partition's next owner only
//! once this node runs that owner's service or follows it. An application that ends can replace
//! what a domain ran as it was confirmed, so every domain then drains again. Stopping an execution
//! while another installation replaces it would leave units running, so the save cuts and stops
//! only once its caller keeps installations from beginning. What moves again by then can wait for
//! an installation too, so under that hold the save never waits for work in motion: it looks once,
//! and gives the hold back when anything moved or was installed since the domains rested.
//!
//! Once every domain rests, the save lets every publish on the wire run to its outcome and every
//! ingestor finish confirming on its transport the positions its graph acknowledged. Held work
//! whose kind has no saved form yet is cut, as a completed stop's teardown cuts it, and reported.
//! Then every domain's execution stops: each emitter finishes what its client holds, and every
//! placement writes its final checkpoint, so what the node holds is on its storage once the save
//! ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a node's save drains, cuts and stops the executions it installed, once"
    )
)]

use std::collections::BTreeMap;

use nervix_interconnect::domain_stop::StopDrainStatus;
use nervix_models::StopCuts;

use super::{domain_drain::DrainRun, domain_stop::StopTeardown, *};

/// Whether this node still serves, or saves what it holds to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum NodeSave {
    Serving,
    /// The node saves what it holds to stop, and never serves again. Every domain reads as
    /// stopping on it.
    Saving,
}

/// What a node's save cut: for each domain, the held work whose kind has no saved form yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LocalSaveReport {
    pub(crate) cuts: BTreeMap<DomainName, StopCuts>,
}

/// What the save keeps between its passes over its domains: each domain's last logged view, and the
/// motion each domain's last releasing generation was requested at while the save stayed
/// registered with the owners of the domain's work.
#[derive(Debug, Default)]
struct SavePasses {
    last_views: BTreeMap<DomainName, StopDrainStatus>,
    last_flushes: BTreeMap<DomainName, super::domain_drain::DomainMotion>,
}

impl SavePasses {
    /// Forgets the flushes requested before the save registered. A pass its registration started
    /// compares no motion with them: work that entered a buffer while the save was not registered
    /// counted no arrival, so each domain flushes again while it holds work.
    fn registered(&mut self) {
        self.last_flushes.clear();
    }
}

/// Where the save of one domain stands between two views of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SaveDrain {
    /// Work in motion was visible at the last view, or the save has not confirmed the domain yet.
    Releasing,
    /// No work in motion was visible when the generation that confirms nothing still moves was
    /// requested, and the domain's motion stood at `motion` then.
    Confirming { motion: u64 },
    /// A confirming generation completed with no work in motion visible and nothing moved since
    /// it was requested.
    Rested,
}

/// What the save does next for one domain, after a view of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SaveDrainStep {
    /// Release the work in motion with a generation, unless one is already in flight.
    Release,
    /// Request the generation that confirms nothing still moves.
    Confirm,
    /// Wait for the confirming generation to complete.
    AwaitConfirmation,
    /// The domain's work in motion rests.
    Rested,
}

impl SaveDrain {
    /// The step `view` calls for. Work in motion always sends the domain back to releasing, even
    /// one that rested, so the save ends only on a pass in which every domain rests.
    fn step(self, view: &StopDrainStatus) -> SaveDrainStep {
        if view.moving() {
            return SaveDrainStep::Release;
        }
        match self {
            Self::Releasing => SaveDrainStep::Confirm,
            Self::Confirming { .. } if view.flush_obligations != 0 => {
                SaveDrainStep::AwaitConfirmation
            }
            Self::Confirming { motion } if view.motion == motion => SaveDrainStep::Rested,
            // Work moved while the confirming generation ran and is out of sight again, so the
            // generation proves nothing: the save confirms the domain once more.
            Self::Confirming { .. } => SaveDrainStep::Confirm,
            Self::Rested => SaveDrainStep::Rested,
        }
    }
}

/// One save of everything a stopping node holds, from its first drain until every domain's
/// execution stopped.
///
/// Its owner drains it with [`Self::rest_with_installations_held`] and then ends it with
/// [`Self::finish`], while it still keeps installations from beginning.
pub(crate) struct LocalSave {
    runtime: Runtime,
    started: Instant,
    /// Where each domain this node runs stands.
    drains: BTreeMap<DomainName, SaveDrain>,
    passes: SavePasses,
    /// How many applications of a revision had ended on this node when `drains` last began to
    /// drain; none before the save's first look.
    applications: Option<u64>,
}

impl LocalSave {
    /// Drains every domain this node runs until the work in motion of all of them rests, and
    /// returns what `hold_installations` gave, with everything still at rest under it.
    ///
    /// Installations go on until then. `hold_installations` waits for the one under way and keeps
    /// any other from beginning, or gives nothing once none can begin any more, which ends the
    /// drain as well.
    pub(crate) async fn rest_with_installations_held<Hold, Holding>(
        &mut self,
        mut hold_installations: impl FnMut() -> Holding,
    ) -> Option<Hold>
    where
        Holding: Future<Output = Option<Hold>>,
    {
        loop {
            nervix_primitives::task::consume_budget().await;
            self.rest().await;
            let hold = hold_installations().await?;
            if self.still_rests() {
                return Some(hold);
            }
            debug!("work moved or a revision was installed since the node rested; draining on");
        }
    }

    /// Drains every domain this node runs until the work in motion of all of them rests at once.
    async fn rest(&mut self) {
        let runtime = self.runtime.clone();
        runtime
            .read_domains_until(Runtime::saved_domains, |runtime, domains, run| {
                if let DrainRun::Registered { applications } = run {
                    self.registered(domains, applications);
                }
                let mut rested = true;
                for (domain, drain) in &mut self.drains {
                    if !runtime.advance_save_drain(domain, drain, &mut self.passes) {
                        rested = false;
                    }
                }
                rested.then_some(())
            })
            .await;
    }

    /// Takes note that the save registered with the owners of the work of `domains`, after
    /// `applications` applications of a revision had ended. An application that ended since the
    /// domains began to drain can have replaced what a confirmation was about, so every domain
    /// this node runs now begins again.
    fn registered(&mut self, domains: &[DomainName], applications: u64) {
        self.passes.registered();
        if self.applications == Some(applications) {
            return;
        }
        self.applications = Some(applications);
        self.drains.clear();
        for domain in domains {
            self.drains.insert(domain.clone(), SaveDrain::Releasing);
        }
    }

    /// Whether every domain still rests, by one look that waits for nothing: no application ended
    /// since the domains came to rest, and no work in motion shows.
    fn still_rests(&self) -> bool {
        let ended = self
            .runtime
            .inner
            .applied_runtime_revisions
            .borrow()
            .applications();
        if self.applications != Some(ended) {
            return false;
        }
        for (domain, drain) in &self.drains {
            let view = self.runtime.observe_stopping_domain(domain);
            if drain.step(&view) != SaveDrainStep::Rested {
                return false;
            }
        }
        true
    }

    /// Saves what the node holds now that it rests, stops every domain's execution, and returns
    /// what the save cut.
    ///
    /// It lets every publish on the wire run to its outcome, cuts the held work that has no saved
    /// form yet, and stops every domain's execution, which writes its final checkpoints.
    pub(crate) async fn finish(self) -> LocalSaveReport {
        let Self {
            runtime,
            started,
            drains,
            passes: _,
            applications: _,
        } = self;
        info!(
            elapsed = ?started.elapsed(),
            "the work in motion on this node rests"
        );
        let mut report = LocalSaveReport::default();
        for domain in drains.keys() {
            nervix_primitives::task::consume_budget().await;
            debug!(
                domain = %domain,
                "the save lets every publish of the domain on the wire run to its outcome"
            );
            Box::pin(runtime.finish_publishes_on_the_wire(domain)).await;
            debug!(
                domain = %domain,
                "the save lets the domain's ingestors confirm the positions its graph acknowledged"
            );
            Box::pin(runtime.finish_transport_confirmations(domain)).await;
            let Some(start_version) = runtime.domain_start_version(domain) else {
                continue;
            };
            let teardown = StopTeardown {
                start_version,
                enforced: false,
            };
            let cuts = runtime.teardown_cuts(domain, teardown);
            if !cuts.is_empty() {
                report.cuts.insert(domain.clone(), cuts);
            }
        }
        debug!("the save stops every domain execution, which writes its final checkpoints");
        Box::pin(runtime.stop_domain_executions(
            runtime.emitter_finish_deadline(),
            super::runtime_lifecycle::ExecutionsStop::Save,
        ))
        .await;
        info!(
            elapsed = ?started.elapsed(),
            "this node saved what it holds"
        );
        report
    }
}

impl Runtime {
    /// Begins the save of everything this node holds, so that it can stop: closes the node's
    /// intake, and marks every domain clock as running on a saving node.
    pub(crate) fn begin_local_save(&self) -> LocalSave {
        let started = Instant::now();
        self.close_local_intake();
        self.mark_node_saving();
        info!(
            domains = self.saved_domains().len(),
            "closed local intake; saving what this node holds"
        );
        LocalSave {
            runtime: self.clone(),
            started,
            drains: BTreeMap::new(),
            passes: SavePasses::default(),
            applications: None,
        }
    }

    /// The domains this node runs, whose work its save drains. A domain it only keeps passive
    /// state for holds no work.
    fn saved_domains(&self) -> Vec<DomainName> {
        let mut domains = Vec::with_capacity(self.inner.executions.len());
        for execution in self.inner.executions.iter() {
            if !execution.passive_only {
                domains.push(execution.key().clone());
            }
        }
        domains
    }

    /// Marks this node as saving what it holds, and every domain clock it holds with it. A clock
    /// created afterwards reads the node's mark as it is created.
    fn mark_node_saving(&self) {
        self.inner.node_save.send_replace(NodeSave::Saving);
        for domain in self.inner.domains.iter() {
            domain.clock.mark_node_saving();
        }
        // A client emitter's delivery owner reads its clock only when something wakes it, so each
        // looks again now, and returns what no consumer can take.
        for endpoint in self.inner.client_emitters.iter() {
            endpoint.observe_domain_lifecycle();
        }
    }

    /// Takes the step a view of `domain` calls for, and reports whether the domain rests. A view
    /// that differs from the last one `passes` holds for the domain is logged, so a save that does
    /// not end shows what it still waits for.
    fn advance_save_drain(
        &self,
        domain: &DomainName,
        drain: &mut SaveDrain,
        passes: &mut SavePasses,
    ) -> bool {
        let view = self.observe_stopping_domain(domain);
        if passes.last_views.get(domain) != Some(&view) {
            debug!(
                domain = %domain,
                drain = ?drain,
                entries = ?view.entries,
                flush_obligations = view.flush_obligations,
                motion = view.motion,
                "the save's view of a domain changed"
            );
            passes.last_views.insert(domain.clone(), view.clone());
        }
        match drain.step(&view) {
            SaveDrainStep::Release => {
                self.release_saved_work(domain, passes);
                *drain = SaveDrain::Releasing;
                false
            }
            SaveDrainStep::Confirm => {
                self.force_flush_domain(domain);
                let confirming = self.observe_stopping_domain(domain);
                if confirming.moving() {
                    *drain = SaveDrain::Releasing;
                    return false;
                }
                *drain = SaveDrain::Confirming {
                    motion: confirming.motion,
                };
                // A generation that no participant owes completes as it starts, and nothing
                // announces that, so the confirming view decides at once whether the domain rests.
                if drain.step(&confirming) == SaveDrainStep::Rested {
                    *drain = SaveDrain::Rested;
                    return true;
                }
                false
            }
            SaveDrainStep::AwaitConfirmation => false,
            SaveDrainStep::Rested => {
                *drain = SaveDrain::Rested;
                true
            }
        }
    }

    /// Releases the work in motion `domain` holds with a force-flush generation while it holds any
    /// a flush could move on, unless one is running, and with another only once work moved since
    /// the save requested the previous one: a flush that moved nothing is not repeated until
    /// something does.
    fn release_saved_work(&self, domain: &DomainName, passes: &mut SavePasses) {
        let motion = self.domain_motion(domain);
        let moved = passes
            .last_flushes
            .get(domain)
            .is_none_or(|before| motion.progressed_since(before));
        if motion.holds_work() && moved && self.request_drain_flush(domain) {
            passes.last_flushes.insert(domain.clone(), motion);
        }
    }

    /// Lets every ingestor of `domain` finish confirming on its transport the positions its graph
    /// acknowledged, such as a Kafka offset commit. The work in motion rested, so every
    /// acknowledgement that resolves has resolved, and each confirmation it started ends when its
    /// transport answers or the confirmation's own deadline passes, so the ingestor's stop that
    /// follows has nothing left to confirm. The wait registers with the tracker's count of
    /// confirmations before it reads it, so the last one ending between the read and the wait still
    /// ends the wait.
    async fn finish_transport_confirmations(&self, domain: &DomainName) {
        let tracker = match self.inner.in_flight_by_domain.get(domain) {
            Some(tracker) => tracker.value().clone(),
            None => return,
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let confirmations = tracker.confirming_count().observe();
            let ended = confirmations.signal().notified();
            confirmations.synchronize();
            if tracker.confirming() == 0 {
                return;
            }
            ended.await;
        }
    }

    /// The generation of `domain` this node installed, which its save tears down.
    fn domain_start_version(&self, domain: &DomainName) -> Option<u64> {
        let entry = self.inner.domains.get(domain)?;
        Some(entry.start_version)
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_interconnect::domain_stop::{StopWaitEntry, StopWaitKind};

    use super::*;

    fn view(kinds: &[StopWaitKind], flush_obligations: u64, motion: u64) -> StopDrainStatus {
        let mut entries = Vec::with_capacity(kinds.len());
        for kind in kinds {
            entries.push(StopWaitEntry {
                entity: None,
                kind: *kind,
                items: 1,
            });
        }
        StopDrainStatus {
            entries,
            flush_obligations,
            motion,
        }
    }

    #[test]
    fn a_domain_rests_only_after_a_confirming_generation_completes_with_nothing_moved() {
        let quiet = view(&[], 0, 7);
        assert_eq!(SaveDrain::Releasing.step(&quiet), SaveDrainStep::Confirm);

        let confirming = SaveDrain::Confirming { motion: 7 };
        assert_eq!(
            confirming.step(&view(&[], 1, 7)),
            SaveDrainStep::AwaitConfirmation
        );
        assert_eq!(confirming.step(&quiet), SaveDrainStep::Rested);
        assert_eq!(SaveDrain::Rested.step(&quiet), SaveDrainStep::Rested);
    }

    #[test]
    fn work_that_moved_out_of_sight_during_the_confirmation_is_confirmed_again() {
        let confirming = SaveDrain::Confirming { motion: 7 };

        // An upstream flush of the confirming generation published into a relay after the
        // downstream participant finished its share, and the batch moved on before this view.
        let moved = view(&[], 0, 9);

        assert_eq!(confirming.step(&moved), SaveDrainStep::Confirm);
    }

    #[test]
    fn work_in_motion_sends_even_a_rested_domain_back_to_releasing() {
        for drain in [
            SaveDrain::Releasing,
            SaveDrain::Confirming { motion: 7 },
            SaveDrain::Rested,
        ] {
            for kind in [
                StopWaitKind::AdmittingIngestor,
                StopWaitKind::ActiveGenerator,
                StopWaitKind::NodeWork,
                StopWaitKind::RelayBatches,
                StopWaitKind::AdmittingRelay,
                StopWaitKind::EmitterBuffer,
                StopWaitKind::PublishOnTheWire,
            ] {
                assert_eq!(
                    drain.step(&view(&[kind], 0, 7)),
                    SaveDrainStep::Release,
                    "{kind:?} is work in motion"
                );
            }
        }
    }

    #[test]
    fn held_work_never_holds_the_save_open() {
        let held = view(
            &[
                StopWaitKind::RequiredWait,
                StopWaitKind::EmitterRetry,
                StopWaitKind::RelayBatchesHeld,
                StopWaitKind::NodeWorkHeld,
                StopWaitKind::ProcessorHeld,
            ],
            0,
            7,
        );

        assert_eq!(SaveDrain::Releasing.step(&held), SaveDrainStep::Confirm);
        assert_eq!(
            SaveDrain::Confirming { motion: 7 }.step(&held),
            SaveDrainStep::Rested
        );
    }

    #[test]
    fn a_domain_without_a_flush_participant_rests_in_the_pass_that_confirms_it() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let mut drain = SaveDrain::Releasing;
        let mut passes = SavePasses::default();

        // The confirming generation has no participant to wait for, so it completes as it starts,
        // and nothing would announce that to a save waiting for its next look.
        assert!(
            runtime.advance_save_drain(&domain, &mut drain, &mut passes),
            "a domain with nothing in motion and no participant rests in the pass that confirms it"
        );
        assert_eq!(drain, SaveDrain::Rested);
    }

    #[nervix_primitives::test]
    async fn a_node_running_nothing_saves_at_once_with_its_intake_closed() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named::<IngestorName>("source");
        let control =
            test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Suspend);
        runtime.inner.ingestor_quiescence.insert(
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
                Unit::SINGLE,
            ),
            control.clone(),
        );

        let mut save = runtime.begin_local_save();
        let held = save
            .rest_with_installations_held(|| std::future::ready(Some("the turn")))
            .await;
        let report = save.finish().await;

        assert_eq!(held, Some("the turn"));
        assert_eq!(report, LocalSaveReport::default());
        assert!(runtime.local_intake_is_closed());
        assert_eq!(control.cause(), Some(IngestorQuiesceCause::Shutdown));
        assert_eq!(*runtime.inner.node_save.borrow(), NodeSave::Saving);
    }

    /// A save under way: its drain runs in a task of its own, and each time the drain asks to hold
    /// installations back it reports what `at_hold` gave.
    fn drain_reporting_holds<Reported>(
        runtime: &Runtime,
        mut at_hold: impl FnMut() -> Reported + Send + 'static,
    ) -> (
        JoinHandle<(LocalSave, Option<()>)>,
        mpsc::UnboundedReceiver<Reported>,
    )
    where
        Reported: Send + 'static,
    {
        let (holds, reported) = mpsc::unbounded_channel();
        let mut save = runtime.begin_local_save();
        let draining = nervix_primitives::task::spawn(async move {
            let held = save
                .rest_with_installations_held(|| {
                    holds
                        .send(at_hold())
                        .assured("the test keeps the receiver until the drain ended");
                    std::future::ready(Some(()))
                })
                .await;
            (save, held)
        });
        (draining, reported)
    }

    /// Lets every task run until each waits for something, on the paused clock.
    async fn settle() {
        nervix_primitives::time::sleep(Duration::from_secs(10)).await;
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_save_holds_no_installation_back_while_a_record_is_in_motion() {
        let runtime = Runtime::default();
        let record = RecordInMotion::run(&runtime, &domain("default"));
        let (draining, mut holds) = drain_reporting_holds(&runtime, || ());

        settle().await;
        assert!(
            holds.try_recv().is_err(),
            "the record waits for an installation, so none may be held back"
        );

        record.apply(1);
        let (save, held) = draining.await.assured("the drain does not panic");
        assert_eq!(held, Some(()));
        assert!(holds.try_recv().is_ok(), "the save rests with installations held");
        assert!(holds.try_recv().is_err(), "one look finds the node at rest");
        save.finish().await;
        assert!(runtime.inner.executions.is_empty());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn work_that_arrived_before_installations_were_held_back_drains_as_well() {
        let runtime = Runtime::default();
        let domain = domain("default");
        RecordInMotion::run(&runtime, &domain).apply(1);
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Junction, named::<ModelName>("route")),
        );
        // Another node delivers one batch after the domain came to rest here.
        let mut delivery = Some(counters);
        let (draining, mut holds) = drain_reporting_holds(&runtime, move || {
            let counters = delivery.take()?;
            Some(NodeQuiesceWorkGuard::begin(counters))
        });

        settle().await;
        let arrived = holds
            .try_recv()
            .assured("the domain rested, so the save asked to hold installations back");
        assert!(arrived.is_some(), "the batch arrived at the first look");
        assert!(
            !draining.is_finished(),
            "the save ended its drain with a batch in motion"
        );
        assert!(
            holds.try_recv().is_err(),
            "the batch can wait for an installation, so none may be held back"
        );

        drop(arrived);
        let (_save, held) = draining.await.assured("the drain does not panic");
        assert_eq!(held, Some(()));
        assert!(
            holds.try_recv().assured("the save looked once more").is_none(),
            "nothing arrived at the second look"
        );
    }

    /// How the application that installed a domain ended.
    #[derive(Debug, Clone, Copy)]
    enum ApplicationEnd {
        Applied,
        Failed,
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_domain_installed_before_installations_were_held_back_drains_as_well() {
        for ended in [ApplicationEnd::Applied, ApplicationEnd::Failed] {
            nervix_primitives::task::consume_budget().await;
            let runtime = Runtime::default();
            let installing = runtime.clone();
            let mut installations = Some(domain("installed"));
            let (draining, mut holds) = drain_reporting_holds(&runtime, move || {
                let installed = installations.take()?;
                let record = RecordInMotion::run(&installing, &installed);
                match ended {
                    ApplicationEnd::Applied => installing.record_applied_runtime_revision(1),
                    ApplicationEnd::Failed => installing.record_failed_runtime_application(),
                }
                Some(record)
            });

            settle().await;
            let record = holds
                .try_recv()
                .assured("a node that runs nothing rests at once")
                .assured("the first look comes after an application that installs a domain");
            assert!(
                !draining.is_finished(),
                "the save never drained a domain that an application ({ended:?}) installed"
            );

            record.apply(2);
            let (save, held) = draining.await.assured("the drain does not panic");
            assert_eq!(held, Some(()));
            save.finish().await;
            assert!(
                runtime.inner.executions.is_empty(),
                "the save stops every domain the node runs"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_drain_ends_at_rest_once_no_installation_can_begin_any_more() {
        let runtime = Runtime::default();
        let mut save = runtime.begin_local_save();

        let held = save
            .rest_with_installations_held(|| std::future::ready(None::<()>))
            .await;

        assert_eq!(held, None);
        assert_eq!(save.finish().await, LocalSaveReport::default());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_save_waits_for_an_ingestor_to_confirm_the_positions_its_graph_acknowledged() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let trackers = runtime.ingestor_ack_root_trackers(
            &domain,
            &named::<IngestorName>("source"),
            Unit::SINGLE,
        );
        let (root, completion) = trackers.confirmed_root();
        root.ack_success();

        let confirming = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            let domain = domain.clone();
            async move { runtime.finish_transport_confirmations(&domain).await }
        });
        nervix_primitives::time::sleep(Duration::from_secs(10)).await;
        assert!(
            !confirming.is_finished(),
            "a save must wait while an ingestor confirms positions on its transport"
        );

        drop(completion);
        confirming
            .await
            .expect("the wait for transport confirmations does not panic");
    }

    #[test]
    fn a_saving_node_makes_every_clock_it_holds_and_creates_read_as_stopping() {
        let runtime = Runtime::new();
        let held = domain("held");
        let mut state = crate::runtime::unpaced_domain_state(held.as_str());
        state.status = nervix_models::DomainStatus::Running;
        state.start_version = 1;
        runtime.sync_domains(&BTreeMap::from([(held.clone(), state.clone())]));
        let clock = runtime
            .domain_clock_lifecycle(&held)
            .assured("the synchronized domain owns its clock")
            .bind()
            .assured("a running unpaced domain installs its clock");
        assert!(!clock.is_stopping());

        runtime.mark_node_saving();

        assert!(clock.is_stopping());
        runtime.sync_domains(&BTreeMap::from([(held.clone(), state.clone())]));
        assert!(
            clock.is_stopping(),
            "a later installation of the committed record keeps the saving mark"
        );
        let created = domain("created");
        let mut created_state = crate::runtime::unpaced_domain_state(created.as_str());
        created_state.status = nervix_models::DomainStatus::Running;
        created_state.start_version = 1;
        runtime.sync_domains(&BTreeMap::from([
            (held.clone(), state),
            (created.clone(), created_state),
        ]));
        let created_clock = runtime
            .domain_clock_lifecycle(&created)
            .assured("the synchronized domain owns its clock")
            .bind()
            .assured("a running unpaced domain installs its clock");
        assert!(created_clock.is_stopping());
    }
}
