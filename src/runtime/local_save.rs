//! The save of everything a stopping node holds.
//!
//! Layer: data plane.
//!
//! - **Owns.** A stopping node's save: closing its intake, marking every domain clock it holds as
//!   running on a saving node, draining each domain it runs until the domain's work in motion
//!   rests, the cut of the held work that has no saved form yet, and the final writes of stopping
//!   each domain's execution.
//! - **Depends on.** The stop's view and cut rules of a stopping domain, the local intake
//!   boundary, the domain force-flush coordinator, the acknowledgement roots whose sources still
//!   have to hear their outcome, and the teardown of a domain execution.
//! - **Must not know.** Consensus, ownership moves, the shutdown timeout, or how the cut is
//!   presented.
//!
//! The save drains by the rule a domain stop drains by: it waits for work in motion and never for
//! held work, which only a timer or further input could move. Every domain clock reads as stopping
//! from the moment the save begins, so an emitter that cannot deliver a record hands it to its
//! retry schedule instead of retrying inline. A domain rests only once a generation requested with
//! no work in motion visible completes with none visible still, and with no admission or hand-on
//! counted since it was requested. The save puts no limit on that wait: work in motion ends on its
//! own, and a save that never ends is ended by the platform supervising the node.
//!
//! What the emitter does with the records that wait behind such a retry depends on whether another
//! node goes on running its domain, which the caller of the save follows. When none does, the
//! domain ends with this node: the emitter takes those records in, as it does for a stop of its
//! domain, and the save cuts them with what the retry holds. While another node goes on with the
//! domain, the emitter leaves its input where it is. The other nodes keep what they hold for it
//! until its next owner runs, and taking it in would only have this save cut it.
//!
//! The save looks at its domains again only when an owner of their work announces that work left,
//! as a held domain question does, and never on a timer. While a domain holds work in motion it
//! releases it with a force-flush generation, and with another only once work moved since it
//! requested the previous one, so a publish on the wire costs the save one generation rather than
//! one for each look.
//!
//! Once a domain rests, the save lets every publish on the wire run to its outcome and every
//! acknowledgement on its way reach its source: the transport that confirms an ingestor's position,
//! or the node that forwarded a row. Held work whose kind has no saved form yet is cut, as a
//! completed stop's teardown cuts it, and reported.
//! Then the ingestors of every domain end, and every domain's execution stops. The save lists what
//! a domain's graph holds in the same step that signals its shutdown, and signals them all before
//! it waits for the first, so the emitters of one domain never wait out those of another. Each
//! emitter lets its last attempt run to its outcome, answers what it still holds, which the save
//! reports with the rest, and finishes what its client holds, and every placement writes its final
//! checkpoint, so what the node holds is on its storage once the save ends. A destination that
//! comes back during the save therefore takes no record the save then lists as cut.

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

use std::collections::{BTreeMap, BTreeSet};

use nervix_interconnect::domain_stop::StopDrainStatus;
use nervix_models::StopCuts;

use super::{domain_drain::DrainRun, domain_stop::StopTeardown, *};

/// Whether this node still serves, or saves what it holds to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) enum NodeSave {
    Serving,
    /// The node saves what it holds to stop, and never serves again. Every domain reads as
    /// stopping on it, also one that goes on elsewhere.
    Saving(DomainsElsewhere),
}

impl NodeSave {
    pub(in crate::runtime) fn is_saving(&self) -> bool {
        match self {
            Self::Serving => false,
            Self::Saving(_) => true,
        }
    }

    /// Where `domain` stops on account of this node's save, whatever its committed status.
    pub(in crate::runtime) fn stopping_of(&self, domain: &DomainName) -> DomainStopping {
        match self {
            Self::Serving => DomainStopping::Nowhere,
            Self::Saving(DomainsElsewhere::Every) => DomainStopping::ThisNode,
            Self::Saving(DomainsElsewhere::Only(domains)) => {
                if domains.contains(domain) {
                    DomainStopping::ThisNode
                } else {
                    DomainStopping::EveryNode
                }
            }
        }
    }
}

/// The domains that other nodes go on running while this one saves what it holds to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DomainsElsewhere {
    /// Another node can take this node's work, so every domain goes on.
    Every,
    /// No other node can take this node's work. A node that goes on serving still runs a part of
    /// each of these domains, and every other domain ends with this node.
    Only(BTreeSet<DomainName>),
}

#[cfg(test)]
impl DomainsElsewhere {
    /// Every domain ends with this node.
    pub(in crate::runtime) const NONE: Self = Self::Only(BTreeSet::new());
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
    /// Starts a pass. A pass the save's registration started compares no motion with a flush
    /// requested before it: work that entered a buffer while the save was not registered counted
    /// no arrival, so each domain flushes again while it holds work.
    fn begin(&mut self, run: DrainRun) {
        if run == DrainRun::Registered {
            self.last_flushes.clear();
        }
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

impl Runtime {
    /// Saves everything this node holds so it can stop, and returns what the save cut.
    ///
    /// It closes the node's intake, marks every domain clock as running on a node that saves what it
    /// holds while the domains in `elsewhere` go on, and drains every domain the node runs until its
    /// work in motion rests. It then lets every publish on the wire run to its outcome, cuts the
    /// held work that has no saved form yet, and stops every domain's execution, whose emitters
    /// answer what they still held and whose placements write their final checkpoints.
    ///
    /// The caller marks the node again with [`Self::mark_node_saving`] whenever, while the save runs,
    /// the domains that go on elsewhere change.
    pub(crate) async fn save_local_node(&self, elsewhere: DomainsElsewhere) -> LocalSaveReport {
        let started = Instant::now();
        self.close_local_intake();
        self.mark_node_saving(elsewhere);
        let mut drains = BTreeMap::new();
        for execution in self.inner.executions.iter() {
            if !execution.passive_only {
                drains.insert(execution.key().clone(), SaveDrain::Releasing);
            }
        }
        info!(
            domains = drains.len(),
            "closed local intake; saving what this node holds"
        );
        let domains = drains.keys().cloned().collect::<Vec<_>>();
        let mut passes = SavePasses::default();
        self.read_domains_until(&domains, |runtime, run| {
            passes.begin(run);
            let mut rested = true;
            for (domain, drain) in &mut drains {
                if !runtime.advance_save_drain(domain, drain, &mut passes) {
                    rested = false;
                }
            }
            rested.then_some(())
        })
        .await;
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
            Box::pin(self.finish_publishes_on_the_wire(domain)).await;
            debug!(
                domain = %domain,
                "the save lets every acknowledgement of the domain on its way reach its source"
            );
            Box::pin(self.finish_acknowledgements_on_their_way(domain)).await;
            let Some(teardown) = self.save_teardown(domain) else {
                continue;
            };
            let cuts = self.teardown_intake_cuts(domain, teardown);
            if !cuts.is_empty() {
                report.cuts.insert(domain.clone(), cuts);
            }
        }
        debug!("the save stops every domain execution, which writes its final checkpoints");
        let cut_by_teardown = Box::pin(self.stop_domain_executions(
            self.emitter_finish_deadline(),
            super::runtime_lifecycle::ExecutionsStop::Save,
        ))
        .await;
        for (domain, cuts) in cut_by_teardown {
            report.cuts.entry(domain).or_default().extend(cuts.list());
        }
        info!(
            elapsed = ?started.elapsed(),
            "this node saved what it holds"
        );
        report
    }

    /// Marks this node as saving what it holds while the domains in `elsewhere` go on, and every
    /// domain clock it holds with it. A clock created afterwards reads the node's mark as it is
    /// created. One caller marks the node at a time, so its last mark stands.
    pub(crate) fn mark_node_saving(&self, elsewhere: DomainsElsewhere) {
        let save = NodeSave::Saving(elsewhere);
        self.inner.node_save.send_replace(save.clone());
        for domain in self.inner.domains.iter() {
            domain
                .clock
                .mark_node_saving(save.stopping_of(domain.key()));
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

    /// Lets every acknowledgement of `domain` that is on its way reach its source: a transport that
    /// confirms the positions of an ingestor here, such as a Kafka offset commit, or the node that
    /// forwarded a row this one finished. The save rested with none on its way, so only a publish
    /// that a retry began since then can have started one, and it ends when its source answers, the
    /// confirmation's own deadline passes or the forwarding node leaves the cluster. The ingestor's
    /// stop that follows then has nothing left to confirm. The wait registers with the tracker's
    /// count of confirmed roots before it reads it, so the last one ending between the read and the
    /// wait still ends the wait.
    async fn finish_acknowledgements_on_their_way(&self, domain: &DomainName) {
        let tracker = match self.inner.in_flight_by_domain.get(domain) {
            Some(tracker) => tracker.value().clone(),
            None => return,
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let confirmations = tracker.confirmed_count().observe();
            let ended = confirmations.signal().notified();
            confirmations.synchronize();
            if tracker.confirmations().confirming == 0 {
                return;
            }
            ended.await;
        }
    }

    /// How a save ends `domain`: as the stop that ended the domain asks, and as a completed stop
    /// otherwise. A domain this node does not hold has nothing to end.
    pub(in crate::runtime) fn save_teardown(&self, domain: &DomainName) -> Option<StopTeardown> {
        let entry = self.inner.domains.get(domain)?;
        Some(entry.stop_teardown.unwrap_or(StopTeardown {
            start_version: entry.start_version,
            enforced: false,
        }))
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
                StopWaitKind::AcknowledgementOnTheWay,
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

        let report = runtime.save_local_node(DomainsElsewhere::Every).await;

        assert_eq!(report, LocalSaveReport::default());
        assert!(runtime.local_intake_is_closed());
        assert_eq!(control.cause(), Some(IngestorQuiesceCause::Shutdown));
        assert_eq!(
            *runtime.inner.node_save.borrow(),
            NodeSave::Saving(DomainsElsewhere::Every)
        );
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
            async move { runtime.finish_acknowledgements_on_their_way(&domain).await }
        });
        nervix_primitives::time::sleep(Duration::from_secs(10)).await;
        assert!(
            !confirming.is_finished(),
            "a save must wait while an ingestor confirms positions on its transport"
        );

        drop(completion);
        confirming
            .await
            .expect("the wait for acknowledgements on their way does not panic");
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

        runtime.mark_node_saving(DomainsElsewhere::Only(BTreeSet::from([held.clone()])));

        assert!(clock.is_stopping());
        runtime.sync_domains(&BTreeMap::from([(held.clone(), state.clone())]));
        assert!(
            clock.is_stopping(),
            "a later installation of the committed record keeps the saving mark"
        );
        assert_eq!(
            *clock.follow_stopping().borrow(),
            DomainStopping::ThisNode,
            "the domain goes on elsewhere"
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
        assert_eq!(
            *created_clock.follow_stopping().borrow(),
            DomainStopping::EveryNode,
            "a clock created during the save reads the node's mark for its own domain"
        );

        runtime.mark_node_saving(DomainsElsewhere::Every);
        assert_eq!(*clock.follow_stopping().borrow(), DomainStopping::ThisNode);
        assert_eq!(
            *created_clock.follow_stopping().borrow(),
            DomainStopping::ThisNode
        );
        runtime.mark_node_saving(DomainsElsewhere::NONE);
        assert_eq!(*clock.follow_stopping().borrow(), DomainStopping::EveryNode);
        assert_eq!(
            *created_clock.follow_stopping().borrow(),
            DomainStopping::EveryNode
        );
    }
}
