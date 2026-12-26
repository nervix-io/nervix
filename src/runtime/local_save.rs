//! The save of everything a stopping node holds.
//!
//! Layer: data plane.
//!
//! - **Owns.** A stopping node's save: closing its intake, marking every domain clock it holds as
//!   running on a saving node, draining each domain it runs until the domain's work in motion
//!   rests, the looks that find it still at rest once no installation can begin, the cut of the
//!   held work that has no saved form yet, and the final writes of stopping each domain's
//!   execution.
//! - **Depends on.** The stop's view and cut rules of a stopping domain, the local intake
//!   boundary, the domain force-flush coordinator, the count of ended applications of a revision,
//!   and the teardown of a domain execution.
//! - **Must not know.** Consensus, ownership moves, what keeps installations from beginning, the
//!   shutdown timeout, or how the cut is presented.
//!
//! The save drains by the rule a domain stop drains by: it waits for work in motion and never for
//! held work, which only a timer or further input could move. Every domain clock reads as stopping
//! from the moment the save begins, so an emitter that cannot deliver a record hands it to its
//! retry schedule instead of retrying inline. A domain rests only once a generation requested with
//! no work in motion visible completes with none visible still, and with no admission or hand-on
//! counted since it was requested. The save puts no limit on that wait. A save that never ends is
//! ended by the platform supervising the node.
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
//! The node goes on installing committed state while its save drains, because work in motion can
//! wait for an installation: a record whose partition moved asks the partition's next owner only
//! once this node runs that owner's service or follows it. An application that ends can replace
//! what a domain ran as it was confirmed, so every domain then drains again. Stopping an execution
//! while another installation replaces it would leave units running, so the save closes, cuts and
//! stops only once its caller keeps installations from beginning. What moves again by then can wait
//! for an installation too, so under that hold the save never waits for work in motion: it looks,
//! and gives the hold back when anything moved or was installed since the domains rested.
//!
//! The first look under the hold finds the node at rest. Every acknowledgement that set out has
//! reached its source as well, the transport that confirms an ingestor's position or the node that
//! forwarded a row, so the save closes its sources: it stops every ingestor. That can take a while,
//! and other nodes send records into this one meanwhile, so the save looks a second time. From that
//! look until every task of every domain is told to stop it waits for nothing, so no domain runs
//! on, taking in what other nodes send it, while another one ends. A record that still arrives in
//! between waits for no partition's next owner: a task that was told to stop waits for no answer
//! about a branch and goes by this node's own table.
//!
//! What the second look shows is held work alone. The part whose kind has no saved form yet is cut,
//! as a completed stop's teardown cuts it, and reported. The save lists what a domain's graph holds
//! in the same step that tells it to stop. Every execution then ends: each emitter lets its last
//! attempt run to its outcome, answers what it still holds, which the save reports with the rest,
//! and finishes what its client holds, and every placement writes its final checkpoint, so what the
//! node holds is on its storage once the save ends. A destination that comes back during the save
//! therefore takes no record the save then lists as cut.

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

use super::{
    domain_clock::StoppingEmitters,
    domain_drain::DrainRun,
    domain_stop::{RetainedPayloads, StopTeardown},
    runtime_lifecycle::ExecutionsStop,
    *,
};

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

    /// Whether a unit whose owner left the cluster may still get another owner. None gets one once
    /// this node saves what it holds and no other node can take its work: nobody else could take
    /// that unit either.
    pub(in crate::runtime) fn may_name_next_owners(&self) -> bool {
        match self {
            Self::Serving | Self::Saving(DomainsElsewhere::Every) => true,
            Self::Saving(DomainsElsewhere::Only(_)) => false,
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
    /// Another node can take this node's work, and enough voters stay to commit that it does, so
    /// every domain goes on.
    Every,
    /// No other node can take this node's work, or too few voters stay to commit that one does. A
    /// node that goes on serving still runs a part of each of these domains, and every other domain
    /// ends with this node.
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

/// A save that ended: what it cut, and what keeps installations from beginning on the saved node.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct EndedSave<Hold> {
    pub(crate) report: LocalSaveReport,
    /// The hold on installations the save ended under, which its owner keeps for good; nothing when
    /// none could begin any more without one.
    pub(crate) hold: Option<Hold>,
}

/// What the save keeps between its passes over its domains: each domain's last logged view, and the
/// motion each domain's last releasing generation was requested at while the save stayed
/// registered with the owners of the domain's work.
#[derive(Debug, Default)]
struct SavePasses {
    last_views: BTreeMap<DomainName, StopDrainStatus>,
    last_flushes: BTreeMap<DomainName, super::domain_drain::DomainMotion>,
}

/// Test driver exposing one domain's production [`SaveDrain`] step progression without running the
/// full shutdown supervisor loop.
#[cfg(test)]
#[derive(Debug)]
pub(in crate::runtime) struct TestSaveDrain {
    drain: SaveDrain,
    passes: SavePasses,
}

#[cfg(test)]
impl TestSaveDrain {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            drain: SaveDrain::Releasing,
            passes: SavePasses::default(),
        }
    }

    pub(in crate::runtime) fn advance(&mut self, runtime: &Runtime, domain: &DomainName) -> bool {
        runtime.advance_save_drain(domain, &mut self.drain, &mut self.passes)
    }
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
    /// The step `view` calls for. Work in motion sends the domain back to releasing, even one that
    /// rested, so the save ends only on a pass in which every domain rests.
    ///
    /// A participant counts as at work while it handles the confirming generation, so what is in
    /// motion says nothing until the generation completed. No other generation can start before
    /// that, so waiting for it holds nothing up.
    fn step(self, view: &StopDrainStatus) -> SaveDrainStep {
        if let Self::Confirming { .. } = self
            && view.flush_obligations != 0
        {
            return SaveDrainStep::AwaitConfirmation;
        }
        if view.moving() {
            return SaveDrainStep::Release;
        }
        match self {
            Self::Releasing => SaveDrainStep::Confirm,
            Self::Confirming { motion } if view.motion == motion => SaveDrainStep::Rested,
            // Work moved while the confirming generation ran and is out of sight again, so the
            // generation proves nothing: the save confirms the domain once more.
            Self::Confirming { .. } => SaveDrainStep::Confirm,
            Self::Rested => SaveDrainStep::Rested,
        }
    }
}

/// One save of everything a stopping node holds, from its first drain until every domain's
/// execution has ended.
pub(crate) struct LocalSave {
    runtime: Runtime,
    started: Instant,
    /// Where each domain this node runs stands.
    drains: BTreeMap<DomainName, SaveDrain>,
    passes: SavePasses,
    /// How many applications of a revision had ended on this node when `drains` last began to
    /// drain; none before the save's first look.
    applications: Option<u64>,
    /// The payloads each domain's ingestors retain in their pause buffers, as the save read them
    /// last.
    retained: BTreeMap<DomainName, RetainedPayloads>,
}

impl LocalSave {
    /// Saves everything the node holds: drains every domain it runs until the work in motion of
    /// all of them rests, cuts the held work that has no saved form yet, and stops every domain's
    /// execution, which writes its final checkpoints.
    ///
    /// Installations go on until the node rests. `hold_installations` waits for the one under way
    /// and keeps any other from beginning, or gives nothing once none can begin any more without
    /// it. The save ends under what it gave, and hands it back.
    pub(crate) async fn run<Hold, Holding>(
        mut self,
        mut hold_installations: impl FnMut() -> Holding,
    ) -> EndedSave<Hold>
    where
        Holding: Future<Output = Option<Hold>>,
    {
        let hold = loop {
            nervix_primitives::task::consume_budget().await;
            self.rest().await;
            // A pass that finds anything in motion ends with this hold, so installations go on
            // while the next one drains.
            let hold = hold_installations().await;
            if self.close_sources_at_rest().await {
                break hold;
            }
            debug!("work moved or a revision was installed since the node rested; draining on");
        };
        // Nothing waits between the last look and the last signal below.
        let endings = self
            .runtime
            .tell_executions_to_stop(self.runtime.emitter_finish_deadline(), ExecutionsStop::Save);
        info!(
            elapsed = ?self.started.elapsed(),
            "the work in motion on this node rests"
        );
        debug!("the save stops every domain execution, which writes its final checkpoints");
        let ended = Box::pin(
            self.runtime
                .finish_stopping_executions(endings, ExecutionsStop::Save),
        )
        .await;
        let report = self.report(ended);
        info!(
            elapsed = ?self.started.elapsed(),
            "this node saved what it holds"
        );
        EndedSave { report, hold }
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

    /// Closes the node's sources while everything rests, and reports whether everything still rests
    /// once they closed. It gives up as soon as a look finds that work moved or an application
    /// ended. A source that closed in an earlier pass costs this one nothing.
    async fn close_sources_at_rest(&mut self) -> bool {
        // An acknowledgement on its way to a source is work in motion, so an ingestor this look lets
        // close has nothing left to confirm on its transport.
        if !self.rests() {
            return false;
        }
        for domain in self.drains.keys() {
            // A hold that ends once its ingestor stopped ends the ingestor's pause buffer with it,
            // so the buffers are read before that. No pause retains a payload any more by then: a
            // node that stops lets what its ingestors still received into its graphs.
            self.retained
                .entry(domain.clone())
                .or_default()
                .read(&self.runtime, domain);
        }
        Box::pin(self.runtime.close_execution_sources(ExecutionsStop::Save)).await;
        self.rests()
    }

    /// Whether every domain still rests: no application ended since the domains came to rest, and
    /// no work in motion shows. It looks once and waits for nothing.
    fn rests(&self) -> bool {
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

    /// What the save cut whose kind has no saved form yet: what `ended` lists for each domain, and
    /// the payloads its ingestors retained.
    fn report(&self, ended: BTreeMap<DomainName, StopCuts>) -> LocalSaveReport {
        let mut report = LocalSaveReport { cuts: ended };
        for (domain, retained) in &self.retained {
            let payloads = retained.cuts();
            if !payloads.is_empty() {
                report
                    .cuts
                    .entry(domain.clone())
                    .or_default()
                    .extend(payloads.list());
            }
        }
        report
    }
}

impl Runtime {
    /// Begins the save of everything this node holds, so that it can stop: closes the node's
    /// intake, and marks every domain clock as running on a node that saves while the domains in
    /// `elsewhere` go on. The caller marks the node again with [`Self::mark_node_saving`] whenever
    /// those domains change while the save runs.
    pub(crate) fn begin_local_save(&self, elsewhere: DomainsElsewhere) -> LocalSave {
        let started = Instant::now();
        self.close_local_intake();
        self.mark_node_saving(elsewhere);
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
            retained: BTreeMap::new(),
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
                // Rest timed processor units and retrying emitters before recording the confirming
                // motion so any timer turn or retry attempt already begun shows as work in motion,
                // while later ones stay in saved state or held for teardown.
                self.begin_saved_rest(domain);
                self.note_stopping_emitters(domain, StoppingEmitters::Rest);
                let before_flush = self.observe_stopping_domain(domain);
                if before_flush.moving() {
                    self.release_saved_work(domain, passes);
                    *drain = SaveDrain::Releasing;
                    return false;
                }
                // The motion is the one of a view that showed nothing moving, so whatever arrives
                // before the generation starts still counts as movement.
                let mut motion = before_flush.motion;
                loop {
                    *drain = SaveDrain::Confirming { motion };
                    self.force_flush_domain(domain);
                    // A generation that no participant owes completes as it starts, and nothing
                    // announces that, so a view of it decides at once whether the domain rests.
                    let confirming = self.observe_stopping_domain(domain);
                    match drain.step(&confirming) {
                        SaveDrainStep::Rested => {
                            *drain = SaveDrain::Rested;
                            return true;
                        }
                        SaveDrainStep::AwaitConfirmation => return false,
                        SaveDrainStep::Release => {
                            *drain = SaveDrain::Releasing;
                            return false;
                        }
                        // Work came and went before the generation completed. Nothing is left to
                        // announce that, so the save confirms again at once.
                        SaveDrainStep::Confirm => motion = confirming.motion,
                    }
                }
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

    /// What a save cuts of the held work in the graph of `domain`. The save tears the domain down as
    /// the stop that ended it asks, and as a completed stop otherwise, whose emitters answer for
    /// themselves. A domain this node does not hold has nothing to cut.
    pub(in crate::runtime) fn cut_by_save(&self, domain: &DomainName) -> StopCuts {
        let teardown = match self.inner.domains.get(domain) {
            Some(entry) => entry.stop_teardown.unwrap_or(StopTeardown {
                start_version: entry.start_version,
                enforced: false,
            }),
            None => return StopCuts::default(),
        };
        teardown.cuts_of(&self.observe_stopping_domain(domain))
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
    use nervix_models::{StopCut, StopCutKind};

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
    fn a_participant_at_work_on_the_confirming_generation_is_no_work_that_moved() {
        let handling = view(&[StopWaitKind::NodeWork], 1, 7);

        assert_eq!(
            SaveDrain::Confirming { motion: 7 }.step(&handling),
            SaveDrainStep::AwaitConfirmation,
            "the generation decides once every participant completed it"
        );
        assert_eq!(SaveDrain::Releasing.step(&handling), SaveDrainStep::Release);
        assert_eq!(SaveDrain::Rested.step(&handling), SaveDrainStep::Release);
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

    #[test]
    fn a_save_rests_emitters_at_confirmation_and_keeps_them_rested() {
        let runtime = Runtime::default();
        let domain = domain("default");
        crate::runtime::install_test_domain_status(
            &runtime,
            &domain,
            nervix_models::DomainStatus::Running,
        );
        runtime.mark_node_saving(DomainsElsewhere::NONE);
        let lifecycle = runtime
            .domain_clock_lifecycle(&domain)
            .assured("the test domain owns a clock lifecycle");
        assert!(
            !lifecycle.emitters_rest(),
            "a save lets retrying emitters run until confirmation"
        );

        let mut drain = SaveDrain::Releasing;
        let mut passes = SavePasses::default();
        assert!(runtime.advance_save_drain(&domain, &mut drain, &mut passes));
        assert_eq!(drain, SaveDrain::Rested);
        assert!(
            lifecycle.emitters_rest(),
            "confirming a save rests retrying emitters"
        );

        // Once rested at confirmation, emitters stay rested even if work moves back into sight
        // and sends the save through another releasing pass.
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Emitter, named::<ModelName>("out")),
        );
        let moving = NodeQuiesceWorkGuard::begin(counters);
        assert!(!runtime.advance_save_drain(&domain, &mut drain, &mut passes));
        assert_eq!(drain, SaveDrain::Releasing);
        assert!(
            lifecycle.emitters_rest(),
            "a saving node keeps retrying emitters rested after confirmation"
        );
        drop(moving);
    }

    /// The single unit of the ingestor `source` of `domain`.
    fn source_unit(domain: &DomainName) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Ingestor,
                named::<IngestorName>("source"),
            ),
            Unit::SINGLE,
        )
    }

    /// Declares `mode` for every quiesce of the ingestor `source` of `domain`, and returns what
    /// quiesces it.
    fn quiesce_source_in(
        runtime: &Runtime,
        domain: &DomainName,
        mode: IngestQuiesceMode,
    ) -> Arc<IngestorQuiesceControl> {
        let control =
            test_ingestor_quiesce_control(runtime, domain, &named::<IngestorName>("source"), mode);
        runtime
            .inner
            .ingestor_quiescence
            .insert(source_unit(domain), control.clone());
        control
    }

    /// Runs the ingestor `source` of `domain`, which takes until `closing` ends to close once it is
    /// told to stop.
    fn run_source_closing_with(
        runtime: &Runtime,
        domain: &DomainName,
        closing: impl Future<Output = ()> + Send + 'static,
    ) {
        let (shutdown, mut stopping) = watch::channel(false);
        let source = nervix_primitives::task::spawn(async move {
            stopping
                .wait_for(|stopping| *stopping)
                .await
                .assured("the ingestor's stop signals its source before it drops the sender");
            closing.await;
        });
        runtime.inner.ingestors.insert(
            source_unit(domain),
            IngestorRuntime {
                shutdown: StdArc::new(shutdown),
                cut: CancellationToken::new(),
                parametrized: Vec::new(),
                tasks: vec![source],
                endpoint_intake: None,
                domain_offsets: None,
            },
        );
    }

    #[nervix_primitives::test]
    async fn a_node_running_nothing_saves_at_once_with_its_intake_closed() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let control = quiesce_source_in(&runtime, &domain, IngestQuiesceMode::Suspend);

        let ended = runtime
            .begin_local_save(DomainsElsewhere::Every)
            .run(|| std::future::ready(Some("the turn")))
            .await;

        assert_eq!(
            ended,
            EndedSave {
                report: LocalSaveReport::default(),
                hold: Some("the turn"),
            }
        );
        assert!(runtime.local_intake_is_closed());
        assert_eq!(control.cause(), Some(IngestorQuiesceCause::Shutdown));
        assert_eq!(
            *runtime.inner.node_save.borrow(),
            NodeSave::Saving(DomainsElsewhere::Every)
        );
    }

    /// A save that runs in a task of its own.
    struct SaveUnderWay<Reported> {
        save: JoinHandle<EndedSave<()>>,
        /// What the test did each time the save asked to hold installations back.
        holds: mpsc::UnboundedReceiver<Reported>,
    }

    impl<Reported: Send + 'static> SaveUnderWay<Reported> {
        /// Begins the save of `runtime`. Each time it asks to hold installations back, it reports
        /// what `at_hold` gave.
        fn begin(
            runtime: &Runtime,
            mut at_hold: impl FnMut() -> Reported + Send + 'static,
        ) -> Self {
            let (reports, holds) = mpsc::unbounded_channel();
            let save = runtime.begin_local_save(DomainsElsewhere::Every);
            let save = nervix_primitives::task::spawn(save.run(move || {
                reports
                    .send(at_hold())
                    .assured("the test keeps the receiver until the save ended");
                std::future::ready(Some(()))
            }));
            Self { save, holds }
        }

        /// Waits until the save ended under the hold it asked for.
        async fn ended(self) -> LocalSaveReport {
            let EndedSave { report, hold } = self.save.await.assured("the save does not panic");
            assert_eq!(hold, Some(()));
            report
        }
    }

    /// Lets every task run until each waits for something, on the paused clock.
    async fn settle() {
        nervix_primitives::time::sleep(Duration::from_secs(10)).await;
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_save_holds_no_installation_back_while_a_record_is_in_motion() {
        let runtime = Runtime::default();
        let record = RecordInMotion::run(&runtime, &domain("default"));
        let mut saving = SaveUnderWay::begin(&runtime, || ());

        settle().await;
        assert!(
            saving.holds.try_recv().is_err(),
            "the record waits for an installation, so none may be held back"
        );

        record.apply(1);
        settle().await;
        assert!(
            saving.holds.try_recv().is_ok(),
            "the save rests with installations held"
        );
        saving.ended().await;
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
        quiesce_source_in(&runtime, &domain, IngestQuiesceMode::Suspend);
        run_source_closing_with(&runtime, &domain, std::future::ready(()));
        // Another node delivers one batch after the domain came to rest here.
        let mut delivery = Some(counters);
        let mut saving = SaveUnderWay::begin(&runtime, move || {
            let counters = delivery.take()?;
            Some(NodeQuiesceWorkGuard::begin(counters))
        });

        settle().await;
        let arrived = saving
            .holds
            .try_recv()
            .assured("the domain rested, so the save asked to hold installations back");
        assert!(arrived.is_some(), "the batch arrived at the first look");
        assert!(
            !runtime.inner.ingestors.is_empty(),
            "a source that closes waits until the graph took what it handed on, which can wait \
             for an installation too, so none closes with a batch in motion"
        );
        assert!(
            runtime.inner.executions.contains_key(&domain),
            "the save stopped the domain with a batch in motion"
        );
        assert!(
            saving.holds.try_recv().is_err(),
            "the batch can wait for an installation, so none may be held back"
        );

        drop(arrived);
        settle().await;
        assert!(
            saving
                .holds
                .try_recv()
                .assured("the save looked once more")
                .is_none(),
            "nothing arrived at the second look"
        );
        saving.ended().await;
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn work_that_arrives_while_the_sources_close_drains_with_installations_going_on() {
        let runtime = Runtime::default();
        let domain = domain("default");
        RecordInMotion::run(&runtime, &domain).apply(1);
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Junction, named::<ModelName>("route")),
        );
        // The source takes a while to close, and another node delivers one batch meanwhile.
        let (delivered, mut deliveries) = mpsc::unbounded_channel();
        quiesce_source_in(&runtime, &domain, IngestQuiesceMode::Suspend);
        run_source_closing_with(&runtime, &domain, async move {
            delivered
                .send(NodeQuiesceWorkGuard::begin(counters))
                .assured("the test keeps the receiver until the save ended");
            nervix_primitives::time::sleep(Duration::from_secs(1)).await;
        });
        let mut saving = SaveUnderWay::begin(&runtime, || ());

        settle().await;
        let arrived = deliveries
            .try_recv()
            .assured("the domain rested, so the save closed its source");
        assert!(runtime.inner.ingestors.is_empty(), "the source has closed");
        assert!(
            runtime.inner.executions.contains_key(&domain),
            "the save stopped the domain with a batch in motion"
        );
        assert!(
            saving.holds.try_recv().is_ok(),
            "the source closed with installations held back"
        );
        assert!(
            saving.holds.try_recv().is_err(),
            "the batch can wait for an installation, so none may be held back"
        );

        drop(arrived);
        settle().await;
        assert!(
            saving.holds.try_recv().is_ok(),
            "the save looks again once the batch has left"
        );
        saving.ended().await;
        assert!(runtime.inner.executions.is_empty());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_retained_payload_is_reported_though_its_pause_ends_while_the_sources_close() {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        RecordInMotion::run(&runtime, &domain).apply(1);
        let pause = quiesce_source_in(
            &runtime,
            &domain,
            IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        );
        pause.engage(IngestorQuiesceCause::EntityHold);
        let retained = pause.intake(
            BufferedIngestPayload::new(
                b"kept",
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(1),
            ),
            false,
        );
        assert!(matches!(retained, IngestorQuiesceIntake::Buffered));
        // The hold that paused the ingestor ends once the ingestor no longer runs here, and ends
        // the pause with it.
        let releasing = runtime.clone();
        let paused = source_unit(&domain);
        run_source_closing_with(&runtime, &domain, async move {
            let (_, pause) = releasing
                .inner
                .ingestor_quiescence
                .remove(&paused)
                .assured("the pause ends here alone");
            pause.terminate(IngestorQuiesceEnd::Stopped);
        });

        let ended = runtime
            .begin_local_save(DomainsElsewhere::Every)
            .run(|| std::future::ready(Some(())))
            .await;

        let cuts = ended
            .report
            .cuts
            .get(&domain)
            .assured("the save cut the payload the pause retained");
        assert_eq!(
            cuts.list(),
            [StopCut {
                entity: NodeRef::new(ModelKind::Ingestor, named::<IngestorName>("source")),
                kind: StopCutKind::IngestorPauseBuffer,
                items: 1,
            }]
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
            let mut saving = SaveUnderWay::begin(&runtime, move || {
                let installed = installations.take()?;
                let record = RecordInMotion::run(&installing, &installed);
                match ended {
                    ApplicationEnd::Applied => installing.record_applied_runtime_revision(1, []),
                    ApplicationEnd::Failed => installing.record_failed_runtime_application(1),
                }
                Some(record)
            });

            settle().await;
            let record = saving
                .holds
                .try_recv()
                .assured("a node that runs nothing rests at once")
                .assured("the first look comes after an application that installs a domain");
            assert!(
                runtime.inner.executions.contains_key(&domain("installed")),
                "the save never drained a domain that an application ({ended:?}) installed"
            );

            record.apply(2);
            saving.ended().await;
            assert!(
                runtime.inner.executions.is_empty(),
                "the save stops every domain the node runs"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_save_ends_without_a_hold_once_no_installation_can_begin_any_more() {
        let runtime = Runtime::default();
        RecordInMotion::run(&runtime, &domain("default")).apply(1);

        let ended = runtime
            .begin_local_save(DomainsElsewhere::Every)
            .run(|| std::future::ready(None::<()>))
            .await;

        assert_eq!(ended.hold, None);
        assert!(runtime.inner.executions.is_empty());
    }

    /// Runs the ingestor `source` of `domain`, which read one record. The record's root resolves as
    /// the graph acknowledges the record, and the completion drops once the ingestor's transport
    /// confirmed the record's position.
    fn run_source_with_a_record(runtime: &Runtime, domain: &DomainName) -> (AckSet, AckCompletion) {
        quiesce_source_in(runtime, domain, IngestQuiesceMode::Suspend);
        run_source_closing_with(runtime, domain, std::future::ready(()));
        runtime
            .ingestor_ack_root_trackers(domain, &named::<IngestorName>("source"), Unit::SINGLE)
            .confirmed_root()
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_save_waits_for_an_ingestor_to_confirm_the_positions_its_graph_acknowledged() {
        let runtime = Runtime::default();
        let domain = domain("default");
        RecordInMotion::run(&runtime, &domain).apply(1);
        let (root, completion) = run_source_with_a_record(&runtime, &domain);
        root.ack_success();
        let mut saving = SaveUnderWay::begin(&runtime, || ());

        settle().await;
        assert!(
            !runtime.inner.ingestors.is_empty(),
            "a save must wait while an ingestor confirms positions on its transport"
        );
        assert!(
            saving.holds.try_recv().is_err(),
            "a slow transport holds no installation back"
        );

        drop(completion);
        saving.ended().await;
        assert!(runtime.inner.executions.is_empty());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn an_acknowledgement_that_sets_out_once_the_node_rested_reaches_its_source_as_well() {
        let runtime = Runtime::default();
        let domain = domain("default");
        RecordInMotion::run(&runtime, &domain).apply(1);
        let (root, completion) = run_source_with_a_record(&runtime, &domain);
        // An emitter's retry delivers the record it held after the domain came to rest here.
        let mut held = Some(root);
        let mut saving = SaveUnderWay::begin(&runtime, move || {
            if let Some(root) = held.take() {
                root.ack_success();
            }
        });

        settle().await;
        assert!(
            saving.holds.try_recv().is_ok(),
            "a record that a retry holds keeps no save waiting"
        );
        assert!(
            !runtime.inner.ingestors.is_empty(),
            "the ingestor closed before its transport confirmed the record's position"
        );
        assert!(
            saving.holds.try_recv().is_err(),
            "a slow transport holds no installation back"
        );

        drop(completion);
        settle().await;
        assert!(
            saving.holds.try_recv().is_ok(),
            "the save looks again once the position is confirmed"
        );
        saving.ended().await;
        assert!(runtime.inner.executions.is_empty());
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

    #[nervix_primitives::test]
    async fn a_saving_node_rests_timed_units_when_confirming_and_re_releases_if_work_started() {
        let runtime = Runtime::default();
        let domain = domain("saved_timers");
        let window = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("totals"));
        let unit = NodeUnitRef::new(window.clone(), Unit::SINGLE);
        let mut revision = test_execution_revision(&domain, Vec::new());
        crate::runtime::test_fixtures::place_test_units(
            &mut revision,
            &window,
            [Unit::SINGLE],
            &named("node-1"),
        );
        install_unpaced_test_domain(&runtime, &domain);
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let (commands, _unanswered) = mpsc::channel(1);
        let ended = nervix_primitives::task::spawn(async {});
        runtime
            .inner
            .executions
            .get_mut(&domain)
            .assured("the execution was installed above")
            .node_tasks
            .insert(unit.clone(), scheduled_unit_without_reads(commands, ended));

        let _save = runtime.begin_local_save(DomainsElsewhere::Every);
        let mut drain = SaveDrain::Releasing;
        let mut passes = SavePasses::default();

        // Confirming puts the window to rest and marks the domain clock lifecycle resting.
        assert!(runtime.advance_save_drain(&domain, &mut drain, &mut passes));
        assert_eq!(drain, SaveDrain::Rested);
        let course = runtime
            .inner
            .executions
            .get(&domain)
            .assured("the execution stays installed")
            .node_tasks
            .get(&unit)
            .assured("the window task stays installed")
            .current_course();
        assert_eq!(course, UnitCourse::Rests);
        assert!(
            runtime
                .domain_clock_lifecycle(&domain)
                .assured("the domain clock lifecycle stays installed")
                .units_rest()
        );

        // If work is admitted while the save enters Confirm, it returns to Releasing while keeping
        // the timed unit on UnitCourse::Rests.
        let counters = runtime.node_quiesce_counters(&domain, window);
        let work = NodeQuiesceWorkGuard::begin(counters);
        let mut second_drain = SaveDrain::Releasing;
        assert!(!runtime.advance_save_drain(&domain, &mut second_drain, &mut passes));
        assert_eq!(second_drain, SaveDrain::Releasing);
        drop(work);
        assert!(runtime.advance_save_drain(&domain, &mut second_drain, &mut passes));
        assert_eq!(second_drain, SaveDrain::Rested);
    }
}
