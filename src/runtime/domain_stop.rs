//! A stopping domain's work on this node: the view the leader's stop owner drains by, and the
//! report of what this node's teardown of a stopped domain cut.
//!
//! Layer: data plane.
//!
//! - **Owns.** The classification of a stopping domain's work into work in motion, which its stop
//!   waits for, and held work, which it does not; the force-flush steps of its drain; and the cut
//!   ledger each teardown of a stop keeps until the stop's owner collects it.
//! - **Depends on.** The local drain sources (relay admissions, node quiesce counters, ingestor
//!   quiesce controls, generator activity), emitter buffers, publishing and retry state, and the
//!   committed domain record this node installed.
//! - **Must not know.** Consensus, the stop's requests or deadlines, or how an answer presents
//!   what was cut.
//!
//! A stop waits for work in motion: an ingestor still admitting, a generator still producing, work
//! a node has in hand or queued, collected and route-buffered work a flush releases, batches a
//! relay still delivers, records an emitter's next flush publishes, and a publish on the wire. It
//! does not wait for held work, which only a timer or further input could move: messages a
//! `REQUIRED WAIT` retains and records an emitter holds for a retry. Every observation reads the
//! domain's relay admission sequences before and after everything else, as the local drain's does,
//! so work that entered a relay while the view read shows as a relay admitting.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "a stop's drain and teardown observe installed task and buffer owners"
    )
)]

use std::collections::BTreeMap;

use nervix_interconnect::domain_stop::{
    StopDrainAction, StopDrainStatus, StopReportAnswer, StopWaitEntry, StopWaitKind,
};
use nervix_models::{StopCut, StopCutKind, StopCuts};

use super::{domain_clock::DomainTaskState, *};

/// What one node's teardown of a stopped domain cut, kept until the stop's owner collects it or
/// the domain starts again.
#[derive(Debug, Clone)]
pub(crate) struct StopLedgerEntry {
    /// The domain's start version when the stop that this teardown serves ended it.
    start_version: u64,
    progress: StopLedgerProgress,
    /// The domain's units held for the stop's drain from its beginning until its teardown ends,
    /// so the work the drain finishes may go on into the Quiesce Extra.
    quiesce: Arc<Vec<nervix_execution::QuiesceEngagement>>,
}

/// How far one node's teardown of a stopped domain has come.
#[derive(Debug, Clone)]
enum StopLedgerProgress {
    /// The teardown began; what it cuts is not recorded yet.
    Begun,
    /// What the teardown cuts is recorded while the domain's tasks still run. The tasks are still
    /// ending: each emitter finishes what its client holds, and the final snapshot is being
    /// written.
    Recorded(StopCuts),
    /// The teardown ended: every task ended and the final snapshot is written. Only now does the
    /// node report what it cut, so a stop answers once every node's teardown ended.
    TornDown(StopCuts),
}

impl StopLedgerProgress {
    /// The progress once the teardown ended. A teardown that recorded nothing reports nothing.
    fn torn_down(&mut self) {
        if let Self::Recorded(cuts) = self {
            *self = Self::TornDown(std::mem::take(cuts));
        }
    }
}

/// How this node tears a domain's execution down: the generation it ends, and whether it ends it
/// as an enforced stop does. A stopped domain's teardown ends as the stop that ended it did, and a
/// stopping node's save ends every domain as a completed stop does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct StopTeardown {
    pub(in crate::runtime) start_version: u64,
    /// An enforced stop ends the domain's tasks at once and leaves the last snapshot as it was;
    /// a completed one lets a publish on the wire run to its outcome and writes the final
    /// snapshot.
    pub(in crate::runtime) enforced: bool,
}

/// The entries of one view, summed per entity and kind.
#[derive(Default)]
struct StopViewEntries {
    entries: BTreeMap<(Option<NodeRef>, StopWaitKind), u64>,
}

impl StopViewEntries {
    /// Counts `items` more of `kind`, and lists nothing for none.
    fn add(&mut self, entity: Option<NodeRef>, kind: StopWaitKind, items: u64) {
        if items != 0 {
            self.list(entity, kind, items);
        }
    }

    /// Lists `kind` with `items` more even when that leaves it counting none, because its entry
    /// alone says that the entity is not at rest.
    fn list(&mut self, entity: Option<NodeRef>, kind: StopWaitKind, items: u64) {
        let total = self.entries.entry((entity, kind)).or_insert(0);
        *total = total
            .checked_add(items)
            .assured("every count tallies work items this node already holds in memory");
    }

    fn into_entries(self) -> Vec<StopWaitEntry> {
        let mut entries = Vec::with_capacity(self.entries.len());
        for ((entity, kind), items) in self.entries {
            entries.push(StopWaitEntry {
                entity,
                kind,
                items,
            });
        }
        entries
    }
}

fn entity_of(node: &DomainNodeRef) -> NodeRef {
    node.node.clone()
}

fn count(value: usize) -> u64 {
    value.arch_into()
}

impl StopTeardown {
    /// The teardown the committed `state` asks of this node: the record ended a stop whose report
    /// is still missing. Any other record asks for none.
    pub(in crate::runtime) fn of(state: &DomainState) -> Option<Self> {
        if state.status != nervix_models::DomainStatus::Stopped {
            return None;
        }
        let ending = state.stop_ending()?;
        if ending.report.is_some() {
            return None;
        }
        Some(Self {
            start_version: state.start_version,
            enforced: ending.ending.enforced(),
        })
    }

    /// The cut a teardown of this ending reports for one entry of the view it took as it began.
    /// Each state of motion an enforced stop ends is cut under its own name. Work in motion appears
    /// in a completed stop's view only when it moved after its drain rested. It is then cut as the
    /// held work it has become, apart from a publish on the wire and a relay admitting a batch,
    /// which are still in motion as the teardown reads them and are cut under their own names
    /// either way. Held work keeps its own kind. A count of the whole domain names no entity and is
    /// no cut.
    fn cut_of(self, entry: &StopWaitEntry) -> Option<StopCut> {
        let entity = entry.entity.as_ref()?;
        let kind = match entry.kind {
            StopWaitKind::AdmittingIngestor | StopWaitKind::ActiveGenerator => return None,
            StopWaitKind::PublishOnTheWire => StopCutKind::PublishOnTheWire,
            // The batch the relay took can already be counted in the relay or in its consumer, so
            // it is never added to either.
            StopWaitKind::AdmittingRelay => StopCutKind::RelayAdmitting,
            StopWaitKind::NodeWork if self.enforced => StopCutKind::NodeWorkInMotion,
            StopWaitKind::RelayBatches if self.enforced => StopCutKind::RelayBatchesInMotion,
            StopWaitKind::EmitterBuffer if self.enforced => StopCutKind::EmitterRecordsInMotion,
            StopWaitKind::NodeWork | StopWaitKind::NodeWorkHeld => StopCutKind::NodeBatches,
            StopWaitKind::RelayBatches | StopWaitKind::RelayBatchesHeld => {
                StopCutKind::RelayBatches
            }
            StopWaitKind::EmitterBuffer | StopWaitKind::EmitterRetry => {
                StopCutKind::EmitterUndelivered
            }
            StopWaitKind::RequiredWait => StopCutKind::RequiredWaitMessages,
            StopWaitKind::ProcessorHeld => match entity.kind {
                nervix_models::ModelKind::Reorderer => StopCutKind::ReordererRows,
                nervix_models::ModelKind::Correlator => StopCutKind::CorrelatorRecords,
                _ => StopCutKind::NodeBatches,
            },
        };
        Some(StopCut {
            entity: entity.clone(),
            kind,
            items: entry.items,
        })
    }
}

impl Runtime {
    /// Takes the drain step the stop's owner asks of this node, and reports the stopping domain as
    /// it reads afterwards.
    ///
    /// As the local drain's draining step does, a node that still holds work in motion requests a
    /// force-flush generation to release it unless one is already in flight, and a node that holds
    /// none requests nothing: the owner confirms the drain with a generation of its own.
    pub(crate) fn stop_drain_status(
        &self,
        domain: &DomainName,
        action: StopDrainAction,
    ) -> StopDrainStatus {
        // The owner can ask before this node applied the stop. The node answers with its view, in
        // which each of its ingestors that still admits keeps the drain going, and releases
        // nothing: an emitter that still sees the domain running would take the flush for an
        // ordinary drain's and retry an unavailable destination inline.
        if !self.applied_stop(domain) {
            return self.observe_stopping_domain(domain);
        }
        match action {
            StopDrainAction::FlushMovingWork => {
                let status = self.observe_stopping_domain(domain);
                if !status.moving() {
                    return status;
                }
                self.force_flush_domain_if_idle(domain);
                self.observe_stopping_domain(domain)
            }
            StopDrainAction::Confirm => {
                self.force_flush_domain(domain);
                self.observe_stopping_domain(domain)
            }
            StopDrainAction::Observe => self.observe_stopping_domain(domain),
        }
    }

    /// Whether this node applied the stop of `domain`: its intake holds, and its emitters take the
    /// stop's flush generations as the stop's.
    fn applied_stop(&self, domain: &DomainName) -> bool {
        let Ok(lifecycle) = self.domain_clock_lifecycle(domain) else {
            return false;
        };
        matches!(
            lifecycle.task_state(),
            Some(DomainTaskState {
                status: nervix_models::DomainStatus::Stopping,
                ..
            })
        )
    }

    /// Observes what `domain` holds on this node, in motion and held, entity by entity.
    ///
    /// Force-flush obligations are read first, so an obligation seen complete makes everything its
    /// participant did for the flush visible to the reads that follow. The relays' admission
    /// sequences are read next and once more at the end, as the local drain reads them.
    pub(in crate::runtime) fn observe_stopping_domain(
        &self,
        domain: &DomainName,
    ) -> StopDrainStatus {
        let mut flush_obligations = 0_usize;
        for counters in self.inner.node_quiesce_counters.iter() {
            if &counters.key().entity.domain == domain {
                flush_obligations = flush_obligations
                    .checked_add(counters.value().force_flush_obligations())
                    .assured("every obligation is one this node's participants took on");
            }
        }
        let admissions_before = self.domain_relay_admissions(domain);
        let mut view = StopViewEntries::default();
        self.observe_stopping_intake(domain, &mut view);
        for counters in self.inner.node_quiesce_counters.iter() {
            if &counters.key().entity.domain != domain {
                continue;
            }
            let entity = entity_of(&counters.key().entity);
            view.add(
                Some(entity.clone()),
                StopWaitKind::NodeWork,
                count(counters.value().admitted_work()),
            );
            view.add(
                Some(entity.clone()),
                StopWaitKind::RequiredWait,
                count(counters.value().parked_work()),
            );
            view.add(
                Some(entity),
                StopWaitKind::ProcessorHeld,
                count(counters.value().held_rows()),
            );
        }
        for fanout in self.inner.relay_boundary_fanouts.iter() {
            if &fanout.key().domain == domain {
                view.add(
                    Some(entity_of(fanout.key())),
                    StopWaitKind::RelayBatches,
                    count(fanout.value().outstanding_work_len()),
                );
            }
        }
        self.observe_stopping_emitters(domain, &mut view);
        let admissions_after = self.domain_relay_admissions(domain);
        for relay in admissions_after.relays_admitted_since(&admissions_before) {
            view.add(Some(entity_of(&relay)), StopWaitKind::AdmittingRelay, 1);
        }
        StopDrainStatus {
            entries: view.into_entries(),
            flush_obligations: count(flush_obligations),
            motion: admissions_after.total(),
        }
    }

    fn domain_relay_admissions(&self, domain: &DomainName) -> RelayAdmissions {
        let mut admissions = RelayAdmissions::default();
        for fanout in self.inner.relay_boundary_fanouts.iter() {
            if &fanout.key().domain == domain {
                admissions.record(fanout.key().clone(), fanout.value().transit().clone());
            }
        }
        admissions
    }

    /// Ingestors that have not stopped admitting, and generators still producing.
    fn observe_stopping_intake(&self, domain: &DomainName, view: &mut StopViewEntries) {
        for ingestor in self.inner.ingestors.iter() {
            if &ingestor.key().entity.domain != domain {
                continue;
            }
            let stopped_admitting = match self.inner.ingestor_quiescence.get(ingestor.key()) {
                Some(control) => control.is_quiesced(),
                None => false,
            };
            if !stopped_admitting {
                view.add(
                    Some(entity_of(&ingestor.key().entity)),
                    StopWaitKind::AdmittingIngestor,
                    1,
                );
            }
        }
        if let Some(activity) = self.inner.generator_activity_by_domain.get(domain) {
            view.add(
                None,
                StopWaitKind::ActiveGenerator,
                count(activity.load(Ordering::Acquire)),
            );
        }
    }

    /// Each emitter's publish on the wire, and the records it holds that are neither delivered nor
    /// rejected: held while a retry holds them, and in motion while its next flush publishes them.
    ///
    /// A record its connector confirmed leaves the count before the rest of its batch does. The
    /// emitter is still in motion until it finished that batch, so its entry stays until then,
    /// however few records are left to count: no drain sees it at rest before. What a retry holds
    /// is no motion, so a retry that holds no such record has nothing to report.
    fn observe_stopping_emitters(&self, domain: &DomainName, view: &mut StopViewEntries) {
        for waits in self.inner.emitter_confirmation_waits.iter() {
            if &waits.key().entity.domain == domain {
                view.add(
                    Some(entity_of(&waits.key().entity)),
                    StopWaitKind::PublishOnTheWire,
                    count(waits.value().load(Ordering::Acquire)),
                );
            }
        }
        for messages in self.inner.emitter_buffers.iter() {
            if &messages.key().entity.domain != domain {
                continue;
            }
            let retrying = match self.inner.emitter_statuses.get(messages.key()) {
                Some(status) => status
                    .value()
                    .snapshot()
                    .is_some_and(|failure| failure.retry.is_some()),
                None => false,
            };
            let entity = Some(entity_of(&messages.key().entity));
            let held = messages.value().held();
            let undelivered = count(messages.value().undelivered());
            if retrying {
                view.add(entity, StopWaitKind::EmitterRetry, undelivered);
            } else if held != 0 {
                view.list(entity, StopWaitKind::EmitterBuffer, undelivered);
            }
        }
    }

    /// The stop whose ending the coming teardown of `domain` serves: the committed record ended a
    /// stop whose report is still missing. Any other teardown, of a domain that was not stopped by
    /// a stop or whose report is already committed, serves none.
    pub(in crate::runtime) fn stop_teardown(&self, domain: &DomainName) -> Option<StopTeardown> {
        self.inner.domains.get(domain)?.stop_teardown
    }

    /// How the parametrized routes of `domain` end when its execution stops: at once when an enforced
    /// stop tears the domain down, and by finishing what they hold for every other teardown.
    pub(in crate::runtime) fn domain_route_stop(&self, domain: &DomainName) -> RouteStop {
        match self.stop_teardown(domain) {
            Some(teardown) if teardown.enforced => RouteStop::Now,
            Some(_) | None => RouteStop::Finish,
        }
    }

    /// Records what the teardown of every domain whose stop `domains` ended is about to cut, while
    /// the domain's tasks still run: the committed revision that carries the ending also installs
    /// the stopped domain clock, which ends a processor's branch on its own and with it the count
    /// of what the branch held. A completed stop's teardown first lets a publish on the wire run to
    /// its outcome. A domain this node runs no execution of, or whose teardown it already recorded,
    /// needs nothing.
    pub(in crate::runtime) async fn capture_stop_teardowns(
        &self,
        domains: &BTreeMap<DomainName, DomainState>,
    ) {
        for (domain, state) in domains {
            nervix_primitives::task::consume_budget().await;
            let Some(teardown) = StopTeardown::of(state) else {
                continue;
            };
            let running = self
                .inner
                .executions
                .get(domain)
                .is_some_and(|execution| !execution.passive_only);
            if !running {
                continue;
            }
            let recorded = self
                .inner
                .stop_ledgers
                .get(domain)
                .is_some_and(|entry| entry.start_version == teardown.start_version);
            if recorded {
                continue;
            }
            self.begin_stop_ledger(domain, teardown);
            if !teardown.enforced {
                Box::pin(self.finish_publishes_on_the_wire(domain)).await;
            }
            self.record_stop_cuts(domain, teardown);
        }
    }

    /// Records that this node's teardown for the stop that ended `domain` at `start_version` has
    /// begun, so the stop's owner waits for its report.
    pub(in crate::runtime) fn begin_stop_ledger(
        &self,
        domain: &DomainName,
        teardown: StopTeardown,
    ) {
        self.inner.stop_ledgers.insert(
            domain.clone(),
            StopLedgerEntry {
                start_version: teardown.start_version,
                progress: StopLedgerProgress::Begun,
                quiesce: Arc::new(self.engage_domain_quiesce(Some(domain))),
            },
        );
    }

    /// Lets every publish on the wire of `domain`'s emitters run to its outcome. A completed
    /// stop's drain rested with none on the wire, so only an attempt a retry began since then can
    /// be one, and it ends when its destination answers or its own request deadline passes.
    pub(in crate::runtime) async fn finish_publishes_on_the_wire(&self, domain: &DomainName) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut on_the_wire = false;
            for waits in self.inner.emitter_confirmation_waits.iter() {
                if &waits.key().entity.domain == domain
                    && waits.value().load(Ordering::Acquire) != 0
                {
                    on_the_wire = true;
                    break;
                }
            }
            if !on_the_wire {
                return;
            }
            nervix_primitives::expect_lint!(
                nervix::undeclared_timer,
                "Poll until no publish is on the wire. https://app.clickup.com/t/86bd9gqbz",
                sleep(self.cluster_parameters().domain_drain_poll_interval())
            )
            .await;
        }
    }

    /// Records what the teardown of `domain` is about to cut, until the stop's owner collects it.
    pub(in crate::runtime) fn record_stop_cuts(&self, domain: &DomainName, teardown: StopTeardown) {
        let cuts = self.teardown_cuts(domain, teardown);
        // The drain the stop began goes on until its teardown ends, so its units stay held.
        let quiesce = match self.inner.stop_ledgers.get(domain) {
            Some(entry) if entry.start_version == teardown.start_version => {
                Arc::clone(&entry.quiesce)
            }
            _ => Arc::new(self.engage_domain_quiesce(Some(domain))),
        };
        self.inner.stop_ledgers.insert(
            domain.clone(),
            StopLedgerEntry {
                start_version: teardown.start_version,
                progress: StopLedgerProgress::Recorded(cuts),
                quiesce,
            },
        );
    }

    /// What the teardown of `domain` is about to cut: every entry of the domain's view as the
    /// teardown begins, as `teardown` reports it, and every payload an ingestor's quiesce buffer
    /// still retains. Units of one entity count what each holds, so the entity has one count for
    /// each kind.
    pub(in crate::runtime) fn teardown_cuts(
        &self,
        domain: &DomainName,
        teardown: StopTeardown,
    ) -> StopCuts {
        let view = self.observe_stopping_domain(domain);
        let mut cuts = StopCuts::default();
        for entry in &view.entries {
            if let Some(cut) = teardown.cut_of(entry) {
                cuts.add(cut.entity, cut.kind, cut.items);
            }
        }
        for control in self.inner.ingestor_quiescence.iter() {
            if &control.key().entity.domain != domain {
                continue;
            }
            let retained = control.value().counters().buffered_records;
            cuts.add(
                entity_of(&control.key().entity),
                StopCutKind::IngestorPauseBuffer,
                count(retained),
            );
        }
        cuts
    }

    /// Records that the teardown of `domain` for the stop `teardown` serves ended: every task
    /// ended, each emitter finished what its client held and the final snapshot is written.
    pub(in crate::runtime) fn complete_stop_ledger(
        &self,
        domain: &DomainName,
        teardown: StopTeardown,
    ) {
        if let Some(mut entry) = self.inner.stop_ledgers.get_mut(domain)
            && entry.start_version == teardown.start_version
        {
            entry.progress.torn_down();
            // The teardown ended, and with it the drain that held the domain's units.
            entry.quiesce = Arc::new(Vec::new());
        }
    }

    /// What this node's teardown cut for the stop that ended `domain` at `start_version`, once
    /// that teardown ended.
    pub(crate) fn stop_report(&self, domain: &DomainName, start_version: u64) -> StopReportAnswer {
        if let Some(entry) = self.inner.stop_ledgers.get(domain)
            && entry.start_version == start_version
        {
            return match &entry.progress {
                StopLedgerProgress::TornDown(cuts) => StopReportAnswer::Reported(cuts.clone()),
                StopLedgerProgress::Begun | StopLedgerProgress::Recorded(_) => {
                    StopReportAnswer::Pending
                }
            };
        }
        // A node that still runs the domain's execution has not torn it down yet; one that runs
        // none holds no report for that stop.
        let running = self
            .inner
            .executions
            .get(domain)
            .is_some_and(|execution| !execution.passive_only);
        if running {
            StopReportAnswer::Pending
        } else {
            StopReportAnswer::Unknown
        }
    }

    /// Forgets the ledger of `domain`'s earlier stop once the domain starts again.
    pub(in crate::runtime) fn forget_stop_ledger(&self, domain: &DomainName, start_version: u64) {
        self.inner
            .stop_ledgers
            .remove_if(domain, |_, entry| entry.start_version < start_version);
    }

    /// Whether this node's teardown of a stopped `domain` has begun and taken the domain's
    /// execution out of the node, so only the teardown under way still holds the domain's tasks.
    #[cfg(all(test, feature = "testing"))]
    pub(crate) fn stop_teardown_holds_execution(&self, domain: &DomainName) -> bool {
        self.inner.stop_ledgers.contains_key(domain) && !self.inner.executions.contains_key(domain)
    }
}

#[cfg(test)]
#[path = "domain_stop_tests.rs"]
mod tests;
