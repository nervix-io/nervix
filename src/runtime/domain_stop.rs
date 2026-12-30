//! A stopping domain's work on this node: the view the leader's stop owner drains by, and the
//! report of what this node's teardown of a stopped domain cut.
//!
//! Layer: data plane.
//!
//! - **Owns.** The classification of a stopping domain's work into work in motion, which its stop
//!   waits for, and held work, which it does not; the steps of its drain a node holds for the stop's
//!   owner; and the cut ledger each teardown of a stop keeps until the stop's owner collects it,
//!   with its announcement of every change.
//! - **Depends on.** The local drain sources (relay admissions, node quiesce counters, ingestor
//!   quiesce controls, generator activity), emitter buffers, publishing and retry state, the
//!   domain's acknowledgement roots, and the committed domain record this node installed.
//! - **Must not know.** Consensus, the stop's requests or deadlines, or how an answer presents
//!   what was cut.
//!
//! A stop waits for work in motion: an ingestor still admitting, a generator still producing, work
//! a node has in hand or queued, collected and route-buffered work a flush releases, batches a
//! relay still delivers, records an emitter's next flush publishes, a publish on the wire, and an
//! acknowledgement on its way to its source. It does not wait for held work, which only a timer or
//! further input could move: messages a `REQUIRED WAIT` retains and records an emitter holds for a
//! retry. An emitter whose domain stops takes in what its relays deliver even while it holds
//! records for a retry, so the records that wait behind a destination that is down come to rest in
//! the emitter too. Every observation reads the domain's relay admission sequences before and after
//! everything else, as the local drain's does, so work that entered a relay while the view read
//! shows as a relay admitting.
//!
//! A record is finished only once its source knows it is. An acknowledgement stays in motion from
//! the moment its root resolves on this node until the root's owner confirmed the outcome: the node
//! that forwarded the row took it, or the transport of the ingestor that read the payload answered
//! for its position. An ingestor whose acknowledgement a stop overtakes never confirms the
//! position, and its transport presents a delivered record again once the domain starts. What an
//! unresolved root waits for shows with whatever holds it, so it is not counted twice.
//!
//! A node holds each step of the stop's drain registered with every owner of the domain's work, as
//! a held domain question is, so it reads its view again only when work left an owner or an owner
//! came or went, and the report it owes answers once its teardown's ledger announces the end.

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

use std::{collections::BTreeMap, convert::Infallible};

use futures_util::stream::FuturesUnordered;
use nervix_interconnect::domain_stop::{
    StopDrainStatus, StopReportAnswer, StopWaitEntry, StopWaitKind,
};
use nervix_models::{StopCut, StopCutKind, StopCuts};

use super::{
    domain_clock::{DomainTaskState, StoppingEmitters},
    domain_drain::{DomainAcknowledgements, DomainQuestion, DrainReach, FlushDemand},
    *,
};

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
    /// What the teardown cuts is recorded while the domain's tasks still run, apart from what a
    /// completed stop's emitters answer as they end. The tasks are still ending: each emitter
    /// finishes what its client holds, and the final snapshot is being written.
    Recorded(StopCuts),
    /// The teardown ended: every task ended and the final snapshot is written. Only now does the
    /// node report what it cut, so a stop answers once every node's teardown ended.
    TornDown(StopCuts),
}

impl StopLedgerProgress {
    /// The progress once the teardown ended, with what the domain's emitters answered they still
    /// held as it ended them. A teardown that recorded nothing reports nothing.
    fn torn_down(&mut self, held_by_emitters: &StopCuts) {
        if let Self::Recorded(cuts) = self {
            let mut cuts = std::mem::take(cuts);
            cuts.extend(held_by_emitters.list());
            *self = Self::TornDown(cuts);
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

    /// Whether an enforced stop ended the domain `state` records, whether or not the stop's report
    /// is committed.
    pub(in crate::runtime) fn was_enforced(state: &DomainState) -> bool {
        match state.stop_ending() {
            Some(ended) => ended.ending.enforced(),
            None => false,
        }
    }

    /// The cut a teardown of this ending reports for one entry of the view it took as it began.
    /// Each state of motion an enforced stop ends is cut under its own name. Work in motion appears
    /// in a completed stop's view only when it moved after its drain rested. It is then cut as the
    /// held work it has become, apart from a relay admitting a batch, which is still in motion as
    /// the teardown reads it and is cut under its own name either way. Held work keeps its own
    /// kind. A count of the whole domain names no entity and is no cut: the records an enforced
    /// stop overtakes the acknowledgement of left their node finished, and their source presents
    /// them again.
    ///
    /// The view says nothing of a completed stop's emitters. They go on until the teardown ends
    /// them, so a destination that returns can still take what the view lists, and each answers for
    /// itself at its end what it still held.
    fn cut_of(self, entry: &StopWaitEntry) -> Option<StopCut> {
        let entity = entry.entity.as_ref()?;
        if !self.enforced && entity.kind == ModelKind::Emitter {
            return None;
        }
        let kind = match entry.kind {
            StopWaitKind::AdmittingIngestor
            | StopWaitKind::ActiveGenerator
            | StopWaitKind::AcknowledgementOnTheWay => return None,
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

    /// What a teardown of this ending cuts of what `view` shows, as the teardown reports it. Units
    /// of one entity count what each holds, so the entity has one count for each kind.
    pub(in crate::runtime) fn cuts_of(self, view: &StopDrainStatus) -> StopCuts {
        let mut cuts = StopCuts::default();
        for entry in &view.entries {
            if let Some(cut) = self.cut_of(entry) {
                cuts.add(cut.entity, cut.kind, cut.items);
            }
        }
        cuts
    }
}

/// How many payloads the pause buffer of each ingestor unit of a domain retains on this node.
#[derive(Debug, Default)]
pub(in crate::runtime) struct RetainedPayloads {
    units: BTreeMap<DomainNodeUnitRef, u64>,
}

impl RetainedPayloads {
    /// Reads every pause buffer `runtime` holds of `domain`. A unit whose buffer ended since an
    /// earlier reading keeps what that reading found.
    pub(in crate::runtime) fn read(&mut self, runtime: &Runtime, domain: &DomainName) {
        for control in runtime.inner.ingestor_quiescence.iter() {
            if &control.key().entity.domain == domain {
                let retained = control.value().counters().buffered_records;
                self.units.insert(control.key().clone(), count(retained));
            }
        }
    }

    /// What a teardown cuts of these payloads, whatever its ending. Units of one ingestor count what
    /// each retains.
    pub(in crate::runtime) fn cuts(&self) -> StopCuts {
        let mut cuts = StopCuts::default();
        for (unit, payloads) in &self.units {
            cuts.add(
                entity_of(&unit.entity),
                StopCutKind::IngestorPauseBuffer,
                *payloads,
            );
        }
        cuts
    }
}

impl Runtime {
    /// Holds the release step of a stop's drain: while this node holds work in motion of `domain`
    /// it releases it with force-flush generations, and it announces each new view to `progress`,
    /// until the stop's owner withdraws the question.
    ///
    /// As a held domain question does, the node starts a generation while it holds work and none
    /// is running, and another only once work moved since it requested the previous one, so a
    /// publish that holds the drain on the wire costs one generation rather than one for each look.
    /// A node that has not applied the stop yet releases nothing and does not announce a domain
    /// whose emitters hold retries as quiet: an emitter that still sees the domain running would
    /// take a flush for an ordinary drain's and retry an unavailable destination inline, and could
    /// not rest when the stop confirms.
    pub(crate) async fn release_stopping_domain(
        &self,
        domain: &DomainName,
        mut progress: impl FnMut(StopDrainStatus),
    ) -> Infallible {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.applied_stop(domain) {
                // No reading settles a standing question, so its hold ends only when the owner
                // withdraws it.
                self.hold_domain_question(
                    DomainQuestion {
                        domain,
                        reach: DrainReach::Domain,
                        acknowledgements: Some(DomainAcknowledgements::OnTheirWay),
                        flush: FlushDemand::WhileMoving,
                        read: |runtime: &Self| runtime.observe_stopping_domain(domain),
                        settled: |_: &StopDrainStatus| false,
                    },
                    &mut progress,
                )
                .await;
            } else {
                self.hold_domain_question(
                    DomainQuestion {
                        domain,
                        reach: DrainReach::Domain,
                        acknowledgements: Some(DomainAcknowledgements::OnTheirWay),
                        flush: FlushDemand::None,
                        read: |runtime: &Self| runtime.observe_unapplied_stopping_domain(domain),
                        settled: |_: &StopDrainStatus| self.applied_stop(domain),
                    },
                    &mut progress,
                )
                .await;
            }
        }
    }

    /// The confirming step of a stop's drain: puts timed processor units (windows and WASM guests)
    /// to rest for the stop that began at `began_at_revision`, rests retrying emitters once this
    /// node has applied the stop, reads this node's view, and starts the force-flush generation
    /// that confirms nothing is still moving when that view is quiet (flushing only newly rested
    /// WASM guests otherwise, since a moving answer starts another release round instead of a
    /// settling step).
    ///
    /// A node that has not applied the stop yet still rests timed processor units (flushing only
    /// newly rested WASM guests) so due results stay in saved state, but leaves emitters untouched
    /// and reports unapplied work — including any retrying emitter — as still in motion until it
    /// applies the stop.
    ///
    /// Putting timed units and emitters to rest comes before reading the view and starting the
    /// generation so any timer turn or retry attempt already begun shows in this view or completes
    /// before the generation finishes, while any later one leaves its work untouched for teardown
    /// or `START`.
    pub(crate) fn confirm_stopping_domain(
        &self,
        domain: &DomainName,
        began_at_revision: u64,
    ) -> StopDrainStatus {
        let guests = self.begin_stopping_rest(domain, began_at_revision);
        if !self.applied_stop(domain) {
            let view = self.observe_unapplied_stopping_domain(domain);
            if !guests.is_empty() {
                self.flush_guests(domain, &guests);
            }
            return view;
        }
        self.note_stopping_emitters(domain, StoppingEmitters::Rest);
        let view = self.observe_stopping_domain(domain);
        if !view.moving() {
            self.force_flush_domain(domain);
        } else if !guests.is_empty() {
            self.flush_guests(domain, &guests);
        }
        view
    }

    /// The settling step of a stop's drain: answers with this node's view once the confirming
    /// generation completed on it, announcing each new view to `progress` meanwhile.
    ///
    /// A participant counts as at work (`NodeWork`) while it handles the confirming generation, so
    /// what is in motion says nothing until `flush_obligations == 0`, as [`LocalSave`] waits for
    /// its confirming generation to finish before judging motion.
    pub(crate) async fn settle_stopping_domain(
        &self,
        domain: &DomainName,
        progress: impl FnMut(StopDrainStatus),
    ) -> StopDrainStatus {
        self.hold_domain_question(
            DomainQuestion {
                domain,
                reach: DrainReach::Domain,
                acknowledgements: Some(DomainAcknowledgements::OnTheirWay),
                flush: FlushDemand::None,
                read: |runtime: &Self| runtime.observe_stopping_domain(domain),
                settled: |view: &StopDrainStatus| view.flush_obligations == 0,
            },
            progress,
        )
        .await
    }

    /// Records whether retrying emitters of `domain` rest on this node. A domain this node does
    /// not hold has no clock to mark.
    pub(in crate::runtime) fn note_stopping_emitters(
        &self,
        domain: &DomainName,
        emitters: StoppingEmitters,
    ) {
        if let Ok(lifecycle) = self.domain_clock_lifecycle(domain) {
            lifecycle.note_stopping_emitters(emitters);
        }
    }

    /// Whether this node has installed `domain` in a non-stopping status (so it has not yet
    /// applied the stop revision).
    fn has_unapplied_domain_state(&self, domain: &DomainName) -> bool {
        let Ok(lifecycle) = self.domain_clock_lifecycle(domain) else {
            return false;
        };
        matches!(
            lifecycle.task_state(),
            Some(DomainTaskState {
                status: nervix_models::DomainStatus::Running | nervix_models::DomainStatus::Paused,
                ..
            })
        )
    }

    /// Observes `domain` before this node has applied its stop. A node with no intake and no work
    /// still reports at rest, whereas one whose emitters hold records for retry while the node
    /// still runs a non-stopping status cannot be declared at rest until it applies the stop and
    /// rests those emitters at confirmation.
    fn observe_unapplied_stopping_domain(&self, domain: &DomainName) -> StopDrainStatus {
        let mut view = self.observe_stopping_domain(domain);
        let holds_retry = view
            .entries
            .iter()
            .any(|entry| entry.kind == StopWaitKind::EmitterRetry);
        if holds_retry && self.has_unapplied_domain_state(domain) && !view.moving() {
            view.entries.push(StopWaitEntry {
                entity: None,
                kind: StopWaitKind::NodeWork,
                items: 1,
            });
        }
        view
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
    /// sequences are read next and once more after the rest, as the local drain reads them. The
    /// intake is read before the nodes' admitted work, so the view counts everything that an
    /// ingestor it finds quiesced let in and still holds. The relays are read before that work too,
    /// because a node counts a batch before it takes the batch from its relay: a batch the relay no
    /// longer holds is in the node's count, and one the node takes between the two reads counts at
    /// both. The acknowledgement roots are read last, because whoever holds a row answers for it
    /// before it lets go of its count: a root that resolved as the last work this view found gone
    /// ended shows as confirming, or in the motion.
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
        for fanout in self.inner.relay_boundary_fanouts.iter() {
            if &fanout.key().domain == domain {
                let (in_motion, held) = fanout.value().outstanding_work_for_stop();
                view.add(
                    Some(entity_of(fanout.key())),
                    StopWaitKind::RelayBatches,
                    count(in_motion),
                );
                view.add(
                    Some(entity_of(fanout.key())),
                    StopWaitKind::RelayBatchesHeld,
                    count(held),
                );
            }
        }
        for counters in self.inner.node_quiesce_counters.iter() {
            if &counters.key().entity.domain != domain {
                continue;
            }
            let entity = entity_of(&counters.key().entity);
            view.add(
                Some(entity.clone()),
                StopWaitKind::NodeWork,
                count(counters.value().admitted_work_after_quiesce()),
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
        self.observe_stopping_emitters(domain, &mut view);
        let admissions_after = self.domain_relay_admissions(domain);
        for relay in admissions_after.relays_admitted_since(&admissions_before) {
            view.add(Some(entity_of(&relay)), StopWaitKind::AdmittingRelay, 1);
        }
        let acknowledgements = self.domain_confirmations(domain);
        view.add(
            None,
            StopWaitKind::AcknowledgementOnTheWay,
            acknowledgements.confirming,
        );
        StopDrainStatus {
            entries: view.into_entries(),
            flush_obligations: count(flush_obligations),
            motion: nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "the motion is a movement witness compared only for equality, so it wraps",
                admissions_after
                    .total()
                    .wrapping_add(acknowledgements.resolved)
            ),
        }
    }

    /// The acknowledgements of `domain` that set out from this node, and those of them still on
    /// their way. A domain that never had a root here has none.
    fn domain_confirmations(&self, domain: &DomainName) -> AckConfirmationReading {
        match self.inner.in_flight_by_domain.get(domain) {
            Some(roots) => roots.value().confirmations(),
            None => AckConfirmationReading::default(),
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
            if !self.ingestor_has_stopped_admitting(ingestor.key()) {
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

    /// Whether an enforced stop ended `domain`, which stays stopped. Such a stop leaves the last
    /// copy of every branch state as it was.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a branch reads how the stop of its domain ended once, as the branch ends"
        )
    )]
    pub(in crate::runtime) fn stop_was_enforced(&self, domain: &DomainName) -> bool {
        match self.inner.domains.get(domain) {
            Some(state) => state.stop_enforced,
            None => false,
        }
    }

    /// How the parametrized routes of `domain` end when its execution stops: at once when an enforced
    /// stop tears the domain down, and by finishing what they hold for every other teardown.
    pub(in crate::runtime) fn domain_route_stop(&self, domain: &DomainName) -> RouteStop {
        match self.stop_teardown(domain) {
            Some(teardown) if teardown.enforced => RouteStop::Now,
            Some(_) | None => RouteStop::FinishWithDomain,
        }
    }

    /// Records what the teardown of every domain whose stop `domains` ended is about to cut, while
    /// the domain's tasks still run: the committed revision that carries the ending also installs
    /// the stopped domain clock, which ends a processor's branch on its own and with it the count
    /// of what the branch held. A completed stop's teardown first lets a publish on the wire run to
    /// its outcome, and asks the domain's emitters only as it ends them what they still held. A
    /// domain this node runs no execution of, or whose teardown it already recorded, needs nothing.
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
            if !teardown.enforced
                && let Some(execution) = self.inner.executions.get(domain)
            {
                // The list below leaves the emitters out, so from here on each keeps what fails,
                // and reingestors stop resuming parked `REQUIRED WAIT` batches before the list
                // reads their parked counts.
                execution.keep_emitter_failures();
                execution.freeze_reingestor_required_waits();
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
        self.inner.stop_ledgers_changed.notify_waiters();
    }

    /// Lets every publish on the wire of `domain`'s emitters run to its outcome. A completed
    /// stop's drain rested with none on the wire, so only an attempt a retry began since then can
    /// be one, and it ends when its destination answers or its own request deadline passes.
    ///
    /// The wait registers with each emitter's count of publishes on the wire before it reads them,
    /// so the last one ending between the read and the wait still ends the wait, and registers
    /// afresh when an emitter task registers or retires its counts.
    pub(in crate::runtime) async fn finish_publishes_on_the_wire(&self, domain: &DomainName) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut emitters_changed = std::pin::pin!(self.inner.emitter_registrations.notified());
            let mut waits = Vec::new();
            for confirmations in self.inner.emitter_confirmation_waits.iter() {
                if &confirmations.key().entity.domain == domain {
                    waits.push(confirmations.value().clone());
                }
            }
            let mut observers = Vec::with_capacity(waits.len());
            for confirmations in &waits {
                observers.push(confirmations.observe());
            }
            let mut ended = FuturesUnordered::new();
            for observer in &observers {
                ended.push(observer.signal().notified());
            }
            for observer in &observers {
                observer.synchronize();
            }
            let mut on_the_wire = false;
            for confirmations in &waits {
                if confirmations.load(Ordering::Acquire) != 0 {
                    on_the_wire = true;
                    break;
                }
            }
            if !on_the_wire {
                return;
            }
            nervix_primitives::select! {
                () = emitters_changed.as_mut() => {}
                Some(()) = ended.next(), if !ended.is_empty() => {}
            }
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
        self.inner.stop_ledgers_changed.notify_waiters();
    }

    /// What the teardown of `domain` is about to cut of what the domain holds as it begins. What a
    /// completed stop's emitters hold is not part of it: each answers for itself as the teardown
    /// ends it.
    pub(in crate::runtime) fn teardown_cuts(
        &self,
        domain: &DomainName,
        teardown: StopTeardown,
    ) -> StopCuts {
        let view = self.observe_stopping_domain(domain);
        let mut retained = RetainedPayloads::default();
        retained.read(self, domain);
        let mut cuts = teardown.cuts_of(&view);
        cuts.extend(retained.cuts().list());
        cuts
    }

    /// Records that the teardown of `domain` for the stop `teardown` serves ended: every task
    /// ended, each emitter finished what its client held and the final snapshot is written.
    /// `held_by_emitters` is what the emitters the teardown asked still held at their end.
    pub(in crate::runtime) fn complete_stop_ledger(
        &self,
        domain: &DomainName,
        teardown: StopTeardown,
        held_by_emitters: &StopCuts,
    ) {
        if let Some(mut entry) = self.inner.stop_ledgers.get_mut(domain)
            && entry.start_version == teardown.start_version
        {
            entry.progress.torn_down(held_by_emitters);
            // The teardown ended, and with it the drain that held the domain's units.
            entry.quiesce = Arc::new(Vec::new());
        }
        self.inner.stop_ledgers_changed.notify_waiters();
    }

    /// What this node's teardown cut for the stop that ended `domain` at `start_version`, answered
    /// once that teardown ended. The wait registers for the ledger's changes and for the revisions
    /// this node applies, which install or remove the domain's execution, before it reads, so the
    /// teardown ending between the read and the wait still ends the wait.
    pub(crate) async fn stop_report_once_torn_down(
        &self,
        domain: &DomainName,
        start_version: u64,
    ) -> StopReportAnswer {
        let mut installed = self.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            installed.borrow_and_update();
            let ledger_changed = self.inner.stop_ledgers_changed.notified();
            if let Some(answer) = self.stop_report(domain, start_version) {
                return answer;
            }
            nervix_primitives::select! {
                changed = installed.changed() => if changed.is_err() {
                    // The runtime owns the sender for as long as it lives, and `self` keeps it
                    // alive.
                    return std::future::pending().await;
                },
                () = ledger_changed => {}
            }
        }
    }

    /// What this node's teardown cut for the stop that ended `domain` at `start_version`, once
    /// that teardown ended, and nothing while it has not.
    pub(crate) fn stop_report(
        &self,
        domain: &DomainName,
        start_version: u64,
    ) -> Option<StopReportAnswer> {
        if let Some(entry) = self.inner.stop_ledgers.get(domain)
            && entry.start_version == start_version
        {
            return match &entry.progress {
                StopLedgerProgress::TornDown(cuts) => {
                    Some(StopReportAnswer::Reported(cuts.clone()))
                }
                StopLedgerProgress::Begun | StopLedgerProgress::Recorded(_) => None,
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
            None
        } else {
            Some(StopReportAnswer::Unknown)
        }
    }

    /// Forgets the ledger of `domain`'s earlier stop once the domain starts again.
    pub(in crate::runtime) fn forget_stop_ledger(&self, domain: &DomainName, start_version: u64) {
        let forgotten = self
            .inner
            .stop_ledgers
            .remove_if(domain, |_, entry| entry.start_version < start_version);
        if forgotten.is_some() {
            self.inner.stop_ledgers_changed.notify_waiters();
        }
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

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test helper remains outside product execution")
)]
pub(crate) struct ShuttleStoppingEmitter {
    clock: DomainClock,
    participant: force_flush::DomainForceFlushParticipant,
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test helper remains outside product execution")
)]
impl ShuttleStoppingEmitter {
    /// Installs `DomainStatus::Stopping` on `domain` and registers a force-flush participant for
    /// `emitter` so cross-module Shuttle checks exercise the production emitter-rest and flush
    /// synchronization.
    pub(crate) fn install(runtime: &Runtime, domain: &DomainName, emitter: NodeRef) -> Self {
        crate::runtime::install_test_domain_status(
            runtime,
            domain,
            nervix_models::DomainStatus::Stopping,
        );
        let clock = runtime
            .domain_clock_lifecycle(domain)
            .assured("the stopping domain owns its clock lifecycle")
            .bind()
            .assured("a stopping domain's clock can be bound");
        let counters = runtime.node_quiesce_counters(domain, emitter);
        let participant = runtime.force_flush_participant(domain, counters);
        Self { clock, participant }
    }

    pub(crate) fn emitters_rest(&self) -> bool {
        self.clock.emitters_rest()
    }

    pub(crate) async fn handle_next_flush(&mut self) -> bool {
        let Ok(flush) = self.participant.changed().await else {
            return false;
        };
        flush.complete();
        true
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests;
