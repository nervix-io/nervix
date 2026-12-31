//! The node that holds a domain drain question observes its domain's work and drives its flushes.
//!
//! Layer: data plane.
//! - **Owns.** The registrations a held domain question keeps with every owner of the domain's
//!   work on this node, the readings it announces, its demand for another flush, and the wait for
//!   the runtime revision a question names.
//! - **Depends on.** The applied runtime revisions, the domain's work counts, its emitters' and
//!   ingestors' publications and its force-flush coordinator.
//! - **Must not know.** How the coordinator carries the question between nodes, or why it asks.
//!
//! A question registers with every owner before it reads the domain, and reads again whenever one
//! of them announces that work left: a count fell, a relay handed a batch on or a consumer took
//! one, a force flush finished, an ingestor's quiesce changed or a read it had underway ended, an
//! emitter's retry began or ended. An application of a revision that ended, a failed one included,
//! or an emitter task that registered or retired, can bring or retire owners, so the question then
//! registers afresh. A burst of announcements during one read costs one more read, and nothing the
//! question waits for is read on a timer. A node that saves what it holds waits for its domains'
//! owners the same way.
//!
//! A question about a whole domain either stands or settles. A standing question announces each
//! new reading until its coordinator withdraws it, because only the coordinator sees every node's
//! readings, and a node whose part drained still releases the work another node's flush sends it
//! later. A settling question answers with the first reading that settles it. Which results a paused
//! domain's units leave alone while it drains, [`super::domain_rest`] decides.
//!
//! Three questions name graph nodes instead. One asks them to deliver the rows they hold, for a
//! hold elsewhere that waits until an ingestor's records are finished. It stands too, and announces
//! nothing, because its coordinator reads what is left from the ingestor's own node. Another is
//! answered once everything they held as it arrived is finished, and pauses none of them. The third
//! is this node's own: a swap waits until the processors it ends hold nothing any more.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "only observes the local domain's work owners and their flushes"
    ),
    nervix::context(
        lifecycle,
        reason = "a held domain question registers with its domain's retained work owners"
    )
)]

use std::{collections::BTreeSet, convert::Infallible};

use futures_util::stream::FuturesUnordered;
use nervix_interconnect::PausedDrainStep;
use nervix_primitives::sync::futures::Notified;

use super::{
    emitter_buffer::EmitterHeldMessages, entity_gate::DomainDrainStatus,
    force_flush::ForceFlushCompletionObserver, local_drain::LocalDomainDrainStatus,
    relay_channel::RelayAdmissionWait, task_status::TaskStatus, *,
};
use crate::runtime_drain_count::{DrainCount, DrainCountObserver};

mod rehearsal;

/// One emitter's buffered message count paired with its retry status, when registered.
struct EmitterDrainBuffer {
    messages: Arc<EmitterHeldMessages>,
    status: Option<Arc<TaskStatus<EmitterRetryStatus>>>,
}

impl EmitterDrainBuffer {
    fn is_retrying(&self) -> bool {
        match &self.status {
            Some(status) => status
                .snapshot()
                .is_some_and(|failure| failure.retry.is_some()),
            None => false,
        }
    }
}

/// Every owner whose count a domain drain view reads, as this node holds them now.
#[derive(Default)]
struct DomainDrainOwners {
    counters: Vec<Arc<NodeQuiesceCounters>>,
    /// Those of `counters` whose units start results as time passes.
    timed_units: Vec<Arc<NodeQuiesceCounters>>,
    /// Those of `counters` whose WASM guests can keep rows that no other count shows. Only a
    /// question about graph nodes registers with them: a swap's reads how many guests do.
    guest_units: Vec<Arc<NodeQuiesceCounters>>,
    acks: Option<Arc<AckRootTracker>>,
    relays: Vec<RelayBoundaryFanout>,
    generators: Option<Arc<DrainCount>>,
    emitter_messages: Vec<EmitterDrainBuffer>,
    emitter_confirmations: Vec<Arc<DrainCount>>,
    emitter_statuses: Vec<Arc<TaskStatus<EmitterRetryStatus>>>,
    ingestors: Vec<Arc<IngestorQuiesceControl>>,
    flushes: Option<Arc<DomainForceFlush>>,
}

/// Which acknowledgement roots of the domain a view waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum DomainAcknowledgements {
    /// Every root, as a paused domain's drain does.
    Every,
    /// Every root apart from those whose pending shares wait on `REQUIRED WAIT`, as a backup cut
    /// does, like a planned handoff.
    ExceptParked,
    /// Only the roots that resolved and whose acknowledgement is still on its way to its source,
    /// as a stop's view and a node's save do. The work an unresolved root waits for shows with
    /// whatever holds it, in motion or held.
    OnTheirWay,
}

impl DomainAcknowledgements {
    /// The count of `roots` that announces when one of these acknowledgements ends.
    fn count_of(self, roots: &AckRootTracker) -> &DrainCount {
        match self {
            Self::Every => roots.drain_count(false),
            Self::ExceptParked => roots.drain_count(true),
            Self::OnTheirWay => roots.confirmed_count(),
        }
    }
}

/// What a held question asks of its node beside reading: whether it releases the work it waits
/// for with force flushes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum FlushDemand {
    /// While the node holds work of the domain it starts a force-flush generation unless one is
    /// running, and another once work moved since the previous one, so a flush that finds nothing
    /// to move is not repeated until something does.
    WhileHolding,
    /// As [`Self::WhileHolding`], for a stopping domain: starts a force-flush generation only
    /// while the node holds work in motion, ignoring relay batches held for a consumer that takes
    /// nothing now and records held by a retrying emitter, which a stop's flush generation does
    /// not move.
    WhileMoving,
    /// As [`Self::WhileHolding`], while the domain's units rest. The question then also waits for what
    /// a window or a guest collected, whose rows can carry no acknowledgement. So while a participant
    /// that has yet to finish the running generation keeps the next one from starting, those of them
    /// that hold something and owe no flush are asked alone: an emitter whose destination is down
    /// holds up nobody else.
    WhileResting,
    /// The node has every unit the question reaches flush at once, and again once work moved in them
    /// since, whatever its counts hold: the coordinator asks because records are unfinished
    /// somewhere, and a WASM guest can hold one that no count shows. Units that finish their flushes
    /// at different times never wait for each other.
    WhileAsked,
    /// The question starts no generation of its own.
    None,
}

/// What moved in the domain since a flush the question requested. A flush briefly counts as work
/// of its own and moves nothing by itself, so a rise in a count never asks for another one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct DomainMotion {
    relay_batches: usize,
    node_work: usize,
    acknowledgements: usize,
    emitter_messages: usize,
    generators: usize,
    relay_transit: Vec<(u64, u64)>,
    /// How often work entered a buffer of the domain that a force flush releases while a drain
    /// observed it, which only rises: a route's flush buffer, what a processor collects or buffers
    /// for its routes.
    buffered_admissions: u64,
    /// How often an emitter of the domain took messages into its buffer while a drain observed
    /// it, which only rises.
    emitter_admissions: u64,
}

impl DomainMotion {
    /// Whether the node holds any work of the domain a flush could move on.
    pub(in crate::runtime) fn holds_work(&self) -> bool {
        self.relay_batches != 0
            || self.node_work != 0
            || self.acknowledgements != 0
            || self.emitter_messages != 0
            || self.generators != 0
    }

    /// Whether work moved since `before`, the motion a flush was requested at: a further flush can
    /// move something only then. Work that entered a buffer a flush releases since then counts
    /// too, although its arrival can leave every count of work where it was: a batch an ingestor
    /// hands its route moves from what the ingestor counted to what the route counts, through no
    /// relay, and a batch a relay hands a processor or an emitter that already ran the flush stays
    /// in that participant's buffer until another one. Such an arrival counts only while a drain
    /// observes the domain, so `before` has to be a reading of the same registration: a drain that
    /// registers afresh flushes on its first reading while the node holds work.
    pub(in crate::runtime) fn progressed_since(&self, before: &Self) -> bool {
        self.relay_batches != before.relay_batches
            || self.node_work < before.node_work
            || self.acknowledgements < before.acknowledgements
            || self.emitter_messages < before.emitter_messages
            || self.generators < before.generators
            || self.relay_transit != before.relay_transit
            || self.buffered_admissions != before.buffered_admissions
            || self.emitter_admissions != before.emitter_admissions
    }
}

/// Which held work counts as flushable motion when deciding whether a drain starts another
/// force-flush generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MotionScope {
    /// Every relay batch and emitter message the node holds, for paused-domain and backup-cut
    /// drains whose flushes move retrying emitters too.
    AllHeld,
    /// Only work in motion of a stopping domain or node save: excludes relay batches held for a
    /// consumer that takes nothing now and records held by a retrying emitter.
    StoppingInMotion,
}

impl DomainDrainOwners {
    fn motion(
        &self,
        acknowledgements: Option<DomainAcknowledgements>,
        scope: MotionScope,
    ) -> DomainMotion {
        let mut motion = DomainMotion {
            relay_batches: 0,
            node_work: 0,
            acknowledgements: 0,
            emitter_messages: 0,
            generators: 0,
            relay_transit: Vec::with_capacity(self.relays.len()),
            buffered_admissions: 0,
            emitter_admissions: 0,
        };
        for relay in &self.relays {
            let batches = match scope {
                MotionScope::AllHeld => relay.outstanding_work_len(),
                MotionScope::StoppingInMotion => relay.outstanding_work_for_stop().0,
            };
            motion.relay_batches = motion
                .relay_batches
                .checked_add(batches)
                .assured(COUNTS_IN_MEMORY);
            motion.relay_transit.push(relay.transit().drain_progress());
        }
        for counters in &self.counters {
            motion.node_work = motion
                .node_work
                .checked_add(counters.admitted_work())
                .assured(COUNTS_IN_MEMORY);
            motion.buffered_admissions = motion
                .buffered_admissions
                .checked_add(counters.buffered_admissions())
                .assured(ADMISSIONS_WITHIN_A_RUN);
        }
        if let Some(acks) = &self.acks {
            motion.acknowledgements = match acknowledgements {
                Some(DomainAcknowledgements::Every) => acks.outstanding(),
                Some(DomainAcknowledgements::ExceptParked) => {
                    acks.outstanding_for_ownership_handoff()
                }
                // No flush moves an acknowledgement on once it is on its way.
                Some(DomainAcknowledgements::OnTheirWay) | None => 0,
            };
        }
        for emitter in &self.emitter_messages {
            let held = match scope {
                MotionScope::AllHeld => emitter.messages.held(),
                MotionScope::StoppingInMotion if emitter.is_retrying() => 0,
                MotionScope::StoppingInMotion => emitter.messages.held(),
            };
            motion.emitter_messages = motion
                .emitter_messages
                .checked_add(held)
                .assured(COUNTS_IN_MEMORY);
            motion.emitter_admissions = motion
                .emitter_admissions
                .checked_add(emitter.messages.admissions())
                .assured(ADMISSIONS_WITHIN_A_RUN);
        }
        if let Some(generators) = &self.generators {
            motion.generators = generators.load(Ordering::Acquire);
        }
        motion
    }
}

impl DomainDrainOwners {
    /// Has the units that start results as time passes flush what they hold, unless they owe a flush
    /// already or nothing moved since `asked`, the domain's motion when they were asked before. Another
    /// flush can move something on only after motion.
    fn flush_timed_units(
        &self,
        flushes: &DomainForceFlush,
        motion: &DomainMotion,
        asked: &mut Option<DomainMotion>,
    ) {
        if let Some(before) = asked
            && !motion.progressed_since(before)
        {
            return;
        }
        let mut holding = Vec::new();
        for unit in &self.timed_units {
            if unit.admitted_work() != 0 && unit.force_flush_obligations() == 0 {
                holding.push(unit.clone());
            }
        }
        if holding.is_empty() {
            return;
        }
        flushes.request_for_units(&holding);
        *asked = Some(motion.clone());
    }
}

/// What started a run of a drain's read: the drain's registration with the owners of the work it
/// waits for, or an announcement of one of them while the drain stayed registered. An owner counts
/// work entering a buffer a force flush releases only while a drain observes it, so a drain that
/// compares its readings across its flushes starts afresh on a run its registration started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum DrainRun {
    /// The first run since the drain registered, or registered afresh. This node had ended
    /// `applications` applications of a revision when the drain chose whom to register with, so a
    /// later count means that what the node runs can have changed since.
    Registered { applications: u64 },
    /// A run an announcement started while the drain stayed registered.
    Announced,
}

/// The registrations a held wait keeps with every owner of one domain's work, made before it reads
/// them, so work that leaves an owner while the wait reads wakes the next read. Dropping it removes
/// every registration.
struct DomainDrainRegistration<'a> {
    owners: &'a DomainDrainOwners,
    counts: Vec<DrainCountObserver<'a>>,
    consumer_releases: Vec<RelayAdmissionWait<'a, RelayRecordBatch>>,
    flush_completions: Option<ForceFlushCompletionObserver<'a>>,
}

impl DomainDrainOwners {
    /// Registers with every owner, and with the count of the acknowledgement roots
    /// `acknowledgements` names when the reading reads them.
    fn register(
        &self,
        acknowledgements: Option<DomainAcknowledgements>,
    ) -> DomainDrainRegistration<'_> {
        let mut counts = Vec::new();
        for control in &self.ingestors {
            counts.push(control.reads_underway().observe());
        }
        for counters in &self.counters {
            counts.push(counters.admitted_count().observe());
        }
        for unit in &self.guest_units {
            counts.push(unit.unflushed_guest_count().observe());
        }
        if let (Some(acks), Some(acknowledgements)) = (&self.acks, acknowledgements) {
            counts.push(acknowledgements.count_of(acks).observe());
        }
        for relay in &self.relays {
            counts.push(relay.transit().drain_count().observe());
        }
        if let Some(generators) = &self.generators {
            counts.push(generators.observe());
        }
        for emitter in &self.emitter_messages {
            counts.push(emitter.messages.drain_count().observe());
        }
        for confirmations in &self.emitter_confirmations {
            counts.push(confirmations.observe());
        }
        let mut consumer_releases = Vec::new();
        for relay in &self.relays {
            let consumers = relay.consumers();
            consumer_releases.push(consumers.attached_runtime_consumers.observe_releases());
            consumer_releases.push(consumers.detached_runtime_consumers.observe_releases());
        }
        DomainDrainRegistration {
            owners: self,
            counts,
            consumer_releases,
            flush_completions: self
                .flushes
                .as_ref()
                .map(|flushes| flushes.observe_completions()),
        }
    }
}

impl DomainDrainRegistration<'_> {
    /// One notification for each announcement the next wait takes, created now, so an
    /// announcement made after this call wakes it however late it is awaited.
    fn notifications(&self) -> Vec<Notified<'_>> {
        let mut notifications = Vec::new();
        for count in &self.counts {
            notifications.push(count.signal().notified());
        }
        for releases in &self.consumer_releases {
            notifications.push(releases.signal().notified());
        }
        if let Some(completions) = &self.flush_completions {
            notifications.push(completions.signal().notified());
        }
        for control in &self.owners.ingestors {
            notifications.push(control.changed.notified());
        }
        for status in &self.owners.emitter_statuses {
            notifications.push(status.retry_changed());
        }
        notifications
    }

    /// Pairs each notification with its owner's read-modify-write before the reading. A release
    /// that already happened is visible to the reading, or its publisher sees the registration and
    /// wakes the wait.
    fn synchronize(&self) {
        for count in &self.counts {
            count.synchronize();
        }
        for releases in &self.consumer_releases {
            releases.synchronize();
        }
    }
}

/// The bound every count a motion totals relies on.
const COUNTS_IN_MEMORY: &str = "every count totals work items this node already holds in memory";

/// The bound the buffer admissions a motion totals rely on.
const ADMISSIONS_WITHIN_A_RUN: &str = "the buffers of one domain take a billion arrivals a second \
                                       for over five centuries before their admissions reach \
                                       u64::MAX";

/// Whose work in a domain a held question registers with and releases.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) enum DrainReach<'a> {
    /// Everything the node holds of the domain.
    Domain,
    /// What the node holds in these graph nodes, in every unit of them it runs apart from the ones
    /// a planned move holds here. That move's own drain flushes those, and freezes them once they
    /// hold nothing, after which a unit completes no flush until the move ends. A relay stands for
    /// the batches the node holds of it for its consumers.
    GraphNodes(&'a BTreeSet<NodeRef>),
}

impl DrainReach<'_> {
    fn covers(self, node: &NodeRef) -> bool {
        match self {
            Self::Domain => true,
            Self::GraphNodes(nodes) => nodes.contains(node),
        }
    }
}

/// One question a node holds about its domain: whose work it is about, what it reads, when that
/// reading settles it, and whether it releases what it waits for.
pub(in crate::runtime) struct DomainQuestion<'a, Read, Settled> {
    pub(in crate::runtime) domain: &'a DomainName,
    pub(in crate::runtime) reach: DrainReach<'a>,
    /// The acknowledgement count the reading reads, which the question registers with; none for a
    /// reading that reads no acknowledgement count.
    pub(in crate::runtime) acknowledgements: Option<DomainAcknowledgements>,
    pub(in crate::runtime) flush: FlushDemand,
    pub(in crate::runtime) read: Read,
    pub(in crate::runtime) settled: Settled,
}

impl Runtime {
    /// The newest runtime revision this run of the node applied, if it applied any.
    pub(crate) fn latest_applied_runtime_revision(&self) -> Option<u64> {
        self.inner.applied_runtime_revisions.borrow().latest()
    }

    /// Resolves once this run of the node applied every change to `domain` of `revision` or of a
    /// later one.
    pub(crate) async fn wait_until_applied(&self, domain: &DomainName, revision: u64) {
        let mut applied = self.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if applied
                .borrow_and_update()
                .latest_of(domain)
                .is_some_and(|latest| latest >= revision)
            {
                return;
            }
            if applied.changed().await.is_err() {
                // The runtime owns the sender for as long as it lives, and `self` keeps it alive.
                return std::future::pending().await;
            }
        }
    }

    /// Drains this node's part of a paused domain once it applied `revision`, a state that
    /// includes the pause, and announces each new reading to `progress` until the coordinator
    /// withdraws the question. The part drained when no ingestor admits or has rows it took in left
    /// to hand on, no generator produces, no acknowledgement root is unresolved and no emitter holds
    /// a message. While the node holds any work of the domain it pushes the work on with force
    /// flushes, the work that reaches it after its part drained included.
    ///
    /// First it puts the domain's processor units on the course that `step` gives them, once: a
    /// question that did so again later could undo what the next step's question did. The change that
    /// paused the domain ends the state of the units of `ending`. A reorderer among them releases what
    /// it holds, in the order of the key that ends, while the rest of the domain still carries it on.
    pub(crate) async fn drain_paused_domain(
        &self,
        domain: &DomainName,
        revision: u64,
        step: PausedDrainStep,
        ending: &[NodeRef],
        mut progress: impl FnMut(DomainDrainStatus),
    ) -> Infallible {
        self.wait_until_applied(domain, revision).await;
        self.begin_paused_drain_step(domain, revision, step, ending);
        let flush = match step {
            PausedDrainStep::Release => FlushDemand::WhileHolding,
            PausedDrainStep::Rest => FlushDemand::WhileResting,
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            // No reading settles a standing question, so its hold ends only when the coordinator
            // withdraws it.
            self.hold_domain_question(
                DomainQuestion {
                    domain,
                    reach: DrainReach::Domain,
                    acknowledgements: Some(DomainAcknowledgements::Every),
                    flush,
                    read: |runtime: &Self| match step {
                        PausedDrainStep::Release => runtime.domain_drain_status(domain),
                        PausedDrainStep::Rest => runtime.domain_rest_status(domain),
                    },
                    settled: |_: &DomainDrainStatus| false,
                },
                &mut progress,
            )
            .await;
        }
    }

    /// The first step of a backup cut's drain: announces this node's admitted work of the domain
    /// to `progress` until the coordinator withdraws the question, releasing what the node holds
    /// meanwhile.
    pub(crate) async fn drain_domain_for_cut(
        &self,
        domain: &DomainName,
        mut progress: impl FnMut(LocalDomainDrainStatus),
    ) -> Infallible {
        loop {
            nervix_primitives::task::consume_budget().await;
            // No reading settles a standing question, so its hold ends only when the coordinator
            // withdraws it.
            self.hold_domain_question(
                DomainQuestion {
                    domain,
                    reach: DrainReach::Domain,
                    acknowledgements: Some(DomainAcknowledgements::ExceptParked),
                    flush: FlushDemand::WhileHolding,
                    read: |runtime: &Self| runtime.local_domain_drain_status(domain),
                    settled: |_: &LocalDomainDrainStatus| false,
                },
                &mut progress,
            )
            .await;
        }
    }

    /// The second step of a backup cut's drain: starts the force-flush generation that confirms
    /// nothing is still moving, and answers once that generation finished on this node, or as
    /// soon as it holds admitted work again, which the coordinator reads as work that moved.
    pub(crate) async fn confirm_domain_cut_flush(
        &self,
        domain: &DomainName,
        progress: impl FnMut(LocalDomainDrainStatus),
    ) -> LocalDomainDrainStatus {
        self.force_flush_domain(domain);
        self.settle_domain_cut_flushes(domain, progress).await
    }

    /// The last step of a backup cut's drain: answers with this node's view once no force-flush
    /// generation is running on it, at once in the usual case, or as soon as it holds admitted
    /// work again, which the coordinator reads as work that moved.
    pub(crate) async fn settle_domain_cut_flushes(
        &self,
        domain: &DomainName,
        progress: impl FnMut(LocalDomainDrainStatus),
    ) -> LocalDomainDrainStatus {
        self.hold_domain_question(
            DomainQuestion {
                domain,
                reach: DrainReach::Domain,
                acknowledgements: Some(DomainAcknowledgements::ExceptParked),
                flush: FlushDemand::None,
                read: |runtime: &Self| runtime.local_domain_drain_status(domain),
                settled: |status: &LocalDomainDrainStatus| {
                    status.force_flush_obligations == 0 || status.holds_admitted_work()
                },
            },
            progress,
        )
        .await
    }

    /// Delivers the rows `graph_nodes` hold on this node, and those that reach them later, until
    /// the coordinator withdraws the question. The coordinator's hold waits until the records of an
    /// ingestor are finished, and these nodes can hold them.
    ///
    /// Only `graph_nodes` are flushed. Everything else this node runs of the domain keeps its
    /// cadence, and what it is doing holds up no flush of theirs. A unit of them that a planned move
    /// holds on this node is left to that move's own drain, which flushes it.
    pub(crate) async fn deliver_rows_of(
        &self,
        domain: &DomainName,
        graph_nodes: &BTreeSet<NodeRef>,
    ) -> Infallible {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Nothing settles a standing question, so its hold ends only when the coordinator
            // withdraws it.
            self.hold_domain_question(
                DomainQuestion {
                    domain,
                    reach: DrainReach::GraphNodes(graph_nodes),
                    acknowledgements: None,
                    flush: FlushDemand::WhileAsked,
                    read: |_: &Self| (),
                    settled: |(): &()| false,
                },
                |()| {},
            )
            .await;
        }
    }

    /// Reads the domain until `question` settles, registered with every owner of its work so that
    /// work leaving wakes the next read. Dropping the future removes every registration.
    pub(in crate::runtime) async fn hold_domain_question<Status, Read, Settled>(
        &self,
        question: DomainQuestion<'_, Read, Settled>,
        mut progress: impl FnMut(Status),
    ) -> Status
    where
        Status: Clone + PartialEq,
        Read: Fn(&Self) -> Status,
        Settled: Fn(&Status) -> bool,
    {
        let DomainQuestion {
            domain,
            reach,
            acknowledgements,
            flush,
            read,
            settled,
        } = question;
        let mut installed = self.inner.applied_runtime_revisions.subscribe();
        let mut previous = None::<Status>;
        loop {
            nervix_primitives::task::consume_budget().await;
            installed.borrow_and_update();
            // An emitter task registers its status and confirmation counts once it runs, which can
            // follow the revision that started it, so the question registers afresh when one does.
            let mut emitters_changed = std::pin::pin!(self.inner.emitter_registrations.notified());
            let owners = self.domain_drain_owners(domain, reach);
            let registration = owners.register(acknowledgements);
            let mut last_flush = None::<DomainMotion>;
            let mut last_unit_flush = None::<DomainMotion>;
            loop {
                nervix_primitives::task::consume_budget().await;
                let mut changed = registration
                    .notifications()
                    .into_iter()
                    .collect::<FuturesUnordered<_>>();
                registration.synchronize();
                let status = read(self);
                if settled(&status) {
                    return status;
                }
                if flush != FlushDemand::None
                    && let Some(flushes) = &owners.flushes
                {
                    let scope = match flush {
                        FlushDemand::WhileMoving => MotionScope::StoppingInMotion,
                        FlushDemand::WhileHolding
                        | FlushDemand::WhileResting
                        | FlushDemand::WhileAsked
                        | FlushDemand::None => MotionScope::AllHeld,
                    };
                    let motion = owners.motion(acknowledgements, scope);
                    let moved = last_flush
                        .as_ref()
                        .is_none_or(|before| motion.progressed_since(before));
                    let requested = match flush {
                        FlushDemand::WhileHolding | FlushDemand::WhileMoving => {
                            moved && motion.holds_work() && flushes.request_for_drain()
                        }
                        FlushDemand::WhileResting => {
                            let requested =
                                moved && motion.holds_work() && flushes.request_for_drain();
                            if !requested {
                                owners.flush_timed_units(flushes, &motion, &mut last_unit_flush);
                            }
                            requested
                        }
                        FlushDemand::WhileAsked => {
                            if moved {
                                flushes.request_for_units(&owners.counters);
                            }
                            moved
                        }
                        FlushDemand::None => false,
                    };
                    if requested {
                        tracing::trace!(%domain, ?reach, "a domain drain requested a force flush");
                        last_flush = Some(motion);
                    }
                }
                if previous.as_ref() != Some(&status) {
                    progress(status.clone());
                    previous = Some(status);
                }
                nervix_primitives::select! {
                    _ = installed.changed() => break,
                    () = emitters_changed.as_mut() => break,
                    Some(()) = changed.next(), if !changed.is_empty() => {}
                }
            }
        }
    }

    /// Runs `read` over the domains `name_domains` names until it returns a value, registered
    /// before each run with every owner of their work, so work that leaves any of them while `read`
    /// runs wakes the next run. An application of a revision that ended, or an emitter task that
    /// registered or retired, can bring or retire domains and owners, so the wait names its domains
    /// and registers afresh when one does, and tells `read` which runs a registration started.
    /// `read` runs once more for a burst of announcements during a run, and never on a timer.
    pub(in crate::runtime) async fn read_domains_until<Value>(
        &self,
        name_domains: impl Fn(&Self) -> Vec<DomainName>,
        mut read: impl FnMut(&Self, &[DomainName], DrainRun) -> Option<Value>,
    ) -> Value {
        let mut installed = self.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let applications = installed.borrow_and_update().applications();
            let mut emitters_changed = std::pin::pin!(self.inner.emitter_registrations.notified());
            let domains = name_domains(self);
            let mut owners = Vec::with_capacity(domains.len());
            for domain in &domains {
                owners.push(self.domain_drain_owners(domain, DrainReach::Domain));
            }
            let mut registrations = Vec::with_capacity(owners.len());
            for domain_owners in &owners {
                registrations
                    .push(domain_owners.register(Some(DomainAcknowledgements::OnTheirWay)));
            }
            let mut run = DrainRun::Registered { applications };
            loop {
                nervix_primitives::task::consume_budget().await;
                let mut changed = FuturesUnordered::new();
                for registration in &registrations {
                    changed.extend(registration.notifications());
                }
                for registration in &registrations {
                    registration.synchronize();
                }
                if let Some(value) = read(self, &domains, run) {
                    return value;
                }
                run = DrainRun::Announced;
                nervix_primitives::select! {
                    _ = installed.changed() => break,
                    () = emitters_changed.as_mut() => break,
                    Some(()) = changed.next(), if !changed.is_empty() => {}
                }
            }
        }
    }

    /// The work in motion of `domain` this node holds that a stop or save force flush could move
    /// on, which a drain that releases work compares with the motion of its previous flush.
    pub(in crate::runtime) fn domain_motion(&self, domain: &DomainName) -> DomainMotion {
        self.domain_drain_owners(domain, DrainReach::Domain)
            .motion(None, MotionScope::StoppingInMotion)
    }

    /// Requests a force-flush generation of `domain` for a drain unless one is running, and tells
    /// whether this call started one. A domain with no coordinator has no participant to flush.
    pub(in crate::runtime) fn request_drain_flush(&self, domain: &DomainName) -> bool {
        match self.inner.force_flush_by_domain.get(domain) {
            Some(flushes) => flushes.value().request_for_drain(),
            None => false,
        }
    }

    /// Every owner of the work of `domain` within `reach` on this node, as the node holds them now.
    /// The domain's acknowledgement roots and its generators' activity are counted for the whole
    /// domain, so only a question about the whole domain has them.
    fn domain_drain_owners(&self, domain: &DomainName, reach: DrainReach<'_>) -> DomainDrainOwners {
        let (acks, generators) = match reach {
            DrainReach::Domain => (
                self.inner
                    .in_flight_by_domain
                    .get(domain)
                    .map(|acks| acks.value().clone()),
                self.inner
                    .generator_activity_by_domain
                    .get(domain)
                    .map(|generators| generators.value().clone()),
            ),
            DrainReach::GraphNodes(_) => (None, None),
        };
        let covers =
            |entity: &DomainNodeRef| &entity.domain == domain && reach.covers(&entity.node);
        let mut owners = DomainDrainOwners {
            acks,
            generators,
            // A domain without a force-flush coordinator has no participant on this node to flush.
            // A participant creates the coordinator as a revision starts it, and the question then
            // registers afresh.
            flushes: self
                .inner
                .force_flush_by_domain
                .get(domain)
                .map(|flushes| flushes.value().clone()),
            ..DomainDrainOwners::default()
        };
        let moving = match reach {
            DrainReach::Domain => Vec::new(),
            DrainReach::GraphNodes(_) => self.ownership_holds(),
        };
        for counters in self.inner.node_quiesce_counters.iter() {
            let key = counters.key();
            if !covers(&key.entity) {
                continue;
            }
            let unit = NodeUnitRef::new(key.entity.node.clone(), key.unit);
            if moving
                .iter()
                .any(|hold| &hold.domain == domain && hold.targets.contains(&unit))
            {
                continue;
            }
            if key.entity.node.kind.starts_results_in_time() {
                owners.timed_units.push(counters.value().clone());
            }
            if let (DrainReach::GraphNodes(_), ModelKind::WasmProcessor) =
                (reach, key.entity.node.kind)
            {
                owners.guest_units.push(counters.value().clone());
            }
            owners.counters.push(counters.value().clone());
        }
        for fanout in self.inner.relay_boundary_fanouts.iter() {
            if covers(fanout.key()) {
                owners.relays.push(fanout.value().clone());
            }
        }
        for messages in self.inner.emitter_buffers.iter() {
            if covers(&messages.key().entity) {
                let status = self
                    .inner
                    .emitter_statuses
                    .get(messages.key())
                    .map(|entry| entry.value().clone());
                owners.emitter_messages.push(EmitterDrainBuffer {
                    messages: messages.value().clone(),
                    status,
                });
            }
        }
        for confirmations in self.inner.emitter_confirmation_waits.iter() {
            if covers(&confirmations.key().entity) {
                owners
                    .emitter_confirmations
                    .push(confirmations.value().clone());
            }
        }
        for status in self.inner.emitter_statuses.iter() {
            if covers(&status.key().entity) {
                owners.emitter_statuses.push(status.value().clone());
            }
        }
        for control in self.inner.ingestor_quiescence.iter() {
            if covers(&control.key().entity) {
                owners.ingestors.push(control.value().clone());
            }
        }
        owners
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_interconnect::EntityGatePurpose;
    use nervix_models::{CoordinationIdentity, EntityGateTargets, GateOperation};
    use nervix_primitives::sync::watch;

    use super::{
        super::force_flush::{DomainForceFlushCompletion, DomainForceFlushParticipant},
        *,
    };

    /// Waits for the reading the question announces after `seen` readings.
    async fn next_reading(
        readings: &mut watch::Receiver<Vec<LocalDomainDrainStatus>>,
        seen: usize,
    ) -> LocalDomainDrainStatus {
        let announced = readings
            .wait_for(|announced| announced.len() > seen)
            .await
            .assured("the question keeps its announcing sender until it is withdrawn");
        announced[seen].clone()
    }

    /// A backup cut confirms a quiet domain with a generation of its own. A quiet step that also
    /// requested one from a node holding no admitted work would make a participant that took that
    /// generation re-read a parked message's dependency for it, and then again for the
    /// confirmation, so the slow read held the cut twice.
    #[nervix_primitives::test]
    async fn a_quiet_step_requests_no_generation_from_a_node_holding_no_admitted_work() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Junction, named::<ModelName>("wait_for_state")),
        );
        let mut participant = runtime.force_flush_participant(&domain, counters);
        let (announced, mut readings) = watch::channel(Vec::new());
        let asking = runtime.clone();
        let asked = domain.clone();
        let question = nervix_primitives::task::spawn(async move {
            asking
                .drain_domain_for_cut(&asked, |status| {
                    announced.send_modify(|announced| announced.push(status));
                })
                .await
        });

        // The question decides about a flush before it announces the reading it decided on.
        let status = next_reading(&mut readings, 0).await;
        assert!(!status.holds_admitted_work());
        assert_eq!(status.force_flush_obligations, 0);
        assert!(
            participant
                .pending_completion()
                .assured("the participant stays registered while the test holds it")
                .is_none(),
            "a node holding no admitted work requested a force-flush generation"
        );
        question.abort();
    }

    /// A junction of `domain` on one node: its work counts and its registration with the domain's
    /// force flushes.
    struct FlushedJunction {
        node: NodeRef,
        counters: Arc<NodeQuiesceCounters>,
        flushes: DomainForceFlushParticipant,
    }

    impl FlushedJunction {
        fn on(runtime: &Runtime, domain: &DomainName, name: &str) -> Self {
            let node = NodeRef::new(ModelKind::Junction, named::<ModelName>(name));
            let counters = runtime.node_quiesce_counters(domain, node.clone());
            Self {
                flushes: runtime.force_flush_participant(domain, counters.clone()),
                node,
                counters,
            }
        }

        async fn next_flush(&mut self) -> DomainForceFlushCompletion {
            let flush = self.flushes.changed().await;
            flush.assured("the domain's flush coordinator stays open while the test runs")
        }

        fn owes_a_flush(&mut self) -> bool {
            let owed = self.flushes.pending_completion();
            owed.assured("the domain's flush coordinator stays open while the test runs")
                .is_some()
        }
    }

    /// Asks `runtime` to deliver the rows of `graph_nodes` until the returned task is aborted.
    fn deliver(
        runtime: &Runtime,
        domain: &DomainName,
        graph_nodes: &[&NodeRef],
    ) -> nervix_primitives::task::JoinHandle<Infallible> {
        let asking = runtime.clone();
        let asked = domain.clone();
        let graph_nodes = graph_nodes
            .iter()
            .map(|node| (*node).clone())
            .collect::<BTreeSet<_>>();
        nervix_primitives::task::spawn(
            async move { asking.deliver_rows_of(&asked, &graph_nodes).await },
        )
    }

    /// The junction collects a row only once its previous flush ran, so each row would rest there
    /// for as long as the junction collects if the question did not ask for another flush. The
    /// question flushes once although no count shows a row, since a WASM guest can hold one.
    #[nervix_primitives::test]
    async fn a_delivery_question_flushes_named_graph_nodes_for_every_row_that_reaches_them() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let mut collecting = FlushedJunction::on(&runtime, &domain, "collecting");
        let mut beside = FlushedJunction::on(&runtime, &domain, "beside");
        let mut collected = OutputBufferQuiesceGauge::new(collecting.counters.clone());

        let question = deliver(&runtime, &domain, &[&collecting.node]);

        assert!(collecting.next_flush().await.complete());
        for _ in 0..3 {
            collected.add_batch();
            let flush = collecting.next_flush().await;
            collected.remove_batches(1);
            assert!(flush.complete());
        }
        assert!(
            !beside.owes_a_flush(),
            "a graph node the question does not name keeps its cadence"
        );
        question.abort();
    }

    /// A unit a planned move holds freezes once it holds nothing, and a frozen unit completes no
    /// flush until the move ends. The move's own drain flushes it before that.
    #[nervix_primitives::test]
    async fn a_delivery_question_leaves_a_unit_a_planned_move_holds_to_that_moves_drain() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let mut moving = FlushedJunction::on(&runtime, &domain, "moving");
        let mut staying = FlushedJunction::on(&runtime, &domain, "staying");
        let held_for =
            GateOperation::Coordination(CoordinationIdentity::new(named("coordinator"), 1, 1));
        runtime
            .engage_entity_gate_operation(
                &held_for,
                &domain,
                &[],
                &EntityGateTargets::Units(vec![NodeUnitRef::new(
                    moving.node.clone(),
                    Unit::SINGLE,
                )]),
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "a planned move of one of two junctions",
                },
            )
            .await
            .assured("the hold of a unit this node runs engages");
        // Engaging the hold flushes the whole domain once.
        assert!(moving.next_flush().await.complete());
        assert!(staying.next_flush().await.complete());

        let question = deliver(&runtime, &domain, &[&moving.node, &staying.node]);

        assert!(staying.next_flush().await.complete());
        assert!(!moving.owes_a_flush());
        question.abort();
    }

    /// While its node holds admitted work, the quiet step starts one generation, none while that
    /// one runs, and another once the generation finished and work moved since it was requested.
    #[nervix_primitives::test]
    async fn a_quiet_step_requests_a_generation_at_a_time_while_its_node_holds_admitted_work() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Junction, named::<ModelName>("route_orders")),
        );
        let mut participant = runtime.force_flush_participant(&domain, counters.clone());
        counters.admit(2);
        let (announced, mut readings) = watch::channel(Vec::new());
        let asking = runtime.clone();
        let asked = domain.clone();
        let question = nervix_primitives::task::spawn(async move {
            asking
                .drain_domain_for_cut(&asked, |status| {
                    announced.send_modify(|announced| announced.push(status));
                })
                .await
        });

        let first = next_reading(&mut readings, 0).await;
        assert!(first.holds_admitted_work());
        let completion = participant
            .pending_completion()
            .assured("the participant stays registered while the test holds it")
            .assured("a node holding admitted work requested a force-flush generation");

        // Work that moves while the generation runs requests no other.
        counters.withdraw_admitted(1);
        let moved = next_reading(&mut readings, 1).await;
        assert_eq!(moved.node_work_items, 1);
        assert_eq!(moved.force_flush_obligations, 1);
        assert!(
            participant
                .pending_completion()
                .assured("the participant stays registered while the test holds it")
                .is_none(),
            "the quiet step requested another generation while one was in flight"
        );

        // Once the generation finished, the work that moved since its request earns another.
        assert!(completion.complete());
        let finished = next_reading(&mut readings, 2).await;
        assert_eq!(finished.force_flush_obligations, 0);
        let next = participant
            .pending_completion()
            .assured("the participant stays registered while the test holds it");
        assert!(
            next.is_some(),
            "the quiet step requested no generation after work moved"
        );
        counters.withdraw_admitted(1);
        question.abort();
    }

    /// A batch a route takes into its flush buffer after the generation ran earns another one,
    /// although the batch only moved from what its ingestor counted to what its route counts and
    /// left the node's count of work where it was.
    #[nervix_primitives::test]
    async fn a_batch_a_route_takes_after_its_generation_earns_another() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Ingestor, named::<ModelName>("orders_source")),
        );
        let mut participant = runtime.force_flush_participant(&domain, counters.clone());
        // A payload its ingestor is still dispatching.
        let in_hand = NodeQuiesceWorkGuard::begin(counters.clone());
        let mut route = OutputBufferQuiesceGauge::new(counters.clone());
        let (announced, mut readings) = watch::channel(Vec::new());
        let asking = runtime.clone();
        let asked = domain.clone();
        let question = nervix_primitives::task::spawn(async move {
            asking
                .drain_domain_for_cut(&asked, |status| {
                    announced.send_modify(|announced| announced.push(status));
                })
                .await
        });

        let first = next_reading(&mut readings, 0).await;
        assert_eq!(first.node_work_items, 1);
        let completion = participant
            .pending_completion()
            .assured("the participant stays registered while the test holds it")
            .assured("a node holding admitted work requested a force-flush generation");
        // The route held nothing when the generation reached it. The reading after the generation
        // is the one before it, so the question announces none, and whether it reads before or
        // after the payload moves, it compares the motion with the one its generation began at.
        assert!(completion.complete());

        // The payload reaches its route, which counts it before the ingestor stops counting it.
        // The question observes the node's admitted work, so the route counts the arrival and
        // wakes it, and the question requests the generation that releases the batch.
        route.add_batch();
        drop(in_hand);
        let releasing = participant
            .changed()
            .await
            .assured("the participant stays registered while the test holds it");
        assert_eq!(counters.admitted_work(), 1);
        route.remove_batches(1);
        assert!(releasing.complete());
        question.abort();
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests;
