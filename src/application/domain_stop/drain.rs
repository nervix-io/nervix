//! Draining one stopping domain, acting on its requests' clauses, and collecting its report.
//!
//! Layer: control plane.
//! - **Owns.** The steps of a stop's drain across the cluster, the decision that its work in
//!   motion rests, when each request's clause acts, what a write consensus refused waits for, and
//!   the collection of every node's report.
//! - **Depends on.** The committed stopping record, committed licensing time, the drain exchange's
//!   stop questions, consensus write progress, the live set and the domain's schedule.
//! - **Must not know.** How a node classifies or tears down its work.
//!
//! A round asks every node that can hold the domain's work, all at once, three questions in turn.
//! The first stands: each node releases the work in motion it holds with force-flush generations
//! and announces each new view, until every node's newest view shows none. The second confirms:
//! every node reads its view, starts the generation that confirms nothing is still moving, and
//! answers with that view: read later, it would take a participant at work on the generation for
//! work that moved. The third settles: each node answers once that generation completed on it, or as soon as
//! it holds work in motion again. The drain rests only when every node's settled view is quiet with
//! every obligation complete and no relay of any node admitted a batch, and no acknowledgement set
//! out from any node, between its confirming view and its settled one. A node that has not applied
//! the stop yet starts no generation and announces its view alone, in which each of its ingestors
//! that still admits holds the drain open. Held work never holds the drain open: the stop does not
//! wait for it, and its teardown cuts it.
//!
//! An acknowledgement that crosses to the node its record came from is in the sender's view until
//! the other node queued it, and in the other node's view once that node applied it. Each node
//! therefore settles only after it applied what had reached it, and it is asked to settle only
//! after every node confirmed: whatever set out before a node's confirming view shows at the node
//! it went to, and whatever set out later changed the motion of the node it left.
//!
//! Nothing here waits on a timer but a clause's own instant. A commit that changes neither the
//! stop's record nor the licensing time its licensing request runs against wakes nothing, and a
//! write consensus refused is proposed again only once its cause can have cleared.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use nervix_consensus::{
    ConsensusError, PlacementProposalBlock, PlacementProposalProgress, RaftTopologyWatcher,
};
use nervix_interconnect::domain_stop::{
    StopDrainRequest, StopDrainStatus, StopDrainStep, StopReportAnswer, StopReportRequest,
};
use nervix_models::{
    ClusterNodeName, CommandExecutionReference, DomainName, DomainStatus, DomainStop,
    DomainStopReport, DomainStopping, NodeStopReport, StopEnding, StopRequestId, Timestamp,
};
use nervix_primitives::{sync::watch, time::sleep};
use thiserror::Error;

use super::{NodeStopWaits, StopWaits};
use crate::application::{
    backup::cut_reach::CutReach,
    domain_clock::current_timestamp,
    entity_gate::{AskAgain, DrainAskError, UnansweredDrain},
    session_service::SessionServiceImpl,
};

#[derive(Debug, Error)]
enum StopDrainError {
    #[error("the stop of domain '{domain}' could not withdraw a request whose CANCEL acted")]
    Withdraw { domain: DomainName },
    #[error("the stop of domain '{domain}' could not commit its ending")]
    End { domain: DomainName },
    #[error("the stop of domain '{domain}' could not commit what its teardown cut")]
    Report { domain: DomainName },
}

/// What a stop's owner acts on: the domain's committed status, stop and start version, and the
/// licensing time its licensing request runs against, read only while the stop holds one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StopRecord {
    status: Option<DomainStatus>,
    stop: Option<DomainStop>,
    start_version: Option<u64>,
    licensing_time: Option<Timestamp>,
}

impl StopRecord {
    /// The domain's stopping record, while it is still the stop that began at `began_at_revision`.
    fn stopping(&self, began_at_revision: u64) -> Option<&DomainStopping> {
        match &self.stop {
            Some(DomainStop::Stopping(stopping))
                if stopping.began_at_revision == began_at_revision =>
            {
                Some(stopping)
            }
            Some(DomainStop::Stopping(_) | DomainStop::Ended(_)) | None => None,
        }
    }

    /// Whether the record still owes the report of the stop that ended the domain at
    /// `start_version`: the domain is still stopped by that stop, and its report is missing.
    fn owes_report(&self, start_version: u64) -> bool {
        let unreported = matches!(
            &self.stop,
            Some(DomainStop::Ended(ending)) if ending.report.is_none()
        );
        unreported
            && self.status == Some(DomainStatus::Stopped)
            && self.start_version == Some(start_version)
    }
}

/// Follows the committed record a stop's owner acts on. A commit that does not change it, one
/// about any other domain included, wakes nothing.
struct StopRecordWatch<'a> {
    service: &'a SessionServiceImpl,
    domain: &'a DomainName,
    applied: watch::Receiver<u64>,
    seen: StopRecord,
}

impl<'a> StopRecordWatch<'a> {
    async fn new(service: &'a SessionServiceImpl, domain: &'a DomainName) -> Self {
        let applied = service.inner.consensus.observer().subscribe_applied();
        let mut watch = Self {
            service,
            domain,
            applied,
            seen: StopRecord {
                status: None,
                stop: None,
                start_version: None,
                licensing_time: None,
            },
        };
        watch.read().await;
        watch
    }

    /// Reads the record now. A change committed after the read wakes [`Self::changed`].
    async fn read(&mut self) -> &StopRecord {
        self.applied.borrow_and_update();
        self.seen = self.current().await;
        &self.seen
    }

    async fn current(&self) -> StopRecord {
        let mut record = StopRecord {
            status: None,
            stop: None,
            start_version: None,
            licensing_time: None,
        };
        if let Some(state) = self
            .service
            .inner
            .consensus
            .current_domain(self.domain)
            .await
        {
            record.status = Some(state.status);
            record.stop = state.stop;
            record.start_version = Some(state.start_version);
        }
        record.licensing_time = match &record.stop {
            Some(DomainStop::Stopping(stopping)) if stopping.licensing_enforcement().is_some() => {
                self.service.committed_licensing_time()
            }
            Some(DomainStop::Stopping(_) | DomainStop::Ended(_)) | None => None,
        };
        record
    }

    /// Waits until the record differs from the one last read. `false` once this node stops
    /// applying committed state. The caller reads the record again, so a wait dropped part way
    /// loses nothing.
    async fn changed(&mut self) -> bool {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.applied.changed().await.is_err() {
                return false;
            }
            if self.current().await != self.seen {
                return true;
            }
        }
    }
}

/// What a write of a stop's owner that consensus refused waits for before it is proposed again: the
/// release of the refusal's block (a quorum that confirms this node's lease, or room in the log),
/// a change of the stop's record, or a change of leadership, whose loss also retires the owner.
/// `false` once consensus stops, so nothing can be proposed again in this run.
async fn refusal_cleared(
    refusal: &Report<StopDrainError>,
    proposals: &mut PlacementProposalProgress,
    record: &mut StopRecordWatch<'_>,
    topology: &mut RaftTopologyWatcher,
) -> bool {
    let block = refusal
        .downcast_ref::<ConsensusError>()
        .and_then(PlacementProposalBlock::for_error);
    nervix_primitives::select! {
        cleared = async {
            match block {
                Some(block) => proposals.changed(block).await,
                None => std::future::pending::<bool>().await,
            }
        } => cleared,
        changed = record.changed() => changed,
        changed = topology.changed() => changed,
    }
}

/// What the owner knows of one node's part of a step of a stop's drain.
#[derive(Debug, Clone)]
enum StopPart {
    /// Asked, with no view announced yet.
    Awaited,
    /// The node's newest view.
    Read(StopDrainStatus),
    /// The node's question ended without an answer; the node is asked again once it can answer.
    Unanswered,
}

impl StopPart {
    fn quiet(&self) -> bool {
        match self {
            Self::Read(view) => !view.moving(),
            Self::Awaited | Self::Unanswered => false,
        }
    }
}

/// Every asked node's part of the step a stop's owner asks now.
#[derive(Debug, Clone, Default)]
struct StopParts {
    nodes: BTreeMap<ClusterNodeName, StopPart>,
}

impl StopParts {
    fn quiet(&self) -> bool {
        self.nodes.values().all(StopPart::quiet)
    }

    /// What the stop waits for on each asked node: its newest view, or that it did not answer. A
    /// node asked again keeps what `previous` showed for it until it answers, so asking it never
    /// shows it as unanswered.
    fn waits(&self, previous: Option<&StopWaits>) -> StopWaits {
        let mut waits = StopWaits::default();
        for (node, part) in &self.nodes {
            let shown = match previous {
                Some(previous) => previous.nodes.get(node),
                None => None,
            };
            let node_waits = match (part, shown) {
                (StopPart::Read(view), _) => NodeStopWaits::Observed(view.entries.clone()),
                (StopPart::Awaited, Some(shown)) => shown.clone(),
                (StopPart::Awaited, None) | (StopPart::Unanswered, _) => NodeStopWaits::Unanswered,
            };
            waits.nodes.insert(node.clone(), node_waits);
        }
        waits
    }

    /// Records `part` for `node` while the step still asks it, and tells whether that changed
    /// anything.
    fn record(&mut self, node: &ClusterNodeName, part: StopPart) -> bool {
        match self.nodes.get_mut(node) {
            Some(current) => {
                *current = part;
                true
            }
            None => false,
        }
    }
}

/// The parts of the step a stop's owner asks now, which the status of the stopping domain shows
/// as each changes.
struct StepParts<'a> {
    service: &'a SessionServiceImpl,
    domain: &'a DomainName,
    parts: watch::Sender<StopParts>,
}

impl<'a> StepParts<'a> {
    fn new(
        service: &'a SessionServiceImpl,
        domain: &'a DomainName,
        nodes: &BTreeSet<ClusterNodeName>,
    ) -> Self {
        let mut parts = StopParts::default();
        for node in nodes {
            parts.nodes.insert(node.clone(), StopPart::Awaited);
        }
        let step = Self {
            service,
            domain,
            parts: watch::Sender::new(parts),
        };
        step.publish();
        step
    }

    fn update(&self, change: impl FnOnce(&mut StopParts) -> bool) {
        if self.parts.send_if_modified(change) {
            self.publish();
        }
    }

    fn publish(&self) {
        let stops = &self.service.inner.domain_stops;
        let previous = stops.waits(self.domain);
        let waits = self.parts.borrow().waits(previous.as_ref());
        if previous.as_ref() != Some(&waits) {
            stops.record_waits(self.domain, waits);
        }
    }
}

/// One node's answer to a step of a stop's drain.
struct StopStepAnswer {
    node: ClusterNodeName,
    run: Option<u64>,
    answer: Result<StopDrainStatus, UnansweredDrain>,
}

/// What a step whose every node answers found.
enum StepOutcome {
    /// Every node answered with its view.
    Answered(BTreeMap<ClusterNodeName, StopDrainStatus>),
    /// A node answered holding work in motion, or a node's question ended without an answer: the
    /// round starts again.
    Moved,
}

/// Whether a round rests: the same nodes answered both steps, and each rests in its settled view
/// since its confirming one.
fn rested(
    confirming: &BTreeMap<ClusterNodeName, StopDrainStatus>,
    settled: &BTreeMap<ClusterNodeName, StopDrainStatus>,
) -> bool {
    if confirming.len() != settled.len() {
        return false;
    }
    for (node, view) in settled {
        let Some(confirmed) = confirming.get(node) else {
            return false;
        };
        if !view.rests_since(confirmed) {
            return false;
        }
    }
    true
}

impl SessionServiceImpl {
    /// The nodes a stop asks: every node the cluster reports live, this leader, and every node the
    /// schedule assigns the domain's work to, so a scheduled node that stops answering holds the
    /// stop open instead of leaving its work unobserved.
    async fn stop_nodes(&self, domain: &DomainName) -> BTreeSet<ClusterNodeName> {
        let schedule = self.inner.consensus.current_schedule().await;
        let reach = CutReach::of(schedule.domain(domain));
        let mut nodes = self.cut_live_nodes().await;
        nodes.extend(reach.executors().cloned());
        nodes
    }

    /// Asks `node`, once `ask_again` allows, the `step` of `domain`'s stop drain that began at
    /// `began_at_revision`, and records each view it announces in `parts`.
    fn ask_stop_step<'a>(
        &'a self,
        node: ClusterNodeName,
        domain: &'a DomainName,
        began_at_revision: u64,
        step: StopDrainStep,
        parts: &'a StepParts<'a>,
        ask_again: AskAgain,
    ) -> BoxFuture<'a, StopStepAnswer> {
        Box::pin(async move {
            ask_again.wait(&self.inner.interconnect, &node).await;
            parts.update(|parts| parts.record(&node, StopPart::Awaited));
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .fault_injection()
                .record_stop_question(domain);
            let announce = |view: StopDrainStatus| {
                parts.update(|parts| parts.record(&node, StopPart::Read(view)));
            };
            if &node == self.inner.consensus.local_node_id() {
                #[cfg(feature = "testing")]
                self.inner
                    .runtime
                    .fault_injection()
                    .pause_domain_question_if_armed(
                        &node,
                        domain,
                        crate::fault_injection::HeldDomainQuestion::StopDrain(step),
                    )
                    .await;
                let answer = self
                    .answer_stop_drain(&node, domain, began_at_revision, step, announce)
                    .await
                    .map_err(|failure| UnansweredDrain {
                        report: Report::new(DrainAskError::Refused {
                            node: node.clone(),
                            failure,
                        }),
                        ask_again: AskAgain::AfterRunEnds(None),
                    });
                return StopStepAnswer {
                    node,
                    run: None,
                    answer,
                };
            }
            let asked = self
                .ask_peer_drain(
                    &node,
                    |coordination| StopDrainRequest {
                        coordination,
                        domain: domain.clone(),
                        began_at_revision,
                        step,
                    },
                    announce,
                )
                .await;
            StopStepAnswer {
                node,
                run: asked.run,
                answer: asked.answer,
            }
        })
    }

    /// Drains `domain`'s stop that began at `began_at_revision` in rounds until one rests. Only
    /// its caller ends it early.
    async fn drain_until_rest(&self, domain: &DomainName, began_at_revision: u64) {
        let mut ask_again = BTreeMap::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            self.release_stopping_work(domain, began_at_revision, &mut ask_again)
                .await;
            let StepOutcome::Answered(confirming) = self
                .answered_stop_step(
                    domain,
                    began_at_revision,
                    StopDrainStep::Confirm,
                    &mut ask_again,
                )
                .await
            else {
                continue;
            };
            let StepOutcome::Answered(settled) = self
                .answered_stop_step(
                    domain,
                    began_at_revision,
                    StopDrainStep::Settle,
                    &mut ask_again,
                )
                .await
            else {
                continue;
            };
            if rested(&confirming, &settled) {
                return;
            }
        }
    }

    /// The release step of a round: each node holds a standing question, releasing the work in
    /// motion it holds and announcing each new view, until every asked node's newest view is
    /// quiet. The step follows the live set as it changes: a node it reaches anew is asked, and
    /// one it no longer reaches, a node that left and holds none of the domain's work, drops out.
    /// A node whose question ends without an answer is asked again once it can answer.
    async fn release_stopping_work(
        &self,
        domain: &DomainName,
        began_at_revision: u64,
        ask_again: &mut BTreeMap<ClusterNodeName, AskAgain>,
    ) {
        let mut live = self.inner.cluster.subscribe_state_changes().await;
        let mut asked = self.stop_nodes(domain).await;
        let parts = StepParts::new(self, domain, &asked);
        let mut observed = parts.parts.subscribe();
        let mut pending = asked.clone();
        let mut questions = FuturesUnordered::new();
        for node in &asked {
            let after = ask_again.remove(node).unwrap_or(AskAgain::Now);
            questions.push(self.ask_stop_step(
                node.clone(),
                domain,
                began_at_revision,
                StopDrainStep::Release,
                &parts,
                after,
            ));
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            if observed.borrow_and_update().quiet() {
                return;
            }
            nervix_primitives::select! {
                biased;
                Some(StopStepAnswer { node, run, answer }) = questions.next(),
                    if !questions.is_empty() =>
                {
                    pending.remove(&node);
                    if !asked.contains(&node) {
                        continue;
                    }
                    let ended = match answer {
                        // A node never answers the standing step.
                        Ok(_) => UnansweredDrain::answered_standing(&node, run),
                        Err(ended) => ended,
                    };
                    tracing::debug!(
                        domain = domain.as_str(), %node,
                        error = %format_args!("{:#}", ended.report),
                        "a stop's drain question ended without an answer"
                    );
                    parts.update(|parts| parts.record(&node, StopPart::Unanswered));
                    pending.insert(node.clone());
                    questions.push(self.ask_stop_step(
                        node,
                        domain,
                        began_at_revision,
                        StopDrainStep::Release,
                        &parts,
                        ended.ask_again,
                    ));
                }
                () = live.wait_for_change_or_next_unavailability() => {
                    let reached = self.stop_nodes(domain).await;
                    for node in reached.difference(&asked) {
                        parts.parts.send_modify(|parts| {
                            parts.nodes.insert(node.clone(), StopPart::Awaited);
                        });
                        if pending.insert(node.clone()) {
                            questions.push(self.ask_stop_step(
                                node.clone(),
                                domain,
                                began_at_revision,
                                StopDrainStep::Release,
                                &parts,
                                AskAgain::Now,
                            ));
                        }
                    }
                    for node in asked.difference(&reached) {
                        parts.parts.send_modify(|parts| {
                            parts.nodes.remove(node);
                        });
                    }
                    parts.publish();
                    asked = reached;
                }
                _ = observed.changed() => {}
            }
        }
    }

    /// Asks every node `step` at once and collects their views. The first answer holding work in
    /// motion, or the first question that ends without an answer, ends the step, and the round
    /// starts again; a node that failed is asked again after its own wait.
    async fn answered_stop_step(
        &self,
        domain: &DomainName,
        began_at_revision: u64,
        step: StopDrainStep,
        ask_again: &mut BTreeMap<ClusterNodeName, AskAgain>,
    ) -> StepOutcome {
        let nodes = self.stop_nodes(domain).await;
        let parts = StepParts::new(self, domain, &nodes);
        let mut questions = nodes
            .into_iter()
            .map(|node| {
                self.ask_stop_step(node, domain, began_at_revision, step, &parts, AskAgain::Now)
            })
            .collect::<FuturesUnordered<_>>();
        let mut views = BTreeMap::new();
        while let Some(StopStepAnswer { node, answer, .. }) = questions.next().await {
            nervix_primitives::task::consume_budget().await;
            match answer {
                Ok(view) if view.moving() => return StepOutcome::Moved,
                Ok(view) => {
                    views.insert(node, view);
                }
                Err(ended) => {
                    tracing::debug!(
                        domain = domain.as_str(), %node,
                        error = %format_args!("{:#}", ended.report),
                        "a stop's drain question ended without an answer"
                    );
                    ask_again.insert(node, ended.ask_again);
                    return StepOutcome::Moved;
                }
            }
        }
        StepOutcome::Answered(views)
    }

    /// The committed licensing time, against which the licensing request's fixed time runs.
    fn committed_licensing_time(&self) -> Option<Timestamp> {
        let snapshot = self.inner.consensus.observer().licensing_snapshot();
        Some(snapshot.initialized?.record.licensing_time)
    }

    /// Withdraws every request in `cancelled`, whose `CANCEL AFTER` acted, keeping what each was
    /// waiting for so its `STOP` answers with it. The first refusal ends the attempt; the requests
    /// withdrawn before it stay withdrawn, and the rest are withdrawn once it can have cleared.
    async fn withdraw_cancelled(
        &self,
        domain: &DomainName,
        cancelled: Vec<CommandExecutionReference>,
    ) -> Result<(), Report<StopDrainError>> {
        for reference in cancelled {
            nervix_primitives::task::consume_budget().await;
            self.inner.domain_stops.record_cancelled(&reference, domain);
            self.inner
                .consensus
                .withdraw_domain_stop_request(domain.clone(), reference.clone())
                .await
                .change_context_lazy(|| StopDrainError::Withdraw {
                    domain: domain.clone(),
                })
                .attach_printable_lazy(|| format!("request '{}'", reference.as_str()))?;
        }
        Ok(())
    }
}

/// The request whose `ENFORCE` acts by now: an operator's, at `now` in the clock their requests
/// were read with, or the licensing request's, at the committed licensing time. When both are due,
/// the one whose instant came first enforces.
fn due_enforcement(
    stopping: &DomainStopping,
    now: Timestamp,
    licensing_time: Option<Timestamp>,
) -> Option<StopRequestId> {
    let operator = stopping
        .earliest_operator_enforcement()
        .filter(|(at, _)| *at <= now);
    let licensing = match (stopping.licensing_enforcement(), licensing_time) {
        (Some(at), Some(time)) if at <= time => Some(at),
        _ => None,
    };
    match (operator, licensing) {
        (Some((operator_at, id)), Some(licensing_at)) => {
            if licensing_at < operator_at {
                Some(StopRequestId::Licensing)
            } else {
                Some(id)
            }
        }
        (Some((_, id)), None) => Some(id),
        (None, Some(_)) => Some(StopRequestId::Licensing),
        (None, None) => None,
    }
}

/// How long until a request's clause acts, if one is still ahead: an operator's clause at its
/// instant, and the licensing request's fixed time as the physical clock places it. Only
/// committed licensing time decides that the licensing stop is due, so once the physical clock
/// has passed that time the owner waits for the licensing time it commits instead.
fn until_next_clause(stopping: &DomainStopping, now: Timestamp) -> Option<Duration> {
    let operator = stopping.next_operator_limit();
    let licensing = match stopping.licensing_enforcement() {
        Some(at) if at > now => Some(at),
        Some(_) | None => None,
    };
    let next = match (operator, licensing) {
        (Some(operator), Some(licensing)) => operator.min(licensing),
        (Some(next), None) | (None, Some(next)) => next,
        (None, None) => return None,
    };
    let remaining = next.unix_nanos().checked_sub(now.unix_nanos())?;
    let remaining = u64::try_from(remaining.max(0)).ok()?;
    Some(Duration::from_nanos(remaining))
}

/// Drains the stop of `domain` that began at `began_at_revision` until it ends, is called off, or
/// is no longer this leader's.
///
/// The drain runs beside the stop's record: a clause that comes due, a new request or a withdrawal
/// is acted on while the drain goes on, and the drain itself is never started over for it.
pub(super) async fn drain_stopping_domain(
    service: SessionServiceImpl,
    domain: DomainName,
    began_at_revision: u64,
) {
    let observer = service.inner.consensus.observer();
    let mut proposals = observer.subscribe_placement_proposal_progress();
    let mut topology = observer.subscribe_topology();
    let mut record = StopRecordWatch::new(&service, &domain).await;
    let mut drain = None::<BoxFuture<'_, ()>>;
    loop {
        nervix_primitives::task::consume_budget().await;
        proposals.before_attempt();
        let current = record.read().await;
        let licensing_time = current.licensing_time;
        let Some(stopping) = current.stopping(began_at_revision).cloned() else {
            return;
        };
        let now = current_timestamp();
        let cancelled = stopping.cancelled_by(now);
        if !cancelled.is_empty() {
            // The owner reads the stop again once the withdrawals applied: the last request's
            // withdrawal calls the stop off.
            if let Err(refusal) = service.withdraw_cancelled(&domain, cancelled).await {
                report_refused_write(&domain, &refusal);
                if !refusal_cleared(&refusal, &mut proposals, &mut record, &mut topology).await {
                    return;
                }
            }
            continue;
        }
        if let Some(by) = due_enforcement(&stopping, now, licensing_time) {
            let ending = StopEnding::Enforced { by };
            match end_stop(&service, &domain, began_at_revision, ending).await {
                Ok(()) => return,
                Err(refusal) => {
                    report_refused_write(&domain, &refusal);
                    if !refusal_cleared(&refusal, &mut proposals, &mut record, &mut topology).await
                    {
                        return;
                    }
                    continue;
                }
            }
        }
        let next_clause = until_next_clause(&stopping, now);
        let rounds = drain
            .get_or_insert_with(|| Box::pin(service.drain_until_rest(&domain, began_at_revision)));
        let rested = nervix_primitives::select! {
            () = rounds => true,
            () = async {
                match next_clause {
                    Some(until) => nervix_primitives::declare_timer!(deadline, "The next clause's instant, raced against the stop's drain", sleep(until)).await,
                    None => std::future::pending::<()>().await,
                }
            } => false,
            changed = record.changed() => {
                if !changed {
                    return;
                }
                false
            }
        };
        if !rested {
            continue;
        }
        drain = None;
        proposals.before_attempt();
        match end_stop(&service, &domain, began_at_revision, StopEnding::Completed).await {
            Ok(()) => return,
            // The owner keeps the stop: once the refusal can have cleared it drains again from a
            // releasing round, and ends the stop once a round rests again.
            Err(refusal) => {
                report_refused_write(&domain, &refusal);
                if !refusal_cleared(&refusal, &mut proposals, &mut record, &mut topology).await {
                    return;
                }
            }
        }
    }
}

/// Commits the end of the stop that began at `began_at_revision`. A conflict means the stop
/// changed under the owner, whose next look decides again.
///
/// The owner applies nothing it commits. Every node, this leader among them, tears the stopped
/// domain down through its own application of the committed ending, as it applies every committed
/// change. The owner loop ends this task as soon as the ending is applied, wherever the task then
/// is, so a teardown this task ran could be cut short with it: the node would no longer hold the
/// domain's execution, and no later application of the same state could end its tasks, write its
/// final snapshot or complete its report.
async fn end_stop(
    service: &SessionServiceImpl,
    domain: &DomainName,
    began_at_revision: u64,
    ending: StopEnding,
) -> Result<(), Report<StopDrainError>> {
    service
        .inner
        .consensus
        .end_domain_stop(domain.clone(), began_at_revision, ending)
        .await
        .change_context_lazy(|| StopDrainError::End {
            domain: domain.clone(),
        })
}

/// Reports a write the owner could not commit. The owner keeps the stop and proposes the write
/// again once its refusal can have cleared, rather than ending and leaving the owner loop to start
/// the stop's work again.
fn report_refused_write(domain: &DomainName, error: &Report<StopDrainError>) {
    tracing::warn!(
        domain = domain.as_str(),
        error = %format_args!("{error:#}"),
        "a write of a domain's stop was refused; its owner proposes it again once the refusal \
         can have cleared"
    );
}

/// One node's answer to the question for its report.
struct NodeStopAnswer {
    node: ClusterNodeName,
    answer: Result<StopReportAnswer, UnansweredDrain>,
}

impl SessionServiceImpl {
    /// Asks `node`, once `ask_again` allows, for its report of the teardown of the stop that ended
    /// `domain` at `start_version`. The node answers once its teardown ended.
    fn ask_stop_report<'a>(
        &'a self,
        node: ClusterNodeName,
        domain: &'a DomainName,
        start_version: u64,
        ask_again: AskAgain,
    ) -> BoxFuture<'a, NodeStopAnswer> {
        Box::pin(async move {
            ask_again.wait(&self.inner.interconnect, &node).await;
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .fault_injection()
                .record_stop_question(domain);
            let answer = if &node == self.inner.consensus.local_node_id() {
                self.answer_stop_report(&node, domain, start_version)
                    .await
                    .map_err(|failure| UnansweredDrain {
                        report: Report::new(DrainAskError::Refused {
                            node: node.clone(),
                            failure,
                        }),
                        ask_again: AskAgain::AfterRunEnds(None),
                    })
            } else {
                self.ask_peer_drain(
                    &node,
                    |coordination| StopReportRequest {
                        coordination,
                        domain: domain.clone(),
                        start_version,
                    },
                    |_| {},
                )
                .await
                .answer
            };
            NodeStopAnswer { node, answer }
        })
    }

    /// Collects every node's report of the teardown of the stop that ended `domain` at
    /// `start_version`, asking every node at once. A node answers once its teardown ended. A node
    /// that is not live, that left before it answered, or whose run holds no report for that stop,
    /// because it restarted or never ran the domain, is unreported. A node that becomes live while
    /// the collection lasts is asked too.
    async fn collect_node_stop_reports(
        &self,
        domain: &DomainName,
        start_version: u64,
    ) -> DomainStopReport {
        let mut live_changes = self.inner.cluster.subscribe_state_changes().await;
        let live = self.cut_live_nodes().await;
        let mut report = DomainStopReport::default();
        let mut asked = BTreeSet::new();
        let mut questions = FuturesUnordered::new();
        for node in self.stop_nodes(domain).await {
            if live.contains(&node) {
                asked.insert(node.clone());
                questions.push(self.ask_stop_report(node, domain, start_version, AskAgain::Now));
            } else {
                report.nodes.insert(node, NodeStopReport::Unreported);
            }
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                answered = questions.next() => {
                    let Some(NodeStopAnswer { node, answer }) = answered else {
                        return report;
                    };
                    match answer {
                        Ok(StopReportAnswer::Reported(cuts)) => {
                            report.nodes.insert(node, NodeStopReport::Reported { cuts });
                        }
                        Ok(StopReportAnswer::Unknown) => {
                            report.nodes.insert(node, NodeStopReport::Unreported);
                        }
                        // What a node that left cut left with it.
                        Err(ended) if ended.ask_again == AskAgain::OnceLive => {
                            report.nodes.insert(node, NodeStopReport::Unreported);
                        }
                        Err(ended) => {
                            tracing::debug!(
                                domain = domain.as_str(), %node,
                                error = %format_args!("{:#}", ended.report),
                                "a stop's report question ended without an answer"
                            );
                            questions.push(self.ask_stop_report(
                                node,
                                domain,
                                start_version,
                                ended.ask_again,
                            ));
                        }
                    }
                }
                () = live_changes.wait_for_change_or_next_unavailability() => {
                    let live = self.cut_live_nodes().await;
                    for node in self.stop_nodes(domain).await {
                        if live.contains(&node)
                            && !report.nodes.contains_key(&node)
                            && asked.insert(node.clone())
                        {
                            questions.push(self.ask_stop_report(
                                node,
                                domain,
                                start_version,
                                AskAgain::Now,
                            ));
                        }
                    }
                }
            }
        }
    }
}

/// Collects every node's report of the teardown of the stop that ended `domain` at
/// `start_version`, and commits it.
pub(super) async fn collect_stop_report(
    service: SessionServiceImpl,
    domain: DomainName,
    start_version: u64,
) {
    let observer = service.inner.consensus.observer();
    let mut proposals = observer.subscribe_placement_proposal_progress();
    let mut topology = observer.subscribe_topology();
    let mut record = StopRecordWatch::new(&service, &domain).await;
    let report = service
        .collect_node_stop_reports(&domain, start_version)
        .await;
    loop {
        nervix_primitives::task::consume_budget().await;
        proposals.before_attempt();
        if !record.read().await.owes_report(start_version) {
            return;
        }
        let committed = service
            .inner
            .consensus
            .record_domain_stop_report(domain.clone(), start_version, report.clone())
            .await
            .change_context_lazy(|| StopDrainError::Report {
                domain: domain.clone(),
            });
        match committed {
            Ok(()) => return,
            Err(refusal) => {
                report_refused_write(&domain, &refusal);
                if !refusal_cleared(&refusal, &mut proposals, &mut record, &mut topology).await {
                    return;
                }
            }
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use nervix_models::{
        CommandExecutionReference, LicensingStopReason, OperatorStopRequest, WaitLimit,
    };

    use super::*;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::from_unix_nanos(seconds * 1_000_000_000)
    }

    fn reference(value: &str) -> CommandExecutionReference {
        CommandExecutionReference::parse(value).expect("the test reference is a valid literal")
    }

    fn stopping(
        operators: &[(&str, i64, Option<WaitLimit>)],
        licensing_expiry: Option<i64>,
    ) -> DomainStopping {
        let mut stopping = DomainStopping {
            began_at_revision: 1,
            operators: std::collections::BTreeMap::new(),
            licensing: licensing_expiry.map(|expiry| LicensingStopReason::EphemeralExpired {
                expired_at: at(expiry),
            }),
        };
        for (name, requested_at, limit) in operators {
            stopping.operators.insert(
                reference(name),
                OperatorStopRequest {
                    requested_at: at(*requested_at),
                    limit: *limit,
                },
            );
        }
        stopping
    }

    fn enforce(seconds: u64) -> Option<WaitLimit> {
        Some(WaitLimit::Enforce {
            after: Duration::from_secs(seconds),
        })
    }

    #[test]
    fn a_plain_stop_is_never_enforced() {
        let plain = stopping(&[("plain", 10, None)], None);
        assert_eq!(
            due_enforcement(&plain, at(1_000_000), Some(at(1_000_000))),
            None
        );
        assert_eq!(until_next_clause(&plain, at(10)), None);
    }

    #[test]
    fn an_operator_enforce_acts_at_its_instant_and_not_before() {
        let enforcing = stopping(&[("enforcing", 10, enforce(30))], None);
        assert_eq!(due_enforcement(&enforcing, at(39), None), None);
        assert_eq!(
            due_enforcement(&enforcing, at(40), None),
            Some(StopRequestId::Operator(reference("enforcing")))
        );
        assert_eq!(
            until_next_clause(&enforcing, at(25)),
            Some(Duration::from_secs(15))
        );
        assert_eq!(
            until_next_clause(&enforcing, at(50)),
            Some(Duration::ZERO),
            "a clause already due is due at once"
        );
    }

    #[test]
    fn the_licensing_stop_is_forced_a_fixed_minute_after_the_expiry_in_licensing_time() {
        let licensing = stopping(&[], Some(100));
        // The physical clock decides nothing: only committed licensing time does.
        assert_eq!(due_enforcement(&licensing, at(1_000), Some(at(159))), None);
        assert_eq!(due_enforcement(&licensing, at(1_000), None), None);
        assert_eq!(
            due_enforcement(&licensing, at(0), Some(at(160))),
            Some(StopRequestId::Licensing)
        );
    }

    #[test]
    fn the_licensing_stops_fixed_time_bounds_the_owners_wait_until_the_physical_clock_passes_it() {
        let licensing = stopping(&[], Some(100));
        assert_eq!(
            until_next_clause(&licensing, at(130)),
            Some(Duration::from_secs(30))
        );
        // Past it, only the licensing time the cluster commits decides, and its commit wakes the
        // owner.
        assert_eq!(until_next_clause(&licensing, at(160)), None);
        let both = stopping(&[("operator", 100, enforce(90))], Some(100));
        assert_eq!(
            until_next_clause(&both, at(120)),
            Some(Duration::from_secs(40)),
            "the licensing stop's fixed time comes before the operator's ENFORCE"
        );
    }

    #[test]
    fn clauses_that_act_at_the_same_instant_end_the_stop_once_by_the_operators_request() {
        let together = stopping(&[("operator", 100, enforce(60))], Some(100));
        assert_eq!(
            due_enforcement(&together, at(160), Some(at(160))),
            Some(StopRequestId::Operator(reference("operator"))),
            "an operator's ENFORCE that acts with the licensing stop's fixed time names the ending"
        );
    }

    /// The leader's owner loop retires a stop's drain task as soon as the ending that task committed
    /// is applied, wherever the task then is. A teardown it had started on that node would be cut
    /// short with it: the node no longer holds the domain's execution, so no later application of
    /// the same committed state ends its tasks, writes its final snapshot or completes its report,
    /// and the stop's `STOP` never answers. The test drives the drain task as that loop does and
    /// retires it at the worst moment it can reach, once this node's teardown holds the domain's
    /// execution, and then lets the node apply the committed ending as its reconciliation does.
    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn retiring_the_owner_once_its_ending_commits_leaves_the_node_a_whole_teardown() {
        use meticulous::{OptionExt as _, ResultExt as _};
        use nervix_interconnect::domain_stop::StopReportAnswer;
        use nervix_models::{DomainStatus, StopRequest};
        use nervix_recovery::Discarded as _;

        use crate::application::{
            subscription::SessionSubscriptions,
            test_fixtures::{
                TestService, build_test_service, test_command_request, test_execution_reference,
            },
        };

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain =
            DomainName::parse("default").assured("the fixture domain name is a valid literal");
        let mut subscriptions = SessionSubscriptions::new();
        // Two relays and a junction between them: an execution whose tasks the teardown waits for.
        let configured = service
            .test_command(
                test_command_request(
                    "BEGIN; CREATE SCHEMA event ( id I64 ); CREATE RELAY events SCHEMA event \
                     UNPARAMETRIZED; CREATE RELAY forwarded SCHEMA event UNPARAMETRIZED; CREATE \
                     JUNCTION forward FROM events UNPARAMETRIZED TO forwarded INHERIT ALL FLUSH \
                     IMMEDIATE; COMMIT;",
                    "default",
                ),
                &mut subscriptions,
            )
            .await;
        assert!(
            configured.succeeded(),
            "the fixture graph is created: {configured:?}"
        );
        subscriptions.stop_all().await;
        service.test_start_domain("default").await;

        // The stop is requested and its intake stop applied, as a `STOP` does before it waits.
        service
            .inner
            .consensus
            .request_domain_stop(
                domain.clone(),
                StopRequest::Operator {
                    reference: test_execution_reference(),
                    request: OperatorStopRequest {
                        requested_at: current_timestamp(),
                        limit: None,
                    },
                },
                None,
            )
            .await
            .assured("the leader of the fixture's single-node consensus commits the request");
        service
            .apply_current_cluster_state()
            .await
            .assured("the fixture node applies the stopping domain");
        let stopping = service
            .inner
            .consensus
            .current_domain(&domain)
            .await
            .assured("the fixture domain exists");
        let began_at_revision = stopping
            .stopping()
            .verified("the request above began the domain's stop")
            .began_at_revision;
        let start_version = stopping.start_version;

        let mut owner = Box::pin(drain_stopping_domain(
            service.clone(),
            domain.clone(),
            began_at_revision,
        ));
        let retired = nervix_primitives::time::timeout(Duration::from_secs(60), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if futures_util::poll!(owner.as_mut()).is_ready() {
                    return;
                }
                if service.inner.runtime.stop_teardown_holds_execution(&domain) {
                    return;
                }
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(
            retired.is_ok(),
            "the drain of a domain with nothing in motion rests and commits its ending"
        );
        drop(owner);
        let ended = service
            .inner
            .consensus
            .current_domain(&domain)
            .await
            .assured("the fixture domain exists");
        assert_eq!(
            ended.status,
            DomainStatus::Stopped,
            "the owner committed the stop's ending before it was retired"
        );

        service
            .apply_current_cluster_state()
            .await
            .assured("the fixture node applies the stopped domain");
        assert_eq!(
            service.inner.runtime.stop_report(&domain, start_version),
            Some(StopReportAnswer::Reported(
                nervix_models::StopCuts::default()
            )),
            "the node's teardown ran whole, so it reports the stop, which cut nothing"
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    /// The owner loop runs a stop's owner again only when it wakes for an applied revision or a
    /// topology change, so an owner that gave up once its ending failed to commit would leave the
    /// stop with no owner in a cluster where nothing else changes, and its `STOP` would never
    /// answer. A leader whose lease lapsed under load refuses the ending once, as it refuses every
    /// proposal until its lease recovers; the owner keeps the stop and ends it with the next
    /// attempt, both a completed ending after its drain rested and an enforced one whose `ENFORCE
    /// AFTER` has passed.
    #[cfg(feature = "testing")]
    #[rstest::rstest]
    #[case::completed(None)]
    #[case::enforced(Some(WaitLimit::Enforce { after: Duration::ZERO }))]
    #[nervix_primitives::test]
    async fn an_owner_whose_ending_fails_to_commit_ends_the_stop_again(
        #[case] limit: Option<WaitLimit>,
    ) {
        use meticulous::{OptionExt as _, ResultExt as _};
        use nervix_consensus::ConsensusTestProbe;
        use nervix_models::{DomainStatus, StopRequest};
        use nervix_recovery::Discarded as _;

        use crate::application::test_fixtures::{
            TestService, build_test_service_with_probe, test_execution_reference,
        };

        let probe = ConsensusTestProbe::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_probe(true, probe.clone()).await;
        let domain =
            DomainName::parse("default").assured("the fixture domain name is a valid literal");
        service.test_start_domain("default").await;
        service
            .inner
            .consensus
            .request_domain_stop(
                domain.clone(),
                StopRequest::Operator {
                    reference: test_execution_reference(),
                    request: OperatorStopRequest {
                        requested_at: current_timestamp(),
                        limit,
                    },
                },
                None,
            )
            .await
            .assured("the leader of the fixture's single-node consensus commits the request");
        service
            .apply_current_cluster_state()
            .await
            .assured("the fixture node applies the stopping domain");
        let began_at_revision = service
            .inner
            .consensus
            .current_domain(&domain)
            .await
            .assured("the fixture domain exists")
            .stopping()
            .verified("the request above began the domain's stop")
            .began_at_revision;

        probe
            .refuse_next_domain_stop_ending_as_lapsed_lease(domain.clone())
            .await;
        let owned = nervix_primitives::time::timeout(
            Duration::from_secs(60),
            drain_stopping_domain(service.clone(), domain.clone(), began_at_revision),
        )
        .await;
        assert!(
            owned.is_ok(),
            "the owner of a domain with nothing in motion ends its stop"
        );
        assert!(
            probe
                .domain_stop_ending_refused_as_lapsed_lease(&domain)
                .await,
            "the owner's first ending met the refusal"
        );
        let ended = service
            .inner
            .consensus
            .current_domain(&domain)
            .await
            .assured("the fixture domain exists");
        assert_eq!(
            ended.status,
            DomainStatus::Stopped,
            "the owner kept the stop until its ending committed"
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[test]
    fn the_earliest_enforce_ends_the_stop_for_every_request() {
        let both = stopping(&[("operator", 100, enforce(5))], Some(100));
        assert_eq!(
            due_enforcement(&both, at(200), Some(at(200))),
            Some(StopRequestId::Operator(reference("operator"))),
            "the operator's ENFORCE came due before the licensing stop's fixed time"
        );
        let licensing_first = stopping(&[("operator", 100, enforce(120))], Some(100));
        assert_eq!(
            due_enforcement(&licensing_first, at(300), Some(at(300))),
            Some(StopRequestId::Licensing)
        );
    }
}
