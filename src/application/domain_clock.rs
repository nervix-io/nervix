//! The authority that advances a domain's logical time, and the node that runs it.
//!
//! Layer: control plane.
//!
//! - **Owns.** Choosing a clock authority per domain, running the clock task, and delivering its
//!   progress to every node.
//! - **Depends on.** Consensus for the recorded authority and typed interconnect progress requests.
//! - **Must not know.** What a domain does with the time it is given.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, time::Duration};

use ahash::{HashMap, HashMapExt};
use futures_util::{StreamExt, stream::FuturesUnordered};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{
    ConsensusError, ConsensusRuntimeState, LeadershipObservation, RaftTopologyWatcher,
    WritableTenure,
};
use nervix_interconnect::{
    DomainClockAttachReceipt, DomainClockAttachRequest, DomainClockProgressRequest, PeerRunChanges,
    RetryEnd, Transport,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, DomainClockAdvancement, DomainClockAuthority,
    DomainClockPeriod, DomainClockProgress, DomainClockState, DomainName, DomainPace, DomainStatus,
    DomainTick, Timestamp,
};
use nervix_primitives::{
    sync::{CancellationToken, watch},
    time::{Instant, sleep},
};
use tracing::{debug, warn};

mod attachments;

pub(in crate::application) use attachments::{
    DomainClockAttachmentInstaller, DomainClockAttachments,
};

/// Runs the node-local domain clock reconciliation loop, installing committed authority fences and
/// publishing clock ticks only while this run holds a verified run-bound scheduler admission
/// decision.
pub(super) async fn run_domain_clock_reconciliation(
    clock_service: super::session_service::SessionServiceImpl,
    clock_shutdown: CancellationToken,
    mut clock_attachment_installation: DomainClockAttachmentInstaller,
) {
    let mut domain_state_rx = clock_service.inner.runtime.subscribe_domain_state();
    let mut admitted_rx = clock_service.inner.runtime_admission.subscribe_admitted();
    let mut committed_domains_rx = clock_service.inner.consensus.subscribe_domains();
    let mut committed_schedule_rx = clock_service.inner.consensus.subscribe_schedule();
    let mut tasks: HashMap<DomainName, DomainClockTask> = HashMap::new();
    let mut retirements = DomainClockRetirements::default();
    let mut attachment_senders = DomainClockAttachmentSenders::default();

    loop {
        nervix_primitives::task::consume_budget().await;
        drop(admitted_rx.borrow_and_update());
        if !clock_service
            .inner
            .runtime_admission
            .verify_still_admitted(&clock_service.inner.consensus)
        {
            clock_attachment_installation.clear();
            for (_, task) in tasks.drain() {
                task.task.stop().await;
            }
            let old_senders = std::mem::take(&mut attachment_senders);
            old_senders.stop_all().await;
            nervix_primitives::select! {
                _ = clock_shutdown.cancelled() => break,
                changed = admitted_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                _ = retirements.join_next(), if !retirements.is_empty() => {}
            }
            continue;
        }
        let state = clock_service.inner.consensus.current_runtime_state().await;
        clock_service.install_committed_domain_clocks(&state);
        reconcile_domain_clock_tasks(
            &clock_service,
            &clock_shutdown,
            &state,
            &mut tasks,
            &mut retirements,
            &mut clock_attachment_installation,
        )
        .await;
        attachment_senders
            .reconcile(&clock_service, &clock_shutdown, &state)
            .await;
        nervix_primitives::select! {
            _ = clock_shutdown.cancelled() => break,
            changed = admitted_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            changed = domain_state_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            changed = committed_domains_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            changed = committed_schedule_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            _ = retirements.join_next(), if !retirements.is_empty() => {}
        }
    }

    clock_attachment_installation.clear();
    attachment_senders.stop_all().await;
    for (_, task) in tasks {
        task.task.stop().await;
    }
    retirements.stop_all().await;
}
use attachments::{
    DomainClockAttachmentObservation, DomainClockAttachmentObserver, DomainClockAttachmentTarget,
};

use super::{background_task::BackgroundTask, session_service::SessionServiceImpl};
use crate::{
    domain_clock_authority::DomainClockAuthorityCandidates, runtime::CommittedClockInstallation,
    task_shutdown::JoinShutdown,
};

/// The next input a clock authority reconciliation needs before it can propose again.
enum ClockAuthorityWait {
    Inputs,
    Lease {
        term: u64,
        attempted_under: Option<WritableTenure>,
    },
    LogRoom {
        term: u64,
    },
    Leadership {
        term: u64,
    },
    Halt,
}

impl crate::runtime::Runtime {
    fn report_domain_clock_failure(
        &self,
        domain: &DomainName,
        operation: &str,
        error: &error_stack::Report<nervix_models::DomainClockError>,
        log_message: &str,
    ) {
        self.report_error(format!(
            "domain clock {operation} for '{}' failed: {error:#}",
            domain.as_str(),
        ));
        warn!(domain = domain.as_str(), error = %format_args!("{error:#}"), "{log_message}");
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DomainClockTaskSpec {
    clock: DomainClockState,
    period: DomainClockPeriod,
    generation: u64,
    authority_revision: nervix_models::DomainClockAuthorityRevision,
    authority: ClusterNodeIdentity,
}

impl DomainClockTaskSpec {
    /// The physical interval represented by one logical period, rounded up by the same clock
    /// arithmetic used for all logical deadlines.
    fn minimum_tick_wall_spacing(
        &self,
    ) -> error_stack::Result<Duration, nervix_models::DomainClockError> {
        self.clock
            .wall_duration_for_logical_delta(self.period.as_duration())
    }
}

pub(in crate::application) struct DomainClockTask {
    spec: DomainClockTaskSpec,
    pub(in crate::application) task: BackgroundTask,
}

/// One target's latest replaceable progress report and its physical delivery loop.
///
/// The watch channel retains one value regardless of tick rate or connection delay. A new report
/// replaces the pending value while the previous request is in flight, and the transport's
/// progress subquota bounds requests across every domain and peer on the node.
struct DomainClockProgressDelivery {
    latest: watch::Sender<Option<DomainClockProgressRequest>>,
    task: BackgroundTask,
    revision: u64,
    peer_process_epoch: u64,
    lifetime: CancellationToken,
}

impl DomainClockProgressDelivery {
    fn start(
        service: SessionServiceImpl,
        target: DomainClockAttachmentTarget,
        shutdown: &CancellationToken,
    ) -> Self {
        let (latest, receiver) = watch::channel(None);
        let token = shutdown.child_token();
        let task_token = token.clone();
        let revision = target.revision;
        let peer_process_epoch = target.peer_process_epoch;
        let lifetime = target.lifetime.clone();
        let handle = nervix_primitives::task::spawn(async move {
            Self::run(
                &service.inner.interconnect,
                #[cfg(feature = "testing")]
                service.inner.runtime.fault_injection(),
                target,
                receiver,
                task_token,
            )
            .await;
        });
        Self {
            latest,
            task: BackgroundTask {
                cancel: token,
                handle,
            },
            revision,
            peer_process_epoch,
            lifetime,
        }
    }

    fn matches(&self, target: &DomainClockAttachmentTarget) -> bool {
        self.revision == target.revision
            && self.peer_process_epoch == target.peer_process_epoch
            && !self.lifetime.is_cancelled()
    }

    fn publish(&self, request: DomainClockProgressRequest) {
        self.latest.send_replace(Some(request));
    }

    async fn stop(self) {
        self.task.stop().await;
    }

    async fn run(
        interconnect: &Transport,
        #[cfg(feature = "testing")] fault_injection: &crate::ConfiguredFaultInjection,
        target: DomainClockAttachmentTarget,
        mut latest: watch::Receiver<Option<DomainClockProgressRequest>>,
        shutdown: CancellationToken,
    ) {
        let receiver = target.identity.node_id();
        let run = target.peer_process_epoch;
        // One subscription to the receiver's link serves every delivery of this target.
        let mut link = interconnect.link(receiver);
        let mut retry_pending = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            if !retry_pending {
                let changed = nervix_primitives::select! {
                    biased;
                    _ = shutdown.cancelled() => return,
                    _ = target.lifetime.cancelled() => return,
                    changed = latest.changed() => changed,
                };
                if changed.is_err() {
                    return;
                }
            }
            retry_pending = false;
            let domain_id = match latest.borrow().as_ref() {
                Some(request) => request.domain_id.clone(),
                None => continue,
            };
            // Each send takes the newest progress, so progress published while an earlier send
            // waited to go again replaces what that send carried.
            let delivery = interconnect
                .retry::<DomainClockProgressRequest>(receiver)
                .to_run(run)
                .until_answered_on(&mut link, || {
                    let request = latest.borrow_and_update().clone();
                    #[cfg(feature = "testing")]
                    if let Some(broken) = fault_injection.take_link_break(
                        receiver,
                        crate::fault_injection::LinkBreakRequest::DomainClockProgress,
                    ) {
                        interconnect
                            .break_link_on_next_request_for_test::<DomainClockProgressRequest>(
                                receiver.clone(),
                                broken,
                            );
                    }
                    async move {
                        match request {
                            Some(request) => {
                                interconnect
                                    .request_to_process(receiver, run, request)
                                    .await
                            }
                            None => Ok(()),
                        }
                    }
                });
            let delivered = nervix_primitives::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = target.lifetime.cancelled() => return,
                delivered = delivery => delivered,
            };
            let Err(error) = delivered else {
                continue;
            };
            match RetryEnd::of(&error) {
                Some(RetryEnd::MemberLeft) => {
                    // The transport can withdraw a receiver while this attachment still owns its
                    // delivery. Wait for transport membership and then resend the newest tick
                    // under the same process fence, even if the clock has not published again.
                    nervix_primitives::select! {
                        biased;
                        _ = shutdown.cancelled() => return,
                        _ = target.lifetime.cancelled() => return,
                        () = interconnect.target_returned(receiver) => {}
                    }
                    retry_pending = true;
                }
                Some(
                    RetryEnd::Unavoidable | RetryEnd::DeadlinePassed | RetryEnd::CallerStopped,
                )
                | None => {
                    warn!(
                        domain = domain_id.as_str(),
                        node = %target.identity,
                        error = %format_args!("{error:#}"),
                        "domain clock progress could not be delivered; the next progress is sent \
                         when it is published"
                    );
                }
                Some(RetryEnd::RunEnded | RetryEnd::TransportStopped) => {
                    // Another run of the receiver's node connected, which also ends the
                    // attachment at the producer's next observation, or the transport stopped.
                    debug!(
                        domain = domain_id.as_str(),
                        node = %target.identity,
                        error = %format_args!("{error:#}"),
                        "domain clock progress delivery ends with its receiver's run"
                    );
                    return;
                }
            }
        }
    }
}

/// What a producer follows to keep its delivery targets current: the attachments its authority
/// accepted and the receiver runs the interconnect's connections bound.
struct ProducerObservation {
    attachments: DomainClockAttachmentObserver,
    runs: PeerRunChanges,
}

#[derive(Default)]
struct DomainClockProgressDeliveries {
    targets: HashMap<ClusterNodeIdentity, DomainClockProgressDelivery>,
}

impl DomainClockProgressDeliveries {
    async fn reconcile(
        &mut self,
        service: &SessionServiceImpl,
        spec: &DomainClockTaskSpec,
        observation: &mut ProducerObservation,
        latest: Option<&DomainClockProgress>,
        shutdown: &CancellationToken,
        domain_id: &DomainName,
    ) -> bool {
        // Register for attachments and receiver runs before reading membership and the runs.
        observation.attachments.prepare_observation();
        observation.runs.mark_seen();
        let members = service
            .inner
            .consensus
            .membership_nodes()
            .await
            .into_keys()
            .collect();
        let interconnect = &service.inner.interconnect;
        let mut desired = match observation
            .attachments
            .observe(&members, |node| interconnect.peer_run(node))
        {
            DomainClockAttachmentObservation::Current(targets) => targets,
            // Its unseen attachment version wakes the producer for a fresh membership read.
            DomainClockAttachmentObservation::Refresh => return true,
            DomainClockAttachmentObservation::Superseded => return false,
        };
        desired.remove(&spec.authority);

        let departed = self
            .targets
            .iter()
            .filter(|(identity, delivery)| {
                desired
                    .get(*identity)
                    .is_none_or(|target| !delivery.matches(target))
            })
            .map(|(identity, _)| identity.clone())
            .collect::<Vec<_>>();
        for target in departed {
            nervix_primitives::task::consume_budget().await;
            if let Some(delivery) = self.targets.remove(&target) {
                delivery.stop().await;
            }
        }

        for (identity, target) in desired {
            nervix_primitives::task::consume_budget().await;
            if self.targets.contains_key(&identity) {
                continue;
            }
            let delivery = DomainClockProgressDelivery::start(service.clone(), target, shutdown);
            if let Some(progress) = latest {
                delivery.publish(DomainClockProgressRequest {
                    domain_id: domain_id.clone(),
                    progress: progress.clone(),
                });
            }
            self.targets.insert(identity, delivery);
        }
        true
    }

    fn publish(&self, domain_id: &DomainName, progress: &DomainClockProgress) {
        for delivery in self.targets.values() {
            delivery.publish(DomainClockProgressRequest {
                domain_id: domain_id.clone(),
                progress: progress.clone(),
            });
        }
    }

    async fn stop_all(self) {
        for delivery in self.targets.into_values() {
            nervix_primitives::task::consume_budget().await;
            delivery.stop().await;
        }
    }
}

struct DomainClockAttachmentSender {
    request: DomainClockAttachRequest,
    task: BackgroundTask,
}

impl DomainClockAttachmentSender {
    fn start(
        service: SessionServiceImpl,
        request: DomainClockAttachRequest,
        shutdown: &CancellationToken,
    ) -> Self {
        let cancel = shutdown.child_token();
        let token = cancel.clone();
        let pending = request.clone();
        let handle = nervix_primitives::task::spawn(async move {
            Self::send(&service.inner.interconnect, &pending, &token).await;
        });
        Self {
            request,
            task: BackgroundTask { cancel, handle },
        }
    }

    async fn send(
        interconnect: &Transport,
        request: &DomainClockAttachRequest,
        stop: &CancellationToken,
    ) {
        let authority = request.authority.node_id();
        let mut link = interconnect.link(authority);
        let answer = loop {
            nervix_primitives::task::consume_budget().await;
            let attachment = interconnect
                .retry::<DomainClockAttachRequest>(authority)
                .until_answered_on(&mut link, || {
                    interconnect.request(authority, request.clone())
                });
            let answer = nervix_primitives::select! {
                biased;
                _ = stop.cancelled() => return,
                answer = attachment => answer,
            };
            match answer {
                Err(error) if RetryEnd::of(&error) == Some(RetryEnd::MemberLeft) => {
                    // The live transport can withdraw the authority before it is able to carry
                    // this committed attachment. The request still stands until the receiver
                    // installs another revision or authority, which cancels this sender.
                    nervix_primitives::select! {
                        biased;
                        _ = stop.cancelled() => return,
                        () = interconnect.target_returned(authority) => {}
                    }
                }
                answer => break answer,
            }
        };
        match answer {
            Ok(DomainClockAttachReceipt::Accepted | DomainClockAttachReceipt::Registered) => {}
            Ok(receipt) => {
                debug!(domain = %request.domain_id, authority = %request.authority, ?receipt, "the clock authority refused the attachment for good; committed state replaces the request")
            }
            Err(error) => {
                debug!(domain = %request.domain_id, authority = %request.authority, error = %format_args!("{error:#}"), "the domain clock attachment was not answered")
            }
        }
    }
}

#[derive(Default)]
pub(in crate::application) struct DomainClockAttachmentSenders {
    tasks: HashMap<DomainName, DomainClockAttachmentSender>,
}

impl DomainClockAttachmentSenders {
    pub(in crate::application) async fn reconcile(
        &mut self,
        service: &SessionServiceImpl,
        shutdown: &CancellationToken,
        state: &ConsensusRuntimeState,
    ) {
        let local = service.inner.application_progress.local();
        let mut desired = HashMap::new();
        if let Some(installed_revision) = local
            .domain_clock_installed
            .filter(|revision| *revision >= state.revision)
        {
            for (domain_id, domain) in &state.domains {
                nervix_primitives::task::consume_budget().await;
                if matches!(domain.status, DomainStatus::Stopped)
                    || matches!(domain.config.pace, DomainPace::Unpaced)
                    || domain.clock.is_none()
                {
                    continue;
                }
                let Some(authority) = state.domain_clock_authorities.get(domain_id) else {
                    continue;
                };
                let Some(owner) = authority.owner() else {
                    continue;
                };
                if owner == &local.identity
                    || !service.inner.runtime.has_domain_clock_authority(
                        domain_id,
                        domain.start_version,
                        authority,
                    )
                {
                    continue;
                }
                desired.insert(
                    domain_id.clone(),
                    DomainClockAttachRequest {
                        domain_id: domain_id.clone(),
                        target: local.identity.clone(),
                        installed_revision,
                        generation: domain.start_version,
                        authority_revision: authority.revision(),
                        authority: owner.clone(),
                    },
                );
            }
        }
        let superseded = self
            .tasks
            .iter()
            .filter(|(domain, sender)| desired.get(*domain) != Some(&sender.request))
            .map(|(domain, _)| domain.clone())
            .collect::<Vec<_>>();
        for domain in superseded {
            nervix_primitives::task::consume_budget().await;
            if let Some(sender) = self.tasks.remove(&domain) {
                sender.task.stop().await;
            }
        }
        for (domain, request) in desired {
            nervix_primitives::task::consume_budget().await;
            self.tasks.entry(domain).or_insert_with(|| {
                DomainClockAttachmentSender::start(service.clone(), request, shutdown)
            });
        }
    }

    pub(in crate::application) async fn stop_all(self) {
        for sender in self.tasks.into_values() {
            nervix_primitives::task::consume_budget().await;
            sender.task.stop().await;
        }
    }
}

/// Producers whose authority was revoked while they finish an in-flight fenced delivery.
///
/// Installing the committed replacement cannot wait for transport or a test-held delivery from
/// the previous producer. Its immutable specification still carries the superseded fence, and a
/// successor for the same domain starts only after every retiring local task has finished.
#[derive(Default)]
pub(in crate::application) struct DomainClockRetirements {
    tasks: HashMap<DomainName, Vec<DomainClockTask>>,
}

impl DomainClockRetirements {
    pub(in crate::application) fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    fn contains(&self, domain: &DomainName) -> bool {
        self.tasks.contains_key(domain)
    }

    fn retire(&mut self, domain: DomainName, task: DomainClockTask) {
        task.task.request_stop();
        self.tasks.entry(domain).or_default().push(task);
    }

    pub(in crate::application) async fn join_next(&mut self) {
        let mut completions = self
            .tasks
            .iter_mut()
            .flat_map(|(domain, tasks)| {
                tasks.iter_mut().enumerate().map(move |(index, task)| {
                    let domain = domain.clone();
                    async move {
                        (&mut task.task.handle)
                            .join_after_shutdown("retiring domain clock")
                            .await;
                        (domain, index)
                    }
                })
            })
            .collect::<FuturesUnordered<_>>();
        let completed = completions
            .next()
            .await
            .assured("join_next is called only while a clock task is retiring");
        drop(completions);
        let Some(tasks) = self.tasks.get_mut(&completed.0) else {
            return;
        };
        tasks.swap_remove(completed.1);
        if tasks.is_empty() {
            self.tasks.remove(&completed.0);
        }
    }

    pub(in crate::application) async fn stop_all(self) {
        for tasks in self.tasks.into_values() {
            nervix_primitives::task::consume_budget().await;
            for task in tasks {
                nervix_primitives::task::consume_budget().await;
                task.task.stop().await;
            }
        }
    }
}

pub(in crate::application) async fn reconcile_domain_clock_tasks(
    service: &SessionServiceImpl,
    shutdown: &CancellationToken,
    state: &ConsensusRuntimeState,
    tasks: &mut HashMap<DomainName, DomainClockTask>,
    retirements: &mut DomainClockRetirements,
    installation: &mut DomainClockAttachmentInstaller,
) {
    let local_identity = service.inner.cluster.local_node_identity().await;

    let mut desired = HashMap::<DomainName, DomainClockTaskSpec>::new();
    // The clocks committed to this authority that it does not run yet: its runtime has not
    // installed the domain's assignment, or a retiring producer of the domain still runs. The
    // attachment owner keeps the requests that address them instead of refusing them.
    let mut waiting = HashMap::<DomainName, DomainClockTaskSpec>::new();
    for (domain_id, domain) in &state.domains {
        nervix_primitives::task::consume_budget().await;
        if matches!(domain.status, DomainStatus::Stopped)
            || matches!(domain.config.pace, DomainPace::Unpaced)
        {
            continue;
        }
        let Some(clock) = domain.clock.clone() else {
            continue;
        };
        let Some(authority) = state.domain_clock_authorities.get(domain_id) else {
            continue;
        };
        let Some(owner) = authority.owner() else {
            continue;
        };
        if owner != &local_identity {
            continue;
        }
        let DomainPace::Paced { period, .. } = domain.config.pace else {
            continue;
        };
        let spec = DomainClockTaskSpec {
            clock,
            period,
            generation: domain.start_version,
            authority_revision: authority.revision(),
            authority: owner.clone(),
        };
        if service.inner.runtime.has_domain_clock_authority(
            domain_id,
            domain.start_version,
            authority,
        ) {
            desired.insert(domain_id.clone(), spec);
        } else {
            waiting.insert(domain_id.clone(), spec);
        }
    }

    let existing = tasks.keys().cloned().collect::<Vec<_>>();
    for domain_id in existing {
        let unchanged = match (tasks.get(&domain_id), desired.get(&domain_id)) {
            (Some(task), Some(spec)) => &task.spec == spec,
            _ => false,
        };
        if !unchanged && let Some(task) = tasks.remove(&domain_id) {
            retirements.retire(domain_id, task);
        }
    }

    // A domain whose preceding producer still retires waits for it to finish.
    waiting.extend(desired.extract_if(|domain, _| retirements.contains(domain)));
    #[cfg(feature = "testing")]
    service
        .inner
        .runtime
        .fault_injection()
        .hold_domain_clock_authority_installation_if_armed(
            desired.keys(),
            local_identity.node_id(),
            shutdown,
        )
        .await;
    installation.install(&desired, &waiting, state.revision);
    for (domain_id, spec) in desired {
        nervix_primitives::task::consume_budget().await;
        if tasks.contains_key(&domain_id) || retirements.contains(&domain_id) {
            continue;
        }
        let token = shutdown.child_token();
        let task_service = service.clone();
        let task_domain_id = domain_id.clone();
        let task_token = token.clone();
        let task_spec = spec.clone();
        let attachments = service
            .inner
            .domain_clock_attachments
            .observer(&domain_id, &spec)
            .assured(
                "the single clock controller installed this exact authority before starting it",
            );
        let handle = nervix_primitives::task::spawn(async move {
            run_domain_clock(
                task_service,
                task_domain_id,
                task_spec,
                attachments,
                task_token,
            )
            .await;
        });
        tasks.insert(
            domain_id,
            DomainClockTask {
                spec,
                task: BackgroundTask {
                    cancel: token,
                    handle,
                },
            },
        );
    }
}

pub(in crate::application) async fn run_domain_clock_authority_reconciliation(
    service: SessionServiceImpl,
    shutdown: CancellationToken,
) {
    let mut topology_changes = service.inner.consensus.subscribe_topology();
    let mut domain_changes = service.inner.consensus.subscribe_domains();
    let mut applied = service.inner.consensus.subscribe_applied();
    let mut cluster_state = service.inner.cluster.subscribe_state_changes().await;
    let mut without_graphs = service
        .inner
        .application_progress
        .subscribe_incarnations_without_graphs();
    let mut blocked_domains = BTreeSet::new();
    let consensus = &service.inner.consensus;

    'reconciliation: loop {
        nervix_primitives::task::consume_budget().await;
        if shutdown.is_cancelled() {
            break;
        }
        // Prepare the deadline-bearing wait before reading the effective cluster view. If the
        // monotonic deadline elapses while reconciliation is running, the prepared sleep remains
        // ready and causes a second predicate evaluation instead of losing that transition.
        let cluster_change = cluster_state.wait_for_change_or_next_unavailability();
        tokio::pin!(cluster_change);
        let local = consensus.local_node_id();
        let wait_for = if let Some(tenure) = topology_changes.leader_tenure()
            && tenure.leader_id() == local
        {
            service
                .reconcile_domain_clock_authorities(tenure.term(), &mut blocked_domains)
                .await
        } else {
            blocked_domains.clear();
            ClockAuthorityWait::Inputs
        };

        match wait_for {
            ClockAuthorityWait::Lease {
                term,
                attempted_under,
            } => {
                nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    outcome = consensus.wait_for_write_after_refusal(term, attempted_under.as_ref()) => {
                        if outcome.is_err()
                            && !wait_for_next_clock_leadership(
                                &mut topology_changes, local, term, &shutdown,
                            ).await
                        {
                            break;
                        }
                    }
                }
            }
            ClockAuthorityWait::LogRoom { term } => {
                let room = consensus.wait_for_log_room();
                tokio::pin!(room);
                loop {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::select! {
                        _ = shutdown.cancelled() => break 'reconciliation,
                        _ = &mut room => break,
                        open = topology_changes.changed() => {
                            if !open {
                                break 'reconciliation;
                            }
                            if !topology_changes.leader_tenure().is_some_and(
                                |tenure| tenure.leader_id() == local && tenure.term() == term,
                            ) {
                                break;
                            }
                        }
                    }
                }
            }
            ClockAuthorityWait::Leadership { term } => {
                if !wait_for_next_clock_leadership(&mut topology_changes, local, term, &shutdown)
                    .await
                {
                    break;
                }
            }
            ClockAuthorityWait::Inputs => {
                nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    open = topology_changes.changed() => {
                        if !open {
                            break;
                        }
                    }
                    changed = domain_changes.changed() => changed.assured(
                        "the consensus store retains its domain sender for the server lifetime",
                    ),
                    _ = &mut cluster_change => {}
                    changed = without_graphs.changed() => changed.assured(
                        "the application progress retains this sender for the server lifetime",
                    ),
                    _ = service.wait_for_clock_mutation_release(&mut applied, &blocked_domains),
                        if !blocked_domains.is_empty() => {}
                }
            }
            ClockAuthorityWait::Halt => break,
        }
    }
}

/// A lost or transferred tenure can only resume this node's work after a new local election.
async fn wait_for_next_clock_leadership(
    topology: &mut RaftTopologyWatcher,
    local: &ClusterNodeName,
    ended_term: u64,
    shutdown: &CancellationToken,
) -> bool {
    loop {
        nervix_primitives::task::consume_budget().await;
        if topology
            .leader_tenure()
            .is_some_and(|tenure| tenure.leader_id() == local && tenure.term() > ended_term)
        {
            return true;
        }
        nervix_primitives::select! {
            _ = shutdown.cancelled() => return false,
            open = topology.changed() => {
                if !open {
                    return false;
                }
            }
        }
    }
}

async fn run_domain_clock(
    service: SessionServiceImpl,
    domain_id: DomainName,
    spec: DomainClockTaskSpec,
    attachments: DomainClockAttachmentObserver,
    shutdown: CancellationToken,
) {
    let mut membership = service.inner.consensus.subscribe_topology();
    let mut observation = ProducerObservation {
        attachments,
        runs: service.inner.interconnect.subscribe_peer_runs(),
    };
    // Reconciliation checked this node's installed mapping and authority fence before starting
    // the producer. Another node's preparation or graph activation must not delay its progress.

    // A valid rate may make the next physical interval unrepresentable. Tick one is already due
    // at START and must still be emitted before scheduling a later interval can fail.
    let mut minimum_tick_wall_spacing = None;
    let mut next_tick_id = 1;
    let mut last_emitted_at: Option<Instant> = None;
    let mut latest_progress = None;
    let mut deliveries = DomainClockProgressDeliveries::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        if shutdown.is_cancelled() {
            break;
        }
        if !deliveries
            .reconcile(
                &service,
                &spec,
                &mut observation,
                latest_progress.as_ref(),
                &shutdown,
                &domain_id,
            )
            .await
        {
            break;
        }
        let wall_time = current_timestamp();
        let due = match spec
            .clock
            .due_advancement(spec.period, next_tick_id, wall_time)
        {
            Ok(due) => due,
            Err(error) => {
                service.inner.runtime.report_domain_clock_failure(
                    &domain_id,
                    "projection",
                    &error,
                    "domain clock arithmetic failed",
                );
                break;
            }
        };
        if let Some(advancement) = due {
            if let Some(last) = last_emitted_at {
                let spacing = match minimum_tick_wall_spacing {
                    Some(spacing) => spacing,
                    None => match spec.minimum_tick_wall_spacing() {
                        Ok(spacing) => {
                            minimum_tick_wall_spacing = Some(spacing);
                            spacing
                        }
                        Err(error) => {
                            service.inner.runtime.report_domain_clock_failure(
                                &domain_id,
                                "cadence",
                                &error,
                                "domain clock cadence failed",
                            );
                            break;
                        }
                    },
                };
                if let Some(remaining) = spacing.checked_sub(last.elapsed())
                    && !remaining.is_zero()
                {
                    nervix_primitives::select! {
                        _ = shutdown.cancelled() => break,
                        _ = nervix_primitives::declare_timer!(cadence, "Minimum wall spacing between two ticks", sleep(remaining)) => {},
                        open = membership.changed() => if !open { break },
                        open = observation.runs.changed() => if !open { break },
                        _ = observation.attachments.changed() => {},
                    }
                    continue;
                }
            }
            let progress = emit_domain_clock_progress(
                &service,
                &domain_id,
                &spec,
                &mut next_tick_id,
                advancement,
                &deliveries,
                &shutdown,
            )
            .await;
            let Some(progress) = progress else {
                break;
            };
            last_emitted_at = Some(Instant::now());
            latest_progress = Some(progress);
            continue;
        }
        let next_boundary = match spec.clock.tick_boundary(spec.period, next_tick_id) {
            Ok(boundary) => boundary,
            Err(error) => {
                service.inner.runtime.report_domain_clock_failure(
                    &domain_id,
                    "boundary",
                    &error,
                    "domain clock boundary arithmetic failed",
                );
                break;
            }
        };
        let reached_logical = match spec.clock.logical_time_at(wall_time) {
            Ok(reached) => reached,
            Err(error) => {
                service.inner.runtime.report_domain_clock_failure(
                    &domain_id,
                    "projection",
                    &error,
                    "domain clock projection failed",
                );
                break;
            }
        };
        let wait = match spec
            .clock
            .wall_duration_until(reached_logical, next_boundary.logical_timestamp())
        {
            Ok(wait) => wait,
            Err(error) => {
                service.inner.runtime.report_domain_clock_failure(
                    &domain_id,
                    "rate conversion",
                    &error,
                    "domain clock rate conversion failed",
                );
                break;
            }
        };
        // `due_advancement` returned `None`, so this boundary is strictly in the logical future.
        // The model converts that positive delta with ceiling and a one-nanosecond minimum.
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            _ = nervix_primitives::declare_timer!(cadence, "Sleeps to the next tick boundary", sleep(wait)) => {}
            open = membership.changed() => if !open { break },
            open = observation.runs.changed() => if !open { break },
            _ = observation.attachments.changed() => {}
        }
    }
    deliveries.stop_all().await;
}

async fn emit_domain_clock_progress(
    service: &SessionServiceImpl,
    domain_id: &DomainName,
    spec: &DomainClockTaskSpec,
    next_tick_id: &mut u64,
    advancement: DomainClockAdvancement,
    deliveries: &DomainClockProgressDeliveries,
    shutdown: &CancellationToken,
) -> Option<DomainClockProgress> {
    #[cfg(feature = "testing")]
    let progress_was_paused = service
        .inner
        .runtime
        .pause_domain_clock_progress_if_armed(
            domain_id,
            service.inner.consensus.local_node_id(),
            shutdown,
        )
        .await;
    if shutdown.is_cancelled() {
        return None;
    }
    let wall_clock = current_timestamp();
    let boundary = advancement.boundary();
    let tick = DomainTick {
        tick_id: boundary.tick_id(),
        logical_timestamp: boundary.logical_timestamp(),
        wall_clock,
        period: spec.period,
    };
    *next_tick_id = advancement.next_tick_id();
    let progress = DomainClockProgress {
        generation: spec.generation,
        authority_revision: spec.authority_revision,
        authority: spec.authority.clone(),
        tick,
    };
    service.handle_domain_clock_progress(
        spec.authority.node_id(),
        DomainClockProgressRequest {
            domain_id: domain_id.clone(),
            progress: progress.clone(),
        },
    );
    deliveries.publish(domain_id, &progress);
    #[cfg(feature = "testing")]
    if progress_was_paused {
        service.inner.runtime.mark_domain_clock_progress_delivered(
            domain_id,
            service.inner.consensus.local_node_id(),
        );
    }
    Some(progress)
}

pub(in crate::application) fn current_timestamp() -> Timestamp {
    Timestamp::try_from(nervix_primitives::time::system_time())
        .assured("node wall time fits the signed Unix-nanosecond coordinate")
}

/// How long it is until the wall-clock instant `due`, and nothing once it passed.
pub(in crate::application) fn time_until(due: Timestamp) -> Duration {
    due.as_datetime()
        .signed_duration_since(current_timestamp().as_datetime())
        .to_std()
        .unwrap_or(Duration::ZERO)
}

pub(in crate::application) fn subtract_timestamp_duration(
    timestamp: Timestamp,
    duration: Duration,
) -> Timestamp {
    // A skew window extends to the first representable instant when its lower edge would precede
    // the timestamp model's range.
    timestamp
        .checked_sub(duration)
        .unwrap_or_else(|_| Timestamp::from_unix_nanos(i64::MIN))
}

impl SessionServiceImpl {
    /// The live voters a domain's clock can run on. One that runs no graph, because it could not
    /// build the committed ones, holds no domain whose time it could advance, so it takes no clock
    /// while another live voter runs graphs.
    async fn domain_clock_authority_candidates(&self) -> DomainClockAuthorityCandidates {
        let without_graphs = self.incarnations_without_graphs();
        let gossip = self.inner.cluster.availability_state().await;
        let live_identities = gossip.live_identities();
        let live_node_ids = live_identities
            .iter()
            .map(|identity| identity.node_id().clone())
            .collect::<Vec<_>>();
        let voters = self
            .inner
            .consensus
            .live_voter_ids(live_node_ids)
            .await
            .into_iter()
            .collect::<BTreeSet<_>>();
        let mut live_voters = live_identities;
        live_voters.retain(|identity| voters.contains(identity.node_id()));
        let another_voter_runs_graphs = live_voters
            .iter()
            .any(|identity| !without_graphs.contains(identity));
        if another_voter_runs_graphs {
            live_voters.retain(|identity| !without_graphs.contains(identity));
        }
        DomainClockAuthorityCandidates::new(live_voters)
    }

    pub(in crate::application) async fn selected_domain_clock_authority(
        &self,
        domain_id: &DomainName,
    ) -> Option<ClusterNodeIdentity> {
        self.domain_clock_authority_candidates()
            .await
            .owner_for(domain_id)
    }

    /// Installs the authority fences of the committed `state` once this run holds a valid
    /// scheduler admission decision, then records its runtime revision once every domain clock on
    /// this node matches it. Receiver attachment reconciliation reads that installed phase
    /// independently of graph readiness.
    pub(in crate::application) fn install_committed_domain_clocks(
        &self,
        state: &ConsensusRuntimeState,
    ) {
        let Some(decision) = self.inner.runtime_admission.active_decision() else {
            return;
        };
        if state.revision < decision.basis.runtime_revision {
            return;
        }
        let installation = self.inner.runtime.install_committed_clock_authorities(
            state.revision,
            &state.domains,
            &state.domain_clock_authorities,
        );
        if let CommittedClockInstallation::Complete = installation {
            self.inner.application_progress.advance(
                nervix_interconnect::ApplicationProgressPhase::DomainClockInstalled,
                state.revision,
            );
        }
    }

    async fn reconcile_domain_clock_authorities(
        &self,
        term: u64,
        blocked_domains: &mut BTreeSet<DomainName>,
    ) -> ClockAuthorityWait {
        let state = self.inner.consensus.current_runtime_state().await;
        let candidates = self.domain_clock_authority_candidates().await;
        blocked_domains.retain(|domain| state.domains.contains_key(domain));
        for (domain_id, domain) in state.domains {
            nervix_primitives::task::consume_budget().await;
            if matches!(domain.config.pace, DomainPace::Unpaced)
                || matches!(domain.status, DomainStatus::Stopped)
            {
                blocked_domains.remove(&domain_id);
                continue;
            }
            let expected = state
                .domain_clock_authorities
                .get(&domain_id)
                .cloned()
                .unwrap_or_else(DomainClockAuthority::initial);
            let owner = candidates.owner_for(&domain_id);
            if expected.owner() == owner.as_ref() {
                blocked_domains.remove(&domain_id);
                continue;
            }
            if blocked_domains.contains(&domain_id)
                && self
                    .inner
                    .consensus
                    .current_domain_mutation(&domain_id)
                    .await
                    .is_some()
            {
                continue;
            }
            blocked_domains.remove(&domain_id);
            let attempted_under = self.inner.consensus.current_writable_tenure();
            let proposal = self
                .propose_domain_clock_authority(
                    domain_id.clone(),
                    domain.start_version,
                    expected,
                    owner,
                )
                .await;
            let Err(error) = proposal else {
                continue;
            };
            warn!(
                domain = domain_id.as_str(),
                error = %format_args!("{error:#}"),
                "failed to reconcile committed domain-clock authority"
            );
            match error.current_context() {
                ConsensusError::LeadershipLost {
                    observed: LeadershipObservation::UnconfirmedLease { term },
                } => {
                    return ClockAuthorityWait::Lease {
                        term: *term,
                        attempted_under,
                    };
                }
                ConsensusError::LeadershipLost { .. } => {
                    return ClockAuthorityWait::Leadership { term };
                }
                ConsensusError::LogRetentionSaturated { .. } => {
                    return ClockAuthorityWait::LogRoom { term };
                }
                ConsensusError::Conflict(_) => {
                    // The state machine refuses this command while a domain mutation is held.
                    // A command can hold the domain without changing its graph or clock.
                    blocked_domains.insert(domain_id);
                }
                _ => return ClockAuthorityWait::Halt,
            }
        }
        ClockAuthorityWait::Inputs
    }

    async fn wait_for_clock_mutation_release(
        &self,
        applied: &mut watch::Receiver<u64>,
        blocked_domains: &BTreeSet<DomainName>,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            applied.mark_unchanged();
            for domain in blocked_domains {
                nervix_primitives::task::consume_budget().await;
                if self
                    .inner
                    .consensus
                    .current_domain_mutation(domain)
                    .await
                    .is_none()
                {
                    return;
                }
            }
            applied
                .changed()
                .await
                .assured("the consensus store retains its applied sender for the server lifetime");
        }
    }

    /// Proposes one compare-and-set reassignment of a domain's committed clock authority.
    async fn propose_domain_clock_authority(
        &self,
        domain_id: DomainName,
        expected_start_version: u64,
        expected: DomainClockAuthority,
        owner: Option<ClusterNodeIdentity>,
    ) -> error_stack::Result<(), ConsensusError> {
        #[cfg(feature = "testing")]
        let probe = self
            .inner
            .runtime
            .clock_authority_proposal_probe(self.inner.consensus.local_node_id());
        #[cfg(feature = "testing")]
        if let Some(probe) = &probe {
            probe.proposing().await;
        }
        #[cfg(feature = "testing")]
        if self
            .inner
            .runtime
            .take_domain_clock_authority_proposal_rejection(self.inner.consensus.local_node_id())
        {
            return Err(error_stack::Report::new(
                self.inner.consensus.lapsed_lease_refusal(),
            ));
        }
        let outcome = self
            .inner
            .consensus
            .reconcile_domain_clock_authority(domain_id, expected_start_version, expected, owner)
            .await;
        #[cfg(feature = "testing")]
        if let Some(probe) = probe
            && outcome.as_ref().is_err_and(|error| {
                matches!(
                    error.current_context(),
                    ConsensusError::LeadershipLost {
                        observed: LeadershipObservation::UnconfirmedLease { .. },
                    }
                )
            })
        {
            probe.lease_refused();
        }
        outcome
    }

    pub(in crate::application) fn handle_domain_clock_progress(
        &self,
        authenticated_node: &ClusterNodeName,
        request: DomainClockProgressRequest,
    ) {
        if let Err(error) = self.inner.runtime.handle_domain_clock_progress(
            &request.domain_id,
            authenticated_node,
            &request.progress,
        ) {
            self.broadcast_error(format!(
                "failed to apply domain clock progress for '{}': {error:#}",
                request.domain_id.as_str(),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{Runtime, RuntimeEvent, report_observer::ReportLogObserver};

    #[nervix_primitives::test]
    async fn attachment_waits_for_the_committed_authority_to_return_to_the_transport() {
        use nervix_models::{ClusterNodeIncarnation, DomainClockAuthorityRevision};

        use crate::application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling};

        let ca = TestCertificateAuthority::generate();
        let authority = ClusterNodeName::parse("authority").assured("the test node name is valid");
        let receiver = ClusterNodeName::parse("receiver").assured("the test node name is valid");
        let authority_transport = ca.interconnect("clock", &authority).await;
        let receiver_transport = ca.interconnect("clock", &receiver).await;
        let (received, seen) = watch::channel(None);
        authority_transport
            .register_handler::<DomainClockAttachRequest, _, _>(move |_, request| {
                let received = received.clone();
                async move {
                    received.send_replace(Some(request));
                    DomainClockAttachReceipt::Registered
                }
            })
            .assured("the test authority registers its attachment handler once");

        receiver_transport.replace_live_nodes(&BTreeSet::from([receiver.clone()]));
        let request = DomainClockAttachRequest {
            domain_id: DomainName::parse("clock").assured("the test domain name is valid"),
            target: ClusterNodeIdentity::new(receiver.clone(), ClusterNodeIncarnation::new(1)),
            installed_revision: 1,
            generation: 1,
            authority_revision: DomainClockAuthorityRevision::INITIAL,
            authority: ClusterNodeIdentity::new(authority.clone(), ClusterNodeIncarnation::new(1)),
        };
        let shutdown = CancellationToken::new();
        {
            let attach =
                DomainClockAttachmentSender::send(&receiver_transport, &request, &shutdown);
            tokio::pin!(attach);
            assert!(
                futures_util::poll!(attach.as_mut()).is_pending(),
                "the committed attachment must wait while the authority is absent from the \
                 transport"
            );
            assert!(seen.borrow().is_none());

            receiver_transport.replace_live_nodes(&BTreeSet::from([receiver, authority.clone()]));
            receiver_transport
                .register_outbound_target(authority, authority_transport.local_addr().into());
            nervix_primitives::time::timeout(Duration::from_secs(30), attach)
                .await
                .assured("the attachment is answered after the authority rejoins");
        }
        assert_eq!(seen.borrow().as_ref(), Some(&request));

        receiver_transport.shutdown(test_teardown_ceiling()).await;
        authority_transport.shutdown(test_teardown_ceiling()).await;
    }

    #[nervix_primitives::test]
    async fn progress_resumes_when_the_same_clock_receiver_returns_to_membership() {
        use nervix_models::{ClusterNodeIncarnation, DomainClockAuthorityRevision};

        use crate::application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling};

        let ca = TestCertificateAuthority::generate();
        let authority = ClusterNodeName::parse("authority").assured("the test node name is valid");
        let receiver = ClusterNodeName::parse("receiver").assured("the test node name is valid");
        let sender = ca.interconnect("clock", &authority).await;
        let peer = ca.interconnect("clock", &receiver).await;
        let (observed, mut ticks) = watch::channel(0);
        peer.register_handler::<DomainClockProgressRequest, _, _>(move |_, request| {
            let observed = observed.clone();
            async move {
                observed.send_replace(request.progress.tick.tick_id);
            }
        })
        .assured("the test receiver registers its clock progress handler once");
        sender.register_outbound_target(receiver.clone(), peer.local_addr().into());

        let authority_identity =
            ClusterNodeIdentity::new(authority.clone(), ClusterNodeIncarnation::new(1));
        let domain_id = DomainName::parse("clock").assured("the test domain name is valid");
        let period = DomainClockPeriod::try_from(Duration::from_secs(1))
            .assured("one second is a valid clock period");
        let progress = |tick_id| DomainClockProgressRequest {
            domain_id: domain_id.clone(),
            progress: DomainClockProgress {
                generation: 1,
                authority_revision: DomainClockAuthorityRevision::INITIAL,
                authority: authority_identity.clone(),
                tick: DomainTick {
                    tick_id,
                    logical_timestamp: Timestamp::from_unix_nanos(0),
                    wall_clock: Timestamp::from_unix_nanos(0),
                    period,
                },
            },
        };
        let test_bound = Duration::from_secs(30);
        nervix_primitives::time::timeout(test_bound, sender.request(&receiver, progress(1)))
            .await
            .assured("the clock can reach the receiver within the test bound")
            .assured("the receiver accepted the first tick");
        assert_eq!(*ticks.borrow_and_update(), 1);
        let run = sender
            .peer_run(&receiver)
            .assured("the first tick authenticated the receiver");

        sender.replace_live_nodes(&BTreeSet::from([authority.clone()]));
        let (latest, pending) = watch::channel(None);
        latest.send_replace(Some(progress(2)));
        latest.send_replace(Some(progress(3)));
        let shutdown = CancellationToken::new();
        #[cfg(feature = "testing")]
        let fault_injection = crate::ConfiguredFaultInjection::default();
        let delivery = DomainClockProgressDelivery::run(
            &sender,
            #[cfg(feature = "testing")]
            &fault_injection,
            DomainClockAttachmentTarget {
                identity: ClusterNodeIdentity::new(
                    receiver.clone(),
                    ClusterNodeIncarnation::new(1),
                ),
                revision: 1,
                peer_process_epoch: run,
                lifetime: CancellationToken::new(),
            },
            pending,
            shutdown.clone(),
        );
        tokio::pin!(delivery);
        assert!(
            futures_util::poll!(delivery.as_mut()).is_pending(),
            "the attachment must survive the transport marking its receiver unavailable"
        );

        sender.replace_live_nodes(&BTreeSet::from([authority, receiver.clone()]));
        sender.register_outbound_target(receiver, peer.local_addr().into());
        let tick = nervix_primitives::time::timeout(test_bound, async {
            nervix_primitives::select! {
                () = &mut delivery => panic!("the clock delivery ended before the receiver got a tick"),
                changed = ticks.changed() => {
                    changed.assured("the test receiver retains its tick sender");
                    *ticks.borrow_and_update()
                }
            }
        })
        .await
        .assured("the same receiver gets the latest tick after rejoining");
        assert_eq!(tick, 3);

        shutdown.cancel();
        delivery.await;
        sender.shutdown(test_teardown_ceiling()).await;
        peer.shutdown(test_teardown_ceiling()).await;
    }

    #[nervix_primitives::test]
    async fn runtime_report_chain_clock_events_and_logs() {
        let runtime = Runtime::default();
        let mut events = runtime.subscribe_events();
        let domain = DomainName::parse("orders").assured("the fixture domain name is valid");
        let clock = DomainClockState::new(
            Timestamp::from_unix_nanos(0),
            Timestamp::from_unix_nanos(i64::MAX),
            nervix_models::DomainTimeRate::ONE,
        );
        let period = DomainClockPeriod::try_from(Duration::from_nanos(1))
            .assured("the fixture clock has a positive period");
        let Err(error) = clock.tick_boundary(period, 2) else {
            panic!("the second tick exceeds the timestamp range");
        };
        let chain = "domain clock tick boundary leaves the signed Unix-nanosecond range: \
                     timestamp arithmetic leaves the signed Unix-nanosecond range";
        let mut logs = ReportLogObserver::new();
        for (operation, message) in [
            ("projection", "domain clock arithmetic failed"),
            ("cadence", "domain clock cadence failed"),
            ("boundary", "domain clock boundary arithmetic failed"),
            ("projection", "domain clock projection failed"),
            ("rate conversion", "domain clock rate conversion failed"),
        ] {
            logs.observe(async {
                runtime.report_domain_clock_failure(&domain, operation, &error, message);
            })
            .await;
            let RuntimeEvent::Error(event) =
                nervix_primitives::time::timeout(Duration::from_secs(1), events.recv())
                    .await
                    .assured("the clock failure is queued before its observation deadline")
                    .assured("each clock failure publishes its report");
            // A clock failure is no classified error of a graph node.
            assert_eq!(
                event.message,
                format!("domain clock {operation} for 'orders' failed: {chain}")
            );
            assert_eq!(event.error, None);
            assert_eq!(logs.next(message).fields["error"], chain);
        }
    }

    /// The committed authority of `domain` once `owner` holds it at a revision newer than `after`,
    /// or nothing if that does not happen within ten seconds.
    #[cfg(feature = "testing")]
    async fn committed_owner_after(
        service: &SessionServiceImpl,
        domain: &DomainName,
        owner: &ClusterNodeIdentity,
        after: nervix_models::DomainClockAuthorityRevision,
        domain_changes: &mut watch::Receiver<u64>,
    ) -> Option<DomainClockAuthority> {
        let committed = nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let state = service.inner.consensus.current_runtime_state().await;
                if let Some(authority) = state.domain_clock_authorities.get(domain)
                    && authority.owner() == Some(owner)
                    && authority.revision().get() > after.get()
                {
                    return authority.clone();
                }
                domain_changes
                    .changed()
                    .await
                    .assured("the consensus store retains its domain sender for its lifetime");
            }
        })
        .await;
        committed.ok()
    }

    /// A leader whose proposal Raft refuses restores the domain's clock without a retry cadence.
    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn leader_retries_an_authority_reassignment_its_leadership_refused() {
        use nervix_models::ClusterNodeIncarnation;
        use nervix_recovery::Discarded as _;

        use crate::application::test_fixtures::{
            TestService, build_test_service_with_fault_injection,
        };

        let fault_injection = crate::FaultInjection::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_fault_injection(true, fault_injection.clone()).await;
        let domain = DomainName::parse("default").assured("the test domain name is valid");
        let departed = ClusterNodeIdentity::new(
            ClusterNodeName::parse("departed").assured("the fixture node name is valid"),
            ClusterNodeIncarnation::new(1),
        );
        // Gossip publishes the local node once after it starts. A START chooses the clock
        // authority of the paced domain among the published nodes, and waiting for that
        // publication settles the cluster before testing the wait after refusal.
        let mut live_nodes = service.inner.cluster.subscribe_live_node_states().await;
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if !live_nodes.borrow_and_update().is_empty() {
                    return;
                }
                live_nodes
                    .changed()
                    .await
                    .assured("the cluster handle retains its gossip sender for its lifetime");
            }
        })
        .await
        .assured("gossip publishes the local node within its first rounds");
        service.test_start_domain("default").await;
        // The started domain's clock then belongs to a node that left the cluster.
        let state = service.inner.consensus.current_runtime_state().await;
        let started_version = state
            .domains
            .get(&domain)
            .assured("the started domain remains committed")
            .start_version;
        let started = state
            .domain_clock_authorities
            .get(&domain)
            .cloned()
            .assured("the START of a paced domain commits its clock authority");
        service
            .inner
            .consensus
            .reconcile_domain_clock_authority(
                domain.clone(),
                started_version,
                started.clone(),
                Some(departed.clone()),
            )
            .await
            .assured("the single-node leader commits the reassignment it proposes");
        let departed_at = started
            .revision()
            .checked_next()
            .assured("the fixture authority revision is far below its bound");
        let local = service.inner.cluster.local_node_identity().await;
        let mut domain_changes = service.inner.consensus.subscribe_domains();
        let shutdown = CancellationToken::new();
        let reconciliation = nervix_primitives::task::spawn(
            run_domain_clock_authority_reconciliation(service.clone(), shutdown.clone()),
        );
        // The running leader first replaces the departed authority with itself. Its first passes
        // also consume the changes it observed when it subscribed.
        let settled =
            committed_owner_after(&service, &domain, &local, departed_at, &mut domain_changes)
                .await
                .assured("the running leader replaces the departed authority with itself");

        // A reassignment back to the departed node is the last change the loop observes. Raft
        // then refuses the leader's next proposal, so only a retry can restore its authority.
        fault_injection.reject_next_domain_clock_authority_proposal_on(local.node_id().clone());
        let state = service.inner.consensus.current_runtime_state().await;
        let start_version = state
            .domains
            .get(&domain)
            .assured("the started domain remains committed")
            .start_version;
        service
            .inner
            .consensus
            .reconcile_domain_clock_authority(
                domain.clone(),
                start_version,
                settled.clone(),
                Some(departed.clone()),
            )
            .await
            .assured("the single-node leader commits the reassignment it proposes");
        let departed_revision = settled
            .revision()
            .checked_next()
            .assured("the fixture authority revision is far below its bound");
        let restored = committed_owner_after(
            &service,
            &domain,
            &local,
            departed_revision,
            &mut domain_changes,
        )
        .await;
        shutdown.cancel();
        reconciliation
            .await
            .assured("the reconciliation ends without panicking once its shutdown is cancelled");

        assert!(
            restored.is_some(),
            "the leader never reassigned the authority after Raft refused its proposal"
        );
        assert!(
            !fault_injection.domain_clock_authority_proposal_rejection_is_armed(local.node_id()),
            "the refusal was never consumed, so the test did not exercise a refused proposal"
        );
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}
