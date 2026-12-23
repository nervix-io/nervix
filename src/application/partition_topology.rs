//! Leader-owned observation and atomic publication of external partition topology.
//!
//! Layer: control plane.
//! - **Owns.** Branch observation lifetimes, captured-input publication and leader-tenure fencing,
//!   and the supervisor that starts and stops the watchers as the committed schedule, the leadership
//!   and each watcher's own end announce.
//! - **Depends on.** Pure source/grouping plans, connector partition inspectors with the host handle
//!   it builds for them from the node's executor and outward TLS policy, and consensus.
//! - **Must not know.** Record routing, broker offset ownership, branch actors or key state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the observation and publication boundary"
    )
)]

use std::{
    collections::BTreeMap,
    future::{Future, pending},
    num::NonZeroU32,
};

use error_stack::{Report, ResultExt as _};
use futures_util::{FutureExt as _, StreamExt as _, stream::FuturesUnordered};
use meticulous::OptionExt as _;
use nervix_connector::{ClientResourceMounts, PartitionInspectorHost};
use nervix_connector_kafka::TopicPartitionInspector;
use nervix_connector_pulsar::PulsarTopicPartitionInspector;
use nervix_consensus::{
    ConsensusConflict, ConsensusError, DomainPlanningInputs, LeaderTenure, RaftTopologyWatcher,
};
use nervix_interconnect::EntityGatePurpose;
use nervix_models::{
    ClusterSchedule, DomainName, ExternalPartitionSet, IngestorName, ParametrizerName,
    ScheduledDomain, SourcePartitionObservation,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, watch},
    time::sleep,
};
use thiserror::Error;
use tracing::debug;

use super::{
    background_task::BackgroundTask,
    entity_gate::{ClusterEntityGate, ClusterEntityGateScope, EntityGateParticipants, GateHolder},
    ownership_handoff::{
        MovePlan, MoveWriter, PlannedMoveCommit, mark_complete_ownership_transitions, new_move_id,
        planned_move_change,
    },
    schedule_planning::DomainSchedulePlanningSnapshot,
    session_service::SessionServiceImpl,
};
use crate::{
    registry::{
        ActiveGraph, EntityGatePlan, KafkaPartitionSourcePlan, PartitionSourcePlan,
        PartitionSourceSpec, PulsarPartitionSourcePlan, ScheduleDelta, decide_partition_topology,
        partition_source_specs,
    },
    task_shutdown::JoinShutdown as _,
};

#[cfg(all(test, feature = "shuttle"))]
#[path = "partition_topology_shuttle_tests.rs"]
mod shuttle_tests;

/// What one watcher observes for: an inherited parametrizer and its producers, or one ingestor
/// whose readers are dealt its source's partitions without an inherited parametrizer (Kafka domain
/// offsets and Pulsar `INSTANCES PER TRANSPORT PARTITION`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum ObservationSubject {
    Parametrizer(ParametrizerName),
    Readers(IngestorName),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct WatcherKey {
    domain: DomainName,
    subject: ObservationSubject,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WatcherSpec {
    key: WatcherKey,
    sources: Vec<PartitionSourceSpec>,
}

struct Watcher {
    spec: WatcherSpec,
    task: BackgroundTask,
}

enum Observer {
    Kafka {
        inspector: TopicPartitionInspector,
        topic: String,
    },
    Pulsar(PulsarTopicPartitionInspector),
}

struct ConnectedSource {
    observer: Observer,
    _mounts: Vec<Arc<ClientResourceMounts>>,
}

#[derive(Debug, Error)]
enum ObservationError {
    #[error("external partition observation failed for ingestor '{ingestor}' in domain '{domain}'")]
    Source {
        domain: DomainName,
        ingestor: IngestorName,
    },
    #[error("{connector} metadata did not enumerate consecutive nonnegative partition coordinates", connector = nervix_models::ConnectorKind::Kafka)]
    KafkaCoordinates,
    #[error("partition topology could not be published for domain '{domain}'")]
    Publication { domain: DomainName },
}

enum ObservationPublication {
    Unchanged,
    Published,
    WaitingForTransaction,
}

fn watcher_specs(
    schedule: &ClusterSchedule,
) -> Result<BTreeMap<WatcherKey, WatcherSpec>, Report<crate::registry::RegistryError>> {
    let mut desired = BTreeMap::<WatcherKey, WatcherSpec>::new();
    for domain in schedule.domains.values() {
        for source in partition_source_specs(domain.domain(), &domain.schedule)?.into_values() {
            let subjects = if source.parametrizers.is_empty() {
                vec![ObservationSubject::Readers(source.ingestor.clone())]
            } else {
                source
                    .parametrizers
                    .iter()
                    .cloned()
                    .map(ObservationSubject::Parametrizer)
                    .collect()
            };
            for subject in subjects {
                let key = WatcherKey {
                    domain: domain.domain().clone(),
                    subject,
                };
                desired
                    .entry(key.clone())
                    .or_insert_with(|| WatcherSpec {
                        key,
                        sources: Vec::new(),
                    })
                    .sources
                    .push(source.clone());
            }
        }
    }
    Ok(desired)
}

impl ConnectedSource {
    async fn connect(
        service: &SessionServiceImpl,
        domain: &DomainName,
        spec: &PartitionSourceSpec,
    ) -> Result<Self, Report<ObservationError>> {
        let context = || ObservationError::Source {
            domain: domain.clone(),
            ingestor: spec.ingestor.clone(),
        };
        let client = match &spec.source {
            PartitionSourcePlan::Kafka(KafkaPartitionSourcePlan::Topic { client, .. })
            | PartitionSourcePlan::Pulsar(PulsarPartitionSourcePlan::Topic { client, .. }) => {
                client
            }
        };
        let resolved = service
            .inner
            .runtime
            .resolve_client_config(domain, client.mount.as_ref(), &client.config)
            .change_context_lazy(context)?;
        let host = PartitionInspectorHost::new(
            service.inner.runtime.executor().clone(),
            service.inner.runtime.outward_tls().clone(),
        );
        let observer = match &spec.source {
            PartitionSourcePlan::Kafka(KafkaPartitionSourcePlan::Topic { topic, .. }) => {
                Observer::Kafka {
                    inspector: TopicPartitionInspector::new(
                        &resolved.entries,
                        format!(
                            "nervix_partition_observer_{}_{}",
                            domain.as_str(),
                            spec.ingestor.as_str()
                        ),
                        &host,
                    )
                    .await
                    .change_context_lazy(context)?,
                    topic: topic.as_str().to_string(),
                }
            }
            PartitionSourcePlan::Pulsar(PulsarPartitionSourcePlan::Topic { topic, .. }) => {
                Observer::Pulsar(
                    PulsarTopicPartitionInspector::connect(&resolved.entries, topic, &host)
                        .await
                        .change_context_lazy(context)?,
                )
            }
        };
        Ok(Self {
            observer,
            _mounts: resolved.mounts.into_iter().collect(),
        })
    }

    async fn observe(
        &self,
        domain: &DomainName,
        spec: &PartitionSourceSpec,
    ) -> Result<Option<ExternalPartitionSet>, Report<ObservationError>> {
        let context = || ObservationError::Source {
            domain: domain.clone(),
            ingestor: spec.ingestor.clone(),
        };
        match &self.observer {
            Observer::Pulsar(inspector) => inspector
                .partitions()
                .await
                .map(Some)
                .change_context_lazy(context),
            Observer::Kafka { inspector, topic } => {
                let mut partitions = match inspector.partitions(topic).await {
                    Ok(partitions) => partitions,
                    Err(error) if error.current_context().is_missing_topic() => return Ok(None),
                    Err(error) => return Err(error.change_context(context())),
                };
                partitions.sort_unstable();
                if partitions
                    .iter()
                    .enumerate()
                    .any(|(index, partition)| usize::try_from(*partition).ok() != Some(index))
                {
                    return Err(
                        Report::new(ObservationError::KafkaCoordinates).change_context(context())
                    );
                }
                let count = u32::try_from(partitions.len()).change_context_lazy(context)?;
                Ok(NonZeroU32::new(count).map(ExternalPartitionSet::Partitioned))
            }
        }
    }
}

impl SessionServiceImpl {
    async fn drain_observed_partition_update(
        &self,
        domain: &DomainName,
        existing: &ScheduledDomain,
        next: &ScheduledDomain,
    ) -> Result<Option<ClusterEntityGate>, Report<ObservationError>> {
        let entities = ScheduleDelta::classify(existing, next).entity_gate_entities();
        if entities.is_empty() {
            return Ok(None);
        }
        let plan =
            EntityGatePlan::for_model_change(Some(&existing.schedule), entities.clone(), entities);
        let purpose =
            if ScheduleDelta::changes_a_partition_count(&existing.schedule, &next.schedule) {
                EntityGatePurpose::PartitionChange
            } else {
                EntityGatePurpose::ModelAlteration
            };
        let context = || ObservationError::Publication {
            domain: domain.clone(),
        };
        let deadline =
            nervix_primitives::time::Instant::now() + self.inner.runtime.entity_gate_deadline();
        let gate = self
            .engage_cluster_entity_gates_in_order(
                ClusterEntityGateScope {
                    domain,
                    relays: plan.relays(),
                    targets: plan.targets(),
                    purpose,
                    holder: GateHolder::Coordinator,
                    participants: EntityGateParticipants::EveryAvailableNode,
                    carriers: &plan.record_carriers(Some(existing)),
                    engagement_order: &plan.engagement_order(Some(existing)),
                },
                &plan.hold_order(Some(existing)),
                deadline,
                None,
            )
            .await
            .change_context_lazy(context)?;
        #[cfg(feature = "testing")]
        self.inner.runtime.pause_entity_gate_if_armed(domain).await;
        self.wait_for_cluster_entity_drain(
            &gate,
            plan.relays(),
            plan.targets(),
            purpose,
            &[],
            deadline,
        )
        .await
        .change_context_lazy(context)?;
        Ok(Some(gate))
    }

    async fn publish_observed_partition_update(
        &self,
        tenure: LeaderTenure,
        inputs: &DomainPlanningInputs,
        planning: &DomainSchedulePlanningSnapshot,
        mut next: ScheduledDomain,
    ) -> Result<ObservationPublication, Report<ObservationError>> {
        let existing = inputs
            .scheduled()
            .verified("the observer captured an active schedule");
        if &next == existing {
            return Ok(ObservationPublication::Unchanged);
        }
        let domain = next.domain().clone();
        if self
            .inner
            .consensus
            .partition_topology_commit_pending(&domain)
        {
            return Ok(ObservationPublication::WaitingForTransaction);
        }
        let context = || ObservationError::Publication {
            domain: domain.clone(),
        };
        mark_complete_ownership_transitions(Some(existing), &mut next, new_move_id());
        let change = planned_move_change(inputs, &next);
        let gate = self
            .drain_observed_partition_update(&domain, existing, &next)
            .await?;
        let mut handoff = self
            .begin_planned_ownership_handoff(
                &domain,
                Some(existing),
                Some(&next),
                MovePlan {
                    change: &change,
                    writer: MoveWriter::PartitionTopology,
                },
            )
            .await
            .change_context_lazy(context)?;
        let committed = async {
            // The topology update is the write that switches the move its handoff recorded.
            let change = match &handoff {
                Some(handoff) => handoff.switching(change),
                None => change,
            };
            self.validate_domain_reads(&change.reads)
                .change_context_lazy(context)?;
            planning
                .validate_eligibility(self, change.reads.counted_nodes())
                .await
                .change_context_lazy(context)?;
            if self.inner.consensus.current_leader_tenure().as_ref() != Some(&tenure) {
                return Ok(ObservationPublication::Unchanged);
            }
            let written = self
                .inner
                .consensus
                .update_partition_topology(tenure, change)
                .await;
            match written {
                Ok(_) => Ok(ObservationPublication::Published),
                Err(error)
                    if matches!(
                        error.current_context(),
                        ConsensusError::Conflict(
                            ConsensusConflict::PartitionTopologyCommitPending { .. }
                        )
                    ) =>
                {
                    Ok(ObservationPublication::WaitingForTransaction)
                }
                Err(error) => Err(error.change_context(context())),
            }
        }
        .await;
        match committed {
            Ok(ObservationPublication::Published) => {}
            result => {
                if let Some(handoff) = handoff.take() {
                    let commit = match &result {
                        Ok(_) => PlannedMoveCommit::NotRecorded,
                        Err(error) => PlannedMoveCommit::of_failed_commit(error),
                    };
                    self.abort_planned_ownership_handoff(handoff, None, commit)
                        .await;
                }
                if matches!(&result, Ok(ObservationPublication::WaitingForTransaction))
                    && let Some(gate) = gate
                {
                    self.release_cluster_entity_gates(gate).await;
                }
                return result;
            }
        }
        if let Err(error) = self.apply_current_cluster_state().await {
            if let Some(handoff) = handoff.take() {
                self.hold_planned_ownership_handoff_until_applied(&domain, handoff, &error, None);
            }
            return Err(error.change_context(context()));
        }
        if let Some(handoff) = handoff {
            self.finish_planned_ownership_handoff(&domain, handoff, None)
                .await
                .change_context_lazy(context)?;
        }
        if let Some(gate) = gate {
            self.release_cluster_entity_gates(gate).await;
        }
        Ok(ObservationPublication::Published)
    }
}

impl WatcherSpec {
    async fn run(self, service: SessionServiceImpl, cancel: CancellationToken) {
        let domain = &self.key.domain;
        let interval = if self
            .sources
            .iter()
            .any(|source| matches!(source.source, PartitionSourcePlan::Kafka(_)))
        {
            service
                .inner
                .operational
                .control_plane
                .kafka_partition_watch_interval()
        } else {
            service.inner.runtime.partition_topology_poll_interval()
        };
        let mut connected = BTreeMap::<IngestorName, ConnectedSource>::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(tenure) = service.inner.consensus.current_leader_tenure() else {
                break;
            };
            if tenure.leader_id() != service.inner.consensus.local_node_id() {
                break;
            }
            // Capture before connecting or polling. Every external result belongs to this one
            // configuration, schedule, placement topology and leader tenure.
            let inputs = service.inner.consensus.domain_planning_inputs(domain).await;
            let Some(scheduled) = inputs.scheduled() else {
                break;
            };
            let existing = &scheduled.schedule;
            let specs = match partition_source_specs(domain, existing) {
                Ok(specs) => specs,
                Err(error) => {
                    service.broadcast_error(format!("{error:#}"));
                    break;
                }
            };
            if self
                .sources
                .iter()
                .any(|spec| specs.get(&spec.ingestor) != Some(spec))
            {
                break;
            }
            let mut observations = existing.partition_topology.sources.clone();
            for spec in &self.sources {
                let operation = async {
                    if !connected.contains_key(&spec.ingestor) {
                        let source = ConnectedSource::connect(&service, domain, spec).await?;
                        connected.insert(spec.ingestor.clone(), source);
                    }
                    connected
                        .get(&spec.ingestor)
                        .verified("the connection was just installed")
                        .observe(domain, spec)
                        .await
                };
                let observation = nervix_primitives::select! {
                    _ = cancel.cancelled() => return,
                    _ = service.inner.drain_support_shutdown.cancelled() => return,
                    observation = operation => observation,
                };
                match observation {
                    Ok(partitions) => {
                        let epoch = match existing.partition_topology.sources.get(&spec.ingestor) {
                            Some(source) => source.epoch,
                            None => 0,
                        };
                        observations.insert(
                            spec.ingestor.clone(),
                            SourcePartitionObservation {
                                configuration: spec.fingerprint,
                                partitions,
                                epoch,
                            },
                        );
                    }
                    Err(error) => {
                        service.broadcast_error(format!(
                            "ingestor '{}' partition observation failure in domain '{}': {error:#}",
                            spec.ingestor, domain
                        ));
                        connected.remove(&spec.ingestor);
                    }
                }
            }
            let decision = decide_partition_topology(
                existing,
                &specs,
                &existing.partition_topology,
                &observations,
            );
            if decision.topology == existing.partition_topology {
                nervix_primitives::select! {
                    _ = cancel.cancelled() => break,
                    _ = service.inner.drain_support_shutdown.cancelled() => break,
                    _ = nervix_primitives::declare_timer!(outside, "Asks the broker for a topic's partitions", sleep(interval)) => {},
                }
                continue;
            }
            // A scenario can hold what the watcher observed before it is published, so the
            // domain's units wait for partitions the cluster has not committed yet.
            #[cfg(feature = "testing")]
            nervix_primitives::select! {
                _ = cancel.cancelled() => return,
                _ = service.inner.drain_support_shutdown.cancelled() => return,
                _ = service
                    .inner
                    .runtime
                    .fault_injection()
                    .hold_partition_observation_if_armed(domain) => {},
            }
            let publish = async {
                let graph = ActiveGraph::from_scheduled_models(scheduled).change_context(
                    ObservationError::Publication {
                        domain: domain.clone(),
                    },
                )?;
                let planning = service
                    .capture_domain_schedule_planning_snapshot(&inputs)
                    .await;
                let prepared = planning
                    .prepare_observed(
                        &inputs,
                        domain,
                        Some(graph),
                        Some(scheduled),
                        Some(&decision.topology),
                    )
                    .change_context(ObservationError::Publication {
                        domain: domain.clone(),
                    })?;
                let next = prepared
                    .schedule
                    .verified("a supplied active graph produces a schedule");
                let publication = service
                    .publish_observed_partition_update(tenure, &inputs, &planning, next)
                    .await?;
                if matches!(publication, ObservationPublication::Published) {
                    for (name, error) in &decision.errors {
                        service.broadcast_error(format!(
                            "ingestor '{name}' partition observation failure in domain \
                             '{domain}': {error}"
                        ));
                    }
                }
                Ok::<_, Report<ObservationError>>(publication)
            };
            let result = nervix_primitives::select! {
                _ = cancel.cancelled() => return,
                _ = service.inner.drain_support_shutdown.cancelled() => return,
                result = publish => result,
            };
            match result {
                Ok(ObservationPublication::WaitingForTransaction) => {
                    let ready = nervix_primitives::select! {
                        _ = cancel.cancelled() => return,
                        _ = service.inner.drain_support_shutdown.cancelled() => return,
                        ready = service.inner.consensus.wait_for_partition_topology_turn(domain) => ready,
                    };
                    if !ready {
                        return;
                    }
                    // The old observation was planned from the schedule that the transaction may
                    // have changed. Read the sources again against the current schedule.
                    continue;
                }
                Ok(ObservationPublication::Unchanged | ObservationPublication::Published) => {}
                Err(error) => service.broadcast_error(format!("{error:#}")),
            }
            nervix_primitives::select! {
                _ = cancel.cancelled() => break,
                _ = service.inner.drain_support_shutdown.cancelled() => break,
                _ = nervix_primitives::declare_timer!(outside, "Asks the broker for a topic's partitions", sleep(interval)) => {},
            }
        }
    }
}

/// What the supervisor read in its last pass: the committed schedule's revision and the
/// leadership it observed. A watcher ends by itself only when these change, when the node stops,
/// or by a panic, so the supervisor starts a watcher that ended by itself again only once these
/// change. A panic is a fatal error for the node, never a reason to start the watcher again, and
/// the watcher retries its known transient failures itself, at its broker poll.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SupervisorInputs {
    schedule: u64,
    leadership: Option<LeaderTenure>,
}

/// What announces a change of leadership to the supervisor.
trait LeadershipChanges {
    /// Resolves once the leadership may have changed, or with `false` once the Raft core stopped.
    fn changed(&mut self) -> impl Future<Output = bool> + Send + '_;
}

impl LeadershipChanges for RaftTopologyWatcher {
    fn changed(&mut self) -> impl Future<Output = bool> + Send + '_ {
        RaftTopologyWatcher::changed(self)
    }
}

/// What ended the supervisor's wait.
#[derive(Debug, Default)]
struct SupervisorWake {
    /// The watchers that ended by themselves, which the wait removed.
    ended: Vec<WatcherKey>,
    /// The schedule's publisher or the Raft core stopped.
    closed: bool,
}

/// The first input that ended a supervisor's wait.
enum FirstInput {
    Schedule(bool),
    Leadership(bool),
    Ended(WatcherKey),
}

/// Waits for the first input that can change which watchers should run: the committed schedule,
/// the leadership, or a watcher that ended by itself. It then takes every other input that already
/// arrived, so inputs that arrive together cost one pass. The caller marked the schedule seen
/// before its pass read it, so a change during the pass ends this wait at once.
async fn wait_for_supervisor_inputs(
    schedule: &mut watch::Receiver<u64>,
    leadership: &mut impl LeadershipChanges,
    watchers: &mut BTreeMap<WatcherKey, Watcher>,
) -> SupervisorWake {
    let first = nervix_primitives::select! {
        changed = schedule.changed() => FirstInput::Schedule(changed.is_ok()),
        open = leadership.changed() => FirstInput::Leadership(open),
        key = watcher_end(watchers) => FirstInput::Ended(key),
    };
    let mut wake = SupervisorWake::default();
    match first {
        FirstInput::Schedule(open) | FirstInput::Leadership(open) => wake.closed = !open,
        FirstInput::Ended(key) => {
            // The task already ended, so it is dropped rather than stopped.
            watchers.remove(&key);
            wake.ended.push(key);
        }
    }
    while let Some(key) = watcher_end(watchers).now_or_never() {
        watchers.remove(&key);
        wake.ended.push(key);
    }
    if leadership.changed().now_or_never() == Some(false) {
        wake.closed = true;
    }
    wake
}

/// Resolves with the key of the first watcher whose task ended, and never while none runs. Its
/// caller removes that watcher, so no task's end is awaited twice.
async fn watcher_end(watchers: &mut BTreeMap<WatcherKey, Watcher>) -> WatcherKey {
    let mut ends = watchers
        .iter_mut()
        .map(|(key, watcher)| async move {
            (&mut watcher.task.handle)
                .join_after_shutdown("partition topology watcher")
                .await;
            key.clone()
        })
        .collect::<FuturesUnordered<_>>();
    match ends.next().await {
        Some(key) => key,
        None => pending().await,
    }
}

pub(in crate::application) async fn run_partition_topology_watchers(
    service: SessionServiceImpl,
    shutdown: CancellationToken,
) {
    let consensus = &service.inner.consensus;
    let local = consensus.local_node_id().clone();
    let mut schedule_rx = consensus.subscribe_schedule();
    let mut topology = consensus.subscribe_topology();
    let mut watchers = BTreeMap::<WatcherKey, Watcher>::new();
    // Watchers that ended by themselves, with the inputs they ended under.
    let mut ended = BTreeMap::<WatcherKey, SupervisorInputs>::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Registers for the schedule before reading it; the leadership watch counts every server
        // state it has not returned yet.
        let inputs = SupervisorInputs {
            schedule: *schedule_rx.borrow_and_update(),
            leadership: topology.leader_tenure(),
        };
        let schedule = consensus.current_schedule().await;
        let leading = inputs
            .leadership
            .as_ref()
            .is_some_and(|tenure| tenure.leader_id() == &local);
        let desired = if leading {
            watcher_specs(&schedule)
        } else {
            Ok(BTreeMap::new())
        };
        match desired {
            Ok(desired) => {
                ended.retain(|_, under| *under == inputs);
                let stale = watchers
                    .iter()
                    .filter(|(key, watcher)| desired.get(*key) != Some(&watcher.spec))
                    .map(|(key, _)| key.clone())
                    .collect::<Vec<_>>();
                for key in stale {
                    if let Some(watcher) = watchers.remove(&key) {
                        debug!(
                            domain = key.domain.as_str(),
                            subject = ?key.subject,
                            "stops a partition topology watcher"
                        );
                        watcher.task.stop().await;
                    }
                }
                for (key, spec) in desired {
                    if watchers.contains_key(&key) || ended.contains_key(&key) {
                        continue;
                    }
                    debug!(
                        domain = key.domain.as_str(),
                        subject = ?key.subject,
                        "starts a partition topology watcher"
                    );
                    let cancel = CancellationToken::new();
                    let handle = nervix_primitives::task::spawn(
                        spec.clone().run(service.clone(), cancel.clone()),
                    );
                    watchers.insert(
                        key,
                        Watcher {
                            spec,
                            task: BackgroundTask { cancel, handle },
                        },
                    );
                }
            }
            Err(error) => service.broadcast_error(format!("{error:#}")),
        }
        let wake = nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            wake = wait_for_supervisor_inputs(&mut schedule_rx, &mut topology, &mut watchers) => wake,
        };
        for key in wake.ended {
            debug!(
                domain = key.domain.as_str(),
                subject = ?key.subject,
                "a partition topology watcher ended by itself"
            );
            ended.insert(key, inputs.clone());
        }
        if wake.closed {
            break;
        }
    }
    for watcher in watchers.into_values() {
        watcher.task.stop().await;
    }
}
