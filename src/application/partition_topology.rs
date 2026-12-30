//! Leader-owned observation and atomic publication of external partition topology.
//!
//! Layer: control plane.
//! - **Owns.** Branch observation lifetimes, captured-input publication and leader-tenure fencing,
//!   what a publication checks before it closes a gate, and the supervisor that starts and stops the
//!   watchers as the committed schedule, the leadership and each watcher's own end announce.
//! - **Depends on.** Pure source/grouping plans, connector partition inspectors with the host handle
//!   it builds for them from the node's executor and outward TLS policy, consensus, and its own
//!   parts that compare the inputs of two tries, order the publications of several watchers, rehearse
//!   a failed publication and decide when it is tried again.
//! - **Must not know.** Record routing, broker offset ownership, branch actors or key state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the observation and publication boundary"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::{Future, pending},
    num::NonZeroU32,
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use futures_util::{FutureExt as _, StreamExt as _, stream::FuturesUnordered};
use meticulous::OptionExt as _;
use nervix_connector::{ClientResourceMounts, PartitionInspectorHost};
use nervix_connector_kafka::TopicPartitionInspector;
use nervix_connector_pulsar::PulsarTopicPartitionInspector;
use nervix_consensus::{
    ConsensusConflict, ConsensusError, DomainChange, LeaderTenure, RaftTopologyWatcher,
};
use nervix_interconnect::EntityGatePurpose;
use nervix_models::{
    ClusterNodeName, ClusterSchedule, DomainName, DomainNodeRef, ExternalPartitionSet,
    IngestorName, MemoryWarnings, NodeUnitRef, ParametrizerName, PartitionTopology,
    ScheduledDomain, SourcePartitionObservation,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, watch},
    time::sleep,
};
use thiserror::Error;
use tracing::{debug, info, warn};

use self::{
    inputs::{ClusterInputChanges, ClusterInputs},
    rehearsal::RehearsedPublication,
    retry::{Failure, Observation, PassEnd, PublicationRetry, TryInputs, Watch, follow},
    turns::PublicationTurns,
};
use super::{
    background_task::BackgroundTask,
    entity_gate::{ClusterEntityGate, ClusterEntityGateScope, EntityGateParticipants, GateHolder},
    ownership_handoff::{
        MovePlan, MoveWriter, PlannedMoveCommit, mark_complete_ownership_transitions, new_move_id,
        planned_move_change, planned_ownership_moves,
    },
    schedule_planning::{DomainSchedulePlanningSnapshot, SchedulePlanningStale},
    session_service::SessionServiceImpl,
};
use crate::{
    registry::{
        ActiveGraph, EntityGatePlan, KafkaPartitionSourcePlan, PartitionSourcePlan,
        PartitionSourceSpec, PublicationRehearsal, PulsarPartitionSourcePlan, ScheduleDelta,
        decide_partition_topology, partition_source_specs,
    },
    task_shutdown::JoinShutdown as _,
};

mod inputs;
mod rehearsal;
mod retry;
mod turns;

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

const fn assert_partition_inspector_declarations<I: nervix_connector::PartitionInspector>() {
    assert!(
        I::DEFINED_NAMES.const_eq(&nervix_models::defined_names(I::CONNECTOR)),
        "partition inspector declarations must match the vocabulary declaration for its connector"
    );
}

const _: () = {
    assert_partition_inspector_declarations::<TopicPartitionInspector>();
    assert_partition_inspector_declarations::<PulsarTopicPartitionInspector>();
};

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
    #[error("node '{node}' hands state over or takes it over in the new layout and is unavailable")]
    UnavailableNode { node: ClusterNodeName },
}

impl ObservationError {
    /// Whether an input changed under the try to publish that failed with `error`.
    fn shows_changed_inputs(error: &Report<Self>) -> bool {
        let refused_commit = error.downcast_ref::<ConsensusError>();
        error.downcast_ref::<SchedulePlanningStale>().is_some()
            || matches!(
                refused_commit,
                Some(ConsensusError::Conflict(
                    ConsensusConflict::DomainReads { .. }
                ))
            )
    }
}

enum ObservationPublication {
    Unchanged,
    Published,
    WaitingForTransaction,
}

/// How one try to publish an observed topology ended.
enum PublicationTry {
    Ended(ObservationPublication),
    /// The try held nothing yet. Another watcher's publication hands over one of these graph nodes,
    /// which are those of the try, and goes first.
    WaitsForTurn(BTreeSet<DomainNodeRef>),
    Failed(FailedTry),
}

struct FailedTry {
    error: Report<ObservationError>,
    failure: Failure<RehearsedPublication>,
}

/// A try to publish a topology, planned but with nothing closed for it.
enum PlannedPublication<'a> {
    Unchanged,
    WaitingForTransaction,
    /// Nothing this node knows stands against it.
    Ready {
        publication: Box<ReadyPublication<'a>>,
        /// What the cluster goes through again should the publication fail behind its gates.
        rehearsal: RehearsedPublication,
    },
}

struct ReadyPublication<'a> {
    existing: &'a ScheduledDomain,
    planning: DomainSchedulePlanningSnapshot,
    next: ScheduledDomain,
    change: DomainChange,
    gate: Option<PublicationGate>,
    /// The graph nodes with a unit that the handoff moves or regroups.
    handed_over: BTreeSet<DomainNodeRef>,
    /// What the servers lack of the memory planned for the partitions the topology adds.
    memory_warnings: MemoryWarnings,
}

/// What a publication holds on every node until its change is applied.
struct PublicationGate {
    plan: EntityGatePlan,
    purpose: EntityGatePurpose,
}

impl PublicationGate {
    /// The gate of the change from `existing` to `next`, or `None` when it holds nothing.
    fn between(existing: &ScheduledDomain, next: &ScheduledDomain) -> Option<Self> {
        let entities = ScheduleDelta::classify(existing, next).entity_gate_entities();
        if entities.is_empty() {
            return None;
        }
        let plan =
            EntityGatePlan::for_model_change(Some(&existing.schedule), entities.clone(), entities);
        let purpose =
            if ScheduleDelta::changes_a_partition_count(&existing.schedule, &next.schedule) {
                EntityGatePurpose::PartitionChange
            } else {
                EntityGatePurpose::ModelAlteration
            };
        Some(Self { plan, purpose })
    }
}

/// What a pass learned of its watcher's topics.
struct ObservedTopics {
    /// The partitions of every source of the domain, as observed or else as committed.
    sources: BTreeMap<IngestorName, SourcePartitionObservation>,
    observation: Observation,
}

/// One watcher at work: the topics it looks at, with the connections it keeps to their brokers.
struct TopologyWatch<'a> {
    spec: &'a WatcherSpec,
    service: &'a SessionServiceImpl,
    /// Shared with every other watcher of this node.
    turns: PublicationTurns,
    /// How long the brokers are left alone between two looks at the topics.
    poll_interval: Duration,
    connected: BTreeMap<IngestorName, ConnectedSource>,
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
        gate: Option<&PublicationGate>,
    ) -> Result<Option<ClusterEntityGate>, Report<ObservationError>> {
        let Some(PublicationGate { plan, purpose }) = gate else {
            return Ok(None);
        };
        let purpose = *purpose;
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
                    required_live_nodes: &[],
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

    /// Makes one try to publish the topology of `inputs`, unless one of the other `turns` under way
    /// hands over the same graph node.
    async fn try_to_publish(
        &self,
        inputs: &TryInputs<ClusterInputs>,
        turns: &PublicationTurns,
    ) -> PublicationTry {
        let planned = match self.plan_observed_partition_update(inputs).await {
            Ok(planned) => planned,
            Err(error) => {
                let failure = if ObservationError::shows_changed_inputs(&error) {
                    Failure::InputsChanged
                } else {
                    Failure::RefusedByInputs
                };
                return PublicationTry::Failed(FailedTry { error, failure });
            }
        };
        let (publication, rehearsal) = match planned {
            PlannedPublication::Unchanged => {
                return PublicationTry::Ended(ObservationPublication::Unchanged);
            }
            PlannedPublication::WaitingForTransaction => {
                return PublicationTry::Ended(ObservationPublication::WaitingForTransaction);
            }
            PlannedPublication::Ready {
                publication,
                rehearsal,
            } => (publication, rehearsal),
        };
        let Some(_turn) = turns.begin(&publication.handed_over) else {
            return PublicationTry::WaitsForTurn(publication.handed_over);
        };
        let published = self
            .publish_observed_partition_update(inputs.cluster.tenure.clone(), *publication)
            .await;
        match published {
            Ok(ended) => PublicationTry::Ended(ended),
            Err(error) => {
                let failure = if ObservationError::shows_changed_inputs(&error) {
                    Failure::InputsChanged
                } else {
                    Failure::BehindGates(rehearsal)
                };
                PublicationTry::Failed(FailedTry { error, failure })
            }
        }
    }

    /// Plans the publication of the topology `inputs` name and checks everything this node knows
    /// against it: a publication that cannot succeed ends here, before it holds anything.
    async fn plan_observed_partition_update<'a>(
        &self,
        inputs: &'a TryInputs<ClusterInputs>,
    ) -> Result<PlannedPublication<'a>, Report<ObservationError>> {
        let TryInputs { cluster, topology } = inputs;
        let existing = cluster
            .committed
            .scheduled()
            .verified("the observer captured an active schedule");
        let domain = existing.domain();
        let context = || ObservationError::Publication {
            domain: domain.clone(),
        };
        let graph = ActiveGraph::from_scheduled_models(existing).change_context_lazy(context)?;
        let mut planning = self
            .capture_domain_schedule_planning_snapshot(&cluster.committed)
            .await;
        // The snapshot reads the member runs again. Once they are those of the inputs, every
        // refusal below follows from the inputs, so the same inputs repeat it.
        if planning.live_identities() != &cluster.runs.voter_identities()
            || planning.placement_candidate_identities() != &cluster.runs.open_identities()
        {
            return Err(Report::new(SchedulePlanningStale::Eligibility {
                domain: domain.clone(),
            })
            .change_context(context()));
        }
        // The room of the servers only decides between those that may all take a unit, so none of
        // the refusals below follows from it.
        self.read_server_rooms(&mut planning).await;
        let prepared = planning
            .prepare_observed(
                &cluster.committed,
                domain,
                Some(graph.clone()),
                Some(existing),
                Some(topology),
            )
            .change_context_lazy(context)?;
        let mut next = prepared
            .schedule
            .verified("a supplied active graph produces a schedule");
        if &next == existing {
            return Ok(PlannedPublication::Unchanged);
        }
        if self
            .inner
            .consensus
            .partition_topology_commit_pending(domain)
        {
            return Ok(PlannedPublication::WaitingForTransaction);
        }
        mark_complete_ownership_transitions(Some(existing), &mut next, new_move_id());
        let assessed = planning
            .assess_memory(Some(existing), Some(&graph), Some(&next))
            .change_context_lazy(context)?;
        let memory_warnings = match assessed {
            Some(assessment) => assessment.warnings(),
            None => MemoryWarnings::default(),
        };
        let change = planned_move_change(&cluster.committed, &next);
        self.validate_observed_partition_update(&planning, &change)
            .await?;
        if self.inner.consensus.current_leader_tenure().as_ref() != Some(&cluster.tenure) {
            return Ok(PlannedPublication::Unchanged);
        }
        let gate = PublicationGate::between(existing, &next);
        let mut moved_units = Vec::new();
        let mut handed_over = BTreeSet::new();
        for moved in planned_ownership_moves(Some(existing), Some(&next)) {
            handed_over.insert(moved.entity.in_domain(domain));
            moved_units.push(NodeUnitRef::new(moved.entity, moved.unit));
        }
        let rehearsal = self
            .rehearsed_publication(existing, &next, gate.as_ref(), moved_units)
            .await;
        // The handoff refuses such a node too, but only once the gates have closed and drained.
        for node in rehearsal.handoff_nodes() {
            if !cluster.runs.counts(node) {
                return Err(
                    Report::new(ObservationError::UnavailableNode { node: node.clone() })
                        .change_context(context()),
                );
            }
        }
        Ok(PlannedPublication::Ready {
            publication: Box::new(ReadyPublication {
                existing,
                planning,
                next,
                change,
                gate,
                handed_over,
                memory_warnings,
            }),
            rehearsal,
        })
    }

    /// What the publication from `existing` to `next` waits for behind `gate` and the handoff of
    /// `moved_units`.
    async fn rehearsed_publication(
        &self,
        existing: &ScheduledDomain,
        next: &ScheduledDomain,
        gate: Option<&PublicationGate>,
        moved_units: Vec<NodeUnitRef>,
    ) -> RehearsedPublication {
        let (plan, purpose) = match gate {
            Some(gate) => (Some(&gate.plan), gate.purpose),
            None => (None, EntityGatePurpose::OwnershipHandoff),
        };
        let waits = PublicationRehearsal::of(existing, next, plan, moved_units);
        // The planning inputs were read before, so this revision holds at least what they name.
        let revision = self.inner.consensus.current_runtime_revision().await;
        RehearsedPublication::new(existing.domain().clone(), revision, waits, purpose)
    }

    /// Refuses `change` once anything it was planned from changed.
    async fn validate_observed_partition_update(
        &self,
        planning: &DomainSchedulePlanningSnapshot,
        change: &DomainChange,
    ) -> Result<(), Report<ObservationError>> {
        let context = || ObservationError::Publication {
            domain: change.domain().clone(),
        };
        self.validate_domain_reads(&change.reads)
            .change_context_lazy(context)?;
        planning
            .validate_eligibility(self, change.reads.counted_nodes())
            .await
            .change_context_lazy(context)
    }

    async fn publish_observed_partition_update(
        &self,
        tenure: LeaderTenure,
        publication: ReadyPublication<'_>,
    ) -> Result<ObservationPublication, Report<ObservationError>> {
        let ReadyPublication {
            existing,
            planning,
            next,
            change,
            gate,
            handed_over: _,
            memory_warnings,
        } = publication;
        let domain = next.domain().clone();
        let context = || ObservationError::Publication {
            domain: domain.clone(),
        };
        let gate = self
            .drain_observed_partition_update(&domain, existing, gate.as_ref())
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
            self.validate_observed_partition_update(&planning, &change)
                .await?;
            if self.inner.consensus.current_leader_tenure().as_ref() != Some(&tenure) {
                return Ok(ObservationPublication::Unchanged);
            }
            #[cfg(feature = "testing")]
            if self
                .inner
                .runtime
                .fault_injection()
                .partition_topology_commits_are_refused(&domain)
            {
                return Err(Report::new(ConsensusError::RaftWrite).change_context(context()));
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
        // No statement waits for this publication, so the log is where its warnings go.
        for shortfall in &memory_warnings.shortfalls {
            warn!(
                domain = domain.as_str(),
                node = shortfall.server.as_str(),
                planned = %shortfall.planned(),
                room_bytes = shortfall.room.bytes,
                "the memory planned for the partitions an input reported does not fit"
            );
        }
        for crowded in &memory_warnings.crowded {
            warn!(
                domain = domain.as_str(),
                parametrizer = crowded.parametrizer.as_str(),
                partitions = crowded.partitions.get(),
                max_branches = crowded.max_branches.get(),
                "an input reported more partitions than its parametrizer has branches"
            );
        }
        Ok(ObservationPublication::Published)
    }
}

impl WatcherSpec {
    /// Watches the topics of this spec and publishes the topology they decide, until `cancel`, the
    /// stop of the node or the end of what the watcher was started for.
    async fn run(
        self,
        service: SessionServiceImpl,
        turns: PublicationTurns,
        cancel: CancellationToken,
    ) {
        let mut watch = TopologyWatch {
            spec: &self,
            service: &service,
            turns,
            poll_interval: self.poll_interval(&service),
            connected: BTreeMap::new(),
        };
        let mut retry = PublicationRetry::new();
        let watching = async {
            // Subscribes to every input of a publication before the first pass reads any.
            let mut changes = ClusterInputChanges::subscribe(&service).await;
            follow(&mut watch, &mut retry, &mut changes).await;
        };
        nervix_primitives::select! {
            _ = cancel.cancelled() => {},
            _ = service.inner.drain_support_shutdown.cancelled() => {},
            () = watching => {},
        }
        retry.end().await;
    }

    fn poll_interval(&self, service: &SessionServiceImpl) -> Duration {
        let reads_kafka = self
            .sources
            .iter()
            .any(|source| matches!(source.source, PartitionSourcePlan::Kafka(_)));
        if reads_kafka {
            service
                .inner
                .operational
                .control_plane
                .kafka_partition_watch_interval()
        } else {
            service.inner.runtime.partition_topology_poll_interval()
        }
    }
}

impl Watch for TopologyWatch<'_> {
    type Cluster = ClusterInputs;

    /// Ends the watcher once this node stopped leading, or the domain no longer reads the sources
    /// the watcher was started for as they were declared then.
    async fn pass(&mut self, retry: &mut PublicationRetry<ClusterInputs>) -> PassEnd {
        let service = self.service;
        let consensus = &service.inner.consensus;
        let domain = &self.spec.key.domain;
        // A scenario can change several topics while the watcher is held here, so the watcher
        // observes the changes together.
        #[cfg(feature = "testing")]
        service
            .inner
            .runtime
            .fault_injection()
            .hold_partition_observation_pass_if_armed(domain)
            .await;
        let Some(tenure) = consensus.current_leader_tenure() else {
            return PassEnd::Outdated;
        };
        if tenure.leader_id() != consensus.local_node_id() {
            return PassEnd::Outdated;
        }
        // Capture before connecting or polling. Every external result belongs to this one
        // configuration, schedule, placement topology and leader tenure.
        let committed = consensus.domain_planning_inputs(domain).await;
        let Some(scheduled) = committed.scheduled() else {
            return PassEnd::Outdated;
        };
        let existing = &scheduled.schedule;
        let specs = match partition_source_specs(domain, existing) {
            Ok(specs) => specs,
            Err(error) => {
                service.broadcast_error(format!("{error:#}"));
                return PassEnd::Outdated;
            }
        };
        if self
            .spec
            .sources
            .iter()
            .any(|spec| specs.get(&spec.ingestor) != Some(spec))
        {
            return PassEnd::Outdated;
        }
        let ObservedTopics {
            sources,
            observation,
        } = self.observe_topics(&existing.partition_topology).await;
        let decision =
            decide_partition_topology(existing, &specs, &existing.partition_topology, &sources);
        if decision.topology == existing.partition_topology {
            // A topic that could not be observed may still ask for the topology that failed.
            if observation == Observation::Complete {
                retry.settle();
            }
            return PassEnd::Watching;
        }
        // A scenario can hold what the watcher observed before it is published, so the domain's
        // units wait for partitions the cluster has not committed yet.
        #[cfg(feature = "testing")]
        service
            .inner
            .runtime
            .fault_injection()
            .hold_partition_observation_if_armed(domain)
            .await;
        let runs = service.member_runs().await;
        let inputs = TryInputs {
            cluster: ClusterInputs {
                tenure,
                committed,
                runs,
            },
            topology: decision.topology,
        };
        let Some(allowed) = retry.allow_try(&inputs, observation) else {
            return PassEnd::Watching;
        };
        match service.try_to_publish(&inputs, &self.turns).await {
            PublicationTry::Ended(ObservationPublication::WaitingForTransaction) => {
                if !consensus.wait_for_partition_topology_turn(domain).await {
                    return PassEnd::Outdated;
                }
                return PassEnd::Again;
            }
            PublicationTry::WaitsForTurn(handed_over) => {
                self.turns.until_free(&handed_over).await;
                return PassEnd::Again;
            }
            PublicationTry::Ended(ObservationPublication::Unchanged) => retry.settle(),
            PublicationTry::Ended(ObservationPublication::Published) => {
                retry.settle();
                for (name, error) in &decision.errors {
                    service.broadcast_error(format!(
                        "ingestor '{name}' partition observation failure in domain '{domain}': \
                         {error}"
                    ));
                }
            }
            PublicationTry::Failed(FailedTry { error, failure }) => {
                service.broadcast_error(format!("{error:#}"));
                let service = service.clone();
                retry.record_failure(allowed, inputs, failure, |publication| {
                    nervix_primitives::task::spawn(async move {
                        publication.until_it_fits(&service).await;
                    })
                });
                info!(
                    domain = domain.as_str(),
                    awaits = retry.awaited_event(),
                    "a partition topology publication failed and is tried again once an event \
                     allows it"
                );
            }
        }
        PassEnd::Watching
    }

    async fn poll_due(&self) {
        nervix_primitives::declare_timer!(
            outside,
            "Asks the broker for a topic's partitions",
            sleep(self.poll_interval)
        )
        .await;
    }

    async fn cluster_inputs(&self) -> Option<ClusterInputs> {
        ClusterInputs::read(self.service, &self.spec.key.domain).await
    }
}

impl TopologyWatch<'_> {
    /// Asks every topic of this watcher for its partitions. A source the watcher does not observe,
    /// or could not, keeps those of the `committed` topology.
    async fn observe_topics(&mut self, committed: &PartitionTopology) -> ObservedTopics {
        let domain = &self.spec.key.domain;
        let mut observed = ObservedTopics {
            sources: committed.sources.clone(),
            observation: Observation::Complete,
        };
        for spec in &self.spec.sources {
            nervix_primitives::task::consume_budget().await;
            match self.observe_topic(spec).await {
                Ok(partitions) => {
                    let epoch = match committed.sources.get(&spec.ingestor) {
                        Some(source) => source.epoch,
                        None => 0,
                    };
                    observed.sources.insert(
                        spec.ingestor.clone(),
                        SourcePartitionObservation {
                            configuration: spec.fingerprint,
                            partitions,
                            epoch,
                        },
                    );
                }
                Err(error) => {
                    self.service.broadcast_error(format!(
                        "ingestor '{}' partition observation failure in domain '{domain}': \
                         {error:#}",
                        spec.ingestor
                    ));
                    self.connected.remove(&spec.ingestor);
                    observed.observation = Observation::Partial;
                }
            }
        }
        observed
    }

    /// Asks the topic of `spec` for its partitions, through the connection the watcher keeps.
    async fn observe_topic(
        &mut self,
        spec: &PartitionSourceSpec,
    ) -> Result<Option<ExternalPartitionSet>, Report<ObservationError>> {
        let domain = &self.spec.key.domain;
        #[cfg(feature = "testing")]
        if let Some(partitions) = self
            .service
            .inner
            .runtime
            .fault_injection()
            .reported_topic_partitions(domain, &spec.ingestor)
        {
            return Ok(Some(ExternalPartitionSet::Partitioned(partitions)));
        }
        if !self.connected.contains_key(&spec.ingestor) {
            let source = ConnectedSource::connect(self.service, domain, spec).await?;
            self.connected.insert(spec.ingestor.clone(), source);
        }
        self.connected
            .get(&spec.ingestor)
            .verified("the connection was just installed")
            .observe(domain, spec)
            .await
    }
}

/// What the supervisor read in its last pass: the committed schedule's revision and the
/// leadership it observed. A watcher ends by itself only when these change, when the node stops,
/// or by a panic, so the supervisor starts a watcher that ended by itself again only once these
/// change. A panic is a fatal error for the node, never a reason to start the watcher again, and
/// the watcher retries its known transient failures itself: a topic it could not observe at its
/// broker poll, and a failed publication once what it waits for allows another.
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
    let turns = PublicationTurns::new();
    let mut watchers = BTreeMap::<WatcherKey, Watcher>::new();
    // Watchers that ended by themselves, with the inputs they ended under.
    let mut ended = BTreeMap::<WatcherKey, SupervisorInputs>::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Registers for the schedule before reading it; the leadership watch counts every server
        // state after its subscription that it has not returned yet.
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
                    let handle = nervix_primitives::task::spawn(spec.clone().run(
                        service.clone(),
                        turns.clone(),
                        cancel.clone(),
                    ));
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
