//! The domain offsets an ingestor unit keeps its positions in.
//!
//! Layer: data plane.
//!
//! - **Owns.** The provider behind the domain offsets a unit's connector reaches through its host
//!   handle: the generation its domain started under, where its assignment starts and which
//!   partitions the cluster committed for it, the registration for the next change of those
//!   partitions, an explicit start, and the replicated commit; the refusal of a unit whose offsets
//!   this node does not originate, before its connector opens; and the originator a running unit
//!   commits through, as a rebind of its offsets finds it.
//! - **Depends on.** The contract's domain-offset services and host announcements, the replicated
//!   offset state, the coordination of explicit starts, the domain's clock lifecycle, and the
//!   partition topology of its installed execution with the announcement of each installation.
//! - **Must not know.** A broker driver, connector-specific configuration, how a unit's loop takes
//!   in what its connector reads, Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    DomainOffsetError, DomainOffsetInitialization, DomainOffsetPosition, DomainOffsetResult,
    DomainOffsetServices, DomainOffsetStart, DomainOffsets, HostAnnouncement,
};
use nervix_models::{ConnectorKind, ExternalPartitionAssignment};

use super::{super::*, IngestorConnectorStartError, IngestorStartError, composition::ComposedUnit};

/// The domain offsets a unit's start plan has it keep its positions in.
pub(super) struct KeptOffsets<'a> {
    /// The topic whose partitions the positions are of.
    pub(super) topic: &'a str,
    /// How many units the statement runs, which the topic's partitions are dealt among.
    pub(super) instances: NonZeroU64,
    /// The cluster node the schedule has originate them, absent before the unit is placed.
    pub(super) originating_node: Option<&'a ClusterNodeName>,
}

/// A unit's domain offsets, prepared on the node that originates them.
pub(super) struct UnitDomainOffsets {
    /// What the unit's connector reaches through its host handle.
    pub(super) service: DomainOffsets,
    /// The originator the unit commits through, which this node keeps for as long as the unit
    /// runs.
    pub(super) originator: StdArc<UnitOffsetOriginator>,
}

impl UnitDomainOffsets {
    /// The domain offsets `unit` keeps its positions in, as its start plan `kept` them.
    ///
    /// Only the node that originates the offsets can serve them, so a unit started anywhere else
    /// is refused here, before anything of its connector opens.
    pub(super) fn prepare(
        unit: &ComposedUnit<'_>,
        kept: KeptOffsets<'_>,
    ) -> error_stack::Result<Self, IngestorStartError> {
        let originator = unit
            .runtime
            .domain_offset_originator(unit.ingestor, kept.originating_node);
        match originator {
            Some(originator) => Self::originated(unit, kept, originator),
            None => Err(unit.ingestor.connector_start_failure(
                IngestorConnectorStartError::DomainOffsetsNotAuthoritative {
                    connector: unit.ingestor.declared_input.entity_kind().connector(),
                },
            )),
        }
    }

    /// The domain offsets `unit` keeps its positions in and commits through `originator`.
    pub(super) fn originated(
        unit: &ComposedUnit<'_>,
        kept: KeptOffsets<'_>,
        originator: KafkaOffsetStateOriginator,
    ) -> error_stack::Result<Self, IngestorStartError> {
        let ComposedUnit {
            runtime, ingestor, ..
        } = *unit;
        let originator = StdArc::new(UnitOffsetOriginator::new(originator));
        let lifecycle = runtime
            .domain_clock_lifecycle(&ingestor.domain)
            .change_context_lazy(|| ingestor.initialize_failure())?;
        // The lifecycle above came from the domain's entry, which also holds its announcements, and
        // the runtime never removes an entry.
        let installed_revisions = runtime
            .installed_revisions(&ingestor.domain)
            .assured("the domain's entry the lifecycle above came from holds its announcements");
        let service = DomainOffsets::new(RuntimeDomainOffsets {
            lifecycle,
            runtime: runtime.clone(),
            domain: ingestor.domain.clone(),
            assignment: UnitAssignment {
                runtime: runtime.clone(),
                domain: ingestor.domain.clone(),
                ingestor: ingestor.name.clone(),
                readers: kept.instances,
            },
            installed_revisions,
            connector: ingestor.declared_input.entity_kind().connector(),
            topic: kept.topic.to_string(),
            instances: kept.instances,
            originator: originator.clone(),
        });
        Ok(Self {
            service,
            originator,
        })
    }
}

/// What the cluster committed for one unit's ingestor, as the execution revision this node installed
/// for the unit's domain states it.
#[derive(Clone)]
struct UnitAssignment {
    runtime: Runtime,
    domain: DomainName,
    ingestor: IngestorName,
    /// How many units the statement runs, which deal the partitions among themselves.
    readers: NonZeroU64,
}

impl UnitAssignment {
    /// The partitions the cluster committed for the unit's ingestor and the units that deal them
    /// among themselves, absent while the cluster has committed none or holds the units back.
    fn committed(&self) -> Option<ExternalPartitionAssignment> {
        let execution = self.runtime.inner.executions.get(&self.domain)?;
        let topology = &execution.revision.partition_topology;
        if topology.suspended.contains(&self.ingestor) {
            return None;
        }
        let observation = topology.sources.get(&self.ingestor)?;
        Some(ExternalPartitionAssignment {
            partitions: observation.partitions?,
            readers: self.readers,
            epoch: observation.epoch,
        })
    }

    /// Ends once the assignment this node reads differs from `registered`, which was read after
    /// `installed` was subscribed, so an installation between that read and this wait still ends
    /// it. An installation that commits the same assignment makes it read again and ends nothing.
    async fn change_from(
        self,
        mut installed: watch::Receiver<u64>,
        registered: Option<ExternalPartitionAssignment>,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            // The domain's entry holds the announcements' sender, and the runtime never removes an
            // entry, so the runtime this wait holds keeps them for as long as it waits.
            installed
                .changed()
                .await
                .assured("the runtime this wait holds keeps the domain's announcements");
            if self.committed() != registered {
                return;
            }
        }
    }
}

/// The provider behind one unit's domain offsets.
struct RuntimeDomainOffsets {
    runtime: Runtime,
    lifecycle: domain_clock::DomainClockLifecycle,
    domain: DomainName,
    /// What the cluster committed for the unit.
    assignment: UnitAssignment,
    /// The announcements of the execution revisions this node installs for the domain, which a
    /// registration for the next change of the unit's assignment subscribes to.
    installed_revisions: watch::Receiver<u64>,
    /// The connector that reads through the offsets, as their failures name it.
    connector: ConnectorKind,
    topic: String,
    /// Fixed for this unit's lifetime; a count change joins the unit before installing its
    /// replacement. One unit initializes directly through its native owner.
    instances: NonZeroU64,
    /// What the unit commits through, which a rebind of its offsets replaces while the unit keeps
    /// running.
    originator: StdArc<UnitOffsetOriginator>,
}

impl RuntimeDomainOffsets {
    fn read_failure(&self) -> DomainOffsetError {
        DomainOffsetError::Read {
            connector: self.connector,
        }
    }

    fn reset_failure(&self) -> DomainOffsetError {
        DomainOffsetError::Reset {
            connector: self.connector,
        }
    }
}

#[async_trait]
impl DomainOffsetServices for RuntimeDomainOffsets {
    fn generation(&self) -> Option<u64> {
        self.lifecycle.generation()
    }

    fn assignment_change(&self) -> HostAnnouncement {
        let mut installed = self.installed_revisions.clone();
        // Subscribed before the read below, so an installation from here on ends the wait.
        installed.borrow_and_update();
        let registered = self.assignment.committed();
        HostAnnouncement::new(self.assignment.clone().change_from(installed, registered))
    }

    async fn initialization(
        &self,
        partitions: &[i32],
    ) -> DomainOffsetResult<DomainOffsetInitialization> {
        let Some(domain_state) = self.lifecycle.task_state() else {
            return Err(Report::new(self.read_failure()).attach_printable(format!(
                "domain '{}' is not installed",
                self.domain.as_str()
            )));
        };
        let generation = domain_state.generation;
        let last_start = domain_state.last_start.clone();
        let assignment = self.assignment.committed();
        let originator = self.originator.current();
        if self.instances.get() > 1 {
            self.runtime
                .synchronize_kafka_start(&originator, generation)
                .await
                .change_context_lazy(|| self.read_failure())?;
        }
        let missing_partition_timestamp = match last_start {
            nervix_models::DomainStartPoint::Resume => self
                .runtime
                .current_paced_domain_time(&self.domain)
                .change_context_lazy(|| self.read_failure())?,
            nervix_models::DomainStartPoint::At { timestamp, .. } => {
                if originator.read().applied_start_generation() != Some(generation) {
                    return Ok(DomainOffsetInitialization {
                        generation,
                        start: DomainOffsetStart::At(timestamp),
                        assignment,
                    });
                }
                Some(timestamp)
            }
            nervix_models::DomainStartPoint::Now { .. } => {
                return Err(Report::new(self.read_failure()).attach_printable(format!(
                    "domain '{}' has an unresolved START AT NOW",
                    self.domain.as_str(),
                )));
            }
        };
        let mut positions = Vec::new();
        for partition in partitions {
            if let Some(offset) = originator.read().next_offset(&self.topic, *partition) {
                positions.push(DomainOffsetPosition {
                    topic: self.topic.clone(),
                    partition: *partition,
                    offset,
                });
            }
        }
        Ok(DomainOffsetInitialization {
            generation,
            start: DomainOffsetStart::Resume {
                positions,
                missing_partition_timestamp,
            },
            assignment,
        })
    }

    async fn reset(
        &self,
        generation: u64,
        positions: Vec<DomainOffsetPosition>,
    ) -> DomainOffsetResult<()> {
        if self.lifecycle.generation() != Some(generation) {
            return Err(Report::new(self.reset_failure()).attach_printable(
                "the domain start generation changed before its offsets were initialized",
            ));
        }
        let originator = self.originator.current();
        if self.instances.get() == 1 {
            return self
                .runtime
                .start_single_kafka_unit(&originator, generation, positions)
                .await
                .change_context_lazy(|| self.reset_failure());
        }
        self.runtime
            .propose_kafka_start(&originator, generation, positions)
            .await
            .change_context_lazy(|| self.reset_failure())
    }

    async fn commit(&self, position: DomainOffsetPosition) -> DomainOffsetResult<()> {
        self.runtime
            .commit_domain_kafka_offset(&self.originator, position)
            .await
            .change_context_lazy(|| DomainOffsetError::Commit {
                connector: self.connector,
            })
    }
}

impl Runtime {
    /// The domain offsets this node originates for the unit of `ingestor`, while it is the primary
    /// they were placed on.
    fn domain_offset_originator(
        &self,
        ingestor: &IngestorSpec,
        originating_node: Option<&ClusterNodeName>,
    ) -> Option<KafkaOffsetStateOriginator> {
        let dispatcher = self.inner.remote_dispatcher.load();
        let local_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id)?;
        if originating_node != Some(local_node_id) {
            return None;
        }
        let state = self
            .inner
            .replicated_kafka_offset_states
            .get(&ingestor.domain_offset_placement())?;
        ReplicatedKafkaOffsetState::current_originator(state.value())
    }

    /// The originator the unit that runs here on the offsets of `placement` commits through,
    /// absent while no such unit runs. A unit that starts later takes the binding in force then.
    pub(in crate::runtime) fn running_offset_originator(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<StdArc<UnitOffsetOriginator>> {
        let running = self.inner.ingestors.get(&placement.unit_ref())?;
        running.domain_offsets.clone()
    }
}

impl IngestorSpec {
    /// Where this unit's domain offsets live as node-owned state.
    pub(super) fn domain_offset_placement(&self) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: self.domain.clone(),
            state: RuntimeState::KafkaOffset,
            kind: ModelKind::Ingestor,
            identifier: ModelName::from(&self.name),
            unit: self.unit,
            branch_key: None,
        }
    }
}

#[cfg(test)]
#[path = "domain_offsets_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
