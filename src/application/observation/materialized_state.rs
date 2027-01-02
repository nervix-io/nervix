//! The description of a materialized relay, with the counts of every unit.
//!
//! Layer: control plane.
//! - **Owns.** The streamed description of a materialized relay, which unit counts a key while the
//!   relay's partitions move, and this node's answers to the counts and key catalogs other nodes
//!   ask for.
//! - **Depends on.** The committed schedule, the data plane's counts, the count messages between
//!   nodes and typed outcomes.
//! - **Must not know.** How a relay holds, stores or replicates its records, or how its table is
//!   read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::ResultExt as _;
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_consensus::ConsensusRuntimeState;
use nervix_execution::{ADMISSION_TOKEN_BYTES, Executor, Reservation};
use nervix_interconnect::{
    CountMaterializedState, MaterializedKeyCatalogResponse, ReadMaterializedKeyCatalog,
    StateCountBasis, StateCountsResponse,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, CreateRelay, DomainName,
    DomainNodeRef, ModelKind, NodeRef, NodeSchedule, RelayName, ResolvedParametrization,
    ResolvedParametrizerPartitions, StateInspectionCounts, StateInspectionKeyCatalog,
    StateInspectionRejection, Unit, UnitKind,
};
use nervix_primitives::{stream::wrappers::ReceiverStream, sync::mpsc};

use super::{
    describe_stream::{StreamedDescribe, SummaryPart, UnitSummary},
    inspection_pages::{
        ReadAttempt, ReadMemory, inspection_owner, inspection_refusal, owner_page_refusal,
        within_owner_page_shares, within_read_memory,
    },
    processor_state::partition::{CensusCapture, PartitionInspection, RecordedCensus},
    state_counts::{CountLabels, CountedEntity, CountedUnit},
};
use crate::{
    application::{
        AppError,
        command_result::{CommandRecordOutput, CommandResult},
        describe_output::{format_relay_describe_output, with_relay_waits},
        model_mutation::{command_error, command_ok},
        session_service::SessionServiceImpl,
    },
    runtime::StateCountError,
};

/// A channel holds at least one message, even for a relay with no unit to report.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a bounded channel needs room for at least one message; a summary with no unit \
                  sends nothing through it"
    )
)]
const LEAST_CHANNEL_CAPACITY: usize = 1;

/// A count of a relay's records, planned at one committed revision.
struct RecordCountPlan {
    domain: DomainName,
    relay: RelayName,
    scheduled: NodeSchedule,
    basis: StateCountBasis,
    /// The relay's partitions while a change of their count moves keys between them.
    moving_partitions: Option<ResolvedParametrizerPartitions>,
}

impl RecordCountPlan {
    /// The count of `relay` in the committed `state`, or nothing when no node was given the relay.
    fn of(state: &ConsensusRuntimeState, domain: &DomainName, relay: &RelayName) -> Option<Self> {
        let entity = NodeRef::new(ModelKind::Relay, relay.clone());
        let CountedEntity {
            domain: scheduled,
            placed,
            basis,
        } = CountedEntity::of(state, domain, &entity)?;
        let epochs = &scheduled.schedule.partition_epochs;
        let moving_partitions = match placed.node.partition_parametrizer() {
            Some(parametrizer) => match epochs.get(parametrizer) {
                Some(epoch) if epoch.transition.is_some() => Some(epoch.partitions),
                _ => None,
            },
            None => None,
        };
        Some(Self {
            domain: domain.clone(),
            relay: relay.clone(),
            scheduled: placed.cloned(),
            basis,
            moving_partitions,
        })
    }

    /// The nodes that count the relay's units.
    fn owners(&self, local: &ClusterNodeName) -> BTreeSet<ClusterNodeName> {
        let mut owners = BTreeSet::new();
        for unit in self.scheduled.placement.units.keys().copied() {
            if let Ok(owner) = inspection_owner(&self.scheduled, unit, local) {
                owners.insert(owner);
            }
        }
        owners
    }

    /// The process that counts `unit`.
    fn target(
        &self,
        unit: Unit,
        local: &ClusterNodeName,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Result<ClusterNodeIdentity, StateInspectionRejection> {
        let owner = inspection_owner(&self.scheduled, unit, local)?;
        match incarnations.get(&owner) {
            Some(incarnation) => Ok(ClusterNodeIdentity::new(owner, *incarnation)),
            None => Err(StateInspectionRejection::OwnerUnavailable),
        }
    }
}

impl SessionServiceImpl {
    /// A materialized relay's description, streamed: what needs no owner at once, then each
    /// unit's counts and the buffer metrics as soon as each is ready. Every unit is asked at once,
    /// and its answer is waited for with no limit of its own. A unit whose owner is gone reports the
    /// typed refusal, once liveness or membership says so. The final reply holds every unit in
    /// order.
    pub(super) async fn describe_materialized_relay(
        &self,
        domain: &DomainName,
        relay: &CreateRelay,
        parametrization: &ResolvedParametrization,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let state = self.inner.consensus.current_runtime_state().await;
        let plan = RecordCountPlan::of(&state, domain, &relay.name);
        let plan = plan.as_ref();
        let scheduled = plan.map(|plan| &plan.scheduled);
        let head = format_relay_describe_output(relay, parametrization, scheduled);
        let unit_count = match scheduled {
            Some(scheduled) => scheduled.placement.units.len(),
            None => 0,
        };
        // Each attempt of the read sends each unit's answer once, so the channel never holds more
        // answers than one attempt has units.
        let (answers, received) = mpsc::channel(unit_count.max(LEAST_CHANNEL_CAPACITY));
        let read = async move {
            if let Some(plan) = plan {
                self.read_record_counts(plan, &answers).await;
            }
        };
        let metrics = async move {
            let (metrics, waits) = futures_util::future::join(
                self.describe_metrics_for_scheduled_node(
                    domain,
                    ModelKind::Relay,
                    &relay.name,
                    scheduled,
                ),
                self.describe_relay_waits(domain, &relay.name),
            )
            .await;
            let metrics = match metrics {
                Ok(lines) => lines,
                Err(failure) => {
                    tracing::debug!(
                        failure = %format_args!("{failure:#}"),
                        "materialized relay buffer metrics unavailable"
                    );
                    vec!["buffer metrics: unavailable".to_string()]
                }
            };
            SummaryPart::Metrics(Ok(with_relay_waits(metrics, waits)))
        };
        let read = futures_util::stream::once(read).filter_map(|()| std::future::ready(None));
        let parts = futures_util::stream::select(
            ReceiverStream::new(received),
            futures_util::stream::select(read, futures_util::stream::once(metrics)),
        );
        let streamed = StreamedDescribe {
            entity: DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, &relay.name),
            head,
            unit_count,
            parts: Box::pin(parts),
        };
        match streamed.run(output).await {
            Ok(text) => command_ok(text),
            Err(failure) => command_error(format!("{failure:#}")),
        }
    }

    /// Asks every unit of `plan`'s relay for its counts and sends each answer as soon as it is
    /// there. A read that cannot take the census it needs sends the refusal for every unit.
    async fn read_record_counts(
        &self,
        plan: &RecordCountPlan,
        answers: &mpsc::Sender<SummaryPart>,
    ) {
        let incarnations = &self.live_node_incarnations().await;
        let owners = plan.owners(self.inner.consensus.local_node_id());
        // Only a read that takes a census is refused as a whole. It has sent no unit by then and
        // has given back its memory, so it can wait and start over.
        let read = self
            .counted_once_installed(&owners, plan.basis.control_revision, || {
                self.send_record_counts(plan, incarnations, answers)
            })
            .await;
        let Err(reason) = read else {
            return;
        };
        for unit in plan.scheduled.placement.units.keys().copied() {
            let summary = relay_unit_summary(unit, None, Err(reason));
            if answers.send(SummaryPart::Unit(summary)).await.is_err() {
                return;
            }
        }
    }

    /// Asks every unit of `plan`'s relay for its counts at once and sends each answer as soon as it
    /// is there. While the relay's partitions move, a census of their keys keeps the counts from
    /// including both copies of a moving branch. A read that runs short of memory starts over and
    /// sends its units again.
    async fn send_record_counts(
        &self,
        plan: &RecordCountPlan,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
        answers: &mpsc::Sender<SummaryPart>,
    ) -> Result<(), StateInspectionRejection> {
        let local = self.inner.consensus.local_node_id();
        let units = &plan.scheduled.placement.units;
        let executor = self.inner.runtime.inspection_executor();
        within_read_memory(executor, |memory| async move {
            let ReadMemory { pages, census } = memory;
            let captured = self
                .record_census(&pages, census, plan, incarnations)
                .await?;
            let census = match captured {
                CensusCapture::Captured(census) => census,
                CensusCapture::Short { needed } => {
                    return Ok(ReadAttempt::CensusShort { needed });
                }
            };
            let census = census.as_ref();
            let pages = &pages;
            let mut pending = FuturesUnordered::new();
            for unit in units.keys().copied() {
                pending.push(async move {
                    let counts = self
                        .record_counts(pages, plan, incarnations, census, unit)
                        .await;
                    (unit, counts)
                });
            }
            while let Some((unit, counts)) = pending.next().await {
                nervix_primitives::task::consume_budget().await;
                if ReadMemory::ran_short(pages) {
                    break;
                }
                let owner = inspection_owner(&plan.scheduled, unit, local).ok();
                let summary = relay_unit_summary(unit, owner, counts);
                if answers.send(SummaryPart::Unit(summary)).await.is_err() {
                    break;
                }
            }
            Ok(ReadAttempt::Finished(()))
        })
        .await
    }

    /// Which unit holds each key of a relay whose partitions are moving, grown from `memory`. The
    /// catalogs this node makes itself take their charges through `pages`.
    async fn record_census(
        &self,
        pages: &Executor,
        memory: Option<Reservation>,
        plan: &RecordCountPlan,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Result<CensusCapture, StateInspectionRejection> {
        let Some(partitions) = plan.moving_partitions else {
            return Ok(CensusCapture::Captured(None));
        };
        let Some(charge) = memory else {
            return Ok(CensusCapture::NOT_ADMITTED);
        };
        let max_bytes = u64::try_from(self.inner.session_limits.transfer_bytes())
            .assured("session byte limits fit u64");
        let local = self.inner.consensus.local_node_id();
        let mut inspection = PartitionInspection::new(partitions, charge, max_bytes);
        for unit in plan.scheduled.placement.units.keys().copied() {
            nervix_primitives::task::consume_budget().await;
            let target = plan.target(unit, local, incarnations)?;
            let owner = target.node_id().clone();
            let request = ReadMaterializedKeyCatalog {
                domain: plan.domain.clone(),
                relay: plan.relay.clone(),
                unit,
                basis: plan.basis,
                max_bytes,
                target,
            };
            let catalog = if owner == *local {
                self.local_key_catalog(pages, &request).await?
            } else {
                let answered = self.inner.interconnect.request(&owner, request).await;
                let response = answered.map_err(|error| {
                    inspection_refusal(error, StateInspectionRejection::OwnerUnavailable)
                })?;
                response.result?
            };
            match inspection.recorded(unit, catalog).await? {
                RecordedCensus::Grown(grown) => inspection = grown,
                RecordedCensus::Short { needed } => return Ok(CensusCapture::Short { needed }),
            }
        }
        Ok(CensusCapture::Captured(Some(inspection)))
    }

    /// The counts of one unit, which leave out the copies `census` gives to another unit.
    ///
    /// A count without a census holds nothing while it is asked for, so it waits for a node that has
    /// yet to install the unit.
    async fn record_counts(
        &self,
        pages: &Executor,
        plan: &RecordCountPlan,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
        census: Option<&PartitionInspection>,
        unit: Unit,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        let local = self.inner.consensus.local_node_id();
        let target = plan.target(unit, local, incarnations)?;
        let owner = target.node_id().clone();
        let request = CountMaterializedState {
            domain: plan.domain.clone(),
            relay: plan.relay.clone(),
            unit,
            basis: plan.basis,
            filter: match census {
                Some(census) => Some(census.filter(unit)?),
                None => None,
            },
            target,
        };
        if census.is_some() {
            return self.asked_record_counts(pages, request).await;
        }
        let owners = BTreeSet::from([owner]);
        self.counted_once_installed(&owners, plan.basis.control_revision, || {
            self.asked_record_counts(pages, request.clone())
        })
        .await
    }

    /// The counts of one unit, as the node `request` names answers them.
    async fn asked_record_counts(
        &self,
        pages: &Executor,
        request: CountMaterializedState,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        let owner = request.target.node_id().clone();
        if owner == *self.inner.consensus.local_node_id() {
            self.local_record_counts(pages, request).await
        } else {
            self.remote_counts(&owner, request).await
        }
    }

    /// Counts the records of a relay unit this node runs. Every charge is taken through `executor`.
    async fn local_record_counts(
        &self,
        executor: &Executor,
        request: CountMaterializedState,
    ) -> Result<StateInspectionCounts, StateInspectionRejection> {
        let CountMaterializedState {
            domain,
            relay,
            unit,
            basis,
            filter,
            target,
        } = &request;
        self.check_counted_unit(CountedUnit {
            domain,
            entity: &NodeRef::new(ModelKind::Relay, relay.clone()),
            unit: *unit,
            basis,
            target,
        })
        .await?;
        let counted =
            within_owner_page_shares(executor, ADMISSION_TOKEN_BYTES, |share| async move {
                self.inner
                    .runtime
                    .count_materialized_state(&share, domain, relay, *unit, filter.clone())
                    .await
            })
            .await;
        match counted {
            Ok(Ok(counts)) => Ok(counts),
            Ok(Err(error)) => {
                let reason = StateInspectionRejection::from(error.current_context());
                Err(inspection_refusal(error, reason))
            }
            Err(refusal) => Err(owner_page_refusal(refusal)),
        }
    }

    /// The keys a relay unit this node runs holds. Every charge is taken through `executor`.
    async fn local_key_catalog(
        &self,
        executor: &Executor,
        request: &ReadMaterializedKeyCatalog,
    ) -> Result<StateInspectionKeyCatalog, StateInspectionRejection> {
        let ReadMaterializedKeyCatalog {
            domain,
            relay,
            unit,
            basis,
            max_bytes,
            target,
        } = request;
        self.check_counted_unit(CountedUnit {
            domain,
            entity: &NodeRef::new(ModelKind::Relay, relay.clone()),
            unit: *unit,
            basis,
            target,
        })
        .await?;
        let catalog =
            within_owner_page_shares(executor, ADMISSION_TOKEN_BYTES, |share| async move {
                self.inner
                    .runtime
                    .materialized_key_catalog(&share, domain, relay, *unit, *max_bytes)
                    .await
            })
            .await;
        match catalog {
            Ok(Ok(catalog)) => Ok(catalog),
            Ok(Err(error)) => {
                let reason = StateInspectionRejection::from(error.current_context());
                Err(inspection_refusal(error, reason))
            }
            Err(refusal) => Err(owner_page_refusal(refusal)),
        }
    }

    /// Answers the counts and key catalogs of materialized relays other nodes ask this one for.
    pub(in crate::application) fn register_materialized_inspection_interconnect_handlers(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let counts = self.clone();
        self.inner
            .interconnect
            .register_handler::<CountMaterializedState, _, _>(move |_context, request| {
                let service = counts.clone();
                async move {
                    let executor = service.inner.runtime.inspection_executor();
                    StateCountsResponse {
                        result: service.local_record_counts(executor, request).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let catalogs = self.clone();
        self.inner
            .interconnect
            .register_handler::<ReadMaterializedKeyCatalog, _, _>(move |_context, request| {
                let service = catalogs.clone();
                async move {
                    let executor = service.inner.runtime.inspection_executor();
                    MaterializedKeyCatalogResponse {
                        result: service.local_key_catalog(executor, &request).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }
}

/// The typed refusal of a count its owner could not make. Keys that take more memory than the
/// reader keeps for them would not fit any reply, and every other failure passes.
impl From<&StateCountError> for StateInspectionRejection {
    fn from(error: &StateCountError) -> Self {
        match error {
            StateCountError::KeysTooLarge => Self::ReplyTooLarge,
            StateCountError::NotReady
            | StateCountError::Admission
            | StateCountError::Stored
            | StateCountError::KeysChanged => Self::NotReady,
        }
    }
}

/// The lines and typed result of one unit of a materialized relay's summary. A partition prefixes
/// each line with the label of its placement line.
fn relay_unit_summary(
    unit: Unit,
    owner: Option<ClusterNodeName>,
    counts: Result<StateInspectionCounts, StateInspectionRejection>,
) -> UnitSummary {
    let prefix = match unit.kind() {
        UnitKind::Partition(partition) => format!("partition {partition}: "),
        UnitKind::Single | UnitKind::Instance(_) => String::new(),
    };
    let labels = CountLabels {
        prefix: &prefix,
        rows: "rows",
    };
    UnitSummary::counted(unit, owner, labels, counts)
}
