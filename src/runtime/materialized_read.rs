//! Reading an installed materialized dependency from its selected state owner.
//!
//! Layer: data plane.
//! - **Owns.** Resolving local or remote materialized dependency rows and reporting their failures.
//! - **Depends on.** Prepared materialized plans, runtime row carriers, state placement and exchange.
//! - **Must not know.** Models, Plexus parsing or archive restore policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "materialized dependencies are read repeatedly by the branch processing path"
    )
)]

use error_stack::ResultExt as _;
use nervix_branches::EpochLifetimes;

use super::{
    parametrizer_partition::copy_home::{HeldCopy, UsedBranch},
    partition_claims::UnitPartitionTransition,
    state_snapshot_exchange::MaterializedSnapshotExchangeError,
    state_snapshot_transfer::SealedSnapshotEnvelope,
    *,
};

#[cfg(test)]
#[path = "materialized_read_origin_tests.rs"]
mod origin_tests;
#[cfg(test)]
#[path = "materialized_read_reuse_tests.rs"]
mod reuse_tests;

/// One generator task's admitted remote view of its source unit. The unit's selected owner must
/// confirm the full sealed identity on every
/// read; a view is neither installed state nor recovery authority.
#[derive(Default)]
pub(super) struct MaterializedGenerationReadCache {
    remote: BTreeMap<Unit, CachedMaterializedGeneration>,
}

struct CachedMaterializedGeneration {
    owner: ClusterNodeName,
    placement: RuntimeStatePlacement,
    envelope: SealedSnapshotEnvelope,
    snapshot: Arc<RestoredMaterializedSnapshot>,
}

/// A read retains the cached generation's admission for as long as it can yield its rows. Local
/// reads own their existing row vector; snapshot reads share the admitted immutable container.
pub(super) enum MaterializedGenerationRead {
    Rows(std::vec::IntoIter<MaterializedGenerationRecord>),
    Snapshot {
        snapshot: Arc<RestoredMaterializedSnapshot>,
        next: usize,
    },
}

impl From<Vec<MaterializedGenerationRecord>> for MaterializedGenerationRead {
    fn from(records: Vec<MaterializedGenerationRecord>) -> Self {
        Self::Rows(records.into_iter())
    }
}

impl Iterator for MaterializedGenerationRead {
    type Item = MaterializedGenerationRecord;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Rows(records) => records.next(),
            Self::Snapshot { snapshot, next } => {
                let record = snapshot.records.get(*next)?;
                *next += 1;
                Some(MaterializedGenerationRecord {
                    _identity: None,
                    branch: record.branch.clone(),
                    row: record.row.clone(),
                    standing: record.standing,
                })
            }
        }
    }
}

impl MaterializedGenerationReadCache {
    pub(super) fn clear(&mut self) {
        self.remote.clear();
    }

    fn clear_unit(&mut self, unit: Unit) {
        self.remote.remove(&unit);
    }

    async fn records_from(
        &mut self,
        runtime: &Runtime,
        unit: Unit,
        owner: &ClusterNodeName,
        placement: RuntimeStatePlacement,
        schema: &StdArc<arrow_schema::Schema>,
    ) -> error_stack::Result<MaterializedGenerationRead, MaterializedReadError> {
        if self
            .remote
            .get(&unit)
            .is_some_and(|cached| cached.owner != *owner || cached.placement != placement)
        {
            self.clear_unit(unit);
        }
        let relay = RelayName::from(&placement.identifier);
        let described = nervix_primitives::select! {
            biased;
            described = runtime.describe_materialized_snapshot_from(owner, &placement, None) => {
                described
            }
            interrupt = runtime.wait_for_materialized_owner_change_or_stop(
                &placement.domain,
                &relay,
                unit,
                owner,
            ) => Err(interrupt.into_exchange_error(owner, &placement)),
        };
        let envelope = match described {
            Ok(Some(envelope)) => envelope,
            Ok(None) => {
                self.clear_unit(unit);
                return Ok(Vec::new().into());
            }
            Err(error) => {
                self.clear_unit(unit);
                return Err(error.change_context(MaterializedReadError::RemoteSnapshot {
                    target: owner.clone(),
                    placement,
                }));
            }
        };
        if let Some(cached) = self.remote.get(&unit)
            && cached.envelope == envelope
        {
            return Ok(cached.records());
        }
        // Return the previous cache admission before trying to retain its replacement.
        self.clear_unit(unit);
        let fetched = nervix_primitives::select! {
            biased;
            fetched = runtime.fetch_described_materialized_snapshot(
                owner,
                &placement,
                schema,
                envelope,
            ) => fetched,
            interrupt = runtime.wait_for_materialized_owner_change_or_stop(
                &placement.domain,
                &relay,
                unit,
                owner,
            ) => Err(interrupt.into_exchange_error(owner, &placement)),
        };
        let (envelope, mut snapshot) =
            fetched.change_context_lazy(|| MaterializedReadError::RemoteSnapshot {
                target: owner.clone(),
                placement: placement.clone(),
            })?;
        let retained = snapshot
            .try_retain_for_reads(&runtime.inner.executor)
            .change_context_lazy(|| MaterializedReadError::RemoteSnapshot {
                target: owner.clone(),
                placement: placement.clone(),
            })?;
        let cached = CachedMaterializedGeneration {
            owner: owner.clone(),
            placement,
            envelope,
            snapshot: Arc::new(snapshot),
        };
        let records = cached.records();
        if retained {
            self.remote.insert(unit, cached);
        }
        Ok(records)
    }
}

impl CachedMaterializedGeneration {
    fn records(&self) -> MaterializedGenerationRead {
        MaterializedGenerationRead::Snapshot {
            snapshot: self.snapshot.clone(),
            next: 0,
        }
    }
}

/// Why a remote materialized read stops waiting on its selected owner before that owner answers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MaterializedReadInterrupt {
    /// An installed routing revision no longer names that owner for the relay unit.
    OwnerChanged,
    /// The domain stopped or left this node.
    DomainStopped,
}

impl MaterializedReadInterrupt {
    fn into_exchange_error(
        self,
        target: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) -> Report<MaterializedSnapshotExchangeError> {
        match self {
            Self::OwnerChanged => Report::new(MaterializedSnapshotExchangeError::RemoteFailure {
                target: target.clone(),
                placement: placement.clone(),
                failure: nervix_interconnect::RemoteOperationFailure::unavailable(
                    nervix_interconnect::RemoteOperationSubject::state(&placement.to_remote()),
                ),
            }),
            Self::DomainStopped => Report::new(MaterializedSnapshotExchangeError::DomainStopped {
                target: target.clone(),
                placement: placement.clone(),
            }),
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum MaterializedReadError {
    #[error(
        "materialized relay '{relay}' in domain '{domain}' holds indistinguishable copies of one \
         key"
    )]
    AmbiguousCopies {
        domain: DomainName,
        relay: RelayName,
    },
    #[error("failed to open stored {placement}")]
    StoredSnapshot { placement: RuntimeStatePlacement },
    #[error("failed to fetch {placement} from node '{target}'")]
    RemoteSnapshot {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error(
        "failed to read field '{field}' from materialized relay '{relay}' in domain '{domain}'"
    )]
    Field {
        domain: DomainName,
        relay: RelayName,
        branch: Option<BranchKey>,
        field: String,
    },
    #[error("materialized relay '{relay}' in domain '{domain}' requires a branch")]
    CurrentBranchRequired {
        domain: DomainName,
        relay: RelayName,
        branch: Option<BranchKey>,
    },
    #[error("materialized relay '{relay}' is not instantiated in domain '{domain}'")]
    RelayUnavailable {
        domain: DomainName,
        relay: RelayName,
        branch: Option<BranchKey>,
    },
    #[error("materialized relay '{relay}' in domain '{domain}' has no published state identity")]
    StateIdentity {
        domain: DomainName,
        relay: RelayName,
        branch: Option<BranchKey>,
    },
    #[error("materialized relay '{relay}' is declared more than once in domain '{domain}'")]
    DuplicateDependency {
        domain: DomainName,
        relay: RelayName,
        branch: Option<BranchKey>,
    },
    #[error(
        "failed to evaluate default field '{field}' for materialized relay '{relay}' in domain \
         '{domain}'"
    )]
    DefaultExpression {
        domain: DomainName,
        relay: RelayName,
        branch: Option<BranchKey>,
        field: FieldName,
    },
    #[error(
        "default materialized relay '{relay}' in domain '{domain}' did not initialize required \
         field '{field}'"
    )]
    DefaultRequiredField {
        domain: DomainName,
        relay: RelayName,
        branch: Option<BranchKey>,
        field: String,
    },
    #[error("failed to read the execution clock for domain '{domain}'")]
    DomainClock {
        domain: DomainName,
        branch: Option<BranchKey>,
    },
}

impl MaterializedReadError {
    fn from_remote_snapshot_result(
        result: error_stack::Result<
            Option<RestoredMaterializedSnapshot>,
            MaterializedSnapshotExchangeError,
        >,
        target_node_id: &ClusterNodeName,
        placement: RuntimeStatePlacement,
    ) -> error_stack::Result<Option<RestoredMaterializedSnapshot>, Self> {
        match result {
            Ok(restored) => Ok(restored),
            Err(error) if error.current_context().is_between_assignments() => Ok(None),
            Err(error) => Err(error.change_context(Self::RemoteSnapshot {
                target: target_node_id.clone(),
                placement,
            })),
        }
    }
}

/// The installed-state publications of every unit of one materialized relay, as one domain
/// routing revision retains them. A key's record lives only in the publication of the unit that
/// owns the key.
#[derive(Clone)]
pub(super) struct MaterializedRelayReads {
    by_unit: BTreeMap<Unit, state_replication::routing::MaterializedRelayPublication>,
}

impl MaterializedRelayReads {
    fn record_in_unit(
        &self,
        unit: Unit,
        branch: &Option<BranchKey>,
    ) -> Option<MaterializedGenerationRecord> {
        self.by_unit.get(&unit)?.record(branch)
    }

    fn has_state_in_unit(&self, unit: Unit, branch: &Option<BranchKey>) -> bool {
        match self.by_unit.get(&unit) {
            Some(published) => published.has_state_for(branch),
            None => false,
        }
    }
    pub(in crate::runtime) fn visit_unit_states<E>(
        &self,
        unit: Unit,
        visit: impl FnMut(Option<&BranchKey>, MaterializedRelayStateRead) -> Result<(), E>,
    ) -> Result<(), E> {
        match self.by_unit.get(&unit) {
            Some(published) => published.visit_states(visit),
            None => Ok(()),
        }
    }

    /// Where one unit publishes its installed states, when this node knows the unit.
    pub(in crate::runtime) fn of_unit(
        &self,
        unit: Unit,
    ) -> Option<&state_replication::routing::MaterializedRelayPublication> {
        self.by_unit.get(&unit)
    }

    /// The installed states of one unit, which hold the records of the keys that unit owns.
    pub(in crate::runtime) fn unit_states(&self, unit: Unit) -> Vec<MaterializedRelayStateRead> {
        match self.by_unit.get(&unit) {
            Some(published) => published.states(),
            None => Vec::new(),
        }
    }

    /// The publication of `unit`'s installed states.
    pub(in crate::runtime) fn unit(
        &self,
        unit: Unit,
    ) -> Option<&state_replication::routing::MaterializedRelayPublication> {
        self.by_unit.get(&unit)
    }
}

impl DomainRoutingSnapshot {
    /// Whether a read of `relay` for `key` selects the row by its origin among every unit of the
    /// relay: while the key's own unit cannot tell where its row lies.
    pub(super) fn materialized_read_by_origin(
        &self,
        relay: &RelayName,
        key: &Option<BranchKey>,
    ) -> bool {
        let partitioning = self.relay_partitioning(relay);
        let previous = self.relay_previous_partitioning(relay);
        let unknown_origin = key
            .as_ref()
            .is_some_and(|key| key.inherited_origin().is_none());
        (partitioning.is_inherited() && (unknown_origin || previous.is_some()))
            || previous.is_some_and(|previous| previous.is_inherited())
    }

    /// Every unit of the materialized relay `relay`: those the schedule places, or those whose
    /// states this revision publishes when it places none.
    pub(super) fn materialized_units(&self, relay: &RelayName) -> Vec<Unit> {
        match self.materialized_stream_owner_nodes.get(relay) {
            Some(owners) if owners.is_placed() => owners.units().collect(),
            _ => match self.materialized_stream_reads.get(relay) {
                Some(reads) => reads.by_unit.keys().copied().collect(),
                None => Vec::new(),
            },
        }
    }

    /// The units a read of `relay` for `key`'s row consults: every unit of the relay when it
    /// selects by origin, and otherwise the key's unit and the unit the previous partition count
    /// placed the key in.
    pub(super) fn materialized_read_units(
        &self,
        relay: &RelayName,
        key: &Option<BranchKey>,
    ) -> Vec<Unit> {
        if self.materialized_read_by_origin(relay, key) {
            return self.materialized_units(relay);
        }
        let mut units = Vec::new();
        if let Ok(unit) = self.relay_partitioning(relay).unit_of(key) {
            units.push(unit);
        }
        if let Some(previous) = self.relay_previous_partitioning(relay)
            && let Ok(holder) = previous.unit_of(key)
            && !units.contains(&holder)
        {
            units.push(holder);
        }
        units
    }
}

/// One branch's record read from the node that owns the branch's unit of a materialized relay.
#[derive(Clone, Copy)]
pub(super) struct RemoteBranchRead<'a> {
    pub(super) owner: &'a ClusterNodeName,
    pub(super) unit: Unit,
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    pub(super) branch_key: &'a Option<BranchKey>,
    pub(super) schema: &'a StdArc<arrow_schema::Schema>,
}

/// One key's read of one materialized relay, as it consults the units that may hold the key's
/// row.
struct MaterializedUnitRead<'a> {
    routing: &'a DomainRoutingSnapshot,
    domain: &'a DomainName,
    relay: &'a RelayName,
    branch_key: &'a Option<BranchKey>,
    schema: &'a StdArc<arrow_schema::Schema>,
    fields: &'a [MaterializedFieldInterest],
}

pub(super) struct MaterializedRelayRead<'a> {
    pub(super) relay: &'a RelayName,
    pub(super) key_mode: MaterializedLookupKeyMode,
    pub(super) schema: &'a StdArc<arrow_schema::Schema>,
    pub(super) fields: &'a [MaterializedFieldInterest],
}

impl Runtime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "domain routing binds each materialized relay's installed-state publication \
                      once"
        )
    )]
    pub(super) fn materialized_relay_publications(
        &self,
        domain: &DomainName,
        specs: &HashMap<RelayName, RuntimeMaterializedRelaySpec>,
        owners: &HashMap<RelayName, RelayOwnerRoutes>,
    ) -> HashMap<RelayName, MaterializedRelayReads> {
        let mut publications = HashMap::default();
        for (relay, spec) in specs {
            publications.insert(
                relay.clone(),
                self.materialized_relay_publication(domain, relay, spec, owners.get(relay)),
            );
        }
        publications
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "routing binds one relay's installed-state publication during schedule apply"
        )
    )]
    pub(super) fn materialized_relay_publication(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        spec: &RuntimeMaterializedRelaySpec,
        owners: Option<&RelayOwnerRoutes>,
    ) -> MaterializedRelayReads {
        let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay);
        let partitioning = RelayPartitioning::of(Some(&spec.parametrization));
        let mut by_unit = BTreeMap::new();
        let units = match owners {
            Some(owners) if owners.is_placed() => owners.units().collect(),
            _ => partitioning.units(),
        };
        for unit in units {
            let published = self
                .inner
                .state_replication_routing
                .materialized_unit(&DomainNodeUnitRef::new(entity.clone(), unit))
                .assured(
                    "each unit's materialized relay assignment is registered before routing is \
                     staged",
                );
            by_unit.insert(unit, published);
        }
        MaterializedRelayReads { by_unit }
    }

    /// Find the branch's record wherever this node keeps it.
    ///
    /// A relay scheduled on the cluster keeps every branch's record in one relay-owned state; a
    /// branch-local relay keeps each branch's record in its own. Both are addressed by naming the
    /// branch, and both answer with that branch's record alone.
    async fn local_materialized_record(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        relay: &RelayName,
        branch_key: &Option<BranchKey>,
    ) -> error_stack::Result<Option<MaterializedGenerationRecord>, MaterializedReadError> {
        let Ok(unit) = routing.relay_partitioning(relay).unit_of(branch_key) else {
            return Ok(None);
        };
        self.local_materialized_unit_record(routing, domain, relay, unit, branch_key)
            .await
    }

    async fn local_materialized_unit_record(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        branch_key: &Option<BranchKey>,
    ) -> error_stack::Result<Option<MaterializedGenerationRecord>, MaterializedReadError> {
        let placements = self.materialized_record_placements(domain, relay, unit, branch_key)?;
        let root = placements
            .last()
            .assured("a materialized read always has its relay placement");
        if !self.materialized_stream_key_is_visible(Some(routing), root, branch_key) {
            return Ok(None);
        }
        if let Some(published) = routing.materialized_stream_reads.get(relay) {
            if let Some(record) = published.record_in_unit(unit, branch_key) {
                return Ok(Some(record));
            }
            // Live state owns absence too. Storage may still hold its pre-eviction checkpoint.
            if published.has_state_in_unit(unit, branch_key) {
                return Ok(None);
            }
        }
        for placement in &placements {
            let Some(restored) = self
                .open_stored_materialized_snapshot_within_shares(Some(routing), placement)
                .await?
            else {
                continue;
            };
            if let Some(record) = restored
                .records
                .into_iter()
                .find(|record| record.branch == *branch_key)
            {
                return Ok(Some(MaterializedGenerationRecord {
                    _identity: None,
                    branch: record.branch,
                    row: record.row,
                    standing: record.standing,
                }));
            }
        }
        Ok(None)
    }

    /// The placements of the unit that owns one branch which may hold the branch's record, most
    /// specific first.
    fn materialized_record_placements(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        branch_key: &Option<BranchKey>,
    ) -> error_stack::Result<Vec<RuntimeStatePlacement>, MaterializedReadError> {
        let relay_scoped = self
            .owner_state_placement_for_unit(
                domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                relay,
                unit,
                None,
            )
            .change_context_lazy(|| MaterializedReadError::StateIdentity {
                domain: domain.clone(),
                relay: relay.clone(),
                branch: branch_key.clone(),
            })?;
        let Some(branch_key) = branch_key.clone() else {
            return Ok(vec![relay_scoped]);
        };
        Ok(vec![
            RuntimeStatePlacement {
                branch_key: Some(branch_key),
                ..relay_scoped.clone()
            },
            relay_scoped,
        ])
    }

    /// Open the sealed snapshot this node persisted for `placement`, if it has one, within shares
    /// of the state-read and bulk classes, which the read waits for while it holds nothing of
    /// either. A share without room for the snapshot fails with the share it needs, and the open
    /// runs again within it, so a full class holds the read back and never skips it. The shares
    /// stay held for as long as the opened snapshot lives.
    async fn open_stored_materialized_snapshot_within_shares(
        &self,
        routing: Option<&DomainRoutingSnapshot>,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<RestoredMaterializedSnapshot>, MaterializedReadError> {
        let stored = || MaterializedReadError::StoredSnapshot {
            placement: placement.clone(),
        };
        self.inner
            .executor
            .within_allowance(
                nervix_execution::MemoryClass::StateRead,
                0,
                |state_read| async move {
                    state_read
                        .within_allowance(
                            nervix_execution::DataKind::Completion,
                            RESTORE_STATE_WORKING_BYTES,
                            |bulk| async move {
                                self.open_stored_materialized_snapshot(&bulk, routing, placement)
                                    .await
                            },
                        )
                        .await
                        .change_context_lazy(stored)?
                },
            )
            .await
            .change_context_lazy(stored)?
    }

    /// Open the sealed snapshot this node persisted for `placement`, if it has one, taking every
    /// charge through `executor`, which may draw from its caller's allowances.
    pub(in crate::runtime) async fn open_stored_materialized_snapshot(
        &self,
        executor: &nervix_execution::Executor,
        routing: Option<&DomainRoutingSnapshot>,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<RestoredMaterializedSnapshot>, MaterializedReadError> {
        let Some(store) = &self.inner.state_store else {
            return Ok(None);
        };
        let Some(schema) = self.materialized_relay_schema(routing, placement) else {
            return Ok(None);
        };
        let store = store.clone();
        let selected = placement.clone();
        let charge = executor
            .reserve(
                nervix_execution::DataKind::Completion,
                RESTORE_STATE_WORKING_BYTES,
            )
            .await
            .change_context(MaterializedReadError::StoredSnapshot {
                placement: placement.clone(),
            })?;
        // A stored materialized read feeds work the graph already accepted, so a full queue holds
        // the read back rather than failing that work.
        let reader = executor
            .run_blocking(charge, move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)?;
                store.checkpoint_reader(&selected)
            })
            .await
            .change_context(MaterializedReadError::StoredSnapshot {
                placement: placement.clone(),
            })?
            .change_context(MaterializedReadError::StoredSnapshot {
                placement: placement.clone(),
            })?;
        let Some(reader) = reader else {
            return Ok(None);
        };
        RestoredMaterializedSnapshot::open_relay(
            executor,
            &schema,
            SealedSource::stored(executor.clone(), reader),
        )
        .await
        .map(Some)
        .change_context(MaterializedReadError::StoredSnapshot {
            placement: placement.clone(),
        })
    }

    fn materialized_relay_schema(
        &self,
        routing: Option<&DomainRoutingSnapshot>,
        placement: &RuntimeStatePlacement,
    ) -> Option<StdArc<arrow_schema::Schema>> {
        if let Some(routing) = routing {
            return routing
                .materialized_stream_specs
                .get(&RelayName::from(&placement.identifier))
                .map(|spec| spec.schema.clone());
        }
        let published = self.domain_routing(&placement.domain)?;
        published
            .load()
            .materialized_stream_specs
            .get(&RelayName::from(&placement.identifier))
            .map(|spec| spec.schema.clone())
    }

    pub(super) async fn local_materialized_stream_values_for_branch(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        relay: &RelayName,
        branch_key: &Option<BranchKey>,
        fields: &[MaterializedFieldInterest],
    ) -> error_stack::Result<Option<Vec<Option<RuntimeValue>>>, MaterializedReadError> {
        let Some(record) = self
            .local_materialized_record(routing, domain, relay, branch_key)
            .await?
        else {
            return Ok(None);
        };
        fields
            .iter()
            .map(|field| {
                record.row.value_at(field.column_index).change_context(
                    MaterializedReadError::Field {
                        domain: domain.clone(),
                        relay: relay.clone(),
                        branch: branch_key.clone(),
                        field: field.name.clone(),
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    pub(super) async fn remote_materialized_stream_values_for_branch(
        &self,
        read: RemoteBranchRead<'_>,
        fields: &[MaterializedFieldInterest],
    ) -> error_stack::Result<Option<Vec<Option<RuntimeValue>>>, MaterializedReadError> {
        let Some(record) = self.remote_materialized_record(&read).await? else {
            return Ok(None);
        };
        let RemoteBranchRead {
            domain,
            relay,
            branch_key,
            ..
        } = read;
        fields
            .iter()
            .map(|field| {
                record.row.value_at(field.column_index).change_context(
                    MaterializedReadError::Field {
                        domain: domain.clone(),
                        relay: relay.clone(),
                        branch: branch_key.clone(),
                        field: field.name.clone(),
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    pub(super) async fn load_materialized_relay_values(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        branch_key: &Option<BranchKey>,
        read: MaterializedRelayRead<'_>,
    ) -> error_stack::Result<Option<Vec<Option<RuntimeValue>>>, MaterializedReadError> {
        let MaterializedRelayRead {
            relay,
            key_mode,
            schema,
            fields,
        } = read;
        let placement_branch_key = match key_mode {
            MaterializedLookupKeyMode::CurrentBranch => {
                let Some(key) = branch_key.as_ref() else {
                    return Err(Report::new(MaterializedReadError::CurrentBranchRequired {
                        domain: domain.clone(),
                        relay: relay.clone(),
                        branch: branch_key.clone(),
                    }));
                };
                Some(key.clone())
            }
            MaterializedLookupKeyMode::Root => None,
        };
        if routing.materialized_read_by_origin(relay, &placement_branch_key) {
            let Some(record) = self
                .materialized_record_by_origin(
                    routing,
                    domain,
                    relay,
                    &placement_branch_key,
                    schema,
                )
                .await?
            else {
                return Ok(None);
            };
            let mut values = Vec::with_capacity(fields.len());
            for field in fields {
                values.push(
                    record
                        .row
                        .value_at(field.column_index)
                        .change_context_lazy(|| MaterializedReadError::Field {
                            domain: domain.clone(),
                            relay: relay.clone(),
                            branch: placement_branch_key.clone(),
                            field: field.name.clone(),
                        })?,
                );
            }
            return Ok(Some(values));
        }
        let Ok(unit) = routing
            .relay_partitioning(relay)
            .unit_of(&placement_branch_key)
        else {
            return Ok(None);
        };
        // The schedule can publish a materialized relay's destination before that destination
        // activates its prepared state. The relay's gate holds dependency reads back across that
        // interval, as it holds records headed to the relay, so a REQUIRED WAIT batch remains
        // parked instead of racing a snapshot transfer against activation.
        if routing
            .relay_services
            .get(relay)
            .is_some_and(|services| services.holds_state_reads(unit))
        {
            return Ok(None);
        }
        let read = MaterializedUnitRead {
            routing,
            domain,
            relay,
            branch_key: &placement_branch_key,
            schema,
            fields,
        };
        let found = self.materialized_unit_values(&read, unit, unit).await?;
        if found.is_some() {
            return Ok(found);
        }
        // While the relay's parametrizer moves keys placed under its previous partition count, a
        // key's row may still lie in the unit that count placed it in, until the key's own unit
        // claims it. That row is the value the key had before the claim's first write, so reading
        // it after the key's unit missed orders this read before that write; reading the key's unit
        // again after the holder missed sees a row the claim installed in between.
        let Some(previous) = routing.relay_previous_partitioning(relay) else {
            return Ok(None);
        };
        let Ok(holder) = previous.unit_of(&placement_branch_key) else {
            return Ok(None);
        };
        if holder == unit {
            return Ok(None);
        }
        let held = self.materialized_unit_values(&read, holder, unit).await?;
        if held.is_some() {
            return Ok(held);
        }
        self.materialized_unit_values(&read, unit, unit).await
    }

    /// An external publisher supplies no field-hash contract. Cold lookups and transition reads
    /// inspect the already bound unit publications. When the tables identify which branch a
    /// row belongs to, the reader's branch takes precedence over copies of other branches.
    /// The newest admitted origin still orders copies of the same branch.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the retained owner map's unit iterator reads only its immutable keys"
        )
    )]
    async fn materialized_record_by_origin(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        relay: &RelayName,
        key: &Option<BranchKey>,
        schema: &StdArc<arrow_schema::Schema>,
    ) -> error_stack::Result<Option<MaterializedGenerationRecord>, MaterializedReadError> {
        /// How well a row fits the record that reads it. The fields are in the order in which they
        /// decide.
        #[derive(PartialEq, Eq, PartialOrd, Ord)]
        struct Fit {
            /// The partition tables identify this row as belonging to the reader's branch.
            reader_branch: bool,
            /// The epoch whose record last showed where the row's branch goes on.
            epoch: Option<nervix_models::PartitionEpochNumber>,
            /// Whether the row lies in the unit of the reader's own partition. Older records of a key
            /// can still arrive in its former partition while newer ones go to another, and each
            /// partition then has a branch of its own for the key.
            in_readers_unit: bool,
            /// Whether the row lies in the unit of the partition its record came from.
            own_unit: bool,
            /// How the holding unit came to hold its copy in that epoch (`Claimed > Begun >
            /// Retained`), matching [`Runtime::locate_partition_key`].
            standing: nervix_models::InheritedCopyStanding,
            /// Final deterministic tie-breaker when the reader itself names a partition. A read
            /// that names no partition (`current.is_none()`) leaves equal-standing copies
            /// ambiguous.
            tie_break: Option<Unit>,
        }
        struct Candidate {
            record: MaterializedGenerationRecord,
            fit: Fit,
        }
        let partitioning = routing.relay_partitioning(relay);
        let current = partitioning.unit_of(key).ok();
        let reader_origin = key.as_ref().and_then(BranchKey::inherited_origin);
        let parametrizer = routing
            .relay_parametrizations
            .get(relay)
            .and_then(|parametrization| match parametrization {
                nervix_models::ResolvedParametrization::Parametrized { parametrizer, .. } => {
                    Some(parametrizer)
                }
                nervix_models::ResolvedParametrization::Unparametrized
                | nervix_models::ResolvedParametrization::AwaitingTopology { .. } => None,
            });
        let mut transition = if partitioning.is_inherited()
            && let Some(unit) = current
            && let Some(plan) = routing.relay_transitions.get(relay)
        {
            Some(UnitPartitionTransition::for_unit(plan, partitioning, unit))
        } else {
            None
        };
        let continuing_branch = self.read_continues_branch(domain, transition.as_ref(), key);
        let units = routing.materialized_units(relay);
        let mut selected = None::<Candidate>;
        let mut ambiguous = false;
        let mut several_rows = false;
        let mut another_branch = false;
        for unit in units {
            nervix_primitives::task::consume_budget().await;
            if routing
                .relay_services
                .get(relay)
                .is_some_and(|services| services.holds_state_reads(unit))
            {
                return Ok(None);
            }
            let owner = routing.materialized_stream_owner_of(relay, unit);
            let record = match owner {
                Some(owner) if !self.is_local_node(&owner) => {
                    self.remote_materialized_record(&RemoteBranchRead {
                        owner: &owner,
                        unit,
                        domain,
                        relay,
                        branch_key: key,
                        schema,
                    })
                    .await?
                }
                _ => {
                    self.local_materialized_unit_record(routing, domain, relay, unit, key)
                        .await?
                }
            };
            let Some(record) = record else {
                continue;
            };
            if !partitioning.is_inherited() && current == Some(unit) {
                return Ok(Some(record));
            }
            let origin = record.branch.as_ref().and_then(BranchKey::inherited_origin);
            if let (Some(branch_key), Some(reader_unit), Some(reader_origin), Some(parametrizer)) =
                (key.as_ref(), current, reader_origin, parametrizer)
                && self.row_belongs_to_another_branch(
                    super::parametrizer_partition::copy_home::MaterializedRowCandidate {
                        domain,
                        parametrizer,
                        reader_unit,
                        reader_epoch: reader_origin.epoch,
                        key: branch_key,
                        candidate_unit: unit,
                        candidate_origin: origin,
                    },
                )
            {
                continue;
            }
            let home = if let (Some(transition), Some(stored)) =
                (transition.as_mut(), record.branch.as_ref())
            {
                transition.unit = unit;
                let copy = HeldCopy::under(stored, transition);
                self.partition_using(domain, transition, stored, copy)
                    .map(|placed| placed.unit)
            } else {
                None
            };
            let reader_branch = home.is_some_and(|home| Some(home) == current);
            another_branch |= home.is_some_and(|home| Some(home) != current);
            several_rows |= selected.is_some();
            let fit = Fit {
                reader_branch,
                epoch: origin.map(|origin| origin.epoch),
                in_readers_unit: current == Some(unit),
                own_unit: partitioning.unit_of(&record.branch).ok() == Some(unit),
                standing: record.standing,
                tie_break: current.map(|_| unit),
            };
            match &selected {
                Some(previous) if previous.fit > fit => {}
                Some(previous) if previous.fit == fit => ambiguous = true,
                Some(_) | None => {
                    selected = Some(Candidate { record, fit });
                    ambiguous = false;
                }
            }
        }
        // After successive expansions a row can outlive the table entry that named where its
        // branch moved. When a continued branch has several rows to choose from, the row of
        // another known branch provides no evidence of what the reader's own row contains.
        let continues_without_a_match = continuing_branch
            && several_rows
            && another_branch
            && selected
                .as_ref()
                .is_some_and(|candidate| !candidate.fit.reader_branch);
        if ambiguous || continues_without_a_match {
            return Err(Report::new(MaterializedReadError::AmbiguousCopies {
                domain: domain.clone(),
                relay: relay.clone(),
            }));
        }
        Ok(selected.map(|candidate| candidate.record))
    }

    /// Whether the read's partition goes on with a branch that began before this change.
    fn read_continues_branch(
        &self,
        domain: &DomainName,
        transition: Option<&UnitPartitionTransition>,
        key: &Option<BranchKey>,
    ) -> bool {
        let (Some(transition), Some(key)) = (transition, key) else {
            return false;
        };
        let Ok(Some(incarnation)) = self.transition_branch_incarnation(domain, transition, key)
        else {
            return false;
        };
        !EpochLifetimes::of(transition.epoch).include(incarnation)
            && self.goes_on(
                domain,
                transition,
                key,
                UsedBranch {
                    unit: transition.unit,
                    incarnation,
                },
            )
    }

    /// The values `read` asks for, from the row `unit` of the relay holds for its key: locally,
    /// or from the node that owns the unit. `current` is the unit the current partition count
    /// places the key in.
    async fn materialized_unit_values(
        &self,
        read: &MaterializedUnitRead<'_>,
        unit: Unit,
        current: Unit,
    ) -> error_stack::Result<Option<Vec<Option<RuntimeValue>>>, MaterializedReadError> {
        let owner = read.routing.materialized_stream_owner_of(read.relay, unit);
        if let Some(owner) = owner
            && !self.is_local_node(&owner)
        {
            let remote = RemoteBranchRead {
                owner: &owner,
                unit,
                domain: read.domain,
                relay: read.relay,
                branch_key: read.branch_key,
                schema: read.schema,
            };
            return self
                .remote_materialized_stream_values_for_branch(remote, read.fields)
                .await;
        }
        if unit != current {
            return self.held_materialized_stream_values(read, unit);
        }
        self.local_materialized_stream_values_for_branch(
            read.routing,
            read.domain,
            read.relay,
            read.branch_key,
            read.fields,
        )
        .await
    }

    /// The values `read` asks for from the row this node's state of `unit`, a unit the relay's
    /// previous partition count placed the key in, still holds for the key.
    fn held_materialized_stream_values(
        &self,
        read: &MaterializedUnitRead<'_>,
        unit: Unit,
    ) -> error_stack::Result<Option<Vec<Option<RuntimeValue>>>, MaterializedReadError> {
        let Some(published) = read.routing.materialized_stream_reads.get(read.relay) else {
            return Ok(None);
        };
        let Some(record) = published.record_in_unit(unit, read.branch_key) else {
            return Ok(None);
        };
        let mut values = Vec::with_capacity(read.fields.len());
        for field in read.fields {
            let value = record
                .row
                .value_at(field.column_index)
                .change_context_lazy(|| MaterializedReadError::Field {
                    domain: read.domain.clone(),
                    relay: read.relay.clone(),
                    branch: read.branch_key.clone(),
                    field: field.name.clone(),
                })?;
            values.push(value);
        }
        Ok(Some(values))
    }

    pub(super) fn materialized_stream_key_is_visible(
        &self,
        routing: Option<&DomainRoutingSnapshot>,
        placement: &RuntimeStatePlacement,
        key: &Option<BranchKey>,
    ) -> bool {
        let Some(routing) = routing else {
            return true;
        };
        let relay = RelayName::from(&placement.identifier);
        // A scheduled unit's state is authoritative wherever its owner runs; only an unplaced
        // graph's state answers through the parametrizer partition's table on this node, which
        // alone decides whether the key's branch exists.
        if routing
            .materialized_stream_owner_of(&relay, placement.unit)
            .is_some()
        {
            return true;
        }
        if !routing.relay_services.contains_key(&relay) {
            return true;
        }
        let parametrizer = routing
            .relay_parametrizations
            .get(&relay)
            .and_then(|parametrization| parametrization.parametrizer());
        match (parametrizer, key) {
            (Some(parametrizer), Some(key)) => !matches!(
                self.followed_branch_incarnation(&placement.domain, parametrizer, key),
                Ok(None)
            ),
            _ => true,
        }
    }

    /// Every materialized record one unit of a relay holds, taken from the node that owns it.
    /// Columns and typed branch identities stay intact through local and remote reads.
    pub(in crate::runtime) async fn materialized_unit_records_from_owner(
        &self,
        routing: &DomainRoutingSnapshot,
        cache: &mut MaterializedGenerationReadCache,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
    ) -> error_stack::Result<MaterializedGenerationRead, MaterializedReadError> {
        let placement = self
            .owner_state_placement_for_unit(
                domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                relay,
                unit,
                None,
            )
            .inspect_err(|_| cache.clear_unit(unit))
            .change_context_lazy(|| MaterializedReadError::StateIdentity {
                domain: domain.clone(),
                relay: relay.clone(),
                branch: None,
            })?;
        let owner = routing.materialized_stream_owner_of(relay, unit);
        if let Some(owner) = owner
            && !self.is_local_node(&owner)
        {
            let Some(schema) = self.materialized_relay_schema(Some(routing), &placement) else {
                cache.clear_unit(unit);
                return Ok(Vec::new().into());
            };
            return cache
                .records_from(self, unit, &owner, placement, &schema)
                .await;
        }
        cache.clear_unit(unit);
        let states = match routing.materialized_stream_reads.get(relay) {
            Some(published) => published.unit_states(unit),
            None => Vec::new(),
        };
        if states.is_empty() {
            let Some(restored) = self
                .open_stored_materialized_snapshot_within_shares(Some(routing), &placement)
                .await?
            else {
                return Ok(Vec::new().into());
            };
            return Ok(MaterializedGenerationRead::Snapshot {
                snapshot: Arc::new(restored),
                next: 0,
            });
        }
        let mut records = Vec::new();
        for state in states {
            for record in state.records() {
                if self.materialized_stream_key_is_visible(
                    Some(routing),
                    state.placement(),
                    &record.branch,
                ) {
                    records.push(record);
                }
            }
        }
        Ok(records.into())
    }

    /// Resolves once an installed routing revision of `domain` no longer names `owner` as the
    /// owner of `unit` of `relay`, or once `domain` stops or leaves this node. Pends forever when
    /// this runtime holds no installed routing publication for `domain` (as in isolated unit
    /// fixtures).
    async fn wait_for_materialized_owner_change_or_stop(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        owner: &ClusterNodeName,
    ) -> MaterializedReadInterrupt {
        let mut revisions = self.subscribe_installed_routing_revisions();
        let mut domain_states = self.subscribe_domain_state();
        let Some(initial_status) = self.published_domain_status(domain) else {
            return std::future::pending().await;
        };
        if matches!(initial_status, nervix_models::DomainStatus::Stopped) {
            return MaterializedReadInterrupt::DomainStopped;
        }
        let Some(published) = self.domain_routing(domain) else {
            return std::future::pending().await;
        };
        let installed_revision = *revisions.borrow_and_update();
        if installed_revision == 0
            && published
                .load()
                .materialized_stream_owner_of(relay, unit)
                .is_none()
        {
            return std::future::pending().await;
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            revisions.borrow_and_update();
            domain_states.borrow_and_update();
            let stopped = match self.published_domain_status(domain) {
                Some(status) => matches!(status, nervix_models::DomainStatus::Stopped),
                None => true,
            };
            if stopped {
                return MaterializedReadInterrupt::DomainStopped;
            }
            let current_owner = self
                .domain_routing(domain)
                .and_then(|published| published.load().materialized_stream_owner_of(relay, unit));
            if current_owner.as_ref() != Some(owner) {
                return MaterializedReadInterrupt::OwnerChanged;
            }
            nervix_primitives::select! {
                changed = revisions.changed() => {
                    if changed.is_err() {
                        return MaterializedReadInterrupt::DomainStopped;
                    }
                }
                changed = domain_states.changed() => {
                    if changed.is_err() {
                        return MaterializedReadInterrupt::DomainStopped;
                    }
                }
            }
        }
    }

    /// The record of exactly one branch of one relay, read from the node that owns the branch's
    /// unit.
    async fn remote_materialized_record(
        &self,
        read: &RemoteBranchRead<'_>,
    ) -> error_stack::Result<Option<MaterializedGenerationRecord>, MaterializedReadError> {
        let RemoteBranchRead {
            owner: target_node_id,
            unit,
            domain,
            relay,
            branch_key,
            schema,
        } = *read;
        let placement = self
            .owner_state_placement_for_unit(
                domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                relay,
                unit,
                None,
            )
            .change_context_lazy(|| MaterializedReadError::StateIdentity {
                domain: domain.clone(),
                relay: relay.clone(),
                branch: branch_key.clone(),
            })?;
        let fetched = nervix_primitives::select! {
            biased;
            fetched = self.fetch_sealed_materialized_snapshot(
                target_node_id,
                &placement,
                schema,
                None,
            ) => fetched,
            interrupt = self.wait_for_materialized_owner_change_or_stop(
                domain,
                relay,
                unit,
                target_node_id,
            ) => Err(interrupt.into_exchange_error(target_node_id, &placement)),
        };
        let restored =
            MaterializedReadError::from_remote_snapshot_result(fetched, target_node_id, placement)?;
        let Some(restored) = restored else {
            return Ok(None);
        };
        Ok(restored
            .records
            .into_iter()
            .find(|record| record.branch == *branch_key)
            .map(|record| MaterializedGenerationRecord {
                _identity: None,
                branch: record.branch,
                row: record.row,
                standing: record.standing,
            }))
    }

    pub(crate) async fn load_materialized_side_inputs(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        branch_key: &Option<BranchKey>,
        interest: &MaterializedProgramInterest,
    ) -> error_stack::Result<HashMap<String, RuntimeValue>, MaterializedReadError> {
        let mut values = HashMap::default();
        if interest.relays.is_empty() {
            return Ok(values);
        }

        for relay_interest in &interest.relays {
            nervix_primitives::task::consume_budget().await;
            let Some(relay_values) = self
                .load_materialized_relay_values(
                    routing,
                    domain,
                    branch_key,
                    MaterializedRelayRead {
                        relay: &relay_interest.relay,
                        key_mode: relay_interest.key_mode,
                        schema: &relay_interest.schema,
                        fields: &relay_interest.fields,
                    },
                )
                .await?
            else {
                continue;
            };
            for (field, value) in relay_interest.fields.iter().zip(relay_values) {
                let Some(value) = value else {
                    continue;
                };
                values.insert(
                    format!(
                        "relay_state.{}.{}",
                        relay_interest.relay.as_str(),
                        field.name
                    ),
                    value,
                );
            }
        }

        Ok(values)
    }

    pub(in crate::runtime) async fn load_materialized_dependency_values(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        branch_key: &Option<BranchKey>,
        relay: &RelayName,
    ) -> error_stack::Result<Option<HashMap<String, RuntimeValue>>, MaterializedReadError> {
        let Some(spec) = routing.materialized_stream_specs.get(relay) else {
            return Err(Report::new(MaterializedReadError::RelayUnavailable {
                domain: domain.clone(),
                relay: relay.clone(),
                branch: branch_key.clone(),
            }));
        };

        let key_mode = if spec.parametrization.is_unparametrized() {
            MaterializedLookupKeyMode::Root
        } else {
            MaterializedLookupKeyMode::CurrentBranch
        };
        let Some(field_values) = self
            .load_materialized_relay_values(
                routing,
                domain,
                branch_key,
                MaterializedRelayRead {
                    relay,
                    key_mode,
                    schema: &spec.schema,
                    fields: &spec.fields,
                },
            )
            .await?
        else {
            return Ok(None);
        };
        let values = spec
            .fields
            .iter()
            .zip(field_values)
            .filter_map(|(field, value)| {
                value.map(|value| {
                    (
                        format!("relay_state.{}.{}", relay.as_str(), field.name),
                        value,
                    )
                })
            })
            .collect();
        Ok(Some(values))
    }

    pub(in crate::runtime) async fn resolve_materialized_dependencies(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        branch_key: &Option<BranchKey>,
        dependencies: &[nervix_models::MaterializedStateDependency],
        execution_now: Timestamp,
    ) -> error_stack::Result<MaterializedDependencyResolution, MaterializedReadError> {
        if dependencies.is_empty() {
            return Ok(MaterializedDependencyResolution::Ready(HashMap::default()));
        }
        let mut resolved = HashMap::default();
        let mut declared = HashSet::default();
        for dependency in dependencies {
            nervix_primitives::task::consume_budget().await;
            if !declared.insert(dependency.relay.clone()) {
                return Err(Report::new(MaterializedReadError::DuplicateDependency {
                    domain: domain.clone(),
                    relay: dependency.relay.clone(),
                    branch: branch_key.clone(),
                }));
            }
            if let Some(values) = self
                .load_materialized_dependency_values(routing, domain, branch_key, &dependency.relay)
                .await?
            {
                resolved.extend(values);
                continue;
            }
            match &dependency.policy {
                MaterializedStatePolicy::RequiredSkip => {
                    return Ok(MaterializedDependencyResolution::Skip);
                }
                MaterializedStatePolicy::RequiredWait => {
                    return Ok(MaterializedDependencyResolution::Wait);
                }
                MaterializedStatePolicy::Default(assignments) => {
                    let Some(spec) = routing.materialized_stream_specs.get(&dependency.relay)
                    else {
                        return Err(Report::new(MaterializedReadError::RelayUnavailable {
                            domain: domain.clone(),
                            relay: dependency.relay.clone(),
                            branch: branch_key.clone(),
                        }));
                    };
                    for assignment in assignments {
                        if matches!(
                            assignment.value,
                            nervix_models::Expression::Literal(ModelLiteral::Null)
                        ) {
                            continue;
                        }
                        let refused = || MaterializedReadError::DefaultExpression {
                            domain: domain.clone(),
                            relay: dependency.relay.clone(),
                            branch: branch_key.clone(),
                            field: assignment.target.field.clone(),
                        };
                        let field = spec
                            .schema
                            .field_with_name(assignment.target.field.as_str())
                            .change_context_lazy(refused)?;
                        let value = evaluate_constant_expression_vm(
                            self.executor(),
                            &assignment.value,
                            field.data_type(),
                            Some(&routing.udfs),
                            execution_now,
                            self.inner.vm_settings,
                        )
                        .await
                        .change_context_lazy(refused)?;
                        let Some(value) = value else {
                            continue;
                        };
                        resolved.insert(
                            format!(
                                "relay_state.{}.{}",
                                dependency.relay, assignment.target.field
                            ),
                            value,
                        );
                    }
                    for field in spec
                        .schema
                        .fields()
                        .iter()
                        .filter(|field| !field.is_nullable())
                    {
                        let qualified =
                            format!("relay_state.{}.{}", dependency.relay.as_str(), field.name());
                        if !resolved.contains_key(&qualified) {
                            return Err(Report::new(MaterializedReadError::DefaultRequiredField {
                                domain: domain.clone(),
                                relay: dependency.relay.clone(),
                                branch: branch_key.clone(),
                                field: field.name().clone(),
                            }));
                        }
                    }
                }
            }
        }
        Ok(MaterializedDependencyResolution::Ready(resolved))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use ahash::HashMap;
    use nervix_interconnect::{RemoteOperationFailure, RemoteOperationSubject};
    use nervix_models::{Assignment, AssignmentTarget, Expression, ParseAsType};
    use nervix_primitives::{sync::watch, time::timeout};

    use super::*;
    use crate::{
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::{RuntimeRecordMetadata, RuntimeValue},
    };

    #[nervix_primitives::test]
    async fn stored_materialized_reads_open_containers_larger_than_the_decode_budget() {
        use meticulous::ResultExt as _;

        use super::super::state_store::generation::CheckpointMetadata;
        use crate::runtime_schema::test_runtime_row;

        let root = tempfile::tempdir().expect("database directory opens");
        let db = fjall::Database::builder(root.path())
            .open()
            .expect("database opens");
        let config = nervix_execution::ExecutionConfig::default();
        let reader = nervix_execution::Executor::new(nervix_execution::ExecutionConfig {
            data: nervix_execution::DataLimits {
                data: ubyte::ByteUnit::Mebibyte(12),
                ..config.data
            },
            limits: nervix_execution::OperationLimits {
                relay_encoded_bytes: ubyte::ByteUnit::Mebibyte(1),
                relay_decoded_bytes: ubyte::ByteUnit::Mebibyte(1),
                relay_scratch_bytes: ubyte::ByteUnit::Mebibyte(1),
                ..config.limits
            },
            ..config
        })
        .assured("the reader can admit a pair of relay batches");
        let runtime = Runtime::with_environment(
            crate::runtime::RuntimeEnvironment {
                db: Some(db),
                ..crate::runtime::RuntimeEnvironment::transient(reader)
            },
            crate::runtime::RuntimeSettings::default(),
        )
        .assured("the persistent reader opens");
        let rows = (0..80)
            .map(|index| MaterializedGenerationRecord {
                _identity: None,
                branch: string_branch_key("tenant", &format!("tenant-{index:02}")),
                row: test_runtime_row([(
                    "payload".to_string(),
                    RuntimeValue::String("p".repeat(512 * 1024)),
                )]),
                standing: Default::default(),
            })
            .collect::<Vec<_>>();
        let schema = rows[0].row.arrow_schema();
        let generation = MaterializedGeneration::new(80, 0, 80, schema.clone(), rows);
        let sealing = nervix_execution::Executor::default();
        let sealed = generation
            .seal(&sealing, &runtime.inner.snapshot_staging)
            .await
            .assured("bounded groups seal");
        let decode_ceiling = runtime
            .executor()
            .budget_capacity(nervix_execution::DataKind::Completion);
        assert!(
            sealed.descriptor.length > decode_ceiling,
            "the complete container could never fit in the reader's working set"
        );
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]).materialized_at(37),
            },
            kind: ModelKind::Relay,
            identifier: named("state"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("store exists")
            .checkpoint_stream_writer()
            .publish_checkpoint_stream(
                &placement,
                CheckpointMetadata {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: sealed.descriptor.revision,
                    length: sealed.descriptor.length,
                    digest: sealed.descriptor.digest,
                },
                std::fs::File::open(sealed.artifact.path()).expect("sealed file opens"),
                || Ok(()),
            )
            .assured("segmented checkpoint publishes");
        let routing = DomainRoutingSnapshot {
            materialized_stream_specs: HashMap::from_iter([(
                named("state"),
                RuntimeMaterializedRelaySpec::new(
                    schema,
                    VmSchemaSensitivity::default(),
                    test_parametrization(&[("tenant", ParseAsType::String)]),
                ),
            )]),
            ..DomainRoutingSnapshot::default()
        };
        let restored = runtime
            .open_stored_materialized_snapshot(&runtime.inner.executor, Some(&routing), &placement)
            .await
            .assured("the stored read fits in bounded pieces")
            .expect("the persisted generation exists");
        assert_eq!(restored.revision, 80);
        assert_eq!(restored.branch_generation, 80);
        assert_eq!(restored.records.len(), 80);
        for (index, record) in restored.records.iter().enumerate() {
            assert_eq!(
                record.branch,
                string_branch_key("tenant", &format!("tenant-{index:02}"))
            );
            assert_eq!(
                record.row.value_at(0).expect("payload reads"),
                Some(RuntimeValue::String("p".repeat(512 * 1024)))
            );
        }
    }

    #[test]
    fn remote_materialized_read_distinguishes_assignment_gaps_from_failures() {
        let target = ClusterNodeName::parse("node-1").expect("the test node name is valid");
        let domain = domain("default");
        let relay = named::<RelayName>("profiles");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };

        assert!(
            MaterializedReadError::from_remote_snapshot_result(
                Ok(None),
                &target,
                placement.clone(),
            )
            .expect("successful materialized-state absence remains absence")
            .is_none()
        );

        let failure = MaterializedReadError::from_remote_snapshot_result(
            Err(Report::new(
                MaterializedSnapshotExchangeError::DispatcherUnavailable {
                    target: target.clone(),
                    placement: placement.clone(),
                },
            )),
            &target,
            placement.clone(),
        )
        .expect_err("a runtime outside a cluster cannot fetch remote materialized state");
        assert!(matches!(
            failure.current_context(),
            MaterializedReadError::RemoteSnapshot {
                target: failed_target,
                placement,
            } if failed_target == &target
                && placement.domain == domain
                && placement.identifier == ModelName::from(&relay)
        ));

        assert!(
            MaterializedReadError::from_remote_snapshot_result(
                Err(Report::new(
                    MaterializedSnapshotExchangeError::RemoteFailure {
                        target: target.clone(),
                        placement: placement.clone(),
                        failure: RemoteOperationFailure::not_ready(RemoteOperationSubject::state(
                            &placement.to_remote(),
                        )),
                    }
                )),
                &target,
                placement,
            )
            .expect("an assignment gap is ordinary materialized-state absence")
            .is_none()
        );
    }

    /// A running domain whose relays `profiles` and `rules` materialize state that holds no record
    /// yet, beside the relay `input` the batches under test arrive on.
    struct MaterializedDomain {
        runtime: Runtime,
        domain: DomainName,
        routing: DomainRoutingCache,
        domain_clock: DomainClock,
        state_schema: Arc<CompiledSchema>,
    }

    impl MaterializedDomain {
        fn install() -> Self {
            let runtime = Runtime::default();
            let domain = domain("default");
            for relay in ["profiles", "rules"] {
                publish_state_identity(
                    &runtime,
                    &domain,
                    ModelKind::Relay,
                    named::<ModelName>(relay),
                );
            }
            let state_schema = test_optional_schema(&[
                OptionalTestField {
                    name: "status",
                    ty: ParseAsType::String,
                    optional: false,
                },
                OptionalTestField {
                    name: "note",
                    ty: ParseAsType::String,
                    optional: true,
                },
                OptionalTestField {
                    name: "evaluated_at",
                    ty: ParseAsType::Datetime,
                    optional: true,
                },
                OptionalTestField {
                    name: "level",
                    ty: ParseAsType::U8,
                    optional: true,
                },
                OptionalTestField {
                    name: "ratio",
                    ty: ParseAsType::F32,
                    optional: true,
                },
                OptionalTestField {
                    name: "weights",
                    ty: ParseAsType::Vec {
                        element: Box::new(ParseAsType::F32),
                    },
                    optional: true,
                },
            ]);
            let (shutdown, _) = watch::channel(false);
            let materialized_stream_specs = ["profiles", "rules"]
                .into_iter()
                .map(|relay| {
                    (
                        named(relay),
                        RuntimeMaterializedRelaySpec::new(
                            state_schema.arrow_schema(),
                            VmSchemaSensitivity::default(),
                            ResolvedParametrization::unparametrized(),
                        ),
                    )
                })
                .collect();
            let relay_services = [(named("input"), test_relay_boundary_services())]
                .into_iter()
                .collect();
            runtime.install_domain_execution(
                &domain,
                DomainExecution {
                    mqtt_ingestor_clients: HashMap::default(),
                    revision: test_execution_revision(&domain, Vec::new()),
                    start_version: 0,
                    domain_clock: test_domain_clock(&domain),
                    shutdown,
                    routing: runtime.stage_domain_routing(
                        &domain,
                        DomainRoutingSnapshot {
                            relay_services,
                            materialized_stream_specs,
                            ..DomainRoutingSnapshot::default()
                        },
                    ),

                    parametrized_entrypoints: HashMap::default(),
                    endpoint_routes: HashMap::default(),
                    node_tasks: HashMap::default(),
                    units_run_on_since: None,
                    units_rest_since: None,
                    emitter_tasks: HashMap::default(),
                    generator_tasks: HashMap::default(),
                    reingestor_tasks: HashMap::default(),
                    placement_tasks: HashMap::default(),
                    relay_state_tasks: BTreeMap::default(),
                    relay_owner_tasks: BTreeMap::default(),
                    tasks: Vec::new(),
                },
            );
            let routing = runtime
                .domain_routing_cache(&domain)
                .expect("the test domain execution publishes routing");
            let domain_clock = test_domain_clock(&domain);
            Self {
                runtime,
                domain,
                routing,
                domain_clock,
                state_schema,
            }
        }

        /// One unparametrized batch of the relay `input`, with its acknowledgement's completion.
        fn input_batch(&self) -> (RelayRecordBatch, AckCompletion) {
            let (acks, completion) = AckSet::root();
            let row = self
                .state_schema
                .batch_from_test_rows([[(
                    "status".to_string(),
                    RuntimeValue::String("pending".to_string()),
                )]])
                .expect("required-wait test Arrow batch must build")
                .runtime_row(0, RuntimeRecordMetadata::test())
                .expect("required-wait test Arrow row must build");
            let batch = RelayRecordBatch::single(self.state_schema.clone(), None, row, acks)
                .expect("required-wait test batch must build");
            (batch, completion)
        }
    }

    /// A task stopped on its own while one of its batches waits for required materialized state
    /// ends the wait at once, as its domain's shutdown would: the batch is refused with the stop
    /// as its reason, and the wait does not outlast the stop.
    #[nervix_primitives::test]
    async fn a_task_stop_ends_a_wait_for_required_materialized_state() {
        let fixture = MaterializedDomain::install();
        let (retained, completion) = fixture.input_batch();
        let MaterializedDomain {
            runtime,
            domain,
            mut routing,
            domain_clock,
            ..
        } = fixture;
        let input_relay = named("input");
        let dependencies = [nervix_models::MaterializedStateDependency {
            relay: named("profiles"),
            policy: nervix_models::MaterializedStatePolicy::RequiredWait,
        }];
        let mut queue = super::required_wait_queue::RequiredWaitQueue::default();
        let outcome = queue
            .resolve_arrived(
                &runtime,
                MaterializedDomainHandles {
                    routing: &mut routing,
                    domain_clock: &domain_clock,
                    domain: &domain,
                },
                input_relay,
                &dependencies,
                retained,
                true,
                None,
            )
            .await;
        assert!(matches!(
            outcome,
            super::required_wait_queue::RequiredWaitResolution::Waiting
        ));
        assert!(
            timeout(Duration::from_millis(50), queue.until_ready())
                .await
                .is_err(),
            "the batch waits while its state is missing and nothing updates its relay"
        );
        drop(queue);
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck(
                "node stopped while waiting for required materialized state at relay 'input'"
                    .to_string()
            )
        );
    }

    /// The values a `DEFAULT` of the relay `profiles`, which assigns `defaults` to its fields,
    /// binds while the relay holds no state.
    async fn resolve_defaults(
        defaults: &[(&str, &str)],
    ) -> error_stack::Result<HashMap<String, RuntimeValue>, MaterializedReadError> {
        let MaterializedDomain {
            runtime,
            domain,
            mut routing,
            ..
        } = MaterializedDomain::install();
        let routing_snapshot = routing.load().clone();
        let assignments = defaults
            .iter()
            .map(|(field, value)| Assignment {
                target: AssignmentTarget::bare(named(field)),
                value: nervix_plexus::parse_expression(value)
                    .expect("the default is a valid expression"),
            })
            .collect();
        let default = nervix_models::MaterializedStateDependency {
            relay: named("profiles"),
            policy: nervix_models::MaterializedStatePolicy::Default(assignments),
        };
        let resolved = runtime
            .resolve_materialized_dependencies(
                &routing_snapshot,
                &domain,
                &None,
                std::slice::from_ref(&default),
                Timestamp::from_unix_nanos(0),
            )
            .await?;
        let MaterializedDependencyResolution::Ready(values) = resolved else {
            panic!("a default is ready at once");
        };
        Ok(values)
    }

    /// Creation types a default's literal by the field it fills, so the value bound at run time has
    /// that type too: a literal left at `I64` or `F64` would fail every batch that reads the state.
    #[nervix_primitives::test]
    async fn a_literal_default_has_the_type_of_the_field_it_fills() {
        let values = resolve_defaults(&[
            ("status", "'unknown'"),
            ("level", "5"),
            ("ratio", "-0.5"),
            ("weights", "vec(0.0, 1.5)"),
        ])
        .await
        .expect("every default resolves");
        let bound = ["level", "ratio", "weights"].map(|field| {
            values
                .get(&format!("relay_state.profiles.{field}"))
                .cloned()
        });
        assert_eq!(
            bound,
            [
                Some(RuntimeValue::U8(5)),
                Some(RuntimeValue::F32((-0.5_f32).into())),
                Some(RuntimeValue::Vec(vec![
                    RuntimeValue::F32(0.0_f32.into()),
                    RuntimeValue::F32(1.5_f32.into()),
                ])),
            ]
        );
    }

    /// Creation accepts a default that can give null for an optional field, and the field then
    /// reads as null, as an omitted one does.
    #[nervix_primitives::test]
    async fn a_default_that_gives_null_leaves_its_optional_field_null() {
        let values = resolve_defaults(&[
            ("status", "'unknown'"),
            ("level", "TRY_PARSE('not a number')"),
            ("evaluated_at", "TRY_PARSE('2024-02-29T12:00:00Z')"),
        ])
        .await
        .expect("every default resolves");
        assert!(!values.contains_key("relay_state.profiles.level"));
        assert!(matches!(
            values.get("relay_state.profiles.evaluated_at"),
            Some(RuntimeValue::Datetime(_))
        ));
    }

    /// A strict conversion that fails is the default's own error. Read as a null, it would leave an
    /// optional field empty with nothing reported.
    #[nervix_primitives::test]
    async fn a_default_whose_conversion_fails_reports_that_failure() {
        let error = resolve_defaults(&[("status", "'unknown'"), ("level", "PARSE('300')")])
            .await
            .expect_err("300 does not fit U8");
        assert!(matches!(
            error.current_context(),
            MaterializedReadError::DefaultExpression { field, .. } if field.as_str() == "level"
        ));
        assert!(matches!(
            error.downcast_ref::<RuntimeVmCompileError>(),
            Some(RuntimeVmCompileError::ConstantExpressionFailed {
                code: nervix_vm::ErrorCode::CastFailed,
                ..
            })
        ));
    }

    #[nervix_primitives::test]
    async fn materialized_dependencies_resolve_defaults_and_stop_in_declaration_order() {
        let MaterializedDomain {
            runtime,
            domain,
            mut routing,
            domain_clock,
            state_schema,
        } = MaterializedDomain::install();
        let routing_snapshot = routing.load().clone();

        let default = nervix_models::MaterializedStateDependency {
            relay: named("profiles"),
            policy: nervix_models::MaterializedStatePolicy::Default(vec![
                Assignment {
                    target: AssignmentTarget::bare(named("status")),
                    value: Expression::Literal(nervix_models::Literal::String(
                        "unknown".to_string(),
                    )),
                },
                Assignment {
                    target: AssignmentTarget::bare(named("evaluated_at")),
                    value: nervix_plexus::parse_expression("now()")
                        .expect("NOW is a valid materialized default expression"),
                },
            ]),
        };
        let execution_now = Timestamp::from_unix_nanos(946_684_800_000_000_000);
        let resolved = runtime
            .resolve_materialized_dependencies(
                &routing_snapshot,
                &domain,
                &None,
                std::slice::from_ref(&default),
                execution_now,
            )
            .await
            .expect("default dependency should resolve");
        let MaterializedDependencyResolution::Ready(values) = resolved else {
            panic!("default dependency should be ready");
        };
        assert_eq!(
            values.get("relay_state.profiles.status"),
            Some(&RuntimeValue::String("unknown".to_string()))
        );
        assert!(!values.contains_key("relay_state.profiles.note"));
        assert_eq!(
            values.get("relay_state.profiles.evaluated_at"),
            Some(&RuntimeValue::Datetime(
                execution_now.as_datetime().fixed_offset()
            ))
        );

        let requested_branch = string_branch_key("tenant", "acme");
        let duplicate_error = runtime
            .resolve_materialized_dependencies(
                &routing_snapshot,
                &domain,
                &requested_branch,
                &[default.clone(), default.clone()],
                execution_now,
            )
            .await
            .err()
            .expect("a repeated dependency must be a typed failure");
        assert!(matches!(
            duplicate_error.current_context(),
            MaterializedReadError::DuplicateDependency {
                domain: error_domain,
                relay,
                branch,
            } if error_domain == &domain
                && relay == &named("profiles")
                && branch == &requested_branch
        ));

        let incomplete_default = nervix_models::MaterializedStateDependency {
            relay: named("profiles"),
            policy: nervix_models::MaterializedStatePolicy::Default(vec![Assignment {
                target: AssignmentTarget::bare(named("note")),
                value: Expression::Literal(nervix_models::Literal::String(
                    "optional only".to_string(),
                )),
            }]),
        };
        let incomplete_error = runtime
            .resolve_materialized_dependencies(
                &routing_snapshot,
                &domain,
                &requested_branch,
                &[incomplete_default],
                execution_now,
            )
            .await
            .err()
            .expect("a default that omits a required field must be a typed failure");
        assert!(matches!(
            incomplete_error.current_context(),
            MaterializedReadError::DefaultRequiredField {
                domain: error_domain,
                relay,
                branch,
                field,
            } if error_domain == &domain
                && relay == &named("profiles")
                && branch == &requested_branch
                && field == "status"
        ));

        let wait = nervix_models::MaterializedStateDependency {
            relay: named("profiles"),
            policy: nervix_models::MaterializedStatePolicy::RequiredWait,
        };
        let skip = nervix_models::MaterializedStateDependency {
            relay: named("rules"),
            policy: nervix_models::MaterializedStatePolicy::RequiredSkip,
        };
        assert!(matches!(
            runtime
                .resolve_materialized_dependencies(
                    &routing_snapshot,
                    &domain,
                    &None,
                    &[wait.clone(), skip.clone()],
                    Timestamp::from_unix_nanos(1),
                )
                .await
                .expect("missing dependencies should produce a policy outcome"),
            MaterializedDependencyResolution::Wait
        ));
        assert!(matches!(
            runtime
                .resolve_materialized_dependencies(
                    &routing_snapshot,
                    &domain,
                    &None,
                    &[skip, wait],
                    Timestamp::from_unix_nanos(1),
                )
                .await
                .expect("missing dependencies should produce a policy outcome"),
            MaterializedDependencyResolution::Skip
        ));

        let (acks, completion) = AckSet::root();
        let retained_row = state_schema
            .batch_from_test_rows([[(
                "status".to_string(),
                RuntimeValue::String("pending".to_string()),
            )]])
            .expect("required-wait branch Arrow batch must build")
            .runtime_row(0, RuntimeRecordMetadata::test())
            .expect("required-wait branch Arrow row must build");
        let retained = RelayRecordBatch::single(
            state_schema.clone(),
            string_branch_key("tenant", "acme"),
            retained_row,
            acks,
        )
        .expect("required-wait branch batch must build");
        let input_relay = named("input");
        let dependencies = [nervix_models::MaterializedStateDependency {
            relay: named("profiles"),
            policy: nervix_models::MaterializedStatePolicy::RequiredWait,
        }];
        {
            let mut queue = super::required_wait_queue::RequiredWaitQueue::default();
            let outcome = queue
                .resolve_arrived(
                    &runtime,
                    MaterializedDomainHandles {
                        routing: &mut routing,
                        domain_clock: &domain_clock,
                        domain: &domain,
                    },
                    input_relay,
                    &dependencies,
                    retained,
                    true,
                    None,
                )
                .await;
            assert!(matches!(
                outcome,
                super::required_wait_queue::RequiredWaitResolution::Waiting
            ));
            assert!(
                timeout(Duration::from_millis(50), queue.until_ready())
                    .await
                    .is_err(),
                "an empty non-owner relay presence must not evict retained branch work"
            );
        }
        assert!(matches!(
            completion.wait().await,
            AckOutcome::NoAck(reason)
                if reason.contains("node stopped while waiting for required materialized state")
        ));

        let (acks, completion) = AckSet::root();
        let retained_row = state_schema
            .batch_from_test_rows([[(
                "status".to_string(),
                RuntimeValue::String("pending".to_string()),
            )]])
            .expect("required-wait test Arrow batch must build")
            .runtime_row(0, RuntimeRecordMetadata::test())
            .expect("required-wait test Arrow row must build");
        let retained = RelayRecordBatch::single(state_schema, None, retained_row, acks)
            .expect("required-wait test batch must build");
        let mut queue = super::required_wait_queue::RequiredWaitQueue::default();
        assert!(matches!(
            queue
                .resolve_arrived(
                    &runtime,
                    MaterializedDomainHandles {
                        routing: &mut routing,
                        domain_clock: &domain_clock,
                        domain: &domain,
                    },
                    named("input"),
                    &[nervix_models::MaterializedStateDependency {
                        relay: named("profiles"),
                        policy: nervix_models::MaterializedStatePolicy::RequiredWait,
                    }],
                    retained,
                    false,
                    None,
                )
                .await,
            super::required_wait_queue::RequiredWaitResolution::Finished
        ));
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck(
                "node stopped while waiting for required materialized state at relay 'input'"
                    .to_string()
            )
        );
    }
}
