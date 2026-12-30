//! What a state table is at one committed revision, and what a statement asks of it.
//!
//! Layer: control plane.
//! - **Owns.** Finding an entity's state tables, their columns and the units that keep them in the
//!   committed schedule, who answers for each unit, checking a statement against them, and the lanes
//!   it still has to read.
//! - **Depends on.** The committed schedule, gossip's live runs, the section layouts of processors,
//!   the condition planner, the bounds of a session and the continuation codec.
//! - **Must not know.** How a page is fetched or examined, Row frames, or how pages become a reply.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::Schema;
use nervix_client_wire::{
    RowParametrization, SessionLimits, StateInspectionRefusal, StateTableColumn,
};
use nervix_consensus::{ConsensusRuntimeState, ContinuationSecret};
use nervix_execution::{Cancellation, Executor, MemoryClass, Reservation};
use nervix_models::{
    ClusterNodeIdentity, CreateRelay, CreateSchema, DomainName, DomainStatus, Expression,
    FieldName, ModelKind, NodeRef, NodeSchedule, ProcessorStateSection, ResolvedParametrization,
    ScheduledDomain, SchemaField, SchemaFingerprint, StateInspectionPageRequest,
    StateInspectionRejection, StateTableRef, Unit, WasmProcessorName, expression_to_plexus,
};
use nervix_primitives::sync::StdArc;

use super::lanes::{TablePartitions, UnreadLanes};
use crate::{
    application::{
        observation::{
            inspection_pages::{
                domain_udf_signatures, inspection_owner, inspection_refusal,
                materialized_record_fields, validate_state_table_where,
            },
            state_table_plan::{plan_partition_lookup, state_table_columns},
        },
        session_service::SessionServiceImpl,
    },
    runtime::state_table_filter::{StateTableKey, StateTableScopes},
    state_inspection_cursor::{ContinuationScope, InspectedState, StateInspectionCursor},
};

/// The columns of one state table, as the units that keep it lay out its rows.
#[derive(Debug, Clone)]
pub(super) struct TableColumns {
    pub(super) table: StateTableRef,
    /// The columns of the state itself.
    pub(super) state: Vec<SchemaField>,
    /// The columns of a key the rows carry beside their state, which follow those of the state.
    pub(super) key_fields: Vec<SchemaField>,
}

/// The state tables of one entity at one committed revision.
pub(super) struct EntityTables {
    pub(super) scheduled: NodeSchedule,
    pub(super) partitions: TablePartitions,
    /// The branch key every row begins with, or nothing for unparametrized state.
    pub(super) parametrization: Option<RowParametrization>,
    tables: Vec<TableColumns>,
    /// What an inferencer's tables are laid out within.
    _metadata: Option<Reservation>,
}

/// One state table with the condition a read selects its rows by, as the node that was asked for
/// the read and the nodes that keep the table's units both see it.
pub(super) struct TableQuery {
    pub(super) domain: DomainName,
    pub(super) columns: TableColumns,
    pub(super) condition: Option<Expression>,
    /// The identity of the table's state.
    pub(super) schema: SchemaFingerprint,
    pub(super) partitions: TablePartitions,
    pub(super) parametrization: Option<RowParametrization>,
    /// The Arrow fields of a unit's rows.
    pub(super) layout: StdArc<Schema>,
}

/// A statement that reads a state table.
#[derive(Clone, Copy)]
pub(super) struct TableStatement<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) entity: &'a NodeRef,
    pub(super) table: &'a FieldName,
    pub(super) condition: Option<&'a Expression>,
    pub(super) page: Option<&'a StateInspectionPageRequest>,
}

/// Where a plan has a reply begin.
#[derive(Clone, Copy)]
pub(super) enum ReplyStart<'a> {
    /// Where the statement says: at its continuation, or at the first row of the table.
    Statement,
    /// Where the same reply has come to by the plan of an earlier committed state.
    Reached(&'a StateInspectionCursor),
}

/// One reply of a state table read, planned at one committed revision.
pub(super) struct TablePlan {
    pub(super) units: TableUnits,
    /// The columns of the reply's rows.
    pub(super) columns: Vec<StateTableColumn>,
    pub(super) unread: UnreadLanes,
    /// The most rows of the reply.
    pub(super) rows: usize,
    pub(super) limits: SessionLimits,
    pub(super) continuation: ContinuationPlan,
}

/// What the units that keep a table are asked, and who answers for each of them.
pub(super) struct TableUnits {
    /// The committed state that has the units there.
    pub(super) revision: u64,
    pub(super) query: TableQuery,
    /// Nobody answers for a unit that runs nowhere, or whose node was not live when the reply was
    /// planned.
    pub(super) owners: BTreeMap<Unit, UnitOwner>,
}

/// Who answers for a unit of a table.
pub(super) enum UnitOwner {
    /// The node that was asked for the read.
    Local,
    /// The live run of another node.
    Remote(ClusterNodeIdentity),
}

/// The read's continuation: where this reply begins, and what seals where it ends.
pub(super) struct ContinuationPlan {
    /// The continuation secret this node had applied when the reply was planned.
    pub(super) secret: Option<ContinuationSecret>,
    pub(super) scope: ContinuationScope,
    pub(super) cursor: StateInspectionCursor,
}

impl TableColumns {
    /// The fields of a unit's rows, in their order.
    pub(super) fn fields(&self) -> Vec<SchemaField> {
        let mut fields = self.state.clone();
        fields.extend(self.key_fields.iter().cloned());
        fields
    }

    /// The key a unit's rows carry beside their state, by what it does for them.
    fn key(&self) -> Option<StateTableKey<'_>> {
        match &self.table {
            StateTableRef::Relay(_) | StateTableRef::WasmTable { .. } => None,
            StateTableRef::Processor { section, .. } => {
                StateTableKey::of_section(*section, &self.key_fields)
            }
        }
    }
}

impl EntityTables {
    /// The table a statement names `name`.
    fn named(&self, name: &FieldName) -> Option<&TableColumns> {
        self.tables
            .iter()
            .find(|columns| columns.table.name() == name.as_str())
    }

    /// Human-readable refusal detail listing the tables this entity actually offers.
    fn unknown_table_detail(&self, requested: &FieldName) -> String {
        let offered = self
            .tables
            .iter()
            .map(|columns| columns.table.name())
            .collect::<Vec<_>>();
        format!(
            "unknown state table '{requested}'; offered tables: {}",
            offered.join(", ")
        )
    }

    /// The table `table` refers to.
    pub(super) fn referred(&self, table: &StateTableRef) -> Option<&TableColumns> {
        self.tables.iter().find(|columns| columns.table == *table)
    }

    /// A read of the table with `columns`, which selects its rows by `condition`.
    pub(super) fn query(
        &self,
        domain: &DomainName,
        columns: &TableColumns,
        condition: Option<Expression>,
    ) -> TableQuery {
        TableQuery {
            domain: domain.clone(),
            columns: columns.clone(),
            condition,
            schema: self.scheduled.node.schema_fingerprint,
            partitions: self.partitions,
            parametrization: self.parametrization.clone(),
            layout: StdArc::new(SchemaField::arrow_schema(&columns.fields())),
        }
    }
}

impl TableQuery {
    /// The fields of the branch key, in the order its schema declares them.
    pub(super) fn branch_fields(&self) -> &[SchemaField] {
        match &self.parametrization {
            Some(parametrization) => parametrization.fields(),
            None => &[],
        }
    }

    /// What the condition can name.
    pub(super) fn scopes(&self) -> StateTableScopes<'_> {
        StateTableScopes {
            parametrized: self.parametrization.is_some(),
            branch: self.branch_fields(),
            state: &self.columns.state,
            key: self.columns.key(),
        }
    }
}

impl SessionServiceImpl {
    /// The state tables of `entity` in the committed `state`. An inferencer's are laid out within a
    /// charge of `class`, taken through `executor`.
    pub(super) async fn entity_tables(
        &self,
        executor: &Executor,
        class: MemoryClass,
        state: ConsensusRuntimeState,
        domain: &DomainName,
        entity: &NodeRef,
    ) -> Result<EntityTables, StateInspectionRejection> {
        let running = match state.domains.get(domain) {
            Some(domain) => domain.status != DomainStatus::Stopped,
            None => false,
        };
        let scheduled = state
            .schedule
            .domain(domain)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        let node = scheduled
            .node(entity)
            .ok_or(StateInspectionRejection::UnknownEntity)?
            .node;
        let partitions = TablePartitions::of(&scheduled.schedule, node, running);
        if entity.kind == ModelKind::Relay {
            let columns = relay_columns(scheduled, entity)?;
            let placed = scheduled
                .node(entity)
                .ok_or(StateInspectionRejection::UnknownEntity)?;
            return Ok(EntityTables {
                scheduled: placed.cloned(),
                partitions,
                parametrization: row_parametrization(node.resolved_parametrization.as_ref())?,
                tables: vec![columns],
                _metadata: None,
            });
        }
        if entity.kind == ModelKind::WasmProcessor {
            let placed = scheduled
                .node(entity)
                .ok_or(StateInspectionRejection::UnknownEntity)?;
            let processor_name = WasmProcessorName::from(&entity.identifier);
            let mut tables = Vec::with_capacity(node.wasm_state_tables.len().saturating_add(1));
            tables.push(TableColumns {
                table: StateTableRef::Processor {
                    processor: entity.clone(),
                    section: ProcessorStateSection::Header,
                },
                state: ProcessorStateSection::wasm_header_fields(),
                key_fields: Vec::new(),
            });
            for declared in &node.wasm_state_tables {
                tables.push(TableColumns {
                    table: StateTableRef::WasmTable {
                        processor: processor_name.clone(),
                        table: declared.name.clone(),
                    },
                    state: declared.columns.clone(),
                    key_fields: Vec::new(),
                });
            }
            return Ok(EntityTables {
                scheduled: placed.cloned(),
                partitions,
                parametrization: row_parametrization(node.resolved_parametrization.as_ref())?,
                tables,
                _metadata: None,
            });
        }
        let layout = self
            .prepared_processor_layout(executor, class, state.schedule, domain, entity)
            .await?;
        let mut tables = Vec::with_capacity(layout.sections.len());
        for section in layout.sections {
            tables.push(TableColumns {
                table: StateTableRef::Processor {
                    processor: entity.clone(),
                    section: section.section,
                },
                state: section.complete_fields,
                key_fields: section.key,
            });
        }
        let parametrization =
            row_parametrization(layout.scheduled.node.resolved_parametrization.as_ref())?;
        Ok(EntityTables {
            scheduled: layout.scheduled,
            partitions,
            parametrization,
            tables,
            _metadata: layout.metadata,
        })
    }

    /// Plans a reply of `statement` as [`Self::table_plan`] does, once this node has applied the
    /// committed state at `revision`.
    pub(super) async fn later_table_plan(
        &self,
        revision: u64,
        statement: TableStatement<'_>,
        start: ReplyStart<'_>,
    ) -> Result<TablePlan, StateInspectionRefusal> {
        if !self.has_applied(revision).await {
            return Err(StateInspectionRejection::OwnerUnavailable.into());
        }
        self.table_plan(statement, start).await
    }

    /// Plans a reply of `statement` from `start` on, which resolves everything a client can have
    /// wrong about it before any unit is asked.
    pub(super) async fn table_plan(
        &self,
        statement: TableStatement<'_>,
        start: ReplyStart<'_>,
    ) -> Result<TablePlan, StateInspectionRefusal> {
        let TableStatement {
            domain,
            entity,
            table,
            condition,
            page,
        } = statement;
        let state = self.inner.consensus.current_runtime_state().await;
        let revision = state.revision;
        let functions = match (condition, state.schedule.domain(domain)) {
            (Some(_), Some(scheduled)) => domain_udf_signatures(&scheduled.schedule),
            _ => Default::default(),
        };
        let executor = self.inner.runtime.inspection_executor();
        let tables = self
            .entity_tables(executor, MemoryClass::StateRead, state, domain, entity)
            .await?;
        let Some(columns) = tables.named(table) else {
            return Err(StateInspectionRefusal::with_detail(
                StateInspectionRejection::UnknownTable,
                tables.unknown_table_detail(table),
            ));
        };
        let query = tables.query(domain, columns, condition.cloned());
        let parametrization = tables
            .scheduled
            .node
            .resolved_parametrization
            .as_ref()
            .ok_or(StateInspectionRejection::NotReady)?;
        if let Some(condition) = condition {
            validate_state_table_where(condition, query.scopes(), functions)?;
        }
        let lookup =
            plan_partition_lookup(condition, parametrization, query.partitions.are_moving());
        let limits = self.inner.session_limits;
        let rows = self.reply_rows(page, &limits)?;
        let secret = self.inner.consensus.continuation_secret();
        let scope = continuation_scope(statement)?;
        let token = match page {
            Some(page) => page.after.as_deref(),
            None => None,
        };
        let first = StateInspectionCursor {
            schema: query.schema,
            partitioning: query.partitions.partitioning(),
            position: None,
        };
        let cursor = match (start, token) {
            (ReplyStart::Statement, None) => first,
            (ReplyStart::Statement, Some(token)) => {
                let resumed: StateInspectionCursor =
                    self.open_continuation(secret.as_ref(), &scope, token, limits.string_bytes())?;
                if !resumed.shares_rows_with(&first) {
                    return Err(StateInspectionRejection::StaleContinuation.into());
                }
                resumed
            }
            (ReplyStart::Reached(reached), _) => {
                // What the reply already holds are other rows than the table has now.
                if !reached.shares_rows_with(&first) {
                    return Err(StateInspectionRejection::NotReady.into());
                }
                reached.clone()
            }
        };
        let units: BTreeSet<Unit> = tables.scheduled.placement.units.keys().copied().collect();
        // A lane this node does not find is one of a schedule it has not applied yet, or no longer
        // has while the node that sealed the continuation still did.
        let unread = query
            .partitions
            .unread(&units, lookup, cursor.position.as_ref())
            .ok_or(StateInspectionRejection::NotReady)?;
        let owners = self.unit_owners(&tables.scheduled, units).await;
        let columns = state_table_columns(
            query.parametrization.is_some(),
            query.branch_fields(),
            &query.columns.state,
            query.columns.key(),
        );
        Ok(TablePlan {
            units: TableUnits {
                revision,
                query,
                owners,
            },
            columns,
            unread,
            rows,
            limits,
            continuation: ContinuationPlan {
                secret,
                scope,
                cursor,
            },
        })
    }

    /// Who answers for each of `units` as `scheduled` places them.
    async fn unit_owners(
        &self,
        scheduled: &NodeSchedule,
        units: BTreeSet<Unit>,
    ) -> BTreeMap<Unit, UnitOwner> {
        let local = self.inner.consensus.local_node_id();
        let live = self.live_node_incarnations().await;
        let mut owners = BTreeMap::new();
        for unit in units {
            let Ok(node) = inspection_owner(scheduled, unit, local) else {
                continue;
            };
            if node == *local {
                owners.insert(unit, UnitOwner::Local);
                continue;
            }
            if let Some(&incarnation) = live.get(&node) {
                let run = ClusterNodeIdentity::new(node, incarnation);
                owners.insert(unit, UnitOwner::Remote(run));
            }
        }
        owners
    }

    /// The most rows a reply to `page` holds: what the statement asks for, or the most this node
    /// and the session allow.
    fn reply_rows(
        &self,
        page: Option<&StateInspectionPageRequest>,
        limits: &SessionLimits,
    ) -> Result<usize, StateInspectionRejection> {
        let settings = self.inner.runtime.state_inspection_settings();
        let most = settings
            .max_rows
            .value()
            .get()
            .min(limits.collection_entries());
        let Some(page) = page else {
            return Ok(most);
        };
        let rows = usize::try_from(page.limit.get())
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::InvalidLimit))?;
        if rows > most {
            return Err(StateInspectionRejection::InvalidLimit);
        }
        Ok(rows)
    }
}

/// The read a continuation of `statement` belongs to.
fn continuation_scope(
    statement: TableStatement<'_>,
) -> Result<ContinuationScope, StateInspectionRejection> {
    let condition = match statement.condition {
        Some(condition) => Some(expression_to_plexus(condition).map_err(|error| {
            inspection_refusal(error, StateInspectionRejection::InvalidCondition)
        })?),
        None => None,
    };
    let state = if statement.entity.kind == ModelKind::Relay {
        InspectedState::MaterializedRelay
    } else {
        InspectedState::Processor
    };
    Ok(ContinuationScope::for_table(
        state,
        statement.domain.clone(),
        statement.entity.clone(),
        statement.table.clone(),
        condition,
    ))
}

/// The branch key the rows of a node with this parametrization begin with. The key of an inherited
/// parametrizer is known before its external system has named its partitions.
fn row_parametrization(
    parametrization: Option<&ResolvedParametrization>,
) -> Result<Option<RowParametrization>, StateInspectionRejection> {
    let parametrization = parametrization.ok_or(StateInspectionRejection::NotReady)?;
    match parametrization {
        ResolvedParametrization::Unparametrized => Ok(None),
        ResolvedParametrization::Parametrized {
            parametrizer,
            schema,
            ..
        }
        | ResolvedParametrization::AwaitingTopology {
            parametrizer,
            schema,
        } => {
            let rows = RowParametrization::new(parametrizer.clone(), schema.fields.clone())
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
            Ok(Some(rows))
        }
    }
}

/// The columns of the one table of a materialized relay: its record's fields, and between which
/// instants the record was ingested.
fn relay_columns(
    domain: &ScheduledDomain,
    relay: &NodeRef,
) -> Result<TableColumns, StateInspectionRejection> {
    let relay = domain
        .scheduled::<CreateRelay>(relay.identifier.clone())
        .ok_or(StateInspectionRejection::UnknownEntity)?
        .config;
    if relay.materialized_state.is_none() {
        return Err(StateInspectionRejection::NotMaterialized);
    }
    let schema = domain
        .schedule
        .configured::<CreateSchema>(&relay.schema)
        .ok_or(StateInspectionRejection::NotReady)?;
    Ok(TableColumns {
        table: StateTableRef::Relay(relay.name.clone()),
        state: materialized_record_fields(&schema.fields, &Cancellation::cooperative())?,
        key_fields: Vec::new(),
    })
}
