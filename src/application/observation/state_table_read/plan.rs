//! What a state table is at one committed revision, and what a statement asks of it.
//!
//! Layer: control plane.
//! - **Owns.** Finding an entity's state tables, their columns and the units that keep them in the
//!   committed schedule, checking a statement against them, and the lanes it still has to read.
//! - **Depends on.** The committed schedule, the section layouts of processors, the condition
//!   planner, the bounds of a session and the continuation codec.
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
    ClusterNodeName, CreateRelay, CreateSchema, DomainName, DomainStatus, Expression, FieldName,
    ModelKind, NodeRef, NodeSchedule, ResolvedParametrization, ScheduledDomain, SchemaField,
    SchemaFingerprint, StateInspectionPageRequest, StateInspectionRejection, StateTableRef, Unit,
    expression_to_plexus,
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
            state_table_plan::{plan_direct_lookup, state_table_columns, unknown_table_detail},
        },
        session_service::SessionServiceImpl,
    },
    runtime::state_table_filter::StateTableScopes,
    state_inspection_cursor::{ContinuationScope, InspectedState, StateInspectionCursor},
};

/// The columns of one state table, as the units that keep it lay out its rows.
#[derive(Debug, Clone)]
pub(super) struct TableColumns {
    pub(super) table: StateTableRef,
    /// The columns of the state itself.
    pub(super) state: Vec<SchemaField>,
    /// The columns of an ordering key, which follow those of the state.
    pub(super) ordering_key: Vec<SchemaField>,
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

/// One reply of a state table read, planned at one committed revision.
pub(super) struct TablePlan {
    pub(super) query: TableQuery,
    /// The columns of the reply's rows.
    pub(super) columns: Vec<StateTableColumn>,
    pub(super) unread: UnreadLanes,
    /// The node each of the table's units runs on. A unit that runs nowhere has none.
    pub(super) owners: BTreeMap<Unit, ClusterNodeName>,
    /// The most rows of the reply.
    pub(super) rows: usize,
    pub(super) limits: SessionLimits,
    pub(super) continuation: ContinuationPlan,
}

/// The read's continuation: where the last reply ended, and what seals where this one does.
pub(super) struct ContinuationPlan {
    /// The continuation secret this node had applied when the read was planned.
    pub(super) secret: Option<ContinuationSecret>,
    pub(super) scope: ContinuationScope,
    pub(super) cursor: StateInspectionCursor,
}

impl TableColumns {
    /// The fields of a unit's rows, in their order.
    pub(super) fn fields(&self) -> Vec<SchemaField> {
        let mut fields = self.state.clone();
        fields.extend(self.ordering_key.iter().cloned());
        fields
    }
}

impl EntityTables {
    /// The table a statement names `name`.
    fn named(&self, name: &FieldName) -> Option<&TableColumns> {
        self.tables
            .iter()
            .find(|columns| columns.table.name() == name.as_str())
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
            ordering_key: &self.columns.ordering_key,
        }
    }
}

impl TablePlan {
    /// The node that answers for `unit`.
    pub(super) fn owner(&self, unit: Unit) -> Result<&ClusterNodeName, StateInspectionRejection> {
        self.owners
            .get(&unit)
            .ok_or(StateInspectionRejection::OwnerUnavailable)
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
                ordering_key: section.key,
            });
        }
        let parametrization =
            row_parametrization(layout.scheduled.node.resolved_parametrization.as_ref())?;
        Ok(EntityTables {
            scheduled: layout.scheduled,
            partitions,
            parametrization,
            tables,
            _metadata: layout._metadata,
        })
    }

    /// Plans one reply of `statement`, which resolves everything a client can have wrong about it
    /// before any unit is asked.
    pub(super) async fn table_plan(
        &self,
        statement: TableStatement<'_>,
    ) -> Result<TablePlan, StateInspectionRefusal> {
        let TableStatement {
            domain,
            entity,
            table,
            condition,
            page,
        } = statement;
        let state = self.inner.consensus.current_runtime_state().await;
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
                unknown_table_detail(entity.kind, table),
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
        let lookup = plan_direct_lookup(condition, parametrization, query.partitions.are_moving());
        let limits = self.inner.session_limits;
        let rows = self.reply_rows(page, &limits)?;
        let secret = self.inner.consensus.continuation_secret();
        let scope = continuation_scope(statement)?;
        let token = match page {
            Some(page) => page.after.as_deref(),
            None => None,
        };
        let mut cursor = StateInspectionCursor {
            schema: query.schema,
            epoch: query.partitions.epoch,
            position: None,
        };
        if let Some(token) = token {
            let resumed: StateInspectionCursor =
                self.open_continuation(secret.as_ref(), &scope, token, limits.string_bytes())?;
            // The rows of another state identity are other rows, and the positions of another
            // partition count name other partitions.
            if resumed.schema != cursor.schema || resumed.epoch != cursor.epoch {
                return Err(StateInspectionRejection::StaleContinuation.into());
            }
            cursor = resumed;
        }
        let units: BTreeSet<Unit> = tables.scheduled.placement.units.keys().copied().collect();
        let position = cursor.position.as_ref();
        let lanes = if lookup.is_empty() {
            Vec::new()
        } else {
            let resumed = position.map(|position| position.lane);
            query.partitions.lanes(&units, lookup.partition, resumed)
        };
        // A lane this node does not find is one of a schedule it has not applied yet, or no longer
        // has while the node that sealed the continuation still did.
        let unread = UnreadLanes::of(lanes, position).ok_or(StateInspectionRejection::NotReady)?;
        let local = self.inner.consensus.local_node_id();
        let mut owners = BTreeMap::new();
        for unit in units {
            if let Ok(owner) = inspection_owner(&tables.scheduled, unit, local) {
                owners.insert(unit, owner);
            }
        }
        let columns = state_table_columns(
            query.parametrization.is_some(),
            query.branch_fields(),
            &query.columns.state,
            &query.columns.ordering_key,
        );
        Ok(TablePlan {
            query,
            columns,
            unread,
            owners,
            rows,
            limits,
            continuation: ContinuationPlan {
                secret,
                scope,
                cursor,
            },
        })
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
        } => RowParametrization::new(parametrizer.clone(), schema.fields.clone())
            .map(Some)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady)),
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
        ordering_key: Vec::new(),
    })
}
