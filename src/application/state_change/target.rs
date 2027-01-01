//! What a statement that changes a state table names in one committed schedule, and what a later
//! schedule says about it.
//!
//! Layer: decisions.
//! - **Owns.** Resolving the statement's graph node, its table, the change the table accepts and
//!   the columns the table's rows have; why a statement is refused before it changes anything; the
//!   units a condition can select rows in; and whether a schedule still declares the same target
//!   and which node runs one of its units.
//! - **Depends on.** Committed schedules, the one declaration of state per graph node kind, the
//!   fingerprint of a graph node's definition and the direct lookup of a condition.
//! - **Must not know.** How a condition or a `SET` list is compiled, how a unit's rows are changed,
//!   who asked for the change, or how its answer is rendered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{collections::BTreeSet, fmt};

use error_stack::Report;
use nervix_interconnect::state_change::StateTableChange;
use nervix_models::{
    ChangedStateTable, ClusterNodeName, ClusterSchedule, CreateDeduplicator, CreateInferencer,
    CreateRelay, CreateSchema, CreateWasmProcessor, DeduplicatorName, DomainName, DomainSchedule,
    Expression, FieldName, InferencerName, Model, ModelKind, NodeDefinitionFingerprint, NodeRef,
    ParametrizerName, PartitionEpochNumber, PlacedNode, ProcessorStateSection, RelayName,
    ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain, SchemaField,
    StateChangeOperation, StateInspectionRefusal, StateOrigin, StateTable, StateTableTarget, Unit,
    WasmProcessorName, WasmStateTableSchema,
};
use strum::IntoEnumIterator as _;
use thiserror::Error;

use crate::{
    application::observation::state_table_plan::{plan_partition_lookup, unknown_table_detail},
    registry::{ExecutionRevisionError, OwnedModels},
};

/// Why a statement that changes a state table was refused before it changed anything.
#[derive(Debug, Error)]
pub(super) enum StateChangeRefusal {
    #[error("domain '{domain}' does not exist")]
    UnknownDomain { domain: DomainName },
    #[error("{} '{}' does not exist in this domain", .target.kind.as_str(), .target.identifier)]
    UnknownTarget { target: NodeRef },
    #[error("relay '{relay}' keeps no materialized state")]
    NotMaterialized { relay: RelayName },
    #[error("inferencer '{inferencer}' keeps no carried state")]
    NoCarriedState { inferencer: InferencerName },
    #[error("{}", unknown_table_detail(.target.kind, .requested))]
    UnknownTable {
        target: NodeRef,
        requested: FieldName,
    },
    #[error("{}", WasmUnknownTable::of(.target, .requested, .tables))]
    WasmUnknownTable {
        target: NodeRef,
        requested: FieldName,
        tables: Vec<WasmStateTableSchema>,
    },
    #[error("{}", UnacceptedChange::of(.target, *.table, *.operation))]
    ChangeNotAccepted {
        target: NodeRef,
        table: StateTable,
        operation: StateChangeOperation,
    },
    #[error("{}", WasmUnacceptedChange::of(.target, .requested, *.operation, .tables))]
    WasmChangeNotAccepted {
        target: NodeRef,
        requested: FieldName,
        operation: StateChangeOperation,
        tables: Vec<WasmStateTableSchema>,
    },
    /// The committed schedule names the graph node without a schema it is read by, or without the
    /// units its parametrizer divides it into.
    #[error("{} '{}' is not scheduled completely yet", .target.kind.as_str(), .target.identifier)]
    NotReady { target: NodeRef },
    /// The committed schedule could not be read as an identity of the graph node. The registry's
    /// report is beneath.
    #[error("the definition of {} '{}' could not be read", .target.kind.as_str(), .target.identifier)]
    Definition { target: NodeRef },
    /// What is wrong with the list is beneath.
    #[error("the SET list of the statement is not valid")]
    InvalidAssignments,
    #[error("the condition of the statement is not valid: {}", refusal_text(.refusal))]
    InvalidCondition { refusal: StateInspectionRefusal },
    /// The interconnect's report is beneath.
    #[error("the statement is too large to send to the nodes that keep the state")]
    TooLarge,
}

/// What the shared check of a state table's condition refused it for.
fn refusal_text(refusal: &StateInspectionRefusal) -> &str {
    match &refusal.detail {
        Some(detail) => detail,
        None => refusal.reason.as_ref(),
    }
}

/// The refusal of a change a table does not accept: what the table's rows are when they are
/// messages, the tables of its kind that accept a change, and every table that accepts this one.
struct UnacceptedChange<'a> {
    target: &'a NodeRef,
    table: StateTable,
    operation: StateChangeOperation,
}

impl<'a> UnacceptedChange<'a> {
    fn of(target: &'a NodeRef, table: StateTable, operation: StateChangeOperation) -> Self {
        Self {
            target,
            table,
            operation,
        }
    }
}

impl fmt::Display for UnacceptedChange<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = self.target.kind;
        write!(
            formatter,
            "table '{}' of {} '{}' does not accept {}",
            self.table.name(),
            kind.as_str(),
            self.target.identifier,
            self.operation.keyword()
        )?;
        if let Some(state) = kind.state_read_as(self.table)
            && let StateOrigin::WaitingToBeSent = state.origin()
        {
            formatter.write_str(", because its rows are messages that wait to be sent")?;
        }
        formatter.write_str("; ")?;
        let mut accepting = false;
        for table in kind.state_tables() {
            let Some((first, others)) = table.accepted_changes().split_first() else {
                continue;
            };
            if accepting {
                formatter.write_str(", ")?;
            } else {
                write!(
                    formatter,
                    "tables of this {} that accept a change: ",
                    kind.as_str()
                )?;
            }
            accepting = true;
            write!(formatter, "{} ({}", table.name(), first.keyword())?;
            for operation in others {
                write!(formatter, ", {}", operation.keyword())?;
            }
            formatter.write_str(")")?;
        }
        if !accepting {
            write!(
                formatter,
                "no table of this {} accepts a change",
                kind.as_str()
            )?;
        }
        write!(
            formatter,
            "; tables that accept {}: ",
            self.operation.keyword()
        )?;
        let mut separator = "";
        for kind in ModelKind::iter() {
            for table in kind.state_tables() {
                if table.accepts(self.operation) {
                    write!(formatter, "{separator}{} {}", kind.as_str(), table.name())?;
                    separator = ", ";
                }
            }
        }
        Ok(())
    }
}

fn write_wasm_table_capabilities(
    formatter: &mut fmt::Formatter<'_>,
    tables: &[WasmStateTableSchema],
) -> fmt::Result {
    if tables.is_empty() {
        return formatter.write_str("no guest state table of this wasm_processor accepts a change");
    }
    formatter.write_str("guest tables of this wasm_processor: ")?;
    for (index, table) in tables.iter().enumerate() {
        if index > 0 {
            formatter.write_str(", ")?;
        }
        write!(formatter, "{} (", table.name)?;
        match (table.allows_delete, table.allows_update) {
            (true, true) => formatter.write_str("DELETE, UPDATE")?,
            (true, false) => formatter.write_str("DELETE")?,
            (false, true) => formatter.write_str("UPDATE")?,
            (false, false) => formatter.write_str("read-only")?,
        }
        formatter.write_str(")")?;
    }
    Ok(())
}

struct WasmUnknownTable<'a> {
    target: &'a NodeRef,
    requested: &'a FieldName,
    tables: &'a [WasmStateTableSchema],
}

impl<'a> WasmUnknownTable<'a> {
    fn of(
        target: &'a NodeRef,
        requested: &'a FieldName,
        tables: &'a [WasmStateTableSchema],
    ) -> Self {
        Self {
            target,
            requested,
            tables,
        }
    }
}

impl fmt::Display for WasmUnknownTable<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "wasm_processor '{}' has no state table '{}'; ",
            self.target.identifier, self.requested
        )?;
        write_wasm_table_capabilities(formatter, self.tables)
    }
}

struct WasmUnacceptedChange<'a> {
    target: &'a NodeRef,
    requested: &'a FieldName,
    operation: StateChangeOperation,
    tables: &'a [WasmStateTableSchema],
}

impl<'a> WasmUnacceptedChange<'a> {
    fn of(
        target: &'a NodeRef,
        requested: &'a FieldName,
        operation: StateChangeOperation,
        tables: &'a [WasmStateTableSchema],
    ) -> Self {
        Self {
            target,
            requested,
            operation,
            tables,
        }
    }
}

impl fmt::Display for WasmUnacceptedChange<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "table '{}' of wasm_processor '{}' does not accept {}; ",
            self.requested,
            self.target.identifier,
            self.operation.keyword()
        )?;
        write_wasm_table_capabilities(formatter, self.tables)
    }
}

/// What a statement was planned against: what its graph node is declared as, and the epoch its
/// keys are placed in. A schedule that gives the node another identity changed the statement's
/// target. A label is part of no identity, and neither is where a unit runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TargetIdentity {
    pub(super) definition: NodeDefinitionFingerprint,
    /// Nothing for a graph node no parametrizer divides into partitions.
    pub(super) partition_epoch: Option<PartitionEpochNumber>,
}

impl TargetIdentity {
    /// The identity `node` has in `schedule`, or nothing when the schedule has no such graph node.
    fn in_schedule(
        schedule: &DomainSchedule,
        node: &NodeRef,
    ) -> error_stack::Result<Option<Self>, ExecutionRevisionError> {
        let Some(scheduled) = schedule.nodes.get(node) else {
            return Ok(None);
        };
        let Some(definition) = OwnedModels::definition_of(schedule, node)? else {
            return Ok(None);
        };
        let partition_epoch = scheduled
            .partition_parametrizer()
            .map(|parametrizer| schedule.partition_epoch_of(parametrizer));
        Ok(Some(Self {
            definition,
            partition_epoch,
        }))
    }

    /// The identity `change` was planned against.
    fn planned(change: &StateTableChange) -> Self {
        Self {
            definition: change.definition,
            partition_epoch: change.partition_epoch,
        }
    }

    /// Whether `schedule` still declares the target `change` was planned against.
    pub(super) fn stands_in(
        schedule: &ClusterSchedule,
        change: &StateTableChange,
    ) -> error_stack::Result<bool, ExecutionRevisionError> {
        let Some(domain) = schedule.domain(&change.domain) else {
            return Ok(false);
        };
        let declared = Self::in_schedule(&domain.schedule, &change.target.node_ref())?;
        Ok(declared == Some(Self::planned(change)))
    }
}

/// The rows a statement changes, by what reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum TargetRows {
    /// The keys a deduplicator remembers, whose key has these fields, in its order.
    DeduplicatorKeys {
        deduplicator: DeduplicatorName,
        key: Vec<SchemaField>,
    },
    /// The record each branch of a materialized relay keeps, which has these fields.
    RelayRecord {
        relay: RelayName,
        record: Vec<SchemaField>,
    },
    /// The carried record each branch of a stateful inferencer keeps, with its declared fields and
    /// the sensitivity inherited from its inputs and branch key.
    InferencerState {
        inferencer: InferencerName,
        fields: Vec<SchemaField>,
    },
    /// A guest-declared state table of a WASM processor, with its declared columns.
    WasmTable {
        processor: WasmProcessorName,
        table: FieldName,
        columns: Vec<SchemaField>,
    },
}

/// The graph node whose state a statement changes, as one committed schedule declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StateChangeTarget {
    pub(super) node: NodeRef,
    pub(super) table: ChangedStateTable,
    pub(super) rows: TargetRows,
    pub(super) identity: TargetIdentity,
    /// The parametrizer whose partitions decide the graph node's branches, or nothing for a graph
    /// node that runs unparametrized.
    pub(super) parametrizer: Option<ParametrizerName>,
    /// The fields of the branch key, in its order; none for an unparametrized graph node.
    pub(super) branch_fields: Vec<SchemaField>,
}

impl StateChangeTarget {
    /// Resolves the table `table` of `target` in `domain`, for a statement that makes `operation`
    /// to its rows.
    pub(super) fn named(
        domain: &ScheduledDomain,
        target: &StateTableTarget,
        table: &FieldName,
        operation: StateChangeOperation,
    ) -> error_stack::Result<Self, StateChangeRefusal> {
        let node = target.node_ref();
        let Some(scheduled) = domain.schedule.nodes.get(&node) else {
            return Err(Report::new(StateChangeRefusal::UnknownTarget {
                target: node,
            }));
        };
        if let Model::Relay(relay) = scheduled.config.as_ref()
            && relay.materialized_state.is_none()
        {
            return Err(Report::new(StateChangeRefusal::NotMaterialized {
                relay: relay.name.clone(),
            }));
        }
        if let Model::Inferencer(inferencer) = scheduled.config.as_ref()
            && inferencer.state.is_none()
        {
            return Err(Report::new(StateChangeRefusal::NoCarriedState {
                inferencer: inferencer.name.clone(),
            }));
        }
        if node.kind == ModelKind::WasmProcessor {
            if table
                .as_str()
                .eq_ignore_ascii_case(ProcessorStateSection::Header.name())
            {
                return Err(Report::new(StateChangeRefusal::WasmChangeNotAccepted {
                    target: node,
                    requested: table.clone(),
                    operation,
                    tables: scheduled.wasm_state_tables.clone(),
                }));
            }
            let Some(declared) = scheduled
                .wasm_state_tables
                .iter()
                .find(|candidate| candidate.name.as_str() == table.as_str())
            else {
                return Err(Report::new(StateChangeRefusal::WasmUnknownTable {
                    target: node,
                    requested: table.clone(),
                    tables: scheduled.wasm_state_tables.clone(),
                }));
            };
            let allowed = match operation {
                StateChangeOperation::Delete => declared.allows_delete,
                StateChangeOperation::Update => declared.allows_update,
            };
            if !allowed {
                return Err(Report::new(StateChangeRefusal::WasmChangeNotAccepted {
                    target: node,
                    requested: table.clone(),
                    operation,
                    tables: scheduled.wasm_state_tables.clone(),
                }));
            }
            return Self::of(
                domain,
                node,
                ChangedStateTable::Guest(declared.name.clone()),
                operation,
            );
        }
        let Some(table) = node.kind.state_table(table.as_str()) else {
            return Err(Report::new(StateChangeRefusal::UnknownTable {
                target: node,
                requested: table.clone(),
            }));
        };
        if !table.accepts(operation) {
            return Err(Report::new(StateChangeRefusal::ChangeNotAccepted {
                target: node,
                table,
                operation,
            }));
        }
        Self::of(domain, node, ChangedStateTable::Builtin(table), operation)
    }

    /// The target `change` names in `domain`, on a node that carries the change out.
    pub(super) fn of_change(
        domain: &ScheduledDomain,
        change: &StateTableChange,
    ) -> error_stack::Result<Self, StateChangeRefusal> {
        Self::of(
            domain,
            change.target.node_ref(),
            change.table.clone(),
            change.row_change.operation(),
        )
    }

    fn of(
        domain: &ScheduledDomain,
        node: NodeRef,
        table: ChangedStateTable,
        operation: StateChangeOperation,
    ) -> error_stack::Result<Self, StateChangeRefusal> {
        let schedule = &domain.schedule;
        let not_ready = || {
            Report::new(StateChangeRefusal::NotReady {
                target: node.clone(),
            })
        };
        // The match names every table, so a table that starts to accept a change does not compile
        // until the rows it changes are described here.
        let rows = match &table {
            ChangedStateTable::Builtin(StateTable::Record) => {
                let relay = schedule
                    .configured::<CreateRelay>(node.identifier.clone())
                    .ok_or_else(not_ready)?;
                let schema = schedule
                    .configured::<CreateSchema>(&relay.schema)
                    .ok_or_else(not_ready)?;
                TargetRows::RelayRecord {
                    relay: relay.name.clone(),
                    record: schema.fields.clone(),
                }
            }
            ChangedStateTable::Builtin(StateTable::Section(ProcessorStateSection::Keys)) => {
                let deduplicator = schedule
                    .configured::<CreateDeduplicator>(node.identifier.clone())
                    .ok_or_else(not_ready)?;
                let schema = schedule
                    .configured::<CreateSchema>(&deduplicator.deduplicate_on.schema)
                    .ok_or_else(not_ready)?;
                TargetRows::DeduplicatorKeys {
                    deduplicator: deduplicator.name.clone(),
                    key: schema.fields.clone(),
                }
            }
            ChangedStateTable::Builtin(StateTable::Section(ProcessorStateSection::State)) => {
                let inferencer = schedule
                    .configured::<CreateInferencer>(node.identifier.clone())
                    .ok_or_else(not_ready)?;
                let Some(state) = &inferencer.state else {
                    return Err(Report::new(StateChangeRefusal::NoCarriedState {
                        inferencer: inferencer.name.clone(),
                    }));
                };
                let state_schema = schedule
                    .configured::<CreateSchema>(&state.schema)
                    .ok_or_else(not_ready)?;
                let relay_name = inferencer.from.relays().first().ok_or_else(not_ready)?;
                let relay = schedule
                    .configured::<CreateRelay>(relay_name)
                    .ok_or_else(not_ready)?;
                let input_schema = schedule
                    .configured::<CreateSchema>(&relay.schema)
                    .ok_or_else(not_ready)?;
                let scheduled_node = schedule.nodes.get(&node).ok_or_else(not_ready)?;
                let branch = match &scheduled_node.resolved_parametrization {
                    Some(parametrization) => parametrization.fields(),
                    None => &[],
                };
                let sensitive = input_schema
                    .fields
                    .iter()
                    .chain(branch)
                    .any(|field| field.sensitive);
                let fields =
                    ProcessorStateSection::State.inferencer_fields(&state_schema.fields, sensitive);
                TargetRows::InferencerState {
                    inferencer: inferencer.name.clone(),
                    fields,
                }
            }
            ChangedStateTable::Builtin(
                builtin @ StateTable::Section(
                    ProcessorStateSection::Pending
                    | ProcessorStateSection::Left
                    | ProcessorStateSection::Right
                    | ProcessorStateSection::Rows
                    | ProcessorStateSection::Header
                    | ProcessorStateSection::Accumulators,
                ),
            ) => {
                return Err(Report::new(StateChangeRefusal::ChangeNotAccepted {
                    target: node,
                    table: *builtin,
                    operation,
                }));
            }
            ChangedStateTable::Guest(table_name) => {
                let processor = schedule
                    .configured::<CreateWasmProcessor>(node.identifier.clone())
                    .ok_or_else(not_ready)?;
                let scheduled_node = schedule.nodes.get(&node).ok_or_else(not_ready)?;
                let Some(declared) = scheduled_node
                    .wasm_state_tables
                    .iter()
                    .find(|candidate| candidate.name.as_str() == table_name.as_str())
                else {
                    return Err(Report::new(StateChangeRefusal::WasmUnknownTable {
                        target: node,
                        requested: table_name.clone(),
                        tables: scheduled_node.wasm_state_tables.clone(),
                    }));
                };
                let allowed = match operation {
                    StateChangeOperation::Delete => declared.allows_delete,
                    StateChangeOperation::Update => declared.allows_update,
                };
                if !allowed {
                    return Err(Report::new(StateChangeRefusal::WasmChangeNotAccepted {
                        target: node,
                        requested: table_name.clone(),
                        operation,
                        tables: scheduled_node.wasm_state_tables.clone(),
                    }));
                }
                TargetRows::WasmTable {
                    processor: processor.name.clone(),
                    table: declared.name.clone(),
                    columns: declared.columns.clone(),
                }
            }
        };
        let Some(scheduled) = schedule.nodes.get(&node) else {
            return Err(not_ready());
        };
        let Some(parametrization) = &scheduled.resolved_parametrization else {
            return Err(not_ready());
        };
        let branch_fields = parametrization.fields().to_vec();
        let parametrizer = parametrization.parametrizer().cloned();
        let identity = match TargetIdentity::in_schedule(schedule, &node) {
            Ok(Some(identity)) => identity,
            Ok(None) => return Err(not_ready()),
            Err(error) => {
                return Err(error.change_context(StateChangeRefusal::Definition { target: node }));
            }
        };
        Ok(Self {
            node,
            table,
            rows,
            identity,
            parametrizer,
            branch_fields,
        })
    }

    /// Every unit that keeps rows of this table in `domain`, apart by whether `condition` can
    /// select a row there.
    pub(super) fn units(
        &self,
        domain: &ScheduledDomain,
        condition: Option<&Expression>,
    ) -> TargetUnits {
        let mut units = TargetUnits::default();
        let Some(PlacedNode { node, placement }) = domain.node(&self.node) else {
            return units;
        };
        let parametrization = match &node.resolved_parametrization {
            Some(parametrization) => parametrization,
            None => &ResolvedParametrization::Unparametrized,
        };
        let transition = self.partition_transition(&domain.schedule);
        let lookup = plan_partition_lookup(condition, parametrization, transition.is_some());
        let mut holders = Vec::new();
        for unit in placement.units.keys().copied() {
            if !lookup.matches_unit(unit) {
                units.excluded.push(unit);
                continue;
            }
            let Some(counts) = &transition else {
                units.homes.push(unit);
                continue;
            };
            let is_home = counts.current.schedules(unit);
            if is_home {
                units.homes.push(unit);
            }
            // A unit beyond the current count stays only for the keys it still holds. Where records
            // alone tell a key's partition, any unit that started anew holds each of its keys for
            // a unit yet to be found.
            if !is_home || counts.previous.schedules(unit) || counts.placed_by().is_none() {
                holders.push(unit);
            }
        }
        units.moving = transition.map(|counts| MovingKeys {
            holders,
            placed_by: counts.placed_by(),
        });
        units
    }

    /// The partition counts between which keys of this table's parametrizer move, or nothing while
    /// every key lies in its partition.
    fn partition_transition(&self, schedule: &DomainSchedule) -> Option<PartitionCounts> {
        let epoch = schedule.partition_epochs.get(self.parametrizer.as_ref()?)?;
        let transition = epoch.transition.as_ref()?;
        Some(PartitionCounts {
            current: epoch.partitions,
            previous: transition.previous,
        })
    }
}

/// The partition counts a partition transition moves keys between.
struct PartitionCounts {
    current: ResolvedParametrizerPartitions,
    previous: ResolvedParametrizerPartitions,
}

impl PartitionCounts {
    /// The count that places every key by its fingerprint alone. There is none once one of the two
    /// is inherited: a key then stays where it is until a record tells its external partition.
    fn placed_by(&self) -> Option<ResolvedParametrizerPartitions> {
        if self.current.is_inherited() || self.previous.is_inherited() {
            None
        } else {
            Some(self.current)
        }
    }
}

/// The units that keep rows of a statement's table.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct TargetUnits {
    /// The units in which the condition can select a row and the current partition count places
    /// branch keys, in unit order.
    pub(super) homes: Vec<Unit>,
    /// What lies elsewhere while branch keys move to those units. Nothing outside a partition
    /// transition.
    pub(super) moving: Option<MovingKeys>,
    /// The units in which the condition itself rules every row out, in unit order.
    pub(super) excluded: Vec<Unit>,
}

/// The branch keys that may lie in another unit than the current partition count places them in.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct MovingKeys {
    /// The units that may hold such keys, as far as the condition can select a row there, in unit
    /// order.
    pub(super) holders: Vec<Unit>,
    /// The partition count that tells a key's own unit from its fingerprint. Nothing when only a
    /// record tells it, because the key inherited its partition from an external one.
    pub(super) placed_by: Option<ResolvedParametrizerPartitions>,
}

impl TargetUnits {
    /// Every unit in which the condition can select a row.
    pub(super) fn selected(&self) -> BTreeSet<Unit> {
        let mut selected = self.homes.iter().copied().collect::<BTreeSet<_>>();
        if let Some(moving) = &self.moving {
            selected.extend(moving.holders.iter().copied());
        }
        selected
    }
}

/// What one committed schedule says about a unit of a statement's target.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum TargetUnit<'a> {
    /// The schedule declares the graph node otherwise than the statement was planned against, or
    /// declares it no more.
    Changed,
    /// The target stands and has no such unit any more: a partition transition that ended let go
    /// of a unit that kept no key.
    Retired,
    /// The target stands, and this node runs the unit. None does while the unit has no eligible
    /// node.
    RunsOn(Option<&'a ClusterNodeName>),
}

impl<'a> TargetUnit<'a> {
    /// Reads `unit` of the target `change` was planned against in `schedule`.
    pub(super) fn read(
        schedule: &'a ClusterSchedule,
        change: &StateTableChange,
        unit: Unit,
    ) -> error_stack::Result<Self, ExecutionRevisionError> {
        if !TargetIdentity::stands_in(schedule, change)? {
            return Ok(Self::Changed);
        }
        let Some(domain) = schedule.domain(&change.domain) else {
            return Ok(Self::Changed);
        };
        let Some(placed) = domain.node(&change.target.node_ref()) else {
            return Ok(Self::Changed);
        };
        if placed.placement.unit(unit).is_none() {
            return Ok(Self::Retired);
        }
        Ok(Self::RunsOn(placed.unit_execution_node(unit)))
    }
}

#[cfg(test)]
#[path = "target_tests.rs"]
pub(super) mod tests;
