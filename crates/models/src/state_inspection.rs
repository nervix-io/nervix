//! Shared scope and metadata for bounded state observations.
//!
//! Layer: vocabulary.
//! - **Owns.** Complete state counts, captured owner origins, read selectors, cursor positions and
//!   refusals, and the statement that replaces the secret continuations are sealed with.
//! - **Depends on.** Node, branch and execution-unit identities and serialization.
//! - **Must not know.** Row encodings, storage, runtime tasks, sessions or Plexus grammar.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    BranchKeyFingerprint, ClusterNodeIdentity, DomainNodeRef, FieldName, ModelKind, NodeRef,
    RelayName, SchemaField, StateTable, WasmProcessorName,
};

/// The word that names the scope of a reorderer's ordering key fields: a statement reads them as
/// `ordering_key.<field>`, and a state table's column of the scope displays so.
pub const ORDERING_KEY_SCOPE: &str = "ordering_key";

/// The word that names the scope of a correlator's key fields: a statement reads the key a record
/// waits under as `correlation_key.<field>`, and a state table's column of the scope displays so.
pub const CORRELATION_KEY_SCOPE: &str = "correlation_key";

/// Which scope one column of a flat state table belongs to.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum StateTableColumnScope {
    Partition,
    Branch,
    State,
    /// A field of the key a reorderer orders its held rows by, under the key schema's exact name,
    /// which a `state` column of the same row may share.
    OrderingKey,
    /// A field of the key a record a correlator holds waits under, under the key schema's exact
    /// name, which a `state` column of the same row may share.
    CorrelationKey,
}

/// The key a processor's state table carries after its `state` columns, by what the key does: a
/// reorderer's `pending` rows are ordered by theirs, and a correlator's `left` and `right` records
/// wait under theirs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateTableKeyScope {
    Ordering,
    Correlation,
}

impl StateTableKeyScope {
    /// The word a statement names the key's fields by, and their columns display under.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Ordering => ORDERING_KEY_SCOPE,
            Self::Correlation => CORRELATION_KEY_SCOPE,
        }
    }

    /// The column scope of the key's fields in a flat state table.
    pub const fn column_scope(self) -> StateTableColumnScope {
        match self {
            Self::Ordering => StateTableColumnScope::OrderingKey,
            Self::Correlation => StateTableColumnScope::CorrelationKey,
        }
    }

    /// The expression scope a state-table `WHERE` reads the key's fields through.
    pub const fn field_scope(self) -> crate::FieldScope {
        match self {
            Self::Ordering => crate::FieldScope::OrderingKey,
            Self::Correlation => crate::FieldScope::CorrelationKey,
        }
    }
}

/// One typed column of a flat state table reply, pairing its scope with its unmodified field
/// declaration.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct StateTableColumn {
    pub scope: StateTableColumnScope,
    pub field: SchemaField,
}

impl StateTableColumn {
    /// The column's user-facing name: `partition`, `branch.<field>`, `state.<column>` or
    /// `ordering_key.<field>`.
    pub fn display_name(&self) -> String {
        match self.scope {
            StateTableColumnScope::Partition => "partition".to_string(),
            StateTableColumnScope::Branch => format!("branch.{}", self.field.name),
            StateTableColumnScope::State => format!("state.{}", self.field.name),
            StateTableColumnScope::OrderingKey => {
                format!("{ORDERING_KEY_SCOPE}.{}", self.field.name)
            }
            StateTableColumnScope::CorrelationKey => {
                format!("{CORRELATION_KEY_SCOPE}.{}", self.field.name)
            }
        }
    }

    /// The `partition` column carried by every parametrized state table.
    pub fn partition() -> Self {
        use meticulous::ResultExt as _;
        Self {
            scope: StateTableColumnScope::Partition,
            field: SchemaField {
                name: FieldName::try_from("partition")
                    .assured("partition satisfies the field name contract"),
                ty: crate::ParseAsType::U32,
                optional: false,
                sensitive: false,
            },
        }
    }
}

/// A typed refusal of a state inspection, optionally naming non-sensitive schema facts such as
/// offered table or column names or a condition compile error.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the inspection protocol returns a fixed typed read refusal with an optional \
                  detail; internal causes are reported where the response is constructed"
    )
)]
pub struct StateInspectionRefusal {
    pub reason: StateInspectionRejection,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl StateInspectionRefusal {
    pub const fn new(reason: StateInspectionRejection) -> Self {
        Self {
            reason,
            detail: None,
        }
    }

    pub fn with_detail(reason: StateInspectionRejection, detail: impl Into<String>) -> Self {
        let detail = detail.into();
        Self {
            reason,
            detail: (!detail.is_empty()).then_some(detail),
        }
    }
}

impl From<StateInspectionRejection> for StateInspectionRefusal {
    fn from(reason: StateInspectionRejection) -> Self {
        Self::new(reason)
    }
}

/// Why one branch's state could not be read during a state-table scan while other branches
/// succeeded.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "per-branch guest scan failures surface as fixed typed reasons on a state table \
                  reply; internal causes stay in the sanitized diagnostic"
    )
)]
pub enum StateTableBranchFailureReason {
    ModuleCompilation,
    Instantiation,
    Initialization,
    StateRestore,
    Trap,
    LimitExceeded,
    InvalidReply,
    GuestRefused,
    Deadline,
}

/// One branch whose state could not be read while scanning a state table; healthy branches still
/// appear in the reply's rows.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct StateTableBranchFailure {
    /// Opaque fingerprint of the failed branch, or `None` for an unparametrized processor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_fingerprint: Option<BranchKeyFingerprint>,
    pub reason: StateTableBranchFailureReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl StateTableBranchFailure {
    pub fn new(
        branch_fingerprint: Option<BranchKeyFingerprint>,
        reason: StateTableBranchFailureReason,
        detail: impl Into<String>,
    ) -> Self {
        let detail = detail.into();
        Self {
            branch_fingerprint,
            reason,
            detail: (!detail.is_empty()).then_some(detail),
        }
    }
}

/// `ROTATE CONTINUATION SECRET`: replaces the secret the cluster seals every state inspection
/// continuation with, so a continuation issued before it no longer opens.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RotateContinuationSecret;

/// A cluster observation has no fabricated domain or graph-node identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateInspectionEntity {
    DomainNode(DomainNodeRef),
    ClusterLicense,
    /// Every operation of the cluster that waits.
    ClusterOperations,
}

impl From<DomainNodeRef> for StateInspectionEntity {
    fn from(entity: DomainNodeRef) -> Self {
        Self::DomainNode(entity)
    }
}

impl StateInspectionEntity {
    pub fn domain_node(&self) -> Option<&DomainNodeRef> {
        match self {
            Self::DomainNode(entity) => Some(entity),
            Self::ClusterLicense | Self::ClusterOperations => None,
        }
    }
}

/// Counts describe the complete selected state, including rows omitted from this page.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct StateInspectionCounts {
    /// Branch keys in the selection. An unparametrized row adds no branch.
    pub branches: u64,
    pub rows: u64,
    /// The inspected state owner's byte charge: logical payloads or bounded live window state.
    pub bytes: u64,
    /// Resident state, when this kind has a graph-owned state allocation to report.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resident_memory: Option<ResidentStateMemory>,
}

/// What a graph step holds in memory on its owner. Input backing stays shared while at least
/// one row or projected column refers to it, even if this step holds the last reference.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ResidentStateMemory {
    pub private_bytes: u64,
    pub shared_input_bytes: u64,
}

impl ResidentStateMemory {
    /// Add observations for distinct owners. Their shared figures describe each owner's
    /// residency and can overlap.
    pub fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            private_bytes: self.private_bytes.checked_add(other.private_bytes)?,
            shared_input_bytes: self
                .shared_input_bytes
                .checked_add(other.shared_input_bytes)?,
        })
    }
}

/// How far a unit has come with its part of a partition transition, by counts of keys.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct UnitPartitionCounts {
    /// Keys held outside their destination partition, including releases that await a forget.
    pub held: u64,
    /// Keys this unit is claiming from another partition.
    pub claiming: u64,
    /// Keys whose input is waiting for the key to be found or claimed.
    pub waiting: u64,
    /// Keys this unit has claimed in this epoch.
    pub claimed: u64,
}

impl UnitPartitionCounts {
    /// Keys still to move from or into this unit.
    pub fn pending(&self) -> Option<u64> {
        self.held.checked_add(self.claiming)
    }

    /// Whether the unit's part of the transition is over: it holds no key outside its partition,
    /// claims none and parks no record while it finds or claims a key.
    pub fn is_settled(&self) -> bool {
        self.held == 0 && self.claiming == 0 && self.waiting == 0
    }
}

/// The movement counts summed over every unit of a parametrizer in its current transition.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionTransitionTotals {
    pub pending: u64,
    pub claimed: u64,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct StateInspectionOrigin {
    pub node: ClusterNodeIdentity,
    /// Exact immutable cut, including every branch-local source and captured row watermark.
    pub fingerprint: [u8; 32],
    /// Membership and revision high watermarks across this unit's captured sources.
    pub generation: u64,
    pub revision: u64,
    pub stage: StateInspectionStage,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum StateInspectionStage {
    Live,
    Stored,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the inspection protocol returns a fixed typed read refusal; internal causes are \
                  reported where the response is constructed"
    )
)]
pub enum StateInspectionRejection {
    UnknownEntity,
    NotMaterialized,
    UnknownTable,
    UnknownColumn,
    InvalidCondition,
    InvalidSelection,
    InvalidLimit,
    StaleContinuation,
    OwnerUnavailable,
    NotReady,
    Deadline,
    ReplyTooLarge,
}

/// Typed sections of the current stateful processor kinds, including metadata and an inferencer's
/// carried state.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum ProcessorStateSection {
    Pending,
    Left,
    Right,
    Keys,
    Rows,
    Header,
    Accumulators,
    /// The record an inferencer carries for each branch: one column per field of its state schema.
    State,
}

impl ProcessorStateSection {
    /// Reorderers, correlators, deduplicators and windows have fixed layouts; the window's
    /// rows, header and accumulator facts give their maximum.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the fixed processor layouts contain at most the window's three sections"
        )
    )]
    pub const FIXED_SECTION_COUNT: usize = 3;

    /// The section's stable name, which is also the name of the state table a statement reads it as.
    pub fn name(self) -> &'static str {
        self.into()
    }

    /// The key the section's rows carry after their `state` columns: a reorderer's `pending` rows
    /// carry their ordering key, and a correlator's `left` and `right` records the key they wait
    /// under.
    pub const fn key_scope(self) -> Option<StateTableKeyScope> {
        match self {
            Self::Pending => Some(StateTableKeyScope::Ordering),
            Self::Left | Self::Right => Some(StateTableKeyScope::Correlation),
            Self::Keys | Self::Rows | Self::Header | Self::Accumulators | Self::State => None,
        }
    }

    /// Resolves `table` to the section of `kind`, or `None` when `kind` offers no such table.
    pub fn from_table_name(kind: ModelKind, table: &str) -> Option<Self> {
        match kind.state_table(table)? {
            StateTable::Section(section) => Some(section),
            StateTable::Record => None,
        }
    }

    /// Every processor layout has at most three sections, so a section is found among the first
    /// three. The identity check also rejects malformed peer section identifiers.
    pub fn index_in<T>(self, sections: &[T], identity: impl Fn(&T) -> Self) -> Option<usize> {
        if sections.len() == 1 {
            return (identity(&sections[0]) == self).then_some(0);
        }
        let index = match self {
            Self::Header
                if sections
                    .first()
                    .is_some_and(|value| identity(value) == self) =>
            {
                0
            }
            _ => sections
                .iter()
                .take(Self::FIXED_SECTION_COUNT)
                .position(|value| identity(value) == self)?,
        };
        let found = sections.get(index)?;
        if identity(found) == self {
            Some(index)
        } else {
            None
        }
    }

    /// The schemas of native inference observations. The `state` section has the fields of the
    /// inferencer's state schema, `state_fields`; each is sensitive when the schema declares it so
    /// or when any input or branch-key field is, `sensitive`. Lifecycle facts are public.
    pub fn inferencer_fields(
        self,
        state_fields: &[crate::SchemaField],
        sensitive: bool,
    ) -> Vec<crate::SchemaField> {
        use crate::ParseAsType;
        match self {
            Self::Header => vec![
                metadata_field("branch_fingerprint", ParseAsType::String, true),
                metadata_field("incarnation", ParseAsType::U64, false),
                metadata_field("publication_revision", ParseAsType::U64, false),
                metadata_field("persisted_revision", ParseAsType::U64, false),
                metadata_field("state_bytes", ParseAsType::U64, false),
                metadata_field("confirmed_replicas", ParseAsType::U64, false),
                metadata_field("replica_count", ParseAsType::U64, false),
                metadata_field("stage", ParseAsType::String, false),
            ],
            Self::State => state_fields
                .iter()
                .map(|field| crate::SchemaField {
                    name: field.name.clone(),
                    ty: field.ty.clone(),
                    optional: false,
                    sensitive: field.sensitive || sensitive,
                })
                .collect(),
            _ => Vec::new(),
        }
    }
    /// Headers and accumulator facts describe a branch's retained state without consuming the
    /// row limit or advancing a continuation within its data rows.
    pub const fn is_metadata(self) -> bool {
        matches!(self, Self::Header | Self::Accumulators)
    }

    /// The fixed, non-sensitive facts a window metadata section publishes.
    pub fn metadata_fields(self) -> Vec<crate::SchemaField> {
        use crate::ParseAsType;
        match self {
            Self::Header => vec![
                metadata_field("publication_revision", ParseAsType::U64, false),
                metadata_field("rows", ParseAsType::U64, false),
                metadata_field("first_sequence", ParseAsType::U64, true),
                metadata_field("next_sequence", ParseAsType::U64, false),
                metadata_field("incarnation", ParseAsType::U64, true),
                metadata_field("due_at", ParseAsType::Datetime, true),
                metadata_field("state_bytes", ParseAsType::U64, false),
            ],
            Self::Accumulators => vec![
                metadata_field("structure", ParseAsType::U32, false),
                metadata_field("kind", ParseAsType::String, false),
                metadata_field("count", ParseAsType::U64, false),
            ],
            Self::Pending | Self::Left | Self::Right | Self::Keys | Self::Rows | Self::State => {
                Vec::new()
            }
        }
    }
    /// The fixed, non-sensitive lifetime and publication facts a WASM processor's built-in
    /// `header` table publishes, one row per branch.
    pub fn wasm_header_fields() -> Vec<crate::SchemaField> {
        use crate::ParseAsType;
        vec![
            metadata_field("branch_fingerprint", ParseAsType::String, true),
            metadata_field("generation", ParseAsType::U64, false),
            metadata_field("published_revision", ParseAsType::U64, true),
            metadata_field("persisted_revision", ParseAsType::U64, true),
            metadata_field("confirmed_replicas", ParseAsType::U64, false),
            metadata_field("replica_count", ParseAsType::U64, false),
            metadata_field("latest_save_failed", ParseAsType::Bool, false),
            metadata_field("state_bytes", ParseAsType::U64, false),
            metadata_field("recovery_generation", ParseAsType::U64, true),
            metadata_field("recovery_rejection", ParseAsType::String, true),
            metadata_field("recovery_outcome", ParseAsType::String, true),
        ]
    }
}

/// The state table one read returns: the records of a materialized relay, one section of what a
/// stateful processor keeps, or one guest-declared state table of a WASM processor.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum StateTableRef {
    Relay(RelayName),
    Processor {
        processor: NodeRef,
        section: ProcessorStateSection,
    },
    WasmTable {
        processor: WasmProcessorName,
        table: FieldName,
    },
}

impl StateTableRef {
    /// The graph node whose state the table shows.
    pub fn entity(&self) -> NodeRef {
        match self {
            Self::Relay(relay) => NodeRef::new(ModelKind::Relay, relay.clone()),
            Self::Processor { processor, .. } => processor.clone(),
            Self::WasmTable { processor, .. } => {
                NodeRef::new(ModelKind::WasmProcessor, processor.clone())
            }
        }
    }

    /// Which of the graph node's static built-in tables this is, or `None` for a guest-declared
    /// WASM table.
    pub fn table(&self) -> Option<StateTable> {
        match self {
            Self::Relay(_) => Some(StateTable::Record),
            Self::Processor { section, .. } => Some(StateTable::Section(*section)),
            Self::WasmTable { .. } => None,
        }
    }

    /// The name a statement gives the table.
    pub fn name(&self) -> &str {
        match self {
            Self::Relay(_) => StateTable::Record.name(),
            Self::Processor { section, .. } => section.name(),
            Self::WasmTable { table, .. } => table.as_str(),
        }
    }
}

fn metadata_field(name: &str, ty: crate::ParseAsType, optional: bool) -> crate::SchemaField {
    use meticulous::ResultExt as _;
    crate::SchemaField {
        name: crate::FieldName::try_from(name)
            .assured("fixed inspection field names satisfy the name contract"),
        ty,
        optional,
        sensitive: false,
    }
}

/// A resolved inspection selector retains no sensitive branch value.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum StateInspectionBranchSelection {
    All,
    Unparametrized,
    Branch(BranchKeyFingerprint),
}

impl StateInspectionBranchSelection {
    /// Whether this selector admits the execution `branch` names; `None` is the unparametrized
    /// execution.
    pub fn admits(&self, branch: Option<&BranchKeyFingerprint>) -> bool {
        match (self, branch) {
            (Self::All, _) | (Self::Unparametrized, None) => true,
            (Self::Branch(selected), Some(branch)) => selected == branch,
            (Self::Unparametrized, Some(_)) | (Self::Branch(_), None) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_single_table_section_resolves_to_slot_zero() {
        let single_state = [ProcessorStateSection::State];
        assert_eq!(
            ProcessorStateSection::State.index_in(&single_state, |s| *s),
            Some(0)
        );
        assert_eq!(
            ProcessorStateSection::Header.index_in(&single_state, |s| *s),
            None
        );
        let both = [ProcessorStateSection::Header, ProcessorStateSection::State];
        assert_eq!(
            ProcessorStateSection::Header.index_in(&both, |s| *s),
            Some(0)
        );
        assert_eq!(
            ProcessorStateSection::State.index_in(&both, |s| *s),
            Some(1)
        );
    }
}
