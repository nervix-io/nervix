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
    BranchKeyFingerprint, ClusterNodeIdentity, DomainNodeRef, FieldName, ModelKind, SchemaField,
    Unit,
};

/// The single state table name offered by every materialized relay.
pub const MATERIALIZED_RELAY_STATE_TABLE: &str = "record";

/// The static state table names offered by `kind`. An inferencer also offers one `tensor_<n>`
/// table per declared `STATE` entry.
pub const fn fixed_state_tables(kind: ModelKind) -> &'static [&'static str] {
    match kind {
        ModelKind::Relay => &[MATERIALIZED_RELAY_STATE_TABLE],
        ModelKind::Deduplicator => &["keys"],
        ModelKind::Reorderer => &["pending"],
        ModelKind::Correlator => &["left", "right"],
        ModelKind::WindowProcessor => &["rows", "header", "accumulators"],
        ModelKind::Inferencer => &["header"],
        _ => &[],
    }
}

/// The word that names the scope of a reorderer's ordering key fields: a statement reads them as
/// `ordering_key.<field>`, and a state table's column of the scope displays so.
pub const ORDERING_KEY_SCOPE: &str = "ordering_key";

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

/// Typed sections of the current stateful processor kinds, including metadata and inference tensors.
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
pub enum ProcessorStateSection {
    Pending,
    Left,
    Right,
    Keys,
    Rows,
    Header,
    Accumulators,
    /// One declared inferencer STATE entry, in declaration order from zero.
    Tensor(u32),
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
    /// Stable section names do not collide with arbitrary model port names.
    pub fn name(self) -> String {
        use meticulous::OptionExt as _;
        match self {
            Self::Tensor(index) => {
                let ordinal = u64::from(index)
                    .checked_add(1)
                    .assured("a u32 tensor index plus one fits u64");
                format!("tensor_{ordinal}")
            }
            _ => self.as_ref().to_string(),
        }
    }

    /// Resolves `table` to the section of `kind` (with `inferencer_tensors` declared `STATE`
    /// entries for an inferencer), or `None` when `kind` offers no such table.
    pub fn from_table_name(
        kind: ModelKind,
        table: &str,
        inferencer_tensors: usize,
    ) -> Option<Self> {
        match (kind, table) {
            (ModelKind::Deduplicator, "keys") => Some(Self::Keys),
            (ModelKind::Reorderer, "pending") => Some(Self::Pending),
            (ModelKind::Correlator, "left") => Some(Self::Left),
            (ModelKind::Correlator, "right") => Some(Self::Right),
            (ModelKind::WindowProcessor, "rows") => Some(Self::Rows),
            (ModelKind::WindowProcessor, "header") => Some(Self::Header),
            (ModelKind::WindowProcessor, "accumulators") => Some(Self::Accumulators),
            (ModelKind::Inferencer, "header") => Some(Self::Header),
            (ModelKind::Inferencer, name) => {
                let suffix = name.strip_prefix("tensor_")?;
                if suffix.is_empty()
                    || suffix.starts_with('0')
                    || !suffix.bytes().all(|byte| byte.is_ascii_digit())
                {
                    return None;
                }
                let ordinal = suffix.parse::<usize>().ok()?;
                let index = ordinal.checked_sub(1)?;
                if index < inferencer_tensors {
                    u32::try_from(index).ok().map(Self::Tensor)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// All table names `kind` offers, in declaration order.
    pub fn offered_tables(kind: ModelKind, inferencer_tensors: usize) -> Vec<String> {
        let mut tables: Vec<String> = fixed_state_tables(kind)
            .iter()
            .map(|name| (*name).to_string())
            .collect();
        if kind == ModelKind::Inferencer {
            for index in 0..inferencer_tensors {
                if let Ok(index) = u32::try_from(index) {
                    tables.push(Self::Tensor(index).name());
                }
            }
        }
        tables
    }

    /// Fixed processor layouts have at most three sections. Tensor layouts have their header
    /// first and one section per declared entry, so their index is addressed directly even for
    /// a large model. The identity check also rejects malformed peer section identifiers.
    pub fn index_in<T>(self, sections: &[T], identity: impl Fn(&T) -> Self) -> Option<usize> {
        if sections.len() == 1 {
            return (identity(&sections[0]) == self).then_some(0);
        }
        let index = match self {
            Self::Tensor(index) => usize::try_from(index).ok()?.checked_add(1)?,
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

    /// The schemas of native inference observations; tensor values inherit the sensitivity of
    /// every input and branch-key field, while shape, port names and lifecycle facts are public.
    pub fn inferencer_fields(self, sensitive: bool) -> Vec<crate::SchemaField> {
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
            Self::Tensor(_) => {
                let mut values = metadata_field(
                    "values",
                    ParseAsType::Vec {
                        element: Box::new(ParseAsType::F32),
                    },
                    false,
                );
                values.sensitive = sensitive;
                vec![
                    metadata_field("input", ParseAsType::String, false),
                    metadata_field("output", ParseAsType::String, false),
                    metadata_field(
                        "shape",
                        ParseAsType::Vec {
                            element: Box::new(ParseAsType::U64),
                        },
                        false,
                    ),
                    values,
                ]
            }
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
            Self::Pending
            | Self::Left
            | Self::Right
            | Self::Keys
            | Self::Rows
            | Self::Tensor(_) => Vec::new(),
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

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StateInspectionPosition {
    AfterUnit(Unit),
    Rows {
        unit: Unit,
        branch: Option<BranchKeyFingerprint>,
        offset: u64,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_table_tensor_section_resolves_to_slot_zero() {
        let single_tensor_0 = [ProcessorStateSection::Tensor(0)];
        assert_eq!(
            ProcessorStateSection::Tensor(0).index_in(&single_tensor_0, |s| *s),
            Some(0)
        );
        assert_eq!(
            ProcessorStateSection::Tensor(1).index_in(&single_tensor_0, |s| *s),
            None
        );
        let single_tensor_3 = [ProcessorStateSection::Tensor(3)];
        assert_eq!(
            ProcessorStateSection::Tensor(3).index_in(&single_tensor_3, |s| *s),
            Some(0)
        );
        let multi = [
            ProcessorStateSection::Header,
            ProcessorStateSection::Tensor(0),
            ProcessorStateSection::Tensor(1),
        ];
        assert_eq!(
            ProcessorStateSection::Header.index_in(&multi, |s| *s),
            Some(0)
        );
        assert_eq!(
            ProcessorStateSection::Tensor(0).index_in(&multi, |s| *s),
            Some(1)
        );
        assert_eq!(
            ProcessorStateSection::Tensor(1).index_in(&multi, |s| *s),
            Some(2)
        );
    }
}
