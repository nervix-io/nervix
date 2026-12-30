//! A host-owned state inspection and its typed Row frames.
//!
//! Layer: edges.
//! - **Owns.** Host access to the typed envelope, its lossless JSON and retained section frames.
//! - **Depends on.** The verified wire representation and shared schema handle.
//! - **Must not know.** Commands, routing, state storage or display-message parsing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the boundary declared above")
)]

use arch_into::ArchInto as _;
use nervix_client_core::wire::{
    StateInspection, StateInspectionCounts, StateInspectionEntity, StateInspectionResult,
    StateInspectionSection, StateInspectionUnit, StateRowFrame, StateTableBranchFailure,
    StateTableColumn, StateTablePage,
};
pub use nervix_client_core::wire::{
    StateInspectionRejection as InspectionRejection, StateInspectionStage as InspectionStage,
    StateTableBranchFailureReason as InspectionBranchFailureReason,
    StateTableColumnScope as InspectionColumnScope,
};
use nervix_models::{Unit, UnitKind};
use nervix_primitives::sync::Arc;

use crate::{Failure, FailureKind, Schema};

/// The kind of an execution unit an inspection or a sync report shows, with the stable values every
/// host binding reads. Its index stays in the existing unit identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum InspectionUnitKind {
    Single = 1,
    Partition = 2,
    Instance = 3,
}

impl From<UnitKind> for InspectionUnitKind {
    fn from(kind: UnitKind) -> Self {
        match kind {
            UnitKind::Single => Self::Single,
            UnitKind::Partition(_) => Self::Partition,
            UnitKind::Instance(_) => Self::Instance,
        }
    }
}

/// The number of `unit` among its entity's partitions or instances, or nothing for the single unit.
pub(crate) fn unit_index(unit: Unit) -> Option<u64> {
    match unit.kind() {
        UnitKind::Single => None,
        UnitKind::Partition(index) => Some(u64::from(index)),
        UnitKind::Instance(index) => Some(index),
    }
}

/// One independently retained inspection; its Row frame clones share verified backing bytes.
#[derive(Debug, Clone)]
pub struct Inspection {
    state: StateInspection,
    json: String,
}

impl Inspection {
    pub fn new(state: StateInspection) -> Self {
        let json = state.to_json();
        Self { state, json }
    }
    pub fn state(&self) -> &StateInspection {
        &self.state
    }
    pub fn domain(&self) -> Option<&str> {
        self.state
            .entity
            .domain_node()
            .map(|entity| entity.domain.as_str())
    }
    pub fn entity_kind(&self) -> &str {
        match &self.state.entity {
            StateInspectionEntity::DomainNode(entity) => entity.node.kind.keyword_phrase(),
            StateInspectionEntity::ClusterLicense => "LICENSE",
            StateInspectionEntity::ClusterOperations => "OPERATIONS",
        }
    }
    pub fn entity_name(&self) -> Option<&str> {
        self.state
            .entity
            .domain_node()
            .map(|entity| entity.node.identifier.as_str())
    }
    pub fn rejection(&self) -> Option<InspectionRejection> {
        match &self.state.result {
            StateInspectionResult::Page(_) | StateInspectionResult::Table(_) => None,
            StateInspectionResult::Rejected(refusal) => Some(refusal.reason),
        }
    }
    pub fn rejection_detail(&self) -> Option<&str> {
        match &self.state.result {
            StateInspectionResult::Page(_) | StateInspectionResult::Table(_) => None,
            StateInspectionResult::Rejected(refusal) => refusal.detail.as_deref(),
        }
    }
    pub fn table(&self) -> Option<&StateTablePage> {
        match &self.state.result {
            StateInspectionResult::Table(table) => Some(table),
            StateInspectionResult::Page(_) | StateInspectionResult::Rejected(_) => None,
        }
    }
    pub fn table_name(&self) -> Option<&str> {
        self.table().map(|table| table.table.as_str())
    }
    pub fn table_rows(&self) -> Option<u64> {
        self.table().map(|table| table.rows)
    }
    pub fn table_columns(&self) -> &[StateTableColumn] {
        match self.table() {
            Some(table) => table.columns.as_slice(),
            None => &[],
        }
    }
    pub fn table_branch_failures(&self) -> &[StateTableBranchFailure] {
        match self.table() {
            Some(table) => table.branch_failures.as_slice(),
            None => &[],
        }
    }
    pub fn table_schema(&self) -> Result<Schema, Failure> {
        let table = self.table().ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the inspection is not a flat state table",
            )
        })?;
        Ok(Schema::new(Arc::new(table.row_schema())))
    }
    pub fn table_frame_count(&self) -> usize {
        match self.table() {
            Some(table) => table.frames.len(),
            None => 0,
        }
    }
    pub fn table_frame(&self, frame: usize) -> Result<&StateRowFrame, Failure> {
        let table = self.table().ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the inspection is not a flat state table",
            )
        })?;
        table.frames.get(frame).ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the state table has no frame at that index",
            )
        })
    }
    /// Retain precisely one verified Row frame and its flat schema for a native host view.
    pub fn table_row_frame(&self, frame: usize) -> Result<InspectionFrame, Failure> {
        let table = self.table().ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the inspection is not a flat state table",
            )
        })?;
        let rows = table.frames.get(frame).ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the state table has no frame at that index",
            )
        })?;
        let schema = table.row_schema();
        if let Err(error) = rows.conform(&schema) {
            return Err(Failure::new(
                FailureKind::Protocol,
                format!("a state table frame does not conform to its table schema: {error:#}"),
            ));
        }
        Ok(InspectionFrame {
            frame: rows.clone(),
            schema: Schema::new(Arc::new(schema)),
        })
    }
    pub fn unit_count(&self) -> Option<u64> {
        match &self.state.result {
            StateInspectionResult::Page(page) => Some(page.unit_count),
            StateInspectionResult::Table(_) | StateInspectionResult::Rejected(_) => None,
        }
    }
    pub fn continuation(&self) -> Option<&str> {
        match &self.state.result {
            StateInspectionResult::Page(page) => page.continuation.as_deref(),
            StateInspectionResult::Table(table) => table.continuation.as_deref(),
            StateInspectionResult::Rejected(_) => None,
        }
    }
    pub fn units(&self) -> &[StateInspectionUnit] {
        match &self.state.result {
            StateInspectionResult::Page(page) => &page.units,
            StateInspectionResult::Table(_) | StateInspectionResult::Rejected(_) => &[],
        }
    }
    pub fn unit(&self, index: usize) -> Result<&StateInspectionUnit, Failure> {
        self.units().get(index).ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the inspection has no unit at that index",
            )
        })
    }
    pub fn unit_kind(&self, index: usize) -> Result<InspectionUnitKind, Failure> {
        Ok(InspectionUnitKind::from(self.unit(index)?.unit.kind()))
    }
    pub fn unit_index(&self, index: usize) -> Result<Option<u64>, Failure> {
        Ok(unit_index(self.unit(index)?.unit))
    }
    pub fn json(&self) -> &str {
        &self.json
    }
    pub fn counts(&self) -> Option<StateInspectionCounts> {
        match &self.state.result {
            StateInspectionResult::Page(page) => Some(page.counts),
            StateInspectionResult::Table(_) | StateInspectionResult::Rejected(_) => None,
        }
    }
    pub fn section(&self, unit: usize, section: usize) -> Result<&StateInspectionSection, Failure> {
        let StateInspectionResult::Page(page) = &self.state.result else {
            return Err(Failure::new(
                FailureKind::InvalidArgument,
                "the inspection has no unit sections",
            ));
        };
        let missing = || {
            Failure::new(
                FailureKind::InvalidArgument,
                "the inspection has no section at those indices",
            )
        };
        let unit = page.units.get(unit).ok_or_else(missing)?;
        unit.sections.get(section).ok_or_else(missing)
    }
    pub fn schema(&self, unit: usize, section: usize) -> Result<Schema, Failure> {
        Ok(Schema::new(Arc::new(
            self.section(unit, section)?.schema.clone(),
        )))
    }
    pub fn frame(
        &self,
        unit: usize,
        section: usize,
        frame: usize,
    ) -> Result<&StateRowFrame, Failure> {
        self.section(unit, section)?
            .frames
            .get(frame)
            .ok_or_else(|| {
                Failure::new(
                    FailureKind::InvalidArgument,
                    "the section has no frame at that index",
                )
            })
    }

    /// Retain precisely one verified Row frame and its schema for a native host view.
    pub fn row_frame(
        &self,
        unit: usize,
        section: usize,
        frame: usize,
    ) -> Result<InspectionFrame, Failure> {
        let rows = self.frame(unit, section, frame)?;
        let section = self.section(unit, section)?;
        if let Err(error) = rows.conform(&section.schema) {
            return Err(Failure::new(
                FailureKind::Protocol,
                format!("an inspection frame does not conform to its section schema: {error:#}"),
            ));
        }
        Ok(InspectionFrame {
            frame: rows.clone(),
            schema: Schema::new(Arc::new(section.schema.clone())),
        })
    }
}

/// An independently retained verified frame; cloning shares its bytes and schema.
#[derive(Debug, Clone)]
pub struct InspectionFrame {
    frame: StateRowFrame,
    // A native Schema returned to the caller can outlive its frame view.
    schema: Schema,
}

impl InspectionFrame {
    pub fn bytes(&self) -> &[u8] {
        self.frame.bytes().as_ref()
    }
    pub fn row_count(&self) -> u64 {
        self.frame.batch().len().arch_into()
    }
    pub fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
