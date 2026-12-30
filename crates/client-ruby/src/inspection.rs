//! Ruby inspection metadata and independently retained verified Row frames.
//!
//! Layer: edges.
//! - **Owns.** Read-only Ruby inspection views and their native schema/buffer lifetimes.
//! - **Depends on.** The shared inspection owner, magnus and the existing IO::Buffer exporter.
//! - **Must not know.** State storage, paging policy, cursor encoding or command routing.

use magnus::{
    DataTypeFunctions, Error, RArray, RModule, RString, Ruby, TypedData, Value, method, prelude::*,
    typed_data::Obj,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::wire::{
    StateInspectionCounts, StateInspectionSection, StateInspectionUnit, StateTableBranchFailure,
    StateTableColumn, StateTablePage,
};
use nervix_client_host as host;
use nervix_primitives::sync::Arc;

use crate::{enums, errors, schema::Schema, values};

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Inspection", free_immediately)]
pub(crate) struct Inspection {
    owner: Arc<host::Inspection>,
}

impl Inspection {
    pub(crate) fn new(inspection: host::Inspection) -> Self {
        Self {
            owner: Arc::new(inspection),
        }
    }
    fn domain(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.domain())
    }
    fn entity_kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.entity_kind())
    }
    fn entity_name(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.entity_name())
    }
    fn json(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.json())
    }
    fn rejection(&self) -> Result<Option<i32>, Error> {
        crate::errors::guarded_value(None, || {
            self.owner.rejection().map(enums::InspectionRejection::code)
        })
    }
    fn rejection_detail(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.rejection_detail())
    }
    fn table(&self) -> Result<Option<InspectionTable>, Error> {
        crate::errors::guarded_value(None, || {
            self.owner.table().map(|_| InspectionTable {
                owner: self.owner.clone(),
            })
        })
    }
    fn counts(&self) -> Result<Option<InspectionCounts>, Error> {
        crate::errors::guarded_value(None, || {
            self.owner
                .counts()
                .map(|counts| InspectionCounts { counts })
        })
    }
    fn unit_count(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.unit_count())
    }
    fn continuation(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.continuation())
    }
    fn units(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby accessor holds the GVL");
            ruby.ary_from_iter(self.owner.units().iter().enumerate().map(|(unit, _)| {
                InspectionUnit {
                    owner: self.owner.clone(),
                    unit,
                }
            }))
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::InspectionCounts", free_immediately)]
struct InspectionCounts {
    counts: StateInspectionCounts,
}

impl InspectionCounts {
    fn branches(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.counts.branches)
    }
    fn rows(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.counts.rows)
    }
    fn bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.counts.bytes)
    }
    fn private_state_bytes(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || {
            self.counts
                .resident_memory
                .map(|memory| memory.private_bytes)
        })
    }
    fn shared_state_input_bytes(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || {
            self.counts
                .resident_memory
                .map(|memory| memory.shared_input_bytes)
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::InspectionUnit", free_immediately)]
struct InspectionUnit {
    owner: Arc<host::Inspection>,
    unit: usize,
}

impl InspectionUnit {
    fn data(&self) -> &StateInspectionUnit {
        self.owner
            .unit(self.unit)
            .assured("the view enumerated this immutable inspection's units")
    }
    fn kind(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::InspectionUnitKind::code(
                self.owner
                    .unit_kind(self.unit)
                    .assured("the view's unit exists"),
            )
        })
    }
    fn index(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || {
            self.owner
                .unit_index(self.unit)
                .assured("the view's unit exists")
        })
    }
    fn owner(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.data().owner.as_str())
    }
    fn replicas(&self) -> Result<Vec<String>, Error> {
        crate::errors::guarded_value(None, || {
            self.data()
                .replicas
                .iter()
                .map(ToString::to_string)
                .collect()
        })
    }
    fn origin_node(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.data().origin.node.node_id().as_str())
    }
    fn origin_incarnation(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.data().origin.node.incarnation().get())
    }
    fn origin_fingerprint(&self) -> Result<RString, Error> {
        crate::errors::guarded_value(None, || {
            Ruby::get()
                .assured("a native Ruby accessor holds the GVL")
                .str_from_slice(&self.data().origin.fingerprint)
        })
    }
    fn origin_generation(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.data().origin.generation)
    }
    fn origin_revision(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.data().origin.revision)
    }
    fn origin_stage(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::InspectionStage::code(self.data().origin.stage)
        })
    }
    fn counts(&self) -> Result<InspectionCounts, Error> {
        crate::errors::guarded_value(None, || InspectionCounts {
            counts: self.data().counts,
        })
    }
    fn sections(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby accessor holds the GVL");
            ruby.ary_from_iter(self.data().sections.iter().enumerate().map(|(section, _)| {
                InspectionSection {
                    owner: self.owner.clone(),
                    unit: self.unit,
                    section,
                }
            }))
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::InspectionSection", free_immediately)]
struct InspectionSection {
    owner: Arc<host::Inspection>,
    unit: usize,
    section: usize,
}

impl InspectionSection {
    fn data(&self) -> &StateInspectionSection {
        self.owner
            .section(self.unit, self.section)
            .assured("the view enumerated this immutable unit's sections")
    }
    fn name(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.data().name.as_str())
    }
    fn omitted_rows(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.data().omitted_rows)
    }
    fn watermark_low(&self) -> Result<Option<u32>, Error> {
        crate::errors::guarded_value(None, || self.data().watermarks.map(|columns| columns.low))
    }
    fn watermark_high(&self) -> Result<Option<u32>, Error> {
        crate::errors::guarded_value(None, || self.data().watermarks.map(|columns| columns.high))
    }
    fn schema(&self) -> Result<Schema, Error> {
        crate::errors::guarded_value(None, || {
            Schema::new(
                self.owner
                    .schema(self.unit, self.section)
                    .assured("the view's section exists"),
            )
        })
    }
    fn frames(&self) -> Result<RArray, Error> {
        crate::errors::guarded(None, || {
            let ruby = Ruby::get().assured("a native Ruby accessor holds the GVL");
            let frames = ruby.ary_new_capa(self.data().frames.len());
            for index in 0..self.data().frames.len() {
                let frame = self
                    .owner
                    .row_frame(self.unit, self.section, index)
                    .map_err(errors::raise)?;
                frames.push(InspectionFrame { frame })?;
            }
            Ok(frames)
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::InspectionFrame", free_immediately)]
struct InspectionFrame {
    frame: host::InspectionFrame,
}

impl InspectionFrame {
    fn row_count(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.frame.row_count())
    }
    fn schema(&self) -> Result<Schema, Error> {
        crate::errors::guarded_value(None, || Schema::new(self.frame.schema()))
    }
    fn frame(this: Obj<Self>) -> Result<Value, Error> {
        crate::errors::guarded(None, || {
            // SAFETY: this immutable Ruby object owns the exact verified frame. The read-only buffer
            // keeps it alive, including while derived slices survive their parent inspection.
            unsafe { values::buffer(this.as_value(), this.frame.bytes()) }
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::InspectionTable", free_immediately)]
struct InspectionTable {
    owner: Arc<host::Inspection>,
}

impl InspectionTable {
    fn data(&self) -> &StateTablePage {
        self.owner
            .table()
            .assured("the view was constructed from an immutable flat state table")
    }
    fn name(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.data().table.as_str())
    }
    fn rows(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.data().rows)
    }
    fn continuation(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.data().continuation.as_deref())
    }
    fn columns(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby accessor holds the GVL");
            ruby.ary_from_iter(self.data().columns.iter().enumerate().map(|(column, _)| {
                InspectionColumn {
                    owner: self.owner.clone(),
                    column,
                }
            }))
        })
    }
    fn schema(&self) -> Result<Schema, Error> {
        crate::errors::guarded_value(None, || {
            Schema::new(
                self.owner
                    .table_schema()
                    .assured("the view's flat state table has a schema"),
            )
        })
    }
    fn frames(&self) -> Result<RArray, Error> {
        crate::errors::guarded(None, || {
            let ruby = Ruby::get().assured("a native Ruby accessor holds the GVL");
            let frames = ruby.ary_new_capa(self.data().frames.len());
            for index in 0..self.data().frames.len() {
                let frame = self.owner.table_row_frame(index).map_err(errors::raise)?;
                frames.push(InspectionFrame { frame })?;
            }
            Ok(frames)
        })
    }
    fn branch_failures(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby accessor holds the GVL");
            ruby.ary_from_iter(self.data().branch_failures.iter().enumerate().map(
                |(failure, _)| InspectionBranchFailure {
                    owner: self.owner.clone(),
                    failure,
                },
            ))
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::InspectionBranchFailure", free_immediately)]
struct InspectionBranchFailure {
    owner: Arc<host::Inspection>,
    failure: usize,
}

impl InspectionBranchFailure {
    fn data(&self) -> &StateTableBranchFailure {
        self.owner
            .table_branch_failures()
            .get(self.failure)
            .assured("the view enumerated this immutable state table's branch failures")
    }
    fn branch_fingerprint(&self) -> Result<Option<RString>, Error> {
        crate::errors::guarded_value(None, || {
            self.data().branch_fingerprint.map(|fp| {
                Ruby::get()
                    .assured("a native Ruby accessor holds the GVL")
                    .str_from_slice(fp.fingerprint())
            })
        })
    }
    fn reason(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::InspectionBranchFailureReason::code(self.data().reason)
        })
    }
    fn detail(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.data().detail.as_deref())
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::InspectionColumn", free_immediately)]
struct InspectionColumn {
    owner: Arc<host::Inspection>,
    column: usize,
}

impl InspectionColumn {
    fn data(&self) -> &StateTableColumn {
        self.owner
            .table_columns()
            .get(self.column)
            .assured("the view enumerated this immutable state table's columns")
    }
    fn scope(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::InspectionColumnScope::code(self.data().scope)
        })
    }
    fn name(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.data().field.name.as_str())
    }
    fn display_name(&self) -> Result<String, Error> {
        crate::errors::guarded_value(None, || self.data().display_name())
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    Inspection::register(ruby, module)?;
    InspectionCounts::register(ruby, module)?;
    InspectionUnit::register(ruby, module)?;
    InspectionSection::register(ruby, module)?;
    InspectionTable::register(ruby, module)?;
    InspectionColumn::register(ruby, module)?;
    InspectionBranchFailure::register(ruby, module)?;
    InspectionFrame::register(ruby, module)
}

impl Inspection {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let inspection = crate::class(ruby, module, "Inspection")?;
        inspection.define_method("domain", method!(Inspection::domain, 0))?;
        inspection.define_method("entity_kind", method!(Inspection::entity_kind, 0))?;
        inspection.define_method("entity_name", method!(Inspection::entity_name, 0))?;
        inspection.define_method("json", method!(Inspection::json, 0))?;
        inspection.define_method("rejection", method!(Inspection::rejection, 0))?;
        inspection.define_method("rejection_detail", method!(Inspection::rejection_detail, 0))?;
        inspection.define_method("table", method!(Inspection::table, 0))?;
        inspection.define_method("counts", method!(Inspection::counts, 0))?;
        inspection.define_method("unit_count", method!(Inspection::unit_count, 0))?;
        inspection.define_method("continuation", method!(Inspection::continuation, 0))?;
        inspection.define_method("units", method!(Inspection::units, 0))?;
        Ok(())
    }
}

impl InspectionCounts {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let counts = crate::class(ruby, module, "InspectionCounts")?;
        counts.define_method("branches", method!(InspectionCounts::branches, 0))?;
        counts.define_method("rows", method!(InspectionCounts::rows, 0))?;
        counts.define_method("bytes", method!(InspectionCounts::bytes, 0))?;
        counts.define_method(
            "private_state_bytes",
            method!(InspectionCounts::private_state_bytes, 0),
        )?;
        counts.define_method(
            "shared_state_input_bytes",
            method!(InspectionCounts::shared_state_input_bytes, 0),
        )?;
        Ok(())
    }
}

impl InspectionUnit {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let unit = crate::class(ruby, module, "InspectionUnit")?;
        unit.define_method("kind", method!(InspectionUnit::kind, 0))?;
        unit.define_method("index", method!(InspectionUnit::index, 0))?;
        unit.define_method("owner", method!(InspectionUnit::owner, 0))?;
        unit.define_method("replicas", method!(InspectionUnit::replicas, 0))?;
        unit.define_method("origin_node", method!(InspectionUnit::origin_node, 0))?;
        unit.define_method(
            "origin_incarnation",
            method!(InspectionUnit::origin_incarnation, 0),
        )?;
        unit.define_method(
            "origin_fingerprint",
            method!(InspectionUnit::origin_fingerprint, 0),
        )?;
        unit.define_method(
            "origin_generation",
            method!(InspectionUnit::origin_generation, 0),
        )?;
        unit.define_method(
            "origin_revision",
            method!(InspectionUnit::origin_revision, 0),
        )?;
        unit.define_method("origin_stage", method!(InspectionUnit::origin_stage, 0))?;
        unit.define_method("counts", method!(InspectionUnit::counts, 0))?;
        unit.define_method("sections", method!(InspectionUnit::sections, 0))?;
        Ok(())
    }
}

impl InspectionSection {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let section = crate::class(ruby, module, "InspectionSection")?;
        section.define_method("name", method!(InspectionSection::name, 0))?;
        section.define_method("omitted_rows", method!(InspectionSection::omitted_rows, 0))?;
        section.define_method(
            "watermark_low",
            method!(InspectionSection::watermark_low, 0),
        )?;
        section.define_method(
            "watermark_high",
            method!(InspectionSection::watermark_high, 0),
        )?;
        section.define_method("schema", method!(InspectionSection::schema, 0))?;
        section.define_method("frames", method!(InspectionSection::frames, 0))?;
        Ok(())
    }
}

impl InspectionTable {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let table = crate::class(ruby, module, "InspectionTable")?;
        table.define_method("name", method!(InspectionTable::name, 0))?;
        table.define_method("rows", method!(InspectionTable::rows, 0))?;
        table.define_method("continuation", method!(InspectionTable::continuation, 0))?;
        table.define_method("columns", method!(InspectionTable::columns, 0))?;
        table.define_method("schema", method!(InspectionTable::schema, 0))?;
        table.define_method("frames", method!(InspectionTable::frames, 0))?;
        table.define_method(
            "branch_failures",
            method!(InspectionTable::branch_failures, 0),
        )?;
        Ok(())
    }
}

impl InspectionBranchFailure {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let failure = crate::class(ruby, module, "InspectionBranchFailure")?;
        failure.define_method(
            "branch_fingerprint",
            method!(InspectionBranchFailure::branch_fingerprint, 0),
        )?;
        failure.define_method("reason", method!(InspectionBranchFailure::reason, 0))?;
        failure.define_method("detail", method!(InspectionBranchFailure::detail, 0))?;
        Ok(())
    }
}

impl InspectionColumn {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let column = crate::class(ruby, module, "InspectionColumn")?;
        column.define_method("scope", method!(InspectionColumn::scope, 0))?;
        column.define_method("name", method!(InspectionColumn::name, 0))?;
        column.define_method("display_name", method!(InspectionColumn::display_name, 0))?;
        Ok(())
    }
}

impl InspectionFrame {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let frame = crate::class(ruby, module, "InspectionFrame")?;
        frame.define_method("row_count", method!(InspectionFrame::row_count, 0))?;
        frame.define_method("schema", method!(InspectionFrame::schema, 0))?;
        frame.define_method("frame", method!(InspectionFrame::frame, 0))?;
        Ok(())
    }
}
