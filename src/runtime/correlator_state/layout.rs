//! The tables a correlator branch's saved waiting records are laid out in.
//!
//! Layer: data plane.
//! - **Owns.** The Arrow schema of each side's rows, of the table that keeps the waiting order and
//!   every record's key, and of the table that keeps the materialized values the records observed.
//! - **Depends on.** The compiled schemas of the correlator's inputs, its key and the materialized
//!   relays it declares.
//! - **Must not know.** The records themselves, how a copy frames its tables, or branch lifetimes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_schema::{
    DataType as ArrowDataType, Field as ArrowField, Fields as ArrowFields, Schema as ArrowSchema,
    TimeUnit,
};
use nervix_models::{CorrelatorSide, RelayName};
use nervix_primitives::sync::StdArc;

use crate::runtime_schema::CompiledSchema;

/// One materialized relay a correlator declares, whose values its records observe as they arrive.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ObservedRelay<'a> {
    pub(in crate::runtime) relay: &'a RelayName,
    pub(in crate::runtime) schema: &'a ArrowSchema,
}

/// The schemas one correlator's saved copies are written and read by, built once from the node's
/// validated plan and shared by every branch of its units.
#[derive(Debug)]
pub(in crate::runtime) struct CorrelatorStateLayout {
    left: StdArc<ArrowSchema>,
    right: StdArc<ArrowSchema>,
    waiting: StdArc<ArrowSchema>,
    key: ArrowFields,
    observed: StdArc<ArrowSchema>,
}

impl CorrelatorStateLayout {
    /// The layout of a correlator whose sides read `left` and `right` rows, whose records wait
    /// under keys of the schema `key`, and whose records observe the relays `observed` as they
    /// arrive.
    pub(in crate::runtime) fn new<'a>(
        left: &CompiledSchema,
        right: &CompiledSchema,
        key: &CompiledSchema,
        observed: impl IntoIterator<Item = ObservedRelay<'a>>,
    ) -> Self {
        let key = key.arrow_schema().fields().clone();
        // The key's fields keep their declared names. The two columns beside them are named in a
        // scope of their own, which no declared name can spell.
        let mut waiting = vec![
            StdArc::new(ArrowField::new(
                "held.received_at",
                ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                false,
            )),
            StdArc::new(ArrowField::new(
                "held.observed",
                ArrowDataType::UInt64,
                true,
            )),
        ];
        waiting.extend(key.iter().cloned());
        let mut values = Vec::new();
        for ObservedRelay { relay, schema } in observed {
            for field in schema.fields() {
                // A field a record found null when it arrived is a null here, whatever its relay
                // declares.
                values.push(ArrowField::new(
                    format!("relay_state.{}.{}", relay.as_str(), field.name()),
                    field.data_type().clone(),
                    true,
                ));
            }
        }
        Self {
            left: left.arrow_schema(),
            right: right.arrow_schema(),
            waiting: StdArc::new(ArrowSchema::new(waiting)),
            key,
            observed: StdArc::new(ArrowSchema::new(values)),
        }
    }

    /// The schema of the records that wait on `side`, as their relay carries them.
    pub(super) fn rows(&self, side: CorrelatorSide) -> &StdArc<ArrowSchema> {
        match side {
            CorrelatorSide::Left => &self.left,
            CorrelatorSide::Right => &self.right,
        }
    }

    /// The schema of the waiting order: when each record arrived, the row of the observed values
    /// it arrived with, and the fields of the key it waits under.
    pub(super) fn waiting(&self) -> &StdArc<ArrowSchema> {
        &self.waiting
    }

    /// The fields of the key the records wait under, in key schema order.
    pub(super) fn key(&self) -> &ArrowFields {
        &self.key
    }

    /// The schema of the observed values: a nullable column for every field of every declared
    /// materialized relay, named as the correlator's programs read it.
    pub(super) fn observed(&self) -> &StdArc<ArrowSchema> {
        &self.observed
    }
}
