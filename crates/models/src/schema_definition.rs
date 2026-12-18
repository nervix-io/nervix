//! Metadata-free internal schema inputs to engines.
//!
//! Layer: vocabulary.
//! - **Owns.** Borrowed and owned schema definitions at the engine boundary.
//! - **Depends on.** Typed schema names and complete ordered fields.
//! - **Must not know.** Metadata policy, graph placement, persistence or running execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns typed internal schema inputs")
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{CreateSchema, FieldName, ParseAsType, SchemaField, SchemaName};

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SchemaDefinition {
    pub name: SchemaName,
    pub fields: Vec<SchemaField>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaRef<'a> {
    pub name: &'a SchemaName,
    pub fields: &'a [SchemaField],
}

impl CreateSchema {
    pub fn definition(&self) -> SchemaRef<'_> {
        self.into()
    }
}
impl SchemaDefinition {
    pub fn as_ref(&self) -> SchemaRef<'_> {
        self.into()
    }
}
impl SchemaRef<'_> {
    pub fn to_owned(self) -> SchemaDefinition {
        SchemaDefinition {
            name: self.name.clone(),
            fields: self.fields.to_vec(),
        }
    }
}
impl From<CreateSchema> for SchemaDefinition {
    fn from(schema: CreateSchema) -> Self {
        Self {
            name: schema.name,
            fields: schema.fields,
        }
    }
}
impl<'a> From<&'a CreateSchema> for SchemaRef<'a> {
    fn from(schema: &'a CreateSchema) -> Self {
        Self {
            name: &schema.name,
            fields: &schema.fields,
        }
    }
}
impl<'a> From<&'a SchemaDefinition> for SchemaRef<'a> {
    fn from(schema: &'a SchemaDefinition) -> Self {
        Self {
            name: &schema.name,
            fields: &schema.fields,
        }
    }
}

/// A metadata column that leaves every user-declared processor key field addressable by name.
pub fn processor_key_metadata_field(
    fields: &[SchemaField],
    base: &str,
    ty: ParseAsType,
) -> SchemaField {
    let names = fields
        .iter()
        .map(|field| field.name.as_str())
        .collect::<BTreeSet<_>>();
    let mut name = base.to_string();
    for suffix in 1..=fields.len() {
        if !names.contains(name.as_str()) {
            break;
        }
        name = format!("{base}_{suffix}");
    }
    SchemaField {
        name: FieldName::parse(&name)
            .assured("a processor metadata column has a fixed name with a bounded numeric suffix"),
        ty,
        optional: false,
        sensitive: false,
    }
}
