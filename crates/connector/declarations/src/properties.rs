//! Closed `PROPERTIES { '<key>' = <expression>, ... }` declarations for emitter entities.
//!
//! Layer: connector declarations.
//! - **Owns.** The exact types a transport property or typed header takes, one declared property
//!   entry, and an emitter entity's closed property table.
//! - **Depends on.** Emitter entity kinds and `strum` iteration.
//! - **Must not know.** Any connector driver, Plexus parser combinators or expression evaluation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns emitter PROPERTIES declarations in the declaration contract"
    )
)]

use std::fmt::{Display, Formatter};

use strum::EnumIter;

use crate::{EmitterEntityKind, const_str_eq};

/// The exact type of a scalar a transport carries beside a payload: the value of a property, or
/// of a header on a side whose header model declares typed values.
///
/// Such a value is never a float, whose values do not all equal themselves, so two records whose
/// properties and headers are equal can always share a payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumIter)]
pub enum PropertyType {
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    U64,
    I64,
    Bool,
    String,
    Datetime,
    Bytes,
}

impl PropertyType {
    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::U8, Self::U8)
                | (Self::I8, Self::I8)
                | (Self::U16, Self::U16)
                | (Self::I16, Self::I16)
                | (Self::U32, Self::U32)
                | (Self::I32, Self::I32)
                | (Self::U64, Self::U64)
                | (Self::I64, Self::I64)
                | (Self::Bool, Self::Bool)
                | (Self::String, Self::String)
                | (Self::Datetime, Self::Datetime)
                | (Self::Bytes, Self::Bytes)
        )
    }
}

/// A property's type is written as the schema type its value has.
impl Display for PropertyType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let label = match self {
            Self::U8 => "U8",
            Self::I8 => "I8",
            Self::U16 => "U16",
            Self::I16 => "I16",
            Self::U32 => "U32",
            Self::I32 => "I32",
            Self::U64 => "U64",
            Self::I64 => "I64",
            Self::Bool => "BOOL",
            Self::String => "STRING",
            Self::Datetime => "DATETIME",
            Self::Bytes => "BYTES",
        };
        f.write_str(label)
    }
}

/// One key of an emitter's closed `PROPERTIES { … }` set, and the exact type of its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PropertyDeclaration {
    pub name: &'static str,
    pub ty: PropertyType,
}

impl PropertyDeclaration {
    pub const fn const_eq(&self, other: &Self) -> bool {
        const_str_eq(self.name, other.name) && self.ty.const_eq(other.ty)
    }
}

/// The closed `PROPERTIES` names declared for one emitter entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmitterPropertiesDeclaration {
    pub entity: EmitterEntityKind,
    pub properties: &'static [PropertyDeclaration],
}

impl EmitterPropertiesDeclaration {
    pub const fn const_eq(&self, other: &Self) -> bool {
        if !self.entity.const_eq(other.entity) || self.properties.len() != other.properties.len() {
            return false;
        }
        let mut index = 0;
        while index < self.properties.len() {
            if !self.properties[index].const_eq(&other.properties[index]) {
                return false;
            }
            index += 1;
        }
        true
    }
}
