//! Closed `PROPERTIES { '<key>' = <expression>, ... }` declarations for emitter entities.
//!
//! Layer: connector declarations.
//! - **Owns.** The exact types an emitter property takes, one declared property entry, and an
//!   emitter entity's closed property table.
//! - **Depends on.** Emitter entity kinds.
//! - **Must not know.** Any connector driver, Plexus parser combinators or expression evaluation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns emitter PROPERTIES declarations in the declaration contract"
    )
)]

use std::fmt::{Display, Formatter};

use crate::{EmitterEntityKind, const_str_eq};

/// The exact type a property or envelope value holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PropertyType {
    String,
    U8,
    U32,
    Bytes,
}

impl PropertyType {
    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::String, Self::String)
                | (Self::U8, Self::U8)
                | (Self::U32, Self::U32)
                | (Self::Bytes, Self::Bytes)
        )
    }
}

/// A property's type is written as the schema type its value has.
impl Display for PropertyType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let label = match self {
            Self::String => "STRING",
            Self::U8 => "U8",
            Self::U32 => "U32",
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
