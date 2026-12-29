//! What a row store holds for each Nervix type: the representation its emitter writes, or a
//! declared refusal.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The store-encoding declaration every row emitter entity states for each scalar
//!   type, at the top level and as a list element, and the value domain each native
//!   representation holds exactly.
//! - **Depends on.** The schema's type Models and Arrow type descriptions.
//! - **Must not know.** Connector encoders, registry decisions, runtime batches or publication.
//!
//! A store either holds every value of a type exactly in a representation it names, or holds a
//! declared part of the type's values exactly and refuses the rest, or refuses the type outright.
//! There is no third kind: no value is ever converted into another one on its way to a store.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::borrow::Cow;

#[cfg(feature = "arrow")]
use arrow_schema::{DataType, TimeUnit};

use crate::{DecimalType, ParseAsType};

/// One scalar Nervix type, the unit a store declares its encoding for. A list's elements follow
/// the encoding the store declares for their innermost scalar type as a list element.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display, strum::IntoStaticStr, strum::EnumIter,
)]
#[strum(serialize_all = "UPPERCASE")]
pub enum StoreScalar {
    Bool,
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    U64,
    I64,
    F32,
    F64,
    String,
    Bytes,
    Datetime,
    Duration,
    Decimal,
}

impl StoreScalar {
    /// How many scalar types a store declares an encoding for.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "StoreScalar has exactly sixteen variants, which ALL lists once each at this \
                      length"
        )
    )]
    pub const COUNT: usize = 16;

    /// Every scalar type, in the order a declaration lists them.
    pub const ALL: [Self; Self::COUNT] = [
        Self::Bool,
        Self::U8,
        Self::I8,
        Self::U16,
        Self::I16,
        Self::U32,
        Self::I32,
        Self::U64,
        Self::I64,
        Self::F32,
        Self::F64,
        Self::String,
        Self::Bytes,
        Self::Datetime,
        Self::Duration,
        Self::Decimal,
    ];

    /// The position of this type in [`Self::ALL`].
    pub const fn index(self) -> usize {
        match self {
            Self::Bool => 0,
            Self::U8 => 1,
            Self::I8 => 2,
            Self::U16 => 3,
            Self::I16 => 4,
            Self::U32 => 5,
            Self::I32 => 6,
            Self::U64 => 7,
            Self::I64 => 8,
            Self::F32 => 9,
            Self::F64 => 10,
            Self::String => 11,
            Self::Bytes => 12,
            Self::Datetime => 13,
            Self::Duration => 14,
            Self::Decimal => 15,
        }
    }

    /// The innermost scalar type of `ty`, and whether `ty` holds it as a list element.
    pub fn innermost(ty: &ParseAsType) -> StoreTypePosition {
        let mut nested = false;
        let mut current = ty;
        loop {
            let scalar = match current {
                ParseAsType::Array { element, .. } | ParseAsType::Vec { element } => {
                    nested = true;
                    current = element;
                    continue;
                }
                ParseAsType::Bool => Self::Bool,
                ParseAsType::U8 => Self::U8,
                ParseAsType::I8 => Self::I8,
                ParseAsType::U16 => Self::U16,
                ParseAsType::I16 => Self::I16,
                ParseAsType::U32 => Self::U32,
                ParseAsType::I32 => Self::I32,
                ParseAsType::U64 => Self::U64,
                ParseAsType::I64 => Self::I64,
                ParseAsType::F32 => Self::F32,
                ParseAsType::F64 => Self::F64,
                ParseAsType::String => Self::String,
                ParseAsType::Bytes => Self::Bytes,
                ParseAsType::Datetime => Self::Datetime,
                ParseAsType::Duration => Self::Duration,
                ParseAsType::Decimal(_) => Self::Decimal,
            };
            return StoreTypePosition { scalar, nested };
        }
    }

    /// The innermost scalar type of an inferred Arrow type, and whether the type holds it as a
    /// list element, or absence for an Arrow type no Nervix type takes.
    #[cfg(feature = "arrow")]
    pub fn innermost_of(data_type: &DataType) -> Option<StoreTypePosition> {
        let (position, _) = Self::inferred_position(data_type)?;
        Some(position)
    }

    #[cfg(feature = "arrow")]
    fn inferred_position(data_type: &DataType) -> Option<(StoreTypePosition, &DataType)> {
        let mut nested = false;
        let mut current = data_type;
        loop {
            let scalar = match current {
                DataType::List(element) | DataType::FixedSizeList(element, _) => {
                    nested = true;
                    current = element.data_type();
                    continue;
                }
                DataType::Boolean => Self::Bool,
                DataType::UInt8 => Self::U8,
                DataType::Int8 => Self::I8,
                DataType::UInt16 => Self::U16,
                DataType::Int16 => Self::I16,
                DataType::UInt32 => Self::U32,
                DataType::Int32 => Self::I32,
                DataType::UInt64 => Self::U64,
                DataType::Int64 => Self::I64,
                DataType::Float32 => Self::F32,
                DataType::Float64 => Self::F64,
                DataType::Utf8 => Self::String,
                DataType::Binary => Self::Bytes,
                DataType::Timestamp(TimeUnit::Nanosecond, _) => Self::Datetime,
                DataType::Duration(TimeUnit::Nanosecond) => Self::Duration,
                DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
                    crate::DecimalType::of_arrow(current)?;
                    Self::Decimal
                }
                _ => return None,
            };
            return Some((StoreTypePosition { scalar, nested }, current));
        }
    }
}

/// Where a mapped type's innermost scalar sits: at the top level, or as the element of a list at
/// some depth, which every depth treats alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreTypePosition {
    pub scalar: StoreScalar,
    pub nested: bool,
}

/// A mapped type a row store refuses when the statement is created or altered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreTypeRefusal {
    Unsupported {
        position: StoreTypePosition,
        reason: &'static str,
    },
    DecimalPrecision {
        decimal: DecimalType,
        maximum_digits: u8,
        nested: bool,
    },
}

/// The part of a type's values a native representation holds exactly. A value outside it is
/// refused before the write, never converted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorePrecision {
    /// Every value of the type.
    Exact,
    /// Every finite float; NaN, `+Inf` and `-Inf` are refused.
    Finite,
    /// Every float whose exact bits survive BigQuery FLOAT64 storage; `-0.0` and `NaN` are
    /// refused while `+0.0`, finite values, subnormals and infinities pass unchanged.
    NoNegativeZeroOrNaN,
    /// Every `U64` up to the signed 64-bit maximum; a larger one is refused.
    SignedSixtyFourBit,
    /// Every `DATETIME` that falls on a whole millisecond; one with finer digits is refused.
    WholeMilliseconds,
    /// Every `DATETIME` that falls on a whole microsecond; one with finer digits is refused.
    WholeMicroseconds,
    /// Every decimal that fits the destination column's own precision and scale exactly.
    DestinationDecimal,
    /// Every value of a decimal type whose declared precision is at most this many digits.
    DecimalDigits { maximum: u8 },
}

impl StorePrecision {
    /// Whether this domain describes values of `scalar`: a domain that narrows a type names the
    /// one type it narrows.
    pub const fn describes(self, scalar: StoreScalar) -> bool {
        match self {
            Self::Exact => true,
            Self::Finite => matches!(scalar, StoreScalar::F32 | StoreScalar::F64),
            Self::NoNegativeZeroOrNaN => matches!(scalar, StoreScalar::F64),
            Self::SignedSixtyFourBit => matches!(scalar, StoreScalar::U64),
            Self::WholeMilliseconds | Self::WholeMicroseconds => {
                matches!(scalar, StoreScalar::Datetime)
            }
            Self::DestinationDecimal => matches!(scalar, StoreScalar::Decimal),
            Self::DecimalDigits { maximum } => {
                matches!(scalar, StoreScalar::Decimal)
                    && maximum > 0
                    && maximum <= crate::DecimalDigits::MAX_PRECISION
            }
        }
    }

    /// The values the host's static row check refuses, as a diagnostic names them.
    pub const fn refused(self) -> Option<&'static str> {
        match self {
            Self::Exact | Self::DestinationDecimal | Self::DecimalDigits { .. } => None,
            Self::Finite => Some("a NaN or infinite float"),
            Self::NoNegativeZeroOrNaN => Some("a negative zero or NaN float"),
            Self::SignedSixtyFourBit => Some("a U64 above the signed 64-bit maximum"),
            Self::WholeMilliseconds => Some("a DATETIME finer than whole milliseconds"),
            Self::WholeMicroseconds => Some("a DATETIME finer than whole microseconds"),
        }
    }

    /// The domain as the capability matrix states it.
    pub fn description(self) -> Cow<'static, str> {
        let description = match self {
            Self::Exact => "every value",
            Self::Finite => "finite values; NaN and infinities are refused",
            Self::NoNegativeZeroOrNaN => {
                "exact finite values, subnormals and infinities; negative zero and NaN are refused"
            }
            Self::SignedSixtyFourBit => {
                "values up to the signed 64-bit maximum; larger ones are refused"
            }
            Self::WholeMilliseconds => "whole milliseconds; finer values are refused",
            Self::WholeMicroseconds => "whole microseconds; finer values are refused",
            Self::DestinationDecimal => {
                "values that fit the destination column's precision and scale exactly. A value \
                 outside that range refuses its row"
            }
            Self::DecimalDigits { maximum } => {
                return Cow::Owned(format!(
                    "types of up to {maximum} digits. CREATE and ALTER refuse wider types"
                ));
            }
        };
        Cow::Borrowed(description)
    }
}

/// How a store holds one scalar type: natively, in a named representation that holds a declared
/// domain of its values exactly, or not at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoreEncoding {
    Native {
        /// What the emitter writes for a value of the type.
        representation: &'static str,
        /// The values that representation holds exactly.
        precision: StorePrecision,
    },
    /// The store holds no value of the type; a mapping of it is refused when its statement is
    /// created or altered.
    Rejected { reason: &'static str },
}

impl StoreEncoding {
    /// A representation that holds every value of its type.
    pub const fn exact(representation: &'static str) -> Self {
        Self::Native {
            representation,
            precision: StorePrecision::Exact,
        }
    }

    /// A representation that holds the values `precision` admits.
    pub const fn narrowed(representation: &'static str, precision: StorePrecision) -> Self {
        Self::Native {
            representation,
            precision,
        }
    }

    /// The value domain the host checks without a destination column's metadata, if any.
    pub const fn refused_values(self) -> Option<StorePrecision> {
        match self {
            Self::Native { precision, .. } => match precision.refused() {
                Some(_) => Some(precision),
                None => None,
            },
            Self::Rejected { .. } => None,
        }
    }
}

/// One scalar type and how a store holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScalarEncoding {
    pub scalar: StoreScalar,
    pub encoding: StoreEncoding,
}

impl ScalarEncoding {
    pub const fn new(scalar: StoreScalar, encoding: StoreEncoding) -> Self {
        Self { scalar, encoding }
    }
}

/// A row store's declaration of every scalar type, at the top level and as a list element, with
/// the representation of a list.
///
/// Each table lists every scalar type exactly once, in [`StoreScalar::ALL`]'s order, and a domain
/// that narrows a type names that type; [`Self::new`] refuses anything else, so a declaration
/// built in a constant is checked when the vocabulary compiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StoreEncodings {
    top_level: [ScalarEncoding; StoreScalar::COUNT],
    list: &'static str,
    elements: [ScalarEncoding; StoreScalar::COUNT],
}

impl StoreEncodings {
    /// The declaration of a store that writes `top_level` values and lists as `list`, whose
    /// elements it writes as `elements` declares.
    ///
    /// # Panics
    ///
    /// When a table lists a type out of order, or a narrowing domain names another type. In a
    /// constant this fails the build.
    pub const fn new(
        top_level: [ScalarEncoding; StoreScalar::COUNT],
        list: &'static str,
        elements: [ScalarEncoding; StoreScalar::COUNT],
    ) -> Self {
        Self::check(&top_level);
        Self::check(&elements);
        Self {
            top_level,
            list,
            elements,
        }
    }

    const fn check(table: &[ScalarEncoding; StoreScalar::COUNT]) {
        let mut index = 0;
        while index < StoreScalar::COUNT {
            let entry = table[index];
            assert!(
                entry.scalar.index() == index,
                "a store-encoding table lists every scalar type once, in StoreScalar::ALL order"
            );
            if let StoreEncoding::Native { precision, .. } = entry.encoding {
                assert!(
                    precision.describes(entry.scalar),
                    "a narrowing value domain names the type it narrows"
                );
            }
            index += 1;
        }
    }

    /// How the store holds `scalar` at the top level of a mapped value.
    pub const fn top_level(&self, scalar: StoreScalar) -> StoreEncoding {
        self.top_level[scalar.index()].encoding
    }

    /// How the store holds `scalar` as the element of a list, at any depth.
    pub const fn element(&self, scalar: StoreScalar) -> StoreEncoding {
        self.elements[scalar.index()].encoding
    }

    /// What the store writes for a list.
    pub const fn list(&self) -> &'static str {
        self.list
    }

    /// How the store holds the innermost scalar at `position`.
    pub const fn at(&self, position: StoreTypePosition) -> StoreEncoding {
        if position.nested {
            self.element(position.scalar)
        } else {
            self.top_level(position.scalar)
        }
    }

    /// How the store holds a value of `ty`: its innermost scalar's encoding at its position.
    pub fn of(&self, ty: &ParseAsType) -> StoreEncoding {
        self.at(StoreScalar::innermost(ty))
    }

    /// A refusal based on the inferred type alone, including the precision of nested decimals.
    #[cfg(feature = "arrow")]
    pub fn type_refusal(&self, data_type: &DataType) -> Option<StoreTypeRefusal> {
        let (position, scalar_type) = StoreScalar::inferred_position(data_type)?;
        match self.at(position) {
            StoreEncoding::Rejected { reason } => {
                Some(StoreTypeRefusal::Unsupported { position, reason })
            }
            StoreEncoding::Native {
                precision: StorePrecision::DecimalDigits { maximum },
                ..
            } => {
                let decimal = DecimalType::of_arrow(scalar_type)?;
                if decimal.precision() <= maximum {
                    return None;
                }
                Some(StoreTypeRefusal::DecimalPrecision {
                    decimal,
                    maximum_digits: maximum,
                    nested: position.nested,
                })
            }
            StoreEncoding::Native { .. } => None,
        }
    }

    /// Every scalar's top-level encoding, in [`StoreScalar::ALL`]'s order.
    pub fn top_levels(&self) -> &[ScalarEncoding] {
        &self.top_level
    }

    /// Every scalar's list-element encoding, in [`StoreScalar::ALL`]'s order.
    pub fn elements(&self) -> &[ScalarEncoding] {
        &self.elements
    }
}

/// How a list written as JSON text holds its elements, as every store that writes a list as one
/// JSON value does: JSON numbers hold every integer exactly and every finite float, but no NaN or
/// infinity; octets travel as padded base64 strings and instants as RFC 3339 strings. No JSON value
/// is a `DURATION`. Decimals are written in full to a text destination that keeps the JSON text.
pub const JSON_TEXT_ELEMENTS: [ScalarEncoding; StoreScalar::COUNT] = {
    use StoreEncoding as E;
    use StoreScalar as S;
    const INTEGER: StoreEncoding = E::exact("JSON integer number, through the full U64 range");
    [
        ScalarEncoding::new(S::Bool, E::exact("JSON boolean")),
        ScalarEncoding::new(S::U8, INTEGER),
        ScalarEncoding::new(S::I8, INTEGER),
        ScalarEncoding::new(S::U16, INTEGER),
        ScalarEncoding::new(S::I16, INTEGER),
        ScalarEncoding::new(S::U32, INTEGER),
        ScalarEncoding::new(S::I32, INTEGER),
        ScalarEncoding::new(S::U64, INTEGER),
        ScalarEncoding::new(S::I64, INTEGER),
        ScalarEncoding::new(
            S::F32,
            E::narrowed("JSON number, widened to F64 first", StorePrecision::Finite),
        ),
        ScalarEncoding::new(S::F64, E::narrowed("JSON number", StorePrecision::Finite)),
        ScalarEncoding::new(S::String, E::exact("JSON string")),
        ScalarEncoding::new(S::Bytes, E::exact("padded base64 JSON string")),
        ScalarEncoding::new(
            S::Datetime,
            E::exact("RFC 3339 JSON string with every nanosecond digit"),
        ),
        ScalarEncoding::new(
            S::Duration,
            E::Rejected {
                reason: "no JSON value holds a DURATION losslessly",
            },
        ),
        ScalarEncoding::new(S::Decimal, E::exact("exact JSON number in a text column")),
    ]
};

#[cfg(test)]
mod tests;
