//! The schema a subscription's rows, or an endpoint's batches, follow.
//!
//! - **Owns.** The field types and parts a host reads, the levels of a field's type from the
//!   field down to its innermost element, and reading a row schema's fields, their levels and its
//!   parametrizer.
//! - **Depends on.** The wire contract's row schema and the vocabulary's field types.
//! - **Must not know.** Where the schema came from.
//!
//! Level 0 of a field is the field's own type. A `LIST` or `FIXED_LIST` level holds lists whose
//! elements are the next level, and the last level is a scalar.

use meticulous::OptionExt as _;
use nervix_client_core::RowSchema;
use nervix_models::{DecimalType, ParseAsType, SchemaField};
use nervix_primitives::sync::Arc;

use crate::failure::{Failure, FailureKind};

/// The type of a schema field, with its stable values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::FromRepr)]
#[repr(i32)]
pub enum FieldType {
    U8 = 1,
    I8 = 2,
    U16 = 3,
    I16 = 4,
    U32 = 5,
    I32 = 6,
    U64 = 7,
    I64 = 8,
    F32 = 9,
    F64 = 10,
    Bool = 11,
    String = 12,
    Bytes = 13,
    Datetime = 14,
    FixedList = 15,
    List = 16,
    /// A signed count of nanoseconds, the value of a `DURATION` field.
    Duration = 17,
    /// An exact decimal: each value is its unscaled integer, the value times ten to its scale, in
    /// native byte order, 16 bytes for a precision up to 38 and 32 above it. The level that holds
    /// it names its precision and scale.
    Decimal = 18,
}

impl From<&ParseAsType> for FieldType {
    fn from(ty: &ParseAsType) -> Self {
        match ty {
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
            ParseAsType::Bool => Self::Bool,
            ParseAsType::String => Self::String,
            ParseAsType::Bytes => Self::Bytes,
            ParseAsType::Datetime => Self::Datetime,
            ParseAsType::Duration => Self::Duration,
            ParseAsType::Decimal(_) => Self::Decimal,
            ParseAsType::Array { .. } => Self::FixedList,
            ParseAsType::Vec { .. } => Self::List,
        }
    }
}

/// What a field type names: a scalar, a decimal, whose digits a host names beside it, or one of
/// the two kinds of list.
pub enum TypeKind {
    Scalar(ParseAsType),
    Decimal,
    List,
    FixedList,
}

impl FieldType {
    /// The scalar this type names, or the kind of list it is.
    pub fn kind(self) -> TypeKind {
        match self {
            Self::U8 => TypeKind::Scalar(ParseAsType::U8),
            Self::I8 => TypeKind::Scalar(ParseAsType::I8),
            Self::U16 => TypeKind::Scalar(ParseAsType::U16),
            Self::I16 => TypeKind::Scalar(ParseAsType::I16),
            Self::U32 => TypeKind::Scalar(ParseAsType::U32),
            Self::I32 => TypeKind::Scalar(ParseAsType::I32),
            Self::U64 => TypeKind::Scalar(ParseAsType::U64),
            Self::I64 => TypeKind::Scalar(ParseAsType::I64),
            Self::F32 => TypeKind::Scalar(ParseAsType::F32),
            Self::F64 => TypeKind::Scalar(ParseAsType::F64),
            Self::Bool => TypeKind::Scalar(ParseAsType::Bool),
            Self::String => TypeKind::Scalar(ParseAsType::String),
            Self::Bytes => TypeKind::Scalar(ParseAsType::Bytes),
            Self::Datetime => TypeKind::Scalar(ParseAsType::Datetime),
            Self::Duration => TypeKind::Scalar(ParseAsType::Duration),
            Self::Decimal => TypeKind::Decimal,
            Self::List => TypeKind::List,
            Self::FixedList => TypeKind::FixedList,
        }
    }

    /// The bytes one value of a fixed-width type takes in a copied column. A decimal's width
    /// depends on its precision, which [`FieldType::width_of`] reads from its level.
    pub fn fixed_width(self) -> Option<usize> {
        match self {
            Self::U8 | Self::I8 | Self::Bool => Some(1),
            Self::U16 | Self::I16 => Some(2),
            Self::U32 | Self::I32 | Self::F32 => Some(4),
            Self::U64 | Self::I64 | Self::F64 | Self::Datetime | Self::Duration => Some(8),
            Self::String | Self::Bytes | Self::Decimal | Self::FixedList | Self::List => None,
        }
    }

    /// The bytes one value of a level of type `ty` takes in a copied column: its field type's
    /// width, or a decimal's unscaled integer, 16 bytes up to 38 digits and 32 above.
    pub fn width_of(ty: &ParseAsType) -> Option<usize> {
        if let ParseAsType::Decimal(decimal) = ty {
            return Some(decimal.width().bytes());
        }
        Self::from(ty).fixed_width()
    }
}

/// The levels of a field's type, from the field's own type down to its innermost element.
#[derive(Debug, Clone, Copy)]
pub struct TypeLevels<'a> {
    ty: &'a ParseAsType,
}

impl<'a> TypeLevels<'a> {
    pub fn of(ty: &'a ParseAsType) -> Self {
        Self { ty }
    }

    /// How many levels the type has: one, and one more for each list around its element.
    pub fn count(self) -> usize {
        let mut count = 1_usize;
        let mut ty = self.ty;
        while let ParseAsType::Array { element, .. } | ParseAsType::Vec { element } = ty {
            count = count
                .checked_add(1)
                .assured("a type nests fewer lists than a usize counts");
            ty = element;
        }
        count
    }

    /// The type at `level`, or `None` past the innermost element.
    pub fn get(self, level: usize) -> Option<&'a ParseAsType> {
        let mut ty = self.ty;
        for _ in 0..level {
            ty = match ty {
                ParseAsType::Array { element, .. } | ParseAsType::Vec { element } => element,
                _ => return None,
            };
        }
        Some(ty)
    }

    /// The precision and scale of the decimal at `level`, refused as a host argument past the
    /// innermost element and as a type failure at a level that holds no decimal.
    pub fn decimal(self, level: usize) -> Result<DecimalType, Failure> {
        match self.level(level)? {
            ParseAsType::Decimal(decimal) => Ok(*decimal),
            other => Err(Failure::new(
                FailureKind::Type,
                format!(
                    "level {level} holds {:?}, not a DECIMAL",
                    FieldType::from(other)
                ),
            )),
        }
    }

    /// The type at `level`, refused as a host argument past the innermost element.
    pub fn level(self, level: usize) -> Result<&'a ParseAsType, Failure> {
        self.get(level).ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                format!(
                    "level {level} is past the {} levels of the field's type",
                    self.count()
                ),
            )
        })
    }
}

/// Which cells of a schema or a batch an accessor reads, with its stable values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::FromRepr)]
#[repr(i32)]
pub enum Part {
    Rows = 1,
    BranchKey = 2,
}

/// A subscription's row schema, shared with the events that follow it.
#[derive(Debug, Clone)]
pub struct Schema {
    schema: Arc<RowSchema>,
}

impl Schema {
    pub fn new(schema: Arc<RowSchema>) -> Self {
        Self { schema }
    }

    /// The schema of an endpoint's batches, whose rows are `fields` and which has no branch.
    pub fn of_fields(fields: Vec<SchemaField>) -> Self {
        Self::new(Arc::new(RowSchema {
            fields,
            parametrization: None,
        }))
    }

    /// The fields of one part. An unparametrized relay's branch key has none.
    pub fn fields(&self, part: Part) -> &[SchemaField] {
        match part {
            Part::Rows => &self.schema.fields,
            Part::BranchKey => match &self.schema.parametrization {
                Some(parametrization) => parametrization.fields(),
                None => &[],
            },
        }
    }

    pub fn field(&self, part: Part, index: usize) -> Result<&SchemaField, Failure> {
        let fields = self.fields(part);
        fields.get(index).ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                format!(
                    "field {index} is past the {} fields of the part",
                    fields.len()
                ),
            )
        })
    }

    /// The name of the parametrizer a parametrized relay's rows belong to, or `None` for an unparametrized
    /// relay or an endpoint.
    pub fn parametrizer(&self) -> Option<&str> {
        match &self.schema.parametrization {
            Some(parametrization) => Some(parametrization.parametrizer().as_str()),
            None => None,
        }
    }
}
