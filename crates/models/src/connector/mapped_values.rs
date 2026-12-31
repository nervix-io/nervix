//! Exact types admitted by an entity's direct value mappings.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The vocabulary wrapper combining closed `VALUES` declarations with store column
//!   encodings, and literal-expression checks over [`ValueFieldRule`].
//! - **Depends on.** Connector declarations, expressions and store encodings.
//! - **Must not know.** Connector encoders, registry decisions, runtime batches or publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use crate::{
    ClosedValueField, ConversionFunction, EmitterValueMapping, EmitterValuesDeclaration,
    Expression, Literal, MappedValueSection, MappedValueType, ParseAsType, ValueFieldRule,
};

/// One mapping together with its declared group, in statement order.
#[derive(Debug, Clone, Copy)]
pub struct DeclaredValueMapping<'a> {
    pub section: MappedValueSection,
    pub mapping: &'a EmitterValueMapping,
}

/// Checks whether a literal expression satisfies `rule`.
///
/// Record-dependent expressions retain their row-time checks; written literals are refused before
/// the graph is installed using the same domain as the record encoder.
pub fn value_rule_admits_literal(rule: ValueFieldRule, expression: &Expression) -> bool {
    if let Expression::Conversion {
        expression,
        function: ConversionFunction::Cast,
        target: Some(ParseAsType::String),
    } = expression
    {
        return value_rule_admits_literal(rule, expression);
    }
    if rule == ValueFieldRule::SeverityNumber
        && let Some(value) = expression.integer_literal()
    {
        return rule.admits_integer(value);
    }
    if let Expression::Literal(Literal::String(value)) = expression {
        return rule.admits_string(value);
    }
    true
}

/// The direct value contract of an entity; a codec or native emitter declares none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MappedValueTypes {
    /// Destination columns take every current Plexus scalar and recursively typed ARRAY or VEC of
    /// those, each held as the store's declaration states or refused when the statement is
    /// created.
    Columns(&'static crate::StoreEncodings),
    /// Store columns, required named document fields and a separately projected document ID.
    Document {
        encodings: &'static crate::StoreEncodings,
        required_values: &'static [ClosedValueField],
    },
    /// Named protocol fields have exact types; optional metadata groups (`ATTRIBUTES`, `RESOURCE`,
    /// `LABELS`) use the declared type families.
    Fields {
        values: &'static [ClosedValueField],
        attributes: Option<MappedValueType>,
        resource: Option<MappedValueType>,
        labels: Option<MappedValueType>,
    },
}

impl MappedValueTypes {
    /// Projects one declared closed-`VALUES` shape into [`MappedValueTypes::Fields`].
    pub const fn of_values(
        declaration: &'static EmitterValuesDeclaration,
        shape_index: usize,
    ) -> Self {
        Self::Fields {
            values: declaration.shapes[shape_index].fields,
            attributes: declaration.attributes_type,
            resource: declaration.resource_type,
            labels: declaration.labels_type,
        }
    }

    pub const fn required_document_values(self) -> &'static [ClosedValueField] {
        match self {
            Self::Document {
                required_values, ..
            } => required_values,
            Self::Columns(_) | Self::Fields { .. } => &[],
        }
    }

    /// The type of a key in its group, or absence when that key or group is unavailable.
    pub fn value_type(self, section: MappedValueSection, key: &str) -> Option<MappedValueType> {
        match self {
            Self::Document { .. } if section == MappedValueSection::DocumentId => {
                Some(MappedValueType::String)
            }
            Self::Document {
                required_values, ..
            } if section == MappedValueSection::Values => {
                // This table belongs to the entity declaration and does not grow with a document.
                let declared = required_values.iter().find(|field| field.key == key);
                match declared {
                    Some(field) => Some(field.rule.value_type()),
                    None => Some(MappedValueType::Column),
                }
            }
            Self::Columns(_) | Self::Document { .. } => match section {
                MappedValueSection::Values => Some(MappedValueType::Column),
                MappedValueSection::Attributes
                | MappedValueSection::Resource
                | MappedValueSection::Labels
                | MappedValueSection::DocumentId => None,
            },
            Self::Fields {
                values,
                attributes,
                resource,
                labels,
            } => match section {
                MappedValueSection::Values => {
                    // A protocol field table is bounded by its entity declaration (ten keys
                    // at most today), independently of a graph or input record count.
                    values
                        .iter()
                        .find(|field| field.key == key)
                        .map(|field| field.rule.value_type())
                }
                MappedValueSection::Attributes => attributes,
                MappedValueSection::Resource => resource,
                MappedValueSection::Labels => labels,
                MappedValueSection::DocumentId => None,
            },
        }
    }
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use arrow_schema::{DataType, Field, TimeUnit};
    use nervix_primitives::sync::StdArc;

    use super::*;

    #[test]
    fn mapping_types_preserve_exact_fields_and_recursive_column_domains() {
        let list = |ty| DataType::List(StdArc::new(Field::new("item", ty, true)));
        let vector = |ty| DataType::FixedSizeList(StdArc::new(Field::new("item", ty, true)), 2);
        for (rule, actual, admitted) in [
            (MappedValueType::I32, DataType::Int32, true),
            (MappedValueType::I32, DataType::Int64, false),
            (MappedValueType::String, DataType::Utf8, true),
            (MappedValueType::String, DataType::Binary, false),
            (
                MappedValueType::Datetime,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
            (
                MappedValueType::Datetime,
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            (MappedValueType::Number, DataType::UInt64, true),
            (MappedValueType::Number, DataType::Float32, true),
            (MappedValueType::Number, DataType::Boolean, false),
            (MappedValueType::U64Sequence, list(DataType::UInt64), true),
            (
                MappedValueType::U64Sequence,
                vector(DataType::Float64),
                false,
            ),
            (
                MappedValueType::FloatSequence,
                vector(DataType::Float64),
                true,
            ),
            (MappedValueType::FloatSequence, list(DataType::Int32), false),
            (MappedValueType::Literal, list(DataType::Float64), true),
            (MappedValueType::Literal, DataType::Null, true),
            (MappedValueType::Literal, DataType::Int32, false),
            (
                MappedValueType::Column,
                list(vector(DataType::Binary)),
                true,
            ),
            (MappedValueType::Attribute, list(DataType::Boolean), true),
            (MappedValueType::Attribute, DataType::Binary, false),
            (MappedValueType::Column, DataType::Null, false),
            (
                MappedValueType::Column,
                list(DataType::Duration(TimeUnit::Nanosecond)),
                true,
            ),
            (
                MappedValueType::Attribute,
                DataType::Duration(TimeUnit::Nanosecond),
                false,
            ),
        ] {
            assert_eq!(rule.admits(&actual), admitted, "{rule}: {actual}");
        }
    }
}
