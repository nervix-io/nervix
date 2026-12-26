//! The Arrow shape every schema type and field takes, in each batch Nervix builds or accepts.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The one mapping from a schema type to its Arrow data type, from declared fields
//!   to the canonical Arrow schema a batch of them carries, and from an entity's declared metadata
//!   and payload fields to the Arrow fields and schema they are carried as.
//! - **Depends on.** The schema Models, the ingest declarations, and Arrow's schema types.
//! - **Must not know.** Arrow arrays, how a batch is built, decoded or validated, or who reads it.
//!
//! The mapping is part of the data model rather than of any one reader of it: the server compiles
//! schemas with it and the client library builds the batches it submits with it, so the two can
//! never disagree about the representation of a type.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::num::NonZeroU32;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use meticulous::ResultExt as _;
use nervix_primitives::sync::StdArc;

use crate::{IngestorMetadataDeclaration, IngestorMetadataField, ParseAsType, SchemaField};

impl ParseAsType {
    /// The Arrow data type a value of this type is represented as. A datetime is nanoseconds in
    /// UTC, a duration a signed count of nanoseconds, a decimal Arrow's 128-bit decimal for up to
    /// 38 digits and its 256-bit decimal above, and a list element is never null.
    pub fn arrow_data_type(&self) -> DataType {
        match self {
            Self::U8 => DataType::UInt8,
            Self::I8 => DataType::Int8,
            Self::U16 => DataType::UInt16,
            Self::I16 => DataType::Int16,
            Self::U32 => DataType::UInt32,
            Self::I32 => DataType::Int32,
            Self::U64 => DataType::UInt64,
            Self::I64 => DataType::Int64,
            Self::Bool => DataType::Boolean,
            Self::String => DataType::Utf8,
            Self::Bytes => DataType::Binary,
            Self::Datetime => DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            Self::Duration => DataType::Duration(TimeUnit::Nanosecond),
            Self::Decimal(decimal) => decimal.arrow_data_type(),
            Self::F32 => DataType::Float32,
            Self::F64 => DataType::Float64,
            Self::Array { element, len } => DataType::FixedSizeList(
                StdArc::new(Field::new("item", element.arrow_data_type(), false)),
                i32::try_from(len.get()).verified(
                    "the schema parser rejects an array length that does not fit an Arrow \
                     fixed-size list",
                ),
            ),
            Self::Vec { element } => DataType::List(StdArc::new(Field::new(
                "item",
                element.arrow_data_type(),
                false,
            ))),
        }
    }

    /// The type whose Arrow data type is `data_type`, the inverse of
    /// [`ParseAsType::arrow_data_type`]: `None` for an Arrow type no schema type is carried as, a
    /// list whose elements may be null included.
    pub fn of_arrow_data_type(data_type: &DataType) -> Option<Self> {
        let ty = match data_type {
            DataType::UInt8 => Self::U8,
            DataType::Int8 => Self::I8,
            DataType::UInt16 => Self::U16,
            DataType::Int16 => Self::I16,
            DataType::UInt32 => Self::U32,
            DataType::Int32 => Self::I32,
            DataType::UInt64 => Self::U64,
            DataType::Int64 => Self::I64,
            DataType::Boolean => Self::Bool,
            DataType::Utf8 => Self::String,
            DataType::Binary => Self::Bytes,
            DataType::Timestamp(TimeUnit::Nanosecond, Some(zone)) if zone.as_ref() == "+00:00" => {
                Self::Datetime
            }
            DataType::Duration(TimeUnit::Nanosecond) => Self::Duration,
            DataType::Float32 => Self::F32,
            DataType::Float64 => Self::F64,
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
                Self::Decimal(crate::DecimalType::of_arrow(data_type)?)
            }
            DataType::FixedSizeList(element, len) => {
                let element = Self::of_list_element(element)?;
                let Ok(len) = u32::try_from(*len) else {
                    return None;
                };
                Self::Array {
                    element: Box::new(element),
                    len: NonZeroU32::new(len)?,
                }
            }
            DataType::List(element) => Self::Vec {
                element: Box::new(Self::of_list_element(element)?),
            },
            _ => return None,
        };
        Some(ty)
    }

    /// The element type of a list whose Arrow element field is `element`, as
    /// [`ParseAsType::arrow_data_type`] builds it: named `item` and never null.
    fn of_list_element(element: &Field) -> Option<Self> {
        if element.name() != "item" || element.is_nullable() {
            return None;
        }
        Self::of_arrow_data_type(element.data_type())
    }
}

impl crate::DecimalType {
    /// The Arrow data type a value of this type is represented as: Arrow's 128-bit decimal for up
    /// to 38 digits and its 256-bit decimal above, of the same precision and scale. Arrow's 32-bit
    /// and 64-bit decimals are never used.
    pub fn arrow_data_type(self) -> DataType {
        let scale = i8::try_from(self.scale())
            .assured("a decimal scale is at most 76, which Arrow's signed scale holds");
        match self.width() {
            crate::DecimalWidth::Bits128 => DataType::Decimal128(self.precision(), scale),
            crate::DecimalWidth::Bits256 => DataType::Decimal256(self.precision(), scale),
        }
    }

    /// The decimal type of an Arrow decimal data type a Nervix type takes: a 128-bit decimal of up
    /// to 38 digits or a 256-bit decimal of 39 to 76, with a scale from 0 to its precision. Every
    /// other Arrow type, Arrow's other widths and a negative scale included, is no decimal type.
    pub fn of_arrow(data_type: &DataType) -> Option<Self> {
        let (precision, scale, width) = match data_type {
            DataType::Decimal128(precision, scale) => {
                (*precision, *scale, crate::DecimalWidth::Bits128)
            }
            DataType::Decimal256(precision, scale) => {
                (*precision, *scale, crate::DecimalWidth::Bits256)
            }
            _ => return None,
        };
        let scale = u8::try_from(scale).ok()?;
        let decimal = Self::new(u64::from(precision), u64::from(scale)).ok()?;
        (decimal.width() == width).then_some(decimal)
    }
}

impl SchemaField {
    /// The Arrow field this schema field is carried as: its name, its exact type, and nullable
    /// exactly when it is optional. Sensitivity is not an Arrow property and is not carried.
    pub fn arrow_field(&self) -> Field {
        Field::new(self.name.as_str(), self.ty.arrow_data_type(), self.optional)
    }

    /// The canonical Arrow schema of `fields`, in their declared order and without metadata.
    pub fn arrow_schema(fields: &[Self]) -> Schema {
        Schema::new(fields.iter().map(Self::arrow_field).collect::<Vec<_>>())
    }
}

impl IngestorMetadataField {
    /// The Arrow field this metadata field is carried as: its name, its exact type and nullable,
    /// because a message may carry no value for it.
    ///
    /// A host builds the fields its programs read from this, straight from the declaration, without
    /// the schema fields a validation reads them as.
    pub fn arrow_field(self) -> Field {
        Field::new(
            self.name(),
            self.ty().parse_as_type().arrow_data_type(),
            true,
        )
    }
}

impl IngestorMetadataDeclaration {
    /// The Arrow schema of every declared field, in declared order. An entity that declares no
    /// field has no typed namespace, so it has no schema.
    pub fn arrow_schema(self) -> Option<Schema> {
        if self.is_empty() {
            return None;
        }
        let fields = self
            .fields()
            .iter()
            .map(|field| field.arrow_field())
            .collect::<Vec<_>>();
        Some(Schema::new(fields))
    }
}

impl crate::IngestorPayloadField {
    /// Payload facts are exact, required unsigned counts.
    pub fn arrow_field(self) -> Field {
        Field::new(
            self.name(),
            self.ty().parse_as_type().arrow_data_type(),
            false,
        )
    }
}

impl crate::IngestorPayloadDeclaration {
    pub fn arrow_schema(self) -> Schema {
        Schema::new(
            self.fields()
                .iter()
                .map(|field| field.arrow_field())
                .collect::<Vec<_>>(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use meticulous::OptionExt as _;

    use super::*;
    use crate::FieldName;

    #[test]
    fn payload_schemas_keep_counts_unsigned_and_required() {
        use crate::IngestorPayloadDeclaration;

        for (declaration, names) in [
            (IngestorPayloadDeclaration::BYTES, vec!["bytes"]),
            (IngestorPayloadDeclaration::BATCH, vec!["bytes", "rows"]),
        ] {
            let schema = declaration.arrow_schema();
            assert_eq!(schema.fields().len(), names.len());
            for (column, name) in schema.fields().iter().zip(names) {
                assert_eq!(column.name(), name);
                assert_eq!(column.data_type(), &DataType::UInt64);
                assert!(!column.is_nullable());
            }
        }
    }

    fn field(name: &str, ty: ParseAsType, optional: bool) -> SchemaField {
        SchemaField {
            name: FieldName::parse(name).assured("the fixture field name is valid"),
            ty,
            optional,
            sensitive: false,
        }
    }

    #[test]
    fn every_declared_type_reads_back_from_its_arrow_data_type() {
        let length = NonZeroU32::new(4).assured("four is not zero");
        // A decimal of each width, at the edges of both.
        let decimals = [(1, 0), (10, 2), (38, 38), (39, 0), (40, 4), (76, 76)].map(|(p, s)| {
            crate::DecimalType::new(p, s).assured("the test's digits are within the bounds")
        });
        let mut scalars = Vec::new();
        for kind in crate::ScalarKind::ALL {
            match kind.parameterless() {
                Some(ty) => scalars.push(ty),
                None => scalars.extend(decimals.map(|decimal| kind.with_decimal(decimal))),
            }
        }
        let mut types = scalars.clone();
        for scalar in &scalars {
            types.push(ParseAsType::Vec {
                element: Box::new(scalar.clone()),
            });
            types.push(ParseAsType::Array {
                element: Box::new(ParseAsType::Vec {
                    element: Box::new(scalar.clone()),
                }),
                len: length,
            });
        }
        for ty in types {
            assert_eq!(
                ParseAsType::of_arrow_data_type(&ty.arrow_data_type()),
                Some(ty.clone()),
                "{ty}"
            );
        }
    }

    #[test]
    fn an_arrow_type_no_schema_type_is_carried_as_reads_as_none() {
        let nullable = |data_type: DataType| StdArc::new(Field::new("item", data_type, true));
        for data_type in [
            DataType::Float16,
            DataType::Null,
            DataType::LargeUtf8,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Millisecond, Some("+00:00".into())),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Duration(TimeUnit::Second),
            DataType::List(nullable(DataType::Int64)),
            DataType::List(StdArc::new(Field::new("element", DataType::Int64, false))),
            DataType::FixedSizeList(nullable(DataType::Int64), 2),
            DataType::FixedSizeList(StdArc::new(Field::new("item", DataType::Int64, false)), 0),
            DataType::List(StdArc::new(Field::new("item", DataType::Float16, false))),
            // Decimals of widths, precisions or scales no `DECIMAL` is carried as.
            DataType::Decimal32(9, 2),
            DataType::Decimal64(18, 2),
            DataType::Decimal128(39, 0),
            DataType::Decimal128(10, -2),
            DataType::Decimal128(5, 6),
            DataType::Decimal256(38, 2),
        ] {
            assert_eq!(
                ParseAsType::of_arrow_data_type(&data_type),
                None,
                "{data_type:?}"
            );
        }
    }

    #[test]
    fn nested_lists_never_carry_null_elements() {
        let length = NonZeroU32::new(3).assured("three is not zero");
        let ty = ParseAsType::Vec {
            element: Box::new(ParseAsType::Array {
                element: Box::new(ParseAsType::Datetime),
                len: length,
            }),
        };
        let DataType::List(outer) = ty.arrow_data_type() else {
            panic!("a VEC is an Arrow list");
        };
        assert!(!outer.is_nullable());
        let DataType::FixedSizeList(inner, 3) = outer.data_type() else {
            panic!("an ARRAY of three is a fixed-size list of three");
        };
        assert!(!inner.is_nullable());
        assert_eq!(
            inner.data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into()))
        );
    }

    fn declared_metadata(kind: crate::IngestorEntityKind) -> IngestorMetadataDeclaration {
        crate::IngestorEntityCapabilities::of(kind).metadata
    }

    #[test]
    fn a_metadata_declaration_is_carried_as_its_declared_fields_and_none_as_no_schema() {
        use crate::{
            HttpIngestorEntity, IngestorEntityKind, KafkaIngestorEntity, MqttIngestorEntity,
            PulsarIngestorEntity, SyslogIngestorEntity, WebsocketsIngestorEntity,
            ZeroMqIngestorEntity,
        };

        let described = |kind: IngestorEntityKind| {
            declared_metadata(kind).arrow_schema().map(|schema| {
                schema
                    .fields()
                    .iter()
                    .map(|field| {
                        (
                            field.name().clone(),
                            field.data_type().clone(),
                            field.is_nullable(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(
            described(IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull)),
            None
        );
        assert_eq!(
            described(IngestorEntityKind::Http(HttpIngestorEntity::Request)),
            Some(vec![
                ("status".to_owned(), DataType::UInt16, true),
                (
                    "polled_at".to_owned(),
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                    true
                ),
            ])
        );
        assert_eq!(
            described(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic)),
            Some(vec![
                ("topic".to_owned(), DataType::Utf8, true),
                ("partition".to_owned(), DataType::Int32, true),
                ("offset".to_owned(), DataType::Int64, true),
                ("key".to_owned(), DataType::Binary, true),
                (
                    "timestamp".to_owned(),
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                    true,
                ),
                ("timestamp_type".to_owned(), DataType::Utf8, true),
                ("tombstone".to_owned(), DataType::Boolean, true),
            ])
        );
        assert_eq!(
            described(IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic)),
            Some(vec![
                ("topic".to_owned(), DataType::Utf8, true),
                ("retain".to_owned(), DataType::Boolean, true),
                ("qos".to_owned(), DataType::UInt8, true),
                ("duplicate".to_owned(), DataType::Boolean, true),
                ("content_type".to_owned(), DataType::Utf8, true),
                ("response_topic".to_owned(), DataType::Utf8, true),
                ("correlation_data".to_owned(), DataType::Binary, true),
                ("message_expiry".to_owned(), DataType::UInt32, true),
            ])
        );
        assert_eq!(
            described(IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic)),
            Some(vec![
                ("topic".to_owned(), DataType::Utf8, true),
                ("message_id".to_owned(), DataType::Utf8, true),
                (
                    "publish_time".to_owned(),
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                    true
                ),
                (
                    "event_time".to_owned(),
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                    true
                ),
                ("key".to_owned(), DataType::Utf8, true),
                ("ordering_key".to_owned(), DataType::Binary, true),
                ("producer_name".to_owned(), DataType::Utf8, true),
                ("sequence_id".to_owned(), DataType::Int64, true),
                ("redelivery_count".to_owned(), DataType::Int64, true),
                ("partition".to_owned(), DataType::Int32, true),
            ])
        );
        assert_eq!(
            described(IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener)),
            Some(vec![
                ("peer_addr".to_owned(), DataType::Utf8, true),
                ("transport".to_owned(), DataType::Utf8, true),
                ("tls_peer".to_owned(), DataType::Utf8, true),
                ("remote_ip".to_owned(), DataType::Utf8, true)
            ])
        );
        assert_eq!(
            described(IngestorEntityKind::Websockets(
                WebsocketsIngestorEntity::Connection
            )),
            Some(vec![("frame_type".to_owned(), DataType::Utf8, true)])
        );
    }

    #[test]
    fn declared_metadata_columns_are_the_schema_fields_a_program_is_validated_against() {
        for kind in crate::IngestorEntityKind::all() {
            let declared = declared_metadata(kind);
            if declared.is_empty() {
                assert_eq!(declared.arrow_schema(), None, "{kind:?}");
                assert!(declared.schema_fields().is_empty(), "{kind:?}");
                continue;
            }
            assert_eq!(
                declared.arrow_schema(),
                Some(SchemaField::arrow_schema(&declared.schema_fields())),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn a_schema_keeps_field_order_and_optionality_without_metadata() {
        let schema = SchemaField::arrow_schema(&[
            field("seq", ParseAsType::I64, false),
            field("payload", ParseAsType::Bytes, true),
        ]);
        let names = schema
            .fields()
            .iter()
            .map(|field| (field.name().as_str(), field.is_nullable()))
            .collect::<Vec<_>>();
        assert_eq!(names, [("seq", false), ("payload", true)]);
        assert!(schema.metadata().is_empty());
        assert!(
            schema
                .fields()
                .iter()
                .all(|field| field.metadata().is_empty())
        );
    }
}
