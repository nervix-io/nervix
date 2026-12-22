//! Every rule a mapped row can break on its way to an OTLP record, broken through the production
//! mappers, with the typed refusal and the rejection the host delivers for the row.

use std::num::TryFromIntError;

use arrow_array::{
    BinaryArray,
    types::{Float64Type, Int64Type, UInt64Type},
};
use nervix_models::{FieldPath, MessageErrorOperation, RejectedErrorClass};

use super::{failure_report_tests::description, *};

const POSITION: EmitterRecordPosition = EmitterRecordPosition {
    batch_index: 3,
    row_index: 0,
};

/// The OTLP record a mapped row becomes.
#[derive(Debug, Clone, Copy)]
enum Record {
    Log,
    Span,
    Number,
    Histogram,
}

/// One mapped column of a single row.
struct MappedColumn {
    key: &'static str,
    values: ArrayRef,
}

/// One row as the host maps it for a record: the signal's own columns, then its attributes.
struct MappedRow {
    record: Record,
    values: Vec<MappedColumn>,
    attributes: Vec<MappedColumn>,
    /// Whether the host's projection stops before the last mapped column.
    omits_last_column: bool,
}

impl MappedRow {
    fn new(record: Record) -> Self {
        Self {
            record,
            values: Vec::new(),
            attributes: Vec::new(),
            omits_last_column: false,
        }
    }

    /// A log record that breaks no rule.
    fn log() -> Self {
        Self::new(Record::Log)
            .with("time", time(1))
            .with("body", text("event"))
    }

    /// A span that breaks no rule.
    fn span() -> Self {
        Self::new(Record::Span)
            .with("trace_id", text("00112233445566778899aabbccddeeff"))
            .with("span_id", text("0011223344556677"))
            .with("name", text("request"))
            .with("start_time", time(1))
            .with("end_time", time(2))
    }

    /// A gauge or sum point that breaks no rule.
    fn number() -> Self {
        Self::new(Record::Number)
            .with("time", time(1))
            .with("value", integer(7))
    }

    /// A histogram point that breaks no rule.
    fn histogram() -> Self {
        Self::new(Record::Histogram)
            .with("time", time(1))
            .with("count", integer(3))
            .with("bucket_counts", counts(Some(vec![Some(1), Some(2)])))
            .with("explicit_bounds", bounds(Some(vec![Some(0.5)])))
    }

    /// The same row with `values` mapped to `key`.
    fn with(mut self, key: &'static str, values: ArrayRef) -> Self {
        match self.values.iter_mut().find(|column| column.key == key) {
            Some(column) => column.values = values,
            None => self.values.push(MappedColumn { key, values }),
        }
        self
    }

    /// The same row of an emitter that maps nothing to `key`.
    fn without(mut self, key: &'static str) -> Self {
        self.values.retain(|column| column.key != key);
        self
    }

    fn with_attribute(mut self, key: &'static str, values: ArrayRef) -> Self {
        self.attributes.push(MappedColumn { key, values });
        self
    }

    /// The same row from a projection that stops before its last mapped column.
    fn omitting_last_column(mut self) -> Self {
        self.omits_last_column = true;
        self
    }

    /// What `convert` makes of this row, read from the columns the host projects for it.
    fn mapped<T>(&self, convert: impl FnOnce(&OtelMappedBatch<'_>) -> T) -> T {
        let mut columns: Vec<_> = self
            .values
            .iter()
            .chain(&self.attributes)
            .map(|column| (column.key, column.values.clone(), true))
            .collect();
        if self.omits_last_column {
            columns.pop();
        }
        let batch = RecordBatch::try_from_iter_with_nullable(columns)
            .assured("every mapped column holds one row");
        let value_columns = self
            .values
            .iter()
            .enumerate()
            .map(|(index, column)| (column.key.to_string(), index))
            .collect();
        let attributes: Vec<_> = self
            .attributes
            .iter()
            .map(|column| column.key.to_string())
            .collect();
        convert(&OtelMappedBatch {
            batch: &batch,
            value_columns: &value_columns,
            attributes: &attributes,
            attribute_offset: self.values.len(),
        })
    }

    /// What the production mapper answers for this row.
    fn conversion(&self) -> error_stack::Result<(), OtelRecordError> {
        self.mapped(|mapped| match self.record {
            Record::Log => mapped.log_record(0, 9).map(drop),
            Record::Span => mapped.span(0).map(drop),
            Record::Number => mapped.number_point(0, false).map(drop),
            Record::Histogram => mapped.histogram_point(0, false).map(drop),
        })
    }
}

fn text(value: &str) -> ArrayRef {
    StdArc::new(StringArray::from(vec![value]))
}

fn null_text() -> ArrayRef {
    StdArc::new(StringArray::from(vec![None::<&str>]))
}

fn integer(value: i64) -> ArrayRef {
    StdArc::new(Int64Array::from(vec![value]))
}

fn null_integer() -> ArrayRef {
    StdArc::new(Int64Array::from(vec![None]))
}

fn float(value: Option<f64>) -> ArrayRef {
    StdArc::new(Float64Array::from(vec![value]))
}

fn severity(value: i32) -> ArrayRef {
    StdArc::new(Int32Array::from(vec![value]))
}

fn boolean() -> ArrayRef {
    StdArc::new(BooleanArray::from(vec![true]))
}

fn time(nanos: i64) -> ArrayRef {
    StdArc::new(TimestampNanosecondArray::from(vec![nanos]))
}

fn null_time() -> ArrayRef {
    StdArc::new(TimestampNanosecondArray::from(vec![None]))
}

fn counts(values: Option<Vec<Option<u64>>>) -> ArrayRef {
    StdArc::new(ListArray::from_iter_primitive::<UInt64Type, _, _>([values]))
}

fn signed_counts(values: Vec<Option<i64>>) -> ArrayRef {
    StdArc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([Some(
        values,
    )]))
}

fn bounds(values: Option<Vec<Option<f64>>>) -> ArrayRef {
    StdArc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
        values,
    ]))
}

/// A row that breaks one rule, the refusal it is given, and what the host delivers for it.
struct BrokenRule {
    row: MappedRow,
    rule: OtelRecordError,
    /// The rule of the value itself, beneath a refusal that OTLP cannot carry the key's value.
    value_rule: Option<OtelValueError>,
    field: &'static str,
    message: &'static str,
}

fn broken_rules() -> Vec<BrokenRule> {
    let broken = |row, rule, field, message| BrokenRule {
        row,
        rule,
        value_rule: None,
        field,
        message,
    };
    let uncarried = |row, rule, value_rule, field, message| BrokenRule {
        row,
        rule,
        value_rule: Some(value_rule),
        field,
        message,
    };
    let zero_span_id = "0000000000000000";
    vec![
        broken(
            MappedRow::log().omitting_last_column(),
            OtelRecordError::OmittedValue { key: "body" },
            "otel.body",
            "OTEL VALUES output omitted key 'body'",
        ),
        broken(
            MappedRow::log()
                .with_attribute("Event.Kind", text("audit"))
                .omitting_last_column(),
            OtelRecordError::OmittedAttribute {
                key: "Event.Kind".to_string(),
            },
            "otel.Event.Kind",
            "OTEL ATTRIBUTES output omitted key 'Event.Kind'",
        ),
        broken(
            MappedRow::histogram().without("count"),
            OtelRecordError::UnmappedValue { key: "count" },
            "otel.count",
            "OTEL VALUES requires key 'count'",
        ),
        broken(
            MappedRow::histogram().without("bucket_counts"),
            OtelRecordError::UnmappedValue {
                key: "bucket_counts",
            },
            "otel.bucket_counts",
            "OTEL VALUES requires key 'bucket_counts'",
        ),
        broken(
            MappedRow::histogram().without("explicit_bounds"),
            OtelRecordError::UnmappedValue {
                key: "explicit_bounds",
            },
            "otel.explicit_bounds",
            "OTEL VALUES requires key 'explicit_bounds'",
        ),
        broken(
            MappedRow::number().without("value"),
            OtelRecordError::UnmappedMetricValue,
            "otel.value",
            "OTEL metric VALUES requires key 'value'",
        ),
        broken(
            MappedRow::log().with("body", null_text()),
            OtelRecordError::NullValue { key: "body" },
            "otel.body",
            "OTEL VALUES key 'body' cannot be NULL",
        ),
        broken(
            MappedRow::span().with("end_time", null_time()),
            OtelRecordError::NullValue { key: "end_time" },
            "otel.end_time",
            "OTEL VALUES key 'end_time' cannot be NULL",
        ),
        broken(
            MappedRow::histogram().with("count", null_integer()),
            OtelRecordError::NullValue { key: "count" },
            "otel.count",
            "OTEL VALUES key 'count' cannot be NULL",
        ),
        broken(
            MappedRow::histogram().with("bucket_counts", counts(None)),
            OtelRecordError::NullValue {
                key: "bucket_counts",
            },
            "otel.bucket_counts",
            "OTEL VALUES key 'bucket_counts' cannot be NULL",
        ),
        broken(
            MappedRow::histogram().with("explicit_bounds", bounds(None)),
            OtelRecordError::NullValue {
                key: "explicit_bounds",
            },
            "otel.explicit_bounds",
            "OTEL VALUES key 'explicit_bounds' cannot be NULL",
        ),
        broken(
            MappedRow::number().with("value", null_integer()),
            OtelRecordError::NullMetricValue,
            "otel.value",
            "OTEL metric value cannot be NULL",
        ),
        broken(
            MappedRow::histogram().with("bucket_counts", counts(Some(vec![Some(1), None]))),
            OtelRecordError::NullElement {
                key: "bucket_counts",
            },
            "otel.bucket_counts",
            "OTEL bucket_counts cannot contain NULL elements",
        ),
        broken(
            MappedRow::histogram().with("explicit_bounds", bounds(Some(vec![None]))),
            OtelRecordError::NullElement {
                key: "explicit_bounds",
            },
            "otel.explicit_bounds",
            "OTEL explicit_bounds cannot contain NULL elements",
        ),
        broken(
            MappedRow::log().with("body", integer(1)),
            OtelRecordError::ValueType {
                key: "body",
                expected: MappedValueType::String,
            },
            "otel.body",
            "OTEL VALUES key 'body' is not STRING",
        ),
        broken(
            MappedRow::number().with("time", integer(1)),
            OtelRecordError::ValueType {
                key: "time",
                expected: MappedValueType::Datetime,
            },
            "otel.time",
            "OTEL VALUES key 'time' is not DATETIME",
        ),
        broken(
            MappedRow::log().with("severity_number", integer(9)),
            OtelRecordError::SeverityNumberType,
            "otel.severity_number",
            "OTEL severity_number is not I32",
        ),
        broken(
            MappedRow::log().with("severity_number", severity(25)),
            OtelRecordError::SeverityNumberRange,
            "otel.severity_number",
            "OTEL severity_number must be in the range 0..=24",
        ),
        broken(
            MappedRow::span().with("kind", text("server")),
            OtelRecordError::SpanKind,
            "otel.kind",
            "OTEL span kind must be INTERNAL, SERVER, CLIENT, PRODUCER, or CONSUMER",
        ),
        broken(
            MappedRow::span().with("status_code", text("ok")),
            OtelRecordError::SpanStatusCode,
            "otel.status_code",
            "OTEL span status_code must be UNSET, OK, or ERROR",
        ),
        broken(
            MappedRow::log().with("trace_id", text("0011")),
            OtelRecordError::IdentifierDigits {
                key: "trace_id",
                digits: 32,
            },
            "otel.trace_id",
            "OTEL trace_id must contain exactly 32 hexadecimal characters",
        ),
        broken(
            MappedRow::span().with("span_id", text("001122334455667g")),
            OtelRecordError::IdentifierDigits {
                key: "span_id",
                digits: 16,
            },
            "otel.span_id",
            "OTEL span_id must contain exactly 16 hexadecimal characters",
        ),
        broken(
            MappedRow::span().with("parent_span_id", text(zero_span_id)),
            OtelRecordError::ZeroIdentifier {
                key: "parent_span_id",
            },
            "otel.parent_span_id",
            "OTEL parent_span_id cannot be all zeroes",
        ),
        broken(
            MappedRow::histogram().with("explicit_bounds", bounds(Some(Vec::new()))),
            OtelRecordError::BucketCountsLength,
            "otel.bucket_counts",
            "OTEL histogram bucket_counts length must equal explicit_bounds length plus one",
        ),
        broken(
            MappedRow::span().with("start_time", time(-1)),
            OtelRecordError::BeforeUnixEpoch { key: "start_time" },
            "otel.start_time",
            "OTEL start_time cannot be before the Unix epoch",
        ),
        // The rules of a value OTLP has no form for, whatever key it was mapped to.
        uncarried(
            MappedRow::histogram().with("count", integer(-1)),
            OtelRecordError::Value { key: "count" },
            OtelValueError::NegativeUnsigned,
            "otel.count",
            "OTEL unsigned value cannot be negative",
        ),
        uncarried(
            MappedRow::histogram().with("bucket_counts", signed_counts(vec![Some(1), Some(-1)])),
            OtelRecordError::Value {
                key: "bucket_counts",
            },
            OtelValueError::NegativeUnsigned,
            "otel.bucket_counts",
            "OTEL unsigned value cannot be negative",
        ),
        uncarried(
            MappedRow::histogram().with("bucket_counts", integer(1)),
            OtelRecordError::Value {
                key: "bucket_counts",
            },
            OtelValueError::ExpectedList {
                actual: DataType::Int64,
            },
            "otel.bucket_counts",
            "OTEL value requires ARRAY or VEC, found Int64",
        ),
        uncarried(
            MappedRow::histogram().with("explicit_bounds", boolean()),
            OtelRecordError::Value {
                key: "explicit_bounds",
            },
            OtelValueError::ExpectedList {
                actual: DataType::Boolean,
            },
            "otel.explicit_bounds",
            "OTEL value requires ARRAY or VEC, found Boolean",
        ),
        uncarried(
            MappedRow::histogram().with("sum", boolean()),
            OtelRecordError::Value { key: "sum" },
            OtelValueError::ExpectedNumeric {
                actual: DataType::Boolean,
            },
            "otel.sum",
            "OTEL value requires a numeric type, found Boolean",
        ),
        uncarried(
            MappedRow::number().with("value", boolean()),
            OtelRecordError::Value { key: "value" },
            OtelValueError::ExpectedMetricNumeric {
                actual: DataType::Boolean,
            },
            "otel.value",
            "OTEL metric value requires a numeric type, found Boolean",
        ),
        uncarried(
            MappedRow::log().with_attribute(
                "Event.Kind",
                StdArc::new(BinaryArray::from(vec![b"opaque".as_slice()])),
            ),
            OtelRecordError::Attribute {
                key: "Event.Kind".to_string(),
            },
            OtelValueError::UnsupportedAttributeType {
                actual: DataType::Binary,
            },
            "otel.Event.Kind",
            "OTEL attribute type Binary is unsupported",
        ),
    ]
}

#[test]
fn a_row_that_breaks_no_rule_becomes_its_record() {
    for row in [
        MappedRow::log(),
        MappedRow::span(),
        MappedRow::number(),
        MappedRow::histogram(),
    ] {
        if let Err(refused) = row.conversion() {
            panic!("a valid {:?} row is converted: {refused:?}", row.record);
        }
    }
}

#[test]
fn a_histogram_point_carries_the_values_its_row_has() {
    let point = MappedRow::histogram()
        .with("sum", float(Some(6.5)))
        .with("min", float(None))
        .mapped(|mapped| mapped.histogram_point(0, false))
        .expect("the row breaks no rule");
    assert_eq!(point.count, 3);
    assert_eq!(point.bucket_counts, [1, 2]);
    assert_eq!(point.explicit_bounds, [0.5]);
    assert_eq!(point.sum, Some(6.5));
    assert_eq!(point.min, None, "a NULL is no value");
    assert_eq!(point.max, None, "the emitter maps nothing to max");
}

#[test]
fn each_broken_rule_is_refused_by_type_and_delivered_with_its_key_and_sentence() {
    let occurred_at = Timestamp::from_unix_nanos(42);
    for BrokenRule {
        row,
        rule,
        value_rule,
        field,
        message,
    } in broken_rules()
    {
        let refused = row
            .conversion()
            .expect_err("the row breaks the rule its message names");
        assert_eq!(*refused.current_context(), rule, "{message}");
        assert_eq!(
            refused.downcast_ref::<OtelValueError>(),
            value_rule.as_ref(),
            "{message}"
        );
        let rejected = OtelRecordError::rejected(refused, POSITION, occurred_at);
        assert_eq!(rejected.id, POSITION, "{message}");
        assert_eq!(rejected.error.message, message);
        let fields: Vec<_> = rejected
            .error
            .fields
            .iter()
            .map(FieldPath::as_str)
            .collect();
        assert_eq!(fields, [field], "{message}");
        assert_eq!(rejected.error.class, RejectedErrorClass::Validation);
        assert_eq!(rejected.error.operation, MessageErrorOperation::Values);
        assert_eq!(rejected.error.occurred_at, occurred_at);
        assert_eq!(rejected.error.external_code, None);
    }
}

#[test]
fn a_clock_before_the_unix_epoch_fails_the_preparation_with_the_sentence_of_its_rule() {
    let refused = OtlpEncoder::timestamp_to_unix_nano(-1, "observed_time")
        .expect_err("OTLP counts time from the Unix epoch");
    let rule = OtelRecordError::BeforeUnixEpoch {
        key: "observed_time",
    };
    assert_eq!(*refused.current_context(), rule);

    let failure = OtelRecordError::failed_preparation(refused);
    let EmitterWriteError::Publish { connector } = failure.current_context() else {
        panic!("a preparation that cannot be stamped fails to publish: {failure:?}");
    };
    assert_eq!(*connector, OtlpEncoder::connector_name());
    assert_eq!(
        description(&failure).as_deref(),
        Some("OTEL observed_time cannot be before the Unix epoch"),
        "the host shows the rule's sentence"
    );
    assert_eq!(failure.downcast_ref::<OtelRecordError>(), Some(&rule));
    assert!(
        failure.contains::<TryFromIntError>(),
        "the conversion's own error stays beneath the rule"
    );
}
