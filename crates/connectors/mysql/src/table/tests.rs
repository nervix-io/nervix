//! Outside the layer order: the MySQL table emitter's own tests, through its production owner.
//!
//! - **Owns.** The table emitter's unit tests and Bolero properties: insert statements, bound
//!   values and their measure, the classification of every server answer by the declared table
//!   and of a login the driver cannot complete, the check of the table before the emitter writes,
//!   and its pool's open and checkouts.
//! - **Depends on.** The table module it tests, the fake emitter host and Arrow test batches.
//! - **Must not know.** A running MySQL server: a test that dials one dials a port that refuses it.

use arrow_array::builder::{BinaryBuilder, ListBuilder, TimestampNanosecondBuilder};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use nervix_primitives::sync::StdArc;

use super::*;

#[test]
fn bolero_decimal_parameters_preserve_digits_and_wire_size() {
    use arrow_array::{Decimal128Array, builder::Decimal256Builder};
    use mysql_common::proto::MySerialize as _;
    use nervix_models::{DecimalDigits, DecimalValue};

    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<(i64, u64, u16)>()
        .for_each(|&(whole, more, fraction)| {
            let whole = if whole == 0 { 1 } else { whole };
            let fraction = fraction % 10_000;
            let small = format!("{whole}.{fraction:04}");
            let digits = DecimalDigits::new(38, 4).unwrap();
            let amount = DecimalValue::read(&small, digits).unwrap();
            let small_array: ArrayRef = StdArc::new(
                Decimal128Array::from(vec![amount.unscaled_i128(), None])
                    .with_precision_and_scale(38, 4)
                    .unwrap(),
            );
            let small_column = MappedMySqlColumn::map(&small_array).unwrap();
            let parameter = small_column.value(0);
            assert_eq!(parameter, Value::Bytes(small.as_bytes().to_vec()));
            let mut encoded = Vec::new();
            parameter.serialize(&mut encoded);
            assert_eq!(parameter.bin_len(), u64::try_from(encoded.len()).unwrap());
            assert_eq!(small_column.value(1), Value::NULL);

            let wide = format!("{whole}{more:020}.{fraction:04}");
            let digits = DecimalDigits::new(76, 4).unwrap();
            let amount = DecimalValue::read(&wide, digits).unwrap();
            let leaf = Decimal256Builder::new()
                .with_precision_and_scale(76, 4)
                .unwrap();
            let mut nested = ListBuilder::new(ListBuilder::new(leaf));
            nested.values().values().append_value(amount.unscaled());
            nested.values().values().append_null();
            nested.values().append(true);
            nested.values().append(true);
            nested.values().append(false);
            nested.append(true);
            nested.append(false);
            let list_array: ArrayRef = StdArc::new(nested.finish());
            let list_column = MappedMySqlColumn::map(&list_array).unwrap();
            let parameter = list_column.value(0);
            assert_eq!(
                parameter,
                Value::Bytes(format!("[[{wide},null],[],null]").into_bytes())
            );
            encoded.clear();
            parameter.serialize(&mut encoded);
            assert_eq!(parameter.bin_len(), u64::try_from(encoded.len()).unwrap());
            assert_eq!(list_column.value(1), Value::NULL);
        });
}

#[test]
fn invalid_insert_clause_keeps_its_typed_cause_at_the_host_boundary() {
    let failure = MySqlTableEmitter::conflict_clause(&[], MySqlConflictAction::DoUpdate)
        .expect_err("an update needs mapped values");
    let report = MySqlWriteError::into_report(failure, &events());
    assert!(report.contains::<MySqlWriteError>());
}

#[test]
fn a_driver_failure_names_its_cause_once() {
    let failure = mysql_async::Error::Driver(mysql_async::DriverError::PoolDisconnected);
    let cause = failure.to_string();
    let report = MySqlWriteError::report_execute(failure);
    let rendered = format!("{report:#}");

    assert!(
        rendered.starts_with(&format!("MYSQL insert failed: {cause}")),
        "{rendered}"
    );
    assert_eq!(rendered.matches(&cause).count(), 1, "{rendered}");
}

#[test]
fn server_rejection_keeps_safe_classification_without_quoting_a_row() {
    let report =
        MySqlWriteError::report_execute(mysql_async::Error::Server(mysql_async::ServerError {
            state: "22001".to_string(),
            code: 1406,
            message: "secret-row-value".to_string(),
        }));
    assert!(report.current_context().is_record_error());
    let rejection = report.current_context().record_rejection(
        EmitterRecordPosition {
            batch_index: 0,
            row_index: 0,
        },
        Timestamp::from_unix_nanos(1),
    );
    assert_eq!(
        rejection.error.external_code,
        ExternalErrorCode::new("1406 (22001)"),
        "the rejected row carries the error number and SQLSTATE as MySQL writes them"
    );
    let report = MySqlWriteError::into_report(report, &events());
    let diagnostic = format!("{report:?}");
    assert!(report.contains::<MySqlWriteError>());
    assert!(diagnostic.contains("22001"));
    assert!(!diagnostic.contains("secret-row-value"));
}

/// A row whose packet is above `max_allowed_packet` is over the destination's limit; a value
/// its column cannot hold stays the server's refusal.
#[test]
fn a_packet_above_max_allowed_packet_is_over_the_destination_limit() {
    let position = EmitterRecordPosition {
        batch_index: 0,
        row_index: 0,
    };
    let classes = [("08S01", 1153), ("22001", 1406)].map(|(state, code)| {
        let report =
            MySqlWriteError::report_execute(mysql_async::Error::Server(mysql_async::ServerError {
                state: state.to_string(),
                code,
                message: "Got a packet bigger than 'max_allowed_packet' bytes".to_string(),
            }));
        let rejection = report
            .current_context()
            .record_rejection(position, Timestamp::from_unix_nanos(1));
        (rejection.error.class, rejection.error.external_code)
    });
    assert_eq!(
        classes,
        [
            (
                nervix_models::RejectedErrorClass::DestinationLimit,
                ExternalErrorCode::new("1153 (08S01)")
            ),
            (
                nervix_models::RejectedErrorClass::Refused,
                ExternalErrorCode::new("1406 (22001)")
            ),
        ]
    );
}

/// A failed write the server answered keeps the code it answered with, which a write the
/// emitter gives up on reports as `error.external_code`; a failure no server answered has none.
#[test]
fn a_failure_the_server_answered_keeps_its_code() {
    let retried = MySqlWriteError::into_report(
        MySqlWriteError::report_execute(mysql_async::Error::Server(mysql_async::ServerError {
            state: "40001".to_string(),
            code: 1213,
            message: "Deadlock found".to_string(),
        })),
        &events(),
    );
    assert_eq!(
        retried.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("1213 (40001)").as_ref()
    );

    let unanswered =
        MySqlWriteError::into_report(Report::new(MySqlWriteError::Deadline), &events());
    assert_eq!(unanswered.downcast_ref::<ExternalErrorCode>(), None);
}

/// A row is refused for good only by an answer the emitter declares a record rejection: a data
/// exception or integrity violation by its SQLSTATE class, and a packet above
/// `max_allowed_packet`, an ENUM value its column does not allow, a value its column cannot hold
/// and a violated CHECK constraint by their error numbers, whatever their SQLSTATE.
#[test]
fn classifies_only_the_declared_row_refusals_as_record_errors() {
    let refused = |code: u16, state: &str| {
        MySqlWriteError::Server {
            state: state.to_string(),
            code,
        }
        .is_record_error()
    };
    for state in ["22001", "22003", "22007", "22032", "23000"] {
        assert!(
            refused(0, state),
            "{state} should be a definitive record error"
        );
    }
    assert!(refused(1153, "08S01"));
    assert!(
        refused(1265, "01000"),
        "an ENUM or SET value its column does not allow refuses its row under 01000"
    );
    assert!(
        refused(3819, "HY000"),
        "a violated CHECK constraint names the rows of one insert even under HY000"
    );
    assert!(
        refused(1366, "HY000"),
        "invalid string values are definitive record errors even when MySQL reports HY000"
    );
    for state in ["08S01", "40001", "42S02", "HY000", "01000"] {
        assert!(!refused(0, state), "{state} requires infrastructure retry");
    }

    // A failure MySQL did not answer refuses neither the rows nor the setup.
    for unanswered in [
        MySqlWriteError::Execute,
        MySqlWriteError::CheckOut,
        MySqlWriteError::Deadline,
    ] {
        assert_eq!(unanswered.answer(), None);
        assert!(!unanswered.is_record_error());
        assert!(!unanswered.refuses_setup());
    }
}

#[test]
fn binds_each_mapped_column_from_the_row_it_holds() {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(Int64Array::from(vec![Some(7), None])),
            StdArc::new(Float64Array::from(vec![Some(1.5), Some(2.0)])),
            StdArc::new(StringArray::from(vec![Some("first"), Some("second")])),
            StdArc::new(TimestampNanosecondArray::from(vec![
                Some(1_700_000_000_123_456_000),
                None,
            ])),
        ],
    )
    .expect("the mapped batch should build");
    let names = [
        "id".to_string(),
        "score".to_string(),
        "name".to_string(),
        "at".to_string(),
    ];

    let columns = MappedMySqlColumns::<StandardColumn<'_>>::new(&batch, &names)
        .expect("columns should be mapped");

    let first = columns
        .values
        .iter()
        .map(|column| column.value(0))
        .collect::<Vec<_>>();
    assert_eq!(
        first,
        vec![
            Value::Int(7),
            Value::Double(1.5),
            Value::Bytes(b"first".to_vec()),
            Value::Date(2023, 11, 14, 22, 13, 20, 123_456),
        ]
    );
    let second = columns
        .values
        .iter()
        .map(|column| column.value(1))
        .collect::<Vec<_>>();
    assert_eq!(
        second,
        vec![
            Value::NULL,
            Value::Double(2.0),
            Value::Bytes(b"second".to_vec()),
            Value::NULL,
        ]
    );
}

#[test]
fn declared_scalar_encodings_match_the_driver_parameters() {
    use nervix_models::{MYSQL_STORE_ENCODINGS, ParseAsType, StoreEncoding};

    struct BindingCase {
        ty: ParseAsType,
        array: ArrayRef,
        expected: Value,
    }
    macro_rules! binding {
        ($ty:ident, $array:ident, $value:expr, $expected:expr) => {
            BindingCase {
                ty: ParseAsType::$ty,
                array: StdArc::new($array::from(vec![$value])),
                expected: $expected,
            }
        };
    }
    let cases = [
        binding!(Bool, BooleanArray, true, Value::Int(1)),
        binding!(U8, UInt8Array, u8::MAX, Value::Int(255)),
        binding!(I8, Int8Array, i8::MIN, Value::Int(-128)),
        binding!(U16, UInt16Array, u16::MAX, Value::Int(65_535)),
        binding!(I16, Int16Array, i16::MIN, Value::Int(-32_768)),
        binding!(U32, UInt32Array, u32::MAX, Value::Int(4_294_967_295)),
        binding!(I32, Int32Array, i32::MIN, Value::Int(-2_147_483_648)),
        binding!(I64, Int64Array, i64::MIN, Value::Int(i64::MIN)),
        binding!(U64, UInt64Array, 7_u64, Value::Int(7)),
        binding!(U64, UInt64Array, u64::MAX, Value::UInt(u64::MAX)),
        binding!(
            F32,
            Float32Array,
            f32::MAX,
            Value::Double(f64::from(f32::MAX))
        ),
        binding!(F64, Float64Array, -0.0_f64, Value::Double(-0.0_f64)),
        binding!(
            String,
            StringArray,
            "é",
            Value::Bytes("é".as_bytes().to_vec())
        ),
        binding!(
            Bytes,
            BinaryArray,
            b"\x00\xff".as_slice(),
            Value::Bytes(vec![0, 255])
        ),
        binding!(
            Datetime,
            TimestampNanosecondArray,
            0_i64,
            Value::Date(1970, 1, 1, 0, 0, 0, 0)
        ),
        binding!(
            Datetime,
            TimestampNanosecondArray,
            -1_000_i64,
            Value::Date(1969, 12, 31, 23, 59, 59, 999_999)
        ),
        binding!(I64, Int64Array, None::<i64>, Value::NULL),
    ];
    for case in cases {
        assert!(
            matches!(
                MYSQL_STORE_ENCODINGS.of(&case.ty),
                StoreEncoding::Native { .. }
            ),
            "{}",
            case.ty
        );
        let column = MappedMySqlColumn::map(&case.array).expect("the declared scalar binds");
        match (column.value(0), case.expected) {
            (Value::Double(actual), Value::Double(expected)) => {
                assert_eq!(actual.to_bits(), expected.to_bits(), "{}", case.ty);
            }
            (actual, expected) => assert_eq!(actual, expected, "{}", case.ty),
        }
    }
    for ty in [
        ParseAsType::Array {
            element: Box::new(ParseAsType::I64),
            len: std::num::NonZeroU32::new(2).expect("two is positive"),
        },
        ParseAsType::Vec {
            element: Box::new(ParseAsType::Bytes),
        },
        ParseAsType::Vec {
            element: Box::new(ParseAsType::Datetime),
        },
    ] {
        assert!(
            matches!(MYSQL_STORE_ENCODINGS.of(&ty), StoreEncoding::Native { .. }),
            "{ty}"
        );
        assert_eq!(MYSQL_STORE_ENCODINGS.list(), "recursive JSON text");
    }
}
/// Stands in for the pool where a test never opens a connection.
struct NoConnections;

#[async_trait]
impl ConnectionCheckout for NoConnections {
    async fn connection(&self) -> EmitterWriteResult<MySqlConnection> {
        Err(Report::new(EmitterWriteError::NotInitialized {
            connector: MYSQL.keyword(),
        })
        .attach_printable("pool-acquire-detail"))
    }
}

fn test_emitter(conflict_action: MySqlConflictAction) -> MySqlTableEmitter {
    MySqlTableEmitter {
        host: nervix_connector_fake::FakeEmitterHost::default().host(),
        connections: Box::new(NoConnections),
        table: MySqlTableName::parse("limit_a_t0192a1b2c3d4e5f60718293a4b5c6d7e")
            .expect("the test table name is valid"),
        columns: vec!["seq".to_string()],
        decimals: Vec::new(),
        verified: true,
        conflict_action,
        limits: RowRequestLimits::from(EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(3_u32)
                .expect("three is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        }),
    }
}

#[test]
fn a_qualified_table_quotes_each_case_preserving_part() {
    let mut emitter = test_emitter(MySqlConflictAction::None);
    emitter.table = MySqlTableName::parse("Shop.Orders").expect("two table path parts");
    let statement = emitter
        .insert_statement(&["key.with.dot".to_string(), "tick`column".to_string()])
        .expect("the quoted columns form an insert");
    assert_eq!(
        statement.sql(1),
        "INSERT INTO `Shop`.`Orders` (`key.with.dot`, `tick``column`) VALUES (?, ?)"
    );
}

#[test]
fn bolero_mysql_insert_measure_matches_binary_parameters() {
    use mysql_common::proto::MySerialize as _;
    use nervix_arbitrary::{Arbitrary, Domain};

    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let mut emitter = test_emitter(arbitrary.entropy().pick([
                MySqlConflictAction::None,
                MySqlConflictAction::DoNothing,
                MySqlConflictAction::DoUpdate,
            ]));
            emitter.table = arbitrary.mysql_table_name();
            let rows = usize::try_from(arbitrary.entropy().boundary_biased(1..=8))
                .assured("the generated row count is between one and eight");
            let mut numbers = Vec::with_capacity(rows);
            let mut strings = Vec::with_capacity(rows);
            let mut octets = Vec::with_capacity(rows);
            let mut timestamps = Vec::with_capacity(rows);
            for _ in 0..rows {
                let length = usize::try_from(arbitrary.entropy().boundary_biased(0..=300))
                    .assured("a generated payload has at most 300 bytes");
                let number = arbitrary.entropy().any_u64();
                let text = arbitrary.entropy().pick(["a", "é", "'", "`", "\0"]);
                let octet = arbitrary.entropy().byte();
                let micros = arbitrary.entropy().any_i64() / 1_000;
                let timestamp = micros
                    .checked_mul(1_000)
                    .assured("truncating i64 nanoseconds toward zero keeps the multiple in i64");
                if arbitrary.entropy().flag() {
                    numbers.push(None);
                    strings.push(None);
                    octets.push(None);
                    timestamps.push(None);
                } else {
                    numbers.push(Some(number));
                    strings.push(Some(text.repeat(length)));
                    octets.push(Some(vec![octet; length]));
                    timestamps.push(Some(timestamp));
                }
            }
            let names = [
                "key.with.dot".to_string(),
                "tick`column".to_string(),
                "octets".to_string(),
                "at".to_string(),
            ];
            let schema = StdArc::new(Schema::new(vec![
                Field::new("id", DataType::UInt64, true),
                Field::new("text", DataType::Utf8, true),
                Field::new("data", DataType::Binary, true),
                Field::new("at", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    StdArc::new(UInt64Array::from(numbers)),
                    StdArc::new(StringArray::from(strings)),
                    StdArc::new(BinaryArray::from_iter(octets)),
                    StdArc::new(TimestampNanosecondArray::from(timestamps)),
                ],
            )
            .assured("the generated columns have the same bounded row count");
            let columns = MappedMySqlColumns::<StandardColumn<'_>>::new(&batch, &names)
                .assured("the declared integer, string, byte and datetime columns are supported");
            let mut members = (0..rows)
                .map(|row| MappedEmitterMember { carrier: 0, row })
                .collect::<Vec<_>>();
            let rotation = arbitrary.entropy().count(
                rows.checked_sub(1)
                    .assured("the generated row count is positive"),
            );
            members.rotate_left(rotation);
            let statement = emitter
                .insert_statement(&names)
                .assured("a declared table and four columns form an insert");
            let values = BoundValues::bind(&[columns], &members, names.len());
            for start in 0..rows {
                let first_end = start
                    .checked_add(1)
                    .assured("at most eight rows are generated");
                for end in first_end..=rows {
                    let begin = start
                        .checked_mul(names.len())
                        .assured("eight rows of four parameters fit usize");
                    let finish = end
                        .checked_mul(names.len())
                        .assured("eight rows of four parameters fit usize");
                    let mut encoded = Vec::new();
                    for value in &values.values[begin..finish] {
                        value.serialize(&mut encoded);
                    }
                    let sql = statement.sql(
                        end.checked_sub(start)
                            .assured("the selected row range is nonempty"),
                    );
                    let actual = sql
                        .len()
                        .checked_add(encoded.len())
                        .assured("a bounded insert's text and parameters fit usize");
                    assert_eq!(
                        statement.measure(&values, start..end),
                        u64::try_from(actual).assured("a bounded encoded insert fits u64"),
                        "rows {start}..{end}, SQL {sql}"
                    );
                }
            }
        });
}

#[nervix_primitives::test]
async fn connection_pool_failure_keeps_the_acquire_diagnostic_at_the_pool_boundary() {
    let connector = test_emitter(MySqlConflictAction::None);
    let error = match connector.connection().await {
        Ok(_) => panic!("the test pool has no connection"),
        Err(error) => error,
    };
    assert!(matches!(error.current_context(), MySqlWriteError::Pool));
    let report = MySqlWriteError::into_report(error, &connector.table);
    assert!(report.contains::<MySqlWriteError>());
    assert!(format!("{report:?}").contains("pool-acquire-detail"));
}

#[nervix_primitives::test]
async fn an_unsupported_mapped_column_keeps_its_exact_cause_and_fails_the_publish() {
    let mut connector = test_emitter(MySqlConflictAction::None);
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new(
            "partition",
            DataType::Date32,
            false,
        )])),
        vec![StdArc::new(arrow_array::Date32Array::from(vec![1, 2]))],
    )
    .expect("the foreign Arrow batch matches its exact schema");
    let target_columns = ["partition".to_string()];
    let selected_rows = [0, 1];
    let parts = connector
        .publish(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![nervix_connector::MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &selected_rows,
                occurred_at: nervix_models::Timestamp::from_unix_nanos(5),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts();
    assert!(parts.delivered.is_empty());
    assert!(parts.rejected.is_empty());
    let report = parts
        .infrastructure_error
        .expect("the publish fails as a whole");
    let cause = report
        .downcast_ref::<UnsupportedMappedColumn>()
        .expect("the exact column refusal remains typed");
    assert_eq!(cause.column, "partition");
    assert_eq!(cause.data_type, DataType::Date32);
    let rendered = format!("{report:#}");
    assert!(rendered.contains("partition"), "{rendered}");
    assert!(rendered.contains("Date32"), "{rendered}");
}

/// The rows of one carrier, each of the given columns, as the host hands them to a publish.
async fn publish_one_carrier(
    connector: &mut MySqlTableEmitter,
    batch: &RecordBatch,
    target_columns: &[String],
) -> nervix_connector::PerRecordOutcomeParts<EmitterRecordPosition> {
    let selected_rows: Vec<usize> = (0..batch.num_rows()).collect();
    connector
        .publish(MappedEmitterRows {
            target_columns,
            carriers: vec![nervix_connector::MappedEmitterCarrier {
                batch_index: 0,
                batch,
                selected_rows: &selected_rows,
                occurred_at: nervix_models::Timestamp::from_unix_nanos(5),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts()
}

/// A mapping one row of which needs more placeholders than a statement binds can never be
/// written, so the write fails as the misconfiguration the operator has to repair, with the
/// column count as a typed cause beneath it.
#[nervix_primitives::test]
async fn a_mapping_wider_than_one_statement_fails_the_write_as_misconfigured() {
    let mut connector = test_emitter(MySqlConflictAction::None);
    let columns = MYSQL_MAX_PLACEHOLDERS + 1;
    let target_columns: Vec<String> = (0..columns).map(|index| format!("c{index}")).collect();
    let values: ArrayRef = StdArc::new(Int64Array::from(vec![1]));
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(
            target_columns
                .iter()
                .map(|name| Field::new(name, DataType::Int64, false))
                .collect::<Vec<_>>(),
        )),
        vec![values; columns],
    )
    .expect("every column holds the one row");

    let parts = publish_one_carrier(&mut connector, &batch, &target_columns).await;

    assert!(parts.delivered.is_empty());
    assert!(parts.rejected.is_empty());
    let report = parts
        .infrastructure_error
        .expect("no insert can carry the row");
    assert_eq!(
        report.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: MYSQL.keyword()
        }
    );
    assert!(matches!(
        report.downcast_ref::<MySqlWriteError>(),
        Some(MySqlWriteError::Placeholders { columns: 65_536 })
    ));
    let rendered = format!("{report:#}");
    assert!(
        rendered.contains(
            "a MYSQL insert of 65536 columns binds more than the 65535 placeholders one statement \
             accepts"
        ),
        "{rendered}"
    );
}

/// A row above `MAX SIZE` is refused naming the request as the emitter's declared kind measures
/// it, never a spelling of its own.
#[nervix_primitives::test]
async fn an_oversized_row_names_the_insert_by_the_emitter_kind() {
    let mut connector = test_emitter(MySqlConflictAction::None);
    let payload = vec![b'x'; 2048];
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Binary,
            false,
        )])),
        vec![StdArc::new(BinaryArray::from(vec![payload.as_slice()]))],
    )
    .expect("the batch matches its schema");

    let parts = publish_one_carrier(&mut connector, &batch, &["payload".to_string()]).await;

    assert!(parts.delivered.is_empty());
    assert!(parts.infrastructure_error.is_none());
    let [rejected] = parts.rejected.as_slice() else {
        panic!("the one row is refused: {:?}", parts.rejected);
    };
    assert!(
        rejected
            .error
            .message
            .starts_with("MYSQL TABLE insert of one row measures "),
        "{}",
        rejected.error.message
    );
    assert!(
        rejected.error.message.ends_with("above MAX SIZE 1KiB"),
        "{}",
        rejected.error.message
    );
}

/// The measured size is the statement a candidate executes and every value exactly as the
/// binary protocol encodes it, so a scenario's `MAX SIZE` can be written to the byte.
#[test]
fn measures_the_statement_and_the_values_the_protocol_encodes() {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("seq", DataType::Int64, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(Int64Array::from(vec![Some(1), Some(2), Some(3), None])),
            StdArc::new(StringArray::from(vec![
                Some("abc"),
                Some("abc"),
                Some("abc"),
                Some("a longer note"),
            ])),
        ],
    )
    .expect("the mapped batch should build");
    let names = ["seq".to_string(), "note".to_string()];
    let columns = MappedMySqlColumns::<StandardColumn<'_>>::new(&batch, &names)
        .expect("columns should be mapped");
    let members = [0, 1, 2, 3].map(|row| MappedEmitterMember { carrier: 0, row });
    for conflict_action in [
        MySqlConflictAction::None,
        MySqlConflictAction::DoNothing,
        MySqlConflictAction::DoUpdate,
    ] {
        let statement = test_emitter(conflict_action)
            .insert_statement(&names)
            .expect("the insert statement builds");
        let values = BoundValues::bind(std::slice::from_ref(&columns), &members, names.len());
        for range in [0..1, 0..3, 1..4, 3..4] {
            let mut encoded = 0;
            for member in &members[range.clone()] {
                for value in columns.row_values(member.row) {
                    encoded += value.bin_len();
                }
            }
            let sql = statement.sql(range.len());
            let expected = u64::try_from(sql.len()).expect("a test statement fits u64") + encoded;
            assert_eq!(statement.measure(&values, range), expected, "{sql}");
        }
    }
    let statement = test_emitter(MySqlConflictAction::None)
        .insert_statement(&names)
        .expect("the insert statement builds");
    let values = BoundValues::bind(&[columns], &members, names.len());
    assert_eq!(statement.measure(&values, 0..3), 137);
    assert_eq!(statement.measure(&values, 0..2), 117);
}

#[test]
fn a_statement_carries_the_rows_its_placeholders_allow() {
    assert_eq!(
        MultiRowInsert::rows_per_statement(5).map(NonZeroUsize::get),
        Some(13_107)
    );
    assert_eq!(
        MultiRowInsert::rows_per_statement(1).map(NonZeroUsize::get),
        Some(MYSQL_MAX_PLACEHOLDERS)
    );
    assert_eq!(
        MultiRowInsert::rows_per_statement(MYSQL_MAX_PLACEHOLDERS + 1),
        None
    );
    assert_eq!(MultiRowInsert::rows_per_statement(0), None);
}

#[test]
fn an_insert_takes_the_values_of_its_rows_in_order() {
    let schema = StdArc::new(Schema::new(vec![Field::new("seq", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![StdArc::new(Int64Array::from(vec![
            Some(1),
            Some(2),
            Some(3),
        ]))],
    )
    .expect("the mapped batch should build");
    let names = ["seq".to_string()];
    let columns = MappedMySqlColumns::<StandardColumn<'_>>::new(&batch, &names)
        .expect("columns should be mapped");
    let members = [2, 0, 1].map(|row| MappedEmitterMember { carrier: 0, row });
    let mut values = BoundValues::bind(&[columns], &members, names.len());

    assert_eq!(values.take(1..3), vec![Value::Int(1), Value::Int(2)]);
    assert_eq!(values.take(0..1), vec![Value::Int(3)]);
}

#[test]
fn binds_bytes_as_they_are_and_arrays_as_json_text() {
    let pairs = FixedSizeListArray::try_new(
        StdArc::new(Field::new("item", DataType::Int64, false)),
        2,
        StdArc::new(Int64Array::from(vec![1, 10])),
        None,
    )
    .expect("one row of two elements builds");
    let mut blobs = ListBuilder::new(BinaryBuilder::new());
    blobs.values().append_value(b"\x00\xff");
    blobs.append(true);
    let blobs = blobs.finish();
    let mut instants = ListBuilder::new(TimestampNanosecondBuilder::new());
    instants.values().append_value(1_700_000_000_123_456_789);
    instants.append(true);
    let instants = instants.finish();
    let raw = BinaryArray::from(vec![b"\x00\xff".as_slice()]);
    let schema = StdArc::new(Schema::new(vec![
        Field::new("pair", pairs.data_type().clone(), true),
        Field::new("blobs", blobs.data_type().clone(), true),
        Field::new("instants", instants.data_type().clone(), true),
        Field::new("raw", DataType::Binary, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(pairs),
            StdArc::new(blobs),
            StdArc::new(instants),
            StdArc::new(raw),
        ],
    )
    .expect("the mapped batch should build");
    let names = [
        "pair".to_string(),
        "blobs".to_string(),
        "instants".to_string(),
        "raw".to_string(),
    ];

    let columns = MappedMySqlColumns::<StandardColumn<'_>>::new(&batch, &names)
        .expect("columns should be mapped");

    assert_eq!(
        columns.row_values(0),
        vec![
            Value::Bytes(b"[1,10]".to_vec()),
            Value::Bytes(br#"["AP8="]"#.to_vec()),
            Value::Bytes(br#"["2023-11-14T22:13:20.123456789+00:00"]"#.to_vec()),
            Value::Bytes(b"\x00\xff".to_vec()),
        ]
    );
}

/// A pool whose every checkout the port it names refuses.
fn refused_pool() -> MySqlPool {
    let opts = Opts::from_url("mysql://nervix@127.0.0.1:1/nervix")
        .expect("the address is a valid MySQL URL");
    let reader = ClientConfigReader::for_connector::<MySqlDeclarations>(&[]);
    let policy = MySqlPoolPolicy::read(reader).expect("the declared defaults are valid");
    let pool = ConfiguredPool {
        driver: DriverPool::new(opts),
        places: StdArc::new(ClientPlaces::new(std::num::NonZeroU32::MIN)),
        timeout: None,
        checkout: policy.checkout(None),
        tls_files: MySqlTlsFiles::new(client_tls_paths(reader), Executor::default()),
    };
    MySqlPool {
        pool,
        minimum: None,
        maintenance_interval: policy.maintenance_interval(),
    }
}

#[test]
fn mysql_supplies_maintenance_only_for_a_positive_minimum() {
    let zero_minimum = refused_pool();
    assert!(zero_minimum.minimum_maintenance().is_none());

    let positive_minimum = MySqlPool {
        minimum: Some(NonZeroUsize::MIN),
        ..zero_minimum
    };
    assert!(positive_minimum.minimum_maintenance().is_some());
}

fn table_config() -> MySqlTableEmitterConfig {
    MySqlTableEmitterConfig {
        table: events(),
        columns: vec!["seq".to_string()],
        decimals: Vec::new(),
        conflict_action: MySqlConflictAction::None,
        batch: EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(3_u32)
                .expect("three is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        },
    }
}

#[nervix_primitives::test]
async fn an_emitter_whose_host_leased_no_pool_fails_to_open_and_names_the_lease() {
    let opened = <MySqlTableEmitter as nervix_connector::EmitterConnector>::open(
        table_config(),
        nervix_connector_fake::FakeEmitterHost::default().host(),
    )
    .await;
    let error = match opened {
        Ok(_) => panic!("a pooled emitter writes only through the pool its host leased"),
        Err(error) => error,
    };

    // The failure is the host's, not the configuration's, so the host opens the emitter again.
    assert_eq!(
        *error.current_context(),
        EmitterOpenError::Initialize {
            connector: MYSQL.keyword()
        }
    );
    assert_eq!(
        error
            .frames()
            .find_map(|frame| frame.downcast_ref::<nervix_connector::HostServiceError>()),
        Some(&nervix_connector::HostServiceError::PooledClientNotLeased)
    );
}

#[nervix_primitives::test]
async fn an_emitter_checks_out_of_the_pool_its_host_leased_and_publishes_the_wait() {
    let waits = nervix_connector_fake::FakePooledClientWaits::default();
    let lease = PooledClientLease::new(
        nervix_primitives::sync::Arc::new(refused_pool()),
        waits.clone(),
        (),
    );
    let connector = <MySqlTableEmitter as nervix_connector::EmitterConnector>::open(
        table_config(),
        nervix_connector_fake::FakeEmitterHost::default().leasing(lease),
    )
    .await
    .expect("the host leased this connector's pool");

    let error = match connector.connection().await {
        Ok(_) => panic!("a checkout from a port that refuses connections must fail"),
        Err(error) => error,
    };

    assert!(matches!(error.current_context(), MySqlWriteError::Pool));
    assert!(
        error.contains::<mysql_async::Error>(),
        "the driver's error stays beneath the pool's: {error:?}"
    );
    let published = waits.observations();
    assert_eq!(
        (published.begun, published.ended),
        (1, 1),
        "the checkout the pool did not answer at once published one wait and ended it"
    );
    assert_eq!(published.waiting_since, None);
}

/// The driver's pool as its minimum's keeper reads and draws on it: a pool that has opened
/// nothing counts no connection, and a checkout the server refuses names itself above the
/// driver's error.
#[nervix_primitives::test]
async fn a_refused_driver_checkout_is_reported_as_the_keepers_checkout() {
    let opts = Opts::from_url("mysql://nervix@127.0.0.1:1/nervix")
        .expect("the address is a valid MySQL URL");
    let reader = ClientConfigReader::for_connector::<MySqlDeclarations>(&[]);
    let pool = ConfiguredPool {
        driver: DriverPool::new(opts),
        places: StdArc::new(ClientPlaces::new(std::num::NonZeroU32::MIN)),
        timeout: None,
        checkout: MySqlPoolPolicy::read(reader)
            .expect("the declared defaults are valid")
            .checkout(None),
        tls_files: MySqlTlsFiles::new(client_tls_paths(reader), Executor::default()),
    };
    assert_eq!(
        pool.established(),
        0,
        "a pool that has opened nothing has established nothing"
    );

    let Err(report) = pool.check_out().await else {
        panic!("a checkout from a port that refuses connections must fail");
    };

    assert!(
        matches!(report.current_context(), MySqlWriteError::CheckOut),
        "the checkout names its own failure: {report:?}"
    );
    assert!(
        report.contains::<mysql_async::Error>(),
        "the driver's error stays beneath the checkout: {report:?}"
    );
}

/// The table the tests that open no connection write to.
fn events() -> MySqlTableName {
    MySqlTableName::parse("events").expect("the test table name is valid")
}

/// A report whose driver error carries MySQL's answer, error number `code` with `state`,
/// beneath `context`, as a checkout, a validation or a prepare keeps it.
fn answered<C: error_stack::Context>(code: u16, state: &str, context: C) -> Report<C> {
    Report::new(mysql_async::Error::Server(mysql_async::ServerError {
        state: state.to_string(),
        code,
        message: "the server's own text".to_string(),
    }))
    .change_context(context)
}

/// A write's own failure for MySQL's answer to its insert, error number `code` with `state`.
fn insert_answered(code: u16, state: &str) -> Report<MySqlWriteError> {
    Report::new(MySqlWriteError::Server {
        state: state.to_string(),
        code,
    })
}

/// A declared setup refusal fails the write as `misconfigured:`. The host retries with a delay
/// that grows from `BACKOFF` to `MAX` and keeps the server's code for any rows the emitter gives up.
#[test]
fn every_declared_misconfiguration_fails_the_write_as_misconfigured() {
    for (code, state) in [
        (1044, "42000"),
        (1045, "28000"),
        (1049, "42000"),
        (1054, "42S22"),
        (1142, "42000"),
        (1143, "42000"),
        (1146, "42S02"),
        (1364, "HY000"),
        (1471, "HY000"),
        (1862, "HY000"),
        (3105, "HY000"),
        (3118, "HY000"),
    ] {
        let failure = insert_answered(code, state);
        assert!(failure.current_context().refuses_setup(), "{code}");
        assert!(!failure.current_context().is_record_error(), "{code}");
        let report = MySqlWriteError::into_report(failure, &events());
        assert_eq!(
            report.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: MYSQL.keyword()
            },
            "{code}"
        );
        assert_eq!(
            report.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new(format!("{code} ({state})")).as_ref()
        );
    }
}

/// A lost or refused connection, a lock wait that timed out and a deadlock leave the rows for
/// the ordinary retry schedule, and so does an answer the emitter declares nothing for.
#[test]
fn transient_answers_leave_the_rows_for_the_ordinary_retry() {
    for (code, state) in [
        (1040, "08004"),
        (1053, "08S01"),
        (1205, "HY000"),
        (1213, "40001"),
        (1290, "HY000"),
    ] {
        let failure = insert_answered(code, state);
        assert!(!failure.current_context().refuses_setup(), "{code}");
        assert!(!failure.current_context().is_record_error(), "{code}");
        let report = MySqlWriteError::into_report(failure, &events());
        assert_eq!(
            report.current_context(),
            &EmitterWriteError::Publish {
                connector: MYSQL.keyword()
            },
            "{code}"
        );
    }
}

/// An insert MySQL answers that its table, or the database of its two-part name, does not exist
/// keeps the table beneath the misconfigured write, which the host reports by its name; a
/// missing column is named by the check that follows, not by the write.
#[test]
fn an_insert_answered_that_its_table_is_gone_keeps_the_table_beneath() {
    for (code, state) in [(1146, "42S02"), (1049, "42000")] {
        let report = MySqlWriteError::into_report(insert_answered(code, state), &events());
        assert_eq!(
            report.downcast_ref::<MissingExternalEntity>(),
            Some(&MissingExternalEntity {
                kind: TABLE,
                name: "events".to_string(),
            }),
            "{code}"
        );
    }
    let column = MySqlWriteError::into_report(insert_answered(1054, "42S22"), &events());
    assert_eq!(column.downcast_ref::<MissingExternalEntity>(), None);
}

/// A connection the server refused as the client is configured fails the write as a
/// misconfiguration and is described by the server's answer, which stays its code.
#[test]
fn a_checkout_the_server_refused_is_misconfigured_and_described_by_the_answer() {
    let failure = answered(1045, "28000", MySqlWriteError::CheckOut)
        .change_context(EmitterWriteError::NotInitialized {
            connector: MYSQL.keyword(),
        })
        .change_context(MySqlWriteError::Pool);
    let report = MySqlWriteError::into_report(failure, &events());
    assert_eq!(
        report.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: MYSQL.keyword()
        }
    );
    assert_eq!(
        report.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("1045 (28000)").as_ref()
    );
    let described = report.frames().find_map(|frame| match frame.kind() {
        error_stack::FrameKind::Attachment(error_stack::AttachmentKind::Printable(text)) => {
            Some(text.to_string())
        }
        error_stack::FrameKind::Context(_) | error_stack::FrameKind::Attachment(_) => None,
    });
    assert_eq!(
        described.as_deref(),
        Some("MYSQL refused the connection with error 1045 (28000)")
    );
    assert_eq!(
        report.downcast_ref::<MissingExternalEntity>(),
        None,
        "a refused login says nothing about the table"
    );
}

/// A pool whose first connection the server refused as the client is configured fails to open
/// as a misconfiguration, described by the server's answer; any other failure leaves it to
/// initialize again.
#[test]
fn a_validation_the_server_refused_as_configured_fails_the_open_as_misconfigured() {
    let refused = MySqlPool::open_failure(answered(1045, "28000", MySqlWriteError::CheckOut));
    assert_eq!(
        refused.current_context(),
        &EmitterOpenError::DestinationMisconfigured {
            connector: MYSQL.keyword()
        }
    );
    assert_eq!(
        refused.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("1045 (28000)").as_ref()
    );
    assert!(
        format!("{refused:?}").contains("MYSQL refused the connection with error 1045 (28000)")
    );

    for failure in [
        answered(1040, "08004", MySqlWriteError::CheckOut),
        Report::new(mysql_async::Error::Driver(
            mysql_async::DriverError::ConnectionClosed,
        ))
        .change_context(MySqlWriteError::Validate),
    ] {
        assert_eq!(
            MySqlPool::open_failure(failure).current_context(),
            &EmitterOpenError::Initialize {
                connector: MYSQL.keyword()
            }
        );
    }
}

/// A report whose driver failed with `failure` beneath `context`, as a checkout or the pool's
/// first validation keeps it.
fn driver_failed<C: error_stack::Context>(
    failure: mysql_async::DriverError,
    context: C,
) -> Report<C> {
    Report::new(mysql_async::Error::Driver(failure)).change_context(context)
}

/// The first description `report` carries, which is how the host shows a failure.
fn first_description<C>(report: &Report<C>) -> Option<String> {
    report.frames().find_map(|frame| match frame.kind() {
        error_stack::FrameKind::Attachment(error_stack::AttachmentKind::Printable(text)) => {
            Some(text.to_string())
        }
        error_stack::FrameKind::Context(_) | error_stack::FrameKind::Attachment(_) => None,
    })
}

/// A login the driver cannot complete because MySQL asked for an authentication method the client
/// does not use, one for each way the driver refuses it.
#[derive(Debug, Clone, Copy)]
enum UnusableMethod {
    Unsupported,
    Cleartext,
    OldPassword,
}

impl UnusableMethod {
    const ALL: [Self; 3] = [Self::Unsupported, Self::Cleartext, Self::OldPassword];

    /// The driver's failure for this login.
    fn failure(self) -> mysql_async::DriverError {
        match self {
            Self::Unsupported => mysql_async::DriverError::UnknownAuthPlugin {
                name: "sha256_password".to_string(),
            },
            Self::Cleartext => mysql_async::DriverError::CleartextPluginDisabled,
            Self::OldPassword => mysql_async::DriverError::MysqlOldPasswordDisabled,
        }
    }

    /// How the emitter describes a connection that could not log in for this reason.
    fn described(self) -> &'static str {
        match self {
            Self::Unsupported => {
                "MYSQL asked the client to log in with 'sha256_password', which it cannot use"
            }
            Self::Cleartext => {
                "MYSQL asked the client to log in with 'mysql_clear_password', which its address \
                 does not enable"
            }
            Self::OldPassword => {
                "MYSQL asked the client to log in with 'mysql_old_password', which its address \
                 does not enable"
            }
        }
    }
}

/// A login the driver cannot complete, because MySQL asked for an authentication method the
/// client does not use, is refused as the client is configured wherever a connection logs in: the
/// pool's first connection fails to open and a checkout fails its write, both described by the
/// method and without a code, since MySQL answered nothing. Any other failure of the driver stays
/// transient.
#[test]
fn a_login_the_driver_cannot_complete_is_refused_as_configured() {
    for unusable in UnusableMethod::ALL {
        let unopened =
            MySqlPool::open_failure(driver_failed(unusable.failure(), MySqlWriteError::CheckOut));
        assert_eq!(
            unopened.current_context(),
            &EmitterOpenError::DestinationMisconfigured {
                connector: MYSQL.keyword()
            },
            "{unusable:?}"
        );
        assert_eq!(
            first_description(&unopened).as_deref(),
            Some(unusable.described())
        );
        assert_eq!(unopened.downcast_ref::<ExternalErrorCode>(), None);

        let unwritten = MySqlWriteError::into_report(
            driver_failed(unusable.failure(), MySqlWriteError::CheckOut),
            &events(),
        );
        assert_eq!(
            unwritten.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: MYSQL.keyword()
            },
            "{unusable:?}"
        );
        assert_eq!(
            first_description(&unwritten).as_deref(),
            Some(unusable.described())
        );
        assert_eq!(unwritten.downcast_ref::<ExternalErrorCode>(), None);
    }

    let closed = MySqlWriteError::into_report(
        driver_failed(
            mysql_async::DriverError::ConnectionClosed,
            MySqlWriteError::CheckOut,
        ),
        &events(),
    );
    assert_eq!(
        closed.current_context(),
        &EmitterWriteError::Publish {
            connector: MYSQL.keyword()
        }
    );
    assert_eq!(first_description(&closed), None);
}

/// What MySQL's refusal to prepare the emitter's insert says about the table: the table, or the
/// database of its two-part name, is missing; a missing column needs the table's columns; a
/// missing privilege refuses the client; a table that cannot take the insert is ruled out; and
/// anything else, an answer or not, decides nothing.
#[test]
fn a_refused_prepare_decides_what_its_answer_says_about_the_table() {
    let emitter = test_emitter(MySqlConflictAction::None);
    let name = emitter.table.as_str().to_string();
    let decided = |failure: Report<MySqlLookupError>| -> EntityVerificationError {
        match emitter.prepared_insert_refusal(failure) {
            PreparationRefusal::Decided(report) => report.current_context().clone(),
            PreparationRefusal::MissingColumn(_) => {
                panic!("the answer names no missing column")
            }
        }
    };
    for (code, state) in [(1146, "42S02"), (1049, "42000")] {
        assert_eq!(
            decided(answered(code, state, MySqlLookupError::Prepare)),
            EntityVerificationError::Missing(MissingExternalEntity {
                kind: TABLE,
                name: name.clone(),
            }),
            "{code}"
        );
    }
    for (code, state) in [(1142, "42000"), (1143, "42000"), (1044, "42000")] {
        assert_eq!(
            decided(answered(code, state, MySqlLookupError::Prepare)),
            EntityVerificationError::Refused {
                kind: TABLE,
                name: name.clone(),
            },
            "{code}"
        );
    }
    for (code, state) in [(3105, "HY000"), (1471, "HY000")] {
        assert_eq!(
            decided(answered(code, state, MySqlLookupError::Prepare)),
            EntityVerificationError::Incompatible {
                kind: TABLE,
                name: name.clone(),
            },
            "{code}"
        );
    }
    let undecided = EntityVerificationError::Unavailable {
        kind: TABLE,
        name: name.clone(),
    };
    assert_eq!(
        decided(answered(1205, "HY000", MySqlLookupError::Prepare)),
        undecided
    );
    assert_eq!(
        decided(
            Report::new(mysql_async::Error::Driver(
                mysql_async::DriverError::ConnectionClosed
            ))
            .change_context(MySqlLookupError::Prepare)
        ),
        undecided
    );
    assert!(matches!(
        emitter.prepared_insert_refusal(answered(1054, "42S22", MySqlLookupError::Prepare)),
        PreparationRefusal::MissingColumn(_)
    ));
}

/// The first mapped column the table's columns do not name, compared regardless of case as
/// MySQL compares column names, is the one the check reports, within its table.
#[test]
fn the_first_mapped_column_the_table_lacks_is_named_within_its_table() {
    let mut emitter = test_emitter(MySqlConflictAction::None);
    emitter.table = events();
    emitter.columns = vec!["Seq".to_string(), "action".to_string(), "note".to_string()];
    assert_eq!(
        emitter.first_missing_column(vec!["seq".to_string(), "NOTE".to_string()]),
        Some(MissingExternalEntity {
            kind: COLUMN,
            name: "events.action".to_string(),
        })
    );
    assert_eq!(
        emitter.first_missing_column(vec![
            "SEQ".to_string(),
            "Action".to_string(),
            "note".to_string()
        ]),
        None
    );
}

/// An emitter checks its table before it first writes, and a check it cannot run keeps it
/// unverified, so the host keeps it from writing until a check succeeds.
#[nervix_primitives::test]
async fn a_fresh_emitter_checks_its_table_before_it_writes() {
    let mut emitter = test_emitter(MySqlConflictAction::None);
    emitter.verified = false;
    assert!(emitter.needs_resume());
    let check = emitter
        .verify_entity()
        .expect("an unverified emitter checks its table");
    let Err(failure) = check.await else {
        panic!("a pool that hands no connection over decides nothing about the table");
    };
    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Unavailable {
            kind: TABLE,
            name: emitter.table.as_str().to_string(),
        }
    );
    assert!(emitter.needs_resume(), "a failed check verifies nothing");
}

/// A checkout the server refused as the client is configured refuses the check, so the host
/// shows the emitter as misconfigured until the client can log in.
#[nervix_primitives::test]
async fn a_checkout_refused_as_configured_refuses_the_check() {
    struct RefusedLogin;

    #[async_trait]
    impl ConnectionCheckout for RefusedLogin {
        async fn connection(&self) -> EmitterWriteResult<MySqlConnection> {
            Err(
                answered(1045, "28000", MySqlWriteError::CheckOut).change_context(
                    EmitterWriteError::NotInitialized {
                        connector: MYSQL.keyword(),
                    },
                ),
            )
        }
    }

    let mut emitter = test_emitter(MySqlConflictAction::None);
    emitter.connections = Box::new(RefusedLogin);
    emitter.verified = false;
    let check = emitter
        .verify_entity()
        .expect("an unverified emitter checks its table");
    let Err(failure) = check.await else {
        panic!("a refused login cannot verify the table");
    };
    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Refused {
            kind: TABLE,
            name: emitter.table.as_str().to_string(),
        }
    );
    assert_eq!(
        failure.current_context().outcome(),
        ConnectorOutcome::Misconfiguration
    );
}

/// A checkout whose connection the driver could not log in, with the authentication method MySQL
/// asked for, refuses the check of the table as a login MySQL refused does.
#[nervix_primitives::test]
async fn a_checkout_the_driver_cannot_log_in_refuses_the_check() {
    struct UnusableLogin;

    #[async_trait]
    impl ConnectionCheckout for UnusableLogin {
        async fn connection(&self) -> EmitterWriteResult<MySqlConnection> {
            Err(driver_failed(
                UnusableMethod::Unsupported.failure(),
                MySqlWriteError::CheckOut,
            )
            .change_context(EmitterWriteError::NotInitialized {
                connector: MYSQL.keyword(),
            }))
        }
    }

    let mut emitter = test_emitter(MySqlConflictAction::None);
    emitter.connections = Box::new(UnusableLogin);
    emitter.verified = false;
    let check = emitter
        .verify_entity()
        .expect("an unverified emitter checks its table");
    let Err(failure) = check.await else {
        panic!("a login the driver cannot complete cannot verify the table");
    };
    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Refused {
            kind: TABLE,
            name: emitter.table.as_str().to_string(),
        }
    );
}

/// A verified emitter prepares nothing again after a transient failure, and checks its table
/// again after an insert MySQL refused because the setup is wrong.
#[test]
fn an_insert_refused_for_its_setup_makes_the_emitter_check_again() {
    let mut emitter = test_emitter(MySqlConflictAction::None);
    assert!(!emitter.needs_resume());
    assert!(emitter.verify_entity().is_none());

    let retried = emitter.failed_insert(insert_answered(1205, "HY000"));
    assert_eq!(
        retried.current_context(),
        &EmitterWriteError::Publish {
            connector: MYSQL.keyword()
        }
    );
    assert!(
        !emitter.needs_resume(),
        "a lock wait says nothing about the setup"
    );

    let refused = emitter.failed_insert(insert_answered(1146, "42S02"));
    assert_eq!(
        refused.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: MYSQL.keyword()
        }
    );
    assert!(emitter.needs_resume(), "a missing table is checked again");
    assert!(emitter.verify_entity().is_some());
}

/// The characters a SQLSTATE is written with.
const SQLSTATE_CHARACTERS: &[u8; 36] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";

/// A generated answer: an error number, a whole SQLSTATE of its own, and the last three
/// characters of a SQLSTATE within each declared class.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAnswer {
    code: u16,
    state: [u8; 5],
    rest: [u8; 3],
}

impl GeneratedAnswer {
    /// `bytes` as SQLSTATE characters.
    fn characters(bytes: &[u8]) -> String {
        let mut characters = String::with_capacity(bytes.len());
        for byte in bytes {
            let index = usize::from(*byte) % SQLSTATE_CHARACTERS.len();
            characters.push(char::from(SQLSTATE_CHARACTERS[index]));
        }
        characters
    }
}

/// One answer the property sends through a failed insert, and the outcome it must reach.
struct Answered {
    code: u16,
    state: String,
    outcome: ConnectorOutcome,
}

/// The outcome the declaration gives an answer: by its error number where a row names it, by
/// its SQLSTATE's class otherwise, and transient where neither is named.
fn declared_outcome(code: u16, state: &str) -> ConnectorOutcome {
    let number = ExternalResponseCode::Number(u32::from(code));
    if let Some(outcome) = MYSQL_SERVER_ERROR_CODES.outcome_of(number) {
        return outcome;
    }
    match MYSQL_SERVER_ERROR_CODES.outcome_of(ExternalResponseCode::Code(state)) {
        Some(outcome) => outcome,
        None => ConnectorOutcome::Transient,
    }
}

/// Every error number and SQLSTATE class the emitter's table names, and any other answer,
/// reach the outcome the table declares for them, by the number first and the class after,
/// transient where neither is named, through the emitter's own handling of a failed insert:
/// only a refused row is isolated, only a refused setup fails the write as a misconfiguration
/// and makes the emitter check its table again, and the write keeps the answer as its external
/// code. No row of the table is hidden behind an earlier one.
#[test]
fn bolero_every_mysql_answer_reaches_its_declared_outcome_through_a_failed_insert() {
    let declared = MYSQL_SERVER_ERROR_CODES.outcomes;
    let table = events();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<GeneratedAnswer>()
        .for_each(|generated| {
            let state = GeneratedAnswer::characters(&generated.state);
            let rest = GeneratedAnswer::characters(&generated.rest);
            let mut answers = Vec::with_capacity(declared.len() + 1);
            for (index, rule) in declared.iter().enumerate() {
                let earlier = &declared[..index];
                let answer = match rule.answer {
                    ExternalResponseCode::Number(number) => {
                        let code =
                            u16::try_from(number).expect("MySQL error numbers are two-byte values");
                        assert_eq!(
                            nervix_models::ExternalOutcomeDeclaration::outcome_of(
                                earlier,
                                ExternalResponseCode::Number(number),
                            ),
                            None,
                            "{number}: a row before it names it"
                        );
                        Answered {
                            code,
                            state: state.clone(),
                            outcome: rule.outcome,
                        }
                    }
                    ExternalResponseCode::Class(class) => {
                        let class_state = format!("{class}{rest}");
                        assert_eq!(
                            nervix_models::ExternalOutcomeDeclaration::outcome_of(
                                earlier,
                                ExternalResponseCode::Code(&class_state),
                            ),
                            None,
                            "{class_state}: a row before class {class} names it"
                        );
                        // A number the table names decides before the class.
                        let outcome = declared_outcome(generated.code, &class_state);
                        Answered {
                            code: generated.code,
                            state: class_state,
                            outcome,
                        }
                    }
                    other => panic!("MySQL answers with a number and a SQLSTATE, never {other}"),
                };
                answers.push(answer);
            }
            answers.push(Answered {
                code: generated.code,
                state: state.clone(),
                outcome: declared_outcome(generated.code, &state),
            });
            for Answered {
                code,
                state,
                outcome,
            } in answers
            {
                let failure = MySqlWriteError::Server {
                    state: state.clone(),
                    code,
                };
                assert_eq!(
                    failure.is_record_error(),
                    outcome == ConnectorOutcome::RecordRejection,
                    "{code} ({state})"
                );
                assert_eq!(
                    failure.refuses_setup(),
                    outcome == ConnectorOutcome::Misconfiguration,
                    "{code} ({state})"
                );
                let published = MySqlWriteError::into_report(Report::new(failure), &table);
                let failed = match outcome {
                    ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                        connector: MYSQL.keyword(),
                    },
                    ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                        EmitterWriteError::Publish {
                            connector: MYSQL.keyword(),
                        }
                    }
                };
                assert_eq!(published.current_context(), &failed, "{code} ({state})");
                assert_eq!(
                    published.downcast_ref::<ExternalErrorCode>(),
                    ExternalErrorCode::new(format!("{code} ({state})")).as_ref(),
                    "{code} ({state})"
                );
            }
        });
}
