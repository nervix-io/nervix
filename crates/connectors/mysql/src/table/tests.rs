//! Outside the layer order: the MySQL table emitter's own tests, through its production owner.
//!
//! - **Owns.** The table emitter's unit tests and Bolero properties: insert statements, bound
//!   values and their measure, server-error classification, and its pool's open and checkouts.
//! - **Depends on.** The table module it tests, the fake emitter host and Arrow test batches.
//! - **Must not know.** A running MySQL server: a test that dials one dials a port that refuses it.

use arrow_array::builder::{BinaryBuilder, ListBuilder};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use nervix_primitives::sync::StdArc;

use super::*;

#[test]
fn invalid_insert_clause_keeps_its_typed_cause_at_the_host_boundary() {
    let failure = MySqlTableEmitter::conflict_clause(&[], MySqlConflictAction::DoUpdate)
        .expect_err("an update needs mapped values");
    let report = MySqlWriteError::into_report(failure);
    assert!(report.contains::<MySqlWriteError>());
}

#[test]
fn a_driver_failure_names_its_cause_once() {
    let failure = mysql_async::Error::Driver(mysql_async::DriverError::PoolDisconnected);
    let cause = failure.to_string();
    let report = MySqlWriteError::report_execute(failure);
    let rendered = format!("{report:#}");

    assert!(
        rendered.starts_with(&format!("MySQL insert failed: {cause}")),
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
    let report = MySqlWriteError::into_report(report);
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
    let retried = MySqlWriteError::into_report(MySqlWriteError::report_execute(
        mysql_async::Error::Server(mysql_async::ServerError {
            state: "40001".to_string(),
            code: 1213,
            message: "Deadlock found".to_string(),
        }),
    ));
    assert_eq!(
        retried.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("1213 (40001)").as_ref()
    );

    let unanswered = MySqlWriteError::into_report(Report::new(MySqlWriteError::Deadline));
    assert_eq!(unanswered.downcast_ref::<ExternalErrorCode>(), None);
}

#[test]
fn classifies_only_definitive_mysql_server_errors_as_record_errors() {
    for state in ["22001", "22003", "22007", "23000"] {
        assert!(
            is_record_server_error(state, 0),
            "{state} should be a definitive record error"
        );
    }
    assert!(is_record_server_error("08S01", 1153));
    assert!(
        is_record_server_error("HY000", 3819),
        "a violated CHECK constraint names the rows of one insert even under HY000"
    );
    assert!(
        is_record_server_error("HY000", 1366),
        "invalid string values are definitive record errors even when MySQL reports HY000"
    );
    for state in ["08S01", "40001", "42S02", "HY000"] {
        assert!(
            !is_record_server_error(state, 0),
            "{state} requires infrastructure retry"
        );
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
                Some(1_700_000_000_123_456_789),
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

    let columns = MappedMySqlColumns::new(&batch, &names).expect("columns should be mapped");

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
            Value::Bytes(b"2023-11-14T22:13:20.123456789+00:00".to_vec()),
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
    use nervix_models::{MySqlValueEncoding, ParseAsType};

    struct BindingCase {
        ty: ParseAsType,
        array: ArrayRef,
        expected: Value,
        encoding: MySqlValueEncoding,
    }
    macro_rules! binding {
        ($ty:ident, $array:ident, $value:expr, $expected:expr, $encoding:ident) => {
            BindingCase {
                ty: ParseAsType::$ty,
                array: StdArc::new($array::from(vec![$value])),
                expected: $expected,
                encoding: MySqlValueEncoding::$encoding,
            }
        };
    }
    let cases = [
        binding!(Bool, BooleanArray, true, Value::Int(1), BooleanInteger),
        binding!(U8, UInt8Array, u8::MAX, Value::Int(255), SignedInteger),
        binding!(I8, Int8Array, i8::MIN, Value::Int(-128), SignedInteger),
        binding!(
            U16,
            UInt16Array,
            u16::MAX,
            Value::Int(65_535),
            SignedInteger
        ),
        binding!(
            I16,
            Int16Array,
            i16::MIN,
            Value::Int(-32_768),
            SignedInteger
        ),
        binding!(
            U32,
            UInt32Array,
            u32::MAX,
            Value::Int(4_294_967_295),
            SignedInteger
        ),
        binding!(
            I32,
            Int32Array,
            i32::MIN,
            Value::Int(-2_147_483_648),
            SignedInteger
        ),
        binding!(
            I64,
            Int64Array,
            i64::MIN,
            Value::Int(i64::MIN),
            SignedInteger
        ),
        binding!(U64, UInt64Array, 7_u64, Value::Int(7), UnsignedInteger),
        binding!(
            U64,
            UInt64Array,
            u64::MAX,
            Value::UInt(u64::MAX),
            UnsignedInteger
        ),
        binding!(
            F32,
            Float32Array,
            f32::MAX,
            Value::Double(f64::from(f32::MAX)),
            Double
        ),
        binding!(F64, Float64Array, f64::NAN, Value::Double(f64::NAN), Double),
        binding!(
            String,
            StringArray,
            "é",
            Value::Bytes("é".as_bytes().to_vec()),
            Utf8Bytes
        ),
        binding!(
            Bytes,
            BinaryArray,
            b"\x00\xff".as_slice(),
            Value::Bytes(vec![0, 255]),
            Bytes
        ),
        binding!(
            Datetime,
            TimestampNanosecondArray,
            0_i64,
            Value::Bytes(b"1970-01-01T00:00:00+00:00".to_vec()),
            TimestampBytes
        ),
        binding!(I64, Int64Array, None::<i64>, Value::NULL, SignedInteger),
    ];
    for case in cases {
        assert_eq!(
            MySqlValueEncoding::for_type(&case.ty),
            case.encoding,
            "{}",
            case.ty
        );
        let column = MappedMySqlColumn::new(&case.array).expect("the declared scalar binds");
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
    ] {
        assert_eq!(
            MySqlValueEncoding::for_type(&ty),
            MySqlValueEncoding::JsonText
        );
    }
}
/// Stands in for the pool where a test never opens a connection.
struct NoConnections;

#[async_trait]
impl ConnectionCheckout for NoConnections {
    async fn connection(&self) -> EmitterWriteResult<MySqlConnection> {
        Err(
            Report::new(EmitterWriteError::NotInitialized { connector: MYSQL })
                .attach_printable("pool-acquire-detail"),
        )
    }
}

fn test_emitter(conflict_action: MySqlConflictAction) -> MySqlTableEmitter {
    MySqlTableEmitter {
        host: nervix_connector_fake::FakeEmitterHost::default().host(),
        connections: Box::new(NoConnections),
        table: MySqlTableName::parse("limit_a_t0192a1b2c3d4e5f60718293a4b5c6d7e")
            .expect("the test table name is valid"),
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
            for _ in 0..rows {
                let length = usize::try_from(arbitrary.entropy().boundary_biased(0..=300))
                    .assured("a generated payload has at most 300 bytes");
                let number = arbitrary.entropy().any_u64();
                let text = arbitrary.entropy().pick(["a", "é", "'", "`", "\0"]);
                let octet = arbitrary.entropy().byte();
                if arbitrary.entropy().flag() {
                    numbers.push(None);
                    strings.push(None);
                    octets.push(None);
                } else {
                    numbers.push(Some(number));
                    strings.push(Some(text.repeat(length)));
                    octets.push(Some(vec![octet; length]));
                }
            }
            let names = [
                "key.with.dot".to_string(),
                "tick`column".to_string(),
                "octets".to_string(),
            ];
            let schema = StdArc::new(Schema::new(vec![
                Field::new("id", DataType::UInt64, true),
                Field::new("text", DataType::Utf8, true),
                Field::new("data", DataType::Binary, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    StdArc::new(UInt64Array::from(numbers)),
                    StdArc::new(StringArray::from(strings)),
                    StdArc::new(BinaryArray::from_iter(octets)),
                ],
            )
            .assured("the generated columns have the same bounded row count");
            let columns = MappedMySqlColumns::new(&batch, &names)
                .assured("the declared integer, string and byte columns are supported");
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
                .assured("a declared table and three columns form an insert");
            let values = BoundValues::bind(&[columns], &members, names.len());
            for start in 0..rows {
                let first_end = start
                    .checked_add(1)
                    .assured("at most eight rows are generated");
                for end in first_end..=rows {
                    let begin = start
                        .checked_mul(names.len())
                        .assured("eight rows of three parameters fit usize");
                    let finish = end
                        .checked_mul(names.len())
                        .assured("eight rows of three parameters fit usize");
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
    let report = MySqlWriteError::into_report(error);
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
    let columns = MappedMySqlColumns::new(&batch, &names).expect("columns should be mapped");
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
    let columns = MappedMySqlColumns::new(&batch, &names).expect("columns should be mapped");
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
    let raw = BinaryArray::from(vec![b"\x00\xff".as_slice()]);
    let schema = StdArc::new(Schema::new(vec![
        Field::new("pair", pairs.data_type().clone(), true),
        Field::new("blobs", blobs.data_type().clone(), true),
        Field::new("raw", DataType::Binary, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![StdArc::new(pairs), StdArc::new(blobs), StdArc::new(raw)],
    )
    .expect("the mapped batch should build");
    let names = ["pair".to_string(), "blobs".to_string(), "raw".to_string()];

    let columns = MappedMySqlColumns::new(&batch, &names).expect("columns should be mapped");

    assert_eq!(
        columns.row_values(0),
        vec![
            Value::Bytes(b"[1,10]".to_vec()),
            Value::Bytes(br#"["AP8="]"#.to_vec()),
            Value::Bytes(b"\x00\xff".to_vec()),
        ]
    );
}

/// A pool whose every checkout the port it names refuses.
fn refused_pool() -> MySqlPool {
    let opts = Opts::from_url("mysql://nervix@127.0.0.1:1/nervix")
        .expect("the address is a valid MySQL URL");
    let policy = MySqlPoolPolicy::read(&[]).expect("the declared defaults are valid");
    let pool = ConfiguredPool {
        driver: DriverPool::new(opts),
        timeout: None,
        checkout: policy.checkout(None),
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
        table: MySqlTableName::parse("events").expect("the test table name is valid"),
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
        EmitterOpenError::Initialize { connector: MYSQL }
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
    let pool = ConfiguredPool {
        driver: DriverPool::new(opts),
        timeout: None,
        checkout: MySqlPoolPolicy::read(&[])
            .expect("the declared defaults are valid")
            .checkout(None),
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
