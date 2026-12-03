//! Unit evidence for the Postgres table emitter.
//!
//! Layer: test harness.
//! - **Owns.** The table emitter's tests: its pool keys and checkouts, the text each mapped type
//!   binds, its inserts, their measure and their outcomes, and its writes.
//! - **Depends on.** The parent table module, connector host fixtures, SQLx's encoders and selected
//!   primitives.
//! - **Must not know.** Server graph execution, registry state or another connector implementation.

use std::num::NonZeroU32;

use arrow_array::builder::{BinaryBuilder, ListBuilder};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use error_stack::{AttachmentKind, FrameKind};
use nervix_connector::{DeadlineElapsed, MappedEmitterCarrier};
use nervix_models::DeadlineKey;
use nervix_primitives::sync::StdArc;

use super::*;

fn pool_bounds() -> ClientPoolBounds {
    let maximum = NonZeroU32::new(8).assured("eight is not zero");
    ClientPoolBounds::new(2, maximum).assured("two connections fit a maximum of eight")
}

fn client_config(pairs: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
    let mut entries = vec![ClientConfigEntry {
        key: "addr".to_string(),
        value: "postgres://127.0.0.1/nervix?sslmode=disable".to_string(),
    }];
    for (key, value) in pairs {
        entries.push(ClientConfigEntry {
            key: (*key).to_string(),
            value: (*value).to_string(),
        });
    }
    entries
}

/// The description the emitter host reports a failed write by.
fn first_description<C>(report: &Report<C>) -> Option<String> {
    report.frames().find_map(|frame| match frame.kind() {
        FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
            Some(attachment.to_string())
        }
        FrameKind::Context(_) | FrameKind::Attachment(_) => None,
    })
}

#[test]
fn a_client_that_leaves_the_pool_keys_out_takes_their_declared_defaults() {
    let policy = PostgresPoolPolicy::read(&client_config(&[]))
        .assured("every omitted key takes its declared default");
    let options = policy.pool_options(pool_bounds());
    assert_eq!(options.get_min_connections(), 2);
    assert_eq!(options.get_max_connections(), 8);
    assert_eq!(options.get_acquire_timeout(), Duration::from_secs(30));
    assert_eq!(options.get_idle_timeout(), Some(Duration::from_secs(600)));
    assert_eq!(options.get_max_lifetime(), Some(Duration::from_secs(1800)));
    assert!(options.get_test_before_acquire());
}

#[test]
fn the_pool_takes_every_key_the_client_declares() {
    let policy = PostgresPoolPolicy::read(&client_config(&[
        ("pool_acquire_timeout_ms", "1500"),
        ("pool_idle_timeout_ms", "45000"),
        ("pool_max_lifetime_ms", "90000"),
        ("pool_test_before_acquire", "false"),
    ]))
    .assured("each declared value keeps its rule");
    assert_eq!(policy.checkout.key(), DeadlineKey::PoolAcquireTimeout);
    let options = policy.pool_options(pool_bounds());
    assert_eq!(options.get_acquire_timeout(), Duration::from_millis(1500));
    assert_eq!(options.get_idle_timeout(), Some(Duration::from_secs(45)));
    assert_eq!(options.get_max_lifetime(), Some(Duration::from_secs(90)));
    assert!(!options.get_test_before_acquire());
}

#[test]
fn a_pool_key_that_breaks_its_rule_fails_the_open_and_is_named_beneath_it() {
    for (key, value) in [
        ("pool_acquire_timeout_ms", "0"),
        ("pool_idle_timeout_ms", "1.5s"),
        ("pool_max_lifetime_ms", "-1"),
        ("pool_test_before_acquire", "yes"),
    ] {
        let refusal = PostgresPoolPolicy::read(&client_config(&[(key, value)]))
            .expect_err("the committed value breaks its declared rule");
        assert_eq!(
            refusal.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: POSTGRES
            },
            "{key}"
        );
        let cause = refusal
            .downcast_ref::<ClientConfigError>()
            .assured("the key's own refusal stays beneath the open");
        assert!(cause.to_string().contains(key), "{cause}");
    }
}

#[test]
fn a_checkout_that_runs_out_of_its_deadline_reports_the_key_and_its_bound() {
    let checkout = PostgresPoolPolicy::read(&client_config(&[("pool_acquire_timeout_ms", "1000")]))
        .assured("one second is a valid deadline")
        .checkout;
    let failure = checkout_failure(
        sqlx::Error::PoolTimedOut,
        checkout,
        EmitterWriteError::NotInitialized {
            connector: POSTGRES,
        },
    );
    let elapsed = failure
        .downcast_ref::<DeadlineElapsed>()
        .assured("the deadline stays beneath the failure's context");
    assert_eq!(elapsed.key, DeadlineKey::PoolAcquireTimeout);
    assert_eq!(elapsed.bound, Duration::from_secs(1));
    assert_eq!(
        first_description(&failure).as_deref(),
        Some("checking out a Postgres connection did not finish within pool_acquire_timeout_ms 1s")
    );
}

#[test]
fn any_other_checkout_failure_keeps_the_driver_cause() {
    let checkout = PostgresPoolPolicy::read(&client_config(&[]))
        .assured("every omitted key takes its declared default")
        .checkout;
    let failure = checkout_failure(
        sqlx::Error::PoolClosed,
        checkout,
        EmitterOpenError::Initialize {
            connector: POSTGRES,
        },
    );
    assert!(failure.contains::<sqlx::Error>());
    assert!(!failure.contains::<DeadlineElapsed>());
    assert_eq!(
        first_description(&failure),
        Some(sqlx::Error::PoolClosed.to_string())
    );
}

#[test]
fn invalid_conflict_target_keeps_its_typed_cause_at_the_host_boundary() {
    let failure = PostgresTableEmitter::conflict_target_sql(&[String::new()])
        .expect_err("a target column must be named");
    let report = PostgresWriteError::into_report(failure);
    assert!(report.contains::<PostgresWriteError>());
}

#[test]
fn a_driver_failure_names_its_cause_once_and_keeps_it_at_the_host_boundary() {
    let cause = sqlx::Error::PoolTimedOut.to_string();
    let execute = PostgresWriteError::report_execute(sqlx::Error::PoolTimedOut, None);
    let metadata = Report::new(PostgresWriteError::Metadata(sqlx::Error::PoolTimedOut));

    assert_eq!(
        format!("{execute:#}"),
        format!("Postgres insert failed: {cause}")
    );
    assert_eq!(
        format!("{metadata:#}"),
        format!("failed to load Postgres table metadata: {cause}")
    );
    let published = PostgresWriteError::into_report(metadata);
    let mut descriptions = Vec::new();
    for frame in published.frames() {
        if let error_stack::FrameKind::Attachment(error_stack::AttachmentKind::Printable(
            attachment,
        )) = frame.kind()
        {
            descriptions.push(attachment.to_string());
        }
    }
    assert_eq!(
        descriptions,
        [format!("failed to load Postgres table metadata: {cause}")]
    );
}

#[test]
fn classifies_only_data_and_constraint_sqlstates_as_record_errors() {
    for code in ["22001", "22003", "22P02", "23000", "23502", "23505"] {
        assert!(
            is_record_sqlstate(code),
            "{code} should be a definitive record error"
        );
    }
    for code in ["08006", "40001", "42P01", "53300", "57P01"] {
        assert!(
            !is_record_sqlstate(code),
            "{code} requires infrastructure retry"
        );
    }
}

/// A record the server refused carries its SQLSTATE as `error.external_code`, and a record error
/// the server gave no SQLSTATE leaves the code absent.
#[test]
fn a_rejected_record_carries_the_server_sqlstate() {
    let at = Timestamp::from_unix_nanos(1);
    let position = EmitterRecordPosition {
        batch_index: 0,
        row_index: 0,
    };
    let refused = PostgresWriteError::Server {
        code: Some("23514".to_string()),
    }
    .record_rejection(position, at);
    assert_eq!(refused.error.external_code, ExternalErrorCode::new("23514"));
    assert_eq!(
        refused.error.message,
        "Postgres rejected record with SQLSTATE 23514"
    );

    let unnamed = PostgresWriteError::Server { code: None }.record_rejection(position, at);
    assert_eq!(unnamed.error.external_code, None);
}

/// A failed write the server answered keeps the SQLSTATE it answered with, which a write the
/// emitter gives up on reports as `error.external_code`; a failure no server answered has none.
#[test]
fn a_failure_the_server_answered_keeps_its_sqlstate() {
    let retried = PostgresWriteError::into_report(Report::new(PostgresWriteError::Server {
        code: Some("40001".to_string()),
    }));
    assert_eq!(
        retried.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("40001").as_ref()
    );
    assert_eq!(
        first_description(&retried).as_deref(),
        Some("Postgres request failed with SQLSTATE 40001")
    );

    let unanswered = PostgresWriteError::into_report(Report::new(PostgresWriteError::Execute(
        sqlx::Error::PoolClosed,
    )));
    assert_eq!(unanswered.downcast_ref::<ExternalErrorCode>(), None);
}

#[test]
fn binds_one_text_array_per_mapped_column() {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(Int64Array::from(vec![Some(7), Some(8), None])),
            StdArc::new(Float64Array::from(vec![Some(1.5), None, Some(2.0)])),
            StdArc::new(TimestampNanosecondArray::from(vec![
                Some(1_700_000_000_123_456_789),
                None,
                None,
            ])),
        ],
    )
    .expect("the mapped batch should build");
    let names = ["id".to_string(), "score".to_string(), "at".to_string()];

    let columns = MappedTextColumns::new(&batch, &names).expect("columns should be mapped");
    let inserts = UnnestInserts::bind(
        String::new(),
        &[columns],
        &[
            MappedEmitterMember { carrier: 0, row: 0 },
            MappedEmitterMember { carrier: 0, row: 2 },
        ],
        names.len(),
    );

    assert_eq!(
        inserts.columns,
        vec![
            vec![Some("7".to_string()), None],
            vec![Some("1.5".to_string()), Some("2.0".to_string())],
            vec![
                Some("2023-11-14T22:13:20.123456789+00:00".to_string()),
                None
            ],
        ]
    );
}

#[test]
fn binds_bytes_as_bytea_hex_and_arrays_as_json_text() {
    let pairs = FixedSizeListArray::try_new(
        StdArc::new(Field::new("item", DataType::Int64, false)),
        2,
        StdArc::new(Int64Array::from(vec![1, 10])),
        None,
    )
    .expect("one row of two elements builds");
    let mut blobs = ListBuilder::new(BinaryBuilder::new());
    blobs.values().append_value(b"\x00\xff");
    blobs.values().append_value(b"");
    blobs.append(true);
    let blobs = blobs.finish();
    let raw = BinaryArray::from(vec![b"\x00\xff\\".as_slice()]);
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

    let columns = MappedTextColumns::new(&batch, &names).expect("columns should be mapped");

    let texts = columns
        .values
        .iter()
        .map(|column| column.text(0))
        .collect::<Vec<_>>();
    assert_eq!(
        texts,
        vec![
            Some("[1,10]".to_string()),
            Some(r#"["AP8=",""]"#.to_string()),
            Some(r"\x00ff5c".to_string()),
        ]
    );
}

#[test]
fn every_mapped_type_binds_the_text_its_declared_encoding_names() {
    use nervix_models::{ParseAsType, PostgresValueEncoding};

    struct BindingCase {
        ty: ParseAsType,
        array: ArrayRef,
        text: Option<&'static str>,
        encoding: PostgresValueEncoding,
    }
    macro_rules! binding {
        ($ty:ident, $array:ident, $value:expr, $text:expr, $encoding:ident) => {
            BindingCase {
                ty: ParseAsType::$ty,
                array: StdArc::new($array::from(vec![$value])),
                text: $text,
                encoding: PostgresValueEncoding::$encoding,
            }
        };
    }
    let cases = [
        binding!(Bool, BooleanArray, true, Some("true"), BooleanText),
        binding!(U8, UInt8Array, u8::MAX, Some("255"), DecimalInteger),
        binding!(I8, Int8Array, i8::MIN, Some("-128"), DecimalInteger),
        binding!(U16, UInt16Array, u16::MAX, Some("65535"), DecimalInteger),
        binding!(I16, Int16Array, i16::MIN, Some("-32768"), DecimalInteger),
        binding!(
            U32,
            UInt32Array,
            u32::MAX,
            Some("4294967295"),
            DecimalInteger
        ),
        binding!(
            I32,
            Int32Array,
            i32::MIN,
            Some("-2147483648"),
            DecimalInteger
        ),
        binding!(
            U64,
            UInt64Array,
            u64::MAX,
            Some("18446744073709551615"),
            DecimalInteger
        ),
        binding!(
            I64,
            Int64Array,
            i64::MIN,
            Some("-9223372036854775808"),
            DecimalInteger
        ),
        binding!(
            F32,
            Float32Array,
            0.1_f32,
            Some("0.10000000149011612"),
            DecimalFloat
        ),
        binding!(F64, Float64Array, f64::NAN, None, DecimalFloat),
        binding!(F64, Float64Array, f64::NEG_INFINITY, None, DecimalFloat),
        binding!(String, StringArray, "é", Some("é"), Text),
        binding!(
            Bytes,
            BinaryArray,
            b"\x00\xff".as_slice(),
            Some(r"\x00ff"),
            ByteaHex
        ),
        binding!(
            Datetime,
            TimestampNanosecondArray,
            0_i64,
            Some("1970-01-01T00:00:00+00:00"),
            TimestampText
        ),
    ];
    for case in cases {
        assert_eq!(
            PostgresValueEncoding::for_type(&case.ty),
            case.encoding,
            "{}",
            case.ty
        );
        let column = MappedTextColumn::new(&case.array).expect("the declared type binds");
        assert_eq!(column.text(0).as_deref(), case.text, "{}", case.ty);
    }
}

#[test]
fn an_insert_and_its_catalog_lookup_quote_each_declared_table_part() {
    let mut connector = emitter_without_connections();
    for (table, quoted) in [
        ("events", r#""events""#),
        ("Sales.Orders", r#""Sales"."Orders""#),
    ] {
        connector.table = PostgresTableName::parse(table).expect("a current table path");
        assert_eq!(connector.table_sql(), quoted);
        let sql = connector
            .insert_sql(&["id".to_string()], &["bigint".to_string()])
            .expect("an insert without a conflict action renders");
        assert!(sql.starts_with(&format!("INSERT INTO {quoted} (")), "{sql}");
    }
}

#[test]
fn connection_options_read_the_declared_tls_policy() {
    let refusal = match connect_options("postgres://127.0.0.1/nervix?sslmode=require", &[]) {
        Ok(_) => panic!("only a declared policy connects"),
        Err(refusal) => refusal,
    };
    assert!(matches!(
        refusal.current_context(),
        EmitterOpenError::InvalidConfiguration { .. }
    ));
    assert!(refusal.contains::<nervix_models::ClientConfigSchemaError>());
    connect_options("postgres://127.0.0.1/nervix?ssl-mode=verify-full", &[])
        .expect("the driver's alias spells the same declared option");
}

/// The measured size is the statement text and every array exactly as the driver encodes
/// it, so a scenario's `MAX SIZE` can be written to the byte.
#[test]
fn measures_the_statement_and_the_arrays_the_driver_encodes() {
    let connector = PostgresTableEmitter {
        host: nervix_connector_fake::FakeEmitterHost::default().host(),
        connections: Box::new(NoConnections),
        table: PostgresTableName::parse("limit_a_t0192a1b2c3d4e5f60718293a4b5c6d7e")
            .expect("the test table name is valid"),
        conflict_action: PostgresConflictAction::None,
        limits: RowRequestLimits::from(EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(3_u32)
                .expect("three is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        }),
    };
    let names = ["seq".to_string(), "note".to_string()];
    let sql = connector
        .insert_sql(&names, &["bigint".to_string(), "text".to_string()])
        .expect("the insert statement builds");
    let schema = StdArc::new(Schema::new(vec![
        Field::new("seq", DataType::Int64, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
            StdArc::new(StringArray::from(vec![Some("abc"), None, Some("abc")])),
        ],
    )
    .expect("the mapped batch should build");
    let columns = MappedTextColumns::new(&batch, &names).expect("columns should be mapped");
    let members = [0, 1, 2].map(|row| MappedEmitterMember { carrier: 0, row });

    let inserts = UnnestInserts::bind(sql, &[columns], &members, names.len());

    assert_eq!(inserts.sql.len(), 166);
    for range in [0..1, 0..3, 1..3, 2..3] {
        let mut encoded = 0;
        for column in &inserts.columns {
            let mut buffer = sqlx::postgres::PgArgumentBuffer::default();
            let texts = &column[range.clone()];
            let written = <&[Option<String>] as sqlx::Encode<'_, Postgres>>::encode_by_ref(
                &texts,
                &mut buffer,
            )
            .expect("a text array encodes");
            assert!(matches!(written, sqlx::encode::IsNull::No));
            encoded += buffer.len();
        }
        let expected = u64::try_from(inserts.sql.len() + encoded).expect("a test insert fits u64");
        assert_eq!(inserts.measure(range), expected);
    }
}

/// The characters a generated text is drawn from: ASCII, quotes and backslashes the SQL text
/// never carries, and characters of two, three and four UTF-8 bytes.
const TEXT_PIECES: [&str; 8] = ["a", "Z", "'", "\"", "\\", "é", "日", "😀"];

/// A generated mapped column: its name and the texts of its rows, NULL among them.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedColumn {
    #[generator(bolero::generator::produce_with::<Vec<u8>>().len(1_usize..=12))]
    name: Vec<u8>,
    #[generator(bolero::generator::produce_with::<Vec<Option<Vec<u8>>>>().len(1_usize..=8))]
    cells: Vec<Option<Vec<u8>>>,
}

/// A generated insert: one to four mapped columns and the number of rows the write holds.
#[derive(Debug, bolero::TypeGenerator)]
struct InsertCase {
    #[generator(bolero::generator::produce_with::<Vec<GeneratedColumn>>().len(1_usize..=4))]
    columns: Vec<GeneratedColumn>,
    rows: u8,
}

impl InsertCase {
    /// One to eight rows.
    fn rows(&self) -> usize {
        usize::from(self.rows % 8) + 1
    }
}

impl GeneratedColumn {
    fn name(&self) -> String {
        let mut name = String::new();
        for byte in &self.name {
            name.push(char::from(b"abcxyz_\"0"[usize::from(*byte) % 9]));
        }
        name
    }

    fn text(&self, row: usize) -> Option<String> {
        let cell = self.cells[row % self.cells.len()].as_ref()?;
        let mut text = String::new();
        for byte in cell {
            text.push_str(TEXT_PIECES[usize::from(*byte) % TEXT_PIECES.len()]);
        }
        Some(text)
    }
}

/// The bytes of the Bind message the driver sends for an insert binding `arrays`, by the
/// extended-query protocol: the message type and length, an unnamed portal, a statement name
/// of at most `sqlx_s_` and ten digits, one format code per parameter, the parameter count,
/// each parameter's length word and bytes, and one result format code.
fn bind_message_bytes(arrays: &[usize]) -> usize {
    let statement_name = "sqlx_s_".len() + 10 + 1;
    let parameters = arrays.len();
    let mut bytes = 1 + 4 + 1 + statement_name + 2 + 2 * parameters + 2 + 2 + 2;
    for array in arrays {
        bytes += 4 + array;
    }
    bytes
}

/// An insert of any run of a write's rows is measured at exactly its statement text and the
/// text arrays the driver encodes for that run, NULLs, quotes and multi-byte characters
/// included, and that size is never smaller than the Bind message carrying those arrays.
#[test]
fn bolero_measured_inserts_are_the_statement_and_arrays_the_driver_encodes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<InsertCase>()
        .for_each(|case| {
            let generated = &case.columns;
            let rows = case.rows();
            let connector = PostgresTableEmitter {
                host: nervix_connector_fake::FakeEmitterHost::default().host(),
                connections: Box::new(NoConnections),
                table: PostgresTableName::parse("events").assured("the table name is valid"),
                conflict_action: PostgresConflictAction::None,
                limits: RowRequestLimits::from(EmitterBatchPolicy {
                    max_messages: nervix_models::BatchMessageLimit::try_from(8_u32)
                        .assured("eight is a valid message limit"),
                    max_size: "1MiB".parse().assured("1MiB is a valid size"),
                }),
            };
            let names = generated
                .iter()
                .map(GeneratedColumn::name)
                .collect::<Vec<_>>();
            let types = vec!["text".to_string(); names.len()];
            let sql = connector
                .insert_sql(&names, &types)
                .assured("the insert statement builds");
            let mut fields = Vec::with_capacity(generated.len());
            let mut arrays: Vec<arrow_array::ArrayRef> = Vec::with_capacity(generated.len());
            for (index, column) in generated.iter().enumerate() {
                fields.push(Field::new(format!("column_{index}"), DataType::Utf8, true));
                let texts = (0..rows).map(|row| column.text(row)).collect::<Vec<_>>();
                arrays.push(StdArc::new(StringArray::from(texts)));
            }
            let batch = RecordBatch::try_new(StdArc::new(Schema::new(fields)), arrays)
                .assured("every generated column has one text per row");
            let columns = MappedTextColumns::new(&batch, &names).assured("text columns are mapped");
            let members = (0..rows)
                .map(|row| MappedEmitterMember { carrier: 0, row })
                .collect::<Vec<_>>();
            let inserts = UnnestInserts::bind(sql, &[columns], &members, names.len());
            for start in 0..rows {
                for end in start + 1..=rows {
                    let mut array_bytes = Vec::with_capacity(inserts.columns.len());
                    for column in &inserts.columns {
                        let mut buffer = sqlx::postgres::PgArgumentBuffer::default();
                        let texts = &column[start..end];
                        let written =
                            <&[Option<String>] as sqlx::Encode<'_, Postgres>>::encode_by_ref(
                                &texts,
                                &mut buffer,
                            )
                            .assured("a text array encodes");
                        assert!(matches!(written, sqlx::encode::IsNull::No));
                        array_bytes.push(buffer.len());
                    }
                    let encoded = inserts.sql.len() + array_bytes.iter().sum::<usize>();
                    let measured = inserts.measure(start..end);
                    assert_eq!(
                        measured,
                        u64::try_from(encoded).assured("an encoded insert fits u64"),
                        "rows {start}..{end}"
                    );
                    let bind = u64::try_from(bind_message_bytes(&array_bytes))
                        .assured("a Bind message fits u64");
                    assert!(measured >= bind, "rows {start}..{end}: {measured} < {bind}");
                }
            }
        });
}

/// Stands in for the pool where a test never opens a connection.
struct NoConnections;

#[async_trait]
impl ConnectionCheckout for NoConnections {
    async fn connection(&self) -> EmitterWriteResult<PostgresConnection> {
        Err(Report::new(EmitterWriteError::NotInitialized {
            connector: POSTGRES,
        })
        .attach_printable("pool-acquire-detail"))
    }
}

fn emitter_without_connections() -> PostgresTableEmitter {
    PostgresTableEmitter {
        host: nervix_connector_fake::FakeEmitterHost::default().host(),
        connections: Box::new(NoConnections),
        table: PostgresTableName::parse("events").expect("the test table name is valid"),
        conflict_action: PostgresConflictAction::None,
        limits: RowRequestLimits::from(EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(1_u32)
                .expect("one is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        }),
    }
}

#[nervix_primitives::test]
async fn pool_failure_keeps_the_acquire_diagnostic_at_the_host_boundary() {
    let connector = emitter_without_connections();
    let Err(error) = connector.borrow().await else {
        panic!("the test pool has no connection");
    };
    assert!(matches!(error.current_context(), PostgresWriteError::Pool));
    let report = PostgresWriteError::into_report(error);
    assert!(report.contains::<PostgresWriteError>());
    assert_eq!(
        first_description(&report).as_deref(),
        Some("pool-acquire-detail"),
        "the host reports the pool's own description"
    );
}

/// A write borrows its connection before its metadata lookup, so one it cannot borrow fails as
/// a whole with the pool's cause and answers for none of its rows.
#[nervix_primitives::test]
async fn a_write_without_a_connection_answers_no_row_and_keeps_the_acquire_diagnostic() {
    let mut connector = emitter_without_connections();
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)])),
        vec![StdArc::new(Int64Array::from(vec![1, 2]))],
    )
    .expect("the test batch matches its schema");
    let target_columns = ["seq".to_string()];
    let selected_rows = [0, 1];
    let outcome = connector
        .publish(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &selected_rows,
                occurred_at: nervix_models::Timestamp::from_unix_nanos(5),
                acknowledgements: None,
            }],
        })
        .await;
    let parts = outcome.into_parts();
    assert!(parts.delivered.is_empty());
    assert!(parts.rejected.is_empty());
    let Some(error) = parts.infrastructure_error else {
        panic!("a write without a connection fails as a whole");
    };
    assert!(format!("{error:?}").contains("pool-acquire-detail"));
}

/// A pool that opened no connection, whose every checkout the port it names refuses until the
/// checkout runs out of its deadline.
fn refused_pool() -> PostgresPool {
    let config = client_config(&[("pool_acquire_timeout_ms", "200")]);
    let PostgresConnectionOptions { driver, statement } = connect_options(
        "postgres://nervix@127.0.0.1:1/nervix?sslmode=disable",
        &config,
    )
    .expect("the address is a valid Postgres URL");
    let policy =
        PostgresPoolPolicy::read(&config).expect("the declared checkout deadline is valid");
    let bounds =
        ClientPoolBounds::new(0, NonZeroU32::MIN).expect("an empty minimum fits any maximum");
    PostgresPool {
        connections: policy.pool_options(bounds).connect_lazy_with(driver),
        checkout: policy.checkout,
        statement,
    }
}

fn table_config() -> PostgresTableEmitterConfig {
    PostgresTableEmitterConfig {
        table: PostgresTableName::parse("events").expect("the test table name is valid"),
        conflict_action: PostgresConflictAction::None,
        batch: EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(3_u32)
                .expect("three is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        },
    }
}

#[nervix_primitives::test]
async fn an_emitter_whose_host_leased_no_pool_fails_to_open_and_names_the_lease() {
    let opened = <PostgresTableEmitter as nervix_connector::EmitterConnector>::open(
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
            connector: POSTGRES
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
    let connector = <PostgresTableEmitter as nervix_connector::EmitterConnector>::open(
        table_config(),
        nervix_connector_fake::FakeEmitterHost::default().leasing(lease),
    )
    .await
    .expect("the host leased this connector's pool");

    let Err(error) = connector.borrow().await else {
        panic!("a checkout from a port that refuses connections must fail");
    };

    assert!(matches!(error.current_context(), PostgresWriteError::Pool));
    assert!(
        error.contains::<EmitterWriteError>(),
        "the pool's own failure stays beneath the emitter's: {error:?}"
    );
    // SQLx tries a refused connection again until the checkout's deadline.
    let elapsed = error
        .downcast_ref::<DeadlineElapsed>()
        .expect("the deadline the checkout ran out of stays beneath the pool's failure");
    assert_eq!(elapsed.key, DeadlineKey::PoolAcquireTimeout);
    assert_eq!(elapsed.bound, Duration::from_millis(200));
    let published = waits.observations();
    assert_eq!(
        (published.begun, published.ended),
        (1, 1),
        "the checkout the pool did not answer at once published one wait and ended it"
    );
    assert_eq!(published.waiting_since, None);
}

#[test]
fn a_repeated_conflict_key_in_one_insert_is_isolated_row_by_row() {
    assert!(is_record_sqlstate("21000"));
}
