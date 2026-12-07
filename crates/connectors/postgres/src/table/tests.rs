//! Unit evidence for the Postgres table emitter.
//!
//! Layer: test harness.
//! - **Owns.** The table emitter's tests: its pool keys and checkouts, the text each mapped type
//!   binds, the verification of its table, its inserts, their measure and their outcomes, and its
//!   writes.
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
    let report = PostgresWriteError::into_report(failure, &events());
    assert!(report.contains::<PostgresWriteError>());
}

#[test]
fn a_driver_failure_names_its_cause_once_and_keeps_it_at_the_host_boundary() {
    let cause = sqlx::Error::PoolTimedOut.to_string();
    let execute = PostgresWriteError::report_execute(sqlx::Error::PoolTimedOut, None);

    assert_eq!(
        format!("{execute:#}"),
        format!("Postgres insert failed: {cause}")
    );
    let published = PostgresWriteError::into_report(execute, &events());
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
        ["Postgres request failed with SQLSTATE unknown"]
    );
    assert!(matches!(
        published.downcast_ref::<PostgresWriteError>(),
        Some(PostgresWriteError::Execute(sqlx::Error::PoolTimedOut))
    ));
}

/// Each SQLSTATE class and code the emitter declares has its declared outcome, a code declared
/// on its own decides before a class, and an answer the declaration does not name is transient.
#[test]
fn every_sqlstate_has_the_outcome_the_emitter_declares_for_it() {
    let cases = [
        ("21000", ConnectorOutcome::RecordRejection),
        ("22001", ConnectorOutcome::RecordRejection),
        ("22003", ConnectorOutcome::RecordRejection),
        ("22P02", ConnectorOutcome::RecordRejection),
        ("23000", ConnectorOutcome::RecordRejection),
        ("23502", ConnectorOutcome::RecordRejection),
        ("23505", ConnectorOutcome::RecordRejection),
        ("28000", ConnectorOutcome::Misconfiguration),
        ("28P01", ConnectorOutcome::Misconfiguration),
        ("3D000", ConnectorOutcome::Misconfiguration),
        ("3F000", ConnectorOutcome::Misconfiguration),
        ("42501", ConnectorOutcome::Misconfiguration),
        ("42P01", ConnectorOutcome::Misconfiguration),
        ("42703", ConnectorOutcome::Misconfiguration),
        ("08006", ConnectorOutcome::Transient),
        ("40001", ConnectorOutcome::Transient),
        ("40P01", ConnectorOutcome::Transient),
        ("53300", ConnectorOutcome::Transient),
        ("57014", ConnectorOutcome::Transient),
        ("57P01", ConnectorOutcome::Transient),
        // Answers the declaration does not name: a conflict target no unique index matches, a
        // prepared statement a pooler lost, a column whose type changed and an internal error.
        ("42P10", ConnectorOutcome::Transient),
        ("26000", ConnectorOutcome::Transient),
        ("42804", ConnectorOutcome::Transient),
        ("XX000", ConnectorOutcome::Transient),
    ];
    for (code, outcome) in cases {
        assert_eq!(sqlstate_outcome(code), outcome, "{code}");
        let error = PostgresWriteError::Server {
            code: Some(code.to_string()),
        };
        assert_eq!(
            error.is_record_error(),
            outcome == ConnectorOutcome::RecordRejection,
            "{code}"
        );
    }
    assert!(!PostgresWriteError::Server { code: None }.is_record_error());
}

/// A write Postgres refuses as the emitter is configured fails as a misconfiguration, which its
/// host shows and retries at the policy's maximum delay; one Postgres answers that the table is
/// gone also keeps the table beneath, by the name its emitter declares; every other failure is
/// transient.
#[test]
fn a_write_fails_with_the_outcome_its_sqlstate_declares() {
    let table = PostgresTableName::parse("sales.Orders").assured("a valid table path");
    let failed = |code: &str| {
        PostgresWriteError::into_report(
            Report::new(PostgresWriteError::Server {
                code: Some(code.to_string()),
            }),
            &table,
        )
    };
    for code in ["42501", "42P01", "3F000", "42703", "28P01"] {
        assert_eq!(
            failed(code).current_context(),
            &EmitterWriteError::Misconfigured {
                connector: POSTGRES
            },
            "{code}"
        );
    }
    for code in ["40001", "08006", "42804", "42P10"] {
        assert_eq!(
            failed(code).current_context(),
            &EmitterWriteError::Publish {
                connector: POSTGRES
            },
            "{code}"
        );
    }
    let missing = MissingExternalEntity {
        kind: TABLE,
        name: "sales.Orders".to_string(),
    };
    for code in ["42P01", "3F000"] {
        assert_eq!(
            failed(code).downcast_ref::<MissingExternalEntity>(),
            Some(&missing),
            "{code}"
        );
    }
    for code in ["42501", "42703"] {
        assert_eq!(
            failed(code).downcast_ref::<MissingExternalEntity>(),
            None,
            "{code}"
        );
    }
    assert_eq!(
        first_description(&failed("42501")).as_deref(),
        Some("Postgres request failed with SQLSTATE 42501")
    );
}

/// An answer that the table, a mapped column or a cast type is gone, or that a column's type no
/// longer takes its cast, makes the emitter read its table again; no other answer does.
#[test]
fn only_an_answer_that_the_table_changed_makes_the_emitter_read_it_again() {
    for code in ["42P01", "3F000", "42703", "42704", "42804"] {
        let error = PostgresWriteError::Server {
            code: Some(code.to_string()),
        };
        assert!(error.changes_the_table(), "{code}");
    }
    for code in ["42501", "23505", "40001", "57014", "28P01"] {
        let error = PostgresWriteError::Server {
            code: Some(code.to_string()),
        };
        assert!(!error.changes_the_table(), "{code}");
    }
    assert!(PostgresWriteError::ColumnGone.changes_the_table());
    assert!(!PostgresWriteError::Pool.changes_the_table());
    assert!(!PostgresWriteError::Deadline.changes_the_table());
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
    let retried = PostgresWriteError::into_report(
        Report::new(PostgresWriteError::Server {
            code: Some("40001".to_string()),
        }),
        &events(),
    );
    assert_eq!(
        retried.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("40001").as_ref()
    );
    assert_eq!(
        first_description(&retried).as_deref(),
        Some("Postgres request failed with SQLSTATE 40001")
    );

    let unanswered = PostgresWriteError::into_report(
        Report::new(PostgresWriteError::Execute(sqlx::Error::PoolClosed)),
        &events(),
    );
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
        InsertStatement::new(
            String::new(),
            r#""events""#.to_string(),
            &names,
            vec!["bigint".to_string(); names.len()],
        ),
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
fn an_insert_and_its_check_quote_each_declared_table_part() {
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
        assert!(
            sql.contains(&format!("), written AS (INSERT INTO {quoted} (")),
            "{sql}"
        );
    }
}

/// The insert binds the table, its mapped columns and the types it assumes before its arrays,
/// casts each array's text to the type its column had, inserts only while the types it reads in
/// the same statement are the ones it assumes, and answers with the types it read.
#[test]
fn an_insert_checks_the_types_it_casts_to_within_its_own_statement() {
    let mut connector = emitter_without_connections();
    let columns = ["id".to_string(), "Note".to_string()];
    let types = ["bigint".to_string(), "text".to_string()];
    let types_sql = column_types_sql!();
    let unconflicted = connector
        .insert_sql(&columns, &types)
        .expect("an insert without a conflict action renders");
    assert_eq!(
        unconflicted,
        format!(
            r#"WITH "column types"(types) AS ({types_sql}), written AS (INSERT INTO "events" ("id", "Note") SELECT t."id"::bigint, t."Note"::text FROM unnest($4::text[], $5::text[]) AS t("id", "Note") WHERE (SELECT types FROM "column types") IS NOT DISTINCT FROM $3::text[]) SELECT types FROM "column types""#
        )
    );
    connector.conflict_action = PostgresConflictAction::DoUpdate {
        target: vec!["id".to_string()],
    };
    let updating = connector
        .insert_sql(&columns, &types)
        .expect("an insert with a conflict target renders");
    assert!(
            updating.ends_with(r#"IS NOT DISTINCT FROM $3::text[] ON CONFLICT ("id") DO UPDATE SET "Note" = EXCLUDED."Note") SELECT types FROM "column types""#),
            "{updating}"
        );
    assert!(TABLE_LOOKUP_SQL.starts_with("SELECT to_regclass($1) IS NOT NULL, (SELECT array_agg("));
    assert!(TABLE_LOOKUP_SQL.ends_with(&format!("({types_sql})")));
}

/// The lookup names the table, then the first mapped column it does not have, and otherwise
/// keeps every type in the order the emitter maps its columns.
#[test]
fn the_table_lookup_names_what_is_missing_or_keeps_every_type_in_order() {
    let table = PostgresTableName::parse("sales.Orders").expect("a valid table path");
    let columns = ["id".to_string(), "note".to_string(), "at".to_string()];
    let missing = |lookup: TableLookup| match lookup.column_types(&table, &columns) {
        Ok(types) => panic!("the lookup found every column: {types:?}"),
        Err(report) => report.current_context().clone(),
    };
    assert_eq!(
        missing(TableLookup {
            exists: false,
            types: Some(vec![None, None, None]),
        }),
        EntityVerificationError::Missing(MissingExternalEntity {
            kind: TABLE,
            name: "sales.Orders".to_string(),
        })
    );
    assert_eq!(
        missing(TableLookup {
            exists: true,
            types: Some(vec![Some("bigint".to_string()), None, None,]),
        }),
        EntityVerificationError::Missing(MissingExternalEntity {
            kind: COLUMN,
            name: "sales.Orders.note".to_string(),
        })
    );
    let shapeless = TableLookup {
        exists: true,
        types: Some(vec![Some("bigint".to_string())]),
    }
    .column_types(&table, &columns)
    .expect_err("one type answers three columns");
    assert_eq!(
        shapeless.current_context(),
        &EntityVerificationError::Unavailable {
            kind: TABLE,
            name: "sales.Orders".to_string(),
        }
    );
    assert!(shapeless.contains::<PostgresLookupError>());
    let found = TableLookup {
        exists: true,
        types: Some(vec![
            Some("bigint".to_string()),
            Some("text".to_string()),
            Some("timestamp with time zone".to_string()),
        ]),
    }
    .column_types(&table, &columns)
    .expect("the table has every mapped column");
    assert_eq!(found, ["bigint", "text", "timestamp with time zone"]);
}

/// An insert ran when the types it read are the ones it assumed, found the table retyped when
/// they differ, and lost a column when one has no type or the answer has another shape.
#[test]
fn an_insert_answer_tells_a_run_from_a_retyped_table_and_a_lost_column() {
    let assumed = ["bigint".to_string(), "real".to_string()];
    assert_eq!(
        InsertAnswer::of(
            Some(vec![Some("bigint".to_string()), Some("real".to_string())]),
            &assumed
        )
        .expect("the answer names every type"),
        InsertAnswer::Ran
    );
    assert_eq!(
        InsertAnswer::of(
            Some(vec![
                Some("bigint".to_string()),
                Some("double precision".to_string()),
            ]),
            &assumed
        )
        .expect("the answer names every type"),
        InsertAnswer::Retyped {
            column_types: vec!["bigint".to_string(), "double precision".to_string()],
        }
    );
    for lost in [
        None,
        Some(vec![Some("bigint".to_string()), None]),
        Some(vec![Some("bigint".to_string())]),
    ] {
        let error = InsertAnswer::of(lost.clone(), &assumed)
            .expect_err("an answer without every type lost a column");
        assert!(
            matches!(error.current_context(), PostgresWriteError::ColumnGone),
            "{lost:?}"
        );
        assert!(error.current_context().changes_the_table());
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

/// The bytes the driver encodes `value` as, one parameter of an insert.
fn encoded_parameter<'q, T: sqlx::Encode<'q, Postgres>>(value: &T) -> usize {
    let mut buffer = sqlx::postgres::PgArgumentBuffer::default();
    let written = value
        .encode_by_ref(&mut buffer)
        .expect("a test parameter encodes");
    assert!(matches!(written, sqlx::encode::IsNull::No));
    buffer.len()
}

/// The bytes the driver encodes the three parameters of an insert's check as: the table, its
/// mapped columns and the types the insert assumes.
fn encoded_check(statement: &InsertStatement, columns: &[String]) -> usize {
    encoded_parameter(&statement.table.as_str())
        + encoded_parameter(&columns)
        + encoded_parameter(&statement.column_types.as_slice())
}

/// The emitter the measure tests write to `table` with, mapping `columns` whose declared types
/// are `types`.
fn emitter_mapping(table: &str, columns: &[String], types: &[String]) -> PostgresTableEmitter {
    PostgresTableEmitter {
        host: nervix_connector_fake::FakeEmitterHost::default().host(),
        connections: Box::new(NoConnections),
        table: PostgresTableName::parse(table).expect("the test table name is valid"),
        columns: columns.to_vec(),
        column_types: Some(types.to_vec()),
        conflict_action: PostgresConflictAction::None,
        limits: RowRequestLimits::from(EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(3_u32)
                .expect("three is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        }),
    }
}

/// The measured size is the statement text, the parameters of its check and every array
/// exactly as the driver encodes them, so a scenario's `MAX SIZE` can be written to the byte.
#[test]
fn measures_the_statement_its_check_and_the_arrays_the_driver_encodes() {
    let names = ["seq".to_string(), "note".to_string()];
    let types = ["bigint".to_string(), "text".to_string()];
    let connector = emitter_mapping("limit_a_t0192a1b2c3d4e5f60718293a4b5c6d7e", &names, &types);
    let statement = connector
        .insert_statement(types.to_vec())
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

    let inserts = UnnestInserts::bind(statement, &[columns], &members, names.len());

    let check = encoded_check(&inserts.statement, &names);
    assert_eq!(
        u64::try_from(check).expect("a test check fits u64"),
        inserts.statement.guard_bytes
    );
    for range in [0..1, 0..3, 1..3, 2..3] {
        let mut encoded = 0;
        for column in &inserts.columns {
            let texts = &column[range.clone()];
            encoded += encoded_parameter(&texts);
        }
        let expected = u64::try_from(inserts.statement.sql.len() + check + encoded)
            .expect("a test insert fits u64");
        assert_eq!(inserts.measure(range), expected);
    }
}

/// The insert `MAX SIZE bounds the exact bytes of every Postgres write` sends: a table named
/// as its scenario names it, `seq` and `note` mapped to `bigint` and `text`, and three rows of
/// `abc` measure exactly the limit its first emitter declares, `762B`.
#[test]
fn the_size_scenarios_three_rows_measure_the_limit_it_declares() {
    let names = ["seq".to_string(), "note".to_string()];
    let types = ["bigint".to_string(), "text".to_string()];
    let connector = emitter_mapping("limit_a_t0192a1b2c3d4e5f60718293a4b5c6d7e", &names, &types);
    let statement = connector
        .insert_statement(types.to_vec())
        .expect("the insert statement builds");
    assert_eq!(statement.sql.len(), 570);
    assert_eq!(statement.guard_bytes, 116);
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![
            Field::new("seq", DataType::Int64, false),
            Field::new("note", DataType::Utf8, false),
        ])),
        vec![
            StdArc::new(Int64Array::from(vec![1, 2, 3])),
            StdArc::new(StringArray::from(vec!["abc", "abc", "abc"])),
        ],
    )
    .expect("the mapped batch should build");
    let columns = MappedTextColumns::new(&batch, &names).expect("columns should be mapped");
    let members = [0, 1, 2].map(|row| MappedEmitterMember { carrier: 0, row });
    let inserts = UnnestInserts::bind(statement, &[columns], &members, names.len());
    assert_eq!(inserts.measure(0..3), 762);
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

/// The bytes of the Bind message the driver sends for an insert binding `parameters`, by the
/// extended-query protocol: the message type and length, an unnamed portal, a statement name
/// of at most `sqlx_s_` and ten digits, one format code per parameter, the parameter count,
/// each parameter's length word and bytes, and one result format code.
fn bind_message_bytes(parameters: &[usize]) -> usize {
    let statement_name = "sqlx_s_".len() + 10 + 1;
    let count = parameters.len();
    let mut bytes = 1 + 4 + 1 + statement_name + 2 + 2 * count + 2 + 2 + 2;
    for parameter in parameters {
        bytes += 4 + parameter;
    }
    bytes
}

/// The declared types a generated column can have, as the table's lookup spells them.
const COLUMN_TYPES: [&str; 4] = ["text", "bigint", "timestamp with time zone", "\"Quoted\""];

/// An insert of any run of a write's rows is measured at exactly its statement text, the
/// parameters of its check and the text arrays the driver encodes for that run, NULLs, quotes
/// and multi-byte characters included, and that size is never smaller than the Bind message
/// carrying those parameters and arrays.
#[test]
fn bolero_measured_inserts_are_the_statement_and_arrays_the_driver_encodes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<InsertCase>()
        .for_each(|case| {
            let generated = &case.columns;
            let rows = case.rows();
            let names = generated
                .iter()
                .map(GeneratedColumn::name)
                .collect::<Vec<_>>();
            let mut types = Vec::with_capacity(names.len());
            for name in &names {
                types.push(COLUMN_TYPES[name.len() % COLUMN_TYPES.len()].to_string());
            }
            let mut connector = emitter_mapping("Sales.Orders", &names, &types);
            connector.limits = RowRequestLimits::from(EmitterBatchPolicy {
                max_messages: nervix_models::BatchMessageLimit::try_from(8_u32)
                    .assured("eight is a valid message limit"),
                max_size: "1MiB".parse().assured("1MiB is a valid size"),
            });
            let statement = connector
                .insert_statement(types)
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
            let inserts = UnnestInserts::bind(statement, &[columns], &members, names.len());
            let check = [
                encoded_parameter(&inserts.statement.table.as_str()),
                encoded_parameter(&names.as_slice()),
                encoded_parameter(&inserts.statement.column_types.as_slice()),
            ];
            for start in 0..rows {
                for end in start + 1..=rows {
                    let mut parameters = check.to_vec();
                    for column in &inserts.columns {
                        let texts = &column[start..end];
                        parameters.push(encoded_parameter(&texts));
                    }
                    let encoded = inserts.statement.sql.len() + parameters.iter().sum::<usize>();
                    let measured = inserts.measure(start..end);
                    assert_eq!(
                        measured,
                        u64::try_from(encoded).assured("an encoded insert fits u64"),
                        "rows {start}..{end}"
                    );
                    let bind = u64::try_from(bind_message_bytes(&parameters))
                        .assured("a Bind message fits u64");
                    assert!(measured >= bind, "rows {start}..{end}: {measured} < {bind}");
                }
            }
        });
}

/// The characters a SQLSTATE is written with.
const SQLSTATE_CHARACTERS: &[u8; 36] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";

/// A generated answer: the last three characters of a code within each declared class, and a
/// whole code of its own.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAnswer {
    rest: [u8; 3],
    code: [u8; 5],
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
    code: String,
    outcome: ConnectorOutcome,
}

/// Every answer the emitter's SQLSTATE table names, a code of each declared class and any other
/// five-character code reach the outcome the table's first matching row declares, transient
/// where none does, through the emitter's own handling of a failed insert: only a refused row is
/// isolated, only a refused setup fails the write as a misconfiguration, and the write keeps the
/// SQLSTATE as its external code. No row of the table is hidden behind an earlier one.
#[test]
fn bolero_every_sqlstate_reaches_its_declared_outcome_through_a_failed_insert() {
    let declared = POSTGRES_SQLSTATE_CODES.outcomes;
    let table = events();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<GeneratedAnswer>()
        .for_each(|generated| {
            let rest = GeneratedAnswer::characters(&generated.rest);
            let mut answers = Vec::with_capacity(declared.len() + 1);
            for (index, rule) in declared.iter().enumerate() {
                let code = match rule.answer {
                    ExternalResponseCode::Code(code) => code.to_string(),
                    ExternalResponseCode::Class(class) => format!("{class}{rest}"),
                    other => panic!("Postgres answers with a SQLSTATE, never {other}"),
                };
                let earlier = nervix_models::ExternalOutcomeDeclaration::outcome_of(
                    &declared[..index],
                    ExternalResponseCode::Code(&code),
                );
                assert_eq!(
                    earlier, None,
                    "{code}: a row before {} names it",
                    rule.answer
                );
                answers.push(Answered {
                    code,
                    outcome: rule.outcome,
                });
            }
            let code = GeneratedAnswer::characters(&generated.code);
            let outcome =
                match POSTGRES_SQLSTATE_CODES.outcome_of(ExternalResponseCode::Code(&code)) {
                    Some(outcome) => outcome,
                    None => ConnectorOutcome::Transient,
                };
            answers.push(Answered { code, outcome });
            for Answered { code, outcome } in answers {
                assert_eq!(sqlstate_outcome(&code), outcome, "{code}");
                let failure = PostgresWriteError::Server {
                    code: Some(code.clone()),
                };
                assert_eq!(
                    failure.is_record_error(),
                    outcome == ConnectorOutcome::RecordRejection,
                    "{code}"
                );
                let published = PostgresWriteError::into_report(Report::new(failure), &table);
                let failed = match outcome {
                    ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                        connector: POSTGRES,
                    },
                    ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                        EmitterWriteError::Publish {
                            connector: POSTGRES,
                        }
                    }
                };
                assert_eq!(published.current_context(), &failed, "{code}");
                assert_eq!(
                    published.downcast_ref::<ExternalErrorCode>(),
                    ExternalErrorCode::new(code.clone()).as_ref(),
                    "{code}"
                );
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

/// The table the tests that open no connection write to.
fn events() -> PostgresTableName {
    PostgresTableName::parse("events").expect("the test table name is valid")
}

/// An emitter of one mapped `seq` column of type `bigint`, which it has read from its table, and
/// a pool that hands no connection over.
fn emitter_without_connections() -> PostgresTableEmitter {
    PostgresTableEmitter {
        host: nervix_connector_fake::FakeEmitterHost::default().host(),
        connections: Box::new(NoConnections),
        table: events(),
        columns: vec!["seq".to_string()],
        column_types: Some(vec!["bigint".to_string()]),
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
    let report = PostgresWriteError::into_report(error, &connector.table);
    assert!(report.contains::<PostgresWriteError>());
    assert_eq!(
        first_description(&report).as_deref(),
        Some("pool-acquire-detail"),
        "the host reports the pool's own description"
    );
}

/// A write borrows a connection for each insert, so one it cannot borrow fails as a whole with
/// the pool's cause and answers for none of its rows.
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
        places: ClientPlaces::new(bounds.maximum()),
        checkout: policy.checkout,
        statement,
    }
}

fn table_config() -> PostgresTableEmitterConfig {
    PostgresTableEmitterConfig {
        table: events(),
        columns: vec!["seq".to_string()],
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
    let repeated = PostgresWriteError::Server {
        code: Some("21000".to_string()),
    };
    assert!(repeated.is_record_error());
}

/// An emitter that has no column types reads its table before it writes, and one that has them
/// reads nothing when its host resumes it after an outage.
#[nervix_primitives::test]
async fn an_emitter_reads_its_table_only_while_it_has_no_column_types() {
    let mut connector = emitter_without_connections();
    assert!(!connector.needs_resume());
    assert!(connector.verify_entity().is_none());

    connector.column_types = None;
    assert!(connector.needs_resume());
    let verification = connector
        .verify_entity()
        .expect("an emitter without column types reads its table");
    let error = verification
        .await
        .expect_err("a pool that hands no connection over leaves the table undecided");
    assert_eq!(
        error.current_context(),
        &EntityVerificationError::Unavailable {
            kind: TABLE,
            name: "events".to_string(),
        }
    );
    assert_eq!(
        error.current_context().outcome(),
        ConnectorOutcome::Transient
    );
    assert!(error.contains::<EmitterWriteError>(), "{error:?}");
    assert!(connector.needs_resume());
}

/// A write without column types answers no row and fails as a whole, so its host verifies the
/// table again before it retries; it borrows no connection meanwhile.
#[nervix_primitives::test]
async fn a_write_without_column_types_fails_before_it_borrows_a_connection() {
    let mut connector = emitter_without_connections();
    connector.column_types = None;
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)])),
        vec![StdArc::new(Int64Array::from(vec![1]))],
    )
    .expect("the test batch matches its schema");
    let target_columns = ["seq".to_string()];
    let selected_rows = [0];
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
        panic!("a write without column types fails as a whole");
    };
    assert!(
        matches!(
            error.downcast_ref::<PostgresWriteError>(),
            Some(PostgresWriteError::Unverified)
        ),
        "{error:?}"
    );
    assert!(!format!("{error:?}").contains("pool-acquire-detail"));
    assert!(connector.needs_resume());
}

/// A server error that answers with `code` alone, as a refused login or connection does.
#[derive(Debug, thiserror::Error)]
#[error("a server refusal answered with SQLSTATE {code}")]
struct AnsweredWith {
    code: &'static str,
}

impl sqlx::error::DatabaseError for AnsweredWith {
    fn message(&self) -> &str {
        "a server refusal"
    }

    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some(self.code.into())
    }

    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

/// The server refuses a connection as the client is configured when its answer is a SQLSTATE
/// the emitter declares a misconfiguration, such as a refused login or a database that does not
/// exist; a connection that failed otherwise, or a server short of connections, is no such
/// refusal.
#[test]
fn a_refused_login_or_a_missing_database_refuses_the_setup() {
    for code in ["28000", "28P01", "3D000", "42501"] {
        assert!(refuses_setup(&AnsweredWith { code }.into()), "{code}");
    }
    for code in ["53300", "57P03", "08006"] {
        assert!(!refuses_setup(&AnsweredWith { code }.into()), "{code}");
    }
    assert!(!refuses_setup(&sqlx::Error::PoolTimedOut));
}

/// A table lookup whose connection the server refused as the client is configured reports a
/// refused access, and any other failed lookup leaves the table undecided, each with its cause
/// beneath.
#[test]
fn a_lookup_the_server_refuses_is_a_refused_access_and_any_other_is_undecided() {
    let connector = emitter_without_connections();
    let refused = connector.undecided_lookup(
        Report::new(sqlx::Error::from(AnsweredWith { code: "28P01" }))
            .change_context(PostgresLookupError::Request),
    );
    assert_eq!(
        refused.current_context(),
        &EntityVerificationError::Refused {
            kind: TABLE,
            name: "events".to_string(),
        }
    );
    assert_eq!(
        refused.current_context().outcome(),
        ConnectorOutcome::Misconfiguration
    );
    let undecided = connector.undecided_lookup(
        Report::new(sqlx::Error::from(AnsweredWith { code: "57P01" }))
            .change_context(PostgresLookupError::Request),
    );
    assert_eq!(
        undecided.current_context(),
        &EntityVerificationError::Unavailable {
            kind: TABLE,
            name: "events".to_string(),
        }
    );
    assert!(undecided.contains::<sqlx::Error>());
}
