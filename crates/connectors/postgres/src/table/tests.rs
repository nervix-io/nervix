//! Unit evidence for the Postgres table emitter.
//!
//! Layer: test harness.
//! - **Owns.** The table emitter's tests: its pool keys and checkouts, the native parameters each mapped type
//!   binds, the verification of its table, its inserts, their measure and their outcomes, and its
//!   writes.
//! - **Depends on.** The parent table module, connector host fixtures, SQLx's encoders and selected
//!   primitives.
//! - **Must not know.** Server graph execution, registry state or another connector implementation.

use std::num::NonZeroU32;

use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray,
    builder::{BinaryBuilder, ListBuilder},
};
use arrow_schema::{DataType, Field, Schema};
use error_stack::{AttachmentKind, FrameKind};
use nervix_connector::{DeadlineElapsed, MappedEmitterCarrier};
use nervix_primitives::sync::StdArc;

use super::*;

mod live;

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

fn config_reader(entries: &[ClientConfigEntry]) -> ClientConfigReader<'_> {
    ClientConfigReader::for_connector::<PostgresDeclarations>(entries)
}

#[test]
fn a_client_that_leaves_the_pool_keys_out_takes_their_declared_defaults() {
    let config = client_config(&[]);
    let policy = PostgresPoolPolicy::read(config_reader(&config))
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
    let config = client_config(&[
        ("pool_acquire_timeout_ms", "1500"),
        ("pool_idle_timeout_ms", "45000"),
        ("pool_max_lifetime_ms", "90000"),
        ("pool_test_before_acquire", "false"),
    ]);
    let policy = PostgresPoolPolicy::read(config_reader(&config))
        .assured("each declared value keeps its rule");
    assert_eq!(
        policy.checkout.key(),
        &ClientConfigKey::POOL_ACQUIRE_TIMEOUT
    );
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
        let config = client_config(&[(key, value)]);
        let refusal = PostgresPoolPolicy::read(config_reader(&config))
            .expect_err("the committed value breaks its declared rule");
        assert_eq!(
            refusal.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: POSTGRES.keyword()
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
    let config = client_config(&[("pool_acquire_timeout_ms", "1000")]);
    let checkout = PostgresPoolPolicy::read(config_reader(&config))
        .assured("one second is a valid deadline")
        .checkout;
    let failure = checkout_failure(
        sqlx::Error::PoolTimedOut,
        checkout,
        EmitterWriteError::NotInitialized {
            connector: POSTGRES.keyword(),
        },
    );
    let elapsed = failure
        .downcast_ref::<DeadlineElapsed>()
        .assured("the deadline stays beneath the failure's context");
    assert_eq!(elapsed.key, &ClientConfigKey::POOL_ACQUIRE_TIMEOUT);
    assert_eq!(elapsed.bound, Duration::from_secs(1));
    assert_eq!(
        first_description(&failure).as_deref(),
        Some("checking out a Postgres connection did not finish within pool_acquire_timeout_ms 1s")
    );
}

#[test]
fn any_other_checkout_failure_keeps_the_driver_cause() {
    let config = client_config(&[]);
    let checkout = PostgresPoolPolicy::read(config_reader(&config))
        .assured("every omitted key takes its declared default")
        .checkout;
    let failure = checkout_failure(
        sqlx::Error::PoolClosed,
        checkout,
        EmitterOpenError::Initialize {
            connector: POSTGRES.keyword(),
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
        format!("POSTGRES insert failed: {cause}")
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
        ["POSTGRES request failed with SQLSTATE unknown"]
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

/// A declared setup refusal fails the write as `misconfigured:`. The host shows this and retries
/// with a delay that grows from `BACKOFF` to `MAX`. A reply that the table is gone also keeps the
/// table's declared name. Other failures reported here are transient.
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
                connector: POSTGRES.keyword()
            },
            "{code}"
        );
    }
    for code in ["40001", "08006", "42804", "42P10"] {
        assert_eq!(
            failed(code).current_context(),
            &EmitterWriteError::Publish {
                connector: POSTGRES.keyword()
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
        Some("POSTGRES request failed with SQLSTATE 42501")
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
        "POSTGRES rejected record with SQLSTATE 23514"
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
        Some("POSTGRES request failed with SQLSTATE 40001")
    );

    let unanswered = PostgresWriteError::into_report(
        Report::new(PostgresWriteError::Execute(sqlx::Error::PoolClosed)),
        &events(),
    );
    assert_eq!(unanswered.downcast_ref::<ExternalErrorCode>(), None);
}

fn mapped_types(names: &[&str]) -> Vec<ColumnType> {
    names
        .iter()
        .map(|name| ColumnType {
            name: (*name).to_string(),
            is_array: name.ends_with("[]"),
        })
        .collect()
}

fn catalog(names: &[Option<&str>]) -> CatalogColumns {
    CatalogColumns {
        types: names.iter().map(|name| name.map(str::to_string)).collect(),
        arrays: names
            .iter()
            .map(|name| name.is_some_and(|name| name.ends_with("[]")))
            .collect(),
    }
}

fn bind_batch<'a>(
    batch: &'a RecordBatch,
    names: &'a [String],
    selected: &'a [usize],
) -> Bindings<'a> {
    let rows = MappedEmitterRows {
        target_columns: names,
        carriers: vec![MappedEmitterCarrier {
            batch_index: 0,
            batch,
            selected_rows: selected,
            occurred_at: Timestamp::from_unix_nanos(0),
            acknowledgements: None,
        }],
    };
    let mut outcome = PerRecordOutcome::with_capacity(selected.len());
    let bindings = Bindings::new(&rows, &mut outcome).expect("the mapped types are supported");
    assert!(outcome.into_parts().rejected.is_empty());
    bindings
}

#[test]
fn an_insert_quotes_the_table_and_checks_the_live_types_before_writing() {
    let names = ["id".to_string(), "Note".to_string()];
    let types = mapped_types(&["bigint", "text"]);
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("Note", DataType::Utf8, false),
        ])),
        vec![
            StdArc::new(Int64Array::from(vec![7])),
            StdArc::new(StringArray::from(vec!["note"])),
        ],
    )
    .expect("both mapped columns each have one row");
    let bindings = bind_batch(&batch, &names, &[0]);
    let types_sql = column_types_sql!();
    let mut connector = emitter_mapping("Sales.Orders", &names, &types);
    let statement = connector
        .insert_statement(types.clone(), &bindings)
        .expect("the insert renders");
    assert_eq!(
        statement.sql,
        format!(
            r#"WITH "column types"(types, arrays) AS ({types_sql}), written AS (INSERT INTO "Sales"."Orders" ("id", "Note") SELECT (t.value_0)::bigint, (t.value_1)::text FROM unnest($5, $6) AS t(value_0, value_1) WHERE (SELECT types FROM "column types") IS NOT DISTINCT FROM $3::text[] AND (SELECT arrays FROM "column types") IS NOT DISTINCT FROM $4::boolean[]) SELECT types, arrays FROM "column types""#
        )
    );

    connector.conflict_action = PostgresConflictAction::DoUpdate {
        target: vec!["id".to_string()],
    };
    let updating = connector
        .insert_statement(types, &bindings)
        .expect("the conflict action renders");
    assert!(
        updating.sql.ends_with(r#"IS NOT DISTINCT FROM $4::boolean[] ON CONFLICT ("id") DO UPDATE SET "Note" = EXCLUDED."Note") SELECT types, arrays FROM "column types""#),
        "{}", updating.sql,
    );
    assert!(TABLE_LOOKUP_SQL.contains(types_sql));
}

#[test]
fn the_table_lookup_names_what_is_missing_or_keeps_every_type_in_order() {
    let table = PostgresTableName::parse("sales.Orders").expect("a valid table path");
    let columns = ["id".to_string(), "note".to_string(), "times".to_string()];
    let missing = |lookup: TableLookup| match lookup.column_types(&table, &columns) {
        Ok(types) => panic!("the lookup found every column: {types:?}"),
        Err(report) => report.current_context().clone(),
    };
    assert_eq!(
        missing(TableLookup {
            exists: false,
            catalog: catalog(&[None, None, None])
        }),
        EntityVerificationError::Missing(MissingExternalEntity {
            kind: TABLE,
            name: "sales.Orders".to_string(),
        })
    );
    assert_eq!(
        missing(TableLookup {
            exists: true,
            catalog: catalog(&[Some("bigint"), None, None])
        }),
        EntityVerificationError::Missing(MissingExternalEntity {
            kind: COLUMN,
            name: "sales.Orders.note".to_string(),
        })
    );
    let shapeless = TableLookup {
        exists: true,
        catalog: catalog(&[Some("bigint")]),
    }
    .column_types(&table, &columns)
    .expect_err("one type answers three columns");
    assert!(shapeless.contains::<PostgresLookupError>());
    let found = TableLookup {
        exists: true,
        catalog: catalog(&[
            Some("bigint"),
            Some("text"),
            Some("timestamp with time zone[]"),
        ]),
    }
    .column_types(&table, &columns)
    .expect("the table has every mapped column");
    assert_eq!(
        found,
        mapped_types(&["bigint", "text", "timestamp with time zone[]"])
    );
}

#[test]
fn an_insert_answer_tells_a_run_from_a_retyped_table_and_a_lost_column() {
    let assumed = mapped_types(&["bigint", "real"]);
    assert_eq!(
        InsertAnswer::of(catalog(&[Some("bigint"), Some("real")]), &assumed)
            .expect("the answer names every type"),
        InsertAnswer::Ran
    );
    assert_eq!(
        InsertAnswer::of(
            catalog(&[Some("bigint"), Some("double precision")]),
            &assumed
        )
        .expect("the answer names every type"),
        InsertAnswer::Retyped {
            column_types: mapped_types(&["bigint", "double precision"])
        }
    );
    for lost in [&[][..], &[Some("bigint"), None], &[Some("bigint")]] {
        let error = InsertAnswer::of(catalog(lost), &assumed)
            .expect_err("an answer without every type lost a column");
        assert!(matches!(
            error.current_context(),
            PostgresWriteError::ColumnGone
        ));
        assert!(error.current_context().changes_the_table());
    }
}

#[test]
fn connection_options_read_the_declared_tls_policy() {
    let refusal = match connect_options(
        "postgres://127.0.0.1/nervix?sslmode=require",
        config_reader(&[]),
    ) {
        Ok(_) => panic!("only a declared policy connects"),
        Err(refusal) => refusal,
    };
    assert!(matches!(
        refusal.current_context(),
        EmitterOpenError::InvalidConfiguration { .. }
    ));
    assert!(refusal.contains::<nervix_models::ClientConfigSchemaError>());
    connect_options(
        "postgres://127.0.0.1/nervix?ssl-mode=verify-full",
        config_reader(&[]),
    )
    .expect("the driver's alias spells the same declared option");
}

#[test]
fn malformed_addresses_keep_the_url_parsers_refusal() {
    let Err(report) = connect_options(
        "postgres://[bad]/events?sslmode=disable",
        config_reader(&[]),
    ) else {
        panic!("the URL parser must refuse the malformed host");
    };
    assert!(matches!(
        report.current_context(),
        EmitterOpenError::InvalidConfiguration { .. }
    ));
    assert_eq!(
        report.downcast_ref::<url::ParseError>(),
        Some(&url::ParseError::InvalidIpv6Address)
    );
}

#[test]
fn invalid_driver_options_keep_the_sqlx_refusal() {
    let address = "postgres://user:fixture-secret@localhost/events?sslmode=disable&port=invalid";
    let Err(report) = connect_options(address, config_reader(&[])) else {
        panic!("SQLx must refuse the nonnumeric port");
    };
    assert!(matches!(
        report.current_context(),
        EmitterOpenError::InvalidConfiguration { .. }
    ));
    assert!(matches!(
        report.downcast_ref::<sqlx::Error>(),
        Some(sqlx::Error::Configuration(cause)) if cause.is::<std::num::ParseIntError>()
    ));
    assert!(!format!("{report:#}").contains("fixture-secret"));
}

#[test]
fn tls_configuration_refusals_keep_their_typed_causes() {
    let config = [ClientConfigEntry {
        key: "tls_cert_file".to_string(),
        value: "cert.pem".to_string(),
    }];
    let Err(verification) = connect_options(
        "postgres://localhost/events?sslmode=disable",
        config_reader(&config),
    ) else {
        panic!("a TLS file requires certificate verification");
    };
    assert!(matches!(
        verification.downcast_ref::<PostgresConfigurationError>(),
        Some(PostgresConfigurationError::TlsFilesRequireVerification)
    ));
    let Err(identity) = connect_options(
        "postgres://localhost/events?sslmode=verify-full",
        config_reader(&config),
    ) else {
        panic!("a client certificate requires its private key");
    };
    assert!(matches!(
        identity.downcast_ref::<ClientConfigError>(),
        Some(ClientConfigError::IncompleteTlsIdentity)
    ));
}

#[nervix_primitives::test]
async fn a_pool_with_no_address_names_the_missing_key() {
    let Err(report) = PostgresPool::open(&[], pool_bounds(), &Executor::default()).await else {
        panic!("the address is required before the pool opens");
    };
    assert!(matches!(
        report.downcast_ref::<ClientConfigSchemaError>(),
        Some(ClientConfigSchemaError::MissingRequired { key }) if *key == postgres_decl::ADDR.name
    ));
}

#[test]
fn mapped_field_uses_the_connector_namespace_and_preserves_column_spelling() {
    let path = PostgresTableEmitter::mapped_field("Order ID");
    assert_eq!(path.as_str(), "postgres.Order ID");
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

fn encoded_check(statement: &InsertStatement, columns: &[String]) -> [usize; 4] {
    let types: Vec<_> = statement
        .column_types
        .iter()
        .map(|ty| ty.name.as_str())
        .collect();
    let arrays: Vec<_> = statement
        .column_types
        .iter()
        .map(|ty| ty.is_array)
        .collect();
    [
        encoded_parameter(&statement.table.as_str()),
        encoded_parameter(&columns),
        encoded_parameter(&types.as_slice()),
        encoded_parameter(&arrays.as_slice()),
    ]
}

fn emitter_mapping(table: &str, columns: &[String], types: &[ColumnType]) -> PostgresTableEmitter {
    let mut emitter = emitter_without_connections();
    emitter.table = PostgresTableName::parse(table).expect("the test table name is valid");
    emitter.columns = columns.to_vec();
    emitter.column_types = Some(types.to_vec());
    emitter
}

#[test]
fn the_size_scenarios_three_rows_measure_the_limit_it_declares() {
    let names = ["seq".to_string(), "note".to_string()];
    let types = mapped_types(&["bigint", "text"]);
    let connector = emitter_mapping("limit_a_t0192a1b2c3d4e5f60718293a4b5c6d7e", &names, &types);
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
    .expect("both mapped columns have three rows");
    let bindings = bind_batch(&batch, &names, &[0, 1, 2]);
    let statement = connector
        .insert_statement(types, &bindings)
        .expect("the insert renders");
    let expected = statement.sql.len()
        + encoded_check(&statement, &names).into_iter().sum::<usize>()
        + encoded_parameter(&[1_i64, 2, 3].as_slice())
        + encoded_parameter(&["abc", "abc", "abc"].as_slice());
    let inserts = UnnestInserts {
        statement,
        bindings: &bindings,
    };
    assert_eq!(inserts.measure(0..3), count(expected));
    assert_eq!(inserts.measure(0..3), 1036);
}

const TEXT_PIECES: [&str; 8] = ["a", "Z", "'", "\"", "\\", "é", "日", "😀"];

#[derive(Debug, bolero::TypeGenerator)]
struct InsertCase {
    #[generator(bolero::generator::produce_with::<Vec<InsertRow>>().len(1_usize..=8))]
    rows: Vec<InsertRow>,
}

#[derive(Debug, bolero::TypeGenerator)]
struct InsertRow {
    number: Option<i64>,
    name: Option<Vec<u8>>,
    blobs: Option<Vec<Option<Vec<u8>>>>,
}

impl InsertRow {
    fn text(&self) -> Option<String> {
        let name = self.name.as_ref()?;
        let mut text = String::new();
        for byte in name {
            text.push_str(TEXT_PIECES[usize::from(*byte) % TEXT_PIECES.len()]);
        }
        Some(text)
    }
}

impl InsertCase {
    fn batch(&self, names: &[String]) -> RecordBatch {
        let mut blobs = ListBuilder::new(BinaryBuilder::new());
        for row in &self.rows {
            if let Some(elements) = &row.blobs {
                for element in elements {
                    blobs.values().append_option(element.as_deref());
                }
            }
            blobs.append(row.blobs.is_some());
        }
        let blobs = blobs.finish();
        let schema = Schema::new(vec![
            Field::new(&names[0], DataType::Int64, true),
            Field::new(&names[1], DataType::Utf8, true),
            Field::new(&names[2], blobs.data_type().clone(), true),
        ]);
        let numbers: Vec<_> = self.rows.iter().map(|row| row.number).collect();
        let texts: Vec<_> = self.rows.iter().map(InsertRow::text).collect();
        let columns: Vec<ArrayRef> = vec![
            StdArc::new(Int64Array::from(numbers)),
            StdArc::new(StringArray::from(texts)),
            StdArc::new(blobs),
        ];
        RecordBatch::try_new(StdArc::new(schema), columns).expect("the fixture columns agree")
    }

    /// The argument bytes as SQLx would encode the logical values of this run of rows.
    fn encoded_parameters(&self, rows: Range<usize>) -> Vec<usize> {
        let rows = &self.rows[rows];
        let numbers: Vec<_> = rows.iter().map(|row| row.number).collect();
        let texts: Vec<_> = rows.iter().map(InsertRow::text).collect();
        let mut blobs = Vec::new();
        let mut first = Vec::new();
        let mut last = Vec::new();
        for row in rows {
            if let Some(elements) = &row.blobs {
                first.push(Some(i32::try_from(blobs.len() + 1).expect("bounded case")));
                blobs.extend(elements.iter().map(|element| element.as_deref()));
                last.push(Some(i32::try_from(blobs.len()).expect("bounded case")));
            } else {
                first.push(None);
                last.push(None);
            }
        }
        vec![
            encoded_parameter(&numbers.as_slice()),
            encoded_parameter(&texts.as_slice()),
            encoded_parameter(&blobs.as_slice()),
            encoded_parameter(&first.as_slice()),
            encoded_parameter(&last.as_slice()),
        ]
    }
}

/// The PostgreSQL Bind framing is outside the configured payload measure. Check that the
/// measured statement and arguments still bound the whole Bind message.
fn bind_message_bytes(parameters: &[usize]) -> usize {
    let statement_name = "sqlx_s_".len() + 10 + 1;
    let count = parameters.len();
    let mut bytes = 1 + 4 + 1 + statement_name + 2 + 2 * count + 2 + 2 + 2;
    for parameter in parameters {
        bytes += 4 + parameter;
    }
    bytes
}

#[test]
fn bolero_measured_inserts_are_the_statement_and_arrays_the_driver_encodes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<InsertCase>()
        .for_each(|case| {
            let names = [
                "id".to_string(),
                "note".to_string(),
                "byte chunks".to_string(),
            ];
            let types = mapped_types(&["bigint", "text", "bytea[]"]);
            let connector = emitter_mapping("Sales.Orders", &names, &types);
            let batch = case.batch(&names);
            let selected: Vec<_> = (0..batch.num_rows()).collect();
            let bindings = bind_batch(&batch, &names, &selected);
            let statement = connector
                .insert_statement(types, &bindings)
                .expect("the insert renders");
            let check = encoded_check(&statement, &names);
            let inserts = UnnestInserts {
                statement,
                bindings: &bindings,
            };
            for start in 0..case.rows.len() {
                for end in start + 1..=case.rows.len() {
                    let mut parameters = check.to_vec();
                    parameters.extend(case.encoded_parameters(start..end));
                    let encoded = inserts.statement.sql.len() + parameters.iter().sum::<usize>();
                    let measured = inserts.measure(start..end);
                    assert_eq!(measured, count(encoded), "rows {start}..{end}");
                    assert!(measured >= count(bind_message_bytes(&parameters)));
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
                        connector: POSTGRES.keyword(),
                    },
                    ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                        EmitterWriteError::Publish {
                            connector: POSTGRES.keyword(),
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
            connector: POSTGRES.keyword(),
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
        decimals: Vec::new(),
        column_types: Some(mapped_types(&["bigint"])),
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

#[nervix_primitives::test]
async fn an_unsupported_mapping_fails_the_publish_with_its_typed_cause() {
    let mut connector = emitter_without_connections();
    let data_type = DataType::Duration(arrow_schema::TimeUnit::Nanosecond);
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new("seq", data_type, false)])),
        vec![StdArc::new(arrow_array::DurationNanosecondArray::from(
            vec![1, 2],
        ))],
    )
    .assured("both rows have the fixture's duration type");
    let target_columns = ["seq".to_string()];
    let outcome = connector
        .publish(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &[0, 1],
                occurred_at: Timestamp::from_unix_nanos(5),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts();
    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    assert!(outcome.lost_in_flight.is_empty());
    let failure = outcome
        .infrastructure_error
        .assured("the bind failed before writing any row");
    assert!(matches!(
        failure.current_context(),
        EmitterWriteError::Publish { .. }
    ));
    assert!(failure.contains::<bindings::UnsupportedMappedColumn>());
    assert!(
        !failure.contains::<PostgresWriteError>(),
        "the emitter never reached the pool"
    );
}

/// A pool that opened no connection, whose every checkout the port it names refuses until the
/// checkout runs out of its deadline.
fn refused_pool() -> PostgresPool {
    let config = client_config(&[("pool_acquire_timeout_ms", "200")]);
    let reader = config_reader(&config);
    let PostgresConnectionOptions { driver, statement } = connect_options(
        "postgres://nervix@127.0.0.1:1/nervix?sslmode=disable",
        reader,
    )
    .expect("the address is a valid Postgres URL");
    let policy = PostgresPoolPolicy::read(reader).expect("the declared checkout deadline is valid");
    let bounds =
        ClientPoolBounds::new(0, NonZeroU32::MIN).expect("an empty minimum fits any maximum");
    PostgresPool {
        tls_files: PostgresTlsFiles::new(&driver, Executor::default()),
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
        decimals: Vec::new(),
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
            connector: POSTGRES.keyword()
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
    assert_eq!(elapsed.key, &ClientConfigKey::POOL_ACQUIRE_TIMEOUT);
    assert_eq!(elapsed.bound, Duration::from_millis(200));
    let published = waits.observations();
    assert_eq!(
        (published.begun, published.ended),
        (1, 1),
        "the checkout the pool did not answer at once published one wait and ended it"
    );
    assert_eq!(published.waiting_since, None);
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
