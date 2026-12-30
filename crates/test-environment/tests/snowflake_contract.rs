//! Outside the layer order: standalone contract suite for the local Snowflake SQL API v2 test
//! service (Fakesnow 0.15.0 behind verified nginx TLS) and independent scripted HTTPS peer.
//!
//! - **Owns.** End-to-end verification of cold start, reuse, simultaneous isolated scopes, TLS
//!   trust enforcement, external-origin refusal, Epic probe assertions, `requestId` + `retry=true`
//!   idempotency after discarded replies, `NOT NULL` 422 refusal, column-metadata scale guard,
//!   async status & deterministic cancellation (`SQLSTATE 57014`), 10,050-row gzip continuation,
//!   array values/lengths/positions, cleanup on every ending, the recording front and independent
//!   scripted HTTPS cases.
//! - **Depends on.** `nervix_test_environment` (`DependencyEnvironment` and `snowflake`).
//! - **Must not know.** Nervix Snowflake connector plans, graph construction or runtime internals.

use std::{collections::BTreeMap, time::Duration};

use error_stack::{Report, Result};
use http::StatusCode;
use nervix_primitives::task::JoinSet;
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment, SNOWFLAKE_ADDR,
    snowflake::{
        BindingValue, CompletedStatement, ExecutionOptions, FrontAnswer, InsertIntervention,
        SYNTHETIC_BEARER_TOKEN, ScriptedReply, ScriptedSnowflakeServer, SnowflakeClient,
        SnowflakeClientError, SnowflakeFront, SnowflakeOperation, SnowflakeReadiness,
        SnowflakeScope, SnowflakeService, SnowflakeTimestampNanos, StatementOutcome,
        StatementRequest, StructuredArrayExpectation, contains_secret, generate_scripted_tls,
        validate_exact_decimal_json_array, validate_structured_array_metadata,
    },
};
use uuid::Uuid;

#[nervix_primitives::test]
async fn snowflake_ephemeral_contract_suite() {
    let mut environment = DependencyEnvironment::new(
        format!("sf{}", Uuid::now_v7().simple()),
        ContainerMode::Ephemeral,
    );
    let result = async {
        let service = environment.start_snowflake().await.map_err(io_to_client)?;
        assert_eq!(
            environment
                .endpoints()
                .get(SNOWFLAKE_ADDR)
                .map_err(io_to_client)?,
            service.origin()
        );
        // Repeat start is idempotent and returns the same origin.
        let again = environment.start_snowflake().await.map_err(io_to_client)?;
        assert_eq!(again.origin(), service.origin());

        verify_tls_and_origin_guards(&service).await?;
        verify_parameters_are_not_stripped_by_proxy(&service).await?;
        verify_simultaneous_isolated_scopes(&service).await?;
        verify_epic_probe_and_idempotency(&service).await?;
        verify_async_cancellation_and_gzip_continuation(&service).await?;
        verify_live_array_coverage_and_documented_gaps(&service).await?;
        verify_recording_front(&service).await?;
        verify_cleanup_after_failure(&service).await?;
        Ok::<(), Report<SnowflakeClientError>>(())
    }
    .await;

    let shutdown = environment.shutdown().await;
    assert!(
        result.is_ok(),
        "Snowflake ephemeral contract suite failed: {result:#?}"
    );
    assert!(
        shutdown.is_ok(),
        "Snowflake ephemeral environment teardown failed: {shutdown:#?}"
    );
}

#[nervix_primitives::test]
async fn snowflake_reusable_mode_reuses_service_across_environments() {
    let mut first_env = DependencyEnvironment::new(
        format!("sfr1{}", &Uuid::now_v7().simple().to_string()[..12]),
        ContainerMode::Reusable,
    );
    let first_origin = async {
        let service = first_env.start_snowflake().await.map_err(io_to_client)?;
        let scope = service.create_scope("reuse_first", 1).await?;
        let table = scope.qualified_table("PING")?;
        scope
            .execute_ok(StatementRequest::new(format!(
                "CREATE TABLE {table} (ID INTEGER NOT NULL)"
            )))
            .await?;
        scope
            .execute_ok(StatementRequest::new(format!(
                "INSERT INTO {table} VALUES (1)"
            )))
            .await?;
        let count = scope
            .execute_ok(StatementRequest::new(format!(
                "SELECT COUNT(*) FROM {table}"
            )))
            .await?;
        assert_eq!(count.data, vec![vec![Some("1".to_string())]]);
        scope.cleanup().await?;
        Ok::<String, Report<SnowflakeClientError>>(service.origin().to_string())
    }
    .await;
    let first_shutdown = first_env.shutdown().await;
    let first_origin = first_origin.expect("first reusable Snowflake run should succeed");
    first_shutdown.expect("first reusable shutdown should succeed");

    let mut second_env = DependencyEnvironment::new(
        format!("sfr2{}", &Uuid::now_v7().simple().to_string()[..12]),
        ContainerMode::Reusable,
    );
    let second_origin = async {
        let service = second_env.start_snowflake().await.map_err(io_to_client)?;
        let scope = service.create_scope("reuse_second", 2).await?;
        let table = scope.qualified_table("PING")?;
        scope
            .execute_ok(StatementRequest::new(format!(
                "CREATE TABLE {table} (ID INTEGER NOT NULL)"
            )))
            .await?;
        let answer = scope.execute_ok(StatementRequest::new("SELECT 1")).await?;
        assert_eq!(answer.data, vec![vec![Some("1".to_string())]]);
        scope.cleanup().await?;
        Ok::<String, Report<SnowflakeClientError>>(service.origin().to_string())
    }
    .await;
    let second_shutdown = second_env.shutdown().await;
    let second_origin = second_origin.expect("second reusable Snowflake run should succeed");
    second_shutdown.expect("second reusable shutdown should succeed");

    assert_eq!(
        first_origin, second_origin,
        "ContainerMode::Reusable should attach to the same running Snowflake TLS front"
    );
}

#[nervix_primitives::test]
async fn snowflake_scripted_https_peer_covers_fakesnow_gaps_and_structured_arrays() {
    verify_scripted_auth_throttling_and_outcomes().await;
    verify_scripted_truncated_body_and_malformed_metadata().await;
    verify_scripted_nanosecond_timestamps_including_pre_epoch().await;
    verify_scripted_structured_array_metadata_and_negative_checks().await;
    verify_fixture_startup_refusal_without_secret_leak().await;
}

async fn verify_tls_and_origin_guards(
    service: &SnowflakeService,
) -> Result<(), SnowflakeClientError> {
    // External hosts are structurally refused without ever opening a socket.
    let external = SnowflakeClient::new(
        "https://account.snowflakecomputing.com:443",
        service.ca_pem(),
        SYNTHETIC_BEARER_TOKEN,
    );
    assert!(matches!(
        external.err().as_ref().map(Report::current_context),
        Some(SnowflakeClientError::NonLocalOrigin)
    ));

    // A client trusting a different CA is rejected at TLS handshake.
    let (other_ca_pem, _) = generate_scripted_tls().map_err(io_to_client)?;
    let untrusted_client =
        SnowflakeClient::new(service.origin(), &other_ca_pem, SYNTHETIC_BEARER_TOKEN)?;
    let err = untrusted_client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions::default(),
        )
        .await
        .expect_err("client with wrong CA must be rejected by verified TLS");
    assert!(matches!(
        err.current_context(),
        SnowflakeClientError::Transport
    ));
    let diagnostic = format!("{err:#} {untrusted_client:?}");
    assert!(
        !contains_secret(diagnostic.as_bytes()),
        "TLS failure diagnostic must not contain bearer token"
    );
    Ok(())
}

async fn verify_parameters_are_not_stripped_by_proxy(
    service: &SnowflakeService,
) -> Result<(), SnowflakeClientError> {
    let client = service.client()?;
    let request = StatementRequest::new("SELECT 1").with_parameters(BTreeMap::from([(
        "MULTI_STATEMENT_COUNT".to_string(),
        "1".to_string(),
    )]));
    let failure = client
        .execute(&request, &ExecutionOptions::default())
        .await?
        .into_rejected()?;
    assert_eq!(failure.status, StatusCode::BAD_REQUEST);
    assert_eq!(failure.code.as_deref(), Some("390000"));
    Ok(())
}

async fn verify_simultaneous_isolated_scopes(
    service: &SnowflakeService,
) -> Result<(), SnowflakeClientError> {
    let scope_a = service.create_scope("iso_a", 1).await?;
    let scope_b = service.create_scope("iso_b", 1).await?;
    assert_ne!(scope_a.database(), scope_b.database());

    let mut tasks = JoinSet::new();
    let table_a = scope_a.qualified_table("SharedName")?;
    let table_b = scope_b.qualified_table("SharedName")?;

    let client_a = service.client()?;
    let db_a = scope_a.database().to_string();
    let sch_a = scope_a.schema().to_string();
    tasks.spawn(async move {
        populate_isolated_table(&client_a, &db_a, &sch_a, &table_a, "from-scope-a").await
    });

    let client_b = service.client()?;
    let db_b = scope_b.database().to_string();
    let sch_b = scope_b.schema().to_string();
    tasks.spawn(async move {
        populate_isolated_table(&client_b, &db_b, &sch_b, &table_b, "from-scope-b").await
    });

    let mut observed = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        observed.push(joined.expect("scope task should not panic")?);
    }
    observed.sort();
    assert_eq!(observed, vec!["from-scope-a", "from-scope-b"]);

    scope_a.cleanup().await?;
    scope_b.cleanup().await?;
    Ok(())
}

async fn populate_isolated_table(
    client: &SnowflakeClient,
    database: &str,
    schema: &str,
    table: &str,
    marker: &str,
) -> Result<String, SnowflakeClientError> {
    let ddl = StatementRequest::new(format!("CREATE TABLE {table} (TAG VARCHAR NOT NULL)"))
        .with_scope(database, schema);
    client
        .execute(&ddl, &ExecutionOptions::default())
        .await?
        .into_completed()?;
    let insert = StatementRequest::new(format!("INSERT INTO {table} (TAG) VALUES (?)"))
        .with_scope(database, schema)
        .with_bindings(vec![BindingValue::text(marker)]);
    client
        .execute(&insert, &ExecutionOptions::default())
        .await?
        .into_completed()?;
    let query =
        StatementRequest::new(format!("SELECT TAG FROM {table}")).with_scope(database, schema);
    let completed = client
        .execute(&query, &ExecutionOptions::default())
        .await?
        .into_completed()?;
    assert_eq!(completed.data.len(), 1);
    Ok(completed.data[0][0].clone().expect("non-null marker"))
}

async fn verify_epic_probe_and_idempotency(
    service: &SnowflakeService,
) -> Result<(), SnowflakeClientError> {
    let scope = service.create_scope("epic_probe", 1).await?;
    let probe_result = async {
        verify_typed_values_probe(&scope).await?;
        verify_ordered_device_lookup_and_aggregate(&scope).await?;
        verify_discarded_reply_idempotency_and_guards(service, &scope).await?;
        Ok::<(), Report<SnowflakeClientError>>(())
    }
    .await;
    let cleanup = scope.cleanup().await;
    probe_result?;
    cleanup?;
    Ok(())
}

async fn verify_typed_values_probe(scope: &SnowflakeScope) -> Result<(), SnowflakeClientError> {
    let table = scope.qualified_table("MixedCase")?;
    scope
        .execute_ok(StatementRequest::new(format!(
            "CREATE TABLE {table} (ID INTEGER NOT NULL, TXT VARCHAR, AMT NUMBER(30,9), BIG \
             NUMBER(20,0), RAW_BYTES BINARY, RATIO DOUBLE)"
        )))
        .await?;

    let insert = StatementRequest::new(format!(
        "INSERT INTO {table} (ID, TXT, AMT, BIG, RAW_BYTES, RATIO) VALUES (?, ?, ?, ?, \
         TO_BINARY(?, 'HEX'), ?), (?, ?, ?, ?, TO_BINARY(?, 'HEX'), ?), (?, ?, ?, ?, TO_BINARY(?, \
         'HEX'), ?), (?, ?, ?, ?, TO_BINARY(?, 'HEX'), ?)"
    ))
    .with_bindings(vec![
        BindingValue::fixed("1"),
        BindingValue::text("O'Reilly — 日本語"),
        BindingValue::fixed("123456789012345678901.123456789"),
        BindingValue::fixed("18446744073709551615"),
        BindingValue::text("00ABFFC0"),
        BindingValue::real("1.0000000000000002"),
        BindingValue::fixed("2"),
        BindingValue::text(""),
        BindingValue::fixed("0.000000000"),
        BindingValue::fixed("0"),
        BindingValue::text("00"),
        BindingValue::real("1.0"),
        BindingValue::fixed("3"),
        BindingValue::text("null"),
        BindingValue::fixed_null(),
        BindingValue::fixed_null(),
        BindingValue::text_null(),
        BindingValue::real_null(),
        BindingValue::fixed("4"),
        BindingValue::text_null(),
        BindingValue::fixed_null(),
        BindingValue::fixed_null(),
        BindingValue::text_null(),
        BindingValue::real_null(),
    ]);
    scope.execute_ok(insert).await?;

    let read = scope
        .execute_ok(StatementRequest::new(format!(
            "SELECT ID, TXT, AMT, BIG, RAW_BYTES, RATIO FROM {table} ORDER BY ID"
        )))
        .await?;
    assert_eq!(read.data.len(), 4);
    assert_eq!(read.data[0][0].as_deref(), Some("1"));
    assert_eq!(read.data[0][1].as_deref(), Some("O'Reilly — 日本語"));
    assert_eq!(
        read.data[0][2].as_deref(),
        Some("123456789012345678901.123456789")
    );
    assert_eq!(read.data[0][3].as_deref(), Some("18446744073709551615"));
    assert_eq!(read.data[0][4].as_deref(), Some("00ABFFC0"));
    let f1: f64 = read.data[0][5]
        .as_deref()
        .expect("ratio 1")
        .parse()
        .expect("parse f64");
    let f2: f64 = read.data[1][5]
        .as_deref()
        .expect("ratio 2")
        .parse()
        .expect("parse f64");
    assert_ne!(f1.to_bits(), f2.to_bits(), "float distinction must hold");
    assert_eq!(f1, 1.0000000000000002_f64);
    assert_eq!(f2, 1.0_f64);

    // Distinctness of empty string "", literal text "null", and SQL NULL.
    assert_eq!(read.data[1][1].as_deref(), Some(""));
    assert_eq!(read.data[2][1].as_deref(), Some("null"));
    assert_eq!(read.data[3][1], None);
    Ok(())
}

async fn verify_ordered_device_lookup_and_aggregate(
    scope: &SnowflakeScope,
) -> Result<(), SnowflakeClientError> {
    let devices = scope.qualified_table("DEVICES")?;
    scope
        .execute_ok(StatementRequest::new(format!(
            "CREATE TABLE {devices} (DEVICE_ID INTEGER NOT NULL, LABEL VARCHAR NOT NULL, WEIGHT \
             INTEGER NOT NULL)"
        )))
        .await?;
    scope
        .execute_ok(StatementRequest::new(format!(
            "INSERT INTO {devices} (DEVICE_ID, LABEL, WEIGHT) VALUES (2, 'South', 10), (5, \
             'North', 25)"
        )))
        .await?;

    // Ordered lookup over (5, 4, 2, 5) preserving duplicates, input order, and SQL NULL for 4.
    let lookup_sql = format!(
        "WITH KEYS(POS, DEVICE_ID) AS (SELECT COLUMN1, COLUMN2 FROM VALUES (1, 5), (2, 4), (3, \
         2), (4, 5)) SELECT K.POS, K.DEVICE_ID, D.LABEL FROM KEYS K LEFT JOIN {devices} D ON \
         D.DEVICE_ID = K.DEVICE_ID ORDER BY K.POS"
    );
    let lookup = scope.execute_ok(StatementRequest::new(lookup_sql)).await?;
    let labels: Vec<Option<&str>> = lookup.data.iter().map(|row| row[2].as_deref()).collect();
    assert_eq!(
        labels,
        vec![Some("North"), None, Some("South"), Some("North")]
    );

    // Aggregate over the same batch lookup keys.
    let aggregate_sql = format!(
        "WITH KEYS(DEVICE_ID) AS (SELECT COLUMN1 FROM VALUES (5), (4), (2), (5)) SELECT \
         COUNT(D.LABEL) AS MATCHED, COALESCE(SUM(D.WEIGHT), 0) AS TOTAL_WEIGHT FROM KEYS K LEFT \
         JOIN {devices} D ON D.DEVICE_ID = K.DEVICE_ID"
    );
    let aggregate = scope
        .execute_ok(StatementRequest::new(aggregate_sql))
        .await?;
    assert_eq!(
        aggregate.data,
        vec![vec![Some("3".to_string()), Some("60".to_string())]]
    );
    Ok(())
}

async fn verify_discarded_reply_idempotency_and_guards(
    service: &SnowflakeService,
    scope: &SnowflakeScope,
) -> Result<(), SnowflakeClientError> {
    let client = service.client()?;
    let table = scope.qualified_table("IDEMPOTENCY")?;
    scope
        .execute_ok(StatementRequest::new(format!(
            "CREATE TABLE {table} (ID INTEGER NOT NULL, AMT NUMBER(30,9) NOT NULL)"
        )))
        .await?;

    let insert = StatementRequest::new(format!(
        "INSERT INTO {table} (ID, AMT) VALUES (1, 10.123456789), (2, 20.987654321)"
    ))
    .with_scope(scope.database(), scope.schema());

    // Submit with requestId R1 and discard the HTTP response body after submission.
    let request_id_1 = Uuid::now_v7().to_string();
    let discarded_status = client
        .submit_and_discard_body(
            &insert,
            &ExecutionOptions {
                request_id: Some(request_id_1.clone()),
                retry: false,
                ..ExecutionOptions::default()
            },
        )
        .await?;
    assert_eq!(discarded_status, StatusCode::OK);

    // Replay with the same requestId and retry=true -> still exactly 1 effect (2 rows).
    client
        .execute(
            &insert,
            &ExecutionOptions {
                request_id: Some(request_id_1),
                retry: true,
                ..ExecutionOptions::default()
            },
        )
        .await?
        .into_completed()?;
    let count_after_replay = scope
        .execute_ok(StatementRequest::new(format!(
            "SELECT COUNT(*) FROM {table}"
        )))
        .await?;
    assert_eq!(count_after_replay.data, vec![vec![Some("2".to_string())]]);

    // Distinct requestId permits an identical new write -> 4 rows total.
    let request_id_2 = Uuid::now_v7().to_string();
    client
        .execute(
            &insert,
            &ExecutionOptions {
                request_id: Some(request_id_2),
                retry: false,
                ..ExecutionOptions::default()
            },
        )
        .await?
        .into_completed()?;
    let count_after_distinct = scope
        .execute_ok(StatementRequest::new(format!(
            "SELECT COUNT(*) FROM {table}"
        )))
        .await?;
    assert_eq!(count_after_distinct.data, vec![vec![Some("4".to_string())]]);

    // Failed single statement with missing NOT NULL value -> HTTP 422 (100072, 22000), count 4.
    let null_failure = scope
        .execute(
            StatementRequest::new(format!(
                "INSERT INTO {table} (ID, AMT) VALUES (3, 1.0), (NULL, 2.0)"
            )),
            &ExecutionOptions::default(),
        )
        .await?
        .into_rejected()?;
    assert_eq!(null_failure.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(null_failure.code.as_deref(), Some("100072"));
    assert_eq!(null_failure.sql_state.as_deref(), Some("22000"));
    let count_after_null = scope
        .execute_ok(StatementRequest::new(format!(
            "SELECT COUNT(*) FROM {table}"
        )))
        .await?;
    assert_eq!(count_after_null.data, vec![vec![Some("4".to_string())]]);

    // Column-metadata guard comparing against an incorrect scale returns HTTP 200 with 0 rows.
    let guard_sql = format!(
        "INSERT INTO {table} (ID, AMT) SELECT 99, 12.34 WHERE EXISTS ( SELECT 1 FROM \
         \"{}\".INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = \
         'IDEMPOTENCY' AND COLUMN_NAME = 'AMT' AND NUMERIC_SCALE = 2 )",
        scope.database(),
        scope.schema()
    );
    let guard_result = scope.execute_ok(StatementRequest::new(guard_sql)).await?;
    assert_eq!(guard_result.data, vec![vec![Some("0".to_string())]]);
    let count_after_guard = scope
        .execute_ok(StatementRequest::new(format!(
            "SELECT COUNT(*) FROM {table}"
        )))
        .await?;
    assert_eq!(count_after_guard.data, vec![vec![Some("4".to_string())]]);

    // Missing-object error -> HTTP 422 (002003, 42S02).
    let missing_table = scope.qualified_table("DOES_NOT_EXIST")?;
    let missing_failure = scope
        .execute(
            StatementRequest::new(format!("SELECT * FROM {missing_table}")),
            &ExecutionOptions::default(),
        )
        .await?
        .into_rejected()?;
    assert_eq!(missing_failure.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(missing_failure.code.as_deref(), Some("002003"));
    assert_eq!(missing_failure.sql_state.as_deref(), Some("42S02"));
    Ok(())
}

async fn verify_async_cancellation_and_gzip_continuation(
    service: &SnowflakeService,
) -> Result<(), SnowflakeClientError> {
    let client = service.client()?;

    // Async execution: 202 -> poll to 200.
    let submitted = client
        .execute(
            &StatementRequest::new("SELECT 42 AS ANSWER"),
            &ExecutionOptions {
                async_exec: true,
                ..ExecutionOptions::default()
            },
        )
        .await?
        .into_running()?;
    assert_eq!(submitted.code, "333334");
    let completed = loop {
        nervix_primitives::task::consume_budget().await;
        match client.statement_status(&submitted.statement_handle).await? {
            StatementOutcome::Completed(done) => break done,
            StatementOutcome::Running(_) => {
                nervix_primitives::time::sleep(Duration::from_millis(50)).await;
            }
            StatementOutcome::Rejected(failure) => {
                panic!("async SELECT 42 unexpectedly failed: {failure:?}");
            }
        }
    };
    assert_eq!(completed.data, vec![vec![Some("42".to_string())]]);

    // Deterministic cancellation using a genuinely long-running valid SQL query (`SYSTEM$WAIT` is
    // not implemented in Fakesnow 0.15.0).
    let slow = client
        .execute(
            &StatementRequest::new(
                "SELECT COUNT(*) FROM TABLE(GENERATOR(ROWCOUNT => 20000000)) WHERE \
                 SHA2(TO_VARCHAR(SEQ4()), 256) != ''",
            ),
            &ExecutionOptions {
                async_exec: true,
                ..ExecutionOptions::default()
            },
        )
        .await?
        .into_running()?;
    let observed_running = client
        .statement_status(&slow.statement_handle)
        .await?
        .into_running()?;
    assert_eq!(observed_running.code, "333334");
    assert_eq!(observed_running.sql_state.as_deref(), Some("00000"));

    let cancel = client.cancel_statement(&slow.statement_handle).await?;
    assert_eq!(cancel.code, "000000");

    // A cancellation that arrives before Fakesnow's engine has begun the query interrupts nothing.
    // The query then runs to its end before its status says that it was cancelled.
    let cancel_deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(60);
    let (cancel_code, cancel_sql_state) = loop {
        nervix_primitives::task::consume_budget().await;
        match client.statement_status(&slow.statement_handle).await? {
            StatementOutcome::Running(status) => {
                if status.code != "333334"
                    || nervix_primitives::time::Instant::now() >= cancel_deadline
                {
                    break (Some(status.code), status.sql_state);
                }
            }
            StatementOutcome::Rejected(failure) => {
                break (failure.code, failure.sql_state);
            }
            StatementOutcome::Completed(done) => {
                panic!("canceled async statement unexpectedly completed: {done:?}");
            }
        }
        nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(cancel_code.as_deref(), Some("000604"));
    assert_eq!(cancel_sql_state.as_deref(), Some("57014"));

    // All 10,050 ordered rows across gzip continuation.
    let first_page = client
        .execute(
            &StatementRequest::new(
                "SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 10050)) ORDER BY N",
            ),
            &ExecutionOptions {
                accept_gzip: true,
                ..ExecutionOptions::default()
            },
        )
        .await?
        .into_completed()?;
    assert_eq!(first_page.metadata.num_rows, 10_050);
    assert_eq!(first_page.metadata.partition_info.len(), 2);
    assert_eq!(first_page.metadata.partition_info[0].row_count, 10_000);
    assert_eq!(first_page.metadata.partition_info[1].row_count, 50);

    let all_rows = client.fetch_all_rows(&first_page).await?;
    assert!(
        all_rows.gzip_partitions.contains(&1),
        "continuation partition 1 must arrive gzip-compressed on the wire: {:?}",
        all_rows.gzip_partitions
    );
    assert_eq!(all_rows.rows.len(), 10_050);
    for (expected, row) in all_rows.rows.iter().enumerate() {
        assert_eq!(
            row.as_slice(),
            &[Some(expected.to_string())],
            "row at position {expected} lost, reordered, or duplicated"
        );
    }
    Ok(())
}

async fn verify_live_array_coverage_and_documented_gaps(
    service: &SnowflakeService,
) -> Result<(), SnowflakeClientError> {
    let scope = service.create_scope("arrays", 1).await?;
    let outcome = async {
        let table = scope.qualified_table("ARRAY_CASES")?;
        scope
            .execute_ok(StatementRequest::new(format!(
                "CREATE TABLE {table} (ID INTEGER NOT NULL, TRIPLE ARRAY(NUMBER(20,0)), RAGGED \
                 ARRAY, NESTED ARRAY)"
            )))
            .await?;

        // INSERT SELECT projection with 3 bound rows covering:
        // - 3-element array [2, 5, 8], unequal-length vectors [10] and [10, 20, 30, 40],
        // - nested numeric array [[2, 5], [7, 10]],
        // - two-element array [2, 5], present empty list [], and absent list SQL NULL.
        let insert = StatementRequest::new(format!(
            "INSERT INTO {table} (ID, TRIPLE, RAGGED, NESTED) SELECT COLUMN1, \
             TRY_PARSE_JSON(COLUMN2)::ARRAY, TRY_PARSE_JSON(COLUMN3)::ARRAY, \
             TRY_PARSE_JSON(COLUMN4)::ARRAY FROM VALUES (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)"
        ))
        .with_bindings(vec![
            BindingValue::fixed("1"),
            BindingValue::text("[2,5,8]"),
            BindingValue::text("[10]"),
            BindingValue::text("[[2,5],[7,10]]"),
            BindingValue::fixed("2"),
            BindingValue::text("[]"),
            BindingValue::text("[10,20,30,40]"),
            BindingValue::text("[2,5]"),
            BindingValue::fixed("3"),
            BindingValue::text_null(),
            BindingValue::text_null(),
            BindingValue::text_null(),
        ]);
        scope.execute_ok(insert).await?;

        // Lookup with ARRAY_SIZE and ordered readback.
        let lookup = scope
            .execute_ok(StatementRequest::new(format!(
                "SELECT ID, ARRAY_SIZE(TRIPLE), TRIPLE, ARRAY_SIZE(RAGGED), RAGGED, \
                 ARRAY_SIZE(NESTED), NESTED FROM {table} ORDER BY ID"
            )))
            .await?;
        assert_eq!(lookup.data.len(), 3);

        // Row 1: 3-element array, 1-element vector, 2-element nested numeric array.
        assert_eq!(lookup.data[0][0].as_deref(), Some("1"));
        assert_eq!(lookup.data[0][1].as_deref(), Some("3"));
        assert_eq!(
            parse_json_cell(&lookup.data[0][2]),
            serde_json::json!([2, 5, 8])
        );
        assert_eq!(lookup.data[0][3].as_deref(), Some("1"));
        assert_eq!(parse_json_cell(&lookup.data[0][4]), serde_json::json!([10]));
        assert_eq!(lookup.data[0][5].as_deref(), Some("2"));
        assert_eq!(
            parse_json_cell(&lookup.data[0][6]),
            serde_json::json!([[2, 5], [7, 10]])
        );

        // Row 2: present empty list [], 4-element vector, [2, 5].
        assert_eq!(lookup.data[1][0].as_deref(), Some("2"));
        assert_eq!(lookup.data[1][1].as_deref(), Some("0"));
        assert_eq!(parse_json_cell(&lookup.data[1][2]), serde_json::json!([]));
        assert_eq!(lookup.data[1][3].as_deref(), Some("4"));
        assert_eq!(
            parse_json_cell(&lookup.data[1][4]),
            serde_json::json!([10, 20, 30, 40])
        );
        assert_eq!(lookup.data[1][5].as_deref(), Some("2"));
        assert_eq!(
            parse_json_cell(&lookup.data[1][6]),
            serde_json::json!([2, 5])
        );

        // Row 3: absent list SQL NULL stays distinct from [].
        assert_eq!(lookup.data[2][0].as_deref(), Some("3"));
        assert_eq!(lookup.data[2][1], None);
        assert_eq!(lookup.data[2][2], None);
        assert_eq!(lookup.data[2][3], None);
        assert_eq!(lookup.data[2][4], None);
        assert_eq!(lookup.data[2][5], None);
        assert_eq!(lookup.data[2][6], None);

        // Documented Fakesnow 0.15.0 gaps (never accepted as structured metadata or exact decimal):
        // 1. ARRAY(NUMBER(20,0)) reports variant in rowType and fails structured validation.
        assert_eq!(lookup.metadata.row_type[2].col_type, "variant");
        let strict_array = StructuredArrayExpectation {
            element_type: "fixed".to_string(),
            element_nullable: false,
            precision: Some(20),
            scale: Some(0),
        };
        assert!(
            validate_structured_array_metadata(&lookup.metadata.row_type[2], &strict_array)
                .is_err(),
            "Fakesnow variant metadata must not satisfy structured array validation"
        );

        // 2. Element NOT NULL syntax is rejected by Fakesnow with HTTP 422 (001003).
        let nn_table = scope.qualified_table("ARR_NOT_NULL")?;
        let nn_failure = scope
            .execute(
                StatementRequest::new(format!(
                    "CREATE TABLE {nn_table} (VALS ARRAY(NUMBER(20,0) NOT NULL))"
                )),
                &ExecutionOptions::default(),
            )
            .await?
            .into_rejected()?;
        assert_eq!(nn_failure.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(nn_failure.code.as_deref(), Some("001003"));

        // 3. Fakesnow rounds exact decimals inside JSON arrays, and our validator rejects it.
        let rounded = scope
            .execute_ok(StatementRequest::new(
                "SELECT PARSE_JSON('[123456789012345678901.123456789]')::ARRAY",
            ))
            .await?;
        let rounded_cell = rounded.data[0][0]
            .as_deref()
            .expect("rounded JSON array cell");
        assert!(
            validate_exact_decimal_json_array(rounded_cell, &["123456789012345678901.123456789"])
                .is_err(),
            "Fakesnow rounded decimal array must be rejected by exact decimal validation"
        );
        Ok::<(), Report<SnowflakeClientError>>(())
    }
    .await;
    let cleanup = scope.cleanup().await;
    outcome?;
    cleanup?;
    Ok(())
}

/// The front passes everything on as it is, except what a test asks it to keep back or to add.
async fn verify_recording_front(service: &SnowflakeService) -> Result<(), SnowflakeClientError> {
    let front = SnowflakeFront::start(service).await.map_err(io_to_client)?;
    let client = SnowflakeClient::new(&front.origin(), front.ca_pem(), SYNTHETIC_BEARER_TOKEN)?;
    let scope = service.create_scope("front", 1).await?;
    let outcome = async {
        let cases = FrontCases {
            service,
            front: &front,
            client: &client,
            scope: &scope,
            table: scope.qualified_table("Front Cases")?,
        };
        cases.verify().await
    }
    .await;
    let cleanup = scope.cleanup().await;
    outcome?;
    cleanup?;
    Ok(())
}

/// The recording front before one table of the service, and a client that reaches the service
/// through it.
struct FrontCases<'a> {
    service: &'a SnowflakeService,
    front: &'a SnowflakeFront,
    client: &'a SnowflakeClient,
    scope: &'a SnowflakeScope,
    table: String,
}

impl FrontCases<'_> {
    /// Every case in turn, because the last one reads what the front recorded about the others.
    async fn verify(&self) -> Result<(), SnowflakeClientError> {
        let table = &self.table;
        self.scope
            .execute_ok(StatementRequest::new(format!(
                "CREATE TABLE {table} (ID INTEGER NOT NULL, \"Triple\" ARRAY)"
            )))
            .await?;
        let lost = self.lose_an_answer().await?;
        self.keep_inserts_running().await?;
        self.run_an_insert_until_it_is_cancelled().await?;
        self.keep_inserts_from_the_service().await?;
        self.describe_a_list_column().await?;
        self.show_autocommit().await?;
        self.change_tokens().await?;
        self.verify_record(lost);
        Ok(())
    }

    /// A lost answer: the service writes the row, and the client hears nothing.
    async fn lose_an_answer(&self) -> Result<Uuid, SnowflakeClientError> {
        let lost = Uuid::new_v4();
        self.front
            .intervene_in_insert(InsertIntervention::LoseAnswer);
        let unanswered = self
            .client
            .execute(&self.insert(1), &Self::waiting(lost))
            .await;
        assert!(
            unanswered.is_err_and(|error| matches!(
                error.current_context(),
                SnowflakeClientError::Transport
            )),
            "the connection ends before the answer"
        );
        self.verify_rows(&["1"]).await?;
        let repeat = ExecutionOptions {
            retry: true,
            ..Self::waiting(lost)
        };
        let repeated = self.client.execute(&self.insert(1), &repeat).await?;
        assert_eq!(
            repeated.into_completed()?.data,
            vec![vec![Some("1".into())]]
        );
        self.verify_rows(&["1"]).await?;
        Ok(lost)
    }

    async fn keep_inserts_running(&self) -> Result<(), SnowflakeClientError> {
        // An insert that still runs for two questions about it.
        self.front
            .intervene_in_insert(InsertIntervention::KeepRunning { reads: 2 });
        let handle = self.begin(2, Self::waiting(Uuid::new_v4())).await?;
        self.verify_running(&handle, 2).await?;
        self.verify_appended(&handle).await?;
        self.verify_rows(&["1", "2"]).await?;

        // One that runs until the test ends it, however often it is asked about.
        self.front
            .intervene_in_insert(InsertIntervention::KeepRunningUntilFinished);
        let handle = self.begin(3, Self::waiting(Uuid::new_v4())).await?;
        self.verify_running(&handle, 4).await?;
        self.front.finish_running_inserts();
        self.verify_appended(&handle).await?;
        self.verify_rows(&["1", "2", "3"]).await?;

        // A client that does not wait for the end of its insert gets the service's own answers.
        let handle = self.begin(4, Self::at_once(Uuid::new_v4())).await?;
        self.verify_appended(&handle).await?;
        self.verify_rows(&["1", "2", "3", "4"]).await
    }

    /// An insert that nothing but its client's cancellation ends, and that writes no row.
    async fn run_an_insert_until_it_is_cancelled(&self) -> Result<(), SnowflakeClientError> {
        self.front
            .intervene_in_insert(InsertIntervention::RunUntilCancelled);
        let handle = self.begin(5, Self::at_once(Uuid::new_v4())).await?;
        self.front.finish_running_inserts();
        assert_eq!(self.front.running_inserts(), 1, "the test does not end it");
        self.verify_running(&handle, 1).await?;
        self.client.cancel_statement(&handle).await?;
        let cancelled = self
            .client
            .statement_status(&handle)
            .await?
            .into_rejected()?;
        assert_eq!(cancelled.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(cancelled.code.as_deref(), Some("000604"));
        assert_eq!(cancelled.sql_state.as_deref(), Some("57014"));
        assert_eq!(self.front.running_inserts(), 0);
        self.verify_rows(&["1", "2", "3", "4"]).await
    }

    /// An answer the service never gave, and none at all: no insert reaches the service.
    async fn keep_inserts_from_the_service(&self) -> Result<(), SnowflakeClientError> {
        self.front.intervene_in_insert(InsertIntervention::Reply(
            ScriptedReply::json_with_headers(
                StatusCode::TOO_MANY_REQUESTS,
                vec![("Retry-After".to_string(), "2".to_string())],
                serde_json::json!({"code": "390505", "message": "too many requests"}),
            ),
        ));
        let throttled = self
            .client
            .execute(&self.insert(6), &Self::waiting(Uuid::new_v4()))
            .await?
            .into_rejected()?;
        assert_eq!(throttled.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(throttled.retry_after.as_deref(), Some("2"));

        let impatient = SnowflakeClient::with_timeout(
            &self.front.origin(),
            self.front.ca_pem(),
            SYNTHETIC_BEARER_TOKEN,
            Duration::from_millis(300),
        )?;
        self.front.leave_inserts_unanswered();
        let held = impatient
            .execute(&self.insert(7), &Self::waiting(Uuid::new_v4()))
            .await;
        assert!(held.is_err(), "nobody answers the insert: {held:?}");
        self.front.answer_inserts();
        // Nor is there an answer for a client that waits for the end of an insert without one.
        self.front
            .intervene_in_insert(InsertIntervention::RunUntilCancelled);
        let held = impatient
            .execute(&self.insert(8), &Self::waiting(Uuid::new_v4()))
            .await;
        assert!(held.is_err(), "the insert has not ended: {held:?}");
        self.verify_rows(&["1", "2", "3", "4"]).await
    }

    /// The element type the service leaves out of a list column.
    async fn describe_a_list_column(&self) -> Result<(), SnowflakeClientError> {
        let describe = self.describe();
        assert_eq!(
            described_type(self.client, &describe, "Triple").await?,
            "VARIANT"
        );
        let list_type = ("Triple".to_owned(), "ARRAY(NUMBER(20,0))".to_owned());
        self.front
            .describe_list_columns(&self.table, BTreeMap::from([list_type]));
        assert_eq!(
            described_type(self.client, &describe, "Triple").await?,
            "ARRAY(NUMBER(20,0))"
        );
        assert_eq!(
            described_type(self.client, &describe, "ID").await?,
            "NUMBER(38,0)"
        );
        Ok(())
    }

    /// The parameter the service does not know, for a client that waits for its value and for one
    /// that asks for it later.
    async fn show_autocommit(&self) -> Result<(), SnowflakeClientError> {
        let shown = StatementRequest::new("SHOW PARAMETERS LIKE 'AUTOCOMMIT' IN SESSION");
        let waited = self
            .client
            .execute(&shown, &ExecutionOptions::default())
            .await?
            .into_completed()?;
        assert_eq!(shown_parameter(&waited), ("AUTOCOMMIT", "true"));
        self.front.set_autocommit(false);
        let started = self
            .client
            .execute(&shown, &Self::at_once(Uuid::new_v4()))
            .await?
            .into_running()?;
        let asked = finished_statement(self.client, &started.statement_handle).await?;
        assert_eq!(shown_parameter(&asked), ("AUTOCOMMIT", "false"));
        self.front.set_autocommit(true);
        Ok(())
    }

    /// The first token goes on working beside a further one until it is revoked. A refused request
    /// never reaches the service.
    async fn change_tokens(&self) -> Result<(), SnowflakeClientError> {
        self.front.accept_token("another-token");
        assert_eq!(
            described_type(self.client, &self.describe(), "ID").await?,
            "NUMBER(38,0)"
        );
        self.front.revoke_token(self.service.synthetic_token());
        let refused = self
            .client
            .execute(&self.insert(9), &Self::waiting(Uuid::new_v4()))
            .await?
            .into_rejected()?;
        assert_eq!(refused.status, StatusCode::UNAUTHORIZED);
        self.verify_rows(&["1", "2", "3", "4"]).await
    }

    /// What the front recorded about the requests of every case, where `lost` is the insert whose
    /// answer it lost.
    fn verify_record(&self, lost: Uuid) {
        let mut inserts = Vec::new();
        let mut outcomes = Vec::new();
        for request in self.front.requests() {
            assert!(!contains_secret(&request.request.body));
            assert!(request.request.has_authorization);
            assert_eq!(
                request.request.token_type, None,
                "this client names no token type"
            );
            if let SnowflakeOperation::Submit {
                keyword,
                request_id,
                retry,
                asynchronous: _,
            } = request.operation
                && keyword == "INSERT"
            {
                inserts.push((request_id, retry));
                outcomes.push((request.answer, request.appended_rows));
            }
        }
        let lost = Some(lost.to_string());
        assert_eq!(inserts[0], (lost.clone(), false));
        assert_eq!(inserts[1], (lost, true));
        let sent = |status| Some(FrontAnswer::Sent(status));
        assert_eq!(
            outcomes,
            [
                (Some(FrontAnswer::Lost(StatusCode::OK)), Some(1)),
                (sent(StatusCode::OK), Some(1)),
                // The service said later how many rows these three appended.
                (sent(StatusCode::ACCEPTED), Some(1)),
                (sent(StatusCode::ACCEPTED), Some(1)),
                (sent(StatusCode::ACCEPTED), Some(1)),
                (sent(StatusCode::ACCEPTED), None),
                (sent(StatusCode::TOO_MANY_REQUESTS), None),
                (None, None),
                (None, None),
                (sent(StatusCode::UNAUTHORIZED), None),
            ]
        );
    }

    /// The insert of the row `id`.
    fn insert(&self, id: u32) -> StatementRequest {
        StatementRequest::new(format!("INSERT INTO {} (ID) VALUES (?)", self.table))
            .with_bindings(vec![BindingValue::fixed(id.to_string())])
    }

    /// Fakesnow describes a table only for a request that names its database and schema.
    fn describe(&self) -> StatementRequest {
        StatementRequest::new(format!("DESCRIBE TABLE {}", self.table))
            .with_scope(self.scope.database(), self.scope.schema())
    }

    /// A request whose client waits for the end of its statement.
    fn waiting(request_id: Uuid) -> ExecutionOptions {
        ExecutionOptions {
            request_id: Some(request_id.to_string()),
            ..ExecutionOptions::default()
        }
    }

    /// A request whose client asks later how its statement ended.
    fn at_once(request_id: Uuid) -> ExecutionOptions {
        ExecutionOptions {
            async_exec: true,
            ..Self::waiting(request_id)
        }
    }

    /// Sends the insert of the row `id`, is told that it runs and gives its handle.
    async fn begin(
        &self,
        id: u32,
        options: ExecutionOptions,
    ) -> Result<String, SnowflakeClientError> {
        let started = self.client.execute(&self.insert(id), &options).await?;
        Ok(started.into_running()?.statement_handle)
    }

    /// Asks `times` times about an insert, and hears each time that it still runs.
    async fn verify_running(&self, handle: &str, times: usize) -> Result<(), SnowflakeClientError> {
        for _ in 0..times {
            nervix_primitives::task::consume_budget().await;
            let asked = self.client.statement_status(handle).await?;
            assert!(matches!(asked, StatementOutcome::Running(_)), "{asked:?}");
        }
        Ok(())
    }

    /// Waits for the end of an insert, which appended one row.
    async fn verify_appended(&self, handle: &str) -> Result<(), SnowflakeClientError> {
        let finished = finished_statement(self.client, handle).await?;
        assert_eq!(finished.data, vec![vec![Some("1".into())]]);
        Ok(())
    }

    /// The table holds exactly the rows `ids`.
    async fn verify_rows(&self, ids: &[&str]) -> Result<(), SnowflakeClientError> {
        assert_eq!(stored_ids(self.scope, &self.table).await?, ids);
        Ok(())
    }
}

/// The `ID` of every row of `table`, in order.
async fn stored_ids(
    scope: &SnowflakeScope,
    table: &str,
) -> Result<Vec<String>, SnowflakeClientError> {
    let stored = scope
        .execute_ok(StatementRequest::new(format!(
            "SELECT ID FROM {table} ORDER BY ID"
        )))
        .await?;
    let mut ids = Vec::new();
    for row in stored.data {
        ids.extend(row.into_iter().flatten());
    }
    Ok(ids)
}

/// Asks about a statement until the service says that it ended.
async fn finished_statement(
    client: &SnowflakeClient,
    handle: &str,
) -> Result<CompletedStatement, SnowflakeClientError> {
    for _ in 0..100 {
        nervix_primitives::task::consume_budget().await;
        match client.statement_status(handle).await? {
            StatementOutcome::Running(_) => {
                nervix_primitives::time::sleep(Duration::from_millis(50)).await;
            }
            ended => return ended.into_completed(),
        }
    }
    panic!("statement {handle} still runs");
}

/// The name and the value of the one parameter in the result of a `SHOW PARAMETERS`.
fn shown_parameter(shown: &CompletedStatement) -> (&str, &str) {
    let [row] = shown.data.as_slice() else {
        panic!("one parameter is shown: {:?}", shown.data);
    };
    let cell = |name: &str| {
        let columns = &shown.metadata.row_type;
        let place = columns.iter().position(|column| column.name == name);
        let place = place.unwrap_or_else(|| panic!("SHOW PARAMETERS shows no '{name}'"));
        row[place].as_deref().expect("the parameter has a value")
    };
    (cell("key"), cell("value"))
}

/// The type `DESCRIBE TABLE` shows for `column`.
async fn described_type(
    client: &SnowflakeClient,
    describe: &StatementRequest,
    column: &str,
) -> Result<String, SnowflakeClientError> {
    let described = client
        .execute(describe, &ExecutionOptions::default())
        .await?
        .into_completed()?;
    let position = |name: &str| {
        described
            .metadata
            .row_type
            .iter()
            .position(|column| column.name == name)
            .unwrap_or_else(|| panic!("DESCRIBE TABLE shows no '{name}'"))
    };
    let (name, data_type) = (position("name"), position("type"));
    for row in &described.data {
        if row[name].as_deref() == Some(column) {
            return Ok(row[data_type].clone().expect("every column has a type"));
        }
    }
    panic!("the table has no column '{column}'");
}

async fn verify_cleanup_after_failure(
    service: &SnowflakeService,
) -> Result<(), SnowflakeClientError> {
    let scope = service.create_scope("cleanup_fail", 1).await?;
    let table = scope.qualified_table("TEMP_TBL")?;
    scope
        .execute_ok(StatementRequest::new(format!(
            "CREATE TABLE {table} (ID INTEGER NOT NULL)"
        )))
        .await?;

    // Trigger an intentional statement failure before cleaning up.
    let err = scope
        .execute(
            StatementRequest::new(format!("INSERT INTO {table} VALUES (NULL)")),
            &ExecutionOptions::default(),
        )
        .await?
        .into_rejected()?;
    assert_eq!(err.status, StatusCode::UNPROCESSABLE_ENTITY);

    scope.cleanup().await?;

    // Confirm the dropped database/table is truly gone.
    let client = service.client()?;
    let after_drop = client
        .execute(
            &StatementRequest::new(format!("SELECT * FROM {table}")),
            &ExecutionOptions::default(),
        )
        .await?
        .into_rejected()?;
    assert_eq!(after_drop.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(after_drop.code.as_deref(), Some("002003"));
    assert_eq!(after_drop.sql_state.as_deref(), Some("42S02"));
    Ok(())
}

async fn verify_scripted_auth_throttling_and_outcomes() {
    let peer = ScriptedSnowflakeServer::start(vec![
        // 401 authentication refusal
        ScriptedReply::json(
            StatusCode::UNAUTHORIZED,
            serde_json::json!({"code": "390100", "message": "Incorrect JWT token."}),
        ),
        // 403 authorization refusal
        ScriptedReply::json(
            StatusCode::FORBIDDEN,
            serde_json::json!({"code": "390144", "message": "Role lacks privilege."}),
        ),
        // 429 throttling with Retry-After
        ScriptedReply::json_with_headers(
            StatusCode::TOO_MANY_REQUESTS,
            vec![("Retry-After".to_string(), "3".to_string())],
            serde_json::json!({"code": "390429", "message": "Request rate limit exceeded."}),
        ),
        // 202 async running followed by 422 error on status poll
        ScriptedReply::json(
            StatusCode::ACCEPTED,
            serde_json::json!({
                "code": "333334",
                "sqlState": "00000",
                "message": "Statement is still running.",
                "statementHandle": "async-fail-handle"
            }),
        ),
        ScriptedReply::json(
            StatusCode::UNPROCESSABLE_ENTITY,
            serde_json::json!({
                "code": "100038",
                "sqlState": "22018",
                "message": "Numeric value is not recognized.",
                "statementHandle": "async-fail-handle"
            }),
        ),
        // 408 statement timeout
        ScriptedReply::json(
            StatusCode::REQUEST_TIMEOUT,
            serde_json::json!({
                "code": "000630",
                "sqlState": "57014",
                "message": "Statement reached its statement or warehouse timeout."
            }),
        ),
        // 503 transient unavailable
        ScriptedReply::json(
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({"code": "390503", "message": "Service temporarily unavailable."}),
        ),
        // 200 accepting non-empty parameters object (absent from Fakesnow)
        ScriptedReply::json(
            StatusCode::OK,
            serde_json::json!({
                "code": "090001",
                "sqlState": "00000",
                "statementHandle": "with-params-handle",
                "resultSetMetaData": {
                    "format": "jsonv2",
                    "numRows": 1,
                    "rowType": [{"name": "OK", "type": "fixed", "nullable": false}],
                    "partitionInfo": [{"rowCount": 1}]
                },
                "data": [["1"]]
            }),
        ),
    ])
    .await
    .expect("scripted peer should start");

    let client = SnowflakeClient::new(&peer.origin(), peer.ca_pem(), SYNTHETIC_BEARER_TOKEN)
        .expect("scripted client");

    let r401 = client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions::default(),
        )
        .await
        .expect("401 decoded")
        .into_rejected()
        .expect("401 is rejected");
    assert_eq!(r401.status, StatusCode::UNAUTHORIZED);
    assert_eq!(r401.code.as_deref(), Some("390100"));

    let r403 = client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions::default(),
        )
        .await
        .expect("403 decoded")
        .into_rejected()
        .expect("403 is rejected");
    assert_eq!(r403.status, StatusCode::FORBIDDEN);
    assert_eq!(r403.code.as_deref(), Some("390144"));

    let r429 = client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions::default(),
        )
        .await
        .expect("429 decoded")
        .into_rejected()
        .expect("429 is rejected");
    assert_eq!(r429.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(r429.retry_after.as_deref(), Some("3"));

    let r202 = client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions {
                async_exec: true,
                ..ExecutionOptions::default()
            },
        )
        .await
        .expect("202 decoded")
        .into_running()
        .expect("202 is running");
    let poll_err = client
        .statement_status(&r202.statement_handle)
        .await
        .expect("poll 422 decoded")
        .into_rejected()
        .expect("poll failed with 422");
    assert_eq!(poll_err.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(poll_err.sql_state.as_deref(), Some("22018"));

    let r408 = client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions::default(),
        )
        .await
        .expect("408 decoded")
        .into_rejected()
        .expect("408 is rejected");
    assert_eq!(r408.status, StatusCode::REQUEST_TIMEOUT);
    assert_eq!(r408.sql_state.as_deref(), Some("57014"));

    let r503 = client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions::default(),
        )
        .await
        .expect("503 decoded")
        .into_rejected()
        .expect("503 is rejected");
    assert_eq!(r503.status, StatusCode::SERVICE_UNAVAILABLE);

    let with_params = StatementRequest::new("SELECT 1").with_parameters(BTreeMap::from([(
        "MULTI_STATEMENT_COUNT".to_string(),
        "1".to_string(),
    )]));
    let ok = client
        .execute(&with_params, &ExecutionOptions::default())
        .await
        .expect("params request decoded")
        .into_completed()
        .expect("scripted peer accepted parameters");
    assert_eq!(ok.data, vec![vec![Some("1".to_string())]]);
}

async fn verify_scripted_truncated_body_and_malformed_metadata() {
    let peer = ScriptedSnowflakeServer::start(vec![
        // Incomplete/truncated body
        ScriptedReply::TruncatedBody {
            status: StatusCode::OK,
            advertised_length: 512,
            partial_bytes: b"{\"code\":\"090001\",\"data\":[[\"1\"".to_vec(),
        },
        // Non-JSON 200 body
        ScriptedReply::Raw {
            status: StatusCode::OK,
            headers: vec![("Content-Type".to_string(), "text/plain".to_string())],
            body: b"not-json".to_vec(),
        },
        // Missing resultSetMetaData
        ScriptedReply::json(
            StatusCode::OK,
            serde_json::json!({"code": "090001", "data": [["1"]]}),
        ),
        // Row column count disagrees with rowType
        ScriptedReply::json(
            StatusCode::OK,
            serde_json::json!({
                "code": "090001",
                "resultSetMetaData": {
                    "format": "jsonv2",
                    "numRows": 1,
                    "rowType": [
                        {"name": "A", "type": "fixed", "nullable": false},
                        {"name": "B", "type": "text", "nullable": true}
                    ]
                },
                "data": [["1"]]
            }),
        ),
    ])
    .await
    .expect("scripted malformed peer should start");

    let client = SnowflakeClient::new(&peer.origin(), peer.ca_pem(), SYNTHETIC_BEARER_TOKEN)
        .expect("scripted client");

    let truncated = client
        .execute(
            &StatementRequest::new("SELECT 1"),
            &ExecutionOptions::default(),
        )
        .await
        .expect_err("truncated body must fail");
    assert!(matches!(
        truncated.current_context(),
        SnowflakeClientError::IncompleteBody
    ));

    for case in ["non-json", "missing-metadata", "column-width-mismatch"] {
        let err = client
            .execute(
                &StatementRequest::new("SELECT 1"),
                &ExecutionOptions::default(),
            )
            .await
            .expect_err(&format!("malformed case {case} must fail"));
        assert!(
            matches!(
                err.current_context(),
                SnowflakeClientError::MalformedResponse { .. }
            ),
            "case {case} returned unexpected error: {err:#}"
        );
    }
}

async fn verify_scripted_nanosecond_timestamps_including_pre_epoch() {
    let peer = ScriptedSnowflakeServer::start(vec![ScriptedReply::json(
        StatusCode::OK,
        serde_json::json!({
            "code": "090001",
            "sqlState": "00000",
            "statementHandle": "ns-timestamps",
            "resultSetMetaData": {
                "format": "jsonv2",
                "numRows": 1,
                "rowType": [
                    {"name": "PRE_EPOCH_NS", "type": "timestamp_ntz", "nullable": false, "precision": 0, "scale": 9},
                    {"name": "POST_EPOCH_NS", "type": "timestamp_ntz", "nullable": false, "precision": 0, "scale": 9}
                ],
                "partitionInfo": [{"rowCount": 1}]
            },
            "data": [["-0.000000001", "1767323045.123456789"]]
        }),
    )])
    .await
    .expect("scripted timestamp peer should start");

    let client = SnowflakeClient::new(&peer.origin(), peer.ca_pem(), SYNTHETIC_BEARER_TOKEN)
        .expect("scripted client");
    let completed = client
        .execute(
            &StatementRequest::new(
                "SELECT TO_TIMESTAMP_NTZ('1969-12-31 23:59:59.999999999'), \
                 TO_TIMESTAMP_NTZ('2026-01-02 03:04:05.123456789')",
            ),
            &ExecutionOptions::default(),
        )
        .await
        .expect("timestamp query")
        .into_completed()
        .expect("completed");

    assert_eq!(completed.metadata.row_type[0].scale, Some(9));
    assert_eq!(completed.metadata.row_type[1].scale, Some(9));
    let pre =
        SnowflakeTimestampNanos::decode(completed.data[0][0].as_deref().expect("pre-epoch cell"))
            .expect("decode pre-epoch -1ns");
    let post =
        SnowflakeTimestampNanos::decode(completed.data[0][1].as_deref().expect("post-epoch cell"))
            .expect("decode post-epoch ns");
    assert_eq!(pre.as_nanos(), -1);
    assert_eq!(post.as_nanos(), 1_767_323_045_123_456_789);
}

async fn verify_scripted_structured_array_metadata_and_negative_checks() {
    let peer = ScriptedSnowflakeServer::start_structured_array_peer()
        .await
        .expect("structured array peer should start");
    let client = SnowflakeClient::new(&peer.origin(), peer.ca_pem(), SYNTHETIC_BEARER_TOKEN)
        .expect("scripted client");

    // 1. Structured array query returning accurate rowType fields + exact decimal tokens.
    let query = client
        .execute(
            &StatementRequest::new("SELECT IDS, AMOUNTS FROM STRUCTURED_ARRAYS"),
            &ExecutionOptions::default(),
        )
        .await
        .expect("structured array query")
        .into_completed()
        .expect("completed");
    let handle = query
        .statement_handle
        .as_deref()
        .expect("query must issue statementHandle");

    let ids_expectation = StructuredArrayExpectation {
        element_type: "fixed".to_string(),
        element_nullable: false,
        precision: Some(20),
        scale: Some(0),
    };
    let amounts_expectation = StructuredArrayExpectation {
        element_type: "fixed".to_string(),
        element_nullable: false,
        precision: Some(30),
        scale: Some(9),
    };
    validate_structured_array_metadata(&query.metadata.row_type[0], &ids_expectation)
        .expect("IDS structured metadata should qualify");
    validate_structured_array_metadata(&query.metadata.row_type[1], &amounts_expectation)
        .expect("AMOUNTS structured metadata should qualify");

    let amounts_cell = query.data[0][1].as_deref().expect("amounts JSON array");
    validate_exact_decimal_json_array(
        amounts_cell,
        &["123456789012345678901.123456789", "0.000000001"],
    )
    .expect("exact decimals inside JSON array should qualify");

    // 2. INFORMATION_SCHEMA.ELEMENT_TYPES returns exact element definitions.
    let elem_types = client
        .execute(
            &StatementRequest::new(
                "SELECT OBJECT_NAME, COLLECTION_TYPE_IDENTIFIER, DATA_TYPE, NUMERIC_PRECISION, \
                 NUMERIC_SCALE, IS_NULLABLE FROM INFORMATION_SCHEMA.ELEMENT_TYPES WHERE \
                 OBJECT_NAME = 'STRUCTURED_ARRAYS'",
            ),
            &ExecutionOptions::default(),
        )
        .await
        .expect("element types query")
        .into_completed()
        .expect("completed");
    assert_eq!(elem_types.data.len(), 2);
    assert_eq!(elem_types.data[0][1].as_deref(), Some("IDS"));
    assert_eq!(elem_types.data[0][5].as_deref(), Some("NO"));
    assert_eq!(elem_types.data[1][1].as_deref(), Some("AMOUNTS"));
    assert_eq!(elem_types.data[1][4].as_deref(), Some("9"));

    // 3. DESCRIBE RESULT tied to the exact earlier query handle succeeds.
    let describe = client
        .execute(
            &StatementRequest::new(format!("DESCRIBE RESULT '{handle}'")),
            &ExecutionOptions::default(),
        )
        .await
        .expect("describe result")
        .into_completed()
        .expect("known handle qualifies");
    assert_eq!(
        describe.data[0][1].as_deref(),
        Some("ARRAY(NUMBER(20,0) NOT NULL)")
    );
    assert_eq!(
        describe.data[1][1].as_deref(),
        Some("ARRAY(NUMBER(30,9) NOT NULL)")
    );

    // Negative check A: DESCRIBE RESULT for an unknown handle is rejected.
    let unknown = client
        .execute(
            &StatementRequest::new("DESCRIBE RESULT 'nonexistent-handle'"),
            &ExecutionOptions::default(),
        )
        .await
        .expect("unknown handle response")
        .into_rejected()
        .expect("unknown handle must be rejected");
    assert_eq!(unknown.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(unknown.code.as_deref(), Some("002003"));

    // Negative check B: wrong element scale or wrong element nullability cannot qualify.
    let wrong_scale = StructuredArrayExpectation {
        scale: Some(2),
        ..amounts_expectation.clone()
    };
    assert!(
        validate_structured_array_metadata(&query.metadata.row_type[1], &wrong_scale).is_err(),
        "wrong scale must not qualify"
    );
    let wrong_nullability = StructuredArrayExpectation {
        element_nullable: true,
        ..amounts_expectation
    };
    assert!(
        validate_structured_array_metadata(&query.metadata.row_type[1], &wrong_nullability)
            .is_err(),
        "wrong element nullability must not qualify"
    );

    // Negative check C: silently rounded decimal in JSON array cannot qualify.
    assert!(
        validate_exact_decimal_json_array(
            "[1.2345678901234568e+20,0.000000001]",
            &["123456789012345678901.123456789", "0.000000001"]
        )
        .is_err(),
        "rounded scientific decimal must not qualify"
    );
    assert!(
        validate_exact_decimal_json_array(
            "[123456789012345678901.123456788,0.000000001]",
            &["123456789012345678901.123456789", "0.000000001"]
        )
        .is_err(),
        "altered least-significant digit must not qualify"
    );
}

async fn verify_fixture_startup_refusal_without_secret_leak() {
    // Bind and immediately drop a loopback listener so the port actively refuses connections.
    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let closed_port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let (ca_pem, _) = generate_scripted_tls().expect("generate CA");
    let error = SnowflakeReadiness::new(
        format!("https://127.0.0.1:{closed_port}"),
        ca_pem,
        SYNTHETIC_BEARER_TOKEN,
    )
    .wait(Duration::from_millis(700))
    .await
    .expect_err("unreachable Snowflake fixture must fail readiness visibly");

    let text = error.to_string();
    assert!(
        !contains_secret(text.as_bytes()),
        "diagnostic leaked secret"
    );
    assert!(text.contains("SELECT 1"), "{text}");
}

fn parse_json_cell(cell: &Option<String>) -> serde_json::Value {
    let text = cell.as_deref().expect("expected non-null JSON array cell");
    serde_json::from_str(text).expect("cell should contain valid JSON")
}

fn io_to_client(error: std::io::Error) -> Report<SnowflakeClientError> {
    Report::new(error).change_context(SnowflakeClientError::Transport)
}
