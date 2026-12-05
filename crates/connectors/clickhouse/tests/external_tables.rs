//! Live checks of the query-scoped table API exposed by the pinned ClickHouse driver.
//!
//! Layer: test harness.
//! - **Owns.** The ClickHouse container each check starts, and what the pinned driver's
//!   query-scoped tables must show against it: binary columns returned byte for byte, Native text
//!   that fails to decode where its bytes are not UTF-8, the server's read-only modes obeyed,
//!   streamed and empty inputs read in one request, a table that lasts only as long as its request,
//!   and a column definition the server refuses.
//! - **Depends on.** The pinned `clickhouse` driver's client, queries, query-scoped tables and
//!   errors, the test environment's ClickHouse container, `bytes`, `futures-util`'s streams, and
//!   the primitives boundary's test attribute, which runs each check on the build's runtime.
//! - **Must not know.** The crate's table emitter, its plan or its client's entries, the connector
//!   contract or the host.

use std::convert::Infallible;

use bytes::{Bytes, BytesMut};
use clickhouse::{
    Client,
    error::Error,
    query::{ExternalTable, ExternalTableSchema, Query},
};
use futures_util::stream;
use nervix_test_environment::{CLICKHOUSE_ADDR, ContainerMode, DependencyEnvironment};

async fn clickhouse() -> (DependencyEnvironment, Client) {
    let mut environment =
        DependencyEnvironment::new("clickhouse-external-tables", ContainerMode::Ephemeral);
    environment
        .start_clickhouse()
        .await
        .expect("the test ClickHouse server starts");
    let address = environment
        .endpoints()
        .get(CLICKHOUSE_ADDR)
        .expect("the test ClickHouse server has an HTTP endpoint");
    let client = Client::default()
        .with_url(address)
        .with_user("default")
        .with_password("nervix");
    (environment, client)
}

async fn row_binary(query: Query) -> Bytes {
    let mut cursor = query
        .fetch_bytes("RowBinaryWithNamesAndTypes")
        .expect("the test query forms a valid request");
    let mut result = BytesMut::new();
    while let Some(chunk) = cursor.next().await.expect("ClickHouse streams a table") {
        result.extend_from_slice(&chunk);
    }
    result.freeze()
}

#[nervix_primitives::test]
async fn external_table_preserves_binary_columns_and_string_results() {
    let (_environment, client) = clickhouse().await;

    // Generate the input with ClickHouse's writer so this transport test can compare all of the
    // returned bytes, including the column header, null markers and non-UTF-8 values.
    let source = client.query_raw(
        "SELECT CAST(1, 'Bool') AS flag,
                CAST(-128, 'Int8') AS i8_value,
                CAST(-32768, 'Int16') AS i16_value,
                CAST(-2147483648, 'Int32') AS i32_value,
                CAST(-9223372036854775808, 'Int64') AS i64_value,
                CAST(255, 'UInt8') AS u8_value,
                CAST(65535, 'UInt16') AS u16_value,
                CAST(4294967295, 'UInt32') AS u32_value,
                CAST(18446744073709551615, 'UInt64') AS u64_value,
                toFloat32('nan') AS small,
                toFloat64('-inf') AS large,
                '雪' AS text,
                unhex('00FF8022') AS binary,
                toFixedString('ab', 4) AS fixed_tag,
                toDateTime64('2026-05-01 00:00:00.123456789', 9, 'UTC') AS event_time,
                CAST(NULL, 'Nullable(UInt64)') AS optional_value,
                CAST([[unhex('FF'), NULL], []], 'Array(Array(Nullable(String)))') AS nested,
                CAST([1.25, -2.5], 'Array(Float32)') AS vector_value",
    );
    let rows = row_binary(source).await;
    let table = ExternalTable::new(
        "input_rows",
        ExternalTableSchema::Structure(
            "flag Bool, i8_value Int8, i16_value Int16, i32_value Int32, i64_value Int64, \
             u8_value UInt8, u16_value UInt16, u32_value UInt32, u64_value UInt64, small Float32, \
             large Float64, text String, binary String, fixed_tag FixedString(4), event_time \
             DateTime64(9, 'UTC'), optional_value Nullable(UInt64), nested \
             Array(Array(Nullable(String))), vector_value Array(Float32)"
                .into(),
        ),
        "RowBinaryWithNamesAndTypes",
        rows.clone(),
    );
    let result = row_binary(
        client
            .query_raw("SELECT * FROM input_rows")
            .with_external_table(table.clone()),
    )
    .await;
    assert_eq!(result, rows);

    let mut native = client
        .query_raw("SELECT text, binary, fixed_tag FROM input_rows")
        .with_external_table(table)
        .fetch_native()
        .expect("the test query forms a valid Native request");
    let block = native
        .next()
        .await
        .expect("ClickHouse streams a Native block")
        .expect("the input contains a row");
    let text = block["text"]
        .iter::<&str>()
        .expect("String supports text decoding")
        .next()
        .expect("the block contains a row")
        .expect("the text column contains UTF-8");
    let fixed = block["fixed_tag"]
        .iter::<&str>()
        .expect("FixedString supports text decoding")
        .next()
        .expect("the block contains a row")
        .expect("the fixed text contains UTF-8 and padding");
    let binary = block["binary"]
        .iter::<&str>()
        .expect("String supports text decoding")
        .next()
        .expect("the block contains a row");
    assert_eq!(text, "雪");
    assert_eq!(fixed, "ab\0\0");
    assert!(binary.is_err(), "decoding raw bytes as UTF-8 must fail");
    assert!(native.next().await.expect("the stream ends").is_none());
}

#[nervix_primitives::test]
async fn external_table_obeys_clickhouse_read_only_settings() {
    let (_environment, client) = clickhouse().await;
    let table = ExternalTable::new(
        "input_rows",
        ExternalTableSchema::Structure("id UInt64".into()),
        "TabSeparated",
        Bytes::from_static(b"23\n"),
    );
    let query = client
        .query_raw("SELECT id FROM input_rows")
        .with_external_table(table.clone());
    for mode in ["1", "2"] {
        let value = query
            .clone()
            .with_setting("readonly", mode)
            .fetch_one::<u64>()
            .await
            .expect("read-only queries can use their attached table");
        assert_eq!(value, 23);
    }

    let with_settings = client
        .query_raw("SELECT id FROM input_rows SETTINGS max_block_size = 100")
        .with_external_table(table);
    let refused = with_settings
        .clone()
        .with_setting("readonly", "1")
        .fetch_one::<u64>()
        .await
        .expect_err("mode 1 refuses the statement's setting");
    assert!(matches!(refused, Error::BadResponse(reason) if reason.contains("(READONLY)")));
    let checked = with_settings
        .with_setting("readonly", "2")
        .fetch_one::<u64>()
        .await
        .expect("mode 2 permits the statement's setting");
    assert_eq!(checked, 23);
}

#[nervix_primitives::test]
async fn external_tables_keep_streamed_and_empty_inputs_query_scoped() {
    let (_environment, client) = clickhouse().await;
    const ROWS_PER_CHUNK: usize = 16_384;
    const CHUNKS: u64 = 40;
    const ROW_VALUE: u64 = 7;
    let chunk = Bytes::from(ROW_VALUE.to_le_bytes().repeat(ROWS_PER_CHUNK));
    let large = ExternalTable::from_stream(
        "large_input",
        ExternalTableSchema::Types("UInt64".into()),
        "RowBinary",
        move || {
            let chunk = chunk.clone();
            stream::iter((0..CHUNKS).map(move |_| Ok::<_, Infallible>(chunk.clone())))
        },
    );
    let empty = ExternalTable::new(
        "empty_input",
        ExternalTableSchema::Types("UInt64".into()),
        "RowBinary",
        Bytes::new(),
    );
    let value = client
        .query_raw("SELECT sum(_1) + (SELECT count() FROM empty_input) FROM large_input")
        .with_external_table(large)
        .with_external_table(empty)
        .fetch_one::<Option<u64>>()
        .await
        .expect("ClickHouse reads both query-scoped tables");
    let rows_per_chunk = u64::try_from(ROWS_PER_CHUNK).expect("the chunk size fits in u64");
    assert_eq!(value, Some(ROW_VALUE * CHUNKS * rows_per_chunk));

    let unknown = client
        .query_raw("SELECT count() FROM empty_input")
        .fetch_one::<u64>()
        .await
        .expect_err("the external table lives only for its request");
    assert!(matches!(unknown, Error::BadResponse(reason) if reason.contains("(UNKNOWN_TABLE)")));

    let invalid = ExternalTable::new(
        "bad_input",
        ExternalTableSchema::Structure("id NotAType".into()),
        "TabSeparated",
        Bytes::from_static(b"1\n"),
    );
    let refused = client
        .query_raw("SELECT count() FROM bad_input")
        .with_external_table(invalid)
        .fetch_one::<u64>()
        .await
        .expect_err("ClickHouse validates the supplied column definition");
    assert!(matches!(refused, Error::BadResponse(reason) if reason.contains("(UNKNOWN_TYPE)")));
}
