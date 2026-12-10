//! Live checks of table changes through the ClickHouse emitter's public lifecycle and writes.

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use clickhouse::Client;
use nervix_connector::{
    EmitterConnector as _, EmitterLifecycle as _, EmitterRecordPosition, MappedEmitterCarrier,
    MappedEmitterRows, PerRecordOutcomeParts, RowEmitter as _,
};
use nervix_connector_clickhouse::{ClickHouseTableEmitter, ClickHouseTableEmitterConfig};
use nervix_connector_fake::FakeEmitterHost;
use nervix_dns::{DnsConfiguration, DnsResolver, DnsSettings};
use nervix_models::{
    BatchMessageLimit, ClickHouseTableName, ClientConfigEntry, EmitterBatchPolicy, Timestamp,
};
use nervix_primitives::sync::StdArc;
use nervix_test_environment::{CLICKHOUSE_ADDR, ContainerMode, DependencyEnvironment};

async fn write(
    emitter: &mut ClickHouseTableEmitter,
    id: i64,
) -> PerRecordOutcomeParts<EmitterRecordPosition> {
    let column: ArrayRef = StdArc::new(Int64Array::from(vec![id]));
    let batch = RecordBatch::try_from_iter([("id", column)]).expect("the batch holds one row");
    emitter
        .publish(MappedEmitterRows {
            target_columns: &["id".to_string()],
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &[0],
                occurred_at: Timestamp::from_unix_nanos(0),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts()
}

#[nervix_primitives::test]
async fn a_changed_column_type_does_not_settle_a_row_against_the_previous_type() {
    let mut environment =
        DependencyEnvironment::new("clickhouse-table-schema-refresh", ContainerMode::Ephemeral);
    environment
        .start_clickhouse()
        .await
        .expect("ClickHouse starts");
    let address = environment
        .endpoints()
        .get(CLICKHOUSE_ADDR)
        .expect("ClickHouse has an address");
    let administrator = Client::default()
        .with_url(address)
        .with_user("default")
        .with_password("nervix");
    administrator
        .query("CREATE TABLE samples (id UInt8) ENGINE = MergeTree ORDER BY tuple()")
        .execute()
        .await
        .expect("the table begins with an unsigned column");
    let dns = DnsResolver::load(DnsConfiguration::system(), DnsSettings::default())
        .await
        .expect("the host resolver loads");
    let config = [
        ("addr", address),
        ("user", "default"),
        ("password", "nervix"),
        ("timeout_ms", "5000"),
    ]
    .into_iter()
    .map(|(key, value)| ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    })
    .collect();
    let mut emitter = ClickHouseTableEmitter::open(
        ClickHouseTableEmitterConfig {
            config,
            table: ClickHouseTableName::parse("samples").expect("a valid table name"),
            target_columns: vec!["id".to_string()],
            batch: EmitterBatchPolicy {
                max_messages: BatchMessageLimit::try_from(1_u32).expect("one is a valid limit"),
                max_size: "1KiB".parse().expect("one KiB is a valid size"),
            },
        },
        FakeEmitterHost::default().with_dns(dns).host(),
    )
    .await
    .expect("the emitter prepares its client");
    emitter
        .verify_entity()
        .expect("the fresh emitter must describe the table")
        .await
        .expect("the first type is cached");

    administrator
        .query("ALTER TABLE samples MODIFY COLUMN id Int64")
        .execute()
        .await
        .expect("the new column holds negative numbers");
    let widened = write(&mut emitter, -7).await;
    assert!(widened.rejected.is_empty() && widened.infrastructure_error.is_none());
    assert_eq!(widened.delivered.len(), 1);

    administrator
        .query("ALTER TABLE samples MODIFY COLUMN id Int32")
        .execute()
        .await
        .expect("the table can narrow the signed column");
    let mismatched = write(&mut emitter, 42).await;
    assert!(mismatched.infrastructure_error.is_some());
    assert!(mismatched.delivered.is_empty() && mismatched.rejected.is_empty());
    assert!(
        mismatched.lost_in_flight.is_empty(),
        "ClickHouse answered the insert"
    );
    assert!(
        emitter.needs_resume(),
        "the server's reply invalidates the cached type"
    );

    let retried = write(&mut emitter, 42).await;
    assert!(retried.rejected.is_empty() && retried.infrastructure_error.is_none());
    assert_eq!(retried.delivered.len(), 1);
    let rows = administrator
        .query("SELECT count(), sum(id) FROM samples")
        .fetch_one::<(u64, i64)>()
        .await
        .expect("the two rows can be read");
    assert_eq!(rows, (2, 35));
}
