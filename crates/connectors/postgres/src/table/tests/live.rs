//! Live tests of the PostgreSQL table emitter.
//!
//! Layer: test harness.
//! - **Owns.** Verifying the emitter's catalog read, inserts, isolation, partial answers and finish.
//! - **Depends on.** The production emitter, its shared pool lease and a provisioned PostgreSQL fixture.
//! - **Must not know.** Graph execution, placement or the host's retry machinery.

use nervix_connector::PerRecordOutcomeParts;
use nervix_connector_fake::{FakeEmitterHost, FakePooledClientWaits};
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use nervix_test_environment::{ContainerMode, DependencyEnvironment, POSTGRES_ADDR};

use super::*;

const SETUP: &str = r#"
    CREATE TABLE events (seq bigint PRIMARY KEY CHECK (seq NOT IN (12, 22)), note text);
    CREATE TABLE writes (attempt bigint GENERATED ALWAYS AS IDENTITY, seq bigint, note text);
    CREATE FUNCTION record_write() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        IF NEW.seq = 13 THEN
            RAISE SQLSTATE '40001' USING MESSAGE = 'fixture serialization failure';
        END IF;
        INSERT INTO writes (seq, note) VALUES (NEW.seq, NEW.note);
        RETURN NEW;
    END;
    $$;
    CREATE TRIGGER record_write AFTER INSERT OR UPDATE ON events
        FOR EACH ROW EXECUTE FUNCTION record_write();
"#;

struct ObservedCheckout {
    leased: Box<dyn ConnectionCheckout>,
    attempts: Arc<AtomicUsize>,
    closed_at: usize,
}

#[async_trait]
impl ConnectionCheckout for ObservedCheckout {
    async fn connection(&self) -> EmitterWriteResult<PostgresConnection> {
        let previous = self.attempts.fetch_add(1, Ordering::Relaxed);
        if previous == self.closed_at {
            return Err(Report::new(sqlx::Error::PoolClosed).change_context(
                EmitterWriteError::NotInitialized {
                    connector: ConnectorKind::Postgres.keyword(),
                },
            ));
        }
        self.leased.connection().await
    }
}

async fn provision(environment: &mut DependencyEnvironment) -> sqlx::PgPool {
    environment
        .start_postgres()
        .await
        .assured("the PostgreSQL fixture starts");
    let observer = environment
        .postgres_clients()
        .assured("starting PostgreSQL establishes the observation clients")
        .client(false);
    sqlx::raw_sql(SETUP)
        .execute(&observer)
        .await
        .assured("the test provisions its tables and trigger before opening the emitter");
    observer
}

async fn open_emitter(environment: &DependencyEnvironment) -> PostgresTableEmitter {
    let address = environment
        .endpoints()
        .get(POSTGRES_ADDR)
        .assured("the PostgreSQL fixture publishes an address");
    let config = [ClientConfigEntry {
        key: "addr".to_string(),
        value: address.to_string(),
    }];
    let bounds = ClientPoolBounds::new(0, NonZeroU32::MIN)
        .assured("one connection admits one checkout at a time");
    let pool = PostgresPool::open(&config, bounds, &Executor::default())
        .await
        .assured("the fixture accepts the emitter's pool options");
    let waits = FakePooledClientWaits::default();
    let lease = PooledClientLease::new(Arc::new(pool), waits, ());
    let mut plan = table_config();
    plan.columns.push("note".to_string());
    plan.conflict_action = PostgresConflictAction::DoUpdate {
        target: vec!["seq".to_string()],
    };
    plan.batch = EmitterBatchPolicy {
        max_messages: nervix_models::BatchMessageLimit::try_from(2_u32)
            .assured("two is a valid batch limit"),
        max_size: "16KiB".parse().assured("16KiB is a valid size"),
    };
    PostgresTableEmitter::prepare(plan, FakeEmitterHost::default().leasing(lease))
        .assured("the host leases the configured pool")
}

async fn write(
    emitter: &mut PostgresTableEmitter,
    sequences: Vec<i64>,
    notes: &[&str],
) -> PerRecordOutcomeParts<EmitterRecordPosition> {
    let columns: Vec<ArrayRef> = vec![
        StdArc::new(Int64Array::from(sequences)),
        StdArc::new(StringArray::from(notes.to_vec())),
    ];
    let schema = Schema::new(vec![
        Field::new("seq", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]);
    let batch = RecordBatch::try_new(StdArc::new(schema), columns)
        .assured("the test supplies equally many sequences and notes");
    let selected: Vec<_> = (0..batch.num_rows()).collect();
    let names = emitter.columns.clone();
    emitter
        .publish(MappedEmitterRows {
            target_columns: &names,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &batch,
                selected_rows: &selected,
                occurred_at: Timestamp::from_unix_nanos(5),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts()
}

fn position(row_index: usize) -> EmitterRecordPosition {
    EmitterRecordPosition {
        batch_index: 0,
        row_index,
    }
}

fn assert_partial(parts: &PerRecordOutcomeParts<EmitterRecordPosition>) {
    assert_eq!(parts.delivered, [position(0)]);
    assert_eq!(parts.rejected.len(), 1);
    assert_eq!(parts.rejected[0].id, position(1));
    assert_eq!(
        parts.rejected[0]
            .error
            .external_code
            .as_ref()
            .map(ExternalErrorCode::as_str),
        Some("23514")
    );
    assert!(parts.lost_in_flight.is_empty());
}

#[nervix_primitives::test]
async fn the_table_emitter_keeps_each_answer_when_a_later_insert_cannot_finish() {
    let mut environment =
        DependencyEnvironment::new("postgres-table-emitter", ContainerMode::Ephemeral);
    let observer = provision(&mut environment).await;
    let mut emitter = open_emitter(&environment).await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let leased = std::mem::replace(&mut emitter.connections, Box::new(NoConnections));
    emitter.connections = Box::new(ObservedCheckout {
        leased,
        attempts: attempts.clone(),
        // Fail the sixth checkout, after the second poisoned insert has kept its prefix.
        closed_at: 5,
    });

    emitter
        .verify_entity()
        .assured("the emitter reads its catalog before its first insert")
        .await
        .assured("the mapped columns exist");
    assert_eq!(
        emitter.column_types.as_deref(),
        Some(mapped_types(&["bigint", "text"]).as_slice())
    );
    assert!(emitter.verify_entity().is_none());

    let duplicate = write(&mut emitter, vec![1, 1], &["inserted", "updated"]).await;
    assert_eq!(duplicate.delivered, [position(0), position(1)]);
    assert!(duplicate.rejected.is_empty());
    assert!(duplicate.infrastructure_error.is_none());
    assert!(duplicate.lost_in_flight.is_empty());
    assert_eq!(
        attempts.load(Ordering::Relaxed),
        2,
        "verification and the refused insert each borrow once"
    );

    let retry = write(
        &mut emitter,
        vec![11, 12, 13, 14],
        &["kept", "poison", "busy", "unanswered"],
    )
    .await;
    assert_partial(&retry);
    let failure = retry
        .infrastructure_error
        .as_ref()
        .assured("the second request reached the trigger");
    assert_eq!(
        failure
            .downcast_ref::<ExternalErrorCode>()
            .map(ExternalErrorCode::as_str),
        Some("40001")
    );
    assert_eq!(
        failure.current_context().outcome(),
        ConnectorOutcome::Transient
    );

    let closed = write(
        &mut emitter,
        vec![21, 22, 23, 24],
        &["kept again", "poison", "unsent", "unsent"],
    )
    .await;
    assert_partial(&closed);
    let failure = closed
        .infrastructure_error
        .as_ref()
        .assured("the second request got no connection");
    assert!(matches!(
        failure.downcast_ref::<sqlx::Error>(),
        Some(sqlx::Error::PoolClosed)
    ));
    assert!(failure.downcast_ref::<ExternalErrorCode>().is_none());
    assert_eq!(attempts.load(Ordering::Relaxed), 6);

    let too_large = "x".repeat(16 * 1024);
    let oversize = write(&mut emitter, vec![31], &[&too_large]).await;
    assert!(oversize.delivered.is_empty());
    assert!(oversize.infrastructure_error.is_none());
    assert_eq!(oversize.rejected.len(), 1);
    assert_eq!(oversize.rejected[0].id, position(0));
    let refusal = &oversize.rejected[0].error;
    assert_eq!(refusal.class, nervix_models::RejectedErrorClass::Limit);
    assert!(
        refusal
            .message
            .starts_with("POSTGRES TABLE insert of one row measures ")
    );
    assert!(refusal.message.ends_with("above MAX SIZE 16KiB"));
    assert_eq!(
        attempts.load(Ordering::Relaxed),
        6,
        "the oversized row never checks out a connection"
    );

    let finish = emitter
        .finish(Instant::now())
        .await
        .assured("no rows remain in the transport");
    assert_eq!(finish, EmitterFinish::NothingHeld);
    let writes =
        sqlx::query_as::<_, (i64, String)>("SELECT seq, note FROM writes ORDER BY attempt")
            .fetch_all(&observer)
            .await
            .assured("the observer reads every committed insert and update");
    assert_eq!(
        writes,
        [
            (1, "inserted".to_string()),
            (1, "updated".to_string()),
            (11, "kept".to_string()),
            (21, "kept again".to_string()),
        ]
    );
    drop(emitter);
    environment
        .shutdown()
        .await
        .assured("the fixture shuts down");
}
