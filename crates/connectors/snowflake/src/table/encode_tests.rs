//! Outside the layer order: a finished request and the memory it holds.

use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array};
use nervix_primitives::{sync::StdArc, time::timeout};
use serde_json::{Value as Json, json};

use super::*;
use crate::{
    statement::InsertColumn,
    table::{
        test_table::{HandedRows, batch, column, context, number, plan},
        values::ValueRefusal,
    },
    test_account::executor_with,
    test_allocations::allocated,
};

const MIB: u64 = 1024 * 1024;

/// The insert of `count` whole numbers into the column "Id".
fn insert(count: i64) -> StatementSource {
    let ids: ArrayRef = StdArc::new(Int64Array::from_iter_values(0..count));
    let handed = HandedRows::every(batch(&[("Id", ids)]));
    StatementSource::Insert {
        rows: OwnedRows::of(&handed.rows()),
        plan: Arc::new(plan(vec![column("Id", number(19, 0))])),
    }
}

#[nervix_primitives::test]
async fn a_request_holds_the_statement_its_values_and_its_context() {
    let executor = Executor::default();
    let request = encode(&executor, insert(2), &context(), 1_000)
        .await
        .expect("the node has the memory");
    assert_eq!(
        request.size,
        u64::try_from(request.body.len()).expect("a size")
    );
    let body: Json = serde_json::from_slice(&request.body).expect("the body is JSON");
    assert_eq!(
        body["bindings"]["1"],
        json!({"type": "FIXED", "value": "0"})
    );
    assert_eq!(
        body["bindings"]["2"],
        json!({"type": "FIXED", "value": "1"})
    );
    let statement = body["statement"].as_str().expect("the statement is a text");
    assert!(
        statement.starts_with(r#"INSERT INTO "LAB"."PUBLIC"."Measurements" ("Id")"#),
        "{statement}"
    );
    assert_eq!(body["database"], "LAB");
    assert_eq!(body["schema"], "PUBLIC");
    assert_eq!(body["warehouse"], "COMPUTE_WH");
    assert_eq!(body["role"], "READINGS_WRITER");
}

#[nervix_primitives::test]
async fn a_request_keeps_the_memory_of_its_body_and_its_answers_and_gives_back_the_rest() {
    let executor = Executor::default();
    let held = || executor.snapshot().data.total_bytes;
    // The rows are many, so the statement took far more than its text.
    let request = encode(&executor, insert(5_000), &context(), 1_000)
        .await
        .expect("the node has the memory");
    assert_eq!(held(), request.size + 1_000);
    let EncodedRequest { body, room, .. } = request;
    // The transport holds the body for as long as it sends it.
    let sent = body.clone();
    drop(body);
    assert_eq!(held(), u64::try_from(sent.len()).expect("a size") + 1_000);
    drop(sent);
    assert_eq!(held(), 1_000);
    drop(room);
    assert_eq!(held(), 0);
}

#[nervix_primitives::test]
async fn every_lookup_fits_the_memory_that_is_kept_for_it() {
    // The longest names there are, in the longest characters.
    let longest = "\u{1F600}".repeat(255);
    let table = TableReference {
        database: longest.clone(),
        schema: longest.clone(),
        table: longest,
    };
    let context = StatementContext {
        database: table.database.clone(),
        schema: table.schema.clone(),
        ..context().as_ref().clone()
    };
    for source in [
        StatementSource::Autocommit,
        StatementSource::Facts(table.clone()),
        StatementSource::Description(table.clone()),
    ] {
        let nothing = Executor::default().charge_nothing(DataKind::Emitting);
        let mut charge = GrowingCharge::new(nothing);
        let cancellation = Cancellation::cooperative();
        let (taken, size) = allocated(|| {
            let statement = source
                .build(&mut charge, &cancellation)
                .expect("the node has the memory");
            body_size(&statement, &context)
        });
        // The database and the schema stand in the context of every statement.
        assert!(size > 2_000, "{size}");
        assert!(taken <= LOOKUP_BYTES, "{source:?} takes {taken} bytes");
    }
}

#[nervix_primitives::test]
async fn a_request_the_node_never_has_the_memory_for_is_too_large() {
    let executor = executor_with(200 * MIB);
    let refused = encode(&executor, insert(400_000), &context(), 1_000)
        .await
        .err()
        .expect("the insert takes more than the node has");
    assert_eq!(*refused.current_context(), EncodeError::Memory);
    assert!(EncodeError::is_too_large(&refused), "{refused:#}");
    assert_eq!(executor.snapshot().data.total_bytes, 0);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_request_waits_for_memory_that_others_hold() {
    let executor = executor_with(200 * MIB);
    let others = executor
        .reserve(DataKind::Emitting, 200 * MIB)
        .await
        .expect("the node has the memory");
    let context = context();
    let mut encoding = std::pin::pin!(encode(&executor, insert(2), &context, 1_000));
    let waited = timeout(Duration::from_secs(3_600), encoding.as_mut()).await;
    assert!(
        waited.is_err(),
        "the node has no memory for the request yet"
    );
    drop(others);
    encoding.await.expect("the memory is free again");
}

#[nervix_primitives::test]
async fn a_value_the_table_does_not_take_ends_the_request() {
    let ids: ArrayRef = StdArc::new(Int64Array::from(vec![1, 100]));
    let handed = HandedRows::every(batch(&[("Id", ids)]));
    let source = StatementSource::Insert {
        rows: OwnedRows::of(&handed.rows()),
        plan: Arc::new(plan(vec![InsertColumn {
            is_required: true,
            ..column("Id", number(2, 0))
        }])),
    };
    let refused = encode(&Executor::default(), source, &context(), 1_000)
        .await
        .err()
        .expect("the column does not take the second row");
    assert_eq!(*refused.current_context(), EncodeError::Value);
    assert_eq!(
        refused.downcast_ref::<ValueRefusal>(),
        Some(&ValueRefusal::Integer { precision: 2 })
    );
    assert!(!EncodeError::is_too_large(&refused));
}
