//! Public checks of published window headers and count summaries.
//!
//! Layer: test harness.
//! - **Owns.** Header/deadline/charge consistency and metadata-only empty-window pages.
//! - **Depends on.** Public typed inspection frames and command outcomes.
//! - **Must not know.** Runtime publications, accumulator internals or private snapshot bytes.

use super::*;

#[then(expr = "the last processor state redacts {string} in section {string}")]
async fn redacted_cells(world: &mut ScenarioWorld, field: String, section_name: String) {
    let state = read_last_entity_table(world, &section_name).await;
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("the fixture is a flat state table");
    };
    let index = table
        .columns
        .iter()
        .position(|candidate| {
            candidate.scope == StateTableColumnScope::State
                && candidate.field.name.as_str() == field
        })
        .assured("the table declares the inspected field");
    assert!(table.columns[index].field.sensitive);
    let mut observed = 0_usize;
    for frame in &table.frames {
        for row in frame.batch().rows() {
            assert!(matches!(row.get(index), Some(CellView::Redacted)));
            observed = observed
                .checked_add(1)
                .assured("a bounded returned row count");
        }
    }
    assert!(observed > 0);
}

#[then(expr = "the last deduplicator state dates every visible key")]
async fn seen_times(world: &mut ScenarioWorld) {
    assert_seen_times(world, "seen_at").await;
}

#[then(expr = "the last deduplicator state has {int} null cells in column {string}")]
async fn null_key_cells(world: &mut ScenarioWorld, expected: usize, column: String) {
    let state = read_last_entity_table(world, "keys").await;
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("the fixture is a flat state table");
    };
    let index = table
        .columns
        .iter()
        .position(|candidate| {
            candidate.scope == StateTableColumnScope::State
                && candidate.field.name.as_str() == column
        })
        .assured("the key schema declares this column");
    assert!(table.columns[index].field.optional);
    let mut actual = 0;
    for frame in &table.frames {
        actual += frame
            .batch()
            .rows()
            .filter(|row| matches!(row.get(index), Some(CellView::Null)))
            .count();
    }
    assert_eq!(actual, expected);
}

#[then(expr = "the last deduplicator state dates every visible key in column {string}")]
async fn seen_times_in_column(world: &mut ScenarioWorld, column: String) {
    assert_seen_times(world, &column).await;
}

async fn assert_seen_times(world: &ScenarioWorld, column: &str) {
    let state = read_last_entity_table(world, "keys").await;
    let times = section_times(&state, "keys", column);
    assert_eq!(times.len(), section_rows(&state, "keys").len());
    assert!(!times.is_empty());
    assert!(
        times.iter().all(|(_, time)| *time > 0),
        "the fixture ingests in the current domain time"
    );
}

#[then(expr = "the last window state has {int} branch headers for {int} retained rows each")]
async fn window_headers(world: &mut ScenarioWorld, branches: usize, rows: u64) {
    let header_state = read_last_entity_table(world, "header").await;
    let rows_state = read_last_entity_table(world, "rows").await;
    let acc_state = read_last_entity_table(world, "accumulators").await;
    let headers = section_rows(&header_state, "header");
    assert_eq!(headers.len(), branches);
    let mut identities = std::collections::BTreeSet::new();
    let mut total_bytes = 0_u64;
    for header in headers {
        assert!(
            identities.insert(header["branch"].to_string()),
            "one header per branch"
        );
        let fields = &header["fields"];
        assert_eq!(fields["rows"], rows);
        assert_eq!(fields["first_sequence"], 0);
        assert_eq!(fields["next_sequence"], rows);
        assert!(fields["incarnation"].as_u64().is_some());
        assert!(!fields["due_at"].is_null());
        let bytes = fields["state_bytes"]
            .as_u64()
            .assured("an exact byte charge");
        assert!(
            bytes > 0 && bytes <= 1_048_576,
            "the admitted window fits MAX STATE SIZE"
        );
        total_bytes = total_bytes
            .checked_add(bytes)
            .assured("the selected charge fits u64");
    }
    let described = describe_entity(world, &header_state.entity).await;
    assert_eq!(
        described.bytes, total_bytes,
        "complete byte counts use the header charge"
    );
    let mut earliest = BTreeMap::<String, i64>::new();
    for (branch, at) in section_times(&rows_state, "rows", "received_at") {
        let first = earliest.entry(branch).or_insert(at);
        *first = (*first).min(at);
    }
    for (branch, due) in section_times(&header_state, "header", "due_at") {
        let first = earliest
            .get(&branch)
            .assured("every populated branch has retained input");
        assert_eq!(
            due - first,
            3_600_000_000_000_i64,
            "the fixture has a one-hour width"
        );
    }
    let structures = section_rows(&acc_state, "accumulators");
    assert_eq!(
        structures.len(),
        branches
            .checked_mul(3)
            .assured("three structures per fixture branch")
    );
    for structure in structures {
        let fields = &structure["fields"];
        assert_eq!(fields["count"], rows);
        match fields["structure"].as_u64().assured("a demand index") {
            0 => assert_eq!(fields["kind"], "counter"),
            1 => assert_eq!(fields["kind"], "sum"),
            2 => assert_eq!(fields["kind"], "sequence"),
            other => panic!("the fixture declares three demands, got {other}"),
        }
    }
}

#[then(expr = "the last processor description matches the last inspected counts")]
fn described_counts(world: &mut ScenarioWorld) {
    let state = last_state(world);
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("the fixture is a flat state table");
    };
    let output = world
        .last_command_output
        .as_ref()
        .assured("DESCRIBE completed");
    let described = DescribedCounts::parse(output);
    let label = if processor_kind(state) == nervix_models::ModelKind::Deduplicator {
        "keys"
    } else {
        "rows"
    };
    assert_eq!(described.rows, table.rows, "output:\n{output}");
    for line in [
        format!("branches: {}", described.branches),
        format!("{label}: {}", table.rows),
        format!("state bytes: {}", described.bytes),
    ] {
        assert!(output.contains(&line), "missing {line:?} in {output}");
    }
}

#[then(expr = "the last window state keeps an empty branch header after sequence {int}")]
async fn empty_header(world: &mut ScenarioWorld, next: u64) {
    let header_state = read_last_entity_table(world, "header").await;
    let headers = section_rows(&header_state, "header");
    assert_eq!(headers.len(), 1);
    let tenant = headers[0]["branch"]["tenant"]
        .as_str()
        .assured("the empty branch header carries its tenant")
        .to_owned();
    let fields = &headers[0]["fields"];
    assert_eq!(fields["rows"], 0);
    assert!(fields["first_sequence"].is_null());
    assert_eq!(fields["next_sequence"], next);
    assert!(fields["incarnation"].as_u64().is_some());
    assert!(fields["due_at"].is_null());
    assert_eq!(fields["state_bytes"], 1024);
    let StateInspectionResult::Table(header_table) = &header_state.result else {
        panic!("the fixture is a flat state table");
    };
    assert!(header_table.continuation.is_none());

    let entity = header_state
        .entity
        .domain_node()
        .assured("window header names a domain node");
    let client = world
        .transaction_clients
        .values()
        .next()
        .assured("a client is connected")
        .clone();
    let acc_outcome = client
        .execute(format!(
            "SHOW WINDOW PROCESSOR {} STATE accumulators WHERE branch.tenant = '{}' FORMAT JSON;",
            entity.node.identifier,
            tenant.replace('\'', "''")
        ))
        .await
        .assured("reading filtered accumulators completes");
    assert!(acc_outcome.succeeded(), "{}", acc_outcome.message);
    let acc_state = acc_outcome
        .state
        .as_deref()
        .assured("filtered accumulators return typed state");
    let structures = section_rows(acc_state, "accumulators");
    assert_eq!(structures.len(), 3);
    for structure in structures {
        assert_eq!(structure["fields"]["count"], 0);
    }
}
