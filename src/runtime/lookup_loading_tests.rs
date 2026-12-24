use std::{collections::BTreeMap, time::Duration};

use nervix_execution::{CapacityWaits, ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_models::{
    CodecJaqFormat, CodecJaqTransformations, CodecWireFormat, CreateCodec, CreateSchema,
    CreateWireSchema, HeldMemoryHolder, JsonType, ParseAsType, ResolvedCodecWireFormat, ResourceId,
    SchemaField, Timestamp, WireSchemaField,
};
use nervix_primitives::sync::StdArc;
use tempfile::{TempDir, tempdir};
use tokio::io::AsyncBufReadExt as _;
use ubyte::ByteUnit;

use super::*;
use crate::{
    resource::ResourceStore,
    runtime::test_fixtures::{domain, named},
    runtime_schema::{ArrowBackings, RuntimeValue, compile_codec, compile_schema},
};

/// The lookup every test reads.
fn lookup_name() -> LookupName {
    named("zip_codes_by_zip")
}

/// A zip code's entry: its zip, optional only where a test needs an entry without one, its city,
/// and an optional note a test pads a line with.
fn entry_schema(optional_zip: bool) -> Arc<CompiledSchema> {
    Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("zip_code_entry"),
        fields: vec![
            SchemaField {
                name: named("zip"),
                ty: ParseAsType::String,
                optional: optional_zip,
                sensitive: false,
            },
            SchemaField {
                name: named("city"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("note"),
                ty: ParseAsType::String,
                optional: true,
                sensitive: false,
            },
        ],
    }))
}

/// A JAQ codec of `format` that keeps every value as one entry.
fn jaq_codec(format: CodecJaqFormat, optional_zip: bool) -> Arc<CompiledCodec> {
    let transformations = CodecJaqTransformations {
        on_ingestion: Some(".".to_string()),
        on_emitting: None,
        on_emitting_batch: None,
    };
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("zip_code_codec"),
            wire_format: CodecWireFormat::JaqNative {
                format,
                transformations: transformations.clone(),
            },
            schema: named("zip_code_entry"),
            encoding_rules: Vec::new(),
        },
        entry_schema(optional_zip),
        ResolvedCodecWireFormat::JaqNative {
            format,
            transformations: &transformations,
        },
    )
    .expect("the JAQ codec compiles over the entry schema")
}

/// A WIRE JSON codec of the entry, which reads each line whole.
fn wire_json_codec(optional_zip: bool) -> Arc<CompiledCodec> {
    let wire = CreateWireSchema {
        labels: Default::default(),
        name: named("zip_code_wire"),
        strictness: Default::default(),
        fields: vec![
            WireSchemaField {
                name: named("zip"),
                ty: JsonType::String,
                optional: optional_zip,
            },
            WireSchemaField {
                name: named("city"),
                ty: JsonType::String,
                optional: false,
            },
            WireSchemaField {
                name: named("note"),
                ty: JsonType::String,
                optional: true,
            },
        ],
    };
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("zip_code_codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: wire.name.clone(),
            },
            schema: named("zip_code_entry"),
            encoding_rules: Vec::new(),
        },
        entry_schema(optional_zip),
        ResolvedCodecWireFormat::Json((&wire).into()),
    )
    .expect("the WIRE JSON codec compiles over the entry schema")
}

/// A node whose relay class holds `relay`, whose relay operations, and so the decoding's largest
/// sized piece, are `piece` bytes, and whose read buffers hold `chunk` bytes.
fn executor(relay: ByteUnit, piece: ByteUnit, chunk: ByteUnit) -> Executor {
    Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            relay,
            ..MemoryBudgets::default()
        },
        limits: OperationLimits {
            relay_encoded_bytes: piece,
            relay_decoded_bytes: piece,
            relay_scratch_bytes: piece,
            bulk_chunk_bytes: chunk,
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("a relay class that holds two of these relay operations is consistent")
}

/// A lookup file, removed with the test.
struct LookupFile {
    directory: TempDir,
    content: ResourceContentFile,
}

fn lookup_file(contents: &[u8]) -> LookupFile {
    let directory = tempdir().expect("a temporary directory for the lookup file");
    let path = directory.path().join("zip_codes");
    std::fs::write(&path, contents).expect("the lookup file is written");
    LookupFile {
        directory,
        content: ResourceContentFile::unowned(path),
    }
}

/// What reading a lookup file produced: its entries' cities by zip, in key order.
type Cities = BTreeMap<String, String>;

/// Reads `file` through `codec` as a lookup's load does, jobs of a value-by-value read producing
/// at most `set_messages` messages, and indexes its entries by zip.
async fn load(
    executor: &Executor,
    codec: &Arc<CompiledCodec>,
    file: &LookupFile,
    set_messages: usize,
) -> LookupRuntimeResult<Cities> {
    let lookup = lookup_name();
    let reading = LookupFileReading {
        executor,
        lookup: &lookup,
        content: &file.content,
        codec,
        set_messages,
        chunk_bytes: executor.limits().bulk_chunk_bytes.as_u64().arch_into(),
    };
    let opened = file
        .content
        .open_async()
        .await
        .expect("the lookup file opens");
    let entries = match codec.piece_format() {
        Some(format) => reading.read_values(opened, format).await?,
        None => reading.read_lines(opened).await?,
    };
    let index = reading.index_keys(&entries, &named("zip")).await?;
    let mut cities = Cities::new();
    for (zip, row) in index {
        let city = entries
            .batch
            .value(row, "city")
            .expect("every entry's city reads")
            .expect("every entry has a city");
        let RuntimeValue::String(city) = city else {
            panic!("a city is a string: {city:?}");
        };
        cities.insert(zip, city);
    }
    Ok(cities)
}

fn cities(entries: &[(&str, &str)]) -> Cities {
    entries
        .iter()
        .map(|(zip, city)| (zip.to_string(), city.to_string()))
        .collect()
}

/// The place a failed load names, from the lookup's context in `report`.
fn failed_place(report: &Report<LookupRuntimeError>) -> LookupFilePlace {
    match report.current_context() {
        LookupRuntimeError::Decode { place, .. }
        | LookupRuntimeError::ReadKey { place, .. }
        | LookupRuntimeError::MissingKey { place, .. } => *place,
        other => panic!("the load fails at a place of its file: {other:?}"),
    }
}

/// Twenty entries, each value written over several lines, with blank lines and leading space
/// between them.
fn spread_values() -> (Vec<u8>, Cities) {
    let mut text = String::new();
    let mut expected = Cities::new();
    for index in 0..20 {
        let zip = format!("{:05}", 60_600 + index);
        let city = format!("city number {index}");
        text.push_str(&format!(
            "  {{\n    \"zip\": \"{zip}\",\n\n    \"city\": \"{city}\"\n  }}\n\n"
        ));
        expected.insert(zip, city);
    }
    (text.into_bytes(), expected)
}

#[nervix_primitives::test]
async fn values_written_over_several_lines_load_with_values_split_across_reads() {
    let (contents, expected) = spread_values();
    let file = lookup_file(&contents);
    let codec = jaq_codec(CodecJaqFormat::Json, false);
    // Pieces of 16 bytes start smaller than any value, so values are found across reads.
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Byte(16),
        ByteUnit::Kibibyte(1),
    );

    let loaded = load(&executor, &codec, &file, 2)
        .await
        .expect("a JSON file of values over several lines loads");

    assert_eq!(loaded, expected);
    assert_eq!(
        executor.memory(MemoryClass::Relay).reserved_bytes,
        0,
        "every piece's charge goes back once its messages are in the batch"
    );
}

#[nervix_primitives::test]
async fn a_cbor_sequence_loads_value_by_value() {
    let mut contents = Vec::new();
    for (zip, city) in [("60601", "Chicago"), ("10001", "New York")] {
        let value = serde_json::json!({ "zip": zip, "city": city });
        ciborium::into_writer(&value, &mut contents).expect("a JSON value encodes as CBOR");
    }
    let file = lookup_file(&contents);
    let codec = jaq_codec(CodecJaqFormat::Cbor, false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Byte(16),
        ByteUnit::Kibibyte(1),
    );

    let loaded = load(&executor, &codec, &file, 1)
        .await
        .expect("a CBOR sequence loads");

    assert_eq!(
        loaded,
        cities(&[("10001", "New York"), ("60601", "Chicago")])
    );
}

/// Three values, the last of them malformed, its text starting on line 7.
const MALFORMED_THIRD_VALUE: &str = "{\"zip\": \"60601\", \"city\": \"Chicago\"}\n\n{\n\x20 \
                                     \"zip\": \"10001\",\n\x20 \"city\": \"New York\"\n}\n{\n\x20 \
                                     \"zip\": \"60602\",\n\x20 \"city\":\n}\n";

#[nervix_primitives::test]
async fn a_malformed_value_names_its_position_and_the_line_it_starts_on() {
    let file = lookup_file(MALFORMED_THIRD_VALUE.as_bytes());
    let codec = jaq_codec(CodecJaqFormat::Json, false);

    // Read buffers smaller than a line find the line a value starts on across several reads.
    for chunk in [
        ByteUnit::Kibibyte(1),
        ByteUnit::Byte(1),
        ByteUnit::Byte(3),
        ByteUnit::Byte(8),
    ] {
        let executor = executor(ByteUnit::Kibibyte(64), ByteUnit::Kibibyte(4), chunk);
        for set_messages in [1, 1024] {
            let failed = load(&executor, &codec, &file, set_messages)
                .await
                .expect_err("a malformed value fails the load");

            assert!(
                matches!(failed.current_context(), LookupRuntimeError::Decode { .. }),
                "{failed:?}"
            );
            assert_eq!(
                failed_place(&failed),
                LookupFilePlace::Value {
                    position: 2,
                    line: Some(7),
                },
                "jobs of {set_messages} messages, read buffers of {chunk}"
            );
            assert!(
                format!("{failed:#}").starts_with(
                    "failed to decode lookup 'zip_codes_by_zip' value 2 starting on line 7: "
                ),
                "{failed:#}"
            );
        }
    }
}

#[nervix_primitives::test]
async fn a_value_the_file_ends_inside_fails_the_load() {
    let contents = "{\"zip\": \"60601\", \"city\": \"Chicago\"}\n{\"zip\": \"10001\",";
    let file = lookup_file(contents.as_bytes());
    let codec = jaq_codec(CodecJaqFormat::Json, false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Kibibyte(1),
    );

    let failed = load(&executor, &codec, &file, 1024)
        .await
        .expect_err("a value cut off by the end of the file fails the load");

    assert_eq!(
        failed_place(&failed),
        LookupFilePlace::Value {
            position: 1,
            line: Some(2),
        }
    );
}

#[nervix_primitives::test]
async fn an_entry_without_its_key_names_its_value_and_line() {
    let contents = "{\"zip\": \"60601\", \"city\": \"Chicago\"}\n{\"zip\": \"10001\", \"city\": \
                    \"New York\"}\n\n\n{\n\"city\": \"Nowhere\"\n}\n";
    let file = lookup_file(contents.as_bytes());
    let codec = jaq_codec(CodecJaqFormat::Json, true);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Kibibyte(1),
    );

    let failed = load(&executor, &codec, &file, 1024)
        .await
        .expect_err("an entry without its key fails the load");

    assert!(
        matches!(
            failed.current_context(),
            LookupRuntimeError::MissingKey { .. }
        ),
        "{failed:?}"
    );
    assert_eq!(
        failed_place(&failed),
        LookupFilePlace::Value {
            position: 2,
            line: Some(5),
        }
    );
}

#[nervix_primitives::test]
async fn a_malformed_cbor_item_names_its_position_only() {
    let mut contents = Vec::new();
    let value = serde_json::json!({ "zip": "60601", "city": "Chicago" });
    ciborium::into_writer(&value, &mut contents).expect("a JSON value encodes as CBOR");
    // Additional information 28 is reserved in every major type, so no item starts with it.
    contents.push(0x1c);
    let file = lookup_file(&contents);
    let codec = jaq_codec(CodecJaqFormat::Cbor, false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Kibibyte(1),
    );

    let failed = load(&executor, &codec, &file, 1024)
        .await
        .expect_err("a malformed item fails the load");

    assert_eq!(
        failed_place(&failed),
        LookupFilePlace::Value {
            position: 1,
            line: None,
        }
    );
    assert!(
        format!("{failed:#}").starts_with("failed to decode lookup 'zip_codes_by_zip' value 1: "),
        "{failed:#}"
    );
}

#[nervix_primitives::test]
async fn lines_end_at_line_feeds_and_blank_lines_hold_no_entry() {
    let contents = "{\"zip\":\"60601\",\"city\":\"Chicago\"}\r\n\x20 \
                    \t\r\n\n{\"zip\":\"10001\",\"city\":\"New \
                    York\"}\n{\"zip\":\"94105\",\"city\":\"San Francisco\"}";
    let file = lookup_file(contents.as_bytes());
    let codec = wire_json_codec(false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Kibibyte(1),
    );

    let loaded = load(&executor, &codec, &file, 1024)
        .await
        .expect("lines with CRLF ends, blank lines and no final line end load");

    assert_eq!(
        loaded,
        cities(&[
            ("10001", "New York"),
            ("60601", "Chicago"),
            ("94105", "San Francisco"),
        ])
    );
}

#[nervix_primitives::test]
async fn a_line_that_fails_to_decode_names_its_line() {
    let contents = "{\"zip\":\"60601\",\"city\":\"Chicago\"}\n\n{not-json}\n";
    let file = lookup_file(contents.as_bytes());
    let codec = wire_json_codec(false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Kibibyte(1),
    );

    let failed = load(&executor, &codec, &file, 1024)
        .await
        .expect_err("a malformed line fails the load");

    assert_eq!(failed_place(&failed), LookupFilePlace::Line(3));
    assert!(
        format!("{failed:#}").starts_with("failed to decode lookup 'zip_codes_by_zip' line 3: "),
        "{failed:#}"
    );
}

#[nervix_primitives::test]
async fn an_entry_without_its_key_names_its_line() {
    let contents = "{\"zip\":\"60601\",\"city\":\"Chicago\"}\n\n{\"city\":\"Nowhere\"}\n";
    let file = lookup_file(contents.as_bytes());
    let codec = wire_json_codec(true);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Kibibyte(1),
    );

    let failed = load(&executor, &codec, &file, 1024)
        .await
        .expect_err("an entry without its key fails the load");

    assert!(
        matches!(
            failed.current_context(),
            LookupRuntimeError::MissingKey { .. }
        ),
        "{failed:?}"
    );
    assert_eq!(failed_place(&failed), LookupFilePlace::Line(3));
    assert!(
        format!("{failed:#}")
            .starts_with("lookup 'zip_codes_by_zip' line 3 is missing key field 'zip'"),
        "{failed:#}"
    );
}

#[nervix_primitives::test]
async fn a_line_that_is_not_utf8_is_named() {
    let mut contents = b"{\"zip\":\"60601\",\"city\":\"Chicago\"}\n".to_vec();
    contents.extend_from_slice(b"{\"zip\":\"\xff\",\"city\":\"Nowhere\"}\n");
    let file = lookup_file(&contents);
    let codec = wire_json_codec(false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Kibibyte(1),
    );

    let failed = load(&executor, &codec, &file, 1024)
        .await
        .expect_err("a line that is not UTF-8 fails the load");

    assert!(
        matches!(
            failed.current_context(),
            LookupRuntimeError::LineNotText { line: 2, .. }
        ),
        "{failed:?}"
    );
}

/// A line of an entry's zip and city, with a note of `bytes` bytes.
fn padded_line(zip: &str, city: &str, bytes: usize) -> String {
    format!(
        "{{\"zip\":\"{zip}\",\"city\":\"{city}\",\"note\":\"{}\"}}\n",
        "x".repeat(bytes)
    )
}

#[nervix_primitives::test]
async fn lookup_backings_count_while_each_loaded_copy_is_held() {
    let runtime = Runtime::new();
    let file = lookup_file(padded_line("60601", "Chicago", 4096).as_bytes());
    let store_root = tempdir().expect("a directory for installed lookup resources");
    let store = ResourceStore::open(store_root.path(), runtime.executor().clone())
        .expect("the resource store opens");
    let resource = ResourceId::new(domain("lookup_accounting"), named("zip_codes"), 1);
    store
        .install_from_directory(
            resource.clone(),
            file.directory.path(),
            named("node-1"),
            Timestamp::from_unix_nanos(0),
        )
        .await
        .expect("the lookup resource installs");
    runtime.attach_resource_store(StdArc::new(store));

    let plan = LookupResourcePlan {
        name: lookup_name(),
        key_field: named("zip"),
        resource,
        path: "zip_codes".to_string(),
        codec: named("zip_code_codec"),
    };
    let codec = wire_json_codec(false);
    let lookup = runtime
        .load_lookup_runtime(plan.clone(), codec.clone())
        .await
        .expect("the original lookup loads");
    let bytes = lookup_backing_bytes(&lookup);
    assert!(bytes >= 4096, "the table holds the padded value");
    assert_lookup_memory(&runtime, bytes);

    let replacement = runtime
        .load_lookup_runtime(plan, codec)
        .await
        .expect("a separate replacement lookup loads");
    let replacement_bytes = lookup_backing_bytes(&replacement);
    let both = bytes
        .checked_add(replacement_bytes)
        .assured("both test tables fit in node memory");
    assert_lookup_memory(&runtime, both);
    drop(lookup);
    assert_lookup_memory(&runtime, replacement_bytes);
    drop(replacement);
    assert_lookup_memory(&runtime, 0);
}

fn lookup_backing_bytes(lookup: &LookupRuntime) -> u64 {
    let mut backings = ArrowBackings::default();
    backings.include_batch(lookup.batch.batch());
    backings.bytes()
}

fn assert_lookup_memory(runtime: &Runtime, bytes: u64) {
    let report = runtime.held_memory_report();
    assert_eq!(report.bytes_of(HeldMemoryHolder::State), Some(bytes));
    assert_eq!(report.total_bytes, bytes);
}

#[nervix_primitives::test]
async fn a_long_lookup_line_counts_its_reservation_until_it_is_released() {
    let file = lookup_file(padded_line("60601", "Chicago", 4096).as_bytes());
    let lookup = lookup_name();
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Byte(256),
    );
    let codec = wire_json_codec(false);
    let reading = LookupFileReading {
        executor: &executor,
        lookup: &lookup,
        content: &file.content,
        codec: &codec,
        set_messages: 1,
        chunk_bytes: 256,
    };

    let long = reading
        .read_long_line(0, 1)
        .await
        .expect("the long line loads");
    let charged = long.charge.bytes();
    assert!(charged > 4096, "the reservation grew to hold the long line");
    let report = executor.held_memory().report();
    assert_eq!(report.bytes_of(HeldMemoryHolder::State), Some(charged));
    assert_eq!(report.total_bytes, charged);

    drop(long);
    let report = executor.held_memory().report();
    assert_eq!(report.bytes_of(HeldMemoryHolder::State), Some(0));
    assert_eq!(report.total_bytes, 0);
}

#[nervix_primitives::test]
async fn a_line_longer_than_the_read_buffer_is_read_whole_and_counted() {
    let mut contents = padded_line("60601", "Chicago", 8 * 1024);
    contents.push_str("{\"zip\":\"10001\",\"city\":\"New York\"}\n");
    contents.push_str(&padded_line("94105", "San Francisco", 4 * 1024));
    let file = lookup_file(contents.as_bytes());
    let codec = wire_json_codec(false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Byte(256),
    );

    let loaded = load(&executor, &codec, &file, 1024)
        .await
        .expect("lines longer than the read buffer load");

    assert_eq!(
        loaded,
        cities(&[
            ("10001", "New York"),
            ("60601", "Chicago"),
            ("94105", "San Francisco"),
        ])
    );
    let relay = executor.memory(MemoryClass::Relay);
    assert_eq!(relay.reserved_bytes, 0, "a long line's charge goes back");
    assert!(
        relay.granted > 0,
        "a long line is counted in the relay class while it is held"
    );
}

#[nervix_primitives::test]
async fn a_long_line_of_a_codec_that_unfolds_it_is_read_again_from_the_file() {
    let mut contents = String::from("{zip: \"60601\", city: \"Chicago\"}\n");
    contents.push_str(&format!(
        "{{zip: \"10001\", city: \"New {}York\"}}\n",
        " ".repeat(2 * 1024)
    ));
    let file = lookup_file(contents.as_bytes());
    let codec = jaq_codec(CodecJaqFormat::Yaml, false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Byte(256),
    );

    let loaded = load(&executor, &codec, &file, 1024)
        .await
        .expect("a long YAML line loads");

    let new_york = format!("New {}York", " ".repeat(2 * 1024));
    assert_eq!(
        loaded,
        cities(&[("10001", new_york.as_str()), ("60601", "Chicago")])
    );
    assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
}

#[nervix_primitives::test]
async fn a_blank_line_longer_than_the_read_buffer_holds_no_entry() {
    let mut contents = String::from("{\"zip\":\"60601\",\"city\":\"Chicago\"}\n");
    contents.push_str(&" \t".repeat(1024));
    contents.push_str("\r\n{\"zip\":\"10001\",\"city\":\"New York\"}\n");
    let file = lookup_file(contents.as_bytes());
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Byte(256),
    );

    for codec in [
        wire_json_codec(false),
        jaq_codec(CodecJaqFormat::Yaml, false),
    ] {
        let loaded = load(&executor, &codec, &file, 1024)
            .await
            .expect("a long blank line is skipped like any blank line");

        assert_eq!(
            loaded,
            cities(&[("10001", "New York"), ("60601", "Chicago")])
        );
    }
    assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
}

#[nervix_primitives::test]
async fn a_long_line_that_fails_to_decode_names_its_line() {
    let mut contents = String::from("{\"zip\":\"60601\",\"city\":\"Chicago\"}\n\n");
    // The mapping is never closed, so the line is malformed in JSON and in YAML.
    contents.push_str(&format!(
        "{{\"zip\":\"10001\",\"city\":\"New York\",\"note\":\"{}\"\n",
        "x".repeat(2 * 1024)
    ));
    let file = lookup_file(contents.as_bytes());
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Byte(256),
    );

    for codec in [
        wire_json_codec(false),
        jaq_codec(CodecJaqFormat::Yaml, false),
    ] {
        let failed = load(&executor, &codec, &file, 1024)
            .await
            .expect_err("a malformed long line fails the load");

        assert_eq!(failed_place(&failed), LookupFilePlace::Line(3));
        assert!(
            format!("{failed:#}")
                .starts_with("failed to decode lookup 'zip_codes_by_zip' line 3: "),
            "{failed:#}"
        );
    }
    assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
}

#[nervix_primitives::test]
async fn a_line_its_memory_class_could_never_hold_is_refused_at_once() {
    let mut contents = String::from("{\"zip\":\"10001\",\"city\":\"New York\"}\n");
    contents.push_str(&padded_line("60601", "Chicago", 32 * 1024));
    let file = lookup_file(contents.as_bytes());
    let codec = wire_json_codec(false);
    let executor = executor(
        ByteUnit::Kibibyte(16),
        ByteUnit::Kibibyte(2),
        ByteUnit::Byte(256),
    );

    let failed = load(&executor, &codec, &file, 1024)
        .await
        .expect_err("a line larger than its class is refused");

    assert!(
        matches!(
            failed.current_context(),
            LookupRuntimeError::LineExceedsMemory { line: 2, .. }
        ),
        "{failed:?}"
    );
    assert!(
        matches!(
            failed.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::ExceedsBudget { class: "relay", .. })
        ),
        "the refusal names the class beneath: {failed:?}"
    );
    assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
}

/// A long line waits for room the relay class does not have now, holding nothing of it while it
/// waits, and loads once room frees: a full class holds the load back and never fails it.
#[nervix_primitives::test]
async fn a_long_line_waits_for_room_while_it_holds_none_of_the_class() {
    let mut contents = padded_line("60601", "Chicago", 8 * 1024);
    contents.push_str("{\"zip\":\"10001\",\"city\":\"New York\"}\n");
    let file = lookup_file(contents.as_bytes());
    let codec = wire_json_codec(false);
    let executor = executor(
        ByteUnit::Kibibyte(64),
        ByteUnit::Kibibyte(4),
        ByteUnit::Byte(256),
    );
    let capacity = executor.memory(MemoryClass::Relay).capacity_bytes;
    // Room for the line's first read and none for the rest of it.
    let held = executor
        .try_reserve(
            MemoryClass::Relay,
            capacity
                .checked_sub(256)
                .assured("the relay class holds more than one read buffer"),
        )
        .assured("the test holds the relay class but one read buffer");
    let waits = CapacityWaits::new();
    let reporting = executor.reporting_waits_to(&waits);
    let loading = nervix_primitives::task::spawn(async move {
        let file = file;
        load(&reporting, &codec, &file, 1024).await
    });
    nervix_primitives::time::timeout(Duration::from_secs(30), waits.began())
        .await
        .assured("the long line waits for relay room");
    assert!(
        !loading.is_finished(),
        "the load waits for room rather than failing"
    );
    assert_eq!(
        executor.memory(MemoryClass::Relay).refused,
        0,
        "a line its class can hold is never refused, however full the class is now"
    );
    drop(held);

    let loaded = nervix_primitives::time::timeout(Duration::from_secs(30), loading)
        .await
        .assured("the load finishes once room frees")
        .assured("the loading task joins")
        .expect("the long line loads once room frees");

    assert_eq!(
        loaded,
        cities(&[("10001", "New York"), ("60601", "Chicago")])
    );
}

/// Reads every line of `file` as a lookup's load does, a line longer than the buffer read whole
/// through its counted path, and answers the lines' bytes without their line ends.
async fn read_raw_lines(executor: &Executor, file: &LookupFile) -> Vec<Vec<u8>> {
    let lookup = lookup_name();
    let codec = wire_json_codec(false);
    let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64().arch_into();
    let reading = LookupFileReading {
        executor,
        lookup: &lookup,
        content: &file.content,
        codec: &codec,
        set_messages: 1024,
        chunk_bytes,
    };
    let opened = file
        .content
        .open_async()
        .await
        .expect("the lookup file opens");
    let mut lines = LookupLines::new(opened, chunk_bytes);
    let mut read = Vec::new();
    loop {
        let next = lines.next().await.expect("the lookup file reads");
        match next {
            None => return read,
            Some(NextLine::Held { bytes, .. }) => read.push(bytes.to_vec()),
            Some(NextLine::Long { number, start }) => {
                let long = reading
                    .read_long_line(start, number)
                    .await
                    .expect("a long line reads");
                let after = start
                    .checked_add(long.consumed)
                    .assured("a line lies within its file");
                lines.resume(after).await.expect("the reader resumes");
                read.push(long.bytes);
            }
        }
    }
}

/// Lines keep the meaning tokio's line reader gave them: whatever the read buffer's size, a line
/// ends at `\n`, a `\r` before it is dropped, the last line needs no line end, and a line longer
/// than the buffer is read whole.
#[nervix_primitives::test]
async fn lines_match_tokios_line_reader_at_every_buffer_size() {
    let inputs: [&[u8]; 9] = [
        b"",
        b"\n",
        b"one",
        b"one\n",
        b"one\r\ntwo\r\n\r\nthree",
        b"\r\n\r\n",
        b"a\rb\nc\r",
        b"  first  \n\n\tsecond\t\r\nthird line that is longer than most buffers\n",
        b"x\ny\nzz\nwww\n\n\n",
    ];
    for input in inputs {
        let mut expected = Vec::new();
        let mut tokio_lines = tokio::io::BufReader::new(input).lines();
        while let Some(line) = tokio_lines
            .next_line()
            .await
            .expect("an ASCII input reads as lines")
        {
            expected.push(line.into_bytes());
        }
        let file = lookup_file(input);
        for chunk in [1_u64, 2, 3, 4, 5, 7, 8, 13, 64] {
            let executor = executor(
                ByteUnit::Kibibyte(64),
                ByteUnit::Kibibyte(4),
                ByteUnit::Byte(chunk),
            );
            let read = read_raw_lines(&executor, &file).await;
            assert_eq!(
                read,
                expected,
                "lines of {:?} read through a buffer of {chunk} bytes",
                String::from_utf8_lossy(input)
            );
            assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
        }
    }
}
