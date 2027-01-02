//! Outside the layer order: tests of the pinned image's Storage Write API path.
//!
//! - **Owns.** An input descriptor, representative values and assertions on independent SQL reads.
//! - **Depends on.** Public Storage Write API messages, Prost and the BigQuery fixture.
//! - **Must not know.** The connector's encoding, batching or outcomes.

use std::io;

use futures_util::future::{try_join_all, try_join3};
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, ProtoRows, ProtoSchema,
    append_rows_request::{ProtoData, Rows},
    append_rows_response::Response,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::task::consume_budget;
use nervix_test_environment::bigquery::{Fixture, PROJECT, REQUEST_TIMEOUT, RestClient, authorize};
use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, Value as ProtoValue};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    field_descriptor_proto::{Label, Type},
};
use reqwest::Method;
use serde_json::{Value, json};
use tonic::Request;

use super::rest::{create_table, json_response, query};

const MOMENT: i64 = 1_760_000_000_123_456;
const DECIMAL: &str = "123456789012345678901.123456789";
const U64_DECIMAL: &str = "18446744073709551615";

fn columns() -> Value {
    let items = json!([{"name": "items", "type": "INTEGER", "mode": "REPEATED"}]);
    json!([
        {"name": "label", "type": "STRING", "mode": "REQUIRED"},
        {"name": "triple", "type": "INTEGER", "mode": "REPEATED"},
        {"name": "optional_values", "type": "RECORD", "mode": "NULLABLE", "fields": items},
        {"name": "pairs", "type": "RECORD", "mode": "REPEATED", "fields": items},
        {"name": "success", "type": "BOOLEAN", "mode": "NULLABLE"},
        {"name": "octets", "type": "BYTES", "mode": "NULLABLE"},
        {"name": "recorded_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "decimal_value", "type": "NUMERIC", "mode": "NULLABLE"},
        {"name": "unsigned_value", "type": "NUMERIC", "mode": "NULLABLE"},
    ])
}

fn field(name: &str, number: i32, kind: Type, label: Label) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.to_owned()),
        number: Some(number),
        label: Some(label.into()),
        r#type: Some(kind.into()),
        ..FieldDescriptorProto::default()
    }
}

fn record(name: &str, number: i32, label: Label) -> FieldDescriptorProto {
    FieldDescriptorProto {
        type_name: Some(".Reading.Values".to_owned()),
        ..field(name, number, Type::Message, label)
    }
}

fn descriptor() -> DescriptorProto {
    DescriptorProto {
        name: Some("Reading".to_owned()),
        field: vec![
            field("label", 1, Type::String, Label::Optional),
            field("triple", 2, Type::Int64, Label::Repeated),
            record("optional_values", 3, Label::Optional),
            record("pairs", 4, Label::Repeated),
            field("success", 5, Type::Bool, Label::Optional),
            field("octets", 6, Type::Bytes, Label::Optional),
            field("recorded_at", 7, Type::Int64, Label::Optional),
            field("decimal_value", 8, Type::String, Label::Optional),
            field("unsigned_value", 9, Type::String, Label::Optional),
        ],
        nested_type: vec![DescriptorProto {
            name: Some("Values".to_owned()),
            field: vec![field("items", 1, Type::Int64, Label::Repeated)],
            ..DescriptorProto::default()
        }],
        ..DescriptorProto::default()
    }
}

fn repeated(values: &[i64]) -> ProtoValue {
    ProtoValue::List(values.iter().copied().map(ProtoValue::I64).collect())
}

fn items(kind: &MessageDescriptor, values: &[i64]) -> ProtoValue {
    let mut record = DynamicMessage::new(kind.clone());
    record.set_field_by_name("items", repeated(values));
    ProtoValue::Message(record)
}

fn pool(schema: &DescriptorProto) -> DescriptorPool {
    DescriptorPool::from_file_descriptor_set(FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("reading.proto".to_owned()),
            message_type: vec![schema.clone()],
            ..FileDescriptorProto::default()
        }],
    })
    .assured("the local write fixture defines a self-contained protobuf descriptor")
}

fn rows(schema: &DescriptorProto) -> Vec<Vec<u8>> {
    let pool = pool(schema);
    let kind = pool
        .get_message_by_name("Reading")
        .assured("the descriptor defines Reading");
    let list = pool
        .get_message_by_name("Reading.Values")
        .assured("Reading defines a nested Values record");
    let mut first = DynamicMessage::new(kind.clone());
    first.set_field_by_name("label", ProtoValue::String("A'B".to_owned()));
    first.set_field_by_name("triple", repeated(&[1, 2, 3]));
    first.set_field_by_name("optional_values", items(&list, &[]));
    first.set_field_by_name(
        "pairs",
        ProtoValue::List(vec![items(&list, &[7, 8]), items(&list, &[8, 7])]),
    );
    first.set_field_by_name("success", ProtoValue::Bool(false));
    first.set_field_by_name(
        "octets",
        ProtoValue::Bytes((&[0, 127, 128, 255][..]).into()),
    );
    first.set_field_by_name("recorded_at", ProtoValue::I64(MOMENT));
    first.set_field_by_name("decimal_value", ProtoValue::String(DECIMAL.to_owned()));
    first.set_field_by_name("unsigned_value", ProtoValue::String(U64_DECIMAL.to_owned()));

    let mut second = DynamicMessage::new(kind);
    second.set_field_by_name("label", ProtoValue::String("北".to_owned()));
    second.set_field_by_name("triple", repeated(&[4, 5, 6]));
    second.set_field_by_name(
        "pairs",
        ProtoValue::List(vec![items(&list, &[6, 7]), items(&list, &[7, 6])]),
    );
    vec![first.encode_to_vec(), second.encode_to_vec()]
}

pub fn append(
    name: &str,
    schema: Option<DescriptorProto>,
    serialized_rows: Vec<Vec<u8>>,
) -> AppendRowsRequest {
    AppendRowsRequest {
        write_stream: name.to_owned(),
        rows: Some(Rows::ProtoRows(ProtoData {
            writer_schema: schema.map(|descriptor| ProtoSchema {
                proto_descriptor: Some(descriptor),
            }),
            rows: Some(ProtoRows { serialized_rows }),
        })),
        ..AppendRowsRequest::default()
    }
}

/// Send appends of two rows each on one stream and wait until every one is confirmed.
async fn append_all(fixture: &Fixture, requests: Vec<AppendRowsRequest>) -> io::Result<()> {
    let count = requests.len();
    let mut client = fixture.writer().await?;
    let mut request = Request::new(futures_util::stream::iter(requests));
    request.set_timeout(REQUEST_TIMEOUT);
    authorize(&mut request);
    let mut replies = client
        .append_rows(request)
        .await
        .map_err(io::Error::other)?
        .into_inner();
    for _ in 0..count {
        consume_budget().await;
        let frame = replies
            .message()
            .await
            .map_err(io::Error::other)?
            .assured("the pinned emulator confirms every append");
        assert!(frame.row_errors.is_empty());
        let Some(Response::AppendResult(result)) = frame.response else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("BigQuery did not confirm the append: {frame:?}"),
            ));
        };
        assert_eq!(
            result.offset,
            Some(2),
            "the pinned emulator reports this offset on an append without an offset"
        );
    }
    assert!(replies.message().await.map_err(io::Error::other)?.is_none());
    Ok(())
}

async fn verify_rows(reader: &RestClient, dataset: &str, table: &str) -> io::Result<()> {
    let reply = query(
        reader,
        &format!(
            "SELECT label, ARRAY_LENGTH(triple), triple[OFFSET(0)], triple[OFFSET(1)], \
             triple[OFFSET(2)], pairs[OFFSET(0)].items[OFFSET(0)], \
             pairs[OFFSET(0)].items[OFFSET(1)], pairs[OFFSET(1)].items[OFFSET(0)], \
             pairs[OFFSET(1)].items[OFFSET(1)], CASE WHEN success IS NULL THEN 'null' WHEN \
             success THEN 'true' ELSE 'false' END, TO_BASE64(octets), \
             CAST(UNIX_MICROS(recorded_at) AS STRING), CAST(decimal_value AS STRING), \
             CAST(unsigned_value AS STRING), optional_values FROM `{PROJECT}.{dataset}.{table}` \
             ORDER BY label"
        ),
    )
    .await?;
    assert_eq!(reply["jobComplete"], true, "{reply}");
    let first = json!({"f": [
        {"v":"A'B"}, {"v":"3"}, {"v":"1"}, {"v":"2"}, {"v":"3"},
        {"v":"7"}, {"v":"8"}, {"v":"8"}, {"v":"7"}, {"v":"false"},
        {"v":"AH+A/w=="}, {"v":MOMENT.to_string()}, {"v":DECIMAL}, {"v":U64_DECIMAL}, {"v":{"f":[{"v":null}]}},
    ]});
    let second = json!({"f": [
        {"v":"北"}, {"v":"3"}, {"v":"4"}, {"v":"5"}, {"v":"6"},
        {"v":"6"}, {"v":"7"}, {"v":"7"}, {"v":"6"}, {"v":"null"},
        {"v":null}, {"v":null}, {"v":null}, {"v":null}, {"v":null},
    ]});
    assert_eq!(
        reply["rows"],
        json!([first.clone(), first, second.clone(), second])
    );
    Ok(())
}

pub async fn default_stream(
    fixture: &Fixture,
    setup: &RestClient,
    reader: &RestClient,
    dataset: &str,
) -> io::Result<()> {
    let schema = descriptor();
    let encoded = rows(&schema);
    for table in ["repeated_append", "streaming_append"] {
        create_table(setup, dataset, table, columns()).await?;
        let stream = fixture.prepare_default_stream(dataset, table).await?;
        let name = stream.name;
        assert_ne!(
            stream.lookup_name, name,
            "the emulator reports its generated stream name on lookup"
        );
        let first = append(&name, Some(schema.clone()), encoded.clone());
        let second = if table == "repeated_append" {
            first.clone()
        } else {
            append(&name, None, encoded.clone())
        };
        append_all(fixture, vec![first, second]).await?;
        verify_rows(reader, dataset, table).await?;
    }
    Ok(())
}

/// One stream carries as much as its writer has. A proxy in front of the service must not count the
/// appends of a stream against its limit for one request.
pub async fn long_stream(
    fixture: &Fixture,
    setup: &RestClient,
    reader: &RestClient,
    dataset: &str,
) -> io::Result<()> {
    const TABLE: &str = "long_stream";
    const ROW_BYTES: usize = 256 * 1024;
    const APPENDS: usize = 5;

    let schema = descriptor();
    let kind = pool(&schema)
        .get_message_by_name("Reading")
        .assured("the descriptor defines Reading");
    let mut row = DynamicMessage::new(kind);
    row.set_field_by_name("label", ProtoValue::String("large".to_owned()));
    row.set_field_by_name("octets", ProtoValue::Bytes(vec![7; ROW_BYTES].into()));
    let encoded = vec![row.encode_to_vec(); 2];

    create_table(setup, dataset, TABLE, columns()).await?;
    let stream = fixture.prepare_default_stream(dataset, TABLE).await?;
    let request = append(&stream.name, Some(schema), encoded);
    append_all(fixture, vec![request; APPENDS]).await?;

    let sql = format!(
        "SELECT COUNT(*) FROM `{PROJECT}.{dataset}.{TABLE}` WHERE LENGTH(octets) = {ROW_BYTES}"
    );
    let stored = query(reader, &sql).await?["rows"][0]["f"][0]["v"].clone();
    assert_eq!(stored, json!((2 * APPENDS).to_string()));
    Ok(())
}

/// Writers, lookups and queries that reach the service at the same time all get their answer.
pub async fn work_at_the_same_time(
    fixture: &Fixture,
    setup: &RestClient,
    reader: &RestClient,
    dataset: &str,
) -> io::Result<()> {
    const TABLES: [&str; 3] = ["busy_first", "busy_second", "busy_third"];
    const ROUNDS: usize = 5;

    let schema = descriptor();
    let encoded = rows(&schema);
    let mut writers = Vec::new();
    for table in TABLES {
        consume_budget().await;
        create_table(setup, dataset, table, columns()).await?;
        let stream = fixture.prepare_default_stream(dataset, table).await?;
        let request = append(&stream.name, Some(schema.clone()), encoded.clone());
        writers.push(append_all(fixture, vec![request; ROUNDS]));
    }
    let lookups = async {
        for table in TABLES.repeat(ROUNDS) {
            consume_budget().await;
            let path = ["datasets", dataset, "tables", table];
            json_response(reader.request(Method::GET, &path)).await?;
        }
        Ok(())
    };
    let queries = async {
        for table in TABLES.repeat(ROUNDS) {
            consume_budget().await;
            count_rows(reader, dataset, table).await?;
        }
        Ok(())
    };
    try_join3(try_join_all(writers), lookups, queries).await?;
    for table in TABLES {
        consume_budget().await;
        let stored = count_rows(reader, dataset, table).await?;
        assert_eq!(stored, json!((2 * ROUNDS).to_string()), "{table}");
    }
    Ok(())
}

async fn count_rows(reader: &RestClient, dataset: &str, table: &str) -> io::Result<Value> {
    let sql = format!("SELECT COUNT(*) FROM `{PROJECT}.{dataset}.{table}`");
    let reply = query(reader, &sql).await?;
    Ok(reply["rows"][0]["f"][0]["v"].clone())
}
