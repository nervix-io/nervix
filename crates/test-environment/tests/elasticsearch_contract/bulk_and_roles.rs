//! Least-privilege role enforcement and mixed NDJSON bulk create contract tests.

use std::io;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use nervix_test_environment::elasticsearch::{Auth, Fixture, RestClient, Scope, encode_ndjson};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

pub async fn verify_roles_and_bulk_contract(fixture: &Fixture) -> io::Result<()> {
    fixture
        .with_scope(|scope| async move {
            let index = scope.index_name("bulk");
            scope
                .create_index(
                    &index,
                    json!({}),
                    json!({
                        "seq": { "type": "integer" },
                        "unicode_text": { "type": "keyword" },
                        "escaped_text": { "type": "keyword" },
                        "raw_bytes": { "type": "binary" },
                        "max_u64": { "type": "unsigned_long" },
                        "event_ts": { "type": "date_nanos" },
                        "triple": { "type": "integer" },
                        "nested_pairs": { "type": "integer" },
                        "tags": { "type": "keyword" },
                        "empty_str": { "type": "keyword" },
                        "empty_list": { "type": "keyword" },
                        "optional_note": { "type": "keyword" }
                    }),
                )
                .await?;

            let writer_key = scope.create_writer_api_key(&[&index]).await?;
            let reader_key = scope.create_reader_api_key(&[&index]).await?;
            let writer = fixture.client_with_api_key(&writer_key)?;
            let reader = fixture.client_with_api_key(&reader_key)?;

            verify_limited_roles(&writer, &reader, &index).await?;
            verify_password_and_token_roles(fixture, &scope, &index).await?;
            verify_mixed_bulk_create(&writer, &reader, &scope, &index).await?;
            verify_distinct_generated_ids(&writer, &reader, &scope, &index).await?;
            verify_denied_requests_have_no_effect(&writer, &reader, &scope, &index).await?;
            Ok(())
        })
        .await
}

async fn verify_password_and_token_roles(
    fixture: &Fixture,
    scope: &Scope,
    index: &str,
) -> io::Result<()> {
    let writer = scope.create_writer_user(&[index]).await?;
    let reader = scope.create_reader_user(&[index]).await?;
    let client = |auth| {
        Fixture::client_for_origin(
            fixture.origin().clone(),
            fixture.port(),
            fixture.authority(),
            auth,
        )
    };
    verify_limited_roles(
        &client(writer.to_auth())?,
        &client(reader.to_auth())?,
        index,
    )
    .await?;

    let writer_token = scope.issue_bearer_token(&writer).await?;
    let reader_token = scope.issue_bearer_token(&reader).await?;
    let writer_client = client(Auth::Bearer(writer_token.clone()))?;
    let reader_client = client(Auth::Bearer(reader_token))?;
    verify_limited_roles(&writer_client, &reader_client, index).await?;
    scope.invalidate_bearer_token(&writer_token).await?;
    let refused = writer_client
        .request(Method::GET, &[index, "_mapping"])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
    let reader_metadata = reader_client
        .request(Method::GET, &[index, "_mapping"])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(reader_metadata.status(), StatusCode::OK);
    Ok(())
}

async fn verify_limited_roles(
    writer: &RestClient,
    reader: &RestClient,
    index: &str,
) -> io::Result<()> {
    // Writer can inspect target metadata (`view_index_metadata`), but cannot search or mget.
    let writer_meta = writer
        .request(Method::GET, &[index, "_mapping"])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(writer_meta.status(), StatusCode::OK);

    let writer_search = writer
        .request(Method::POST, &[index, "_search"])
        .json(&json!({ "query": { "match_all": {} } }))
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(writer_search.status(), StatusCode::FORBIDDEN);

    let writer_mget = writer
        .request(Method::POST, &[index, "_mget"])
        .json(&json!({ "ids": ["doc-1"] }))
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(writer_mget.status(), StatusCode::FORBIDDEN);

    // Reader can inspect metadata and read, but cannot append.
    let reader_meta = reader
        .request(Method::GET, &[index, "_mapping"])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(reader_meta.status(), StatusCode::OK);

    let reader_search = reader
        .request(Method::POST, &[index, "_search"])
        .json(&json!({ "query": { "match_all": {} } }))
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(reader_search.status(), StatusCode::OK);

    let reader_write = reader
        .request(Method::POST, &[index, "_bulk"])
        .header("content-type", "application/x-ndjson")
        .body(encode_ndjson(&[
            json!({ "create": { "_id": "denied-by-reader" } }),
            json!({ "seq": 999 }),
        ])?)
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(reader_write.status(), StatusCode::FORBIDDEN);
    Ok(())
}

async fn verify_mixed_bulk_create(
    writer: &RestClient,
    reader: &RestClient,
    scope: &nervix_test_environment::elasticsearch::Scope,
    index: &str,
) -> io::Result<()> {
    let raw_octets: [u8; 6] = [0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff];
    let encoded_octets = STANDARD.encode(raw_octets);
    let doc1 = json!({
        "seq": 1,
        "unicode_text": "café 日本語 🚀",
        "escaped_text": "line1\n\"quoted\"\\slash\tend",
        "raw_bytes": encoded_octets,
        "max_u64": u64::MAX,
        "event_ts": "2026-12-27T18:45:12.123456789Z",
        "triple": [10, 20, 30],
        "nested_pairs": [[1, 2], [3, 4]],
        "tags": ["alpha", "beta", "alpha"],
        "empty_str": "",
        "empty_list": [],
        "optional_note": Value::Null
    });
    // doc2 omits `optional_note` completely to verify missing vs explicit null.
    let doc2 = json!({
        "seq": 2,
        "unicode_text": "plain",
        "escaped_text": "ok",
        "tags": ["gamma", "gamma"]
    });

    let (status, bulk_reply) = writer
        .post_ndjson(
            &[index, "_bulk"],
            &[
                json!({ "create": { "_id": "doc-1" } }),
                doc1.clone(),
                json!({ "create": { "_id": "doc-bad" } }),
                json!({ "seq": "not-an-integer" }),
                json!({ "create": { "_id": "doc-2" } }),
                doc2.clone(),
                json!({ "create": { "_id": "doc-1" } }),
                json!({ "seq": 99 }),
            ],
        )
        .await?;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(bulk_reply["errors"], Value::Bool(true));
    let items = bulk_reply["items"]
        .as_array()
        .expect("bulk reply must contain items array");
    let statuses: Vec<u64> = items
        .iter()
        .map(|item| {
            item["create"]["status"]
                .as_u64()
                .expect("every bulk create item carries a numeric status")
        })
        .collect();
    assert_eq!(statuses, vec![201, 400, 201, 409]);

    // Independently read back every stored document and compare contents, shape, and order.
    let mget: Value = reader
        .request(Method::POST, &[index, "_mget"])
        .json(&json!({ "ids": ["doc-1", "doc-bad", "doc-2", "denied-by-reader"] }))
        .send()
        .await
        .map_err(io::Error::other)?
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    let docs = mget["docs"].as_array().expect("mget docs array");
    assert_eq!(docs.len(), 4);
    assert_eq!(docs[0]["found"], Value::Bool(true));
    assert_eq!(docs[0]["_source"], doc1);
    assert_eq!(docs[0]["_source"]["max_u64"].as_u64(), Some(u64::MAX));
    let decoded = STANDARD
        .decode(
            docs[0]["_source"]["raw_bytes"]
                .as_str()
                .expect("stored binary field is base64 text"),
        )
        .map_err(io::Error::other)?;
    assert_eq!(decoded, raw_octets);
    assert!(
        docs[0]["_source"]
            .as_object()
            .expect("doc1 obj")
            .contains_key("optional_note")
    );
    assert_eq!(docs[0]["_source"]["optional_note"], Value::Null);

    assert_eq!(docs[1]["found"], Value::Bool(false));
    assert_eq!(docs[2]["found"], Value::Bool(true));
    assert_eq!(docs[2]["_source"], doc2);
    assert!(
        !docs[2]["_source"]
            .as_object()
            .expect("doc2 obj")
            .contains_key("optional_note")
    );
    assert_eq!(docs[3]["found"], Value::Bool(false));

    scope.refresh(index).await?;
    let count: Value = reader
        .request(Method::GET, &[index, "_count"])
        .send()
        .await
        .map_err(io::Error::other)?
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(count["count"], 2);
    Ok(())
}

async fn verify_distinct_generated_ids(
    writer: &RestClient,
    reader: &RestClient,
    scope: &nervix_test_environment::elasticsearch::Scope,
    index: &str,
) -> io::Result<()> {
    let duplicate_body = json!({
        "seq": 42,
        "unicode_text": "same-payload",
        "tags": ["dup", "dup"]
    });
    let (status, reply) = writer
        .post_ndjson(
            &[index, "_bulk"],
            &[
                json!({ "create": {} }),
                duplicate_body.clone(),
                json!({ "create": {} }),
                duplicate_body.clone(),
            ],
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply["errors"], Value::Bool(false));
    let first_id = reply["items"][0]["create"]["_id"]
        .as_str()
        .expect("generated id 1")
        .to_owned();
    let second_id = reply["items"][1]["create"]["_id"]
        .as_str()
        .expect("generated id 2")
        .to_owned();
    assert!(!first_id.is_empty());
    assert!(!second_id.is_empty());
    assert_ne!(first_id, second_id);

    let mget: Value = reader
        .request(Method::POST, &[index, "_mget"])
        .json(&json!({ "ids": [&first_id, &second_id] }))
        .send()
        .await
        .map_err(io::Error::other)?
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(mget["docs"][0]["_source"], duplicate_body);
    assert_eq!(mget["docs"][1]["_source"], duplicate_body);

    scope.refresh(index).await?;
    Ok(())
}

async fn verify_denied_requests_have_no_effect(
    writer: &RestClient,
    reader: &RestClient,
    scope: &nervix_test_environment::elasticsearch::Scope,
    index: &str,
) -> io::Result<()> {
    // Denied reader write and denied writer delete must leave stored count at 4 unchanged.
    let denied_reader_create = reader
        .request(Method::POST, &[index, "_bulk"])
        .header("content-type", "application/x-ndjson")
        .body(encode_ndjson(&[
            json!({ "create": { "_id": "reader-sneak" } }),
            json!({ "seq": 100 }),
        ])?)
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(denied_reader_create.status(), StatusCode::FORBIDDEN);

    let denied_writer_delete = writer
        .request(Method::DELETE, &[index, "_doc", "doc-1"])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(denied_writer_delete.status(), StatusCode::FORBIDDEN);

    scope.refresh(index).await?;
    let count: Value = reader
        .request(Method::GET, &[index, "_count"])
        .send()
        .await
        .map_err(io::Error::other)?
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(count["count"], 4);
    Ok(())
}
