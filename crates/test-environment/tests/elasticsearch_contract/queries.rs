//! Refresh visibility distinction (`_mget` vs `_search`) and `_msearch` contract tests.

use std::io;

use nervix_test_environment::elasticsearch::Fixture;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

pub async fn verify_refresh_visibility_and_msearch(fixture: &Fixture) -> io::Result<()> {
    verify_refresh_visibility(fixture).await?;
    verify_msearch_contract(fixture).await?;
    Ok(())
}

async fn verify_refresh_visibility(fixture: &Fixture) -> io::Result<()> {
    fixture
        .with_scope(|scope| async move {
            let index = scope.index_name("norefresh");
            scope
                .create_index(
                    &index,
                    json!({ "refresh_interval": "-1" }),
                    json!({
                        "doc_id": { "type": "keyword" },
                        "label": { "type": "keyword" }
                    }),
                )
                .await?;
            let writer_key = scope.create_writer_api_key(&[&index]).await?;
            let reader_key = scope.create_reader_api_key(&[&index]).await?;
            let writer = fixture.client_with_api_key(&writer_key)?;
            let reader = fixture.client_with_api_key(&reader_key)?;

            let doc5 = json!({ "doc_id": "5", "label": "five" });
            let doc2 = json!({ "doc_id": "2", "label": "two" });
            let (status, bulk) = writer
                .post_ndjson(
                    &[&index, "_bulk"],
                    &[
                        json!({ "create": { "_id": "5" } }),
                        doc5.clone(),
                        json!({ "create": { "_id": "2" } }),
                        doc2.clone(),
                    ],
                )
                .await?;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(bulk["errors"], Value::Bool(false));

            // Immediately multi-get [5, 4, 2, 5] with no refresh: order, missing position, and
            // both copies of ID 5 must appear immediately.
            let mget: Value = reader
                .request(Method::POST, &[&index, "_mget"])
                .json(&json!({ "ids": ["5", "4", "2", "5"] }))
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
            assert_eq!(docs[0]["_id"], "5");
            assert_eq!(docs[0]["found"], Value::Bool(true));
            assert_eq!(docs[0]["_source"], doc5);
            assert_eq!(docs[1]["_id"], "4");
            assert_eq!(docs[1]["found"], Value::Bool(false));
            assert_eq!(docs[2]["_id"], "2");
            assert_eq!(docs[2]["found"], Value::Bool(true));
            assert_eq!(docs[2]["_source"], doc2);
            assert_eq!(docs[3]["_id"], "5");
            assert_eq!(docs[3]["found"], Value::Bool(true));
            assert_eq!(docs[3]["_source"], doc5);

            // Before explicit refresh, search must observe zero hits.
            let before_refresh: Value = reader
                .request(Method::POST, &[&index, "_search"])
                .json(&json!({
                    "track_total_hits": true,
                    "query": { "match_all": {} }
                }))
                .send()
                .await
                .map_err(io::Error::other)?
                .error_for_status()
                .map_err(io::Error::other)?
                .json()
                .await
                .map_err(io::Error::other)?;
            assert_eq!(before_refresh["hits"]["total"]["value"], 0);
            assert_eq!(
                before_refresh["hits"]["hits"].as_array().map(Vec::len),
                Some(0)
            );

            // Refresh explicitly in setup, then verify searchable documents match.
            scope.refresh(&index).await?;
            let after_refresh: Value = reader
                .request(Method::POST, &[&index, "_search"])
                .json(&json!({
                    "track_total_hits": true,
                    "sort": [{ "doc_id": "asc" }],
                    "query": { "match_all": {} }
                }))
                .send()
                .await
                .map_err(io::Error::other)?
                .error_for_status()
                .map_err(io::Error::other)?
                .json()
                .await
                .map_err(io::Error::other)?;
            assert_eq!(after_refresh["hits"]["total"]["value"], 2);
            let hits = after_refresh["hits"]["hits"]
                .as_array()
                .expect("after-refresh hits");
            assert_eq!(hits.len(), 2);
            assert_eq!(hits[0]["_id"], "2");
            assert_eq!(hits[0]["_source"], doc2);
            assert_eq!(hits[1]["_id"], "5");
            assert_eq!(hits[1]["_source"], doc5);
            Ok(())
        })
        .await
}

async fn verify_msearch_contract(fixture: &Fixture) -> io::Result<()> {
    fixture
        .with_scope(|scope| async move {
            let index = scope.index_name("msearch");
            scope
                .create_index(
                    &index,
                    json!({}),
                    json!({
                        "doc_key": { "type": "keyword" },
                        "rank": { "type": "integer" },
                        "reading": { "type": "integer" },
                        "message": { "type": "text" }
                    }),
                )
                .await?;
            let writer_key = scope.create_writer_api_key(&[&index]).await?;
            let reader_key = scope.create_reader_api_key(&[&index]).await?;
            let writer = fixture.client_with_api_key(&writer_key)?;
            let reader = fixture.client_with_api_key(&reader_key)?;

            let (status, bulk) = writer
                .post_ndjson(
                    &[&index, "_bulk"],
                    &[
                        json!({ "create": { "_id": "m1" } }),
                        json!({ "doc_key": "dev-a", "rank": 3, "reading": 10, "message": "sensor alert high pressure" }),
                        json!({ "create": { "_id": "m2" } }),
                        json!({ "doc_key": "dev-b", "rank": 1, "reading": 20, "message": "sensor alert low battery" }),
                        json!({ "create": { "_id": "m3" } }),
                        json!({ "doc_key": "dev-c", "rank": 2, "reading": 30, "message": "sensor alert thermal drift" }),
                        json!({ "create": { "_id": "m4" } }),
                        json!({ "doc_key": "dev-exact", "rank": 4, "reading": 40, "message": "routine heartbeat" }),
                    ],
                )
                .await?;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(bulk["errors"], Value::Bool(false));
            scope.refresh(&index).await?;

            // Multi-search with partial search results explicitly disabled per sub-request header:
            // 0: text query matching 3 docs, bounded to size 2 with stable sort [rank asc, doc_key asc]
            // 1: exact field miss
            // 2: exact match
            // 3: invalid numeric predicate -> separate failed subresponse inside HTTP 200
            let header = json!({ "allow_partial_search_results": false });
            let body = nervix_test_environment::elasticsearch::encode_ndjson(&[
                header.clone(),
                json!({
                    "size": 2,
                    "track_total_hits": true,
                    "sort": [{ "rank": "asc" }, { "doc_key": "asc" }],
                    "query": { "match": { "message": "sensor alert" } }
                }),
                header.clone(),
                json!({
                    "size": 5,
                    "sort": [{ "doc_key": "asc" }],
                    "query": { "term": { "doc_key": "missing-device" } }
                }),
                header.clone(),
                json!({
                    "size": 5,
                    "sort": [{ "doc_key": "asc" }],
                    "query": { "term": { "doc_key": "dev-exact" } }
                }),
                header,
                json!({
                    "size": 5,
                    "query": { "range": { "reading": { "gte": "not-a-number" } } }
                }),
            ])?;

            let response = reader
                .request(Method::POST, &[&index, "_msearch"])
                .header("content-type", "application/x-ndjson")
                .body(body)
                .send()
                .await
                .map_err(io::Error::other)?;
            let status = response.status();
            let text = response.text().await.map_err(io::Error::other)?;
            assert_eq!(
                status,
                StatusCode::OK,
                "_msearch returned unexpected status {status}: {text}"
            );
            let payload: Value = serde_json::from_str(&text).map_err(io::Error::other)?;
            let responses = payload["responses"]
                .as_array()
                .expect("msearch responses array");
            assert_eq!(responses.len(), 4);

            // 0: bounded, deterministically ordered hits (rank 1 then rank 2 out of 3 matches).
            assert_eq!(responses[0]["status"], 200);
            assert_eq!(responses[0]["hits"]["total"]["value"], 3);
            let first_hits = responses[0]["hits"]["hits"]
                .as_array()
                .expect("first query hits");
            let ordered_keys: Vec<&str> = first_hits
                .iter()
                .map(|hit| hit["_source"]["doc_key"].as_str().expect("doc_key"))
                .collect();
            assert_eq!(ordered_keys, vec!["dev-b", "dev-c"]);

            // 1: empty hit set in position 1.
            assert_eq!(responses[1]["status"], 200);
            assert_eq!(responses[1]["hits"]["total"]["value"], 0);
            assert_eq!(
                responses[1]["hits"]["hits"].as_array().map(Vec::len),
                Some(0)
            );

            // 2: exact single match in position 2.
            assert_eq!(responses[2]["status"], 200);
            let exact_hits = responses[2]["hits"]["hits"]
                .as_array()
                .expect("exact match hits");
            assert_eq!(exact_hits.len(), 1);
            assert_eq!(exact_hits[0]["_id"], "m4");
            assert_eq!(exact_hits[0]["_source"]["reading"], 40);

            // 3: separate failed subresponse inside HTTP 200.
            assert_eq!(responses[3]["status"], 400);
            assert!(
                responses[3]["error"].is_object(),
                "invalid numeric predicate subresponse must carry a structured error"
            );
            Ok(())
        })
        .await
}
