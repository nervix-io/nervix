//! Outside the layer order: independent tests of the fixture's GoogleSQL and REST contract.
//!
//! - **Owns.** Provisioning examples, query inputs and assertions on the pages returned.
//! - **Depends on.** The public BigQuery REST API and the dependency environment.
//! - **Must not know.** The product's lookup implementation or data mappings.

use std::io;

use nervix_primitives::{
    task::consume_budget,
    time::{sleep, timeout},
};
use nervix_test_environment::bigquery::{LOCATION, PROJECT, REQUEST_TIMEOUT, RestClient};
use reqwest::{Method, RequestBuilder, StatusCode};
use serde_json::{Value, json};

pub async fn json_response(request: RequestBuilder) -> io::Result<Value> {
    let response = request.send().await.map_err(io::Error::other)?;
    let status = response.status();
    let body = response.json().await.map_err(io::Error::other)?;
    if !status.is_success() {
        return Err(io::Error::other(format!(
            "local BigQuery returned {status}: {body}"
        )));
    }
    Ok(body)
}

pub async fn status(request: RequestBuilder) -> io::Result<StatusCode> {
    let response = request.send().await.map_err(io::Error::other)?;
    Ok(response.status())
}

pub async fn create_table(
    client: &RestClient,
    dataset: &str,
    table: &str,
    fields: Value,
) -> io::Result<()> {
    let table_definition = json!({
        "tableReference": {"projectId": PROJECT, "datasetId": dataset, "tableId": table},
        "schema": {"fields": fields},
    });
    let reply = json_response(
        client
            .request(Method::POST, &["datasets", dataset, "tables"])
            .json(&table_definition),
    )
    .await?;
    assert_eq!(reply["tableReference"], table_definition["tableReference"]);
    Ok(())
}

pub async fn query(client: &RestClient, sql: &str) -> io::Result<Value> {
    json_response(client.request(Method::POST, &["queries"]).json(&json!({
        "query": sql, "useLegacySql": false, "location": LOCATION,
    })))
    .await
}

pub async fn collection_shapes(client: &RestClient) -> io::Result<()> {
    let reply = query(
        client,
        "WITH cases AS (SELECT * FROM UNNEST([STRUCT(0 AS position, CAST(NULL AS STRUCT<items \
         ARRAY<STRING>>) AS payload),STRUCT(1 AS position, STRUCT(ARRAY<STRING>[] AS items) AS \
         payload),STRUCT(2 AS position, STRUCT(['北', \"A'B\"] AS items) AS payload)])) SELECT \
         payload IS NULL, ARRAY_LENGTH(payload.items), payload.items[SAFE_OFFSET(0)], \
         payload.items[SAFE_OFFSET(1)] FROM cases ORDER BY position",
    )
    .await?;
    assert_eq!(reply["jobComplete"], true);
    assert_eq!(
        reply["rows"],
        json!([
            {"f":[{"v":"true"},{"v":null},{"v":null},{"v":null}]},
            {"f":[{"v":"false"},{"v":"0"},{"v":null},{"v":null}]},
            {"f":[{"v":"false"},{"v":"2"},{"v":"北"},{"v":"A'B"}]},
        ])
    );
    Ok(())
}

struct Submission {
    id: String,
    reply: Value,
}

async fn submit_job(
    client: &RestClient,
    sql: &str,
    parameters: &[Value],
) -> io::Result<Submission> {
    let id = format!("scope_{}", uuid::Uuid::now_v7().simple());
    let job = json!({
        "jobReference": {"projectId": PROJECT, "jobId": id, "location": LOCATION},
        "configuration": {"query": {
            "query": sql, "useLegacySql": false, "parameterMode": "NAMED", "queryParameters": parameters,
        }},
    });
    let reply = json_response(client.request(Method::POST, &["jobs"]).json(&job)).await?;
    assert_eq!(reply["jobReference"]["jobId"], id);
    Ok(Submission { id, reply })
}

async fn finished_job(client: &RestClient, id: &str) -> io::Result<Value> {
    timeout(REQUEST_TIMEOUT, async {
        loop {
            consume_budget().await;
            let job = json_response(
                client
                    .request(Method::GET, &["jobs", id])
                    .query(&[("location", LOCATION)]),
            )
            .await?;
            if job["status"]["state"] == "DONE" {
                return Ok(job);
            }
            sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "BigQuery test job did not finish"))?
}

fn parameter(name: &str, value: i64) -> Value {
    json!({"name": name, "parameterType": {"type": "INT64"}, "parameterValue": {"value": value.to_string()}})
}

pub async fn lookups_and_jobs(
    setup: &RestClient,
    reader: &RestClient,
    dataset: &str,
) -> io::Result<()> {
    create_table(
        setup,
        dataset,
        "devices",
        json!([
            {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
            {"name": "location", "type": "STRING", "mode": "REQUIRED"},
        ]),
    )
    .await?;
    query(
        setup,
        &format!(
            "INSERT INTO `{PROJECT}.{dataset}.devices` (id, location) VALUES (5, 'North'), (2, \
             'South')"
        ),
    )
    .await?;
    let parameters = [
        parameter("position_a", 0),
        parameter("device_a", 5),
        parameter("position_b", 1),
        parameter("device_b", 4),
        parameter("position_c", 2),
        parameter("device_c", 2),
        parameter("position_d", 3),
        parameter("device_d", 5),
    ];
    let input = "WITH input AS (SELECT * FROM UNNEST([STRUCT(@position_a AS pos, @device_a AS \
                 id), STRUCT(@position_b AS pos, @device_b AS id), STRUCT(@position_c AS pos, \
                 @device_c AS id), STRUCT(@position_d AS pos, @device_d AS id)]))";
    let lookup = format!(
        "{input} SELECT devices.location FROM input LEFT JOIN `{PROJECT}.{dataset}.devices` AS \
         devices USING (id) ORDER BY pos"
    );
    let submitted = submit_job(reader, &lookup, &parameters).await?;
    assert!(
        submitted.reply["status"]["errorResult"].is_null(),
        "{submitted_reply}",
        submitted_reply = submitted.reply
    );
    let id = submitted.id;
    let job = finished_job(reader, &id).await?;
    assert!(
        job["status"]["errorResult"].is_null(),
        "lookup job failed: {job}"
    );
    let request = || {
        reader
            .request(Method::GET, &["queries", &id])
            .query(&[("location", LOCATION), ("maxResults", "2")])
    };
    let first = json_response(request()).await?;
    assert_eq!(first["jobComplete"], true);
    assert_eq!(first["schema"]["fields"][0]["type"], "STRING");
    assert_eq!(
        first["rows"],
        json!([{"f": [{"v": "North"}]}, {"f": [{"v": null}]}])
    );
    let Some(token) = first["pageToken"]
        .as_str()
        .filter(|token| !token.is_empty())
    else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the first BigQuery page did not supply a continuation",
        ));
    };
    let second = json_response(request().query(&[("pageToken", token)])).await?;
    assert_eq!(
        second["rows"],
        json!([{"f": [{"v": "South"}]}, {"f": [{"v": "North"}]}])
    );
    assert!(second["pageToken"].is_null());

    let group = format!(
        "{input}, matches AS (SELECT devices.location FROM input JOIN \
         `{PROJECT}.{dataset}.devices` AS devices USING (id)) SELECT location, COUNT(*) AS \
         matches FROM matches GROUP BY location ORDER BY location"
    );
    let submitted = submit_job(reader, &group, &parameters).await?;
    assert!(
        submitted.reply["status"]["errorResult"].is_null(),
        "{submitted_reply}",
        submitted_reply = submitted.reply
    );
    let id = submitted.id;
    let job = finished_job(reader, &id).await?;
    assert!(
        job["status"]["errorResult"].is_null(),
        "grouped job failed: {job}"
    );
    let totals = json_response(
        reader
            .request(Method::GET, &["queries", &id])
            .query(&[("location", LOCATION)]),
    )
    .await?;
    assert_eq!(
        totals["rows"],
        json!([
            {"f": [{"v": "North"}, {"v": "2"}]},
            {"f": [{"v": "South"}, {"v": "1"}]},
        ])
    );

    let table =
        json_response(reader.request(Method::GET, &["datasets", dataset, "tables", "devices"]))
            .await?;
    assert_eq!(table["tableReference"]["tableId"], "devices");
    assert_eq!(
        status(reader.request(Method::GET, &["datasets", dataset, "tables", "missing"])).await?,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        status(
            reader
                .request(Method::GET, &["jobs", "missing"])
                .query(&[("location", LOCATION)])
        )
        .await?,
        StatusCode::NOT_FOUND
    );
    let missing_table = format!("SELECT * FROM `{PROJECT}.{dataset}.missing`");
    let failed = submit_job(reader, &missing_table, &[]).await?;
    let terminal = failed.reply;
    assert_eq!(terminal["status"]["state"], "DONE");
    assert!(
        terminal["status"]["errorResult"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("missing")),
        "expected a typed terminal job error: {terminal}"
    );
    // The image reports the outcome on submission and replaces the status on jobs.get.
    let later = finished_job(reader, &failed.id).await?;
    assert!(later["status"]["errorResult"].is_null(), "{later}");
    Ok(())
}
