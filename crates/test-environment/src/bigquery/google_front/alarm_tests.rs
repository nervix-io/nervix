//! Outside the layer order: that the stand-ins notice whatever no client may do.
//!
//! - **Owns.** One request or connection for every violation the front records, and an ordinary
//!   sign-in that causes none.
//! - **Depends on.** The stand-ins without their forwarder, and maintained HTTP, TLS and gRPC
//!   clients that reach them by Google's names.
//! - **Must not know.** What a scenario does with the record.

use std::{mem, time::Duration};

use futures_util::stream;
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, big_query_write_client::BigQueryWriteClient,
};
use nervix_primitives::{
    net::TcpStream,
    task::consume_budget,
    time::{sleep, timeout},
};
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, header::HOST};
use serde_json::{Value, json};
use tonic::{
    Code, Request, Status,
    transport::{Certificate, ClientTlsConfig, Endpoint},
};

use super::{FixtureAuthority, GoogleFront, Service, StandIns, TableAccess};
use crate::bigquery::RestClient;

const MACHINE: &str = "node-1";
const WRITER: &str = "writer@nervix-test.iam.gserviceaccount.com";
/// A service of Google's the front does not stand in for.
const ANOTHER_SERVICE: &str = "storage.googleapis.com";

const MACHINE_TOKEN: &str = "/computeMetadata/v1/instance/service-accounts/default/token";
const ACCOUNT_TOKEN: &str = "/v1/projects/-/serviceAccounts/writer%40nervix-test.iam.\
                             gserviceaccount.com:generateAccessToken";
const TABLE: &str = "/bigquery/v2/projects/nervix-test/datasets/lab/tables/Readings";

/// How long a connection to the decoy may take to show in the record.
const RECORDED_WITHIN: Duration = Duration::from_secs(10);

/// Somebody who reaches the stand-ins by Google's names, as a server on Google Cloud does.
struct Visitor {
    stand_ins: StandIns,
    http: Client,
}

impl Visitor {
    async fn arrive() -> Self {
        // No test here needs an answer of the local BigQuery service, so nothing listens there.
        let authority = FixtureAuthority::new("absent BigQuery service").expect("an authority");
        let rest = RestClient::new(
            "https://127.0.0.1:9".parse().expect("the origin is a URL"),
            authority.certificate.pem().as_bytes(),
        )
        .expect("a client of the absent service");
        let writer = Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
        let stand_ins = StandIns::start(
            vec![MACHINE.to_owned()],
            rest,
            BigQueryWriteClient::new(writer),
        )
        .await
        .expect("the stand-ins listen on loopback ports");

        let trusted = reqwest::Certificate::from_pem(stand_ins.ca_pem.as_bytes())
            .expect("the stand-ins publish their authority as PEM");
        let mut http = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .tls_certs_only([trusted])
            .resolve(Service::Metadata.host(), stand_ins.metadata[MACHINE])
            .resolve(ANOTHER_SERVICE, stand_ins.https);
        for service in Service::ALL {
            if service.is_https() {
                http = http.resolve(service.host(), stand_ins.https);
            }
        }
        let visitor = Self {
            stand_ins,
            http: http.build().expect("a client of the stand-ins"),
        };
        let mut inner = visitor.stand_ins.state.inner.lock();
        inner
            .machine(MACHINE)
            .usable_accounts
            .insert(WRITER.to_owned());
        inner
            .table_access
            .insert(WRITER.to_owned(), TableAccess::DescribeAndAppend);
        drop(inner);
        visitor
    }

    /// The violations recorded since the last look. HTTP/2 makes the service's name a part of a
    /// request's address and HTTP/1.1 does not, so the addresses are without it here.
    fn violations(&self) -> Vec<String> {
        let recorded = mem::take(&mut self.stand_ins.state.inner.lock().record.violations);
        let mut violations = Vec::new();
        for mut violation in recorded {
            for service in Service::ALL {
                violation = violation.replace(&address(service, ""), "");
            }
            violations.push(violation);
        }
        violations
    }

    fn request(&self, method: Method, service: Service, path: &str) -> RequestBuilder {
        let request = self.http.request(method, address(service, path));
        if service == Service::Metadata {
            return request.header("metadata-flavor", "Google");
        }
        request
    }

    fn machine_token_request(&self) -> RequestBuilder {
        self.request(Method::GET, Service::Metadata, MACHINE_TOKEN)
            .query(&[("scopes", "https://www.googleapis.com/auth/cloud-platform")])
    }

    fn account_token_request(&self) -> RequestBuilder {
        self.request(Method::POST, Service::IamCredentials, ACCOUNT_TOKEN)
            .json(&json!({
                "scope": [
                    "https://www.googleapis.com/auth/bigquery.insertdata",
                    "https://www.googleapis.com/auth/bigquery.readonly",
                ],
            }))
    }

    fn table_lookup(&self) -> RequestBuilder {
        self.request(Method::GET, Service::BigQuery, TABLE)
    }

    async fn machine_token(&self) -> String {
        granted(self.machine_token_request(), "access_token").await
    }

    async fn account_token(&self, machine_token: &str) -> String {
        let request = self.account_token_request().bearer_auth(machine_token);
        granted(request, "accessToken").await
    }

    /// How BigQuery's write API refuses an append under `token`.
    async fn append_refusal(&self, token: &str) -> Status {
        let service = Service::BigQueryStorage;
        let named = address(service, "").parse().expect("the address is a URL");
        let channel = Endpoint::from_shared(format!("https://{}", self.stand_ins.https))
            .expect("a socket address makes a URL")
            .origin(named)
            .tls_config(
                ClientTlsConfig::new()
                    .ca_certificate(Certificate::from_pem(&self.stand_ins.ca_pem))
                    .domain_name(service.host()),
            )
            .expect("the stand-ins' authority is a PEM certificate")
            .connect()
            .await
            .expect("the write API takes the connection");
        let mut append = Request::new(stream::iter([AppendRowsRequest::default()]));
        append.metadata_mut().insert(
            "authorization",
            format!("Bearer {token}")
                .parse()
                .expect("a token is valid in a header"),
        );
        match BigQueryWriteClient::new(channel).append_rows(append).await {
            Ok(answers) => answers
                .into_inner()
                .message()
                .await
                .expect_err("the append is refused"),
            Err(refusal) => refusal,
        }
    }
}

/// The address of `path` at `service`, by the name every client reaches the service by.
fn address(service: Service, path: &str) -> String {
    let scheme = if service.is_https() { "https" } else { "http" };
    format!("{scheme}://{}{path}", service.host())
}

/// The token in the member `name` of the answer to `request`.
async fn granted(request: RequestBuilder, name: &str) -> String {
    let answer = sent(request).await;
    assert_eq!(answer.status(), StatusCode::OK);
    let body: Value = answer.json().await.expect("the answer is JSON");
    body[name]
        .as_str()
        .expect("the answer holds a token")
        .to_owned()
}

async fn sent(request: RequestBuilder) -> Response {
    request.send().await.expect("a stand-in answers")
}

#[nervix_primitives::test]
async fn an_ordinary_sign_in_is_no_violation() {
    let visitor = Visitor::arrive().await;
    let machine = visitor.machine_token().await;
    let account = visitor.account_token(&machine).await;
    for service in [Service::BigQuery, Service::BigQueryStorage] {
        assert!(
            visitor
                .stand_ins
                .state
                .admit(service, Some(&account))
                .is_ok(),
            "the {service} admits the account's token"
        );
    }
    assert_eq!(visitor.violations(), Vec::<String>::new());
}

#[nervix_primitives::test]
async fn a_token_at_a_service_it_is_not_meant_for_is_a_violation() {
    let visitor = Visitor::arrive().await;
    let machine = visitor.machine_token().await;
    let account = visitor.account_token(&machine).await;

    let refused = [
        (
            visitor.table_lookup().bearer_auth(&machine),
            "the BigQuery API was shown a token of the wrong kind: Machine",
        ),
        (
            visitor.account_token_request().bearer_auth(&account),
            "the IAM service was shown a token of the wrong kind: Account",
        ),
        (
            visitor.table_lookup().bearer_auth("ya29.somebody-else"),
            "a request to the BigQuery API carried a token Google never issued",
        ),
        (
            visitor.table_lookup(),
            "a request to the BigQuery API carried no token",
        ),
        (
            visitor.account_token_request(),
            "a request to the IAM service carried no token",
        ),
    ];
    for (request, violation) in refused {
        assert_eq!(
            sent(request).await.status(),
            StatusCode::UNAUTHORIZED,
            "{violation}"
        );
        assert_eq!(visitor.violations(), [violation]);
    }

    assert_eq!(
        visitor.append_refusal(&machine).await.code(),
        Code::Unauthenticated
    );
    assert_eq!(
        visitor.violations(),
        ["the BigQuery write API was shown a token of the wrong kind: Machine"]
    );

    // The metadata server answers, because it ignores what it did not ask for.
    for token in [&machine, &account] {
        sent(visitor.machine_token_request().bearer_auth(token)).await;
        assert_eq!(
            visitor.violations(),
            ["the metadata server was sent a header it must not get"]
        );
    }
    sent(
        visitor
            .machine_token_request()
            .query(&[("scopes", &account)]),
    )
    .await;
    assert_eq!(visitor.violations(), ["a token was part of a URL"]);
}

#[nervix_primitives::test]
async fn a_request_google_does_not_document_is_a_violation() {
    let visitor = Visitor::arrive().await;
    let other_metadata = "/computeMetadata/v1/instance/attributes/";
    let other_method = ACCOUNT_TOKEN.replace(":generateAccessToken", ":signJwt");
    let other_lookup = TABLE.replace("/tables/Readings", "");
    let other_write = "/v1/projects/nervix-test";

    let undocumented = [
        (
            visitor.http.get(address(Service::Metadata, MACHINE_TOKEN)),
            "a request to the metadata server was not marked as one".to_owned(),
        ),
        (
            visitor
                .machine_token_request()
                .header("x-forwarded-for", "192.0.2.1"),
            "the metadata server was sent a header it must not get".to_owned(),
        ),
        (
            visitor.request(Method::GET, Service::Metadata, other_metadata),
            format!("the metadata server was asked for GET {other_metadata}"),
        ),
        (
            visitor.request(Method::POST, Service::Metadata, MACHINE_TOKEN),
            format!("the metadata server was asked for POST {MACHINE_TOKEN}"),
        ),
        (
            visitor.machine_token_request().query(&[("alt", "json")]),
            "the metadata server was sent the parameter alt".to_owned(),
        ),
        (
            visitor.request(Method::GET, Service::IamCredentials, ACCOUNT_TOKEN),
            format!("the IAM service was asked for GET {ACCOUNT_TOKEN}"),
        ),
        (
            visitor.request(Method::POST, Service::IamCredentials, &other_method),
            format!("the IAM service was asked for POST {other_method}"),
        ),
        (
            visitor
                .request(Method::POST, Service::IamCredentials, ACCOUNT_TOKEN)
                .json(&json!({"scope": [], "audience": "another"})),
            "the IAM service could not read a request to act as an account".to_owned(),
        ),
        (
            visitor.request(Method::GET, Service::BigQuery, &other_lookup),
            format!("BigQuery was asked for GET {other_lookup}"),
        ),
        (
            visitor.request(Method::DELETE, Service::BigQuery, TABLE),
            format!("BigQuery was asked for DELETE {TABLE}"),
        ),
        (
            visitor.request(Method::GET, Service::BigQueryStorage, other_write),
            format!("BigQuery's write API was asked for GET {other_write}"),
        ),
    ];
    for (request, violation) in undocumented {
        sent(request).await;
        assert_eq!(visitor.violations(), [violation]);
    }
}

#[nervix_primitives::test]
async fn a_way_to_any_other_service_is_a_violation() {
    let visitor = Visitor::arrive().await;

    let misdirected = visitor
        .machine_token_request()
        .header(HOST, Service::BigQuery.host());
    assert_eq!(
        sent(misdirected).await.status(),
        StatusCode::MISDIRECTED_REQUEST
    );
    let [violation] = visitor.violations().try_into().expect("one violation");
    assert!(
        violation.starts_with("a request named no service of this address: GET "),
        "{violation}"
    );

    let elsewhere = visitor.http.get(format!("https://{ANOTHER_SERVICE}/"));
    assert!(elsewhere.send().await.is_err(), "nobody answers there");
    assert_eq!(
        visitor.violations(),
        ["a client opened a TLS connection to a name that is none of Google's"]
    );

    TcpStream::connect(visitor.stand_ins.decoy)
        .await
        .expect("the decoy listens");
    let recorded = async {
        loop {
            consume_budget().await;
            let violations = visitor.violations();
            if !violations.is_empty() {
                return violations;
            }
            sleep(Duration::from_millis(5)).await;
        }
    };
    let recorded = timeout(RECORDED_WITHIN, recorded)
        .await
        .expect("a connection to the decoy shows in the record");
    assert_eq!(
        recorded,
        [
            "a process followed its environment to a proxy, another metadata server or a \
             developer's login"
        ]
    );
}

/// A scenario would otherwise take an outage of its own harness for one of Google's.
#[nervix_primitives::test]
async fn a_failure_of_the_local_bigquery_service_is_a_violation() {
    let visitor = Visitor::arrive().await;
    let machine = visitor.machine_token().await;
    let account = visitor.account_token(&machine).await;

    let admitted = visitor.table_lookup().bearer_auth(&account);
    assert_eq!(sent(admitted).await.status(), StatusCode::BAD_GATEWAY);
    let [violation] = visitor.violations().try_into().expect("one violation");
    assert!(
        violation.starts_with("the local BigQuery service failed: "),
        "{violation}"
    );
}

#[nervix_primitives::test]
async fn every_token_and_every_refusal_is_found_in_a_text() {
    let visitor = Visitor::arrive().await;
    let machine = visitor.machine_token().await;
    let account = visitor.account_token(&machine).await;
    for token in [machine, account] {
        assert_eq!(
            GoogleFront::leaks_in(&format!("authorization: Bearer {token}")),
            ["a token"]
        );
    }

    let refusal = sent(visitor.table_lookup()).await;
    let refusal = refusal.text().await.expect("the refusal is text");
    assert_eq!(GoogleFront::leaks_in(&refusal), ["the text of an answer"]);

    let harmless = "signed in to Google as writer@nervix-test.iam.gserviceaccount.com";
    assert!(GoogleFront::leaks_in(harmless).is_empty());
}
