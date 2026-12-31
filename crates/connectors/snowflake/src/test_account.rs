//! Outside the layer order: a Snowflake account that answers what a test scripts, and everything a
//! client needs to reach it.
//!
//! - **Owns.** The settings, mounted files and name resolution of a client that reaches one
//!   scripted HTTPS peer, and the documented shape of the answers this crate reads.
//! - **Depends on.** The scripted peer and the DNS authority of the test environment, and the
//!   modules of this crate.
//! - **Must not know.** What a test expects of an answer.

use std::{net::Ipv4Addr, path::PathBuf};

use http::StatusCode;
use nervix_connector::{
    ClientConfigReader, ConfiguredDeadline, HttpClientConfig, OutwardTlsPolicy,
};
use nervix_connector_snowflake_declarations::SnowflakeDeclarations;
use nervix_dns::{DnsConfiguration, DnsResolver, DnsSettings, NameServers};
use nervix_execution::{DataLimits, ExecutionConfig, Executor};
use nervix_models::ClientConfigEntry;
use nervix_primitives::sync::{Arc, atomic::AtomicU64};
use nervix_test_environment::{
    dns_authority::DnsAuthority,
    snowflake::{
        CapturedRequest, ScriptedReply, ScriptedSnowflakeServer, SyntheticRsaKeyPair,
        generate_synthetic_rsa_key_pair,
    },
};
use serde_json::{Value as Json, json};
use tempfile::TempDir;
use ubyte::ByteUnit;
use url::Url;

use crate::{
    client::{SNOWFLAKE, SnowflakeClient},
    sql_api::{Endpoint, SqlApi},
};

/// The token in the mounted file. No message may ever show it.
pub(crate) const TOKEN: &str = "snowflake-token-of-a-unit-test";
/// The account identifier used by key-pair unit tests.
pub(crate) const KEY_PAIR_ACCOUNT: &str = "EXAMPLE-TEST";
/// The Snowflake login name used by key-pair unit tests.
pub(crate) const KEY_PAIR_USER: &str = "DEVICE_WRITER";
/// The statement every scripted answer is about.
pub(crate) const HANDLE: &str = "01b8f2a1-0000-1111-2222-333344445555";
/// A name the peer's certificate does not hold and the resolver knows.
pub(crate) const OTHER_HOST: &str = "other.nervix.test";
/// A name the resolver does not know.
pub(crate) const MISSING_HOST: &str = "missing.nervix.test";

/// A scripted account and a client's way to it.
pub(crate) struct TestAccount {
    peer: ScriptedSnowflakeServer,
    files: TempDir,
    dns: DnsResolver,
    _authority: DnsAuthority,
}

impl TestAccount {
    /// An account that gives `replies`, one to each request, in order.
    pub(crate) async fn answering(replies: Vec<ScriptedReply>) -> Self {
        let peer = ScriptedSnowflakeServer::start(replies)
            .await
            .expect("a loopback port is available");
        Self::with_peer(peer, None).await
    }

    /// An account that independently verifies `KEYPAIR_JWT` signatures at `now_secs` before
    /// giving `replies`, one to each request, in order.
    pub(crate) async fn answering_key_pair(
        replies: Vec<ScriptedReply>,
        now_secs: Arc<AtomicU64>,
    ) -> (Self, SyntheticRsaKeyPair) {
        let key_pair = generate_synthetic_rsa_key_pair().expect("synthetic RSA-2048 key generates");
        let peer = ScriptedSnowflakeServer::start_verifying_keypair(
            replies,
            KEY_PAIR_ACCOUNT,
            KEY_PAIR_USER,
            &key_pair.fingerprint,
            key_pair.spki_der.clone(),
            now_secs,
        )
        .await
        .expect("a loopback port is available");
        let account = Self::with_peer(peer, Some(&key_pair.private_key_pem)).await;
        (account, key_pair)
    }

    async fn with_peer(peer: ScriptedSnowflakeServer, private_key_pem: Option<&str>) -> Self {
        let files = tempfile::tempdir().expect("a temporary directory can be created");
        let write = |name: &str, content: &[u8]| {
            std::fs::write(files.path().join(name), content).expect("the directory is writable");
        };
        write("pat", format!("{TOKEN}\n").as_bytes());
        if let Some(pem) = private_key_pem {
            write("writer.p8", pem.as_bytes());
        } else {
            let synthetic =
                generate_synthetic_rsa_key_pair().expect("synthetic RSA-2048 key generates");
            write("writer.p8", synthetic.private_key_pem.as_bytes());
        }
        write("ca.pem", peer.ca_pem());
        write(
            "resolv.conf",
            b"search nervix.test\noptions ndots:1 timeout:1 attempts:1\n",
        );
        let loopback = Ipv4Addr::LOCALHOST;
        write(
            "hosts",
            format!("{loopback} localhost {OTHER_HOST}\n").as_bytes(),
        );
        let authority = DnsAuthority::start_on_loopback()
            .await
            .expect("a loopback UDP port is available");
        let dns = DnsResolver::load(
            DnsConfiguration {
                resolver_configuration: files.path().join("resolv.conf"),
                hosts_file: files.path().join("hosts"),
                name_servers: NameServers::Explicit(vec![authority.address()]),
            },
            DnsSettings::default(),
        )
        .await
        .expect("the resolver configuration is valid");
        Self {
            peer,
            files,
            dns,
            _authority: authority,
        }
    }

    pub(crate) fn origin(&self) -> Url {
        Url::parse(&self.peer.origin()).expect("the peer has an origin")
    }

    pub(crate) fn dns(&self) -> DnsResolver {
        self.dns.clone()
    }

    pub(crate) fn file(&self, name: &str) -> PathBuf {
        self.files.path().join(name)
    }

    /// Every setting of a client that reaches the peer.
    pub(crate) fn settings(&self) -> Settings {
        let path = |name: &str| self.file(name).to_string_lossy().into_owned();
        Settings(Vec::new())
            .with("connect_timeout_ms", "5000")
            .with("database", "LAB")
            .with("endpoint", self.peer.origin())
            .with("role", "READINGS_WRITER")
            .with("schema", "PUBLIC")
            .with("status_interval_ms", "1")
            .with("timeout_ms", "30000")
            .with("tls_ca_file", path("ca.pem"))
            .with("token_file", path("pat"))
            .with("warehouse", "COMPUTE_WH")
    }

    /// Every setting of a key-pair client that reaches the peer.
    pub(crate) fn key_pair_settings(&self) -> Settings {
        let path = |name: &str| self.file(name).to_string_lossy().into_owned();
        self.settings()
            .without("token_file")
            .with("account", KEY_PAIR_ACCOUNT)
            .with("user", KEY_PAIR_USER)
            .with("private_key_file", path("writer.p8"))
    }

    /// The client these settings describe.
    pub(crate) fn open(&self, settings: &Settings, executor: &Executor) -> SnowflakeClient {
        SnowflakeClient::open(
            &settings.0,
            &self.dns,
            &OutwardTlsPolicy::default(),
            executor.clone(),
        )
        .expect("the settings describe a client")
    }

    /// The exchanges of the client these settings describe.
    pub(crate) fn api(&self, settings: &Settings, executor: &Executor) -> SqlApi {
        let reader = ClientConfigReader::for_connector::<SnowflakeDeclarations>(&settings.0);
        let connect = ConfiguredDeadline::connect(reader).expect("the deadline is a number");
        let http = HttpClientConfig::new(
            reader,
            SNOWFLAKE.keyword(),
            &self.dns,
            &OutwardTlsPolicy::default(),
        )
        .with_connect_deadline(connect)
        .build_for_arriving_bodies()
        .expect("the settings describe an HTTP client");
        let origin = Url::parse(settings.get("endpoint")).expect("the endpoint is a URL");
        let credential =
            SnowflakeClient::credential(reader).expect("the settings carry a credential");
        SqlApi::new(
            http,
            Endpoint::at(origin),
            credential,
            connect,
            executor.clone(),
        )
    }

    /// Every request the peer read, in order. It does not record those it answers with a part of a
    /// body.
    pub(crate) fn requests(&self) -> Vec<CapturedRequest> {
        self.peer.captured_requests()
    }
}

/// The settings of a client.
#[derive(Clone)]
pub(crate) struct Settings(pub(crate) Vec<ClientConfigEntry>);

impl Settings {
    /// These settings with `key` set to `value`.
    pub(crate) fn with(self, key: &str, value: impl Into<String>) -> Self {
        let mut settings = self.without(key);
        settings.0.push(ClientConfigEntry {
            key: key.to_owned(),
            value: value.into(),
        });
        settings
    }

    pub(crate) fn without(mut self, key: &str) -> Self {
        self.0.retain(|entry| entry.key != key);
        self
    }

    fn get(&self, key: &str) -> &str {
        for entry in &self.0 {
            if entry.key == key {
                return &entry.value;
            }
        }
        panic!("the client has the setting {key}")
    }

    /// The deadline of one attempt.
    pub(crate) fn timeout(&self) -> ConfiguredDeadline {
        let reader = ClientConfigReader::for_connector::<SnowflakeDeclarations>(&self.0);
        ConfiguredDeadline::timeout(reader)
            .expect("the deadline is a number")
            .expect("the client has a deadline")
    }
}

/// An executor whose node never has more than `bytes` for sending to external systems.
pub(crate) fn executor_with(bytes: u64) -> Executor {
    let defaults = ExecutionConfig::default();
    let extra = ByteUnit::Mebibyte(1);
    let data = bytes
        .checked_sub(extra.as_u64())
        .expect("a node has more than its extra");
    Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Byte(data),
            emitting_extra: extra,
            ..defaults.data
        },
        ..defaults
    })
    .expect("the limits hold the operations of a node")
}

/// A row of a result: the text of each cell.
pub(crate) type Cells = Vec<Option<String>>;

pub(crate) fn cells(texts: &[&str]) -> Cells {
    texts.iter().map(|text| Some((*text).to_owned())).collect()
}

/// The answer that a statement finished whose result has `columns`, `first` as its first part and
/// further parts of as many rows as `further` says.
pub(crate) fn result(columns: &[&str], first: &[Cells], further: &[usize]) -> Json {
    let described = |name: &&str| json!({"name": name, "type": "text", "nullable": true});
    let mut parts = vec![json!({"rowCount": first.len(), "uncompressedSize": 100})];
    let mut rows = first.len();
    for part in further {
        parts.push(json!({"rowCount": part, "uncompressedSize": 100, "compressedSize": 50}));
        rows += part;
    }
    json!({
        "code": "090001",
        "sqlState": "00000",
        "message": "Statement executed successfully.",
        "statementHandle": HANDLE,
        "createdOn": 1_796_515_200_123_i64,
        "statementStatusUrl": format!("/api/v2/statements/{HANDLE}"),
        "resultSetMetaData": {
            "format": "jsonv2",
            "numRows": rows,
            "rowType": columns.iter().map(described).collect::<Vec<_>>(),
            "partitionInfo": parts,
        },
        "data": first,
    })
}

pub(crate) fn finished(columns: &[&str], rows: &[Cells]) -> ScriptedReply {
    ScriptedReply::json(StatusCode::OK, result(columns, rows, &[]))
}

/// The answer that an insert finished and appended `rows` rows.
pub(crate) fn inserted(rows: u64) -> ScriptedReply {
    let mut answer = result(
        &["number of rows inserted"],
        &[vec![Some(rows.to_string())]],
        &[],
    );
    answer["stats"] = json!({
        "numRowsInserted": rows,
        "numRowsUpdated": 0,
        "numRowsDeleted": 0,
        "numDuplicateRowsUpdated": 0,
    });
    ScriptedReply::json(StatusCode::OK, answer)
}

/// The answer that a statement still runs.
pub(crate) fn running() -> ScriptedReply {
    ScriptedReply::json(
        StatusCode::ACCEPTED,
        json!({
            "code": "333334",
            "sqlState": "00000",
            "message": "Asynchronous execution in progress.",
            "statementHandle": HANDLE,
            "statementStatusUrl": format!("/api/v2/statements/{HANDLE}"),
        }),
    )
}

/// The answer that a statement failed.
pub(crate) fn failed(code: &str, sql_state: &str) -> ScriptedReply {
    ScriptedReply::json(StatusCode::UNPROCESSABLE_ENTITY, failure(code, sql_state))
}

/// The answer that a statement failed, under the status of one that finished. Snowflake documents
/// no such answer. The local service gives it to a repeated request whose statement had failed.
pub(crate) fn failed_as_finished(code: &str, sql_state: &str) -> ScriptedReply {
    ScriptedReply::json(StatusCode::OK, failure(code, sql_state))
}

fn failure(code: &str, sql_state: &str) -> Json {
    json!({
        "code": code,
        "sqlState": sql_state,
        "message": "a value of the row: secret-of-a-row",
        "statementHandle": HANDLE,
    })
}

/// The answer that refuses a request with `status` and, where there is one, `code`.
pub(crate) fn refused(status: StatusCode, code: Option<&str>) -> ScriptedReply {
    ScriptedReply::json(
        status,
        match code {
            Some(code) => json!({"code": code, "message": "secret-of-a-request"}),
            None => json!({}),
        },
    )
}

/// The answer that a statement will be ended.
pub(crate) fn cancelling() -> ScriptedReply {
    ScriptedReply::json(
        StatusCode::OK,
        json!({
            "code": "000604",
            "sqlState": "57014",
            "message": "SQL execution canceled",
            "statementHandle": HANDLE,
        }),
    )
}
