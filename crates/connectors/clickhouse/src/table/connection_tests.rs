//! How a ClickHouse client reaches its server, observed against a local DNS authority and loopback
//! listeners that stand in for the server's addresses.
//!
//! Layer: test harness.
//! - **Owns.** The resolver that asks one local DNS authority, which the crate's other checks
//!   share, the listeners that stand in for the server's addresses, and what a client must show:
//!   the answer it dials, the authority it keeps, a literal address dialled without a lookup, the
//!   quoted table of its insert, an idle connection reused or retired by `pool_idle_timeout_ms`,
//!   the typed refusal of a connection interval, a missing required key or an unusable TLS file,
//!   each kept beneath the start and describing it, the typed failure of a lookup and the
//!   description of a refused connection, no answer's or TLS file's text in any report, the client
//!   an emitter keeps after an insert loses its connection, and a client without TLS entries
//!   refusing an `https` address.
//! - **Depends on.** The table module, the node's resolver with the DNS test authority, the fake
//!   emitter host, the connector contract's mapped rows, Arrow arrays, `tempfile`, Tokio's I/O
//!   traits, and the primitives boundary's sockets, tasks, `select!` and paused clock.
//! - **Must not know.** A real ClickHouse server, TLS certificate checks or the host's retry
//!   policy.
//!
//! A stand-in reads one insert request whole and answers it with an empty success, which is all the
//! driver needs to finish an insert. The real server, and the HTTPS client's certificate checks, are
//! the Cucumber suite's.

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    time::Duration,
};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use nervix_connector::{ClientConfigError, MappedEmitterCarrier, TlsClientConfigError};
use nervix_connector_fake::DamagedKeyFile;
use nervix_dns::{DnsConfiguration, DnsLookupFailure, NameServers};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::StdArc,
    task::JoinHandle,
};
use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;

/// The fixture name every check resolves.
const SERVER: &str = "clickhouse.nervix.test";
/// A request timeout no check expects to reach.
const GENEROUS_TIMEOUT: Duration = Duration::from_secs(30);
/// The end of a chunked request body.
const LAST_CHUNK: &[u8] = b"0\r\n\r\n";

/// A resolver asking one local authority, with the files it was loaded from.
pub(crate) struct Fixture {
    authority: DnsAuthority,
    dns: DnsResolver,
    _files: TempDir,
}

impl Fixture {
    pub(crate) async fn start() -> Self {
        let authority = DnsAuthority::start_on_loopback()
            .await
            .expect("a loopback UDP port is available");
        let files = tempfile::tempdir().expect("a temporary directory can be created");
        let resolver_configuration = files.path().join("resolv.conf");
        let hosts_file = files.path().join("hosts");
        std::fs::write(
            &resolver_configuration,
            "search nervix.test\noptions ndots:1 timeout:1 attempts:1\n",
        )
        .expect("the resolver configuration can be written");
        std::fs::write(&hosts_file, "").expect("the hosts file can be written");
        let dns = DnsResolver::load(
            DnsConfiguration {
                resolver_configuration,
                hosts_file,
                name_servers: NameServers::Explicit(vec![authority.address()]),
            },
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the fixture configuration is valid");
        Self {
            authority,
            dns,
            _files: files,
        }
    }

    pub(crate) fn dns(&self) -> DnsResolver {
        self.dns.clone()
    }

    fn answer(&self, addresses: Vec<IpAddr>) {
        self.authority.set(
            SERVER,
            DnsAnswer::Addresses {
                addresses,
                ttl: Duration::from_secs(30),
            },
        );
    }

    fn client(&self, addr: &str) -> ClickHouseClient {
        let config = [
            ClientConfigEntry {
                key: "addr".to_string(),
                value: addr.to_string(),
            },
            ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: "5000".to_string(),
            },
        ];
        let (client, _) =
            ClickHouseTableEmitter::client_from_config(&config, self.dns(), &Default::default())
                .expect("the client configuration is valid");
        client
    }
}

/// A server on `listener` that accepts one connection, reads one insert request whole, answers it
/// with an empty success, and returns the request as it arrived.
fn stand_in(listener: TcpListener) -> JoinHandle<String> {
    nervix_primitives::task::spawn(async move {
        let (mut stream, _) = listener
            .accept()
            .await
            .expect("the client under test dials this listener");
        let mut request = Vec::new();
        let mut buffer = [0_u8; 4_096];
        while !request.ends_with(LAST_CHUNK) {
            let read = stream
                .read(&mut buffer)
                .await
                .expect("reading a loopback request cannot fail");
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .expect("the client under test waits for the response");
        String::from_utf8_lossy(&request).into_owned()
    })
}

pub(super) fn test_insert_body() -> InsertBody {
    InsertBody {
        first: bytes::Bytes::from_static(b"\x01\x02id\x05Int64\x01\x00\x00\x00\x00\x00\x00\x00"),
        rest: bytes::Bytes::new(),
    }
}

async fn insert(client: &ClickHouseClient) -> error_stack::Result<(), ClickHouseWriteError> {
    let table = ClickHouseTableName::parse("events").expect("valid table name");
    let statement = ClickHouseTableEmitter::insert_statement(client, &table, &["id".to_string()]);
    ClickHouseTableEmitter::insert(client, &statement, test_insert_body(), GENEROUS_TIMEOUT).await
}

/// Completes an actual chunked insert, including any byte already read by the reuse probe.
async fn answer_insert(stream: &mut TcpStream, prefix: &[u8]) {
    let mut request = prefix.to_vec();
    let mut buffer = [0_u8; 4096];
    while !request.ends_with(LAST_CHUNK) {
        nervix_primitives::task::consume_budget().await;
        let read = stream
            .read(&mut buffer)
            .await
            .assured("the loopback peer sends an insert");
        assert_ne!(
            read, 0,
            "the insert body must finish before the connection ends"
        );
        request.extend_from_slice(&buffer[..read]);
    }
    stream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        .await
        .assured("the loopback peer waits for its insert result");
}

#[nervix_primitives::test]
async fn configured_pool_idle_timeout_controls_connection_reuse() {
    struct Case {
        configured: Option<&'static str>,
        idle_seconds: u64,
        expect_new: bool,
    }
    let fixture = Fixture::start().await;
    for Case {
        configured,
        idle_seconds,
        expect_new,
    } in [
        Case {
            configured: Some("100"),
            idle_seconds: 1,
            expect_new: true,
        },
        Case {
            configured: Some("10000"),
            idle_seconds: 3,
            expect_new: false,
        },
        Case {
            configured: None,
            idle_seconds: 3,
            expect_new: true,
        },
    ] {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback TCP port is available");
        let addr = listener
            .local_addr()
            .assured("a bound listener has an address");
        let mut config = vec![
            ClientConfigEntry {
                key: "addr".into(),
                value: format!("http://{addr}"),
            },
            ClientConfigEntry {
                key: "timeout_ms".into(),
                value: "30000".into(),
            },
        ];
        if let Some(value) = configured {
            config.push(ClientConfigEntry {
                key: "pool_idle_timeout_ms".into(),
                value: value.into(),
            });
        }
        let (client, _) =
            ClickHouseTableEmitter::client_from_config(&config, fixture.dns(), &Default::default())
                .assured("the connection configuration is valid");
        let server = nervix_primitives::task::spawn(async move {
            let (mut first, _) = listener.accept().await.assured("the first insert connects");
            answer_insert(&mut first, &[]).await;
            let mut prefix = [0_u8; 1];
            nervix_primitives::select! {
                accepted = listener.accept() => {
                    let (mut second, _) = accepted.assured("the second insert opens a connection");
                    answer_insert(&mut second, &[]).await;
                    true
                }
                read = first.read(&mut prefix) => {
                    let read = read.assured("the first connection can be observed");
                    if read == 0 {
                        let (mut second, _) = listener.accept().await
                            .assured("the second insert connects after idle retirement");
                        answer_insert(&mut second, &[]).await;
                        true
                    } else {
                        answer_insert(&mut first, &prefix[..read]).await;
                        false
                    }
                }
            }
        });
        insert(&client).await.assured("the first insert succeeds");
        // Move only the elapsed-time choice under a paused clock. Network I/O stays on the real
        // reactor, and neither insert races an automatically advanced request timeout.
        nervix_primitives::time::pause();
        nervix_primitives::time::advance(Duration::from_secs(idle_seconds)).await;
        nervix_primitives::time::resume();
        insert(&client).await.assured("the second insert succeeds");
        let used_new = server.await.assured("the connection probe completes");
        assert_eq!(
            used_new, expect_new,
            "pool_idle_timeout_ms={configured:?}, idle={idle_seconds}s"
        );
    }
}

#[nervix_primitives::test]
async fn connection_intervals_preserve_typed_validation_failures() {
    let fixture = Fixture::start().await;
    for (key, value) in [("tcp_keepalive_ms", "1001"), ("pool_idle_timeout_ms", "0")] {
        let config = [
            ClientConfigEntry {
                key: "addr".into(),
                value: "http://127.0.0.1:8123".into(),
            },
            ClientConfigEntry {
                key: "timeout_ms".into(),
                value: "5000".into(),
            },
            ClientConfigEntry {
                key: key.into(),
                value: value.into(),
            },
        ];
        let report = match ClickHouseTableEmitter::client_from_config(
            &config,
            fixture.dns(),
            &Default::default(),
        ) {
            Ok(_) => panic!("an unrepresentable connection interval must fail before dialing"),
            Err(report) => report,
        };
        assert_eq!(
            report.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: ConnectorKind::ClickHouse.keyword(),
            }
        );
        let refusal = report.downcast_ref::<nervix_models::ClientConfigSchemaError>();
        assert!(matches!(
            refusal,
            Some(nervix_models::ClientConfigSchemaError::InvalidValue { key: invalid, .. }) if invalid == key
        ));
        assert_eq!(
            message_of(&report),
            refusal.map(ToString::to_string).as_deref(),
            "the start is described by the refusal of {key}"
        );
    }
}

/// The entries of a client whose `addr` and `timeout_ms` are usable, followed by `entries`.
fn usable_client_with(entries: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
    let mut config = vec![
        ClientConfigEntry {
            key: "addr".to_string(),
            value: "https://127.0.0.1:8124".to_string(),
        },
        ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "5000".to_string(),
        },
    ];
    for (key, value) in entries {
        config.push(ClientConfigEntry {
            key: (*key).to_string(),
            value: (*value).to_string(),
        });
    }
    config
}

/// The start failure of a client whose `config` cannot be used.
async fn refused_start(config: &[ClientConfigEntry]) -> Report<EmitterOpenError> {
    let fixture = Fixture::start().await;
    match ClickHouseTableEmitter::client_from_config(config, fixture.dns(), &Default::default()) {
        Ok(_) => panic!("a client with an unusable entry cannot start"),
        Err(error) => error,
    }
}

/// A client that leaves out a key it requires fails the start beneath the emitter's invalid
/// configuration, with the contract's typed missing key naming the connector by its declared name,
/// and the start is described by that missing key.
#[nervix_primitives::test]
async fn a_client_without_its_address_or_timeout_fails_the_start_naming_the_missing_key() {
    for (key, config) in [
        (
            "addr",
            vec![ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: "5000".to_string(),
            }],
        ),
        (
            "timeout_ms",
            vec![ClientConfigEntry {
                key: "addr".to_string(),
                value: "http://127.0.0.1:8123".to_string(),
            }],
        ),
    ] {
        let error = refused_start(&config).await;

        assert_eq!(
            error.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: ConnectorKind::ClickHouse.keyword(),
            }
        );
        assert!(
            matches!(
                error.downcast_ref::<ClientConfigError>(),
                Some(ClientConfigError::MissingRequired {
                    connector: ConnectorKind::ClickHouse,
                    key: missing,
                }) if missing == key
            ),
            "{key}: {error:?}"
        );
        let cause = format!("missing CLICKHOUSE client config key '{key}'");
        assert_eq!(
            format!("{error:#}"),
            format!("invalid CLICKHOUSE emitter configuration: {cause}")
        );
        assert_eq!(message_of(&error), Some(cause.as_str()));
    }
}

/// A TLS file the client cannot read fails the start beneath the emitter's invalid configuration,
/// with the TLS cause, the unread file and the filesystem's reason beneath it in their order, and
/// the start is described by the file and that reason.
#[nervix_primitives::test]
async fn an_unreadable_tls_file_fails_the_start_with_its_typed_causes_beneath() {
    let files = tempfile::tempdir().expect("a temporary directory can be created");
    let missing = files.path().join("missing-ca.pem");
    let path = missing.to_str().expect("the temporary path is UTF-8");

    let error = refused_start(&usable_client_with(&[("tls_ca_file", path)])).await;

    assert_eq!(
        error.current_context(),
        &EmitterOpenError::InvalidConfiguration {
            connector: ConnectorKind::ClickHouse.keyword(),
        }
    );
    assert!(
        matches!(
            error.downcast_ref::<TlsClientConfigError>(),
            Some(TlsClientConfigError::ReadCaCertificate { path: unread }) if *unread == missing
        ),
        "{error:?}"
    );
    assert!(
        matches!(
            error.downcast_ref::<ClientConfigError>(),
            Some(ClientConfigError::ReadTlsFile { path: unread, .. }) if *unread == missing
        ),
        "{error:?}"
    );
    let cause = format!("failed to read TLS CA certificate '{path}'");
    assert_eq!(
        format!("{error:#}"),
        format!(
            "invalid CLICKHOUSE emitter configuration: {cause}: {cause}: No such file or \
             directory (os error 2)"
        )
    );
    let described = format!("{cause}: No such file or directory (os error 2)");
    assert_eq!(message_of(&error), Some(described.as_str()));
}

/// A TLS file that holds no certificate the client can parse fails the start beneath the emitter's
/// invalid configuration, with the TLS cause and the file with the kind of its damage beneath it.
/// Neither the rendered failure, its description nor any part of the report shows what the file
/// holds.
#[nervix_primitives::test]
async fn an_invalid_tls_file_fails_the_start_without_showing_what_it_holds() {
    let files = tempfile::tempdir().expect("a temporary directory can be created");
    let invalid = files.path().join("invalid-ca.pem");
    std::fs::write(
        &invalid,
        "-----BEGIN CERTIFICATE-----\nprivate!secret-material\n-----END CERTIFICATE-----\n",
    )
    .expect("the invalid certificate file can be written");
    let path = invalid.to_str().expect("the temporary path is UTF-8");

    let error = refused_start(&usable_client_with(&[("tls_ca_file", path)])).await;

    assert_eq!(
        error.current_context(),
        &EmitterOpenError::InvalidConfiguration {
            connector: ConnectorKind::ClickHouse.keyword(),
        }
    );
    assert!(
        matches!(
            error.downcast_ref::<TlsClientConfigError>(),
            Some(TlsClientConfigError::ParseCaCertificate)
        ),
        "{error:?}"
    );
    let described = format!("TLS CA certificate '{path}' has a PEM section with invalid base64");
    assert_eq!(
        format!("{error:#}"),
        format!(
            "invalid CLICKHOUSE emitter configuration: failed to parse TLS CA certificate: \
             {described}"
        )
    );
    assert_eq!(message_of(&error), Some(described.as_str()));
    assert!(
        !format!("{error:?}").contains("secret-material"),
        "the report never quotes the file: {error:?}"
    );
}

/// A private key file a copy mistake damaged is what describes the start, by its name and the kind
/// of its damage, and nothing of the key is shown.
#[nervix_primitives::test]
async fn a_damaged_key_file_describes_the_start_and_is_never_shown() {
    let files = tempfile::tempdir().expect("a temporary directory can be created");
    let certificate = files.path().join("client.pem");
    let damaged_key = files.path().join("damaged-key.pem");
    std::fs::write(
        &certificate,
        "-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n",
    )
    .expect("the certificate file can be written");
    let certificate = certificate.to_str().expect("the temporary path is UTF-8");
    let path = damaged_key.to_str().expect("the temporary path is UTF-8");
    for damaged in DamagedKeyFile::ALL {
        std::fs::write(&damaged_key, damaged.content()).expect("the key file can be written");

        let client = usable_client_with(&[("tls_cert_file", certificate), ("tls_key_file", path)]);
        let error = refused_start(&client).await;

        damaged.assert_withheld_by(&error);
        let described = format!("TLS private key '{path}' {}", damaged.damage());
        assert_eq!(message_of(&error), Some(described.as_str()));
    }
}

#[nervix_primitives::test]
async fn inserts_reach_the_answer_that_accepts_and_keep_the_configured_authority() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    // Nothing listens on the first answer, so it refuses the connection and the next is dialled.
    fixture.answer(vec![
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
    ]);
    let server = stand_in(listener);

    insert(&fixture.client(&format!("http://{SERVER}:{port}")))
        .await
        .expect("the answer that accepts completes the insert");

    let request = server.await.expect("the stand-in does not panic");
    assert!(
        request.starts_with("POST /?"),
        "the insert is an HTTP POST: {request}"
    );
    assert!(
        request
            .to_ascii_lowercase()
            .contains(&format!("host: {SERVER}:{port}")),
        "the request keeps the configured authority: {request}"
    );
    assert!(fixture.authority.questions_for(SERVER) > 0);
}

#[nervix_primitives::test]
async fn insert_request_quotes_each_case_preserving_table_part() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("bound listener has an address")
        .port();
    let server = stand_in(listener);
    let table =
        ClickHouseTableName::parse("Sales.Order-Items").expect("qualified table name is valid");

    let client = fixture.client(&format!("http://127.0.0.1:{port}"));
    let statement = ClickHouseTableEmitter::insert_statement(&client, &table, &["id".to_string()]);
    ClickHouseTableEmitter::insert(&client, &statement, test_insert_body(), GENEROUS_TIMEOUT)
        .await
        .expect("the insert succeeds");

    let request = server.await.expect("the stand-in does not panic");
    assert!(
        request.contains("%60Sales%60.%60Order-Items%60")
            || request.contains("`Sales`.`Order-Items`"),
        "the insert SQL quotes and preserves both parts: {request}"
    );
}

#[nervix_primitives::test]
async fn literal_addresses_are_dialled_without_a_lookup() {
    let fixture = Fixture::start().await;
    for (ip, host) in [
        (IpAddr::V4(Ipv4Addr::LOCALHOST), "127.0.0.1"),
        (IpAddr::V6(Ipv6Addr::LOCALHOST), "[::1]"),
    ] {
        let listener = TcpListener::bind((ip, 0))
            .await
            .expect("a loopback port is available");
        let port = listener
            .local_addr()
            .expect("a bound listener has an address")
            .port();
        let server = stand_in(listener);

        insert(&fixture.client(&format!("http://{host}:{port}")))
            .await
            .expect("the literal address completes the insert");

        let request = server.await.expect("the stand-in does not panic");
        assert!(
            request
                .to_ascii_lowercase()
                .contains(&format!("host: {host}:{port}")),
            "the request keeps the configured authority: {request}"
        );
    }
    assert_eq!(fixture.authority.total_questions(), 0);
}

#[nervix_primitives::test]
async fn a_host_that_does_not_resolve_is_the_typed_cause_of_the_insert_failure() {
    let fixture = Fixture::start().await;
    fixture.authority.set(
        SERVER,
        DnsAnswer::NameNotFound {
            negative_ttl: Duration::from_secs(30),
        },
    );

    let error = insert(&fixture.client(&format!("http://{SERVER}:8123")))
        .await
        .expect_err("a host that does not resolve cannot be reached");

    let lookup = error
        .current_context()
        .lookup_failure()
        .expect("resolving the host is what failed the insert");
    assert_eq!(lookup.name(), SERVER);
    assert_eq!(lookup.failure(), DnsLookupFailure::NameNotFound);
    assert!(!error.current_context().is_record_error());
    assert!(!error.contains::<UnconfirmedInsert>());
    let report = ClickHouseWriteError::into_report(error, &events());
    assert_eq!(
        report.current_context(),
        &EmitterWriteError::Publish {
            connector: ConnectorKind::ClickHouse.keyword(),
        }
    );
    assert_eq!(
        report
            .downcast_ref::<DnsLookupError>()
            .map(DnsLookupError::failure),
        Some(DnsLookupFailure::NameNotFound)
    );
    let message = report
        .frames()
        .find_map(|frame| frame.downcast_ref::<String>());
    assert_eq!(
        message.map(String::as_str),
        Some(
            "CLICKHOUSE insert request failed: resolving 'clickhouse.nervix.test' failed: the \
             name does not exist"
        )
    );
}

#[nervix_primitives::test]
async fn a_refused_connection_is_described_by_its_causes() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    drop(listener);

    let error = insert(&fixture.client(&format!("http://127.0.0.1:{port}")))
        .await
        .expect_err("a closed port refuses the connection");

    assert!(error.current_context().lookup_failure().is_none());
    assert!(!error.contains::<UnconfirmedInsert>());
    let report = ClickHouseWriteError::into_report(error, &events());
    assert!(report.contains::<ClickHouseWriteError>());
    assert!(report.downcast_ref::<DnsLookupError>().is_none());
    let message = report
        .frames()
        .find_map(|frame| frame.downcast_ref::<String>())
        .expect("the failure carries its description");
    assert!(
        message.starts_with("CLICKHOUSE insert request failed: client error (Connect): "),
        "{message}"
    );
    assert!(message.contains("tcp connect error"), "{message}");
}

/// An insert whose connection ends before ClickHouse answers fails its publish and leaves the
/// emitter its client: nothing has to be acquired again, and the next publish through the same
/// emitter dials the server anew and lands.
#[nervix_primitives::test]
async fn an_emitter_keeps_its_client_when_an_insert_loses_its_connection() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    let server = nervix_primitives::task::spawn(async move {
        let (mut lost, _) = listener
            .accept()
            .await
            .expect("the first insert dials this listener");
        let mut head = [0_u8; 1];
        let read = lost
            .read(&mut head)
            .await
            .expect("reading a loopback request cannot fail");
        assert_ne!(
            read, 0,
            "the first insert sends its request before it is lost"
        );
        drop(lost);
        let (mut answered, _) = listener
            .accept()
            .await
            .expect("the next insert dials this listener again");
        answer_insert(&mut answered, &[]).await;
    });
    let mut emitter = <ClickHouseTableEmitter as nervix_connector::EmitterConnector>::open(
        ClickHouseTableEmitterConfig {
            config: vec![
                ClientConfigEntry {
                    key: "addr".to_string(),
                    value: format!("http://127.0.0.1:{port}"),
                },
                ClientConfigEntry {
                    key: "timeout_ms".to_string(),
                    value: "30000".to_string(),
                },
            ],
            table: ClickHouseTableName::parse("events").expect("valid table name"),
            target_columns: vec!["id".to_string()],
            batch: EmitterBatchPolicy {
                max_messages: nervix_models::BatchMessageLimit::try_from(1_u32)
                    .expect("one is a valid message limit"),
                max_size: "1KiB".parse().expect("1KiB is a valid size"),
            },
        },
        nervix_connector_fake::FakeEmitterHost::default()
            .with_dns(fixture.dns())
            .host(),
    )
    .await
    .expect("opening prepares the client without reaching the server");
    // The host verified the table before this write; the stand-in answers inserts only.
    emitter.column_types = Some(BTreeMap::from([("id".to_string(), TypeDesc::Int64)]));
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![StdArc::new(Int64Array::from(vec![1]))],
    )
    .expect("the test batch matches its schema");
    let target_columns = ["id".to_string()];
    let selected_rows = [0];
    let rows = || MappedEmitterRows {
        target_columns: &target_columns,
        carriers: vec![MappedEmitterCarrier {
            batch_index: 0,
            batch: &batch,
            selected_rows: &selected_rows,
            occurred_at: Timestamp::from_unix_nanos(1),
            acknowledgements: None,
        }],
    };

    let lost = emitter.publish(rows()).await.into_parts();
    assert!(
        lost.delivered.is_empty(),
        "the lost insert delivered no row"
    );
    assert!(
        lost.rejected.is_empty(),
        "a lost connection is no rejection of the row"
    );
    assert!(
        lost.infrastructure_error.is_some(),
        "the lost connection fails the publish"
    );
    assert!(
        !emitter.needs_resume(),
        "the emitter keeps its client and its verified table, so nothing has to be acquired again"
    );

    let landed = emitter.publish(rows()).await.into_parts();
    assert_eq!(
        landed.delivered,
        vec![EmitterRecordPosition {
            batch_index: 0,
            row_index: 0,
        }],
        "the next publish dials the server anew through the same client and lands"
    );
    assert!(landed.rejected.is_empty());
    assert!(landed.infrastructure_error.is_none());
    server.await.expect("the server stand-in does not panic");
}

#[nervix_primitives::test]
async fn a_client_without_tls_entries_speaks_plain_http_only() {
    let fixture = Fixture::start().await;
    fixture.answer(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);

    let error = insert(&fixture.client(&format!("https://{SERVER}:8443")))
        .await
        .expect_err("an https address needs the client's TLS entries");

    assert!(
        matches!(
            error.current_context(),
            ClickHouseWriteError::Driver(ClickHouseError::Unsupported(_))
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(fixture.authority.total_questions(), 0);
}

/// The table the unit tests' inserts name.
fn events() -> ClickHouseTableName {
    ClickHouseTableName::parse("events").expect("valid table name")
}

/// How a failure describes itself to the host: its first text attachment.
fn message_of<C>(report: &Report<C>) -> Option<&str> {
    report
        .frames()
        .find_map(|frame| frame.downcast_ref::<String>())
        .map(String::as_str)
}

#[test]
fn only_a_request_that_never_reached_clickhouse_is_described_by_its_causes() {
    let rejected = ClickHouseWriteError::report(ClickHouseError::BadResponse(
        "Code: 27. DB::Exception: secret-row-value (CANNOT_PARSE_TEXT)".to_string(),
    ));
    assert!(rejected.current_context().lookup_failure().is_none());
    assert!(rejected.current_context().transport_failure().is_none());
    assert!(!format!("{rejected:?}").contains("secret-row-value"));
    assert_eq!(
        message_of(&ClickHouseWriteError::into_report(rejected, &events())),
        Some("CLICKHOUSE insert request failed with CANNOT_PARSE_TEXT")
    );

    let timed_out = ClickHouseWriteError::report(ClickHouseError::TimedOut);
    assert!(timed_out.current_context().transport_failure().is_none());
    assert_eq!(
        message_of(&ClickHouseWriteError::into_report(timed_out, &events())),
        Some("CLICKHOUSE insert request failed")
    );
}
