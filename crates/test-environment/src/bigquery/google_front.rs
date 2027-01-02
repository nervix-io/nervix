//! Outside the layer order: Google's sign-in and BigQuery services as a node on Google Cloud
//! reaches them.
//!
//! - **Owns.** One scenario's stand-ins for the metadata server of each of its machines, the IAM
//!   Credentials API and the two BigQuery services: the addresses, ports and certificate authority
//!   they are reached by, and what a scenario changes about them and reads from them.
//! - **Depends on.** The local BigQuery service, hyper's server, rustls with the crypto boundary's
//!   provider, rcgen, and one forwarder container.
//! - **Must not know.** Nervix, its connector plans or when it renews a token.
//!
//! A client finds these services by name alone, because no setting may move them. The stand-ins
//! therefore answer on ports 80 and 443 of loopback addresses of their own, and the scenario's
//! resolver configuration points the four names at them. Those ports need a privilege the test
//! process does not have, so a container in the host's network listens on them and passes each
//! connection on unchanged: TLS ends here, under a certificate for the three HTTPS services.
//!
//! Every machine of Google Cloud has a metadata server of its own, so each machine of the scenario
//! gets an address of its own here. That is also how the front knows which machine asks.
//!
//! Two kinds of token exist. A *machine token* is the machine's own sign-in, which its metadata
//! server gives out and only the IAM Credentials API may see. An *account token* lets its holder
//! act as one service account, and only the two BigQuery services may see it. A token that reaches
//! any other service is recorded as a violation, as is every request no client has a reason to
//! send.

#[cfg(test)]
mod alarm_tests;
mod answers;
mod appends;
mod record;
mod service;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::big_query_write_client::BigQueryWriteClient;
use hyper::service::service_fn;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, StdArc, blocking::Mutex, watch},
    task::{AbortOnDropHandle, JoinSet, consume_budget, spawn},
    time::{sleep, timeout},
};
use nervix_recovery::Discarded as _;
use testcontainers::ImageExt as _;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::LazyConfigAcceptor;
use tonic::transport::Channel;

pub use self::answers::TableAccess;
use self::{
    answers::{ANSWER_MARK, Entry, FrontInner, FrontState, Machine, SECRET_PREFIX},
    appends::MAX_APPEND_BYTES,
};
pub use self::{
    record::{AccountRequest, AppendEnd, AppendRecord, IssuedToken, Record, TokenKind},
    service::{Fault, Service},
};
use super::{Fixture, IMAGE_PINS, ImagePins, RestClient, ended_connection::end_with_text};
use crate::{
    ContainerMode, ContainerReadiness, DependencyEnvironment, RunningContainer, STARTUP_TIMEOUT,
    TeardownFailures,
};

/// The container that listens on the two privileged ports.
const FORWARDER_ROLE: &str = "google-forwarder";

const HTTP_PORT: u16 = 80;
const HTTPS_PORT: u16 = 443;
/// How long the forwarder may take to listen once its container runs.
const FORWARDER_START_BUDGET: Duration = Duration::from_secs(20);
const FORWARDER_PROBE_INTERVAL: Duration = Duration::from_millis(50);

/// The lifetime Google gives both kinds of token unless a request asks for another.
const ORDINARY_LIFETIME: Duration = Duration::from_secs(3_600);

/// Google's services as one scenario's nodes reach them.
pub struct GoogleFront {
    address: Ipv4Addr,
    metadata_addresses: BTreeMap<String, Ipv4Addr>,
    decoy: SocketAddr,
    ca_pem: String,
    state: Arc<FrontState>,
    /// Holds the forwarder alone, so the scenario that owns the front also ends it.
    environment: DependencyEnvironment,
    _entries: Vec<AbortOnDropHandle<()>>,
}

/// One privileged address and where the forwarder passes its connections on to.
struct Forward {
    from: SocketAddr,
    to: SocketAddr,
}

/// The stand-ins on loopback ports that need no privilege. The forwarder passes the connections of
/// their real addresses on to these.
struct StandIns {
    https: SocketAddr,
    /// Where the metadata server of each machine listens, by the machine's name.
    metadata: BTreeMap<String, SocketAddr>,
    decoy: SocketAddr,
    ca_pem: String,
    state: Arc<FrontState>,
    entries: Vec<AbortOnDropHandle<()>>,
}

impl StandIns {
    async fn start(
        machines: Vec<String>,
        rest: RestClient,
        writer: BigQueryWriteClient<Channel>,
    ) -> io::Result<Self> {
        let decoy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let decoy_address = decoy.local_addr()?;
        let mut named_machines = BTreeMap::new();
        for machine in &machines {
            named_machines.insert(machine.clone(), Machine::default());
        }
        let state = Arc::new(FrontState {
            tag: uuid::Uuid::now_v7().simple().to_string(),
            decoy: decoy_address,
            rest,
            writer: writer
                .max_decoding_message_size(MAX_APPEND_BYTES)
                .max_encoding_message_size(MAX_APPEND_BYTES),
            faults: watch::channel(BTreeMap::new()).0,
            inner: Mutex::new(FrontInner {
                machine_lifetime: ORDINARY_LIFETIME,
                account_lifetime: ORDINARY_LIFETIME,
                machines: named_machines,
                table_access: BTreeMap::new(),
                record: Record::default(),
            }),
        });
        let FixtureTls {
            ca_pem,
            trusted,
            untrusted,
        } = fixture_tls()?;
        let mut entries = vec![AbortOnDropHandle::new(spawn(watch_decoy(
            decoy,
            state.clone(),
        )))];

        let https = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let https_address = https.local_addr()?;
        entries.push(AbortOnDropHandle::new(spawn(serve_https(
            https,
            trusted,
            untrusted,
            state.clone(),
        ))));

        let mut metadata = BTreeMap::new();
        for machine in machines {
            consume_budget().await;
            let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            metadata.insert(machine.clone(), http.local_addr()?);
            entries.push(AbortOnDropHandle::new(spawn(serve_metadata(
                http,
                machine,
                state.clone(),
            ))));
        }
        Ok(Self {
            https: https_address,
            metadata,
            decoy: decoy_address,
            ca_pem,
            state,
            entries,
        })
    }
}

impl GoogleFront {
    async fn start(
        scope: String,
        machines: Vec<String>,
        rest: RestClient,
        writer: BigQueryWriteClient<Channel>,
    ) -> io::Result<Self> {
        let StandIns {
            https,
            metadata,
            decoy,
            ca_pem,
            state,
            entries,
        } = StandIns::start(machines, rest, writer).await?;
        let address = fixture_address();
        let mut forwards = vec![Forward {
            from: SocketAddr::from((address, HTTPS_PORT)),
            to: https,
        }];
        let mut metadata_addresses = BTreeMap::new();
        for (machine, listener) in metadata {
            let metadata_address = fixture_address();
            forwards.push(Forward {
                from: SocketAddr::from((metadata_address, HTTP_PORT)),
                to: listener,
            });
            metadata_addresses.insert(machine, metadata_address);
        }

        let mut environment = DependencyEnvironment::new(scope, ContainerMode::Ephemeral);
        environment.start_google_forwarder(&forwards).await?;
        Ok(Self {
            address,
            metadata_addresses,
            decoy,
            ca_pem,
            state,
            environment,
            _entries: entries,
        })
    }

    /// The address the three HTTPS services answer on.
    #[must_use]
    pub fn address(&self) -> IpAddr {
        IpAddr::V4(self.address)
    }

    /// The address of each machine's metadata server, by the machine's name.
    pub fn metadata_addresses(&self) -> impl Iterator<Item = (&str, IpAddr)> {
        self.metadata_addresses
            .iter()
            .map(|(machine, address)| (machine.as_str(), IpAddr::V4(*address)))
    }

    /// An address nothing may connect to. A scenario puts it wherever a process could find a proxy,
    /// another metadata server or a developer's login, and a connection to it is a violation.
    #[must_use]
    pub fn decoy(&self) -> SocketAddr {
        self.decoy
    }

    /// The PEM of the authority that vouches for the three HTTPS services.
    #[must_use]
    pub fn ca_pem(&self) -> &str {
        &self.ca_pem
    }

    /// Give every later token this lifetime, in whole seconds as the metadata server counts them.
    pub fn issue_for(&self, machine: Duration, account: Duration) {
        let mut inner = self.state.inner.lock();
        inner.machine_lifetime = machine;
        inner.account_lifetime = account;
    }

    /// Let every machine act as `account`.
    pub fn let_every_machine_act_as(&self, account: &str) {
        for machine in self.state.inner.lock().machines.values_mut() {
            machine.usable_accounts.insert(account.to_owned());
        }
    }

    /// Let `machine` act as `account`, whatever the others may do.
    pub fn let_machine_act_as(&self, machine: &str, account: &str) {
        let mut inner = self.state.inner.lock();
        let usable = &mut inner.machine(machine).usable_accounts;
        usable.insert(account.to_owned());
    }

    /// Let `account` do this with the scenario's tables from now on, and nothing else.
    pub fn grant(&self, account: &str, access: TableAccess) {
        let granted = &mut self.state.inner.lock().table_access;
        granted.insert(account.to_owned(), access);
    }

    /// Stop letting `account` do anything with the scenario's tables.
    pub fn withdraw(&self, account: &str) {
        self.state.inner.lock().table_access.remove(account);
    }

    /// Stop admitting every token of `kind` issued so far.
    pub fn revoke(&self, kind: TokenKind) {
        let mut inner = self.state.inner.lock();
        for token in &mut inner.record.tokens {
            if token.kind() == kind {
                token.revoked = true;
            }
        }
    }

    /// Answer every request to `service` with `fault` until [`Self::repair`].
    pub fn fail(&self, service: Service, fault: Fault) {
        assert!(
            fault.applies_to(service),
            "the {service} cannot answer with {fault:?}"
        );
        self.state.faults.send_modify(|faults| {
            faults.insert(service, fault);
        });
    }

    /// Let `service` answer again, the requests it held included.
    pub fn repair(&self, service: Service) {
        self.state.faults.send_modify(|faults| {
            faults.remove(&service);
        });
    }

    /// What reached the services so far.
    #[must_use]
    pub fn record(&self) -> Record {
        self.state.inner.lock().record.clone()
    }

    /// What of a token or of an answer's text `text` repeats, by what it is rather than its value.
    #[must_use]
    pub fn leaks_in(text: &str) -> Vec<&'static str> {
        let mut leaks = Vec::new();
        if text.contains(SECRET_PREFIX) {
            leaks.push("a token");
        }
        if text.contains(ANSWER_MARK) {
            leaks.push("the text of an answer");
        }
        leaks
    }

    /// Stop the forwarder and remove its container.
    pub async fn shutdown(&mut self) -> Result<(), TeardownFailures> {
        self.environment.shutdown().await
    }
}

impl Fixture {
    /// Start Google's services in front of this BigQuery service, for the scenario `scope` and its
    /// `machines`. The returned future borrows nothing of the fixture, so its caller can let go of
    /// the fixture before it waits for the front's own container.
    pub fn google_front(
        &self,
        scope: impl Into<String>,
        machines: &[&str],
    ) -> io::Result<impl Future<Output = io::Result<GoogleFront>> + Send + 'static> {
        let scope = scope.into();
        let machines = machines.iter().map(ToString::to_string).collect();
        let rest = self.rest()?;
        let writer = self.write_endpoint()?;
        Ok(async move {
            let channel = writer.connect().await.map_err(io::Error::other)?;
            GoogleFront::start(scope, machines, rest, BigQueryWriteClient::new(channel)).await
        })
    }
}

impl DependencyEnvironment {
    async fn start_google_forwarder(&mut self, forwards: &[Forward]) -> io::Result<()> {
        let pins: ImagePins = serde_json::from_str(IMAGE_PINS).map_err(io::Error::other)?;
        let configuration = forwarder_configuration(forwards);
        let forwarder = self
            .start_container_with_readiness(
                FORWARDER_ROLE,
                ContainerReadiness::Running,
                "Google port forwarder",
                || {
                    pins.proxy
                        .request()
                        .with_network("host")
                        .with_copy_to("/etc/nginx/nginx.conf", configuration.clone().into_bytes())
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;
        self.containers.push(RunningContainer::Generic(forwarder));
        for forward in forwards {
            consume_budget().await;
            wait_until_forwarded(forward.from).await?;
        }
        Ok(())
    }
}

/// Wait until the forwarder listens on `address`. It starts to after its container runs.
async fn wait_until_forwarded(address: SocketAddr) -> io::Result<()> {
    let listening = async {
        loop {
            consume_budget().await;
            if TcpStream::connect(address).await.is_ok() {
                return;
            }
            sleep(FORWARDER_PROBE_INTERVAL).await;
        }
    };
    timeout(FORWARDER_START_BUDGET, listening)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "the forwarder does not listen on {address}; another process may hold that \
                     port on every address"
                ),
            )
        })
}

/// A loopback address of this front's own, outside `127.0.0.0/16`, where every other fixture
/// listens. One pair of draws in sixteen million gives the same one, and the front that listens
/// second then reports that it cannot.
fn fixture_address() -> Ipv4Addr {
    let [.., second, third, fourth] = *uuid::Uuid::now_v7().as_bytes();
    Ipv4Addr::new(127, 1 + second % 254, third, 1 + fourth % 254)
}

fn forwarder_configuration(forwards: &[Forward]) -> String {
    let mut configuration = String::from(
        "worker_processes 1;\nerror_log /dev/stderr warn;\npid /tmp/nginx.pid;\nevents { \
         worker_connections 1024; }\nstream {\n",
    );
    for Forward { from, to } in forwards {
        configuration.push_str(&format!(
            "    server {{ listen {from}; proxy_pass {to}; }}\n"
        ));
    }
    configuration.push_str("}\n");
    configuration
}

/// Serve the metadata server of `machine`.
async fn serve_metadata(listener: TcpListener, machine: String, state: Arc<FrontState>) {
    let mut connections = JoinSet::new();
    loop {
        consume_budget().await;
        nervix_primitives::select! {
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    continue;
                };
                let entry = Entry::Machine(machine.clone());
                connections.spawn(serve_connection(stream, entry, state.clone()));
            }
            Some(finished) = connections.join_next(), if !connections.is_empty() => {
                finished.discarded("a connection ends with its client");
            }
        }
    }
}

/// Serve the three HTTPS services under the `trusted` certificate, or under the `untrusted` one
/// while that is how a service fails.
async fn serve_https(
    listener: TcpListener,
    trusted: StdArc<rustls::ServerConfig>,
    untrusted: StdArc<rustls::ServerConfig>,
    state: Arc<FrontState>,
) {
    let mut connections = JoinSet::new();
    loop {
        consume_budget().await;
        nervix_primitives::select! {
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    continue;
                };
                connections.spawn(serve_secured(
                    stream,
                    StdArc::clone(&trusted),
                    StdArc::clone(&untrusted),
                    state.clone(),
                ));
            }
            Some(finished) = connections.join_next(), if !connections.is_empty() => {
                finished.discarded("a connection ends with its client");
            }
        }
    }
}

/// Carry out the handshake the service a client names answers with now, and serve the connection.
///
/// A client that refuses the certificate leaves during the handshake, as the probe of the
/// forwarder does before it says anything.
async fn serve_secured(
    stream: TcpStream,
    trusted: StdArc<rustls::ServerConfig>,
    untrusted: StdArc<rustls::ServerConfig>,
    state: Arc<FrontState>,
) {
    let hello = LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream);
    let Ok(handshake) = hello.await else {
        return;
    };
    let named = handshake
        .client_hello()
        .server_name()
        .and_then(Service::named);
    let Some(service) = named else {
        state.violation("a client opened a TLS connection to a name that is none of Google's");
        return;
    };
    let fault = state.connection_fault(service).await;
    let configuration = match fault {
        Some(Fault::Untrusted) => untrusted,
        _ => trusted,
    };
    let Ok(stream) = handshake.into_stream(configuration).await else {
        return;
    };
    if fault == Some(Fault::EndsConnection) {
        let text = state.answer_text("Too many requests came over this connection.");
        end_with_text(stream, &text)
            .await
            .discarded("a client may leave before its connection ends");
        return;
    }
    nervix_primitives::select! {
        () = serve_connection(stream, Entry::Https, state.clone()) => {}
        // The client has to open another connection, and meets the fault there.
        () = state.until_connections_break(service) => {}
    }
}

async fn serve_connection<Stream>(stream: Stream, entry: Entry, state: Arc<FrontState>)
where
    Stream: AsyncRead + AsyncWrite + Unpin + 'static,
{
    Builder::new(TokioExecutor::new())
        .serve_connection(
            TokioIo::new(stream),
            service_fn(move |request| {
                let state = state.clone();
                let entry = entry.clone();
                async move { Ok::<_, Infallible>(FrontState::respond(&state, request, entry).await) }
            }),
        )
        .await
        .discarded("a client may leave in the middle of its requests");
}

async fn watch_decoy(listener: TcpListener, state: Arc<FrontState>) {
    loop {
        consume_budget().await;
        if listener.accept().await.is_ok() {
            state.violation(
                "a process followed its environment to a proxy, another metadata server or a \
                 developer's login",
            );
        }
    }
}

/// What the three HTTPS services prove who they are with.
struct FixtureTls {
    /// The authority the scenario's machines trust, as PEM.
    ca_pem: String,
    /// One certificate of that authority for all three services.
    trusted: StdArc<rustls::ServerConfig>,
    /// The same of an authority no machine knows.
    untrusted: StdArc<rustls::ServerConfig>,
}

fn fixture_tls() -> io::Result<FixtureTls> {
    let known = FixtureAuthority::new("Google front fixture CA")?;
    let unknown = FixtureAuthority::new("Google front unknown CA")?;
    Ok(FixtureTls {
        ca_pem: known.certificate.pem(),
        trusted: known.server_configuration()?,
        untrusted: unknown.server_configuration()?,
    })
}

struct FixtureAuthority {
    certificate: rcgen::Certificate,
    key: rcgen::KeyPair,
}

impl FixtureAuthority {
    fn new(name: &str) -> io::Result<Self> {
        let key = rcgen::KeyPair::generate().map_err(certificate_failure)?;
        let mut params =
            rcgen::CertificateParams::new(Vec::<String>::new()).map_err(certificate_failure)?;
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        let certificate = params.self_signed(&key).map_err(certificate_failure)?;
        Ok(Self { certificate, key })
    }

    /// Issue one certificate for the HTTPS services and serve it.
    fn server_configuration(&self) -> io::Result<StdArc<rustls::ServerConfig>> {
        let key = rcgen::KeyPair::generate().map_err(certificate_failure)?;
        let mut names = Vec::new();
        for service in Service::ALL {
            if service.is_https() {
                names.push(service.host().to_owned());
            }
        }
        let leaf = rcgen::CertificateParams::new(names).map_err(certificate_failure)?;
        let certificate = leaf
            .signed_by(&key, &self.certificate, &self.key)
            .map_err(certificate_failure)?;
        let chain = vec![certificate.der().clone()];
        let key = rustls::pki_types::PrivateKeyDer::try_from(key.serialize_der())
            .map_err(|error| io::Error::other(format!("fixture key: {error}")))?;
        let tls_failure = |error: rustls::Error| io::Error::other(format!("fixture TLS: {error}"));
        let mut configuration =
            rustls::ServerConfig::builder_with_provider(nervix_crypto::tls::fips_provider())
                .with_safe_default_protocol_versions()
                .map_err(tls_failure)?
                .with_no_client_auth()
                .with_single_cert(chain, key)
                .map_err(tls_failure)?;
        configuration.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(StdArc::new(configuration))
    }
}

fn certificate_failure(error: rcgen::Error) -> io::Error {
    io::Error::other(format!("fixture certificate: {error}"))
}
