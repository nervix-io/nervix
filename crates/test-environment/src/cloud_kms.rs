//! Outside the layer order: the Cloud KMS a scenario's storage keys reach.
//!
//! - **Owns.** The qualified Cloud KMS emulator's image, and one scenario's own HTTPS front over the
//!   emulator: a certificate authority of its own and the `localhost` certificate it serves, the
//!   bearer tokens it admits and the keys each may use, the faults a scenario asks it to inject,
//!   the translation between the scenario's key names and the emulator's, and of the emulator's
//!   refusals into those Cloud KMS documents; and a metadata server that issues a workload's tokens.
//! - **Depends on.** The generated Cloud KMS client and messages, tonic's server, rustls with the
//!   crypto boundary's provider, rcgen, hyper, and the primitives boundary's sockets, locks, tasks
//!   and clocks.
//! - **Must not know.** Nervix, its storage keys or the command line.
//!
//! The emulator has no TLS, no authentication and in-memory keys only, and it refuses a ciphertext
//! of another key or one it cannot open with other codes than Cloud KMS does. The front supplies
//! what the product needs from the real service without weakening the product: it serves TLS under
//! a fixture certificate authority the provider declares, admits only the tokens a scenario granted,
//! answers each refusal as Cloud KMS documents it, and reports the protection level Cloud KMS
//! reports for a software key. Each front maps the scenario's keys onto key rings of its own on the
//! shared emulator, so scenarios never see each other's keys.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    convert::Infallible,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use googleapis_tonic_google_cloud_kms_v1::google::cloud::kms::v1::{
    CreateCryptoKeyRequest, CreateCryptoKeyVersionRequest, CreateKeyRingRequest, CryptoKey,
    CryptoKeyVersion, CryptoKeyVersionTemplate, DecryptRequest, DecryptResponse, EncryptRequest,
    EncryptResponse, KeyRing, ProtectionLevel, UpdateCryptoKeyPrimaryVersionRequest,
    crypto_key::CryptoKeyPurpose, crypto_key_version::CryptoKeyVersionAlgorithm,
    key_management_service_client::KeyManagementServiceClient,
};
use http_body_util::Full;
use hyper::{
    body::Bytes,
    server::conn::{http1, http2},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use meticulous::OptionExt as _;
use nervix_primitives::{
    net::TcpListener,
    sync::{Arc, StdArc, blocking::Mutex},
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::Instant,
};
use nervix_recovery::Discarded as _;
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};
use tokio_rustls::TlsAcceptor;
use tonic::{
    Code, Request, Response, Status,
    codegen::{BoxFuture, Context, Poll, Service, http},
    server::{NamedService, UnaryService},
    transport::Channel,
};

/// The emulator's image, at the digest the Google Keys epic qualified.
pub(crate) const EMULATOR_IMAGE: &str = "winor30/fake-cloud-kms";
/// The emulator's tag and digest.
pub(crate) const EMULATOR_TAG: &str =
    "v0.0.1@sha256:593b9e805af5fb8c8e302b3eded004aa84ffb2c1b24cc5888fb89dc45b1b5908";
/// The port the emulator serves gRPC on, without TLS.
pub(crate) const EMULATOR_PORT: u16 = 9010;

/// The emulator's request built for the environment's container lifecycle.
pub(crate) fn emulator_image() -> testcontainers::ContainerRequest<GenericImage> {
    GenericImage::new(EMULATOR_IMAGE, EMULATOR_TAG)
        .with_exposed_port(EMULATOR_PORT.tcp())
        .with_wait_for(WaitFor::message_on_either_std(
            "Cloud KMS emulator listening",
        ))
        .with_startup_timeout(crate::STARTUP_TIMEOUT)
}

const SERVICE: &str = "google.cloud.kms.v1.KeyManagementService";
const ENCRYPT_PATH: &str = "/google.cloud.kms.v1.KeyManagementService/Encrypt";
const DECRYPT_PATH: &str = "/google.cloud.kms.v1.KeyManagementService/Decrypt";

/// What Cloud KMS answers a Decrypt it cannot perform with the key named: the ciphertext was not
/// wrapped by it, for this additional data, or it was changed.
const DECRYPTION_FAILED: &str =
    "Decryption failed: verify that 'name' refers to the correct CryptoKey.";

/// A method of the service a fault is injected into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Method {
    Encrypt,
    Decrypt,
}

/// A failure the front injects into one answer, in place of the emulator's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// The service is unavailable: `UNAVAILABLE`.
    Unavailable,
    /// The caller's quota is exhausted: `RESOURCE_EXHAUSTED`.
    QuotaExhausted,
    /// The answer's data is damaged on its way, under the checksum the service sent.
    Damaged,
    /// The service does not confirm the checksums it received.
    Unverified,
    /// The key is an external key, which Cloud KMS reports as `EXTERNAL`.
    ExternalKey,
}

/// What a granted token may do.
#[derive(Debug, Clone)]
struct Grant {
    /// The keys it may use, or every key of the front.
    keys: Option<BTreeSet<String>>,
    /// When it stops being accepted.
    expires: Option<Instant>,
}

/// A scenario's key and the emulator key it is served by.
#[derive(Debug, Clone)]
struct MappedKey {
    emulator: String,
    generation: u32,
}

#[derive(Debug, Default)]
struct FrontInner {
    keys: BTreeMap<String, MappedKey>,
    tokens: BTreeMap<String, Grant>,
    faults: BTreeMap<Method, VecDeque<Fault>>,
    calls: BTreeMap<Method, u64>,
    issued: u64,
}

struct FrontState {
    /// The front's own key ring suffix on the shared emulator.
    tag: String,
    emulator: KeyManagementServiceClient<Channel>,
    inner: Mutex<FrontInner>,
}

/// The parts of a CryptoKey's resource name, as the fixture writes them.
struct KeyParts<'name> {
    project: &'name str,
    location: &'name str,
    key_ring: &'name str,
    crypto_key: &'name str,
}

impl<'name> KeyParts<'name> {
    fn of(name: &'name str) -> std::io::Result<Self> {
        let segments: Vec<&str> = name.split('/').collect();
        let [
            "projects",
            project,
            "locations",
            location,
            "keyRings",
            key_ring,
            "cryptoKeys",
            crypto_key,
        ] = segments.as_slice()
        else {
            return Err(std::io::Error::other(format!(
                "{name} is not a CryptoKey's full resource name"
            )));
        };
        Ok(Self {
            project,
            location,
            key_ring,
            crypto_key,
        })
    }

    fn key_ring_name(&self, tag: &str) -> String {
        format!(
            "projects/{}/locations/{}/keyRings/{}-{tag}",
            self.project, self.location, self.key_ring
        )
    }
}

fn unavailable_emulator(operation: &str) -> impl FnOnce(Status) -> std::io::Error + '_ {
    move |status| {
        std::io::Error::other(format!(
            "the Cloud KMS emulator refused {operation}: {status}"
        ))
    }
}

impl FrontState {
    /// Count one request of `method`, whatever its answer.
    fn record(&self, method: Method) {
        let mut inner = self.inner.lock();
        let calls = inner.calls.entry(method).or_default();
        *calls = calls
            .checked_add(1)
            .assured("a scenario sends a front far fewer than 2^64 requests");
    }

    fn take_fault(&self, method: Method) -> Option<Fault> {
        let mut inner = self.inner.lock();
        inner.faults.get_mut(&method).and_then(VecDeque::pop_front)
    }

    /// The emulator key that serves `key`, once the request's token may use it.
    fn admit<T>(
        &self,
        request: &Request<T>,
        key: &str,
        permission: &str,
    ) -> Result<String, Status> {
        let Some(authorization) = request.metadata().get("authorization") else {
            return Err(Status::unauthenticated(
                "Request is missing required authentication credential.",
            ));
        };
        let token = authorization
            .to_str()
            .ok()
            .and_then(|value| value.strip_prefix("Bearer "));
        let inner = self.inner.lock();
        let Some(grant) = token.and_then(|token| inner.tokens.get(token)) else {
            return Err(Status::unauthenticated(
                "Request had invalid authentication credentials.",
            ));
        };
        if grant
            .expires
            .is_some_and(|expires| Instant::now() >= expires)
        {
            return Err(Status::unauthenticated(
                "Request had invalid authentication credentials.",
            ));
        }
        let allowed = match &grant.keys {
            Some(keys) => keys.contains(key),
            None => true,
        };
        let Some(mapped) = inner.keys.get(key).filter(|_| allowed) else {
            return Err(Status::permission_denied(format!(
                "Permission '{permission}' denied on resource '{key}' (or it may not exist)."
            )));
        };
        Ok(mapped.emulator.clone())
    }

    async fn encrypt(
        &self,
        request: Request<EncryptRequest>,
    ) -> Result<Response<EncryptResponse>, Status> {
        self.record(Method::Encrypt);
        let key = request.get_ref().name.clone();
        let emulator_key = self.admit(&request, &key, "cloudkms.cryptoKeyVersions.useToEncrypt")?;
        let fault = self.take_fault(Method::Encrypt);
        match fault {
            Some(Fault::Unavailable) => {
                return Err(Status::unavailable("The service is currently unavailable."));
            }
            Some(Fault::QuotaExhausted) => {
                return Err(Status::resource_exhausted(
                    "Quota exceeded for quota metric 'Cryptographic requests'.",
                ));
            }
            _ => {}
        }
        let mut forwarded = request.into_inner();
        forwarded.name = emulator_key.clone();
        let mut answer = self.emulator.clone().encrypt(forwarded).await?.into_inner();
        let Some(version) = answer.name.strip_prefix(&emulator_key) else {
            return Err(Status::internal(
                "the emulator answered with another key's version",
            ));
        };
        answer.name = format!("{key}{version}");
        answer.protection_level = i32::from(ProtectionLevel::Software);
        match fault {
            Some(Fault::Damaged) => {
                if let Some(byte) = answer.ciphertext.last_mut() {
                    *byte ^= 0x01;
                }
            }
            Some(Fault::Unverified) => answer.verified_plaintext_crc32c = false,
            Some(Fault::ExternalKey) => {
                answer.protection_level = i32::from(ProtectionLevel::External)
            }
            Some(Fault::Unavailable | Fault::QuotaExhausted) | None => {}
        }
        Ok(Response::new(answer))
    }

    async fn decrypt(
        &self,
        request: Request<DecryptRequest>,
    ) -> Result<Response<DecryptResponse>, Status> {
        self.record(Method::Decrypt);
        let key = request.get_ref().name.clone();
        let emulator_key = self.admit(&request, &key, "cloudkms.cryptoKeyVersions.useToDecrypt")?;
        let fault = self.take_fault(Method::Decrypt);
        match fault {
            Some(Fault::Unavailable) => {
                return Err(Status::unavailable("The service is currently unavailable."));
            }
            Some(Fault::QuotaExhausted) => {
                return Err(Status::resource_exhausted(
                    "Quota exceeded for quota metric 'Cryptographic requests'.",
                ));
            }
            _ => {}
        }
        let mut forwarded = request.into_inner();
        forwarded.name = emulator_key;
        let mut answer = match self.emulator.clone().decrypt(forwarded).await {
            Ok(answer) => answer.into_inner(),
            // The emulator answers a ciphertext of another key FAILED_PRECONDITION and one it cannot
            // open INTERNAL; Cloud KMS answers both INVALID_ARGUMENT.
            Err(status)
                if matches!(
                    status.code(),
                    Code::InvalidArgument | Code::FailedPrecondition | Code::Internal
                ) =>
            {
                return Err(Status::invalid_argument(DECRYPTION_FAILED));
            }
            Err(status) => return Err(status),
        };
        answer.protection_level = i32::from(ProtectionLevel::Software);
        if fault == Some(Fault::Damaged)
            && let Some(byte) = answer.plaintext.first_mut()
        {
            *byte ^= 0x01;
        }
        Ok(Response::new(answer))
    }
}

/// The front's gRPC service: Encrypt and Decrypt, and nothing else.
#[derive(Clone)]
struct FrontService(Arc<FrontState>);

impl NamedService for FrontService {
    const NAME: &'static str = SERVICE;
}

struct EncryptMethod(Arc<FrontState>);

impl UnaryService<EncryptRequest> for EncryptMethod {
    type Response = EncryptResponse;
    type Future = BoxFuture<Response<EncryptResponse>, Status>;

    fn call(&mut self, request: Request<EncryptRequest>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move { state.encrypt(request).await })
    }
}

struct DecryptMethod(Arc<FrontState>);

impl UnaryService<DecryptRequest> for DecryptMethod {
    type Response = DecryptResponse;
    type Future = BoxFuture<Response<DecryptResponse>, Status>;

    fn call(&mut self, request: Request<DecryptRequest>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move { state.decrypt(request).await })
    }
}

impl Service<http::Request<tonic::body::Body>> for FrontService {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let state = self.0.clone();
        match request.uri().path() {
            ENCRYPT_PATH => Box::pin(async move {
                let codec = tonic_prost::ProstCodec::<EncryptResponse, EncryptRequest>::default();
                let mut grpc = tonic::server::Grpc::new(codec);
                Ok(grpc.unary(EncryptMethod(state), request).await)
            }),
            DECRYPT_PATH => Box::pin(async move {
                let codec = tonic_prost::ProstCodec::<DecryptResponse, DecryptRequest>::default();
                let mut grpc = tonic::server::Grpc::new(codec);
                Ok(grpc.unary(DecryptMethod(state), request).await)
            }),
            _ => Box::pin(async move {
                Ok(Status::unimplemented("the front serves Encrypt and Decrypt").into_http())
            }),
        }
    }
}

/// A scenario's own HTTPS front over the shared Cloud KMS emulator.
pub struct CloudKmsFront {
    address: SocketAddr,
    ca_pem: String,
    state: Arc<FrontState>,
    _server: AbortOnDropHandle<()>,
}

impl CloudKmsFront {
    /// Start a front over the emulator at `emulator`, an `http` origin.
    pub async fn start(emulator: &str) -> std::io::Result<Self> {
        let channel = Channel::from_shared(emulator.to_owned())
            .map_err(|error| {
                std::io::Error::other(format!("{emulator} is not an endpoint: {error}"))
            })?
            .connect()
            .await
            .map_err(|error| {
                std::io::Error::other(format!("the Cloud KMS emulator is unreachable: {error}"))
            })?;
        let state = Arc::new(FrontState {
            tag: uuid::Uuid::now_v7().simple().to_string(),
            emulator: KeyManagementServiceClient::new(channel),
            inner: Mutex::new(FrontInner::default()),
        });
        let (ca_pem, tls) = fixture_tls()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let acceptor = TlsAcceptor::from(tls);
        let service = FrontService(state.clone());
        // The listener comes from the execution primitives, so this fixture also compiles in a
        // Turmoil build, whose simulated sockets tonic's own listener types cannot take; Rustls
        // and hyper serve each connection over whichever stream the build selected.
        let server = spawn(async move {
            loop {
                consume_budget().await;
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                spawn(serve_connection(acceptor.clone(), stream, service.clone()));
            }
        });
        Ok(Self {
            address,
            ca_pem,
            state,
            _server: AbortOnDropHandle::new(server),
        })
    }

    /// The front's endpoint, as a provider declares it.
    #[must_use]
    pub fn endpoint(&self) -> String {
        format!("https://localhost:{}", self.address.port())
    }

    /// The PEM of the certificate authority the front's certificate chains to.
    #[must_use]
    pub fn ca_pem(&self) -> &str {
        &self.ca_pem
    }

    /// Create `key`, a CryptoKey's full resource name, as a fresh key on the emulator.
    pub async fn create_key(&self, key: &str) -> std::io::Result<()> {
        let generation = match self.state.inner.lock().keys.get(key) {
            Some(mapped) => mapped
                .generation
                .checked_add(1)
                .assured("a scenario replaces one key far fewer than 2^64 times"),
            None => 1,
        };
        let parts = KeyParts::of(key)?;
        let key_ring = parts.key_ring_name(&self.state.tag);
        let mut emulator = self.state.emulator.clone();
        let created_ring = emulator
            .create_key_ring(CreateKeyRingRequest {
                parent: format!("projects/{}/locations/{}", parts.project, parts.location),
                key_ring_id: format!("{}-{}", parts.key_ring, self.state.tag),
                key_ring: Some(KeyRing::default()),
            })
            .await;
        match created_ring {
            Ok(_) => {}
            Err(status) if status.code() == Code::AlreadyExists => {}
            Err(status) => return Err(unavailable_emulator("a key ring")(status)),
        }
        let crypto_key_id = format!("{}-{generation}", parts.crypto_key);
        let created = emulator
            .create_crypto_key(CreateCryptoKeyRequest {
                parent: key_ring.clone(),
                crypto_key_id,
                crypto_key: Some(CryptoKey {
                    purpose: i32::from(CryptoKeyPurpose::EncryptDecrypt),
                    version_template: Some(CryptoKeyVersionTemplate {
                        protection_level: i32::from(ProtectionLevel::Software),
                        algorithm: i32::from(CryptoKeyVersionAlgorithm::GoogleSymmetricEncryption),
                    }),
                    ..CryptoKey::default()
                }),
                skip_initial_version_creation: false,
            })
            .await
            .map_err(unavailable_emulator("a CryptoKey"))?
            .into_inner();
        self.state.inner.lock().keys.insert(
            key.to_owned(),
            MappedKey {
                emulator: created.name,
                generation,
            },
        );
        Ok(())
    }

    /// Serve `key` by a fresh key with other material, as if another key had taken its name.
    pub async fn replace_key(&self, key: &str) -> std::io::Result<()> {
        self.create_key(key).await
    }

    /// Give `key` a new version and make it the primary one, returning the version's identifier.
    pub async fn rotate_key(&self, key: &str) -> std::io::Result<String> {
        let emulator_key = match self.state.inner.lock().keys.get(key) {
            Some(mapped) => mapped.emulator.clone(),
            None => return Err(std::io::Error::other(format!("{key} was never created"))),
        };
        let mut emulator = self.state.emulator.clone();
        let version = emulator
            .create_crypto_key_version(CreateCryptoKeyVersionRequest {
                parent: emulator_key.clone(),
                crypto_key_version: Some(CryptoKeyVersion::default()),
            })
            .await
            .map_err(unavailable_emulator("a CryptoKeyVersion"))?
            .into_inner();
        let id = version
            .name
            .rsplit('/')
            .next()
            .verified("rsplit yields at least one segment")
            .to_owned();
        emulator
            .update_crypto_key_primary_version(UpdateCryptoKeyPrimaryVersionRequest {
                name: emulator_key,
                crypto_key_version_id: id.clone(),
            })
            .await
            .map_err(unavailable_emulator("a primary version"))?;
        Ok(id)
    }

    /// Admit `token` for `keys`, or for every key when it names none, until `lifetime` passes.
    pub fn grant(&self, token: &str, keys: Option<&[&str]>, lifetime: Option<Duration>) {
        let grant = Grant {
            keys: keys.map(|keys| keys.iter().map(|key| (*key).to_owned()).collect()),
            expires: lifetime.and_then(|lifetime| Instant::now().checked_add(lifetime)),
        };
        self.state
            .inner
            .lock()
            .tokens
            .insert(token.to_owned(), grant);
    }

    /// Stop admitting `token`.
    pub fn revoke(&self, token: &str) {
        self.state.inner.lock().tokens.remove(token);
    }

    /// Answer the next `count` requests of `method` with `fault`.
    pub fn inject(&self, method: Method, fault: Fault, count: usize) {
        let mut inner = self.state.inner.lock();
        let queue = inner.faults.entry(method).or_default();
        for _ in 0..count {
            queue.push_back(fault);
        }
    }

    /// How many requests of `method` the front received.
    #[must_use]
    pub fn calls(&self, method: Method) -> u64 {
        self.state
            .inner
            .lock()
            .calls
            .get(&method)
            .copied()
            .unwrap_or_default()
    }

    /// A new token the front admits for every key, as a metadata server issues one.
    fn issue(&self, lifetime: Duration) -> String {
        let token = {
            let mut inner = self.state.inner.lock();
            inner.issued = inner
                .issued
                .checked_add(1)
                .assured("a scenario's metadata server issues far fewer than 2^64 tokens");
            format!("ya29.metadata-{}-{}", self.state.tag, inner.issued)
        };
        self.grant(&token, None, Some(lifetime));
        token
    }
}

/// Serve one client of the front: its TLS handshake, then gRPC over HTTP/2 until it leaves.
async fn serve_connection(
    acceptor: TlsAcceptor,
    stream: nervix_primitives::net::TcpStream,
    service: FrontService,
) {
    let Ok(stream) = acceptor.accept(stream).await else {
        // A client that fails its handshake simply leaves; the front serves the next one.
        return;
    };
    let connection = http2::Builder::new(TokioExecutor::new()).serve_connection(
        TokioIo::new(stream),
        service_fn(move |request: http::Request<hyper::body::Incoming>| {
            let mut service = service.clone();
            service.call(request.map(tonic::body::Body::new))
        }),
    );
    connection
        .await
        .discarded("a client may leave in the middle of its requests");
}

/// A fixture certificate authority and the `localhost` certificate it signs, as the front's TLS
/// configuration and the authority's PEM.
fn fixture_tls() -> std::io::Result<(String, StdArc<rustls::ServerConfig>)> {
    let failure =
        |error: rcgen::Error| std::io::Error::other(format!("fixture certificate: {error}"));
    let ca_key = rcgen::KeyPair::generate().map_err(failure)?;
    let mut ca = rcgen::CertificateParams::new(Vec::<String>::new()).map_err(failure)?;
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(rcgen::DnType::CommonName, "Cloud KMS front fixture CA");
    let ca_certificate = ca.self_signed(&ca_key).map_err(failure)?;
    let leaf_key = rcgen::KeyPair::generate().map_err(failure)?;
    let mut leaf = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).map_err(failure)?;
    leaf.subject_alt_names
        .push(rcgen::SanType::IpAddress(Ipv4Addr::LOCALHOST.into()));
    let leaf_certificate = leaf
        .signed_by(&leaf_key, &ca_certificate, &ca_key)
        .map_err(failure)?;
    let chain = vec![leaf_certificate.der().clone()];
    let key = rustls::pki_types::PrivateKeyDer::try_from(leaf_key.serialize_der())
        .map_err(|error| std::io::Error::other(format!("fixture key: {error}")))?;
    let mut config =
        rustls::ServerConfig::builder_with_provider(nervix_crypto::tls::fips_provider())
            .with_safe_default_protocol_versions()
            .map_err(|error| std::io::Error::other(format!("fixture TLS: {error}")))?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|error| std::io::Error::other(format!("fixture TLS: {error}")))?;
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok((ca_certificate.pem(), StdArc::new(config)))
}

/// A metadata server that issues a workload's short-lived tokens, which its front admits.
pub struct MetadataServer {
    address: SocketAddr,
    issued: Arc<Mutex<u64>>,
    _server: AbortOnDropHandle<()>,
}

impl MetadataServer {
    /// Start a metadata server whose tokens `front` admits for every key until `lifetime` passes.
    pub async fn start(front: StdArc<CloudKmsFront>, lifetime: Duration) -> std::io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let issued = Arc::new(Mutex::new(0_u64));
        let counter = issued.clone();
        let server = spawn(async move {
            loop {
                consume_budget().await;
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let front = front.clone();
                let counter = counter.clone();
                let connection = http1::Builder::new().serve_connection(
                    TokioIo::new(stream),
                    service_fn(move |request: http::Request<hyper::body::Incoming>| {
                        let front = front.clone();
                        let counter = counter.clone();
                        async move {
                            Ok::<_, Infallible>(token_answer(&front, &counter, &request, lifetime))
                        }
                    }),
                );
                spawn(async move {
                    connection
                        .await
                        .discarded("a metadata client may leave in the middle of its request");
                });
            }
        });
        Ok(Self {
            address,
            issued,
            _server: AbortOnDropHandle::new(server),
        })
    }

    /// The server's origin, as a provider's metadata credentials declare it.
    #[must_use]
    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.address.port())
    }

    /// How many tokens the server issued.
    #[must_use]
    pub fn issued(&self) -> u64 {
        *self.issued.lock()
    }
}

fn token_answer(
    front: &CloudKmsFront,
    issued: &Mutex<u64>,
    request: &http::Request<hyper::body::Incoming>,
    lifetime: Duration,
) -> http::Response<Full<Bytes>> {
    let flavored = request
        .headers()
        .get("metadata-flavor")
        .is_some_and(|value| value == "Google");
    let path = request.uri().path();
    if !flavored || path != "/computeMetadata/v1/instance/service-accounts/default/token" {
        let mut refusal = http::Response::new(Full::new(Bytes::from_static(b"not found")));
        *refusal.status_mut() = http::StatusCode::NOT_FOUND;
        return refusal;
    }
    let token = front.issue(lifetime);
    let mut count = issued.lock();
    *count = count
        .checked_add(1)
        .assured("a scenario's metadata server issues far fewer than 2^64 tokens");
    drop(count);
    let body = serde_json::json!({
        "access_token": token,
        "expires_in": lifetime.as_secs(),
        "token_type": "Bearer",
    });
    let mut answer = http::Response::new(Full::new(Bytes::from(body.to_string())));
    answer.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    answer
}
