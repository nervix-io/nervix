//! The certificates every listener and the interconnect present, and when they are reloaded.
//!
//! Layer: edges.
//!
//! - **Owns.** Reading TLS material from disk, the per-vhost SNI resolver every node's HTTPS
//!   listener presents, and the reloads that pick up a rotated certificate without a restart.
//! - **Depends on.** The resource store for vhost material and the admitted runtime state for the
//!   vhosts.
//! - **Must not know.** What travels over a connection once it is established.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    time::Duration,
};

/// Non-security BLAKE3: detects operator-owned TLS file changes; rustls authenticates peers.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{
    HandlerRegistrationError, HttpsListenerInstallation, HttpsListenerInstallationRequest,
    HttpsListenerInstallationResponse, TlsConfigBundle, Transport, TransportClock,
    TransportIdentity,
};
#[cfg(not(feature = "testing"))]
use nervix_models::ClusterNodeName;
use nervix_models::{ClusterSchedule, DomainName, ResourceId, ResourceName, VhostName};
use nervix_primitives::{
    sync::{Arc, CancellationToken, Mutex as AsyncMutex, StdArc, blocking::RwLock},
    time::interval,
};
use rustls::{
    RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::ResolvesServerCertUsingSni,
    sign::CertifiedKey,
};
use rustls_pki_types::pem::{Error as PemError, PemObject};
use thiserror::Error;
use tonic::transport::ServerTlsConfig;
use tracing::{info, warn};

use super::AppError;
use crate::{
    ConfiguredFaultInjection, cluster::ClusterHandle, registry::DomainActivationPlan,
    resource::ResourceStore,
};

#[derive(Clone)]
pub(in crate::application) struct InterconnectTlsPaths {
    pub(in crate::application) ca: PathBuf,
    pub(in crate::application) certificate: PathBuf,
    pub(in crate::application) private_key: PathBuf,
}

pub(in crate::application) struct InterconnectTlsMaterial {
    ca: Vec<u8>,
    certificate: Vec<u8>,
    private_key: Vec<u8>,
}

impl InterconnectTlsPaths {
    pub(in crate::application) async fn read(&self) -> io::Result<InterconnectTlsMaterial> {
        async fn read_material(path: &Path) -> io::Result<Vec<u8>> {
            #[cfg(not(feature = "turmoil"))]
            {
                tokio::fs::read(path).await
            }
            #[cfg(feature = "turmoil")]
            {
                std::fs::read(path)
            }
        }
        let ca = read_material(&self.ca).await?;
        let certificate = read_material(&self.certificate).await?;
        let private_key = read_material(&self.private_key).await?;
        Ok(InterconnectTlsMaterial {
            ca,
            certificate,
            private_key,
        })
    }
}

impl InterconnectTlsMaterial {
    /// Non-security BLAKE3: detects TLS material changes, not certificate validity or peer identity.
    pub(in crate::application) fn fingerprint(&self) -> blake3::Hash {
        let mut hasher = Hasher::new();
        hasher.update(b"interconnect-ca\0");
        hasher.update(&self.ca);
        hasher.update(b"interconnect-certificate\0");
        hasher.update(&self.certificate);
        hasher.update(b"interconnect-private-key\0");
        hasher.update(&self.private_key);
        hasher.finalize()
    }

    /// The candidate these exact bytes form for the node `identity` names, refused unless it can
    /// serve as that node's credentials now. Startup and every replacement build their candidate
    /// here, so both accept and refuse the same material.
    pub(in crate::application) fn tls_bundle(
        &self,
        identity: &TransportIdentity,
    ) -> Result<TlsConfigBundle, Report<nervix_interconnect::TlsConfigError>> {
        let candidate = TlsConfigBundle::from_pem(
            &self.ca,
            &self.certificate,
            &self.private_key,
            TransportClock::system(),
        )?;
        candidate.validate_local(identity)?;
        Ok(candidate)
    }
}

/// Non-security BLAKE3: compares file-change fingerprints; rustls validates the material.
pub(in crate::application) async fn reload_interconnect_tls(
    transport: Transport,
    cluster: Arc<ClusterHandle>,
    identity: TransportIdentity,
    paths: InterconnectTlsPaths,
    initial_fingerprint: blake3::Hash,
    shutdown: CancellationToken,
    reload_interval: Duration,
) {
    let mut applied_fingerprint = initial_fingerprint;
    let mut pending_fingerprint = None;
    let mut reported_failure = None;
    let mut ticker = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-reads and hashes the three interconnect TLS files each second to find replacements. https://app.clickup.com/t/86bd9gvm9", interval(reload_interval));
    ticker.set_missed_tick_behavior(nervix_primitives::time::MissedTickBehavior::Skip);

    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            _ = ticker.tick() => {}
        }

        let material = match paths.read().await {
            Ok(material) => material,
            Err(error) => {
                let failure = error.to_string();
                if reported_failure.as_ref() != Some(&failure) {
                    warn!(error = %error, "failed to read replacement interconnect TLS files");
                    reported_failure = Some(failure);
                }
                pending_fingerprint = None;
                continue;
            }
        };
        let fingerprint = material.fingerprint();
        if fingerprint == applied_fingerprint {
            pending_fingerprint = None;
            reported_failure = None;
            continue;
        }
        if pending_fingerprint != Some(fingerprint) {
            pending_fingerprint = Some(fingerprint);
            reported_failure = None;
            continue;
        }

        let replacement = match material.tls_bundle(&identity) {
            Ok(replacement) => replacement,
            Err(error) => {
                let failure = error.to_string();
                if reported_failure.as_ref() != Some(&failure) {
                    warn!(error = %format_args!("{error:#}"), "replacement interconnect TLS files are invalid");
                    reported_failure = Some(failure);
                }
                continue;
            }
        };
        let previous_trust_root = transport.local_prerequisites().trust_root;
        if let Err(error) = transport.replace_tls(replacement).await {
            let failure = error.to_string();
            if reported_failure.as_ref() != Some(&failure) {
                warn!(error = %format_args!("{error:#}"), "failed to replace interconnect TLS credentials");
                reported_failure = Some(failure);
            }
            continue;
        }
        // Peers judge this node by the record its gossip publishes and its handshakes carry, so a
        // reload that changed the trust root republishes the record the handshakes now carry.
        let prerequisites = transport.local_prerequisites();
        if prerequisites.trust_root != previous_trust_root {
            cluster.publish_local_prerequisites(&prerequisites).await;
            info!(
                trust_root = %prerequisites.trust_root,
                "published the trust root of the reloaded interconnect credentials"
            );
        }

        applied_fingerprint = fingerprint;
        pending_fingerprint = None;
        reported_failure = None;
        info!("reloaded interconnect TLS credentials");
    }
}

const VHOST_TLS_CERT_PATH: &str = "tls.crt";

const VHOST_TLS_KEY_PATH: &str = "tls.key";

const VHOST_TLS_CA_PATH: &str = "ca.crt";

/// Why a file a model reads from a resource version cannot be opened.
#[derive(Debug, Error)]
pub(in crate::application) enum ResourceFileError {
    #[error("{label} file does not exist")]
    Missing {
        label: &'static str,
        source: io::Error,
    },
    #[error("{label} path is not a file")]
    NotAFile { label: &'static str },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(in crate::application) enum TlsFileKind {
    #[strum(serialize = "TLS certificate")]
    Certificate,
    #[strum(serialize = "TLS private key")]
    PrivateKey,
    #[strum(serialize = "TLS CA certificate")]
    CaCertificate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(in crate::application) enum TlsPemFailure {
    #[error("missing section end marker")]
    MissingSectionEnd,
    #[error("invalid section start")]
    IllegalSectionStart,
    #[error("invalid base64")]
    Base64Decode,
    #[error("I/O error: {0:?}")]
    Io(io::ErrorKind),
    #[error("section exceeds size limit")]
    SectionTooLarge,
    #[error("unclassified PEM failure")]
    Unclassified,
}

/// Why TLS material read from disk cannot be presented.
#[derive(Debug, Error)]
pub(in crate::application) enum TlsMaterialError {
    #[error("failed to read {file} file")]
    ReadFile { file: TlsFileKind },
    #[error("the {file} path cannot be resolved inside the resource")]
    ResolvePath { file: TlsFileKind },
    #[error("a required TLS file is unavailable")]
    Unavailable,
    #[error("no certificates found in {file}")]
    NoCertificates { file: TlsFileKind },
    #[error("no PEM items found in {file}")]
    NoPemItems { file: TlsFileKind },
    #[error("failed to read {file} PEM file: {kind}")]
    Pem {
        file: TlsFileKind,
        kind: TlsPemFailure,
    },
    #[error("TLS CA certificate is unusable")]
    CaCertificate { source: rustls::Error },
    #[error("the certificate chain and private key do not form a usable key")]
    CertifiedKey { source: rustls::Error },
    #[error("the rustls crypto provider is not installed")]
    CryptoProvider,
    #[error("the TLS algorithm policy is unusable")]
    Algorithms { source: rustls::Error },
}

impl TlsMaterialError {
    /// Keep a file without PEM items apart from a malformed one.
    fn pem(file: TlsFileKind, source: PemError) -> Report<Self> {
        let kind = match source {
            PemError::NoItemsFound => return Report::new(Self::NoPemItems { file }),
            PemError::MissingSectionEnd { .. } => TlsPemFailure::MissingSectionEnd,
            PemError::IllegalSectionStart { .. } => TlsPemFailure::IllegalSectionStart,
            PemError::Base64Decode(_) => TlsPemFailure::Base64Decode,
            PemError::Io(error) => TlsPemFailure::Io(error.kind()),
            PemError::SectionTooLarge => TlsPemFailure::SectionTooLarge,
            _ => TlsPemFailure::Unclassified,
        };
        Report::new(Self::Pem { file, kind })
    }
}

/// Why this node's HTTPS listener could not present the TLS VHOSTs of a runtime state.
#[derive(Debug, Error)]
pub(in crate::application) enum HttpsListenerError {
    #[error("failed to plan HTTPS listener VHOSTs for domain '{domain}'")]
    ActivationPlan { domain: DomainName },
    #[error(
        "failed to load TLS resource '{resource}@{version}' for VHOST '{vhost}' in domain \
         '{domain}'"
    )]
    LoadTlsResource {
        domain: DomainName,
        vhost: VhostName,
        resource: ResourceName,
        version: u64,
    },
    #[error("failed to present TLS hostname '{hostname}' for VHOST '{vhost}' in domain '{domain}'")]
    Hostname {
        domain: DomainName,
        vhost: VhostName,
        hostname: String,
        source: rustls::Error,
    },
    #[error("the fault injector failed the HTTPS listener installation")]
    FaultInjected,
    #[error("failed to configure HTTPS listener algorithms")]
    Algorithms,
}

pub(in crate::application) fn load_web_console_tls_server_config(
    cert_path: &Path,
    key_path: &Path,
    policy: &nervix_tls::OutwardTlsPolicy,
) -> Result<StdArc<ServerConfig>, Report<AppError>> {
    nervix_crypto::tls::install_default_provider();
    let cert_chain = load_certificates_from_pem_file(cert_path, TlsFileKind::Certificate)
        .change_context(AppError::LoadWebConsoleTls)?;
    let private_key =
        load_private_key_from_pem_file(key_path).change_context(AppError::LoadWebConsoleTls)?;
    let config = ServerConfig::builder_with_provider(policy.provider())
        .with_safe_default_protocol_versions()
        .map_err(|source| Report::new(TlsMaterialError::Algorithms { source }))
        .change_context(AppError::LoadWebConsoleTls)?
        .with_no_client_auth()
        .with_single_cert(cert_chain, private_key)
        .map_err(|error| {
            Report::new(AppError::LoadWebConsoleTls).attach_printable(error.to_string())
        })?;
    Ok(StdArc::new(policy.server_config(config)))
}

pub(in crate::application) async fn load_grpc_tls_server_config(
    cert_path: &Path,
    key_path: &Path,
    policy: &nervix_tls::OutwardTlsPolicy,
) -> Result<ServerTlsConfig, Report<AppError>> {
    nervix_crypto::tls::install_default_provider();
    let cert_pem = tokio::fs::read(cert_path)
        .await
        .change_context(TlsMaterialError::ReadFile {
            file: TlsFileKind::Certificate,
        })
        .attach_printable_lazy(|| format!("certificate path: {}", cert_path.display()))
        .change_context(AppError::LoadGrpcTls)?;
    let key_pem = tokio::fs::read(key_path)
        .await
        .change_context(TlsMaterialError::ReadFile {
            file: TlsFileKind::PrivateKey,
        })
        .attach_printable_lazy(|| format!("private key path: {}", key_path.display()))
        .change_context(AppError::LoadGrpcTls)?;
    // Validate the exact bytes Tonic will retain before startup opens stores or listeners.
    let cert_chain = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| TlsMaterialError::pem(TlsFileKind::Certificate, source))
        .change_context(AppError::LoadGrpcTls)?;
    if cert_chain.is_empty() {
        return Err(Report::new(TlsMaterialError::NoCertificates {
            file: TlsFileKind::Certificate,
        })
        .change_context(AppError::LoadGrpcTls));
    }
    let private_key = PrivateKeyDer::from_pem_slice(&key_pem)
        .map_err(|source| TlsMaterialError::pem(TlsFileKind::PrivateKey, source))
        .change_context(AppError::LoadGrpcTls)?;
    let mut config = ServerConfig::builder_with_provider(policy.provider())
        .with_safe_default_protocol_versions()
        .map_err(|source| Report::new(TlsMaterialError::Algorithms { source }))
        .change_context(AppError::LoadGrpcTls)?
        .with_no_client_auth()
        .with_single_cert(cert_chain, private_key)
        .map_err(|source| Report::new(TlsMaterialError::CertifiedKey { source }))
        .change_context(AppError::LoadGrpcTls)?;
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(ServerTlsConfig::new().rustls_server_config(StdArc::new(policy.server_config(config))))
}

/// Loads the certificate a TLS VHOST presents from one version of its bundle, after proving the
/// bundle's CA certificate parses too.
pub(in crate::application) async fn load_vhost_tls_materials(
    resource_store: &ResourceStore,
    id: &ResourceId,
) -> Result<CertifiedKey, Report<TlsMaterialError>> {
    let cert_path = resource_store
        .resolve_content_path(id, VHOST_TLS_CERT_PATH)
        .change_context(TlsMaterialError::ResolvePath {
            file: TlsFileKind::Certificate,
        })?;
    let key_path = resource_store
        .resolve_content_path(id, VHOST_TLS_KEY_PATH)
        .change_context(TlsMaterialError::ResolvePath {
            file: TlsFileKind::PrivateKey,
        })?;
    let ca_path = resource_store
        .resolve_content_path(id, VHOST_TLS_CA_PATH)
        .change_context(TlsMaterialError::ResolvePath {
            file: TlsFileKind::CaCertificate,
        })?;

    ensure_file_exists(&cert_path, "tls certificate")
        .await
        .change_context(TlsMaterialError::Unavailable)?;
    ensure_file_exists(&key_path, "tls private key")
        .await
        .change_context(TlsMaterialError::Unavailable)?;
    ensure_file_exists(&ca_path, "tls CA certificate")
        .await
        .change_context(TlsMaterialError::Unavailable)?;

    load_root_store_from_pem_file(&ca_path)?;
    let cert_chain = load_certificates_from_pem_file(&cert_path, TlsFileKind::Certificate)?;
    let private_key = load_private_key_from_pem_file(&key_path)?;
    certified_key(cert_chain, private_key)
}

fn certified_key(
    cert_chain: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
) -> Result<CertifiedKey, Report<TlsMaterialError>> {
    let Some(provider) = rustls::crypto::CryptoProvider::get_default() else {
        return Err(Report::new(TlsMaterialError::CryptoProvider));
    };
    CertifiedKey::from_der(cert_chain, private_key, provider)
        .map_err(|source| Report::new(TlsMaterialError::CertifiedKey { source }))
}

pub(in crate::application) async fn ensure_file_exists(
    path: &Path,
    label: &'static str,
) -> Result<(), Report<ResourceFileError>> {
    let metadata = tokio::fs::metadata(path)
        .await
        .map_err(|source| Report::new(ResourceFileError::Missing { label, source }))?;
    if metadata.is_file() {
        Ok(())
    } else {
        Err(Report::new(ResourceFileError::NotAFile { label }))
    }
}

fn load_root_store_from_pem_file(path: &Path) -> Result<RootCertStore, Report<TlsMaterialError>> {
    let certs = load_certificates_from_pem_file(path, TlsFileKind::CaCertificate)?;
    let mut roots = RootCertStore::empty();
    for cert in certs {
        roots
            .add(cert)
            .map_err(|source| Report::new(TlsMaterialError::CaCertificate { source }))?;
    }
    Ok(roots)
}

fn load_certificates_from_pem_file(
    path: &Path,
    file: TlsFileKind,
) -> Result<Vec<CertificateDer<'static>>, Report<TlsMaterialError>> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|source| TlsMaterialError::pem(file, source))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| TlsMaterialError::pem(file, source))?;
    if certs.is_empty() {
        return Err(Report::new(TlsMaterialError::NoCertificates { file }));
    }
    Ok(certs)
}

fn load_private_key_from_pem_file(
    path: &Path,
) -> Result<PrivateKeyDer<'static>, Report<TlsMaterialError>> {
    PrivateKeyDer::from_pem_file(path)
        .map_err(|source| TlsMaterialError::pem(TlsFileKind::PrivateKey, source))
}

/// Which VHOST of which domain a listener entry presents.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ListenerVhostKey {
    domain: DomainName,
    vhost: VhostName,
}

/// What the HTTPS listener presents for one TLS VHOST.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListenerVhost {
    hostnames: Vec<String>,
    resource: ResourceId,
}

/// The TLS VHOSTs of every domain in one runtime state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ListenerVhosts {
    vhosts: BTreeMap<ListenerVhostKey, ListenerVhost>,
}

impl ListenerVhosts {
    /// Every TLS VHOST the schedule defines. A stopped domain keeps its schedule, so the listener
    /// presents its VHOSTs too.
    fn from_schedule(schedule: &ClusterSchedule) -> Result<Self, Report<HttpsListenerError>> {
        let mut vhosts = BTreeMap::new();
        for (domain, scheduled) in &schedule.domains {
            let nodes = &scheduled.schedule.nodes;
            let plan = DomainActivationPlan::from_scheduled_nodes(domain, nodes)
                .change_context_lazy(|| HttpsListenerError::ActivationPlan {
                    domain: domain.clone(),
                })?;
            for vhost in plan.vhosts.values() {
                let Some(resource) = vhost.tls.as_ref() else {
                    continue;
                };
                let key = ListenerVhostKey {
                    domain: domain.clone(),
                    vhost: vhost.name.clone(),
                };
                let presented = ListenerVhost {
                    hostnames: vhost.hostnames.clone(),
                    resource: resource.clone(),
                };
                vhosts.insert(key, presented);
            }
        }
        Ok(Self { vhosts })
    }

    /// The server configuration presenting these VHOSTs, absent when there is none to present.
    async fn server_config(
        &self,
        resource_store: &ResourceStore,
        policy: &nervix_tls::OutwardTlsPolicy,
    ) -> Result<Option<StdArc<ServerConfig>>, Report<HttpsListenerError>> {
        if self.vhosts.is_empty() {
            return Ok(None);
        }
        nervix_crypto::tls::install_default_provider();
        let mut resolver = ResolvesServerCertUsingSni::new();
        for (key, presented) in &self.vhosts {
            nervix_primitives::task::consume_budget().await;
            let certified_key = load_vhost_tls_materials(resource_store, &presented.resource)
                .await
                .change_context_lazy(|| HttpsListenerError::LoadTlsResource {
                    domain: key.domain.clone(),
                    vhost: key.vhost.clone(),
                    resource: presented.resource.identifier.clone(),
                    version: presented.resource.version,
                })?;
            for hostname in &presented.hostnames {
                resolver
                    .add(hostname, certified_key.clone())
                    .map_err(|source| {
                        Report::new(HttpsListenerError::Hostname {
                            domain: key.domain.clone(),
                            vhost: key.vhost.clone(),
                            hostname: hostname.clone(),
                            source,
                        })
                    })?;
            }
        }
        let config = ServerConfig::builder_with_provider(policy.provider())
            .with_safe_default_protocol_versions()
            .map_err(|source| Report::new(TlsMaterialError::Algorithms { source }))
            .change_context(HttpsListenerError::Algorithms)?
            .with_no_client_auth()
            .with_cert_resolver(StdArc::new(resolver));
        Ok(Some(StdArc::new(policy.server_config(config))))
    }
}

#[cfg(not(feature = "testing"))]
impl ConfiguredFaultInjection {
    /// A build without the test harness arms no listener failure.
    fn take_armed_https_listener_installation_failure(&self, _node_id: &ClusterNodeName) -> bool {
        false
    }
}

/// What the HTTPS listener presents and how its latest installation ended.
struct ListenerInstallation {
    /// The TLS VHOSTs the current server configuration presents.
    presented: ListenerVhosts,
    /// The latest installation attempt; `Pending` before this process attempted one.
    latest: HttpsListenerInstallation,
}

/// The certificates this node's HTTPS listener presents.
///
/// Every node installs them from the TLS VHOSTs of the runtime state it applies, so all listeners
/// present the certificates of the same revision. Established connections keep the session they
/// negotiated; only new handshakes see an installation. A failed installation leaves the
/// certificates already presented in place and is reported for the revision that asked for it.
#[derive(Clone)]
pub(in crate::application) struct HttpsListenerCertificates {
    inner: Arc<HttpsListenerCertificatesInner>,
}

struct HttpsListenerCertificatesInner {
    /// Also held by the application startup that opened it.
    resource_store: StdArc<ResourceStore>,
    fault_injection: ConfiguredFaultInjection,
    /// Also held by the application, which starts and shuts it down.
    cluster: Arc<ClusterHandle>,
    outward_tls: nervix_tls::OutwardTlsPolicy,
    /// Read by the HTTPS listener for every connection it accepts.
    #[cfg_attr(
        nervix_lint,
        nervix::state(
            mutable,
            reason = "serialized HTTPS revision installation replaces the handshake configuration"
        )
    )]
    server_config: RwLock<Option<StdArc<ServerConfig>>>,
    /// Serializes installations with the VHOSTs they replace.
    installation: AsyncMutex<ListenerInstallation>,
}

impl HttpsListenerCertificates {
    pub(in crate::application) fn new(
        resource_store: &StdArc<ResourceStore>,
        fault_injection: &ConfiguredFaultInjection,
        cluster: &Arc<ClusterHandle>,
        outward_tls: nervix_tls::OutwardTlsPolicy,
    ) -> Self {
        Self {
            inner: Arc::new(HttpsListenerCertificatesInner {
                resource_store: resource_store.clone(),
                fault_injection: fault_injection.clone(),
                cluster: cluster.clone(),
                outward_tls,
                server_config: RwLock::new(None),
                installation: AsyncMutex::new(ListenerInstallation {
                    presented: ListenerVhosts::default(),
                    latest: HttpsListenerInstallation::Pending,
                }),
            }),
        }
    }

    /// The configuration a newly accepted connection handshakes with, absent while no TLS VHOST is
    /// presented.
    pub(in crate::application) fn server_config(&self) -> Option<StdArc<ServerConfig>> {
        self.inner.server_config.read().clone()
    }

    /// Presents the TLS VHOSTs of the runtime state at `revision`. An unchanged set of VHOSTs keeps
    /// the configuration already presented. Each revision is attempted once: a node applies one
    /// revision from several paths, and the outcome its first attempt reported is the one every
    /// barrier for that revision observes, so a revision already attempted, or older than the
    /// latest attempt, is ignored. A failed installation is attempted again at the next revision.
    pub(in crate::application) async fn install(
        &self,
        revision: u64,
        schedule: &ClusterSchedule,
    ) -> Result<(), Report<HttpsListenerError>> {
        let desired = ListenerVhosts::from_schedule(schedule)?;
        let mut installation = self.inner.installation.lock().await;
        if let Some(latest) = installation.latest.revision()
            && latest >= revision
        {
            return Ok(());
        }
        if desired == installation.presented {
            installation.latest = HttpsListenerInstallation::Installed { revision };
            return Ok(());
        }

        let local_node = self.inner.cluster.local_node_identity().await;
        let injected = self
            .inner
            .fault_injection
            .take_armed_https_listener_installation_failure(local_node.node_id());
        let server_config = if injected {
            Err(Report::new(HttpsListenerError::FaultInjected))
        } else {
            desired
                .server_config(&self.inner.resource_store, &self.inner.outward_tls)
                .await
        };
        match server_config {
            Ok(server_config) => {
                *self.inner.server_config.write() = server_config;
                installation.presented = desired;
                installation.latest = HttpsListenerInstallation::Installed { revision };
                info!(revision, "installed HTTPS listener TLS configuration");
                Ok(())
            }
            Err(error) => {
                installation.latest = HttpsListenerInstallation::Failed {
                    revision,
                    reason: format!("{error:#}"),
                };
                Err(error)
            }
        }
    }

    /// Where the listener stands against `revision`: the latest installation when it was made for
    /// that revision or a later one, otherwise `Pending`.
    pub(in crate::application) async fn installation(
        &self,
        revision: u64,
    ) -> HttpsListenerInstallation {
        let installation = self.inner.installation.lock().await;
        match installation.latest.revision() {
            Some(latest) if latest >= revision => installation.latest.clone(),
            Some(_) | None => HttpsListenerInstallation::Pending,
        }
    }

    /// Answers another node's HTTPS listener installation barrier for this process incarnation.
    pub(in crate::application) fn register_installation_handler(
        &self,
        interconnect: &Transport,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let certificates = self.clone();
        interconnect.register_handler::<HttpsListenerInstallationRequest, _, _>(
            move |_context, request| {
                let certificates = certificates.clone();
                async move {
                    let identity = certificates.inner.cluster.local_node_identity().await;
                    let installation = certificates.installation(request.revision).await;
                    HttpsListenerInstallationResponse {
                        identity,
                        installation,
                    }
                }
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, io, path::PathBuf};

    use error_stack::Report;
    use nervix_interconnect::HttpsListenerInstallation;
    use nervix_models::{
        ClusterSchedule, CreateVhost, DomainName, Model, NodeSchedule, ResourceId, ScheduledDomain,
        SchemaFingerprint, VhostTlsResource,
    };
    use nervix_primitives::sync::StdArc;
    use rustls_pki_types::pem::Error as PemError;

    use super::{
        super::test_fixtures::{
            TestService, build_test_service, named, node_named, test_tls_files,
        },
        AppError, HttpsListenerError, ListenerVhostKey, ListenerVhosts, ResourceFileError,
        ResourceStore, ServerTlsConfig, TlsFileKind, TlsMaterialError, TlsPemFailure,
        VHOST_TLS_CA_PATH, VHOST_TLS_CERT_PATH, VHOST_TLS_KEY_PATH, load_grpc_tls_server_config,
        load_vhost_tls_materials,
    };

    #[nervix_primitives::test]
    async fn grpc_tls_loads_operator_material() {
        let files = test_tls_files("session", &node_named("node-1"));
        let result = load_grpc_tls_server_config(
            &files.certificate,
            &files.private_key,
            &Default::default(),
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
    }

    fn assert_grpc_tls_read_failure(
        result: Result<ServerTlsConfig, Report<AppError>>,
        file: TlsFileKind,
    ) {
        let Err(error) = result else {
            panic!("an unavailable TLS file must fail startup")
        };
        assert!(matches!(error.current_context(), AppError::LoadGrpcTls));
        assert!(matches!(error.downcast_ref::<TlsMaterialError>(),
            Some(TlsMaterialError::ReadFile { file: actual }) if *actual == file));
        assert!(matches!(error.downcast_ref::<io::Error>(),
            Some(cause) if cause.kind() == io::ErrorKind::NotFound));
    }

    #[nervix_primitives::test]
    async fn grpc_tls_missing_certificate_retains_io_cause() {
        let files = test_tls_files("session", &node_named("node-1"));
        let missing = files.certificate.with_file_name("unavailable.pem");
        assert_grpc_tls_read_failure(
            load_grpc_tls_server_config(&missing, &files.private_key, &Default::default()).await,
            TlsFileKind::Certificate,
        );
    }

    #[nervix_primitives::test]
    async fn grpc_tls_missing_private_key_retains_io_cause() {
        let files = test_tls_files("session", &node_named("node-1"));
        let missing = files.private_key.with_file_name("unavailable.pem");
        assert_grpc_tls_read_failure(
            load_grpc_tls_server_config(&files.certificate, &missing, &Default::default()).await,
            TlsFileKind::PrivateKey,
        );
    }

    #[nervix_primitives::test]
    async fn grpc_tls_requires_a_nonempty_certificate_chain() -> io::Result<()> {
        let files = test_tls_files("session", &node_named("node-1"));
        std::fs::write(&files.certificate, b"")?;
        let Err(error) = load_grpc_tls_server_config(
            &files.certificate,
            &files.private_key,
            &Default::default(),
        )
        .await
        else {
            panic!("an empty certificate chain must fail startup");
        };
        assert!(matches!(
            error.downcast_ref::<TlsMaterialError>(),
            Some(TlsMaterialError::NoCertificates {
                file: TlsFileKind::Certificate
            })
        ));
        Ok(())
    }

    #[nervix_primitives::test]
    async fn grpc_tls_checks_every_certificate_pem_item() -> io::Result<()> {
        let files = test_tls_files("session", &node_named("node-1"));
        let mut chain = std::fs::read(&files.certificate)?;
        chain.extend_from_slice(b"-----BEGIN CERTIFICATE-----\n@@@\n-----END CERTIFICATE-----\n");
        std::fs::write(&files.certificate, chain)?;
        let Err(error) = load_grpc_tls_server_config(
            &files.certificate,
            &files.private_key,
            &Default::default(),
        )
        .await
        else {
            panic!("a malformed certificate after the leaf must fail startup");
        };
        assert!(matches!(
            error.downcast_ref::<TlsMaterialError>(),
            Some(TlsMaterialError::Pem {
                file: TlsFileKind::Certificate,
                kind: TlsPemFailure::Base64Decode,
            })
        ));
        Ok(())
    }

    #[nervix_primitives::test]
    async fn grpc_tls_rejects_malformed_private_key_pem() -> io::Result<()> {
        let files = test_tls_files("session", &node_named("node-1"));
        std::fs::write(
            &files.private_key,
            b"-----BEGIN PRIVATE KEY-----\n@@@\n-----END PRIVATE KEY-----\n",
        )?;
        let Err(error) = load_grpc_tls_server_config(
            &files.certificate,
            &files.private_key,
            &Default::default(),
        )
        .await
        else {
            panic!("a malformed private key must fail startup");
        };
        assert!(matches!(
            error.downcast_ref::<TlsMaterialError>(),
            Some(TlsMaterialError::Pem {
                file: TlsFileKind::PrivateKey,
                kind: TlsPemFailure::Base64Decode,
            })
        ));
        Ok(())
    }

    #[nervix_primitives::test]
    async fn grpc_tls_requires_a_private_key_pem_item() -> io::Result<()> {
        let files = test_tls_files("session", &node_named("node-1"));
        std::fs::write(&files.private_key, b"")?;
        let Err(error) = load_grpc_tls_server_config(
            &files.certificate,
            &files.private_key,
            &Default::default(),
        )
        .await
        else {
            panic!("an empty private key must fail startup");
        };
        assert!(matches!(
            error.downcast_ref::<TlsMaterialError>(),
            Some(TlsMaterialError::NoPemItems {
                file: TlsFileKind::PrivateKey
            })
        ));
        Ok(())
    }

    #[nervix_primitives::test]
    async fn grpc_tls_checks_the_leaf_matches_the_private_key() {
        let files = test_tls_files("session", &node_named("node-1"));
        let other = test_tls_files("session", &node_named("node-2"));
        let Err(error) = load_grpc_tls_server_config(
            &files.certificate,
            &other.private_key,
            &Default::default(),
        )
        .await
        else {
            panic!("a key that does not match the leaf must fail startup");
        };
        assert!(matches!(
            error.downcast_ref::<TlsMaterialError>(),
            Some(TlsMaterialError::CertifiedKey {
                source: rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch),
            })
        ));
    }

    fn vhost(name: &str, hostname: &str, tls_version: Option<u64>) -> Model {
        Model::Vhost(CreateVhost {
            labels: Default::default(),
            name: named(name),
            hostnames: vec![hostname.to_string()],
            tls: tls_version.map(|version| VhostTlsResource {
                resource: named("tls_bundle"),
                version,
            }),
        })
    }

    fn cluster_schedule(domains: Vec<(&str, Vec<Model>)>) -> ClusterSchedule {
        let mut schedules = BTreeMap::new();
        for (domain, models) in domains {
            let domain = DomainName::parse(domain).expect("the fixture domain is valid");
            let nodes = models
                .into_iter()
                .map(|model| NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32])));
            schedules.insert(
                domain.clone(),
                ScheduledDomain::new(domain, nodes, Vec::new()),
            );
        }
        ClusterSchedule { domains: schedules }
    }

    /// Writes a usable bundle, whose certificate names `localhost`, into `version` of the `orders`
    /// domain's `tls_bundle` resource and returns that version's content directory.
    fn write_test_bundle(resource_store: &ResourceStore, version: u64) -> PathBuf {
        let bundle = test_tls_files("test", &node_named("node-a"));
        let content = resource_store.content_root(&ResourceId::new(
            named("orders"),
            named("tls_bundle"),
            version,
        ));
        std::fs::create_dir_all(&content).expect("the fixture bundle directory is created");
        std::fs::copy(&bundle.ca, content.join(VHOST_TLS_CA_PATH))
            .expect("the fixture CA is copied");
        std::fs::copy(&bundle.certificate, content.join(VHOST_TLS_CERT_PATH))
            .expect("the fixture certificate is copied");
        std::fs::copy(&bundle.private_key, content.join(VHOST_TLS_KEY_PATH))
            .expect("the fixture private key is copied");
        content
    }

    #[test]
    fn the_listener_presents_the_tls_vhosts_of_every_domain() {
        let schedule = cluster_schedule(vec![
            (
                "orders",
                vec![
                    vhost("edge", "orders.example.com", Some(1)),
                    vhost("plain", "plain.example.com", None),
                ],
            ),
            (
                "billing",
                vec![vhost("edge", "billing.example.com", Some(3))],
            ),
        ]);

        let vhosts = ListenerVhosts::from_schedule(&schedule)
            .expect("the test schedule has valid VHOST references");

        let keys = vhosts.vhosts.keys().cloned().collect::<Vec<_>>();
        assert_eq!(
            keys,
            vec![
                ListenerVhostKey {
                    domain: named("billing"),
                    vhost: named("edge"),
                },
                ListenerVhostKey {
                    domain: named("orders"),
                    vhost: named("edge"),
                },
            ]
        );
        let billing = &vhosts.vhosts[&keys[0]];
        assert_eq!(billing.hostnames, vec!["billing.example.com".to_string()]);
        assert_eq!(
            billing.resource,
            ResourceId::new(named("billing"), named("tls_bundle"), 3)
        );
    }

    #[nervix_primitives::test]
    async fn a_failed_installation_is_reported_for_its_revision_and_keeps_the_presented_certificates()
     {
        let TestService { service, path, .. } = build_test_service(false).await;
        let certificates = service.inner.https_certificates.clone();
        write_test_bundle(&service.inner.resource_store, 1);
        let first = cluster_schedule(vec![("orders", vec![vhost("edge", "localhost", Some(1))])]);
        let second = cluster_schedule(vec![("orders", vec![vhost("edge", "localhost", Some(2))])]);

        assert_eq!(
            certificates.installation(5).await,
            HttpsListenerInstallation::Pending
        );
        certificates
            .install(5, &first)
            .await
            .expect("the first version's bundle loads");
        assert_eq!(
            certificates.installation(5).await,
            HttpsListenerInstallation::Installed { revision: 5 }
        );
        let presented = certificates
            .server_config()
            .expect("the TLS VHOST is presented");

        certificates
            .install(6, &first)
            .await
            .expect("an unchanged VHOST set installs without reloading");
        let unchanged = certificates
            .server_config()
            .expect("the TLS VHOST is still presented");
        assert!(StdArc::ptr_eq(&presented, &unchanged));

        let error = certificates
            .install(7, &second)
            .await
            .expect_err("the second version has no bundle on this node");
        assert!(
            format!("{error:#}").contains(
                "failed to load TLS resource 'tls_bundle@2' for VHOST 'edge' in domain 'orders'"
            ),
            "{error:#}"
        );
        let HttpsListenerInstallation::Failed { revision, reason } =
            certificates.installation(6).await
        else {
            panic!("the failed installation is the latest one at or after revision 6");
        };
        assert_eq!(revision, 7);
        assert!(reason.contains("tls_bundle@2"), "{reason}");
        let kept = certificates
            .server_config()
            .expect("the previous certificates stay presented");
        assert!(StdArc::ptr_eq(&presented, &kept));

        certificates
            .install(6, &first)
            .await
            .expect("an older runtime state is ignored");
        write_test_bundle(&service.inner.resource_store, 2);
        certificates
            .install(7, &second)
            .await
            .expect("an attempted revision is not attempted again");
        assert!(matches!(
            certificates.installation(7).await,
            HttpsListenerInstallation::Failed { revision: 7, .. }
        ));
        assert_eq!(
            certificates.installation(8).await,
            HttpsListenerInstallation::Pending
        );
        certificates
            .install(8, &second)
            .await
            .expect("the next revision attempts the installation again");
        assert_eq!(
            certificates.installation(8).await,
            HttpsListenerInstallation::Installed { revision: 8 }
        );
        let replaced = certificates
            .server_config()
            .expect("the second version is presented");
        assert!(!StdArc::ptr_eq(&presented, &replaced));

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    #[nervix_primitives::test]
    async fn unusable_tls_material_is_classified_by_what_is_wrong_with_it() {
        let TestService { service, path, .. } = build_test_service(false).await;
        let resource_store = &service.inner.resource_store;
        let content = write_test_bundle(resource_store, 1);
        let bundle = ResourceId::new(named("orders"), named("tls_bundle"), 1);
        let usable_key = std::fs::read(content.join(VHOST_TLS_KEY_PATH))
            .expect("the fixture private key is read");
        let usable_ca =
            std::fs::read(content.join(VHOST_TLS_CA_PATH)).expect("the fixture CA is read");

        std::fs::write(content.join(VHOST_TLS_KEY_PATH), "not a private key")
            .expect("the key without PEM items is written");
        let error = load_vhost_tls_materials(resource_store, &bundle)
            .await
            .expect_err("a key file without PEM items is unusable");
        assert!(
            matches!(
                error.current_context(),
                TlsMaterialError::NoPemItems {
                    file: TlsFileKind::PrivateKey
                }
            ),
            "{error:?}"
        );
        let private_key_path = content.join(VHOST_TLS_KEY_PATH);
        let private_key_path = private_key_path.to_str().expect("fixture path is UTF-8");
        assert!(!format!("{error:#}").contains(private_key_path));
        assert!(!format!("{error:?}").contains(private_key_path));

        std::fs::write(
            content.join(VHOST_TLS_KEY_PATH),
            "-----BEGIN PRIVATE KEY-----\n!!!!\n-----END PRIVATE KEY-----\n",
        )
        .expect("the malformed key is written");
        let error = load_vhost_tls_materials(resource_store, &bundle)
            .await
            .expect_err("a PEM item that is not base64 is unusable");
        assert!(
            matches!(
                error.current_context(),
                TlsMaterialError::Pem {
                    file: TlsFileKind::PrivateKey,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(!format!("{error:#}").contains(private_key_path));
        assert!(!format!("{error:?}").contains(private_key_path));

        std::fs::write(content.join(VHOST_TLS_KEY_PATH), &usable_key)
            .expect("the usable key is restored");
        std::fs::write(
            content.join(VHOST_TLS_CA_PATH),
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .expect("the CA that is not a certificate is written");
        let error = load_vhost_tls_materials(resource_store, &bundle)
            .await
            .expect_err("a CA that is not a certificate is unusable");
        assert!(
            matches!(
                error.current_context(),
                TlsMaterialError::CaCertificate { .. }
            ),
            "{error:?}"
        );
        let ca_path = content.join(VHOST_TLS_CA_PATH);
        let ca_path = ca_path.to_str().expect("fixture path is UTF-8");
        assert!(!format!("{error:#}").contains(ca_path));
        assert!(!format!("{error:?}").contains(ca_path));
        let TlsMaterialError::CaCertificate {
            source: rustls_cause,
        } = error.current_context()
        else {
            panic!("the CA refusal is the current context: {error:?}");
        };
        let rustls_cause = rustls_cause.to_string();
        assert_eq!(
            format!("{error:#}"),
            format!("TLS CA certificate is unusable: {rustls_cause}")
        );

        std::fs::remove_file(content.join(VHOST_TLS_CA_PATH)).expect("the CA file is removed");
        let error = load_vhost_tls_materials(resource_store, &bundle)
            .await
            .expect_err("a bundle without its CA file is unusable");
        let Some(ResourceFileError::Missing {
            source: missing_cause,
            ..
        }) = error.downcast_ref::<ResourceFileError>()
        else {
            panic!("the missing CA file is beneath the unavailable material: {error:?}");
        };
        let missing_cause = missing_cause.to_string();
        assert_eq!(
            format!("{error:#}"),
            format!(
                "a required TLS file is unavailable: tls CA certificate file does not exist: \
                 {missing_cause}"
            )
        );

        std::fs::write(content.join(VHOST_TLS_CA_PATH), &usable_ca)
            .expect("the usable CA is restored");
        std::fs::remove_file(content.join(VHOST_TLS_CERT_PATH))
            .expect("the certificate file is removed");
        std::fs::create_dir(content.join(VHOST_TLS_CERT_PATH))
            .expect("a directory takes the certificate's place");
        let error = load_vhost_tls_materials(resource_store, &bundle)
            .await
            .expect_err("a certificate path that is a directory is unusable");
        assert!(
            matches!(error.current_context(), TlsMaterialError::Unavailable),
            "{error:?}"
        );
        let certificate_path = content.join(VHOST_TLS_CERT_PATH);
        let certificate_path = certificate_path.to_str().expect("fixture path is UTF-8");
        assert!(!format!("{error:#}").contains(certificate_path));
        assert!(!format!("{error:?}").contains(certificate_path));
        assert!(
            matches!(
                error.downcast_ref::<ResourceFileError>(),
                Some(ResourceFileError::NotAFile {
                    label: "tls certificate",
                    ..
                })
            ),
            "{error:?}"
        );

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    #[test]
    fn a_key_that_does_not_match_its_certificate_names_the_mismatch_once() {
        let mismatch = rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch);
        let cause = mismatch.to_string();
        let error = Report::new(TlsMaterialError::CertifiedKey { source: mismatch });

        assert_eq!(
            format!("{error:#}"),
            format!("the certificate chain and private key do not form a usable key: {cause}")
        );
    }

    #[test]
    fn malformed_pem_diagnostics_discard_source_material() {
        let material = "SECRET_CERTIFICATE_OR_KEY_MATERIAL";
        let samples = [
            (
                PemError::IllegalSectionStart {
                    line: material.as_bytes().to_vec(),
                },
                TlsPemFailure::IllegalSectionStart,
            ),
            (
                PemError::MissingSectionEnd {
                    end_marker: material.as_bytes().to_vec(),
                },
                TlsPemFailure::MissingSectionEnd,
            ),
            (
                PemError::Base64Decode(material.to_string()),
                TlsPemFailure::Base64Decode,
            ),
        ];
        let byte_debug = format!("{:?}", material.as_bytes());

        for (source, expected_kind) in samples {
            let error = TlsMaterialError::pem(TlsFileKind::PrivateKey, source);
            assert!(matches!(
                error.current_context(),
                TlsMaterialError::Pem {
                    file: TlsFileKind::PrivateKey,
                    kind,
                } if *kind == expected_kind
            ));
            for rendered in [format!("{error:#}"), format!("{error:?}")] {
                assert!(!rendered.contains(material));
                assert!(!rendered.contains(&byte_debug));
            }
        }
    }

    #[nervix_primitives::test]
    async fn a_hostname_the_certificate_does_not_name_fails_the_installation() {
        let TestService { service, path, .. } = build_test_service(false).await;
        let certificates = service.inner.https_certificates.clone();
        write_test_bundle(&service.inner.resource_store, 1);
        let schedule = cluster_schedule(vec![(
            "orders",
            vec![vhost("edge", "orders.example.com", Some(1))],
        )]);

        let error = certificates
            .install(3, &schedule)
            .await
            .expect_err("the certificate names only localhost");

        assert!(
            matches!(
                error.current_context(),
                HttpsListenerError::Hostname { hostname, .. } if hostname == "orders.example.com"
            ),
            "{error:?}"
        );
        let HttpsListenerError::Hostname {
            source: hostname_cause,
            ..
        } = error.current_context()
        else {
            panic!("the hostname refusal is the current context: {error:?}");
        };
        let hostname_cause = hostname_cause.to_string();
        assert_eq!(
            format!("{error:#}"),
            format!(
                "failed to present TLS hostname 'orders.example.com' for VHOST 'edge' in domain \
                 'orders': {hostname_cause}"
            )
        );
        let HttpsListenerInstallation::Failed { revision, reason } =
            certificates.installation(3).await
        else {
            panic!("the installation of revision 3 failed");
        };
        assert_eq!(revision, 3);
        assert!(
            reason.contains(
                "failed to present TLS hostname 'orders.example.com' for VHOST 'edge' in domain \
                 'orders'"
            ),
            "{reason}"
        );
        assert!(certificates.server_config().is_none());

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    #[nervix_primitives::test]
    async fn a_runtime_state_without_tls_vhosts_stops_presenting_certificates() {
        let TestService { service, path, .. } = build_test_service(false).await;
        let certificates = service.inner.https_certificates.clone();
        write_test_bundle(&service.inner.resource_store, 1);
        let with_tls =
            cluster_schedule(vec![("orders", vec![vhost("edge", "localhost", Some(1))])]);
        let without_tls =
            cluster_schedule(vec![("orders", vec![vhost("edge", "localhost", None)])]);

        certificates
            .install(1, &with_tls)
            .await
            .expect("the bundle loads");
        assert!(certificates.server_config().is_some());
        certificates
            .install(2, &without_tls)
            .await
            .expect("a VHOST without TLS needs no certificate");

        assert!(certificates.server_config().is_none());
        assert_eq!(
            certificates.installation(2).await,
            HttpsListenerInstallation::Installed { revision: 2 }
        );

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }
}
