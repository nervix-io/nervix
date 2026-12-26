//! The certificates every listener and the interconnect present, and when they are reloaded.
//!
//! Layer: edges.
//!
//! - **Owns.** Reading TLS material from disk, the certificate every node's HTTPS listener presents
//!   for each hostname, the certificates the node's own client-session and web-console listeners
//!   present, and checking and applying the interconnect credentials and listener certificates a
//!   node file reload reads.
//! - **Depends on.** The resource store for vhost material, the admitted runtime state for the
//!   vhosts, which hostnames their previous owners still answer, the interconnect transport and the
//!   node's prerequisite publication.
//! - **Must not know.** What travels over a connection once it is established, or when a node
//!   reloads its files.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::Metadata,
    io,
    path::{Path, PathBuf},
};

/// Non-security BLAKE3: detects operator-owned TLS file changes; rustls authenticates peers.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{
    HttpsListenerInstallation, TlsConfigBundle, Transport, TransportClock, TransportIdentity,
};
#[cfg(not(feature = "testing"))]
use nervix_models::ClusterNodeName;
use nervix_models::{ClusterSchedule, DomainName, ResourceId, ResourceName, VhostName};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, Mutex as AsyncMutex, StdArc, blocking::RwLock},
};
use rustls::{
    ConfigBuilder, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::{ClientHello, ResolvesServerCert, ResolvesServerCertUsingSni, WantsServerCert},
    sign::CertifiedKey,
};
use rustls_pki_types::pem::{Error as PemError, PemObject};
use thiserror::Error;
use tonic::transport::ServerTlsConfig;
use tracing::{error, info};
use zeroize::Zeroizing;

use super::AppError;
use crate::{
    ConfiguredFaultInjection,
    cluster::ClusterHandle,
    registry::DomainActivationPlan,
    resource::{ResourceContentFile, ResourceStore},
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
    /// Reads the three files, naming the one that cannot be read.
    pub(in crate::application) async fn read(
        &self,
    ) -> Result<InterconnectTlsMaterial, Report<InterconnectCredentialsError>> {
        let ca = read_interconnect_file(&self.ca, TlsFileKind::CaCertificate).await?;
        let certificate =
            read_interconnect_file(&self.certificate, TlsFileKind::Certificate).await?;
        let private_key =
            read_interconnect_file(&self.private_key, TlsFileKind::PrivateKey).await?;
        Ok(InterconnectTlsMaterial {
            ca,
            certificate,
            private_key,
        })
    }
}

async fn read_interconnect_file(
    path: &Path,
    file: TlsFileKind,
) -> Result<Vec<u8>, Report<InterconnectCredentialsError>> {
    read_tls_file(path).await.map_err(|error| {
        Report::new(error).change_context(InterconnectCredentialsError::Read { file })
    })
}

/// Reads one TLS file whole, off the async workers.
async fn read_tls_file(path: &Path) -> io::Result<Vec<u8>> {
    #[cfg(not(feature = "turmoil"))]
    {
        tokio::fs::read(path).await
    }
    #[cfg(feature = "turmoil")]
    {
        std::fs::read(path)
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

/// Why replacement interconnect credentials cannot be used.
#[derive(Debug, Error)]
pub(in crate::application) enum InterconnectCredentialsError {
    #[error("failed to read the interconnect {file} file")]
    Read { file: TlsFileKind },
    #[error("the interconnect files do not form this node's credentials")]
    Invalid,
    #[error("the interconnect refused the credentials when it published them")]
    Publication,
}

/// What a check found in the interconnect files.
pub(in crate::application) enum InterconnectCandidate {
    /// The files hold what the node uses already.
    Unchanged,
    /// Credentials that passed every check, and what their files held.
    Replacement {
        /// Boxed: the bundle holds the parsed credentials, many times the size of the other variant.
        credentials: Box<TlsConfigBundle>,
        /// Non-security BLAKE3: what the checked files held, so a later reload of the same files
        /// changes nothing; rustls and the transport validate the credentials.
        fingerprint: blake3::Hash,
    },
}

/// The node's interconnect credentials, as a node file reload replaces them.
pub(in crate::application) struct InterconnectCredentials {
    transport: Transport,
    cluster: Arc<ClusterHandle>,
    identity: TransportIdentity,
    paths: InterconnectTlsPaths,
    /// Non-security BLAKE3: what the files of the credentials in use held, so a reload that reads
    /// the same files changes nothing.
    applied: blake3::Hash,
}

impl InterconnectCredentials {
    /// Non-security BLAKE3: `applied` is what the files of the credentials in use held when the
    /// node read them, to recognize files that did not change.
    pub(in crate::application) fn new(
        transport: Transport,
        cluster: Arc<ClusterHandle>,
        identity: TransportIdentity,
        paths: InterconnectTlsPaths,
        applied: blake3::Hash,
    ) -> Self {
        Self {
            transport,
            cluster,
            identity,
            paths,
            applied,
        }
    }

    /// Reads the three files and, when they changed, checks that they form this node's
    /// credentials now. Changes nothing.
    pub(in crate::application) async fn check(
        &self,
    ) -> Result<InterconnectCandidate, Report<InterconnectCredentialsError>> {
        let material = self.paths.read().await?;
        let fingerprint = material.fingerprint();
        if fingerprint == self.applied {
            return Ok(InterconnectCandidate::Unchanged);
        }
        let credentials = material
            .tls_bundle(&self.identity)
            .change_context(InterconnectCredentialsError::Invalid)?;
        Ok(InterconnectCandidate::Replacement {
            credentials: Box::new(credentials),
            fingerprint,
        })
    }

    /// Publishes a checked replacement, and returns whether the credentials changed. The
    /// transport checks the credentials again as it publishes them, so this is the one apply that
    /// can still refuse; a refusal leaves the credentials, their connections and the published
    /// trust root as they were.
    pub(in crate::application) async fn apply(
        &mut self,
        candidate: InterconnectCandidate,
    ) -> Result<bool, Report<InterconnectCredentialsError>> {
        let InterconnectCandidate::Replacement {
            credentials,
            fingerprint,
        } = candidate
        else {
            return Ok(false);
        };
        let previous_trust_root = self.transport.local_prerequisites().trust_root;
        self.transport
            .replace_tls(*credentials)
            .await
            .change_context(InterconnectCredentialsError::Publication)?;
        self.applied = fingerprint;
        // Peers judge this node by the record its gossip publishes and its handshakes carry, so a
        // reload that changed the trust root republishes the record the handshakes now carry.
        let prerequisites = self.transport.local_prerequisites();
        if prerequisites.trust_root != previous_trust_root {
            self.cluster
                .publish_local_prerequisites(&prerequisites)
                .await;
            info!(
                trust_root = %prerequisites.trust_root,
                "published the trust root of the reloaded interconnect credentials"
            );
        }
        Ok(true)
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

/// Where one of the node's own HTTPS listeners reads the certificate it presents.
#[derive(Clone, Debug)]
pub(in crate::application) struct ListenerCertificateFiles {
    pub(in crate::application) certificate: PathBuf,
    pub(in crate::application) private_key: PathBuf,
}

/// The exact bytes one read of a listener's certificate files found.
struct ListenerCertificateMaterial {
    certificate: Vec<u8>,
    private_key: Zeroizing<Vec<u8>>,
}

impl ListenerCertificateFiles {
    async fn read(&self) -> Result<ListenerCertificateMaterial, Report<TlsMaterialError>> {
        let certificate = read_listener_file(&self.certificate, TlsFileKind::Certificate).await?;
        let private_key =
            Zeroizing::new(read_listener_file(&self.private_key, TlsFileKind::PrivateKey).await?);
        Ok(ListenerCertificateMaterial {
            certificate,
            private_key,
        })
    }
}

async fn read_listener_file(
    path: &Path,
    file: TlsFileKind,
) -> Result<Vec<u8>, Report<TlsMaterialError>> {
    read_tls_file(path)
        .await
        .map_err(|error| Report::new(error).change_context(TlsMaterialError::ReadFile { file }))
}

impl ListenerCertificateMaterial {
    /// Non-security BLAKE3: detects a changed certificate or key, not their validity.
    fn fingerprint(&self) -> blake3::Hash {
        let mut hasher = Hasher::new();
        hasher.update(b"listener-certificate\0");
        hasher.update(&self.certificate);
        hasher.update(b"listener-private-key\0");
        hasher.update(&self.private_key);
        hasher.finalize()
    }

    /// The certificate chain and the key that matches its leaf, as the provider of `policy` loads
    /// them. The exact bytes a listener presents are the ones checked here.
    fn certified_key(
        &self,
        policy: &nervix_tls::OutwardTlsPolicy,
    ) -> Result<CertifiedKey, Report<TlsMaterialError>> {
        let chain = CertificateDer::pem_slice_iter(&self.certificate)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|source| TlsMaterialError::pem(TlsFileKind::Certificate, source))?;
        if chain.is_empty() {
            return Err(Report::new(TlsMaterialError::NoCertificates {
                file: TlsFileKind::Certificate,
            }));
        }
        let private_key = PrivateKeyDer::from_pem_slice(&self.private_key)
            .map_err(|source| TlsMaterialError::pem(TlsFileKind::PrivateKey, source))?;
        CertifiedKey::from_der(chain, private_key, &policy.provider())
            .map_err(|source| Report::new(TlsMaterialError::CertifiedKey { source }))
    }
}

/// The certificate a listener presents now, with what its files held.
#[derive(Debug)]
pub(in crate::application) struct PresentedCertificate {
    key: StdArc<CertifiedKey>,
    /// Non-security BLAKE3: what the files of the presented certificate held.
    fingerprint: blake3::Hash,
}

/// Hands each new handshake the certificate published last. A handshake under way keeps the
/// certificate it took.
#[derive(Debug)]
struct PublishedListenerCertificate(ArcSwap<PresentedCertificate>);

impl ResolvesServerCert for PublishedListenerCertificate {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<StdArc<CertifiedKey>> {
        Some(StdArc::clone(&self.0.load().key))
    }
}

/// What a check found in a listener's certificate files.
pub(in crate::application) enum ListenerCertificateCandidate {
    /// The files hold the certificate the listener presents already.
    Unchanged,
    /// A certificate and key that passed every check.
    Replacement(PresentedCertificate),
}

/// The certificate one of the node's own HTTPS listeners presents: the client-session gRPC
/// listener or the web console. A node file reload replaces it while the listener runs, and each
/// new handshake presents the certificate published last, under the policy's algorithms.
pub(in crate::application) struct ListenerCertificate {
    files: ListenerCertificateFiles,
    policy: nervix_tls::OutwardTlsPolicy,
    published: StdArc<PublishedListenerCertificate>,
}

impl ListenerCertificate {
    /// Reads and checks the listener's files as the node starts.
    pub(in crate::application) async fn load(
        files: ListenerCertificateFiles,
        policy: nervix_tls::OutwardTlsPolicy,
    ) -> Result<Self, Report<TlsMaterialError>> {
        nervix_crypto::tls::install_default_provider();
        let material = files.read().await?;
        let presented = PresentedCertificate {
            key: StdArc::new(material.certified_key(&policy)?),
            fingerprint: material.fingerprint(),
        };
        Ok(Self {
            files,
            policy,
            published: StdArc::new(PublishedListenerCertificate(ArcSwap::from_pointee(
                presented,
            ))),
        })
    }

    /// The server configuration of a listener that presents this certificate and offers
    /// `protocols` by ALPN, under the policy's algorithms.
    pub(in crate::application) fn server_config(
        &self,
        protocols: &[&[u8]],
    ) -> Result<StdArc<ServerConfig>, Report<TlsMaterialError>> {
        let resolver: StdArc<dyn ResolvesServerCert> = self.published.clone();
        let mut config = ServerConfig::builder_with_provider(self.policy.provider())
            .with_safe_default_protocol_versions()
            .map_err(|source| Report::new(TlsMaterialError::Algorithms { source }))?
            .with_no_client_auth()
            .with_cert_resolver(resolver);
        config.alpn_protocols = protocols.iter().map(|protocol| protocol.to_vec()).collect();
        Ok(StdArc::new(self.policy.server_config(config)))
    }

    /// Reads the listener's files and, when they changed, checks that they form a certificate the
    /// listener can present. Changes nothing.
    pub(in crate::application) async fn check(
        &self,
    ) -> Result<ListenerCertificateCandidate, Report<TlsMaterialError>> {
        let material = self.files.read().await?;
        let fingerprint = material.fingerprint();
        if fingerprint == self.published.0.load().fingerprint {
            return Ok(ListenerCertificateCandidate::Unchanged);
        }
        let key = StdArc::new(material.certified_key(&self.policy)?);
        Ok(ListenerCertificateCandidate::Replacement(
            PresentedCertificate { key, fingerprint },
        ))
    }

    /// Publishes a checked certificate for every later handshake, and returns whether it changed
    /// the certificate. Cannot fail.
    pub(in crate::application) fn apply(&self, candidate: ListenerCertificateCandidate) -> bool {
        let ListenerCertificateCandidate::Replacement(presented) = candidate else {
            return false;
        };
        self.published.0.store(StdArc::new(presented));
        true
    }
}

/// The certificates the node's own HTTPS listeners present, read and checked as the node starts,
/// with the TLS configuration each listener serves with.
pub(in crate::application) struct ListenerCertificates {
    pub(in crate::application) client_session: Option<ListenerCertificate>,
    pub(in crate::application) client_session_config: Option<ServerTlsConfig>,
    pub(in crate::application) web_console: Option<ListenerCertificate>,
    pub(in crate::application) web_console_config: Option<StdArc<ServerConfig>>,
}

impl ListenerCertificates {
    /// Reads the certificate files `identity` names for the client-session gRPC listener and the
    /// web console's HTTPS listener, which listens only when `web_console_https` names an address.
    pub(in crate::application) async fn load(
        identity: &super::NodeIdentity,
        web_console_https: Option<std::net::SocketAddr>,
        policy: &nervix_tls::OutwardTlsPolicy,
    ) -> Result<Self, Report<AppError>> {
        let client_session = match &identity.grpc_transport {
            super::GrpcTransport::Http => None,
            super::GrpcTransport::Https {
                certificate,
                private_key,
                ..
            } => {
                let files = ListenerCertificateFiles {
                    certificate: certificate.clone(),
                    private_key: private_key.clone(),
                };
                let loaded = ListenerCertificate::load(files, policy.clone()).await;
                match loaded.change_context(AppError::LoadGrpcTls) {
                    Ok(certificate) => Some(certificate),
                    Err(error) => {
                        error!(
                            error = format!("{error:#}"),
                            "failed to build grpc tls server config"
                        );
                        return Err(error);
                    }
                }
            }
        };
        let client_session_config = match &client_session {
            Some(certificate) => Some(
                ServerTlsConfig::new().rustls_server_config(
                    certificate
                        .server_config(&[b"h2"])
                        .change_context(AppError::LoadGrpcTls)?,
                ),
            ),
            None => None,
        };
        let web_console = match (
            &identity.web_console_tls_cert,
            &identity.web_console_tls_key,
        ) {
            (Some(certificate), Some(private_key)) => {
                if web_console_https.is_none() {
                    return Err(Report::new(AppError::MissingWebConsoleHttpsListenAddress));
                }
                let files = ListenerCertificateFiles {
                    certificate: certificate.clone(),
                    private_key: private_key.clone(),
                };
                let loaded = ListenerCertificate::load(files, policy.clone()).await;
                match loaded.change_context(AppError::LoadWebConsoleTls) {
                    Ok(certificate) => Some(certificate),
                    Err(error) => {
                        error!(?error, "failed to build web console tls server config");
                        return Err(error);
                    }
                }
            }
            (Some(_), None) => return Err(Report::new(AppError::MissingWebConsoleTlsPrivateKey)),
            (None, Some(_)) => return Err(Report::new(AppError::MissingWebConsoleTlsCertificate)),
            (None, None) if web_console_https.is_some() => {
                return Err(Report::new(AppError::MissingWebConsoleTlsCertificate));
            }
            (None, None) => None,
        };
        let web_console_config = match &web_console {
            Some(certificate) => Some(
                certificate
                    .server_config(&[])
                    .change_context(AppError::LoadWebConsoleTls)?,
            ),
            None => None,
        };
        Ok(Self {
            client_session,
            client_session_config,
            web_console,
            web_console_config,
        })
    }
}

/// Loads the certificate a TLS VHOST presents from one version of its bundle, after proving the
/// bundle's CA certificate parses too.
pub(in crate::application) async fn load_vhost_tls_materials(
    resource_store: &ResourceStore,
    id: &ResourceId,
) -> Result<CertifiedKey, Report<TlsMaterialError>> {
    let cert = resource_store
        .resolve_content_file(id, VHOST_TLS_CERT_PATH)
        .change_context(TlsMaterialError::ResolvePath {
            file: TlsFileKind::Certificate,
        })?;
    let key = resource_store
        .resolve_content_file(id, VHOST_TLS_KEY_PATH)
        .change_context(TlsMaterialError::ResolvePath {
            file: TlsFileKind::PrivateKey,
        })?;
    let ca = resource_store
        .resolve_content_file(id, VHOST_TLS_CA_PATH)
        .change_context(TlsMaterialError::ResolvePath {
            file: TlsFileKind::CaCertificate,
        })?;

    require_regular_file(cert.metadata().await, "tls certificate")
        .change_context(TlsMaterialError::Unavailable)?;
    require_regular_file(key.metadata().await, "tls private key")
        .change_context(TlsMaterialError::Unavailable)?;
    require_regular_file(ca.metadata().await, "tls CA certificate")
        .change_context(TlsMaterialError::Unavailable)?;

    load_root_store_from_pem_file(&ca)?;
    let cert_chain = load_certificates_from_pem_file(&cert, TlsFileKind::Certificate)?;
    let private_key = load_private_key_from_pem_file(&key)?;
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

pub(in crate::application) fn require_regular_file(
    metadata: io::Result<Metadata>,
    label: &'static str,
) -> Result<(), Report<ResourceFileError>> {
    let metadata =
        metadata.map_err(|source| Report::new(ResourceFileError::Missing { label, source }))?;
    if metadata.is_file() {
        Ok(())
    } else {
        Err(Report::new(ResourceFileError::NotAFile { label }))
    }
}

fn load_root_store_from_pem_file(
    content: &ResourceContentFile,
) -> Result<RootCertStore, Report<TlsMaterialError>> {
    let certs = load_certificates_from_pem_file(content, TlsFileKind::CaCertificate)?;
    let mut roots = RootCertStore::empty();
    for cert in certs {
        roots
            .add(cert)
            .map_err(|source| Report::new(TlsMaterialError::CaCertificate { source }))?;
    }
    Ok(roots)
}

fn load_certificates_from_pem_file(
    content: &ResourceContentFile,
    file: TlsFileKind,
) -> Result<Vec<CertificateDer<'static>>, Report<TlsMaterialError>> {
    let reader = content
        .open()
        .map_err(|source| TlsMaterialError::pem(file, PemError::Io(source)))?;
    let certs = CertificateDer::pem_reader_iter(reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| TlsMaterialError::pem(file, source))?;
    if certs.is_empty() {
        return Err(Report::new(TlsMaterialError::NoCertificates { file }));
    }
    Ok(certs)
}

fn load_private_key_from_pem_file(
    content: &ResourceContentFile,
) -> Result<PrivateKeyDer<'static>, Report<TlsMaterialError>> {
    let file = TlsFileKind::PrivateKey;
    let reader = content
        .open()
        .map_err(|source| TlsMaterialError::pem(file, PemError::Io(source)))?;
    PrivateKeyDer::from_pem_reader(reader).map_err(|source| TlsMaterialError::pem(file, source))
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

    /// Loads the certificate of every hostname and checks everything presenting it needs.
    async fn load(
        &self,
        resource_store: &ResourceStore,
        policy: &nervix_tls::OutwardTlsPolicy,
    ) -> Result<LoadedCertificates, Report<HttpsListenerError>> {
        nervix_crypto::tls::install_default_provider();
        let mut certificates = VhostCertificates::default();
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
            let certified_key = StdArc::new(certified_key);
            for hostname in &presented.hostnames {
                certificates
                    .insert(hostname, &key.domain, &certified_key)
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
        let configuration = ServerConfig::builder_with_provider(policy.provider())
            .with_safe_default_protocol_versions()
            .map_err(|source| Report::new(TlsMaterialError::Algorithms { source }))
            .change_context(HttpsListenerError::Algorithms)?
            .with_no_client_auth();
        Ok(LoadedCertificates {
            certificates,
            configuration,
        })
    }
}

/// The certificate that the TLS VHOST of each domain has for each hostname, by the lowercase name a
/// handshake asks for.
#[derive(Debug, Default)]
struct VhostCertificates(BTreeMap<String, BTreeMap<DomainName, StdArc<CertifiedKey>>>);

impl VhostCertificates {
    /// Keeps `certificate` as the one `domain` has for `hostname`. Refused under the check rustls
    /// makes of every certificate it picks by server name: the certificate must name the hostname.
    fn insert(
        &mut self,
        hostname: &str,
        domain: &DomainName,
        certificate: &StdArc<CertifiedKey>,
    ) -> Result<(), rustls::Error> {
        ResolvesServerCertUsingSni::new().add(hostname, CertifiedKey::clone(certificate))?;
        self.0
            .entry(hostname.to_ascii_lowercase())
            .or_default()
            .insert(domain.clone(), certificate.clone());
        Ok(())
    }

    /// The certificate each hostname presents, after `presented`. The last domain that has one for
    /// a hostname gives it, but a hostname of `held` stays with the domain whose certificate it
    /// presents, or without one: a certificate this domain renewed is presented, and one it no
    /// longer has goes on.
    fn presenting(
        &self,
        held: &BTreeSet<String>,
        presented: &HostnameCertificates,
    ) -> HostnameCertificates {
        let mut presenting = HostnameCertificates::default();
        for (hostname, certificates) in &self.0 {
            if held.contains(hostname) {
                continue;
            }
            if let Some((domain, certificate)) = certificates.last_key_value() {
                let certificate = HostnameCertificate {
                    domain: domain.clone(),
                    certificate: certificate.clone(),
                };
                presenting.0.insert(hostname.clone(), certificate);
            }
        }
        for hostname in held {
            let Some(current) = presented.0.get(hostname) else {
                continue;
            };
            let mut certificate = current.clone();
            if let Some(certificates) = self.0.get(hostname)
                && let Some(loaded) = certificates.get(&current.domain)
            {
                certificate.certificate = loaded.clone();
            }
            presenting.0.insert(hostname.clone(), certificate);
        }
        presenting
    }
}

/// The certificate a hostname presents, and the domain whose VHOST gives it.
#[derive(Debug, Clone)]
struct HostnameCertificate {
    domain: DomainName,
    certificate: StdArc<CertifiedKey>,
}

/// The certificate each hostname presents, by the lowercase name a handshake asks for.
#[derive(Debug, Clone, Default)]
struct HostnameCertificates(BTreeMap<String, HostnameCertificate>);

impl HostnameCertificates {
    /// Whether every hostname presents the very same loaded certificate in both.
    fn presents_the_same_as(&self, other: &Self) -> bool {
        if self.0.len() != other.0.len() {
            return false;
        }
        for (hostname, presented) in &self.0 {
            let Some(other) = other.0.get(hostname) else {
                return false;
            };
            if !StdArc::ptr_eq(&presented.certificate, &other.certificate) {
                return false;
            }
        }
        true
    }
}

impl ResolvesServerCert for HostnameCertificates {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<StdArc<CertifiedKey>> {
        let hostname = client_hello.server_name()?;
        let presented = self.0.get(hostname)?;
        Some(presented.certificate.clone())
    }
}

/// What an installation loaded and checked, which leaves nothing that can fail for a hostname that
/// presents its certificate later.
struct LoadedCertificates {
    certificates: VhostCertificates,
    /// Every configuration that presents certificates starts from this one. Each is a new one, so
    /// no handshake resumes a session that another certificate authenticated.
    configuration: ConfigBuilder<ServerConfig, WantsServerCert>,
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
    /// The TLS VHOSTs of the latest installation that succeeded.
    vhosts: ListenerVhosts,
    /// What that installation loaded, absent before the first that found a TLS VHOST.
    loaded: Option<LoadedCertificates>,
    /// What the current server configuration presents. A hostname that the domain which gives it up
    /// still answers presents that domain's certificate.
    presented: HostnameCertificates,
    /// The latest installation attempt, absent before this process attempted one.
    latest: Option<HttpsListenerInstallation>,
}

/// The certificates this node's HTTPS listener presents.
///
/// Every node installs them from the TLS VHOSTs of the runtime state it applies, so all listeners
/// present the certificates of the same revision. A hostname that the revision hands to another
/// domain stays with the certificate of the domain that still answers it here, and changes to the
/// next one's once the node switched its routes. Established connections keep the session they
/// negotiated; only new handshakes see a change. A failed installation leaves the certificates
/// already presented in place and is reported for the revision that asked for it.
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
                    vhosts: ListenerVhosts::default(),
                    loaded: None,
                    presented: HostnameCertificates::default(),
                    latest: None,
                }),
            }),
        }
    }

    /// The configuration a newly accepted connection handshakes with, absent while no TLS VHOST is
    /// presented.
    pub(in crate::application) fn server_config(&self) -> Option<StdArc<ServerConfig>> {
        self.inner.server_config.read().clone()
    }

    /// Presents the TLS VHOSTs of the runtime state at `revision`, while each hostname of `held`,
    /// which the domain that gives it up still answers on this node, stays with the domain whose
    /// certificate it presents until [`Self::present`] releases it.
    ///
    /// An unchanged set of VHOSTs is not loaded again. Each revision is attempted once: a node
    /// applies one revision from several paths, and the outcome its first attempt reported is the
    /// one every barrier for that revision observes, so a revision already attempted, or older than
    /// the latest attempt, loads nothing. A failed installation is attempted again at the next
    /// revision.
    pub(in crate::application) async fn install(
        &self,
        revision: u64,
        schedule: &ClusterSchedule,
        held: &BTreeSet<String>,
    ) -> Result<(), Report<HttpsListenerError>> {
        let desired = ListenerVhosts::from_schedule(schedule)?;
        let mut installation = self.inner.installation.lock().await;
        let attempt = self.attempt(&mut installation, revision, desired).await;
        self.present_holding(&mut installation, held);
        attempt
    }

    /// Presents the certificates the latest successful installation loaded, while each hostname of
    /// `held` stays with the domain whose certificate it presents. The installation checked all of
    /// them, so this cannot fail.
    pub(in crate::application) async fn present(&self, held: &BTreeSet<String>) {
        let mut installation = self.inner.installation.lock().await;
        self.present_holding(&mut installation, held);
    }

    fn present_holding(&self, installation: &mut ListenerInstallation, held: &BTreeSet<String>) {
        let Some(loaded) = &installation.loaded else {
            return;
        };
        let presented = loaded
            .certificates
            .presenting(held, &installation.presented);
        if presented.presents_the_same_as(&installation.presented) {
            return;
        }
        let server_config = if presented.0.is_empty() {
            None
        } else {
            let config = loaded
                .configuration
                .clone()
                .with_cert_resolver(StdArc::new(presented.clone()));
            Some(StdArc::new(self.inner.outward_tls.server_config(config)))
        };
        *self.inner.server_config.write() = server_config;
        installation.presented = presented;
    }

    /// Loads the certificates of `desired` for `revision`, unless a revision at least as new was
    /// attempted, and records how it ended.
    async fn attempt(
        &self,
        installation: &mut ListenerInstallation,
        revision: u64,
        desired: ListenerVhosts,
    ) -> Result<(), Report<HttpsListenerError>> {
        if let Some(latest) = &installation.latest
            && latest.revision() >= revision
        {
            return Ok(());
        }
        if desired == installation.vhosts {
            installation.latest = Some(HttpsListenerInstallation::Installed { revision });
            return Ok(());
        }

        let local_node = self.inner.cluster.local_node_identity().await;
        let injected = self
            .inner
            .fault_injection
            .take_armed_https_listener_installation_failure(local_node.node_id());
        let loaded = if injected {
            Err(Report::new(HttpsListenerError::FaultInjected))
        } else {
            desired
                .load(&self.inner.resource_store, &self.inner.outward_tls)
                .await
        };
        match loaded {
            Ok(loaded) => {
                installation.vhosts = desired;
                installation.loaded = Some(loaded);
                installation.latest = Some(HttpsListenerInstallation::Installed { revision });
                info!(revision, "installed HTTPS listener TLS configuration");
                Ok(())
            }
            Err(error) => {
                installation.latest = Some(HttpsListenerInstallation::Failed {
                    revision,
                    reason: format!("{error:#}"),
                });
                Err(error)
            }
        }
    }

    /// The latest installation of the listener, absent before this process attempted one. The
    /// runtime applicator records it in this incarnation's application progress, in the same change
    /// as the revision it prepared or failed to prepare, so one report to the leader carries both.
    pub(in crate::application) async fn latest(&self) -> Option<HttpsListenerInstallation> {
        self.inner.installation.lock().await.latest.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        io,
        path::PathBuf,
    };

    use error_stack::Report;
    use nervix_interconnect::HttpsListenerInstallation;
    use nervix_models::{
        ClusterSchedule, CreateVhost, DomainName, Model, NodeSchedule, ResourceId, ScheduledDomain,
        SchemaFingerprint, VhostTlsResource,
    };
    use nervix_primitives::sync::StdArc;
    use rustls::{
        ClientConfig, ClientConnection, ConnectionCommon, HandshakeKind, RootCertStore,
        ServerConnection,
    };
    use rustls_pki_types::{CertificateDer, ServerName, pem::Error as PemError};

    use super::{
        super::test_fixtures::{
            TestService, build_test_service, named, node_named, test_tls_files,
        },
        AppError, HttpsListenerCertificates, HttpsListenerError, InterconnectCredentialsError,
        InterconnectTlsPaths, ListenerCertificate, ListenerCertificateCandidate,
        ListenerCertificateFiles, ListenerVhostKey, ListenerVhosts, ResourceFileError,
        ResourceStore, ServerTlsConfig, TlsFileKind, TlsMaterialError, TlsPemFailure,
        VHOST_TLS_CA_PATH, VHOST_TLS_CERT_PATH, VHOST_TLS_KEY_PATH, load_vhost_tls_materials,
    };

    /// The client-session gRPC listener's TLS configuration, as the node builds it from these
    /// files when it starts.
    async fn load_grpc_tls_server_config(
        certificate: &std::path::Path,
        private_key: &std::path::Path,
    ) -> Result<ServerTlsConfig, Report<AppError>> {
        use error_stack::ResultExt as _;
        let files = ListenerCertificateFiles {
            certificate: certificate.to_path_buf(),
            private_key: private_key.to_path_buf(),
        };
        let certificate = ListenerCertificate::load(files, Default::default())
            .await
            .change_context(AppError::LoadGrpcTls)?;
        let config = certificate
            .server_config(&[b"h2"])
            .change_context(AppError::LoadGrpcTls)?;
        Ok(ServerTlsConfig::new().rustls_server_config(config))
    }

    /// The leaf certificate a listener certificate presents to a new handshake now.
    fn presented_leaf(certificate: &ListenerCertificate) -> Vec<u8> {
        certificate.published.0.load().key.cert[0].to_vec()
    }

    fn leaf_of(path: &std::path::Path) -> Vec<u8> {
        use rustls_pki_types::pem::PemObject as _;
        rustls_pki_types::CertificateDer::pem_file_iter(path)
            .expect("the test certificate file is readable")
            .next()
            .expect("the test certificate file holds a certificate")
            .expect("the test certificate is valid PEM")
            .to_vec()
    }

    /// Lays `files` out as Kubernetes projects a Secret: the files in a timestamped directory, a
    /// `..data` link to it, and links to `..data/<name>` under the names a node is given.
    fn project_secret(
        base: &std::path::Path,
        generation: &str,
        files: &[(&str, &std::path::Path)],
    ) {
        let directory = base.join(generation);
        std::fs::create_dir_all(&directory).expect("create the projected directory");
        for (name, source) in files {
            std::fs::copy(source, directory.join(name)).expect("project a file");
        }
        let staged = base.join("..data_tmp");
        std::os::unix::fs::symlink(generation, &staged).expect("stage the data link");
        std::fs::rename(&staged, base.join("..data")).expect("swap the data link atomically");
        for (name, _) in files {
            let link = base.join(name);
            if !link.exists() {
                std::os::unix::fs::symlink(std::path::Path::new("..data").join(name), &link)
                    .expect("link the projected name");
            }
        }
    }

    #[nervix_primitives::test]
    async fn a_reload_reads_the_files_a_secret_style_directory_swap_replaced() {
        let first = test_tls_files("session", &node_named("node-1"));
        let second = test_tls_files("session", &node_named("node-1"));
        let mounted = tempfile::tempdir().expect("a mount directory");
        project_secret(
            mounted.path(),
            "..2026_12_18_01",
            &[
                ("tls.crt", &first.certificate),
                ("tls.key", &first.private_key),
            ],
        );
        let listener = ListenerCertificate::load(
            ListenerCertificateFiles {
                certificate: mounted.path().join("tls.crt"),
                private_key: mounted.path().join("tls.key"),
            },
            Default::default(),
        )
        .await
        .expect("the projected files form a certificate");
        project_secret(
            mounted.path(),
            "..2026_12_18_02",
            &[
                ("tls.crt", &second.certificate),
                ("tls.key", &second.private_key),
            ],
        );
        let replacement = listener.check().await.expect("the swapped files pass");
        assert!(listener.apply(replacement));
        assert_eq!(presented_leaf(&listener), leaf_of(&second.certificate));
    }

    /// Pads the file at `path` with trailing newlines, which PEM ignores, until it is `length`
    /// bytes long.
    fn pad_to(path: &std::path::Path, length: u64) {
        let current = std::fs::metadata(path).expect("the file exists").len();
        let padding = length
            .checked_sub(current)
            .expect("the file is no longer than the length it is padded to");
        let padding = usize::try_from(padding).expect("the padding is a few bytes");
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .expect("the file is writable");
        io::Write::write_all(&mut file, &vec![b'\n'; padding]).expect("pad the file");
    }

    /// Writes `source`'s bytes over `target` and sets `target`'s modification time back to what
    /// it was, so the file keeps its size and its timestamp while its content changes.
    fn replace_keeping_stamp(target: &std::path::Path, source: &std::path::Path) {
        let before = std::fs::metadata(target).expect("the file exists");
        std::fs::write(target, std::fs::read(source).expect("read the replacement"))
            .expect("replace the file");
        std::fs::File::options()
            .write(true)
            .open(target)
            .and_then(|file| file.set_modified(before.modified()?))
            .expect("restore the modification time");
        let after = std::fs::metadata(target).expect("the file exists");
        assert_eq!(after.len(), before.len(), "the replacement keeps the size");
        assert_eq!(
            after.modified().expect("a modification time"),
            before.modified().expect("a modification time"),
            "the replacement keeps the modification time"
        );
    }

    #[nervix_primitives::test]
    async fn a_reload_reads_files_whose_size_and_modification_time_did_not_change() {
        let first = test_tls_files("session", &node_named("node-1"));
        let second = test_tls_files("session", &node_named("node-1"));
        for (one, other) in [
            (&first.certificate, &second.certificate),
            (&first.private_key, &second.private_key),
        ] {
            let length = std::fs::metadata(one)
                .expect("the file exists")
                .len()
                .max(std::fs::metadata(other).expect("the file exists").len());
            pad_to(one, length);
            pad_to(other, length);
        }
        let listener = ListenerCertificate::load(
            ListenerCertificateFiles {
                certificate: first.certificate.clone(),
                private_key: first.private_key.clone(),
            },
            Default::default(),
        )
        .await
        .expect("the first files form a certificate");
        replace_keeping_stamp(&first.certificate, &second.certificate);
        replace_keeping_stamp(&first.private_key, &second.private_key);
        let replacement = listener.check().await.expect("the replacement passes");
        assert!(
            matches!(replacement, ListenerCertificateCandidate::Replacement(_)),
            "files with a new content are a replacement, whatever their size and timestamp say"
        );
        assert!(listener.apply(replacement));
        assert_eq!(presented_leaf(&listener), leaf_of(&second.certificate));
    }

    #[nervix_primitives::test]
    async fn interconnect_files_that_cannot_be_read_are_named_by_their_role() {
        let files = test_tls_files("session", &node_named("node-1"));
        let paths = InterconnectTlsPaths {
            ca: files.ca.clone(),
            certificate: files.certificate.clone(),
            private_key: files.private_key.with_file_name("unavailable.pem"),
        };
        let Err(error) = paths.read().await else {
            panic!("a missing private key cannot be read");
        };
        assert!(matches!(
            error.current_context(),
            InterconnectCredentialsError::Read {
                file: TlsFileKind::PrivateKey
            }
        ));
        assert!(matches!(error.downcast_ref::<io::Error>(),
            Some(cause) if cause.kind() == io::ErrorKind::NotFound));
    }

    #[nervix_primitives::test]
    async fn grpc_tls_loads_operator_material() {
        let files = test_tls_files("session", &node_named("node-1"));
        let result = load_grpc_tls_server_config(&files.certificate, &files.private_key).await;
        assert!(result.is_ok(), "{result:?}");
    }

    #[nervix_primitives::test]
    async fn a_listener_presents_the_certificate_it_checked_once_applied_and_nothing_read_after() {
        let first = test_tls_files("session", &node_named("node-1"));
        let second = test_tls_files("session", &node_named("node-1"));
        let third = test_tls_files("session", &node_named("node-1"));
        let listener = ListenerCertificate::load(
            ListenerCertificateFiles {
                certificate: first.certificate.clone(),
                private_key: first.private_key.clone(),
            },
            Default::default(),
        )
        .await
        .expect("the first files form a certificate");
        let original = leaf_of(&first.certificate);
        assert_eq!(presented_leaf(&listener), original);

        let unchanged = listener.check().await.expect("the same files pass");
        assert!(matches!(unchanged, ListenerCertificateCandidate::Unchanged));
        assert!(!listener.apply(unchanged), "unchanged files change nothing");

        std::fs::copy(&second.certificate, &first.certificate).expect("replace the certificate");
        std::fs::copy(&second.private_key, &first.private_key).expect("replace the key");
        let replacement = listener.check().await.expect("the replacement passes");
        assert_eq!(
            presented_leaf(&listener),
            original,
            "a checked replacement changes nothing before it is applied"
        );
        // Files replaced again between the check and the apply are not what the apply presents.
        std::fs::copy(&third.certificate, &first.certificate).expect("replace the certificate");
        std::fs::copy(&third.private_key, &first.private_key).expect("replace the key");
        assert!(listener.apply(replacement));
        assert_eq!(presented_leaf(&listener), leaf_of(&second.certificate));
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
            load_grpc_tls_server_config(&missing, &files.private_key).await,
            TlsFileKind::Certificate,
        );
    }

    #[nervix_primitives::test]
    async fn grpc_tls_missing_private_key_retains_io_cause() {
        let files = test_tls_files("session", &node_named("node-1"));
        let missing = files.private_key.with_file_name("unavailable.pem");
        assert_grpc_tls_read_failure(
            load_grpc_tls_server_config(&files.certificate, &missing).await,
            TlsFileKind::PrivateKey,
        );
    }

    #[nervix_primitives::test]
    async fn grpc_tls_requires_a_nonempty_certificate_chain() -> io::Result<()> {
        let files = test_tls_files("session", &node_named("node-1"));
        std::fs::write(&files.certificate, b"")?;
        let Err(error) = load_grpc_tls_server_config(&files.certificate, &files.private_key).await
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
        let Err(error) = load_grpc_tls_server_config(&files.certificate, &files.private_key).await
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
        let Err(error) = load_grpc_tls_server_config(&files.certificate, &files.private_key).await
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
        let Err(error) = load_grpc_tls_server_config(&files.certificate, &files.private_key).await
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
        let Err(error) = load_grpc_tls_server_config(&files.certificate, &other.private_key).await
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
            certificates.latest().await,
            None,
            "a listener that attempted nothing has no installation to report"
        );
        certificates
            .install(5, &first, &BTreeSet::new())
            .await
            .expect("the first version's bundle loads");
        assert_eq!(
            certificates.latest().await,
            Some(HttpsListenerInstallation::Installed { revision: 5 })
        );
        let presented = certificates
            .server_config()
            .expect("the TLS VHOST is presented");

        certificates
            .install(6, &first, &BTreeSet::new())
            .await
            .expect("an unchanged VHOST set installs without reloading");
        let unchanged = certificates
            .server_config()
            .expect("the TLS VHOST is still presented");
        assert!(StdArc::ptr_eq(&presented, &unchanged));

        let error = certificates
            .install(7, &second, &BTreeSet::new())
            .await
            .expect_err("the second version has no bundle on this node");
        assert!(
            format!("{error:#}").contains(
                "failed to load TLS resource 'tls_bundle@2' for VHOST 'edge' in domain 'orders'"
            ),
            "{error:#}"
        );
        let Some(HttpsListenerInstallation::Failed { revision, reason }) =
            certificates.latest().await
        else {
            panic!("the failed installation is the latest one");
        };
        assert_eq!(revision, 7);
        assert!(reason.contains("tls_bundle@2"), "{reason}");
        let kept = certificates
            .server_config()
            .expect("the previous certificates stay presented");
        assert!(StdArc::ptr_eq(&presented, &kept));

        certificates
            .install(6, &first, &BTreeSet::new())
            .await
            .expect("an older runtime state is ignored");
        write_test_bundle(&service.inner.resource_store, 2);
        certificates
            .install(7, &second, &BTreeSet::new())
            .await
            .expect("an attempted revision is not attempted again");
        assert!(
            matches!(
                certificates.latest().await,
                Some(HttpsListenerInstallation::Failed { revision: 7, .. })
            ),
            "neither the older state nor the attempted revision replaces the failure of revision 7"
        );
        certificates
            .install(8, &second, &BTreeSet::new())
            .await
            .expect("the next revision attempts the installation again");
        assert_eq!(
            certificates.latest().await,
            Some(HttpsListenerInstallation::Installed { revision: 8 })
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
            .install(3, &schedule, &BTreeSet::new())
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
        let Some(HttpsListenerInstallation::Failed { revision, reason }) =
            certificates.latest().await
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
            .install(1, &with_tls, &BTreeSet::new())
            .await
            .expect("the bundle loads");
        assert!(certificates.server_config().is_some());
        certificates
            .install(2, &without_tls, &BTreeSet::new())
            .await
            .expect("a VHOST without TLS needs no certificate");

        assert!(certificates.server_config().is_none());
        assert_eq!(
            certificates.latest().await,
            Some(HttpsListenerInstallation::Installed { revision: 2 })
        );

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    /// Writes a usable bundle, whose certificate names `hostname`, into version 1 of `domain`'s
    /// `tls_bundle` resource and returns that certificate.
    fn write_bundle_naming(
        resource_store: &ResourceStore,
        domain: &str,
        hostname: &str,
    ) -> CertificateDer<'static> {
        write_bundle_version_naming(resource_store, domain, 1, hostname)
    }

    /// Writes a usable bundle, whose certificate names `hostname`, into `version` of `domain`'s
    /// `tls_bundle` resource and returns that certificate.
    fn write_bundle_version_naming(
        resource_store: &ResourceStore,
        domain: &str,
        version: u64,
        hostname: &str,
    ) -> CertificateDer<'static> {
        let identity = rcgen::generate_simple_self_signed(vec![hostname.to_owned()])
            .expect("the fixture certificate is generated");
        let content = resource_store.content_root(&ResourceId::new(
            named(domain),
            named("tls_bundle"),
            version,
        ));
        std::fs::create_dir_all(&content).expect("the fixture bundle directory is created");
        // The certificate signs itself, so it is its own authority.
        for path in [VHOST_TLS_CA_PATH, VHOST_TLS_CERT_PATH] {
            std::fs::write(content.join(path), identity.cert.pem())
                .expect("the fixture certificate is written");
        }
        std::fs::write(
            content.join(VHOST_TLS_KEY_PATH),
            identity.key_pair.serialize_pem(),
        )
        .expect("the fixture private key is written");
        identity.cert.der().clone()
    }

    /// A client that keeps its TLS sessions and trusts exactly the certificates it was given.
    struct ListenerClient(StdArc<ClientConfig>);

    impl ListenerClient {
        fn trusting(certificates: &[&CertificateDer<'static>]) -> Self {
            let mut roots = RootCertStore::empty();
            for certificate in certificates {
                roots
                    .add(CertificateDer::clone(certificate))
                    .expect("a self-signed certificate is its own trust anchor");
            }
            let provider = nervix_crypto::tls::outward_tls_provider().rustls();
            let config = ClientConfig::builder_with_provider(StdArc::new(provider))
                .with_safe_default_protocol_versions()
                .expect("the outward provider supports the default TLS versions")
                .with_root_certificates(roots)
                .with_no_client_auth();
            Self(StdArc::new(config))
        }

        /// How the listener answers a new connection for `hostname`, absent where it has no
        /// certificate for the hostname and refuses the connection.
        fn connect(
            &self,
            certificates: &HttpsListenerCertificates,
            hostname: &str,
        ) -> Option<Connected> {
            let server_config = certificates.server_config()?;
            let server_name = ServerName::try_from(hostname.to_owned())
                .expect("the fixture hostname is a server name");
            let mut client = ClientConnection::new(self.0.clone(), server_name)
                .expect("the client configuration is complete");
            let mut server = ServerConnection::new(server_config)
                .expect("the listener configuration is complete");
            while client.is_handshaking() || server.is_handshaking() {
                if deliver(&mut client, &mut server).is_err() {
                    return None;
                }
                deliver(&mut server, &mut client)
                    .expect("the client trusts every certificate of its test");
            }
            let chain = client
                .peer_certificates()
                .expect("a completed handshake authenticated the listener");
            Some(Connected {
                certificate: chain[0].clone(),
                resumed: client.handshake_kind() == Some(HandshakeKind::Resumed),
            })
        }
    }

    /// One connection the listener accepted.
    #[derive(Debug, PartialEq, Eq)]
    struct Connected {
        certificate: CertificateDer<'static>,
        /// Whether it resumed the session of an earlier connection, which the certificate of that
        /// connection authenticated.
        resumed: bool,
    }

    impl Connected {
        fn anew(certificate: &CertificateDer<'static>) -> Self {
            Self {
                certificate: certificate.clone(),
                resumed: false,
            }
        }
    }

    /// Hands `to` every TLS record `from` holds for it.
    fn deliver<From, To>(
        from: &mut ConnectionCommon<From>,
        to: &mut ConnectionCommon<To>,
    ) -> Result<(), rustls::Error> {
        let mut records = Vec::new();
        while from.wants_write() {
            from.write_tls(&mut records)
                .expect("writing TLS records into memory cannot fail");
        }
        let mut unread = records.as_slice();
        while !unread.is_empty() {
            to.read_tls(&mut unread)
                .expect("TLS records are readable from memory");
            to.process_new_packets()?;
        }
        Ok(())
    }

    /// The hostname passes to another domain while this node still answers it with the routes of the
    /// first one. The revision is installed and reported at once, and new connections get the
    /// certificate that belongs to those routes until the node switched them.
    #[nervix_primitives::test]
    async fn a_held_hostname_presents_its_previous_certificate_until_it_switches() {
        let TestService { service, path, .. } = build_test_service(false).await;
        let certificates = service.inner.https_certificates.clone();
        let resource_store = &service.inner.resource_store;
        let given = write_bundle_naming(resource_store, "orders", "shop.example.com");
        let claimed = write_bundle_naming(resource_store, "billing", "shop.example.com");
        let beside = write_bundle_naming(resource_store, "parcels", "depot.example.com");
        let client = ListenerClient::trusting(&[&given, &claimed, &beside]);
        let before = cluster_schedule(vec![(
            "orders",
            vec![vhost("edge", "shop.example.com", Some(1))],
        )]);
        let after = cluster_schedule(vec![
            ("billing", vec![vhost("edge", "Shop.Example.com", Some(1))]),
            ("parcels", vec![vhost("edge", "depot.example.com", Some(1))]),
        ]);
        let held = BTreeSet::from(["shop.example.com".to_owned()]);
        let released = BTreeSet::new();

        certificates
            .install(1, &before, &released)
            .await
            .expect("the bundle of the first owner loads");
        assert_eq!(
            client.connect(&certificates, "shop.example.com"),
            Some(Connected::anew(&given))
        );
        assert_eq!(
            client.connect(&certificates, "shop.example.com"),
            Some(Connected {
                certificate: given.clone(),
                resumed: true,
            }),
            "the client resumes its session as long as the presented certificates stay"
        );

        certificates
            .install(2, &after, &held)
            .await
            .expect("the bundles of the next owners load");
        assert_eq!(
            certificates.latest().await,
            Some(HttpsListenerInstallation::Installed { revision: 2 })
        );
        assert_eq!(
            client.connect(&certificates, "shop.example.com"),
            Some(Connected::anew(&given))
        );
        assert_eq!(
            client.connect(&certificates, "depot.example.com"),
            Some(Connected::anew(&beside)),
            "a hostname that no previous owner answers presents its certificate at once"
        );

        certificates.present(&released).await;
        assert_eq!(
            client.connect(&certificates, "shop.example.com"),
            Some(Connected::anew(&claimed)),
            "no session of the first owner's certificate reaches the next owner"
        );
        let switched = certificates
            .server_config()
            .expect("both hostnames are presented");
        certificates.present(&released).await;
        let unchanged = certificates
            .server_config()
            .expect("both hostnames are presented");
        assert!(StdArc::ptr_eq(&switched, &unchanged));

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    /// One owner of the hostname has TLS and the other has none, in both orders. The listener
    /// presents a certificate for it exactly while the owner that has one answers it.
    #[nervix_primitives::test]
    async fn a_held_hostname_gains_or_loses_tls_when_it_switches() {
        let TestService { service, path, .. } = build_test_service(false).await;
        let resource_store = &service.inner.resource_store;
        let secured = write_bundle_naming(resource_store, "orders", "shop.example.com");
        let client = ListenerClient::trusting(&[&secured]);
        let with_tls = cluster_schedule(vec![(
            "orders",
            vec![vhost("edge", "shop.example.com", Some(1))],
        )]);
        let without_tls = cluster_schedule(vec![(
            "billing",
            vec![vhost("edge", "shop.example.com", None)],
        )]);
        let held = BTreeSet::from(["shop.example.com".to_owned()]);
        let released = BTreeSet::new();
        let certificates = service.inner.https_certificates.clone();
        let presented = Some(Connected::anew(&secured));

        certificates
            .install(1, &with_tls, &released)
            .await
            .expect("the bundle loads");
        certificates
            .install(2, &without_tls, &held)
            .await
            .expect("a VHOST without TLS needs no certificate");
        assert_eq!(client.connect(&certificates, "shop.example.com"), presented);
        certificates.present(&released).await;
        assert!(certificates.server_config().is_none());

        certificates
            .install(3, &with_tls, &held)
            .await
            .expect("the bundle loads again");
        assert!(
            certificates.server_config().is_none(),
            "the owner that still answers the hostname has no certificate for it"
        );
        certificates.present(&released).await;
        assert_eq!(client.connect(&certificates, "shop.example.com"), presented);

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    /// The domain that still answers the hostname renews its certificate while the next owner's is
    /// already loaded. New connections get the renewed one at once, and the next owner's only once
    /// the node switched the routes.
    #[nervix_primitives::test]
    async fn a_held_hostname_presents_the_renewed_certificate_of_the_domain_that_answers_it() {
        let TestService { service, path, .. } = build_test_service(false).await;
        let certificates = service.inner.https_certificates.clone();
        let resource_store = &service.inner.resource_store;
        let hostname = "shop.example.com";
        let given = write_bundle_naming(resource_store, "orders", hostname);
        let renewed = write_bundle_version_naming(resource_store, "orders", 2, hostname);
        let claimed = write_bundle_naming(resource_store, "parcels", hostname);
        let client = ListenerClient::trusting(&[&given, &renewed, &claimed]);
        let presenting = |version: u64| ("orders", vec![vhost("edge", hostname, Some(version))]);
        let claiming = || ("parcels", vec![vhost("edge", hostname, Some(1))]);
        let held = BTreeSet::from([hostname.to_owned()]);

        certificates
            .install(1, &cluster_schedule(vec![presenting(1)]), &BTreeSet::new())
            .await
            .expect("the bundle of the first owner loads");
        certificates
            .install(2, &cluster_schedule(vec![presenting(1), claiming()]), &held)
            .await
            .expect("the bundles of both owners load");
        assert_eq!(
            client.connect(&certificates, hostname),
            Some(Connected::anew(&given))
        );

        certificates
            .install(3, &cluster_schedule(vec![presenting(2), claiming()]), &held)
            .await
            .expect("the renewed bundle loads");
        assert_eq!(
            client.connect(&certificates, hostname),
            Some(Connected::anew(&renewed))
        );

        certificates.present(&BTreeSet::new()).await;
        assert_eq!(
            client.connect(&certificates, hostname),
            Some(Connected::anew(&claimed))
        );

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }

    /// A later revision whose installation fails while the hostname is held changes nothing that is
    /// presented, and the hostname still gets the certificate loaded for its next owner.
    #[nervix_primitives::test]
    async fn a_held_hostname_switches_to_the_loaded_certificate_after_a_failed_installation() {
        let TestService { service, path, .. } = build_test_service(false).await;
        let certificates = service.inner.https_certificates.clone();
        let resource_store = &service.inner.resource_store;
        let given = write_bundle_naming(resource_store, "orders", "shop.example.com");
        let claimed = write_bundle_naming(resource_store, "billing", "shop.example.com");
        let client = ListenerClient::trusting(&[&given, &claimed]);
        let first_owner = cluster_schedule(vec![(
            "orders",
            vec![vhost("edge", "shop.example.com", Some(1))],
        )]);
        let next_owner = cluster_schedule(vec![(
            "billing",
            vec![vhost("edge", "shop.example.com", Some(1))],
        )]);
        let unavailable = cluster_schedule(vec![(
            "billing",
            vec![vhost("edge", "shop.example.com", Some(2))],
        )]);
        let held = BTreeSet::from(["shop.example.com".to_owned()]);

        certificates
            .install(1, &first_owner, &BTreeSet::new())
            .await
            .expect("the bundle of the first owner loads");
        certificates
            .install(2, &next_owner, &held)
            .await
            .expect("the bundle of the next owner loads");
        let error = certificates
            .install(3, &unavailable, &held)
            .await
            .expect_err("the second version has no bundle on this node");
        assert!(format!("{error:#}").contains("tls_bundle@2"), "{error:#}");
        assert_eq!(
            client.connect(&certificates, "shop.example.com"),
            Some(Connected::anew(&given))
        );
        certificates.present(&BTreeSet::new()).await;
        assert_eq!(
            client.connect(&certificates, "shop.example.com"),
            Some(Connected::anew(&claimed))
        );

        drop(service);
        std::fs::remove_dir_all(&path).expect("the test database directory is removed");
    }
}
