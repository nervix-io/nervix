//! Cluster and node identity carried by the mandatory interconnect certificate.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Loading cluster trust and its fingerprint, TLS 1.3 configuration, certificate SAN
//!   identity, and the identity and join terms a transport binds as.
//! - **Depends on.** Shared node names, the cryptography boundary and X.509/TLS primitives.
//! - **Must not know.** HTTP/2 pools, request routing, or runtime operations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeSet, io, net::IpAddr, path::Path};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::{
    digest::{Sha256, sha256},
    tls::{interconnect_provider, interconnect_requires_post_quantum_credentials},
};
use nervix_models::{
    ClusterNodeName, MAX_NAME_LEN, PrerequisiteTimings, RaftLogDurability, TrustRootFingerprint,
};
use nervix_primitives::sync::StdArc;
use percent_encoding::percent_decode_str;
use rustls::{
    CertificateError, ClientConfig, RootCertStore, ServerConfig,
    client::verify_server_cert_signed_by_trust_anchor,
    crypto::WebPkiSupportedAlgorithms,
    pki_types::{CertificateDer, PrivateKeyDer, alg_id},
    server::{ParsedCertificate, WebPkiClientVerifier, danger::ClientCertVerifier},
};
use rustls_pki_types::pem::{Error as PemError, PemObject};
use thiserror::Error;
use url::Url;
use x509_parser::{
    asn1_rs::Oid,
    extensions::GeneralName,
    prelude::{FromDer as _, X509Certificate},
};

use super::{
    CertificatePathFailure, TlsConfigError, TlsPemFailureKind, TlsPemFileKind, TlsRole,
    TransportClock,
};

const INTERCONNECT_ALPN: &[u8] = b"h2";

/// The most bytes a cluster identifier may have.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a cluster identifier follows the 1 to 128 byte rule every Nervix name shares, \
                  and a gossip Syn carries it whole beside the digest"
    )
)]
pub const MAX_CLUSTER_ID_BYTES: usize = MAX_NAME_LEN;

/// Why a string is not a cluster identifier.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "cluster identifier construction returns pure length validation refusals"
    )
)]
pub enum ClusterIdError {
    #[error("cluster identifier must not be empty")]
    Empty,
    #[error("cluster identifier is {actual} bytes, above the {max} bytes it may have")]
    TooLong { max: usize, actual: usize },
}

/// Refuses a cluster identifier that is empty or longer than [`MAX_CLUSTER_ID_BYTES`].
pub fn validate_cluster_id(cluster_id: &str) -> Result<(), ClusterIdError> {
    if cluster_id.is_empty() {
        return Err(ClusterIdError::Empty);
    }
    if cluster_id.len() > MAX_CLUSTER_ID_BYTES {
        return Err(ClusterIdError::TooLong {
            max: MAX_CLUSTER_ID_BYTES,
            actual: cluster_id.len(),
        });
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CertificateIdentity {
    pub(crate) cluster_id: String,
    pub(crate) node_id: ClusterNodeName,
    pub(crate) not_before_unix_seconds: i64,
    pub(crate) not_after_unix_seconds: i64,
    dns_names: Vec<String>,
    ip_addresses: Vec<IpAddr>,
}

impl CertificateIdentity {
    pub(crate) fn from_certificate(
        certificate: &CertificateDer<'_>,
    ) -> Result<Self, Report<TlsConfigError>> {
        let parsed = parse_x509_certificate(certificate)?;
        Self::from_parsed(&parsed)
    }

    fn from_parsed(parsed: &X509Certificate<'_>) -> Result<Self, Report<TlsConfigError>> {
        let san = parsed
            .subject_alternative_name()
            .map_err(|error| TlsConfigError::InvalidCertificate(error.to_string()))?
            .ok_or(TlsConfigError::MissingSubjectAlternativeName)?;

        let mut identity = None;
        let mut dns_names = Vec::new();
        let mut ip_addresses = Vec::new();
        for name in &san.value.general_names {
            match name {
                GeneralName::URI(uri) => {
                    let parsed_identity = parse_identity_uri(uri)?;
                    if identity.replace(parsed_identity).is_some() {
                        return Err(Report::new(TlsConfigError::MultipleIdentityUris));
                    }
                }
                GeneralName::DNSName(name) => dns_names.push(name.to_ascii_lowercase()),
                GeneralName::IPAddress(bytes) => match *bytes {
                    [a, b, c, d] => {
                        ip_addresses.push(IpAddr::from([*a, *b, *c, *d]));
                    }
                    [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p] => {
                        ip_addresses.push(IpAddr::from([
                            *a, *b, *c, *d, *e, *f, *g, *h, *i, *j, *k, *l, *m, *n, *o, *p,
                        ]));
                    }
                    _ => return Err(Report::new(TlsConfigError::InvalidEndpointSan)),
                },
                _ => {}
            }
        }
        let (cluster_id, node_id) = identity.ok_or(TlsConfigError::MissingIdentityUri)?;
        Ok(Self {
            cluster_id,
            node_id,
            not_before_unix_seconds: parsed.validity().not_before.timestamp(),
            not_after_unix_seconds: parsed.validity().not_after.timestamp(),
            dns_names,
            ip_addresses,
        })
    }

    pub(crate) fn validate_local(
        &self,
        cluster_id: &str,
        node_id: &ClusterNodeName,
        advertised_host: &str,
    ) -> Result<(), Report<TlsConfigError>> {
        if self.cluster_id != cluster_id {
            return Err(Report::new(TlsConfigError::ClusterIdentityMismatch {
                expected: cluster_id.to_string(),
                actual: self.cluster_id.clone(),
            }));
        }
        if &self.node_id != node_id {
            return Err(Report::new(TlsConfigError::NodeIdentityMismatch {
                expected: node_id.clone(),
                actual: self.node_id.clone(),
            }));
        }
        if !self.matches_endpoint(advertised_host) {
            return Err(Report::new(TlsConfigError::EndpointIdentityMismatch {
                endpoint: advertised_host.to_string(),
            }));
        }
        Ok(())
    }

    pub(crate) fn matches_endpoint(&self, host: &str) -> bool {
        let host = host.trim_matches(['[', ']']);
        if let Ok(ip) = host.parse::<IpAddr>() {
            return self.ip_addresses.contains(&ip);
        }
        self.dns_names
            .iter()
            .any(|candidate| candidate.eq_ignore_ascii_case(host))
    }
}

fn parse_x509_certificate<'a>(
    certificate: &'a CertificateDer<'_>,
) -> Result<X509Certificate<'a>, Report<TlsConfigError>> {
    let (_, parsed) = X509Certificate::from_der(certificate.as_ref())
        .map_err(|error| TlsConfigError::InvalidCertificate(error.to_string()))?;
    Ok(parsed)
}

fn require_mldsa65(
    certificate: &X509Certificate<'_>,
    algorithm: &Oid<'_>,
    file: TlsPemFileKind,
) -> Result<(), Report<TlsConfigError>> {
    let identifiers = [
        &certificate.public_key().algorithm,
        &certificate.tbs_certificate.signature,
        &certificate.signature_algorithm,
    ];
    for identifier in identifiers {
        if &identifier.algorithm != algorithm || identifier.parameters.is_some() {
            return Err(Report::new(TlsConfigError::FipsCertificateAlgorithm {
                file,
            }));
        }
    }
    Ok(())
}

fn require_fips_certificate_algorithms(
    leaf: &X509Certificate<'_>,
    intermediates: &[CertificateDer<'_>],
    trust_anchors: &[CertificateDer<'_>],
) -> Result<(), Report<TlsConfigError>> {
    let identifier = alg_id::ML_DSA_65;
    let (_, algorithm) = Oid::from_der(identifier.as_ref())
        .assured("rustls names ML-DSA-65 with a DER-encoded object identifier");
    require_mldsa65(leaf, &algorithm, TlsPemFileKind::NodeCertificate)?;
    for cert in intermediates {
        let parsed = parse_x509_certificate(cert)?;
        require_mldsa65(&parsed, &algorithm, TlsPemFileKind::NodeCertificate)?;
    }
    for cert in trust_anchors {
        let parsed = parse_x509_certificate(cert)?;
        require_mldsa65(&parsed, &algorithm, TlsPemFileKind::CaCertificate)?;
    }
    Ok(())
}

/// Verify the node certificate as each peer holding `roots` verifies it: as a TLS client through
/// `verifier`, the one the bundle's server side runs, and as a TLS server through the path check
/// the client side's verifier makes before it compares names. The leaf must reach one of `roots`
/// through `intermediates` with the permitted `signatures`, carry the purpose of each role, and be
/// valid with its whole path at the bundle clock's current time.
fn verify_local_certificate_path(
    leaf: &CertificateDer<'_>,
    intermediates: &[CertificateDer<'_>],
    roots: &RootCertStore,
    verifier: &dyn ClientCertVerifier,
    clock: &TransportClock,
    signatures: WebPkiSupportedAlgorithms,
) -> Result<(), Report<TlsConfigError>> {
    let now = clock
        .provider()
        .current_time()
        .ok_or(TlsConfigError::ClockUnavailable)?;
    verifier
        .verify_client_cert(leaf, intermediates, now)
        .map_err(|error| local_path_refusal(TlsRole::Client, error))?;
    let parsed = ParsedCertificate::try_from(leaf)
        .map_err(|error| local_path_refusal(TlsRole::Server, error))?;
    verify_server_cert_signed_by_trust_anchor(&parsed, roots, intermediates, now, signatures.all)
        .map_err(|error| local_path_refusal(TlsRole::Server, error))
}

/// The typed refusal of a local path that does not verify for `role`. The verifier's error stays
/// beneath it: it names categories, times and purposes, never certificate or key bytes.
fn local_path_refusal(role: TlsRole, error: rustls::Error) -> Report<TlsConfigError> {
    let failure = certificate_path_failure(&error);
    Report::new(error).change_context(TlsConfigError::LocalCertificatePath { role, failure })
}

fn certificate_path_failure(error: &rustls::Error) -> CertificatePathFailure {
    let rustls::Error::InvalidCertificate(error) = error else {
        return CertificatePathFailure::Invalid;
    };
    match error {
        CertificateError::UnknownIssuer => CertificatePathFailure::UnknownIssuer,
        CertificateError::Expired | CertificateError::ExpiredContext { .. } => {
            CertificatePathFailure::Expired
        }
        CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => {
            CertificatePathFailure::NotValidYet
        }
        CertificateError::InvalidPurpose | CertificateError::InvalidPurposeContext { .. } => {
            CertificatePathFailure::InvalidPurpose
        }
        CertificateError::BadSignature => CertificatePathFailure::BadSignature,
        CertificateError::UnsupportedSignatureAlgorithmContext { .. }
        | CertificateError::UnsupportedSignatureAlgorithmForPublicKeyContext { .. } => {
            CertificatePathFailure::UnsupportedSignatureAlgorithm
        }
        // Encoding, critical extensions, revocation, names and verifier-specific refusals: the
        // path is unusable, and the verifier's error beneath names which.
        _ => CertificatePathFailure::Invalid,
    }
}

fn parse_identity_uri(raw: &str) -> Result<(String, ClusterNodeName), Report<TlsConfigError>> {
    let uri = Url::parse(raw).map_err(|error| TlsConfigError::InvalidIdentityUri {
        uri: raw.to_string(),
        reason: error.to_string(),
    })?;
    if uri.scheme() != "nervix" || uri.host_str() != Some("cluster") {
        return Err(Report::new(TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: "expected nervix://cluster/<cluster-id>/node/<node-id>".to_string(),
        }));
    }
    if !uri.username().is_empty()
        || uri.password().is_some()
        || uri.port().is_some()
        || uri.query().is_some()
        || uri.fragment().is_some()
    {
        return Err(Report::new(TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: "identity URI cannot contain user-info, a port, query, or fragment".to_string(),
        }));
    }
    let segments = uri
        .path_segments()
        .ok_or_else(|| TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: "identity URI has no path segments".to_string(),
        })?
        .collect::<Vec<_>>();
    let [cluster_segment, "node", node_segment] = segments.as_slice() else {
        return Err(Report::new(TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: "expected exactly /<cluster-id>/node/<node-id>".to_string(),
        }));
    };
    let cluster_id = percent_decode_str(cluster_segment)
        .decode_utf8()
        .map_err(|error| TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: error.to_string(),
        })?
        .into_owned();
    if cluster_id.is_empty() {
        return Err(Report::new(TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: "cluster identity is empty".to_string(),
        }));
    }
    let node_raw = percent_decode_str(node_segment)
        .decode_utf8()
        .map_err(|error| TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: error.to_string(),
        })?;
    let node_id = ClusterNodeName::parse(node_raw.as_ref()).map_err(|error| {
        TlsConfigError::InvalidIdentityUri {
            uri: raw.to_string(),
            reason: error.to_string(),
        }
    })?;
    Ok((cluster_id, node_id))
}

/// Who one transport is: the cluster and node its certificate must name, the host it advertises,
/// which its certificate must also name, and the terms it joins the cluster with.
#[derive(Debug, Clone)]
pub struct TransportIdentity {
    pub cluster_id: String,
    pub node_id: ClusterNodeName,
    pub advertised_host: String,
    pub join_terms: JoinTerms,
}

/// The prerequisites a node brings that the transport does not own itself: the durability its
/// Raft log promises and its timings. The transport adds its cluster identity, the trust root of
/// its current credentials, the wire contract it speaks and the consensus floors of its executor,
/// and carries the whole record in every connection handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinTerms {
    pub durability: RaftLogDurability,
    pub timings: PrerequisiteTimings,
}

#[derive(Clone)]
pub struct TlsConfigBundle {
    pub(crate) client_config: StdArc<ClientConfig>,
    pub(crate) server_config: StdArc<ServerConfig>,
    pub(crate) certificate: CertificateIdentity,
    pub(crate) clock: TransportClock,
    pub(crate) trust_root: TrustRootFingerprint,
    /// The node certificate and the intermediates presented after it, in file order.
    local_chain: StdArc<[CertificateDer<'static>]>,
    /// The bundle's own trust anchors, which the local chain must reach.
    roots: StdArc<RootCertStore>,
    /// The verifier the server side runs on a peer's client certificate.
    client_verifier: StdArc<dyn ClientCertVerifier>,
    /// The signature algorithms the interconnect permits on a certificate path.
    signatures: WebPkiSupportedAlgorithms,
}

impl TlsConfigBundle {
    pub fn from_pem_files(
        ca_cert_path: impl AsRef<Path>,
        cert_path: impl AsRef<Path>,
        key_path: impl AsRef<Path>,
        clock: TransportClock,
    ) -> Result<Self, Report<TlsConfigError>> {
        nervix_crypto::tls::install_default_provider();

        let ca_certs = load_certificates(ca_cert_path.as_ref(), TlsPemFileKind::CaCertificate)?;
        let cert_chain = load_certificates(cert_path.as_ref(), TlsPemFileKind::NodeCertificate)?;
        let private_key = load_private_key(key_path.as_ref(), TlsPemFileKind::NodePrivateKey)?;

        Self::from_parts(ca_certs, cert_chain, private_key, clock)
    }

    /// Builds one immutable client/server TLS bundle from a consistent in-memory view of its PEM
    /// files. Callers that watch projected secrets can read all files before replacing a live
    /// bundle, without the parser reopening paths that may change between reads.
    ///
    /// `clock` judges certificate validity for Rustls verification on both sides of every
    /// handshake and for the transport's own validity and expiry checks.
    pub fn from_pem(
        ca_cert_pem: &[u8],
        cert_pem: &[u8],
        key_pem: &[u8],
        clock: TransportClock,
    ) -> Result<Self, Report<TlsConfigError>> {
        nervix_crypto::tls::install_default_provider();

        let ca_certs = load_certificates_from_pem(ca_cert_pem, TlsPemFileKind::CaCertificate)?;
        let cert_chain = load_certificates_from_pem(cert_pem, TlsPemFileKind::NodeCertificate)?;
        let private_key = load_private_key_from_pem(key_pem, TlsPemFileKind::NodePrivateKey)?;

        Self::from_parts(ca_certs, cert_chain, private_key, clock)
    }

    fn from_parts(
        ca_certs: Vec<CertificateDer<'static>>,
        cert_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
        clock: TransportClock,
    ) -> Result<Self, Report<TlsConfigError>> {
        let (leaf, intermediates) = cert_chain
            .split_first()
            .verified("the PEM loaders refuse an empty node certificate chain");
        let parsed = parse_x509_certificate(leaf)?;
        let certificate = CertificateIdentity::from_parsed(&parsed)?;
        if interconnect_requires_post_quantum_credentials() {
            require_fips_certificate_algorithms(&parsed, intermediates, &ca_certs)?;
        }
        let trust_root = trust_root_fingerprint(&ca_certs);
        let mut roots = RootCertStore::empty();
        for cert in ca_certs {
            roots.add(cert).map_err(TlsConfigError::from)?;
        }
        let roots = StdArc::new(roots);
        let crypto = interconnect_provider().change_context(TlsConfigError::AlgorithmPolicy)?;
        let verifier = WebPkiClientVerifier::builder_with_provider(
            StdArc::clone(&roots),
            StdArc::clone(crypto),
        )
        .build()
        .map_err(|error| TlsConfigError::Io(io::Error::other(error.to_string())))?;

        // Rustls refuses a private key that does not match the node certificate here.
        let mut client_config =
            ClientConfig::builder_with_details(StdArc::clone(crypto), clock.provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .map_err(TlsConfigError::from)?
                .with_root_certificates(StdArc::clone(&roots))
                .with_client_auth_cert(cert_chain.clone(), private_key.clone_key())
                .map_err(TlsConfigError::from)?;
        client_config.alpn_protocols = vec![INTERCONNECT_ALPN.to_vec()];

        let mut server_config =
            ServerConfig::builder_with_details(StdArc::clone(crypto), clock.provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .map_err(TlsConfigError::from)?
                .with_client_cert_verifier(StdArc::clone(&verifier))
                .with_single_cert(cert_chain.clone(), private_key)
                .map_err(TlsConfigError::from)?;
        server_config.alpn_protocols = vec![INTERCONNECT_ALPN.to_vec()];

        Ok(Self {
            client_config: StdArc::new(client_config),
            server_config: StdArc::new(server_config),
            certificate,
            clock,
            trust_root,
            local_chain: cert_chain.into(),
            roots,
            client_verifier: verifier,
            signatures: crypto.signature_verification_algorithms,
        })
    }

    /// Accept this bundle as the credentials of the node `identity` names, judged by the bundle's
    /// clock now, or refuse it with the first check it fails. Its node certificate must:
    ///
    /// - name `identity`'s cluster, node and advertised host;
    /// - be inside its validity window;
    /// - reach one of the bundle's own trust anchors through the intermediates presented after it,
    ///   with the interconnect's permitted signature algorithms, for both TLS roles, with the
    ///   purpose of each and every certificate on the path valid, exactly as a peer holding the
    ///   same anchors verifies it.
    ///
    /// Building the bundle already refused malformed PEM, a key that does not match the
    /// certificate and, in the FIPS build, any algorithm other than ML-DSA-65. Startup checks a
    /// bundle here before the transport binds and a replacement before it is published, and the
    /// transport checks again at both points, so credentials peers would refuse never replace a
    /// node's working ones.
    pub fn validate_local(
        &self,
        identity: &TransportIdentity,
    ) -> Result<(), Report<TlsConfigError>> {
        self.validate_local_as(
            &identity.cluster_id,
            &identity.node_id,
            &identity.advertised_host,
        )
    }

    pub(crate) fn validate_local_as(
        &self,
        cluster_id: &str,
        node_id: &ClusterNodeName,
        advertised_host: &str,
    ) -> Result<(), Report<TlsConfigError>> {
        self.certificate
            .validate_local(cluster_id, node_id, advertised_host)?;
        self.clock.ensure_current(&self.certificate)?;
        let (leaf, intermediates) = self
            .local_chain
            .split_first()
            .verified("a bundle keeps the non-empty node certificate chain it was built from");
        verify_local_certificate_path(
            leaf,
            intermediates,
            &self.roots,
            self.client_verifier.as_ref(),
            &self.clock,
            self.signatures,
        )
    }

    /// The fingerprint of the trust anchors this bundle verifies peers against.
    pub fn trust_root(&self) -> TrustRootFingerprint {
        self.trust_root
    }
}

/// The SHA-256 digest over the sorted SHA-256 digests of every trust anchor's DER encoding, so the
/// same set of anchors gives the same fingerprint whatever order its file lists them in.
fn trust_root_fingerprint(anchors: &[CertificateDer<'static>]) -> TrustRootFingerprint {
    let mut digests = BTreeSet::new();
    for anchor in anchors {
        let digest = sha256(anchor.as_ref());
        digests.insert(digest);
    }
    let mut hasher = Sha256::new();
    hasher.update(b"nervix/interconnect/trust-root\0");
    for digest in &digests {
        hasher.update(digest);
    }
    TrustRootFingerprint::from_digest(hasher.finish())
}

fn load_certificates(
    path: &Path,
    file: TlsPemFileKind,
) -> Result<Vec<CertificateDer<'static>>, Report<TlsConfigError>> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|error| map_pem_error(file, error))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| map_pem_error(file, error))?;
    if certs.is_empty() {
        return Err(Report::new(TlsConfigError::MissingCertificate { file }));
    }
    Ok(certs)
}

fn load_private_key(
    path: &Path,
    file: TlsPemFileKind,
) -> Result<PrivateKeyDer<'static>, Report<TlsConfigError>> {
    match PrivateKeyDer::from_pem_file(path) {
        Ok(key) => Ok(key),
        Err(PemError::NoItemsFound) => Err(Report::new(TlsConfigError::MissingPrivateKey { file })),
        Err(error) => Err(Report::new(map_pem_error(file, error))),
    }
}

fn load_certificates_from_pem(
    pem: &[u8],
    file: TlsPemFileKind,
) -> Result<Vec<CertificateDer<'static>>, Report<TlsConfigError>> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| map_pem_error(file, error))?;
    if certificates.is_empty() {
        return Err(Report::new(TlsConfigError::MissingCertificate { file }));
    }
    Ok(certificates)
}

fn load_private_key_from_pem(
    pem: &[u8],
    file: TlsPemFileKind,
) -> Result<PrivateKeyDer<'static>, Report<TlsConfigError>> {
    match PrivateKeyDer::from_pem_slice(pem) {
        Ok(key) => Ok(key),
        Err(PemError::NoItemsFound) => Err(Report::new(TlsConfigError::MissingPrivateKey { file })),
        Err(error) => Err(Report::new(map_pem_error(file, error))),
    }
}

fn map_pem_error(file: TlsPemFileKind, error: PemError) -> TlsConfigError {
    let kind = match error {
        PemError::NoItemsFound => TlsPemFailureKind::NoItemsFound,
        PemError::MissingSectionEnd { .. } => TlsPemFailureKind::MissingSectionEnd,
        PemError::IllegalSectionStart { .. } => TlsPemFailureKind::IllegalSectionStart,
        PemError::Base64Decode(_) => TlsPemFailureKind::Base64Decode,
        PemError::Io(error) => TlsPemFailureKind::Io(error.kind()),
        PemError::SectionTooLarge => TlsPemFailureKind::SectionTooLarge,
        _ => TlsPemFailureKind::Unclassified,
    };
    TlsConfigError::MalformedPem { file, kind }
}

#[cfg(test)]
mod tests {
    use std::io;

    use error_stack::Report;
    use rustls_pki_types::pem::Error as PemError;

    use super::{
        ClusterIdError, MAX_CLUSTER_ID_BYTES, TlsConfigBundle, certificate_path_failure,
        map_pem_error, parse_identity_uri, trust_root_fingerprint, validate_cluster_id,
    };
    use crate::{
        CertificatePathFailure, TlsConfigError, TlsPemFailureKind, TlsPemFileKind, TransportClock,
    };

    #[test]
    fn trust_fingerprints_match_fixed_vectors_and_treat_anchors_as_a_set() {
        use rustls_pki_types::CertificateDer;

        let a = CertificateDer::from(b"anchor a".to_vec());
        let b = CertificateDer::from(b"anchor b".to_vec());
        assert_eq!(
            trust_root_fingerprint(&[]).to_string(),
            "5b992be32569c77a8560f4389f2d6bec1e5129f291b59bf24aed8f7989f0139c"
        );
        assert_eq!(
            trust_root_fingerprint(std::slice::from_ref(&a)).to_string(),
            "5d157cc280f8141dc64f5a6972c0bbbf5019f6ea4a45f60928e41a35d8ba98a5"
        );
        let expected = "4fb926f856349e239b4d2d18f77a0cbdcefe0c30354d5cf045ae496ac0085610";
        assert_eq!(
            trust_root_fingerprint(&[a.clone(), b.clone()]).to_string(),
            expected
        );
        assert_eq!(
            trust_root_fingerprint(&[b, a.clone(), a]).to_string(),
            expected
        );
    }

    #[test]
    fn a_cluster_identifier_has_at_least_one_byte_and_at_most_the_largest_name() {
        for cluster_id in [
            "c".to_string(),
            "prod/eu-west 1".to_string(),
            "x".repeat(MAX_CLUSTER_ID_BYTES),
            // The bound counts bytes, and each of these letters takes two.
            "\u{e9}".repeat(MAX_CLUSTER_ID_BYTES / 2),
        ] {
            assert_eq!(validate_cluster_id(&cluster_id), Ok(()), "{cluster_id}");
        }
        assert_eq!(validate_cluster_id(""), Err(ClusterIdError::Empty));
        assert_eq!(
            validate_cluster_id(&"x".repeat(MAX_CLUSTER_ID_BYTES + 1)),
            Err(ClusterIdError::TooLong {
                max: MAX_CLUSTER_ID_BYTES,
                actual: MAX_CLUSTER_ID_BYTES + 1,
            })
        );
        assert_eq!(
            validate_cluster_id(&"\u{e9}".repeat(MAX_CLUSTER_ID_BYTES / 2 + 1)),
            Err(ClusterIdError::TooLong {
                max: MAX_CLUSTER_ID_BYTES,
                actual: MAX_CLUSTER_ID_BYTES + 2,
            })
        );
    }

    #[test]
    fn each_verifier_refusal_takes_its_path_failure_category() {
        use rustls::{CertificateError, Error as RustlsError};

        // The owner tests reach the categories webpki reports with their context; these are the
        // variants without it, the unsupported algorithms and the refusals no category names.
        let cases = [
            (
                CertificateError::UnknownIssuer,
                CertificatePathFailure::UnknownIssuer,
            ),
            (CertificateError::Expired, CertificatePathFailure::Expired),
            (
                CertificateError::NotValidYet,
                CertificatePathFailure::NotValidYet,
            ),
            (
                CertificateError::InvalidPurpose,
                CertificatePathFailure::InvalidPurpose,
            ),
            (
                CertificateError::BadSignature,
                CertificatePathFailure::BadSignature,
            ),
            (
                CertificateError::UnsupportedSignatureAlgorithmContext {
                    signature_algorithm_id: Vec::new(),
                    supported_algorithms: Vec::new(),
                },
                CertificatePathFailure::UnsupportedSignatureAlgorithm,
            ),
            (
                CertificateError::UnsupportedSignatureAlgorithmForPublicKeyContext {
                    signature_algorithm_id: Vec::new(),
                    public_key_algorithm_id: Vec::new(),
                },
                CertificatePathFailure::UnsupportedSignatureAlgorithm,
            ),
            (
                CertificateError::BadEncoding,
                CertificatePathFailure::Invalid,
            ),
            (CertificateError::Revoked, CertificatePathFailure::Invalid),
        ];
        for (refusal, expected) in cases {
            let error = RustlsError::InvalidCertificate(refusal);
            assert_eq!(certificate_path_failure(&error), expected, "{error:?}");
        }
        let general = RustlsError::General("the verifier failed".to_string());
        assert_eq!(
            certificate_path_failure(&general),
            CertificatePathFailure::Invalid
        );
    }

    #[test]
    fn identity_uri_rejects_components_outside_the_canonical_shape() {
        for uri in [
            "nervix://user@cluster/test/node/node-1",
            "nervix://cluster:443/test/node/node-1",
            "nervix://cluster/test/node/node-1?scope=other",
            "nervix://cluster/test/node/node-1#other",
        ] {
            assert!(
                parse_identity_uri(uri).is_err(),
                "noncanonical identity URI should be rejected: {uri}"
            );
        }
    }

    #[test]
    fn pem_diagnostics_do_not_include_input_bytes_or_file_paths() {
        let secret = "SECRET_CERTIFICATE_OR_KEY_MATERIAL";
        let samples = [
            (
                PemError::IllegalSectionStart {
                    line: secret.as_bytes().to_vec(),
                },
                TlsPemFileKind::CaCertificate,
                TlsPemFailureKind::IllegalSectionStart,
            ),
            (
                PemError::MissingSectionEnd {
                    end_marker: secret.as_bytes().to_vec(),
                },
                TlsPemFileKind::NodeCertificate,
                TlsPemFailureKind::MissingSectionEnd,
            ),
            (
                PemError::Base64Decode(secret.to_string()),
                TlsPemFileKind::NodePrivateKey,
                TlsPemFailureKind::Base64Decode,
            ),
            (
                PemError::Io(io::Error::other(secret)),
                TlsPemFileKind::NodePrivateKey,
                TlsPemFailureKind::Io(io::ErrorKind::Other),
            ),
        ];
        let byte_debug = format!("{:?}", secret.as_bytes());

        for (source, expected_file, expected_kind) in samples {
            let error = Report::new(map_pem_error(expected_file, source));
            assert!(matches!(
                error.current_context(),
                TlsConfigError::MalformedPem { file, kind }
                    if *file == expected_file && *kind == expected_kind
            ));
            for rendered in [format!("{error:#}"), format!("{error:?}")] {
                assert!(!rendered.contains(secret));
                assert!(!rendered.contains(&byte_debug));
            }
        }
    }

    #[test]
    fn bundle_loading_reports_the_malformed_component_without_its_contents() {
        let malformed_ca = b"-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n";
        let error =
            match TlsConfigBundle::from_pem(malformed_ca, b"", b"", TransportClock::system()) {
                Ok(_) => panic!("malformed CA input cannot form a TLS bundle"),
                Err(error) => error,
            };
        assert!(matches!(
            error.current_context(),
            TlsConfigError::MalformedPem {
                file: TlsPemFileKind::CaCertificate,
                kind: TlsPemFailureKind::Base64Decode,
            }
        ));
        assert!(!format!("{error:#}").contains("!!!!"));
        assert!(!format!("{error:?}").contains("!!!!"));
    }
}
