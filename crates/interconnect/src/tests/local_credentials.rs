//! The checks a node's own interconnect credentials pass before the transport adopts them.
//!
//! Layer: test harness.
//! - **Owns.** Classical certificate chains with chosen anchors, intermediates, purposes and
//!   validity windows, and the refusals they earn at startup and on replacement.
//! - **Depends on.** The production credential bundle, the transport and rcgen certificates.
//! - **Must not know.** Graph execution, request routing or connector policy.
//!
//! The FIPS build runs the same contract on ML-DSA-65 chains that OpenSSL issues
//! (`tests::fips_tls`).

use std::time::Duration;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_primitives::time::timeout;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, SanType, date_time_ymd,
};

use super::{
    ClusterNodeName, ConnectedTransports, TestCertificateAuthority, connected_transports,
    localhost_identity, test_resolver,
};
use crate::{
    CertificatePathFailure, ControlEnvelope, Envelope, TlsConfigBundle, TlsConfigError, TlsRole,
    Transport, TransportClock, TransportError, TransportOptions,
};

const CLUSTER: &str = "local-credentials";
const NODE: &str = "node-1";

/// When a fixture certificate is valid, against the system clock every bundle here judges by.
#[derive(Debug, Clone, Copy)]
enum Validity {
    Current,
    Expired,
    NotYetValid,
}

impl Validity {
    fn apply(self, params: &mut CertificateParams) {
        match self {
            Self::Current => {}
            Self::Expired => {
                params.not_before = date_time_ymd(2000, 1, 1);
                params.not_after = date_time_ymd(2001, 1, 1);
            }
            Self::NotYetValid => {
                params.not_before = date_time_ymd(2100, 1, 1);
                params.not_after = date_time_ymd(2101, 1, 1);
            }
        }
    }
}

/// One certificate authority of a fixture, root or intermediate, with the key it signs with.
struct Authority {
    certificate: Certificate,
    key: KeyPair,
}

impl Authority {
    fn root(name: &str) -> Self {
        let params = Self::params(name, BasicConstraints::Unconstrained, Validity::Current);
        let key = KeyPair::generate().assured("rcgen generates a P-256 authority key");
        let certificate = params
            .self_signed(&key)
            .assured("rcgen self-signs the authority");
        Self { certificate, key }
    }

    fn intermediate(&self, name: &str, validity: Validity) -> Self {
        let params = Self::params(name, BasicConstraints::Constrained(0), validity);
        let key = KeyPair::generate().assured("rcgen generates a P-256 intermediate key");
        let certificate = params
            .signed_by(&key, &self.certificate, &self.key)
            .assured("the authority signs the intermediate");
        Self { certificate, key }
    }

    /// Each authority has its own name, as unrelated authorities do, so a path that misses its
    /// issuer finds no anchor of that name.
    fn params(name: &str, constraints: BasicConstraints, validity: Validity) -> CertificateParams {
        let mut params = CertificateParams::default();
        params.distinguished_name.push(DnType::CommonName, name);
        params.is_ca = IsCa::Ca(constraints);
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
        ];
        validity.apply(&mut params);
        params
    }

    fn pem(&self) -> String {
        self.certificate.pem()
    }

    /// A node certificate for [`NODE`] of [`CLUSTER`] at `localhost`, with `purposes`.
    fn issue(&self, purposes: &[ExtendedKeyUsagePurpose], validity: Validity) -> NodeCredentials {
        let issuer = Issuer {
            certificate: &self.certificate,
            key: &self.key,
        };
        issuer.issue(CLUSTER, NODE, purposes, validity)
    }

    fn issue_for_both_roles(&self) -> NodeCredentials {
        self.issue(BOTH_ROLES, Validity::Current)
    }
}

const BOTH_ROLES: &[ExtendedKeyUsagePurpose] = &[
    ExtendedKeyUsagePurpose::ServerAuth,
    ExtendedKeyUsagePurpose::ClientAuth,
];

/// A node certificate and its private key, as PEM.
struct NodeCredentials {
    certificate: String,
    key: String,
}

/// An authority's certificate and the key it signs with, borrowed so that node certificates come
/// from this module's authorities or from the one the connected transports trust.
#[derive(Clone, Copy)]
struct Issuer<'a> {
    certificate: &'a Certificate,
    key: &'a KeyPair,
}

impl Issuer<'_> {
    /// A node certificate for `node` of `cluster` at `localhost`, with `purposes`.
    fn issue(
        self,
        cluster: &str,
        node: &str,
        purposes: &[ExtendedKeyUsagePurpose],
        validity: Validity,
    ) -> NodeCredentials {
        let mut params = CertificateParams::new(vec!["localhost".to_string()])
            .assured("localhost is a valid subject alternative name");
        params.subject_alt_names.push(SanType::URI(
            format!("nervix://cluster/{cluster}/node/{node}")
                .try_into()
                .assured("the identity URI is valid IA5 text"),
        ));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = purposes.to_vec();
        validity.apply(&mut params);
        let key = KeyPair::generate().assured("rcgen generates a P-256 node key");
        let certificate = params
            .signed_by(&key, self.certificate, self.key)
            .assured("the authority signs the node certificate");
        NodeCredentials {
            certificate: certificate.pem(),
            key: key.serialize_pem(),
        }
    }
}

/// The three files of one candidate, exactly as a node reads them.
struct Candidate {
    anchors: String,
    chain: String,
    key: String,
}

impl Candidate {
    fn new(anchors: &[&Authority], chain: &str, key: &str) -> Self {
        Self {
            anchors: anchors.iter().map(|anchor| anchor.pem()).collect(),
            chain: chain.to_string(),
            key: key.to_string(),
        }
    }

    fn bundle(&self) -> Result<TlsConfigBundle, Report<TlsConfigError>> {
        TlsConfigBundle::from_pem(
            self.anchors.as_bytes(),
            self.chain.as_bytes(),
            self.key.as_bytes(),
            TransportClock::system(),
        )
    }

    /// The bundle, accepted only as [`NODE`] of [`CLUSTER`] at `localhost` can adopt it.
    fn validated(&self) -> Result<TlsConfigBundle, Report<TlsConfigError>> {
        let bundle = self.bundle()?;
        bundle.validate_local(&localhost_identity(CLUSTER, node()))?;
        Ok(bundle)
    }

    fn refusal(&self) -> Report<TlsConfigError> {
        match self.validated() {
            Ok(_) => panic!("the candidate must be refused"),
            Err(error) => error,
        }
    }
}

fn node() -> ClusterNodeName {
    ClusterNodeName::parse(NODE).assured("the fixture's node name is canonical")
}

fn assert_path_refusal(
    error: &Report<TlsConfigError>,
    role: TlsRole,
    failure: CertificatePathFailure,
) {
    assert!(
        matches!(
            error.current_context(),
            TlsConfigError::LocalCertificatePath { role: refused, failure: why }
                if *refused == role && *why == failure
        ),
        "expected the {role} path to fail with {failure:?}, got {error:?}"
    );
}

#[test]
fn a_node_certificate_its_own_anchor_issued_is_accepted() {
    let root = Authority::root("cluster root");
    let node = root.issue_for_both_roles();
    Candidate::new(&[&root], &node.certificate, &node.key)
        .validated()
        .assured("a certificate its anchor issued serves both roles");
}

#[test]
fn an_intermediate_after_the_node_certificate_links_it_to_its_anchor() {
    let root = Authority::root("cluster root");
    let issuer = root.intermediate("cluster intermediate", Validity::Current);
    let node = issuer.issue_for_both_roles();
    let chain = format!("{}{}", node.certificate, issuer.pem());
    Candidate::new(&[&root], &chain, &node.key)
        .validated()
        .assured("the presented intermediate links the node certificate to its anchor");

    let error = Candidate::new(&[&root], &node.certificate, &node.key).refusal();
    assert_path_refusal(
        &error,
        TlsRole::Client,
        CertificatePathFailure::UnknownIssuer,
    );
}

#[test]
fn the_issuing_anchor_may_be_any_of_several() {
    let root = Authority::root("cluster root");
    let other = Authority::root("other root");
    let node = root.issue_for_both_roles();
    for anchors in [[&other, &root], [&root, &other]] {
        Candidate::new(&anchors, &node.certificate, &node.key)
            .validated()
            .assured("one anchor of several issued the certificate");
    }
}

#[test]
fn an_unrelated_root_is_refused_although_the_key_matches_the_certificate() {
    let root = Authority::root("cluster root");
    let unrelated = Authority::root("unrelated root");
    let node = root.issue_for_both_roles();
    let candidate = Candidate::new(&[&unrelated], &node.certificate, &node.key);
    candidate
        .bundle()
        .assured("the key matches the certificate, so the bundle builds");

    let error = candidate.refusal();
    assert_path_refusal(
        &error,
        TlsRole::Client,
        CertificatePathFailure::UnknownIssuer,
    );
    let message = error.to_string();
    assert!(
        message.contains("as a TLS client") && message.contains("cluster CA certificate file"),
        "the refusal names the role and the file to correct: {message}"
    );
}

#[test]
fn an_authority_with_the_issuers_name_but_another_key_is_refused() {
    let root = Authority::root("cluster root");
    let regenerated = Authority::root("cluster root");
    let node = root.issue_for_both_roles();
    let error = Candidate::new(&[&regenerated], &node.certificate, &node.key).refusal();
    assert_path_refusal(
        &error,
        TlsRole::Client,
        CertificatePathFailure::BadSignature,
    );
}

#[test]
fn a_node_certificate_must_serve_both_tls_roles() {
    let root = Authority::root("cluster root");
    let server_only = root.issue(&[ExtendedKeyUsagePurpose::ServerAuth], Validity::Current);
    let error = Candidate::new(&[&root], &server_only.certificate, &server_only.key).refusal();
    assert_path_refusal(
        &error,
        TlsRole::Client,
        CertificatePathFailure::InvalidPurpose,
    );

    let client_only = root.issue(&[ExtendedKeyUsagePurpose::ClientAuth], Validity::Current);
    let error = Candidate::new(&[&root], &client_only.certificate, &client_only.key).refusal();
    assert_path_refusal(
        &error,
        TlsRole::Server,
        CertificatePathFailure::InvalidPurpose,
    );
}

#[test]
fn every_certificate_on_the_path_is_judged_by_the_bundle_clock() {
    let root = Authority::root("cluster root");
    for (validity, failure) in [
        (Validity::Expired, CertificatePathFailure::Expired),
        (Validity::NotYetValid, CertificatePathFailure::NotValidYet),
    ] {
        let issuer = root.intermediate("cluster intermediate", validity);
        let node = issuer.issue_for_both_roles();
        let chain = format!("{}{}", node.certificate, issuer.pem());
        let error = Candidate::new(&[&root], &chain, &node.key).refusal();
        assert_path_refusal(&error, TlsRole::Client, failure);
    }

    let expired = root.issue(BOTH_ROLES, Validity::Expired);
    let error = Candidate::new(&[&root], &expired.certificate, &expired.key).refusal();
    assert!(matches!(error.current_context(), TlsConfigError::Expired));
    let early = root.issue(BOTH_ROLES, Validity::NotYetValid);
    let error = Candidate::new(&[&root], &early.certificate, &early.key).refusal();
    assert!(matches!(
        error.current_context(),
        TlsConfigError::NotYetValid
    ));
}

#[test]
fn the_node_certificate_must_name_the_local_cluster_node_and_endpoint() {
    let root = Authority::root("cluster root");
    let node_credentials = root.issue_for_both_roles();
    let bundle = Candidate::new(
        &[&root],
        &node_credentials.certificate,
        &node_credentials.key,
    )
    .bundle()
    .assured("the candidate builds");

    let mut identity = localhost_identity("another-cluster", node());
    let error = bundle
        .validate_local(&identity)
        .expect_err("a certificate for another cluster cannot serve this node");
    assert!(matches!(
        error.current_context(),
        TlsConfigError::ClusterIdentityMismatch { .. }
    ));

    identity = localhost_identity(CLUSTER, "node-2".parse().assured("node-2 is canonical"));
    let error = bundle
        .validate_local(&identity)
        .expect_err("a certificate for another node cannot serve this node");
    assert!(matches!(
        error.current_context(),
        TlsConfigError::NodeIdentityMismatch { .. }
    ));

    identity = localhost_identity(CLUSTER, node());
    identity.advertised_host = "elsewhere.example".to_string();
    let error = bundle
        .validate_local(&identity)
        .expect_err("a certificate that does not name the advertised host cannot serve it");
    assert!(matches!(
        error.current_context(),
        TlsConfigError::EndpointIdentityMismatch { .. }
    ));
}

#[test]
fn a_private_key_of_another_certificate_is_refused_when_the_bundle_is_built() {
    let root = Authority::root("cluster root");
    let node_credentials = root.issue_for_both_roles();
    let other = root.issue_for_both_roles();
    let Err(error) = Candidate::new(&[&root], &node_credentials.certificate, &other.key).bundle()
    else {
        panic!("a key that does not match the node certificate must be refused");
    };
    assert!(matches!(
        error.current_context(),
        TlsConfigError::Tls(rustls::Error::InconsistentKeys(_))
    ));
}

#[test]
fn a_refusal_names_no_credential_bytes() {
    let root = Authority::root("cluster root");
    let unrelated = Authority::root("unrelated root");
    let node_credentials = root.issue_for_both_roles();
    let error = Candidate::new(
        &[&unrelated],
        &node_credentials.certificate,
        &node_credentials.key,
    )
    .refusal();
    let key_body = node_credentials
        .key
        .lines()
        .nth(1)
        .assured("a PEM key has a body line");
    let certificate_body = node_credentials
        .certificate
        .lines()
        .nth(1)
        .assured("a PEM certificate has a body line");
    for rendered in [format!("{error:#}"), format!("{error:?}")] {
        assert!(!rendered.contains("-----BEGIN"), "{rendered}");
        assert!(!rendered.contains(key_body), "{rendered}");
        assert!(!rendered.contains(certificate_body), "{rendered}");
    }
}

/// A candidate for `node` with a certificate and key from the transports' own authority, under an
/// unrelated anchor.
fn unrelated_anchor_candidate(
    authority: &TestCertificateAuthority,
    node: &ClusterNodeName,
) -> TlsConfigBundle {
    let transports_issuer = Issuer {
        certificate: &authority.certificate,
        key: &authority.key,
    };
    let issued =
        transports_issuer.issue("test-cluster", node.as_ref(), BOTH_ROLES, Validity::Current);
    let unrelated = Authority::root("unrelated root");
    TlsConfigBundle::from_pem(
        unrelated.pem().as_bytes(),
        issued.certificate.as_bytes(),
        issued.key.as_bytes(),
        TransportClock::system(),
    )
    .assured("the key matches the certificate, so the candidate builds")
}

fn assert_unknown_issuer(error: &Report<TransportError>) {
    assert!(matches!(
        error.current_context(),
        TransportError::InvalidHandshake(_)
    ));
    assert!(
        matches!(
            error.downcast_ref::<TlsConfigError>(),
            Some(TlsConfigError::LocalCertificatePath {
                role: TlsRole::Client,
                failure: CertificatePathFailure::UnknownIssuer,
            })
        ),
        "{error:?}"
    );
}

#[nervix_primitives::test]
async fn startup_refuses_credentials_whose_anchors_did_not_issue_the_certificate() {
    let authority = TestCertificateAuthority::new();
    let node = ClusterNodeName::parse("node-a").assured("node-a is canonical");
    let candidate = unrelated_anchor_candidate(&authority, &node);
    let Err(error) = Transport::bind(
        "127.0.0.1:0".parse().assured("the loopback address parses"),
        localhost_identity("test-cluster", node),
        candidate,
        TransportOptions::default(),
        Executor::default(),
        test_resolver().await,
    )
    .await
    else {
        panic!("a transport must not bind with credentials its peers would refuse");
    };
    assert_unknown_issuer(&error);
}

#[nervix_primitives::test]
async fn a_replacement_whose_anchors_did_not_issue_its_certificate_keeps_the_working_trust() {
    let ConnectedTransports {
        _authority: authority,
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let trust_root = transport_a.local_prerequisites().trust_root;

    let error = transport_a
        .replace_tls(unrelated_anchor_candidate(&authority, &node_a))
        .await
        .expect_err("a replacement its anchors did not issue must be refused");
    assert_unknown_issuer(&error);
    assert_eq!(
        transport_a.local_prerequisites().trust_root,
        trust_root,
        "a refused replacement publishes no trust root"
    );

    transport_a
        .send(&node_b, Envelope::Control(ControlEnvelope::Terminate))
        .await
        .assured("the working credentials still authenticate the transport");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .assured("the peer receives the control message")
        .assured("the peer stays available");
    assert!(matches!(
        received.envelope,
        Envelope::Control(ControlEnvelope::Terminate)
    ));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
