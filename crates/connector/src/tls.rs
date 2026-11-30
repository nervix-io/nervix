//! The rustls client configuration a connector's TLS transport is built from.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Building a rustls client configuration from a client's TLS entries: the trust
//!   anchors, the optional CA file, the optional client identity, and how much of a server's
//!   certificate the client confirms.
//! - **Depends on.** The client configuration's TLS paths and PEM files, rustls with its AWS-LC
//!   provider, and the bundled and host trust stores.
//! - **Must not know.** Which connector or driver the configuration is built for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

mod replacement_ca;

use std::path::PathBuf;

use error_stack::{Report, ResultExt as _};
use nervix_primitives::sync::StdArc;
pub use replacement_ca::{HostTrustReading, ReplacementCaTls};
use rustls::{
    CertificateError, ClientConfig as RustlsClientConfig, ConfigBuilder, DigitallySignedStruct,
    Error as RustlsError, RootCertStore, SignatureScheme,
    client::{
        WantsClientCert, WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject};
use thiserror::Error;
use tracing::warn;

use crate::client_config::{ClientTlsPaths, client_identity_pem, client_tls_paths, read_tls_file};

#[derive(Debug, Error)]
pub enum TlsClientConfigError {
    #[error("failed to configure TLS algorithms")]
    ConfigureAlgorithms,

    #[error("failed to read TLS CA certificate '{path}'")]
    ReadCaCertificate { path: std::path::PathBuf },
    #[error("failed to read TLS client identity")]
    ReadClientIdentity,
    #[error("failed to parse TLS CA certificate '{path}'")]
    ParseCaCertificate { path: std::path::PathBuf },
    #[error("failed to add TLS CA certificate '{path}'")]
    AddCaCertificate { path: std::path::PathBuf },
    #[error("failed to parse TLS client certificate chain")]
    ParseClientCertificate,
    #[error("failed to parse TLS client private key")]
    ParseClientKey,
    #[error("failed to configure TLS client certificate")]
    ConfigureClientCertificate,
    #[error("failed to build the verifier of TLS server certificates")]
    BuildServerVerifier,
    /// The node's bounded executor did not run the work that reads the client's TLS files or the
    /// host's trust store, as the cause beneath says.
    #[error("failed to prepare TLS on the node executor")]
    Prepare,
}

/// How much of a server's certificate a client confirms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerCertificateTrust {
    /// It chains to a trust anchor and names the server the client dialled.
    NamedAndAnchored,
    /// It chains to a trust anchor, whatever server it names.
    Anchored,
    /// Nothing about it: the connection is encrypted and says nothing about who holds it.
    Unconfirmed,
}

/// Confirms less of a server's certificate than a default configuration does, as a client's
/// [`ServerCertificateTrust`] asks. The handshake's signatures are verified as usual, so the server
/// still proves it holds the key of the certificate it presented.
#[derive(Debug)]
struct RelaxedServerVerifier {
    verifier: StdArc<WebPkiServerVerifier>,
    trust: ServerCertificateTrust,
}

impl ServerCertVerifier for RelaxedServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        let verified = self.verifier.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        );
        match (self.trust, verified) {
            (ServerCertificateTrust::Unconfirmed, _) => Ok(ServerCertVerified::assertion()),
            // The verifier compares the name last, so this certificate chained to an anchor.
            (
                ServerCertificateTrust::Anchored,
                Err(RustlsError::InvalidCertificate(
                    CertificateError::NotValidForName
                    | CertificateError::NotValidForNameContext { .. },
                )),
            ) => Ok(ServerCertVerified::assertion()),
            (_, verified) => verified,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.verifier
            .verify_tls12_signature(message, certificate, signature)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.verifier
            .verify_tls13_signature(message, certificate, signature)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier.supported_verify_schemes()
    }
}

/// One reading of the host's own trust store.
struct HostTrustStore {
    anchors: RootCertStore,
    /// The parts of the store that could not be read.
    unread: Vec<rustls_native_certs::Error>,
    /// Why each certificate that was read but is no trust anchor was rejected.
    rejected: Vec<RustlsError>,
}

impl HostTrustStore {
    fn read() -> Self {
        let native = rustls_native_certs::load_native_certs();
        let mut anchors = RootCertStore::empty();
        let mut rejected = Vec::new();
        for certificate in native.certs {
            if let Err(error) = anchors.add(certificate) {
                rejected.push(error);
            }
        }
        Self {
            anchors,
            unread: native.errors,
            rejected,
        }
    }

    /// Reports every part of the store that is left out of what a client trusts.
    fn report_unusable(&self) {
        for error in &self.unread {
            warn!(%error, "failed to read part of the host TLS trust store");
        }
        for error in &self.rejected {
            warn!(%error, "rejected a certificate from the host TLS trust store");
        }
    }
}

pub struct RustlsClientConfigProvider<'a> {
    entries: &'a [nervix_models::ClientConfigEntry],
    policy: &'a nervix_tls::OutwardTlsPolicy,
}

impl<'a> RustlsClientConfigProvider<'a> {
    pub fn new(
        entries: &'a [nervix_models::ClientConfigEntry],
        policy: &'a nervix_tls::OutwardTlsPolicy,
    ) -> Self {
        Self { entries, policy }
    }

    pub fn build(
        &self,
    ) -> Result<Option<StdArc<RustlsClientConfig>>, Report<TlsClientConfigError>> {
        let tls = client_tls_paths(self.entries);
        if tls.is_empty() {
            return Ok(None);
        }

        self.build_config(&tls, ServerCertificateTrust::NamedAndAnchored)
            .map(Some)
    }

    pub fn build_with_default_roots(
        &self,
    ) -> Result<StdArc<RustlsClientConfig>, Report<TlsClientConfigError>> {
        self.build_with_server_trust(ServerCertificateTrust::NamedAndAnchored)
    }

    /// Build a TLS client from the default roots that confirms as much of a server's certificate
    /// as `trust` says.
    pub fn build_with_server_trust(
        &self,
        trust: ServerCertificateTrust,
    ) -> Result<StdArc<RustlsClientConfig>, Report<TlsClientConfigError>> {
        self.build_config(&client_tls_paths(self.entries), trust)
    }

    fn build_config(
        &self,
        tls: &ClientTlsPaths,
        trust: ServerCertificateTrust,
    ) -> Result<StdArc<RustlsClientConfig>, Report<TlsClientConfigError>> {
        nervix_crypto::tls::install_default_provider();

        let mut anchors = Self::root_store_with_default_roots();
        if let Some(ca_file) = tls.ca_file.as_ref() {
            Self::add_ca_file(&mut anchors, ca_file)?;
        }
        let client = Self::trusting(self.policy, StdArc::new(anchors), trust)?;
        let client_config = Self::presenting(client, tls)?;
        Ok(StdArc::new(self.policy.client_config(client_config)))
    }

    /// Adds every certificate of the PEM file `ca_file` to `anchors`.
    fn add_ca_file(
        anchors: &mut RootCertStore,
        ca_file: &PathBuf,
    ) -> Result<(), Report<TlsClientConfigError>> {
        let ca_pem = read_tls_file(ca_file, "TLS CA certificate").change_context(
            TlsClientConfigError::ReadCaCertificate {
                path: ca_file.clone(),
            },
        )?;
        for cert in CertificateDer::pem_slice_iter(&ca_pem) {
            let cert = cert.map_err(|source| {
                Report::new(TlsClientConfigError::ParseCaCertificate {
                    path: ca_file.clone(),
                })
                .attach_printable(source.to_string())
            })?;
            anchors.add(cert).map_err(|source| {
                Report::new(TlsClientConfigError::AddCaCertificate {
                    path: ca_file.clone(),
                })
                .attach_printable(source.to_string())
            })?;
        }
        Ok(())
    }

    /// Starts a client under `policy` that confirms as much of a server's certificate against
    /// `anchors` as `trust` says.
    fn trusting(
        policy: &nervix_tls::OutwardTlsPolicy,
        anchors: StdArc<RootCertStore>,
        trust: ServerCertificateTrust,
    ) -> Result<ConfigBuilder<RustlsClientConfig, WantsClientCert>, Report<TlsClientConfigError>>
    {
        let builder = RustlsClientConfig::builder_with_provider(policy.provider())
            .with_safe_default_protocol_versions()
            .change_context(TlsClientConfigError::ConfigureAlgorithms)?;
        match trust {
            ServerCertificateTrust::NamedAndAnchored => Ok(builder.with_root_certificates(anchors)),
            ServerCertificateTrust::Anchored | ServerCertificateTrust::Unconfirmed => {
                let verifier = WebPkiServerVerifier::builder(anchors)
                    .build()
                    .change_context(TlsClientConfigError::BuildServerVerifier)?;
                Ok(builder
                    .dangerous()
                    .with_custom_certificate_verifier(StdArc::new(RelaxedServerVerifier {
                        verifier,
                        trust,
                    })))
            }
        }
    }

    /// Completes `client` with the identity the files of `tls` hold, or with none when it names
    /// none.
    fn presenting(
        client: ConfigBuilder<RustlsClientConfig, WantsClientCert>,
        tls: &ClientTlsPaths,
    ) -> Result<RustlsClientConfig, Report<TlsClientConfigError>> {
        let identity_pem =
            client_identity_pem(tls).change_context(TlsClientConfigError::ReadClientIdentity)?;
        let Some(identity_pem) = identity_pem else {
            return Ok(client.with_no_client_auth());
        };
        let certs = CertificateDer::pem_slice_iter(&identity_pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|source| {
                Report::new(TlsClientConfigError::ParseClientCertificate)
                    .attach_printable(source.to_string())
            })?;
        let key = PrivateKeyDer::from_pem_slice(&identity_pem).map_err(|source| {
            Report::new(TlsClientConfigError::ParseClientKey).attach_printable(source.to_string())
        })?;
        client.with_client_auth_cert(certs, key).map_err(|source| {
            Report::new(TlsClientConfigError::ConfigureClientCertificate)
                .attach_printable(source.to_string())
        })
    }

    /// The trust anchors a connector validates a server against: the bundled public roots, plus
    /// whatever the host's own trust store adds to them.
    ///
    /// The host store is the part that can fail, and failing it is not fatal — the bundled roots
    /// still verify every public certificate authority. It is also the part an operator installs a
    /// private CA into, so a store that failed to load and a store that was empty produce exactly
    /// the same handshake failure later, with nothing to tell them apart. Both failures are
    /// therefore reported here rather than absorbed into the fallback.
    fn root_store_with_default_roots() -> RootCertStore {
        let host = HostTrustStore::read();
        host.report_unusable();
        let mut roots = webpki_roots::TLS_SERVER_ROOTS.to_vec();
        roots.extend(host.anchors.roots);
        RootCertStore { roots }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};

    use super::*;

    pub(super) fn entry(key: &str, value: &std::path::Path) -> nervix_models::ClientConfigEntry {
        nervix_models::ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string_lossy().into_owned(),
        }
    }

    /// A certificate authority and a server whose certificate it signed for [`Self::NAME`].
    pub(super) struct TlsFixture {
        directory: tempfile::TempDir,
        server: StdArc<rustls::ServerConfig>,
    }

    impl TlsFixture {
        /// The host the server's certificate names.
        pub(super) const NAME: &str = "broker.example";

        pub(super) fn generate() -> Self {
            nervix_crypto::tls::install_default_provider();
            let authority_key = KeyPair::generate().assured("the key generator has entropy");
            let mut authority = CertificateParams::new(Vec::new())
                .assured("a certificate without names has no invalid name");
            authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            let authority = authority
                .self_signed(&authority_key)
                .assured("an authority signs its own certificate");
            let server_key = KeyPair::generate().assured("the key generator has entropy");
            let server = CertificateParams::new(vec![Self::NAME.to_string()])
                .assured("the fixture name is a valid DNS name")
                .signed_by(&server_key, &authority, &authority_key)
                .assured("the authority signs the server's certificate");
            let directory = tempfile::tempdir().expect("temporary TLS directory should open");
            for (file, pem) in [
                ("ca.pem", authority.pem()),
                ("server.pem", server.pem()),
                ("server.key", server_key.serialize_pem()),
            ] {
                std::fs::write(directory.path().join(file), pem)
                    .expect("the TLS fixture should be writable");
            }
            let server = rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(
                    vec![server.der().clone()],
                    PrivateKeyDer::Pkcs8(rustls_pki_types::PrivatePkcs8KeyDer::from(
                        server_key.serialize_der(),
                    )),
                )
                .assured("the generated key matches the generated certificate");
            Self {
                directory,
                server: StdArc::new(server),
            }
        }

        /// The file that holds the authority's certificate.
        pub(super) fn authority_file(&self) -> PathBuf {
            self.directory.path().join("ca.pem")
        }

        /// The entry of a client that names the authority's file.
        pub(super) fn authority(&self) -> nervix_models::ClientConfigEntry {
            entry("tls_ca_file", &self.authority_file())
        }

        pub(super) fn authority_pem(&self) -> String {
            self.pem("ca.pem")
        }

        pub(super) fn server_certificate_pem(&self) -> String {
            self.pem("server.pem")
        }

        pub(super) fn server_key_pem(&self) -> String {
            self.pem("server.key")
        }

        fn pem(&self, file: &str) -> String {
            std::fs::read_to_string(self.directory.path().join(file))
                .expect("the TLS fixture should be readable")
        }

        fn client(
            &self,
            trust_authority: bool,
            trust: ServerCertificateTrust,
        ) -> StdArc<RustlsClientConfig> {
            let mut entries = Vec::new();
            if trust_authority {
                entries.push(self.authority());
            }
            RustlsClientConfigProvider::new(&entries, &Default::default())
                .build_with_server_trust(trust)
                .expect("the fixture's client configuration should build")
        }

        /// Runs a handshake with this server in memory, as a client that dialled `name`, and
        /// returns what the client decided.
        pub(super) fn dial(
            &self,
            client: StdArc<RustlsClientConfig>,
            name: &str,
        ) -> Result<(), RustlsError> {
            let name = ServerName::try_from(name.to_string()).expect("a valid fixture name");
            let mut client = rustls::ClientConnection::new(client, name)?;
            let mut server = rustls::ServerConnection::new(self.server.clone())?;
            while client.is_handshaking() {
                let mut sent = Vec::new();
                client.write_tls(&mut sent).expect("a Vec takes every byte");
                server
                    .read_tls(&mut sent.as_slice())
                    .expect("a slice gives every byte");
                server.process_new_packets()?;
                let mut answered = Vec::new();
                server
                    .write_tls(&mut answered)
                    .expect("a Vec takes every byte");
                client
                    .read_tls(&mut answered.as_slice())
                    .expect("a slice gives every byte");
                client.process_new_packets()?;
            }
            Ok(())
        }
    }

    #[test]
    fn a_client_confirms_as_much_of_a_server_certificate_as_its_trust_says() {
        let fixture = TlsFixture::generate();
        let confirmed = fixture.client(true, ServerCertificateTrust::NamedAndAnchored);
        fixture
            .dial(confirmed.clone(), "broker.example")
            .expect("the certificate names the server and chains to a trusted authority");
        assert!(matches!(
            fixture.dial(confirmed, "other.example"),
            Err(RustlsError::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. }
            ))
        ));

        let anchored = fixture.client(true, ServerCertificateTrust::Anchored);
        fixture
            .dial(anchored, "other.example")
            .expect("a client that compares no name accepts another server's certificate");
        let unanchored = fixture.client(false, ServerCertificateTrust::Anchored);
        assert!(matches!(
            fixture.dial(unanchored, "broker.example"),
            Err(RustlsError::InvalidCertificate(
                CertificateError::UnknownIssuer
            ))
        ));

        let unconfirmed = fixture.client(false, ServerCertificateTrust::Unconfirmed);
        fixture
            .dial(unconfirmed, "other.example")
            .expect("a client that confirms nothing accepts any certificate");
    }

    #[test]
    fn default_root_store_includes_public_webpki_roots() {
        let roots = RustlsClientConfigProvider::root_store_with_default_roots();
        assert!(roots.roots.starts_with(webpki_roots::TLS_SERVER_ROOTS));
    }

    #[test]
    fn required_client_config_builds_without_client_tls_entries() {
        let entries = Vec::new();
        RustlsClientConfigProvider::new(&entries, &Default::default())
            .build_with_default_roots()
            .expect("default-root TLS config should build");
    }

    #[test]
    fn a_certificate_file_without_a_final_line_break_still_presents_its_identity() {
        let fixture = TlsFixture::generate();
        let certificate = fixture.directory.path().join("unterminated.pem");
        std::fs::write(&certificate, fixture.server_certificate_pem().trim_end())
            .expect("the certificate fixture should be writable");
        let identity = [
            entry("tls_cert_file", &certificate),
            entry("tls_key_file", &fixture.directory.path().join("server.key")),
        ];
        let client = RustlsClientConfigProvider::new(&identity, &Default::default())
            .build()
            .expect("the certificate and its key are complete")
            .assured("a client that names TLS files has a configuration");
        assert!(client.client_auth_cert_resolver.has_certs());
    }

    #[test]
    fn rustls_client_config_classifies_invalid_certificate_material() {
        let root = tempfile::tempdir().expect("temporary TLS directory should open");
        let malformed_certificate = root.path().join("malformed-certificate.pem");
        std::fs::write(
            &malformed_certificate,
            b"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
        )
        .expect("the malformed certificate fixture should be writable");
        let malformed_ca = [entry("tls_ca_file", &malformed_certificate)];
        let error = RustlsClientConfigProvider::new(&malformed_ca, &Default::default())
            .build()
            .expect_err("malformed CA PEM must fail parsing");
        assert!(matches!(
            error.current_context(),
            TlsClientConfigError::ParseCaCertificate { .. }
        ));

        let invalid_certificate = root.path().join("invalid-certificate.pem");
        std::fs::write(
            &invalid_certificate,
            b"-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n",
        )
        .expect("the invalid certificate fixture should be writable");
        let invalid_ca = [entry("tls_ca_file", &invalid_certificate)];
        let error = RustlsClientConfigProvider::new(&invalid_ca, &Default::default())
            .build()
            .expect_err("invalid CA DER must fail trust-store insertion");
        assert!(matches!(
            error.current_context(),
            TlsClientConfigError::AddCaCertificate { .. }
        ));

        let empty_certificate = root.path().join("empty-certificate.pem");
        let invalid_key = root.path().join("invalid-key.pem");
        std::fs::write(&empty_certificate, b"")
            .expect("the empty certificate fixture should be writable");
        std::fs::write(&invalid_key, b"not a private key")
            .expect("the invalid key fixture should be writable");
        let identity = [
            entry("tls_cert_file", &empty_certificate),
            entry("tls_key_file", &invalid_key),
        ];
        let error = RustlsClientConfigProvider::new(&identity, &Default::default())
            .build()
            .expect_err("invalid private-key PEM must fail parsing");
        assert!(matches!(
            error.current_context(),
            TlsClientConfigError::ParseClientKey
        ));

        let malformed_identity = [
            entry("tls_cert_file", &malformed_certificate),
            entry("tls_key_file", &invalid_key),
        ];
        let error = RustlsClientConfigProvider::new(&malformed_identity, &Default::default())
            .build()
            .expect_err("malformed client certificate PEM must fail parsing");
        assert!(matches!(
            error.current_context(),
            TlsClientConfigError::ParseClientCertificate
        ));
    }
}
