//! Reads the certificate a TLS listener presents to a new connection.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** One client handshake to a listener, the leaf certificate the listener presents in
//!   it, and the leaf certificate of a PEM file to compare it with.
//! - **Depends on.** Rustls's client side and the boundary's sockets.
//! - **Must not know.** Nervix, or what the listener carries once a connection is established.
//!
//! The probe trusts nothing and offers no certificate of its own: it records the leaf the listener
//! presents and then ends the handshake. A listener that requires a client certificate, such as
//! the interconnect, still presents its own before it asks for one, so the probe reads it without
//! credentials and the listener sees one refused handshake.

use std::{io, net::SocketAddr, path::Path};

use nervix_primitives::{
    net::TcpStream,
    sync::{StdArc, blocking::Mutex},
};
use nervix_recovery::Discarded as _;
use rustls::{
    ClientConfig, DigitallySignedStruct, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject as _};
use tokio_rustls::TlsConnector;

/// Records the leaf certificate a listener presents, and refuses it so the handshake ends there.
#[derive(Debug)]
struct PresentedLeaf {
    leaf: Mutex<Option<CertificateDer<'static>>>,
    schemes: Vec<SignatureScheme>,
}

impl ServerCertVerifier for PresentedLeaf {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        *self.leaf.lock() = Some(end_entity.clone().into_owned());
        Err(rustls::Error::General(
            "the probe read the presented certificate".to_owned(),
        ))
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General(
            "the probe ends the handshake once it read the certificate".to_owned(),
        ))
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General(
            "the probe ends the handshake once it read the certificate".to_owned(),
        ))
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes.clone()
    }
}

/// The leaf certificate the listener at `address` presents to a new connection.
pub(crate) async fn presented_leaf(address: SocketAddr) -> io::Result<CertificateDer<'static>> {
    nervix_crypto::tls::install_default_provider();
    let Some(provider) = rustls::crypto::CryptoProvider::get_default() else {
        return Err(io::Error::other(
            "the rustls crypto provider is not installed",
        ));
    };
    let verifier = StdArc::new(PresentedLeaf {
        leaf: Mutex::new(None),
        schemes: provider
            .signature_verification_algorithms
            .supported_schemes(),
    });
    let config_verifier: StdArc<dyn ServerCertVerifier> = verifier.clone();
    let config = ClientConfig::builder_with_provider(StdArc::clone(provider))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .dangerous()
        .with_custom_certificate_verifier(config_verifier)
        .with_no_client_auth();
    let stream = TcpStream::connect(address).await?;
    let server_name = ServerName::IpAddress(address.ip().into());
    // The probe refuses every certificate, so the handshake always fails once the leaf is read.
    TlsConnector::from(StdArc::new(config))
        .connect(server_name, stream)
        .await
        .map(|_| ())
        .discarded("the probe ends every handshake once it has read the presented certificate");
    verifier
        .leaf
        .lock()
        .take()
        .ok_or_else(|| io::Error::other(format!("{address} presented no certificate")))
}

/// The first certificate of the PEM file at `path`: the leaf of a certificate chain.
pub(crate) fn leaf_of_file(path: &Path) -> io::Result<CertificateDer<'static>> {
    let Some(first) = CertificateDer::pem_file_iter(path)
        .map_err(io::Error::other)?
        .next()
    else {
        return Err(io::Error::other(format!(
            "{} holds no certificate",
            path.display()
        )));
    };
    first.map_err(io::Error::other)
}
