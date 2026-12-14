//! Interoperability of the FIPS interconnect with an independent TLS stack.
//!
//! Layer: test harness.
//! - **Owns.** OpenSSL certificates, mutual TLS peers and the negotiated policy assertions.
//! - **Depends on.** The production credential bundle, TLS endpoint and OpenSSL 3.5.
//! - **Must not know.** Application messages and cluster scheduling.

use std::{io, path::Path, process::Stdio, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, UnixStream},
    time::{sleep, timeout},
};
use rustls::{CommonState, HandshakeKind, NamedGroup, ProtocolVersion};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    process::{Child, Command},
};

use super::{ClusterNodeName, localhost_identity};
use crate::{
    CertificatePathFailure, TlsConfigBundle, TlsConfigError, TlsPemFileKind, TlsRole,
    TransportClock, TransportError,
};

const CLUSTER: &str = "peer-interop";
const TIME_LIMIT: Duration = Duration::from_secs(15);

struct Certificates(TempDir);

impl Certificates {
    async fn generate(intermediate_key_args: &[&str]) -> Self {
        let directory = tempfile::tempdir().assured("create an isolated certificate fixture");
        let certificates = Self(directory);
        certificates
            .run(&[
                "req",
                "-x509",
                "-newkey",
                "ML-DSA-65",
                "-noenc",
                "-days",
                "2",
                "-subj",
                "/CN=Interconnect test CA",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
                "-keyout",
                "ca-key.pem",
                "-out",
                "ca.pem",
            ])
            .await;
        let mut request = vec!["req", "-noenc", "-subj", "/CN=Interconnect intermediate"];
        request.extend_from_slice(intermediate_key_args);
        request.extend(["-keyout", "issuer-key.pem", "-out", "issuer.csr"]);
        let issuer_extensions =
            "basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,keyCertSign,cRLSign\n";
        std::fs::write(certificates.0.path().join("issuer.ext"), issuer_extensions)
            .assured("write the intermediate's CA extensions");
        certificates.run(&request).await;
        certificates
            .run(&[
                "x509",
                "-req",
                "-in",
                "issuer.csr",
                "-days",
                "2",
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca-key.pem",
                "-extfile",
                "issuer.ext",
                "-out",
                "issuer.pem",
            ])
            .await;
        for node in ["local", "peer"] {
            nervix_primitives::task::consume_budget().await;
            certificates.issue(node, "serverAuth,clientAuth").await;
        }
        certificates
    }

    async fn issue(&self, node: &str, purposes: &str) {
        let extensions = format!(
            "keyUsage=critical,digitalSignature\nextendedKeyUsage={purposes}\nsubjectAltName=DNS:\
             localhost,URI:nervix://cluster/{CLUSTER}/node/{node}\n"
        );
        let extensions_file = format!("{node}.ext");
        std::fs::write(self.0.path().join(&extensions_file), extensions)
            .assured("write OpenSSL certificate extensions to the test directory");
        let key = format!("{node}-key.pem");
        let csr = format!("{node}.csr");
        let certificate = format!("{node}.pem");
        self.run(&[
            "req",
            "-newkey",
            "ML-DSA-65",
            "-noenc",
            "-subj",
            "/CN=localhost",
            "-keyout",
            &key,
            "-out",
            &csr,
        ])
        .await;
        self.run(&[
            "x509",
            "-req",
            "-in",
            &csr,
            "-days",
            "2",
            "-CA",
            "issuer.pem",
            "-CAkey",
            "issuer-key.pem",
            "-extfile",
            &extensions_file,
            "-out",
            &certificate,
        ])
        .await;
        let mut chain = std::fs::read(self.0.path().join(certificate))
            .assured("read the issued TLS test certificate");
        let intermediate = std::fs::read(self.0.path().join("issuer.pem"))
            .assured("read the interconnect test intermediate");
        chain.extend(intermediate);
        std::fs::write(self.0.path().join(format!("{node}-chain.pem")), chain)
            .assured("write the leaf and intermediate in TLS presentation order");
    }

    fn openssl(&self) -> Command {
        let mut command = Command::new("openssl");
        command
            .current_dir(self.0.path())
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    async fn run(&self, args: &[&str]) {
        let output = timeout(TIME_LIMIT, self.openssl().args(args).output())
            .await
            .assured("OpenSSL must finish issuing test credentials before the deadline")
            .assured("the FIPS interconnect qualification requires OpenSSL 3.5 or later");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn peer(&self, args: &[&str], groups: &str) -> Child {
        self.openssl()
            .args(args)
            .args([
                "-CAfile",
                "ca.pem",
                "-cert",
                "peer.pem",
                "-cert_chain",
                "issuer.pem",
                "-key",
                "peer-key.pem",
                "-tls1_3",
                "-groups",
                groups,
                "-sigalgs",
                "mldsa65",
                "-alpn",
                "h2",
                "-verify_return_error",
            ])
            .spawn()
            .assured("start the independent OpenSSL TLS peer")
    }

    fn bundle(&self) -> Result<TlsConfigBundle, Report<TlsConfigError>> {
        self.bundle_trusting("ca.pem")
    }

    fn bundle_trusting(&self, anchors: &str) -> Result<TlsConfigBundle, Report<TlsConfigError>> {
        TlsConfigBundle::from_pem_files(
            self.0.path().join(anchors),
            self.0.path().join("local-chain.pem"),
            self.0.path().join("local-key.pem"),
            TransportClock::system(),
        )
    }

    /// The local bundle, accepted only as the fixture cluster's `local` node can adopt it.
    fn validated_bundle(&self) -> Result<TlsConfigBundle, Report<TlsConfigError>> {
        self.validated_bundle_trusting("ca.pem")
    }

    /// The local bundle with the anchors in `anchors`, validated as [`Self::validated_bundle`].
    fn validated_bundle_trusting(
        &self,
        anchors: &str,
    ) -> Result<TlsConfigBundle, Report<TlsConfigError>> {
        let bundle = self.bundle_trusting(anchors)?;
        let node = ClusterNodeName::parse("local").assured("the fixture's node name is canonical");
        bundle.validate_local(&localhost_identity(CLUSTER, node))?;
        Ok(bundle)
    }

    /// Write `unrelated-ca.pem`, an ML-DSA-65 authority that issued none of the fixture's
    /// certificates, and `several-anchors.pem`, which lists it before the fixture's own root.
    async fn add_unrelated_authority(&self) {
        self.run(&[
            "req",
            "-x509",
            "-newkey",
            "ML-DSA-65",
            "-noenc",
            "-days",
            "2",
            "-subj",
            "/CN=Unrelated interconnect test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout",
            "unrelated-ca-key.pem",
            "-out",
            "unrelated-ca.pem",
        ])
        .await;
        let mut anchors = std::fs::read(self.0.path().join("unrelated-ca.pem"))
            .assured("read the unrelated test authority");
        anchors
            .extend(std::fs::read(self.0.path().join("ca.pem")).assured("read the fixture's root"));
        std::fs::write(self.0.path().join("several-anchors.pem"), anchors)
            .assured("write the trust file with both anchors");
    }
}

fn assert_hybrid_handshake(connection: &CommonState) {
    assert_eq!(connection.handshake_kind(), Some(HandshakeKind::Full));
    assert_eq!(
        connection.protocol_version(),
        Some(ProtocolVersion::TLSv1_3)
    );
    assert_eq!(
        connection
            .negotiated_key_exchange_group()
            .map(|group| group.name()),
        Some(NamedGroup::X25519MLKEM768)
    );
}

async fn connect_openssl_server(socket: &Path) -> UnixStream {
    timeout(TIME_LIMIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            match UnixStream::connect(socket).await {
                Ok(stream) => return stream,
                Err(error) => match error.kind() {
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => {
                        sleep(Duration::from_millis(25)).await;
                    }
                    _ => panic!("cannot connect to the OpenSSL socket: {error}"),
                },
            }
        }
    })
    .await
    .assured("the OpenSSL server must bind its local socket before the deadline")
}

#[nervix_primitives::test]
#[ignore = "requires the FIPS AWS-LC build and OpenSSL 3.5"]
async fn openssl_client_and_server_authenticate_with_the_fips_interconnect() {
    let certificates = Certificates::generate(&["-newkey", "ML-DSA-65"]).await;
    let bundle = certificates
        .validated_bundle()
        .assured("the complete OpenSSL chain and key satisfy the FIPS bundle policy");

    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("the fixture can bind a loopback listener");
    let endpoint = listener
        .local_addr()
        .assured("the listener is bound")
        .to_string();
    let client = certificates.peer(
        &[
            "s_client",
            "-connect",
            &endpoint,
            "-verify_hostname",
            "localhost",
        ],
        "X25519MLKEM768",
    );
    let (io, address) = timeout(TIME_LIMIT, listener.accept())
        .await
        .assured("the OpenSSL client must dial the listener")
        .assured("the listener can accept the independent client");
    let inbound = bundle
        .accept(io, address, TIME_LIMIT, CLUSTER)
        .await
        .assured("the FIPS listener verifies the OpenSSL client's ML-DSA-65 proof");
    assert_hybrid_handshake(inbound.stream.get_ref().1);
    assert_eq!(inbound.peer.node_id.as_ref(), "peer");
    drop(inbound);
    let result = timeout(TIME_LIMIT, client.wait_with_output())
        .await
        .assured("the OpenSSL client must exit after the accepted session closes")
        .assured("the OpenSSL client must produce its verification result");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );

    let socket_name = "peer.sock";
    let server = certificates.peer(
        &[
            "s_server",
            "-unix",
            socket_name,
            "-Verify",
            "2",
            "-client_sigalgs",
            "mldsa65",
            "-rev",
            "-naccept",
            "1",
        ],
        "X25519MLKEM768",
    );
    let stream = connect_openssl_server(&certificates.0.path().join(socket_name)).await;
    let mut outbound = timeout(
        TIME_LIMIT,
        bundle.connect(stream, "localhost", CLUSTER, None),
    )
    .await
    .assured("the OpenSSL server must finish the handshake")
    .assured("the FIPS dialler verifies the OpenSSL server's ML-DSA-65 proof");
    assert_hybrid_handshake(outbound.stream.get_ref().1);
    assert_eq!(outbound.peer.node_id.as_ref(), "peer");
    timeout(TIME_LIMIT, async {
        outbound.stream.write_all(b"abc\n").await?;
        let mut response = [0; 4];
        outbound.stream.read_exact(&mut response).await?;
        assert_eq!(
            &response, b"cba\n",
            "OpenSSL must have accepted the client's proof"
        );
        outbound.stream.shutdown().await
    })
    .await
    .assured("data can cross the session after mutual authentication")
    .assured("the independently authenticated session must carry the probe");
    let result = timeout(TIME_LIMIT, server.wait_with_output())
        .await
        .assured("the one-session OpenSSL server must exit after shutdown")
        .assured("the OpenSSL server must produce its verification result");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[nervix_primitives::test]
#[ignore = "requires the FIPS AWS-LC build and OpenSSL 3.5"]
async fn fips_interconnect_refuses_classical_exchange_and_unauthenticated_peers() {
    let certificates = Certificates::generate(&["-newkey", "ML-DSA-65"]).await;
    let bundle = certificates
        .validated_bundle()
        .assured("the fixture provides a valid FIPS bundle");
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("the fixture can bind a loopback listener");
    let endpoint = listener
        .local_addr()
        .assured("the listener is bound")
        .to_string();
    let classic = certificates.peer(&["s_client", "-connect", &endpoint], "P-256");
    assert_handshake_refused(
        &bundle,
        &listener,
        classic,
        rustls::Error::PeerIncompatible(rustls::PeerIncompatible::NoKxGroupsInCommon),
    )
    .await;

    let anonymous = certificates
        .openssl()
        .args([
            "s_client",
            "-connect",
            &endpoint,
            "-CAfile",
            "ca.pem",
            "-tls1_3",
            "-groups",
            "X25519MLKEM768",
            "-sigalgs",
            "mldsa65",
            "-alpn",
            "h2",
            "-verify_return_error",
        ])
        .spawn()
        .assured("start an OpenSSL client without credentials");
    assert_handshake_refused(
        &bundle,
        &listener,
        anonymous,
        rustls::Error::NoCertificatesPresented,
    )
    .await;
}

async fn assert_handshake_refused(
    bundle: &TlsConfigBundle,
    listener: &TcpListener,
    peer: Child,
    expected: rustls::Error,
) {
    let (io, address) = timeout(TIME_LIMIT, listener.accept())
        .await
        .assured("the OpenSSL client must dial the listener")
        .assured("the listener can accept the independent client");
    let Err(error) = bundle.accept(io, address, TIME_LIMIT, CLUSTER).await else {
        panic!("the FIPS listener accepted a peer it should have refused with {expected}");
    };
    let TransportError::Io(io) = error.current_context() else {
        panic!("the FIPS listener must refuse at the TLS boundary, got {error:#}");
    };
    let source = io
        .get_ref()
        .assured("the transport I/O error carries the TLS refusal");
    assert_eq!(source.downcast_ref::<rustls::Error>(), Some(&expected));
    timeout(TIME_LIMIT, peer.wait_with_output())
        .await
        .assured("the refused OpenSSL peer must exit")
        .assured("the peer must produce its result");
}

#[nervix_primitives::test]
#[ignore = "requires the FIPS AWS-LC build and OpenSSL 3.5"]
async fn a_classical_intermediate_refuses_an_otherwise_post_quantum_bundle() {
    let certificates =
        Certificates::generate(&["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"])
            .await;
    let Err(error) = certificates.bundle() else {
        panic!("the FIPS build must refuse a classical intermediate between two ML-DSA-65 keys");
    };
    assert!(matches!(
        error.current_context(),
        TlsConfigError::FipsCertificateAlgorithm {
            file: TlsPemFileKind::NodeCertificate
        }
    ));
}

#[nervix_primitives::test]
#[ignore = "requires the FIPS AWS-LC build and OpenSSL 3.5"]
async fn fips_interconnect_credentials_must_cover_both_tls_roles() {
    let certificates = Certificates::generate(&["-newkey", "ML-DSA-65"]).await;
    certificates.issue("local", "serverAuth").await;
    let Err(error) = certificates.validated_bundle() else {
        panic!("a node must be able to present its certificate as a TLS client");
    };
    assert!(matches!(
        error.current_context(),
        TlsConfigError::LocalCertificatePath {
            role: TlsRole::Client,
            failure: CertificatePathFailure::InvalidPurpose,
        }
    ));

    certificates.issue("local", "clientAuth").await;
    let Err(error) = certificates.validated_bundle() else {
        panic!("a node must be able to present its certificate as a TLS server");
    };
    assert!(matches!(
        error.current_context(),
        TlsConfigError::LocalCertificatePath {
            role: TlsRole::Server,
            failure: CertificatePathFailure::InvalidPurpose,
        }
    ));
}

#[nervix_primitives::test]
#[ignore = "requires the FIPS AWS-LC build and OpenSSL 3.5"]
async fn fips_local_chain_must_reach_one_of_its_own_anchors() {
    let certificates = Certificates::generate(&["-newkey", "ML-DSA-65"]).await;
    certificates.add_unrelated_authority().await;
    certificates
        .validated_bundle_trusting("several-anchors.pem")
        .assured("the root that issued the intermediate may be any of several anchors");

    certificates
        .bundle_trusting("unrelated-ca.pem")
        .assured("the key matches the certificate, so the bundle builds");
    let Err(error) = certificates.validated_bundle_trusting("unrelated-ca.pem") else {
        panic!("an anchor that issued nothing on the path must not be accepted");
    };
    assert!(matches!(
        error.current_context(),
        TlsConfigError::LocalCertificatePath {
            role: TlsRole::Client,
            failure: CertificatePathFailure::UnknownIssuer,
        }
    ));
}
