//! Syslog client configuration at the connector boundary.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Loading the listener's TLS identity and optional client trust roots, building the
//!   collector's TLS client configuration, and reporting unusable configuration.
//! - **Depends on.** The connector contract's TLS files, policy and client configuration provider,
//!   typed vocabulary configuration, the `nervix-crypto` TLS provider, shared ownership from
//!   `nervix-primitives`, `rustls`, `error-stack` and `thiserror`.
//! - **Must not know.** Client key declarations, runtime tasks, relays, branches, schedules, or
//!   registry state.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::path::{Path, PathBuf};

use error_stack::ResultExt as _;
use nervix_connector::{ClientConfigReader, RustlsClientConfigProvider, TlsFile};
use nervix_connector_syslog_declarations as syslog_decl;
use nervix_models::{ConnectorKind, SyslogListenerTls};
use nervix_primitives::sync::StdArc;
use rustls::{
    RootCertStore, ServerConfig,
    server::{WebPkiClientVerifier, danger::ClientCertVerifier},
};
use thiserror::Error;

/// The connector a failure here names, as the vocabulary displays it.
const SYSLOG: ConnectorKind = ConnectorKind::Syslog;

#[derive(Debug, Error)]
pub enum SyslogConfigError {
    #[error("invalid {connector} TLS algorithms", connector = SYSLOG)]
    Algorithms,
    /// The client breaks what its declaration or its side demands, which the frames beneath name.
    #[error("invalid {connector} client configuration", connector = SYSLOG)]
    Client,
    /// A deadline key's value breaks the deadline rule, which the frames beneath name with the key.
    #[error("invalid {connector} client deadline", connector = SYSLOG)]
    InvalidDeadline,
    /// The listener cannot use the TLS file its client names under `key`, which the frames beneath
    /// name with the reason.
    #[error("invalid {connector} client config key '{key}'", connector = SYSLOG)]
    TlsFile { key: &'static str },
    /// rustls takes no authority from the file a listener's client names under `key`. The error of
    /// rustls beneath names no file, so this names it.
    #[error("invalid {connector} client config key '{key}' '{path}'", connector = SYSLOG)]
    ClientAuthority { key: &'static str, path: PathBuf },
    /// The certificate and the private key a listener's client names make no server identity, as
    /// when the key belongs to another certificate.
    #[error("invalid {connector} TLS server identity", connector = SYSLOG)]
    ServerIdentity,
    /// The host a TLS collector's client sends to is no name a certificate can carry.
    #[error(
        "invalid {connector} client config key '{key}' TLS server name '{name}'",
        connector = SYSLOG,
        key = syslog_decl::ADDR.name
    )]
    ServerName { name: String },
    /// The TLS files a collector's client names make no TLS client, as the shared provider's error
    /// beneath says.
    #[error("invalid {connector} TLS configuration", connector = SYSLOG)]
    TlsMaterial,
}

/// The rustls configuration of a collector's client: its `tls_ca_file` trust root and optional
/// client identity, which the shared provider reads from the rendered entries.
pub(crate) fn tls_client_config(
    reader: ClientConfigReader<'_>,
    tls_policy: &nervix_connector::OutwardTlsPolicy,
) -> error_stack::Result<StdArc<rustls::ClientConfig>, SyslogConfigError> {
    RustlsClientConfigProvider::new(reader, tls_policy)
        .build_with_default_roots()
        .change_context(SyslogConfigError::TlsMaterial)
}

/// The rustls configuration of a TLS listener: its server identity, and the client verifier its
/// `tls_client_ca_file` turns on.
pub(crate) fn tls_server_config(
    tls: &SyslogListenerTls,
    policy: &nervix_connector::OutwardTlsPolicy,
) -> error_stack::Result<StdArc<ServerConfig>, SyslogConfigError> {
    nervix_crypto::tls::install_default_provider();
    let unusable = |key| SyslogConfigError::TlsFile { key };
    let cert_file = TlsFile::read(tls.cert_file.clone(), "TLS server certificate")
        .change_context(unusable(syslog_decl::TLS_CERT.name))?;
    let key_file = TlsFile::read(tls.key_file.clone(), "TLS server private key")
        .change_context(unusable(syslog_decl::TLS_KEY.name))?;
    let certs = cert_file
        .required_certificates()
        .change_context(unusable(syslog_decl::TLS_CERT.name))?;
    let key = key_file
        .required_private_key()
        .change_context(unusable(syslog_decl::TLS_KEY.name))?;
    let builder = ServerConfig::builder_with_provider(policy.provider())
        .with_safe_default_protocol_versions()
        .change_context(SyslogConfigError::Algorithms)?;
    let builder = match tls.client_ca_file.as_ref() {
        Some(ca_file) => builder.with_client_cert_verifier(client_verifier(ca_file)?),
        None => builder.with_no_client_auth(),
    };
    let config = builder
        .with_single_cert(certs, key)
        .change_context(SyslogConfigError::ServerIdentity)?;
    Ok(StdArc::new(policy.server_config(config)))
}

/// The verifier that takes a client whose certificate chains to an authority in `ca_file`, the file
/// a listener's client names under `tls_client_ca_file`.
fn client_verifier(
    ca_file: &Path,
) -> error_stack::Result<StdArc<dyn ClientCertVerifier>, SyslogConfigError> {
    let unusable = || SyslogConfigError::TlsFile {
        key: syslog_decl::TLS_CLIENT_CA.name,
    };
    let refused = || SyslogConfigError::ClientAuthority {
        key: syslog_decl::TLS_CLIENT_CA.name,
        path: ca_file.to_path_buf(),
    };
    let file = TlsFile::read(ca_file.to_path_buf(), "TLS client CA certificate")
        .change_context_lazy(unusable)?;
    let authorities = file.required_certificates().change_context_lazy(unusable)?;
    let mut roots = RootCertStore::empty();
    for authority in authorities {
        roots.add(authority).change_context_lazy(refused)?;
    }
    WebPkiClientVerifier::builder(StdArc::new(roots))
        .build()
        .change_context_lazy(refused)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector_fake::DamagedKeyFile;
    use nervix_models::ClientConfigEntry;

    use super::*;

    fn reader(entries: &[ClientConfigEntry]) -> ClientConfigReader<'_> {
        ClientConfigReader::for_connector::<syslog_decl::SyslogDeclarations>(entries)
    }

    #[test]
    fn syslog_tls_material_read_failures_keep_their_context() {
        let missing = "/definitely/missing/nervix-syslog-tls.pem";
        let collector = [ClientConfigEntry {
            key: "tls_ca_file".to_string(),
            value: missing.to_string(),
        }];
        let error = tls_client_config(reader(&collector), &Default::default())
            .expect_err("a missing collector CA file must fail");
        assert!(matches!(
            error.current_context(),
            SyslogConfigError::TlsMaterial
        ));
        assert!(error.contains::<nervix_connector::ClientConfigError>());

        let error = tls_server_config(
            &SyslogListenerTls {
                cert_file: PathBuf::from(missing),
                key_file: PathBuf::from(missing),
                client_ca_file: None,
            },
            &Default::default(),
        )
        .expect_err("a missing server certificate must fail");
        assert!(matches!(
            error.current_context(),
            SyslogConfigError::TlsFile {
                key: "tls_cert_file"
            }
        ));
        assert!(error.contains::<nervix_connector::ClientConfigError>());

        let root = tempfile::tempdir().expect("temporary Syslog TLS directory should open");
        let certificate = root.path().join("certificate.pem");
        std::fs::write(&certificate, b"certificate fixture")
            .expect("the Syslog certificate fixture should be writable");
        let error = tls_server_config(
            &SyslogListenerTls {
                cert_file: certificate,
                key_file: PathBuf::from(missing),
                client_ca_file: None,
            },
            &Default::default(),
        )
        .expect_err("a missing server private key must fail");
        assert!(matches!(
            error.current_context(),
            SyslogConfigError::TlsFile {
                key: "tls_key_file"
            }
        ));
        assert!(error.contains::<nervix_connector::ClientConfigError>());
    }

    /// The collector's failure names its own step alone. What the shared provider says beneath it,
    /// the file and the reason, is not repeated.
    #[test]
    fn a_collector_names_its_step_once_above_the_shared_providers_failure() {
        let entries = [ClientConfigEntry {
            key: "tls_ca_file".to_string(),
            value: "/definitely/missing/nervix-syslog-tls.pem".to_string(),
        }];
        let provided = RustlsClientConfigProvider::new(reader(&entries), &Default::default())
            .build_with_default_roots()
            .expect_err("a missing trust root fails the shared provider");

        let error = tls_client_config(reader(&entries), &Default::default())
            .expect_err("a missing trust root fails the collector");

        assert!(error.contains::<nervix_connector::TlsClientConfigError>());
        assert_eq!(
            format!("{error:#}"),
            format!("invalid SYSLOG TLS configuration: {provided:#}")
        );
    }

    /// A PEM certificate that is no certificate passes the PEM parser and fails in rustls, whose
    /// error names no file.
    #[test]
    fn a_client_authority_rustls_refuses_is_named_with_its_file() {
        let identity = IdentityFiles::write();
        let authority = identity.root.path().join("no-certificate.der.pem");
        std::fs::write(
            &authority,
            b"-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n",
        )
        .expect("the Syslog authority fixture should be writable");

        let error = tls_server_config(
            &SyslogListenerTls {
                cert_file: identity.certificate.clone(),
                key_file: identity.key.clone(),
                client_ca_file: Some(authority.clone()),
            },
            &Default::default(),
        )
        .expect_err("an authority that is no certificate must fail the listener");

        assert!(
            matches!(
                error.current_context(),
                SyslogConfigError::ClientAuthority { key: "tls_client_ca_file", path }
                    if *path == authority
            ),
            "{error:?}"
        );
        let refusal = error
            .downcast_ref::<rustls::Error>()
            .expect("the refusal of rustls stays beneath");
        assert_eq!(
            format!("{error:#}"),
            format!(
                "invalid SYSLOG client config key 'tls_client_ca_file' '{}': {refusal}",
                authority.display()
            )
        );
    }

    /// A certificate beside the key of another one parses, and rustls refuses the pair.
    #[test]
    fn a_certificate_with_another_ones_key_is_no_server_identity() {
        let identity = IdentityFiles::write();
        let other = IdentityFiles::write();

        let error = tls_server_config(
            &SyslogListenerTls {
                cert_file: identity.certificate.clone(),
                key_file: other.key.clone(),
                client_ca_file: None,
            },
            &Default::default(),
        )
        .expect_err("a key of another certificate must fail the listener");

        assert!(
            matches!(error.current_context(), SyslogConfigError::ServerIdentity),
            "{error:?}"
        );
        let refusal = error
            .downcast_ref::<rustls::Error>()
            .expect("the refusal of rustls stays beneath");
        assert_eq!(
            format!("{error:#}"),
            format!("invalid SYSLOG TLS server identity: {refusal}")
        );
    }

    /// A self-signed identity written as the PEM files a listener's client names, which also
    /// serves as the authority its clients chain to.
    struct IdentityFiles {
        root: tempfile::TempDir,
        certificate: PathBuf,
        key: PathBuf,
    }

    impl IdentityFiles {
        fn write() -> Self {
            let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
                .expect("a self-signed identity for a fixed name can be generated");
            let root = tempfile::tempdir().expect("temporary Syslog TLS directory should open");
            let certificate = root.path().join("certificate.pem");
            let key = root.path().join("key.pem");
            std::fs::write(&certificate, identity.cert.pem())
                .expect("the Syslog certificate fixture should be writable");
            std::fs::write(&key, identity.key_pair.serialize_pem())
                .expect("the Syslog key fixture should be writable");
            Self {
                root,
                certificate,
                key,
            }
        }

        /// A file in the fixture directory that a copy mistake damaged.
        fn damaged(&self, damaged: DamagedKeyFile) -> PathBuf {
            let path = self.root.path().join("damaged-key.pem");
            std::fs::write(&path, damaged.content())
                .expect("the damaged Syslog fixture should be writable");
            path
        }

        /// A file in the fixture directory that holds no PEM certificate.
        fn without_certificate(&self) -> PathBuf {
            let path = self.root.path().join("no-certificate.pem");
            std::fs::write(&path, b"no certificate here")
                .expect("the empty Syslog fixture should be writable");
            path
        }
    }

    #[test]
    fn a_listener_identity_loads_with_and_without_a_client_authority() {
        let identity = IdentityFiles::write();
        let listener = SyslogListenerTls {
            cert_file: identity.certificate.clone(),
            key_file: identity.key.clone(),
            client_ca_file: None,
        };
        tls_server_config(&listener, &Default::default())
            .expect("a generated identity loads without an authority");
        let verifying = SyslogListenerTls {
            client_ca_file: Some(identity.certificate.clone()),
            ..listener
        };
        tls_server_config(&verifying, &Default::default())
            .expect("a generated identity loads with an authority");
    }

    /// A TLS file a copy mistake damaged is named with its key and its damage, whichever key of the
    /// listener's client names it, and the failure shows nothing the file holds.
    #[test]
    fn a_damaged_listener_file_is_named_with_its_damage_and_never_shown() {
        let identity = IdentityFiles::write();
        let listener = SyslogListenerTls {
            cert_file: identity.certificate.clone(),
            key_file: identity.key.clone(),
            client_ca_file: None,
        };
        for damaged in DamagedKeyFile::ALL {
            let file = identity.damaged(damaged);
            for (key, label, listener) in [
                (
                    "tls_key_file",
                    "TLS server private key",
                    SyslogListenerTls {
                        key_file: file.clone(),
                        ..listener.clone()
                    },
                ),
                (
                    "tls_cert_file",
                    "TLS server certificate",
                    SyslogListenerTls {
                        cert_file: file.clone(),
                        ..listener.clone()
                    },
                ),
                (
                    "tls_client_ca_file",
                    "TLS client CA certificate",
                    SyslogListenerTls {
                        client_ca_file: Some(file.clone()),
                        ..listener.clone()
                    },
                ),
            ] {
                let error = tls_server_config(&listener, &Default::default())
                    .expect_err("a damaged TLS file must fail the listener");
                damaged.assert_withheld_by(&error);
                let shown = format!("{error:#}");
                let named = format!("{label} '{}' {}", file.display(), damaged.damage());
                assert!(shown.ends_with(&named), "{shown} does not end with {named}");
                assert!(
                    shown.contains(&format!("'{key}'")),
                    "{shown} does not name {key}"
                );
            }
        }
    }

    /// A collector's client with a damaged key file is refused in the same words, by the shared
    /// provider that reads it.
    #[test]
    fn a_damaged_collector_key_is_named_with_its_damage_and_never_shown() {
        let identity = IdentityFiles::write();
        for damaged in DamagedKeyFile::ALL {
            let file = identity.damaged(damaged);
            let entries = [
                ClientConfigEntry {
                    key: "tls_cert_file".to_string(),
                    value: identity.certificate.display().to_string(),
                },
                ClientConfigEntry {
                    key: "tls_key_file".to_string(),
                    value: file.display().to_string(),
                },
            ];
            let error = tls_client_config(reader(&entries), &Default::default())
                .expect_err("a damaged key file must fail the collector");
            damaged.assert_withheld_by(&error);
            let shown = format!("{error:#}");
            let named = format!("TLS private key '{}' {}", file.display(), damaged.damage());
            assert!(shown.ends_with(&named), "{shown} does not end with {named}");
        }
    }

    /// A file that lacks what the listener reads it for is refused by its key, its path and what it
    /// lacks.
    #[test]
    fn a_listener_refuses_tls_files_that_lack_what_it_reads_them_for() {
        let identity = IdentityFiles::write();
        let empty = identity.without_certificate();
        let listener = SyslogListenerTls {
            cert_file: identity.certificate.clone(),
            key_file: identity.key.clone(),
            client_ca_file: None,
        };
        for (listener, refused) in [
            (
                SyslogListenerTls {
                    cert_file: empty.clone(),
                    ..listener.clone()
                },
                format!(
                    "invalid SYSLOG client config key 'tls_cert_file': TLS server certificate \
                     '{}' holds no PEM certificate",
                    empty.display()
                ),
            ),
            (
                SyslogListenerTls {
                    key_file: identity.certificate.clone(),
                    ..listener.clone()
                },
                format!(
                    "invalid SYSLOG client config key 'tls_key_file': TLS server private key '{}' \
                     holds no PEM private key",
                    identity.certificate.display()
                ),
            ),
            (
                SyslogListenerTls {
                    client_ca_file: Some(empty.clone()),
                    ..listener
                },
                format!(
                    "invalid SYSLOG client config key 'tls_client_ca_file': TLS client CA \
                     certificate '{}' holds no PEM certificate",
                    empty.display()
                ),
            ),
        ] {
            let error = tls_server_config(&listener, &Default::default())
                .expect_err("a file without what the listener needs must fail");
            assert_eq!(format!("{error:#}"), refused);
        }
    }
}
