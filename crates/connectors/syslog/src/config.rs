//! Syslog client configuration at the connector boundary.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** How a client configuration fails at this connector, and loading the TLS files a
//!   client names into rustls configurations.
//! - **Depends on.** The connector contract's TLS files and shared TLS client, the typed clients the
//!   vocabulary reads, and rustls.
//! - **Must not know.** Which keys a side reads, runtime tasks, relays, branches, schedules, or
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

use error_stack::{Report, ResultExt as _};
use nervix_connector::{RustlsClientConfigProvider, TlsFile};
use nervix_models::{ClientConfigEntry, SyslogListenerTls};
use nervix_primitives::sync::StdArc;
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SyslogConfigError {
    #[error("invalid Syslog TLS algorithms")]
    Algorithms,
    /// The client breaks what its declaration or its side demands, which the frames beneath name.
    #[error("invalid Syslog client configuration")]
    Client,
    /// A deadline key's value breaks the deadline rule, which the frames beneath name with the key.
    #[error("invalid Syslog client deadline")]
    InvalidDeadline,
    /// The listener cannot use the TLS file its client names under `key`, which the frames beneath
    /// name with the reason.
    #[error("invalid Syslog client config key '{key}'")]
    TlsFile { key: &'static str },
    #[error("invalid Syslog TLS configuration: {reason}")]
    TlsMaterial { reason: String },
}

/// The rustls configuration of a collector's client: its `tls_ca_file` trust root and optional
/// client identity, which the shared provider reads from the rendered entries.
pub(crate) fn tls_client_config(
    entries: &[ClientConfigEntry],
    tls_policy: &nervix_connector::OutwardTlsPolicy,
) -> error_stack::Result<StdArc<rustls::ClientConfig>, SyslogConfigError> {
    let mapping_input =
        RustlsClientConfigProvider::new(entries, tls_policy).build_with_default_roots();
    match mapping_input {
        Ok(mapped_value) => Ok(mapped_value),
        Err(error) => Err({
            let reason = error.to_string();
            error.change_context(SyslogConfigError::TlsMaterial { reason })
        }),
    }
}

/// The rustls configuration of a TLS listener: its server identity, and the client verifier its
/// `tls_client_ca_file` turns on.
pub(crate) fn tls_server_config(
    tls: &SyslogListenerTls,
    policy: &nervix_connector::OutwardTlsPolicy,
) -> error_stack::Result<StdArc<ServerConfig>, SyslogConfigError> {
    nervix_crypto::tls::install_default_provider();
    let unusable = |key| SyslogConfigError::TlsFile { key };
    let cert_file = TlsFile::read(tls.cert_file.clone(), "Syslog TLS server certificate")
        .change_context(unusable("tls_cert_file"))?;
    let key_file = TlsFile::read(tls.key_file.clone(), "Syslog TLS server private key")
        .change_context(unusable("tls_key_file"))?;
    let certs = cert_file
        .required_certificates()
        .change_context(unusable("tls_cert_file"))?;
    let key = key_file
        .required_private_key()
        .change_context(unusable("tls_key_file"))?;
    let builder = ServerConfig::builder_with_provider(policy.provider())
        .with_safe_default_protocol_versions()
        .change_context(SyslogConfigError::Algorithms)?;
    let config = {
        let mapping_input = if let Some(ca_file) = tls.client_ca_file.as_ref() {
            let authority = TlsFile::read(ca_file.clone(), "Syslog TLS client CA certificate")
                .change_context(unusable("tls_client_ca_file"))?;
            let authority_certs = authority
                .required_certificates()
                .change_context(unusable("tls_client_ca_file"))?;
            let mut roots = RootCertStore::empty();
            for cert in authority_certs {
                {
                    let mapping_input = roots.add(cert);
                    match mapping_input {
                        Ok(mapped_value) => Ok(mapped_value),
                        Err(error) => Err({
                            let reason = format!(
                                "invalid Syslog client config key 'tls_client_ca_file' '{}': \
                                 {error}",
                                ca_file.display()
                            );
                            Report::new(error)
                                .change_context(SyslogConfigError::TlsMaterial { reason })
                        }),
                    }
                }?;
            }
            let verifier = {
                let mapping_input = WebPkiClientVerifier::builder(StdArc::new(roots)).build();
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(error) => Err({
                        let reason = format!(
                            "invalid Syslog client config key 'tls_client_ca_file' '{}': {error}",
                            ca_file.display()
                        );
                        Report::new(error).change_context(SyslogConfigError::TlsMaterial { reason })
                    }),
                }
            }?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
        } else {
            builder.with_no_client_auth().with_single_cert(certs, key)
        };
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let reason = format!("invalid Syslog TLS server identity: {error}");
                Report::new(error).change_context(SyslogConfigError::TlsMaterial { reason })
            }),
        }
    }?;
    Ok(StdArc::new(policy.server_config(config)))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::path::PathBuf;

    use nervix_connector_fake::DamagedKeyFile;

    use super::*;

    #[test]
    fn syslog_tls_material_read_failures_keep_their_context() {
        let missing = "/definitely/missing/nervix-syslog-tls.pem";
        let collector = [ClientConfigEntry {
            key: "tls_ca_file".to_string(),
            value: missing.to_string(),
        }];
        let error = tls_client_config(&collector, &Default::default())
            .expect_err("a missing collector CA file must fail");
        assert!(matches!(
            error.current_context(),
            SyslogConfigError::TlsMaterial { .. }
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
                    "Syslog TLS server private key",
                    SyslogListenerTls {
                        key_file: file.clone(),
                        ..listener.clone()
                    },
                ),
                (
                    "tls_cert_file",
                    "Syslog TLS server certificate",
                    SyslogListenerTls {
                        cert_file: file.clone(),
                        ..listener.clone()
                    },
                ),
                (
                    "tls_client_ca_file",
                    "Syslog TLS client CA certificate",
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
            let error = tls_client_config(&entries, &Default::default())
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
                    "invalid Syslog client config key 'tls_cert_file': Syslog TLS server \
                     certificate '{}' holds no PEM certificate",
                    empty.display()
                ),
            ),
            (
                SyslogListenerTls {
                    key_file: identity.certificate.clone(),
                    ..listener.clone()
                },
                format!(
                    "invalid Syslog client config key 'tls_key_file': Syslog TLS server private \
                     key '{}' holds no PEM private key",
                    identity.certificate.display()
                ),
            ),
            (
                SyslogListenerTls {
                    client_ca_file: Some(empty.clone()),
                    ..listener
                },
                format!(
                    "invalid Syslog client config key 'tls_client_ca_file': Syslog TLS client CA \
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
