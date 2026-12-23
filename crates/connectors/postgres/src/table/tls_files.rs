//! What is wrong with the TLS files the driver reads for a Postgres pool, once it refused them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which files the driver reads for one pool, whether the client's entries, its address
//!   or the node's environment name them; telling a failure that may repeat what one of them holds
//!   from every other one; and having the node look at those files.
//! - **Depends on.** The driver's connection options and errors, the connector contract's look at
//!   the files a driver reads itself, the PEM parser's error type and `error-stack`.
//! - **Must not know.** How a connection is opened or borrowed, which emitter asked for it, or how
//!   its failure is reported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns reading the driver's refusals of TLS files")
)]

use std::path::PathBuf;

use error_stack::Report;
use nervix_connector::{ClientConfigError, ClientTlsPaths, DriverTlsFiles, DriverTrust};
use nervix_execution::Executor;
use rustls_pki_types::pem;
use sqlx::{ConnectOptions as _, postgres::PgConnectOptions};

#[cfg(test)]
mod tests;

/// How the driver describes a certificate or a private key it reads from a file: the path follows.
/// The node's environment can also give it the PEM text itself, and that text is then all there is.
const FILE: &str = "file: ";

/// How PEM text starts.
const PEM_TEXT: &str = "-----BEGIN";

/// How the driver's refusal of a damaged CA certificate starts. Its description follows, which is
/// the PEM text itself when the environment gave that.
const INVALID_CA: &str = "Invalid certificate ";

/// How the configuration failures start that repeat no file: an address that names half an
/// identity, and a user or a password the driver cannot log in with.
const CONFIGURATION_WITHOUT_A_FILE: [&str; 2] = [
    "user auth key and certs must be given together",
    "Failed to saslprep ",
];

/// The TLS files the driver reads for one pool: again for every connection, on its own.
pub(super) struct PostgresTlsFiles(DriverTlsFiles);

impl PostgresTlsFiles {
    /// The files `driver` names, which are looked at on `executor` once the driver refused them.
    pub(super) fn new(driver: &PgConnectOptions, executor: Executor) -> Self {
        // Without a CA file the driver trusts the authorities it carries.
        Self(DriverTlsFiles::new(
            Self::named_by(driver),
            DriverTrust::Bundled,
            executor,
        ))
    }

    /// The files the driver's options name. The client's entries, its address and the node's
    /// environment can each name one, and only the driver knows which of them counts.
    fn named_by(driver: &PgConnectOptions) -> ClientTlsPaths {
        // The driver tells its options only as a URL, into which it writes the parts of the address
        // as they stand. Some of them make no URL, and one is the password, so each is replaced.
        let options = driver
            .clone()
            .socket("/address")
            .username("user")
            .password("")
            .database("")
            .to_url_lossy();
        let mut files = ClientTlsPaths {
            ca_file: None,
            cert_file: None,
            key_file: None,
        };
        for (option, described) in options.query_pairs() {
            let file = match option.as_ref() {
                "sslrootcert" => &mut files.ca_file,
                "sslcert" => &mut files.cert_file,
                "sslkey" => &mut files.key_file,
                _ => continue,
            };
            *file = Self::path(&described);
        }
        files
    }

    /// The path in `described`, unless PEM text stands there.
    fn path(described: &str) -> Option<PathBuf> {
        let path = described.strip_prefix(FILE)?;
        // The driver takes PEM text in an address for a path, and text in the environment that
        // lost its last dashes as well. A path is shown, and such a text must not be.
        if path.trim_start().starts_with(PEM_TEXT) {
            return None;
        }
        Some(PathBuf::from(path))
    }

    /// What is wrong with the files, when `failure` may repeat what one of them holds, and nothing
    /// for any other failure.
    ///
    /// The driver copies the PEM parser's error into its own, and that error repeats what the
    /// parser read. Whoever reports the failure therefore reports what this returns, and nothing of
    /// the driver's error.
    pub(super) async fn refusal(&self, failure: &sqlx::Error) -> Option<Report<ClientConfigError>> {
        if !Self::refused_by(failure) {
            return None;
        }
        Some(self.0.refusal().await)
    }

    /// Whether `failure` may repeat what a file holds, or PEM text given in the place of one.
    fn refused_by(failure: &sqlx::Error) -> bool {
        match failure {
            // What the parser says about a private key arrives as text among the driver's own, so
            // only the texts known to repeat no file are let through.
            sqlx::Error::Configuration(reason) => {
                let reason = reason.to_string();
                !CONFIGURATION_WITHOUT_A_FILE
                    .iter()
                    .any(|harmless| reason.starts_with(harmless))
            }
            sqlx::Error::Tls(reason) => {
                reason.is::<pem::Error>() || reason.to_string().starts_with(INVALID_CA)
            }
            _ => false,
        }
    }
}
