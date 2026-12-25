//! What is wrong with the TLS files the driver reads for a MySQL pool, once it refused them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Recognizing the driver's PEM refusals and having the node inspect the client's TLS
//!   files for a diagnostic that withholds their contents.
//! - **Depends on.** The driver's error, the connector contract's look at the files a driver reads
//!   itself and `error-stack`.
//! - **Must not know.** How a connection is opened or borrowed, which emitter asked for it, or how
//!   its failure is reported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns reading the driver's refusals of TLS files")
)]

use error_stack::Report;
use mysql_async::{IoError, TlsError};
use nervix_connector::{ClientConfigError, ClientTlsPaths, DriverTlsFiles, DriverTrust};
use nervix_execution::Executor;

#[cfg(test)]
mod tests;

/// The TLS files the driver reads for one pool on its own, again until it could use them once.
#[derive(Clone)]
pub(super) struct MySqlTlsFiles(DriverTlsFiles);

impl MySqlTlsFiles {
    /// The files at `paths`, which are looked at on `executor` once the driver refused them.
    pub(super) fn new(paths: ClientTlsPaths, executor: Executor) -> Self {
        // Without a CA file the driver trusts the authorities it carries.
        Self(DriverTlsFiles::new(paths, DriverTrust::Bundled, executor))
    }

    /// What is wrong with the files, when `failure` repeats what the PEM reader says of one, and
    /// nothing for any other failure.
    ///
    /// The reader repeats what a damaged file holds. Whoever reports the failure therefore reports
    /// what this returns, and nothing of the driver's error.
    pub(super) async fn refusal(
        &self,
        failure: &mysql_async::Error,
    ) -> Option<Report<ClientConfigError>> {
        match failure {
            mysql_async::Error::Io(IoError::Tls(TlsError::Pem(_))) => Some(self.0.refusal().await),
            _ => None,
        }
    }
}
