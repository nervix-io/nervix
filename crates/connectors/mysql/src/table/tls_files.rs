//! What is wrong with the TLS files the driver reads for a MySQL pool, once it refused them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Telling a failed connection that repeats what the PEM reader says of a TLS file from
//!   every other one, and having the node look at the client's files.
//! - **Depends on.** The driver's error, the connector contract's look at the files a driver reads
//!   itself and `error-stack`.
//! - **Must not know.** How a connection is opened or borrowed, which emitter asked for it, or how
//!   its failure is reported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns reading the driver's refusals of TLS files")
)]

use std::io;

use error_stack::Report;
use mysql_async::IoError;
use nervix_connector::{ClientConfigError, ClientTlsPaths, DriverTlsFiles, DriverTrust};
use nervix_execution::Executor;

#[cfg(test)]
mod tests;

/// How each error of the driver's PEM reader starts. It reaches the connector as an I/O error of
/// invalid data, as a broken answer of the server does, so the text is all that tells them apart.
const PEM_READER_ERRORS: [&str; 6] = [
    "section end ",
    "illegal section start: ",
    "InvalidCharacter(",
    "PrematurePadding",
    "InvalidTrailingPadding",
    "SectionTooLarge",
];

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
        if !Self::refused_by(failure) {
            return None;
        }
        Some(self.0.refusal().await)
    }

    fn refused_by(failure: &mysql_async::Error) -> bool {
        let mysql_async::Error::Io(IoError::Io(failure)) = failure else {
            return false;
        };
        if failure.kind() != io::ErrorKind::InvalidData {
            return false;
        }
        let reason = failure.to_string();
        PEM_READER_ERRORS
            .iter()
            .any(|start| reason.starts_with(start))
    }
}
