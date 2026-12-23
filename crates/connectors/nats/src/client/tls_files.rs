//! What is wrong with the TLS files the driver reads for a NATS client, once it refused them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Telling a connection failure that is the driver's refusal of the client's TLS files,
//!   or of its host's trust store, from every other one, and having the node look at those files.
//! - **Depends on.** The connector contract's look at the files a driver reads itself, `async-nats`'
//!   connection failure and `error-stack`.
//! - **Must not know.** How a connection is opened, which entity it serves, or how its failure is
//!   reported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns reading the driver's refusals of TLS files")
)]

use std::{error::Error as _, io};

use async_nats::{ConnectError, ConnectErrorKind};
use error_stack::Report;
use nervix_connector::{ClientConfigError, ClientTlsPaths, DriverTlsFiles, DriverTrust};
use nervix_execution::Executor;

#[cfg(test)]
mod tests;

/// How the driver's refusal of its host's trust store starts. The text is all that tells it from
/// the driver's other refusals of the same kind, which name no file and repeat none.
const UNREAD_HOST_TRUST: &str = "could not load platform certs: ";

/// The TLS files the driver reads for one client: again for every connection, on its own.
pub(crate) struct NatsTlsFiles(DriverTlsFiles);

impl NatsTlsFiles {
    /// The files at `paths`, which are looked at on `executor` once the driver refused them.
    pub(super) fn new(paths: ClientTlsPaths, executor: Executor) -> Self {
        // Without a CA file the driver trusts its host, and only a trust store it can read whole.
        Self(DriverTlsFiles::new(paths, DriverTrust::Host, executor))
    }

    /// What is wrong with the files, when `failure` is the driver's refusal of them, and nothing
    /// for any other failure.
    ///
    /// The driver copies the PEM parser's error into its own, and that error repeats what the file
    /// holds. Whoever reports the failure therefore reports what this returns, and nothing of the
    /// driver's error.
    pub(crate) async fn refusal(
        &self,
        failure: &ConnectError,
    ) -> Option<Report<ClientConfigError>> {
        if !Self::refused_by(failure) {
            return None;
        }
        Some(self.0.refusal().await)
    }

    /// Whether `failure` says that the driver could not use a file, or its host's trust store.
    ///
    /// The driver prepares TLS before the handshake, and every failure of its preparation is an I/O
    /// error whose kind tells what failed.
    fn refused_by(failure: &ConnectError) -> bool {
        if failure.kind() != ConnectErrorKind::Tls {
            return false;
        }
        let Some(preparation) = failure.source() else {
            return false;
        };
        let Some(preparation) = preparation.downcast_ref::<io::Error>() else {
            // The server's name is no name a certificate can carry.
            return false;
        };
        match preparation.kind() {
            // A certificate of the CA file is no trust anchor, for a reason that shows none of it.
            io::ErrorKind::InvalidInput => false,
            // The host's trust store, an identity whose parts do not belong together, or work that
            // did not run.
            io::ErrorKind::Other => preparation.to_string().starts_with(UNREAD_HOST_TRUST),
            // A file that is damaged, or that could not be opened, which the driver does not name.
            _ => true,
        }
    }
}
