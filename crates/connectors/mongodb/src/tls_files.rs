//! What is wrong with the files a MongoDB client's identity comes from, once its driver refused it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Telling the driver's refusal of a client certificate or its private key from every
//!   other failure to construct a client, and having the node look at the files both come from.
//! - **Depends on.** The driver's error, the connector contract's look at the files a driver reads
//!   itself and `error-stack`.
//! - **Must not know.** How the identity the driver reads is prepared, how a client is constructed,
//!   or how its failure is reported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns reading the driver's refusals of an identity")
)]

use std::path::PathBuf;

use error_stack::Report;
use mongodb::error::ErrorKind;
use nervix_connector::{ClientConfigError, ClientTlsPaths, DriverTlsFiles, DriverTrust};
use nervix_execution::Executor;

/// How the driver's refusals of what an identity file holds start. Every refusal of a TLS
/// configuration is of one kind, and its text is all that tells these from the others.
///
/// The first two go on with the PEM parser's error, which repeats what the parser read. The last is
/// all the driver says of a certificate whose section has no end: it reads the certificate and the
/// private key as one file, in which the section of the key takes the place of that one.
const REFUSALS_OF_CONTENT: [&str; 3] = [
    "Unable to parse PEM-encoded client certificate from ",
    "Unable to parse PEM-encoded item from ",
    "peer sent no certificates",
];

/// The files a client's identity comes from, which its driver reads as one when it is constructed.
pub(crate) struct MongoDbTlsFiles(DriverTlsFiles);

impl MongoDbTlsFiles {
    /// The files that hold the client's certificate and its private key, which can be the same one,
    /// and which are looked at on `executor` once the driver refused the identity.
    pub(crate) fn new(certificate: PathBuf, private_key: PathBuf, executor: Executor) -> Self {
        let identity = ClientTlsPaths {
            // The driver skips what it cannot read of a CA file, so it refuses no identity for it.
            ca_file: None,
            cert_file: Some(certificate),
            key_file: Some(private_key),
        };
        Self(DriverTlsFiles::new(
            identity,
            DriverTrust::Bundled,
            executor,
        ))
    }

    /// What is wrong with the files, when the driver's `failure` is about what one of them holds,
    /// and nothing for any other failure.
    ///
    /// Such a failure may repeat what a damaged file holds. Whoever reports it therefore reports
    /// what this returns, and nothing of the driver's error.
    pub(crate) async fn refusal(
        &self,
        failure: &mongodb::error::Error,
    ) -> Option<Report<ClientConfigError>> {
        let ErrorKind::InvalidTlsConfig { message, .. } = failure.kind.as_ref() else {
            return None;
        };
        if !REFUSALS_OF_CONTENT
            .iter()
            .any(|start| message.starts_with(start))
        {
            return None;
        }
        Some(self.0.refusal().await)
    }
}
