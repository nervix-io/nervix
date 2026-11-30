//! A TLS client whose CA file replaces the trust store of its host.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The client's identity and, when it names a CA file, its trust anchors, each read
//!   once when the client opens; the host's trust store, which a client that names none reads when
//!   it opens or again for every connection, as it asks; the configuration one connection is made
//!   with; and running that work, which blocks on files, on the node's bounded executor.
//! - **Depends on.** The shared client configuration builder, the host's trust store, the outward
//!   TLS policy, the bounded executor, and the primitive boundary's shared ownership and
//!   publication.
//! - **Must not know.** Which connector or driver the connection is for, how it is dialled, or who
//!   retries it.
//!
//! # What a connection trusts
//!
//! A client that names a `tls_ca_file` trusts only the certificates in it, and every connection
//! shares one configuration. A client that names none trusts its host, and says when it reads the
//! host's store ([`HostTrustReading`]):
//!
//! - Once, when it opens. Every connection shares one configuration, trusts what the store held
//!   then, and waits for no file.
//! - Again for every connection. An authority an operator adds to the store or withdraws from it
//!   counts from the next connection on. A connection that finds the store as the one before it did
//!   shares that one's configuration, so a server may resume a session with it.
//!
//! A part of the store that cannot be read, and a certificate in it that is no trust anchor, leave
//! the rest trusted. They are reported rather than absorbed, because the store is where an operator
//! installs a private authority: a server whose authority went unread fails its handshake exactly
//! as one whose authority was never installed does. They are reported when the store is first read
//! and when what it yields changes, not by every connection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

use std::fmt;

use error_stack::{Report, ResultExt as _};
use nervix_execution::{Executor, MemoryClass, StorageClass};
use nervix_models::ClientConfigEntry;
use nervix_primitives::{
    publication::ArcSwapOption,
    sync::{Arc, StdArc},
};
use nervix_tls::OutwardTlsPolicy;
use rustls::{ClientConfig as RustlsClientConfig, RootCertStore, client::ResolvesClientCert};

use super::{
    HostTrustStore, RustlsClientConfigProvider, ServerCertificateTrust, TlsClientConfigError,
};
use crate::client_config::{ClientTlsPaths, client_tls_paths};

/// When a client that names no `tls_ca_file` reads its host's trust store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostTrustReading {
    /// Once, when the client opens, so none of its connections waits for a file. Each trusts what
    /// the store held then.
    AtOpen,
    /// Again for every connection, so each trusts what the store holds when it opens.
    EachConnection,
}

/// A TLS client that trusts only its `tls_ca_file`, or its host's trust store when it names none.
#[derive(Clone)]
pub struct ReplacementCaTls {
    trust: ClientTrust,
    executor: Executor,
}

/// Where the trust anchors of a client's connections come from.
#[derive(Clone)]
enum ClientTrust {
    /// What the client read when it opened, its `tls_ca_file` or its host's trust store, in the one
    /// configuration every connection shares.
    ReadAtOpen(StdArc<RustlsClientConfig>),
    /// The host's trust store, as each connection finds it.
    Host(Arc<HostTrust>),
}

/// What a client that reads its host's trust store for every connection makes each one's
/// configuration from.
struct HostTrust {
    /// What the client presents to a server that asks for a certificate.
    identity: StdArc<dyn ResolvesClientCert>,
    policy: OutwardTlsPolicy,
    /// What the latest connection found, which the next one shares while the store yields the
    /// same.
    latest: ArcSwapOption<FoundTrust>,
}

/// What one connection found in the host's trust store, and the configuration made from it.
struct FoundTrust {
    anchors: StdArc<RootCertStore>,
    unusable: UnusableTrust,
    config: StdArc<RustlsClientConfig>,
}

/// How much of the host's trust store a connection could not use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct UnusableTrust {
    /// Parts of the store that could not be read.
    unread: usize,
    /// Certificates that were read and are no trust anchor.
    rejected: usize,
}

impl FoundTrust {
    /// Whether another reading of the store that yields `anchors`, and leaves `unusable` out,
    /// yields what this one did.
    fn yields(&self, anchors: &RootCertStore, unusable: UnusableTrust) -> bool {
        self.unusable == unusable && self.anchors.roots == anchors.roots
    }
}

impl HostTrust {
    /// The configuration of a connection that found the host's trust store as `store` holds it.
    fn configuration(
        &self,
        store: HostTrustStore,
    ) -> Result<StdArc<RustlsClientConfig>, Report<TlsClientConfigError>> {
        let unusable = UnusableTrust {
            unread: store.unread.len(),
            rejected: store.rejected.len(),
        };
        if let Some(latest) = self.latest.load_full()
            && latest.yields(&store.anchors, unusable)
        {
            return Ok(latest.config.clone());
        }
        store.report_unusable();
        let anchors = StdArc::new(store.anchors);
        let client = RustlsClientConfigProvider::trusting(
            &self.policy,
            anchors.clone(),
            ServerCertificateTrust::NamedAndAnchored,
        )?;
        let client = client.with_client_cert_resolver(self.identity.clone());
        let config = StdArc::new(self.policy.client_config(client));
        // Connections that open at once may each make a configuration of their own. Each is
        // complete for the store its connection read, whichever one the next connection finds.
        self.latest.store(Some(StdArc::new(FoundTrust {
            anchors,
            unusable,
            config: config.clone(),
        })));
        Ok(config)
    }
}

impl ReplacementCaTls {
    /// Reads the TLS files `entries` name, for a client under `policy` that reads its host's trust
    /// store as `reading` says when it names no CA file.
    ///
    /// A file that cannot be read or used refuses the client here, whether or not it connects.
    pub async fn open(
        entries: &[ClientConfigEntry],
        reading: HostTrustReading,
        policy: &OutwardTlsPolicy,
        executor: &Executor,
    ) -> Result<Self, Report<TlsClientConfigError>> {
        let tls = client_tls_paths(entries);
        let policy = policy.clone();
        let trust = Self::prepare(executor, move || Self::read(&tls, reading, policy)).await?;
        Ok(Self {
            trust,
            executor: executor.clone(),
        })
    }

    /// The configuration of a connection that opens now.
    pub async fn connection(
        &self,
    ) -> Result<StdArc<RustlsClientConfig>, Report<TlsClientConfigError>> {
        let host = match &self.trust {
            ClientTrust::ReadAtOpen(config) => return Ok(config.clone()),
            ClientTrust::Host(host) => host.clone(),
        };
        Self::prepare(&self.executor, move || {
            host.configuration(HostTrustStore::read())
        })
        .await
    }

    fn read(
        tls: &ClientTlsPaths,
        reading: HostTrustReading,
        policy: OutwardTlsPolicy,
    ) -> Result<ClientTrust, Report<TlsClientConfigError>> {
        nervix_crypto::tls::install_default_provider();
        let anchors = match (tls.ca_file.as_ref(), reading) {
            (Some(ca_file), _) => {
                let mut anchors = RootCertStore::empty();
                RustlsClientConfigProvider::add_ca_file(&mut anchors, ca_file)?;
                anchors
            }
            (None, HostTrustReading::AtOpen) => {
                let store = HostTrustStore::read();
                store.report_unusable();
                store.anchors
            }
            (None, HostTrustReading::EachConnection) => {
                // Each connection makes its configuration from the store it finds, so only the
                // identity of this one, which trusts nothing, is kept.
                let config = Self::configuration(tls, &policy, RootCertStore::empty())?;
                return Ok(ClientTrust::Host(Arc::new(HostTrust {
                    identity: config.client_auth_cert_resolver,
                    policy,
                    latest: ArcSwapOption::empty(),
                })));
            }
        };
        let config = Self::configuration(tls, &policy, anchors)?;
        Ok(ClientTrust::ReadAtOpen(StdArc::new(
            policy.client_config(config),
        )))
    }

    /// The configuration of a client that trusts `anchors` and presents the identity the files of
    /// `tls` hold.
    fn configuration(
        tls: &ClientTlsPaths,
        policy: &OutwardTlsPolicy,
        anchors: RootCertStore,
    ) -> Result<RustlsClientConfig, Report<TlsClientConfigError>> {
        let client = RustlsClientConfigProvider::trusting(
            policy,
            StdArc::new(anchors),
            ServerCertificateTrust::NamedAndAnchored,
        )?;
        RustlsClientConfigProvider::presenting(client, tls)
    }

    /// Runs `job`, which reads TLS files, on the node's bounded executor.
    async fn prepare<T: Send + 'static>(
        executor: &Executor,
        job: impl FnOnce() -> Result<T, Report<TlsClientConfigError>> + Send + 'static,
    ) -> Result<T, Report<TlsClientConfigError>> {
        // How much the files and the store hold is known only once they are read, so the job takes
        // the token that admits it in its class's order.
        let charge = executor
            .reserve_admission(MemoryClass::Management)
            .await
            .change_context(TlsClientConfigError::Prepare)?;
        executor
            .run_storage(
                StorageClass::Filesystem,
                charge,
                move |_charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(TlsClientConfigError::Prepare)?;
                    job()
                },
            )
            .await
            .change_context(TlsClientConfigError::Prepare)?
    }
}

impl fmt::Debug for ReplacementCaTls {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplacementCaTls")
            .finish_non_exhaustive()
    }
}
