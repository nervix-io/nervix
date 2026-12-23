//! MongoDB TLS options and the private identity file its driver reads.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Merging a client's CA file and identity files into the driver's TLS options, each
//!   file replacing only its counterpart among the address's options, and refusing an identity
//!   that names only one of its two files or files beside `tls=false`. Preparing the private
//!   combined identity the driver reads: the certificate and the key streamed into one temporary
//!   file as an ordinary blocking call through the node's bounded executor, charged before it runs
//!   and checked for cancellation between its parts. The client's last handle releases the
//!   file for removal through the same executor.
//! - **Depends on.** The `tls_files` module, which it tells the files an identity comes from; the
//!   connector contract's reading of a client's TLS paths, resolved client entries, the node's
//!   bounded executor, `error-stack`, `thiserror`, `strum`, `tempfile`, and the `mongodb` driver's
//!   TLS options.
//! - **Must not know.** Models or Plexus, resource installation, graph execution or another
//!   connector.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns MongoDB TLS preparation")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "receives resolved client entries")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(lifecycle, reason = "prepares one named client's TLS identity")
)]

use std::{
    fs::File,
    io::{self, Write as _},
    path::{Path, PathBuf},
};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use mongodb::options::{ClientOptions, Tls, TlsOptions};
use nervix_connector::{ClientConfigError, ClientTlsPaths, client_tls_paths};
use nervix_execution::{DeferredBlockingCleanup, Executor, MemoryClass};
use nervix_models::ClientConfigEntry;
use tempfile::{NamedTempFile, TempPath};
use thiserror::Error;
use tracing::warn;

use crate::tls_files::MongoDbTlsFiles;

#[derive(Debug, Error)]
pub(crate) enum MongoDbTlsError {
    #[error("invalid TLS configuration")]
    Configuration,
    #[error("TLS files cannot be used with tls=false")]
    Disabled,
    #[error("failed to prepare the TLS identity")]
    PrepareIdentity,
    #[error("TLS preparation exceeds the addressable working set")]
    PreparationSize,
    #[error("failed to create the private TLS identity file")]
    CreateIdentity,
    #[error("failed to open the {part}")]
    OpenIdentityPart { part: IdentityPart },
    #[error("failed to copy the {part}")]
    CopyIdentityPart { part: IdentityPart },
    #[error("failed to separate the identity PEM blocks")]
    SeparateIdentityParts,
    #[error("failed to remove the private TLS identity file")]
    RemoveIdentity,
}

#[derive(Debug, Clone, Copy, strum::Display)]
pub(crate) enum IdentityPart {
    #[strum(serialize = "TLS certificate")]
    Certificate,
    #[strum(serialize = "TLS private key")]
    PrivateKey,
}

struct IdentityFiles {
    certificate: PathBuf,
    private_key: PathBuf,
}

enum ClientTls {
    Native(Option<Tls>),
    Identity {
        options: TlsOptions,
        files: IdentityFiles,
    },
}

/// Native options whose TLS configuration has one owner until it is prepared.
pub(crate) struct MongoDbClientOptions {
    options: ClientOptions,
    tls: ClientTls,
}

/// The native driver's complete options and the file they borrow until the client ends.
pub(crate) struct PreparedMongoDbClient {
    pub(crate) options: ClientOptions,
    pub(crate) identity: Option<MongoDbIdentity>,
    /// The files the client's identity comes from, when it has one.
    pub(crate) tls_files: Option<MongoDbTlsFiles>,
}

/// The private file retained through client preparation and the lifetime of the shared client.
pub(crate) struct MongoDbIdentity(Option<IdentityRemoval>);

struct IdentityRemoval {
    path: TempPath,
    cleanup: DeferredBlockingCleanup,
}

impl MongoDbIdentity {
    pub(crate) fn path(&self) -> &Path {
        &self
            .0
            .as_ref()
            .assured("the identity keeps its file until drop")
            .path
    }
}

impl Drop for MongoDbIdentity {
    fn drop(&mut self) {
        let IdentityRemoval { path, cleanup } =
            self.0.take().assured("the identity is released once");
        cleanup.spawn(|executor| async move {
            if let Err(error) = remove_identity(path, &executor).await {
                warn!(error = %format_args!("{error:#}"), "MongoDB TLS identity cleanup failed");
            }
        });
    }
}

async fn remove_identity(
    path: TempPath,
    executor: &Executor,
) -> error_stack::Result<(), MongoDbTlsError> {
    let bytes = std::mem::size_of::<TempPath>()
        .checked_add(path.as_os_str().len())
        .ok_or_else(|| Report::new(MongoDbTlsError::RemoveIdentity))?;
    let bytes = u64::try_from(bytes).change_context(MongoDbTlsError::RemoveIdentity)?;
    let charge = executor
        .reserve(MemoryClass::Management, bytes)
        .await
        .change_context(MongoDbTlsError::RemoveIdentity)?;
    executor
        .run_blocking(charge, move |_, _| match path.close() {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(Report::new(error).change_context(MongoDbTlsError::RemoveIdentity)),
        })
        .await
        .change_context(MongoDbTlsError::RemoveIdentity)?
}

impl MongoDbClientOptions {
    /// The driver's options as the connection string and the client's keys left them.
    #[cfg(test)]
    pub(crate) fn driver_options(&self) -> &ClientOptions {
        &self.options
    }

    pub(crate) fn new(
        mut options: ClientOptions,
        config: &[ClientConfigEntry],
    ) -> error_stack::Result<Self, MongoDbTlsError> {
        let native = options.tls.take();
        let ClientTlsPaths {
            ca_file,
            cert_file,
            key_file,
        } = client_tls_paths(config);
        let identity = match (cert_file, key_file) {
            (Some(certificate), Some(private_key)) => Some(IdentityFiles {
                certificate,
                private_key,
            }),
            (None, None) => None,
            _ => {
                return Err(Report::new(ClientConfigError::IncompleteTlsIdentity)
                    .change_context(MongoDbTlsError::Configuration));
            }
        };
        if ca_file.is_none() && identity.is_none() {
            return Ok(Self {
                options,
                tls: ClientTls::Native(native),
            });
        }
        let mut tls = match native {
            Some(Tls::Enabled(tls)) => tls,
            None => TlsOptions::default(),
            Some(Tls::Disabled) => return Err(Report::new(MongoDbTlsError::Disabled)),
        };
        if let Some(ca_file) = ca_file {
            tls.ca_file_path = Some(ca_file);
        }
        let tls = match identity {
            Some(files) => ClientTls::Identity {
                options: tls,
                files,
            },
            None => ClientTls::Native(Some(Tls::Enabled(tls))),
        };
        Ok(Self { options, tls })
    }

    pub(crate) async fn prepare(
        self,
        executor: &Executor,
    ) -> error_stack::Result<PreparedMongoDbClient, MongoDbTlsError> {
        let Self { mut options, tls } = self;
        match tls {
            ClientTls::Native(tls) => {
                let tls_files = match &tls {
                    // An address names one file for both parts of its identity.
                    Some(Tls::Enabled(TlsOptions {
                        cert_key_file_path: Some(both),
                        ..
                    })) => Some(MongoDbTlsFiles::new(
                        both.clone(),
                        both.clone(),
                        executor.clone(),
                    )),
                    _ => None,
                };
                options.tls = tls;
                Ok(PreparedMongoDbClient {
                    options,
                    identity: None,
                    tls_files,
                })
            }
            ClientTls::Identity {
                options: mut tls,
                files,
            } => {
                let tls_files = MongoDbTlsFiles::new(
                    files.certificate.clone(),
                    files.private_key.clone(),
                    executor.clone(),
                );
                let identity = files.prepare(executor).await?;
                tls.cert_key_file_path = Some(identity.path().to_path_buf());
                options.tls = Some(Tls::Enabled(tls));
                Ok(PreparedMongoDbClient {
                    options,
                    identity: Some(identity),
                    tls_files: Some(tls_files),
                })
            }
        }
    }
}

impl IdentityFiles {
    async fn prepare(
        self,
        executor: &Executor,
    ) -> error_stack::Result<MongoDbIdentity, MongoDbTlsError> {
        let root = std::env::temp_dir();
        // The source files are streamed rather than collected into a PEM buffer. Reserve the
        // owned inputs and temporary path construction; the worker's I/O buffer stays on its stack.
        let root_paths = root
            .capacity()
            .checked_mul(2)
            .ok_or_else(|| Report::new(MongoDbTlsError::PreparationSize))?;
        let file_paths = std::mem::size_of::<NamedTempFile>()
            .checked_mul(2)
            .ok_or_else(|| Report::new(MongoDbTlsError::PreparationSize))?;
        let mut bytes = std::mem::size_of::<Self>();
        for capacity in [
            self.certificate.capacity(),
            self.private_key.capacity(),
            root_paths,
            file_paths,
        ] {
            bytes = bytes
                .checked_add(capacity)
                .ok_or_else(|| Report::new(MongoDbTlsError::PreparationSize))?;
        }
        let bytes = u64::try_from(bytes).change_context(MongoDbTlsError::PreparationSize)?;
        let reservation = executor
            .reserve(MemoryClass::Management, bytes)
            .await
            .change_context(MongoDbTlsError::PrepareIdentity)?;
        let cleanup = executor.defer_blocking_cleanup();
        executor
            .run_blocking(reservation, move |_, cancellation| {
                cancellation
                    .check()
                    .change_context(MongoDbTlsError::PrepareIdentity)?;
                let mut identity =
                    NamedTempFile::new_in(root).change_context(MongoDbTlsError::CreateIdentity)?;
                for (path, part) in [
                    (&self.certificate, IdentityPart::Certificate),
                    (&self.private_key, IdentityPart::PrivateKey),
                ] {
                    cancellation
                        .check()
                        .change_context(MongoDbTlsError::PrepareIdentity)?;
                    let mut source = File::open(path)
                        .change_context(MongoDbTlsError::OpenIdentityPart { part })?;
                    io::copy(&mut source, identity.as_file_mut())
                        .change_context(MongoDbTlsError::CopyIdentityPart { part })?;
                    identity
                        .write_all(b"\n")
                        .change_context(MongoDbTlsError::SeparateIdentityParts)?;
                }
                // Up to this point a failed write can remove the file in this blocking call.
                // From here on the identity only schedules removal, even if startup is cancelled
                // and the blocking call's result is dropped before reaching the caller.
                identity.disable_cleanup(true);
                let path = identity.into_temp_path();
                Ok(MongoDbIdentity(Some(IdentityRemoval { path, cleanup })))
            })
            .await
            .change_context(MongoDbTlsError::PrepareIdentity)?
    }
}
