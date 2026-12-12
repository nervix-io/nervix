//! One node's key source and the check that reads it and publishes what it provides.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The configured source (none, an inline document or a document file), the files a
//!   check watches, stat-first change detection, confirming a loss before adopting it, and each
//!   check's typed outcome.
//! - **Depends on.** Document decoding, secret resolution, key-set adoption and Tokio's filesystem.
//! - **Must not know.** File-change notifications, timers, metrics, logs or the command line.
//!
//! A check that finds every watched file as the previous check saw it does nothing. A loss (the
//! document, the metadata secret or a held generation's secret becoming missing or denied) is
//! adopted only when the next check sees the same loss, so the instant of an atomic replacement,
//! such as a Kubernetes secret's directory swap, does not drop keys.

use std::{
    collections::BTreeSet,
    io,
    os::unix::fs::MetadataExt as _,
    path::{Path, PathBuf},
};

use error_stack::Report;
use nervix_primitives::{sync::Arc, task::consume_budget};
use zeroize::Zeroizing;

use crate::{
    document::{Document, DocumentError, DocumentLimits},
    keyset::{KeySet, Loss, ProviderState, Refusal, Resolved, StorageKeys, Summary},
    provider::{Subject, Unavailability},
    secrets::{DocumentRead, read_document_file},
};

/// Where a node's key document comes from.
pub enum KeySource {
    /// No key source: the node runs without keys.
    None,
    /// A document given on the command line or in the environment, fixed until restart.
    Inline(Zeroizing<String>),
    /// A document file, re-read when it or a secret file it references changes.
    File(PathBuf),
}

impl KeySource {
    /// How the effective configuration names the source, never showing an inline document.
    #[must_use]
    pub fn described(&self) -> String {
        match self {
            Self::None => "none".to_owned(),
            Self::Inline(_) => "inline (redacted)".to_owned(),
            Self::File(path) => format!("file {}", path.display()),
        }
    }
}

/// What one file looked like at a check, compared only for equality.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Stamp {
    Present {
        device: u64,
        inode: u64,
        length: u64,
        modified_seconds: i64,
        modified_nanoseconds: i64,
        changed_seconds: i64,
        changed_nanoseconds: i64,
    },
    Missing(io::ErrorKind),
}

async fn stamp(path: &Path) -> Stamp {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Stamp::Present {
            device: metadata.dev(),
            inode: metadata.ino(),
            length: metadata.size(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        },
        Err(error) => Stamp::Missing(error.kind()),
    }
}

/// What the check observed before reading the files, with secrets in watched-path order.
#[derive(PartialEq, Eq)]
struct Stamps {
    document: Option<Stamp>,
    secrets: Vec<Stamp>,
}

async fn secret_stamps(files: &BTreeSet<PathBuf>) -> Vec<Stamp> {
    let mut stamps = Vec::with_capacity(files.len());
    for path in files {
        consume_budget().await;
        stamps.push(stamp(path).await);
    }
    stamps
}

/// Why a replacement was not adopted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplacementFailure {
    /// The document could not be read or decoded.
    Document(DocumentError),
    /// The document was refused against the adopted set.
    Refused(Refusal),
}

impl std::fmt::Display for ReplacementFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Document(error) => write!(formatter, "{error}"),
            Self::Refused(refusal) => write!(formatter, "{refusal}"),
        }
    }
}

/// What one check did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckOutcome {
    /// Nothing the check watches changed.
    Unchanged,
    /// A document was adopted.
    Adopted {
        summary: Summary,
        unavailable: Vec<(Subject, Unavailability)>,
    },
    /// A replacement was refused; `kept` tells whether an adopted set remains in use.
    Refused {
        failure: ReplacementFailure,
        kept: bool,
    },
    /// The source is unavailable and no keys are provided.
    Unavailable { class: Unavailability },
    /// A loss waits for the next check to confirm it.
    LossPending { losses: usize },
}

/// The owner of one node's key source, checked by its reload loop.
pub struct Loader {
    source: KeySource,
    limits: DocumentLimits,
    secret_files: BTreeSet<PathBuf>,
    stamps: Option<Stamps>,
    pending_source_loss: Option<Unavailability>,
    pending_losses: Option<BTreeSet<Loss>>,
    /// Allows an owner test to replace a file just after the check publishes what it read.
    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) after_publish: Option<Box<dyn FnOnce() + Send>>,
}

impl Loader {
    #[must_use]
    pub fn new(source: KeySource, limits: DocumentLimits) -> Self {
        Self {
            source,
            limits,
            secret_files: BTreeSet::new(),
            stamps: None,
            pending_source_loss: None,
            pending_losses: None,
            #[cfg(all(test, not(feature = "shuttle")))]
            after_publish: None,
        }
    }

    #[must_use]
    pub fn source(&self) -> &KeySource {
        &self.source
    }

    /// The state a node publishes before its first check.
    #[must_use]
    pub fn initial_state(&self) -> ProviderState {
        match self.source {
            KeySource::None => ProviderState::NoSource,
            KeySource::Inline(_) | KeySource::File(_) => {
                ProviderState::Unavailable(Unavailability::SourceUnreachable)
            }
        }
    }

    /// Every file whose change should start a check: the document file and the secret files of
    /// the last document read.
    #[must_use]
    pub fn watched_files(&self) -> Vec<PathBuf> {
        let mut files = Vec::new();
        if let KeySource::File(path) = &self.source {
            files.push(path.clone());
        }
        files.extend(self.secret_files.iter().cloned());
        files
    }

    async fn stamps(&self) -> Stamps {
        let document = match &self.source {
            KeySource::File(path) => Some(stamp(path).await),
            KeySource::Inline(_) | KeySource::None => None,
        };
        let secrets = secret_stamps(&self.secret_files).await;
        Stamps { document, secrets }
    }

    /// Read the source if anything it watches changed, and publish what it provides.
    pub async fn check(&mut self, keys: &StorageKeys) -> CheckOutcome {
        if let KeySource::None = self.source {
            return CheckOutcome::Unchanged;
        }
        let mut stamps = self.stamps().await;
        let pending = self.pending_source_loss.is_some() || self.pending_losses.is_some();
        if !pending && self.stamps.as_ref() == Some(&stamps) {
            return CheckOutcome::Unchanged;
        }
        let outcome = self.read_and_publish(keys, &mut stamps.secrets).await;
        #[cfg(all(test, not(feature = "shuttle")))]
        if let Some(after_publish) = self.after_publish.take() {
            after_publish();
        }
        // A replacement during a read must still differ from the saved observation on the next check.
        self.stamps = Some(stamps);
        outcome
    }

    async fn read_document(&self) -> Result<Document, DocumentReadOutcome> {
        let bytes = match &self.source {
            KeySource::None => {
                return Err(DocumentReadOutcome::Unavailable(Report::new(
                    Unavailability::NoKeySource,
                )));
            }
            KeySource::Inline(text) => Zeroizing::new(text.as_bytes().to_vec()),
            KeySource::File(path) => {
                match read_document_file(path, self.limits.max_document_bytes).await {
                    Ok(DocumentRead::Read(bytes)) => bytes,
                    Err(report) => return Err(DocumentReadOutcome::Unavailable(report)),
                    Ok(DocumentRead::TooLarge { length, limit }) => {
                        return Err(DocumentReadOutcome::Invalid(DocumentError::TooLarge {
                            length,
                            limit,
                        }));
                    }
                }
            }
        };
        Document::parse(&bytes, &self.limits)
            .map_err(|report| DocumentReadOutcome::Invalid(report.current_context().clone()))
    }

    async fn read_and_publish(
        &mut self,
        keys: &StorageKeys,
        observed_secrets: &mut Vec<Stamp>,
    ) -> CheckOutcome {
        let lease = keys.lease();
        let current = match &*lease {
            ProviderState::Adopted { keys, .. } => Some(Arc::clone(keys)),
            ProviderState::NoSource | ProviderState::Unavailable(_) => None,
        };
        let document = match self.read_document().await {
            Ok(document) => document,
            Err(DocumentReadOutcome::Unavailable(report)) => {
                // The outcome reports the class; the read's cause beneath it ends with this check.
                let class = *report.current_context();
                self.pending_losses = None;
                if current.is_some() && self.pending_source_loss != Some(class) {
                    self.pending_source_loss = Some(class);
                    return CheckOutcome::LossPending { losses: 1 };
                }
                self.pending_source_loss = None;
                keys.publish(ProviderState::Unavailable(class));
                return CheckOutcome::Unavailable { class };
            }
            Err(DocumentReadOutcome::Invalid(error)) => {
                self.pending_source_loss = None;
                self.pending_losses = None;
                return refuse(keys, current, ReplacementFailure::Document(error));
            }
        };
        let files = document.secret_files().await;
        if files != self.secret_files {
            *observed_secrets = secret_stamps(&files).await;
        }
        let resolved = Resolved::resolve_with_files(document, files).await;
        self.pending_source_loss = None;
        self.secret_files = resolved.files().clone();
        if let Some(current) = &current {
            let losses = current.losses(&resolved);
            if losses.is_empty() {
                self.pending_losses = None;
            } else if self.pending_losses.as_ref() != Some(&losses) {
                let count = losses.len();
                self.pending_losses = Some(losses);
                return CheckOutcome::LossPending { losses: count };
            } else {
                self.pending_losses = None;
            }
        }
        match KeySet::adopt(resolved, current.as_deref()) {
            Ok(adopted) => {
                let summary = adopted.summary();
                let unavailable = adopted.unavailable();
                keys.publish(ProviderState::Adopted {
                    keys: Arc::new(adopted),
                    refused: None,
                });
                CheckOutcome::Adopted {
                    summary,
                    unavailable,
                }
            }
            Err(refusal) => refuse(
                keys,
                current,
                ReplacementFailure::Refused(refusal.current_context().clone()),
            ),
        }
    }
}

enum DocumentReadOutcome {
    Unavailable(Report<Unavailability>),
    Invalid(DocumentError),
}

fn refuse(
    keys: &StorageKeys,
    current: Option<Arc<KeySet>>,
    failure: ReplacementFailure,
) -> CheckOutcome {
    match current {
        Some(current) => {
            keys.publish(ProviderState::Adopted {
                keys: current,
                refused: Some(Unavailability::InvalidMaterial),
            });
            CheckOutcome::Refused {
                failure,
                kept: true,
            }
        }
        None => {
            keys.publish(ProviderState::Unavailable(Unavailability::InvalidMaterial));
            CheckOutcome::Refused {
                failure,
                kept: false,
            }
        }
    }
}
