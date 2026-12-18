//! One node's key source: the read that publishes what it provides as the node starts, and the
//! check and apply of a node file reload.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The configured source (none, an inline document or a document file), the first read
//!   as the node starts and its typed outcome, the check that reads the whole source again for a
//!   reload and refuses it unless every input is present and valid, and the apply that publishes a
//!   checked replacement.
//! - **Depends on.** Document decoding, secret resolution, key-set adoption and Tokio's filesystem.
//! - **Must not know.** When a node reloads, the other files a reload reads, timers, metrics, logs
//!   or the command line.
//!
//! The first read keeps the rules a node starts with: a source that cannot be read leaves the node
//! without keys, and a generation whose secret is missing or unreadable is adopted as unavailable.
//! A reload is stricter, since the node already serves with the keys it holds: a document or a
//! secret that is missing, unreadable or invalid refuses the reload and leaves those keys as they
//! are, and a key or generation that a valid document leaves out is gone once the reload applies.
//! A reload reads every file again, whatever its timestamps say.

use std::fmt;

use error_stack::{Report, ResultExt as _};
use nervix_primitives::sync::Arc;
use thiserror::Error;
use zeroize::Zeroizing;

use crate::{
    document::{Document, DocumentError, DocumentLimits},
    keyset::{KeySet, ProviderState, Refusal, Resolved, StorageKeys, Summary},
    provider::{Subject, Unavailability},
    secrets::{DocumentRead, read_document_file},
};

/// Where a node's key document comes from.
pub enum KeySource {
    /// No key source: the node runs without keys.
    None,
    /// A document given on the command line or in the environment, fixed until restart. The secret
    /// files it names are read again by every reload.
    Inline(Zeroizing<String>),
    /// A document file, read again with the secret files it names by every reload.
    File(std::path::PathBuf),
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

/// Why a replacement was not adopted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplacementFailure {
    /// The document could not be read or decoded.
    Document(DocumentError),
    /// The document was refused against the adopted set.
    Refused(Refusal),
}

impl fmt::Display for ReplacementFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Document(error) => write!(formatter, "{error}"),
            Self::Refused(refusal) => write!(formatter, "{refusal}"),
        }
    }
}

/// What the first read of a source did as the node started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckOutcome {
    /// The node has no key source.
    NoSource,
    /// A document was adopted.
    Adopted {
        summary: Summary,
        unavailable: Vec<(Subject, Unavailability)>,
    },
    /// The document was refused and no keys are provided.
    Refused { failure: ReplacementFailure },
    /// The source is unavailable and no keys are provided.
    Unavailable { class: Unavailability },
}

/// Why a reload's key source cannot replace the keys in use. The keys in use stay.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ReloadRefusal {
    #[error("the key document is unavailable: {class}")]
    DocumentUnavailable { class: Unavailability },
    #[error("the key document is invalid: {error}")]
    DocumentInvalid { error: DocumentError },
    #[error("the secret of {subject} is unavailable: {class}")]
    SecretUnavailable {
        subject: Subject,
        class: Unavailability,
    },
    /// The set the source holds cannot replace the keys in use; the refusal beneath says why.
    #[error("the key set the source holds cannot replace the keys in use")]
    Replacement,
}

impl ReloadRefusal {
    /// The class a refused reload is counted under.
    #[must_use]
    pub fn class(&self) -> Unavailability {
        match self {
            Self::DocumentUnavailable { class } | Self::SecretUnavailable { class, .. } => *class,
            Self::DocumentInvalid { .. } | Self::Replacement => {
                Unavailability::InvalidMaterial
            }
        }
    }
}

/// What a reload's check found in the key source.
pub enum ReloadCandidate {
    /// The source holds exactly the keys in use, secret for secret.
    Unchanged,
    /// A set that passed every check and replaces the keys in use.
    Replacement(KeySet),
}

/// What applying a reload's candidate did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReloadApplied {
    /// The keys in use stay; the candidate was the set in use.
    Unchanged,
    /// A replacement was adopted.
    Adopted {
        summary: Summary,
        unavailable: Vec<(Subject, Unavailability)>,
    },
}

/// The owner of one node's key source.
pub struct Loader {
    source: KeySource,
    limits: DocumentLimits,
}

impl Loader {
    #[must_use]
    pub fn new(source: KeySource, limits: DocumentLimits) -> Self {
        Self { source, limits }
    }

    #[must_use]
    pub fn source(&self) -> &KeySource {
        &self.source
    }

    /// The state a node publishes before its first read.
    #[must_use]
    pub fn initial_state(&self) -> ProviderState {
        match self.source {
            KeySource::None => ProviderState::NoSource,
            KeySource::Inline(_) | KeySource::File(_) => {
                ProviderState::Unavailable(Unavailability::SourceUnreachable)
            }
        }
    }

    /// Reads the source as the node starts and publishes what it provides: the document's keys, a
    /// generation whose secret cannot be read among them as unavailable, or why no keys are
    /// provided.
    pub async fn start(&self, keys: &StorageKeys) -> CheckOutcome {
        if let KeySource::None = self.source {
            return CheckOutcome::NoSource;
        }
        let document = match self.read_document().await {
            Ok(document) => document,
            Err(DocumentReadOutcome::Unavailable(class)) => {
                keys.publish(ProviderState::Unavailable(class));
                return CheckOutcome::Unavailable { class };
            }
            Err(DocumentReadOutcome::Invalid(error)) => {
                keys.publish(ProviderState::Unavailable(Unavailability::InvalidMaterial));
                return CheckOutcome::Refused {
                    failure: ReplacementFailure::Document(error),
                };
            }
        };
        let resolved = Resolved::resolve(document).await;
        match KeySet::adopt(resolved, None) {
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
            Err(refusal) => {
                keys.publish(ProviderState::Unavailable(Unavailability::InvalidMaterial));
                CheckOutcome::Refused {
                    failure: ReplacementFailure::Refused(refusal.current_context().clone()),
                }
            }
        }
    }

    /// Reads the whole source again and checks it can replace the keys `keys` provides: the
    /// document and every secret it references present and valid, and the replacement rules met.
    /// Publishes nothing.
    pub async fn check_reload(
        &self,
        keys: &StorageKeys,
    ) -> Result<ReloadCandidate, Report<ReloadRefusal>> {
        let document = match self.read_document().await {
            Ok(document) => document,
            Err(DocumentReadOutcome::Unavailable(class)) => {
                return Err(Report::new(ReloadRefusal::DocumentUnavailable { class }));
            }
            Err(DocumentReadOutcome::Invalid(error)) => {
                return Err(Report::new(ReloadRefusal::DocumentInvalid { error }));
            }
        };
        let resolved = Resolved::resolve(document).await;
        if let Some((subject, class)) = resolved.first_unavailable() {
            return Err(Report::new(ReloadRefusal::SecretUnavailable {
                subject,
                class,
            }));
        }
        let lease = keys.lease();
        let current = match &*lease {
            ProviderState::Adopted { keys, .. } => Some(Arc::clone(keys)),
            ProviderState::NoSource | ProviderState::Unavailable(_) => None,
        };
        let candidate = KeySet::adopt(resolved, current.as_deref())
            .change_context(ReloadRefusal::Replacement)?;
        if let Some(current) = &current
            && candidate.holds_the_same_as(current)
        {
            return Ok(ReloadCandidate::Unchanged);
        }
        Ok(ReloadCandidate::Replacement(candidate))
    }

    /// Publishes a checked candidate. A candidate that holds the keys in use changes nothing but
    /// clears the mark a refused reload left.
    pub fn apply_reload(&self, keys: &StorageKeys, candidate: ReloadCandidate) -> ReloadApplied {
        match candidate {
            ReloadCandidate::Unchanged => {
                let lease = keys.lease();
                if let ProviderState::Adopted {
                    keys: current,
                    refused: Some(_),
                } = &*lease
                {
                    keys.publish(ProviderState::Adopted {
                        keys: Arc::clone(current),
                        refused: None,
                    });
                }
                ReloadApplied::Unchanged
            }
            ReloadCandidate::Replacement(adopted) => {
                let summary = adopted.summary();
                let unavailable = adopted.unavailable();
                keys.publish(ProviderState::Adopted {
                    keys: Arc::new(adopted),
                    refused: None,
                });
                ReloadApplied::Adopted {
                    summary,
                    unavailable,
                }
            }
        }
    }

    /// Marks the keys in use as kept after a reload their own source refused. A node without keys
    /// stays as it is.
    pub fn record_refused_reload(&self, keys: &StorageKeys, refusal: &ReloadRefusal) {
        let lease = keys.lease();
        if let ProviderState::Adopted { keys: current, .. } = &*lease {
            keys.publish(ProviderState::Adopted {
                keys: Arc::clone(current),
                refused: Some(refusal.class()),
            });
        }
    }

    async fn read_document(&self) -> Result<Document, DocumentReadOutcome> {
        let bytes = match &self.source {
            KeySource::None => {
                return Err(DocumentReadOutcome::Unavailable(
                    Unavailability::NoKeySource,
                ));
            }
            KeySource::Inline(text) => Zeroizing::new(text.as_bytes().to_vec()),
            KeySource::File(path) => {
                match read_document_file(path, self.limits.max_document_bytes).await {
                    Ok(DocumentRead::Read(bytes)) => bytes,
                    // The outcome reports the class; the read's cause beneath it ends here.
                    Err(report) => {
                        return Err(DocumentReadOutcome::Unavailable(*report.current_context()));
                    }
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
}

enum DocumentReadOutcome {
    Unavailable(Unavailability),
    Invalid(DocumentError),
}
