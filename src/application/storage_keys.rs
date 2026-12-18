//! The node's storage keys: where its key document comes from, the first read as the node starts,
//! the check and apply a node file reload makes, and what each reports.
//!
//! Layer: edges.
//! - **Owns.** The provisioned key source, the first read at startup, the storage-key participant
//!   of a node file reload, and the logs and metric observations of each read.
//! - **Depends on.** The storage key loader and provider, and the node's metrics.
//! - **Must not know.** What stored data a key protects, how a document is decoded or adopted, or
//!   when the node reloads its files.

use std::{fmt, path::PathBuf};

use error_stack::Report;
use nervix_models::ControlPlaneCapabilities;
use nervix_storage_keys::{
    CheckOutcome, DocumentLimits, KeySource, Loader, ReloadApplied, ReloadCandidate,
    ReloadRefusal, StorageKeys, Subject, Summary, Unavailability,
};
use tracing::{info, warn};
use zeroize::Zeroizing;

use crate::metrics::{RuntimeMetrics, StorageKeyObservations};

/// Where a node's key document comes from, as it was provisioned.
#[derive(Clone, Default)]
pub enum StorageKeySource {
    /// The node runs without storage keys.
    #[default]
    None,
    /// The document itself, fixed until the node restarts. A reload reads the secret files it
    /// names again.
    Inline(Zeroizing<String>),
    /// A document file, read again with the secret files it names by every reload.
    File(PathBuf),
}

impl fmt::Debug for StorageKeySource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => formatter.write_str("None"),
            Self::Inline(_) => formatter.write_str("Inline(redacted)"),
            Self::File(path) => formatter.debug_tuple("File").field(path).finish(),
        }
    }
}

impl StorageKeySource {
    /// The source the command line selects: the document file, else the inline document, else
    /// none. The command line refuses both together.
    pub(in crate::application) fn from_options(
        file: Option<PathBuf>,
        inline: Option<String>,
    ) -> Self {
        match (file, inline) {
            (Some(path), _) => Self::File(path),
            (None, Some(document)) => Self::Inline(Zeroizing::new(document)),
            (None, None) => Self::None,
        }
    }

    fn into_key_source(self) -> KeySource {
        match self {
            Self::None => KeySource::None,
            Self::Inline(text) => KeySource::Inline(text),
            Self::File(path) => KeySource::File(path),
        }
    }

    /// How the startup settings line names the source, never showing an inline document.
    pub(in crate::application) fn described(&self) -> String {
        match self {
            Self::None => "none".to_owned(),
            Self::Inline(_) => "inline (redacted)".to_owned(),
            Self::File(path) => format!("file {}", path.display()),
        }
    }
}

/// The published provider and, for a node with a key source, its reload participant.
pub(in crate::application) struct StorageKeyService {
    pub(in crate::application) keys: StorageKeys,
    pub(in crate::application) reload: Option<StorageKeyReload>,
}

/// Reads the source once as the node starts and publishes what it provides.
pub(in crate::application) async fn start(
    source: StorageKeySource,
    capabilities: &ControlPlaneCapabilities,
    metrics: &RuntimeMetrics,
) -> StorageKeyService {
    let limits = DocumentLimits {
        max_document_bytes: capabilities.storage_keys_max_document_bytes().get(),
        max_entries: capabilities.storage_keys_max_entries().get(),
    };
    let loader = Loader::new(source.into_key_source(), limits);
    let keys = StorageKeys::new(loader.initial_state());
    let observations = StorageKeyObservations::default();
    metrics.install_storage_keys(keys.clone(), observations.clone());
    let outcome = loader.start(&keys).await;
    report_start(&outcome, &observations);
    let reload = match outcome {
        CheckOutcome::NoSource => None,
        CheckOutcome::Adopted { .. }
        | CheckOutcome::Refused { .. }
        | CheckOutcome::Unavailable { .. } => Some(StorageKeyReload {
            loader,
            keys: keys.clone(),
            observations,
        }),
    };
    StorageKeyService { keys, reload }
}

/// Logs what the first read found, and counts a read that adopted nothing.
fn report_start(outcome: &CheckOutcome, observations: &StorageKeyObservations) {
    match outcome {
        CheckOutcome::NoSource => {}
        CheckOutcome::Adopted {
            summary,
            unavailable,
        } => report_adoption(summary, unavailable, observations),
        CheckOutcome::Refused { failure } => {
            observations.record_failure(Unavailability::InvalidMaterial);
            warn!(
                "storage keys refused: invalid material: {failure}; no storage keys are available"
            );
        }
        CheckOutcome::Unavailable { class } => {
            observations.record_failure(*class);
            warn!("storage key source unavailable: {class}; no storage keys are available");
        }
    }
}

fn report_adoption(
    summary: &Summary,
    unavailable: &[(Subject, Unavailability)],
    observations: &StorageKeyObservations,
) {
    observations.record_adoption();
    info!(
        single = summary.single,
        dictionary = summary.dictionary,
        roots = summary.roots,
        generations = summary.generations,
        unavailable_generations = summary.unavailable_generations,
        metadata = summary.metadata,
        "storage keys adopted"
    );
    for (subject, class) in unavailable {
        warn!(%subject, %class, "a storage key generation is unavailable");
    }
}

/// What a reload's check found in the key source.
pub(in crate::application) struct StorageKeyCandidate(ReloadCandidate);

/// Why the key source a reload read cannot replace the keys in use.
#[derive(Debug, thiserror::Error)]
#[error("the storage key source cannot replace the keys in use")]
pub(in crate::application) struct StorageKeyReloadError;

/// The storage-key participant of a node file reload.
pub(in crate::application) struct StorageKeyReload {
    loader: Loader,
    keys: StorageKeys,
    observations: StorageKeyObservations,
}

impl StorageKeyReload {
    /// Reads the whole key source again and checks it can replace the keys in use. Publishes
    /// nothing.
    pub(in crate::application) async fn check(
        &self,
    ) -> Result<StorageKeyCandidate, Report<StorageKeyReloadError>> {
        let candidate = self
            .loader
            .check_reload(&self.keys)
            .await
            .map_err(|report| report.change_context(StorageKeyReloadError))?;
        Ok(StorageKeyCandidate(candidate))
    }

    /// Publishes a checked candidate, and returns whether it changed the keys. Cannot fail.
    pub(in crate::application) fn apply(&mut self, candidate: StorageKeyCandidate) -> bool {
        match self.loader.apply_reload(&self.keys, candidate.0) {
            ReloadApplied::Unchanged => false,
            ReloadApplied::Adopted {
                summary,
                unavailable,
            } => {
                report_adoption(&summary, &unavailable, &self.observations);
                true
            }
        }
    }

    /// Counts a reload the key source itself refused, and marks the keys in use as kept.
    pub(in crate::application) fn record_refusal(&mut self, error: &Report<StorageKeyReloadError>) {
        let Some(refusal) = error.downcast_ref::<ReloadRefusal>() else {
            return;
        };
        self.observations.record_failure(refusal.class());
        self.loader.record_refused_reload(&self.keys, refusal);
    }
}
