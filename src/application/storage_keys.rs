//! The node's storage keys: where its key document comes from, the checks that keep the published
//! key provider current, and what they report.
//!
//! Layer: edges.
//! - **Owns.** The provisioned key source, the first check at startup, the reload loop that file
//!   notifications and the reload interval wake, and the logs and metric observations of each
//!   check.
//! - **Depends on.** The storage key provider, the `notify` file-change notifications, primitive
//!   timers and notifications, and the node's metrics.
//! - **Must not know.** What stored data a key protects, or how a document is decoded or adopted.
//!
//! The directories holding the document and its secret files are watched, not only the files, so
//! an atomic replacement (a Kubernetes secret's directory swap, an editor's rename) is seen. A
//! notification only wakes a check; the check decides from what the files are.

use std::{collections::BTreeSet, fmt, path::PathBuf, time::Duration};

use nervix_models::ControlPlaneCapabilities;
use nervix_primitives::{
    sync::{Arc, CancellationToken, Notify},
    task::JoinHandle,
    time::{MissedTickBehavior, interval},
};
use nervix_storage_keys::{
    CheckOutcome, DocumentLimits, KeySource, Loader, StorageKeys, Unavailability,
};
use notify::Watcher as _;
use tracing::{debug, info, warn};
use zeroize::Zeroizing;

use crate::metrics::{RuntimeMetrics, StorageKeyObservations};

/// Where a node's key document comes from, as it was provisioned.
#[derive(Clone, Default)]
pub enum StorageKeySource {
    /// The node runs without storage keys.
    #[default]
    None,
    /// The document itself, fixed until the node restarts.
    Inline(Zeroizing<String>),
    /// A document file, re-read when it or a secret file it references changes.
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

/// The published provider and the loop that keeps it current.
pub(in crate::application) struct StorageKeyService {
    pub(in crate::application) keys: StorageKeys,
    pub(in crate::application) reload: Option<JoinHandle<()>>,
}

/// Read the source once, publish what it provides, and start the reload loop for a source that
/// can change.
pub(in crate::application) async fn start(
    source: StorageKeySource,
    capabilities: &ControlPlaneCapabilities,
    metrics: &RuntimeMetrics,
    shutdown: CancellationToken,
) -> StorageKeyService {
    let watches_files = matches!(source, StorageKeySource::File(_));
    let limits = DocumentLimits {
        max_document_bytes: capabilities.storage_keys_max_document_bytes().get(),
        max_entries: capabilities.storage_keys_max_entries().get(),
    };
    let mut loader = Loader::new(source.into_key_source(), limits);
    let keys = StorageKeys::new(loader.initial_state());
    let observations = StorageKeyObservations::default();
    metrics.install_storage_keys(keys.clone(), observations.clone());
    let mut reporter = Reporter {
        observations,
        reported: None,
    };
    if let KeySource::None = loader.source() {
        return StorageKeyService { keys, reload: None };
    }
    let outcome = loader.check(&keys).await;
    reporter.report(&outcome);
    if !watches_files && loader.watched_files().is_empty() {
        return StorageKeyService { keys, reload: None };
    }
    let reload_keys = keys.clone();
    let reload_interval = capabilities.storage_keys_reload_interval();
    let reload = nervix_primitives::task::spawn(async move {
        reload_loop(loader, reload_keys, reporter, reload_interval, shutdown).await;
    });
    StorageKeyService {
        keys,
        reload: Some(reload),
    }
}

/// Logs each distinct outcome once and counts every check that did not adopt.
struct Reporter {
    observations: StorageKeyObservations,
    reported: Option<String>,
}

impl Reporter {
    fn report(&mut self, outcome: &CheckOutcome) {
        let described = match outcome {
            CheckOutcome::Unchanged => return,
            CheckOutcome::Adopted {
                summary,
                unavailable,
            } => {
                self.observations.record_adoption();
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
                self.reported = None;
                return;
            }
            CheckOutcome::LossPending { losses } => {
                debug!(
                    losses,
                    "a storage key source went missing; the next check confirms it before the \
                     keys are dropped"
                );
                return;
            }
            CheckOutcome::Refused { failure, kept } => {
                self.observations
                    .record_failure(Unavailability::InvalidMaterial);
                let consequence = if *kept {
                    "keeping the previously adopted keys"
                } else {
                    "no storage keys are available"
                };
                format!(
                    "storage keys replacement refused: invalid material: {failure}; {consequence}"
                )
            }
            CheckOutcome::Unavailable { class } => {
                self.observations.record_failure(*class);
                format!("storage key source unavailable: {class}; no storage keys are available")
            }
        };
        if self.reported.as_ref() != Some(&described) {
            warn!("{described}");
            self.reported = Some(described);
        }
    }
}

/// The directories whose entries hold the watched files.
fn directories(files: &[PathBuf]) -> BTreeSet<PathBuf> {
    let mut directories = BTreeSet::new();
    for file in files {
        if let Some(parent) = file.parent() {
            directories.insert(parent.to_path_buf());
        }
    }
    directories
}

/// File notifications of the watched directories, each of which wakes the next check.
struct DirectoryWatch {
    watcher: Option<notify::RecommendedWatcher>,
    watched: BTreeSet<PathBuf>,
}

impl DirectoryWatch {
    fn new(wake: Arc<Notify>) -> Self {
        let watcher = notify::recommended_watcher(move |_event: notify::Result<notify::Event>| {
            wake.notify_one();
        });
        let watcher = match watcher {
            Ok(watcher) => Some(watcher),
            Err(error) => {
                warn!(
                    error = %error,
                    "file notifications are unavailable; storage keys are re-read on the reload interval only"
                );
                None
            }
        };
        Self {
            watcher,
            watched: BTreeSet::new(),
        }
    }

    /// Watch exactly the directories of `files`.
    fn follow(&mut self, files: &[PathBuf]) {
        let Some(watcher) = self.watcher.as_mut() else {
            return;
        };
        let wanted = directories(files);
        for removed in self.watched.difference(&wanted) {
            if let Err(error) = watcher.unwatch(removed) {
                debug!(directory = %removed.display(), error = %error, "stopped watching a key directory");
            }
        }
        let mut watched = BTreeSet::new();
        for directory in wanted {
            if self.watched.contains(&directory) {
                watched.insert(directory);
                continue;
            }
            match watcher.watch(&directory, notify::RecursiveMode::NonRecursive) {
                Ok(()) => {
                    watched.insert(directory);
                }
                Err(error) => debug!(
                    directory = %directory.display(),
                    error = %error,
                    "a key directory cannot be watched yet; the reload interval covers it"
                ),
            }
        }
        self.watched = watched;
    }
}

async fn reload_loop(
    mut loader: Loader,
    keys: StorageKeys,
    mut reporter: Reporter,
    reload_interval: Duration,
    shutdown: CancellationToken,
) {
    let wake = Arc::new(Notify::new());
    let mut watch = DirectoryWatch::new(Arc::clone(&wake));
    watch.follow(&loader.watched_files());
    let mut ticker = nervix_primitives::declare_timer!(
        outside,
        "The storage key watcher also reloads files on its approved safety interval",
        interval(reload_interval)
    );
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            _ = ticker.tick() => {}
            _ = wake.notified() => {}
        }
        let outcome = loader.check(&keys).await;
        reporter.report(&outcome);
        watch.follow(&loader.watched_files());
    }
}
