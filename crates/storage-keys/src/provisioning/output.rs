//! Publishing a wrapped document: in one step, readable only by its owner, never over an existing
//! file unless asked to replace it, and leaving what was there intact when it fails or is dropped.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Checking an output before any authority is contacted, staging a document in a
//!   private file beside the output, and giving it the output's name by a link that refuses an
//!   existing name or by a rename that replaces one.
//! - **Depends on.** Tokio's filesystem, the crypto boundary's randomness for staging names and
//!   typed reports.
//! - **Must not know.** What a document holds, authorities or command lines.
//!
//! A staged file is created exclusively, with mode 0600, under a fresh random name in the output's
//! directory, and is written and synchronized before it takes the output's name; the directory is
//! synchronized afterwards, so a published document survives a crash of its host. A staged file
//! that never takes the name is removed when it is dropped, whether publication failed or its
//! caller stopped waiting for it.

use std::{
    ffi::OsString,
    fmt::Write as _,
    io,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
};

use error_stack::{Report, Result};
use meticulous::ResultExt as _;
use nervix_recovery::Discarded as _;
use thiserror::Error;
use tokio::io::AsyncWriteExt as _;

/// The mode of a staged and published document: read and write for its owner only.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter publishes a wrapped document readable only by its owner"
    )
)]
const DOCUMENT_MODE: u32 = 0o600;

/// What publishing does when the output's name is already taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Existing {
    /// Refuse, and leave the existing file as it is.
    Refuse,
    /// Replace it in one step.
    Replace,
}

/// Why a document was not published.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum OutputError {
    #[error("the output {} already exists", path.display())]
    Exists { path: PathBuf },
    #[error("the output {} is not a file", path.display())]
    NotAFile { path: PathBuf },
    #[error("the output's directory {} does not exist", directory.display())]
    MissingDirectory { directory: PathBuf },
    #[error("the output {} could not be inspected", path.display())]
    Inspect { path: PathBuf },
    #[error("the document could not be staged in {}", directory.display())]
    Stage { directory: PathBuf },
    #[error("the staged document could not take the name {}", path.display())]
    Publish { path: PathBuf },
    #[error(
        "the document was published as {}, but its directory could not be synchronized",
        path.display()
    )]
    Synchronize { path: PathBuf },
}

/// Where one wrapped document is published, and whether it may replace a file already there.
#[derive(Debug, Clone)]
pub struct Output {
    path: PathBuf,
    existing: Existing,
}

impl Output {
    #[must_use]
    pub fn new(path: PathBuf, existing: Existing) -> Self {
        Self { path, existing }
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn directory(&self) -> &Path {
        match self.path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        }
    }

    /// Refuse what publishing would refuse, before any authority is contacted: a missing
    /// directory, an output name that is not a file's, and an existing file unless it is to be
    /// replaced.
    pub async fn check(&self) -> Result<(), OutputError> {
        let directory = self.directory();
        let is_directory = match tokio::fs::metadata(directory).await {
            Ok(metadata) => metadata.is_dir(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => {
                return Err(Report::new(error).change_context(OutputError::Inspect {
                    path: directory.to_path_buf(),
                }));
            }
        };
        if !is_directory {
            return Err(Report::new(OutputError::MissingDirectory {
                directory: directory.to_path_buf(),
            }));
        }
        if self.path.file_name().is_none() {
            return Err(Report::new(OutputError::NotAFile {
                path: self.path.clone(),
            }));
        }
        let existing = match tokio::fs::symlink_metadata(&self.path).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => {
                return Err(Report::new(error).change_context(OutputError::Inspect {
                    path: self.path.clone(),
                }));
            }
        };
        match self.existing {
            Existing::Refuse => Err(Report::new(OutputError::Exists {
                path: self.path.clone(),
            })),
            Existing::Replace if existing.is_dir() => Err(Report::new(OutputError::NotAFile {
                path: self.path.clone(),
            })),
            Existing::Replace => Ok(()),
        }
    }

    /// Publish `document` under the output's name in one step.
    pub async fn publish(&self, document: &[u8]) -> Result<(), OutputError> {
        self.stage(document).await?.commit().await
    }

    /// Write `document` to a fresh private file beside the output, synchronized.
    pub(crate) async fn stage(&self, document: &[u8]) -> Result<Staged<'_>, OutputError> {
        let directory = self.directory();
        let stage_failed = || OutputError::Stage {
            directory: directory.to_path_buf(),
        };
        let Some(file_name) = self.path.file_name() else {
            return Err(Report::new(OutputError::NotAFile {
                path: self.path.clone(),
            }));
        };
        let mut name = OsString::from(".");
        name.push(file_name);
        name.push(format!(".{}.staged", staging_suffix()));
        let path = directory.join(name);
        // Creation is exclusive: a name that is already taken is never written or removed here.
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(DOCUMENT_MODE)
            .open(&path)
            .await
            .map_err(|error| Report::new(error).change_context(stage_failed()))?;
        let staged = Staged {
            output: self,
            path,
            renamed: false,
        };
        // The mode given at creation passes through the process's umask, which can only narrow
        // it; this makes the file exactly owner-only whatever the umask.
        file.set_permissions(std::fs::Permissions::from_mode(DOCUMENT_MODE))
            .await
            .map_err(|error| Report::new(error).change_context(stage_failed()))?;
        file.write_all(document)
            .await
            .map_err(|error| Report::new(error).change_context(stage_failed()))?;
        file.sync_all()
            .await
            .map_err(|error| Report::new(error).change_context(stage_failed()))?;
        Ok(staged)
    }
}

/// The random bytes of a staging name.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "128 random bits make a staging name collide with another only by intent"
    )
)]
const STAGING_SUFFIX_BYTES: usize = 16;

/// A fresh suffix that makes a staging name unique: random bits in hexadecimal.
fn staging_suffix() -> String {
    let bytes: [u8; STAGING_SUFFIX_BYTES] = nervix_crypto::random::bytes();
    let mut suffix = String::new();
    for byte in bytes {
        write!(suffix, "{byte:02x}").assured("writing to a String never fails");
    }
    suffix
}

/// A document written to its private file beside the output, removed unless it takes the
/// output's name.
pub(crate) struct Staged<'output> {
    output: &'output Output,
    path: PathBuf,
    renamed: bool,
}

impl Staged<'_> {
    /// Give the staged document the output's name, then synchronize the directory.
    pub(crate) async fn commit(mut self) -> Result<(), OutputError> {
        let target = &self.output.path;
        let published = || OutputError::Publish {
            path: target.clone(),
        };
        match self.output.existing {
            Existing::Refuse => {
                // A link fails when the name is taken, so a file that appeared after the check
                // is never replaced; the staged name is removed when this value is dropped.
                if let Err(error) = tokio::fs::hard_link(&self.path, target).await {
                    let context = if error.kind() == io::ErrorKind::AlreadyExists {
                        OutputError::Exists {
                            path: target.clone(),
                        }
                    } else {
                        published()
                    };
                    return Err(Report::new(error).change_context(context));
                }
            }
            Existing::Replace => {
                tokio::fs::rename(&self.path, target)
                    .await
                    .map_err(|error| Report::new(error).change_context(published()))?;
                self.renamed = true;
            }
        }
        let synchronized = match tokio::fs::File::open(self.output.directory()).await {
            Ok(directory) => directory.sync_all().await,
            Err(error) => Err(error),
        };
        synchronized.map_err(|error| {
            Report::new(error).change_context(OutputError::Synchronize {
                path: target.clone(),
            })
        })
    }
}

impl Drop for Staged<'_> {
    fn drop(&mut self) {
        if self.renamed {
            return;
        }
        std::fs::remove_file(&self.path).discarded(
            "a staged file that could not be removed holds only the wrapped document, never the \
             secret, and its name tells it apart",
        );
    }
}
