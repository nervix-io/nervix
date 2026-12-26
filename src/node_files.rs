//! The boundary between a failed storage operation on a file the node owns and the node's owner.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which failed operating-system call on a node-owned file is a fault of the storage
//!   itself, the typed and path-free description of that fault, and handing it to the owner.
//! - **Depends on.** Standard I/O errors and the handler the node's owner installs.
//! - **Must not know.** How the node stops, what a file holds, or which request touched it.
//!
//! A node owns the files of its resource store and of its snapshot staging area: installed
//! versions, their manifests and archives, the copies it stages for upload, replication and restore,
//! and the backups and checkpoints it assembles. Every storage operation on them runs through
//! [`NodeFiles::attempt`]. A fault of the device or filesystem (an I/O error, a full disk or
//! quota, a read-only filesystem, a vanished device) reaches the owner, which ends the node at once.
//! Everything else keeps its ordinary meaning for the caller: expected absence, an existing target,
//! an interrupted call, and errors the application itself raises for a quota, a cancellation or an
//! invalid archive carry no operating-system code and are never storage faults.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    error::Error,
    fmt,
    fs::Metadata,
    future::Future,
    io::{self, Read, Seek, SeekFrom, Write},
};

use nervix_primitives::sync::StdArc;
use tokio::{
    fs::File,
    io::{AsyncReadExt as _, AsyncSeekExt as _},
};

/// Which of the node's own files an operation touched. It names a family, never a path, so a
/// report of the fault reveals no resource, domain or file name.
///
/// It reads as words in a report, and parses from its kebab-case name as well.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display, strum::EnumString)]
pub enum NodeFile {
    /// A directory of the resource store, a version directory or a staging directory in it.
    #[strum(to_string = "resource directory", serialize = "resource-directory")]
    ResourceDirectory,
    /// A staged, copied or installed resource archive.
    #[strum(to_string = "resource archive", serialize = "resource-archive")]
    ResourceArchive,
    /// The manifest of an installed resource version.
    #[strum(to_string = "resource manifest", serialize = "resource-manifest")]
    ResourceManifest,
    /// A file of a resource version's content, staged or installed.
    #[strum(to_string = "resource content", serialize = "resource-content")]
    ResourceContent,
    /// The node's snapshot staging directory.
    #[strum(to_string = "staging directory", serialize = "staging-directory")]
    StagingDirectory,
    /// A staged snapshot, backup archive, restore upload or checkpoint artifact.
    #[strum(to_string = "staged artifact", serialize = "staged-artifact")]
    StagedArtifact,
}

/// The storage operation that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display, strum::EnumString)]
#[strum(serialize_all = "kebab-case")]
pub enum NodeFileOperation {
    Create,
    Open,
    Read,
    Write,
    Sync,
    Seek,
    Rename,
    Remove,
    /// Reading a file's metadata or listing a directory.
    Inspect,
    Map,
}

/// A fault of the storage under one of the node's own files. It carries the operating system's
/// error code and no path, so it is safe to report wherever the node reports its own failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeFileFault {
    pub file: NodeFile,
    pub operation: NodeFileOperation,
    code: i32,
}

impl NodeFileFault {
    /// The operating system's error code of the failed call.
    pub fn code(&self) -> i32 {
        self.code
    }
}

impl fmt::Display for NodeFileFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} of {}: {}",
            self.operation,
            self.file,
            io::Error::from_raw_os_error(self.code)
        )
    }
}

impl Error for NodeFileFault {}

/// The operating-system errors that say the storage itself failed, rather than what a call asked
/// for. Absence, an existing target, permissions and per-process limits are not among them: they
/// describe the request or the process, and the caller keeps deciding what they mean.
const STORAGE_FAULTS: &[i32] = &[
    libc::EIO,
    libc::ENOSPC,
    libc::EDQUOT,
    libc::EROFS,
    libc::ENXIO,
    libc::ENODEV,
    libc::ESTALE,
    libc::EFBIG,
    #[cfg(target_os = "linux")]
    libc::EUCLEAN,
    #[cfg(target_os = "linux")]
    libc::EREMOTEIO,
];

/// The storage fault `error` reports, looking through the errors that wrap an operating-system
/// error, such as the path a temporary-file library attaches.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "walks the source chain of an error that a failed storage call returned; a \
                  source accessor only borrows its wrapped cause"
    )
)]
fn storage_fault_code(error: &(dyn Error + 'static)) -> Option<i32> {
    let mut next: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(current) = next {
        if let Some(io_error) = current.downcast_ref::<io::Error>() {
            if let Some(code) = io_error.raw_os_error() {
                return STORAGE_FAULTS.contains(&code).then_some(code);
            }
            if let Some(inner) = io_error.get_ref() {
                next = Some(inner);
                continue;
            }
        }
        next = current.source();
    }
    None
}

type FaultHandler = dyn Fn(NodeFileFault) + Send + Sync;

/// The storage faults a testing build can inject. A product build has nothing to inject, so its
/// handle holds an empty type and every check of it compiles away.
#[cfg(feature = "testing")]
use injection::InjectedFaults as Injection;
#[cfg(not(feature = "testing"))]
use no_injection::Injection;

/// The node's handle on its own files. Cloned into every store that owns some of them.
#[derive(Clone)]
pub struct NodeFiles {
    owner: Option<StdArc<FaultHandler>>,
    injected: StdArc<Injection>,
}

impl fmt::Debug for NodeFiles {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NodeFiles")
            .field("owned", &self.owner.is_some())
            .finish_non_exhaustive()
    }
}

impl NodeFiles {
    /// Files no node owns, such as a tool's or a unit test's. Faults keep their ordinary errors.
    pub fn unowned() -> Self {
        Self {
            owner: None,
            injected: StdArc::default(),
        }
    }

    /// Files whose storage faults `owner` receives. The owner may never return, as a process that
    /// must not touch failed storage again does not.
    pub fn owned_by(owner: impl Fn(NodeFileFault) + Send + Sync + 'static) -> Self {
        Self {
            owner: Some(StdArc::new(owner)),
            injected: StdArc::default(),
        }
    }

    /// Run one storage `operation` on a node-owned `file`. A storage fault reaches the owner
    /// before the error returns to the caller.
    pub fn attempt<T>(
        &self,
        file: NodeFile,
        operation: NodeFileOperation,
        call: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        self.attempt_with_error(file, operation, call)
    }

    /// A library's storage call may return its own error around the underlying I/O error.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "runs the one storage call its owner passes, in that owner's own blocking \
                      job or reader, exactly once"
        )
    )]
    pub fn attempt_with_error<T, E: Error + From<io::Error> + 'static>(
        &self,
        file: NodeFile,
        operation: NodeFileOperation,
        call: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        self.check_injected(file, operation)?;
        call().inspect_err(|error| self.report_fault(file, operation, error))
    }

    /// Run one asynchronous storage operation with the same failure handling as [`Self::attempt`].
    pub async fn attempt_async<T>(
        &self,
        file: NodeFile,
        operation: NodeFileOperation,
        call: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        self.check_injected(file, operation)?;
        call.await
            .inspect_err(|error| self.report_fault(file, operation, error))
    }

    /// A reader of a node-owned `file` whose failed reads and seeks are attempted operations.
    pub fn reader<R>(&self, file: NodeFile, inner: R) -> NodeFileReader<R> {
        NodeFileReader {
            inner,
            file,
            files: self.clone(),
        }
    }

    /// A writer of a node-owned `file` whose failed writes and flushes are attempted operations.
    pub fn writer<W>(&self, file: NodeFile, inner: W) -> NodeFileWriter<W> {
        NodeFileWriter {
            inner,
            file,
            files: self.clone(),
        }
    }

    fn check_injected(&self, file: NodeFile, operation: NodeFileOperation) -> io::Result<()> {
        if let Some(error) = self.injected.take(file, operation) {
            self.report_fault(file, operation, &error);
            return Err(error);
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "hands a storage fault to the node's fatal decision, which \
                                   records it and may never return; ordinary errors call nothing")
    )]
    fn report_fault(
        &self,
        file: NodeFile,
        operation: NodeFileOperation,
        error: &(dyn Error + 'static),
    ) {
        if let Some(owner) = &self.owner
            && let Some(code) = storage_fault_code(error)
        {
            owner(NodeFileFault {
                file,
                operation,
                code,
            });
        }
    }
}

/// A node-owned file read through [`NodeFiles::attempt`].
pub struct NodeFileReader<R> {
    inner: R,
    file: NodeFile,
    files: NodeFiles,
}

impl<R> NodeFileReader<R> {
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }
}

impl<R: Read> Read for NodeFileReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let inner = &mut self.inner;
        self.files
            .attempt(self.file, NodeFileOperation::Read, || inner.read(buffer))
    }
}

impl<R: Seek> Seek for NodeFileReader<R> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let inner = &mut self.inner;
        self.files
            .attempt(self.file, NodeFileOperation::Seek, || inner.seek(position))
    }
}

impl NodeFileReader<File> {
    pub async fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.files
            .attempt_async(self.file, NodeFileOperation::Read, self.inner.read(buffer))
            .await
    }

    pub async fn read_exact(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.files
            .attempt_async(
                self.file,
                NodeFileOperation::Read,
                self.inner.read_exact(buffer),
            )
            .await
    }

    pub async fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.files
            .attempt_async(
                self.file,
                NodeFileOperation::Seek,
                self.inner.seek(position),
            )
            .await
    }

    pub async fn metadata(&self) -> io::Result<Metadata> {
        self.files
            .attempt_async(self.file, NodeFileOperation::Inspect, self.inner.metadata())
            .await
    }
}

/// A node-owned file written through [`NodeFiles::attempt`].
pub struct NodeFileWriter<W> {
    inner: W,
    file: NodeFile,
    files: NodeFiles,
}

impl<W> NodeFileWriter<W> {
    pub fn get_ref(&self) -> &W {
        &self.inner
    }

    pub fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for NodeFileWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let inner = &mut self.inner;
        self.files
            .attempt(self.file, NodeFileOperation::Write, || inner.write(bytes))
    }

    fn flush(&mut self) -> io::Result<()> {
        let inner = &mut self.inner;
        self.files
            .attempt(self.file, NodeFileOperation::Write, || inner.flush())
    }
}

#[cfg(not(feature = "testing"))]
mod no_injection {
    use std::io;

    use super::{NodeFile, NodeFileOperation};

    /// A product build injects no storage faults.
    #[derive(Default)]
    pub(super) struct Injection;

    impl Injection {
        #[inline(always)]
        pub(super) fn take(
            &self,
            _file: NodeFile,
            _operation: NodeFileOperation,
        ) -> Option<io::Error> {
            None
        }
    }
}

#[cfg(feature = "testing")]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "the testing harness arms injected storage faults; they are not product state"
    )
)]
mod injection {
    use std::io;

    use nervix_primitives::sync::blocking::Mutex;

    use super::{NodeFile, NodeFileOperation, NodeFiles};

    /// The storage faults a test armed, each failing the next matching operation once.
    pub(super) struct InjectedFaults {
        armed: Mutex<Vec<(NodeFile, NodeFileOperation)>>,
    }

    impl Default for InjectedFaults {
        fn default() -> Self {
            Self {
                armed: Mutex::new(Vec::new()),
            }
        }
    }

    impl InjectedFaults {
        pub(super) fn take(
            &self,
            file: NodeFile,
            operation: NodeFileOperation,
        ) -> Option<io::Error> {
            let mut armed = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "a testing build checks the faults a scenario armed once per storage call; the \
                 short list is held only to find and remove one entry",
                self.armed.lock(),
            );
            let position = armed.iter().position(|fault| *fault == (file, operation))?;
            armed.swap_remove(position);
            Some(io::Error::from_raw_os_error(libc::EIO))
        }
    }

    impl NodeFiles {
        /// Fail the next `operation` on `file` with an I/O error, as a failing device would,
        /// without performing it.
        pub fn fail_next(&self, file: NodeFile, operation: NodeFileOperation) {
            self.injected.armed.lock().push((file, operation));
        }
    }
}

#[cfg(test)]
#[path = "node_files_tests.rs"]
mod tests;
