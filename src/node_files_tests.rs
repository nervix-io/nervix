//! Owner tests for the node-owned file fault boundary.
//!
//! Layer: test harness.
//! - **Owns.** The evidence that only storage faults reach the owner, with their operation.
//! - **Depends on.** The boundary and standard I/O errors.
//! - **Must not know.** How the node's owner reacts to a fault.

use std::{
    error::Error,
    fmt,
    io::{self, Read as _, Write as _},
};

use nervix_primitives::sync::{StdArc, blocking::Mutex};

use super::{NodeFile, NodeFileFault, NodeFileOperation, NodeFiles};

fn recording() -> (NodeFiles, StdArc<Mutex<Vec<NodeFileFault>>>) {
    let faults = StdArc::new(Mutex::new(Vec::new()));
    let sink = faults.clone();
    let files = NodeFiles::owned_by(move |fault| sink.lock().push(fault));
    (files, faults)
}

fn fail_with(error: io::Error) -> impl FnOnce() -> io::Result<()> {
    move || Err(error)
}

/// A library error that wraps the operating system's error and names its path, as the temporary
/// file library does.
#[derive(Debug)]
struct PathError {
    source: io::Error,
}

impl fmt::Display for PathError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} at /private/path", self.source)
    }
}

impl Error for PathError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.source)
    }
}

#[test]
fn a_device_error_reaches_the_owner_with_its_operation_and_returns_unchanged() {
    let (files, faults) = recording();
    let error = files
        .attempt(
            NodeFile::ResourceManifest,
            NodeFileOperation::Read,
            fail_with(io::Error::from_raw_os_error(libc::EIO)),
        )
        .expect_err("the failed read returns its error");
    assert_eq!(error.raw_os_error(), Some(libc::EIO));
    let recorded = faults.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].file, NodeFile::ResourceManifest);
    assert_eq!(recorded[0].operation, NodeFileOperation::Read);
    assert_eq!(recorded[0].code(), libc::EIO);
}

#[test]
fn a_full_disk_during_a_write_is_a_storage_fault() {
    let (files, faults) = recording();
    let mut writer = files.writer(NodeFile::StagedArtifact, FullDisk);
    writer
        .write_all(b"bytes")
        .expect_err("the full disk refuses the write");
    let recorded = faults.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].operation, NodeFileOperation::Write);
    assert_eq!(recorded[0].code(), libc::ENOSPC);
}

struct FullDisk;

impl io::Write for FullDisk {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
        Err(io::Error::from_raw_os_error(libc::ENOSPC))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_wrapped_operating_system_error_is_found_beneath_its_path() {
    let (files, faults) = recording();
    let wrapped = io::Error::new(
        io::ErrorKind::Other,
        PathError {
            source: io::Error::from_raw_os_error(libc::EROFS),
        },
    );
    drop(files.attempt(
        NodeFile::ResourceArchive,
        NodeFileOperation::Create,
        fail_with(wrapped),
    ));
    let recorded = faults.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].code(), libc::EROFS);
    assert_eq!(
        recorded[0].to_string(),
        format!(
            "create of resource archive: {}",
            io::Error::from_raw_os_error(libc::EROFS)
        ),
        "the report names the operation and file family, never the path"
    );
}

#[test]
fn ordinary_outcomes_never_reach_the_owner() {
    let (files, faults) = recording();
    let ordinary = [
        io::Error::from_raw_os_error(libc::ENOENT),
        io::Error::from_raw_os_error(libc::EEXIST),
        io::Error::from_raw_os_error(libc::ENOTEMPTY),
        io::Error::from_raw_os_error(libc::EINTR),
        io::Error::from_raw_os_error(libc::EACCES),
        io::Error::from_raw_os_error(libc::EMFILE),
        io::Error::other("resource archive staging quota exceeded"),
        io::Error::new(
            io::ErrorKind::Interrupted,
            "resource archive construction was cancelled",
        ),
        io::Error::new(io::ErrorKind::InvalidData, "invalid tar header"),
        io::Error::from(io::ErrorKind::UnexpectedEof),
    ];
    for error in ordinary {
        drop(files.attempt(
            NodeFile::ResourceContent,
            NodeFileOperation::Write,
            fail_with(error),
        ));
    }
    assert!(faults.lock().is_empty(), "{:?}", faults.lock());
}

#[test]
fn an_unowned_handle_keeps_the_ordinary_error() {
    let files = NodeFiles::unowned();
    let error = files
        .attempt(
            NodeFile::StagedArtifact,
            NodeFileOperation::Sync,
            fail_with(io::Error::from_raw_os_error(libc::EIO)),
        )
        .expect_err("the failed sync returns its error");
    assert_eq!(error.raw_os_error(), Some(libc::EIO));
}

#[test]
fn a_reader_reports_a_failed_read_once() {
    let (files, faults) = recording();
    let mut reader = files.reader(NodeFile::StagedArtifact, FailingDevice);
    let mut buffer = [0_u8; 4];
    reader
        .read(&mut buffer)
        .expect_err("the failing device refuses the read");
    let recorded = faults.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].operation, NodeFileOperation::Read);
}

struct FailingDevice;

impl io::Read for FailingDevice {
    fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::from_raw_os_error(libc::EIO))
    }
}

#[test]
fn names_parse_from_the_test_trigger_and_read_as_words() {
    let file: NodeFile = "resource-manifest"
        .parse()
        .expect("a kebab-case family parses");
    assert_eq!(file, NodeFile::ResourceManifest);
    assert_eq!(file.to_string(), "resource manifest");
    let operation: NodeFileOperation = "sync".parse().expect("an operation parses");
    assert_eq!(operation, NodeFileOperation::Sync);
}

#[cfg(feature = "testing")]
#[test]
fn an_injected_fault_fails_the_next_matching_operation_once_without_running_it() {
    let (files, faults) = recording();
    files.fail_next(NodeFile::ResourceArchive, NodeFileOperation::Sync);
    let mut ran = false;
    drop(
        files.attempt(NodeFile::ResourceArchive, NodeFileOperation::Write, || {
            ran = true;
            Ok(())
        }),
    );
    assert!(ran, "a different operation is not the injected one");
    let mut ran = false;
    let error = files
        .attempt(NodeFile::ResourceArchive, NodeFileOperation::Sync, || {
            ran = true;
            Ok(())
        })
        .expect_err("the injected sync fails");
    assert!(!ran, "the injected operation never reaches the disk");
    assert_eq!(error.raw_os_error(), Some(libc::EIO));
    files
        .attempt(
            NodeFile::ResourceArchive,
            NodeFileOperation::Sync,
            || Ok(()),
        )
        .expect("the injected fault is used once");
    assert_eq!(faults.lock().len(), 1);
}
