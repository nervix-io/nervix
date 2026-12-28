//! A state store on a disk that loses every write nobody forced to it, as a power failure does.
//!
//! Layer: test harness.
//!
//! - **Owns.** The image of a state store's directory as the last forced write left it.
//! - **Depends on.** The store's database and a temporary directory for each image.
//! - **Must not know.** What the store writes, who forces it, or what a test expects to be left.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    fs::File,
    io::{Read as _, Seek as _, SeekFrom, Write as _},
    ops::Deref,
    path::{Path, PathBuf},
};

use fjall::{Database, PersistMode};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{Arc, blocking::Mutex},
    unmodeled::sync::OnceLock,
};
use tempfile::TempDir;

use super::RuntimeStateStore;

/// How much of a file an image copies at a time.
const PIECE_BYTES: usize = 1024 * 1024;

/// The database of a state store under test. It is the production one until the test asks what a
/// power failure would leave of it.
#[derive(Clone)]
pub(super) struct TestDatabase {
    database: Database,
    /// Shared by every handle of the store on the database.
    disk: Arc<OnceLock<WatchedDisk>>,
}

/// A disk a test cuts the power of.
struct WatchedDisk {
    /// Where the database keeps its files.
    directory: PathBuf,
    /// The directory as the last forced write left it, or nothing once the power failed.
    forced: Mutex<Option<TempDir>>,
}

impl From<Database> for TestDatabase {
    fn from(database: Database) -> Self {
        Self {
            database,
            disk: Arc::new(OnceLock::new()),
        }
    }
}

impl Deref for TestDatabase {
    type Target = Database;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}

impl TestDatabase {
    /// Persist what was written so far, and remember what a forced write leaves on the disk.
    pub(super) fn persist(&self, mode: PersistMode) -> Result<(), fjall::Error> {
        let Some(disk) = self.disk.get() else {
            return self.database.persist(mode);
        };
        if mode == PersistMode::Buffer {
            return self.database.persist(mode);
        }
        let mut forced = disk.forced.lock();
        if forced.is_none() {
            return self.database.persist(mode);
        }
        // A flush is certain to reach only what was written before it started, so the image is
        // taken first, and it counts once the flush has succeeded.
        self.database.persist(PersistMode::Buffer)?;
        let image = image_of(&disk.directory);
        self.database.persist(mode)?;
        *forced = Some(image);
        Ok(())
    }
}

impl RuntimeStateStore {
    /// Remember from now on what a power failure would leave of this store, which keeps its files
    /// in `directory`. What it wrote before this call is on the disk.
    pub(in crate::runtime) fn watch_disk(&self, directory: &Path) {
        self.db
            .persist(PersistMode::SyncAll)
            .assured("the test's disk takes the writes");
        let watched = WatchedDisk {
            directory: directory.to_path_buf(),
            forced: Mutex::new(Some(image_of(directory))),
        };
        assert!(
            self.db.disk.set(watched).is_ok(),
            "a test watches the disk of a store once"
        );
    }

    /// Cut the power, and hand back the directory of this store as the disk kept it. This store
    /// itself goes on, as a server that nobody can reach any more.
    pub(in crate::runtime) fn after_power_failure(&self) -> TempDir {
        let disk = self
            .db
            .disk
            .get()
            .assured("the test watches the disk whose power it cuts");
        disk.forced
            .lock()
            .take()
            .assured("a test cuts the power of a disk once")
    }
}

/// A copy of `directory` with everything in it.
fn image_of(directory: &Path) -> TempDir {
    let image = tempfile::tempdir().assured("the test can create a directory for the image");
    copy_directory(directory, image.path());
    image
}

fn copy_directory(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).assured("the directory of a store can be listed") {
        let entry = entry.assured("the directory of a store can be listed");
        let kind = entry
            .file_type()
            .assured("an entry of the directory has a type");
        let copy = to.join(entry.file_name());
        if kind.is_dir() {
            std::fs::create_dir(&copy).assured("the image can hold a directory");
            copy_directory(&entry.path(), &copy);
        } else {
            copy_file(&entry.path(), &copy);
        }
    }
}

/// Copy a file without filling its holes: a journal is allocated long before it is written.
fn copy_file(from: &Path, to: &Path) {
    let mut from = File::open(from).assured("a file of the store can be read");
    let mut to = File::create(to).assured("the image can hold a file");
    let empty = vec![0; PIECE_BYTES];
    let mut piece = vec![0; PIECE_BYTES];
    loop {
        let read = from
            .read(&mut piece)
            .assured("a file of the store can be read");
        if read == 0 {
            break;
        }
        if piece[..read] == empty[..read] {
            let skipped = i64::try_from(read).verified("a piece is far smaller than 2^63 bytes");
            to.seek(SeekFrom::Current(skipped))
                .assured("the image can hold a hole");
        } else {
            to.write_all(&piece[..read])
                .assured("the image can hold what the store wrote");
        }
    }
    let length = to
        .stream_position()
        .assured("the image knows how far it was written");
    to.set_len(length).assured("the image can end with a hole");
}
