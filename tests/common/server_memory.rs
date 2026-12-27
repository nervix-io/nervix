//! The memory a scenario server's operating system reports in place of the machine the tests run
//! on.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** The RAM one scenario server reports, the control-group files it serves in the form
//!   Linux writes them, and replacing those files while its node runs.
//! - **Depends on.** The composition root's source of host memory.
//! - **Must not know.** When a node reads a figure, or what it does with one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "supplies a scenario server's memory figures through the composition root"
    )
)]

use std::{fs, io, num::NonZeroU64, os::unix::fs::symlink, path::Path};

use nervix_models::Measured;
use nervix_primitives::sync::Arc;
use nervix_server::capacity::{ControlGroupFiles, HostMemorySource, HostRam, SuppliedHostMemory};
use tempfile::TempDir;

/// The name of the link to the files the server serves now.
const SERVED: &str = "served";

/// The mount of version 2 of control groups, whose root group is the root of the hierarchy.
const UNIFIED_MOUNT: &str = "37 28 0:32 / /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime shared:9 \
                             - cgroup2 cgroup2 rw,nsdelegate,memory_recursiveprot\n";

/// What one scenario server's operating system reports about its memory.
#[derive(Debug, Clone)]
pub(crate) struct ServerMemory {
    ram: HostRam,
    /// Where the kernel's files are. The cluster's configuration keeps the directory and every
    /// copy of the configuration shares it, because a node reads it for as long as it runs.
    files: Arc<TempDir>,
}

/// The memory figures of one control group.
#[derive(Debug)]
pub(crate) struct ServedControlGroup {
    pub(crate) path: String,
    pub(crate) limit: ServedFigure,
    pub(crate) used: ServedFigure,
    pub(crate) file_cache: ServedFigure,
}

/// One figure as the kernel serves it.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ServedFigure {
    Bytes(u64),
    /// A limit that is not set.
    NoLimit,
    /// The file is there and the kernel refuses to read it out.
    Unreadable,
}

impl ServerMemory {
    /// A server whose operating system reports neither its RAM nor any control group.
    pub(crate) fn not_reported() -> io::Result<Self> {
        Self::with(HostRam::not_reported())
    }

    /// A server with `total` bytes of RAM, `available` of them available, and no control group
    /// that limits memory.
    pub(crate) fn with_ram(total: NonZeroU64, available: u64) -> io::Result<Self> {
        let server = Self::with(HostRam {
            total_bytes: Some(total),
            available_bytes: Measured::Value(available),
        })?;
        server.serve_control_groups("/", &[])?;
        Ok(server)
    }

    fn with(ram: HostRam) -> io::Result<Self> {
        Ok(Self {
            ram,
            files: Arc::new(tempfile::tempdir()?),
        })
    }

    /// Runs the server's node in the control group `own_group` from now on, with the figures of
    /// `groups`. A node that is reading meets either the earlier files or these.
    pub(crate) fn serve_control_groups(
        &self,
        own_group: &str,
        groups: &[ServedControlGroup],
    ) -> io::Result<()> {
        let files = tempfile::tempdir_in(self.files.path())?.keep();
        write(
            &files.join("proc/self/cgroup"),
            &format!("0::{own_group}\n"),
        )?;
        write(&files.join("proc/self/mountinfo"), UNIFIED_MOUNT)?;
        let mount = files.join("sys/fs/cgroup");
        // The kernel serves a directory for every group, whether or not it limits memory.
        fs::create_dir_all(mount.join(own_group.trim_start_matches('/')))?;
        for group in groups {
            let directory = mount.join(group.path.trim_start_matches('/'));
            group.limit.serve(&directory.join("memory.max"), "")?;
            group.used.serve(&directory.join("memory.current"), "")?;
            group.file_cache.serve(
                &directory.join("memory.stat"),
                "active_file 0\ninactive_file ",
            )?;
        }
        let next = files.with_extension("link");
        symlink(&files, &next)?;
        fs::rename(next, self.files.path().join(SERVED))
    }

    /// Where the node reads this server's memory.
    pub(crate) fn source(&self) -> HostMemorySource {
        HostMemorySource::Supplied(SuppliedHostMemory {
            ram: self.ram,
            control_groups: ControlGroupFiles::below(self.files.path().join(SERVED)),
        })
    }
}

impl ServedFigure {
    /// Serves the figure at `file`, behind `label`.
    fn serve(self, file: &Path, label: &str) -> io::Result<()> {
        match self {
            Self::Bytes(bytes) => write(file, &format!("{label}{bytes}\n")),
            Self::NoLimit => write(file, "max\n"),
            // A directory opens like a file and refuses to be read as one.
            Self::Unreadable => fs::create_dir_all(file),
        }
    }
}

fn write(file: &Path, text: &str) -> io::Result<()> {
    if let Some(directory) = file.parent() {
        fs::create_dir_all(directory)?;
    }
    fs::write(file, text)
}
