//! The memory limits and the memory usage of the control groups this process runs in.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the memory figures the Linux kernel keeps for this process's control group
//!   and for every group above it that the process can see, and never writing one. It is Nervix's
//!   only reader of the kernel's control-group memory files. Of version 2, which
//!   `Documentation/admin-guide/cgroup-v2.rst` in the kernel's source specifies, it reads
//!   `memory.max`, `memory.current` and the file cache in `memory.stat`. Of version 1, which
//!   `Documentation/admin-guide/cgroup-v1/memory.rst` specifies, it reads `memory.limit_in_bytes`,
//!   `memory.usage_in_bytes` and the file cache in `memory.stat`. Each figure is a value or the
//!   reason why there is none, and text in any other form is refused as not understood.
//! - **Depends on.** The files the kernel serves, and `procfs-core` for the two that say which
//!   groups the process is in and where their hierarchies are mounted.
//! - **Must not know.** The server's RAM, or what the node does with a figure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    fs::{self, File},
    io::{self, ErrorKind, Read as _},
    path::{Component, Path, PathBuf},
};

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_models::{
    ControlGroup, ControlGroupHierarchy, ControlGroupMemory, Measured, UnmeasuredReason,
};
use procfs_core::{
    FromBufRead, ProcessCGroups,
    process::{MountInfo, MountInfos},
};
use thiserror::Error;
use tracing::debug;

/// The groups the process is in, one line for each hierarchy.
const OWN_GROUPS: &str = "proc/self/cgroup";
/// What is mounted where, as the process sees it.
const OWN_MOUNTS: &str = "proc/self/mountinfo";
/// Where every control-group hierarchy is mounted: here, or in a directory of its own below.
const HIERARCHIES: &str = "/sys/fs/cgroup";
/// The controller that accounts memory, as version 1 names it.
const MEMORY_CONTROLLER: &str = "memory";
/// The file both versions keep a group's detailed figures in.
const DETAILS_FILE: &str = "memory.stat";

/// The most this reads of one group's file.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the kernel formats each of these files into one page, and its largest page is \
                  64 KiB"
    )
)]
const MAX_GROUP_FILE_BYTES: u64 = 64 * 1024;

/// The smallest byte count that version 1 shows for a group without a limit.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "version 1 shows no limit as the most whole pages a signed 64-bit byte count \
                  holds, which is this many bytes with the kernel's largest page of 64 KiB and \
                  more with a smaller one"
    )
)]
const NO_LIMIT_FROM_BYTES: u64 = 0x7FFF_FFFF_FFFF_0000;

/// Why the kernel's files gave no figure.
#[derive(Debug, Error)]
enum FigureError {
    #[error("the kernel serves no {}", path.display())]
    NotServed { path: PathBuf },
    #[error("{} cannot be read", path.display())]
    Unreadable { path: PathBuf },
    #[error("{} is not in the form the kernel documents", path.display())]
    NotUnderstood { path: PathBuf },
    #[error("{} has no {entry}", path.display())]
    NoEntry { path: PathBuf, entry: &'static str },
    #[error("no {hierarchy} mount under {HIERARCHIES} shows the control group {group:?}")]
    OutOfSight {
        hierarchy: ControlGroupHierarchy,
        group: String,
    },
}

impl FigureError {
    /// What a failed read of the file at `path` says about its figure.
    fn of_read(path: &Path, error: io::Error) -> Report<Self> {
        let path = path.to_path_buf();
        let context = match error.kind() {
            ErrorKind::NotFound => Self::NotServed { path },
            // The bytes are no text.
            ErrorKind::InvalidData => Self::NotUnderstood { path },
            _ => Self::Unreadable { path },
        };
        Report::new(error).change_context(context)
    }

    fn reason(&self) -> UnmeasuredReason {
        match self {
            Self::NotServed { .. } | Self::NoEntry { .. } | Self::OutOfSight { .. } => {
                UnmeasuredReason::NotReported
            }
            Self::Unreadable { .. } => UnmeasuredReason::Unreadable,
            Self::NotUnderstood { .. } => UnmeasuredReason::NotUnderstood,
        }
    }
}

/// The figure of a reading, or why it has none. The cause goes to the log here, and the reading
/// keeps its reason.
fn measured<T>(figure: Result<T, Report<FigureError>>) -> Measured<T> {
    match figure {
        Ok(figure) => Measured::Value(figure),
        Err(error) => {
            debug!(error = %format_args!("{error:#}"), "a control group gave no memory figure");
            Measured::Unmeasured(error.current_context().reason())
        }
    }
}

/// The kernel's files about control groups, as a process finds them below a root directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlGroupFiles {
    root: PathBuf,
}

impl Default for ControlGroupFiles {
    /// The files the running kernel serves to this process.
    fn default() -> Self {
        Self::below("/")
    }
}

impl ControlGroupFiles {
    /// The files below `root`, which are laid out as the kernel lays them out below `/`:
    /// `proc/self/cgroup`, `proc/self/mountinfo` and what is mounted under `sys/fs/cgroup`. Every
    /// reading reads them again.
    pub fn below(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The memory figures of each group on this process's path that limits memory, or whose limit
    /// gave no figure, from the process's own group outwards. A process that no hierarchy accounts
    /// memory for has none.
    ///
    /// The whole answer is missing when the kernel does not say which groups the process is in, or
    /// when no mount shows them: a limit may then exist that the process cannot see. It reads
    /// files, so the caller runs it as filesystem work.
    pub fn read(&self) -> Measured<Vec<ControlGroupMemory>> {
        measured(self.limiting_groups())
    }

    fn limiting_groups(&self) -> Result<Vec<ControlGroupMemory>, Report<FigureError>> {
        let Some(own) = self.own_group()? else {
            return Ok(Vec::new());
        };
        let mut limiting = Vec::new();
        for group in self.path_of(&own)? {
            if let Some(memory) = group.memory() {
                limiting.push(memory);
            }
        }
        Ok(limiting)
    }

    /// The group that accounts this process's memory, or none when no hierarchy does.
    fn own_group(&self) -> Result<Option<ControlGroup>, Report<FigureError>> {
        let groups: ProcessCGroups = self.read_process_file(OWN_GROUPS)?;
        let mut unified = None;
        for group in groups {
            // The kernel gives a controller to one hierarchy at a time, so a version 1 line that
            // names the memory controller decides, whatever version 2 says beside it.
            if group
                .controllers
                .iter()
                .any(|controller| controller == MEMORY_CONTROLLER)
            {
                return Ok(Some(ControlGroup {
                    hierarchy: ControlGroupHierarchy::MemoryController,
                    path: group.pathname,
                }));
            }
            if group.hierarchy == 0 && group.controllers.is_empty() {
                unified = Some(ControlGroup {
                    hierarchy: ControlGroupHierarchy::Unified,
                    path: group.pathname,
                });
            }
        }
        Ok(unified)
    }

    /// `own` and every group above it that the process can see, each with its directory, from
    /// `own` outwards.
    fn path_of(&self, own: &ControlGroup) -> Result<Vec<GroupDirectory>, Report<FigureError>> {
        let own_path = Path::new(&own.path);
        let mounts: MountInfos = self.read_process_file(OWN_MOUNTS)?;
        let mut mounted = None;
        for mount in mounts {
            if !mounts_hierarchy(&mount, own.hierarchy) {
                continue;
            }
            // A mount can show a part of its hierarchy, from the group it names as its root down.
            let Ok(below_mount) = own_path.strip_prefix(&mount.root) else {
                continue;
            };
            // `..` leaves what the mount shows. A process outside the root of its control-group
            // namespace sees its own group that way.
            let shown = below_mount
                .components()
                .all(|component| matches!(component, Component::Normal(_)));
            if shown {
                // A later mount covers an earlier one at the same place.
                mounted = Some((mount.mount_point, below_mount));
            }
        }
        let Some((mount_point, below_mount)) = mounted else {
            return Err(Report::new(FigureError::OutOfSight {
                hierarchy: own.hierarchy,
                group: own.path.clone(),
            }));
        };
        let mount_directory = self.root.join(
            mount_point
                .strip_prefix("/")
                .assured("a mount under /sys/fs/cgroup has an absolute path"),
        );
        let own_directory = mount_directory.join(below_mount);
        // Without its directory, a group's missing limit file would read as no limit.
        if let Err(error) = fs::metadata(&own_directory) {
            return Err(FigureError::of_read(&own_directory, error));
        }
        let mut path = Vec::new();
        for (group, below_mount) in own_path.ancestors().zip(below_mount.ancestors()) {
            path.push(GroupDirectory {
                group: ControlGroup {
                    hierarchy: own.hierarchy,
                    path: group.display().to_string(),
                },
                directory: mount_directory.join(below_mount),
            });
        }
        Ok(path)
    }

    /// One of the process's own files, as `procfs-core` reads it.
    fn read_process_file<T: FromBufRead>(&self, file: &str) -> Result<T, Report<FigureError>> {
        let path = self.root.join(file);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) => return Err(FigureError::of_read(&path, error)),
        };
        // Any mount or group may have a name that is no UTF-8. It must not cost this process the
        // lines about its own.
        let text = String::from_utf8_lossy(&bytes);
        match T::from_buf_read(text.as_bytes()) {
            Ok(read) => Ok(read),
            Err(error) => {
                Err(Report::new(error).change_context(FigureError::NotUnderstood { path }))
            }
        }
    }
}

/// Whether `mount` shows groups of `hierarchy` where control groups are mounted.
fn mounts_hierarchy(mount: &MountInfo, hierarchy: ControlGroupHierarchy) -> bool {
    let shows_hierarchy = match hierarchy {
        ControlGroupHierarchy::Unified => mount.fs_type == "cgroup2",
        ControlGroupHierarchy::MemoryController => {
            mount.fs_type == "cgroup" && mount.super_options.contains_key(MEMORY_CONTROLLER)
        }
    };
    shows_hierarchy && mount.mount_point.starts_with(HIERARCHIES)
}

/// One group on the process's path, and the directory the kernel serves its files in.
struct GroupDirectory {
    group: ControlGroup,
    directory: PathBuf,
}

impl GroupDirectory {
    /// The group's figures, or none when it sets no limit and so bounds nothing.
    fn memory(self) -> Option<ControlGroupMemory> {
        let limit_bytes = match self.limit() {
            Ok(GroupLimit::Unlimited) => return None,
            Ok(GroupLimit::Bytes(bytes)) => Measured::Value(bytes),
            Err(error) => measured(Err(error)),
        };
        let used_bytes = measured(self.used());
        let file_cache_bytes = measured(self.file_cache());
        Some(ControlGroupMemory {
            group: self.group,
            limit_bytes,
            used_bytes,
            file_cache_bytes,
        })
    }

    fn limit(&self) -> Result<GroupLimit, Report<FigureError>> {
        let path = self.directory.join(match self.group.hierarchy {
            ControlGroupHierarchy::Unified => "memory.max",
            ControlGroupHierarchy::MemoryController => "memory.limit_in_bytes",
        });
        let text = match read_group_file(&path) {
            Ok(text) => text,
            // The kernel gives a limit file to each group it accounts memory for separately. A
            // group without one, such as the root of version 2, sets no limit: what runs in it
            // counts against the groups above it.
            Err(error) if matches!(error.current_context(), FigureError::NotServed { .. }) => {
                return Ok(GroupLimit::Unlimited);
            }
            Err(error) => return Err(error),
        };
        match GroupLimit::parse(self.group.hierarchy, &text) {
            Some(limit) => Ok(limit),
            None => Err(Report::new(FigureError::NotUnderstood { path })),
        }
    }

    fn used(&self) -> Result<u64, Report<FigureError>> {
        let path = self.directory.join(match self.group.hierarchy {
            ControlGroupHierarchy::Unified => "memory.current",
            ControlGroupHierarchy::MemoryController => "memory.usage_in_bytes",
        });
        match parse_byte_count(&read_group_file(&path)?) {
            Some(bytes) => Ok(bytes),
            None => Err(Report::new(FigureError::NotUnderstood { path })),
        }
    }

    fn file_cache(&self) -> Result<u64, Report<FigureError>> {
        let path = self.directory.join(DETAILS_FILE);
        match FileCache::parse(self.group.hierarchy, &read_group_file(&path)?) {
            FileCache::Bytes(bytes) => Ok(bytes),
            FileCache::NoEntry(entry) => Err(Report::new(FigureError::NoEntry { path, entry })),
            FileCache::NotUnderstood => Err(Report::new(FigureError::NotUnderstood { path })),
        }
    }
}

/// The text of one group's file.
fn read_group_file(path: &Path) -> Result<String, Report<FigureError>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) => return Err(FigureError::of_read(path, error)),
    };
    let mut bounded = file.take(MAX_GROUP_FILE_BYTES);
    let mut text = String::new();
    if let Err(error) = bounded.read_to_string(&mut text) {
        return Err(FigureError::of_read(path, error));
    }
    if bounded.limit() == 0 {
        return Err(Report::new(FigureError::NotUnderstood {
            path: path.to_path_buf(),
        }));
    }
    Ok(text)
}

/// What a group's limit file says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GroupLimit {
    Unlimited,
    Bytes(u64),
}

impl GroupLimit {
    /// Reads the text of a limit file, or nothing when it is in no form the kernel documents.
    fn parse(hierarchy: ControlGroupHierarchy, text: &str) -> Option<Self> {
        match hierarchy {
            ControlGroupHierarchy::Unified => {
                if single_line(text) == "max" {
                    return Some(Self::Unlimited);
                }
                parse_byte_count(text).map(Self::Bytes)
            }
            ControlGroupHierarchy::MemoryController => {
                let bytes = parse_byte_count(text)?;
                if bytes >= NO_LIMIT_FROM_BYTES {
                    return Some(Self::Unlimited);
                }
                Some(Self::Bytes(bytes))
            }
        }
    }
}

/// What a group's `memory.stat` says about its file cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileCache {
    Bytes(u64),
    /// The file is in the documented form and lacks this entry.
    NoEntry(&'static str),
    NotUnderstood,
}

impl FileCache {
    /// The cached pages of files on disk, in the group and in every group below it: the entries of
    /// pages used lately and of pages used less lately. The kernel's own total beside them also
    /// counts files that live in memory alone, which it cannot give back.
    const fn entries(hierarchy: ControlGroupHierarchy) -> [&'static str; 2] {
        match hierarchy {
            ControlGroupHierarchy::Unified => ["active_file", "inactive_file"],
            ControlGroupHierarchy::MemoryController => ["total_active_file", "total_inactive_file"],
        }
    }

    /// Reads the text of `memory.stat`: a key, one space and a number on each line, in no
    /// particular order.
    fn parse(hierarchy: ControlGroupHierarchy, text: &str) -> Self {
        let entries = Self::entries(hierarchy);
        let mut found = [None, None];
        for line in text.split_terminator('\n') {
            let Some((key, number)) = line.split_once(' ') else {
                return Self::NotUnderstood;
            };
            let Some(number) = parse_digits(number) else {
                return Self::NotUnderstood;
            };
            for (entry, bytes) in entries.iter().zip(&mut found) {
                if key == *entry && bytes.replace(number).is_some() {
                    return Self::NotUnderstood;
                }
            }
        }
        let mut total = 0_u64;
        for (entry, bytes) in entries.into_iter().zip(found) {
            let Some(bytes) = bytes else {
                return Self::NoEntry(entry);
            };
            // No machine caches as much as 64 bits can count, so a sum beyond them is no figure.
            total = match total.checked_add(bytes) {
                Some(total) => total,
                None => return Self::NotUnderstood,
            };
        }
        Self::Bytes(total)
    }
}

/// The text of a file that holds one line, without the end of the line.
fn single_line(text: &str) -> &str {
    text.strip_suffix('\n').unwrap_or(text)
}

/// The byte count of a file that holds nothing else.
fn parse_byte_count(text: &str) -> Option<u64> {
    parse_digits(single_line(text))
}

/// A number as the kernel writes it: decimal digits and no sign.
fn parse_digits(text: &str) -> Option<u64> {
    if !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse::<u64>().ok()
}

#[cfg(test)]
mod tests;
