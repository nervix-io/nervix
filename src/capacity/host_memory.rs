//! What the operating system reports about the memory of the server a node runs on.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Where a node reads its server's memory figures, which is the server itself or a
//!   double the composition root supplies, one reading of those figures, and the memory limit they
//!   give a node that is told none.
//! - **Depends on.** `sysinfo` for the server's RAM, and the control-group reader for the limits
//!   around the process.
//! - **Must not know.** When a node reads the figures, or what it does with them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroU64;

use nervix_models::{ControlGroupMemory, Measured, UnmeasuredReason};
use tracing::debug;
use ubyte::ByteUnit;

use super::control_groups::ControlGroupFiles;

/// Where a node reads the memory figures of its server.
#[derive(Debug, Clone, Default)]
pub enum HostMemorySource {
    /// The server the process runs on.
    #[default]
    Host,
    /// A double the composition root supplies in place of the server, as a test harness does.
    Supplied(SuppliedHostMemory),
}

/// The double of a server's memory figures.
#[derive(Debug, Clone)]
pub struct SuppliedHostMemory {
    pub ram: HostRam,
    /// Copies of the kernel's files, which whoever supplies them may rewrite while the node runs.
    pub control_groups: ControlGroupFiles,
}

/// The RAM of a server at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostRam {
    /// All of it, or nothing when the operating system reports none.
    pub total_bytes: Option<NonZeroU64>,
    /// What the operating system estimates it can give to processes without swapping.
    pub available_bytes: Measured<u64>,
}

/// The memory figures of a server at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostMemory {
    pub ram: HostRam,
    /// Each control group on the process's path that limits its memory, or whose limit gave no
    /// figure, from the process's own group outwards.
    pub control_groups: Measured<Vec<ControlGroupMemory>>,
}

impl HostMemorySource {
    /// Reads every figure once. It reads files, so the caller runs it as filesystem work.
    pub fn read(&self) -> HostMemory {
        match self {
            Self::Host => HostMemory {
                ram: HostRam::of_this_server(),
                // No other operating system has control groups, so nothing there limits a process
                // this way.
                control_groups: if cfg!(target_os = "linux") {
                    ControlGroupFiles::default().read()
                } else {
                    Measured::Value(Vec::new())
                },
            },
            Self::Supplied(SuppliedHostMemory {
                ram,
                control_groups,
            }) => HostMemory {
                ram: *ram,
                control_groups: control_groups.read(),
            },
        }
    }
}

impl HostRam {
    /// The RAM of a server whose operating system reports none of its figures.
    pub const fn not_reported() -> Self {
        Self {
            total_bytes: None,
            available_bytes: Measured::Unmeasured(UnmeasuredReason::NotReported),
        }
    }

    fn of_this_server() -> Self {
        let mut system = match sysinfo::System::new() {
            Ok(system) => system,
            Err(error) => {
                debug!(%error, "sysinfo could not initialize the RAM probe");
                return Self::not_reported();
            }
        };
        system.refresh_memory_specifics(sysinfo::MemoryRefreshKind::nothing().with_ram());
        // sysinfo leaves both figures at zero when it cannot read them. Every server has RAM, so
        // a total of zero says exactly that, and an available figure beside a total is a figure.
        match NonZeroU64::new(system.total_memory()) {
            Some(total) => Self {
                total_bytes: Some(total),
                available_bytes: Measured::Value(system.available_memory()),
            },
            None => Self::not_reported(),
        }
    }
}

impl HostMemory {
    /// The figures of a server nothing got to read them from.
    pub const fn not_taken() -> Self {
        Self {
            ram: HostRam {
                total_bytes: None,
                available_bytes: Measured::Unmeasured(UnmeasuredReason::NotTaken),
            },
            control_groups: Measured::Unmeasured(UnmeasuredReason::NotTaken),
        }
    }

    /// The most memory the operating system lets this process use: the smallest of the server's
    /// RAM and every control-group limit that was read. None when it reports neither.
    pub fn limit(&self) -> Option<ByteUnit> {
        let mut smallest = self.ram.total_bytes.map(NonZeroU64::get);
        if let Some(groups) = self.control_groups.value() {
            for group in groups {
                let Some(limit) = group.limit_bytes.value().copied() else {
                    continue;
                };
                smallest = match smallest {
                    Some(current) if current <= limit => Some(current),
                    _ => Some(limit),
                };
            }
        }
        smallest.map(ByteUnit::Byte)
    }

    /// Why a control-group limit that may bound this process is no part of [`Self::limit`], when
    /// one is not.
    pub fn unread_limit(&self) -> Option<UnmeasuredReason> {
        match &self.control_groups {
            Measured::Value(groups) => groups.iter().find_map(|group| group.limit_bytes.missing()),
            Measured::Unmeasured(reason) => Some(*reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{ControlGroup, ControlGroupHierarchy};

    use super::*;

    fn limited_to(limit_bytes: Measured<u64>) -> ControlGroupMemory {
        ControlGroupMemory {
            group: ControlGroup {
                hierarchy: ControlGroupHierarchy::Unified,
                path: "/server".to_string(),
            },
            limit_bytes,
            used_bytes: Measured::Value(1),
            file_cache_bytes: Measured::Value(0),
        }
    }

    fn with_ram(total_bytes: Option<NonZeroU64>) -> HostRam {
        HostRam {
            total_bytes,
            available_bytes: Measured::Value(1),
        }
    }

    #[test]
    fn the_limit_is_the_smallest_of_the_ram_and_the_group_limits_that_were_read() {
        let ram = NonZeroU64::new(64);
        let missing = Measured::Unmeasured(UnmeasuredReason::Unreadable);
        for (total_bytes, control_groups, limit) in [
            (ram, Measured::Value(Vec::new()), Some(64)),
            (ram, missing_groups(), Some(64)),
            (None, missing_groups(), None),
            (None, Measured::Value(Vec::new()), None),
            (
                ram,
                Measured::Value(vec![limited_to(Measured::Value(32))]),
                Some(32),
            ),
            (
                ram,
                Measured::Value(vec![limited_to(Measured::Value(128))]),
                Some(64),
            ),
            (
                None,
                Measured::Value(vec![limited_to(Measured::Value(128))]),
                Some(128),
            ),
            (
                ram,
                Measured::Value(vec![
                    limited_to(missing),
                    limited_to(Measured::Value(48)),
                    limited_to(Measured::Value(16)),
                    limited_to(Measured::Value(32)),
                ]),
                Some(16),
            ),
        ] {
            let memory = HostMemory {
                ram: with_ram(total_bytes),
                control_groups,
            };
            assert_eq!(memory.limit(), limit.map(ByteUnit::Byte), "{memory:?}");
        }
    }

    #[test]
    fn a_group_limit_that_was_not_read_is_named_beside_the_limit_it_is_no_part_of() {
        let unreadable = Measured::Unmeasured(UnmeasuredReason::Unreadable);
        for (control_groups, unread) in [
            (Measured::Value(Vec::new()), None),
            (Measured::Value(vec![limited_to(Measured::Value(32))]), None),
            (
                Measured::Value(vec![
                    limited_to(Measured::Value(32)),
                    limited_to(unreadable),
                ]),
                Some(UnmeasuredReason::Unreadable),
            ),
            (missing_groups(), Some(UnmeasuredReason::NotReported)),
        ] {
            let memory = HostMemory {
                ram: with_ram(NonZeroU64::new(64)),
                control_groups,
            };
            assert_eq!(memory.unread_limit(), unread, "{memory:?}");
        }
        let used_unknown = ControlGroupMemory {
            used_bytes: unreadable,
            ..limited_to(Measured::Value(32))
        };
        let memory = HostMemory {
            ram: with_ram(None),
            control_groups: Measured::Value(vec![used_unknown]),
        };
        assert_eq!(
            memory.unread_limit(),
            None,
            "a limit that was read is known whatever the group uses"
        );
        assert_eq!(
            HostMemory::not_taken().unread_limit(),
            Some(UnmeasuredReason::NotTaken)
        );
        assert_eq!(HostMemory::not_taken().limit(), None);
    }

    fn missing_groups() -> Measured<Vec<ControlGroupMemory>> {
        Measured::Unmeasured(UnmeasuredReason::NotReported)
    }

    #[test]
    fn a_supplied_double_answers_in_place_of_the_server() {
        let ram = HostRam {
            total_bytes: NonZeroU64::new(1 << 30),
            available_bytes: Measured::Value(1 << 20),
        };
        let nothing_served = tempfile::tempdir().expect("a directory without the kernel's files");
        let source = HostMemorySource::Supplied(SuppliedHostMemory {
            ram,
            control_groups: ControlGroupFiles::below(nothing_served.path()),
        });
        assert_eq!(
            source.read(),
            HostMemory {
                ram,
                control_groups: missing_groups(),
            }
        );
    }

    /// `sysinfo` works the limit out by itself, from the same files. It answers only for a process
    /// whose every group has a limit file and at least one a limit below the server's RAM, so on a
    /// host without such a limit this compares nothing.
    #[test]
    fn the_limit_of_this_process_is_the_one_sysinfo_works_out() {
        let process = sysinfo::get_current_pid().expect("this process has an identifier");
        let mut system = sysinfo::System::new().expect("a test host is one sysinfo supports");
        system.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::Some(&[process]),
            true,
            sysinfo::ProcessRefreshKind::nothing(),
        );
        let limits = system
            .process(process)
            .expect("this process runs")
            .cgroup_limits();
        let detected = HostMemorySource::Host.read();
        if let Some(limits) = limits {
            assert_eq!(
                detected.limit(),
                Some(ByteUnit::Byte(limits.total_memory)),
                "{detected:?}"
            );
        }
    }

    #[test]
    fn the_server_reports_available_ram_within_its_total() {
        let ram = HostMemorySource::Host.read().ram;
        let total = ram.total_bytes.expect("a test host reports its RAM").get();
        let available = *ram
            .available_bytes
            .value()
            .expect("a test host reports its available RAM");
        assert!(available <= total, "{available} of {total}");
    }
}
