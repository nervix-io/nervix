//! One reading of a server's memory: what its graphs hold, what bounds the room for more, and how
//! much room that leaves.
//!
//! Layer: vocabulary.
//! - **Owns.** The figures one run of a node reads when it is asked, a typed reason for each figure
//!   it could not read, the room those figures leave with the bound that sets it, and what an
//!   inspection shows of a node that gave no reading.
//! - **Depends on.** The held memory report, node incarnations and timestamps.
//! - **Must not know.** Where a figure is read, how a reading travels between nodes, or what a
//!   placement does with the room.
//!
//! A reading is an observation, never a claim: it belongs to the run that took it and to the
//! moment it was taken, and no record keeps it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{fmt, num::NonZeroU64};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize, Serializer};

use crate::{ByteSize, ClusterNodeIncarnation, HeldMemoryReport, Timestamp};

/// Why a reading has no value for one figure.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum UnmeasuredReason {
    /// The operating system serves no such figure to this process.
    NotReported,
    /// The operating system has the figure and refused to read it out.
    Unreadable,
    /// The operating system answered in a form this build does not read.
    NotUnderstood,
    /// The node did not get to read it: the work that reads it did not run.
    NotTaken,
}

impl fmt::Display for UnmeasuredReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::NotReported => "the operating system does not report it",
            Self::Unreadable => "the operating system refused the read",
            Self::NotUnderstood => "the operating system reported it in an unknown form",
            Self::NotTaken => "the node did not run the work that reads it",
        })
    }
}

/// A figure as it was read, or why there is none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum Measured<T> {
    Value(T),
    Unmeasured(UnmeasuredReason),
}

impl<T> Measured<T> {
    /// The figure, when it was read.
    pub fn value(&self) -> Option<&T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Unmeasured(_) => None,
        }
    }

    /// Why the figure is missing, when it is.
    pub fn missing(&self) -> Option<UnmeasuredReason> {
        match self {
            Self::Value(_) => None,
            Self::Unmeasured(reason) => Some(*reason),
        }
    }
}

/// Which of the kernel's control-group hierarchies a group belongs to, and so which files its
/// figures come from.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum ControlGroupHierarchy {
    /// The unified hierarchy, version 2 of control groups: `memory.max`, `memory.current` and
    /// `memory.stat`.
    Unified,
    /// The memory controller's own hierarchy, version 1 of control groups:
    /// `memory.limit_in_bytes`, `memory.usage_in_bytes` and `memory.stat`.
    MemoryController,
}

impl fmt::Display for ControlGroupHierarchy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Unified => "cgroup v2",
            Self::MemoryController => "cgroup v1",
        })
    }
}

/// One control group on the path of the node's process, as the process sees it. In a container
/// with a control-group namespace of its own, the container's group is `/`.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ControlGroup {
    pub hierarchy: ControlGroupHierarchy,
    pub path: String,
}

impl fmt::Display for ControlGroup {
    /// The path in quotes, which escape whatever would break the line.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}", self.path)
    }
}

/// The memory figures of one control group, each read at that group, so that its usage stands
/// beside the limit it counts against.
///
/// A group that sets no limit has no such figures: it bounds nothing.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ControlGroupMemory {
    pub group: ControlGroup,
    pub limit_bytes: Measured<u64>,
    /// What the kernel counts against the limit: the memory of the group's processes, and every
    /// file page they read or wrote that is still in memory.
    pub used_bytes: Measured<u64>,
    /// How much of the usage is file cache: pages of files on disk, which the kernel gives back to
    /// a process that needs the memory. Files that live in memory alone are no part of it.
    pub file_cache_bytes: Measured<u64>,
}

impl ControlGroupMemory {
    /// The room under the limit: what the group's usage leaves of it, with the file cache counted
    /// as room. A cache of unknown size counts as used. None while the limit or the usage is
    /// unknown.
    pub fn room_bytes(&self) -> Option<u64> {
        let limit = self.limit_bytes.value()?;
        let used = self.used_bytes.value()?;
        let cache = self.file_cache_bytes.value().copied().unwrap_or(0);
        let used_beside_the_cache = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "the kernel's counters move between two reads, so the file cache can exceed the usage \
             read before it, and then nothing beside the cache is in use",
            used.saturating_sub(cache)
        );
        Some(nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a group can stand above a limit that was just lowered, which leaves no room",
            limit.saturating_sub(used_beside_the_cache)
        ))
    }
}

impl Serialize for ControlGroupMemory {
    /// The figures, and the room they leave.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Projection<'group> {
            group: &'group ControlGroup,
            limit_bytes: Measured<u64>,
            used_bytes: Measured<u64>,
            file_cache_bytes: Measured<u64>,
            room_bytes: Option<u64>,
        }
        Projection {
            group: &self.group,
            limit_bytes: self.limit_bytes,
            used_bytes: self.used_bytes,
            file_cache_bytes: self.file_cache_bytes,
            room_bytes: self.room_bytes(),
        }
        .serialize(serializer)
    }
}

/// What bounds the room for more memory on a node.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MemoryRoomBound {
    /// Data, the limit on what the node's graphs hold.
    Data,
    /// The RAM the operating system reports as available on the whole server.
    AvailableRam,
    /// The memory limit of a control group.
    ControlGroup(ControlGroup),
}

impl fmt::Display for MemoryRoomBound {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Data => formatter.write_str("data"),
            Self::AvailableRam => formatter.write_str("available RAM"),
            Self::ControlGroup(group) => write!(formatter, "control group {group}"),
        }
    }
}

/// A figure the room depends on.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MemoryFigure {
    AvailableRam,
    /// Which control groups limit the node's memory.
    ControlGroups,
    ControlGroupLimit(ControlGroup),
    ControlGroupUsage(ControlGroup),
    ControlGroupFileCache(ControlGroup),
}

impl fmt::Display for MemoryFigure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AvailableRam => formatter.write_str("available RAM"),
            Self::ControlGroups => formatter.write_str("control-group limits"),
            Self::ControlGroupLimit(group) => write!(formatter, "limit of control group {group}"),
            Self::ControlGroupUsage(group) => write!(formatter, "usage of control group {group}"),
            Self::ControlGroupFileCache(group) => {
                write!(formatter, "file cache of control group {group}")
            }
        }
    }
}

/// A figure the reading has no value for, and why.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct MissingMemoryFigure {
    pub figure: MemoryFigure,
    pub reason: UnmeasuredReason,
}

/// The room a reading leaves for more memory.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct MemoryRoom {
    /// The smallest room any known bound leaves.
    pub bytes: u64,
    /// The bound that leaves it. The first of Data, available RAM and the control groups when
    /// several leave the same.
    pub bound: MemoryRoomBound,
    /// What the reading could not take into account. Each of these figures may bound the room more
    /// tightly than `bound` does, except a control group's file cache, which only adds to it.
    pub missing: Vec<MissingMemoryFigure>,
}

impl MemoryRoom {
    /// Whether every bound of the node's memory was read.
    pub fn is_complete(&self) -> bool {
        self.missing.is_empty()
    }
}

impl fmt::Display for MemoryRoom {
    /// The room for a person who compares it with a plan, rounded down when it is long, and what
    /// limits it. A room some figure is missing for is called incomplete.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} limited by {}",
            ByteSize(self.bytes).rounded_down(),
            self.bound
        )?;
        if !self.is_complete() {
            formatter.write_str(" (incomplete)")?;
        }
        Ok(())
    }
}

/// The figures one run of a node read when it was asked.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct NodeMemoryReading {
    /// The run that took the reading.
    pub incarnation: ClusterNodeIncarnation,
    /// When the run began to read, as its clock read: every figure is at least as new.
    pub observed_at: Timestamp,
    /// What the node's graphs held, as the node counts it.
    pub held: HeldMemoryReport,
    /// Data: how much the node's graphs may hold, without the extras kept for work that is
    /// finishing.
    pub data_limit_bytes: NonZeroU64,
    /// The RAM the operating system estimates it can give to processes without swapping:
    /// `MemAvailable` on Linux.
    pub available_ram_bytes: Measured<u64>,
    /// Each control group on the path of the node's process that limits its memory, or whose limit
    /// was not read, from the innermost out.
    pub control_groups: Measured<Vec<ControlGroupMemory>>,
}

impl NodeMemoryReading {
    /// What the node's graphs may still take of Data. The extras never count: they are there for
    /// work that is finishing, which can hold more than Data.
    pub fn data_room_bytes(&self) -> u64 {
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "work that is finishing can take the total above Data, which leaves no room there",
            self.data_limit_bytes
                .get()
                .saturating_sub(self.held.total_bytes)
        )
    }

    /// The smallest room that a known bound leaves, which bound that is, and every figure that is
    /// missing from the comparison.
    pub fn room(&self) -> MemoryRoom {
        let mut room = MemoryRoom {
            bytes: self.data_room_bytes(),
            bound: MemoryRoomBound::Data,
            missing: Vec::new(),
        };
        match self.available_ram_bytes {
            Measured::Value(bytes) => {
                if bytes < room.bytes {
                    room.bytes = bytes;
                    room.bound = MemoryRoomBound::AvailableRam;
                }
            }
            Measured::Unmeasured(reason) => room.missing.push(MissingMemoryFigure {
                figure: MemoryFigure::AvailableRam,
                reason,
            }),
        }
        let groups = match &self.control_groups {
            Measured::Value(groups) => groups,
            Measured::Unmeasured(reason) => {
                room.missing.push(MissingMemoryFigure {
                    figure: MemoryFigure::ControlGroups,
                    reason: *reason,
                });
                return room;
            }
        };
        for memory in groups {
            if let Some(bytes) = memory.room_bytes()
                && bytes < room.bytes
            {
                room.bytes = bytes;
                room.bound = MemoryRoomBound::ControlGroup(memory.group.clone());
            }
            room.missing.extend(memory.missing_figures());
        }
        room
    }

    /// The control group whose limit leaves the least room, among those whose room is known. The
    /// innermost when several leave the same.
    pub fn tightest_control_group(&self) -> Option<&ControlGroupMemory> {
        let mut tightest: Option<(&ControlGroupMemory, u64)> = None;
        for memory in self.control_groups.value()? {
            let Some(bytes) = memory.room_bytes() else {
                continue;
            };
            match tightest {
                Some((_, smallest)) if smallest <= bytes => {}
                _ => tightest = Some((memory, bytes)),
            }
        }
        tightest.map(|(memory, _)| memory)
    }
}

impl ControlGroupMemory {
    /// The group's figures that were not read.
    fn missing_figures(&self) -> Vec<MissingMemoryFigure> {
        let mut missing = Vec::new();
        if let Some(reason) = self.limit_bytes.missing() {
            missing.push(MissingMemoryFigure {
                figure: MemoryFigure::ControlGroupLimit(self.group.clone()),
                reason,
            });
        }
        if let Some(reason) = self.used_bytes.missing() {
            missing.push(MissingMemoryFigure {
                figure: MemoryFigure::ControlGroupUsage(self.group.clone()),
                reason,
            });
        }
        if let Some(reason) = self.file_cache_bytes.missing() {
            missing.push(MissingMemoryFigure {
                figure: MemoryFigure::ControlGroupFileCache(self.group.clone()),
                reason,
            });
        }
        missing
    }
}

impl Serialize for NodeMemoryReading {
    /// The figures, and the room they leave with the bound that sets it, which a reader need not
    /// work out again.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Data {
            limit_bytes: NonZeroU64,
            room_bytes: u64,
        }
        #[derive(Serialize)]
        struct Projection<'reading> {
            incarnation: ClusterNodeIncarnation,
            observed_at: String,
            room: MemoryRoom,
            data: Data,
            held: &'reading HeldMemoryReport,
            available_ram_bytes: Measured<u64>,
            control_groups: &'reading Measured<Vec<ControlGroupMemory>>,
        }
        Projection {
            incarnation: self.incarnation,
            observed_at: self.observed_at.to_rfc3339(),
            room: self.room(),
            data: Data {
                limit_bytes: self.data_limit_bytes,
                room_bytes: self.data_room_bytes(),
            },
            held: &self.held,
            available_ram_bytes: self.available_ram_bytes,
            control_groups: &self.control_groups,
        }
        .serialize(serializer)
    }
}

/// What an inspection shows of a live node's memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum InspectedNodeMemory {
    /// What the node's current run read when the node that answered asked it.
    Reported(NodeMemoryReading),
    /// The node that answered has no reading of the node's current run: the node left, joined or
    /// restarted while the nodes were asked, or its answer failed.
    Unavailable {
        /// Why, as the node that answered describes it.
        reason: String,
    },
}

impl InspectedNodeMemory {
    /// `reading` as the memory of a node whose current run is `current`. A reading that another run
    /// took says nothing about this one, so it is not shown.
    pub fn of_run(reading: NodeMemoryReading, current: ClusterNodeIncarnation) -> Self {
        if reading.incarnation == current {
            return Self::Reported(reading);
        }
        Self::Unavailable {
            reason: format!(
                "incarnation {} of the node took the reading, and the node that answered knows \
                 incarnation {current} as the current one",
                reading.incarnation
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_arbitrary::{Arbitrary, Domain, Entropy};

    use super::*;
    use crate::{HeldMemoryHolder, HeldMemoryLine};

    const GIB: u64 = 1 << 30;

    /// A reading with nothing held, 8 GiB of Data, 40 GiB of available RAM and no control-group
    /// limit.
    fn reading() -> NodeMemoryReading {
        NodeMemoryReading {
            incarnation: ClusterNodeIncarnation::new(5),
            observed_at: Timestamp::from_unix_nanos(1_798_394_938_000_000_000),
            held: HeldMemoryReport {
                total_bytes: 0,
                lines: Vec::new(),
            },
            data_limit_bytes: NonZeroU64::new(8 * GIB).expect("positive"),
            available_ram_bytes: Measured::Value(40 * GIB),
            control_groups: Measured::Value(Vec::new()),
        }
    }

    fn group(path: &str) -> ControlGroup {
        ControlGroup {
            hierarchy: ControlGroupHierarchy::Unified,
            path: path.to_string(),
        }
    }

    fn limited(path: &str, limit: u64, used: u64, cache: u64) -> ControlGroupMemory {
        ControlGroupMemory {
            group: group(path),
            limit_bytes: Measured::Value(limit),
            used_bytes: Measured::Value(used),
            file_cache_bytes: Measured::Value(cache),
        }
    }

    #[test]
    fn what_is_left_of_data_is_the_room_while_nothing_is_tighter() {
        let mut reading = reading();
        reading.held.total_bytes = 3 * GIB;
        assert_eq!(
            reading.room(),
            MemoryRoom {
                bytes: 5 * GIB,
                bound: MemoryRoomBound::Data,
                missing: Vec::new(),
            }
        );
        assert!(reading.room().is_complete());
        reading.held.total_bytes = 9 * GIB;
        assert_eq!(
            reading.room().bytes,
            0,
            "work that is finishing can hold more than Data, and leaves no room"
        );
    }

    #[test]
    fn available_ram_below_what_is_left_of_data_is_the_room() {
        let mut reading = reading();
        reading.available_ram_bytes = Measured::Value(2 * GIB);
        assert_eq!(
            reading.room(),
            MemoryRoom {
                bytes: 2 * GIB,
                bound: MemoryRoomBound::AvailableRam,
                missing: Vec::new(),
            }
        );
    }

    #[test]
    fn the_tightest_control_group_is_the_room_at_whatever_level_it_is() {
        let mut reading = reading();
        reading.control_groups = Measured::Value(vec![
            limited("/pod/server", 6 * GIB, GIB, 0),
            limited("/pod", 7 * GIB, 6 * GIB, 0),
            limited("/", 32 * GIB, 20 * GIB, 0),
        ]);
        assert_eq!(
            reading.room(),
            MemoryRoom {
                bytes: GIB,
                bound: MemoryRoomBound::ControlGroup(group("/pod")),
                missing: Vec::new(),
            }
        );
        assert_eq!(
            reading
                .tightest_control_group()
                .map(|memory| memory.group.path.as_str()),
            Some("/pod")
        );
    }

    #[test]
    fn file_cache_is_room_and_other_usage_is_not() {
        let own_memory = limited("/", 100, 60, 0);
        assert_eq!(own_memory.room_bytes(), Some(40));
        let mostly_cache = limited("/", 100, 99, 95);
        assert_eq!(mostly_cache.room_bytes(), Some(96));
        let cache_read_later = limited("/", 100, 50, 60);
        assert_eq!(
            cache_read_later.room_bytes(),
            Some(100),
            "a cache that grew past the usage read before it leaves the whole limit, never more"
        );
        let above_a_lowered_limit = limited("/", 100, 160, 20);
        assert_eq!(above_a_lowered_limit.room_bytes(), Some(0));
    }

    #[test]
    fn a_missing_figure_is_named_and_the_known_bounds_still_give_the_room() {
        let mut reading = reading();
        reading.available_ram_bytes = Measured::Unmeasured(UnmeasuredReason::NotReported);
        reading.control_groups = Measured::Unmeasured(UnmeasuredReason::NotTaken);
        let room = reading.room();
        assert_eq!(room.bytes, 8 * GIB);
        assert_eq!(room.bound, MemoryRoomBound::Data);
        assert!(!room.is_complete());
        assert_eq!(
            room.missing,
            [
                MissingMemoryFigure {
                    figure: MemoryFigure::AvailableRam,
                    reason: UnmeasuredReason::NotReported,
                },
                MissingMemoryFigure {
                    figure: MemoryFigure::ControlGroups,
                    reason: UnmeasuredReason::NotTaken,
                },
            ]
        );
        assert_eq!(reading.tightest_control_group(), None);
    }

    #[test]
    fn a_group_missing_its_limit_or_usage_bounds_nothing_and_a_missing_cache_counts_as_used() {
        let mut reading = reading();
        let mut without_limit = limited("/a/b/c", GIB, GIB, 0);
        without_limit.limit_bytes = Measured::Unmeasured(UnmeasuredReason::Unreadable);
        let mut without_usage = limited("/a/b", GIB, GIB, 0);
        without_usage.used_bytes = Measured::Unmeasured(UnmeasuredReason::NotReported);
        let mut without_cache = limited("/a", 4 * GIB, 3 * GIB, 0);
        without_cache.file_cache_bytes = Measured::Unmeasured(UnmeasuredReason::NotUnderstood);
        assert_eq!(without_limit.room_bytes(), None);
        assert_eq!(without_usage.room_bytes(), None);
        assert_eq!(without_cache.room_bytes(), Some(GIB));
        reading.control_groups = Measured::Value(vec![without_limit, without_usage, without_cache]);
        assert_eq!(
            reading.room(),
            MemoryRoom {
                bytes: GIB,
                bound: MemoryRoomBound::ControlGroup(group("/a")),
                missing: vec![
                    MissingMemoryFigure {
                        figure: MemoryFigure::ControlGroupLimit(group("/a/b/c")),
                        reason: UnmeasuredReason::Unreadable,
                    },
                    MissingMemoryFigure {
                        figure: MemoryFigure::ControlGroupUsage(group("/a/b")),
                        reason: UnmeasuredReason::NotReported,
                    },
                    MissingMemoryFigure {
                        figure: MemoryFigure::ControlGroupFileCache(group("/a")),
                        reason: UnmeasuredReason::NotUnderstood,
                    },
                ],
            }
        );
    }

    /// The byte counts of one generated reading.
    struct GeneratedFigures<'entropy, 'bytes> {
        entropy: &'entropy mut Entropy<'bytes>,
        /// Whether the counts come from a handful of values, so that bounds often leave the same,
        /// or from the whole width, so that they reach every clamp.
        few_values: bool,
        /// How many figures were left out.
        missing: usize,
    }

    impl GeneratedFigures<'_, '_> {
        fn count(&mut self) -> u64 {
            if self.few_values {
                self.entropy.up_to(3)
            } else {
                self.entropy.any_u64()
            }
        }

        fn measured(&mut self) -> Measured<u64> {
            if self.entropy.up_to(3) > 0 {
                return Measured::Value(self.count());
            }
            self.missing += 1;
            Measured::Unmeasured(UnmeasuredReason::Unreadable)
        }
    }

    /// What `used`, less the cache in it, leaves of `limit`, in arithmetic that never clamps.
    fn reference_room(limit: u64, used: u64, cache: u64) -> i128 {
        let own = (i128::from(used) - i128::from(cache)).max(0);
        (i128::from(limit) - own).max(0)
    }

    #[test]
    fn bolero_the_room_is_the_smallest_known_bound_at_full_width() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let entropy = arbitrary.entropy();
                let few_values = entropy.flag();
                let group_count = entropy.count(4);
                let mut figures = GeneratedFigures {
                    entropy,
                    few_values,
                    missing: 0,
                };
                let mut reading = reading();
                reading.held.total_bytes = figures.count();
                reading.data_limit_bytes =
                    NonZeroU64::new(figures.count()).unwrap_or(NonZeroU64::MIN);
                reading.available_ram_bytes = figures.measured();
                let mut groups = Vec::new();
                for level in 0..group_count {
                    groups.push(ControlGroupMemory {
                        group: group(&format!("/level-{level}")),
                        limit_bytes: figures.measured(),
                        used_bytes: figures.measured(),
                        file_cache_bytes: figures.measured(),
                    });
                }

                // In the order a tie names them: the first smallest one is the bound.
                let mut bounds = vec![(
                    reference_room(reading.data_limit_bytes.get(), reading.held.total_bytes, 0),
                    MemoryRoomBound::Data,
                )];
                if let Measured::Value(available) = reading.available_ram_bytes {
                    bounds.push((i128::from(available), MemoryRoomBound::AvailableRam));
                }
                for memory in &groups {
                    if let (Measured::Value(limit), Measured::Value(used)) =
                        (memory.limit_bytes, memory.used_bytes)
                    {
                        let cache = memory.file_cache_bytes.value().copied().unwrap_or(0);
                        bounds.push((
                            reference_room(limit, used, cache),
                            MemoryRoomBound::ControlGroup(memory.group.clone()),
                        ));
                    }
                }
                reading.control_groups = Measured::Value(groups);

                let (smallest, bound) = bounds
                    .into_iter()
                    .min_by_key(|(room, _)| *room)
                    .expect("Data always bounds the room");
                let room = reading.room();
                assert_eq!(i128::from(room.bytes), smallest, "{reading:?}");
                assert_eq!(room.bound, bound, "{reading:?}");
                assert_eq!(room.missing.len(), figures.missing, "{reading:?}");
                assert_eq!(room.is_complete(), figures.missing == 0);
            });
    }

    #[test]
    fn equal_bounds_name_the_first_of_data_ram_and_the_innermost_group() {
        let mut reading = reading();
        reading.available_ram_bytes = Measured::Value(8 * GIB);
        reading.control_groups = Measured::Value(vec![
            limited("/inner", 8 * GIB, 0, 0),
            limited("/", 8 * GIB, 0, 0),
        ]);
        assert_eq!(reading.room().bound, MemoryRoomBound::Data);
        reading.data_limit_bytes = NonZeroU64::new(9 * GIB).expect("positive");
        assert_eq!(reading.room().bound, MemoryRoomBound::AvailableRam);
        reading.available_ram_bytes = Measured::Value(9 * GIB);
        assert_eq!(
            reading.room().bound,
            MemoryRoomBound::ControlGroup(group("/inner"))
        );
    }

    #[test]
    fn only_the_run_that_took_a_reading_is_shown_with_it() {
        let reading = reading();
        assert_eq!(
            InspectedNodeMemory::of_run(reading.clone(), ClusterNodeIncarnation::new(5)),
            InspectedNodeMemory::Reported(reading.clone())
        );
        for other in [4, 6] {
            assert_eq!(
                InspectedNodeMemory::of_run(reading.clone(), ClusterNodeIncarnation::new(other)),
                InspectedNodeMemory::Unavailable {
                    reason: format!(
                        "incarnation 5 of the node took the reading, and the node that answered \
                         knows incarnation {other} as the current one"
                    ),
                }
            );
        }
    }

    #[test]
    fn the_json_rendering_spells_out_the_room_its_bound_and_the_missing_figures() {
        let mut reading = reading();
        reading.held = HeldMemoryReport {
            total_bytes: GIB,
            lines: vec![HeldMemoryLine {
                holder: HeldMemoryHolder::State,
                bytes: GIB,
            }],
        };
        reading.available_ram_bytes = Measured::Unmeasured(UnmeasuredReason::NotReported);
        reading.control_groups = Measured::Value(vec![limited("/server", 2 * GIB, 2 * GIB, GIB)]);
        assert_eq!(
            serde_json::to_value(&reading).expect("a reading serializes"),
            serde_json::json!({
                "incarnation": 5,
                "observed_at": "2026-12-27T18:08:58Z",
                "room": {
                    "bytes": GIB,
                    "bound": {"ControlGroup": {"hierarchy": "Unified", "path": "/server"}},
                    "missing": [{"figure": "AvailableRam", "reason": "NotReported"}],
                },
                "data": {"limit_bytes": 8 * GIB, "room_bytes": 7 * GIB},
                "held": {
                    "total_bytes": GIB,
                    "lines": [{"holder": "State", "bytes": GIB}],
                },
                "available_ram_bytes": {"Unmeasured": "NotReported"},
                "control_groups": {"Value": [{
                    "group": {"hierarchy": "Unified", "path": "/server"},
                    "limit_bytes": {"Value": 2 * GIB},
                    "used_bytes": {"Value": 2 * GIB},
                    "file_cache_bytes": {"Value": GIB},
                    "room_bytes": GIB,
                }]},
            })
        );
    }

    #[test]
    fn a_control_group_renders_on_one_line_whatever_its_name_holds() {
        assert_eq!(group("/orders/server").to_string(), "\"/orders/server\"");
        assert_eq!(group("/a\tb\"c").to_string(), "\"/a\\tb\\\"c\"");
        assert_eq!(
            MemoryRoomBound::ControlGroup(group("/")).to_string(),
            "control group \"/\""
        );
        assert_eq!(
            MemoryFigure::ControlGroupUsage(group("/")).to_string(),
            "usage of control group \"/\""
        );
    }
}
