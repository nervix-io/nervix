//! The physical memories of one server: its RAM and the memory its GPUs have of their own.
//!
//! Layer: vocabulary.
//! - **Owns.** The classes of physical memory, the name that tells one memory of a server from
//!   another, and which memories a server's detected hardware has.
//! - **Depends on.** The identifiers of GPUs and their partitions, and the detected inventory.
//! - **Must not know.** How the hardware is detected, how much of a memory is free, or what an
//!   execution provider can run on a device.
//!
//! A name says which memory it is and nothing about the way a process reaches it. A device index,
//! a model name and a place in a list all change between processes, containers and restarts, so
//! none is part of a name. Every view of one card therefore gives its memory one name, and a
//! server lists that memory once.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{collections::BTreeSet, fmt, num::NonZeroU64};

use indexmap::{IndexMap, map::Entry};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Serialize, Serializer};

use crate::{Detected, GpuDevice, GpuInventory, GpuMemory, GpuPartition, GpuPartitions, GpuUuid};

/// A kind of physical memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PhysicalMemoryClass {
    /// The server's RAM.
    Host,
    /// The memory a GPU has of its own.
    Gpu,
}

impl PhysicalMemoryClass {
    /// The name a rendering and a metric label give the class.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Gpu => "gpu",
        }
    }
}

impl fmt::Display for PhysicalMemoryClass {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Names one physical memory of a server. Two names are equal exactly when they mean the same
/// memory of that server.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum PhysicalMemoryId {
    /// The server's RAM, which a GPU without memory of its own uses too.
    HostRam,
    /// The memory of a GPU that is not divided into partitions.
    Gpu(GpuUuid),
    /// The memory the hardware gives one GPU instance of a partitioned GPU. Every partition of
    /// that instance uses it.
    GpuInstance { gpu: GpuUuid, instance: u32 },
}

impl PhysicalMemoryId {
    pub const fn class(self) -> PhysicalMemoryClass {
        match self {
            Self::HostRam => PhysicalMemoryClass::Host,
            Self::Gpu(_) | Self::GpuInstance { .. } => PhysicalMemoryClass::Gpu,
        }
    }
}

impl fmt::Display for PhysicalMemoryId {
    /// `host`, `GPU-<uuid>` or `GPU-<uuid>/gi<instance>`.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HostRam => formatter.write_str("host"),
            Self::Gpu(gpu) => gpu.fmt(formatter),
            Self::GpuInstance { gpu, instance } => write!(formatter, "{gpu}/gi{instance}"),
        }
    }
}

impl Serialize for PhysicalMemoryId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

/// One physical memory of a server and how large it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysicalMemory {
    pub id: PhysicalMemoryId,
    /// Absent when neither the operating system nor the driver reported it.
    pub total_bytes: Option<NonZeroU64>,
}

impl PhysicalMemory {
    /// The memories of a server whose operating system reports `host_ram` bytes of RAM and whose
    /// driver reports `gpus`: the RAM first, then each GPU's own in device order.
    ///
    /// Each is listed once, however many devices or partitions use it. A GPU that uses the
    /// server's RAM adds none, and neither does one whose identifier was not detected, because
    /// nothing tells its memory from another card's.
    pub fn of_server(host_ram: Option<NonZeroU64>, gpus: &GpuInventory) -> Vec<Self> {
        let mut memories = vec![Self {
            id: PhysicalMemoryId::HostRam,
            total_bytes: host_ram,
        }];
        let mut listed = BTreeSet::from([PhysicalMemoryId::HostRam]);
        for device in gpus.devices() {
            for memory in device.own_memories() {
                if listed.insert(memory.id) {
                    memories.push(memory);
                }
            }
        }
        memories
    }
}

impl Serialize for PhysicalMemory {
    /// The memory with its class, which its name already implies, spelled out for a reader.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Projection {
            id: PhysicalMemoryId,
            class: &'static str,
            total_bytes: Option<NonZeroU64>,
        }
        Projection {
            id: self.id,
            class: self.id.class().as_str(),
            total_bytes: self.total_bytes,
        }
        .serialize(serializer)
    }
}

impl GpuDevice {
    /// The memories this GPU has of its own that something can run in: one for a whole GPU, one for
    /// each partition of a divided GPU, which partitions of one GPU instance repeat, and none that
    /// has no name.
    fn own_memories(&self) -> Vec<PhysicalMemory> {
        let Detected::Value(gpu) = self.uuid else {
            return Vec::new();
        };
        match &self.memory {
            GpuMemory::Dedicated { bytes } => vec![PhysicalMemory {
                id: PhysicalMemoryId::Gpu(gpu),
                total_bytes: bytes.value().copied(),
            }],
            GpuMemory::Partitioned { partitions, .. } => {
                let Detected::Value(partitions) = partitions else {
                    return Vec::new();
                };
                let mut memories = Vec::new();
                for instance in partitions.instance_memories(gpu) {
                    memories.push(PhysicalMemory {
                        id: instance.id,
                        total_bytes: instance.total_bytes.value().copied(),
                    });
                }
                memories
            }
            GpuMemory::HostRam => Vec::new(),
        }
    }
}

/// The memory of one GPU instance, and the partitions that share it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GpuInstanceMemory<'partitions> {
    pub id: PhysicalMemoryId,
    pub total_bytes: Detected<NonZeroU64>,
    pub partitions: Vec<&'partitions GpuPartition>,
}

impl GpuPartition {
    /// The memory this partition of `gpu` uses, once the driver reported its GPU instance.
    pub fn memory_id(&self, gpu: GpuUuid) -> Option<PhysicalMemoryId> {
        match self.instance {
            Detected::Value(instance) => Some(PhysicalMemoryId::GpuInstance { gpu, instance }),
            Detected::Undetected(_) => None,
        }
    }
}

impl GpuPartitions {
    /// The memories the partitions of `gpu` use, each once, in the order of the first partition
    /// that uses it. A partition whose GPU instance is unknown is in none of them.
    pub fn instance_memories(&self, gpu: GpuUuid) -> Vec<GpuInstanceMemory<'_>> {
        let mut memories = IndexMap::<PhysicalMemoryId, GpuInstanceMemory<'_>>::new();
        for partition in self.as_slice() {
            let Some(id) = partition.memory_id(gpu) else {
                continue;
            };
            match memories.entry(id) {
                Entry::Vacant(entry) => {
                    entry.insert(GpuInstanceMemory {
                        id,
                        total_bytes: partition.memory_bytes.clone(),
                        partitions: vec![partition],
                    });
                }
                Entry::Occupied(mut entry) => {
                    let memory = entry.get_mut();
                    // The driver is asked once for each partition and can refuse one question
                    // about a memory it describes for another.
                    if memory.total_bytes.value().is_none() {
                        memory.total_bytes = partition.memory_bytes.clone();
                    }
                    memory.partitions.push(partition);
                }
            }
        }
        memories.into_values().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{GpuDevices, GpuPartitionUuid, GpuPartitions, PropertyText, UndetectedReason};

    const GIB: u64 = 1 << 30;

    fn bytes(gibibytes: u64) -> NonZeroU64 {
        NonZeroU64::new(gibibytes * GIB).expect("positive")
    }

    fn gpu(last: u8) -> GpuUuid {
        let mut bytes = [0x5d; 16];
        bytes[15] = last;
        GpuUuid::from_bytes(bytes).expect("not the nil UUID")
    }

    fn device(uuid: Detected<GpuUuid>, memory: GpuMemory) -> GpuDevice {
        GpuDevice {
            model: Detected::Value(PropertyText::new("NVIDIA RTX 4090").expect("short text")),
            uuid,
            memory,
        }
    }

    fn card(last: u8, gibibytes: u64) -> GpuDevice {
        device(
            Detected::Value(gpu(last)),
            GpuMemory::Dedicated {
                bytes: Detected::Value(bytes(gibibytes)),
            },
        )
    }

    fn partition(last: u8, instance: Detected<u32>, gibibytes: u64) -> GpuPartition {
        let mut uuid = [0x1b; 16];
        uuid[15] = last;
        GpuPartition {
            uuid: Detected::Value(GpuPartitionUuid::from_bytes(uuid).expect("not the nil UUID")),
            instance,
            memory_bytes: Detected::Value(bytes(gibibytes)),
        }
    }

    fn inventory(devices: Vec<GpuDevice>) -> GpuInventory {
        GpuInventory::Devices {
            devices: GpuDevices::try_from(devices).expect("a bounded, nonempty list"),
            driver: Detected::Undetected(UndetectedReason::QueryFailed),
        }
    }

    fn names(memories: &[PhysicalMemory]) -> Vec<String> {
        memories
            .iter()
            .map(|memory| memory.id.to_string())
            .collect()
    }

    #[test]
    fn a_server_without_a_card_has_its_ram_alone() {
        for gpus in [
            GpuInventory::NoDevice,
            GpuInventory::Undetected(UndetectedReason::LibraryUnavailable),
        ] {
            assert_eq!(
                PhysicalMemory::of_server(Some(bytes(64)), &gpus),
                [PhysicalMemory {
                    id: PhysicalMemoryId::HostRam,
                    total_bytes: Some(bytes(64)),
                }]
            );
        }
        assert_eq!(
            PhysicalMemory::of_server(None, &GpuInventory::NoDevice),
            [PhysicalMemory {
                id: PhysicalMemoryId::HostRam,
                total_bytes: None,
            }],
            "RAM keeps its name when nothing reports its size"
        );
    }

    #[test]
    fn two_cards_of_one_model_are_two_memories_in_whatever_order_they_are_listed() {
        let listed =
            PhysicalMemory::of_server(Some(bytes(64)), &inventory(vec![card(1, 24), card(2, 24)]));
        assert_eq!(listed.len(), 3);
        assert_eq!(
            listed[1],
            PhysicalMemory {
                id: PhysicalMemoryId::Gpu(gpu(1)),
                total_bytes: Some(bytes(24)),
            }
        );
        let reordered =
            PhysicalMemory::of_server(Some(bytes(64)), &inventory(vec![card(2, 24), card(1, 24)]));
        assert_ne!(listed, reordered, "device order is kept");
        assert_eq!(
            listed
                .iter()
                .map(|memory| memory.id)
                .collect::<BTreeSet<_>>(),
            reordered
                .iter()
                .map(|memory| memory.id)
                .collect::<BTreeSet<_>>(),
            "and names nothing"
        );
        let one_exposed = PhysicalMemory::of_server(Some(bytes(64)), &inventory(vec![card(2, 24)]));
        assert_eq!(
            one_exposed[1].id,
            PhysicalMemoryId::Gpu(gpu(2)),
            "a container that exposes the second card alone gives it the name it has elsewhere"
        );
    }

    #[test]
    fn two_views_of_one_card_are_one_memory() {
        let by_nvml = GpuUuid::parse("GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77")
            .expect("the text NVML writes");
        let by_cuda = GpuUuid::from_bytes([
            0x5d, 0x5b, 0xa0, 0xd6, 0xd3, 0x3d, 0x2b, 0x2c, 0x52, 0x4d, 0x9e, 0x3d, 0x8d, 0x2b,
            0x8a, 0x77,
        ])
        .expect("the bytes CUDA gives for the same card");
        let view = |uuid| {
            device(
                Detected::Value(uuid),
                GpuMemory::Dedicated {
                    bytes: Detected::Value(bytes(24)),
                },
            )
        };
        let memories = PhysicalMemory::of_server(
            Some(bytes(64)),
            &inventory(vec![view(by_nvml), view(by_cuda)]),
        );
        assert_eq!(
            names(&memories),
            ["host", "GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77"]
        );
    }

    #[test]
    fn a_chip_that_uses_the_servers_ram_adds_no_memory() {
        let memories = PhysicalMemory::of_server(
            Some(bytes(128)),
            &inventory(vec![device(Detected::Value(gpu(1)), GpuMemory::HostRam)]),
        );
        assert_eq!(
            memories,
            [PhysicalMemory {
                id: PhysicalMemoryId::HostRam,
                total_bytes: Some(bytes(128)),
            }]
        );
    }

    #[test]
    fn partitions_of_one_gpu_instance_share_its_memory_and_the_whole_card_is_no_target() {
        let divided = device(
            Detected::Value(gpu(1)),
            GpuMemory::Partitioned {
                bytes: Detected::Value(bytes(40)),
                partitions: Detected::Value(
                    GpuPartitions::try_from(vec![
                        partition(1, Detected::Value(3), 20),
                        partition(2, Detected::Value(3), 20),
                        partition(3, Detected::Value(5), 5),
                        partition(4, Detected::Undetected(UndetectedReason::QueryFailed), 5),
                    ])
                    .expect("within the bound"),
                ),
            },
        );
        let memories =
            PhysicalMemory::of_server(Some(bytes(64)), &inventory(vec![divided, card(2, 24)]));
        assert_eq!(
            memories[1..],
            [
                PhysicalMemory {
                    id: PhysicalMemoryId::GpuInstance {
                        gpu: gpu(1),
                        instance: 3,
                    },
                    total_bytes: Some(bytes(20)),
                },
                PhysicalMemory {
                    id: PhysicalMemoryId::GpuInstance {
                        gpu: gpu(1),
                        instance: 5,
                    },
                    total_bytes: Some(bytes(5)),
                },
                PhysicalMemory {
                    id: PhysicalMemoryId::Gpu(gpu(2)),
                    total_bytes: Some(bytes(24)),
                },
            ]
        );
        assert!(memories[1].id.to_string().ends_with("/gi3"));
    }

    #[test]
    fn a_gpu_instance_lists_the_partitions_that_share_it_and_any_size_the_driver_gave() {
        let mut unsized_partition = partition(1, Detected::Value(3), 20);
        unsized_partition.memory_bytes = Detected::Undetected(UndetectedReason::QueryFailed);
        let partitions = GpuPartitions::try_from(vec![
            unsized_partition.clone(),
            partition(2, Detected::Value(5), 5),
            partition(3, Detected::Value(3), 20),
            partition(4, Detected::Undetected(UndetectedReason::QueryFailed), 5),
        ])
        .expect("within the bound");
        let instance = |instance| PhysicalMemoryId::GpuInstance {
            gpu: gpu(1),
            instance,
        };
        assert_eq!(
            partitions.instance_memories(gpu(1)),
            [
                GpuInstanceMemory {
                    id: instance(3),
                    total_bytes: Detected::Value(bytes(20)),
                    partitions: vec![&partitions.as_slice()[0], &partitions.as_slice()[2]],
                },
                GpuInstanceMemory {
                    id: instance(5),
                    total_bytes: Detected::Value(bytes(5)),
                    partitions: vec![&partitions.as_slice()[1]],
                },
            ]
        );
        let alone = GpuPartitions::try_from(vec![unsized_partition]).expect("within the bound");
        assert_eq!(
            alone.instance_memories(gpu(1))[0].total_bytes,
            Detected::Undetected(UndetectedReason::QueryFailed)
        );
    }

    #[test]
    fn a_card_nothing_identifies_has_no_named_memory() {
        let unidentified = device(
            Detected::Undetected(UndetectedReason::QueryFailed),
            GpuMemory::Dedicated {
                bytes: Detected::Value(bytes(24)),
            },
        );
        let undivided = device(
            Detected::Value(gpu(1)),
            GpuMemory::Partitioned {
                bytes: Detected::Value(bytes(40)),
                partitions: Detected::Undetected(UndetectedReason::QueryFailed),
            },
        );
        let memories = PhysicalMemory::of_server(
            Some(bytes(64)),
            &inventory(vec![unidentified.clone(), unidentified, undivided]),
        );
        assert_eq!(names(&memories), ["host"]);
    }

    #[test]
    fn a_memory_renders_its_name_class_and_size() {
        let memories = PhysicalMemory::of_server(
            None,
            &inventory(vec![device(
                Detected::Value(gpu(1)),
                GpuMemory::Dedicated {
                    bytes: Detected::Value(bytes(1)),
                },
            )]),
        );
        assert_eq!(
            serde_json::to_value(&memories).expect("memories serialize"),
            serde_json::json!([
                {"id": "host", "class": "host", "total_bytes": null},
                {
                    "id": "GPU-5d5d5d5d-5d5d-5d5d-5d5d-5d5d5d5d5d01",
                    "class": "gpu",
                    "total_bytes": GIB,
                },
            ])
        );
        assert_eq!(PhysicalMemoryClass::Gpu.to_string(), "gpu");
    }
}
