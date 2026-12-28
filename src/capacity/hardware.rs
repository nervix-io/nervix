//! The CPU model and the GPUs this node detects at startup.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the CPU model through the maintained system-information crate, and the GPU
//!   inventory and driver version through NVML loaded dynamically, each as a typed property with a
//!   reason for every value that was not detected; and concluding from NVML's answers which card a
//!   device is and whose memory it uses.
//! - **Depends on.** The vocabulary's property types, `sysinfo` and `nvml-wrapper`.
//! - **Must not know.** Where a probe runs, how long its caller waits, or what the record is for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroU64;

use nervix_models::{
    Detected, GpuDevice, GpuDevices, GpuIdentifierError, GpuInventory, GpuMemory, GpuPartition,
    GpuPartitionUuid, GpuPartitions, GpuUuid, MAX_PROPERTY_LIST_ITEMS, PropertyText,
    PropertyValueError, UndetectedReason,
};
use nvml_wrapper::{
    Device, Nvml,
    error::{NvmlError, nvml_sym, nvml_try},
};
use nvml_wrapper_sys::bindings::NVML_DEVICE_MIG_ENABLE;
use tracing::debug;

/// The soname every NVIDIA driver installs and the NVIDIA container toolkit mounts; the
/// unversioned name comes only with development packages.
const NVML_LIBRARY: &str = "libnvidia-ml.so.1";

/// The model of this host's first CPU, as the operating system reports it. Every CPU of one host
/// is one model in practice; the first stands for them.
pub fn detect_cpu_model() -> Detected<PropertyText> {
    let mut system = match sysinfo::System::new() {
        Ok(system) => system,
        Err(error) => {
            debug!(%error, "sysinfo could not initialize the CPU probe");
            return Detected::Undetected(UndetectedReason::DetectionFailed);
        }
    };
    system.refresh_cpu_list(sysinfo::CpuRefreshKind::nothing());
    let Some(cpu) = system.cpus().first() else {
        return Detected::Undetected(UndetectedReason::NotReported);
    };
    detected_text(cpu.brand())
}

/// The GPUs NVML reports, in device order, and the driver serving them. Without the NVML library,
/// or with a library whose driver is not running, the node has none; with no device, it names no
/// driver.
pub fn detect_gpus() -> GpuInventory {
    let nvml = match Nvml::builder().lib_path(NVML_LIBRARY.as_ref()).init() {
        Ok(nvml) => nvml,
        Err(error) => {
            let reason = undetected_by(&error);
            debug!(%error, ?reason, "NVML reports no GPU inventory");
            return GpuInventory::Undetected(reason);
        }
    };
    let count = match nvml.device_count() {
        Ok(count) => count,
        Err(error) => {
            debug!(%error, "NVML reports no device count");
            return GpuInventory::Undetected(undetected_by(&error));
        }
    };
    if count == 0 {
        return GpuInventory::NoDevice;
    }
    let listed = match usize::try_from(count) {
        Ok(count) => count <= MAX_PROPERTY_LIST_ITEMS,
        Err(_) => false,
    };
    if !listed {
        return GpuInventory::Undetected(UndetectedReason::ExceedsRecordBound);
    }
    let driver = match nvml.sys_driver_version() {
        Ok(version) => detected_text(&version),
        Err(error) => {
            debug!(%error, "NVML reports no driver version");
            Detected::Undetected(undetected_by(&error))
        }
    };
    let mut devices = Vec::new();
    for index in 0..count {
        devices.push(device(&nvml, index));
    }
    match GpuDevices::try_from(devices) {
        Ok(devices) => GpuInventory::Devices { devices, driver },
        Err(_) => GpuInventory::Undetected(UndetectedReason::ExceedsRecordBound),
    }
}

/// The device NVML lists at `index`: its model, which card it is and whose memory it uses.
fn device(nvml: &Nvml, index: u32) -> GpuDevice {
    match nvml.device_by_index(index) {
        Ok(device) => DeviceAnswers::of(nvml, &device).device(index),
        Err(error) => {
            debug!(%error, index, "NVML refused a listed device");
            let reason = undetected_by(&error);
            GpuDevice {
                model: Detected::Undetected(reason),
                uuid: Detected::Undetected(reason),
                memory: GpuMemory::Dedicated {
                    bytes: Detected::Undetected(reason),
                },
            }
        }
    }
}

/// What NVML answered about one device, before anything is concluded from it.
struct DeviceAnswers {
    name: Result<String, NvmlError>,
    uuid: Result<String, NvmlError>,
    total_memory: Result<u64, NvmlError>,
    division: Division,
}

/// Whether the hardware of a device is divided into partitions.
enum Division {
    Whole,
    /// The partitions that exist, in NVML's order, or why it lists none.
    Partitions(Result<Vec<PartitionAnswers>, NvmlError>),
}

/// What NVML answered about one partition of a device.
struct PartitionAnswers {
    uuid: Result<String, NvmlError>,
    instance: Result<u32, NvmlError>,
    total_memory: Result<u64, NvmlError>,
}

impl DeviceAnswers {
    fn of(nvml: &Nvml, device: &Device<'_>) -> Self {
        Self {
            name: device.name(),
            uuid: device.uuid(),
            total_memory: device.memory_info().map(|memory| memory.total),
            division: Division::of(nvml, device),
        }
    }

    /// The device these answers describe, with a reason for each one that gave no value.
    fn device(self, index: u32) -> GpuDevice {
        let model = match self.name {
            Ok(name) => detected_text(&name),
            Err(error) => {
                debug!(%error, index, "NVML reports no device name");
                Detected::Undetected(undetected_by(&error))
            }
        };
        let uuid = match self.uuid {
            Ok(text) => detected_identifier(GpuUuid::parse(&text)),
            Err(error) => {
                debug!(%error, index, "NVML reports no device identifier");
                Detected::Undetected(undetected_by(&error))
            }
        };
        let memory = match (self.division, self.total_memory) {
            (Division::Partitions(partitions), total_memory) => GpuMemory::Partitioned {
                bytes: detected_bytes(total_memory, index),
                partitions: detected_partitions(partitions, index),
            },
            // NVML documents this answer for a GPU that has no memory of its own and shares the
            // server's. It has no query that says so in words.
            (Division::Whole, Err(NvmlError::NotSupported)) => GpuMemory::HostRam,
            (Division::Whole, total_memory) => GpuMemory::Dedicated {
                bytes: detected_bytes(total_memory, index),
            },
        };
        GpuDevice {
            model,
            uuid,
            memory,
        }
    }
}

impl Division {
    /// Asks NVML whether `device` is divided now. A device or a driver that does not know the
    /// question is whole.
    fn of(nvml: &Nvml, device: &Device<'_>) -> Self {
        match device.mig_mode() {
            Ok(mode) if mode.current == NVML_DEVICE_MIG_ENABLE => {
                Self::Partitions(PartitionAnswers::of_every(nvml, device))
            }
            Ok(_) => Self::Whole,
            Err(error) => {
                debug!(%error, "NVML does not say whether a device is divided");
                Self::Whole
            }
        }
    }
}

impl PartitionAnswers {
    /// The partitions of `device`. NVML numbers the places for them and leaves the empty places
    /// between them without a handle.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(library, reason = "this boundary returns NVML's own refusal")
    )]
    fn of_every(nvml: &Nvml, device: &Device<'_>) -> Result<Vec<Self>, NvmlError> {
        let mut partitions = Vec::new();
        for place in 0..device.mig_device_count()? {
            let partition = match device.mig_device_by_index(place) {
                Ok(partition) => partition,
                // Drivers give either answer for an empty place, as NVIDIA's own go-nvlib knows.
                Err(NvmlError::NotFound | NvmlError::InvalidArg) => continue,
                Err(error) => return Err(error),
            };
            partitions.push(Self {
                uuid: partition.uuid(),
                instance: gpu_instance(nvml, &partition),
                total_memory: partition.memory_info().map(|memory| memory.total),
            });
        }
        Ok(partitions)
    }

    /// The partition these answers describe, with a reason for each one that gave no value.
    fn partition(self, index: u32) -> GpuPartition {
        let uuid = match self.uuid {
            Ok(text) => detected_identifier(GpuPartitionUuid::parse(&text)),
            Err(error) => {
                debug!(%error, index, "NVML reports no partition identifier");
                Detected::Undetected(undetected_by(&error))
            }
        };
        let instance = match self.instance {
            Ok(instance) => Detected::Value(instance),
            Err(error) => {
                debug!(%error, index, "NVML reports no GPU instance for a partition");
                Detected::Undetected(undetected_by(&error))
            }
        };
        GpuPartition {
            uuid,
            instance,
            memory_bytes: detected_bytes(self.total_memory, index),
        }
    }
}

/// The GPU instance `partition` belongs to, numbered within its GPU. `nvml-wrapper` has no method
/// for this query, so this calls the driver's function through the bindings it loaded.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(library, reason = "this boundary returns NVML's own refusal")
)]
fn gpu_instance(nvml: &Nvml, partition: &Device<'_>) -> Result<u32, NvmlError> {
    let query = nvml_sym(nvml.lib().nvmlDeviceGetGpuInstanceId.as_ref())?;
    let mut instance = 0;
    // SAFETY: the bindings give the loaded function the signature of NVIDIA's header. The device
    // borrows an initialized `nvml`, so its handle is valid for the call, and `instance` is a
    // writable integer that outlives it.
    let code = unsafe { query(partition.handle(), &mut instance) };
    nvml_try(code)?;
    Ok(instance)
}

/// The partitions of the device NVML lists at `index`, or why the record holds none.
fn detected_partitions(
    answers: Result<Vec<PartitionAnswers>, NvmlError>,
    index: u32,
) -> Detected<GpuPartitions> {
    let answers = match answers {
        Ok(answers) => answers,
        Err(error) => {
            debug!(%error, index, "NVML lists no partitions of a divided device");
            return Detected::Undetected(undetected_by(&error));
        }
    };
    let mut partitions = Vec::new();
    for partition in answers {
        partitions.push(partition.partition(index));
    }
    match GpuPartitions::try_from(partitions) {
        Ok(partitions) => Detected::Value(partitions),
        Err(_) => Detected::Undetected(UndetectedReason::ExceedsRecordBound),
    }
}

/// The memory a query about the device NVML lists at `index` reported.
fn detected_bytes(bytes: Result<u64, NvmlError>, index: u32) -> Detected<NonZeroU64> {
    match bytes {
        Ok(bytes) => match NonZeroU64::new(bytes) {
            Some(bytes) => Detected::Value(bytes),
            None => Detected::Undetected(UndetectedReason::NotReported),
        },
        Err(error) => {
            debug!(%error, index, "NVML reports no device memory");
            Detected::Undetected(undetected_by(&error))
        }
    }
}

/// A permanent identifier NVML reported, or that it is none the record holds.
fn detected_identifier<T>(identifier: Result<T, GpuIdentifierError>) -> Detected<T> {
    match identifier {
        Ok(identifier) => Detected::Value(identifier),
        Err(error) => {
            debug!(%error, "NVML reports an identifier in another form");
            Detected::Undetected(UndetectedReason::ExceedsRecordBound)
        }
    }
}

/// Detected text, nothing when the source reported none, or the bound it breaks.
fn detected_text(text: &str) -> Detected<PropertyText> {
    match PropertyText::new(text.trim()) {
        Ok(text) => Detected::Value(text),
        Err(PropertyValueError::Empty) => Detected::Undetected(UndetectedReason::NotReported),
        Err(_) => Detected::Undetected(UndetectedReason::ExceedsRecordBound),
    }
}

/// Why NVML answered `error` instead of a value.
fn undetected_by(error: &NvmlError) -> UndetectedReason {
    match error {
        NvmlError::LibloadingError(_)
        | NvmlError::FailedToLoadSymbol(_)
        | NvmlError::LibraryNotFound
        | NvmlError::FunctionNotFound => UndetectedReason::LibraryUnavailable,
        NvmlError::DriverNotLoaded => UndetectedReason::DriverUnavailable,
        _ => UndetectedReason::QueryFailed,
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{MAX_GPU_PARTITIONS, MAX_PROPERTY_TEXT_BYTES};

    use super::*;

    const CARD: &str = "GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77";
    const PARTITION: &str = "MIG-1b2c3d4e-0a1b-5c6d-8e9f-112233445566";
    const GIB: u64 = 1 << 30;

    /// A card with 24 GiB of its own that answers every query.
    fn whole_card() -> DeviceAnswers {
        DeviceAnswers {
            name: Ok("NVIDIA GeForce RTX 4090".to_string()),
            uuid: Ok(CARD.to_string()),
            total_memory: Ok(24 * GIB),
            division: Division::Whole,
        }
    }

    fn partition(instance: Result<u32, NvmlError>) -> PartitionAnswers {
        PartitionAnswers {
            uuid: Ok(PARTITION.to_string()),
            instance,
            total_memory: Ok(5 * GIB),
        }
    }

    fn bytes(gibibytes: u64) -> Detected<NonZeroU64> {
        Detected::Value(NonZeroU64::new(gibibytes * GIB).expect("positive"))
    }

    #[test]
    fn a_whole_card_has_its_own_identifier_and_memory() {
        assert_eq!(
            whole_card().device(0),
            GpuDevice {
                model: Detected::Value(
                    PropertyText::new("NVIDIA GeForce RTX 4090").expect("short printable text")
                ),
                uuid: Detected::Value(GpuUuid::parse(CARD).expect("the form NVML writes")),
                memory: GpuMemory::Dedicated { bytes: bytes(24) },
            }
        );
    }

    #[test]
    fn a_gpu_whose_memory_query_is_not_supported_uses_the_servers_ram() {
        let integrated = DeviceAnswers {
            total_memory: Err(NvmlError::NotSupported),
            ..whole_card()
        };
        assert_eq!(integrated.device(0).memory, GpuMemory::HostRam);
        // Every other refusal says nothing about whose memory it is.
        for refusal in [
            NvmlError::NoPermission,
            NvmlError::GpuLost,
            NvmlError::Unknown,
        ] {
            let refused = DeviceAnswers {
                total_memory: Err(refusal),
                ..whole_card()
            };
            assert_eq!(
                refused.device(0).memory,
                GpuMemory::Dedicated {
                    bytes: Detected::Undetected(UndetectedReason::QueryFailed),
                }
            );
        }
        let silent = DeviceAnswers {
            total_memory: Ok(0),
            ..whole_card()
        };
        assert_eq!(
            silent.device(0).memory,
            GpuMemory::Dedicated {
                bytes: Detected::Undetected(UndetectedReason::NotReported),
            }
        );
    }

    #[test]
    fn a_divided_card_lists_each_partition_with_its_gpu_instance() {
        let divided = DeviceAnswers {
            // Without the driver's privileges a caller gets no figure for the whole card.
            total_memory: Err(NvmlError::NoPermission),
            division: Division::Partitions(Ok(vec![
                partition(Ok(3)),
                PartitionAnswers {
                    // The form drivers wrote before R470.
                    uuid: Ok(format!("MIG-{CARD}/4/0")),
                    instance: Ok(4),
                    total_memory: Err(NvmlError::NoPermission),
                },
                PartitionAnswers {
                    uuid: Err(NvmlError::NoPermission),
                    ..partition(Err(NvmlError::FunctionNotFound))
                },
            ])),
            ..whole_card()
        };
        let known = Detected::Value(
            GpuPartitionUuid::parse(PARTITION).expect("the form drivers write since R470"),
        );
        let GpuMemory::Partitioned {
            bytes: whole,
            partitions: Detected::Value(partitions),
        } = divided.device(0).memory
        else {
            panic!("the card is divided");
        };
        assert_eq!(whole, Detected::Undetected(UndetectedReason::QueryFailed));
        assert_eq!(
            partitions.as_slice(),
            [
                GpuPartition {
                    uuid: known,
                    instance: Detected::Value(3),
                    memory_bytes: bytes(5),
                },
                GpuPartition {
                    uuid: Detected::Undetected(UndetectedReason::ExceedsRecordBound),
                    instance: Detected::Value(4),
                    memory_bytes: Detected::Undetected(UndetectedReason::QueryFailed),
                },
                GpuPartition {
                    uuid: Detected::Undetected(UndetectedReason::QueryFailed),
                    instance: Detected::Undetected(UndetectedReason::LibraryUnavailable),
                    memory_bytes: bytes(5),
                },
            ]
        );
    }

    #[test]
    fn a_divided_card_whose_partitions_are_not_listed_is_no_whole_card() {
        let mut too_many = Vec::new();
        for _ in 0..=MAX_GPU_PARTITIONS {
            too_many.push(partition(Ok(1)));
        }
        for (partitions, reason) in [
            (Err(NvmlError::GpuLost), UndetectedReason::QueryFailed),
            (Ok(too_many), UndetectedReason::ExceedsRecordBound),
        ] {
            let divided = DeviceAnswers {
                division: Division::Partitions(partitions),
                ..whole_card()
            };
            assert_eq!(
                divided.device(0).memory,
                GpuMemory::Partitioned {
                    bytes: bytes(24),
                    partitions: Detected::Undetected(reason),
                }
            );
        }
        let empty = DeviceAnswers {
            division: Division::Partitions(Ok(Vec::new())),
            ..whole_card()
        };
        assert_eq!(
            empty.device(0).memory,
            GpuMemory::Partitioned {
                bytes: bytes(24),
                partitions: Detected::Value(
                    GpuPartitions::try_from(Vec::new()).expect("a divided card may be empty")
                ),
            }
        );
    }

    #[test]
    fn an_identifier_that_names_no_card_leaves_the_card_unidentified() {
        for (uuid, reason) in [
            (
                Ok("GPU-00000000-0000-0000-0000-000000000000".to_string()),
                UndetectedReason::ExceedsRecordBound,
            ),
            (
                Ok("0000:01:00.0".to_string()),
                UndetectedReason::ExceedsRecordBound,
            ),
            (Err(NvmlError::GpuLost), UndetectedReason::QueryFailed),
        ] {
            let unidentified = DeviceAnswers {
                uuid,
                ..whole_card()
            }
            .device(0);
            assert_eq!(unidentified.uuid, Detected::Undetected(reason));
            assert_eq!(
                unidentified.memory,
                GpuMemory::Dedicated { bytes: bytes(24) },
                "what the card holds is known all the same"
            );
        }
    }

    #[test]
    fn each_nvml_answer_names_why_a_gpu_property_is_undetected() {
        for missing in [
            NvmlError::LibraryNotFound,
            NvmlError::FunctionNotFound,
            NvmlError::FailedToLoadSymbol("nvmlInit_v2".to_string()),
        ] {
            assert_eq!(
                undetected_by(&missing),
                UndetectedReason::LibraryUnavailable
            );
        }
        assert_eq!(
            undetected_by(&NvmlError::DriverNotLoaded),
            UndetectedReason::DriverUnavailable
        );
        for refused in [
            NvmlError::NoPermission,
            NvmlError::NotSupported,
            NvmlError::Timeout,
        ] {
            assert_eq!(undetected_by(&refused), UndetectedReason::QueryFailed);
        }
    }

    #[test]
    fn detected_text_is_trimmed_absent_when_empty_and_bounded() {
        assert_eq!(
            detected_text("  NVIDIA L4 \n"),
            Detected::Value(PropertyText::new("NVIDIA L4").expect("short printable text"))
        );
        assert_eq!(
            detected_text(" \t "),
            Detected::Undetected(UndetectedReason::NotReported)
        );
        assert_eq!(
            detected_text(&"x".repeat(MAX_PROPERTY_TEXT_BYTES + 1)),
            Detected::Undetected(UndetectedReason::ExceedsRecordBound)
        );
        assert_eq!(
            detected_text("GPU\u{2028}0"),
            Detected::Undetected(UndetectedReason::ExceedsRecordBound)
        );
    }

    #[test]
    fn the_host_probes_answer_a_value_or_why_there_is_none() {
        match detect_cpu_model() {
            Detected::Value(model) => assert!(!model.as_str().is_empty()),
            Detected::Undetected(reason) => {
                assert!(matches!(
                    reason,
                    UndetectedReason::NotReported | UndetectedReason::DetectionFailed
                ));
            }
        }
        let gpus = detect_gpus();
        assert_eq!(gpus.count(), gpus.devices().len());
    }
}
