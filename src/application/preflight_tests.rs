//! Tests of what the startup preflight refuses a node for.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the preflight's refusals: a node whose memory is unknown, memory that
//!   cannot hold Data, the extras and the database caches, a memory-pressure watermark above the
//!   memory limit, a directory the node cannot create or write, a quota its volume cannot hold,
//!   relay bounds that cannot carry a client link frame, and a selected unavailability timeout its
//!   health probes cannot fit.
//! - **Depends on.** The preflight, the settings groups it checks and temporary directories.
//! - **Must not know.** What the node runs once it has started.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{path::Path, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_dns::DnsConfiguration;
use nervix_models::SettingDefinition as _;
use tempfile::TempDir;
use ubyte::ByteUnit;

use super::{Preflight, PreflightError, StagingDirectory};
use crate::{
    application::{
        NodeDetection, NodeSettings, ShutdownCoordinator,
        client_link_bounds::{ClientLinkBounds, ClientLinkBoundsError},
    },
    capacity::{
        CapacitySettings, ControlGroupFiles, HostMemorySource, HostRam, NodeMemory,
        SuppliedHostMemory,
    },
    memory_pressure::MemoryPressureSettings,
    resource::{ResourceMaxArchiveBytes, ResourceSettings},
};

/// Properties a test node reports in place of probing its host, so no test probes the CPU model or
/// the GPUs. A node that passes its preflight still loads ONNX Runtime, as every node does.
fn supplied_properties() -> NodeDetection {
    use nervix_models::{
        CudaProviderRegistration, Detected, GpuInventory, NodeProperties, OnnxRuntime,
        PropertyText, UndetectedReason,
    };

    NodeDetection::Supplied(NodeProperties {
        architecture: PropertyText::new(std::env::consts::ARCH)
            .assured("a target architecture's name is short printable text"),
        cpu_model: Detected::Undetected(UndetectedReason::NotReported),
        gpus: GpuInventory::Undetected(UndetectedReason::LibraryUnavailable),
        onnx: OnnxRuntime {
            version: Detected::Undetected(UndetectedReason::NotReported),
            providers: Detected::Undetected(UndetectedReason::NotReported),
            cuda: CudaProviderRegistration::NotInLibrary,
        },
    })
}

/// Runs the preflight of a node with `settings` over `db_path` and `temp_dir`, which must refuse it.
async fn refusal(
    settings: &NodeSettings,
    db_path: &Path,
    temp_dir: &Path,
) -> Report<PreflightError> {
    let dns = DnsConfiguration::system();
    let detection = supplied_properties();
    let preflight = Preflight {
        settings,
        db_path,
        temp_dir,
        dns: &dns,
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &HostMemorySource::Host,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    };
    let Err(refusal) = preflight.run(None).await else {
        panic!("the preflight must refuse this node");
    };
    refusal
}

fn scratch() -> TempDir {
    tempfile::tempdir().assured("the test host provides a writable temporary directory")
}

#[nervix_primitives::test]
async fn a_high_watermark_above_the_memory_limit_refuses_the_node_naming_both() {
    let scratch = scratch();
    let settings = NodeSettings {
        capacity: CapacitySettings::resolve(Some(ByteUnit::Gibibyte(4)), None, None)
            .assured("four GiB is a memory limit"),
        memory_pressure: MemoryPressureSettings::resolve(
            Some(ByteUnit::Gibibyte(8)),
            Some(ByteUnit::Gibibyte(6)),
            None,
            None,
        )
        .assured("the low watermark is below the high one"),
        ..NodeSettings::default()
    };

    let refused = refusal(&settings, &scratch.path().join("db"), scratch.path()).await;

    let PreflightError::WatermarkAboveMemory { watermark, memory } = refused.current_context()
    else {
        panic!("a watermark above the memory limit must refuse as one: {refused:?}");
    };
    assert_eq!(*watermark, ByteUnit::Gibibyte(8));
    assert_eq!(*memory, NodeMemory::Configured(ByteUnit::Gibibyte(4)));
    assert_eq!(
        refused.current_context().to_string(),
        "memory-high-watermark (8GiB) exceeds node-memory-limit (4GiB)"
    );
}

#[nervix_primitives::test]
async fn a_node_refuses_to_start_when_one_state_copy_cannot_fit_past_data() {
    use nervix_interconnect::{PeerReceiveSettings, PeerReceiveSettingsError};

    let scratch = scratch();
    let transfer_extra = ByteUnit::Kibibyte(512);
    let limits = nervix_execution::OperationLimits::default();
    let receive = PeerReceiveSettings::default();
    let settings = NodeSettings {
        capacity: CapacitySettings::resolve(Some(ByteUnit::Gibibyte(4)), None, None)
            .assured("four GiB is a memory limit"),
        execution: nervix_execution::ExecutionOverrides {
            transfer_extra_bytes: Some(transfer_extra),
            ..Default::default()
        },
        ..NodeSettings::default()
    };

    let refused = refusal(&settings, &scratch.path().join("db"), scratch.path()).await;
    assert!(matches!(
        refused.current_context(),
        PreflightError::PeerReceiveLimits
    ));
    assert_eq!(
        refused.downcast_ref::<PeerReceiveSettingsError>(),
        Some(&PeerReceiveSettingsError::TransferWorkingSet {
            allowance: transfer_extra,
            window: *receive.bulk_window_bytes.value(),
            chunk: *receive.bulk_chunk_bytes.value(),
            buffer: u64::try_from(crate::runtime::RESTORE_STATE_CHUNK_BYTES)
                .assured("the persisted chunk fits u64"),
            send: limits.bulk_chunk_bytes,
        }),
        "the startup refusal names the allowance and every part of the working set: {refused:?}"
    );
}

#[nervix_primitives::test]
async fn a_database_directory_that_cannot_be_created_refuses_the_node_naming_it() {
    let scratch = scratch();
    let file = scratch.path().join("file");
    std::fs::write(&file, b"").assured("the scratch directory is writable");
    let db_path = file.join("db");

    let refused = refusal(&NodeSettings::default(), &db_path, scratch.path()).await;

    let PreflightError::DirectoryUnavailable {
        directory: StagingDirectory::Database,
        path,
    } = refused.current_context()
    else {
        panic!("a database path below a file must refuse as unavailable: {refused:?}");
    };
    assert_eq!(path, &db_path);
    assert_eq!(
        refused.current_context().to_string(),
        format!(
            "the database directory {} cannot be created",
            db_path.display()
        )
    );
}

/// No user, the superuser included, may create a file in the root of the process filesystem.
#[cfg(target_os = "linux")]
#[nervix_primitives::test]
async fn a_temporary_directory_the_node_cannot_write_refuses_the_node_naming_it() {
    let scratch = scratch();
    let temp_dir = Path::new("/proc");

    let refused = refusal(
        &NodeSettings::default(),
        &scratch.path().join("db"),
        temp_dir,
    )
    .await;

    let PreflightError::DirectoryNotWritable {
        directory: StagingDirectory::Temporary,
        path,
    } = refused.current_context()
    else {
        panic!("a directory no file can be created in must refuse as unwritable: {refused:?}");
    };
    assert_eq!(path, temp_dir);
    assert_eq!(
        refused.current_context().to_string(),
        "the temporary directory /proc is not writable"
    );
}

#[nervix_primitives::test]
async fn a_quota_beyond_the_database_volume_refuses_the_node_naming_the_setting() {
    let scratch = scratch();
    let quota = ByteUnit::Exbibyte(1);
    let settings = NodeSettings {
        resources: ResourceSettings::resolve(Some(quota), None, None)
            .assured("the resource bounds declare no validation"),
        ..NodeSettings::default()
    };
    let db_path = scratch.path().join("db");

    let detection = supplied_properties();
    let checked = Preflight {
        settings: &settings,
        db_path: &db_path,
        temp_dir: scratch.path(),
        dns: &DnsConfiguration::system(),
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &HostMemorySource::Host,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    }
    .run(None)
    .await
    .assured("local preflight measures the volume without interpreting local resource seeds");
    let parameters = settings
        .bootstrap_parameters()
        .assured("the bootstrap values have valid scalar bounds");
    let Err(refused) = super::validate_resource_volume(
        &parameters,
        checked.capabilities.database_volume_bytes,
        &db_path,
    ) else {
        panic!("the chosen policy cannot fit this measured volume");
    };

    let PreflightError::QuotaExceedsVolume {
        setting,
        quota: refused_quota,
        capacity,
        directory: StagingDirectory::Database,
        path,
    } = refused.current_context()
    else {
        panic!("a quota above the volume must refuse as one: {refused:?}");
    };
    assert_eq!(*setting, ResourceMaxArchiveBytes::NAME);
    assert_eq!(*refused_quota, quota);
    assert!(*capacity < quota, "{capacity} holds the quota");
    assert_eq!(path, &db_path);
    assert_eq!(
        refused.current_context().to_string(),
        format!(
            "resource-max-archive-bytes (1EiB) exceeds the {capacity} capacity of the volume \
             holding the database directory {}",
            db_path.display()
        )
    );
}

#[nervix_primitives::test]
async fn the_committed_claim_carries_the_database_volume_the_preflight_measured() {
    let scratch = scratch();
    let settings = NodeSettings::default();
    let db_path = scratch.path().join("db");
    let detection = supplied_properties();
    let checked = Preflight {
        settings: &settings,
        db_path: &db_path,
        temp_dir: scratch.path(),
        dns: &DnsConfiguration::system(),
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &HostMemorySource::Host,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    }
    .run(None)
    .await
    .assured("a node with default settings on a scratch directory passes its preflight");

    let measured = crate::capacity::volume_capacity(&db_path)
        .assured("the preflight created the directory and read its volume");
    assert_eq!(
        checked.capabilities.database_volume_bytes,
        measured.as_u64(),
        "the claim peers validate quotas against is the size this preflight judged"
    );

    let fitting = NodeSettings {
        resources: ResourceSettings::resolve(Some(measured), Some(measured), None)
            .assured("the resource bounds declare no validation"),
        ..NodeSettings::default()
    }
    .bootstrap_parameters()
    .assured("the bootstrap values have valid scalar bounds");
    super::validate_resource_volume(
        &fitting,
        checked.capabilities.database_volume_bytes,
        &db_path,
    )
    .assured("quotas exactly as large as the measured volume fit it");
}

#[nervix_primitives::test]
async fn a_node_whose_memory_is_unknown_refuses_to_start_naming_the_memory_limit() {
    let scratch = scratch();
    let db_path = scratch.path().join("db");
    let detection = supplied_properties();
    let dns = DnsConfiguration::system();
    let unknown = HostMemorySource::Supplied(SuppliedHostMemory {
        ram: HostRam::not_reported(),
        control_groups: ControlGroupFiles::below(scratch.path().join("nothing-served")),
    });
    let defaults = NodeSettings::default();
    let refusing = Preflight {
        settings: &defaults,
        db_path: &db_path,
        temp_dir: scratch.path(),
        dns: &dns,
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &unknown,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    };
    let Err(refused) = refusing.run(None).await else {
        panic!("Data and the extras are shares of a memory nothing names");
    };
    let PreflightError::MemoryUnknown = refused.current_context() else {
        panic!("an unknown memory must refuse as one: {refused:?}");
    };
    assert_eq!(
        refused.current_context().to_string(),
        "the node's memory is unknown: the platform reports none, so node-memory-limit must name \
         it"
    );
    assert!(!db_path.exists(), "the refusal comes before any directory");

    let sized = NodeSettings {
        capacity: CapacitySettings::resolve(Some(ByteUnit::Gibibyte(1)), None, None)
            .assured("one GiB is a memory limit"),
        ..NodeSettings::default()
    };
    let checked = Preflight {
        settings: &sized,
        db_path: &db_path,
        temp_dir: scratch.path(),
        dns: &dns,
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &unknown,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    }
    .run(None)
    .await
    .assured("node-memory-limit names the memory the platform does not report");
    assert_eq!(
        checked.capabilities.host_memory_bytes, None,
        "a configured limit says nothing about the RAM of the server"
    );
    assert_eq!(
        super::known_memory(NodeMemory::Detected(ByteUnit::Gibibyte(2)))
            .assured("a detected memory sizes Data")
            .get(),
        ByteUnit::Gibibyte(2).as_u64()
    );
    assert_eq!(
        super::known_memory(NodeMemory::Configured(ByteUnit::Gibibyte(1)))
            .assured("a configured memory sizes Data")
            .get(),
        ByteUnit::Gibibyte(1).as_u64()
    );
}

/// Data, the four extras and the two database caches must fit the node's memory.
#[nervix_primitives::test]
async fn the_startup_total_is_data_the_four_extras_and_the_database_caches() {
    let scratch = scratch();
    let settings = NodeSettings {
        capacity: CapacitySettings::resolve(Some(ByteUnit::Gibibyte(1)), None, None)
            .assured("one GiB is a memory limit"),
        // Twentieths of 1040 MiB are whole mebibytes: Data is 832 MiB and each extra 52 MiB.
        execution: nervix_execution::ExecutionOverrides {
            graph_memory_bytes: Some(ByteUnit::Mebibyte(1040)),
            ..Default::default()
        },
        node_database: nervix_models::DatabaseSettings::resolve(
            nervix_models::DatabaseSettingValues {
                cache_bytes: Some(ByteUnit::Mebibyte(1)),
                ..Default::default()
            },
        )
        .assured("one MiB is a valid node database cache"),
        consensus_database: nervix_models::DatabaseSettings::resolve(
            nervix_models::DatabaseSettingValues {
                cache_bytes: Some(ByteUnit::Mebibyte(2)),
                ..Default::default()
            },
        )
        .assured("two MiB is a valid consensus database cache"),
        ..Default::default()
    };
    let refused = refusal(&settings, &scratch.path().join("db"), scratch.path()).await;
    let PreflightError::MemoryBelowBudgets { budgets, .. } = refused.current_context() else {
        panic!("Data, the extras and the caches must fit together: {refused:?}");
    };
    // Data and the four extras are the whole graph memory, 1040 MiB, and the caches add 3 MiB.
    assert_eq!(*budgets, ByteUnit::Mebibyte(1043));
    assert_eq!(
        refused.current_context().to_string(),
        "node-memory-limit (1GiB) cannot hold Data, the four extras and the database caches, \
         1.02GiB"
    );
    assert!(!scratch.path().join("db").exists());

    let fitting = NodeSettings {
        execution: nervix_execution::ExecutionOverrides {
            graph_memory_bytes: Some(ByteUnit::Mebibyte(1020)),
            ..Default::default()
        },
        ..settings
    };
    let detection = supplied_properties();
    Preflight {
        settings: &fitting,
        db_path: &scratch.path().join("db"),
        temp_dir: scratch.path(),
        dns: &DnsConfiguration::system(),
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &HostMemorySource::Host,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    }
    .run(None)
    .await
    .assured("1020 MiB of graph memory and 3 MiB of caches fit 1 GiB");
}

/// The claim keeps the RAM of the server beside the limit of the node: a node told to use less
/// still runs on a server with all of it.
#[nervix_primitives::test]
async fn the_committed_claim_carries_the_ram_of_the_server_beside_the_memory_of_the_node() {
    let scratch = scratch();
    let settings = NodeSettings {
        capacity: CapacitySettings::resolve(Some(ByteUnit::Gibibyte(2)), None, None)
            .assured("two GiB is a memory limit"),
        ..NodeSettings::default()
    };
    let server = HostMemorySource::Supplied(SuppliedHostMemory {
        ram: HostRam {
            total_bytes: std::num::NonZeroU64::new(ByteUnit::Gibibyte(64).as_u64()),
            available_bytes: nervix_models::Measured::Value(ByteUnit::Gibibyte(40).as_u64()),
        },
        control_groups: ControlGroupFiles::below(scratch.path().join("nothing-served")),
    });
    let detection = supplied_properties();
    let checked = Preflight {
        settings: &settings,
        db_path: &scratch.path().join("db"),
        temp_dir: scratch.path(),
        dns: &DnsConfiguration::system(),
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &server,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    }
    .run(None)
    .await
    .assured("a node on a server with 64 GiB of RAM that may use 2 GiB of it starts");

    let bytes = |amount: ByteUnit| std::num::NonZeroU64::new(amount.as_u64());
    assert_eq!(
        checked.capabilities.host_memory_bytes,
        bytes(ByteUnit::Gibibyte(64))
    );
    assert_eq!(
        checked.capabilities.memory_bytes,
        bytes(ByteUnit::Gibibyte(2))
    );
}

/// The refusal Sizing A Node quotes: with every default, a 200 MiB node lets its graphs hold
/// 140 MiB, Data and the four extras, and both database caches, 32 MiB each, bring the total to
/// 204 MiB.
#[nervix_primitives::test]
async fn a_memory_limit_below_the_default_total_is_refused_naming_both_values() {
    let scratch = scratch();
    let settings = NodeSettings {
        capacity: CapacitySettings::resolve(Some(ByteUnit::Mebibyte(200)), None, None)
            .assured("200 MiB is a memory limit"),
        ..Default::default()
    };
    let refused = refusal(&settings, &scratch.path().join("db"), scratch.path()).await;
    assert_eq!(
        refused.current_context().to_string(),
        "node-memory-limit (200MiB) cannot hold Data, the four extras and the database caches, \
         204MiB"
    );
    assert!(!scratch.path().join("db").exists());
}

#[nervix_primitives::test]
async fn the_selected_policy_must_leave_this_node_time_for_its_health_probes() {
    let scratch = scratch();
    let settings = NodeSettings::default();
    let db_path = scratch.path().join("db");
    let detection = supplied_properties();
    let checked = Preflight {
        settings: &settings,
        db_path: &db_path,
        temp_dir: scratch.path(),
        dns: &DnsConfiguration::system(),
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &HostMemorySource::Host,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    }
    .run(None)
    .await
    .assured("a node with default settings on a scratch directory passes its preflight");
    let node = nervix_models::ClusterNodeName::parse("node-3").assured("fixture name");
    // Quotas as large as the measured volume fit it on any host, so only the health rounds decide.
    let volume = ByteUnit::Byte(checked.capabilities.database_volume_bytes);
    let parameters = NodeSettings {
        resources: ResourceSettings::resolve(Some(volume), Some(volume), None)
            .assured("the resource bounds declare no validation"),
        ..NodeSettings::default()
    }
    .bootstrap_parameters()
    .assured("the bootstrap values have valid scalar bounds");
    super::validate_selected_policy(
        &parameters,
        &node,
        &checked.capabilities,
        &settings.operational,
        &db_path,
    )
    .assured("default one-second rounds fit the default ten-second timeout");

    let nine_second_rounds = nervix_models::NodeOperationalCapabilities {
        control_plane: nervix_models::ControlPlaneCapabilities::resolve(
            nervix_models::ControlPlaneCapabilityValues {
                health_probe_interval: Some(Duration::from_secs(9)),
                ..Default::default()
            },
        )
        .assured("nine seconds is a positive interval within the setting's bound"),
        ..settings.operational
    };
    let Err(refused) = super::validate_selected_policy(
        &parameters,
        &node,
        &checked.capabilities,
        &nine_second_rounds,
        &db_path,
    ) else {
        panic!("nine-second rounds and a one-second probe fill the ten-second timeout");
    };
    let PreflightError::HealthProbeInterval = refused.current_context() else {
        panic!("a timeout the probes cannot fit must refuse as one: {refused:?}");
    };
    assert_eq!(
        refused.downcast_ref::<nervix_models::ClusterParameterError>(),
        Some(
            &nervix_models::ClusterParameterError::NodeHealthProbeInterval {
                node,
                timeout: Duration::from_secs(10),
                health_probe_interval: Duration::from_secs(9),
                probe_timeout: Duration::from_secs(1),
            }
        ),
        "the refusal keeps the node and all three durations beneath its context"
    );
    let rendered = format!("{refused:#}");
    assert!(
        rendered.contains(
            "the committed node-unavailability timeout does not fit this node’s health probes"
        ) && rendered.contains(
            "node-unavailability-timeout (10s) must exceed node 'node-3' \
             control-plane-health-probe-interval (9s) plus probe-timeout (1s)"
        ),
        "the startup refusal renders its context above the cause: {rendered}"
    );
}

/// The settings of a node whose relay encoded limit and committed relay batch bound are `encoded`
/// and `batch`, the other settings left at their defaults.
fn relay_bounds(encoded: Option<ByteUnit>, batch: Option<ByteUnit>) -> NodeSettings {
    NodeSettings {
        execution: nervix_execution::ExecutionOverrides {
            relay_encoded_bytes: encoded,
            ..nervix_execution::ExecutionOverrides::default()
        },
        peer_receive: nervix_interconnect::PeerReceiveOverrides {
            relay_batch_bytes: batch,
            ..nervix_interconnect::PeerReceiveOverrides::default()
        },
        ..NodeSettings::default()
    }
}

/// The smallest relay bound that carries a client link frame, one byte less.
fn below_the_smallest_frame() -> ByteUnit {
    let smallest = ClientLinkBounds::smallest_bound().as_u64();
    ByteUnit::Byte(
        smallest
            .checked_sub(1)
            .assured("the smallest bound holds an envelope and a byte beside it"),
    )
}

#[nervix_primitives::test]
async fn a_relay_batch_bound_that_carries_no_client_link_frame_refuses_the_node_naming_it() {
    let scratch = scratch();
    let below = below_the_smallest_frame();

    let refused = refusal(
        &relay_bounds(None, Some(below)),
        &scratch.path().join("db"),
        scratch.path(),
    )
    .await;

    let PreflightError::ClientLinkFrames = refused.current_context() else {
        panic!("a relay batch bound below one frame must refuse as one: {refused:?}");
    };
    assert_eq!(
        refused.downcast_ref::<ClientLinkBoundsError>(),
        Some(&ClientLinkBoundsError::BelowSmallestFrame {
            setting: nervix_interconnect::RelayBatchBytes::NAME,
            bound: below,
            smallest: ClientLinkBounds::smallest_bound(),
        }),
        "the refusal names the setting, its value and the smallest value beneath its context"
    );
}

#[nervix_primitives::test]
async fn a_relay_encoded_limit_that_carries_no_client_link_frame_refuses_the_node_naming_it() {
    let scratch = scratch();
    let below = below_the_smallest_frame();

    let refused = refusal(
        &relay_bounds(Some(below), None),
        &scratch.path().join("db"),
        scratch.path(),
    )
    .await;

    let PreflightError::ClientLinkFrames = refused.current_context() else {
        panic!("a relay encoded limit below one frame must refuse as one: {refused:?}");
    };
    assert_eq!(
        refused.downcast_ref::<ClientLinkBoundsError>(),
        Some(&ClientLinkBoundsError::BelowSmallestFrame {
            setting: nervix_execution::RelayEncodedBytes::NAME,
            bound: below,
            smallest: ClientLinkBounds::smallest_bound(),
        }),
        "the limit is judged before the relay batch bound that defaults to it"
    );
}

#[nervix_primitives::test]
async fn a_node_whose_relay_bounds_are_the_smallest_that_carry_a_client_link_frame_starts() {
    let scratch = scratch();
    let smallest = ClientLinkBounds::smallest_bound();
    let settings = relay_bounds(Some(smallest), Some(smallest));
    let detection = supplied_properties();

    let checked = Preflight {
        settings: &settings,
        db_path: &scratch.path().join("db"),
        temp_dir: scratch.path(),
        dns: &DnsConfiguration::system(),
        cpu_detection: crate::capacity::CpuDetection::Pending,
        host_memory: &HostMemorySource::Host,
        detection: &detection,
        shutdown: &ShutdownCoordinator::default(),
    }
    .run(None)
    .await
    .assured("relay bounds that carry one client link frame pass the preflight");

    assert_eq!(
        checked.client_links,
        ClientLinkBounds::new(smallest, smallest)
            .assured("the smallest bound carries a frame of each kind"),
        "the node starts with the client link frames its checked bounds carry"
    );
}
