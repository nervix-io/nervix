//! What a node checks about its environment before it binds a listener or opens a store.
//!
//! Layer: edges.
//!
//! - **Owns.** The startup preflight: building the executor from limits validated together, the
//!   node's relay bounds against the smallest client link frame, its memory limit against its
//!   memory budgets and its memory-pressure watermark, its database and temporary directories, the
//!   quotas their volume must hold and the restore staging quota it resolves against that volume,
//!   loading its resolver, and, once every check passed, detecting the node's properties and
//!   loading ONNX Runtime, which every node needs, so detection refuses the start only when that
//!   library does not load or a probe does not answer; then the checks of the selected bootstrap or
//!   committed policy against this run's claim and health-probe interval.
//! - **Depends on.** The executor's configuration, the settings groups it checks, the client link
//!   bounds, the capacity detection, the node's detection input, and the resolver's loader.
//! - **Must not know.** What the node runs once it has started.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    fmt,
    path::{Path, PathBuf},
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_dns::{DnsConfiguration, DnsResolver};
use nervix_execution::{
    BlockingRuntime, ExecutionConfig, ExecutionSettings, Executor, MemoryClass,
};
use nervix_models::SettingDefinition as _;
use thiserror::Error;
use tracing::{Instrument as _, info, warn};
use ubyte::ByteUnit;

#[cfg(not(feature = "turmoil"))]
use super::process_exit::{ProcessExit as _, ServerProcess};
use super::{
    NodeDetection, NodeSettings,
    client_link_bounds::ClientLinkBounds,
    node_detection::NodeDetectionError,
    shutdown::{FatalCause, ShutdownCoordinator},
    startup::STORAGE_JOB_RESERVATION_BYTES,
};
use crate::{
    capacity::{
        HostMemory, HostMemorySource, MemoryLimit, NodeDetectionTimeout, NodeMemory,
        VolumeCapacityError, volume_capacity,
    },
    memory_pressure::MemoryHighWatermark,
    runtime::RestoreStagingMaxBytes,
};

/// A directory the node stages work in and must be able to write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagingDirectory {
    /// The node database, which also holds restore staging and resource bundles being staged.
    Database,
    /// The local temporary directory, which holds snapshot transfers and emitter staging.
    Temporary,
}

impl fmt::Display for StagingDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database => formatter.write_str("database directory"),
            Self::Temporary => formatter.write_str("temporary directory"),
        }
    }
}

/// Why the startup preflight refuses this node. Each variant names the setting or directory it
/// judged, with the values involved.
#[derive(Debug, Error)]
pub enum PreflightError {
    #[error("consensus capacity cannot hold the configured execution limits")]
    ConsensusCapacity,
    #[error("the executor's memory budgets cannot hold the operations its limits admit")]
    ExecutionLimits,
    #[error("the listener bounds do not fit Data")]
    ListenerLimits,
    #[error("the peer receive bounds do not fit the resolved executor")]
    PeerReceiveLimits,
    #[error("the relay bounds cannot carry the frames of a forwarded producer or consumer")]
    ClientLinkFrames,
    #[error("the native runtime capacities do not fit the node")]
    RuntimeCapacity,
    #[error("the committed runtime deadlines exceed this node’s shutdown timeout")]
    RuntimeDeadlines,
    #[error("the committed node-unavailability timeout does not fit this node’s health probes")]
    HealthProbeInterval,
    #[error("the cluster WebSocket limits do not fit this node's listener capacity")]
    EndpointWebsocketCapacity,
    #[error("the derived memory pressure configuration is invalid")]
    MemoryPressure,
    #[error("the preflight's filesystem work could not be admitted")]
    Execution,
    #[error("Data, the four extras and the database caches do not add up to a byte count")]
    UnaddressableBudgets,
    #[error(
        "the node's memory is unknown: the platform reports none, so {setting} must name it",
        setting = MemoryLimit::NAME
    )]
    MemoryUnknown,
    #[error("{memory} cannot hold Data, the four extras and the database caches, {budgets}")]
    MemoryBelowBudgets {
        memory: NodeMemory,
        budgets: ByteUnit,
    },
    #[error(
        "{watermark_name} ({watermark}) exceeds {memory}",
        watermark_name = MemoryHighWatermark::NAME
    )]
    WatermarkAboveMemory {
        watermark: ByteUnit,
        memory: NodeMemory,
    },
    #[error("the {directory} {} cannot be created", path.display())]
    DirectoryUnavailable {
        directory: StagingDirectory,
        path: PathBuf,
    },
    #[error("the {directory} {} is not writable", path.display())]
    DirectoryNotWritable {
        directory: StagingDirectory,
        path: PathBuf,
    },
    #[error("the capacity of the volume holding the {directory} {} cannot be read", path.display())]
    VolumeUnreadable {
        directory: StagingDirectory,
        path: PathBuf,
    },
    #[error(
        "{setting} ({quota}) exceeds the {capacity} capacity of the volume holding the {directory} \
         {}",
        path.display()
    )]
    QuotaExceedsVolume {
        setting: &'static str,
        quota: ByteUnit,
        capacity: ByteUnit,
        directory: StagingDirectory,
        path: PathBuf,
    },
    #[error("failed to load the name resolver configuration")]
    Resolver,
    #[error(
        "node property detection did not finish within {setting} ({timeout})",
        setting = NodeDetectionTimeout::NAME,
        timeout = humantime::format_duration(*timeout)
    )]
    DetectionUnfinished { timeout: Duration },
    #[error("this node cannot start without ONNX Runtime, which every node loads before it serves")]
    OnnxRuntimeUnavailable,
    #[cfg(feature = "fips")]
    #[error("the AWS-LC module of this FIPS server failed its start-up verification")]
    CryptoModule,
}

/// What a node that passed its preflight starts with.
pub(in crate::application) struct PreflightOutcome {
    pub(in crate::application) executor: Executor,
    pub(in crate::application) dns: DnsResolver,
    pub(in crate::application) memory: NodeMemory,
    pub(in crate::application) capabilities: nervix_models::NodeCapabilities,
    pub(in crate::application) data_plane: nervix_models::DataPlaneSettings,
    pub(in crate::application) properties: nervix_models::NodeProperties,
    pub(in crate::application) peer_receive: nervix_interconnect::PeerReceiveSettings,
    /// What the node's client link frames carry within its relay bounds.
    pub(in crate::application) client_links: ClientLinkBounds,
    pub(in crate::application) memory_pressure: crate::memory_pressure::MemoryPressureSettings,
    /// The restore staging the node's state store may hold, resolved against the database volume.
    pub(in crate::application) restore_staging_max_bytes: ByteUnit,
}

/// What the preflight checks: the node's paths and settings.
pub(in crate::application) struct Preflight<'node> {
    pub(in crate::application) settings: &'node NodeSettings,
    pub(in crate::application) db_path: &'node Path,
    pub(in crate::application) temp_dir: &'node Path,
    pub(in crate::application) dns: &'node DnsConfiguration,
    pub(in crate::application) cpu_detection: crate::capacity::CpuDetection,
    pub(in crate::application) host_memory: &'node HostMemorySource,
    pub(in crate::application) detection: &'node NodeDetection,
    pub(in crate::application) shutdown: &'node ShutdownCoordinator,
}

/// One directory's facts: it exists, is writable, and lives on a volume of this capacity.
struct PreparedDirectory {
    capacity: ByteUnit,
}

impl Preflight<'_> {
    /// The memory this node may use. When the figures of its server decide that and one of the
    /// limits around the node gave none, the log says so: the missing limit may be the smaller one.
    fn node_memory(&self, host_memory: &HostMemory) -> NodeMemory {
        let memory = self.settings.capacity.effective_memory_limit(host_memory);
        if let (NodeMemory::Detected(limit), Some(reason)) = (memory, host_memory.unread_limit()) {
            warn!(
                node_memory_limit = %limit,
                %reason,
                "a control-group memory limit around this node could not be read, so the detected \
                 memory limit may exceed what the node can use"
            );
        }
        memory
    }

    fn runtime_capacity_for_volume(
        &self,
        capacity: ByteUnit,
    ) -> Result<nervix_models::DataPlaneSettings, Report<PreflightError>> {
        match self
            .settings
            .runtime
            .data_plane
            .for_temporary_volume(capacity.as_u64())
        {
            Ok(settings) => Ok(settings),
            Err(error) => {
                let context = match *error.current_context() {
                    nervix_models::DataPlaneSettingsError::SnapshotVolume {
                        setting,
                        quota,
                        ..
                    } => PreflightError::QuotaExceedsVolume {
                        setting,
                        quota: ByteUnit::Byte(quota),
                        capacity,
                        directory: StagingDirectory::Temporary,
                        path: self.temp_dir.to_path_buf(),
                    },
                    _ => PreflightError::RuntimeCapacity,
                };
                Err(error.change_context(context))
            }
        }
    }

    /// Runs every check, refusing the node at the first one that fails.
    pub(in crate::application) async fn run(
        self,
        protected_blocking: Option<BlockingRuntime>,
    ) -> Result<PreflightOutcome, Report<PreflightError>> {
        // A FIPS server serves only on the FIPS module it was built with, in approved mode with its
        // integrity test and self-tests passed, and refuses to start on anything else.
        #[cfg(feature = "fips")]
        let crypto_module = nervix_crypto::provider::verify_fips_module()
            .change_context(PreflightError::CryptoModule)?;
        #[cfg(not(feature = "fips"))]
        let crypto_module = nervix_crypto::provider::module_status();
        self.settings
            .execution
            .validate()
            .change_context(PreflightError::ExecutionLimits)?;
        self.settings
            .peer_receive
            .validate()
            .change_context(PreflightError::PeerReceiveLimits)?;
        self.settings
            .runtime_threads
            .validate()
            .change_context(PreflightError::RuntimeCapacity)?;
        // Capacity detection makes one blocking call before the node's final executor exists.
        let executor = Executor::new(ExecutionConfig::default())
            .change_context(PreflightError::ExecutionLimits)?;

        let cpu_detection = self.cpu_detection;
        let host_memory = self.host_memory.clone();
        let (host_memory, detected_cpu) = run_filesystem_work(&executor, move || {
            (
                host_memory.read(),
                match cpu_detection {
                    crate::capacity::CpuDetection::Pending => crate::capacity::CpuCount::detect(),
                    crate::capacity::CpuDetection::Resolved(cpu) => cpu,
                },
            )
        })
        .await?;
        let memory = self.node_memory(&host_memory);
        let cpu_count = self.settings.capacity.effective_cpu_count(detected_cpu);
        let memory_bytes = Some(known_memory(memory)?);
        let execution =
            ExecutionSettings::resolve(self.settings.execution, cpu_count, memory_bytes)
                .change_context(PreflightError::ExecutionLimits)?;
        let cpu_permits = execution.permits.capabilities();
        let data_memory = execution.data_capabilities();
        let config = execution.config();
        // An endpoint's request input reserves in Data, as new work from a source.
        self.settings
            .listeners
            .validate_intake(config.data.data)
            .change_context(PreflightError::ListenerLimits)?;
        let runtime_threads = super::RuntimeThreadSettings::resolve(
            self.settings.runtime_threads,
            cpu_count,
            config.permits,
            config.connector_blocking_permits,
            memory_bytes,
        )
        .change_context(PreflightError::RuntimeCapacity)?;
        let budgets = config
            .data
            .total()
            .ok_or_else(|| Report::new(PreflightError::UnaddressableBudgets))?;
        drop(executor);
        let executor = start_node_executor(config, &runtime_threads, protected_blocking)?;
        self.settings
            .consensus_operations
            .validate_execution(executor.limits())
            .change_context(PreflightError::ConsensusCapacity)?;
        let peer_receive = self.resolve_peer_receive(&executor)?;
        let client_links = ClientLinkBounds::new(
            executor.limits().relay_encoded_bytes,
            *peer_receive.relay_batch_bytes.value(),
        )
        .change_context(PreflightError::ClientLinkFrames)?;
        let node_database = self.settings.node_database.capabilities(cpu_count);
        let consensus_database = self.settings.consensus_database.capabilities(cpu_count);
        let mut budget_bytes = budgets.as_u64();
        for cache_bytes in [node_database.cache_bytes, consensus_database.cache_bytes] {
            budget_bytes = match budget_bytes.checked_add(cache_bytes) {
                Some(total) => total,
                None => return Err(Report::new(PreflightError::UnaddressableBudgets)),
            };
        }
        let budgets = ByteUnit::Byte(budget_bytes);
        let memory_pressure = self
            .settings
            .memory_pressure
            .for_memory_limit(memory.limit())
            .change_context(PreflightError::MemoryPressure)?;
        check_memory_limit(memory, budgets, *memory_pressure.high_watermark.value())?;

        let database =
            prepare_directory(&executor, StagingDirectory::Database, self.db_path).await?;
        let temporary =
            prepare_directory(&executor, StagingDirectory::Temporary, self.temp_dir).await?;
        let data_plane = self.runtime_capacity_for_volume(temporary.capacity)?;
        let restore_staging_max_bytes = self
            .settings
            .runtime
            .restore_staging_quota(database.capacity);
        let database_quotas = [(RestoreStagingMaxBytes::NAME, restore_staging_max_bytes)];
        for (setting, quota) in database_quotas {
            if quota > database.capacity {
                return Err(Report::new(PreflightError::QuotaExceedsVolume {
                    setting,
                    quota,
                    capacity: database.capacity,
                    directory: StagingDirectory::Database,
                    path: self.db_path.to_path_buf(),
                }));
            }
        }
        // The claim is built once every volume is measured, so it records the sizes the checks
        // above judged.
        let capabilities = nervix_models::NodeCapabilities {
            runtime: data_plane.capabilities(),
            shutdown: self.settings.shutdown.capabilities(),
            interconnect: self.settings.interconnect.capabilities(),
            dns: self.settings.dns.capabilities(),
            node_database,
            consensus_database,
            consensus: self.settings.consensus_operations.capabilities(
                *self
                    .settings
                    .raft_retention
                    .snapshot_entry_threshold
                    .value(),
                executor.limits(),
            ),
            engines: self.settings.runtime.engine_capabilities(),
            connector_host: self.settings.runtime.connector_host.capabilities(),
            membership: self.settings.membership.capabilities(),
            cpu_permits,
            data_memory,
            listeners: self.settings.listeners.bounds(),
            cpu_count,
            memory_bytes,
            host_memory_bytes: host_memory.ram.total_bytes,
            database_volume_bytes: database.capacity.as_u64(),
            receive: peer_receive.bounds(),
        };

        let dns = DnsResolver::load(self.dns.clone(), self.settings.dns)
            .instrument(tracing::info_span!("load_dns_configuration"))
            .await
            .change_context(PreflightError::Resolver)?;

        let detection_timeout = self.settings.capacity.detection_timeout();
        let detected = self
            .detection
            .detect(&executor, detection_timeout)
            .instrument(tracing::info_span!("detect_node_properties"))
            .await;
        let properties = match detected {
            Ok(properties) => properties,
            // Every probe answered, so no probe holds the dynamic loader: the refusal returns as
            // every other refusal does.
            Err(unavailable)
                if matches!(
                    unavailable.current_context(),
                    NodeDetectionError::OnnxRuntimeUnavailable
                ) =>
            {
                return Err(unavailable.change_context(PreflightError::OnnxRuntimeUnavailable));
            }
            Err(unfinished) => {
                let refusal = unfinished.change_context(PreflightError::DetectionUnfinished {
                    timeout: detection_timeout,
                });
                self.shutdown
                    .require_immediate_fatal_exit(FatalCause::NodePropertyDetection);
                // A simulated node shares its process with the simulation, which supplies its
                // properties, so its refusal returns as every other refusal does.
                #[cfg(feature = "turmoil")]
                return Err(refusal);
                #[cfg(not(feature = "turmoil"))]
                stop_the_process(&refusal);
            }
        };

        info!(
            crypto_module = ?crypto_module,
            capabilities = ?capabilities,
            properties = ?properties,
            node_memory_limit = %memory,
            memory_budgets = %budgets,
            database_volume = %database.capacity,
            temporary_volume = %temporary.capacity,
            restore_staging_max_bytes = %restore_staging_max_bytes,
            "the startup preflight passed"
        );
        Ok(PreflightOutcome {
            executor,
            dns,
            memory,
            capabilities,
            data_plane,
            properties,
            peer_receive,
            client_links,
            memory_pressure,
            restore_staging_max_bytes,
        })
    }

    /// Resolve advertised receive sizes and verify that one state copy can run at the Data limit.
    fn resolve_peer_receive(
        &self,
        executor: &Executor,
    ) -> Result<nervix_interconnect::PeerReceiveSettings, Report<PreflightError>> {
        let peer_receive = self
            .settings
            .peer_receive
            .resolve(executor.limits())
            .change_context(PreflightError::PeerReceiveLimits)?;
        peer_receive
            .validate_bulk_transfer_allowance(
                executor.data_limits().transfer_extra,
                executor.limits().bulk_chunk_bytes,
                u64::try_from(crate::runtime::RESTORE_STATE_CHUNK_BYTES)
                    .assured("the persisted state chunk size fits u64"),
            )
            .change_context(PreflightError::PeerReceiveLimits)?;
        Ok(peer_receive)
    }
}

/// The node's memory, which Data and the extras are shares of. A node whose memory nothing names,
/// the platform or `node-memory-limit`, cannot size them, so it refuses to start and names the
/// setting to supply.
fn known_memory(memory: NodeMemory) -> Result<std::num::NonZeroU64, Report<PreflightError>> {
    let Some(limit) = memory.limit() else {
        return Err(Report::new(PreflightError::MemoryUnknown));
    };
    // `node-memory-limit` refuses zero, so only a platform that reports no memory at all gives one.
    match std::num::NonZeroU64::new(limit.as_u64()) {
        Some(bytes) => Ok(bytes),
        None => Err(Report::new(PreflightError::MemoryUnknown)),
    }
}

/// Ends the process at once with status `1`, after writing `refusal` straight to its error output.
///
/// A probe that has not answered may be stuck inside the dynamic loader, which holds one
/// process-wide lock while it opens a library. The ordinary exit runs library destructors under that
/// lock, the runtime's shutdown waits for the probe's blocking thread, and starting the exit bound's
/// watchdog or logging from a thread that has not logged yet can wait for the same lock. So this
/// refusal leaves through
/// [`ProcessExit::exit_after_writing`](super::process_exit::ProcessExit::exit_after_writing) rather
/// than returning to the run that would take those steps. Nothing is lost: the preflight runs
/// before the node opens a store or binds a listener.
#[cfg(not(feature = "turmoil"))]
fn stop_the_process(refusal: &Report<PreflightError>) -> ! {
    ServerProcess.exit_after_writing(
        libc::EXIT_FAILURE,
        &format!("the startup preflight refused this node: {refusal:#}\n"),
    )
}

/// Refuses a node whose memory limit is known but cannot hold its memory `budgets`, or lies below
/// its `high_watermark`. A node whose memory is unknown has no limit to judge.
fn check_memory_limit(
    memory: NodeMemory,
    budgets: ByteUnit,
    high_watermark: Option<ByteUnit>,
) -> Result<(), Report<PreflightError>> {
    let Some(limit) = memory.limit() else {
        return Ok(());
    };
    if limit < budgets {
        return Err(Report::new(PreflightError::MemoryBelowBudgets {
            memory,
            budgets,
        }));
    }
    if let Some(watermark) = high_watermark
        && watermark > limit
    {
        return Err(Report::new(PreflightError::WatermarkAboveMemory {
            watermark,
            memory,
        }));
    }
    Ok(())
}

fn start_node_executor(
    config: ExecutionConfig,
    runtime_threads: &super::RuntimeThreadSettings,
    protected_blocking: Option<BlockingRuntime>,
) -> Result<Executor, Report<PreflightError>> {
    let protected_blocking = match protected_blocking {
        Some(pool) => pool,
        None => runtime_threads
            .start_embedded_blocking()
            .change_context(PreflightError::RuntimeCapacity)?,
    };
    Executor::with_blocking_runtime(config, protected_blocking)
        .change_context(PreflightError::ExecutionLimits)
}

/// Runs `work` as the node's filesystem work, charged to its management budget.
async fn run_filesystem_work<T: Send + 'static>(
    executor: &Executor,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Report<PreflightError>> {
    let reservation = executor
        .reserve(MemoryClass::Management, STORAGE_JOB_RESERVATION_BYTES)
        .await
        .change_context(PreflightError::Execution)?;
    executor
        .run_blocking(reservation, move |_, _| work())
        .await
        .change_context(PreflightError::Execution)
}

/// Creates `path` when it is absent, as the store that uses it would, proves it writable with a
/// probe file that is removed again, and measures its volume.
async fn prepare_directory(
    executor: &Executor,
    directory: StagingDirectory,
    path: &Path,
) -> Result<PreparedDirectory, Report<PreflightError>> {
    let owned = path.to_path_buf();
    run_filesystem_work(executor, move || prepare_directory_now(directory, &owned)).await?
}

fn prepare_directory_now(
    directory: StagingDirectory,
    path: &Path,
) -> Result<PreparedDirectory, Report<PreflightError>> {
    std::fs::create_dir_all(path).map_err(|error| {
        Report::new(error).change_context(PreflightError::DirectoryUnavailable {
            directory,
            path: path.to_path_buf(),
        })
    })?;
    let probe = tempfile::Builder::new()
        .prefix(".nervix-preflight-")
        .tempfile_in(path)
        .map_err(|error| {
            Report::new(error).change_context(PreflightError::DirectoryNotWritable {
                directory,
                path: path.to_path_buf(),
            })
        })?;
    probe.close().map_err(|error| {
        Report::new(error).change_context(PreflightError::DirectoryNotWritable {
            directory,
            path: path.to_path_buf(),
        })
    })?;
    let capacity = volume_capacity(path).map_err(|error: Report<VolumeCapacityError>| {
        error.change_context(PreflightError::VolumeUnreadable {
            directory,
            path: path.to_path_buf(),
        })
    })?;
    Ok(PreparedDirectory { capacity })
}

#[cfg(test)]
#[path = "preflight_tests.rs"]
mod tests;

/// Validate the selected bootstrap or live committed policy against this run of the node before it
/// runs a domain or publishes readiness, in order: the database volume every resource quota must
/// fit, the lifecycle budgets this node's shutdown needs, the health rounds the
/// node-unavailability timeout must fit and the WebSocket limits its listeners must support.
/// A returning node uses the live committed policy here.
pub(in crate::application) fn validate_selected_policy(
    parameters: &nervix_models::ClusterParameterValues,
    node: &nervix_models::ClusterNodeName,
    capabilities: &nervix_models::NodeCapabilities,
    operational: &nervix_models::NodeOperationalCapabilities,
    database_path: &Path,
) -> Result<(), Report<PreflightError>> {
    validate_resource_volume(
        parameters,
        capabilities.database_volume_bytes,
        database_path,
    )?;
    validate_runtime_budget(parameters, node, capabilities.shutdown)?;
    validate_health_probe_interval(
        parameters,
        node,
        operational.control_plane.health_probe_interval(),
    )?;
    parameters
        .validate_endpoint_websocket_capacity(node, capabilities)
        .change_context(PreflightError::EndpointWebsocketCapacity)
}

/// Validate resource promises only after choosing the actual bootstrap or live committed policy.
/// Local defaults on a returning node are never a substitute for that policy.
fn validate_resource_volume(
    parameters: &nervix_models::ClusterParameterValues,
    database_volume_bytes: u64,
    path: &Path,
) -> Result<(), Report<PreflightError>> {
    let Some(beyond) = parameters.resource_quota_beyond_volume(database_volume_bytes) else {
        return Ok(());
    };
    Err(Report::new(PreflightError::QuotaExceedsVolume {
        setting: beyond.parameter.setting_name(),
        quota: ByteUnit::Byte(beyond.quota),
        capacity: ByteUnit::Byte(database_volume_bytes),
        directory: StagingDirectory::Database,
        path: path.to_path_buf(),
    }))
}

/// Validate the selected bootstrap or committed policy before running a domain or publishing
/// readiness. A returning node's command-line seeds never substitute for its committed policy.
fn validate_runtime_budget(
    parameters: &nervix_models::ClusterParameterValues,
    node: &nervix_models::ClusterNodeName,
    shutdown: nervix_models::ShutdownCapabilities,
) -> Result<(), Report<PreflightError>> {
    parameters
        .validate_runtime_budget(node, shutdown)
        .change_context(PreflightError::RuntimeDeadlines)
}

/// Validate the selected bootstrap or committed node-unavailability timeout against this node's
/// health-probe interval before it runs a domain or publishes readiness, so the node never runs a
/// failure detector whose observations go stale before it probes each peer again.
fn validate_health_probe_interval(
    parameters: &nervix_models::ClusterParameterValues,
    node: &nervix_models::ClusterNodeName,
    health_probe_interval: Duration,
) -> Result<(), Report<PreflightError>> {
    parameters
        .validate_health_probe_interval(node, health_probe_interval)
        .change_context(PreflightError::HealthProbeInterval)
}
