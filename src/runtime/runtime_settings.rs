//! What a runtime is built from: the node services it uses and its settings.
//!
//! Layer: data plane.
//!
//! - **Owns.** The setting definitions of the runtime state snapshot interval and the restore
//!   staging quota, their single defaults, the derivation of the quota from the volume that holds
//!   the node database, the group that holds them, and the named environment a runtime is
//!   constructed in.
//! - **Depends on.** The vocabulary's setting classes and state replication's defaults.
//! - **Must not know.** Command-line parsing or the control plane that configures a node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{convert::Infallible, path::PathBuf, time::Duration};

use arch_into::ArchInto as _;
use error_stack::Report;
use fjall::Database;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_dns::DnsResolver;
use nervix_execution::Executor;
use nervix_models::{
    LocalDatabase, LocalDatabaseFailures, NodeCapabilities, Setting, SettingDefinition,
};
use ubyte::ByteUnit;

use crate::ConfiguredFaultInjection;

/// The most unpublished restore checkpoint key and value bytes this node stages. Without an
/// override the node holds the default to the volume that holds its database.
pub struct RestoreStagingMaxBytes;

impl SettingDefinition for RestoreStagingMaxBytes {
    type Class = NodeCapabilities;
    type Value = ByteUnit;
    type Context = ();
    type Error = Infallible;

    const NAME: &'static str = "restore-staging-max-bytes";
    const DERIVATION: Option<&'static str> = Some(
        "without an override, limited by the capacity of the volume that holds the node database",
    );

    fn default_value(_: &()) -> ByteUnit {
        ByteUnit::Gibibyte(128)
    }

    fn validate(_: &ByteUnit, _: &()) -> Result<(), Report<Infallible>> {
        Ok(())
    }
}

/// The settings one runtime is constructed with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeSettings {
    pub data_plane: nervix_models::DataPlaneSettings,
    pub connector_host: super::ConnectorHostSettings,
    pub vm: nervix_vm::VmSettings,
    pub wasm_engine: nervix_wasm::WasmEngineSettings,
    pub udf: nervix_roto::UdfSettings,
    pub inspection: super::StateInspectionSettings,
    pub state_snapshot_interval: Setting<StateSnapshotInterval>,
    pub restore_staging_max_bytes: Setting<RestoreStagingMaxBytes>,
    /// Whether the operator gave the restore staging quota, which the database volume then never
    /// reduces.
    restore_staging_explicit: bool,
}

impl RuntimeSettings {
    /// Resolves each value that is not given through its definition's default.
    pub fn resolve(
        state_snapshot_interval: Option<Duration>,
        restore_staging_max_bytes: Option<ByteUnit>,
    ) -> Result<Self, Report<nervix_models::ClusterParameterError>> {
        Ok(Self {
            data_plane: nervix_models::DataPlaneSettings::default(),
            connector_host: super::ConnectorHostSettings::default(),
            vm: nervix_vm::VmSettings::default(),
            wasm_engine: nervix_wasm::WasmEngineSettings::default(),
            udf: nervix_roto::UdfSettings::default(),
            inspection: super::StateInspectionSettings::default(),
            state_snapshot_interval: Setting::resolve(state_snapshot_interval, &())?,
            restore_staging_max_bytes: Setting::resolve(restore_staging_max_bytes, &())
                .assured("the local restore capability accepts every byte bound"),
            restore_staging_explicit: restore_staging_max_bytes.is_some(),
        })
    }

    /// The immutable engine values this node announces after resolving its local settings.
    pub fn engine_capabilities(&self) -> nervix_models::EngineCapabilities {
        let positive = |value: usize| {
            std::num::NonZeroU64::new(value.arch_into())
                .assured("the engine settings validate positive native capacities")
        };
        nervix_models::EngineCapabilities {
            vm_inline_row_limit: self.vm.inline_row_limit().arch_into(),
            vm_regex_search_cache_bytes: positive(self.vm.regex_search_cache_bytes()),
            vm_dynamic_pattern_cache_capacity: positive(self.vm.dynamic_pattern_cache_capacity()),
            vm_pattern_sets_per_batch: positive(self.vm.pattern_sets_per_batch().get()),
            wasm_stack_bytes: positive(self.wasm_engine.stack_bytes()),
            wasm_memory_reservation_bytes: self.wasm_engine.memory_reservation_bytes(),
            wasm_memory_guard_bytes: self.wasm_engine.memory_guard_bytes(),
            wasm_memory_growth_reservation_bytes: self
                .wasm_engine
                .memory_growth_reservation_bytes(),
            wasm_parallel_compilation: self.wasm_engine.parallel_compilation(),
            udf_watchdog: self.udf.watchdog(),
        }
    }

    pub fn state_snapshot_interval(&self) -> Duration {
        *self.state_snapshot_interval.value()
    }

    /// The restore staging quota the operator gave, if any.
    pub fn requested_restore_staging_max_bytes(&self) -> Option<ByteUnit> {
        if self.restore_staging_explicit {
            Some(*self.restore_staging_max_bytes.value())
        } else {
            None
        }
    }

    /// The restore staging this node holds when its database lives on a volume of
    /// `database_volume`: the operator's quota, or else the smaller of the default quota and the
    /// volume, which a quota beyond it could never be staged on.
    pub fn restore_staging_quota(&self, database_volume: ByteUnit) -> ByteUnit {
        let quota = *self.restore_staging_max_bytes.value();
        if self.restore_staging_explicit {
            quota
        } else {
            std::cmp::min(quota, database_volume)
        }
    }
}

impl Default for RuntimeSettings {
    fn default() -> Self {
        Self::resolve(None, None).assured("the runtime defaults have valid bounds")
    }
}

/// The node services and local paths a runtime is constructed in.
pub(crate) struct RuntimeEnvironment {
    /// The node's bounded execution and transient-memory admission.
    pub(crate) executor: Executor,
    pub(crate) outward_tls: nervix_tls::OutwardTlsPolicy,
    /// The node's resolver, which connectors resolve host names through.
    pub(crate) dns: Option<DnsResolver>,
    /// The node database the runtime persists its state in, absent for a runtime that keeps none.
    pub(crate) db: Option<Database>,
    /// Reports the node database's genuine failures, which stop the node.
    pub(crate) database_failures: LocalDatabaseFailures,
    /// The unpublished restore checkpoint bytes the runtime's state store may stage in that
    /// database, as the node resolved them against the database's volume.
    pub(crate) restore_staging_max_bytes: ByteUnit,
    pub(crate) fault_injection: ConfiguredFaultInjection,
    /// Where the runtime stages local temporary files.
    pub(crate) temp_dir: PathBuf,
    /// The node's handle on the files it owns, which the runtime's snapshot staging uses.
    pub(crate) node_files: crate::node_files::NodeFiles,
    /// How long a listener of this node waits after an accept failed for a reason of its own, the
    /// node's `listener-accept-retry-delay`, which a connector's listening socket takes too.
    pub(crate) listener_accept_retry_delay: Setting<nervix_interconnect::AcceptRetryDelay>,
}

impl RuntimeEnvironment {
    /// An environment with no resolver, no persistence and the default temporary directory, whose
    /// admitted work goes through `executor`. A database a caller adds to it stages up to the
    /// default restore quota, since no volume was measured for it.
    pub(crate) fn transient(executor: Executor) -> Self {
        // Unit tests may put temporary files on a separate volume. Product construction supplies
        // its resolved path instead of using this transient fixture.
        #[cfg(test)]
        let temp_dir = std::env::temp_dir();
        #[cfg(not(test))]
        let temp_dir = PathBuf::from(super::DEFAULT_TEMP_DIR);
        Self {
            executor,
            outward_tls: nervix_tls::OutwardTlsPolicy::default(),
            dns: None,
            db: None,
            database_failures: LocalDatabaseFailures::unowned(LocalDatabase::Node),
            restore_staging_max_bytes: RestoreStagingMaxBytes::default_value(&()),
            fault_injection: ConfiguredFaultInjection::default(),
            temp_dir,
            node_files: crate::node_files::NodeFiles::unowned(),
            listener_accept_retry_delay: Setting::resolve(None, &())
                .assured("the listener accept retry delay's default is positive"),
        }
    }
}

// Cluster policy definitions have one vocabulary owner. These facades hold bootstrap inputs.
pub use nervix_models::StateSnapshotInterval;

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_execution::Executor;
    use ubyte::ByteUnit;

    use super::{RuntimeEnvironment, RuntimeSettings};

    #[test]
    fn an_omitted_restore_staging_quota_is_the_smaller_of_128_gib_and_the_database_volume() {
        let settings = RuntimeSettings::default();
        assert_eq!(settings.requested_restore_staging_max_bytes(), None);
        for (volume, quota) in [
            (ByteUnit::Gibibyte(64), ByteUnit::Gibibyte(64)),
            (ByteUnit::Gibibyte(128), ByteUnit::Gibibyte(128)),
            (ByteUnit::Tebibyte(1), ByteUnit::Gibibyte(128)),
        ] {
            assert_eq!(settings.restore_staging_quota(volume), quota, "{volume}");
        }
    }

    #[test]
    fn an_explicit_restore_staging_quota_is_kept_whatever_the_database_volume() {
        for quota in [
            ByteUnit::Byte(0),
            ByteUnit::Mebibyte(5),
            ByteUnit::Gibibyte(128),
            ByteUnit::Tebibyte(2),
        ] {
            let settings = RuntimeSettings::resolve(None, Some(quota))
                .assured("the runtime settings accept every restore staging quota");
            assert_eq!(settings.requested_restore_staging_max_bytes(), Some(quota));
            for volume in [ByteUnit::Gibibyte(1), ByteUnit::Tebibyte(1)] {
                assert_eq!(settings.restore_staging_quota(volume), quota, "{volume}");
            }
        }
    }

    #[test]
    fn a_transient_runtime_stages_up_to_128_gib_since_no_volume_was_measured() {
        let environment = RuntimeEnvironment::transient(Executor::default());
        assert_eq!(
            environment.restore_staging_max_bytes,
            ByteUnit::Gibibyte(128)
        );
    }
}
