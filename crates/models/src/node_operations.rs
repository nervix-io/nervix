//! Class-typed operational capacity of one concrete node run.
//!
//! Layer: vocabulary.
//! - **Owns.** Immutable control-plane, session, client-link, trace export and web console
//!   capability declarations and claims, and the fixed bounds every client shares: the longest
//!   wait a client takes and the largest restore chunk.
//! - **Depends on.** Setting classes, scalar values and validated serialization.
//! - **Must not know.** Machines, command lines, consensus, transports or graph execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        vocabulary,
        reason = "owns immutable operational capability vocabulary"
    )
)]

use std::{num::NonZeroU64, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{NodeCapabilities, Setting, SettingDefinition, settings::archive};

/// The longest wait a client takes: a deadline or backoff of the Rust client, the deadline of a
/// host library's cancellation token, and every wait of the web console.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the client library and node settings chapters bound every client deadline, \
                  backoff and wait at 24 hours"
    )
)]
pub const LONGEST_CLIENT_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// The most archive bytes a client sends in one restore frame. A stream's chunk is the smaller of
/// this and half the session frame limit the leader announced, from the Rust client and the web
/// console alike, and the console counts the restore frames it keeps queued in chunks this large.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the backup and restore chapter's limits cap restore chunks from the Rust client \
                  and the console alike at 256 KiB, or half the session frame when that is smaller"
    )
)]
pub const LARGEST_RESTORE_CHUNK_BYTES: u32 = 256 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NodeOperationalError {
    #[error("{setting} must be positive and at most {maximum:?}, found {value:?}")]
    Duration {
        setting: &'static str,
        value: Duration,
        maximum: Duration,
    },
    #[error("{setting} must be at most {maximum}, found {value}")]
    Count {
        setting: &'static str,
        value: u64,
        maximum: u64,
    },
    #[error("{setting} must be greater than zero")]
    NonPositive { setting: &'static str },
    #[error("invalid session bounds")]
    SessionBounds,
    #[error("session-queue-memory-bytes must hold a maximum-sized frame on each lane")]
    QueueMemory,
    #[error("the derived session queue capacity exceeds the supported channel capacity")]
    QueueCapacity,
    #[error("session-subscription-rows-per-frame must not exceed session-collection-entries")]
    SubscriptionRows,
    #[error("{setting} must be between 0 and 1, found {ratio}")]
    SampleRatio {
        setting: &'static str,
        ratio: SampleRatio,
    },
    #[error("{batch_setting} ({batch}) must not exceed {queue_setting} ({queue})")]
    TraceExportBatch {
        batch_setting: &'static str,
        batch: u64,
        queue_setting: &'static str,
        queue: u64,
    },
    #[error(
        "{setting} must be a whole number of milliseconds from {minimum:?} through {maximum:?}, \
         found {value:?}"
    )]
    WebConsoleWait {
        setting: &'static str,
        value: Duration,
        minimum: Duration,
        maximum: Duration,
    },
    #[error("{setting} ({value:?}) must be at least {first_setting} ({first:?})")]
    WebConsoleBackoffCeiling {
        setting: &'static str,
        value: Duration,
        first_setting: &'static str,
        first: Duration,
    },
}

fn validate_duration(
    name: &'static str,
    value: Duration,
) -> Result<(), Report<NodeOperationalError>> {
    let maximum = Duration::from_secs(u64::from(u32::MAX));
    if value.is_zero() || value > maximum {
        return Err(Report::new(NodeOperationalError::Duration {
            setting: name,
            value,
            maximum,
        }));
    }
    Ok(())
}

/// Counts fit the channel and semaphore representations on every supported target.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "portable bounded channels reserve three high usize bits for their state"
    )
)]
const MAX_CHANNEL_CAPACITY: u64 = 0x1fff_ffff;

fn validate_count(
    name: &'static str,
    value: NonZeroU64,
) -> Result<(), Report<NodeOperationalError>> {
    if value.get() > MAX_CHANNEL_CAPACITY {
        return Err(Report::new(NodeOperationalError::Count {
            setting: name,
            value: value.get(),
            maximum: MAX_CHANNEL_CAPACITY,
        }));
    }
    Ok(())
}

macro_rules! capability_value_type {
    (Duration) => {
        Duration
    };
    (Count) => {
        NonZeroU64
    };
}

macro_rules! capability_text {
    ($value:expr, Duration) => {
        crate::timing_text(*$value)
    };
    ($value:expr, Count) => {
        $value.to_string()
    };
}

macro_rules! capability_definition {
    ($definition:ident, $name:literal, Duration, $default:expr) => {
        pub struct $definition;
        impl $definition {
            pub const DEFAULT: Duration = $default;
        }
        impl SettingDefinition for $definition {
            type Class = NodeCapabilities;
            type Value = Duration;
            type Context = ();
            type Error = NodeOperationalError;
            const NAME: &'static str = $name;
            const DERIVATION: Option<&'static str> = None;
            fn default_value(_: &()) -> Duration {
                Self::DEFAULT
            }
            fn validate(value: &Duration, _: &()) -> Result<(), Report<Self::Error>> {
                validate_duration(Self::NAME, *value)
            }
        }
    };
    ($definition:ident, $name:literal, Count, $default:expr) => {
        pub struct $definition;
        impl $definition {
            pub const DEFAULT: u64 = $default;
        }
        impl SettingDefinition for $definition {
            type Class = NodeCapabilities;
            type Value = NonZeroU64;
            type Context = ();
            type Error = NodeOperationalError;
            const NAME: &'static str = $name;
            const DERIVATION: Option<&'static str> = None;
            fn default_value(_: &()) -> NonZeroU64 {
                NonZeroU64::new(Self::DEFAULT).assured("the definition's default count is positive")
            }
            fn validate(value: &NonZeroU64, _: &()) -> Result<(), Report<Self::Error>> {
                validate_count(Self::NAME, *value)
            }
        }
    };
}

macro_rules! capability_group {
    ($group:ident, $values:ident { $($field:ident: $definition:ident => ($name:literal, $kind:ident, $default:expr),)+ }) => {
        $(capability_definition!($definition, $name, $kind, $default);)+

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
        #[serde(deny_unknown_fields)]
        pub struct $group {
            $(#[serde(with = "archive")] #[rkyv(with = archive::ValidatedSetting)] $field: Setting<$definition>,)+
        }

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct $values { $(pub $field: Option<capability_value_type!($kind)>,)+ }

        impl $group {
            pub fn resolve(values: $values) -> Result<Self, Report<NodeOperationalError>> {
                Ok(Self { $($field: Setting::resolve(values.$field, &())?,)+ })
            }
            $(pub fn $field(&self) -> capability_value_type!($kind) { *self.$field.value() })+
            pub fn values(&self) -> $values {
                $values { $($field: Some(self.$field()),)+ }
            }
            pub fn described(&self) -> Vec<(&'static str, String)> {
                vec![$(($definition::NAME, capability_text!(self.$field.value(), $kind)),)+]
            }
        }
        impl Default for $group {
            fn default() -> Self {
                Self::resolve($values::default()).assured("each capability definition declares a valid default")
            }
        }
    };
}

capability_group! {
    ControlPlaneCapabilities, ControlPlaneCapabilityValues {
        membership_interval: MembershipReconcileInterval => ("control-plane-membership-interval", Duration, Duration::from_secs(1)),
        scheduling_interval: SchedulingReconcileInterval => ("control-plane-scheduling-interval", Duration, Duration::from_secs(1)),
        resource_replication_retry_interval: ResourceReplicationRetryInterval => ("control-plane-resource-replication-retry-interval", Duration, Duration::from_secs(1)),
        health_probe_interval: HealthProbeInterval => ("control-plane-health-probe-interval", Duration, Duration::from_secs(1)),
        leadership_sync_retry: LeadershipSyncRetry => ("control-plane-leadership-sync-retry", Duration, Duration::from_millis(250)),
        runtime_state_retry_interval: RuntimeStateRetryInterval => ("control-plane-runtime-state-retry-interval", Duration, Duration::from_millis(500)),
        transaction_sweep_interval: TransactionSweepInterval => ("control-plane-transaction-sweep-interval", Duration, Duration::from_millis(250)),
        restore_staging_sweep_interval: RestoreStagingSweepInterval => ("control-plane-restore-staging-sweep-interval", Duration, Duration::from_secs(1)),
        transaction_recovery_concurrency: TransactionRecoveryConcurrency => ("control-plane-transaction-recovery-concurrency", Count, 8),
        resource_replication_concurrency: ResourceReplicationConcurrency => ("control-plane-resource-replication-concurrency", Count, 4),
        entity_gate_release_retry_interval: EntityGateReleaseRetryInterval => ("control-plane-entity-gate-release-retry-interval", Duration, Duration::from_millis(100)),
        entity_gate_engagement_retry_interval: EntityGateEngagementRetryInterval => ("control-plane-entity-gate-engagement-retry-interval", Duration, Duration::from_millis(100)),
        transaction_application_retry_interval: TransactionApplicationRetryInterval => ("control-plane-transaction-application-retry-interval", Duration, Duration::from_millis(100)),
        domain_clock_progress_retry_interval: DomainClockProgressRetryInterval => ("control-plane-domain-clock-progress-retry-interval", Duration, Duration::from_millis(200)),
        domain_clock_authority_retry_interval: DomainClockAuthorityRetryInterval => ("control-plane-domain-clock-authority-retry-interval", Duration, Duration::from_millis(200)),
        backup_retry_interval: BackupRetryInterval => ("control-plane-backup-retry-interval", Duration, Duration::from_millis(50)),
        restore_admission_wait: RestoreAdmissionWait => ("control-plane-restore-admission-wait", Duration, Duration::from_secs(30)),
        restore_admission_retry_interval: RestoreAdmissionRetryInterval => ("control-plane-restore-admission-retry-interval", Duration, Duration::from_millis(50)),
        model_inspection_timeout: ModelInspectionTimeout => ("control-plane-model-inspection-timeout", Duration, Duration::from_secs(30)),
        kafka_partition_watch_interval: LeaderKafkaPartitionWatchInterval => ("control-plane-kafka-partition-watch-interval", Duration, Duration::from_secs(1)),
        tls_reload_interval: InterconnectTlsReloadInterval => ("interconnect-tls-reload-interval", Duration, Duration::from_secs(1)),
        storage_keys_reload_interval: StorageKeysReloadInterval => ("storage-keys-reload-interval", Duration, Duration::from_secs(10)),
        storage_keys_max_document_bytes: StorageKeysMaxDocumentBytes => ("storage-keys-max-document-bytes", Count, 16 * 1024 * 1024),
        storage_keys_max_entries: StorageKeysMaxEntries => ("storage-keys-max-entries", Count, 100_000),
        authentication_attempts_per_second: AuthenticationAttemptsPerSecond => ("authentication-attempts-per-second", Count, 10),
    }
}

capability_group! {
    ClientLinkCapabilities, ClientLinkCapabilityValues {
        heartbeat_interval: ClientLinkHeartbeatInterval => ("client-link-heartbeat-interval", Duration, Duration::from_secs(2)),
        producer_open_timeout: ClientProducerLinkOpenTimeout => ("client-link-producer-open-timeout", Duration, Duration::from_secs(20)),
        consumer_open_timeout: ClientConsumerLinkOpenTimeout => ("client-link-consumer-open-timeout", Duration, Duration::from_secs(20)),
        producer_answer_capacity: ClientProducerLinkAnswerCapacity => ("client-link-producer-answer-capacity", Count, 64),
        consumer_answer_capacity: ClientConsumerLinkAnswerCapacity => ("client-link-consumer-answer-capacity", Count, 64),
        consumer_writer_capacity: ClientConsumerLinkWriterCapacity => ("client-link-consumer-writer-capacity", Count, 64),
    }
}

/// The sender's validated cadence, announced once when a link opens.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct AnnouncedLinkHeartbeat(
    #[serde(with = "archive")]
    #[rkyv(with = archive::ValidatedSetting)]
    Setting<ClientLinkHeartbeatInterval>,
);

impl AnnouncedLinkHeartbeat {
    pub fn new(interval: Duration) -> Result<Self, Report<NodeOperationalError>> {
        Setting::new(interval, &()).map(Self)
    }

    pub fn interval(self) -> Duration {
        *self.0.value()
    }

    pub fn silence_limit(self) -> Duration {
        let limit = nervix_primitives::expect_lint!(
            nervix::hidden_tunable,
            "a link's silence limit stays five announced heartbeat intervals until its repair task \
             declares it https://app.clickup.com/t/86bd8j4cy",
            self.interval().checked_mul(5)
        );
        limit.assured("the supported cadence bound fits five peer heartbeat intervals")
    }
}

impl ClientLinkCapabilities {
    pub fn announced_heartbeat(&self) -> AnnouncedLinkHeartbeat {
        AnnouncedLinkHeartbeat(self.heartbeat_interval)
    }
}

mod session;
pub use session::*;
mod traces;
pub use traces::*;
mod web_console;
pub use web_console::*;

/// Required operational values of one incarnation; no stored field has a default.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(deny_unknown_fields)]
pub struct NodeOperationalCapabilities {
    pub control_plane: ControlPlaneCapabilities,
    pub session: SessionCapabilities,
    pub links: ClientLinkCapabilities,
    pub traces: TraceExportCapabilities,
    pub web_console: WebConsoleCapabilities,
}

impl NodeOperationalCapabilities {
    pub fn described(&self) -> Vec<(&'static str, String)> {
        let mut values = self.control_plane.described();
        values.extend(self.session.described());
        values.extend(self.links.described());
        values.extend(self.traces.described());
        values.extend(self.web_console.described());
        values
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_preserve_the_session_queue_and_download_capacities() {
        let capabilities = NodeOperationalCapabilities::default();
        assert_eq!(capabilities.session.queue_capacity(), 16);
        assert_eq!(capabilities.session.download_capacity(), 4);
        assert_eq!(
            capabilities.links.announced_heartbeat().silence_limit(),
            Duration::from_secs(10)
        );
    }

    #[test]
    fn dependent_session_defaults_follow_the_validated_inputs() {
        let capabilities = SessionCapabilities::resolve(SessionCapabilityValues {
            bounds: SessionBoundValues {
                frame_bytes: NonZeroU64::new(1 << 20),
                transfer_bytes: NonZeroU64::new(100 << 20),
                collection_entries: NonZeroU64::new(8),
                ..Default::default()
            },
            ..Default::default()
        })
        .expect("the inputs satisfy each relationship");
        assert_eq!(capabilities.bounds().string_bytes().get(), 100 << 20);
        assert_eq!(capabilities.subscription_rows_per_frame().get(), 8);
        assert_eq!(capabilities.queue_capacity(), 64);
        assert_eq!(capabilities.download_capacity(), 16);
    }

    #[test]
    fn session_memory_and_rows_are_checked_before_becoming_capabilities() {
        let error = SessionCapabilities::resolve(SessionCapabilityValues {
            queue_memory_bytes: NonZeroU64::new(1),
            ..Default::default()
        })
        .expect_err("each lane must hold a frame");
        assert_eq!(error.current_context(), &NodeOperationalError::QueueMemory);
        let error = SessionCapabilities::resolve(SessionCapabilityValues {
            bounds: SessionBoundValues {
                collection_entries: NonZeroU64::new(8),
                ..Default::default()
            },
            subscription_rows_per_frame: NonZeroU64::new(9),
            ..Default::default()
        })
        .expect_err("a frame's rows stay within its entry bound");
        assert_eq!(
            error.current_context(),
            &NodeOperationalError::SubscriptionRows
        );
        assert!(AnnouncedLinkHeartbeat::new(Duration::ZERO).is_err());
    }
}
