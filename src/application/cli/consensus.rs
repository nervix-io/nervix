//! The consensus options of the server command line.
//!
//! Layer: edges.
//!
//! - **Owns.** The command-line form of the Raft heartbeat and the Raft log retention bounds, their
//!   conversion into the consensus settings groups, and the rendering of those groups back into
//!   options.
//! - **Depends on.** The consensus settings definitions and the edge's duration and byte forms.
//! - **Must not know.** What consensus does with the values.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::Report;
use nervix_consensus::{
    RaftCoveredLogBytesRetained, RaftCoveredLogEntriesRetained, RaftHeartbeatInterval,
    RaftRetainedLogCap, RaftRetentionBounds, RaftRetentionSettings, RaftSnapshotByteThreshold,
    RaftSnapshotEntryThreshold, RaftTimingError, RaftTimings,
};
use nervix_models::SettingDefinition;

use super::settings::CommandLine;
use crate::application::cli_values::{HumanBytes, HumanDuration};

#[derive(clap::Args, Debug, Clone, PartialEq)]
#[command(next_help_heading = "Consensus")]
pub struct ConsensusArgs {
    #[arg(
        value_name = super::value_kind::DURATION,
        long = RaftHeartbeatInterval::NAME,
        env = "NERVIX_RAFT_HEARTBEAT_INTERVAL",
        default_value_t = HumanDuration(RaftHeartbeatInterval::default_value(&())),
        help = "How often a leader tells its followers it is still leading; a follower stands for \
                election after six to twelve of these without hearing from one"
    )]
    pub raft_heartbeat_interval: HumanDuration,
    #[arg(
        value_name = super::value_kind::COUNT,
        long = RaftSnapshotEntryThreshold::NAME,
        env = "NERVIX_RAFT_SNAPSHOT_ENTRY_THRESHOLD",
        default_value_t = RaftSnapshotEntryThreshold::default_value(&()),
        help = "Committed Raft entries since the last snapshot that start a new one"
    )]
    pub raft_snapshot_entry_threshold: u64,
    #[arg(
        value_name = super::value_kind::BYTES,
        long = RaftSnapshotByteThreshold::NAME,
        env = "NERVIX_RAFT_SNAPSHOT_BYTE_THRESHOLD",
        default_value_t = HumanBytes(RaftSnapshotByteThreshold::default_value(&())),
        help = "Appended Raft log bytes since the last snapshot that start a new one"
    )]
    pub raft_snapshot_byte_threshold: HumanBytes,
    #[arg(
        value_name = super::value_kind::COUNT,
        long = RaftCoveredLogEntriesRetained::NAME,
        env = "NERVIX_RAFT_COVERED_LOG_ENTRIES_RETAINED",
        default_value_t = RaftCoveredLogEntriesRetained::default_value(&()),
        help = "Raft log entries a snapshot covers that the node keeps"
    )]
    pub raft_covered_log_entries_retained: u64,
    #[arg(
        value_name = super::value_kind::BYTES,
        long = RaftCoveredLogBytesRetained::NAME,
        env = "NERVIX_RAFT_COVERED_LOG_BYTES_RETAINED",
        default_value_t = HumanBytes(RaftCoveredLogBytesRetained::default_value(&())),
        help = "Raft log bytes a snapshot covers that the node keeps; whichever covered bound is \
                reached first decides"
    )]
    pub raft_covered_log_bytes_retained: HumanBytes,
    #[arg(
        value_name = super::value_kind::BYTES,
        long = RaftRetainedLogCap::NAME,
        env = "NERVIX_RAFT_RETAINED_LOG_CAP",
        default_value_t = HumanBytes(RaftRetainedLogCap::default_value(&())),
        help = "Retained Raft log bytes above which new mutations wait for reclamation"
    )]
    pub raft_retained_log_cap: HumanBytes,
}

impl ConsensusArgs {
    pub(super) fn timings(&self) -> Result<RaftTimings, Report<RaftTimingError>> {
        RaftTimings::resolve(Some(self.raft_heartbeat_interval.0))
    }

    pub(super) fn retention(
        &self,
    ) -> Result<RaftRetentionSettings, Report<nervix_consensus::RaftOperationError>> {
        RaftRetentionSettings::resolve(RaftRetentionBounds {
            snapshot_entry_threshold: Some(self.raft_snapshot_entry_threshold),
            snapshot_byte_threshold: Some(self.raft_snapshot_byte_threshold.0),
            covered_entries_retained: Some(self.raft_covered_log_entries_retained),
            covered_bytes_retained: Some(self.raft_covered_log_bytes_retained.0),
            retained_log_cap: Some(self.raft_retained_log_cap.0),
        })
    }

    pub(super) fn from_settings(timings: &RaftTimings, retention: &RaftRetentionSettings) -> Self {
        Self {
            raft_heartbeat_interval: HumanDuration(timings.heartbeat_interval()),
            raft_snapshot_entry_threshold: *retention.snapshot_entry_threshold.value(),
            raft_snapshot_byte_threshold: HumanBytes(*retention.snapshot_byte_threshold.value()),
            raft_covered_log_entries_retained: *retention.covered_entries_retained.value(),
            raft_covered_log_bytes_retained: HumanBytes(*retention.covered_bytes_retained.value()),
            raft_retained_log_cap: HumanBytes(*retention.retained_log_cap.value()),
        }
    }

    pub(super) fn render(&self, command_line: &mut CommandLine) {
        command_line.option(RaftHeartbeatInterval::NAME, self.raft_heartbeat_interval);
        command_line.option(
            RaftSnapshotEntryThreshold::NAME,
            self.raft_snapshot_entry_threshold,
        );
        command_line.option(
            RaftSnapshotByteThreshold::NAME,
            self.raft_snapshot_byte_threshold,
        );
        command_line.option(
            RaftCoveredLogEntriesRetained::NAME,
            self.raft_covered_log_entries_retained,
        );
        command_line.option(
            RaftCoveredLogBytesRetained::NAME,
            self.raft_covered_log_bytes_retained,
        );
        command_line.option(RaftRetainedLogCap::NAME, self.raft_retained_log_cap);
    }
}
