//! What the injection boundary answers in a build without the test harness.
//!
//! Layer: data plane.
//!
//! - **Owns.** The zero-sized injector's answers: nothing is armed, nothing is paused, and every
//!   configured value is used as configured.
//! - **Depends on.** The marker the crate root stores in product structs, and the empty slot an
//!   Iceberg emitter keeps for the harness's hold.
//! - **Must not know.** The harness that replaces it in a test build.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

#[cfg(not(feature = "testing"))]
use std::{net::SocketAddr, time::Duration};

#[cfg(not(feature = "testing"))]
use nervix_interconnect::IncomingByteStream;
#[cfg(not(feature = "testing"))]
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, DomainName, DomainNodeRef, DomainNodeUnitRef,
    EmitterName, IngestorName, ModelKind, ModelName, NodeRef, RelayName, RemoteAckRegistration,
    Unit,
};

#[cfg(not(feature = "testing"))]
use crate::ConfiguredFaultInjection;

#[cfg(not(feature = "testing"))]
impl ConfiguredFaultInjection {
    pub(in crate::runtime) fn run_accepted_processor_input<F: std::future::Future>(
        &self,
        _processor: &DomainNodeRef,
        future: F,
    ) -> F {
        future
    }

    pub(in crate::runtime) async fn pause_processor_partition_install_if_armed(
        &self,
        _domain: &DomainName,
        _processor: &NodeRef,
    ) {
    }

    pub(in crate::runtime) async fn pause_processor_partition_forget_if_armed(
        &self,
        _domain: &DomainName,
        _processor: &NodeRef,
    ) {
    }

    pub(in crate::runtime) async fn pause_state_change_if_armed(&self, _unit: &DomainNodeUnitRef) {}

    pub(in crate::runtime) async fn pause_processor_branch_restore_if_armed(
        &self,
        _domain: &DomainName,
        _processor: &NodeRef,
    ) {
    }

    pub(in crate::runtime) async fn pause_wasm_state_reset_preparation_if_armed(
        &self,
        _domain: &DomainName,
        _processor: &NodeRef,
    ) {
    }

    pub(in crate::runtime) async fn pause_materialized_row_release_if_armed(
        &self,
        _domain: &DomainName,
        _relay: &NodeRef,
    ) {
    }

    pub(in crate::runtime) async fn pause_materialized_row_take_if_armed(
        &self,
        _domain: &DomainName,
        _relay: &NodeRef,
    ) {
    }

    pub(in crate::runtime) async fn pause_materialized_checkpoint_if_armed(
        &self,
        _domain: &DomainName,
        _relay: &ModelName,
    ) {
    }

    pub(in crate::runtime) fn wasm_reset_publication_failure_is_enabled(
        &self,
        _domain: &DomainName,
    ) -> bool {
        false
    }

    pub(in crate::runtime) fn deliver_wasm_reset_publication_failure(&self, _domain: &DomainName) {}

    pub(in crate::runtime) fn take_wasm_reset_publication_authority_loss(
        &self,
        _domain: &DomainName,
    ) -> bool {
        false
    }

    pub(in crate::runtime) async fn pause_ingestor_route_poll_if_armed(
        &self,
        _domain: &DomainName,
        _kind: ModelKind,
        _source: &RelayName,
    ) {
    }

    pub(in crate::runtime) async fn pause_ownership_handoff_flush_if_armed(
        &self,
        _domain: &DomainName,
    ) {
    }

    pub(in crate::runtime) async fn delay_ownership_handoff_checkpoint_read_if_armed(
        &self,
        _domain: &DomainName,
    ) {
    }

    pub(in crate::runtime) fn emitter_should_fail(&self, _emitter: &EmitterName) -> bool {
        false
    }

    pub(in crate::runtime) fn emitter_should_stall(&self, _emitter: &EmitterName) -> bool {
        false
    }

    pub(in crate::runtime) fn ingestor_is_failed(&self, _ingestor: &IngestorName) -> bool {
        false
    }

    pub(in crate::runtime) fn failed_ingestor_recheck(
        &self,
        _ingestor: &IngestorName,
    ) -> Option<Duration> {
        None
    }

    pub(in crate::runtime) fn ingestor_confirmation_delay(
        &self,
        _ingestor: &DomainNodeRef,
    ) -> Option<Duration> {
        None
    }

    pub(in crate::runtime) fn stopped_state_write_delay(
        &self,
        _domain: &DomainName,
        _kind: ModelKind,
        _entity: &ModelName,
    ) -> Option<Duration> {
        None
    }

    pub(in crate::runtime) async fn delay_materialized_dependency_read_if_armed(
        &self,
        _domain: &DomainName,
        _kind: ModelKind,
        _processor: &ModelName,
    ) {
    }

    pub(in crate::runtime) fn record_materialized_wait_if_armed(
        &self,
        _domain: &DomainName,
        _kind: ModelKind,
        _processor: &ModelName,
    ) {
    }

    pub(in crate::runtime) async fn hold_materialized_snapshot_fetch_if_armed(
        &self,
        _node_id: &ClusterNodeName,
        _request_maintenance: impl FnOnce(),
    ) {
    }

    pub(in crate::runtime) fn emitter_client_is_unavailable(&self, _emitter: &EmitterName) -> bool {
        false
    }

    pub(in crate::runtime) fn record_emitter_open(&self, _emitter: &EmitterName) {}

    pub(in crate::runtime) fn iceberg_staging_removal_hold(
        &self,
        _emitter: &EmitterName,
    ) -> nervix_connector_iceberg::ConfiguredStagingRemovalHold {
        nervix_connector_iceberg::ConfiguredStagingRemovalHold::default()
    }

    pub(in crate::runtime) fn take_emitter_connector_stall(
        &self,
        _emitter: &EmitterName,
    ) -> Option<usize> {
        None
    }

    pub(in crate::runtime) fn received_emitter_record_outcome(
        &self,
        _emitter: &EmitterName,
        _records: usize,
        outcome: nervix_connector::PerRecordOutcome<nervix_connector::EmitterRecordId>,
    ) -> nervix_connector::PerRecordOutcome<nervix_connector::EmitterRecordId> {
        outcome
    }

    pub(in crate::runtime) fn listener_bind_addr(
        &self,
        _node_id: &ClusterNodeName,
        configured: SocketAddr,
    ) -> SocketAddr {
        configured
    }

    pub(in crate::runtime) fn state_replicas_skip_first_synchronization(&self) -> bool {
        false
    }

    pub(in crate::runtime) fn state_replicas_decline_offers(&self) -> bool {
        false
    }

    /// Nothing has nodes decline offers in a build without the harness, so nothing ends.
    pub(in crate::runtime) async fn state_replica_offer_declines_ended(&self) {
        std::future::pending::<()>().await;
    }

    pub(in crate::runtime) fn observe_state_replica_readiness(
        &self,
        _replica: &ClusterNodeName,
        _node: &DomainNodeRef,
        _state: nervix_interconnect::RuntimeStateKind,
        _takes_offers: bool,
    ) {
    }

    pub(in crate::runtime) async fn wait_for_held_branch_state_writes(&self) {}

    pub(in crate::runtime) fn wasm_state_reset_fresh_initialization_fails(&self) -> bool {
        false
    }

    pub(in crate::runtime) fn state_replica_installation_fails(&self) -> bool {
        false
    }

    pub(in crate::runtime) fn replicated_branch_lists_are_kept(&self) -> bool {
        false
    }

    pub(in crate::runtime) fn branch_news_is_refused(&self) -> bool {
        false
    }

    pub(in crate::runtime) fn native_metadata_capture_interruption(
        &self,
        _domain: &DomainName,
        _entity: &ModelName,
    ) -> Option<u64> {
        None
    }

    pub(in crate::runtime) fn native_metadata_capture_streamed(
        &self,
        _domain: &DomainName,
        _entity: &ModelName,
    ) {
    }

    pub(in crate::runtime) fn guest_save_capture_interruption(
        &self,
        _domain: &DomainName,
        _entity: &ModelName,
    ) -> Option<u64> {
        None
    }

    pub(in crate::runtime) async fn pause_remote_relay_admission_if_armed(
        &self,
        _domain: &DomainName,
        _branch: Option<&str>,
    ) {
    }

    pub(in crate::runtime) async fn pause_remote_relay_dispatch_if_armed(
        &self,
        _domain: &DomainName,
        _routed: bool,
    ) {
    }

    pub(in crate::runtime) fn fails_remote_acknowledgement_send(
        &self,
        _resolver: &ClusterNodeName,
        _registrar: &ClusterNodeName,
    ) -> bool {
        false
    }

    pub(in crate::runtime) async fn hold_unsent_remote_acknowledgement_if_armed(
        &self,
        _resolver: &ClusterNodeName,
        _record: &RemoteAckRegistration,
    ) {
    }

    pub(in crate::runtime) async fn hold_unapplied_remote_acknowledgement_if_armed(
        &self,
        _resolver: &ClusterNodeName,
        _resolved: &RemoteAckRegistration,
    ) {
    }

    pub(in crate::runtime) async fn hold_replica_acknowledgement_if_armed(
        &self,
        _replica: &ClusterNodeName,
        _owner: &ClusterNodeName,
    ) {
    }

    pub(in crate::runtime) fn observe_undelivered_replica_acknowledgement(
        &self,
        _replica: &ClusterNodeName,
        _owner: &ClusterNodeName,
    ) {
    }

    pub(in crate::runtime) async fn interrupt_started_state_transfer_if_armed(
        &self,
        _receiver: &ClusterNodeName,
        _holder: &ClusterNodeName,
        _from: Unit,
        _into: Unit,
        _body: &IncomingByteStream,
    ) {
    }

    pub(in crate::runtime) fn registrar_live_view_override(
        &self,
        _observer: &ClusterNodeName,
        _missing: &ClusterNodeName,
    ) -> Option<Option<ClusterNodeIncarnation>> {
        None
    }

    pub(in crate::runtime) fn fill_transfer_room_before_decoding_if_armed(
        &self,
        _node_id: &ClusterNodeName,
        _executor: &nervix_execution::Executor,
    ) {
    }

    pub(in crate::runtime) fn fill_transfer_room_before_record_storage_if_armed(
        &self,
        _node_id: &ClusterNodeName,
        _executor: &nervix_execution::Executor,
    ) {
    }

    pub(in crate::runtime) fn register_room_fill_executor(
        &self,
        _node_id: &ClusterNodeName,
        _executor: &nervix_execution::Executor,
    ) {
    }

    pub(in crate::runtime) fn emitter_reads_are_held(&self, _domain: &DomainName) -> bool {
        false
    }

    pub(in crate::runtime) fn emitter_reads_change(
        &self,
        _domain: &DomainName,
        _held: bool,
    ) -> std::future::Pending<()> {
        std::future::pending()
    }

    pub(in crate::runtime) async fn wait_while_relay_forwards_are_held(
        &self,
        _domain: &DomainName,
    ) {
    }

    pub(in crate::runtime) async fn pause_owner_relay_fanout_if_armed(&self, _domain: &DomainName) {
    }

    pub(in crate::runtime) async fn pause_owner_relay_partition_fanout_if_armed(
        &self,
        _domain: &DomainName,
        _relay: &RelayName,
        _unit: Unit,
    ) {
    }

    pub(in crate::runtime) fn mark_owner_relay_fanout_complete(&self, _domain: &DomainName) {}

    pub(in crate::runtime) fn payload_decoding_hold(&self, _codec: &ModelName) -> Option<usize> {
        None
    }

    pub(in crate::runtime) async fn hold_payload_decoding_if_armed(&self, _codec: &ModelName) {}

    pub(in crate::runtime) async fn pause_ingestor_intake_if_armed(
        &self,
        _domain: &DomainName,
        _ingestor: &IngestorName,
    ) {
    }
}
