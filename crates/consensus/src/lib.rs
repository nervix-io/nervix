//! Raft replication of the control-plane state a Nervix cluster agrees on.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The log store, the state machine over the replicated state, snapshotting, leadership
//!   observation, granting operation capabilities, and the rkyv Raft protocol carried between
//!   peers.
//! - **Depends on.** The vocabulary for the state it replicates, `fjall` for storage, and the
//!   authenticated interconnect for peer transport.
//! - **Must not know.** What the replicated state means. Domain lifecycle, transactions, validation
//!   and scheduling belong above; this crate agrees on values and hands them back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "Raft log, snapshot and control-plane replication ownership is outside graph \
                  processing"
    )
)]

#[cfg(test)]
#[global_allocator]
static TEST_ALLOCATIONS: alloc_count::AllocCounter = alloc_count::AllocCounter(std::alloc::System);

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use fjall::{Database, Keyspace};
use futures_util::StreamExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{HandlerRegistrationError, Transport};
use nervix_models::{
    AdmissionVerdict, AdmissionVerdicts, ClusterNodeIdentity, ClusterNodeIncarnation,
    ClusterNodeName, ClusterParameterRecord, ClusterParameterValues, ClusterSchedule,
    CommittedNodeRecord, DomainClockAuthority, DomainName, DomainSchedule, DomainState,
    DomainStatus, DomainWrites, NodeCapabilityRecord, NodeEndpoint, NodePrerequisites, NodeRecord,
    NodeServiceUrl, NodeUnitRef, PrerequisiteMismatch, ResourceId, ResourceName,
    ResourceNodeStatus, ResourceUpload, ResourceUploadKey, ResourceVersion, ResourceVersionStatus,
    Statement, TransactionImpactReport, UnitRecord, UserAccountId, UserDirectoryBootstrap,
    UserName,
};
use nervix_primitives::{
    sync::{
        Arc, Mutex as AsyncMutex, StdArc,
        atomic::{AtomicU64, Ordering},
        blocking::Mutex,
        broadcast, watch,
    },
    task::JoinHandle,
    time::{Instant, timeout},
};
use nervix_recovery::Discarded as _;
pub use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{
    BasicNode, ChangeMembers, Config, LogId, Raft, RaftNetworkFactory, Snapshot, SnapshotMeta,
    StoredMembership, Vote,
    error::{ClientWriteError, InitializeError, RPCError, RaftError, StreamingError},
    metrics::RaftMetrics,
    network::{RPCOption, RaftNetworkV2},
    type_config::{
        alias::{CommittedLeaderIdOf, EntryOf, LeaderIdOf},
        async_runtime::watch::WatchReceiver,
    },
};
use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Place, Serialize as RkyvSerialize,
    rancor::Fallible,
    ser::{Allocator, Writer},
    vec::{ArchivedVec, VecResolver},
    with::{ArchiveWith, DeserializeWith, SerializeWith},
};
use serde::{Deserialize, Serialize};
use sorted_vec::SortedSet;
use thiserror::Error;
use tracing::{debug, info, warn};

mod announcements;
#[cfg(test)]
mod announcements_tests;
mod append_submission_fault;
mod application_hold;
#[cfg(test)]
mod archive_count_tests;
mod cluster_identity;
mod cluster_parameters;
mod command_execution;
mod committed_unit;
pub use committed_unit::{AppliedUnit, CommittedUnit};
mod continuation_secret;
mod credential_sessions;
pub use credential_sessions::{CredentialRevocation, UserAuthentication};
use nervix_models::CommandExecutionReference;
mod licensing;
pub use licensing::{
    ActivationBinding, ActivationState, AwaitingLicenseRelease, ClusterLicensingState,
    CommittedLicenseTransitions, CommittedTransition, LICENSING_SERVICE, LicenseDecisionError,
    LicenseVerification, LicensingEnvironment, LicensingMode, LicensingRecord, LicensingSnapshot,
    PreparedLicensingRequest, ReceivedLicenseDecision, ReleaseConfirmation, ReleaseState,
    StoredDecision, StoredDecisionOperation, StoredLicenseTransitions, StoredTrustDocument,
    VerifiedLicenseDecision,
};
mod membership_retry;
mod node_losses;
mod node_records;
mod run_admissions;
#[cfg(any(test, feature = "testing"))]
pub use append_submission_fault::AppendSubmissionFailure;
use append_submission_fault::AppendSubmissionFault;
#[cfg(feature = "testing")]
use append_submission_fault::AppendSubmissionFaults;
#[cfg(feature = "testing")]
use application_hold::ApplicationHold;
pub use cluster_identity::{
    ClusterIdentity, ClusterIdentityError, ClusterIdentityRecord, ClusterKeyRotation,
    ClusterSigner, PendingClusterKey,
};
pub use cluster_parameters::ClusterParameterPlanningInputs;
pub use continuation_secret::{
    CONTINUATION_KEY_LEN, CONTINUATION_SECRET_LEN, ContinuationSecret, ContinuationSecretBytes,
};
use local_database::LocalDatabaseResultExt as _;
pub use membership_retry::MembershipRetry;
pub use node_losses::{LedMembers, NodeLossRefusal, RecordedMember};
pub use node_records::CommittedNodeObservations;
pub use run_admissions::{RunAdmissionDecisionFence, RunAdmissionRefusal};
mod committed_domain;
pub use committed_domain::CommittedDomain;
mod connectivity_fault;
mod domain_change;
mod domain_mutation;
mod domain_pause_recovery;
mod domain_start;
#[cfg(all(test, feature = "shuttle"))]
mod domain_stop_shuttle_tests;
mod durable_batch;
mod leader_catch_up;
mod leadership;
mod lease_refusal;
mod local_database;
mod membership_admission;
mod membership_interruption;
#[cfg(feature = "testing")]
pub use membership_interruption::InterruptedMembership;
use membership_interruption::MembershipInterruption;
mod partition_topology;
#[cfg(test)]
mod planning_parameter_fence_tests;
mod raft_record;
mod records;
#[cfg(test)]
mod repeated_preview_tests;
mod replication;
mod restore;
mod user_directory;
pub use user_directory::UserDirectoryReadError;
mod retention;
mod runtime_admission_read;
pub use runtime_admission_read::RuntimeAdmissionReadError;
mod hostname_owners;
mod schedule_records;
mod settings;
mod snapshot;
mod topology_watch;
mod write_readiness;
pub use command_execution::{
    CommandExecution, CommandExecutionAdmissionError, CommandExecutionAdmissionPolicy,
    CommandExecutionDiagnostic, CommandExecutionDisposition, CommandExecutionEffect,
    CommandExecutionHistory, CommandExecutionPreviewStale, CommandExecutionReconciliation,
    CommandExecutionRequestConflict, CommandExecutionResult, CommandExecutionState,
    CommandExecutionStatementDisposition, CommandExecutionStatementResult,
    CommandExecutionTransactionOperation, CommandExecutionTransactionRequest,
    CommandExecutionTransactionStatus, CommandExecutionTransactionTarget, DiagnosticSpan,
    LicensingCommandOutcome, RecordedBackupArchive,
};
use domain_change::validate_same_reads;
pub use domain_change::{
    CountedNodes, DomainChange, DomainPlanningInputs, DomainReadConflict, DomainReads,
    DomainRecords,
};
pub use domain_mutation::{
    DomainMutationError, DomainMutationLease, DomainMutationOwner, DomainMutationRecoveryFence,
};
pub use domain_pause_recovery::OrphanedPauseRecovery;
pub use domain_start::{DomainStart, DomainStartClock, DomainStartControl, DomainStartRefusal};
use leader_catch_up::OpenedLog;
pub use leadership::LeadershipObservation;
use lease_refusal::LeaseRefusal;
#[cfg(feature = "testing")]
use lease_refusal::NamedWrite;
#[cfg(any(test, feature = "testing"))]
pub use lease_refusal::{CommandWrite, LicensingWrite};
pub use restore::{
    RestoreExecution, RestoreStateInstallationError, RestoreStateRetention, RestoreStepEffect,
    RestoredResource,
};
pub use retention::RaftRetentionPolicy;
pub use schedule_records::DomainWriteError;
use schedule_records::ScheduleRecords;
pub use settings::{
    ApiBatchCapacity, ApiChannelCapacity, AppendBatchEntries, AppendIdleBound,
    ConsensusEventCapacity, ELECTION_TIMEOUT_MAX_HEARTBEATS, ELECTION_TIMEOUT_MIN_HEARTBEATS,
    MembershipMutationTimeout, MembershipStepDownDelay, NotificationChannelCapacity,
    OutstandingAppendBatches, OutstandingAppendBytes, PurgeBatchEntries, RAFT_LOG_DURABILITY,
    RaftCoveredLogBytesRetained, RaftCoveredLogEntriesRetained, RaftHeartbeatInterval,
    RaftOperationError, RaftOperationSettings, RaftOperationValues, RaftRetainedLogCap,
    RaftRetentionBounds, RaftRetentionSettings, RaftSnapshotByteThreshold,
    RaftSnapshotEntryThreshold, RaftTimingError, RaftTimings, ReplicationBackoff,
    ReplicationBackoffMaximum, RetentionAdmissionTimeout, SnapshotTransferTimeout,
    StateMachineChannelCapacity,
};
pub use snapshot::{SealedSnapshot, SnapshotRetention};
pub use topology_watch::RaftTopologyWatcher;
pub use write_readiness::WritableTenure;
mod storage;
mod storage_fault;
mod transaction_plan;
mod transaction_report;

use records::{Records, ResourceRecords};
use replication::AppendPath;
#[cfg(test)]
use storage::FjallLogReader;
use storage::FjallStore;
#[cfg(test)]
mod topology_tests;
mod transaction;
mod transaction_records;
#[cfg(test)]
mod transaction_records_tests;
mod transaction_retention;
#[cfg(test)]
mod transaction_retention_tests;
use connectivity_fault::ConnectivityFault;
use domain_mutation::DomainMutationAdmission;
#[cfg(any(test, feature = "testing"))]
pub use storage_fault::{StorageBoundary, StorageFault, StoragePause};
use transaction_report::TransactionReportRecords;
mod entity_labels;
mod operation_resolution;
mod placement_progress;
pub use entity_labels::{
    EntityLabelReadError, EntityLabelTransactionSnapshot, EntityLabelWriteError,
};
pub use operation_resolution::{OperationResolutionOutcome, StopRequestWithdrawal};
pub use placement_progress::{PlacementProposalBlock, PlacementProposalProgress};
mod wire;

pub use transaction::{
    FinishedTransaction, PublishedTransactionDrop, ReplicatedTransaction, TransactionActivity,
    TransactionApplicationOutcome, TransactionApplyingStep, TransactionCommandResult,
    TransactionCommitAdmissionFailure, TransactionCommitAdvance, TransactionCommitPlan,
    TransactionCommitPlanHeader, TransactionCommitPlanStep, TransactionCommitProgress,
    TransactionCommitStepKind, TransactionDiagnostic, TransactionEntityGatePlan,
    TransactionModelTransition, TransactionMutationError, TransactionMutationResponse,
    TransactionOutcome, TransactionQueueAdmission, TransactionQueueLimits, TransactionQueueRequest,
    TransactionState, TransactionStatement, TransactionStatementRequest, TransactionStepEffect,
    TransactionStepResult,
};
pub use transaction_plan::{
    FrozenTransactionCommitStep, TransactionCommitAdmissionPlan, TransactionCommitPlanReadError,
    TransactionCommitPlanStoreError, TransactionScheduleEligibility,
};
pub use transaction_report::{
    TransactionReportArchive, TransactionReportArchiveError, TransactionReportReadError,
    TransactionReportStoreError,
};

/// A sorted set archived as a vector so vocabulary types need no second archived ordering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
#[serde(transparent)]
struct PlanningInputSet<T: Ord>(#[rkyv(with = PlanningInputSetAsVec)] SortedSet<T>);

#[derive(Debug)]
struct PlanningInputSetAsVec;

impl<T> ArchiveWith<SortedSet<T>> for PlanningInputSetAsVec
where
    T: Archive + Ord,
{
    type Archived = ArchivedVec<T::Archived>;
    type Resolver = VecResolver;

    fn resolve_with(field: &SortedSet<T>, resolver: Self::Resolver, out: Place<Self::Archived>) {
        ArchivedVec::resolve_from_len(field.len(), resolver, out);
    }
}

impl<T, S> SerializeWith<SortedSet<T>, S> for PlanningInputSetAsVec
where
    T: RkyvSerialize<S> + Ord,
    S: Fallible + Allocator + Writer + ?Sized,
{
    fn serialize_with(
        field: &SortedSet<T>,
        serializer: &mut S,
    ) -> Result<Self::Resolver, S::Error> {
        ArchivedVec::<T::Archived>::serialize_from_iter::<T, _, _>(field.iter(), serializer)
    }
}

impl<T, D> DeserializeWith<ArchivedVec<T::Archived>, SortedSet<T>, D> for PlanningInputSetAsVec
where
    T: Archive + Ord,
    T::Archived: RkyvDeserialize<T, D>,
    D: Fallible + ?Sized,
{
    fn deserialize_with(
        field: &ArchivedVec<T::Archived>,
        deserializer: &mut D,
    ) -> Result<SortedSet<T>, D::Error> {
        let mut values = SortedSet::new();
        for archived in field.iter() {
            values.find_or_insert(archived.deserialize(deserializer)?);
        }
        Ok(values)
    }
}

impl<T: Ord> PlanningInputSet<T> {
    fn as_slice(&self) -> &[T] {
        &self.0
    }

    fn contains(&self, value: &T) -> bool {
        self.0.contains(value)
    }
}

impl<T: Ord> FromIterator<T> for PlanningInputSet<T> {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        Self(values.into_iter().collect())
    }
}

impl<'de, T> Deserialize<'de> for PlanningInputSet<T>
where
    T: Deserialize<'de> + Ord,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let values = Vec::<T>::deserialize(deserializer)?;
        Ok(Self(values.into_iter().collect()))
    }
}

/// The resource inputs from one domain that can affect a control-plane plan.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DomainResourcePlanningInputs {
    catalog: BTreeMap<ResourceName, nervix_models::EntityLabels>,
    completed_versions: PlanningInputSet<ResourceId>,
}

impl DomainResourcePlanningInputs {
    pub fn catalog(&self) -> &BTreeMap<ResourceName, nervix_models::EntityLabels> {
        &self.catalog
    }

    pub fn completed_versions(&self) -> &[ResourceId] {
        self.completed_versions.as_slice()
    }

    /// Holds `resource` with `labels` in the catalog, as creating it or editing its labels does.
    fn insert_catalog_entry(
        &mut self,
        resource: ResourceName,
        labels: nervix_models::EntityLabels,
    ) {
        self.catalog.insert(resource, labels);
    }
}

/// Membership and operator eligibility inputs consumed by schedule decisions.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ScheduleTopologyInputs {
    members: PlanningInputSet<ClusterNodeName>,
    voters: PlanningInputSet<ClusterNodeName>,
    cordoned: PlanningInputSet<ClusterNodeName>,
    records: BTreeMap<ClusterNodeName, CommittedNodeRecord>,
    lost_runs: PlanningInputSet<ClusterNodeIdentity>,
}

impl ScheduleTopologyInputs {
    /// The committed record of every member that has one.
    pub fn records(&self) -> &BTreeMap<ClusterNodeName, CommittedNodeRecord> {
        &self.records
    }

    /// The recorded runs of members that the leader recorded lost, in node order.
    pub fn lost_runs(&self) -> &[ClusterNodeIdentity] {
        self.lost_runs.as_slice()
    }

    pub fn members(&self) -> &[ClusterNodeName] {
        self.members.as_slice()
    }

    pub fn voters(&self) -> &[ClusterNodeName] {
        self.voters.as_slice()
    }

    pub fn cordoned(&self) -> &[ClusterNodeName] {
        self.cordoned.as_slice()
    }
}

/// The topology a decision's own tests state directly, without a consensus state behind it.
#[cfg(feature = "testing")]
impl ScheduleTopologyInputs {
    /// A topology whose members are exactly `voters`, with no record, cordon or verdict.
    pub fn of_voters(voters: impl IntoIterator<Item = ClusterNodeName>) -> Self {
        let voters: PlanningInputSet<ClusterNodeName> = voters.into_iter().collect();
        Self {
            members: voters.clone(),
            voters,
            cordoned: [].into_iter().collect(),
            records: BTreeMap::new(),
            lost_runs: [].into_iter().collect(),
        }
    }

    /// The topology with `learner` as a member that does not vote.
    pub fn with_learner(mut self, learner: ClusterNodeName) -> Self {
        self.members = self.members.0.into_iter().chain([learner]).collect();
        self
    }

    /// The topology with `committed` as its node's record.
    pub fn with_record(mut self, committed: CommittedNodeRecord) -> Self {
        let node = committed.record.identity().node_id().clone();
        self.records.insert(node, committed);
        self
    }

    /// The topology with `node` cordoned.
    pub fn with_cordon(mut self, node: ClusterNodeName) -> Self {
        self.cordoned = self.cordoned.0.into_iter().chain([node]).collect();
        self
    }

    /// The topology with `run` recorded lost.
    pub fn with_lost_run(mut self, run: ClusterNodeIdentity) -> Self {
        self.lost_runs = self.lost_runs.0.into_iter().chain([run]).collect();
        self
    }
}

/// Domain-owned authoritative inputs and the detailed resource state captured from one
/// state-machine read for transaction planning.
#[derive(Debug, Clone)]
pub struct TransactionControlSnapshot {
    pub planning_inputs: DomainPlanningInputs,
    pub resources: ResourceVersionStatus,
    /// The owner of each hostname the vhosts of every other domain serve, which a change of the
    /// domain may not claim.
    pub hostname_owners: nervix_models::HostnameOwners,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ConsensusCommand {
    AnnounceNodeRecord {
        record: Box<NodeRecord>,
    },
    InstallClusterIdentity {
        identity: Box<ClusterIdentityRecord>,
    },
    /// Installs the cluster's first continuation secret. A secret already installed stays.
    InstallContinuationSecret {
        secret: ContinuationSecretBytes,
    },
    /// Replaces the continuation secret under its next generation for the `ROTATE CONTINUATION
    /// SECRET` execution `reference` names, which records that generation in the same write, so a
    /// second proposal of the same rotation changes nothing.
    RotateContinuationSecret {
        reference: nervix_models::CommandExecutionReference,
        secret: ContinuationSecretBytes,
    },
    BeginClusterKeyRotation {
        identity: Box<ClusterIdentity>,
        pending_key: Box<PendingClusterKey>,
    },
    PrepareClusterKeyRotationRequest {
        #[rkyv(with = cluster_identity::archive::UuidBytes)]
        request_id: uuid::Uuid,
        request: Box<PreparedLicensingRequest>,
    },
    CompleteClusterKeyRotation {
        #[rkyv(with = cluster_identity::archive::UuidBytes)]
        request_id: uuid::Uuid,
        decision: Box<ReceivedLicenseDecision>,
    },
    AbandonClusterKeyRotation {
        reference: nervix_models::CommandExecutionReference,
        code: nervix_licensing_vocabulary::ProblemCode,
        #[rkyv(with = cluster_identity::archive::UuidBytes)]
        request_id: uuid::Uuid,
    },
    ActivateLicense {
        reference: nervix_models::CommandExecutionReference,
    },
    ApplyLicenseDecision {
        decision: Box<ReceivedLicenseDecision>,
        expected_revision: u64,
    },
    InstallTrustDocuments {
        documents: Vec<StoredTrustDocument>,
    },
    AdvanceLicensingTime {
        observed_at: nervix_models::Timestamp,
    },
    ReleaseLicense {
        reference: nervix_models::CommandExecutionReference,
        binding: Box<ActivationBinding>,
        #[rkyv(with = cluster_identity::archive::UuidBytes)]
        request_id: uuid::Uuid,
        released_at: nervix_models::Timestamp,
    },
    PrepareLicenseReleaseRequest {
        #[rkyv(with = cluster_identity::archive::UuidBytes)]
        request_id: uuid::Uuid,
        request: Box<PreparedLicensingRequest>,
    },
    ConfirmRelease {
        #[rkyv(with = cluster_identity::archive::UuidBytes)]
        request_id: uuid::Uuid,
        decision: Option<Box<ReceivedLicenseDecision>>,
    },
    SeedClusterParameters {
        values: Box<ClusterParameterValues>,
    },
    AlterClusterParameters {
        reference: nervix_models::CommandExecutionReference,
        inputs: Box<ClusterParameterPlanningInputs>,
    },
    AdmitCommandExecution {
        execution: Box<CommandExecution>,
        mutation_domains: BTreeSet<DomainName>,
        policy: CommandExecutionAdmissionPolicy,
    },
    AcquireCommandDomainMutation {
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        domain: DomainName,
    },
    ReleaseCommandDomainMutation {
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        domain: DomainName,
    },
    FinishCommandExecution {
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        at: nervix_models::Timestamp,
        result: Box<CommandExecutionResult>,
    },
    ReclaimCommandExecutions {
        finished_before: nervix_models::Timestamp,
        retry_fence: nervix_models::Timestamp,
    },
    /// Makes one change of a domain's schedule: its Models, the units it places, alters or removes,
    /// or both.
    ChangeDomainSchedule {
        change: Box<DomainChange>,
        mutation: Option<Box<DomainMutationLease>>,
        /// The leadership that took the hold of the planned move this change commits, when it
        /// commits one. The entry applies only under that leadership's own term: a later leadership
        /// ends the hold, and a move committed after that could install a copy of the moved state
        /// that its source has run past.
        tenure: Option<LeaderTenure>,
    },
    UpdatePartitionTopology {
        tenure: LeaderTenure,
        change: Box<DomainChange>,
    },
    ApplyAutomaticDomainSchedule {
        fence: AutomaticScheduleFence,
        change: Box<DomainChange>,
    },
    /// Takes the next step of recorded moves for the leadership whose executor runs them: switches
    /// units to their move's destination, or ends moves. It reads and writes one change of a
    /// domain, and applies only under that leadership's own term. It holds no domain mutation: the
    /// record of the move admits it, so a requester that no longer runs never blocks the executor
    /// that finishes or ends its move.
    RecordMoveStep {
        tenure: LeaderTenure,
        change: Box<DomainChange>,
    },
    PutDomain {
        domain: Box<DomainState>,
        mutation: Option<Box<DomainMutationLease>>,
    },
    /// Asks a domain to stop. A running domain no other execution holds begins stopping, a paused
    /// one only under the mutation that pauses it, and a stopping one takes the request beside the
    /// requests it holds, whatever holds it. A repeated request, or one for a stopped domain,
    /// changes nothing.
    RequestDomainStop {
        domain_id: DomainName,
        request: Box<nervix_models::StopRequest>,
        mutation: Option<Box<DomainMutationLease>>,
    },
    /// Withdraws an operator's stop request whose `CANCEL` acted. The last request's withdrawal
    /// calls the stop off and the domain runs on.
    WithdrawDomainStopRequest {
        domain_id: DomainName,
        reference: nervix_models::CommandExecutionReference,
    },
    /// Calls off or forces through the waiting operation that the command executing under
    /// `reference` names, and records what it did with that command.
    ResolveOperation {
        reference: nervix_models::CommandExecutionReference,
    },
    /// Ends the stop that began at `began_at_revision`, if the domain is still in it. An enforced
    /// ending names a request the stop still holds.
    EndDomainStop {
        domain_id: DomainName,
        began_at_revision: u64,
        ending: nervix_models::StopEnding,
    },
    /// Records what the teardown of the stop that ended the domain at `start_version` cut.
    RecordDomainStopReport {
        domain_id: DomainName,
        start_version: u64,
        report: Box<nervix_models::DomainStopReport>,
    },
    PauseDomain {
        domain_id: DomainName,
        mutation: Option<Box<DomainMutationLease>>,
    },
    ResumeDomain {
        domain_id: DomainName,
        mutation: Option<Box<DomainMutationLease>>,
    },
    ReconcileDomainClockAuthority {
        domain_id: DomainName,
        expected_start_version: u64,
        expected_authority: DomainClockAuthority,
        owner: Option<ClusterNodeIdentity>,
    },
    InitializeUserDirectory {
        user: Box<UserRecord>,
    },
    EditAdministrativeLabels {
        reference: nervix_models::CommandExecutionReference,
    },
    CreateResourceCatalog {
        domain: DomainName,
        identifier: ResourceName,
        labels: nervix_models::EntityLabels,
    },
    BeginResourceUpload {
        key: Box<ResourceUploadKey>,
        root_checksum: String,
    },
    PublishResourceUpload {
        key: Box<ResourceUploadKey>,
        resource: Box<ResourceVersion>,
        replica: Box<ResourceNodeStatus>,
    },
    PutResourceReplica {
        replica: Box<ResourceNodeStatus>,
    },
    CompleteResourceUpload {
        key: Box<ResourceUploadKey>,
    },
    FailResourceUpload {
        key: Box<ResourceUploadKey>,
        reason: String,
    },
    /// Applies one step of the applying restore `reference` names, and records it, unless it is
    /// already recorded.
    ApplyRestoreStep {
        reference: nervix_models::CommandExecutionReference,
        step: nervix_models::RestoreStep,
        effect: Box<RestoreStepEffect>,
    },
    /// Admits one complete runtime state installation under this leader's tenure.
    BeginRestoreStateInstallation {
        reference: nervix_models::CommandExecutionReference,
        domain: DomainName,
        tenure: LeaderTenure,
    },
    /// Records a resource version a restore imports under its archived number, published with the
    /// leader's ready copy.
    ImportResourceVersion {
        reference: nervix_models::CommandExecutionReference,
        key: Box<ResourceUploadKey>,
        resource: Box<ResourceVersion>,
        replica: Box<ResourceNodeStatus>,
    },
    SetNodeCordoned {
        node_id: ClusterNodeName,
        cordoned: bool,
    },
    FenceNodeAdmission {
        identity: ClusterNodeIdentity,
    },
    /// Records that the run a member's record names is lost, as the probes of the leader of
    /// `tenure` judged it.
    RecordNodeLoss {
        run: ClusterNodeIdentity,
        since: nervix_models::Timestamp,
        tenure: LeaderTenure,
    },
    /// Records that the MQTT ingestor instance `unit` of `domain` retired the broker session it
    /// owed a retirement since the Models write of `generation`, before it subscribes. A debt a later
    /// write owes again stays. Only the node the committed placement runs the instance on, `payer`,
    /// may pay: an instance a move or a failover left behind never subscribes after the node that
    /// runs the instance now read the debt as owed.
    PayMqttSessionRetirement {
        domain: DomainName,
        unit: nervix_models::NodeUnitRef,
        generation: nervix_models::RecordGeneration,
        payer: ClusterNodeName,
    },
    /// Withdraws the verdict about a run that answers the leader of `tenure` again.
    WithdrawNodeLoss {
        run: ClusterNodeIdentity,
        tenure: LeaderTenure,
    },
    /// Records a returning or starting node's request for a fresh run-bound scheduler admission
    /// decision after its local strict quorum read applied.
    RequestRunAdmission {
        request: Box<nervix_models::ProposeRunAdmissionRequest>,
    },
    /// Commits the leader scheduler's run-bound admission decision for one pending request,
    /// fenced by leader tenure, placement generation, runtime revision, and node-record revision.
    CommitRunAdmissionDecision {
        fence: RunAdmissionDecisionFence,
        decision: Box<nervix_models::ProposeRunAdmissionDecision>,
    },
    OpenTransaction {
        transaction: Box<ReplicatedTransaction>,
        #[rkyv(with = nervix_models::CountAsU64)]
        max_open_transactions: usize,
    },
    QueueTransactionStatement {
        id: String,
        owner: UserAccountId,
        domain: DomainName,
        activity: TransactionActivity,
        statement: Box<TransactionStatement>,
        report: Box<TransactionReportArchive>,
        limits: TransactionQueueLimits,
    },
    TouchTransaction {
        id: String,
        owner: UserAccountId,
        activity: TransactionActivity,
    },
    StartTransactionCommit {
        id: String,
        owner: UserAccountId,
        activity: TransactionActivity,
        expected_preview: nervix_models::TransactionPreviewIdentity,
        report: Box<TransactionReportArchive>,
        plan: Box<TransactionCommitAdmissionPlan>,
    },
    FailTransactionCommitAdmission {
        failure: Box<TransactionCommitAdmissionFailure>,
    },
    AdvanceTransactionCommit {
        id: String,
        #[rkyv(with = nervix_models::CountAsU64)]
        expected_next_statement: usize,
        #[rkyv(with = nervix_models::CountAsU64)]
        next_statement: usize,
        at: nervix_models::Timestamp,
        result: Box<TransactionStepResult>,
        effect: Option<Box<TransactionStepEffect>>,
        completion: Option<TransactionOutcome>,
        /// The leadership that took the hold of the planned move the step commits, as
        /// [`ConsensusCommand::ChangeDomainSchedule`] carries it. It belongs to the proposal and
        /// not to the recorded step, so a step recorded by one leader is recognized when a later
        /// leader proposes it again.
        tenure: Option<LeaderTenure>,
    },
    CompleteTransactionApplication {
        id: String,
        #[rkyv(with = nervix_models::CountAsU64)]
        expected_next_statement: usize,
        at: nervix_models::Timestamp,
        actual: Box<nervix_models::ActualExecutionStepImpact>,
        outcome: TransactionApplicationOutcome,
    },
    FinishEmptyTransactionCommit {
        id: String,
        at: nervix_models::Timestamp,
    },
    RevertTransaction {
        id: String,
        owner: UserAccountId,
        activity: TransactionActivity,
    },
    ExpireTransaction {
        id: String,
        at: nervix_models::Timestamp,
    },
    RemoveFinishedTransactions {
        finished_before: nervix_models::Timestamp,
    },
    /// Recovers a pause only while this exact command lease still owns the domain and no
    /// committing transaction has adopted it. Ordinary transaction/backup resume is separate.
    RecoverOrphanedModelPause {
        domain_id: DomainName,
        mutation: Box<DomainMutationLease>,
    },
    /// Starts the stopped domain of the applying `START` command `reference` with the start that
    /// command resolved from `reads`, and records the revision of that start in the command's
    /// execution, in one applied revision.
    StartDomain {
        reference: nervix_models::CommandExecutionReference,
        reads: Box<DomainReads>,
        start: Box<DomainStart>,
    },
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ConsensusResponse {
    Applied,
    Conflict(ConsensusConflict),
    Transaction(Box<TransactionMutationResponse>),
    OrphanedPauseRecovery(OrphanedPauseRecovery),
}

/// Why the replicated state machine refused a proposed change.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Error,
)]
pub enum ConsensusConflict {
    #[error("{}", .issue.rejection_reason())]
    EntityLabels { issue: Box<EntityLabelWriteError> },
    #[error("cluster key rotation was refused")]
    ClusterKeyRotation {
        #[source]
        reason: ClusterIdentityError,
    },
    #[error("licensing decision was refused")]
    LicenseDecision {
        #[source]
        reason: LicenseDecisionError,
    },
    /// The closed licensing stop gate refuses every change that would make a domain run.
    #[error("licensing stopped processing")]
    LicensingStop {
        #[source]
        reason: nervix_models::LicensingStopReason,
    },
    #[error("the node record's node has not joined the committed membership")]
    NodeRecordNotAdmitted,
    #[error("the node record's incarnation is fenced or already has a different record")]
    NodeRecordIncarnationFenced,
    #[error("cluster parameters or models changed while planning ALTER CLUSTER SET")]
    ClusterParameterInputsChanged,
    #[error("cluster parameters have not been seeded")]
    ClusterParametersUnseeded,
    #[error("the admitted ALTER CLUSTER SET execution is unavailable")]
    ClusterParameterExecutionMissing,
    #[error("the admitted ROTATE CONTINUATION SECRET execution is unavailable")]
    ContinuationSecretExecutionMissing,
    #[error("{issue}")]
    InvalidClusterParameter {
        issue: nervix_models::ClusterParameterError,
    },
    #[error("{0}")]
    Reason(String),
    #[error("command execution reference '{reference}' {refusal}")]
    ExecutionReferenceAdmissionRefused {
        reference: nervix_models::CommandExecutionReference,
        refusal: CommandExecutionAdmissionError,
    },
    #[error("command execution reference '{reference}' conflicts by {kind}")]
    ExecutionReferenceConflict {
        reference: nervix_models::CommandExecutionReference,
        kind: CommandExecutionRequestConflict,
    },
    #[error("{cause}")]
    DomainMutation { cause: Box<DomainMutationError> },
    #[error("{cause}")]
    RestoreInstallation {
        cause: Box<RestoreStateInstallationError>,
    },
    /// Something a change read was changed before it applied; planning again may succeed.
    #[error("{cause}")]
    DomainReads { cause: DomainReadConflict },
    /// A change whose writes cannot be made, which was planned wrongly.
    #[error("{cause}")]
    DomainWrites { cause: DomainWriteError },
    #[error("{refusal}")]
    DomainStart { refusal: DomainStartRefusal },
    #[error("{refusal}")]
    NodeLoss { refusal: NodeLossRefusal },
    #[error("{refusal}")]
    RunAdmission { refusal: RunAdmissionRefusal },
    /// A node paid the MQTT session retirement of an ingestor instance the committed placement does
    /// not run there.
    #[error("node '{}' does not run the MQTT ingestor instance whose session retirement it paid", .payer.as_str())]
    MqttSessionRetirementPayer { payer: ClusterNodeName },
    #[error("partition topology for domain '{domain}' is waiting for an admitted transaction step")]
    PartitionTopologyCommitPending { domain: DomainName },
    #[error("user '{name}' already exists")]
    UserAlreadyExists { name: UserName },
    #[error("cluster user account identity space is exhausted")]
    UserAccountIdExhausted,
    #[error("user '{name}' does not exist")]
    UserPasswordTargetMissing { name: UserName },
    #[error("authentication has ended; sign in again to change a password")]
    UserPasswordAuthenticationSuperseded,
    #[error("user '{name}' does not exist")]
    UserAccessTargetMissing { name: UserName },
    #[error("user '{name}' cannot disable or delete itself")]
    UserAccessSelfTarget { name: UserName },
    #[error("cannot disable or delete the last enabled cluster user")]
    LastEnabledUser,
    #[error("authentication has ended; sign in again to change cluster users")]
    UserAccessAuthenticationSuperseded,
}

impl From<String> for ConsensusConflict {
    fn from(reason: String) -> Self {
        Self::Reason(reason)
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct UserRecord {
    pub name: UserName,
    pub password_credential: nervix_models::PasswordCredential,
    pub labels: nervix_models::EntityLabels,
    pub status: nervix_models::UserAccessStatus,
}

/// The user record, its immutable account identity, and the write that installed its credential
/// are one stored value.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct CommittedUser {
    account_id: UserAccountId,
    record: UserRecord,
    credential_revision: nervix_models::CredentialRevision,
    credential_change: Option<SelfCredentialChange>,
}

/// The credential and command that can receive the one reply allowed after a self-change.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct SelfCredentialChange {
    replaced: nervix_models::CredentialRevision,
    reference: CommandExecutionReference,
}

/// The credential and uniform work admitted by one state publication.
#[derive(Debug, Clone)]
pub struct AuthenticationInput {
    candidate: Option<AuthenticationCandidate>,
    work: nervix_models::PasswordCost,
}

#[derive(Debug, Clone)]
struct AuthenticationCandidate {
    account_id: UserAccountId,
    credential: nervix_models::PasswordCredential,
    revision: nervix_models::CredentialRevision,
}

impl AuthenticationInput {
    pub fn work(&self) -> nervix_models::PasswordCost {
        self.work
    }
    pub fn account_id(&self) -> Option<UserAccountId> {
        self.candidate
            .as_ref()
            .map(|candidate| candidate.account_id)
    }
    pub fn into_credential(self) -> Option<nervix_models::PasswordCredential> {
        self.candidate.map(|candidate| candidate.credential)
    }
    pub fn revision(&self) -> Option<nervix_models::CredentialRevision> {
        self.candidate.as_ref().map(|candidate| candidate.revision)
    }
}

/// The replicated configuration of the cluster as one applied revision left it.
#[derive(Debug, Clone)]
pub struct ConfigurationCapture {
    /// The log entry the capture reflects.
    pub applied: AppliedLogPosition,
    pub parameters: Option<ClusterParameterRecord>,
    pub domains: BTreeMap<DomainName, DomainState>,
    /// Every domain's Models, as its schedule places them.
    pub schedule: ClusterSchedule,
    pub users: BTreeMap<UserName, UserRecord>,
    pub resources: ResourceVersionStatus,
    pub resource_labels: BTreeMap<nervix_models::ResourceCatalogKey, nervix_models::EntityLabels>,
}

/// An applied Raft log entry: the term of the leader that wrote it and its index, which is also
/// the revision every read at that point reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedLogPosition {
    pub term: u64,
    pub index: u64,
}

impl std::fmt::Display for ConsensusCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AnnounceNodeRecord { record } => {
                write!(f, "announce-node-record:{}", record.identity())
            }
            Self::InstallClusterIdentity { .. } => f.write_str("install-cluster-identity"),
            Self::InstallContinuationSecret { .. } => f.write_str("install-continuation-secret"),
            Self::RotateContinuationSecret { .. } => f.write_str("rotate-continuation-secret"),
            Self::ActivateLicense { .. } => f.write_str("activate-license"),
            Self::ApplyLicenseDecision { .. } => f.write_str("apply-license-decision"),
            Self::InstallTrustDocuments { .. } => f.write_str("install-trust-documents"),
            Self::AdvanceLicensingTime { .. } => f.write_str("advance-licensing-time"),
            Self::BeginClusterKeyRotation { .. } => f.write_str("begin-cluster-key-rotation"),
            Self::PrepareClusterKeyRotationRequest { .. } => {
                f.write_str("prepare-cluster-key-rotation-request")
            }
            Self::CompleteClusterKeyRotation { .. } => f.write_str("complete-cluster-key-rotation"),
            Self::AbandonClusterKeyRotation { .. } => f.write_str("abandon-cluster-key-rotation"),
            Self::ReleaseLicense { .. } => f.write_str("release-license"),
            Self::PrepareLicenseReleaseRequest { .. } => {
                f.write_str("prepare-license-release-request")
            }
            Self::ConfirmRelease { .. } => f.write_str("confirm-release"),
            Self::SeedClusterParameters { .. } => f.write_str("seed-cluster-parameters"),
            Self::AlterClusterParameters { reference, .. } => {
                write!(f, "alter-cluster-parameters:{reference}")
            }
            Self::AdmitCommandExecution { execution, .. } => {
                if let Some(CommandExecutionEffect::CreateUser { name, .. }) = execution.effect() {
                    write!(f, "create-user:{}", name.as_str())
                } else {
                    write!(f, "admit-command-execution:{}", execution.reference)
                }
            }
            Self::AcquireCommandDomainMutation {
                reference, domain, ..
            } => write!(
                f,
                "acquire-command-domain-mutation:{reference}:{}",
                domain.as_str()
            ),
            Self::ReleaseCommandDomainMutation {
                reference, domain, ..
            } => write!(
                f,
                "release-command-domain-mutation:{reference}:{}",
                domain.as_str()
            ),
            Self::FinishCommandExecution { reference, .. } => {
                write!(f, "finish-command-execution:{reference}")
            }
            Self::ReclaimCommandExecutions { .. } => f.write_str("reclaim-command-executions"),
            Self::ChangeDomainSchedule { change, .. } => {
                if change.clears_schedule() {
                    write!(f, "clear-domain-schedule:{}", change.domain().as_str())
                } else {
                    write!(f, "change-domain-schedule:{}", change.domain().as_str())
                }
            }
            Self::UpdatePartitionTopology { change, .. } => {
                write!(
                    f,
                    "update-kafka-partition-schedule:{}",
                    change.domain().as_str()
                )
            }
            Self::ApplyAutomaticDomainSchedule { change, .. } => {
                if change.clears_schedule() {
                    write!(
                        f,
                        "clear-automatic-domain-schedule:{}",
                        change.domain().as_str()
                    )
                } else {
                    write!(
                        f,
                        "apply-automatic-domain-schedule:{}",
                        change.domain().as_str()
                    )
                }
            }
            Self::RecordMoveStep { change, .. } => {
                write!(f, "record-move-step:{}", change.domain().as_str())
            }
            Self::PutDomain { domain, .. } => write!(f, "put-domain:{}", domain.id.as_str()),
            Self::RequestDomainStop { domain_id, .. } => {
                write!(f, "request-domain-stop:{}", domain_id.as_str())
            }
            Self::WithdrawDomainStopRequest { domain_id, .. } => {
                write!(f, "withdraw-domain-stop-request:{}", domain_id.as_str())
            }
            Self::ResolveOperation { reference } => {
                write!(f, "resolve-operation:{reference}")
            }
            Self::EndDomainStop { domain_id, .. } => {
                write!(f, "end-domain-stop:{}", domain_id.as_str())
            }
            Self::RecordDomainStopReport { domain_id, .. } => {
                write!(f, "record-domain-stop-report:{}", domain_id.as_str())
            }
            Self::PauseDomain { domain_id, .. } => write!(f, "pause-domain:{}", domain_id.as_str()),
            Self::ResumeDomain { domain_id, .. } => {
                write!(f, "resume-domain:{}", domain_id.as_str())
            }
            Self::RecoverOrphanedModelPause { domain_id, .. } => {
                write!(f, "recover-orphaned-model-pause:{}", domain_id.as_str())
            }
            Self::StartDomain { reads, .. } => {
                write!(f, "start-domain:{}", reads.domain().as_str())
            }
            Self::ReconcileDomainClockAuthority { domain_id, .. } => {
                write!(f, "reconcile-domain-clock-authority:{}", domain_id.as_str())
            }
            Self::InitializeUserDirectory { user } => {
                write!(f, "initialize-user-directory:{}", user.name.as_str())
            }
            Self::EditAdministrativeLabels { reference } => {
                write!(f, "edit-administrative-labels:{reference}")
            }
            Self::CreateResourceCatalog {
                domain, identifier, ..
            } => {
                write!(
                    f,
                    "create-resource-catalog:{}.{}",
                    domain.as_str(),
                    identifier.as_str()
                )
            }
            Self::BeginResourceUpload { key, .. } => {
                write!(
                    f,
                    "begin-resource-upload:{}.{}:{}:{}",
                    key.domain.as_str(),
                    key.identifier.as_str(),
                    key.owner,
                    key.identity
                )
            }
            Self::PublishResourceUpload { key, resource, .. } => write!(
                f,
                "publish-resource-upload:{}.{}@{}:{}:{}",
                resource.id.domain.as_str(),
                resource.id.identifier.as_str(),
                resource.id.version,
                key.owner,
                key.identity
            ),
            Self::PutResourceReplica { replica } => write!(
                f,
                "put-resource-replica:{}.{}@{}:{}",
                replica.key.domain.as_str(),
                replica.key.identifier.as_str(),
                replica.key.version,
                replica.key.node
            ),
            Self::CompleteResourceUpload { key } => {
                write!(f, "complete-resource-upload:{}", key.identity)
            }
            Self::FailResourceUpload { key, .. } => {
                write!(f, "fail-resource-upload:{}", key.identity)
            }
            Self::ApplyRestoreStep {
                reference, step, ..
            } => write!(f, "apply-restore-step:{reference}:{step}"),
            Self::BeginRestoreStateInstallation {
                reference, domain, ..
            } => write!(f, "begin-restore-state-installation:{reference}:{domain}"),
            Self::ImportResourceVersion {
                reference,
                resource,
                ..
            } => write!(
                f,
                "import-resource-version:{reference}:{}.{}@{}",
                resource.id.domain.as_str(),
                resource.id.identifier.as_str(),
                resource.id.version
            ),
            Self::SetNodeCordoned { node_id, cordoned } => {
                if *cordoned {
                    write!(f, "cordon-node:{node_id}")
                } else {
                    write!(f, "uncordon-node:{node_id}")
                }
            }
            Self::FenceNodeAdmission { identity } => {
                write!(f, "fence-node-admission:{identity}")
            }
            Self::RecordNodeLoss { run, .. } => write!(f, "record-node-loss:{run}"),
            Self::WithdrawNodeLoss { run, .. } => write!(f, "withdraw-node-loss:{run}"),
            Self::RequestRunAdmission { request } => {
                write!(f, "request-run-admission:{}", request.admission)
            }
            Self::CommitRunAdmissionDecision { decision, .. } => {
                write!(f, "commit-run-admission-decision:{}", decision.admission)
            }
            Self::PayMqttSessionRetirement { domain, unit, .. } => write!(
                f,
                "pay-mqtt-session-retirement:{}:{}:{}",
                domain.as_str(),
                unit.node.identifier.as_str(),
                unit.unit.status_field()
            ),
            Self::OpenTransaction { transaction, .. } => {
                write!(f, "open-transaction:{}", transaction.id)
            }
            Self::QueueTransactionStatement { id, .. } => {
                write!(f, "queue-transaction-statement:{id}")
            }
            Self::TouchTransaction { id, .. } => write!(f, "touch-transaction:{id}"),
            Self::StartTransactionCommit { id, .. } => {
                write!(f, "start-transaction-commit:{id}")
            }
            Self::FailTransactionCommitAdmission { failure } => {
                write!(f, "fail-transaction-commit-admission:{}", failure.id)
            }
            Self::AdvanceTransactionCommit {
                id,
                expected_next_statement,
                next_statement,
                ..
            } => write!(
                f,
                "advance-transaction-commit:{id}:{expected_next_statement}-{next_statement}"
            ),
            Self::CompleteTransactionApplication {
                id,
                expected_next_statement,
                ..
            } => write!(
                f,
                "complete-transaction-application:{id}:{expected_next_statement}"
            ),
            Self::FinishEmptyTransactionCommit { id, .. } => {
                write!(f, "finish-empty-transaction-commit:{id}")
            }
            Self::RevertTransaction { id, .. } => write!(f, "revert-transaction:{id}"),
            Self::ExpireTransaction { id, .. } => write!(f, "expire-transaction:{id}"),
            Self::RemoveFinishedTransactions { .. } => f.write_str("remove-finished-transactions"),
        }
    }
}

impl std::fmt::Display for ConsensusResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Applied => f.write_str("ok"),
            Self::OrphanedPauseRecovery(recovery) => {
                write!(f, "orphaned-pause-recovery:{recovery:?}")
            }
            Self::Conflict(reason) => write!(f, "conflict:{reason}"),
            Self::Transaction(response) => match &response.result {
                Ok(transaction) => write!(f, "transaction:{}", transaction.id),
                Err(error) => write!(f, "transaction-error:{error}"),
            },
        }
    }
}

#[cfg(feature = "turmoil")]
type RaftRuntime =
    openraft_rt::deterministic_rng::DeterministicRng<openraft_rt_tokio::TokioRuntime>;
#[cfg(not(feature = "turmoil"))]
type RaftRuntime = openraft_rt_tokio::TokioRuntime;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = ConsensusCommand,
        R = ConsensusResponse,
        NodeId = ClusterNodeName,
        Node = BasicNode,
        AsyncRuntime = RaftRuntime
);

type NervixRaft = Raft<TypeConfig, FjallStore>;
pub type Node = BasicNode;
pub type LogIdOf = LogId<CommittedLeaderIdOf<TypeConfig>>;
pub type VoteOf = Vote<LeaderIdOf<TypeConfig>>;
pub type StoredMembershipOf =
    StoredMembership<CommittedLeaderIdOf<TypeConfig>, ClusterNodeName, Node>;
pub type SnapshotOf =
    Snapshot<CommittedLeaderIdOf<TypeConfig>, ClusterNodeName, Node, SealedSnapshot>;

/// How many consensus transitions a session can fall behind before the bus drops the oldest.
/// How often a mutation held back by log retention rechecks for reclaimed space.
/// How long one complete snapshot transfer may take.

#[derive(Clone)]
pub struct ConsensusSettings {
    #[cfg(feature = "turmoil")]
    pub simulation_seed: u64,
    pub cluster_name: String,
    pub node_id: ClusterNodeName,
    pub interconnect_advertise_addr: NodeEndpoint,
    pub interconnect: Transport,
    pub executor: nervix_execution::Executor,
    pub licensing: LicensingEnvironment,
    pub raft_timings: RaftTimings,
    pub raft_retention: RaftRetentionSettings,
    pub operations: RaftOperationSettings,
    pub database: nervix_models::DatabaseCapabilities,
    /// Reports the consensus database's genuine failures: its open and recovery, its reads, writes
    /// and syncs, its close and its engine's background work. The node stops at the first one.
    pub database_failures: nervix_models::LocalDatabaseFailures,
    /// The most members the membership may have.
    pub largest_membership: usize,
}

/// One node as cluster discovery currently describes it.
///
/// Each advertised endpoint is present only once the node has published a value this build accepts.
/// Discovery converges field by field, so a node can be seen before any of them arrives, and a node
/// whose interconnect endpoint is still unavailable is never a membership admission candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GossipNode {
    pub licensing: Option<nervix_models::LicensingConnectivityPublication>,
    pub parameters: Option<nervix_models::ClusterParameterPublication>,
    pub node_id: ClusterNodeName,
    pub incarnation: ClusterNodeIncarnation,
    pub terminating: bool,
    /// Where clients reach this node's session service.
    pub client_url: Option<NodeServiceUrl>,
    /// Where operators reach this node's web console.
    pub console_url: Option<NodeServiceUrl>,
    /// Where peers reach this node's interconnect listener.
    pub interconnect_endpoint: Option<NodeEndpoint>,
    /// What the node brings to the cluster, once it has published a record this build reads. The
    /// leader admits a node to the membership only when this record is compatible with every live
    /// voter's.
    pub prerequisites: Option<NodePrerequisites>,
}

impl GossipNode {
    /// A node known by its run alone: nothing it advertises through gossip has arrived.
    pub fn undiscovered(run: &ClusterNodeIdentity) -> Self {
        Self {
            licensing: None,
            parameters: None,
            node_id: run.node_id().clone(),
            incarnation: run.incarnation(),
            terminating: false,
            client_url: None,
            console_url: None,
            interconnect_endpoint: None,
            prerequisites: None,
        }
    }

    pub fn identity(&self) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(self.node_id.clone(), self.incarnation)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GossipState {
    pub live_nodes: Vec<GossipNode>,
    pub dead_node_ids: BTreeSet<ClusterNodeName>,
    pub dead_node_identities: BTreeSet<ClusterNodeIdentity>,
}

/// The live runs and advertisements that can change automatic membership decisions.
/// Gossip also carries other data, such as cluster settings and subscription interest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MembershipCandidates(BTreeMap<ClusterNodeName, MembershipCandidate>);

#[derive(Debug, Clone, PartialEq, Eq)]
struct MembershipCandidate {
    node_id: ClusterNodeName,
    incarnation: ClusterNodeIncarnation,
    interconnect_endpoint: Option<NodeEndpoint>,
    prerequisites: Option<NodePrerequisites>,
}

impl MembershipCandidate {
    fn identity(&self) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(self.node_id.clone(), self.incarnation)
    }
}

impl GossipState {
    fn admission_candidates(&self) -> impl Iterator<Item = &GossipNode> {
        self.live_nodes
            .iter()
            .filter(|node| !self.dead_node_ids.contains(&node.node_id))
    }

    pub fn live_identities(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.latest_admission_candidates()
            .into_values()
            .map(|node| node.identity())
            .collect()
    }

    pub fn live_node_ids(&self) -> BTreeSet<ClusterNodeName> {
        self.latest_admission_candidates().into_keys().collect()
    }

    /// The live nodes whose newest run has not advertised that it is terminating.
    pub fn staying_node_ids(&self) -> BTreeSet<ClusterNodeName> {
        let current = self.latest_admission_candidates();
        let mut staying = BTreeSet::new();
        for (node_id, node) in current {
            if !node.terminating {
                staying.insert(node_id);
            }
        }
        staying
    }

    pub fn latest_nodes_by_id(&self) -> BTreeMap<ClusterNodeName, GossipNode> {
        Self::latest_nodes(self.live_nodes.iter())
            .into_iter()
            .map(|(id, node)| (id, node.clone()))
            .collect()
    }

    pub fn membership_candidates(&self) -> MembershipCandidates {
        MembershipCandidates(
            self.latest_admission_candidates()
                .into_iter()
                .map(|(id, node)| {
                    let candidate = MembershipCandidate {
                        node_id: id.clone(),
                        incarnation: node.incarnation,
                        interconnect_endpoint: node.interconnect_endpoint.clone(),
                        prerequisites: node.prerequisites.clone(),
                    };
                    (id, candidate)
                })
                .collect(),
        )
    }

    /// The newest observed process for an explicit removal, including an incarnation that
    /// Chitchat has marked dead and therefore no longer includes in `live_nodes`.
    pub fn latest_observed_identity(
        &self,
        node_id: &ClusterNodeName,
    ) -> Option<ClusterNodeIdentity> {
        self.live_nodes
            .iter()
            .filter(|node| &node.node_id == node_id)
            .map(GossipNode::identity)
            .chain(
                self.dead_node_identities
                    .iter()
                    .filter(|identity| identity.node_id() == node_id)
                    .cloned(),
            )
            .max_by_key(ClusterNodeIdentity::incarnation)
    }

    fn latest_nodes<'a>(
        nodes: impl IntoIterator<Item = &'a GossipNode>,
    ) -> BTreeMap<ClusterNodeName, &'a GossipNode> {
        let mut current = BTreeMap::<ClusterNodeName, &'a GossipNode>::new();
        for node in nodes {
            let replace = match current.get(&node.node_id) {
                Some(observed) => observed.incarnation < node.incarnation,
                None => true,
            };
            if replace {
                current.insert(node.node_id.clone(), node);
            }
        }
        current
    }

    fn latest_admission_candidates(&self) -> BTreeMap<ClusterNodeName, &GossipNode> {
        Self::latest_nodes(self.admission_candidates())
    }
}

/// What one node keeps of its Raft log at a point in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftLogRetention {
    /// The highest index whose entry has been removed, once a snapshot covered it.
    pub purged_index: Option<u64>,
    /// The highest index the node's current snapshot covers.
    pub snapshot_index: Option<u64>,
    /// The highest index the node's log holds.
    pub last_log_index: Option<u64>,
    /// Encoded bytes held by the current log entries.
    pub retained_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct ConsensusRuntimeState {
    pub parameters: Option<ClusterParameterRecord>,
    pub revision: u64,
    pub schedule: ClusterSchedule,
    /// One Raft-ordered checkpoint history for each placed unit whose owner has an admitted run.
    pub checkpoint_lineages:
        BTreeMap<nervix_models::DomainNodeUnitRef, nervix_models::CheckpointLineage>,
    pub domains: BTreeMap<DomainName, DomainState>,
    pub domain_clock_authorities: BTreeMap<DomainName, DomainClockAuthority>,
    /// The MQTT session retirements each domain's ingestor instances owe, by domain. A domain that
    /// owes none has no entry.
    pub mqtt_session_retirements: BTreeMap<DomainName, nervix_models::OwedSessionRetirements>,
    /// Every move the schedule records, which decides what each node keeps of what a move left on
    /// it.
    pub recorded_moves: nervix_models::RecordedMoves,
}

/// A coherent runtime state read after this process applied a quorum-confirmed Raft log boundary.
#[derive(Debug, Clone)]
pub struct AdmittedRuntimeState {
    committed_log_index: u64,
    runtime_state: ConsensusRuntimeState,
}

impl AdmittedRuntimeState {
    pub fn committed_log_index(&self) -> u64 {
        self.committed_log_index
    }

    pub fn into_runtime_state(self) -> ConsensusRuntimeState {
        self.runtime_state
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct LeaderTenure {
    leader_id: ClusterNodeName,
    term: u64,
}

impl LeaderTenure {
    /// The tenure of `leader_id` in `term`, as a node observes it. A tenure is an observation, not
    /// an authority: whatever a tenure fences is checked against the tenure consensus holds.
    pub fn new(leader_id: ClusterNodeName, term: u64) -> Self {
        Self { leader_id, term }
    }

    pub fn leader_id(&self) -> &ClusterNodeName {
        &self.leader_id
    }

    pub fn term(&self) -> u64 {
        self.term
    }
}

/// Every move a node's applied schedule records, and the revision it applied last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedRecordedMoves {
    pub revision: u64,
    pub moves: nervix_models::RecordedMoves,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AutomaticScheduleFence {
    leader_tenure: LeaderTenure,
}

impl AutomaticScheduleFence {
    pub fn leader_tenure(&self) -> &LeaderTenure {
        &self.leader_tenure
    }
}

#[derive(Debug, Clone)]
pub struct AutomaticScheduleInput {
    runtime_state: ConsensusRuntimeState,
    planning_inputs: BTreeMap<DomainName, DomainPlanningInputs>,
    topology: ScheduleTopologyInputs,
    fence: AutomaticScheduleFence,
    placement_generation: u64,
    last_applied_log_index: u64,
    pending_run_admissions: BTreeMap<ClusterNodeName, nervix_models::CommittedRunAdmissionRequest>,
    unit_records:
        BTreeMap<DomainName, BTreeMap<nervix_models::NodeUnitRef, nervix_models::UnitRecord>>,
}

impl AutomaticScheduleInput {
    pub fn runtime_state(&self) -> &ConsensusRuntimeState {
        &self.runtime_state
    }

    pub fn fence(&self) -> AutomaticScheduleFence {
        self.fence.clone()
    }

    pub fn planning_inputs(&self, domain: &DomainName) -> Option<&DomainPlanningInputs> {
        self.planning_inputs.get(domain)
    }

    pub fn topology(&self) -> &ScheduleTopologyInputs {
        &self.topology
    }

    pub fn placement_generation(&self) -> u64 {
        self.placement_generation
    }

    pub fn last_applied_log_index(&self) -> u64 {
        self.last_applied_log_index
    }

    pub fn pending_run_admissions(
        &self,
    ) -> &BTreeMap<ClusterNodeName, nervix_models::CommittedRunAdmissionRequest> {
        &self.pending_run_admissions
    }

    pub fn unit_records(
        &self,
    ) -> &BTreeMap<DomainName, BTreeMap<nervix_models::NodeUnitRef, nervix_models::UnitRecord>>
    {
        &self.unit_records
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MembershipSnapshot {
    /// OpenRaft owns these immutable publications; planning retains its complete configurations
    /// without copying the voter sets and node-address table into another representation.
    effective: StdArc<StoredMembershipOf>,
    committed: StdArc<StoredMembershipOf>,
}

enum MembershipCompletion {
    NoJointChange { current: MembershipSnapshot },
    Applied { voters: BTreeSet<ClusterNodeName> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MembershipMutation {
    CompleteVoterChange,
    UpdateAddress {
        node_id: ClusterNodeName,
        endpoint: NodeEndpoint,
    },
    AddLearner {
        node_id: ClusterNodeName,
        endpoint: NodeEndpoint,
    },
    ChangeVoters {
        voters: BTreeSet<ClusterNodeName>,
    },
}

impl MembershipSnapshot {
    fn observed(metrics: &RaftMetrics<TypeConfig>) -> Self {
        Self {
            effective: metrics.membership_config.clone(),
            committed: metrics.committed_membership_config.clone(),
        }
    }

    fn voter_ids(&self) -> BTreeSet<ClusterNodeName> {
        self.effective.membership().voter_ids().collect()
    }

    fn node(&self, node_id: &ClusterNodeName) -> Option<&Node> {
        self.effective.membership().get_node(node_id)
    }

    fn target_voters(&self) -> Option<&BTreeSet<ClusterNodeName>> {
        self.effective.membership().get_joint_config().last()
    }

    fn joint_target(&self) -> Option<&BTreeSet<ClusterNodeName>> {
        if self.effective.membership().get_joint_config().len() > 1 {
            return self.target_voters();
        }
        None
    }

    fn is_committed_uniform(&self, voters: &BTreeSet<ClusterNodeName>) -> bool {
        let [uniform] = self.effective.membership().get_joint_config().as_slice() else {
            return false;
        };
        uniform == voters && self.effective.log_id() == self.committed.log_id()
    }

    /// Plans this reconciliation's membership changes. A run outside the membership that
    /// `refused` holds keeps the refusal it received and stays outside, whatever else would
    /// admit it now. A newcomer that would take the membership past `largest_membership` members
    /// stays outside too.
    fn membership_plan(
        &self,
        candidates: &MembershipCandidates,
        admission_fences: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
        refused: &RefusedRuns,
        largest_membership: usize,
    ) -> MembershipPlan {
        let voters = self.voter_ids();
        let VoterJudgment {
            accepted,
            mut verdicts,
            mut refusals,
        } = self.judge_voter_runs(candidates, &voters);
        if self.joint_target().is_some() {
            return MembershipPlan {
                mutations: vec![MembershipMutation::CompleteVoterChange],
                refusals,
                verdicts,
                refused_newcomers: BTreeMap::new(),
            };
        }
        let mut mutations = Vec::new();
        let mut desired_voters = voters.clone();
        let mut refused_newcomers = BTreeMap::new();
        // How many members there are, the newcomers this plan admits included.
        let mut members = self.effective.membership().nodes().count();
        for node in candidates.0.values() {
            let run = node.identity();
            let is_member = self.node(&node.node_id).is_some();
            if !is_member && let Some(refusal) = refused.refusal_of(&run) {
                // The run stops on this refusal once it reads it, so admitting it now would leave
                // a member that never runs.
                verdicts.insert(run.clone(), refusal.verdict());
                refusals.push(AdmissionRefusal {
                    candidate: run,
                    reason: refusal.reported_reason(),
                });
                continue;
            }
            if !voters.contains(&node.node_id)
                && let Some(reason) = AdmissionRefusalReason::of(node, &accepted)
            {
                if let AdmissionRefusalReason::Incompatible { voter, mismatch } = &reason {
                    verdicts.insert(
                        node.identity(),
                        AdmissionVerdict::Refused {
                            voter: voter.clone(),
                            mismatch: mismatch.clone(),
                        },
                    );
                    // A newcomer's run stops on this verdict, so later reconciliations keep it
                    // while gossip still shows the run, whatever the live voters have become.
                    if !is_member {
                        refused_newcomers.insert(
                            node.identity(),
                            NewcomerRefusal::Incompatible(IncompatibleVoter {
                                voter: voter.clone(),
                                mismatch: mismatch.clone(),
                            }),
                        );
                    }
                }
                refusals.push(AdmissionRefusal {
                    candidate: node.identity(),
                    reason,
                });
                continue;
            }
            let Some(endpoint) = &node.interconnect_endpoint else {
                continue;
            };
            let is_fenced = match admission_fences.get(&node.node_id) {
                Some(incarnation) => node.incarnation <= *incarnation,
                None => false,
            };
            if is_fenced {
                continue;
            }
            if !is_member {
                // A membership that is already larger keeps its members and takes no newcomer.
                if members >= largest_membership {
                    // The run stops on this refusal once it reads it, so later reconciliations
                    // keep it while gossip still shows the run, whatever leaves the membership
                    // meanwhile.
                    let refusal = NewcomerRefusal::MembershipFull { largest_membership };
                    verdicts.insert(run.clone(), refusal.verdict());
                    refusals.push(AdmissionRefusal {
                        candidate: run.clone(),
                        reason: refusal.reported_reason(),
                    });
                    refused_newcomers.insert(run, refusal);
                    continue;
                }
                members = members
                    .checked_add(1)
                    .verified("a membership smaller than the largest has room for another member");
            }

            let advertised = endpoint.to_string();
            let known_node = self.node(&node.node_id);
            let is_voter = voters.contains(&node.node_id);
            let address_changed = match known_node {
                Some(known) => known.addr != advertised,
                None => true,
            };
            if known_node.is_some() && address_changed {
                mutations.push(MembershipMutation::UpdateAddress {
                    node_id: node.node_id.clone(),
                    endpoint: endpoint.clone(),
                });
            }
            if !is_voter {
                mutations.push(MembershipMutation::AddLearner {
                    node_id: node.node_id.clone(),
                    endpoint: endpoint.clone(),
                });
            }
            desired_voters.insert(node.node_id.clone());
        }

        if desired_voters != voters {
            mutations.push(MembershipMutation::ChangeVoters {
                voters: desired_voters,
            });
        }
        MembershipPlan {
            mutations,
            refusals,
            verdicts,
            refused_newcomers,
        }
    }

    #[cfg(test)]
    fn automatic_mutations(
        &self,
        gossip: &GossipState,
        admission_fences: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
        refused: &RefusedRuns,
        largest_membership: usize,
    ) -> MembershipPlan {
        self.membership_plan(
            &gossip.membership_candidates(),
            admission_fences,
            refused,
            largest_membership,
        )
    }

    /// Judges the runs of the live voters that published a record this build reads, in the order
    /// the runs started. A run is accepted when it can run beside every run accepted before it, and
    /// refused naming the first of those, in name order, that it cannot. The run that started
    /// last is the one that changed, so a member that returns with a record an older voter cannot
    /// run beside is refused, and the voters that kept running are not. Refusing a voter's run
    /// changes no membership: the node stops itself once it reads its verdict while it is still
    /// joining.
    fn judge_voter_runs(
        &self,
        candidates: &MembershipCandidates,
        voters: &BTreeSet<ClusterNodeName>,
    ) -> VoterJudgment {
        let mut oldest_first = BTreeMap::new();
        for node in candidates.0.values() {
            if voters.contains(&node.node_id) {
                oldest_first.insert(RunStart::of(node), node);
            }
        }
        let mut judgment = VoterJudgment::default();
        for node in oldest_first.into_values() {
            let Some(record) = &node.prerequisites else {
                continue;
            };
            match IncompatibleVoter::first(record, &judgment.accepted) {
                Some(IncompatibleVoter { voter, mismatch }) => {
                    judgment.verdicts.insert(
                        node.identity(),
                        AdmissionVerdict::Refused {
                            voter: voter.clone(),
                            mismatch: mismatch.clone(),
                        },
                    );
                    judgment.refusals.push(AdmissionRefusal {
                        candidate: node.identity(),
                        reason: AdmissionRefusalReason::Incompatible { voter, mismatch },
                    });
                }
                None => {
                    judgment
                        .accepted
                        .insert(node.node_id.clone(), record.clone());
                    judgment
                        .verdicts
                        .insert(node.identity(), AdmissionVerdict::Accepted);
                }
            }
        }
        judgment
    }
}

/// The order in which the leader judges the runs of the live voters: the run that started first
/// comes first, and runs that started at the same instant come in name order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RunStart {
    incarnation: ClusterNodeIncarnation,
    node_id: ClusterNodeName,
}

impl RunStart {
    fn of(node: &MembershipCandidate) -> Self {
        Self {
            incarnation: node.incarnation,
            node_id: node.node_id.clone(),
        }
    }
}

/// The leader's judgment of the runs of the live voters.
#[derive(Debug, Default)]
struct VoterJudgment {
    /// The records of the voters whose runs it accepted, by name: a candidate is judged against
    /// these.
    accepted: BTreeMap<ClusterNodeName, NodePrerequisites>,
    verdicts: BTreeMap<ClusterNodeIdentity, AdmissionVerdict>,
    refusals: Vec<AdmissionRefusal>,
}

/// The membership changes one reconciliation makes, the candidates it leaves outside, and its
/// verdict on every live run it judged.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MembershipPlan {
    mutations: Vec<MembershipMutation>,
    refusals: Vec<AdmissionRefusal>,
    verdicts: BTreeMap<ClusterNodeIdentity, AdmissionVerdict>,
    /// The runs outside the membership that this reconciliation refused, with why. Later
    /// reconciliations keep refusing each of them while gossip shows it.
    refused_newcomers: BTreeMap<ClusterNodeIdentity, NewcomerRefusal>,
}

/// A gossip-discovered node the leader leaves outside the membership.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AdmissionRefusal {
    candidate: ClusterNodeIdentity,
    reason: AdmissionRefusalReason,
}

/// Why a candidate stays outside the membership.
#[derive(Debug, Clone, PartialEq, Eq)]
enum AdmissionRefusalReason {
    /// The candidate has not published a prerequisite record this build reads.
    Unpublished,
    /// The candidate cannot run beside a live voter. The mismatch is seen from that voter.
    Incompatible {
        voter: ClusterNodeName,
        mismatch: PrerequisiteMismatch,
    },
    /// The membership already has its largest number of members.
    MembershipFull { largest_membership: usize },
}

impl AdmissionRefusalReason {
    /// Why `candidate` cannot join beside the live voters whose records are `voter_records`, if it
    /// cannot.
    fn of(
        candidate: &MembershipCandidate,
        voter_records: &BTreeMap<ClusterNodeName, NodePrerequisites>,
    ) -> Option<Self> {
        let Some(record) = &candidate.prerequisites else {
            return Some(Self::Unpublished);
        };
        let IncompatibleVoter { voter, mismatch } =
            IncompatibleVoter::first(record, voter_records)?;
        Some(Self::Incompatible { voter, mismatch })
    }
}

/// A live voter whose record cannot run beside a node's, with the mismatch seen from the voter.
#[derive(Debug, Clone, PartialEq, Eq)]
struct IncompatibleVoter {
    voter: ClusterNodeName,
    mismatch: PrerequisiteMismatch,
}

impl IncompatibleVoter {
    /// The first of the voters whose records are `voter_records`, in name order, that cannot run
    /// beside a node holding `record`, if any.
    fn first(
        record: &NodePrerequisites,
        voter_records: &BTreeMap<ClusterNodeName, NodePrerequisites>,
    ) -> Option<Self> {
        for (voter, voter_record) in voter_records {
            if let Err(mismatch) = voter_record.verify_peer(record) {
                return Some(Self {
                    voter: voter.clone(),
                    mismatch,
                });
            }
        }
        None
    }

    /// The verdict the leader publishes on a run refused beside this voter.
    fn verdict(&self) -> AdmissionVerdict {
        AdmissionVerdict::Refused {
            voter: self.voter.clone(),
            mismatch: self.mismatch.clone(),
        }
    }

    /// Why the leader leaves a run refused beside this voter outside the membership.
    fn reported_reason(&self) -> AdmissionRefusalReason {
        AdmissionRefusalReason::Incompatible {
            voter: self.voter.clone(),
            mismatch: self.mismatch.clone(),
        }
    }
}

/// Why the leader keeps a run outside the membership, where later reconciliations keep it while
/// gossip shows the run.
#[derive(Debug, Clone, PartialEq, Eq)]
enum NewcomerRefusal {
    /// The run cannot run beside a live voter.
    Incompatible(IncompatibleVoter),
    /// The membership already has its largest number of members.
    MembershipFull { largest_membership: usize },
}

impl NewcomerRefusal {
    /// The verdict the leader publishes on the run.
    fn verdict(&self) -> AdmissionVerdict {
        match self {
            Self::Incompatible(voter) => voter.verdict(),
            Self::MembershipFull { largest_membership } => AdmissionVerdict::MembershipFull {
                limit: *largest_membership,
            },
        }
    }

    /// Why the leader leaves the run outside the membership.
    fn reported_reason(&self) -> AdmissionRefusalReason {
        match self {
            Self::Incompatible(voter) => voter.reported_reason(),
            Self::MembershipFull { largest_membership } => AdmissionRefusalReason::MembershipFull {
                largest_membership: *largest_membership,
            },
        }
    }
}

/// The admission refusals the leader has reported, so each is logged once while it holds.
#[derive(Debug, Default)]
struct ReportedAdmissionRefusals(BTreeMap<ClusterNodeIdentity, AdmissionRefusalReason>);

impl ReportedAdmissionRefusals {
    /// Reports every refusal that is new or whose reason changed, and forgets the candidates no
    /// longer refused.
    fn report(&mut self, refusals: &[AdmissionRefusal]) {
        let mut current = BTreeMap::new();
        for refusal in refusals {
            let already_reported = self.0.get(&refusal.candidate) == Some(&refusal.reason);
            if !already_reported {
                match &refusal.reason {
                    AdmissionRefusalReason::Unpublished => debug!(
                        candidate = %refusal.candidate,
                        "a gossip-discovered node waits outside the membership until it publishes \
                         its prerequisites"
                    ),
                    AdmissionRefusalReason::Incompatible { voter, mismatch } => warn!(
                        candidate = %refusal.candidate,
                        %voter,
                        prerequisite = %mismatch.prerequisite(),
                        refusal = %mismatch,
                        "refused a node's run that cannot run beside a voter"
                    ),
                    AdmissionRefusalReason::MembershipFull { largest_membership } => warn!(
                        candidate = %refusal.candidate,
                        largest_membership,
                        "refused a node's run because the membership already has its largest \
                         number of members"
                    ),
                }
            }
            current.insert(refusal.candidate.clone(), refusal.reason.clone());
        }
        self.0 = current;
    }
}

/// The runs outside the membership that this node, while it led, refused, with why: each cannot
/// run beside a live voter, or the membership was full.
///
/// A refused run stops once it reads its verdict, yet the failure detector keeps it live in gossip
/// for several of its heartbeat intervals, so later reconciliations still see it as a candidate.
/// The leader keeps refusing such a run with the verdict it gave, whatever the live voters have
/// become since, because admitting a run that has stopped would leave a member that never runs. A
/// run is forgotten once it is no longer the current run of an admission candidate; the node's next
/// run is judged again.
#[derive(Debug, Default)]
struct RefusedRuns(BTreeMap<ClusterNodeIdentity, NewcomerRefusal>);

impl RefusedRuns {
    /// Why this node refused `run`, if it refused it.
    fn refusal_of(&self, run: &ClusterNodeIdentity) -> Option<&NewcomerRefusal> {
        self.0.get(run)
    }

    /// Records that this node refused each run of `refused_newcomers`, with why.
    fn record_refused_newcomers(
        &mut self,
        refused_newcomers: BTreeMap<ClusterNodeIdentity, NewcomerRefusal>,
    ) {
        self.0.extend(refused_newcomers);
    }

    /// Forgets every refused run that is no longer the current run of one of `candidates`: its
    /// node left gossip, or a newer run of the node replaced it.
    fn retain_candidates(&mut self, candidates: &MembershipCandidates) {
        self.0.retain(|run, _| {
            candidates
                .0
                .get(run.node_id())
                .is_some_and(|node| node.incarnation == run.incarnation())
        });
    }
}

/// What membership reconciliation keeps from one pass to the next, behind the lock that
/// serializes membership changes.
#[derive(Debug, Default)]
struct MembershipJudgments {
    reported: ReportedAdmissionRefusals,
    refused: RefusedRuns,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StateMachineData {
    cluster_identity: Option<Arc<ClusterIdentityRecord>>,
    continuation_secret: Option<Arc<continuation_secret::ContinuationSecretRecord>>,
    licensing: Option<Arc<LicensingRecord>>,
    licensing_environment: Arc<LicensingEnvironment>,
    licensing_verification: Option<LicenseVerification>,
    parameters: Option<ClusterParameterRecord>,
    password_work: Option<nervix_models::PasswordCost>,
    user_directory_bootstrap: UserDirectoryBootstrap,
    next_user_account_id: UserAccountId,
    last_applied_log_id: Option<LogIdOf>,
    // Independently retained revisions share unchanged membership.
    last_membership: Arc<StoredMembershipOf>,
    runtime_revision: u64,
    placement_generation: u64,
    schedule: ScheduleRecords,
    domains: Records<DomainName, DomainState>,
    domain_clock_authorities: Records<DomainName, DomainClockAuthority>,
    users: Records<UserName, CommittedUser>,
    user_accounts: BTreeMap<UserAccountId, UserName>,
    resources: ResourceRecords,
    cordoned_node_ids: Records<ClusterNodeName, ()>,
    node_admission_fences: Records<ClusterNodeName, ClusterNodeIncarnation>,
    node_records: Records<ClusterNodeName, CommittedNodeRecord>,
    node_losses: Records<ClusterNodeName, nervix_models::NodeLoss>,
    run_admission_requests: Records<ClusterNodeName, nervix_models::CommittedRunAdmissionRequest>,
    run_admission_decisions: Records<ClusterNodeName, nervix_models::RunAdmissionDecision>,
    domain_mutations: Records<DomainName, DomainMutationLease>,
    domain_restore_installations: Records<DomainName, restore::DomainRestoreInstallation>,
    transactions: transaction_records::TransactionRecords,
    transaction_commit_plans: transaction_plan::TransactionCommitPlanRecords,
    transaction_reports: TransactionReportRecords,
    command_executions: command_execution::CommandExecutionRecords,
}

#[cfg(test)]
impl Default for StateMachineData {
    fn default() -> Self {
        Self::empty(Arc::default())
    }
}

impl StateMachineData {
    fn empty(licensing_environment: Arc<LicensingEnvironment>) -> Self {
        Self {
            cluster_identity: None,
            continuation_secret: None,
            licensing: None,
            licensing_environment,
            licensing_verification: None,
            parameters: None,
            password_work: None,
            user_directory_bootstrap: UserDirectoryBootstrap::Uninitialized,
            next_user_account_id: UserAccountId::FIRST,
            last_applied_log_id: None,
            last_membership: Arc::default(),
            runtime_revision: 0,
            placement_generation: 0,
            schedule: ScheduleRecords::default(),
            domains: Records::default(),
            domain_clock_authorities: Records::default(),
            users: Records::default(),
            user_accounts: BTreeMap::new(),
            resources: ResourceRecords::default(),
            cordoned_node_ids: Records::default(),
            node_admission_fences: Records::default(),
            node_records: Records::default(),
            node_losses: Records::default(),
            run_admission_requests: Records::default(),
            run_admission_decisions: Records::default(),
            domain_mutations: Records::default(),
            domain_restore_installations: Records::default(),
            transactions: transaction_records::TransactionRecords::default(),
            transaction_commit_plans: transaction_plan::TransactionCommitPlanRecords::default(),
            transaction_reports: TransactionReportRecords::default(),
            command_executions: command_execution::CommandExecutionRecords::default(),
        }
    }

    fn raise_password_work(&mut self, cost: nervix_models::PasswordCost) {
        if self
            .password_work
            .is_none_or(|current| cost.get() > current.get())
        {
            self.password_work = Some(cost);
        }
    }

    fn credential_revision(&self) -> nervix_models::CredentialRevision {
        let revision = match &self.last_applied_log_id {
            Some(applied) => applied.index,
            None => 0,
        };
        nervix_models::CredentialRevision::at_revision(revision)
    }

    fn find_user_by_account_id(&self, id: UserAccountId) -> Option<&CommittedUser> {
        let name = self.user_accounts.get(&id)?;
        self.users.get(name)
    }

    fn actor_tuple(
        &self,
        owner: UserAccountId,
    ) -> Option<(
        UserAccountId,
        nervix_models::UserAccessStatus,
        nervix_models::CredentialRevision,
    )> {
        self.find_user_by_account_id(owner).map(|user| {
            (
                user.account_id,
                user.record.status,
                user.credential_revision,
            )
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "allocates the next monotonic user account id or reports exhaustion without \
                      I/O"
        )
    )]
    fn install_new_user(
        &mut self,
        record: UserRecord,
    ) -> Result<UserAccountId, nervix_models::UserAccountIdExhausted> {
        let account_id = self.next_user_account_id;
        let next = account_id.next()?;
        self.next_user_account_id = next;
        self.user_directory_bootstrap = UserDirectoryBootstrap::Initialized;
        self.raise_password_work(record.password_credential.cost());
        let name = record.name.clone();
        let committed = CommittedUser {
            account_id,
            credential_revision: self.credential_revision(),
            record,
            credential_change: None,
        };
        self.users.insert(name.clone(), committed);
        self.user_accounts.insert(account_id, name);
        Ok(account_id)
    }

    /// Replaces an existing destination user's credential, labels, and access status while
    /// preserving its immutable destination `UserAccountId`.
    fn replace_existing_user(&mut self, record: UserRecord) {
        let account_id = self
            .users
            .get(&record.name)
            .verified("replace_existing_user is only called for an existing destination user")
            .account_id;
        self.user_directory_bootstrap = UserDirectoryBootstrap::Initialized;
        self.raise_password_work(record.password_credential.cost());
        let committed = CommittedUser {
            account_id,
            credential_revision: self.credential_revision(),
            record,
            credential_change: None,
        };
        self.users.insert(committed.record.name.clone(), committed);
    }

    fn remove_user(&mut self, name: &UserName) -> Option<CommittedUser> {
        let removed = self.users.get(name)?.clone();
        self.users.remove(name);
        self.user_accounts.remove(&removed.account_id);
        Some(removed)
    }

    fn user_records(&self) -> BTreeMap<UserName, UserRecord> {
        self.users
            .iter()
            .map(|(name, committed)| (name.clone(), committed.record.clone()))
            .collect()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "decides the typed consensus response for a proposed user creation without \
                      I/O"
        )
    )]
    fn finish_user_creation(
        &mut self,
        execution: &CommandExecution,
        if_not_exists: bool,
        name: &UserName,
        password_credential: &nervix_models::PasswordCredential,
        labels: &nervix_models::EntityLabels,
        authenticated_at: nervix_models::CredentialRevision,
    ) -> Result<CommandExecution, ConsensusConflict> {
        let owner = execution
            .owner()
            .verified("a proposed user creation retains its owner");
        let actor_ok = self.find_user_by_account_id(owner).is_some_and(|user| {
            user.record.status == nervix_models::UserAccessStatus::Enabled
                && user.credential_revision.matches(Some(authenticated_at))
        });
        if !actor_ok {
            return Err(ConsensusConflict::UserAccessAuthenticationSuperseded);
        }
        if let Err(issue) = self.validate_label_set(labels) {
            return Err(ConsensusConflict::EntityLabels {
                issue: Box::new(issue.current_context().clone()),
            });
        }
        let revision = self.credential_revision();
        let at = execution
            .admitted_at()
            .verified("a proposed user creation carries its admission time");
        let (already_existed, message) = if self.users.contains_key(name) {
            if !if_not_exists {
                return Err(ConsensusConflict::UserAlreadyExists { name: name.clone() });
            }
            (true, format!("user '{name}' already exists"))
        } else {
            self.install_new_user(UserRecord {
                name: name.clone(),
                password_credential: password_credential.clone(),
                labels: labels.clone(),
                status: nervix_models::UserAccessStatus::Enabled,
            })
            .map_err(|_| ConsensusConflict::UserAccountIdExhausted)?;
            (false, format!("created user '{name}'"))
        };
        let result = CommandExecutionResult {
            disposition: CommandExecutionDisposition::Completed { already_existed },
            message,
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        };
        Ok(execution
            .clone()
            .into_finished(revision.revision(), at, Box::new(result))
            .verified("a user creation is only proposed as an applying command"))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "decides the typed consensus response for a proposed password change without \
                      I/O"
        )
    )]
    fn finish_password_change(
        &mut self,
        execution: &CommandExecution,
        name: &UserName,
        expected_target: Option<UserAccountId>,
        password_credential: &nervix_models::PasswordCredential,
        authenticated_at: nervix_models::CredentialRevision,
    ) -> Result<CommandExecution, ConsensusConflict> {
        let owner = execution
            .owner()
            .verified("a proposed password change retains its owner");
        let actor = self.actor_tuple(owner);
        let target = self.users.get(name).map(|user| user.account_id);
        let is_self = match nervix_models::decide_user_password_change(
            actor,
            authenticated_at,
            target,
            expected_target,
        ) {
            nervix_models::UserPasswordChangeDecision::ActorSuperseded => {
                return Err(ConsensusConflict::UserPasswordAuthenticationSuperseded);
            }
            nervix_models::UserPasswordChangeDecision::TargetMissing => {
                return Err(ConsensusConflict::UserPasswordTargetMissing { name: name.clone() });
            }
            nervix_models::UserPasswordChangeDecision::Apply { is_self } => is_self,
        };
        let revision = self.credential_revision();
        let user = self
            .users
            .get_mut(name)
            .verified("target existence was verified before applying password change");
        user.record.password_credential = password_credential.clone();
        user.credential_revision = revision;
        user.credential_change = if is_self {
            Some(SelfCredentialChange {
                replaced: authenticated_at,
                reference: execution.reference.clone(),
            })
        } else {
            None
        };
        self.raise_password_work(password_credential.cost());

        let at = execution
            .admitted_at()
            .verified("a proposed password change carries its admission time");
        let result = CommandExecutionResult {
            disposition: CommandExecutionDisposition::Completed {
                already_existed: false,
            },
            message: format!("changed the password for user '{name}'"),
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        };
        Ok(execution
            .clone()
            .into_finished(revision.revision(), at, Box::new(result))
            .verified("a password change is only proposed as an applying command"))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "decides the typed consensus response for a proposed user access change \
                      without I/O"
        )
    )]
    fn finish_user_access_change(
        &mut self,
        execution: &CommandExecution,
        name: &UserName,
        expected_target: Option<UserAccountId>,
        desired: nervix_models::UserAccessStatus,
        authenticated_at: nervix_models::CredentialRevision,
    ) -> Result<CommandExecution, ConsensusConflict> {
        let owner = execution
            .owner()
            .verified("a proposed user access change retains its owner");
        let actor = self.actor_tuple(owner);
        let target = self
            .users
            .get(name)
            .map(|user| (user.account_id, user.record.status));
        let enabled_count = self
            .users
            .values()
            .filter(|user| user.record.status == nervix_models::UserAccessStatus::Enabled)
            .count();
        let revision = self.credential_revision();
        let at = execution
            .admitted_at()
            .verified("a proposed user access change carries its admission time");
        let (disposition, message) = match nervix_models::decide_user_access_change(
            actor,
            authenticated_at,
            target,
            expected_target,
            desired,
            enabled_count,
        ) {
            nervix_models::UserAccessDecision::ActorSuperseded => {
                return Err(ConsensusConflict::UserAccessAuthenticationSuperseded);
            }
            nervix_models::UserAccessDecision::TargetMissing => {
                return Err(ConsensusConflict::UserAccessTargetMissing { name: name.clone() });
            }
            nervix_models::UserAccessDecision::SelfTarget => {
                return Err(ConsensusConflict::UserAccessSelfTarget { name: name.clone() });
            }
            nervix_models::UserAccessDecision::LastEnabledUser => {
                return Err(ConsensusConflict::LastEnabledUser);
            }
            nervix_models::UserAccessDecision::Unchanged => (
                CommandExecutionDisposition::Unchanged,
                format!("user '{name}' is already {desired}"),
            ),
            nervix_models::UserAccessDecision::Apply(next) => {
                let user = self
                    .users
                    .get_mut(name)
                    .verified("target existence was verified before applying access change");
                user.record.status = next;
                user.credential_revision = revision;
                user.credential_change = None;
                let verb = match next {
                    nervix_models::UserAccessStatus::Enabled => "enabled",
                    nervix_models::UserAccessStatus::Disabled => "disabled",
                };
                (
                    CommandExecutionDisposition::Completed {
                        already_existed: false,
                    },
                    format!("{verb} user '{name}'"),
                )
            }
        };
        let result = CommandExecutionResult {
            disposition,
            message,
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        };
        Ok(execution
            .clone()
            .into_finished(revision.revision(), at, Box::new(result))
            .verified("a user access change is only proposed as an applying command"))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "decides the typed consensus response for a proposed user deletion without \
                      I/O"
        )
    )]
    fn finish_user_deletion(
        &mut self,
        execution: &CommandExecution,
        name: &UserName,
        expected_target: Option<UserAccountId>,
        authenticated_at: nervix_models::CredentialRevision,
    ) -> Result<CommandExecution, ConsensusConflict> {
        let owner = execution
            .owner()
            .verified("a proposed user deletion retains its owner");
        let actor = self.actor_tuple(owner);
        let target = self
            .users
            .get(name)
            .map(|user| (user.account_id, user.record.status));
        let enabled_count = self
            .users
            .values()
            .filter(|user| user.record.status == nervix_models::UserAccessStatus::Enabled)
            .count();
        let revision = self.credential_revision();
        let at = execution
            .admitted_at()
            .verified("a proposed user deletion carries its admission time");
        match nervix_models::decide_user_deletion(
            actor,
            authenticated_at,
            target,
            expected_target,
            enabled_count,
        ) {
            nervix_models::UserDeletionDecision::ActorSuperseded => {
                return Err(ConsensusConflict::UserAccessAuthenticationSuperseded);
            }
            nervix_models::UserDeletionDecision::TargetMissing => {
                return Err(ConsensusConflict::UserAccessTargetMissing { name: name.clone() });
            }
            nervix_models::UserDeletionDecision::SelfTarget => {
                return Err(ConsensusConflict::UserAccessSelfTarget { name: name.clone() });
            }
            nervix_models::UserDeletionDecision::LastEnabledUser => {
                return Err(ConsensusConflict::LastEnabledUser);
            }
            nervix_models::UserDeletionDecision::Delete => {
                self.remove_user(name)
                    .verified("target existence was verified before removing user");
            }
        }
        let result = CommandExecutionResult {
            disposition: CommandExecutionDisposition::Completed {
                already_existed: false,
            },
            message: format!("deleted user '{name}'"),
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        };
        Ok(execution
            .clone()
            .into_finished(revision.revision(), at, Box::new(result))
            .verified("a user deletion is only proposed as an applying command"))
    }

    fn domain_resource_planning_inputs(&self, domain: &DomainName) -> DomainResourcePlanningInputs {
        let status = ResourceVersionStatus::from(&self.resources);
        let catalog = self
            .resources
            .catalog
            .iter()
            .filter(|(key, _)| key.domain == *domain)
            .map(|(key, record)| (key.identifier.clone(), record.labels.clone()))
            .collect();
        let completed_versions = status
            .uploads
            .completed_versions()
            .filter(|id| id.domain == *domain)
            .cloned()
            .collect();
        DomainResourcePlanningInputs {
            catalog,
            completed_versions,
        }
    }

    fn schedule_topology_inputs(&self) -> ScheduleTopologyInputs {
        let membership = self.last_membership.membership();
        let voters: PlanningInputSet<ClusterNodeName> = membership.voter_ids().collect();
        let cordoned = self
            .cordoned_node_ids
            .keys()
            .filter(|node_id| voters.contains(node_id))
            .cloned()
            .collect();
        ScheduleTopologyInputs {
            records: membership
                .nodes()
                .filter_map(|(node, _)| {
                    self.node_records
                        .get(node)
                        .map(|record| (node.clone(), record.clone()))
                })
                .collect(),
            lost_runs: membership
                .nodes()
                .filter_map(|(node, _)| {
                    self.node_losses
                        .get(node)
                        .map(|loss| ClusterNodeIdentity::new(node.clone(), loss.incarnation))
                })
                .collect(),
            members: membership
                .nodes()
                .map(|(node_id, _)| node_id.clone())
                .collect(),
            voters,
            cordoned,
        }
    }

    /// Every input a transaction of `domain` is planned and checked against, from this one state.
    fn transaction_control(&self, domain: &DomainName) -> TransactionControlSnapshot {
        TransactionControlSnapshot {
            planning_inputs: self.domain_planning_inputs(domain),
            resources: (&self.resources).into(),
            hostname_owners: self.hostname_owners_beside(domain),
        }
    }

    /// The history the state of the unit `placed` belongs to: its owner's, which began when the unit
    /// got that owner or, when that is later, when the owner's current run began. A unit without an
    /// owner that committed a record has none.
    fn checkpoint_lineage(
        &self,
        placed: &nervix_models::UnitRecord,
    ) -> Option<nervix_models::CheckpointLineage> {
        let owner = placed.actual.execution_node()?;
        let admitted_run = self.node_records.get(owner)?;
        Some(nervix_models::CheckpointLineage::new(
            placed.owner_revision.max(admitted_run.revision),
        ))
    }

    /// The committed owner history of each placed unit. A node record for a server that owns no
    /// unit does not change any of these histories.
    fn checkpoint_lineages(
        &self,
    ) -> BTreeMap<nervix_models::DomainNodeUnitRef, nervix_models::CheckpointLineage> {
        let mut checkpoint_lineages = BTreeMap::new();
        for (domain, _) in self.schedule.schedules() {
            for (unit, placement) in self.schedule.units(domain) {
                let Some(lineage) = self.checkpoint_lineage(placement) else {
                    continue;
                };
                let key = nervix_models::DomainNodeUnitRef::new(
                    nervix_models::DomainNodeRef::node_in(
                        domain.clone(),
                        unit.node.kind,
                        unit.node.identifier.clone(),
                    ),
                    unit.unit,
                );
                checkpoint_lineages.insert(key, lineage);
            }
        }
        checkpoint_lineages
    }

    /// What every node applies from this state: the schedule, the domains, their clock authorities
    /// and the MQTT session retirements their ingestor instances owe, under the runtime revision.
    fn runtime_state(&self) -> ConsensusRuntimeState {
        ConsensusRuntimeState {
            parameters: self.parameters,
            revision: self.runtime_revision,
            schedule: (&self.schedule).into(),
            checkpoint_lineages: self.checkpoint_lineages(),
            domains: (&self.domains).into(),
            domain_clock_authorities: (&self.domain_clock_authorities).into(),
            mqtt_session_retirements: self.schedule.owed_session_retirements(),
            recorded_moves: self.schedule.recorded_moves(),
        }
    }

    fn record_runtime_revision(
        &mut self,
        revision: u64,
        applied: &AppliedConsensusCommand,
        checkpoint_lineages_changed: bool,
    ) {
        // Inspectors keep a continuation across an unrelated server's return. The runtime
        // installer still wakes when an actual owner's admitted run changes its checkpoint line.
        if applied.schedule_changed || applied.domains_changed || checkpoint_lineages_changed {
            self.runtime_revision = revision;
        }
    }

    fn advance_domain_clock_authority(
        &mut self,
        domain: &DomainName,
        owner: Option<ClusterNodeIdentity>,
    ) {
        let current = self
            .domain_clock_authorities
            .get(domain)
            .cloned()
            .unwrap_or_else(DomainClockAuthority::initial);
        let next = current.checked_reassign(owner).assured(
            "a domain-clock authority cannot be reassigned 2^64 times in the lifetime of a cluster",
        );
        self.domain_clock_authorities.insert(domain.clone(), next);
    }

    /// A stopped domain leaves its clock: a paced domain's authority advances to no owner, so a
    /// later start assigns one afresh.
    fn release_stopped_domain_clock(&mut self, domain_id: &DomainName) {
        let paced = self
            .domains
            .get(domain_id)
            .is_some_and(|domain| domain.config.pace.is_paced());
        if paced {
            self.advance_domain_clock_authority(domain_id, None);
        } else {
            self.domain_clock_authorities.remove(domain_id);
        }
    }

    /// Applies a stop request at the revision of the entry that carries it. A running domain, and a
    /// paused one, begins stopping only under the mutation that holds it, if any holds it; a
    /// stopping domain takes the request whatever holds it. Returns whether the domain changed.
    fn request_domain_stop(
        &mut self,
        domain_id: &DomainName,
        request: &nervix_models::StopRequest,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<bool, DomainStopRequestConflict> {
        let Some(domain) = self.domains.get(domain_id) else {
            return Err(Report::new(DomainStopRequestConflict::MissingDomain {
                domain: domain_id.clone(),
            }));
        };
        match domain.status {
            DomainStatus::Stopped => return Ok(false),
            DomainStatus::Stopping => {}
            DomainStatus::Running | DomainStatus::Paused => {
                validate_domain_mutation(self, domain_id, mutation)
                    .change_context(DomainStopRequestConflict::Held)?;
            }
        }
        if let nervix_models::StopRequest::Licensing(_) = request
            && self.licensing_stop().is_none()
        {
            return Err(Report::new(DomainStopRequestConflict::LicensingGateOpen {
                domain: domain_id.clone(),
            }));
        }
        let revision = match &self.last_applied_log_id {
            Some(log_id) => log_id.index,
            None => 0,
        };
        let domain = self
            .domains
            .get_mut(domain_id)
            .verified("the domain's presence was checked above, in the same applied entry");
        let admission = domain.request_stop(request.clone(), revision);
        Ok(matches!(
            admission,
            nervix_models::StopRequestAdmission::Began
                | nervix_models::StopRequestAdmission::Joined
        ))
    }

    /// Withdraws an operator's stop request. Returns whether the domain changed.
    fn withdraw_domain_stop_request(
        &mut self,
        domain_id: &DomainName,
        reference: &nervix_models::CommandExecutionReference,
    ) -> bool {
        let Some(domain) = self.domains.get_mut(domain_id) else {
            return false;
        };
        if domain.withdraw_stop_request(reference) == nervix_models::StopWithdrawal::NotHeld {
            return false;
        }
        self.record_stop_withdrawal(reference, StopRequestWithdrawal::Clause);
        true
    }

    /// Ends the stop that began at `began_at_revision`, if the domain is still in it. Returns
    /// whether the domain changed.
    fn end_domain_stop(
        &mut self,
        domain_id: &DomainName,
        began_at_revision: u64,
        ending: &nervix_models::StopEnding,
    ) -> error_stack::Result<bool, DomainStopRequestConflict> {
        let Some(domain) = self.domains.get_mut(domain_id) else {
            return Ok(false);
        };
        let Some(stopping) = domain.stopping() else {
            return Ok(false);
        };
        if stopping.began_at_revision != began_at_revision {
            return Err(Report::new(DomainStopRequestConflict::AnotherStop {
                domain: domain_id.clone(),
            }));
        }
        if let nervix_models::StopEnding::Enforced { by } = ending
            && !stopping.holds(by)
        {
            return Err(Report::new(DomainStopRequestConflict::EnforcerWithdrawn {
                domain: domain_id.clone(),
                request: by.clone(),
            }));
        }
        domain.end_stop(ending.clone());
        self.release_stopped_domain_clock(domain_id);
        Ok(true)
    }

    /// Records what the teardown of the stop that ended the domain at `start_version` cut.
    /// Returns whether the domain changed.
    fn record_domain_stop_report(
        &mut self,
        domain_id: &DomainName,
        start_version: u64,
        report: &nervix_models::DomainStopReport,
    ) -> bool {
        let Some(domain) = self.domains.get_mut(domain_id) else {
            return false;
        };
        if domain.start_version != start_version {
            return false;
        }
        domain.record_stop_report(report.clone())
    }

    fn reconcile_domain_clock_authority(
        &mut self,
        domain_id: &DomainName,
        expected_start_version: u64,
        expected_authority: &DomainClockAuthority,
        owner: &Option<ClusterNodeIdentity>,
    ) -> bool {
        let current_domain = self.domains.get(domain_id);
        let current_authority = self
            .domain_clock_authorities
            .get(domain_id)
            .cloned()
            .unwrap_or_else(DomainClockAuthority::initial);
        let eligible = current_domain.is_some_and(|domain| {
            domain.start_version == expected_start_version
                && !matches!(domain.status, DomainStatus::Stopped)
                && domain.config.pace.is_paced()
        }) && &current_authority == expected_authority;
        if !eligible || expected_authority.owner() == owner.as_ref() {
            return false;
        }

        self.advance_domain_clock_authority(domain_id, owner.clone());
        true
    }
}

/// A snapshot a peer is staging into this node's own snapshot storage.
///
/// Sections arrive one at a time and are sealed as they complete, so the transfer never holds more
/// than one section in memory regardless of how large the snapshot is.
struct IncomingSnapshotTransfer {
    transfer_id: u64,
    generation: u64,
    vote: VoteOf,
    meta: SnapshotMeta<CommittedLeaderIdOf<TypeConfig>, ClusterNodeName, Node>,
    section_count: u32,
    total_bytes: u64,
    /// The section being assembled, and how many of its declared bytes have arrived.
    section: PendingSection,
    staged_sections: u32,
    staged_bytes: u64,
}

struct PendingSection {
    index: u32,
    declared_bytes: u64,
    bytes: Vec<u8>,
}

/// One completed section, taken out of the transfer so it can be sealed outside the lock.
struct StagedSection {
    generation: u64,
    index: u32,
    bytes: Vec<u8>,
}

impl IncomingSnapshotTransfer {
    fn new(
        transfer_id: u64,
        generation: u64,
        vote: VoteOf,
        meta: SnapshotMeta<CommittedLeaderIdOf<TypeConfig>, ClusterNodeName, Node>,
        section_count: u32,
        total_bytes: u64,
    ) -> Self {
        Self {
            transfer_id,
            generation,
            vote,
            meta,
            section_count,
            total_bytes,
            section: PendingSection {
                index: 0,
                declared_bytes: 0,
                bytes: Vec::new(),
            },
            staged_sections: 0,
            staged_bytes: 0,
        }
    }

    fn verify_id(&self, transfer_id: u64) -> Result<(), Report<SnapshotTransferError>> {
        if self.transfer_id != transfer_id {
            return Err(Report::new(SnapshotTransferError::Superseded {
                expected: self.transfer_id,
                actual: transfer_id,
            }));
        }
        Ok(())
    }

    /// Take one chunk, and return the section it completed.
    fn append_chunk(
        &mut self,
        transfer_id: u64,
        chunk: SnapshotChunkPart,
        section_limit: u64,
        chunk_limit: usize,
    ) -> Result<Option<StagedSection>, Report<SnapshotTransferError>> {
        self.verify_id(transfer_id)?;
        if chunk.bytes.len() > chunk_limit {
            return Err(Report::new(SnapshotTransferError::ChunkTooLarge {
                actual: chunk.bytes.len(),
                limit: chunk_limit,
            }));
        }
        if chunk.section_bytes > section_limit {
            return Err(Report::new(SnapshotTransferError::SectionTooLarge {
                actual: chunk.section_bytes,
                limit: section_limit,
            }));
        }
        if chunk.section_index != self.staged_sections || chunk.section_index >= self.section_count
        {
            return Err(Report::new(SnapshotTransferError::WrongSection {
                expected: self.staged_sections,
                actual: chunk.section_index,
            }));
        }
        if chunk.offset == 0 {
            self.section = PendingSection {
                index: chunk.section_index,
                declared_bytes: chunk.section_bytes,
                bytes: Vec::new(),
            };
        }
        if self.section.index != chunk.section_index
            || self.section.declared_bytes != chunk.section_bytes
        {
            return Err(Report::new(SnapshotTransferError::WrongSection {
                expected: self.section.index,
                actual: chunk.section_index,
            }));
        }
        let received = u64::try_from(self.section.bytes.len())
            .assured("supported targets have a pointer width no larger than u64");
        if chunk.offset != received {
            return Err(Report::new(SnapshotTransferError::WrongOffset {
                expected: received,
                actual: chunk.offset,
            }));
        }
        let chunk_bytes = u64::try_from(chunk.bytes.len())
            .assured("supported targets have a pointer width no larger than u64");
        let end = received.checked_add(chunk_bytes).ok_or_else(|| {
            Report::new(SnapshotTransferError::ExceedsDeclaredLength {
                declared: self.section.declared_bytes,
            })
        })?;
        if end > self.section.declared_bytes {
            return Err(Report::new(SnapshotTransferError::ExceedsDeclaredLength {
                declared: self.section.declared_bytes,
            }));
        }
        self.section
            .bytes
            .try_reserve(chunk.bytes.len())
            .map_err(|cause| {
                Report::new(cause)
                    .change_context(SnapshotTransferError::Allocation { requested: end })
            })?;
        self.section.bytes.extend_from_slice(&chunk.bytes);
        if end < self.section.declared_bytes {
            return Ok(None);
        }
        self.staged_sections = self
            .staged_sections
            .checked_add(1)
            .ok_or_else(|| Report::new(SnapshotTransferError::TooManySections))?;
        self.staged_bytes = self.staged_bytes.checked_add(end).ok_or_else(|| {
            Report::new(SnapshotTransferError::ExceedsDeclaredLength {
                declared: self.total_bytes,
            })
        })?;
        if self.staged_bytes > self.total_bytes {
            return Err(Report::new(SnapshotTransferError::ExceedsDeclaredLength {
                declared: self.total_bytes,
            }));
        }
        Ok(Some(StagedSection {
            generation: self.generation,
            index: self.section.index,
            bytes: std::mem::take(&mut self.section.bytes),
        }))
    }

    fn complete(
        self,
        transfer_id: u64,
    ) -> Result<CompletedSnapshotTransfer, Report<SnapshotTransferError>> {
        self.verify_id(transfer_id)?;
        if self.staged_sections != self.section_count || self.staged_bytes != self.total_bytes {
            return Err(Report::new(SnapshotTransferError::Incomplete {
                expected: self.total_bytes,
                actual: self.staged_bytes,
            }));
        }
        Ok(CompletedSnapshotTransfer {
            generation: self.generation,
            vote: self.vote,
            meta: self.meta,
            section_count: self.section_count,
            total_bytes: self.total_bytes,
        })
    }
}

struct CompletedSnapshotTransfer {
    generation: u64,
    vote: VoteOf,
    meta: SnapshotMeta<CommittedLeaderIdOf<TypeConfig>, ClusterNodeName, Node>,
    section_count: u32,
    total_bytes: u64,
}

/// One arriving chunk of one snapshot section.
struct SnapshotChunkPart {
    section_index: u32,
    section_bytes: u64,
    offset: u64,
    bytes: Vec<u8>,
}

#[derive(Debug, Error)]
enum SnapshotTransferError {
    #[error("node '{peer}' has no active snapshot transfer")]
    Missing { peer: ClusterNodeName },
    #[error("snapshot transfer {actual} superseded transfer {expected}")]
    Superseded { expected: u64, actual: u64 },
    #[error("snapshot chunk offset {actual} differs from expected offset {expected}")]
    WrongOffset { expected: u64, actual: u64 },
    #[error("snapshot chunk names section {actual}, expected section {expected}")]
    WrongSection { expected: u32, actual: u32 },
    #[error("snapshot section declares {actual} bytes, exceeding the {limit}-byte limit")]
    SectionTooLarge { actual: u64, limit: u64 },
    #[error("snapshot transfer staged more sections than it declared")]
    TooManySections,
    #[error("snapshot chunk contains {actual} bytes, exceeding the {limit}-byte limit")]
    ChunkTooLarge { actual: usize, limit: usize },
    #[error("snapshot transfer would exceed its declared {declared}-byte length")]
    ExceedsDeclaredLength { declared: u64 },
    #[error("snapshot transfer ended at {actual} bytes, expected {expected}")]
    Incomplete { expected: u64, actual: u64 },
    #[error("snapshot transfer could not allocate its first {requested} bytes")]
    Allocation { requested: u64 },
    #[error("raft rejected the completed snapshot: {0}")]
    Install(String),
    #[error("the arriving snapshot section could not be sealed: {0}")]
    Stage(String),
}

#[derive(Debug, Error)]
pub enum ConsensusError {
    #[error("the current leader has not committed this node's record announcement")]
    NodeRecordAnnouncementPending,
    #[error("the node record announcement does not name its authenticated sender")]
    NodeRecordSenderMismatch,
    #[error("the current leader has not committed this node's run-admission request")]
    RunAdmissionRequestPending,
    #[error("the run-admission request does not name its authenticated sender")]
    RunAdmissionSenderMismatch,
    #[error("cluster identity operation failed")]
    ClusterIdentity,
    #[error("consensus storage failed")]
    Storage,
    #[error("consensus storage failed")]
    RaftStorage,
    #[error("raft startup failed")]
    Startup,
    #[error("failed to create raft client endpoint")]
    Endpoint,
    #[error("raft transport failed")]
    Transport,
    #[error("raft write failed")]
    RaftWrite,
    #[error("consensus state changed: {0}")]
    Conflict(ConsensusConflict),
    #[error("raft returned an unexpected response to a state mutation")]
    UnexpectedResponse,
    /// This node cannot propose as the writable leader. `observed` says what it knew when it was
    /// refused: another node leads, no leader is known, or it leads but could not confirm its
    /// lease and may still lead.
    #[error("this node cannot propose as the leader: {observed}")]
    LeadershipLost { observed: LeadershipObservation },
    #[error("node '{0}' is not a raft member")]
    NodeNotFound(String),
    #[error("cannot identify the current incarnation of raft member '{0}'")]
    NodeIncarnationUnknown(String),
    #[error("cannot drop process '{expected}' because the current process is '{observed}'")]
    NodeIncarnationChanged {
        expected: ClusterNodeIdentity,
        observed: ClusterNodeIdentity,
    },
    #[error("cannot drop live node '{0}'; stop the node before removing it")]
    RemoveLiveNode(String),
    #[error("cannot remove the local leader node '{0}'")]
    RemoveLocalLeader(String),
    #[error("cannot remove the last raft voter '{0}'")]
    RemoveLastVoter(String),
    #[error("timed out changing raft membership after {timeout:?}: {operation}")]
    MembershipChangeTimeout {
        operation: String,
        timeout: Duration,
    },
    #[error(
        "the retained raft log holds {retained} bytes against a {cap}-byte cap and did not \
         reclaim within {waited:?}"
    )]
    LogRetentionSaturated {
        retained: u64,
        cap: u64,
        waited: Duration,
    },
}

#[derive(Debug, Error)]
enum ProtocolOriginError {
    #[error(
        "authenticated node '{authenticated}' cannot submit {operation} for declared origin \
         '{declared}'"
    )]
    Mismatch {
        operation: &'static str,
        authenticated: ClusterNodeName,
        declared: ClusterNodeName,
    },
}

fn validate_protocol_origin(
    authenticated: &ClusterNodeName,
    declared: &ClusterNodeName,
    operation: &'static str,
) -> Result<(), Report<ProtocolOriginError>> {
    if authenticated == declared {
        return Ok(());
    }
    Err(Report::new(ProtocolOriginError::Mismatch {
        operation,
        authenticated: authenticated.clone(),
        declared: declared.clone(),
    }))
}

impl ConsensusError {
    /// Renders the semantic failure at a client boundary while retaining its typed source in
    /// the report. Raft and I/O errors remain report frames rather than string-only variants.
    pub fn report_message<C: error_stack::Context>(report: &Report<C>) -> String {
        let Some(error) = report.downcast_ref::<Self>() else {
            return report.to_string();
        };
        match error {
            Self::Conflict(
                ConsensusConflict::LicenseDecision { .. }
                | ConsensusConflict::ClusterKeyRotation { .. }
                | ConsensusConflict::LicensingStop { .. },
            ) => format!("{report:#}"),
            Self::Storage => match report.downcast_ref::<io::Error>() {
                Some(source) => format!("consensus storage failed: {source}"),
                None => error.to_string(),
            },
            Self::RaftStorage => {
                match report.downcast_ref::<RaftError<TypeConfig, ClientWriteError<TypeConfig>>>() {
                    Some(RaftError::Fatal(openraft::error::Fatal::StorageError(source))) => {
                        format!("consensus storage failed: {source}")
                    }
                    _ => error.to_string(),
                }
            }
            Self::RaftWrite => {
                match report.downcast_ref::<RaftError<TypeConfig, ClientWriteError<TypeConfig>>>() {
                    Some(source) => format!("raft write failed: {source}"),
                    None => error.to_string(),
                }
            }
            _ => error.to_string(),
        }
    }

    /// The report of a write Raft did not accept on `local`. A write Raft forwarded is a leadership
    /// refusal, observed from the leader it names and the tenure `local` observed when it proposed
    /// the write and after the refusal.
    fn raft_write_report(
        error: RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
        local: &ClusterNodeName,
        proposed_under: Option<&LeaderTenure>,
        refused_under: Option<&LeaderTenure>,
    ) -> Report<Self> {
        let context = match &error {
            RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => {
                Self::LeadershipLost {
                    observed: LeadershipObservation::of_refused_write(
                        forward.leader_id.clone(),
                        local,
                        proposed_under,
                        refused_under,
                    ),
                }
            }
            RaftError::Fatal(openraft::error::Fatal::StorageError(_)) => Self::RaftStorage,
            _ => Self::RaftWrite,
        };
        Report::new(error).change_context(context)
    }
}

#[derive(Debug, Error)]
pub enum ConsensusTransactionError {
    #[error("consensus proposal failed")]
    Consensus,
    #[error(transparent)]
    Mutation(#[from] TransactionMutationError),
    #[error("raft returned an invalid transaction response")]
    InvalidResponse,
}

/// Owns the consensus runtime lifecycle and grants operation-specific capabilities.
///
/// Keep this owner at cluster startup and shutdown. Give consumers only the capability
/// they need; cloning a capability preserves that capability's authority.
///
/// ```
/// use nervix_consensus::{Administrator, Consensus, Observer, Proposer, ProtocolReceiver};
/// fn grant_capabilities(consensus: &Consensus) {
///     let observer: Observer = consensus.observer();
///     let proposer: Proposer = consensus.proposer();
///     let receiver: ProtocolReceiver = consensus.protocol_receiver();
///     let administrator: Administrator = consensus.administrator();
///     let read_only: Observer = proposer.observer();
///     let local_node = proposer.local_node_id();
///     let admin_observation: Observer = administrator.observer();
/// }
/// ```
pub struct Consensus {
    inner: Arc<ConsensusState>,
}

/// Reads replicated state, leadership, membership, and their change notifications.
///
/// Queries return the state currently applied on this node. Reads may lag the leader;
/// they provide no linearizable-read barrier.
///
/// Observation cannot propose commands:
/// ```compile_fail
/// use nervix_consensus::Observer;
/// use nervix_models::DomainName;
/// async fn mutate(observer: Observer, domain: DomainName) {
///     observer.stop_domain(domain).await;
/// }
/// ```
/// Observation cannot process Raft protocol traffic:
/// ```compile_fail
/// use nervix_consensus::{Observer, TypeConfig, VoteRequest};
/// async fn receive(observer: Observer, vote: VoteRequest<TypeConfig>) {
///     observer.vote(vote).await;
/// }
/// ```
/// Observation cannot acquire administration:
/// ```compile_fail
/// use nervix_consensus::Observer;
/// fn escalate(observer: Observer) {
///     observer.administrator();
/// }
/// ```
/// Its shared state is private:
/// ```compile_fail
/// use nervix_consensus::Observer;
/// fn access_shared_state(observer: Observer) {
///     let state = observer.inner;
/// }
/// ```
/// Observation cannot convert into proposal authority:
/// ```compile_fail
/// use nervix_consensus::{Observer, Proposer};
/// fn escalate(observer: Observer) {
///     let proposer: Proposer = observer.into();
/// }
/// ```
#[derive(Clone)]
pub struct Observer {
    inner: Arc<ConsensusState>,
}

/// Proposes replicated commands and includes read-only observation.
///
/// This capability authorizes proposal attempts. Leadership may change after an earlier
/// check, so Raft acceptance determines whether each proposal succeeds. A proposal Raft refuses
/// because this node cannot write as the leader returns [`ConsensusError::LeadershipLost`] with
/// what this node observed: the leader Raft names, no leader, or its own unconfirmed lease.
///
/// A leader that decides a proposal from the state its node applied waits for
/// [`Proposer::caught_up_tenure`] before it reads that state.
///
/// A proposer cannot change Raft membership:
/// ```compile_fail
/// use nervix_consensus::Proposer;
/// use nervix_models::ClusterNodeName;
/// async fn administer(proposer: Proposer, node: ClusterNodeName) {
///     proposer.drop_node(&node).await;
/// }
/// ```
/// A proposer cannot process Raft protocol traffic:
/// ```compile_fail
/// use nervix_consensus::{Proposer, TypeConfig, VoteRequest};
/// async fn receive(proposer: Proposer, vote: VoteRequest<TypeConfig>) {
///     proposer.vote(vote).await;
/// }
/// ```
#[derive(Clone)]
pub struct Proposer {
    observer: Observer,
}

/// Receives Raft protocol traffic without proposal or administration authority.
///
/// Protocol receivers cannot propose commands:
/// ```compile_fail
/// use nervix_consensus::ProtocolReceiver;
/// use nervix_models::DomainName;
/// async fn propose(receiver: ProtocolReceiver, domain: DomainName) {
///     receiver.stop_domain(domain).await;
/// }
/// ```
/// Protocol receivers cannot administer membership:
/// ```compile_fail
/// use nervix_consensus::ProtocolReceiver;
/// use nervix_models::ClusterNodeName;
/// async fn administer(receiver: ProtocolReceiver, node: ClusterNodeName) {
///     receiver.drop_node(&node).await;
/// }
/// ```
#[derive(Clone)]
pub struct ProtocolReceiver {
    inner: Arc<ConsensusState>,
}

/// Initializes and changes membership, reconciles peers, and transfers leadership.
///
/// Administration does not grant replicated-command proposals:
/// ```compile_fail
/// use nervix_consensus::Administrator;
/// use nervix_models::DomainName;
/// async fn propose(administrator: Administrator, domain: DomainName) {
///     administrator.stop_domain(domain).await;
/// }
/// ```
/// Administration does not grant protocol receipt:
/// ```compile_fail
/// use nervix_consensus::{Administrator, TypeConfig, VoteRequest};
/// async fn receive(administrator: Administrator, vote: VoteRequest<TypeConfig>) {
///     administrator.vote(vote).await;
/// }
/// ```
#[derive(Clone)]
pub struct Administrator {
    inner: Arc<ConsensusState>,
}

struct ConsensusState {
    raft: NervixRaft,
    /// Wakes proposal waiters for a change in the local leader's quorum evidence.
    write_lease_updates: watch::Receiver<()>,
    #[cfg(feature = "turmoil")]
    simulation_seed: u64,
    // The Raft runtime independently owns the store as both log storage and state machine.
    store: FjallStore,
    opened_log: OpenedLog,
    local_node_id: ClusterNodeName,
    interconnect_advertise_addr: NodeEndpoint,
    interconnect: Transport,
    connectivity: ConnectivityFault,
    /// A test harness's refusal of one proposal; inert outside test builds.
    lease_refusal: LeaseRefusal,
    membership_interruption: MembershipInterruption,
    raft_retention: RaftRetentionPolicy,
    operations: RaftOperationSettings,
    largest_membership: usize,
    /// Serializes membership changes, and holds the admission refusals the leader has reported
    /// and the newcomer runs it refused, for the node quota or for their prerequisites.
    membership_mutation: AsyncMutex<MembershipJudgments>,
    /// The verdicts on live runs this node holds while it leads, replaced by every membership
    /// reconciliation and withdrawn once a reconciliation finds another node leading.
    admission_verdicts: watch::Sender<Option<AdmissionVerdicts>>,
    incoming_snapshots: Mutex<BTreeMap<ClusterNodeName, IncomingSnapshotTransfer>>,
    events: ConsensusEvents,
    metrics_task: Mutex<Option<JoinHandle<()>>>,
    retention_task: Mutex<Option<JoinHandle<()>>>,
}

#[cfg(feature = "testing")]
#[derive(Clone, Debug, Default)]
pub struct ConsensusTestProbe {
    /// The harness and Raft network clients retain this node's controls and observations together.
    inner: Arc<ConsensusTestProbeState>,
}

#[cfg(feature = "testing")]
#[derive(Debug, Default)]
struct ConsensusTestProbeState {
    /// `FjallStore` retains a clone after construction so live delay and failure controls continue
    /// to reach the storage worker without borrowing this probe.
    storage_fault: StorageFault,
    /// `FjallStore` retains a clone after construction, as it does of the storage fault.
    application_hold: ApplicationHold,
    append_stream_counts: Mutex<BTreeMap<ClusterNodeName, AppendStreamCounts>>,
    connectivity: ConnectivityFault,
    lease_refusal: LeaseRefusal,
    membership_interruption: MembershipInterruption,
    append_submission_fault: AppendSubmissionFaults,
    retention: Mutex<RetentionCounts>,
}

/// What this node's log retention did, as a test harness counts it.
#[cfg(feature = "testing")]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetentionCounts {
    /// Times the retention task woke after its first pass: a completed snapshot, a crossing of the
    /// snapshot byte threshold or a finished removal woke it.
    pub wakes: u64,
    /// Measurements of the covered log, each a scan back from the completed snapshot.
    pub measurements: u64,
}

#[cfg(feature = "testing")]
#[derive(Debug, Default)]
struct AppendStreamCounts {
    /// Non-ended caller inputs, including initial management-only probes.
    replication_attempts: u64,
    attempts: u64,
    opened: u64,
}

#[cfg(feature = "testing")]
impl ConsensusTestProbe {
    /// Refuse the uniform continuation after a promotion's joint entry has applied.
    pub async fn interrupt_voter_promotion(&self, joining: ClusterNodeName) {
        self.inner
            .membership_interruption
            .arm(joining, self.inner.storage_fault.clone())
            .await;
    }

    pub async fn interrupted_membership(
        &self,
        joining: &ClusterNodeName,
    ) -> Option<InterruptedMembership> {
        self.inner.membership_interruption.witness(joining).await
    }

    /// Fail this node's next nonempty append submission to `target`, then allow later traffic.
    pub async fn fail_next_append_submission(&self, target: ClusterNodeName) {
        self.inner.append_submission_fault.arm(target).await;
    }

    pub async fn append_submission_failure(&self) -> Option<AppendSubmissionFailure> {
        self.inner.append_submission_fault.delivered().await
    }

    pub fn storage_fault(&self) -> StorageFault {
        self.inner.storage_fault.clone()
    }

    /// What this node's log retention has done since the node started.
    pub fn retention_counts(&self) -> RetentionCounts {
        *self.inner.retention.lock()
    }

    /// Delay every completed consensus storage sync; a zero duration disables the delay.
    pub fn set_storage_commit_delay(&self, delay: Duration) {
        self.inner.storage_fault.set_after_sync_delay(delay);
    }

    /// Delay each empty append answer after the follower has processed it.
    pub fn set_heartbeat_response_delay(&self, delay: Duration) {
        self.inner.connectivity.set_heartbeat_response_delay(delay);
    }

    pub fn delayed_heartbeat_requests(&self) -> u64 {
        self.inner.connectivity.delayed_heartbeat_requests()
    }

    pub fn append_stream_open_count(&self, target: &ClusterNodeName) -> u64 {
        let counts = self.inner.append_stream_counts.lock();
        match counts.get(target) {
            Some(count) => count.opened,
            None => 0,
        }
    }

    pub fn append_stream_attempt_count(&self, target: &ClusterNodeName) -> u64 {
        let counts = self.inner.append_stream_counts.lock();
        match counts.get(target) {
            Some(count) => count.attempts,
            None => 0,
        }
    }

    /// Caller-gated replication inputs, including initial management probes that fail before data.
    pub fn replication_attempt_count(&self, target: &ClusterNodeName) -> u64 {
        let counts = self.inner.append_stream_counts.lock();
        match counts.get(target) {
            Some(count) => count.replication_attempts,
            None => 0,
        }
    }

    pub fn block_connectivity(&self) {
        self.inner.connectivity.block();
    }

    pub fn restore_connectivity(&self) {
        self.inner.connectivity.restore();
    }

    pub fn hold_admission_reply_to(&self, peer: ClusterNodeName) {
        self.inner.connectivity.hold_admission_reply_to(peer);
    }

    pub async fn wait_for_held_admission_reply(&self) {
        self.inner
            .connectivity
            .wait_for_held_admission_reply()
            .await;
    }

    pub fn release_admission_reply(&self) {
        self.inner.connectivity.release_admission_reply();
    }

    /// Makes this node refuse `reference`'s next `write` the way a leader whose lease lapsed
    /// refuses a write: before appending it, naming no leader, while it keeps leading its term.
    pub async fn refuse_command_write_as_lapsed_lease(
        &self,
        reference: nervix_models::CommandExecutionReference,
        write: CommandWrite,
    ) {
        self.inner
            .lease_refusal
            .arm(NamedWrite::Command { reference, write })
            .await;
    }

    /// Whether this node refused `reference`'s `write` as the refusal armed for it.
    pub async fn command_write_refused_as_lapsed_lease(
        &self,
        reference: &nervix_models::CommandExecutionReference,
        write: CommandWrite,
    ) -> bool {
        let target = NamedWrite::Command {
            reference: reference.clone(),
            write,
        };
        self.inner.lease_refusal.delivered(&target).await
    }

    /// Refuse this node's next licensing `write` the way a leader whose lease lapsed refuses a
    /// write; the proposal after it goes ahead.
    pub async fn refuse_next_licensing_write_as_lapsed_lease(&self, write: LicensingWrite) {
        self.inner
            .lease_refusal
            .arm(NamedWrite::Licensing(write))
            .await;
    }

    /// Simulate a lease lapse before the licensing refusal a scenario observes.
    pub async fn refuse_licensing_write_after_unobserved_lapse(&self, write: LicensingWrite) {
        self.inner
            .lease_refusal
            .arm_after_unobserved_lapse(NamedWrite::Licensing(write))
            .await;
    }

    /// Whether this node refused its licensing `write` as the refusal armed for it.
    pub async fn licensing_write_refused_as_lapsed_lease(&self, write: LicensingWrite) -> bool {
        self.inner
            .lease_refusal
            .delivered(&NamedWrite::Licensing(write))
            .await
    }

    /// Holds back this node's application of the next committed licensing `write`, and with it of
    /// everything the log holds after it, until the hold is released. The node keeps replicating,
    /// so it can become the leader with those entries still unapplied.
    pub fn hold_next_licensing_application(&self, write: LicensingWrite) {
        self.inner
            .application_hold
            .arm(NamedWrite::Licensing(write));
    }

    /// Whether this node holds back its application of a committed licensing `write`.
    pub fn holds_licensing_application(&self, write: LicensingWrite) -> bool {
        self.inner
            .application_hold
            .holds(&NamedWrite::Licensing(write))
    }

    /// Holds back this node's application of `reference`'s committed `write` the same way.
    pub fn hold_command_application(
        &self,
        reference: nervix_models::CommandExecutionReference,
        write: CommandWrite,
    ) {
        self.inner
            .application_hold
            .arm(NamedWrite::Command { reference, write });
    }

    /// Whether this node holds back its application of `reference`'s committed `write`.
    pub fn holds_command_application(
        &self,
        reference: &nervix_models::CommandExecutionReference,
        write: CommandWrite,
    ) -> bool {
        self.inner.application_hold.holds(&NamedWrite::Command {
            reference: reference.clone(),
            write,
        })
    }

    /// Lets this node apply the entry it holds back and everything after it.
    pub fn release_held_application(&self) {
        self.inner.application_hold.release();
    }

    /// Refuse this node's next proposal that ends `domain`'s stop the way a leader whose lease
    /// lapsed refuses a write; the proposal after it goes ahead.
    pub async fn refuse_next_domain_stop_ending_as_lapsed_lease(&self, domain: DomainName) {
        self.inner
            .lease_refusal
            .arm(NamedWrite::DomainStopEnding { domain })
            .await;
    }

    /// Whether this node's proposal that ends `domain`'s stop reached the armed refusal.
    pub async fn domain_stop_ending_refused_as_lapsed_lease(&self, domain: &DomainName) -> bool {
        self.inner
            .lease_refusal
            .delivered(&NamedWrite::DomainStopEnding {
                domain: domain.clone(),
            })
            .await
    }

    fn record_append_stream_open(&self, target: &ClusterNodeName) {
        let mut counts = self.inner.append_stream_counts.lock();
        let count = counts.entry(target.clone()).or_default();
        count.opened = count
            .opened
            .checked_add(1)
            .verified("a bounded fixture cannot exhaust its append-stream open counter");
    }

    fn record_append_stream_attempt(&self, target: &ClusterNodeName) {
        let mut counts = self.inner.append_stream_counts.lock();
        let count = counts.entry(target.clone()).or_default();
        count.attempts = count
            .attempts
            .checked_add(1)
            .verified("a bounded fixture cannot exhaust its append-stream attempt counter");
    }

    fn record_replication_attempt(&self, target: &ClusterNodeName) {
        let mut counts = self.inner.append_stream_counts.lock();
        let count = counts.entry(target.clone()).or_default();
        count.replication_attempts = count
            .replication_attempts
            .checked_add(1)
            .verified("a bounded fixture cannot exhaust its replication attempt counter");
    }
}

trait AppendStreamOpenRecorder: Clone + Send + Sync + 'static {
    fn record_replication_attempt(&self, _target: &ClusterNodeName) {}
    fn record_append_stream_open(&self, target: &ClusterNodeName);
    fn record_append_stream_attempt(&self, target: &ClusterNodeName);
    fn connectivity_fault(&self) -> ConnectivityFault;
    fn lease_refusal(&self) -> LeaseRefusal;
    fn membership_interruption(&self) -> MembershipInterruption {
        MembershipInterruption::default()
    }

    fn append_submission_fault(&self, _target: &ClusterNodeName) -> AppendSubmissionFault {
        AppendSubmissionFault::default()
    }

    /// Count one wake of this node's log retention after its first pass.
    fn record_retention_wake(&self) {}

    /// Count one measurement of this node's covered log.
    fn record_retention_measurement(&self) {}
}

impl AppendStreamOpenRecorder for () {
    fn record_append_stream_open(&self, _target: &ClusterNodeName) {}
    fn record_append_stream_attempt(&self, _target: &ClusterNodeName) {}

    fn connectivity_fault(&self) -> ConnectivityFault {
        ConnectivityFault::default()
    }

    fn lease_refusal(&self) -> LeaseRefusal {
        LeaseRefusal::default()
    }

    fn membership_interruption(&self) -> MembershipInterruption {
        MembershipInterruption::default()
    }
}

#[cfg(feature = "testing")]
impl AppendStreamOpenRecorder for ConsensusTestProbe {
    fn record_replication_attempt(&self, target: &ClusterNodeName) {
        ConsensusTestProbe::record_replication_attempt(self, target);
    }

    fn append_submission_fault(&self, target: &ClusterNodeName) -> AppendSubmissionFault {
        self.inner.append_submission_fault.for_target(target)
    }

    fn record_append_stream_open(&self, target: &ClusterNodeName) {
        ConsensusTestProbe::record_append_stream_open(self, target);
    }

    fn record_append_stream_attempt(&self, target: &ClusterNodeName) {
        ConsensusTestProbe::record_append_stream_attempt(self, target);
    }

    fn connectivity_fault(&self) -> ConnectivityFault {
        self.inner.connectivity.clone()
    }

    fn lease_refusal(&self) -> LeaseRefusal {
        self.inner.lease_refusal.clone()
    }

    fn membership_interruption(&self) -> MembershipInterruption {
        self.inner.membership_interruption.clone()
    }

    fn record_retention_wake(&self) {
        let mut counts = self.inner.retention.lock();
        counts.wakes = counts
            .wakes
            .checked_add(1)
            .assured("a scenario's retention wakes fit in u64");
    }

    fn record_retention_measurement(&self) {
        let mut counts = self.inner.retention.lock();
        counts.measurements = counts
            .measurements
            .checked_add(1)
            .assured("a scenario's covered-log measurements fit in u64");
    }
}

/// The consensus event bus, and the one way a Raft transition reaches an attached session.
///
/// A transition is already the node's own record of itself, which is why publishing goes through
/// [`Self::report`] rather than through the sender directly: the log and the bus carry the same
/// text, and the log carries it whether or not anyone is attached. Subscribers here are live
/// sessions only, so a node serving none is the ordinary case rather than a failure, and the
/// send's outcome adds nothing the `info` line has not already recorded.
#[derive(Clone)]
struct ConsensusEvents {
    sender: broadcast::Sender<String>,
}

impl ConsensusEvents {
    fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self { sender }
    }

    /// Record a transition of this node's consensus state and offer it to attached sessions.
    fn report(&self, message: String) {
        info!("{message}");
        self.sender
            .send(message)
            .discarded("the info line above is this transition's record, attached session or not");
    }

    fn subscribe(&self) -> broadcast::Receiver<String> {
        self.sender.subscribe()
    }
}

impl std::ops::Deref for Proposer {
    type Target = Observer;

    fn deref(&self) -> &Self::Target {
        &self.observer
    }
}

impl Consensus {
    pub fn observer(&self) -> Observer {
        Observer {
            inner: self.inner.clone(),
        }
    }

    pub fn proposer(&self) -> Proposer {
        Proposer {
            observer: self.observer(),
        }
    }

    pub fn protocol_receiver(&self) -> ProtocolReceiver {
        ProtocolReceiver {
            inner: self.inner.clone(),
        }
    }

    pub fn administrator(&self) -> Administrator {
        Administrator {
            inner: self.inner.clone(),
        }
    }

    pub async fn open(
        path: impl AsRef<Path>,
        settings: ConsensusSettings,
    ) -> error_stack::Result<Self, ConsensusError> {
        let db = Self::open_database(
            path.as_ref().to_path_buf(),
            &settings.executor,
            settings.database,
            settings.database_failures.clone(),
        )
        .await
        .map_err(|error| Report::new(error).change_context(ConsensusError::Storage))?;
        let store = FjallStore::from_database(
            db,
            settings.executor.clone(),
            settings.operations,
            settings.raft_retention,
            settings.licensing.clone(),
            settings.database_failures.clone(),
        )
        .await
        .map_err(|error| Report::new(error).change_context(ConsensusError::Storage))?;
        Self::from_store(store, settings, ()).await
    }

    #[cfg(feature = "testing")]
    pub async fn open_with_test_probe(
        path: impl AsRef<Path>,
        settings: ConsensusSettings,
        test_probe: ConsensusTestProbe,
    ) -> Result<Self, Report<ConsensusError>> {
        let db = Self::open_database(
            path.as_ref().to_path_buf(),
            &settings.executor,
            settings.database,
            settings.database_failures.clone(),
        )
        .await
        .map_err(|error| Report::new(error).change_context(ConsensusError::Storage))?;
        let store = FjallStore::from_database_with_test_hooks(
            db,
            settings.executor.clone(),
            test_probe.storage_fault(),
            test_probe.inner.application_hold.clone(),
            settings.operations,
            settings.raft_retention,
            settings.licensing.clone(),
            settings.database_failures.clone(),
        )
        .await
        .map_err(|error| Report::new(error).change_context(ConsensusError::Storage))?;
        Self::from_store(store, settings, test_probe).await
    }

    /// Opens and recovers the consensus database, whose genuine failures, its background work's
    /// included, `failures` reports.
    async fn open_database(
        path: PathBuf,
        executor: &nervix_execution::Executor,
        capacity: nervix_models::DatabaseCapabilities,
        failures: nervix_models::LocalDatabaseFailures,
    ) -> io::Result<Database> {
        let reservation = executor
            .reserve(nervix_execution::MemoryClass::Management, 4096)
            .await
            .map_err(io::Error::other)?;
        executor
            .ordered_consensus_io()
            .run(reservation, move |_, _| {
                Database::builder(path)
                    .cache_size(capacity.cache_bytes)
                    .max_journaling_size(capacity.journal_bytes)
                    .worker_threads(
                        usize::try_from(capacity.workers.get())
                            .assured("validated database workers fit the node"),
                    )
                    .max_cached_files(Some(
                        usize::try_from(capacity.max_open_files.get())
                            .assured("validated open-file limits fit this platform"),
                    ))
                    .with_poison_listener(local_database::poison_listener(failures.clone()))
                    .open()
                    .stop_on_failure(
                        &failures,
                        nervix_models::LocalDatabaseStore::Engine,
                        nervix_models::LocalDatabaseOperation::Open,
                    )
                    .map_err(io::Error::other)
            })
            .await
            .map_err(io::Error::other)?
    }

    #[tracing::instrument(
        name = "consensus_node",
        level = "info",
        skip_all,
        fields(
            cluster = %settings.cluster_name,
            node = %settings.node_id,
            local_addr = %settings.interconnect.local_addr(),
        ),
    )]
    async fn from_store<Recorder>(
        store: FjallStore,
        settings: ConsensusSettings,
        append_stream_open_recorder: Recorder,
    ) -> Result<Self, Report<ConsensusError>>
    where
        Recorder: AppendStreamOpenRecorder,
    {
        settings
            .operations
            .validate_execution(settings.executor.limits())
            .change_context(ConsensusError::Startup)?;
        let retention = settings.raft_retention.policy(&settings.operations);
        let heartbeat_interval =
            u64::try_from(settings.raft_timings.heartbeat_interval().as_millis())
                .unwrap_or(u64::MAX);
        let election_timeout_min =
            u64::try_from(settings.raft_timings.election_timeout_min().as_millis())
                .unwrap_or(u64::MAX);
        // A follower that acknowledged replication sent within the last heartbeat interval already
        // knows what a heartbeat would tell it, so sustained writes send none. The window never
        // takes more than half of the gap before the minimum election timeout, which keeps one
        // interval plus the window below that timeout and leaves the rest for delivery.
        let election_gap = election_timeout_min
            .checked_sub(heartbeat_interval)
            .assured("RaftTimings keeps the minimum election timeout above the heartbeat interval");
        let heartbeat_min_interval = heartbeat_interval.min(election_gap / 2);
        let config = StdArc::new(
            Config {
                cluster_name: settings.cluster_name,
                heartbeat_interval,
                heartbeat_min_interval: Some(heartbeat_min_interval),
                election_timeout_min,
                election_timeout_max: u64::try_from(
                    settings.raft_timings.election_timeout_max().as_millis(),
                )
                .unwrap_or(u64::MAX),
                // A restarted voter may time out before discovery reconnects it to a healthy
                // leader. Pre-vote lets the current quorum reject that stale candidate without
                // advancing the term and tearing down the leader's replication streams.
                enable_pre_vote: Some(true),
                // The log reader fills a batch to the append target and never splits a command,
                // so the byte bound comes from storage. This only caps how many entries one
                // batch may gather before that bound is reached.
                max_payload_entries: *settings.operations.append_batch_entries.value(),
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(
                    retention.snapshot_entry_threshold,
                ),
                max_in_snapshot_log_to_keep: retention.covered_entries_retained,
                // One snapshot moves section by section under one deadline, so this covers the
                // whole transfer rather than one chunk of it.
                install_snapshot_timeout: u64::try_from(
                    settings
                        .operations
                        .snapshot_transfer_timeout
                        .value()
                        .as_millis(),
                )
                .unwrap_or(u64::MAX),
                max_append_entries: Some(*settings.operations.api_batch_capacity.value()),
                replication_lag_threshold: RaftOperationSettings::replication_lag_threshold(
                    retention.snapshot_entry_threshold,
                ),
                snapshot_max_chunk_size: settings.executor.limits().bulk_chunk_bytes.as_u64(),
                purge_batch_size: *settings.operations.purge_batch_entries.value(),
                api_channel_size: Some(*settings.operations.api_channel_capacity.value()),
                notification_channel_size: Some(
                    *settings.operations.notification_channel_capacity.value(),
                ),
                state_machine_channel_size: Some(
                    *settings.operations.state_machine_channel_capacity.value(),
                ),
                log_stage_capacity: Some(
                    *settings.operations.state_machine_channel_capacity.value(),
                ),
                api_batch_capacity: *settings.operations.api_batch_capacity.value(),
                api_batch_linger_ms: 0,
                backoff: settings.operations.backoff(),
                enable_tick: true,
                enable_heartbeat: true,
                enable_elect: true,
                removed_leader_step_down: openraft::StepDownPolicy::After(
                    u64::try_from(
                        settings
                            .operations
                            .membership_step_down_delay
                            .value()
                            .as_millis(),
                    )
                    .verified("validated consensus milliseconds"),
                ),
                allow_log_reversion: Some(false),
                enable_leader_restore: Some(true),
                // The library retains a deprecated chunk-sender field that Nervix never reads;
                // every active configuration field is explicit above.
                ..Config::default()
            }
            .validate()
            .map_err(|error| Report::new(error).change_context(ConsensusError::Startup))?,
        );

        let connectivity = append_stream_open_recorder.connectivity_fault();
        let lease_refusal = append_stream_open_recorder.lease_refusal();
        let membership_interruption = append_stream_open_recorder.membership_interruption();
        let retention_recorder = append_stream_open_recorder.clone();
        let network = NetworkFactory {
            local_node_id: settings.node_id.clone(),
            interconnect: settings.interconnect.clone(),
            executor: settings.executor.clone(),
            operations: settings.operations,
            connectivity: connectivity.clone(),
            append_stream_open_recorder,
            snapshot_transfer_ids: Arc::new(SnapshotTransferIds::new()),
        };
        let opened_log = OpenedLog::of(&store)
            .await
            .map_err(|error| Report::new(error).change_context(ConsensusError::Storage))?;
        let opening = Raft::new(
            settings.node_id.clone(),
            config,
            network,
            store.clone(),
            store.clone(),
        );
        #[cfg(feature = "turmoil")]
        let opening = RaftRuntime::scope(settings.simulation_seed, opening);
        let raft = opening
            .await
            .map_err(|error| Report::new(error).change_context(ConsensusError::Startup))?;
        let events = ConsensusEvents::new(*settings.operations.event_capacity.value());
        let mut rx = raft.metrics();
        let metrics_node = settings.node_id.clone();
        let mut write_lease =
            write_readiness::WriteLeaseSignal::observed(&rx.borrow_watched(), &metrics_node);
        let (write_lease_wake, write_lease_updates) = watch::channel(());
        let metrics_events = events.clone();
        let metrics_task = nervix_primitives::task::spawn(async move {
            let mut last_transition = None;
            loop {
                nervix_primitives::task::consume_budget().await;
                if rx.changed().await.is_err() {
                    break;
                }
                let metrics = rx.borrow_watched().clone();
                write_readiness::WriteLeaseSignal::observed(&metrics, &metrics_node)
                    .publish(&mut write_lease, &write_lease_wake);
                let transition = RaftTransition {
                    state: format!("{:?}", metrics.state),
                    term: metrics.current_term,
                    leader: metrics.current_leader.clone(),
                };
                if last_transition.as_ref() != Some(&transition) {
                    let leader = match &transition.leader {
                        Some(leader) => leader.as_str(),
                        None => "(none)",
                    };
                    let last_applied = match metrics.last_applied {
                        Some(last_applied) => last_applied.index.to_string(),
                        None => "(none)".to_string(),
                    };
                    let summary = format!(
                        "raft transition: state={} leader={leader} term={} last_log_index={} \
                         last_applied={last_applied}",
                        transition.state,
                        transition.term,
                        metrics.last_log_index.unwrap_or_default(),
                    );
                    metrics_events.report(summary);
                    last_transition = Some(transition);
                }
            }
        });

        let retention_task = nervix_primitives::task::spawn(
            retention::RetentionTask::new(
                raft.clone(),
                store.clone(),
                retention,
                retention_recorder,
            )
            .run(),
        );
        let consensus = Self {
            inner: Arc::new(ConsensusState {
                raft,
                write_lease_updates,
                #[cfg(feature = "turmoil")]
                simulation_seed: settings.simulation_seed,
                store,
                opened_log,
                local_node_id: settings.node_id,
                interconnect_advertise_addr: settings.interconnect_advertise_addr,
                interconnect: settings.interconnect,
                connectivity,
                lease_refusal,
                membership_interruption,
                raft_retention: retention,
                operations: settings.operations,
                largest_membership: settings.largest_membership,
                membership_mutation: AsyncMutex::new(MembershipJudgments::default()),
                admission_verdicts: watch::channel(None).0,
                incoming_snapshots: Mutex::new(BTreeMap::new()),
                events,
                metrics_task: Mutex::new(Some(metrics_task)),
                retention_task: Mutex::new(Some(retention_task)),
            }),
        };
        consensus
            .register_protocol_handlers()
            .change_context(ConsensusError::Startup)?;
        Ok(consensus)
    }

    fn register_protocol_handlers(&self) -> Result<(), Report<HandlerRegistrationError>> {
        self.register_node_record_announcement_handler()?;
        self.register_run_admission_request_handler()?;
        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::RuntimeAdmissionRead, _, _>(move |context, _request| {
                let receiver = receiver.clone();
                async move {
                    let reply = receiver.runtime_admission_read().await;
                    #[cfg(feature = "testing")]
                    if reply.is_ok() {
                        receiver
                            .inner
                            .connectivity
                            .pause_admission_reply(context.peer_node_id())
                            .await;
                    }
                    #[cfg(not(feature = "testing"))]
                    let _ = context;
                    match reply {
                        Ok(read_log_id) => Ok(read_log_id.log_id().clone().into()),
                        Err(error) => Err(wire::ConsensusRequestError::raft(error)),
                    }
                }
            })?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::HeartbeatRequest, _, _>(move |context, request| {
                let receiver = receiver.clone();
                async move {
                    receiver
                        .inner
                        .connectivity
                        .check()
                        .map_err(wire::ConsensusRequestError::raft)?;
                    validate_protocol_origin(
                        context.peer_node_id(),
                        request.0.origin_node_id(),
                        "a heartbeat",
                    )
                    .map_err(wire::ConsensusRequestError::invalid_origin)?;
                    let request = match request.0.into_request() {
                        Ok(request) => request,
                        Err(error) => {
                            return Err(wire::ConsensusRequestError::invalid_request(error));
                        }
                    };
                    {
                        let response = receiver.append_entries(request).await;
                        #[cfg(feature = "testing")]
                        receiver.inner.connectivity.after_heartbeat_append().await;
                        let mapping_input = response.map(wire::AppendEntriesResponseRecord::from);
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(mapping_error) => {
                                Err((wire::ConsensusRequestError::raft)(mapping_error))
                            }
                        }
                    }
                }
            })?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_duplex_handler::<wire::OpenAppendStream, _, _>(
                move |context, request, items| {
                    let receiver = receiver.clone();
                    async move {
                        receiver.inner.connectivity.check().map_err(|error| {
                            nervix_interconnect::StreamHandlerError::with_cause(Report::new(error))
                        })?;
                        validate_protocol_origin(
                            context.peer_node_id(),
                            &request.leader_node_id,
                            "an append stream",
                        )
                        .map_err(nervix_interconnect::StreamHandlerError::with_cause)?;
                        let answers =
                            receiver.answer_append_stream(context.peer_node_id().clone(), items);
                        Ok(nervix_interconnect::DuplexResponses::new(answers.map(Ok)))
                    }
                },
            )?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::RequestPreVote, _, _>(move |context, request| {
                let receiver = receiver.clone();
                async move {
                    receiver
                        .inner
                        .connectivity
                        .check()
                        .map_err(wire::ConsensusRequestError::raft)?;
                    validate_protocol_origin(
                        context.peer_node_id(),
                        request.0.origin_node_id(),
                        "a pre-vote request",
                    )
                    .map_err(wire::ConsensusRequestError::invalid_origin)?;
                    {
                        let mapping_input = receiver
                            .pre_vote(request.0.into_request())
                            .await
                            .map(wire::VoteResponseRecord::from);
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(mapping_error) => {
                                Err((wire::ConsensusRequestError::raft)(mapping_error))
                            }
                        }
                    }
                }
            })?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::RequestVote, _, _>(move |context, request| {
                let receiver = receiver.clone();
                async move {
                    receiver
                        .inner
                        .connectivity
                        .check()
                        .map_err(wire::ConsensusRequestError::raft)?;
                    validate_protocol_origin(
                        context.peer_node_id(),
                        request.0.origin_node_id(),
                        "a vote request",
                    )
                    .map_err(wire::ConsensusRequestError::invalid_origin)?;
                    {
                        let mapping_input = receiver
                            .vote(request.0.into_request())
                            .await
                            .map(wire::VoteResponseRecord::from);
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(mapping_error) => {
                                Err((wire::ConsensusRequestError::raft)(mapping_error))
                            }
                        }
                    }
                }
            })?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::BeginSnapshotTransfer, _, _>(move |context, request| {
                let receiver = receiver.clone();
                async move {
                    receiver
                        .inner
                        .connectivity
                        .check()
                        .map_err(wire::ConsensusRequestError::raft)?;
                    validate_protocol_origin(
                        context.peer_node_id(),
                        request.origin_node_id(),
                        "a snapshot transfer",
                    )
                    .map_err(wire::ConsensusRequestError::invalid_origin)?;
                    let transfer = request
                        .into_start()
                        .map_err(wire::ConsensusRequestError::invalid_request)?;
                    receiver
                        .begin_snapshot_transfer(
                            context.peer_node_id().clone(),
                            transfer.transfer_id,
                            transfer.vote,
                            transfer.meta,
                            transfer.section_count,
                            transfer.total_bytes,
                        )
                        .map_err(wire::ConsensusRequestError::snapshot_transfer)
                }
            })?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::SnapshotChunk, _, _>(move |context, request| {
                let receiver = receiver.clone();
                async move {
                    receiver
                        .inner
                        .connectivity
                        .check()
                        .map_err(wire::ConsensusRequestError::raft)?;
                    receiver
                        .append_snapshot_chunk(
                            context.peer_node_id(),
                            request.transfer_id,
                            SnapshotChunkPart {
                                section_index: request.section_index,
                                section_bytes: request.section_bytes,
                                offset: request.offset,
                                bytes: request.bytes,
                            },
                        )
                        .await
                        .map_err(wire::ConsensusRequestError::snapshot_transfer)
                }
            })?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::FinishSnapshotTransfer, _, _>(move |context, request| {
                let receiver = receiver.clone();
                async move {
                    receiver
                        .inner
                        .connectivity
                        .check()
                        .map_err(wire::ConsensusRequestError::raft)?;
                    {
                        let mapping_input = receiver
                            .finish_snapshot_transfer(context.peer_node_id(), request.transfer_id)
                            .await
                            .map(wire::SnapshotResponseRecord::from);
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(mapping_error) => Err(
                                (wire::ConsensusRequestError::snapshot_transfer)(mapping_error),
                            ),
                        }
                    }
                }
            })?;

        let receiver = self.protocol_receiver();
        self.inner
            .interconnect
            .register_handler::<wire::TransferLeadership, _, _>(move |context, request| {
                let receiver = receiver.clone();
                async move {
                    receiver
                        .inner
                        .connectivity
                        .check()
                        .map_err(wire::ConsensusRequestError::raft)?;
                    validate_protocol_origin(
                        context.peer_node_id(),
                        request.origin_node_id(),
                        "a leadership transfer",
                    )
                    .map_err(wire::ConsensusRequestError::invalid_origin)?;
                    {
                        let mapping_input = receiver
                            .transfer_leader(request.into_request())
                            .await
                            .map(wire::TransferLeadershipResponse::from);
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(mapping_error) => {
                                Err((wire::ConsensusRequestError::raft)(mapping_error))
                            }
                        }
                    }
                }
            })?;

        Ok(())
    }

    pub async fn shutdown(&self) {
        self.inner.raft.shutdown().await.discarded(
            "openraft joins its core task inside this call and always answers Ok; the core's own \
             outcome is not exposed here",
        );
        self.inner.store.wait_for_idle().await.assured(
            "the live consensus executor owns the ordered worker and its no-op barrier cannot fail",
        );
        self.inner.store.sync_before_close().await.discarded(
            "a genuine failure of the sync stopped the node as the store reported it, and the \
             store still closes for a process that outlives the report",
        );
        let metrics_task = self.inner.metrics_task.lock().take();
        let retention_task = self.inner.retention_task.lock().take();
        for handle in [metrics_task, retention_task] {
            let Some(handle) = handle else {
                continue;
            };
            handle.abort();
            // The abort makes a cancellation the expected outcome and it says nothing new. The
            // task's panic would have ended the process, and its join re-raises one where nothing
            // did.
            match handle.await {
                Ok(()) | Err(nervix_primitives::task::Cancelled) => {}
            }
        }
    }
}

/// The transaction work due at one instant of one replicated revision, and when more becomes due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionMaintenance {
    /// Open transactions whose inactivity deadline has passed, earliest first.
    pub inactive: Vec<String>,
    /// The next inactivity deadline that has not passed yet.
    pub next_inactivity: Option<nervix_models::Timestamp>,
    /// Transactions whose commit is in progress, in id order.
    pub committing: Vec<String>,
    /// Aged tombstones no applying execution can resume through, in finish order.
    pub removable: Vec<String>,
    /// When the next retained transaction that has not aged out yet finished; it ages out once the
    /// tombstone retention passed since then.
    pub next_finished: Option<nervix_models::Timestamp>,
}

impl Observer {
    pub fn subscribe_events(&self) -> broadcast::Receiver<String> {
        self.inner.events.subscribe()
    }

    pub fn subscribe_schedule(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.schedule_tx.subscribe()
    }

    pub fn subscribe_applied(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.applied_tx.subscribe()
    }

    /// Whether this node has applied an entry that a leadership after `tenure` wrote. Entries apply
    /// in the order of the leaderships that wrote them, so nothing that `tenure` wrote and this node
    /// has not applied by then is applied any more.
    pub fn has_applied_past(&self, tenure: &LeaderTenure) -> bool {
        match self.inner.store.inner.last_applied() {
            Some(applied) => tenure.precedes(&applied),
            None => false,
        }
    }

    /// The Raft term of the last log entry this node applied, if any.
    pub fn last_applied_term(&self) -> Option<u64> {
        self.inner
            .store
            .inner
            .last_applied()
            .map(|applied| applied.leader_id.term)
    }

    pub fn subscribe_domains(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.domain_tx.subscribe()
    }

    pub fn subscribe_resources(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.resource_tx.subscribe()
    }

    pub fn subscribe_transactions(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.transaction_tx.subscribe()
    }

    /// The applied index of the last publication that admitted, advanced, finished, expired or
    /// reclaimed a command execution. Store open and snapshot installation also publish. One
    /// retained index coalesces a burst. Subscribe before reading command executions.
    pub fn subscribe_command_executions(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.command_execution_tx.subscribe()
    }

    /// The applied index of the last publication that changed a domain's mutation lease: a command,
    /// or another holder, taking, renewing or giving it up. Subscribe before reading the leases.
    pub fn subscribe_domain_mutations(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.domain_mutation_tx.subscribe()
    }

    /// The applied index of the last publication that changed what restore staging retention
    /// reads: a domain restore installation, or whether an installing restore still applies.
    /// Subscribe before reading the retention.
    pub fn subscribe_restore_retention(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.restore_retention_tx.subscribe()
    }

    /// The applied index of the last publication that changed the committed cluster parameters.
    /// Subscribe before reading them.
    pub fn subscribe_cluster_parameters(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.parameters_tx.subscribe()
    }

    /// The last applied revision that changed the presence of the cluster identity or the
    /// admission fences. Ordinary application writes leave this subscription quiet.
    pub fn subscribe_membership_inputs(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.membership_tx.subscribe()
    }

    /// The applied index of the last publication that changed a cordon, node record or loss
    /// verdict. Store open and snapshot installation also publish. One retained index coalesces
    /// a burst of writes. Subscribe before reading any of these inputs.
    pub fn subscribe_placement_inputs(&self) -> watch::Receiver<u64> {
        self.inner.store.inner.placement_tx.subscribe()
    }

    /// Observe retained leadership and membership changes without exposing OpenRaft to callers.
    /// The watcher reports what changes after this call and no election before it, so subscribe
    /// before reading the leadership or the membership.
    pub fn subscribe_topology(&self) -> RaftTopologyWatcher {
        RaftTopologyWatcher::of(&self.inner.raft)
    }

    pub async fn current_schedule(&self) -> ClusterSchedule {
        (&self.inner.store.inner.state().schedule).into()
    }

    /// Every move this node's applied schedule records, with the revision it applied last.
    pub fn recorded_moves(&self) -> AppliedRecordedMoves {
        let state = self.inner.store.inner.state();
        let revision = match &state.last_applied_log_id {
            Some(log_id) => log_id.index,
            None => 0,
        };
        AppliedRecordedMoves {
            revision,
            moves: state.schedule.recorded_moves(),
        }
    }

    /// The record of `unit` in `domain`, as this node applied it.
    pub fn unit_record(&self, domain: &DomainName, unit: &NodeUnitRef) -> Option<UnitRecord> {
        self.inner
            .store
            .inner
            .state()
            .schedule
            .unit(domain, unit)
            .cloned()
    }

    /// What the moves that the command executing under `reference` asked for left it when they
    /// ended, while that command still applies.
    pub fn ended_moves(
        &self,
        reference: &nervix_models::CommandExecutionReference,
    ) -> Vec<nervix_models::EndedMove> {
        self.inner
            .store
            .inner
            .state()
            .command_executions
            .ended_moves(reference)
    }

    /// Waits until this node has applied `revision`, or until its state machine stops.
    pub async fn wait_until_applied(&self, revision: u64) -> bool {
        let mut applied = self.subscribe_applied();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the applied revision is read, so an entry applied after the read
            // wakes the wait.
            drop(applied.borrow_and_update());
            if self
                .applied_revision()
                .is_some_and(|applied| applied >= revision)
            {
                return true;
            }
            if applied.changed().await.is_err() {
                return false;
            }
        }
    }

    /// Capture every authoritative state-machine input used to plan work in one domain.
    pub async fn domain_planning_inputs(&self, domain: &DomainName) -> DomainPlanningInputs {
        self.inner
            .store
            .inner
            .state()
            .domain_planning_inputs(domain)
    }

    /// Whether everything `reads` name is as it was read, in this node's applied state.
    pub fn validate_domain_reads(
        &self,
        reads: &DomainReads,
    ) -> error_stack::Result<(), DomainReadConflict> {
        self.inner.store.inner.state().validate_domain_reads(reads)
    }

    /// The committed records of `domain` in this node's applied state.
    pub fn domain_records(&self, domain: &DomainName) -> DomainRecords {
        self.inner.store.inner.state().domain_records(domain)
    }

    pub async fn transaction_control_snapshot(
        &self,
        domain: &DomainName,
    ) -> TransactionControlSnapshot {
        self.inner.store.inner.state().transaction_control(domain)
    }
    pub async fn current_revision(&self) -> u64 {
        let state = self.inner.store.inner.state();
        match &state.last_applied_log_id {
            Some(log_id) => log_id.index,
            None => 0,
        }
    }

    /// The index of the newest log entry this node applied, absent until it applies one. The
    /// first entry of a cluster is its initial membership at index 0, so 0 is an applied revision.
    pub fn applied_revision(&self) -> Option<u64> {
        let state = self.inner.store.inner.state();
        let log_id = state.last_applied_log_id.as_ref()?;
        Some(log_id.index)
    }
    pub async fn current_domains(&self) -> BTreeMap<DomainName, DomainState> {
        (&self.inner.store.inner.state().domains).into()
    }
    pub async fn current_transactions(&self) -> BTreeMap<String, ReplicatedTransaction> {
        (&self.inner.store.inner.state().transactions).into()
    }
    /// What the leader's transaction maintenance has to do at `now` in the current replicated
    /// state, and when the next of it becomes due. It reads the indexes of due work, so it costs the
    /// transactions that are active or due, never every retained tombstone.
    pub async fn transaction_maintenance(
        &self,
        now: nervix_models::Timestamp,
        finished_before: nervix_models::Timestamp,
    ) -> TransactionMaintenance {
        let state = self.inner.store.inner.state();
        TransactionMaintenance {
            inactive: state.transactions.inactive_at(now),
            next_inactivity: state.transactions.next_inactivity_after(now),
            committing: state.transactions.committing(),
            removable: state.finished_transaction_removals(finished_before),
            next_finished: state.transactions.next_finished_after(finished_before),
        }
    }
    pub async fn current_transaction(&self, id: &str) -> Option<ReplicatedTransaction> {
        self.inner.store.inner.state().transactions.get(id).cloned()
    }
    pub async fn current_transaction_report(
        &self,
        identity: &nervix_models::TransactionPreviewIdentity,
    ) -> error_stack::Result<TransactionImpactReport, TransactionReportReadError> {
        self.inner
            .store
            .inner
            .state()
            .transaction_reports
            .report(identity)
    }
    pub async fn current_transaction_commit_step(
        &self,
        transaction_id: &str,
        index: usize,
    ) -> error_stack::Result<FrozenTransactionCommitStep, TransactionCommitPlanReadError> {
        self.inner
            .store
            .inner
            .state()
            .transaction_commit_plans
            .step(transaction_id, index)
    }
    pub async fn current_domain_mutation(
        &self,
        domain: &DomainName,
    ) -> Option<DomainMutationLease> {
        self.inner
            .store
            .inner
            .state()
            .domain_mutations
            .get(domain)
            .cloned()
    }

    /// Wait until the current state lets this command acquire or rejoin the domain's lease.
    /// The caller still proposes through consensus, which arbitrates concurrent acquisitions.
    pub async fn wait_for_command_domain_mutation_turn(
        &self,
        domain: &DomainName,
        reference: &nervix_models::CommandExecutionReference,
    ) -> bool {
        let store = &self.inner.store.inner;
        domain_mutation::wait_for_mutation_turn(
            store.domain_mutation_tx.subscribe(),
            self.subscribe_domains(),
            || {
                let state = store.state_machine.read();
                if state
                    .command_executions
                    .get(reference)
                    .is_some_and(|execution| execution.domain_mutation(domain).is_some())
                {
                    return true;
                }
                state
                    .domains
                    .get(domain)
                    .is_none_or(|domain| domain.status != DomainStatus::Stopping)
                    && state.domain_mutations.get(domain).is_none_or(|lease| {
                        matches!(lease.owner(), DomainMutationOwner::Command(current) if current == reference)
                    })
            },
        )
        .await
    }

    /// Counts committed acquisition requests from one backup, including entries that refused it.
    #[cfg(feature = "testing")]
    pub async fn test_mutation_acquisitions(
        &self,
        reference: &nervix_models::CommandExecutionReference,
        revisions: std::ops::RangeInclusive<u64>,
    ) -> io::Result<usize> {
        use openraft::{entry::EntryPayload, storage::RaftLogReader as _};

        let entries = self
            .inner
            .store
            .log_reader()
            .try_get_log_entries(revisions)
            .await?;
        Ok(entries
            .into_iter()
            .filter(|entry| {
                matches!(
                    &entry.payload,
                    EntryPayload::Normal(ConsensusCommand::AcquireCommandDomainMutation {
                        reference: acquired, ..
                    }) if acquired == reference
                )
            })
            .count())
    }

    /// Runs a synchronous storage publication while the applied authority revision is held.
    /// A newer installation or START cannot be published between validation and the mutation.
    pub fn with_restore_state_installation<T>(
        &self,
        domain: &DomainName,
        authority: &nervix_models::RestoreStateAuthority,
        publish: impl FnOnce() -> T,
    ) -> error_stack::Result<T, RestoreStateInstallationError> {
        self.inner.store.inner.with_restore_state_installation(
            domain,
            authority,
            || self.current_leader_tenure(),
            publish,
        )
    }

    /// Holds an applied revision across synchronous reclamation on any node. No consensus state
    /// or activation gate is changed by this operation.
    pub fn with_restore_state_reclamation<T>(
        &self,
        reclaim: impl FnOnce(&RestoreStateRetention<'_>) -> T,
    ) -> T {
        self.inner
            .store
            .inner
            .with_restore_state_reclamation(reclaim)
    }
    /// Levels and retry fence of this node's applied command history, read without a record scan.
    pub fn command_execution_history(&self) -> CommandExecutionHistory {
        let state = self.inner.store.inner.state();
        state.command_executions.observation()
    }

    pub async fn current_command_execution(
        &self,
        reference: &nervix_models::CommandExecutionReference,
    ) -> Option<CommandExecution> {
        self.inner
            .store
            .inner
            .state()
            .command_executions
            .get(reference)
            .cloned()
    }
    pub async fn command_execution_reconciliation(
        &self,
        finished_before: nervix_models::Timestamp,
        retry_fence: nervix_models::Timestamp,
    ) -> CommandExecutionReconciliation {
        self.inner
            .store
            .inner
            .state()
            .command_executions
            .reconciliation(finished_before, retry_fence)
    }
    pub async fn current_runtime_state(&self) -> ConsensusRuntimeState {
        self.inner.store.inner.state().runtime_state()
    }

    /// Return the applied log index of the newest runtime-state change.
    pub async fn current_runtime_revision(&self) -> u64 {
        self.inner.store.inner.state().runtime_revision
    }

    /// Wait until this observer has applied runtime state newer than `revision`.
    pub async fn wait_for_runtime_revision_after(&self, revision: u64) -> Option<u64> {
        let mut applied = self.subscribe_applied();
        loop {
            nervix_primitives::task::consume_budget().await;
            let current_revision = self.current_runtime_revision().await;
            if current_revision > revision {
                return Some(current_revision);
            }
            if applied.changed().await.is_err() {
                return None;
            }
        }
    }

    pub async fn current_domain(&self, domain_id: &DomainName) -> Option<DomainState> {
        self.inner
            .store
            .inner
            .state()
            .domains
            .get(domain_id)
            .cloned()
    }
    /// What this node is keeping in snapshot storage, beside the log that snapshot covers.
    pub fn snapshot_retention(&self) -> SnapshotRetention {
        self.inner.store.snapshot_retention()
    }

    /// What this node currently keeps of its Raft log, and what covers it.
    pub fn raft_log_retention(&self) -> RaftLogRetention {
        let metrics = self.inner.raft.metrics().borrow_watched().clone();
        RaftLogRetention {
            purged_index: metrics.purged.map(|log_id| log_id.index),
            snapshot_index: metrics.snapshot.map(|log_id| log_id.index),
            last_log_index: metrics.last_log_index,
            retained_bytes: self.inner.store.retained_log_bytes(),
        }
    }

    /// Capture the replicated configuration a backup reads, every part of it from one applied
    /// revision, so no change committed while the backup runs can show in some parts and not in
    /// others. Absent until the state machine has applied its first log entry.
    pub async fn configuration_capture(&self) -> Option<ConfigurationCapture> {
        let state = self.inner.store.inner.state();
        let applied = state.last_applied_log_id.as_ref()?;
        Some(ConfigurationCapture {
            applied: AppliedLogPosition {
                term: applied.leader_id.term,
                index: applied.index,
            },
            parameters: state.parameters,
            domains: (&state.domains).into(),
            schedule: (&state.schedule).into(),
            users: state.user_records(),
            resources: (&state.resources).into(),
            resource_labels: state
                .resources
                .catalog
                .iter()
                .map(|(key, record)| (key.clone(), record.labels.clone()))
                .collect(),
        })
    }

    pub async fn current_users(&self) -> BTreeMap<UserName, UserRecord> {
        self.inner.store.inner.state().user_records()
    }
    /// Capture the user and common work count from the same immutable publication.
    pub fn authentication_input(&self, user: Option<&UserName>) -> Option<AuthenticationInput> {
        let state = self.inner.store.inner.state_machine.read();
        let work = state.password_work?;
        let candidate = match user {
            Some(name) => {
                if let Some(user) = state.users.get(name)
                    && user.record.status == nervix_models::UserAccessStatus::Enabled
                {
                    Some(AuthenticationCandidate {
                        account_id: user.account_id,
                        credential: user.record.password_credential.clone(),
                        revision: user.credential_revision,
                    })
                } else {
                    None
                }
            }
            None => None,
        };
        Some(AuthenticationInput { candidate, work })
    }

    /// A verified password may open a call only while the account identity and credential it
    /// proved are current.
    pub fn authenticate_current_credential(
        &self,
        account_id: UserAccountId,
        name: UserName,
        revision: nervix_models::CredentialRevision,
    ) -> Option<UserAuthentication> {
        self.inner
            .store
            .inner
            .authenticate_current_credential(account_id, name, revision)
    }

    pub fn user_directory_bootstrap(&self) -> UserDirectoryBootstrap {
        self.inner
            .store
            .inner
            .state_machine
            .read()
            .user_directory_bootstrap
    }

    pub fn user_account_id(&self, user: &UserName) -> Option<UserAccountId> {
        self.inner
            .store
            .inner
            .state_machine
            .read()
            .users
            .get(user)
            .map(|committed| committed.account_id)
    }

    pub async fn user_name_for_account(&self, account_id: UserAccountId) -> Option<UserName> {
        self.inner
            .store
            .inner
            .state_machine
            .read()
            .user_accounts
            .get(&account_id)
            .cloned()
    }

    pub async fn current_user_accounts(&self) -> BTreeMap<UserAccountId, UserName> {
        self.inner
            .store
            .inner
            .state_machine
            .read()
            .user_accounts
            .clone()
    }

    pub async fn current_user_access_identities(
        &self,
    ) -> BTreeMap<UserName, (UserAccountId, nervix_models::UserAccessStatus)> {
        let state = self.inner.store.inner.state_machine.read();
        state
            .users
            .iter()
            .map(|(name, committed)| {
                (
                    name.clone(),
                    (committed.account_id, committed.record.status),
                )
            })
            .collect()
    }

    pub async fn current_user(&self, user: &UserName) -> Option<UserRecord> {
        let state = self.inner.store.inner.state_machine.read();
        state
            .users
            .get(user)
            .map(|committed| committed.record.clone())
    }
    pub async fn current_resources(&self) -> ResourceVersionStatus {
        (&self.inner.store.inner.state().resources).into()
    }
    /// The committed members, voters, cordons, node records and loss verdicts a schedule decision
    /// reads, from one applied state.
    pub fn schedule_topology(&self) -> ScheduleTopologyInputs {
        self.inner.store.inner.state().schedule_topology_inputs()
    }

    pub async fn cordoned_node_ids(&self) -> BTreeSet<ClusterNodeName> {
        self.inner
            .store
            .inner
            .state()
            .cordoned_node_ids
            .keys()
            .cloned()
            .collect()
    }

    pub fn local_node_id(&self) -> &ClusterNodeName {
        &self.inner.local_node_id
    }

    pub async fn current_leader(&self) -> Option<ClusterNodeName> {
        self.inner.raft.current_leader().await
    }

    /// The leader and term from one Raft metrics observation. Completion barriers use this as a
    /// fence for a leader's availability view; an observation from another term cannot complete a
    /// command on this node.
    pub fn current_leader_tenure(&self) -> Option<LeaderTenure> {
        self.inner.leader_tenure()
    }

    /// What this node observes about the end of `tenure`, which it led, or nothing while it still
    /// leads it.
    pub fn observed_end_of(&self, tenure: &LeaderTenure) -> Option<LeadershipObservation> {
        let current = self.inner.leader_tenure();
        LeadershipObservation::of_end(&self.inner.local_node_id, tenure, current.as_ref())
    }

    /// The refusal a write would meet if this node's lease lapsed now: Raft forwards it to no one,
    /// and the refusal is observed against this node's current tenure. A test harness refuses a
    /// write with it instead of proposing the write.
    #[cfg(feature = "testing")]
    pub fn lapsed_lease_refusal(&self) -> ConsensusError {
        let tenure = self.inner.leader_tenure();
        ConsensusError::LeadershipLost {
            observed: LeadershipObservation::of_refused_write(
                None,
                &self.inner.local_node_id,
                tenure.as_ref(),
                tenure.as_ref(),
            ),
        }
    }

    /// The retention policy this node runs: the retained log cap above which a mutation waits for
    /// reclamation, and how long it waits before it fails. A test harness refuses a write against
    /// it the way this node's retention would.
    #[cfg(feature = "testing")]
    pub fn raft_retention_policy(&self) -> RaftRetentionPolicy {
        self.inner.raft_retention
    }

    pub async fn status_lines(&self) -> Vec<String> {
        let metrics = self.inner.raft.metrics().borrow_watched().clone();
        let mut lines = Vec::new();
        lines.push(format!("raft.id: {}", self.inner.local_node_id));
        let current_leader = match metrics.current_leader {
            Some(leader) => leader.to_string(),
            None => "(none)".to_string(),
        };
        lines.push(format!("raft.current_leader: {current_leader}"));
        lines.push(format!("raft.current_term: {}", metrics.current_term));
        lines.push(format!("raft.state: {:?}", metrics.state));
        let cordoned = self.cordoned_node_ids().await;
        lines.push(format!(
            "raft.cordoned_nodes: {}",
            if cordoned.is_empty() {
                "(none)".to_string()
            } else {
                cordoned.into_iter().collect::<Vec<_>>().join(",")
            }
        ));
        let losses = self.node_losses();
        let mut lost = Vec::with_capacity(losses.len());
        for (node, loss) in losses {
            lost.push(format!(
                "{node} incarnation={} since={} leader_term={}",
                loss.incarnation,
                loss.since.to_rfc3339(),
                loss.term
            ));
        }
        lines.push(format!(
            "raft.lost_nodes: {}",
            if lost.is_empty() {
                "(none)".to_string()
            } else {
                lost.join(", ")
            }
        ));
        lines.push(format!(
            "raft.last_log_index: {}",
            metrics.last_log_index.unwrap_or_default()
        ));
        let last_applied = match metrics.last_applied {
            Some(last_applied) => last_applied.index.to_string(),
            None => "(none)".to_string(),
        };
        lines.push(format!("raft.last_applied: {last_applied}"));
        lines.push(format!(
            "raft.membership_joint: {}",
            metrics
                .membership_config
                .membership()
                .get_joint_config()
                .len()
                > 1
        ));
        lines.push(format!(
            "raft.membership_committed: {}",
            metrics.membership_config.log_id() == metrics.committed_membership_config.log_id()
        ));
        lines.push("raft.membership:".to_string());
        for (node_id, node) in metrics.membership_config.nodes() {
            let role = if metrics
                .membership_config
                .membership()
                .voter_ids()
                .any(|id| id == *node_id)
            {
                "voter"
            } else {
                "learner"
            };
            lines.push(format!("- {node_id} [{role}] {}", node.addr));
        }
        lines
    }

    pub async fn domain_status_lines(&self) -> Vec<String> {
        let domains = self.current_domains().await;
        if domains.is_empty() {
            return vec!["- none".to_string()];
        }

        let mut lines = Vec::new();
        for domain in domains.into_values() {
            let line = if let nervix_models::DomainPace::Paced { period, skew } = domain.config.pace
            {
                format!(
                    "- {} status={:?} pace={} period={} skew={}",
                    domain.id.as_str(),
                    domain.status,
                    domain.config.pace.as_ref(),
                    period,
                    skew
                )
            } else {
                format!(
                    "- {} status={:?} pace={}",
                    domain.id.as_str(),
                    domain.status,
                    domain.config.pace.as_ref()
                )
            };
            lines.push(line);
        }
        lines
    }

    /// The leader this node's Raft core last reported, read without waiting.
    pub fn current_leader_now(&self) -> Option<ClusterNodeName> {
        self.inner
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            .clone()
    }

    /// Whether the membership Raft committed lists `node`, voter or learner. It is read from the
    /// metrics a [`RaftTopologyWatcher`] wakes on, so a waiter that subscribed to the topology
    /// before this read wakes at the committed change that drops `node`.
    pub fn committed_membership_lists(&self, node: &ClusterNodeName) -> bool {
        self.inner
            .raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .membership()
            .nodes()
            .any(|(member, _)| member == node)
    }

    pub async fn membership_nodes(&self) -> BTreeMap<ClusterNodeName, String> {
        let metrics = self.inner.raft.metrics().borrow_watched().clone();
        metrics
            .membership_config
            .nodes()
            .map(|(node_id, node)| (node_id.clone(), node.addr.clone()))
            .collect()
    }

    /// The effective membership entry, independent of ordinary commands appended after it.
    #[cfg(feature = "testing")]
    pub fn membership_log_index(&self) -> Option<u64> {
        self.inner
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .log_id()
            .as_ref()
            .map(|log_id| log_id.index)
    }

    /// The membership already recovered from durable state, available before Raft publishes its
    /// initial metrics. Startup uses these endpoints to find surviving peers after a restart.
    pub fn stored_membership_nodes(&self) -> BTreeMap<ClusterNodeName, String> {
        let state = self.inner.store.inner.state();
        state
            .last_membership
            .membership()
            .nodes()
            .map(|(node_id, node)| (node_id.clone(), node.addr.clone()))
            .collect()
    }

    pub async fn membership_voter_ids(&self) -> BTreeSet<ClusterNodeName> {
        let metrics = self.inner.raft.metrics().borrow_watched().clone();
        metrics.membership_config.membership().voter_ids().collect()
    }

    pub async fn live_voter_ids(
        &self,
        live_node_ids: impl IntoIterator<Item = ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        let voters = self.membership_voter_ids().await;
        let mut live_voters = live_node_ids
            .into_iter()
            .filter(|node_id| voters.contains(node_id))
            .collect::<Vec<_>>();
        live_voters.sort();
        live_voters.dedup();
        live_voters
    }
}

impl Proposer {
    /// After a full-log refusal, wait for durable reclamation to make another attempt useful.
    pub async fn wait_for_log_room(&self) {
        self.inner
            .store
            .retained_log_size()
            .wait_for_room(self.inner.raft_retention.retained_log_cap_bytes)
            .await;
    }

    /// Keeps this node from starting an election, its pre-vote included, until
    /// [`Self::allow_elections`]. A follower whose leader goes silent then keeps following instead
    /// of campaigning, so a test harness can let a cut-off leader regain its quorum in its own term.
    #[cfg(feature = "testing")]
    pub fn withhold_elections(&self) {
        self.inner.raft.runtime_config().elect(false);
    }

    /// Lets this node start elections again after [`Self::withhold_elections`].
    #[cfg(feature = "testing")]
    pub fn allow_elections(&self) {
        self.inner.raft.runtime_config().elect(true);
    }

    fn applied_response(response: ConsensusResponse) -> error_stack::Result<(), ConsensusError> {
        match response {
            ConsensusResponse::Applied => Ok(()),
            ConsensusResponse::Conflict(reason) => {
                let report = match &reason {
                    ConsensusConflict::LicenseDecision { reason: cause } => {
                        Report::new(*cause).change_context(ConsensusError::Conflict(reason))
                    }
                    ConsensusConflict::ClusterKeyRotation { reason: cause } => {
                        Report::new(*cause).change_context(ConsensusError::Conflict(reason))
                    }
                    // The typed licensing stop reason stays beneath the fixed conflict outcome.
                    ConsensusConflict::LicensingStop { reason: cause } => {
                        Report::new(*cause).change_context(ConsensusError::Conflict(reason))
                    }
                    _ => Report::new(ConsensusError::Conflict(reason)),
                };
                Err(report)
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }
    pub fn observer(&self) -> Observer {
        self.observer.clone()
    }

    pub async fn admit_command_execution(
        &self,
        execution: CommandExecution,
        mutation_domains: BTreeSet<DomainName>,
        policy: CommandExecutionAdmissionPolicy,
    ) -> Result<CommandExecution, Report<ConsensusError>> {
        let reference = execution.reference.clone();
        let response = self
            .inner
            .client_write(ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(execution),
                mutation_domains,
                policy,
            })
            .await?;
        match response.data {
            ConsensusResponse::Applied => self
                .current_command_execution(&reference)
                .await
                .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse)),
            ConsensusResponse::Conflict(reason) => {
                Err(Report::new(ConsensusError::Conflict(reason)))
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }

    pub async fn acquire_command_domain_mutation(
        &self,
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        domain: DomainName,
    ) -> Result<CommandExecution, Report<ConsensusError>> {
        self.propose_command_domain_mutation(reference, owner, request_digest, domain, true)
            .await
    }

    /// Attempts acquisition once, leaving a wait for log reclamation to the caller's deadline.
    pub async fn try_acquire_command_domain_mutation(
        &self,
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        domain: DomainName,
    ) -> Result<CommandExecution, Report<ConsensusError>> {
        self.propose_command_domain_mutation(reference, owner, request_digest, domain, false)
            .await
    }

    async fn propose_command_domain_mutation(
        &self,
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        domain: DomainName,
        wait_for_log_room: bool,
    ) -> Result<CommandExecution, Report<ConsensusError>> {
        let command = ConsensusCommand::AcquireCommandDomainMutation {
            reference: reference.clone(),
            owner,
            request_digest,
            domain,
        };
        let response = if wait_for_log_room {
            self.inner.client_write(command).await?
        } else {
            self.inner.try_client_write(command).await?
        };
        match response.data {
            ConsensusResponse::Applied => self
                .current_command_execution(&reference)
                .await
                .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse)),
            ConsensusResponse::Conflict(reason) => {
                Err(Report::new(ConsensusError::Conflict(reason)))
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }

    pub async fn release_command_domain_mutation(
        &self,
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        domain: DomainName,
    ) -> Result<CommandExecution, Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::ReleaseCommandDomainMutation {
                reference: reference.clone(),
                owner,
                request_digest,
                domain,
            })
            .await?;
        match response.data {
            ConsensusResponse::Applied => self
                .current_command_execution(&reference)
                .await
                .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse)),
            ConsensusResponse::Conflict(reason) => {
                Err(Report::new(ConsensusError::Conflict(reason)))
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }

    pub async fn finish_command_execution(
        &self,
        reference: nervix_models::CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        at: nervix_models::Timestamp,
        result: CommandExecutionResult,
    ) -> Result<CommandExecution, Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::FinishCommandExecution {
                reference: reference.clone(),
                owner,
                request_digest,
                at,
                result: Box::new(result),
            })
            .await?;
        match response.data {
            ConsensusResponse::Applied => self
                .current_command_execution(&reference)
                .await
                .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse)),
            ConsensusResponse::Conflict(reason) => {
                Err(Report::new(ConsensusError::Conflict(reason)))
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }

    pub async fn reclaim_command_executions(
        &self,
        finished_before: nervix_models::Timestamp,
        retry_fence: nervix_models::Timestamp,
    ) -> Result<(), Report<ConsensusError>> {
        self.inner
            .client_write(ConsensusCommand::ReclaimCommandExecutions {
                finished_before,
                retry_fence,
            })
            .await
            .map(|_| ())
    }

    pub async fn automatic_schedule_input(
        &self,
    ) -> Result<AutomaticScheduleInput, Report<ConsensusError>> {
        let before = self.inner.raft.metrics().borrow_watched().clone();
        if before.current_leader.as_ref() != Some(&self.inner.local_node_id) {
            return Err(Report::new(ConsensusError::LeadershipLost {
                observed: before.current_leader.into(),
            }));
        }

        let state = self.inner.store.inner.state();
        let after = self.inner.raft.metrics().borrow_watched().clone();
        if after.current_leader.as_ref() != Some(&self.inner.local_node_id)
            || after.current_term != before.current_term
        {
            return Err(Report::new(ConsensusError::LeadershipLost {
                observed: after.current_leader.into(),
            }));
        }

        let runtime_state = state.runtime_state();
        let planning_inputs = runtime_state
            .domains
            .keys()
            .map(|domain| (domain.clone(), state.domain_planning_inputs(domain)))
            .collect();
        let topology = state.schedule_topology_inputs();
        let placement_generation = state.placement_generation;
        let last_applied_log_index = match &state.last_applied_log_id {
            Some(log_id) => log_id.index,
            None => 0,
        };
        let pending_run_admissions = (&state.run_admission_requests).into();
        let unit_records = state.schedule.all_unit_records();
        Ok(AutomaticScheduleInput {
            runtime_state,
            planning_inputs,
            topology,
            fence: AutomaticScheduleFence {
                leader_tenure: LeaderTenure {
                    leader_id: self.inner.local_node_id.clone(),
                    term: before.current_term,
                },
            },
            placement_generation,
            last_applied_log_index,
            pending_run_admissions,
            unit_records,
        })
    }

    /// Makes `change` under `mutation`, unless something it read was changed first.
    pub async fn change_domain_schedule(
        &self,
        change: DomainChange,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), ConsensusError> {
        self.propose_domain_change(change, mutation, None).await
    }

    /// Makes `change`, which commits a planned move, only while `tenure` leads: the leadership that
    /// took the move's hold.
    ///
    /// The entry is refused once it would apply under a later leadership's term, so a move whose
    /// hold another leadership has already ended is never recorded.
    pub async fn change_domain_schedule_of_planned_move(
        &self,
        tenure: &LeaderTenure,
        change: DomainChange,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), ConsensusError> {
        self.propose_domain_change(change, mutation, Some(tenure))
            .await
    }

    /// Makes `change`, which begins a recorded move, under `mutation` and only while `tenure` leads,
    /// and returns the revision that recorded the move.
    pub async fn begin_recorded_move(
        &self,
        tenure: &LeaderTenure,
        change: DomainChange,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<u64, ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::ChangeDomainSchedule {
                change: Box::new(change),
                mutation: mutation.cloned().map(Box::new),
                tenure: Some(tenure.clone()),
            })
            .await?;
        let revision = response.log_id.index;
        Self::applied_response(response.data)?;
        Ok(revision)
    }

    /// Makes `change`, which switches the units of recorded moves to their destination or ends
    /// moves, only while `tenure` leads, and returns the revision that recorded it. No domain
    /// mutation fences it: the record of each move it writes does.
    pub async fn record_move_step(
        &self,
        tenure: &LeaderTenure,
        change: DomainChange,
    ) -> error_stack::Result<u64, ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::RecordMoveStep {
                tenure: tenure.clone(),
                change: Box::new(change),
            })
            .await?;
        let revision = response.log_id.index;
        Self::applied_response(response.data)?;
        Ok(revision)
    }

    async fn propose_domain_change(
        &self,
        change: DomainChange,
        mutation: Option<&DomainMutationLease>,
        tenure: Option<&LeaderTenure>,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::ChangeDomainSchedule {
                change: Box::new(change),
                mutation: mutation.cloned().map(Box::new),
                tenure: tenure.cloned(),
            })
            .await?;
        Self::applied_response(response.data)
    }

    /// Publish external partition topology against the schedule it was derived from.
    ///
    /// A transaction with an admitted step left to commit defers this publication for its domain.
    pub async fn update_partition_topology(
        &self,
        tenure: LeaderTenure,
        change: DomainChange,
    ) -> error_stack::Result<u64, ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::UpdatePartitionTopology {
                tenure,
                change: Box::new(change),
            })
            .await?;
        let revision = response.log_id.index;
        Self::applied_response(response.data)?;
        Ok(revision)
    }

    pub async fn apply_automatic_domain_schedule(
        &self,
        fence: AutomaticScheduleFence,
        change: DomainChange,
    ) -> Result<(), Report<ConsensusError>> {
        if fence.leader_tenure.leader_id != self.inner.local_node_id {
            return Err(Report::new(ConsensusError::LeadershipLost {
                observed: self.inner.raft.current_leader().await.into(),
            }));
        }

        let proposed_under = self.inner.leader_tenure();
        let written = self
            .inner
            .raft
            .client_write(ConsensusCommand::ApplyAutomaticDomainSchedule {
                fence,
                change: Box::new(change),
            })
            .await;
        let response = match written {
            Ok(response) => response,
            Err(error) => return Err(self.inner.write_failure(error, proposed_under)),
        };
        Self::applied_response(response.data)
    }

    pub async fn put_domain(
        &self,
        domain: DomainState,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::PutDomain {
                domain: Box::new(domain),
                mutation: mutation.cloned().map(Box::new),
            })
            .await?;
        Self::applied_response(response.data)
    }

    /// Asks a domain to stop: begins its stop, or joins the stop it is in. A repeated request, or
    /// one for a stopped domain, changes nothing; the domain's committed record then tells the
    /// caller what became of its request.
    pub async fn request_domain_stop(
        &self,
        domain_id: DomainName,
        request: nervix_models::StopRequest,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::RequestDomainStop {
                domain_id,
                request: Box::new(request),
                mutation: mutation.cloned().map(Box::new),
            })
            .await?;
        Self::applied_response(response.data)
    }

    /// Withdraws an operator's stop request whose `CANCEL` acted.
    pub async fn withdraw_domain_stop_request(
        &self,
        domain_id: DomainName,
        reference: nervix_models::CommandExecutionReference,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::WithdrawDomainStopRequest {
                domain_id,
                reference,
            })
            .await?;
        Self::applied_response(response.data)
    }

    /// Ends the stop that began at `began_at_revision`, if the domain is still in it.
    pub async fn end_domain_stop(
        &self,
        domain_id: DomainName,
        began_at_revision: u64,
        ending: nervix_models::StopEnding,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::EndDomainStop {
                domain_id,
                began_at_revision,
                ending,
            })
            .await?;
        Self::applied_response(response.data)
    }

    /// Records what the teardown of the stop that ended the domain at `start_version` cut.
    pub async fn record_domain_stop_report(
        &self,
        domain_id: DomainName,
        start_version: u64,
        report: nervix_models::DomainStopReport,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::RecordDomainStopReport {
                domain_id,
                start_version,
                report: Box::new(report),
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn reconcile_domain_clock_authority(
        &self,
        domain_id: DomainName,
        expected_start_version: u64,
        expected_authority: DomainClockAuthority,
        owner: Option<ClusterNodeIdentity>,
    ) -> Result<(), Report<ConsensusError>> {
        let written = self
            .inner
            .client_write(ConsensusCommand::ReconcileDomainClockAuthority {
                domain_id,
                expected_start_version,
                expected_authority,
                owner,
            })
            .await;
        written.and_then(|response| Self::applied_response(response.data))
    }

    pub async fn pause_domain(
        &self,
        domain_id: DomainName,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::PauseDomain {
                domain_id,
                mutation: mutation.cloned().map(Box::new),
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn resume_domain(
        &self,
        domain_id: DomainName,
        mutation: Option<&DomainMutationLease>,
    ) -> Result<(), Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::ResumeDomain {
                domain_id,
                mutation: mutation.cloned().map(Box::new),
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn initialize_user_directory(
        &self,
        user: UserRecord,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::InitializeUserDirectory {
                user: Box::new(user),
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn begin_resource_upload(
        &self,
        key: ResourceUploadKey,
        root_checksum: String,
    ) -> Result<ResourceUpload, Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::BeginResourceUpload {
                key: Box::new(key.clone()),
                root_checksum,
            })
            .await?;
        match response.data {
            ConsensusResponse::Applied => self
                .current_resources()
                .await
                .upload(&key)
                .cloned()
                .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse)),
            ConsensusResponse::Conflict(reason) => {
                Err(Report::new(ConsensusError::Conflict(reason)))
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }

    /// Imports a resource version a restore recreates under its archived number, published with
    /// the leader's ready copy, and returns the upload it is recorded under.
    pub async fn import_resource_version(
        &self,
        reference: nervix_models::CommandExecutionReference,
        key: ResourceUploadKey,
        resource: ResourceVersion,
        replica: ResourceNodeStatus,
    ) -> Result<ResourceUpload, Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::ImportResourceVersion {
                reference,
                key: Box::new(key.clone()),
                resource: Box::new(resource),
                replica: Box::new(replica),
            })
            .await?;
        self.resource_upload_response(response, &key).await
    }

    /// Applies one step of an applying restore and records it. A step already recorded is
    /// accepted and changes nothing.
    pub async fn apply_restore_step(
        &self,
        reference: nervix_models::CommandExecutionReference,
        step: nervix_models::RestoreStep,
        effect: RestoreStepEffect,
    ) -> Result<(), Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::ApplyRestoreStep {
                reference,
                step,
                effect: Box::new(effect),
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn begin_restore_state_installation(
        &self,
        reference: nervix_models::CommandExecutionReference,
        domain: DomainName,
    ) -> error_stack::Result<nervix_models::RestoreStateAuthority, ConsensusError> {
        let tenure = self.current_leader_tenure().ok_or_else(|| {
            Report::new(ConsensusError::LeadershipLost {
                observed: LeadershipObservation::NoLeader,
            })
        })?;
        if tenure.leader_id() != self.local_node_id() {
            return Err(Report::new(ConsensusError::LeadershipLost {
                observed: LeadershipObservation::Leader(tenure.leader_id().clone()),
            }));
        }
        let response = self
            .inner
            .client_write(ConsensusCommand::BeginRestoreStateInstallation {
                reference: reference.clone(),
                domain: domain.clone(),
                tenure: tenure.clone(),
            })
            .await?;
        Self::applied_response(response.data)?;
        let state = self.inner.store.inner.state();
        let Some(restore::DomainRestoreInstallation::Installing(authority)) =
            state.domain_restore_installations.get(&domain)
        else {
            return Err(Report::new(ConsensusError::Conflict(
                "restore installation has no admitted generation"
                    .to_string()
                    .into(),
            )));
        };
        if authority.execution != reference
            || authority.term != tenure.term()
            || self.current_leader_tenure().as_ref() != Some(&tenure)
        {
            let leader = self
                .current_leader_tenure()
                .map(|tenure| tenure.leader_id().clone());
            return Err(Report::new(ConsensusError::LeadershipLost {
                observed: leader.into(),
            }));
        }
        Ok(authority.clone())
    }

    pub async fn create_resource_catalog(
        &self,
        domain: &DomainName,
        identifier: &ResourceName,
        labels: nervix_models::EntityLabels,
    ) -> Result<(), Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::CreateResourceCatalog {
                domain: domain.clone(),
                identifier: identifier.clone(),
                labels,
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn publish_resource_upload(
        &self,
        key: ResourceUploadKey,
        resource: ResourceVersion,
        replica: ResourceNodeStatus,
    ) -> Result<ResourceUpload, Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::PublishResourceUpload {
                key: Box::new(key.clone()),
                resource: Box::new(resource),
                replica: Box::new(replica),
            })
            .await?;
        match response.data {
            ConsensusResponse::Applied => self
                .current_resources()
                .await
                .upload(&key)
                .cloned()
                .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse)),
            ConsensusResponse::Conflict(reason) => {
                Err(Report::new(ConsensusError::Conflict(reason)))
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }

    pub async fn put_resource_replica(
        &self,
        replica: ResourceNodeStatus,
    ) -> Result<(), Report<ConsensusError>> {
        self.inner
            .client_write(ConsensusCommand::PutResourceReplica {
                replica: Box::new(replica),
            })
            .await?;
        Ok(())
    }

    pub async fn complete_resource_upload(
        &self,
        key: ResourceUploadKey,
    ) -> Result<ResourceUpload, Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::CompleteResourceUpload {
                key: Box::new(key.clone()),
            })
            .await?;
        self.resource_upload_response(response, &key).await
    }

    pub async fn fail_resource_upload(
        &self,
        key: ResourceUploadKey,
        reason: String,
    ) -> Result<ResourceUpload, Report<ConsensusError>> {
        let response = self
            .inner
            .client_write(ConsensusCommand::FailResourceUpload {
                key: Box::new(key.clone()),
                reason,
            })
            .await?;
        self.resource_upload_response(response, &key).await
    }

    async fn resource_upload_response(
        &self,
        response: openraft::raft::ClientWriteResponse<TypeConfig>,
        key: &ResourceUploadKey,
    ) -> Result<ResourceUpload, Report<ConsensusError>> {
        match response.data {
            ConsensusResponse::Applied => self
                .current_resources()
                .await
                .upload(key)
                .cloned()
                .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse)),
            ConsensusResponse::Conflict(reason) => {
                Err(Report::new(ConsensusError::Conflict(reason)))
            }
            ConsensusResponse::Transaction(_) | ConsensusResponse::OrphanedPauseRecovery(_) => {
                Err(Report::new(ConsensusError::UnexpectedResponse))
            }
        }
    }

    /// Records through Raft that the MQTT ingestor instance `unit` of `domain`, which the committed
    /// placement runs on `payer`, retired the broker session it owed a retirement since the Models
    /// write of `generation`. It returns once the payment is committed, so the instance subscribes
    /// only after no later start can retire the session again, and fails with a conflict when the
    /// placement runs the instance elsewhere.
    pub async fn pay_mqtt_session_retirement(
        &self,
        domain: DomainName,
        unit: nervix_models::NodeUnitRef,
        generation: nervix_models::RecordGeneration,
        payer: ClusterNodeName,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::PayMqttSessionRetirement {
                domain,
                unit,
                generation,
                payer,
            })
            .await?;
        Self::applied_response(response.data)
    }

    pub async fn set_node_cordoned(
        &self,
        node_id: ClusterNodeName,
        cordoned: bool,
    ) -> Result<(), Report<ConsensusError>> {
        self.inner
            .client_write(ConsensusCommand::SetNodeCordoned { node_id, cordoned })
            .await
            .map(|_| ())
    }

    async fn write_transaction(
        &self,
        command: ConsensusCommand,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        let response = self
            .inner
            .client_write(command)
            .await
            .change_context(ConsensusTransactionError::Consensus)?;
        let ConsensusResponse::Transaction(response) = response.data else {
            return Err(Report::new(ConsensusTransactionError::InvalidResponse));
        };
        response
            .result
            .map_err(|error| Report::new(ConsensusTransactionError::Mutation(error)))
    }

    pub async fn open_transaction(
        &self,
        transaction: ReplicatedTransaction,
        max_open_transactions: usize,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::OpenTransaction {
            transaction: Box::new(transaction),
            max_open_transactions,
        })
        .await
    }

    pub async fn queue_transaction_statement(
        &self,
        request: TransactionQueueRequest,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        let TransactionQueueRequest {
            id,
            owner,
            domain,
            activity,
            statement,
            report,
            limits,
        } = request;
        self.write_transaction(ConsensusCommand::QueueTransactionStatement {
            id,
            owner,
            domain,
            activity,
            statement: Box::new(statement),
            report: Box::new(report),
            limits,
        })
        .await
    }

    pub async fn touch_transaction(
        &self,
        id: String,
        owner: UserAccountId,
        activity: TransactionActivity,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::TouchTransaction {
            id,
            owner,
            activity,
        })
        .await
    }

    pub async fn start_transaction_commit(
        &self,
        id: String,
        owner: UserAccountId,
        activity: TransactionActivity,
        expected_preview: nervix_models::TransactionPreviewIdentity,
        report: TransactionReportArchive,
        plan: TransactionCommitAdmissionPlan,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::StartTransactionCommit {
            id,
            owner,
            activity,
            expected_preview,
            report: Box::new(report),
            plan: Box::new(plan),
        })
        .await
    }

    pub async fn fail_transaction_commit_admission(
        &self,
        failure: TransactionCommitAdmissionFailure,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::FailTransactionCommitAdmission {
            failure: Box::new(failure),
        })
        .await
    }

    pub async fn advance_transaction_commit(
        &self,
        advance: TransactionCommitAdvance,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        let TransactionCommitAdvance {
            id,
            expected_next_statement,
            next_statement,
            at,
            result,
            effect,
            completion,
            tenure,
        } = advance;
        self.write_transaction(ConsensusCommand::AdvanceTransactionCommit {
            id,
            expected_next_statement,
            next_statement,
            at,
            result: Box::new(result),
            effect: effect.map(Box::new),
            completion,
            tenure,
        })
        .await
    }

    pub async fn complete_transaction_application(
        &self,
        id: String,
        expected_next_statement: usize,
        at: nervix_models::Timestamp,
        actual: nervix_models::ActualExecutionStepImpact,
        outcome: TransactionApplicationOutcome,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::CompleteTransactionApplication {
            id,
            expected_next_statement,
            at,
            actual: Box::new(actual),
            outcome,
        })
        .await
    }

    pub async fn finish_empty_transaction_commit(
        &self,
        id: String,
        at: nervix_models::Timestamp,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::FinishEmptyTransactionCommit { id, at })
            .await
    }

    pub async fn revert_transaction(
        &self,
        id: String,
        owner: UserAccountId,
        activity: TransactionActivity,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::RevertTransaction {
            id,
            owner,
            activity,
        })
        .await
    }

    pub async fn expire_transaction(
        &self,
        id: String,
        at: nervix_models::Timestamp,
    ) -> error_stack::Result<ReplicatedTransaction, ConsensusTransactionError> {
        self.write_transaction(ConsensusCommand::ExpireTransaction { id, at })
            .await
    }

    pub async fn remove_finished_transactions(
        &self,
        finished_before: nervix_models::Timestamp,
    ) -> Result<(), Report<ConsensusError>> {
        self.inner
            .client_write(ConsensusCommand::RemoveFinishedTransactions { finished_before })
            .await
            .map(|_| ())
    }
}

impl Administrator {
    pub fn observer(&self) -> Observer {
        Observer {
            inner: self.inner.clone(),
        }
    }

    pub async fn maybe_initialize(&self) -> error_stack::Result<bool, ConsensusError> {
        let _membership_mutation = self.inner.membership_mutation.lock().await;
        if self
            .inner
            .store
            .has_raft_state()
            .await
            .map_err(|error| Report::new(error).change_context(ConsensusError::Storage))?
        {
            return Ok(false);
        }

        let mut nodes = BTreeMap::new();
        nodes.insert(
            self.inner.local_node_id.clone(),
            BasicNode::new(self.inner.interconnect_advertise_addr.to_string()),
        );
        match self.inner.raft.initialize(nodes).await {
            Ok(()) => {}
            // A received Raft message may have initialized the node after the local store read.
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => return Ok(false),
            Err(error) => return Err(Report::new(error).change_context(ConsensusError::Startup)),
        }
        self.inner.events.report(format!(
            "raft initialized with single-node membership {}",
            self.inner.local_node_id
        ));
        Ok(true)
    }

    /// Judges the live runs while this node leads and, when writes may proceed, reconciles
    /// membership. It reads the live runs inside the same turn as the membership plan.
    pub async fn reconcile_nodes(
        &self,
        inputs: impl Future<Output = (MembershipCandidates, bool)>,
    ) -> error_stack::Result<(), ConsensusError> {
        let mut judgments = self.inner.membership_mutation.lock().await;
        let (candidates, apply) = inputs.await;
        judgments.refused.retain_candidates(&candidates);
        // One observation gives both the leadership and the term the verdicts are published under.
        let metrics = self.inner.raft.metrics().borrow_watched().clone();
        if metrics.current_leader.as_ref() != Some(&self.inner.local_node_id) {
            self.set_admission_verdicts(None);
            return Ok(());
        }

        let before = self.membership_snapshot();
        let state = self.inner.store.inner.state();
        let admission_fences = (&state.node_admission_fences).into();
        let mut next_snapshot = Some(before.clone());
        // A completion returns a current uniform snapshot, whose plan cannot request another
        // completion. The second pass preserves further admission/address work in this call.
        while let Some(current) = next_snapshot.take() {
            nervix_primitives::task::consume_budget().await;
            let MembershipPlan {
                mutations,
                refusals,
                verdicts,
                refused_newcomers,
            } = current.membership_plan(
                &candidates,
                &admission_fences,
                &judgments.refused,
                self.inner.largest_membership,
            );
            judgments.reported.report(&refusals);
            judgments
                .refused
                .record_refused_newcomers(refused_newcomers);
            self.set_admission_verdicts(Some(AdmissionVerdicts::new(
                metrics.current_term,
                verdicts,
            )));
            if !apply {
                return Ok(());
            }
            for mutation in mutations {
                nervix_primitives::task::consume_budget().await;
                match mutation {
                    MembershipMutation::CompleteVoterChange => {
                        next_snapshot = Some(self.complete_voter_change().await?);
                    }
                    MembershipMutation::UpdateAddress { node_id, endpoint } => {
                        let operation = format!("update address of '{node_id}' to {endpoint}");
                        self.change_member(
                            &node_id,
                            operation,
                            self.inner.raft.change_membership(
                                ChangeMembers::SetNodes(BTreeMap::from([(
                                    node_id.clone(),
                                    BasicNode::new(endpoint.to_string()),
                                )])),
                                true,
                            ),
                        )
                        .await?;
                    }
                    MembershipMutation::AddLearner { node_id, endpoint } => {
                        let operation = if current.node(&node_id).is_some() {
                            format!("wait for learner '{node_id}' to catch up at {endpoint}")
                        } else {
                            format!("add learner '{node_id}' at {endpoint}")
                        };
                        self.change_member(
                            &node_id,
                            operation,
                            membership_admission::catch_up_learner(
                                &self.inner.raft,
                                node_id.clone(),
                                endpoint.to_string(),
                            ),
                        )
                        .await?;
                    }
                    MembershipMutation::ChangeVoters { voters } => {
                        if voters == current.voter_ids() {
                            continue;
                        }
                        let operation = format!("promote voters {voters:?}");
                        let proposed_under = self.inner.leader_tenure();
                        let progress = self.observe_membership_attempt(None);
                        let membership = nervix_primitives::declare_timer!(
                            deadline,
                            "Bounds the wait by the operation's deadline",
                            timeout(
                                *self.inner.operations.membership_mutation_timeout.value(),
                                self.inner
                                    .membership_interruption
                                    .change(&self.inner.raft, voters.clone()),
                            )
                        )
                        .await;
                        let result = match membership {
                            Ok(result) => result,
                            Err(_) => {
                                let metrics = self.inner.raft.metrics().borrow_watched().clone();
                                if MembershipSnapshot::observed(&metrics)
                                    .is_committed_uniform(&voters)
                                {
                                    continue;
                                }
                                return Err(self
                                    .automatic_membership_timeout(operation, &metrics, progress));
                            }
                        };
                        if let Err(error) = result {
                            return Err(self.membership_write_failure(
                                error,
                                proposed_under,
                                progress,
                            ));
                        }
                    }
                }
            }
        }

        let after = self.membership_snapshot();
        if before.effective.membership().get_joint_config()
            != after.effective.membership().get_joint_config()
        {
            self.inner
                .events
                .report(format!("raft membership updated: {:?}", after.voter_ids()));
        }
        Ok(())
    }

    async fn change_member(
        &self,
        peer: &ClusterNodeName,
        operation: String,
        mutation: impl Future<
            Output = Result<
                openraft::raft::ClientWriteResponse<TypeConfig>,
                RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
            >,
        >,
    ) -> error_stack::Result<(), ConsensusError> {
        self.inner.events.report(format!("raft {operation}"));
        let proposed_under = self.inner.leader_tenure();
        let progress = self.observe_membership_attempt(Some(peer));
        let result = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait for this member's change by the membership mutation timeout",
            timeout(
                *self.inner.operations.membership_mutation_timeout.value(),
                mutation
            )
        )
        .await;
        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(self.membership_write_failure(error, proposed_under, progress)),
            Err(_) => {
                let metrics = self.inner.raft.metrics().borrow_watched().clone();
                Err(self.automatic_membership_timeout(operation, &metrics, progress))
            }
        }
    }

    /// Finish the existing transition's target, preserving ordinary learners and removing voters
    /// excluded by a pending DROP NODE. Further discovery work uses the current publication.
    async fn complete_voter_change(
        &self,
    ) -> error_stack::Result<MembershipSnapshot, ConsensusError> {
        let operation = "complete recorded voter change".to_string();
        let proposed_under = self.inner.leader_tenure();
        let progress = self.observe_membership_attempt(None);
        let completion = async {
            let result = async {
                let current = self
                    .inner
                    .raft
                    .with_raft_state(|state| MembershipSnapshot {
                        effective: state.membership_state.effective().clone(),
                        committed: state.membership_state.committed().clone(),
                    })
                    .await
                    .map_err(RaftError::Fatal)?;
                Self::propose_voter_change_completion(&self.inner.raft, &self.inner.events, current)
                    .await
            }
            .await
            .map_err(|error| {
                self.membership_write_failure(error, proposed_under, progress.clone())
            })?;
            match result {
                MembershipCompletion::NoJointChange { current } => Ok(current),
                MembershipCompletion::Applied { voters } => {
                    self.wait_for_committed_membership(&voters).await
                }
            }
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(
                *self.inner.operations.membership_mutation_timeout.value(),
                completion,
            )
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                let metrics = self.inner.raft.metrics().borrow_watched().clone();
                let observed = MembershipSnapshot::observed(&metrics);
                if observed
                    .target_voters()
                    .is_some_and(|voters| observed.is_committed_uniform(voters))
                {
                    return Ok(observed);
                }
                Err(self.automatic_membership_timeout(operation, &metrics, progress))
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "preserves OpenRaft's membership result for the consensus reporting boundary"
        )
    )]
    async fn propose_voter_change_completion(
        raft: &NervixRaft,
        events: &ConsensusEvents,
        current: MembershipSnapshot,
    ) -> Result<MembershipCompletion, RaftError<TypeConfig, ClientWriteError<TypeConfig>>> {
        let Some(target) = current.joint_target() else {
            return Ok(MembershipCompletion::NoJointChange { current });
        };
        events.report(format!("raft complete voter change towards {target:?}"));
        // Core checks and completes its current joint target in one turn, preserving learners.
        let response = match raft
            .complete_membership(false)
            .await
            .map_err(RaftError::Fatal)?
        {
            openraft::MembershipCompletion::Unchanged {
                effective,
                committed,
            } => {
                return Ok(MembershipCompletion::NoJointChange {
                    current: MembershipSnapshot {
                        effective,
                        committed,
                    },
                });
            }
            openraft::MembershipCompletion::Applied(response) => response,
            openraft::MembershipCompletion::WriteError(error) => {
                return Err(RaftError::APIError(error));
            }
        };
        let membership = response
            .membership
            .verified("a completed membership write carries its uniform membership");
        Ok(MembershipCompletion::Applied {
            voters: membership.voter_ids().collect(),
        })
    }

    async fn wait_for_committed_membership(
        &self,
        voters: &BTreeSet<ClusterNodeName>,
    ) -> error_stack::Result<MembershipSnapshot, ConsensusError> {
        let mut metrics = self.inner.raft.metrics();
        loop {
            nervix_primitives::task::consume_budget().await;
            let observed = metrics.borrow_watched().clone();
            let snapshot = MembershipSnapshot {
                effective: observed.membership_config,
                committed: observed.committed_membership_config,
            };
            if snapshot.is_committed_uniform(voters) {
                return Ok(snapshot);
            }
            metrics
                .changed()
                .await
                .map_err(|error| Report::new(error).change_context(ConsensusError::RaftWrite))?;
        }
    }

    /// The verdicts on live runs this node holds while it leads. The watch publishes them
    /// before membership mutations begin and stays quiet when the verdicts are unchanged.
    pub fn subscribe_admission_verdicts(&self) -> watch::Receiver<Option<AdmissionVerdicts>> {
        self.inner.admission_verdicts.subscribe()
    }

    fn set_admission_verdicts(&self, verdicts: Option<AdmissionVerdicts>) {
        self.inner.admission_verdicts.send_if_modified(|current| {
            if *current == verdicts {
                return false;
            }
            *current = verdicts;
            true
        });
    }

    pub async fn drop_node(
        &self,
        identity: &ClusterNodeIdentity,
        availability: impl Future<Output = GossipState>,
    ) -> error_stack::Result<(), ConsensusError> {
        let node_id = identity.node_id();
        if *node_id == self.inner.local_node_id {
            return Err(Report::new(ConsensusError::RemoveLocalLeader(
                node_id.to_string(),
            )));
        }

        let _membership_mutation = self.inner.membership_mutation.lock().await;
        let before = self.membership_snapshot();
        if before.node(node_id).is_none() {
            return Err(Report::new(ConsensusError::NodeNotFound(
                node_id.to_string(),
            )));
        }

        let mut desired_voters = before
            .target_voters()
            .cloned()
            .ok_or_else(|| Report::new(ConsensusError::UnexpectedResponse))?;
        let was_voter = desired_voters.remove(node_id);
        if was_voter && desired_voters.is_empty() {
            return Err(Report::new(ConsensusError::RemoveLastVoter(
                node_id.to_string(),
            )));
        }

        let availability = availability.await;
        if !availability.dead_node_ids.contains(node_id) {
            return Err(Report::new(ConsensusError::RemoveLiveNode(
                node_id.to_string(),
            )));
        }
        let Some(observed_identity) = availability.latest_observed_identity(node_id) else {
            return Err(Report::new(ConsensusError::NodeIncarnationUnknown(
                node_id.to_string(),
            )));
        };
        if &observed_identity != identity {
            return Err(Report::new(ConsensusError::NodeIncarnationChanged {
                expected: identity.clone(),
                observed: observed_identity,
            }));
        }
        let response = self
            .inner
            .client_write(ConsensusCommand::FenceNodeAdmission {
                identity: identity.clone(),
            })
            .await?;
        if response.data != ConsensusResponse::Applied {
            return Err(Report::new(ConsensusError::UnexpectedResponse));
        }

        let operation = format!("remove node '{node_id}'");
        let proposed_under = self.inner.leader_tenure();
        let membership = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(
                *self.inner.operations.membership_mutation_timeout.value(),
                self.inner
                    .raft
                    .change_membership(desired_voters.clone(), false),
            )
        )
        .await;
        let result = match membership {
            Ok(result) => result,
            Err(_) => {
                let observed = self.membership_snapshot();
                if observed.node(node_id).is_none()
                    && observed.is_committed_uniform(&desired_voters)
                {
                    self.inner
                        .events
                        .report(format!("raft node removed after timed wait: {node_id}"));
                    return Ok(());
                }
                return Err(Report::new(self.membership_timeout(operation, &observed)));
            }
        };
        if let Err(error) = result {
            return Err(self.inner.write_failure(error, proposed_under));
        }

        self.inner
            .events
            .report(format!("raft node removed: {node_id}"));
        Ok(())
    }

    fn membership_snapshot(&self) -> MembershipSnapshot {
        MembershipSnapshot::observed(&self.inner.raft.metrics().borrow_watched())
    }

    fn automatic_membership_timeout(
        &self,
        operation: String,
        metrics: &RaftMetrics<TypeConfig>,
        progress: MembershipRetry,
    ) -> Report<ConsensusError> {
        let observed = MembershipSnapshot::observed(metrics);
        Report::new(self.membership_timeout(operation, &observed)).attach(progress)
    }

    fn membership_timeout(
        &self,
        operation: String,
        observed: &MembershipSnapshot,
    ) -> ConsensusError {
        let nodes = observed
            .effective
            .nodes()
            .map(|(node_id, node)| (node_id, &node.addr))
            .collect::<BTreeMap<_, _>>();
        let timeout = *self.inner.operations.membership_mutation_timeout.value();
        self.inner.events.report(format!(
            "raft membership wait timed out after {timeout:?}: {operation}; observed effective \
             voters {:?} and nodes {:?}",
            observed.voter_ids(),
            nodes
        ));
        ConsensusError::MembershipChangeTimeout {
            operation,
            timeout: *self.inner.operations.membership_mutation_timeout.value(),
        }
    }

    pub async fn transfer_leadership_to(
        &self,
        target_node_id: ClusterNodeName,
    ) -> Result<(), openraft::error::Fatal<TypeConfig>> {
        self.inner
            .raft
            .trigger()
            .transfer_leader(target_node_id)
            .await
    }
}

impl ConsensusState {
    /// A caller with its own deadline can wait on reclamation before trying again.
    async fn try_client_write(
        &self,
        command: ConsensusCommand,
    ) -> error_stack::Result<openraft::raft::ClientWriteResponse<TypeConfig>, ConsensusError> {
        let cap = self.raft_retention.retained_log_cap_bytes;
        let retained = self.store.retained_log_bytes();
        if retained > cap {
            return Err(Report::new(ConsensusError::LogRetentionSaturated {
                retained,
                cap,
                waited: Duration::ZERO,
            }));
        }
        self.propose_client_write(command).await
    }

    /// Propose one command once reclaiming the log has left room for it.
    ///
    /// A node whose retained log has reached its cap holds new mutations back rather than growing
    /// past the bound. Reads, health and recovery continue throughout, and a node whose
    /// reclamation genuinely cannot keep up fails the mutation instead of waiting forever.
    async fn client_write(
        &self,
        command: ConsensusCommand,
    ) -> error_stack::Result<openraft::raft::ClientWriteResponse<TypeConfig>, ConsensusError> {
        let cap = self.raft_retention.retained_log_cap_bytes;
        if self.store.retained_log_bytes() > cap {
            let deadline = self.raft_retention.retention_admission_timeout;
            // The store announces every removal, and the wait subscribes before it reads the
            // retained size, so the mutation proposes as soon as a purge or truncation makes room.
            let reclaimed = nervix_primitives::declare_timer!(
                deadline,
                "A mutation waits for reclamation within the retention admission timeout",
                timeout(deadline, self.store.retained_log_size().wait_for_room(cap))
            )
            .await;
            if reclaimed.is_err() {
                return Err(Report::new(ConsensusError::LogRetentionSaturated {
                    retained: self.store.retained_log_bytes(),
                    cap,
                    waited: deadline,
                }));
            }
        }
        self.propose_client_write(command).await
    }

    async fn propose_client_write(
        &self,
        command: ConsensusCommand,
    ) -> error_stack::Result<openraft::raft::ClientWriteResponse<TypeConfig>, ConsensusError> {
        let proposed_under = self.leader_tenure();
        if self.lease_refusal.take(&command).await {
            let refusal = RaftError::APIError(ClientWriteError::ForwardToLeader(
                openraft::error::ForwardToLeader::empty(),
            ));
            return Err(self.write_failure(refusal, proposed_under));
        }
        match self.raft.client_write(command).await {
            Ok(response) => Ok(response),
            Err(error) => Err(self.write_failure(error, proposed_under)),
        }
    }

    /// The leader and term this node observes in its latest Raft metrics.
    fn leader_tenure(&self) -> Option<LeaderTenure> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        LeaderTenure::observed(&metrics)
    }

    /// The report of a write Raft did not accept, given the tenure this node observed when it
    /// proposed the write.
    fn write_failure(
        &self,
        error: RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
        proposed_under: Option<LeaderTenure>,
    ) -> Report<ConsensusError> {
        let refused_under = self.leader_tenure();
        ConsensusError::raft_write_report(
            error,
            &self.local_node_id,
            proposed_under.as_ref(),
            refused_under.as_ref(),
        )
    }
}

impl ProtocolReceiver {
    #[tracing::instrument(
        name = "receive_raft_append",
        level = "debug",
        skip_all,
        fields(node = %self.inner.local_node_id, local_addr = %self.inner.interconnect.local_addr()),
    )]
    pub async fn append_entries(
        &self,
        req: AppendEntriesRequest<TypeConfig>,
    ) -> Result<AppendEntriesResponse<TypeConfig>, RaftError<TypeConfig>> {
        self.inner.raft.append_entries(req).await
    }

    #[tracing::instrument(
        name = "receive_raft_vote",
        level = "debug",
        skip_all,
        fields(node = %self.inner.local_node_id, local_addr = %self.inner.interconnect.local_addr()),
    )]
    pub async fn vote(
        &self,
        req: VoteRequest<TypeConfig>,
    ) -> Result<VoteResponse<TypeConfig>, RaftError<TypeConfig>> {
        self.inner.raft.vote(req).await
    }

    #[tracing::instrument(
        name = "receive_raft_pre_vote",
        level = "debug",
        skip_all,
        fields(node = %self.inner.local_node_id, local_addr = %self.inner.interconnect.local_addr()),
    )]
    pub async fn pre_vote(
        &self,
        req: VoteRequest<TypeConfig>,
    ) -> Result<VoteResponse<TypeConfig>, RaftError<TypeConfig>> {
        self.inner.raft.pre_vote(req).await
    }

    pub async fn transfer_leader(
        &self,
        req: TransferLeaderRequest<TypeConfig>,
    ) -> Result<TransferLeaderResponse<TypeConfig>, openraft::error::Fatal<TypeConfig>> {
        self.inner.raft.handle_transfer_leader(req).await
    }

    fn begin_snapshot_transfer(
        &self,
        peer: ClusterNodeName,
        transfer_id: u64,
        vote: VoteOf,
        meta: SnapshotMeta<CommittedLeaderIdOf<TypeConfig>, ClusterNodeName, Node>,
        section_count: u32,
        total_bytes: u64,
    ) -> Result<(), Report<SnapshotTransferError>> {
        let generation = self.inner.store.claim_snapshot_generation();
        let transfer = IncomingSnapshotTransfer::new(
            transfer_id,
            generation,
            vote,
            meta,
            section_count,
            total_bytes,
        );
        // A peer that restarts a transfer abandons whatever the previous one staged.
        self.discard_snapshot_transfer(&peer);
        self.inner.incoming_snapshots.lock().insert(peer, transfer);
        Ok(())
    }

    /// Take one chunk and, when it completes a section, seal that section in node-owned storage.
    async fn append_snapshot_chunk(
        &self,
        peer: &ClusterNodeName,
        transfer_id: u64,
        chunk: SnapshotChunkPart,
    ) -> Result<(), Report<SnapshotTransferError>> {
        let limits = self.inner.store.limits();
        let completed = {
            let mut transfers = self.inner.incoming_snapshots.lock();
            let transfer = transfers.get_mut(peer).ok_or_else(|| {
                Report::new(SnapshotTransferError::Missing { peer: peer.clone() })
            })?;
            transfer.append_chunk(
                transfer_id,
                chunk,
                limits.snapshot_section_bytes.as_u64(),
                snapshot_chunk_bytes(&limits),
            )?
        };
        let Some(section) = completed else {
            return Ok(());
        };
        self.inner
            .store
            .stage_snapshot_section(section.generation, section.index, section.bytes)
            .await
            .map_err(|error| Report::new(SnapshotTransferError::Stage(error.to_string())))
    }

    async fn finish_snapshot_transfer(
        &self,
        peer: &ClusterNodeName,
        transfer_id: u64,
    ) -> Result<SnapshotResponse<TypeConfig>, Report<SnapshotTransferError>> {
        let transfer = {
            let mut transfers = self.inner.incoming_snapshots.lock();
            let Some(current) = transfers.get(peer) else {
                return Err(Report::new(SnapshotTransferError::Missing {
                    peer: peer.clone(),
                }));
            };
            current.verify_id(transfer_id)?;
            transfers
                .remove(peer)
                .verified("the transfer was found for this peer immediately above")
        };
        let transfer = transfer.complete(transfer_id)?;
        let snapshot = self
            .inner
            .store
            .open_staged_snapshot(snapshot::SnapshotManifest {
                generation: transfer.generation,
                last_applied_log_id: transfer.meta.last_log_id.clone(),
                last_membership: Arc::new(transfer.meta.last_membership.clone()),
                section_count: transfer.section_count,
                total_bytes: transfer.total_bytes,
            });
        // The authoritative check belongs to Raft: it revalidates the vote and whether this
        // snapshot still applies before anything is published.
        self.inner
            .raft
            .install_full_snapshot(
                transfer.vote,
                Snapshot {
                    meta: transfer.meta,
                    snapshot,
                },
            )
            .await
            .map_err(|error| Report::new(SnapshotTransferError::Install(error.to_string())))
    }

    /// Drop a transfer a peer abandoned, releasing the generation it staged.
    fn discard_snapshot_transfer(&self, peer: &ClusterNodeName) {
        let abandoned = self.inner.incoming_snapshots.lock().remove(peer);
        if let Some(abandoned) = abandoned {
            self.inner
                .store
                .abandon_snapshot_generation(abandoned.generation);
        }
    }
}

/// The identities of the snapshot transfers one node sends.
///
/// A receiver stages one transfer per sending peer, and a new transfer from that peer supersedes
/// the one it was staging. The identity tells the receiver which transfer a chunk belongs to, so a
/// chunk of a superseded transfer is refused instead of being appended to its successor. The
/// receiver only ever compares identities from one peer, so they have to differ between the
/// transfers one node sends and nothing more: the node's Raft network factory owns one allocator,
/// every client it creates draws from it, and it starts again with the node.
#[derive(Debug)]
struct SnapshotTransferIds {
    next: AtomicU64,
}

impl SnapshotTransferIds {
    fn new() -> Self {
        Self {
            next: AtomicU64::new(1),
        }
    }

    /// The identity of the next transfer this node sends.
    fn allocate(&self) -> io::Result<u64> {
        #[allow(deprecated)] // until try_update is stabilized
        self.next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| io::Error::other("snapshot transfer id space is exhausted"))
    }
}

#[derive(Clone)]
struct NetworkFactory<Recorder> {
    local_node_id: ClusterNodeName,
    interconnect: Transport,
    executor: nervix_execution::Executor,
    operations: RaftOperationSettings,
    connectivity: ConnectivityFault,
    append_stream_open_recorder: Recorder,
    /// Shared with every client the factory creates, so no two transfers the node sends carry
    /// one identity.
    snapshot_transfer_ids: Arc<SnapshotTransferIds>,
}

#[derive(Clone)]
struct NetworkClient<Recorder> {
    local_node_id: ClusterNodeName,
    target: ClusterNodeName,
    interconnect: Transport,
    executor: nervix_execution::Executor,
    append_path: AppendPath,
    operations: RaftOperationSettings,
    connectivity: ConnectivityFault,
    append_stream_open_recorder: Recorder,
    /// The node's allocator, which the factory and every other client of the node share.
    snapshot_transfer_ids: Arc<SnapshotTransferIds>,
}

impl<Recorder> NetworkFactory<Recorder>
where
    Recorder: AppendStreamOpenRecorder,
{
    fn client(&self, target: ClusterNodeName, append_path: AppendPath) -> NetworkClient<Recorder> {
        NetworkClient {
            local_node_id: self.local_node_id.clone(),
            target,
            interconnect: self.interconnect.clone(),
            executor: self.executor.clone(),
            append_path,
            operations: self.operations,
            connectivity: self.connectivity.clone(),
            append_stream_open_recorder: self.append_stream_open_recorder.clone(),
            snapshot_transfer_ids: self.snapshot_transfer_ids.clone(),
        }
    }
}

impl<Recorder> RaftNetworkFactory<TypeConfig> for NetworkFactory<Recorder>
where
    Recorder: AppendStreamOpenRecorder,
{
    type Network = NetworkClient<Recorder>;

    async fn new_client(&mut self, target: ClusterNodeName, _node: &Node) -> Self::Network {
        self.client(target, AppendPath::Replication)
    }

    /// Leader liveness probes keep their own management connection, so a saturated append stream
    /// cannot delay the lease that keeps this leader in office.
    async fn new_heartbeat_client(
        &mut self,
        target: ClusterNodeName,
        _node: &Node,
    ) -> Self::Network {
        self.client(target, AppendPath::Heartbeat)
    }

    async fn new_snapshot_client(
        &mut self,
        target: ClusterNodeName,
        _node: &Node,
    ) -> Self::Network {
        self.client(target, AppendPath::Replication)
    }
}

fn io_error(err: impl std::fmt::Display) -> io::Error {
    io::Error::other(err.to_string())
}

/// The application body one snapshot chunk submits. A section is carried as more chunks, never as
/// a larger one.
fn snapshot_chunk_bytes(limits: &nervix_execution::OperationLimits) -> usize {
    usize::try_from(limits.bulk_chunk_bytes.as_u64())
        .assured("a configured bulk chunk fits the address space it is buffered in")
}

/// The deadline a Raft RPC carries: a timer the Raft protocol defines, through OpenRaft's RPC
/// options and this node's Raft settings, rather than one the transport imposes.
pub(crate) fn raft_deadline(timeout: Duration) -> nervix_interconnect::ExchangeDeadline {
    nervix_interconnect::ExchangeDeadline::Protocol(
        Instant::now()
            .checked_add(timeout)
            .assured("a Raft RPC's validated timer fits the monotonic clock"),
    )
}

/// The teardown ceiling a test passes to `Transport::shutdown`: the streams a test still holds
/// open are closed at most this long after it stops the transport.
#[cfg(test)]
pub(crate) fn test_teardown_ceiling() -> Option<nervix_interconnect::ExchangeDeadline> {
    Some(nervix_interconnect::ExchangeDeadline::OperationCeiling(
        Instant::now()
            .checked_add(Duration::from_secs(10))
            .assured("a ten-second teardown ceiling fits the monotonic clock"),
    ))
}

fn snapshot_request_timeout(deadline: Instant) -> io::Result<Duration> {
    let remaining = deadline
        .checked_duration_since(Instant::now())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "snapshot deadline elapsed"))?;
    if remaining.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "snapshot deadline elapsed",
        ));
    }
    Ok(remaining)
}

fn storage_decode<T: durable_batch::StorageDecode>(bytes: &[u8]) -> Result<T, io::Error> {
    T::decode_record(bytes)
}

fn unreachable_err<E: std::error::Error + Send + Sync + 'static>(
    err: E,
) -> openraft::error::Unreachable<TypeConfig> {
    openraft::error::Unreachable::new(&err)
}

impl<Recorder> RaftNetworkV2<TypeConfig> for NetworkClient<Recorder>
where
    Recorder: AppendStreamOpenRecorder,
{
    type SnapshotData = SealedSnapshot;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.connectivity.check().map_err(unreachable_err)?;
        let record = wire::AppendEntriesRecord::from_request(rpc);
        let response = {
            let mapping_input = {
                let mapping_input = self
                    .interconnect
                    .request_by(
                        &self.target,
                        wire::HeartbeatRequest(record),
                        raft_deadline(replication::append_request_deadline(
                            &option,
                            self.append_path,
                            *self.operations.append_idle_bound.value(),
                        )),
                    )
                    .await
                    .map_err(io_error);
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(mapping_error) => Err((unreachable_err)(mapping_error)),
                }
            }?
            .map_err(io_error);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
            }
        }?;
        Ok(response.into_response())
    }

    /// Carry appends on the path this client was built for.
    ///
    /// A replication client sends initial empty probes on management capacity, then opens one
    /// ordered stream for its first data batch and subsequent commit updates. An unconfirmed data
    /// prefix is checked on management within the same five-second data-setup budget. That stream
    /// uses its own idle bound rather than OpenRaft's heartbeat-derived soft TTL. A heartbeat client
    /// keeps the one-probe-at-a-time shape on the independent management pool.
    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> openraft::base::BoxFuture<
        's,
        Result<
            openraft::base::BoxStream<
                's,
                Result<openraft::raft::StreamAppendResult<TypeConfig>, RPCError<TypeConfig>>,
            >,
            RPCError<TypeConfig>,
        >,
    >
    where
        S: futures_util::Stream<Item = AppendEntriesRequest<TypeConfig>>
            + openraft::OptionalSend
            + Unpin
            + 'static,
    {
        match self.append_path {
            AppendPath::Heartbeat => {
                openraft::network::stream_append_sequential(self, input, option)
            }
            AppendPath::Replication => {
                let client = self.clone();
                Box::pin(async move {
                    let answers: openraft::base::BoxStream<'s, _> =
                        client.replication_answers(input, option).await?;
                    Ok(answers)
                })
            }
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.connectivity.check().map_err(unreachable_err)?;
        let rpc_timeout = option.hard_ttl();
        let started = Instant::now();
        tracing::debug!(
            node = %self.local_node_id,
            local_addr = %self.interconnect.local_addr(),
            peer = %self.target,
            vote = %rpc.vote,
            deadline = ?rpc_timeout,
            "sending Raft vote request",
        );
        let response = {
            let mapping_input = self
                .interconnect
                .request_by(
                    &self.target,
                    wire::RequestVote(wire::VoteRequestRecord::from_request(rpc)),
                    raft_deadline(rpc_timeout),
                )
                .await;
            tracing::debug!(
                node = %self.local_node_id,
                local_addr = %self.interconnect.local_addr(),
                peer = %self.target,
                elapsed = ?started.elapsed(),
                result = ?mapping_input,
                "Raft vote request completed",
            );
            let mapping_input = mapping_input.map_err(io_error);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
            }
        }?;
        let response = {
            let mapping_input = response.map_err(io_error);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
            }
        }?;
        Ok(response.into_response())
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.connectivity.check().map_err(unreachable_err)?;
        let rpc_timeout = option.hard_ttl();
        let started = Instant::now();
        tracing::debug!(
            node = %self.local_node_id,
            local_addr = %self.interconnect.local_addr(),
            peer = %self.target,
            vote = %rpc.vote,
            deadline = ?rpc_timeout,
            "sending Raft pre-vote request",
        );
        let response = {
            let mapping_input = self
                .interconnect
                .request_by(
                    &self.target,
                    wire::RequestPreVote(wire::VoteRequestRecord::from_request(rpc)),
                    raft_deadline(rpc_timeout),
                )
                .await;
            tracing::debug!(
                node = %self.local_node_id,
                local_addr = %self.interconnect.local_addr(),
                peer = %self.target,
                elapsed = ?started.elapsed(),
                result = ?mapping_input,
                "Raft pre-vote request completed",
            );
            let mapping_input = mapping_input.map_err(io_error);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
            }
        }?;
        let response = {
            let mapping_input = response.map_err(io_error);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
            }
        }?;
        Ok(response.into_response())
    }

    /// Send one sealed snapshot generation, section by section.
    ///
    /// Only one section is held in memory at a time, so a snapshot larger than the transfer budget
    /// still moves. Cancellation is honoured between every chunk.
    async fn full_snapshot(
        &mut self,
        vote: VoteOf,
        snapshot: Snapshot<
            CommittedLeaderIdOf<TypeConfig>,
            ClusterNodeName,
            Node,
            Self::SnapshotData,
        >,
        cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed>
        + openraft::OptionalSend
        + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        {
            let mapping_input = self.connectivity.check().map_err(unreachable_err);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((StreamingError::from)(mapping_error)),
            }
        }?;
        let rpc_timeout = option.hard_ttl();
        let deadline = Instant::now().checked_add(rpc_timeout).ok_or_else(|| {
            StreamingError::from(unreachable_err(io::Error::other(
                "snapshot deadline exceeds the monotonic clock range",
            )))
        })?;
        let transfer_id = {
            let mapping_input = self
                .snapshot_transfer_ids
                .allocate()
                .map_err(unreachable_err);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((StreamingError::from)(mapping_error)),
            }
        }?;
        let Snapshot { meta, snapshot } = snapshot;
        let manifest = snapshot.manifest().clone();
        let chunk_bytes = snapshot_chunk_bytes(self.executor.limits());
        let transfer = async {
            {
                let mapping_input = {
                    let mapping_input = self
                        .interconnect
                        .request_by(
                            &self.target,
                            wire::BeginSnapshotTransfer::from_parts(
                                transfer_id,
                                vote,
                                meta,
                                manifest.section_count,
                                manifest.total_bytes,
                            ),
                            raft_deadline(
                                snapshot_request_timeout(deadline).map_err(unreachable_err)?,
                            ),
                        )
                        .await
                        .map_err(io_error);
                    match mapping_input {
                        Ok(mapped_value) => Ok(mapped_value),
                        Err(mapping_error) => Err((unreachable_err)(mapping_error)),
                    }
                }?
                .map_err(io_error);
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(mapping_error) => Err((unreachable_err)(mapping_error)),
                }
            }?;

            for section_index in 0..manifest.section_count {
                nervix_primitives::task::consume_budget().await;
                let section = snapshot
                    .section(section_index)
                    .await
                    .map_err(unreachable_err)?;
                let section_bytes = u64::try_from(section.len())
                    .assured("supported targets have a pointer width no larger than u64");
                let mut offset = 0_u64;
                for chunk in section.chunks(chunk_bytes) {
                    nervix_primitives::task::consume_budget().await;
                    {
                        let mapping_input = {
                            let mapping_input = self
                                .interconnect
                                .request_by(
                                    &self.target,
                                    wire::SnapshotChunk {
                                        transfer_id,
                                        section_index,
                                        section_bytes,
                                        offset,
                                        bytes: chunk.to_vec(),
                                    },
                                    raft_deadline(
                                        snapshot_request_timeout(deadline)
                                            .map_err(unreachable_err)?,
                                    ),
                                )
                                .await
                                .map_err(io_error);
                            match mapping_input {
                                Ok(mapped_value) => Ok(mapped_value),
                                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
                            }
                        }?
                        .map_err(io_error);
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(mapping_error) => Err((unreachable_err)(mapping_error)),
                        }
                    }?;
                    let chunk_len = u64::try_from(chunk.len())
                        .assured("supported targets have a pointer width no larger than u64");
                    offset = offset
                        .checked_add(chunk_len)
                        .assured("chunks are slices of one section whose length fits in u64");
                }
            }

            {
                let response = {
                    let mapping_input = self
                        .interconnect
                        .request_by(
                            &self.target,
                            wire::FinishSnapshotTransfer { transfer_id },
                            raft_deadline(
                                snapshot_request_timeout(deadline).map_err(unreachable_err)?,
                            ),
                        )
                        .await
                        .map_err(io_error);
                    match mapping_input {
                        Ok(mapped_value) => Ok(mapped_value),
                        Err(mapping_error) => Err((unreachable_err)(mapping_error)),
                    }
                }?;
                let response = response.map(wire::SnapshotResponseRecord::into_response);
                let mapping_input = response.map_err(io_error);
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(mapping_error) => Err((unreachable_err)(mapping_error)),
                }
            }
        };
        tokio::pin!(transfer);
        tokio::pin!(cancel);
        nervix_primitives::select! {
            closed = &mut cancel => Err(StreamingError::Closed(closed)),
            result = &mut transfer => result.map_err(StreamingError::from),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.connectivity.check().map_err(unreachable_err)?;
        let rpc_timeout = option.hard_ttl();
        let response = {
            let mapping_input = self
                .interconnect
                .request_by(
                    &self.target,
                    wire::TransferLeadership::from_request(req),
                    raft_deadline(rpc_timeout),
                )
                .await
                .map_err(io_error);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
            }
        }?;
        Ok({
            let response = response.map(wire::TransferLeadershipResponse::into_response);
            let mapping_input = response.map_err(io_error);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mapping_error) => Err((unreachable_err)(mapping_error)),
            }
        }?)
    }
}

#[derive(Debug, Default)]
struct StateMachineChanges {
    schedule_changed: bool,
    moves_changed: bool,
    domains_changed: bool,
    resources_changed: bool,
    transactions_changed: bool,
    placement_changed: bool,
}

#[derive(Debug)]
struct AppliedConsensusCommand {
    response: ConsensusResponse,
    schedule_changed: bool,
    moves_changed: bool,
    domains_changed: bool,
    resources_changed: bool,
    transactions_changed: bool,
    placement_changed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AppliedEntryContext {
    leader_term: u64,
}

impl AppliedConsensusCommand {
    fn applied(changes: StateMachineChanges) -> Self {
        Self {
            response: ConsensusResponse::Applied,
            schedule_changed: changes.schedule_changed,
            moves_changed: changes.moves_changed,
            domains_changed: changes.domains_changed,
            resources_changed: changes.resources_changed,
            transactions_changed: changes.transactions_changed,
            placement_changed: changes.placement_changed,
        }
    }

    fn conflict(reason: impl Into<ConsensusConflict>) -> Self {
        Self {
            response: ConsensusResponse::Conflict(reason.into()),
            schedule_changed: false,
            moves_changed: false,
            domains_changed: false,
            resources_changed: false,
            transactions_changed: false,
            placement_changed: false,
        }
    }

    fn transaction(
        result: Result<ReplicatedTransaction, TransactionMutationError>,
        changes: StateMachineChanges,
    ) -> Self {
        Self {
            response: ConsensusResponse::Transaction(Box::new(TransactionMutationResponse {
                result,
            })),
            schedule_changed: changes.schedule_changed,
            moves_changed: changes.moves_changed,
            domains_changed: changes.domains_changed,
            resources_changed: changes.resources_changed,
            transactions_changed: changes.transactions_changed,
            placement_changed: changes.placement_changed,
        }
    }

    fn transaction_report(
        result: error_stack::Result<ReplicatedTransaction, TransactionMutationError>,
        changes: StateMachineChanges,
    ) -> Self {
        // Raft serializes the exact typed mutation outcome. Report frames stay local to the
        // state-machine evaluation and the proposer rebuilds a report on receipt.
        Self::transaction(
            result.map_err(|report| report.current_context().clone()),
            changes,
        )
    }
}

#[cfg(test)]
fn apply_consensus_command(
    state: &mut StateMachineData,
    command: &ConsensusCommand,
) -> AppliedConsensusCommand {
    apply_consensus_command_at(state, command, AppliedEntryContext { leader_term: 0 })
}

fn domain_mutation_recovery_fence(state: &StateMachineData) -> DomainMutationRecoveryFence {
    let revision = match &state.last_applied_log_id {
        Some(log_id) => log_id.index,
        None => 0,
    };
    DomainMutationRecoveryFence::at_revision(revision)
}

/// Refuses a mutation of a stopping domain: its stop owns it until the stop ends or is called off.
fn refuse_stopping_domain(
    state: &StateMachineData,
    domain: &DomainName,
) -> error_stack::Result<(), DomainMutationError> {
    let Some(stopping) = state
        .domains
        .get(domain)
        .filter(|current| current.status == DomainStatus::Stopping)
    else {
        return Ok(());
    };
    let mut waiting = Vec::new();
    for operation in stopping.waiting_operations() {
        waiting.extend(operation.id);
    }
    Err(Report::new(DomainMutationError::Stopping {
        domain: domain.clone(),
        waiting,
    }))
}

fn admit_domain_mutation(
    state: &mut StateMachineData,
    domain: &DomainName,
    owner: &DomainMutationOwner,
) -> error_stack::Result<DomainMutationLease, DomainMutationError> {
    refuse_stopping_domain(state, domain)?;
    let admission = DomainMutationAdmission::decide(
        state.domain_mutations.get(domain),
        owner,
        domain_mutation_recovery_fence(state),
    );
    let Some(lease) = admission.clone().into_admitted() else {
        return Err(Report::new(DomainMutationError::Conflict {
            domain: domain.clone(),
            owner: admission.lease().owner().clone(),
        }));
    };
    state.domain_mutations.insert(domain.clone(), lease.clone());
    Ok(lease)
}

fn admit_domain_mutations(
    state: &mut StateMachineData,
    domains: &BTreeSet<DomainName>,
    owner: &DomainMutationOwner,
) -> error_stack::Result<BTreeMap<DomainName, DomainMutationLease>, DomainMutationError> {
    let recovery_fence = domain_mutation_recovery_fence(state);
    let mut admitted = BTreeMap::new();
    for domain in domains {
        refuse_stopping_domain(state, domain)?;
        let admission = DomainMutationAdmission::decide(
            state.domain_mutations.get(domain),
            owner,
            recovery_fence,
        );
        let Some(lease) = admission.clone().into_admitted() else {
            return Err(Report::new(DomainMutationError::Conflict {
                domain: domain.clone(),
                owner: admission.lease().owner().clone(),
            }));
        };
        admitted.insert(domain.clone(), lease);
    }
    for (domain, lease) in &admitted {
        state.domain_mutations.insert(domain.clone(), lease.clone());
    }
    Ok(admitted)
}

/// Why a stop request, or the end of a stop, cannot act on its domain.
#[derive(Debug, thiserror::Error)]
enum DomainStopRequestConflict {
    #[error("domain '{domain}' does not exist")]
    MissingDomain { domain: DomainName },
    /// The mutation that refuses the request is beneath.
    #[error("the domain is held by another execution")]
    Held,
    #[error("the licensing stop gate no longer closes domain '{domain}'")]
    LicensingGateOpen { domain: DomainName },
    #[error("domain '{domain}' stopped and began another stop since its drain was observed")]
    AnotherStop { domain: DomainName },
    #[error(
        "stop request '{request}' of domain '{domain}' was withdrawn before it enforced the stop"
    )]
    EnforcerWithdrawn {
        domain: DomainName,
        request: nervix_models::StopRequestId,
    },
}

fn validate_domain_mutation(
    state: &StateMachineData,
    domain: &DomainName,
    requested: Option<&DomainMutationLease>,
) -> error_stack::Result<(), DomainMutationError> {
    let current = state.domain_mutations.get(domain);
    match (current, requested) {
        (None, None) => Ok(()),
        (Some(current), Some(requested)) if current == requested => Ok(()),
        (Some(current), _) => Err(Report::new(DomainMutationError::Conflict {
            domain: domain.clone(),
            owner: current.owner().clone(),
        })),
        (None, Some(requested)) => Err(Report::new(DomainMutationError::FenceLost {
            domain: domain.clone(),
            owner: requested.owner().clone(),
        })),
    }
}

fn release_domain_mutation(
    state: &mut StateMachineData,
    domain: &DomainName,
    lease: &DomainMutationLease,
) -> error_stack::Result<(), DomainMutationError> {
    validate_domain_mutation(state, domain, Some(lease))?;
    state.domain_mutations.remove(domain);
    Ok(())
}

/// Why a planned move's commit proposed under `tenure` may no longer apply, or nothing while it
/// may. An entry's term is the term of the leader that wrote it, and only the node that took the
/// move's hold proposes its commit. An entry of another term is therefore one that node wrote after
/// it lost the leadership it took the hold under and was elected again.
fn ended_planned_move_tenure(
    tenure: Option<&LeaderTenure>,
    context: AppliedEntryContext,
) -> Option<String> {
    let tenure = tenure?;
    if context.leader_term == tenure.term {
        return None;
    }
    Some(format!(
        "the leadership that took the hold of this planned move (term {}) ended before the move \
         was committed",
        tenure.term
    ))
}

fn apply_consensus_command_at(
    state: &mut StateMachineData,
    command: &ConsensusCommand,
    context: AppliedEntryContext,
) -> AppliedConsensusCommand {
    let mut changes = StateMachineChanges::default();
    match command {
        ConsensusCommand::AnnounceNodeRecord { record } => {
            return node_records::announce(state, record);
        }
        ConsensusCommand::InstallClusterIdentity { identity } => {
            return cluster_identity::install(state, identity);
        }
        ConsensusCommand::InstallContinuationSecret { secret } => {
            return continuation_secret::install(state, secret);
        }
        ConsensusCommand::RotateContinuationSecret { reference, secret } => {
            return continuation_secret::rotate(state, reference, secret);
        }
        ConsensusCommand::BeginClusterKeyRotation {
            identity,
            pending_key,
        } => {
            return cluster_identity::begin_rotation(state, identity, pending_key);
        }
        ConsensusCommand::ActivateLicense { .. }
        | ConsensusCommand::ApplyLicenseDecision { .. }
        | ConsensusCommand::InstallTrustDocuments { .. }
        | ConsensusCommand::PrepareClusterKeyRotationRequest { .. }
        | ConsensusCommand::CompleteClusterKeyRotation { .. }
        | ConsensusCommand::AbandonClusterKeyRotation { .. }
        | ConsensusCommand::ReleaseLicense { .. }
        | ConsensusCommand::PrepareLicenseReleaseRequest { .. }
        | ConsensusCommand::ConfirmRelease { .. }
        | ConsensusCommand::AdvanceLicensingTime { .. } => {
            return licensing::apply(state, command);
        }
        ConsensusCommand::SeedClusterParameters { values } => {
            return cluster_parameters::seed(state, **values);
        }
        ConsensusCommand::AlterClusterParameters { reference, inputs } => {
            return cluster_parameters::apply(state, reference, inputs);
        }
        ConsensusCommand::AdmitCommandExecution {
            execution,
            mutation_domains,
            policy,
        } => {
            if let Some(existing) = state.command_executions.get(&execution.reference) {
                if existing.is_expired() {
                    return AppliedConsensusCommand::conflict(
                        ConsensusConflict::ExecutionReferenceAdmissionRefused {
                            reference: execution.reference.clone(),
                            refusal: CommandExecutionAdmissionError::Expired,
                        },
                    );
                }
                if !existing.same_request(execution) {
                    let conflict = existing
                        .request_conflict(
                            execution
                                .owner()
                                .verified("a proposed command execution is applying"),
                            execution.domain(),
                            execution.expected_transaction_position(),
                            execution
                                .request_digest()
                                .verified("a proposed command execution is applying"),
                        )
                        .unwrap_or(CommandExecutionRequestConflict::Position);
                    return AppliedConsensusCommand::conflict(
                        ConsensusConflict::ExecutionReferenceConflict {
                            reference: execution.reference.clone(),
                            kind: conflict,
                        },
                    );
                }
            } else {
                if let Err(reason) = state
                    .command_executions
                    .validate_admission(&execution.reference, policy)
                {
                    return AppliedConsensusCommand::conflict(
                        ConsensusConflict::ExecutionReferenceAdmissionRefused {
                            reference: execution.reference.clone(),
                            refusal: *reason.current_context(),
                        },
                    );
                }
                if let Some(CommandExecutionEffect::CreateUser {
                    if_not_exists,
                    name,
                    password_credential,
                    labels,
                    authenticated_at,
                }) = execution.effect()
                {
                    let finished = match state.finish_user_creation(
                        execution,
                        *if_not_exists,
                        name,
                        password_credential,
                        labels,
                        *authenticated_at,
                    ) {
                        Ok(finished) => finished,
                        Err(conflict) => return AppliedConsensusCommand::conflict(conflict),
                    };
                    state.command_executions.insert_admitted(finished, policy);
                    return AppliedConsensusCommand::applied(changes);
                }
                if let Some(CommandExecutionEffect::SetUserPassword {
                    name,
                    expected_target,
                    password_credential,
                    authenticated_at,
                }) = execution.effect()
                {
                    let finished = match state.finish_password_change(
                        execution,
                        name,
                        *expected_target,
                        password_credential,
                        *authenticated_at,
                    ) {
                        Ok(finished) => finished,
                        Err(conflict) => return AppliedConsensusCommand::conflict(conflict),
                    };
                    state.command_executions.insert_admitted(finished, policy);
                    return AppliedConsensusCommand::applied(changes);
                }
                if let Some(CommandExecutionEffect::SetUserAccess {
                    name,
                    expected_target,
                    status,
                    authenticated_at,
                }) = execution.effect()
                {
                    let finished = match state.finish_user_access_change(
                        execution,
                        name,
                        *expected_target,
                        *status,
                        *authenticated_at,
                    ) {
                        Ok(finished) => finished,
                        Err(conflict) => return AppliedConsensusCommand::conflict(conflict),
                    };
                    state.command_executions.insert_admitted(finished, policy);
                    return AppliedConsensusCommand::applied(changes);
                }
                if let Some(CommandExecutionEffect::DeleteUser {
                    name,
                    expected_target,
                    authenticated_at,
                }) = execution.effect()
                {
                    let finished = match state.finish_user_deletion(
                        execution,
                        name,
                        *expected_target,
                        *authenticated_at,
                    ) {
                        Ok(finished) => finished,
                        Err(conflict) => return AppliedConsensusCommand::conflict(conflict),
                    };
                    state.command_executions.insert_admitted(finished, policy);
                    return AppliedConsensusCommand::applied(changes);
                }
                let mut execution = execution.as_ref().clone();
                if let CommandExecutionState::Applying { owner, effect, .. } = &mut execution.state
                    && let CommandExecutionEffect::EditAdministrativeLabels {
                        target: nervix_models::AdministrativeLabelTarget::User(name),
                        target_account,
                        authenticated_at,
                        ..
                    } = effect.as_mut()
                {
                    let actor_ok = match authenticated_at {
                        Some(auth_rev) => {
                            state.find_user_by_account_id(*owner).is_some_and(|user| {
                                user.record.status == nervix_models::UserAccessStatus::Enabled
                                    && user.credential_revision.matches(Some(*auth_rev))
                            })
                        }
                        None => false,
                    };
                    if !actor_ok {
                        return AppliedConsensusCommand::conflict(
                            ConsensusConflict::UserAccessAuthenticationSuperseded,
                        );
                    }
                    let Some(committed) = state.users.get(name) else {
                        return AppliedConsensusCommand::conflict(
                            ConsensusConflict::EntityLabels {
                                issue: Box::new(EntityLabelWriteError::UnknownEntity {
                                    target: nervix_models::AdministrativeLabelTarget::User(
                                        name.clone(),
                                    ),
                                }),
                            },
                        );
                    };
                    if let Some(expected) = *target_account
                        && committed.account_id != expected
                    {
                        return AppliedConsensusCommand::conflict(
                            ConsensusConflict::EntityLabels {
                                issue: Box::new(EntityLabelWriteError::UnknownEntity {
                                    target: nervix_models::AdministrativeLabelTarget::User(
                                        name.clone(),
                                    ),
                                }),
                            },
                        );
                    }
                    *target_account = Some(committed.account_id);
                }
                let owner = DomainMutationOwner::command(execution.reference.clone());
                let admitted = match admit_domain_mutations(state, mutation_domains, &owner) {
                    Ok(admitted) => admitted,
                    Err(reason) => return AppliedConsensusCommand::conflict(reason.to_string()),
                };
                for (domain, lease) in admitted {
                    execution.bind_domain_mutation(domain, lease);
                }
                state.command_executions.insert_admitted(execution, policy);
            }
        }
        ConsensusCommand::AcquireCommandDomainMutation {
            reference,
            owner,
            request_digest,
            domain,
        } => {
            let Some(mut execution) = state.command_executions.get(reference).cloned() else {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is unknown"
                ));
            };
            if execution.owner() != Some(*owner)
                || execution.request_digest() != Some(*request_digest)
            {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is bound to a different owner or \
                     request"
                ));
            }
            if !execution.is_applying() {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is no longer applying"
                ));
            }
            if let Some(lease) = execution.domain_mutation(domain) {
                if let Err(reason) = validate_domain_mutation(state, domain, Some(lease)) {
                    return AppliedConsensusCommand::conflict(reason.to_string());
                }
            } else {
                let mutation_owner = DomainMutationOwner::command(reference.clone());
                let lease = match admit_domain_mutation(state, domain, &mutation_owner) {
                    Ok(lease) => lease,
                    Err(reason) => {
                        return AppliedConsensusCommand::conflict(
                            ConsensusConflict::DomainMutation {
                                cause: Box::new(reason.current_context().clone()),
                            },
                        );
                    }
                };
                execution.bind_domain_mutation(domain.clone(), lease);
                state.command_executions.replace(execution);
            }
        }
        ConsensusCommand::ReleaseCommandDomainMutation {
            reference,
            owner,
            request_digest,
            domain,
        } => {
            let Some(mut execution) = state.command_executions.get(reference).cloned() else {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is unknown"
                ));
            };
            if execution.owner() != Some(*owner)
                || execution.request_digest() != Some(*request_digest)
            {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is bound to a different owner or \
                     request"
                ));
            }
            if !execution.is_applying() {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is no longer applying"
                ));
            }
            if let Some(lease) = execution.domain_mutation(domain) {
                if let Err(reason) = release_domain_mutation(state, domain, lease) {
                    return AppliedConsensusCommand::conflict(reason.to_string());
                }
                execution.release_domain_mutation(domain);
                state.command_executions.replace(execution);
            }
        }
        ConsensusCommand::FinishCommandExecution {
            reference,
            owner,
            request_digest,
            at,
            result,
        } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let Some(execution) = state.command_executions.get(reference).cloned() else {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is unknown"
                ));
            };
            if execution.owner() != Some(*owner)
                || execution.request_digest() != Some(*request_digest)
            {
                return AppliedConsensusCommand::conflict(format!(
                    "command execution reference '{reference}' is bound to a different owner or \
                     request"
                ));
            }
            if !state.licensing_command_can_finish(&execution, result) {
                return AppliedConsensusCommand::applied(StateMachineChanges::default());
            }
            match &execution.state {
                CommandExecutionState::Applying { .. } => {
                    for (domain, lease) in execution.domain_mutations() {
                        if let Err(reason) = validate_domain_mutation(state, domain, Some(lease)) {
                            return AppliedConsensusCommand::conflict(reason.to_string());
                        }
                    }
                    for (domain, lease) in execution.domain_mutations() {
                        release_domain_mutation(state, domain, lease).verified(
                            "every command mutation lease was validated against this same state",
                        );
                    }
                    let execution = execution
                        .into_finished(outcome_revision, *at, result.clone())
                        .verified("the applying branch above established the execution state");
                    state.command_executions.replace(execution);
                }
                CommandExecutionState::Finished {
                    result: existing, ..
                } if existing.as_ref() == result.as_ref() => {}
                CommandExecutionState::Finished { .. } => {
                    return AppliedConsensusCommand::conflict(format!(
                        "command execution reference '{reference}' already has a different \
                         terminal result"
                    ));
                }
                CommandExecutionState::Expired => {
                    return AppliedConsensusCommand::conflict(format!(
                        "command execution reference '{reference}' has expired"
                    ));
                }
            }
        }
        ConsensusCommand::ReclaimCommandExecutions {
            finished_before,
            retry_fence,
        } => {
            state
                .command_executions
                .reclaim(*finished_before, *retry_fence);
        }
        ConsensusCommand::ChangeDomainSchedule {
            change,
            mutation,
            tenure,
        } => {
            if let Some(reason) = ended_planned_move_tenure(tenure.as_ref(), context) {
                return AppliedConsensusCommand::conflict(reason);
            }
            if let Err(reason) =
                validate_domain_mutation(state, change.domain(), mutation.as_deref())
            {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            if let Err(refusal) = state.apply_domain_change(change) {
                return AppliedConsensusCommand::conflict(refusal.current_context().clone());
            }
            if change.records_move_begin_only() {
                changes.moves_changed = true;
            } else {
                changes.schedule_changed = true;
            }
        }
        ConsensusCommand::UpdatePartitionTopology { tenure, change } => {
            return partition_topology::apply(state, tenure, change, context);
        }
        ConsensusCommand::ApplyAutomaticDomainSchedule { fence, change } => {
            if let Err(reason) = validate_domain_mutation(state, change.domain(), None) {
                return AppliedConsensusCommand::conflict(ConsensusConflict::DomainMutation {
                    cause: Box::new(reason.current_context().clone()),
                });
            }
            if context.leader_term != fence.leader_tenure.term {
                return AppliedConsensusCommand::conflict(
                    "automatic schedule decision leader tenure changed".to_string(),
                );
            }
            if let Err(refusal) = state.apply_domain_change(change) {
                return AppliedConsensusCommand::conflict(refusal.current_context().clone());
            }
            if change.records_move_begin_only() {
                changes.moves_changed = true;
            } else {
                changes.schedule_changed = true;
            }
        }
        ConsensusCommand::RecordMoveStep { tenure, change } => {
            if context.leader_term != tenure.term {
                return AppliedConsensusCommand::conflict(
                    "the leadership that runs this recorded move ended before its step was \
                     recorded"
                        .to_string(),
                );
            }
            if let Some(refusal) = state.move_step_refusal(change) {
                return AppliedConsensusCommand::conflict(refusal);
            }
            if let Err(refusal) = state.apply_domain_change(change) {
                return AppliedConsensusCommand::conflict(refusal.current_context().clone());
            }
            changes.schedule_changed = true;
        }
        ConsensusCommand::PutDomain { domain, mutation } => {
            if domain.status != DomainStatus::Stopped
                && let Err(reason) = restore::validate_restored_domain_start(state, &domain.id)
            {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            if domain.status != DomainStatus::Stopped
                && let Some(reason) = state.licensing_stop()
            {
                return AppliedConsensusCommand::conflict(ConsensusConflict::LicensingStop {
                    reason,
                });
            }
            if let Err(reason) = validate_domain_mutation(state, &domain.id, mutation.as_deref()) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            if let Err(issue) = state.validate_label_set(&domain.labels) {
                return AppliedConsensusCommand::conflict(ConsensusConflict::EntityLabels {
                    issue: Box::new(issue.current_context().clone()),
                });
            }
            state.domains.insert(domain.id.clone(), (**domain).clone());
            changes.domains_changed = true;
        }
        ConsensusCommand::RequestDomainStop {
            domain_id,
            request,
            mutation,
        } => match state.request_domain_stop(domain_id, request, mutation.as_deref()) {
            Ok(changed) => changes.domains_changed = changed,
            Err(reason) => return AppliedConsensusCommand::conflict(format!("{reason:#}")),
        },
        ConsensusCommand::WithdrawDomainStopRequest {
            domain_id,
            reference,
        } => {
            changes.domains_changed = state.withdraw_domain_stop_request(domain_id, reference);
        }
        ConsensusCommand::ResolveOperation { reference } => {
            return operation_resolution::apply_operation_resolution(state, reference);
        }
        ConsensusCommand::EndDomainStop {
            domain_id,
            began_at_revision,
            ending,
        } => match state.end_domain_stop(domain_id, *began_at_revision, ending) {
            Ok(changed) => changes.domains_changed = changed,
            Err(reason) => return AppliedConsensusCommand::conflict(format!("{reason:#}")),
        },
        ConsensusCommand::RecordDomainStopReport {
            domain_id,
            start_version,
            report,
        } => {
            changes.domains_changed =
                state.record_domain_stop_report(domain_id, *start_version, report);
        }
        ConsensusCommand::PauseDomain {
            domain_id,
            mutation,
        } => {
            if let Err(reason) = validate_domain_mutation(state, domain_id, mutation.as_deref()) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            if let Some(domain) = state.domains.get_mut(domain_id)
                && let DomainStatus::Running = domain.status
            {
                domain.status = DomainStatus::Paused;
                changes.domains_changed = true;
            }
        }
        ConsensusCommand::ResumeDomain {
            domain_id,
            mutation,
        } => {
            if let Err(reason) = restore::validate_restored_domain_start(state, domain_id) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            if state
                .domains
                .get(domain_id)
                .is_some_and(|domain| domain.status == DomainStatus::Paused)
                && let Some(reason) = state.licensing_stop()
            {
                return AppliedConsensusCommand::conflict(ConsensusConflict::LicensingStop {
                    reason,
                });
            }
            if let Err(reason) = validate_domain_mutation(state, domain_id, mutation.as_deref()) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            if let Some(domain) = state.domains.get_mut(domain_id)
                && let DomainStatus::Paused = domain.status
            {
                domain.status = DomainStatus::Running;
                changes.domains_changed = true;
            }
        }
        ConsensusCommand::RecoverOrphanedModelPause {
            domain_id,
            mutation,
        } => return state.recover_orphaned_model_pause(domain_id, mutation),
        ConsensusCommand::StartDomain {
            reference,
            reads,
            start,
        } => return state.start_domain(reference, reads, start),
        ConsensusCommand::ReconcileDomainClockAuthority {
            domain_id,
            expected_start_version,
            expected_authority,
            owner,
        } => {
            if let Err(reason) = validate_domain_mutation(state, domain_id, None) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            changes.domains_changed = state.reconcile_domain_clock_authority(
                domain_id,
                *expected_start_version,
                expected_authority,
                owner,
            );
        }
        ConsensusCommand::InitializeUserDirectory { user } => {
            if nervix_models::decide_user_bootstrap(
                state.user_directory_bootstrap,
                state.users.len(),
            ) {
                if let Err(issue) = state.validate_label_set(&user.labels) {
                    return AppliedConsensusCommand::conflict(ConsensusConflict::EntityLabels {
                        issue: Box::new(issue.current_context().clone()),
                    });
                }
                if state.install_new_user(user.as_ref().clone()).is_err() {
                    return AppliedConsensusCommand::conflict(
                        ConsensusConflict::UserAccountIdExhausted,
                    );
                }
            }
        }
        ConsensusCommand::EditAdministrativeLabels { reference } => {
            return entity_labels::apply_administrative_labels(state, reference);
        }
        ConsensusCommand::CreateResourceCatalog {
            domain,
            identifier,
            labels,
        } => {
            if !state.resources.declares(domain, identifier)
                && let Err(issue) = state.validate_label_set(labels)
            {
                return AppliedConsensusCommand::conflict(ConsensusConflict::EntityLabels {
                    issue: Box::new(issue.current_context().clone()),
                });
            }
            state.resources.ensure_catalog(domain, identifier, labels);
            changes.resources_changed = true;
        }
        ConsensusCommand::BeginResourceUpload { key, root_checksum } => {
            if let Err(reason) = state.resources.begin_upload(key, root_checksum) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            changes.resources_changed = true;
        }
        ConsensusCommand::PublishResourceUpload {
            key,
            resource,
            replica,
        } => {
            if let Err(reason) = state.resources.publish_upload(key, resource, replica) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            changes.resources_changed = true;
        }
        ConsensusCommand::PutResourceReplica { replica } => {
            state
                .resources
                .replicas
                .insert(replica.key.clone(), replica.as_ref().clone());
            changes.resources_changed = true;
        }
        ConsensusCommand::CompleteResourceUpload { key } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            if let Err(reason) = state.resources.complete_upload(key, outcome_revision) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            changes.resources_changed = true;
        }
        ConsensusCommand::FailResourceUpload { key, reason } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            if let Err(error) = state.resources.fail_upload(key, outcome_revision, reason) {
                return AppliedConsensusCommand::conflict(error.to_string());
            }
            changes.resources_changed = true;
        }
        ConsensusCommand::ApplyRestoreStep {
            reference,
            step,
            effect,
        } => {
            if let Err(error) =
                restore::apply_restore_step(state, reference, step, effect, &mut changes)
            {
                let conflict = match error.current_context() {
                    restore::RestoreStepConflict::SelfDisable { user } => {
                        ConsensusConflict::UserAccessSelfTarget { name: user.clone() }
                    }
                    restore::RestoreStepConflict::LastEnabledUser => {
                        ConsensusConflict::LastEnabledUser
                    }
                    restore::RestoreStepConflict::ActorSuperseded => {
                        ConsensusConflict::UserAccessAuthenticationSuperseded
                    }
                    _ => ConsensusConflict::from(format!("{error:#}")),
                };
                return AppliedConsensusCommand::conflict(conflict);
            }
        }
        ConsensusCommand::BeginRestoreStateInstallation {
            reference,
            domain,
            tenure,
        } => {
            if context.leader_term != tenure.term {
                return AppliedConsensusCommand::conflict(
                    "restore installer leader tenure changed".to_string(),
                );
            }
            let Some(execution) = state.command_executions.get(reference) else {
                return AppliedConsensusCommand::conflict(
                    "restore installation execution is absent".to_string(),
                );
            };
            let Some(restore) = execution.restore_execution() else {
                return AppliedConsensusCommand::conflict(
                    "restore installation execution is not applying".to_string(),
                );
            };
            if !restore.is_recorded(&nervix_models::RestoreStep::ImportResources(domain.clone()))
                || restore.is_recorded(&nervix_models::RestoreStep::ApplyModels(domain.clone()))
            {
                return AppliedConsensusCommand::conflict(
                    "restore installation is out of order".to_string(),
                );
            }
            let Some(lease) = execution.domain_mutation(domain) else {
                return AppliedConsensusCommand::conflict(
                    "restore installation mutation lease is absent".to_string(),
                );
            };
            if let Err(reason) = validate_domain_mutation(state, domain, Some(lease)) {
                return AppliedConsensusCommand::conflict(reason.to_string());
            }
            if state
                .domains
                .get(domain)
                .is_none_or(|domain| domain.status != DomainStatus::Stopped)
            {
                return AppliedConsensusCommand::conflict(
                    "restore installation domain is not stopped".to_string(),
                );
            }
            let belongs_to_execution = match state.domain_restore_installations.get(domain) {
                Some(restore::DomainRestoreInstallation::Pending { execution }) => {
                    execution == reference
                }
                Some(restore::DomainRestoreInstallation::Installing(authority)) => {
                    &authority.execution == reference
                }
                None => false,
            };
            if !belongs_to_execution {
                return AppliedConsensusCommand::conflict(
                    "restore installation does not own the pending domain".to_string(),
                );
            }
            let generation = state
                .last_applied_log_id
                .as_ref()
                .verified("a committed installation has its applied log identity")
                .index;
            let authority = nervix_models::RestoreStateAuthority {
                leader: tenure.leader_id.clone(),
                term: tenure.term,
                execution: reference.clone(),
                mutation_revision: lease.recovery_fence().revision(),
                generation,
            };
            state.domain_restore_installations.insert(
                domain.clone(),
                restore::DomainRestoreInstallation::Installing(authority),
            );
        }
        ConsensusCommand::ImportResourceVersion {
            reference,
            key,
            resource,
            replica,
        } => {
            if let Err(error) = restore::import_resource_version(
                state,
                reference,
                key,
                resource,
                replica,
                &mut changes,
            ) {
                return AppliedConsensusCommand::conflict(format!("{error:#}"));
            }
        }
        ConsensusCommand::SetNodeCordoned { node_id, cordoned } => {
            if state.cordoned_node_ids.contains_key(node_id) != *cordoned {
                if *cordoned {
                    state.cordoned_node_ids.insert(node_id.clone(), ());
                } else {
                    state.cordoned_node_ids.remove(node_id);
                }
                changes.placement_changed = true;
            }
        }
        ConsensusCommand::FenceNodeAdmission { identity } => {
            if let Some(committed) = state.node_records.get(identity.node_id())
                && committed.record.identity().incarnation() <= identity.incarnation()
            {
                state.node_records.remove(identity.node_id());
                node_losses::end(state, identity.node_id());
                run_admissions::end(state, identity.node_id());
                changes.placement_changed = true;
            }
            let replace = match state.node_admission_fences.get(identity.node_id()) {
                Some(incarnation) => *incarnation < identity.incarnation(),
                None => true,
            };
            if replace {
                state
                    .node_admission_fences
                    .insert(identity.node_id().clone(), identity.incarnation());
            }
        }
        ConsensusCommand::RecordNodeLoss { run, since, tenure } => {
            return node_losses::record(state, run, *since, tenure, context);
        }
        ConsensusCommand::WithdrawNodeLoss { run, tenure } => {
            return node_losses::withdraw(state, run, tenure, context);
        }
        ConsensusCommand::RequestRunAdmission { request } => {
            return run_admissions::request(state, request);
        }
        ConsensusCommand::CommitRunAdmissionDecision { fence, decision } => {
            return run_admissions::commit_decision(state, fence, decision, context);
        }
        ConsensusCommand::PayMqttSessionRetirement {
            domain,
            unit,
            generation,
            payer,
        } => {
            // The node a move or a failover gave the instance to reads the debt in the state it
            // applies, so an instance it took over from may pay only while it still runs there.
            let owner = state
                .schedule
                .unit(domain, unit)
                .and_then(|record| record.actual.primary_node.as_ref());
            if owner != Some(payer) {
                return AppliedConsensusCommand::conflict(
                    ConsensusConflict::MqttSessionRetirementPayer {
                        payer: payer.clone(),
                    },
                );
            }
            // Every node reads the owed retirements with the runtime state, so a payment advances
            // the runtime revision; it changes no Models and no placement.
            changes.schedule_changed =
                state
                    .schedule
                    .pay_session_retirement(domain, unit, *generation);
        }
        ConsensusCommand::OpenTransaction {
            transaction,
            max_open_transactions,
        } => {
            let result = if state.transactions.contains_key(&transaction.id) {
                Err(TransactionMutationError::AlreadyExists {
                    id: transaction.id.clone(),
                })
            } else if state
                .transactions
                .values()
                .filter(|transaction| transaction.state.is_live())
                .count()
                >= *max_open_transactions
            {
                Err(TransactionMutationError::OpenLimit {
                    limit: *max_open_transactions,
                })
            } else {
                let transaction = transaction.as_ref().clone();
                state
                    .transactions
                    .insert(transaction.id.clone(), transaction.clone());
                changes.transactions_changed = true;
                Ok(transaction)
            };
            return AppliedConsensusCommand::transaction(result, changes);
        }
        ConsensusCommand::QueueTransactionStatement {
            id,
            owner,
            domain,
            activity,
            statement,
            report,
            limits,
        } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let Some(mut transaction) = state.transactions.get(id).cloned() else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::Unknown { id: id.clone() }),
                    changes,
                );
            };
            let (result, transaction_changed) = match transaction.queue(
                *owner,
                domain,
                *activity,
                outcome_revision,
                statement.as_ref().clone(),
                *limits,
            ) {
                Err(error) => (Err(error), false),
                Ok(transaction::TransactionQueueDecision::Expired) => {
                    if let Some(preview) = transaction.latest_preview() {
                        state.transaction_reports.retain_revision(preview);
                    }
                    state.transactions.insert(id.clone(), transaction.clone());
                    (Ok(transaction), true)
                }
                Ok(transaction::TransactionQueueDecision::Existing) => (Ok(transaction), false),
                Ok(transaction::TransactionQueueDecision::Added) => {
                    let identity = report.identity();
                    if identity.transaction_id != *id
                        || report.domain() != domain
                        || identity.position.accepted_operations() != transaction.statements.len()
                    {
                        (
                            Err(Report::new(TransactionMutationError::ReportMismatch {
                                id: id.clone(),
                            })),
                            false,
                        )
                    } else if let Err(cause) =
                        state.transaction_reports.insert(report.as_ref().clone())
                    {
                        (
                            Err(
                                cause.change_context(TransactionMutationError::ReportConflict {
                                    id: id.clone(),
                                }),
                            ),
                            false,
                        )
                    } else {
                        transaction.set_latest_preview(identity.clone());
                        state.transactions.insert(id.clone(), transaction.clone());
                        (Ok(transaction), true)
                    }
                }
            };
            changes.transactions_changed = transaction_changed;
            return AppliedConsensusCommand::transaction_report(result, changes);
        }
        ConsensusCommand::TouchTransaction {
            id,
            owner,
            activity,
        } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let result = mutate_transaction(state, id, |transaction| {
                transaction.touch(*owner, *activity, outcome_revision)
            });
            changes.transactions_changed = result.is_ok();
            return AppliedConsensusCommand::transaction_report(result, changes);
        }
        ConsensusCommand::StartTransactionCommit {
            id,
            owner,
            activity,
            expected_preview,
            report,
            plan,
        } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let Some(mut transaction) = state.transactions.get(id).cloned() else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::Unknown { id: id.clone() }),
                    changes,
                );
            };
            if let Err(error) = transaction.ensure_owner(*owner) {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            match transaction.expire(activity.last_activity_at(), outcome_revision) {
                Ok(true) => {
                    if let Some(preview) = transaction.latest_preview() {
                        state.transaction_reports.retain_revision(preview);
                    }
                    state.transactions.insert(id.clone(), transaction.clone());
                    changes.transactions_changed = true;
                    return AppliedConsensusCommand::transaction(Ok(transaction), changes);
                }
                Ok(false) => {}
                Err(error) => {
                    return AppliedConsensusCommand::transaction_report(Err(error), changes);
                }
            }
            let current_preview = report.identity();
            let decision = plan.decision();
            if current_preview.transaction_id != *id
                || report.domain() != &transaction.domain
                || current_preview.position.accepted_operations() != transaction.statements.len()
                || decision.preview != *current_preview
                || plan.eligibility().domain() != &transaction.domain
                || !report.is_complete()
                || !report.matches_commit_plan(decision)
            {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::InvalidCommitPlan { id: id.clone() }),
                    changes,
                );
            }
            if decision.steps.len() != plan.reads().len() {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::InvalidCommitPlan { id: id.clone() }),
                    changes,
                );
            }
            let plan_header = TransactionCommitPlanHeader {
                preview: current_preview.clone(),
                step_count: decision.steps.len(),
            };
            // A repeated request joins the commit the first one admitted, whose plan stays. Its own
            // plan of the same preview can still place a new unit on another server: which one is
            // chosen follows the runs and the memory it saw, and the preview names neither.
            if transaction.has_commit_admission(&plan_header) {
                if expected_preview == current_preview
                    && state.transaction_reports.matches_admitted_archive(report)
                {
                    return AppliedConsensusCommand::transaction(Ok(transaction), changes);
                }
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::InvalidCommitPlan { id: id.clone() }),
                    changes,
                );
            }
            // Every step is checked now, from the domain as the steps before it will leave it, so
            // a change of something a later step read cannot fail the commit halfway.
            let current_reads = plan.reads_from(state.domain_planning_inputs(&transaction.domain));
            if let Err(reason) = validate_same_reads(plan.reads(), &current_reads) {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::PlanningInputsChanged {
                        id: id.clone(),
                        reason: reason.to_string(),
                    }),
                    changes,
                );
            }
            if expected_preview != current_preview {
                let mut transaction_reports = state.transaction_reports.clone();
                if let Err(cause) = transaction_reports.insert(report.as_ref().clone()) {
                    return AppliedConsensusCommand::transaction_report(
                        Err(
                            cause.change_context(TransactionMutationError::ReportConflict {
                                id: id.clone(),
                            }),
                        ),
                        changes,
                    );
                }
                transaction.set_latest_preview(current_preview.clone());
                transaction_reports.retain_revision(current_preview);
                state.transaction_reports = transaction_reports;
                state.transactions.insert(id.clone(), transaction);
                changes.transactions_changed = true;
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::PreviewStale {
                        expected: Box::new(expected_preview.clone()),
                        current: Box::new(current_preview.clone()),
                    }),
                    changes,
                );
            }
            let domain_mutation = if transaction.requires_domain_mutation() {
                let admission = DomainMutationAdmission::decide(
                    state.domain_mutations.get(&transaction.domain),
                    transaction.mutation_owner(),
                    domain_mutation_recovery_fence(state),
                );
                let Some(lease) = admission.clone().into_admitted() else {
                    return AppliedConsensusCommand::transaction(
                        Err(TransactionMutationError::DomainMutationConflict {
                            id: transaction.id.clone(),
                            domain: transaction.domain.clone(),
                            owner: admission.lease().owner().clone(),
                        }),
                        changes,
                    );
                };
                Some(lease)
            } else {
                None
            };
            if let Err(error) = transaction.start_commit(
                *owner,
                *activity,
                outcome_revision,
                domain_mutation.clone(),
                plan_header,
            ) {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            let mut transaction_reports = state.transaction_reports.clone();
            let mut transaction_commit_plans = state.transaction_commit_plans.clone();
            if let Err(cause) = transaction_reports
                .insert(report.as_ref().clone())
                .change_context_lazy(|| TransactionMutationError::ReportConflict { id: id.clone() })
                .and_then(|_| {
                    transaction_commit_plans
                        .insert(plan)
                        .change_context_lazy(|| TransactionMutationError::ReportConflict {
                            id: id.clone(),
                        })
                })
            {
                return AppliedConsensusCommand::transaction_report(Err(cause), changes);
            }
            transaction_reports.retain_revision(current_preview);
            state.transaction_reports = transaction_reports;
            state.transaction_commit_plans = transaction_commit_plans;
            if let Some(lease) = domain_mutation {
                state
                    .domain_mutations
                    .insert(transaction.domain.clone(), lease);
            }
            state.transactions.insert(id.clone(), transaction.clone());
            changes.transactions_changed = true;
            return AppliedConsensusCommand::transaction(Ok(transaction), changes);
        }
        ConsensusCommand::FailTransactionCommitAdmission { failure } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let Some(mut transaction) = state.transactions.get(&failure.id).cloned() else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::Unknown {
                        id: failure.id.clone(),
                    }),
                    changes,
                );
            };
            if let Err(error) = transaction.ensure_owner(failure.owner) {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            match transaction.expire(failure.activity.last_activity_at(), outcome_revision) {
                Ok(true) => {
                    if let Some(preview) = transaction.latest_preview() {
                        state.transaction_reports.retain_revision(preview);
                    }
                    state
                        .transactions
                        .insert(failure.id.clone(), transaction.clone());
                    changes.transactions_changed = true;
                    return AppliedConsensusCommand::transaction(Ok(transaction), changes);
                }
                Ok(false) => {}
                Err(error) => {
                    return AppliedConsensusCommand::transaction_report(Err(error), changes);
                }
            }
            let current_preview = failure.report.identity();
            let Some(failing_step) = failure.report.incomplete_failure_step(failure.operation)
            else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::InvalidCommitFailure {
                        id: failure.id.clone(),
                    }),
                    changes,
                );
            };
            if current_preview.transaction_id != failure.id
                || failure.report.domain() != &transaction.domain
                || failure.reads.domain() != &transaction.domain
                || current_preview.position.accepted_operations() != transaction.statement_count
            {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::InvalidCommitFailure {
                        id: failure.id.clone(),
                    }),
                    changes,
                );
            }
            if transaction.matches_commit_admission_failure(
                current_preview,
                failing_step,
                &failure.error,
            ) {
                if state
                    .transaction_reports
                    .matches_admitted_archive(&failure.report)
                {
                    return AppliedConsensusCommand::transaction(Ok(transaction), changes);
                }
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::InvalidCommitFailure {
                        id: failure.id.clone(),
                    }),
                    changes,
                );
            }
            if let Err(reason) = state.validate_domain_reads(&failure.reads) {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::PlanningInputsChanged {
                        id: failure.id.clone(),
                        reason: reason.to_string(),
                    }),
                    changes,
                );
            }
            if failure.expected_preview != *current_preview {
                let mut transaction_reports = state.transaction_reports.clone();
                if let Err(cause) = transaction_reports.insert(failure.report.clone()) {
                    return AppliedConsensusCommand::transaction_report(
                        Err(
                            cause.change_context(TransactionMutationError::ReportConflict {
                                id: failure.id.clone(),
                            }),
                        ),
                        changes,
                    );
                }
                transaction.set_latest_preview(current_preview.clone());
                transaction_reports.retain_revision(current_preview);
                state.transaction_reports = transaction_reports;
                state
                    .transactions
                    .insert(failure.id.clone(), transaction.clone());
                changes.transactions_changed = true;
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::PreviewStale {
                        expected: Box::new(failure.expected_preview.clone()),
                        current: Box::new(current_preview.clone()),
                    }),
                    changes,
                );
            }
            let failure_decision = match transaction.fail_commit_admission(
                failure.owner,
                failure.activity,
                outcome_revision,
                current_preview,
                failing_step,
                &failure.error,
            ) {
                Ok(decision) => decision,
                Err(error) => {
                    return AppliedConsensusCommand::transaction_report(Err(error), changes);
                }
            };
            match failure_decision {
                transaction::TransactionCommitFailureDecision::Existing => {
                    return AppliedConsensusCommand::transaction(Ok(transaction), changes);
                }
                transaction::TransactionCommitFailureDecision::Expired => {
                    if let Some(preview) = transaction.latest_preview() {
                        state.transaction_reports.retain_revision(preview);
                    }
                    state
                        .transactions
                        .insert(failure.id.clone(), transaction.clone());
                    changes.transactions_changed = true;
                    return AppliedConsensusCommand::transaction(Ok(transaction), changes);
                }
                transaction::TransactionCommitFailureDecision::Failed => {}
            }
            let mut transaction_reports = state.transaction_reports.clone();
            if let Err(cause) = transaction_reports
                .insert(failure.report.clone())
                .change_context_lazy(|| TransactionMutationError::ReportConflict {
                    id: failure.id.clone(),
                })
                .and_then(|_| {
                    transaction_reports
                        .fail_execution_step(current_preview, failure.operation, &failure.error)
                        .change_context_lazy(|| TransactionMutationError::ReportConflict {
                            id: failure.id.clone(),
                        })
                })
            {
                return AppliedConsensusCommand::transaction_report(Err(cause), changes);
            }
            transaction_reports.retain_revision(current_preview);
            state.transaction_reports = transaction_reports;
            state
                .transactions
                .insert(failure.id.clone(), transaction.clone());
            changes.transactions_changed = true;
            return AppliedConsensusCommand::transaction(Ok(transaction), changes);
        }
        ConsensusCommand::AdvanceTransactionCommit {
            id,
            expected_next_statement,
            next_statement,
            at,
            result,
            effect,
            completion,
            tenure,
        } => {
            let mut transaction = match state.transactions.get(id).cloned() {
                Some(transaction) => transaction,
                None => {
                    return AppliedConsensusCommand::transaction(
                        Err(TransactionMutationError::Unknown { id: id.clone() }),
                        changes,
                    );
                }
            };
            if let Err(error) = validate_transaction_domain_mutation(state, &transaction) {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            let effect_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let mut requested_application = TransactionApplyingStep {
                effect_revision,
                next_statement: *next_statement,
                result: result.as_ref().clone(),
                effect: effect.as_deref().cloned(),
                preceding: None,
                completion: completion.clone(),
            };
            if let TransactionState::Committing(progress) = &transaction.state
                && let Some(current) = &progress.applying
                && current.next_statement == requested_application.next_statement
                && current.result == requested_application.result
                && current.effect == requested_application.effect
                && current.completion == requested_application.completion
            {
                return AppliedConsensusCommand::transaction(Ok(transaction), changes);
            }
            if let Some(reason) = ended_planned_move_tenure(tenure.as_ref(), context) {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::StepConflict {
                        id: id.clone(),
                        reason,
                    }),
                    changes,
                );
            }
            let plan_step_index = match &transaction.state {
                TransactionState::Committing(progress) => progress.results.len(),
                TransactionState::Open(_) | TransactionState::Finished(_) => {
                    return AppliedConsensusCommand::transaction(
                        Err(TransactionMutationError::NotCommitting {
                            id: id.clone(),
                            state: transaction.state.as_str().to_string(),
                        }),
                        changes,
                    );
                }
            };
            let admitted_step =
                match state.transaction_commit_plans.step(id, plan_step_index) {
                    Ok(step) => step,
                    Err(cause) => {
                        return AppliedConsensusCommand::transaction_report(
                            Err(cause.change_context(
                                TransactionMutationError::InvalidCommitPlan { id: id.clone() },
                            )),
                            changes,
                        );
                    }
                };
            let admitted_impact = &admitted_step.decision.impact;
            if admitted_impact.operations() != result.impact.operations()
                || admitted_impact.planned() != result.impact.planned()
                || admitted_impact.memory() != result.impact.memory()
                || !admitted_step.matches_effect(result.result.success, effect.as_deref())
            {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::InvalidStepResult { id: id.clone() }),
                    changes,
                );
            }
            if let Some(effect) = effect {
                if let Err(error) = validate_transaction_step_effect(
                    state,
                    state.transactions.get(id).verified(
                        "the branch above resolved this transaction id in the same replicated \
                         state",
                    ),
                    *expected_next_statement,
                    *next_statement,
                    result,
                    effect,
                    completion.as_ref(),
                ) {
                    return AppliedConsensusCommand::transaction_report(Err(error), changes);
                }
            } else if let Err(error) = validate_transaction_step_without_effect(
                state.transactions.get(id).verified(
                    "the branch above resolved this transaction id in the same replicated state",
                ),
                *expected_next_statement,
                *next_statement,
                result,
                completion.as_ref(),
            ) {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            let changed_schedule = match effect.as_deref() {
                Some(TransactionStepEffect::ChangeDomainSchedule { change }) => {
                    let scheduled = state.schedule.scheduled(change.domain());
                    let preceding = DomainWrites::between(None, scheduled.as_ref());
                    requested_application.preceding = Some(Box::new(preceding));
                    match state.changed_schedule(change) {
                        Ok(schedule) => Some(schedule),
                        Err(refusal) => {
                            return AppliedConsensusCommand::transaction(
                                Err(TransactionMutationError::StepConflict {
                                    id: id.clone(),
                                    reason: refusal.to_string(),
                                }),
                                changes,
                            );
                        }
                    }
                }
                Some(
                    TransactionStepEffect::CreateResourceCatalog { .. }
                    | TransactionStepEffect::EditResourceLabels { .. }
                    | TransactionStepEffect::ResetWasmState { .. },
                )
                | None => None,
            };
            if let Err(error) =
                transaction.begin_application(*expected_next_statement, *at, requested_application)
            {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            let Some(preview) = transaction.latest_preview().cloned() else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::ReportMismatch { id: id.clone() }),
                    changes,
                );
            };
            if let Err(cause) = state
                .transaction_reports
                .replace_execution_step(&preview, result.impact.clone())
            {
                return AppliedConsensusCommand::transaction_report(
                    Err(
                        cause.change_context(TransactionMutationError::ReportConflict {
                            id: id.clone(),
                        }),
                    ),
                    changes,
                );
            }
            if let Some(schedule) = changed_schedule {
                state.schedule = schedule;
                changes.schedule_changed = true;
            }
            if let Some(effect) = effect {
                apply_transaction_step_effect(state, &transaction.domain, effect, &mut changes);
            }
            state.transactions.insert(id.clone(), transaction.clone());
            changes.transactions_changed = true;
            return AppliedConsensusCommand::transaction(Ok(transaction), changes);
        }
        ConsensusCommand::CompleteTransactionApplication {
            id,
            expected_next_statement,
            at,
            actual,
            outcome,
        } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let Some(mut transaction) = state.transactions.get(id).cloned() else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::Unknown { id: id.clone() }),
                    changes,
                );
            };
            if let Err(error) = validate_transaction_domain_mutation(state, &transaction) {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            let restored_schedule = match outcome {
                TransactionApplicationOutcome::RolledBack { reads, .. } => {
                    match transaction_schedule_rollback(state, &transaction, reads) {
                        Ok(schedule) => Some(schedule),
                        Err(error) => {
                            return AppliedConsensusCommand::transaction_report(
                                Err(error),
                                changes,
                            );
                        }
                    }
                }
                TransactionApplicationOutcome::Applied
                | TransactionApplicationOutcome::Failed { .. } => None,
            };
            let domain_mutation = transaction.domain_mutation().cloned();
            if let Err(error) = transaction.complete_application(
                *expected_next_statement,
                *at,
                outcome_revision,
                actual.as_ref().clone(),
                outcome.error().map(ToOwned::to_owned),
            ) {
                return AppliedConsensusCommand::transaction_report(Err(error), changes);
            }
            let Some(preview) = transaction.latest_preview().cloned() else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::ReportMismatch { id: id.clone() }),
                    changes,
                );
            };
            let completed_impact = transaction
                .commit_results()
                .last()
                .map(|result| result.impact.clone())
                .verified("application completion appends the applying step to commit results");
            if let Err(cause) = state
                .transaction_reports
                .replace_execution_step(&preview, completed_impact)
            {
                return AppliedConsensusCommand::transaction_report(
                    Err(
                        cause.change_context(TransactionMutationError::ReportConflict {
                            id: id.clone(),
                        }),
                    ),
                    changes,
                );
            }
            if let Some(schedule) = restored_schedule {
                state.schedule = schedule;
                changes.schedule_changed = true;
            }
            if matches!(transaction.state, TransactionState::Finished(_))
                && let Some(lease) = domain_mutation
                && lease.owner().is_transaction()
            {
                release_domain_mutation(state, &transaction.domain, &lease).verified(
                    "the transaction mutation lease was validated against this same state",
                );
            }
            if matches!(transaction.state, TransactionState::Finished(_)) {
                state.transaction_reports.retain_revision(&preview);
            }
            state.transactions.insert(id.clone(), transaction.clone());
            changes.transactions_changed = true;
            return AppliedConsensusCommand::transaction(Ok(transaction), changes);
        }
        ConsensusCommand::FinishEmptyTransactionCommit { id, at } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let result = mutate_transaction(state, id, |transaction| {
                transaction.finish_empty_commit(*at, outcome_revision)
            });
            if let Ok(transaction) = &result
                && let Some(preview) = transaction.latest_preview()
            {
                state.transaction_reports.retain_revision(preview);
            }
            changes.transactions_changed = result.is_ok();
            return AppliedConsensusCommand::transaction_report(result, changes);
        }
        ConsensusCommand::RevertTransaction {
            id,
            owner,
            activity,
        } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let result = mutate_transaction(state, id, |transaction| {
                transaction.revert(*owner, *activity, outcome_revision)
            });
            if let Ok(transaction) = &result
                && let Some(preview) = transaction.latest_preview()
            {
                state.transaction_reports.retain_revision(preview);
            }
            changes.transactions_changed = result.is_ok();
            return AppliedConsensusCommand::transaction_report(result, changes);
        }
        ConsensusCommand::ExpireTransaction { id, at } => {
            let outcome_revision = match &state.last_applied_log_id {
                Some(log_id) => log_id.index,
                None => 0,
            };
            let Some(mut transaction) = state.transactions.get(id).cloned() else {
                return AppliedConsensusCommand::transaction(
                    Err(TransactionMutationError::Unknown { id: id.clone() }),
                    changes,
                );
            };
            match transaction.expire(*at, outcome_revision) {
                Ok(expired) => {
                    if expired {
                        if let Some(preview) = transaction.latest_preview() {
                            state.transaction_reports.retain_revision(preview);
                        }
                        state.transactions.insert(id.clone(), transaction.clone());
                        changes.transactions_changed = true;
                    }
                    return AppliedConsensusCommand::transaction(Ok(transaction), changes);
                }
                Err(error) => {
                    return AppliedConsensusCommand::transaction_report(Err(error), changes);
                }
            }
        }
        ConsensusCommand::RemoveFinishedTransactions { finished_before } => {
            let removed_ids = state.finished_transaction_removals(*finished_before);
            for id in &removed_ids {
                state.transactions.remove(id);
                state.transaction_commit_plans.remove(id);
            }
            state.transaction_reports.remove_transactions(&removed_ids);
            changes.transactions_changed = !removed_ids.is_empty();
        }
    }
    AppliedConsensusCommand::applied(changes)
}

fn mutate_transaction(
    state: &mut StateMachineData,
    id: &str,
    mutation: impl FnOnce(
        &mut ReplicatedTransaction,
    ) -> error_stack::Result<(), TransactionMutationError>,
) -> error_stack::Result<ReplicatedTransaction, TransactionMutationError> {
    let mutated = state.transactions.update(id, |transaction| {
        mutation(transaction).map(|()| transaction.clone())
    });
    let Some(mutated) = mutated else {
        return Err(Report::new(TransactionMutationError::Unknown {
            id: id.to_string(),
        }));
    };
    mutated
}

fn validate_transaction_domain_mutation(
    state: &StateMachineData,
    transaction: &ReplicatedTransaction,
) -> error_stack::Result<(), TransactionMutationError> {
    let Some(lease) = transaction.domain_mutation() else {
        if transaction.requires_domain_mutation() {
            return Err(Report::new(
                TransactionMutationError::DomainMutationFenceLost {
                    id: transaction.id.clone(),
                    domain: transaction.domain.clone(),
                },
            ));
        }
        return Ok(());
    };
    if state.domain_mutations.get(&transaction.domain) == Some(lease) {
        return Ok(());
    }
    Err(Report::new(
        TransactionMutationError::DomainMutationFenceLost {
            id: transaction.id.clone(),
            domain: transaction.domain.clone(),
        },
    ))
}

fn validate_transaction_step_contract<'a>(
    transaction: &'a ReplicatedTransaction,
    first_statement: usize,
    next_statement: usize,
    result: &TransactionStepResult,
    completion: Option<&TransactionOutcome>,
) -> error_stack::Result<&'a [TransactionStatement], TransactionMutationError> {
    let statements = transaction
        .statements
        .get(first_statement..next_statement)
        .ok_or_else(|| {
            Report::new(TransactionMutationError::EffectMismatch {
                id: transaction.id.clone(),
            })
        })?;
    let success = result.result.success;
    let completion_matches = match completion {
        None => success && next_statement < transaction.statements.len(),
        Some(TransactionOutcome::Committed) => {
            success && next_statement == transaction.statements.len()
        }
        Some(TransactionOutcome::Failed {
            failing_step,
            error,
        })
        | Some(TransactionOutcome::PlanningInputsChanged {
            failing_step,
            error,
        }) => !success && *failing_step == first_statement && error == &result.result.message,
        Some(TransactionOutcome::Reverted | TransactionOutcome::Expired) => false,
    };
    if statements.is_empty() || !completion_matches {
        return Err(Report::new(TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        }));
    }
    Ok(statements)
}

fn validate_transaction_step_without_effect(
    transaction: &ReplicatedTransaction,
    first_statement: usize,
    next_statement: usize,
    result: &TransactionStepResult,
    completion: Option<&TransactionOutcome>,
) -> error_stack::Result<(), TransactionMutationError> {
    let statements = validate_transaction_step_contract(
        transaction,
        first_statement,
        next_statement,
        result,
        completion,
    )?;
    if !result.result.success
        || statements
            .iter()
            .all(|statement| statement.statement.is_model_mutation())
    {
        return Ok(());
    }
    if statements.len() != 1 {
        return Err(Report::new(TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        }));
    }
    let statement = &statements[0];
    let valid_no_effect = match &statement.statement {
        Statement::CreateResource(create) => create.if_not_exists && result.result.already_existed,
        _ => false,
    };
    if valid_no_effect {
        Ok(())
    } else {
        Err(Report::new(TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        }))
    }
}

fn validate_transaction_step_effect(
    state: &StateMachineData,
    transaction: &ReplicatedTransaction,
    first_statement: usize,
    next_statement: usize,
    result: &TransactionStepResult,
    effect: &TransactionStepEffect,
    completion: Option<&TransactionOutcome>,
) -> error_stack::Result<(), TransactionMutationError> {
    let statements = validate_transaction_step_contract(
        transaction,
        first_statement,
        next_statement,
        result,
        completion,
    )?;
    if !result.result.success {
        return Err(Report::new(TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        }));
    }
    let effect_matches = transaction.domain == *effect.reads().domain()
        && match effect {
            TransactionStepEffect::ChangeDomainSchedule { .. } => statements
                .iter()
                .all(|statement| statement.statement.is_model_mutation()),
            TransactionStepEffect::CreateResourceCatalog {
                identifier, labels, ..
            } => {
                statements.len() == 1
                    && matches!(
                        &statements[0].statement,
                        Statement::CreateResource(create)
                            if &create.identifier == identifier && &create.labels == labels
                    )
                    && state.validate_label_set(labels).is_ok()
            }
            TransactionStepEffect::EditResourceLabels {
                reads,
                identifier,
                labels,
            } => {
                statements.len() == 1
                    && entity_labels::matches_resource_edit(
                        &statements[0].statement,
                        reads,
                        identifier,
                        labels,
                    )
            }
            TransactionStepEffect::ResetWasmState { reset, request, .. } => {
                statements.len() == 1
                    && statements[0].request_reference == *request
                    && matches!(
                        &statements[0].statement,
                        Statement::ResetWasmState(statement) if statement == reset.as_ref()
                    )
            }
        };
    if !effect_matches {
        return Err(Report::new(TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        }));
    }

    match state.validate_domain_reads(effect.reads()) {
        Err(reason) => Err(Report::new(TransactionMutationError::StepConflict {
            id: transaction.id.clone(),
            reason: reason.to_string(),
        })),
        Ok(()) => Ok(()),
    }
}

/// The schedule once the one a failed model step found is put back.
///
/// Only a step that changed the domain's schedule can roll back, and only while `reads`, captured
/// after that step, still describe the domain. What is put back comes from the record applying the
/// step left, so a rollback cannot install anything but the schedule the step found.
fn transaction_schedule_rollback(
    state: &StateMachineData,
    transaction: &ReplicatedTransaction,
    reads: &DomainReads,
) -> Result<ScheduleRecords, Report<TransactionMutationError>> {
    let TransactionState::Committing(progress) = &transaction.state else {
        return Err(Report::new(TransactionMutationError::NotCommitting {
            id: transaction.id.clone(),
            state: transaction.state.as_str().to_string(),
        }));
    };
    let Some(applying) = progress.applying.as_ref() else {
        return Err(Report::new(
            TransactionMutationError::NoApplicationInProgress {
                id: transaction.id.clone(),
                statement: progress.next_statement,
            },
        ));
    };
    let Some(preceding) = &applying.preceding else {
        return Err(Report::new(TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        }));
    };
    let domain = &transaction.domain;
    if reads.domain() != domain {
        return Err(Report::new(TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        }));
    }
    let rollback = state.domain_planning_inputs(domain).rollback(preceding);
    if let Err(reason) = validate_same_reads(
        std::slice::from_ref(reads),
        std::slice::from_ref(&rollback.reads),
    ) {
        return Err(Report::new(TransactionMutationError::StepConflict {
            id: transaction.id.clone(),
            reason: reason.to_string(),
        }));
    }
    let raft_revision = match &state.last_applied_log_id {
        Some(log_id) => log_id.index,
        None => 0,
    };
    state
        .schedule
        .after(domain, &rollback.writes, raft_revision)
        .change_context_lazy(|| TransactionMutationError::EffectMismatch {
            id: transaction.id.clone(),
        })
}

/// Applies a committed step's effect.
fn apply_transaction_step_effect(
    state: &mut StateMachineData,
    domain: &DomainName,
    effect: &TransactionStepEffect,
    changes: &mut StateMachineChanges,
) {
    match effect {
        TransactionStepEffect::CreateResourceCatalog {
            identifier, labels, ..
        } => {
            state.resources.ensure_catalog(domain, identifier, labels);
            changes.resources_changed = true;
        }
        TransactionStepEffect::EditResourceLabels {
            identifier, labels, ..
        } => {
            let key = nervix_models::ResourceCatalogKey::new(domain, identifier);
            let entry = state.resources.catalog.get_mut(&key).verified(
                "the validated transaction step edits a resource in its committed planning inputs",
            );
            entry.labels.clone_from(labels);
        }
        // The step's own command staged the changed schedule beside its other checks, and the reset
        // is published once the step is applying.
        TransactionStepEffect::ChangeDomainSchedule { .. }
        | TransactionStepEffect::ResetWasmState { .. } => {}
    }
}

/// The raft state a node last reported, compared as a whole so a repeated metrics update that
/// changes nothing is not logged again.
#[derive(PartialEq, Eq)]
struct RaftTransition {
    state: String,
    term: u64,
    leader: Option<ClusterNodeName>,
}

/// The record stored at `key` of `keyspace`, part of `store`. A read that fails reports a genuine
/// failure through `failures`; an absent key is an ordinary `None`.
fn read_key<T: durable_batch::StorageDecode>(
    keyspace: &Keyspace,
    failures: &nervix_models::LocalDatabaseFailures,
    store: nervix_models::LocalDatabaseStore,
    key: &[u8],
) -> io::Result<Option<T>> {
    let Some(bytes) = keyspace
        .get(key)
        .stop_on_failure(failures, store, nervix_models::LocalDatabaseOperation::Read)
        .map_err(io_error)?
    else {
        return Ok(None);
    };
    storage_decode(bytes.as_ref()).map(Some)
}

#[cfg(test)]
fn assert_count_command_archives(count: usize) {
    use archive_count_tests::assert_round_trip;

    let id = "count-transaction".to_string();
    let domain = DomainName::parse("tenant").assured("the literal follows the name rule");
    let owner = UserAccountId::FIRST;
    let at = nervix_models::Timestamp::from_unix_nanos(1);
    let activity = TransactionActivity::from_timeout(at, std::time::Duration::from_secs(60));
    let transaction = ReplicatedTransaction::open(id.clone(), domain, owner, activity);
    assert_round_trip(&ConsensusCommand::OpenTransaction {
        transaction: Box::new(transaction),
        max_open_transactions: count,
    });
    let result = TransactionStepResult {
        published_drop: None,
        impact: transaction::test_commit_plan(&id, 1).steps.remove(0).impact,
        result: TransactionCommandResult {
            success: true,
            message: "applied".to_string(),
            diagnostics: Vec::new(),
            already_existed: false,
            admission: None,
        },
    };
    for (expected_next_statement, next_statement) in [(count, 0), (0, count)] {
        assert_round_trip(&ConsensusCommand::AdvanceTransactionCommit {
            tenure: None,
            id: id.clone(),
            expected_next_statement,
            next_statement,
            at,
            result: Box::new(result.clone()),
            effect: None,
            completion: None,
        });
    }
    assert_round_trip(&ConsensusCommand::CompleteTransactionApplication {
        id,
        expected_next_statement: count,
        at,
        actual: Box::new(nervix_models::ActualExecutionStepImpact::applying()),
        outcome: TransactionApplicationOutcome::Applied,
    });
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        ops::RangeInclusive,
        time::Duration,
    };

    use error_stack::Report;
    use fjall::Database;
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        AdmissionVerdict, ClusterNodeIdentity, ClusterNodeIncarnation, ConsensusFloors,
        DomainClockAuthority, DomainClockState, DomainConfig, DomainName, DomainPace,
        DomainStartPoint, DomainState, DomainStatus, DomainTimeRate, DomainWrites, EntityLabels,
        NodeEndpoint, NodePrerequisites, PrerequisiteMismatch, PrerequisiteTimings,
        RaftLogDurability, ResourceId, ResourceName, ResourceNodeState, ResourceNodeStatus,
        ResourceReplicaKey, ResourceUploadIdentity, ResourceUploadKey, ResourceUploadState,
        ResourceVersion, ResourceVersionCounter, ResourceVersionStatus, ScheduledDomain, Statement,
        Timestamp, TimingPrerequisite, TransactionPosition, TrustRootFingerprint, UserAccountId,
        WireContractFingerprint,
    };
    use nervix_primitives::sync::{Arc, atomic::AtomicU64};
    use openraft::{
        entry::RaftEntry,
        storage::{RaftLogReader, RaftLogStorage, RaftLogStorageExt, RaftStateMachine},
        type_config::alias::{CommittedLeaderIdOf, EntryOf, LeaderIdOf},
        vote::{RaftLeaderId as _, RaftLeaderIdExt},
    };
    use tempfile::tempdir;

    use super::{
        AdmissionRefusal, AdmissionRefusalReason, AppliedConsensusCommand, AppliedEntryContext,
        AutomaticScheduleFence, ClusterSchedule, CommandExecution, CommandExecutionAdmissionPolicy,
        CommandExecutionDisposition, CommandExecutionEffect, CommandExecutionRequestConflict,
        CommandExecutionResult, CommandExecutionState, ConsensusCommand, ConsensusConflict,
        ConsensusResponse, DomainChange, DomainReadConflict, FjallLogReader, FjallStore,
        GossipNode, GossipState, IncomingSnapshotTransfer, IncompatibleVoter, LeaderTenure,
        MembershipMutation, MembershipSnapshot, NewcomerRefusal, ProtocolOriginError, RefusedRuns,
        ResourceRecords, SnapshotChunkPart, SnapshotMeta, SnapshotTransferError,
        SnapshotTransferIds, StateMachineChanges, StateMachineData, StoredMembership,
        TransactionApplicationOutcome, TransactionCommandResult, TransactionCommitAdmissionFailure,
        TransactionMutationError, TransactionOutcome, TransactionStatement,
        TransactionStatementRequest, TransactionStepEffect, TransactionStepResult, TypeConfig,
        UserRecord, apply_consensus_command, apply_consensus_command_at, io_error, storage_decode,
        validate_protocol_origin,
    };
    use crate::{
        ClusterNodeName, ConsensusError, LeadershipObservation, LogIdOf, ReplicatedTransaction,
        TransactionActivity, TransactionQueueLimits, TransactionState, UserName, VoteOf,
    };

    fn domain(raw: &str) -> DomainName {
        DomainName::try_from(raw).expect("valid domain")
    }

    #[nervix_primitives::test]
    async fn topology_wakes_only_after_leadership_is_visible_to_observers() {
        use futures_util::FutureExt as _;
        use openraft::{
            metrics::{RaftMetrics, RaftServerMetrics},
            type_config::{TypeConfigExt as _, async_runtime::watch::WatchSender as _},
        };

        let node = ClusterNodeName::parse("node-1").expect("valid node");
        let initial = RaftMetrics::<TypeConfig>::new_initial(node.clone());
        let server = RaftServerMetrics {
            id: node.clone(),
            vote: initial.vote.clone(),
            state: initial.state,
            current_leader: None,
            membership_config: initial.membership_config.clone(),
            committed_membership_config: initial.committed_membership_config.clone(),
        };
        let (server_tx, state) = TypeConfig::watch_channel(server);
        let (metrics_tx, metrics) = TypeConfig::watch_channel(initial);
        let mut topology = super::RaftTopologyWatcher::observing(state, metrics);

        server_tx.send_if_modified(|state| {
            state.vote = super::Vote::new_committed(1, node.clone());
            state.current_leader = Some(node.clone());
            true
        });
        assert!(topology.leader_tenure().is_none());
        assert!(topology.changed().now_or_never().is_none());
        metrics_tx.send_if_modified(|metrics| {
            metrics.vote = super::Vote::new_committed(1, node.clone());
            metrics.current_term = 1;
            metrics.current_leader = Some(node.clone());
            true
        });
        assert_eq!(topology.changed().now_or_never(), Some(true));
        let tenure = topology
            .leader_tenure()
            .expect("the election was published");
        assert_eq!(tenure.leader_id(), &node);
        assert_eq!(tenure.term(), 1);

        metrics_tx.send_if_modified(|metrics| {
            metrics.last_log_index = Some(12);
            true
        });
        assert!(topology.changed().now_or_never().is_none());
    }

    fn captured_inputs(state: &StateMachineData, raw: &str) -> Box<super::DomainPlanningInputs> {
        Box::new(state.domain_planning_inputs(&domain(raw)))
    }

    /// The change that leaves the domain `raw` scheduled as `after`, planned from `state`.
    fn schedule_change(
        state: &StateMachineData,
        raw: &str,
        after: Option<&ScheduledDomain>,
    ) -> Box<DomainChange> {
        Box::new(captured_inputs(state, raw).placement_change(after))
    }

    fn transaction_activity(at: i64) -> TransactionActivity {
        TransactionActivity::from_timeout(Timestamp::from_unix_nanos(at), Duration::from_nanos(10))
    }

    fn command_reference(index: u64) -> nervix_models::CommandExecutionReference {
        nervix_models::CommandExecutionReference::parse(format!(
            "018bcfe5-6800-7000-8000-{index:012x}"
        ))
        .assured("the test command reference is a UUIDv7 value")
    }

    fn command_policy(capacity: usize) -> CommandExecutionAdmissionPolicy {
        CommandExecutionAdmissionPolicy::at(
            Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
            Duration::from_secs(60),
            capacity,
        )
    }

    #[test]
    fn every_client_of_a_node_draws_a_distinct_snapshot_transfer_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        let node = Arc::new(SnapshotTransferIds::new());
        let replication_client = node.clone();
        let snapshot_client = node.clone();

        let identities = [
            replication_client.allocate()?,
            snapshot_client.allocate()?,
            replication_client.allocate()?,
        ];
        assert_eq!(identities, [1, 2, 3]);

        let other_node = SnapshotTransferIds::new();
        assert_eq!(
            other_node.allocate()?,
            1,
            "a receiver compares identities from one peer only, so each node counts its own"
        );
        assert_eq!(node.allocate()?, 4);
        Ok(())
    }

    #[test]
    fn a_staged_transfer_refuses_the_chunks_of_the_transfer_it_superseded()
    -> Result<(), Box<dyn std::error::Error>> {
        let sender = ClusterNodeName::parse("node-1")?;
        let meta = SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
        };
        let mut staged = IncomingSnapshotTransfer::new(2, 7, VoteOf::new(1, sender), meta, 1, 4);
        let chunk = |bytes: &[u8]| SnapshotChunkPart {
            section_index: 0,
            section_bytes: 4,
            offset: 0,
            bytes: bytes.to_vec(),
        };

        let Err(late) = staged.append_chunk(1, chunk(b"late"), 4, 64) else {
            panic!("a chunk of the superseded transfer must not be staged");
        };
        assert!(matches!(
            late.current_context(),
            SnapshotTransferError::Superseded {
                expected: 2,
                actual: 1
            }
        ));

        let section = staged
            .append_chunk(2, chunk(b"next"), 4, 64)?
            .assured("the chunk completes the transfer's only section");
        assert_eq!(section.bytes, b"next");
        Ok(())
    }

    #[test]
    fn a_node_refuses_a_transfer_once_its_identities_are_exhausted()
    -> Result<(), Box<dyn std::error::Error>> {
        let ids = SnapshotTransferIds {
            next: AtomicU64::new(u64::MAX - 1),
        };
        assert_eq!(ids.allocate()?, u64::MAX - 1);

        for _ in 0..2 {
            let error = ids
                .allocate()
                .expect_err("an exhausted identity space must not repeat an identity");
            assert_eq!(error.to_string(), "snapshot transfer id space is exhausted");
        }
        Ok(())
    }

    #[test]
    fn raft_request_origin_must_match_the_authenticated_peer()
    -> Result<(), Box<dyn std::error::Error>> {
        let authenticated = ClusterNodeName::parse("node-1")?;
        let declared = ClusterNodeName::parse("node-2")?;
        validate_protocol_origin(&authenticated, &authenticated, "replication")?;

        let error = validate_protocol_origin(&authenticated, &declared, "replication")
            .expect_err("a peer must not submit Raft work for another node");
        assert!(matches!(
            error.current_context(),
            ProtocolOriginError::Mismatch {
                operation: "replication",
                authenticated: actual_authenticated,
                declared: actual_declared,
            } if actual_authenticated == &authenticated && actual_declared == &declared
        ));
        Ok(())
    }

    #[test]
    fn a_forwarded_proposal_reports_what_its_node_observed_about_leadership()
    -> Result<(), Box<dyn std::error::Error>> {
        let local = ClusterNodeName::parse("node-1")?;
        let other = ClusterNodeName::parse("node-2")?;
        let led = LeaderTenure {
            leader_id: local.clone(),
            term: 4,
        };
        let succeeded = LeaderTenure {
            leader_id: other.clone(),
            term: 5,
        };
        let cases = [
            (
                Some(other.clone()),
                Some(&led),
                LeadershipObservation::Leader(other.clone()),
                "this node cannot propose as the leader: node 'node-2' leads",
            ),
            (
                None,
                Some(&led),
                LeadershipObservation::UnconfirmedLease { term: 4 },
                "this node cannot propose as the leader: this node leads term 4 but could not \
                 confirm its lease",
            ),
            (
                None,
                Some(&succeeded),
                LeadershipObservation::NoLeader,
                "this node cannot propose as the leader: no leader is known",
            ),
        ];
        for (named, refused_under, expected, message) in cases {
            let error =
                super::RaftError::APIError(openraft::error::ClientWriteError::ForwardToLeader(
                    openraft::error::ForwardToLeader::<TypeConfig> {
                        leader_id: named,
                        leader_node: None,
                    },
                ));
            let report =
                ConsensusError::raft_write_report(error, &local, Some(&led), refused_under);
            let ConsensusError::LeadershipLost { observed } = report.current_context() else {
                panic!("a forwarded proposal must be a leadership refusal");
            };
            assert_eq!(observed, &expected);
            assert!(report.downcast_ref::<super::RaftError<TypeConfig, openraft::error::ClientWriteError<TypeConfig>>>().is_some());
            assert_eq!(ConsensusError::report_message(&report), message);
        }
        Ok(())
    }

    #[test]
    fn proposal_runtime_failure_retains_raft_source() -> Result<(), Box<dyn std::error::Error>> {
        let local = ClusterNodeName::parse("node-1")?;
        let error = super::RaftError::Fatal(openraft::error::Fatal::<TypeConfig>::Stopped);
        let report = ConsensusError::raft_write_report(error, &local, None, None);
        assert!(matches!(
            report.current_context(),
            ConsensusError::RaftWrite
        ));
        assert!(report.downcast_ref::<super::RaftError<TypeConfig, openraft::error::ClientWriteError<TypeConfig>>>().is_some());
        assert_eq!(
            ConsensusError::report_message(&report),
            "raft write failed: raft stopped"
        );
        Ok(())
    }

    #[test]
    fn storage_report_retains_io_cause_and_client_diagnostic() {
        let report = Report::new(std::io::Error::other("disk unavailable"))
            .change_context(ConsensusError::Storage);
        assert!(report.downcast_ref::<std::io::Error>().is_some());
        assert_eq!(
            ConsensusError::report_message(&report),
            "consensus storage failed: disk unavailable"
        );
    }

    #[test]
    fn consensus_report_message_handles_context_without_a_source_frame() {
        for context in [
            ConsensusError::Storage,
            ConsensusError::RaftStorage,
            ConsensusError::RaftWrite,
        ] {
            let report = Report::new(context);
            assert_eq!(ConsensusError::report_message(&report), report.to_string());
        }
        let other = Report::new(std::io::Error::other("unclassified failure"));
        assert_eq!(ConsensusError::report_message(&other), other.to_string());
    }

    #[test]
    fn snapshot_storage_failure_retains_raft_source_and_storage_classification()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage_error = openraft::StorageError::<TypeConfig>::from_io_error(
            openraft::ErrorSubject::Snapshot(None),
            openraft::ErrorVerb::Write,
            std::io::Error::other("snapshot unavailable"),
        );
        let expected = format!("consensus storage failed: {storage_error}");
        let local = ClusterNodeName::parse("node-1")?;
        let report = ConsensusError::raft_write_report(
            super::RaftError::Fatal(openraft::error::Fatal::StorageError(storage_error)),
            &local,
            None,
            None,
        );
        assert!(matches!(
            report.current_context(),
            ConsensusError::RaftStorage
        ));
        assert!(report.downcast_ref::<super::RaftError<TypeConfig, openraft::error::ClientWriteError<TypeConfig>>>().is_some());
        assert_eq!(ConsensusError::report_message(&report), expected);
        Ok(())
    }

    #[test]
    fn transaction_errors_preserve_consensus_and_mutation_outcomes()
    -> Result<(), Box<dyn std::error::Error>> {
        let leader = ClusterNodeName::parse("node-2")?;
        let consensus = Report::new(ConsensusError::LeadershipLost {
            observed: LeadershipObservation::Leader(leader.clone()),
        })
        .change_context(super::ConsensusTransactionError::Consensus);
        assert!(matches!(
            consensus.downcast_ref::<ConsensusError>(),
            Some(ConsensusError::LeadershipLost {
                observed: LeadershipObservation::Leader(actual),
            }) if actual == &leader
        ));

        let mutation = TransactionMutationError::Unknown {
            id: "tx-1".to_string(),
        };
        let error = Report::new(super::ConsensusTransactionError::Mutation(mutation.clone()));
        assert!(matches!(
            error.current_context(),
            super::ConsensusTransactionError::Mutation(actual) if actual == &mutation
        ));
        Ok(())
    }

    #[test]
    fn proposal_response_preserves_conflict_classification() {
        let conflict = super::Proposer::applied_response(ConsensusResponse::Conflict(
            ConsensusConflict::Reason("schedule changed".to_string()),
        ))
        .expect_err("a rejected state mutation must remain a conflict");
        assert!(matches!(
            conflict.current_context(),
            ConsensusError::Conflict(ConsensusConflict::Reason(reason))
                if reason == "schedule changed"
        ));

        let applied = super::Proposer::applied_response(ConsensusResponse::Applied);
        assert!(applied.is_ok());

        let unexpected = super::Proposer::applied_response(ConsensusResponse::Transaction(
            Box::new(super::TransactionMutationResponse {
                result: Err(TransactionMutationError::Unknown { id: "tx-1".into() }),
            }),
        ))
        .expect_err("a non-transaction proposal cannot accept a transaction response");
        assert!(matches!(
            unexpected.current_context(),
            ConsensusError::UnexpectedResponse
        ));
    }

    /// One discovered node whose endpoints have not been published yet, with the prerequisites
    /// every test node shares.
    fn undiscovered_node(name: &str, incarnation: u64) -> GossipNode {
        GossipNode {
            licensing: None,
            parameters: None,
            node_id: ClusterNodeName::parse(name).assured("the test node name is valid"),
            incarnation: ClusterNodeIncarnation::new(incarnation),
            terminating: false,
            client_url: None,
            console_url: None,
            interconnect_endpoint: None,
            prerequisites: Some(test_prerequisites(Duration::from_millis(250))),
        }
    }

    /// The prerequisites a test node publishes, with `heartbeat` as its Raft heartbeat.
    fn test_prerequisites(heartbeat: Duration) -> NodePrerequisites {
        NodePrerequisites {
            cluster_identity: "cluster".to_string(),
            trust_root: TrustRootFingerprint::from_digest([1; 32]),
            wire_contract: WireContractFingerprint::from_digest([2; 32]),
            consensus_floors: ConsensusFloors {
                largest_command_bytes: 1 << 20,
                largest_management_event_bytes: 64 << 10,
            },
            durability: RaftLogDurability::FsyncEveryAppend,
            timings: PrerequisiteTimings {
                raft_heartbeat_interval: heartbeat,
                gossip_interval: Duration::from_millis(500),
                clock_skew_tolerance: Duration::from_millis(500),
            },
        }
    }

    fn node_endpoint(advertised: &str) -> NodeEndpoint {
        advertised
            .parse()
            .assured("the test endpoint is a host and port")
    }

    #[test]
    fn dead_gossip_nodes_are_not_membership_admission_candidates() {
        let state = GossipState {
            live_nodes: vec![
                undiscovered_node("node-2", 2),
                undiscovered_node("node-3", 3),
            ],
            dead_node_ids: [ClusterNodeName::parse("node-3").expect("valid node name")]
                .into_iter()
                .collect(),
            dead_node_identities: BTreeSet::new(),
        };

        assert_eq!(
            state
                .admission_candidates()
                .map(|node| node.node_id.as_str())
                .collect::<Vec<_>>(),
            vec!["node-2"]
        );
    }

    #[test]
    fn explicit_removal_identifies_a_dead_process_after_it_leaves_live_gossip() {
        let stopped = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let newest_dead = node_identity("node-2", 3);
        let mut state = GossipState {
            live_nodes: vec![undiscovered_node("node-1", 1)],
            dead_node_ids: BTreeSet::from([stopped.clone()]),
            dead_node_identities: BTreeSet::from([node_identity("node-2", 2), newest_dead.clone()]),
        };

        assert_eq!(state.latest_observed_identity(&stopped), Some(newest_dead));
        assert!(!state.live_node_ids().contains(&stopped));

        state.live_nodes.push(undiscovered_node("node-2", 4));
        assert_eq!(
            state.latest_observed_identity(&stopped),
            Some(node_identity("node-2", 4))
        );
    }

    #[test]
    fn live_identities_require_the_newest_nondead_node_incarnation() {
        let state = GossipState {
            live_nodes: vec![
                undiscovered_node("node-1", 10),
                undiscovered_node("node-1", 11),
                undiscovered_node("node-2", 20),
            ],
            dead_node_ids: BTreeSet::from([
                ClusterNodeName::parse("node-2").expect("valid node name")
            ]),
            dead_node_identities: BTreeSet::new(),
        };

        assert_eq!(
            state.live_identities(),
            BTreeSet::from([node_identity("node-1", 11)])
        );
    }

    #[test]
    fn staying_nodes_exclude_only_the_newest_terminating_incarnation() {
        let gossip_node = |name: &str, incarnation, terminating| GossipNode {
            terminating,
            ..undiscovered_node(name, incarnation)
        };
        let mut state = GossipState {
            live_nodes: vec![
                gossip_node("node-1", 10, false),
                gossip_node("node-1", 11, true),
                gossip_node("node-2", 20, false),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };

        assert_eq!(
            state.live_node_ids(),
            BTreeSet::from([
                ClusterNodeName::parse("node-1").assured("the test node name is valid"),
                ClusterNodeName::parse("node-2").assured("the test node name is valid"),
            ])
        );
        assert_eq!(
            state.staying_node_ids(),
            BTreeSet::from([
                ClusterNodeName::parse("node-2").assured("the test node name is valid")
            ])
        );

        state.live_nodes.push(gossip_node("node-1", 12, false));

        assert_eq!(
            state.staying_node_ids(),
            BTreeSet::from([
                ClusterNodeName::parse("node-1").assured("the test node name is valid"),
                ClusterNodeName::parse("node-2").assured("the test node name is valid"),
            ])
        );
    }

    #[test]
    fn observed_learner_retries_catch_up_before_promotion() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let joining = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![GossipNode {
                interconnect_endpoint: Some(node_endpoint("node-2.test:7443")),
                ..undiscovered_node("node-2", 2)
            }],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([
                (first.clone(), "node-1.test:7443".to_string()),
                (joining.clone(), "node-2.test:7443".to_string()),
            ]),
        );
        let admission_fences = BTreeMap::new();

        assert_eq!(
            membership
                .automatic_mutations(
                    &gossip,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: node_endpoint("node-2.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, joining]),
                },
            ]
        );
    }

    #[test]
    fn an_unavailable_interconnect_endpoint_is_never_an_admission_candidate() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![undiscovered_node("node-2", 2)],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([(first, "node-1.test:7443".to_string())]),
        );
        let admission_fences = BTreeMap::new();

        assert!(
            membership
                .automatic_mutations(
                    &gossip,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations
                .is_empty()
        );
    }

    #[test]
    fn an_unavailable_client_or_console_url_does_not_withhold_admission() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let joining = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![GossipNode {
                interconnect_endpoint: Some(node_endpoint("node-2.test:7443")),
                ..undiscovered_node("node-2", 2)
            }],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = voters(&["node-1"]);
        let admission_fences = BTreeMap::new();

        assert_eq!(
            membership
                .automatic_mutations(
                    &gossip,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: node_endpoint("node-2.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, joining]),
                },
            ]
        );
    }

    #[test]
    fn changed_learner_address_is_updated_before_promotion() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let joining = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let current_address = "node-2.test:7443".to_string();
        let replacement_endpoint = node_endpoint("node-2.test:8443");
        let gossip = GossipState {
            live_nodes: vec![GossipNode {
                interconnect_endpoint: Some(replacement_endpoint.clone()),
                ..undiscovered_node("node-2", 3)
            }],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([
                (first.clone(), "node-1.test:7443".to_string()),
                (joining.clone(), current_address),
            ]),
        );
        let admission_fences = BTreeMap::new();

        assert_eq!(
            membership
                .automatic_mutations(
                    &gossip,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations,
            vec![
                MembershipMutation::UpdateAddress {
                    node_id: joining.clone(),
                    endpoint: replacement_endpoint.clone(),
                },
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: replacement_endpoint,
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, joining]),
                },
            ]
        );
    }

    #[test]
    fn a_restarted_voter_updates_its_address_once() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let restarted = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let endpoint = node_endpoint("node-2.test:8443");
        let gossip = GossipState {
            live_nodes: vec![GossipNode {
                interconnect_endpoint: Some(endpoint.clone()),
                ..undiscovered_node("node-2", 3)
            }],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let mut membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone(), restarted.clone()]),
            BTreeMap::from([
                (first, "node-1.test:7443".to_string()),
                (restarted.clone(), "node-2.test:7443".to_string()),
            ]),
        );
        let admission_fences = BTreeMap::new();

        assert_eq!(
            membership
                .automatic_mutations(
                    &gossip,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations,
            vec![MembershipMutation::UpdateAddress {
                node_id: restarted.clone(),
                endpoint: endpoint.clone(),
            }]
        );

        let node_addresses = membership
            .effective
            .membership()
            .nodes()
            .map(|(node_id, node)| (node_id.clone(), node.addr.clone()))
            .collect();
        let mut updated_addresses: BTreeMap<_, _> = node_addresses;
        updated_addresses.insert(restarted, endpoint.to_string());
        membership = uniform_membership_snapshot(membership.voter_ids(), updated_addresses);
        assert!(
            membership
                .automatic_mutations(
                    &gossip,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations
                .is_empty()
        );
    }

    #[test]
    fn removed_node_requires_a_newer_incarnation_before_readmission() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let joining = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![GossipNode {
                interconnect_endpoint: Some(node_endpoint("node-2.test:7443")),
                ..undiscovered_node("node-2", 2)
            }],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([(first.clone(), "node-1.test:7443".to_string())]),
        );
        let admission_fences = BTreeMap::from([(joining.clone(), ClusterNodeIncarnation::new(2))]);

        assert!(
            membership
                .automatic_mutations(
                    &gossip,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations
                .is_empty()
        );

        let mut restarted = gossip.clone();
        restarted
            .live_nodes
            .first_mut()
            .assured("the test gossip has one observed node")
            .incarnation = ClusterNodeIncarnation::new(3);
        assert_eq!(
            membership
                .automatic_mutations(
                    &restarted,
                    &admission_fences,
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: node_endpoint("node-2.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, joining]),
                },
            ]
        );
    }

    fn scheduled_domain(raw: &str) -> ScheduledDomain {
        ScheduledDomain::new(domain(raw), Vec::new(), Vec::new())
    }

    /// The domains `state` holds Models of.
    fn scheduled_domains(state: &StateMachineData) -> Vec<&str> {
        let mut domains = Vec::new();
        for (domain, _) in state.schedule.schedules() {
            domains.push(domain.as_str());
        }
        domains
    }

    pub(super) fn running_domain_state(raw: &str) -> DomainState {
        DomainState {
            labels: nervix_models::EntityLabels::default(),
            id: domain(raw),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Running,
            start_version: 7,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        }
    }

    /// Admits the `START` command `index` of the domain `raw`, which holds the domain's mutation
    /// lease, as a client's `START` is admitted.
    pub(super) fn admit_start_command(state: &mut StateMachineData, raw: &str, index: u64) {
        let domain_id = domain(raw);
        let owner = UserAccountId::FIRST;
        let execution = CommandExecution::applying(
            command_reference(index),
            owner,
            Some(domain_id.clone()),
            [7; 32],
            Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
            CommandExecutionEffect::StartDomain {
                start: nervix_models::StartDomain {
                    start: DomainStartPoint::Resume,
                },
                started_at: None,
            },
        );
        let admitted = apply_consensus_command(
            state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(execution),
                mutation_domains: BTreeSet::from([domain_id]),
                policy: command_policy(16),
            },
        );
        assert_eq!(
            admitted.response,
            ConsensusResponse::Applied,
            "the START command is admitted with the domain's mutation lease"
        );
    }

    /// Finishes the `START` command `index` of the domain `raw` with `disposition`, which releases
    /// the domain's mutation lease as a `START` that answered does.
    pub(super) fn finish_start_command(
        state: &mut StateMachineData,
        index: u64,
        disposition: CommandExecutionDisposition,
    ) {
        let owner = UserAccountId::FIRST;
        let finished = apply_consensus_command(
            state,
            &ConsensusCommand::FinishCommandExecution {
                reference: command_reference(index),
                owner,
                request_digest: [7; 32],
                at: Timestamp::from_unix_nanos(1_700_000_011_000_000_000),
                result: Box::new(CommandExecutionResult {
                    disposition,
                    message: "start answered".to_string(),
                    diagnostics: Vec::new(),
                    statements: Vec::new(),
                    transaction: None,
                    transaction_admission: None,
                    backup: None,
                    restore: None,
                    drop_report: None,
                    stop_report: None,
                    memory_warnings: None,
                }),
            },
        );
        assert_eq!(
            finished.response,
            ConsensusResponse::Applied,
            "the START command records its answer"
        );
    }

    /// Proposes the unpaced start the `START` command `index` resolved from `inputs`.
    pub(super) fn propose_start(
        state: &mut StateMachineData,
        index: u64,
        inputs: Box<super::DomainPlanningInputs>,
    ) -> ConsensusResponse {
        apply_consensus_command(
            state,
            &ConsensusCommand::StartDomain {
                reference: command_reference(index),
                reads: Box::new(inputs.start_reads(None)),
                start: Box::new(super::DomainStart {
                    start: DomainStartPoint::Resume,
                    clock: super::DomainStartClock::Unpaced,
                }),
            },
        )
        .response
    }

    /// Starts the stopped unpaced domain `raw` as a client's `START` does: admits the `START`
    /// command `index`, then proposes the start that command resolved against the current planning
    /// inputs. Answers the start's response.
    pub(super) fn start_through_command(
        state: &mut StateMachineData,
        raw: &str,
        index: u64,
    ) -> ConsensusResponse {
        admit_start_command(state, raw, index);
        let inputs = captured_inputs(state, raw);
        propose_start(state, index, inputs)
    }

    fn node_identity(raw: &str, incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(raw).expect("valid node name"),
            ClusterNodeIncarnation::new(incarnation),
        )
    }

    #[test]
    fn a_candidate_without_a_published_record_stays_outside_the_membership() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![GossipNode {
                interconnect_endpoint: Some(node_endpoint("node-2.test:7443")),
                prerequisites: None,
                ..undiscovered_node("node-2", 2)
            }],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([(first, "node-1.test:7443".to_string())]),
        );

        let plan = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.refusals,
            vec![AdmissionRefusal {
                candidate: node_identity("node-2", 2),
                reason: AdmissionRefusalReason::Unpublished,
            }]
        );
        // Waiting for a record is no verdict: the node is neither accepted nor refused.
        assert!(plan.verdicts.is_empty());
    }

    #[test]
    fn a_candidate_incompatible_with_a_live_voter_is_refused_as_that_voter_judges_it() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                GossipNode {
                    interconnect_endpoint: Some(node_endpoint("node-1.test:7443")),
                    ..undiscovered_node("node-1", 1)
                },
                GossipNode {
                    interconnect_endpoint: Some(node_endpoint("node-2.test:7443")),
                    prerequisites: Some(test_prerequisites(Duration::from_secs(1))),
                    ..undiscovered_node("node-2", 2)
                },
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([(first.clone(), "node-1.test:7443".to_string())]),
        );

        let plan = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        let mismatch = PrerequisiteMismatch::Timing {
            prerequisite: TimingPrerequisite::RaftHeartbeatInterval,
            local: Duration::from_millis(250),
            peer: Duration::from_secs(1),
        };
        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.refusals,
            vec![AdmissionRefusal {
                candidate: node_identity("node-2", 2),
                reason: AdmissionRefusalReason::Incompatible {
                    voter: first.clone(),
                    mismatch: mismatch.clone(),
                },
            }]
        );
        assert_eq!(
            plan.verdicts,
            BTreeMap::from([
                (node_identity("node-1", 1), AdmissionVerdict::Accepted),
                (
                    node_identity("node-2", 2),
                    AdmissionVerdict::Refused {
                        voter: first,
                        mismatch,
                    },
                ),
            ])
        );
    }

    #[test]
    fn a_candidate_within_the_timing_bound_of_every_live_voter_is_admitted() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let joining = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                GossipNode {
                    interconnect_endpoint: Some(node_endpoint("node-1.test:7443")),
                    ..undiscovered_node("node-1", 1)
                },
                GossipNode {
                    interconnect_endpoint: Some(node_endpoint("node-2.test:7443")),
                    prerequisites: Some(test_prerequisites(Duration::from_millis(400))),
                    ..undiscovered_node("node-2", 2)
                },
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([(first.clone(), "node-1.test:7443".to_string())]),
        );

        let plan = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        assert!(plan.refusals.is_empty());
        assert_eq!(
            plan.mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: node_endpoint("node-2.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, joining]),
                },
            ]
        );
        // The membership admits the candidate; only the voter's run carries a verdict.
        assert_eq!(
            plan.verdicts,
            BTreeMap::from([(node_identity("node-1", 1), AdmissionVerdict::Accepted)])
        );
    }

    /// A live voter running with the heartbeat `heartbeat`, started as run `incarnation`.
    fn live_voter(name: &str, incarnation: u64, heartbeat: Duration) -> GossipNode {
        GossipNode {
            interconnect_endpoint: Some(node_endpoint(&format!("{name}.test:7443"))),
            prerequisites: Some(test_prerequisites(heartbeat)),
            ..undiscovered_node(name, incarnation)
        }
    }

    fn uniform_membership_snapshot(
        voters: BTreeSet<ClusterNodeName>,
        nodes: BTreeMap<ClusterNodeName, String>,
    ) -> MembershipSnapshot {
        let nodes = nodes
            .into_iter()
            .map(|(node_id, address)| (node_id, super::Node::new(address)))
            .collect::<BTreeMap<_, _>>();
        let membership = openraft::Membership::new(vec![voters], nodes)
            .assured("each fixture voter has its declared node address");
        let published =
            nervix_primitives::sync::StdArc::new(StoredMembership::new(None, membership));
        MembershipSnapshot {
            effective: published.clone(),
            committed: published,
        }
    }

    /// The membership whose voters are `names`, each at its test endpoint.
    fn voters(names: &[&str]) -> MembershipSnapshot {
        let mut voters = BTreeSet::new();
        let mut nodes = BTreeMap::new();
        for name in names {
            let node_id = ClusterNodeName::parse(name).assured("the test node name is valid");
            voters.insert(node_id.clone());
            nodes.insert(node_id, format!("{name}.test:7443"));
        }
        uniform_membership_snapshot(voters, nodes)
    }

    fn joint_membership_snapshot(
        previous: &[&str],
        target: &[&str],
        members: &[&str],
    ) -> MembershipSnapshot {
        let nodes = voters(members)
            .effective
            .membership()
            .nodes()
            .map(|(node_id, node)| (node_id.clone(), node.clone()))
            .collect::<BTreeMap<_, _>>();
        let membership = openraft::Membership::new(
            vec![voters(previous).voter_ids(), voters(target).voter_ids()],
            nodes,
        )
        .assured("every fixture voter has a node address");
        let published =
            nervix_primitives::sync::StdArc::new(StoredMembership::new(None, membership));
        MembershipSnapshot {
            effective: published.clone(),
            committed: published,
        }
    }

    #[test]
    fn membership_completes_a_joint_promotion_before_planning_another_admission() {
        let target = ["node-1", "node-2", "node-3"];
        let joint = joint_membership_snapshot(
            &["node-1", "node-2"],
            &target,
            &["node-1", "node-2", "node-3", "node-4"],
        );
        let gossip = GossipState {
            live_nodes: vec![live_voter("node-4", 4, Duration::from_millis(166))],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        assert_eq!(
            joint
                .automatic_mutations(
                    &gossip,
                    &BTreeMap::new(),
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations,
            vec![MembershipMutation::CompleteVoterChange]
        );
        assert_eq!(joint.joint_target(), Some(&voters(&target).voter_ids()));
        assert!(
            joint
                .node(&ClusterNodeName::parse("node-4").assured("valid test node"))
                .is_some(),
            "the pending membership retains its existing learner"
        );
        let uniform = voters(&target);
        assert_eq!(
            uniform
                .automatic_mutations(
                    &gossip,
                    &BTreeMap::new(),
                    &RefusedRuns::default(),
                    usize::MAX
                )
                .mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: ClusterNodeName::parse("node-4").assured("valid test node"),
                    endpoint: node_endpoint("node-4.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: voters(&["node-1", "node-2", "node-3", "node-4"]).voter_ids(),
                },
            ]
        );
    }

    #[test]
    fn membership_completes_a_joint_removal_towards_its_target_without_readmitting_the_fenced_run()
    {
        let target = ["node-1", "node-2"];
        let joint = joint_membership_snapshot(
            &["node-1", "node-2", "node-3"],
            &target,
            &["node-1", "node-2", "node-3", "node-4"],
        );
        let removed = ClusterNodeName::parse("node-3").assured("valid test node");
        let gossip = GossipState {
            live_nodes: vec![live_voter("node-3", 3, Duration::from_millis(166))],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let fences = BTreeMap::from([(removed, ClusterNodeIncarnation::new(3))]);
        assert_eq!(
            joint
                .automatic_mutations(&gossip, &fences, &RefusedRuns::default(), usize::MAX)
                .mutations,
            vec![MembershipMutation::CompleteVoterChange]
        );
        assert_eq!(joint.joint_target(), Some(&voters(&target).voter_ids()));
        assert!(
            voters(&target)
                .automatic_mutations(&gossip, &fences, &RefusedRuns::default(), usize::MAX)
                .mutations
                .is_empty()
        );
    }

    #[test]
    fn membership_timeout_success_requires_the_expected_uniform_configuration_to_be_committed() {
        let target = ["node-1", "node-2", "node-3"];
        let expected = voters(&target).voter_ids();
        let joint = joint_membership_snapshot(&["node-1", "node-2"], &target, &target);
        assert!(!joint.is_committed_uniform(&expected));
        let mut snapshot = voters(&target);
        let entry = openraft::LogId::new(
            CommittedLeaderIdOf::<TypeConfig>::new(
                1,
                ClusterNodeName::parse("node-1").assured("valid test node"),
            ),
            5,
        );
        snapshot.effective = nervix_primitives::sync::StdArc::new(StoredMembership::new(
            Some(entry),
            snapshot.effective.membership().clone(),
        ));
        assert!(!snapshot.is_committed_uniform(&expected));
        snapshot.committed = snapshot.effective.clone();
        assert!(snapshot.is_committed_uniform(&expected));
        assert!(!snapshot.is_committed_uniform(&voters(&["node-1", "node-2"]).voter_ids()));
    }

    struct SingleNodeMembershipNetwork;

    impl openraft::RaftNetworkFactory<TypeConfig> for SingleNodeMembershipNetwork {
        type Network = super::NetworkClient<()>;

        async fn new_client(
            &mut self,
            _target: ClusterNodeName,
            _node: &super::Node,
        ) -> Self::Network {
            panic!("a single-node membership fixture has no remote peer")
        }
    }

    #[nervix_primitives::test]
    async fn membership_completion_leaves_an_already_uniform_core_log_unchanged()
    -> Result<(), Box<dyn std::error::Error>> {
        let node = ClusterNodeName::parse("node-1")?;
        let store = FjallStore::from_database(
            temp_database(),
            nervix_execution::Executor::default(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            crate::LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await?;
        let config = nervix_primitives::sync::StdArc::new(super::Config::default().validate()?);
        let raft = super::NervixRaft::new(
            node.clone(),
            config,
            SingleNodeMembershipNetwork,
            store.clone(),
            store,
        )
        .await?;
        raft.initialize(BTreeMap::from([(
            node.clone(),
            super::Node::new("127.0.0.1:1"),
        )]))
        .await?;
        raft.wait(Some(
            <super::MembershipMutationTimeout as nervix_models::SettingDefinition>::default_value(
                &(),
            ),
        ))
        .metrics(
            |metrics| {
                metrics.current_leader.as_ref() == Some(&node)
                    && metrics.last_applied.as_ref().map(|entry| entry.index)
                        == metrics.last_log_index
                    && metrics
                        .membership_config
                        .membership()
                        .get_joint_config()
                        .len()
                        == 1
                    && metrics.membership_config.log_id()
                        == metrics.committed_membership_config.log_id()
            },
            "the single-node leader has applied its committed uniform membership",
        )
        .await?;
        let (before, current) = raft
            .with_raft_state(|state| {
                (
                    state.log_ids.last().cloned(),
                    MembershipSnapshot {
                        effective: state.membership_state.effective().clone(),
                        committed: state.membership_state.committed().clone(),
                    },
                )
            })
            .await?;
        let completion = super::timeout(
            <super::MembershipMutationTimeout as nervix_models::SettingDefinition>::default_value(
                &(),
            ),
            super::Administrator::propose_voter_change_completion(
                &raft,
                &super::ConsensusEvents::new(<super::ConsensusEventCapacity as nervix_models::SettingDefinition>::default_value(&())),
                current,
            ),
        )
        .await;
        let after = raft
            .with_raft_state(|state| state.log_ids.last().cloned())
            .await;
        raft.shutdown()
            .await
            .expect("the fixture Raft task should stop");

        let outcome = completion.expect("membership completion should answer within its bound")?;
        let super::MembershipCompletion::NoJointChange { current } = outcome else {
            panic!("the core already has its uniform configuration");
        };
        assert!(current.is_committed_uniform(&BTreeSet::from([node])));
        assert_eq!(
            after?, before,
            "an already uniform core needs no membership log entry"
        );
        Ok(())
    }

    #[test]
    fn membership_completion_keeps_the_write_response_channel_footprint() {
        type Write = openraft::raft::ClientWriteResult<TypeConfig>;
        type Completion = openraft::MembershipCompletion<TypeConfig>;
        assert!(std::mem::size_of::<Completion>() <= std::mem::size_of::<Write>());
        assert!(std::mem::align_of::<Completion>() <= std::mem::align_of::<Write>());
        assert_eq!(
            std::mem::size_of::<openraft::impls::ProgressResponder<TypeConfig, Completion>>(),
            std::mem::size_of::<openraft::impls::ProgressResponder<TypeConfig, Write>>()
        );
    }

    #[nervix_primitives::test]
    async fn membership_completion_uses_the_core_after_a_joint_observation()
    -> Result<(), Box<dyn std::error::Error>> {
        let node = ClusterNodeName::parse("node-1")?;
        let mut store = FjallStore::from_database(
            temp_database(),
            nervix_execution::Executor::default(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            crate::LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await?;
        let voters = BTreeSet::from([node.clone()]);
        // Both recorded quorum sets use the fixture voter, so the real Core can apply the
        // joint-to-uniform transition without a remote peer.
        let joint = openraft::Membership::new(
            vec![voters.clone(), voters.clone()],
            BTreeMap::from([(node.clone(), super::Node::new("127.0.0.1:1"))]),
        )?;
        let entry = <EntryOf<TypeConfig> as RaftEntry>::new_membership(
            LogIdOf::new(committed_leader(0), 0),
            joint,
        );
        RaftLogStorageExt::<TypeConfig>::blocking_append(&mut store, [entry]).await?;
        let config = nervix_primitives::sync::StdArc::new(super::Config::default().validate()?);
        let raft = super::NervixRaft::new(
            node.clone(),
            config,
            SingleNodeMembershipNetwork,
            store.clone(),
            store,
        )
        .await?;
        raft.wait(Some(
            <super::MembershipMutationTimeout as nervix_models::SettingDefinition>::default_value(
                &(),
            ),
        ))
        .metrics(
            |metrics| {
                metrics.current_leader.as_ref() == Some(&node)
                    && metrics.last_applied.as_ref().map(|entry| entry.index)
                        == metrics.last_log_index
                    && metrics
                        .membership_config
                        .membership()
                        .get_joint_config()
                        .len()
                        == 2
                    && metrics.membership_config.log_id()
                        == metrics.committed_membership_config.log_id()
            },
            "the single-node leader has applied its committed joint membership",
        )
        .await?;
        let (observed, joint_log) = raft
            .with_raft_state(|state| {
                (
                    MembershipSnapshot {
                        effective: state.membership_state.effective().clone(),
                        committed: state.membership_state.committed().clone(),
                    },
                    state.log_ids.last().cloned(),
                )
            })
            .await?;
        let initial = super::timeout(
            <super::MembershipMutationTimeout as nervix_models::SettingDefinition>::default_value(
                &(),
            ),
            super::Administrator::propose_voter_change_completion(
                &raft,
                &super::ConsensusEvents::new(<super::ConsensusEventCapacity as nervix_models::SettingDefinition>::default_value(&())),
                observed.clone(),
            ),
        )
        .await
        .expect("the recorded joint completion should answer within its bound")?;
        let before = raft
            .with_raft_state(|state| state.log_ids.last().cloned())
            .await?;
        let completion = super::timeout(
            <super::MembershipMutationTimeout as nervix_models::SettingDefinition>::default_value(
                &(),
            ),
            super::Administrator::propose_voter_change_completion(
                &raft,
                &super::ConsensusEvents::new(<super::ConsensusEventCapacity as nervix_models::SettingDefinition>::default_value(&())),
                observed,
            ),
        )
        .await;
        let after = raft
            .with_raft_state(|state| state.log_ids.last().cloned())
            .await;
        raft.shutdown()
            .await
            .expect("the fixture Raft task should stop");

        let super::MembershipCompletion::Applied {
            voters: initial_voters,
        } = initial
        else {
            panic!("the first completion applies the recorded joint target");
        };
        assert_eq!(initial_voters, voters);
        assert_eq!(
            before.as_ref().map(|entry| entry.index),
            joint_log.as_ref().map(|entry| entry.index + 1),
            "the joint completion appends exactly one uniform entry"
        );
        assert_eq!(
            after?, before,
            "completion must recheck the Core after its joint observation"
        );
        let outcome = completion.expect("membership completion should answer within its bound")?;
        let super::MembershipCompletion::NoJointChange { current } = outcome else {
            panic!("the Core has already completed the observed joint membership");
        };
        assert!(current.is_committed_uniform(&voters));
        Ok(())
    }

    fn heartbeat_mismatch(voter: Duration, run: Duration) -> PrerequisiteMismatch {
        PrerequisiteMismatch::Timing {
            prerequisite: TimingPrerequisite::RaftHeartbeatInterval,
            local: voter,
            peer: run,
        }
    }

    #[test]
    fn a_voter_whose_run_cannot_run_beside_an_older_voters_is_refused_and_keeps_its_seat() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(250)),
                live_voter("node-2", 2, Duration::from_secs(1)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };

        let plan = voters(&["node-1", "node-2"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        let mismatch = heartbeat_mismatch(Duration::from_millis(250), Duration::from_secs(1));
        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.refusals,
            vec![AdmissionRefusal {
                candidate: node_identity("node-2", 2),
                reason: AdmissionRefusalReason::Incompatible {
                    voter: first.clone(),
                    mismatch: mismatch.clone(),
                },
            }]
        );
        assert_eq!(
            plan.verdicts,
            BTreeMap::from([
                (node_identity("node-1", 1), AdmissionVerdict::Accepted),
                (
                    node_identity("node-2", 2),
                    AdmissionVerdict::Refused {
                        voter: first,
                        mismatch,
                    },
                ),
            ])
        );
    }

    #[test]
    fn the_run_that_started_last_is_refused_whatever_the_names() {
        let second = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 9, Duration::from_secs(1)),
                live_voter("node-2", 3, Duration::from_millis(250)),
                live_voter("node-3", 4, Duration::from_millis(250)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };

        let plan = voters(&["node-1", "node-2", "node-3"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        assert_eq!(
            plan.verdicts,
            BTreeMap::from([
                (
                    node_identity("node-1", 9),
                    AdmissionVerdict::Refused {
                        voter: second,
                        mismatch: heartbeat_mismatch(
                            Duration::from_millis(250),
                            Duration::from_secs(1)
                        ),
                    },
                ),
                (node_identity("node-2", 3), AdmissionVerdict::Accepted),
                (node_identity("node-3", 4), AdmissionVerdict::Accepted),
            ])
        );
    }

    #[test]
    fn a_candidate_compatible_with_the_voter_it_reached_but_not_another_is_refused_naming_it() {
        // 250ms is within the bound of 190ms but not of 100ms: compatibility is not transitive.
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(100)),
                live_voter("node-2", 2, Duration::from_millis(190)),
                live_voter("node-3", 3, Duration::from_millis(250)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };

        let plan = voters(&["node-1", "node-2"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        let mismatch = heartbeat_mismatch(Duration::from_millis(100), Duration::from_millis(250));
        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.verdicts,
            BTreeMap::from([
                (node_identity("node-1", 1), AdmissionVerdict::Accepted),
                (node_identity("node-2", 2), AdmissionVerdict::Accepted),
                (
                    node_identity("node-3", 3),
                    AdmissionVerdict::Refused {
                        voter: first,
                        mismatch,
                    },
                ),
            ])
        );
    }

    #[test]
    fn a_candidate_is_judged_beside_the_voters_whose_runs_were_accepted() {
        // The returning node-2 is refused beside node-1, so it does not keep out a candidate that
        // can run beside node-1.
        let joining = ClusterNodeName::parse("node-3").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(250)),
                live_voter("node-2", 5, Duration::from_secs(1)),
                live_voter("node-3", 6, Duration::from_millis(400)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };

        let plan = voters(&["node-1", "node-2"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        assert_eq!(
            plan.mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: node_endpoint("node-3.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([
                        ClusterNodeName::parse("node-1").assured("the test node name is valid"),
                        ClusterNodeName::parse("node-2").assured("the test node name is valid"),
                        joining,
                    ]),
                },
            ]
        );
        assert_eq!(
            plan.verdicts.get(&node_identity("node-2", 5)),
            Some(&AdmissionVerdict::Refused {
                voter: ClusterNodeName::parse("node-1").assured("the test node name is valid"),
                mismatch: heartbeat_mismatch(Duration::from_millis(250), Duration::from_secs(1)),
            })
        );
    }

    #[test]
    fn prerequisite_refusals_are_forgotten_once_their_run_is_no_longer_a_candidate() {
        let mut refused = prerequisites_refused(&[
            node_identity("node-2", 2),
            node_identity("node-3", 3),
            node_identity("node-4", 4),
        ]);
        // node-2's refused run is still live, node-3 started a newer run, and node-4 left gossip.
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-2", 2, Duration::from_millis(250)),
                live_voter("node-3", 5, Duration::from_millis(250)),
                live_voter("node-4", 4, Duration::from_millis(250)),
            ],
            dead_node_ids: BTreeSet::from([
                ClusterNodeName::parse("node-4").assured("the test node name is valid")
            ]),
            dead_node_identities: BTreeSet::from([node_identity("node-4", 4)]),
        };

        refused.retain_candidates(&gossip.membership_candidates());

        assert_eq!(
            refused.refusal_of(&node_identity("node-2", 2)),
            Some(&NewcomerRefusal::Incompatible(refused_beside_node_4()))
        );
        assert_eq!(refused.refusal_of(&node_identity("node-3", 3)), None);
        assert_eq!(refused.refusal_of(&node_identity("node-3", 5)), None);
        assert_eq!(refused.refusal_of(&node_identity("node-4", 4)), None);
    }

    /// node-4's 400ms heartbeat is the one a newcomer at 166ms cannot run beside, seen from node-4.
    fn refused_beside_node_4() -> IncompatibleVoter {
        IncompatibleVoter {
            voter: ClusterNodeName::parse("node-4").assured("the test node name is valid"),
            mismatch: heartbeat_mismatch(Duration::from_millis(400), Duration::from_millis(166)),
        }
    }

    /// The refusals a leader remembers after refusing `runs` because node-4 cannot run beside them.
    fn prerequisites_refused(runs: &[ClusterNodeIdentity]) -> RefusedRuns {
        let mut newcomers = BTreeMap::new();
        for run in runs {
            newcomers.insert(
                run.clone(),
                NewcomerRefusal::Incompatible(refused_beside_node_4()),
            );
        }
        let mut refused = RefusedRuns::default();
        refused.record_refused_newcomers(newcomers);
        refused
    }

    #[test]
    fn only_a_newcomer_refused_for_its_prerequisites_is_kept_for_later_reconciliations() {
        // node-2's returning run cannot run beside the older voter node-1. The newcomer node-3 and
        // the learner node-5 cannot run beside node-4, and the newcomer node-6 has published no
        // record. Only node-3 is outside the membership and refused, so only its refusal is kept.
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let second = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let fourth = ClusterNodeName::parse("node-4").assured("the test node name is valid");
        let learner = ClusterNodeName::parse("node-5").assured("the test node name is valid");
        let mut unpublished = undiscovered_node("node-6", 8);
        unpublished.prerequisites = None;
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(300)),
                live_voter("node-2", 7, Duration::from_secs(1)),
                live_voter("node-3", 6, Duration::from_millis(166)),
                live_voter("node-4", 2, Duration::from_millis(400)),
                live_voter("node-5", 5, Duration::from_millis(166)),
                unpublished,
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone(), second.clone(), fourth.clone()]),
            BTreeMap::from([
                (first, "node-1.test:7443".to_string()),
                (second, "node-2.test:7443".to_string()),
                (fourth, "node-4.test:7443".to_string()),
                (learner, "node-5.test:7443".to_string()),
            ]),
        );

        let plan = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.refused_newcomers,
            BTreeMap::from([(
                node_identity("node-3", 6),
                NewcomerRefusal::Incompatible(refused_beside_node_4()),
            )])
        );
        let mut refused_runs = BTreeSet::new();
        for refusal in &plan.refusals {
            refused_runs.insert(refusal.candidate.clone());
        }
        assert_eq!(
            refused_runs,
            BTreeSet::from([
                node_identity("node-2", 7),
                node_identity("node-3", 6),
                node_identity("node-5", 5),
                node_identity("node-6", 8),
            ])
        );
    }

    #[test]
    fn a_refused_newcomer_stays_refused_after_the_voter_that_refused_it_is_dropped() {
        // node-4 refused node-3's run and has since been dropped: the voters left would admit the
        // run, so only the remembered refusal keeps it out.
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let second = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let joining = ClusterNodeName::parse("node-3").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(300)),
                live_voter("node-2", 2, Duration::from_millis(300)),
                live_voter("node-3", 6, Duration::from_millis(166)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = voters(&["node-1", "node-2"]);

        let remembered = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &prerequisites_refused(&[node_identity("node-3", 6)]),
            usize::MAX,
        );
        let unremembered = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        let IncompatibleVoter { voter, mismatch } = refused_beside_node_4();
        assert!(remembered.mutations.is_empty());
        assert!(remembered.refused_newcomers.is_empty());
        assert_eq!(
            remembered.refusals,
            vec![AdmissionRefusal {
                candidate: node_identity("node-3", 6),
                reason: AdmissionRefusalReason::Incompatible {
                    voter: voter.clone(),
                    mismatch: mismatch.clone(),
                },
            }]
        );
        assert_eq!(
            remembered.verdicts,
            BTreeMap::from([
                (node_identity("node-1", 1), AdmissionVerdict::Accepted),
                (node_identity("node-2", 2), AdmissionVerdict::Accepted),
                (
                    node_identity("node-3", 6),
                    AdmissionVerdict::Refused { voter, mismatch },
                ),
            ])
        );
        assert_eq!(
            unremembered.mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: node_endpoint("node-3.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, second, joining]),
                },
            ]
        );
    }

    #[test]
    fn a_refused_newcomer_stays_refused_after_the_voter_that_refused_it_returns_compatible() {
        // node-4 refused node-3's run, then returned as a run at 300ms that node-3 could run
        // beside: the voter's new record does not reopen the refused run.
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(300)),
                live_voter("node-2", 2, Duration::from_millis(300)),
                live_voter("node-3", 6, Duration::from_millis(166)),
                live_voter("node-4", 9, Duration::from_millis(300)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };

        let plan = voters(&["node-1", "node-2", "node-4"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &prerequisites_refused(&[node_identity("node-3", 6)]),
            usize::MAX,
        );

        let IncompatibleVoter { voter, mismatch } = refused_beside_node_4();
        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.verdicts.get(&node_identity("node-3", 6)),
            Some(&AdmissionVerdict::Refused { voter, mismatch })
        );
        assert_eq!(
            plan.verdicts.get(&node_identity("node-4", 9)),
            Some(&AdmissionVerdict::Accepted)
        );
    }

    #[test]
    fn the_next_run_of_a_node_refused_for_its_prerequisites_is_judged_again() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let second = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        let joining = ClusterNodeName::parse("node-3").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(300)),
                live_voter("node-2", 2, Duration::from_millis(300)),
                live_voter("node-3", 10, Duration::from_millis(166)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };

        let plan = voters(&["node-1", "node-2"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &prerequisites_refused(&[node_identity("node-3", 6)]),
            usize::MAX,
        );

        assert!(plan.refusals.is_empty());
        assert_eq!(
            plan.mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joining.clone(),
                    endpoint: node_endpoint("node-3.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, second, joining]),
                },
            ]
        );
    }

    #[test]
    fn a_remembered_prerequisite_refusal_never_holds_back_a_member() {
        // node-3 is already a learner of the membership: the refusal of its run judged no member,
        // so it changes nothing about the member's catch-up and promotion.
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let learner = ClusterNodeName::parse("node-3").assured("the test node name is valid");
        let gossip = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(300)),
                live_voter("node-3", 6, Duration::from_millis(166)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([
                (first.clone(), "node-1.test:7443".to_string()),
                (learner.clone(), "node-3.test:7443".to_string()),
            ]),
        );

        let remembered = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &prerequisites_refused(&[node_identity("node-3", 6)]),
            usize::MAX,
        );
        let unremembered = membership.automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            usize::MAX,
        );

        assert_eq!(remembered, unremembered);
        assert_eq!(
            remembered.mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: learner.clone(),
                    endpoint: node_endpoint("node-3.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, learner]),
                },
            ]
        );
    }

    #[test]
    fn a_newcomer_refused_in_one_reconciliation_stays_refused_in_the_next() {
        // The first pass sees node-4 refuse node-3's run, as the leader records it. By the next
        // pass node-4 has been dropped, and only what the first pass recorded keeps the run out.
        let mut refused = RefusedRuns::default();
        let with_node_4 = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(300)),
                live_voter("node-2", 2, Duration::from_millis(300)),
                live_voter("node-3", 6, Duration::from_millis(166)),
                live_voter("node-4", 3, Duration::from_millis(400)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let first_pass = voters(&["node-1", "node-2", "node-4"]).automatic_mutations(
            &with_node_4,
            &BTreeMap::new(),
            &refused,
            usize::MAX,
        );
        refused.record_refused_newcomers(first_pass.refused_newcomers);

        let without_node_4 = GossipState {
            live_nodes: vec![
                live_voter("node-1", 1, Duration::from_millis(300)),
                live_voter("node-2", 2, Duration::from_millis(300)),
                live_voter("node-3", 6, Duration::from_millis(166)),
            ],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        refused.retain_candidates(&without_node_4.membership_candidates());
        let next_pass = voters(&["node-1", "node-2"]).automatic_mutations(
            &without_node_4,
            &BTreeMap::new(),
            &refused,
            usize::MAX,
        );

        let IncompatibleVoter { voter, mismatch } = refused_beside_node_4();
        assert!(first_pass.mutations.is_empty());
        assert!(next_pass.mutations.is_empty());
        assert_eq!(
            next_pass.verdicts.get(&node_identity("node-3", 6)),
            Some(&AdmissionVerdict::Refused { voter, mismatch })
        );
    }

    const HEARTBEAT: Duration = Duration::from_millis(300);

    fn gossip_of(nodes: Vec<GossipNode>) -> GossipState {
        GossipState {
            live_nodes: nodes,
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        }
    }

    #[test]
    fn a_newcomer_that_would_exceed_the_largest_membership_is_refused_with_the_limit() {
        let gossip = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-2", 2, HEARTBEAT),
            live_voter("node-3", 3, HEARTBEAT),
        ]);

        let plan = voters(&["node-1", "node-2"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            2,
        );

        let refused = node_identity("node-3", 3);
        let reason = AdmissionRefusalReason::MembershipFull {
            largest_membership: 2,
        };
        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.refusals,
            vec![AdmissionRefusal {
                candidate: refused.clone(),
                reason,
            }]
        );
        assert_eq!(
            plan.verdicts.get(&refused),
            Some(&AdmissionVerdict::MembershipFull { limit: 2 })
        );
        assert_eq!(
            plan.refused_newcomers,
            BTreeMap::from([(
                refused,
                NewcomerRefusal::MembershipFull {
                    largest_membership: 2,
                },
            )])
        );
    }

    #[test]
    fn newcomers_join_until_the_membership_is_full_and_the_rest_are_refused() {
        let gossip = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-2", 2, HEARTBEAT),
            live_voter("node-3", 3, HEARTBEAT),
            live_voter("node-4", 4, HEARTBEAT),
        ]);

        let plan = voters(&["node-1", "node-2"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            3,
        );

        // Newcomers join in name order, so node-3 takes the last place.
        let joined = ClusterNodeName::parse("node-3").assured("the test node name is valid");
        let members = voters(&["node-1", "node-2", "node-3"]).voter_ids();
        assert_eq!(
            plan.mutations,
            vec![
                MembershipMutation::AddLearner {
                    node_id: joined.clone(),
                    endpoint: node_endpoint("node-3.test:7443"),
                },
                MembershipMutation::ChangeVoters { voters: members },
            ]
        );
        assert_eq!(
            plan.refusals,
            vec![AdmissionRefusal {
                candidate: node_identity("node-4", 4),
                reason: AdmissionRefusalReason::MembershipFull {
                    largest_membership: 3,
                },
            }]
        );
    }

    #[test]
    fn a_membership_beyond_the_largest_keeps_its_members_and_admits_no_newcomer() {
        let gossip = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-2", 2, HEARTBEAT),
            live_voter("node-3", 3, HEARTBEAT),
            live_voter("node-4", 4, HEARTBEAT),
        ]);

        let plan = voters(&["node-1", "node-2", "node-3"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            2,
        );

        assert!(plan.mutations.is_empty());
        assert_eq!(
            plan.refusals,
            vec![AdmissionRefusal {
                candidate: node_identity("node-4", 4),
                reason: AdmissionRefusalReason::MembershipFull {
                    largest_membership: 2,
                },
            }]
        );
    }

    #[test]
    fn a_member_of_a_full_membership_is_never_refused_for_it() {
        let first = ClusterNodeName::parse("node-1").assured("the test node name is valid");
        let learner = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        // node-2 is a learner that has not caught up, and node-1 has moved to another address.
        let membership = uniform_membership_snapshot(
            BTreeSet::from([first.clone()]),
            BTreeMap::from([
                (first.clone(), "node-1.old.test:7443".to_string()),
                (learner.clone(), "node-2.test:7443".to_string()),
            ]),
        );
        let gossip = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-2", 2, HEARTBEAT),
        ]);

        let plan =
            membership.automatic_mutations(&gossip, &BTreeMap::new(), &RefusedRuns::default(), 1);

        assert!(plan.refusals.is_empty());
        assert!(plan.refused_newcomers.is_empty());
        assert_eq!(
            plan.mutations,
            vec![
                MembershipMutation::UpdateAddress {
                    node_id: first.clone(),
                    endpoint: node_endpoint("node-1.test:7443"),
                },
                MembershipMutation::AddLearner {
                    node_id: learner.clone(),
                    endpoint: node_endpoint("node-2.test:7443"),
                },
                MembershipMutation::ChangeVoters {
                    voters: BTreeSet::from([first, learner]),
                },
            ]
        );
    }

    #[test]
    fn an_incompatible_newcomer_is_refused_for_that_rather_than_for_a_full_membership() {
        let gossip = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-2", 2, Duration::from_secs(1)),
        ]);

        let plan = voters(&["node-1"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &RefusedRuns::default(),
            1,
        );

        let [refusal] = plan.refusals.as_slice() else {
            panic!("exactly one run is refused: {:?}", plan.refusals);
        };
        assert!(matches!(
            refusal.reason,
            AdmissionRefusalReason::Incompatible { .. }
        ));
    }

    #[test]
    fn a_newcomer_refused_for_a_full_membership_stays_refused_while_its_run_shows() {
        let gossip = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-2", 2, HEARTBEAT),
            live_voter("node-3", 3, HEARTBEAT),
        ]);
        let mut refused = RefusedRuns::default();
        let first_pass = voters(&["node-1", "node-2"]).automatic_mutations(
            &gossip,
            &BTreeMap::new(),
            &refused,
            2,
        );
        refused.record_refused_newcomers(first_pass.refused_newcomers);

        // node-2 has left the membership and gossip, so there is room again, but the refused run
        // still shows.
        let without_node_2 = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-3", 3, HEARTBEAT),
        ]);
        refused.retain_candidates(&without_node_2.membership_candidates());
        let next_pass =
            voters(&["node-1"]).automatic_mutations(&without_node_2, &BTreeMap::new(), &refused, 2);
        assert!(next_pass.mutations.is_empty());
        assert_eq!(
            next_pass.verdicts.get(&node_identity("node-3", 3)),
            Some(&AdmissionVerdict::MembershipFull { limit: 2 })
        );

        // Once the refused run leaves gossip, the next run of its node is judged on its own.
        let newer = gossip_of(vec![
            live_voter("node-1", 1, HEARTBEAT),
            live_voter("node-3", 9, HEARTBEAT),
        ]);
        refused.retain_candidates(&newer.membership_candidates());
        let last_pass =
            voters(&["node-1"]).automatic_mutations(&newer, &BTreeMap::new(), &refused, 2);
        assert!(last_pass.refusals.is_empty());
        assert!(!last_pass.mutations.is_empty());
    }

    #[test]
    fn committed_clock_authority_revisions_fence_transfer_and_stop() {
        let domain_id = domain("paced");
        let mut stopped = running_domain_state("paced");
        stopped.config.pace = DomainPace::Paced {
            period: "1s"
                .parse()
                .assured("one second is a positive fixture cadence"),
            skew: "0s"
                .parse()
                .assured("zero nanoseconds is a valid fixture skew"),
        };
        stopped.status = DomainStatus::Stopped;
        stopped.start_version = 0;
        let mut state = StateMachineData::default();
        state.domains.insert(domain_id.clone(), stopped);
        let first_owner = node_identity("node-1", 10);
        let second_owner = node_identity("node-2", 20);
        let mapping = DomainClockState::new(
            Timestamp::from_unix_nanos(100),
            Timestamp::from_unix_nanos(1_000),
            DomainTimeRate::ONE,
        );

        admit_start_command(&mut state, "paced", 1);
        let reads = captured_inputs(&state, "paced").start_reads(Some(first_owner.node_id()));
        let started = apply_consensus_command(
            &mut state,
            &ConsensusCommand::StartDomain {
                reference: command_reference(1),
                reads: Box::new(reads),
                start: Box::new(super::DomainStart {
                    start: DomainStartPoint::At {
                        timestamp: Timestamp::from_unix_nanos(1_000),
                        time_rate: DomainTimeRate::ONE,
                    },
                    clock: super::DomainStartClock::Paced {
                        mapping: mapping.clone(),
                        authority: first_owner.clone(),
                    },
                }),
            },
        );
        assert_eq!(started.response, ConsensusResponse::Applied);
        finish_start_command(
            &mut state,
            1,
            CommandExecutionDisposition::Completed {
                already_existed: false,
            },
        );
        let first = state
            .domain_clock_authorities
            .get(&domain_id)
            .cloned()
            .expect("START commits an authority");
        assert_eq!(first.revision().get(), 1);
        assert_eq!(first.owner(), Some(&first_owner));
        assert_eq!(
            state
                .domains
                .get(&domain_id)
                .and_then(|domain| domain.clock.as_ref()),
            Some(&mapping)
        );

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ReconcileDomainClockAuthority {
                domain_id: domain_id.clone(),
                expected_start_version: 1,
                expected_authority: first.clone(),
                owner: Some(second_owner.clone()),
            },
        );
        let transferred = state
            .domain_clock_authorities
            .get(&domain_id)
            .cloned()
            .expect("the transfer commits its fence");
        assert_eq!(transferred.revision().get(), 2);
        assert_eq!(transferred.owner(), Some(&second_owner));
        assert_eq!(
            state
                .domains
                .get(&domain_id)
                .and_then(|domain| domain.clock.as_ref()),
            Some(&mapping),
            "authority transfer must preserve the committed mapping"
        );

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ReconcileDomainClockAuthority {
                domain_id: domain_id.clone(),
                expected_start_version: 1,
                expected_authority: first,
                owner: Some(first_owner),
            },
        );
        assert_eq!(
            state.domain_clock_authorities.get(&domain_id),
            Some(&transferred),
            "a superseded reconciliation must not replace the committed authority"
        );

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::RequestDomainStop {
                domain_id: domain_id.clone(),
                request: Box::new(test_operator_stop_request("authority-stop")),
                mutation: None,
            },
        );
        let began_at_revision = state
            .domains
            .get(&domain_id)
            .and_then(|domain| domain.stopping())
            .map(|stopping| stopping.began_at_revision)
            .expect("the running domain began its stop");
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::EndDomainStop {
                domain_id: domain_id.clone(),
                began_at_revision,
                ending: nervix_models::StopEnding::Completed,
            },
        );
        let stopped = state
            .domain_clock_authorities
            .get(&domain_id)
            .expect("STOP retains the revocation fence");
        assert_eq!(stopped.revision().get(), 3);
        assert!(matches!(stopped, DomainClockAuthority::Unassigned { .. }));
    }

    /// An operator's plain stop request under `reference`, made at a fixed instant.
    fn test_operator_stop_request(reference: &str) -> nervix_models::StopRequest {
        nervix_models::StopRequest::Operator {
            reference: nervix_models::CommandExecutionReference::parse(reference)
                .expect("the fixture reference is a valid literal"),
            request: nervix_models::OperatorStopRequest {
                requested_at: nervix_models::Timestamp::from_unix_nanos(1),
                limit: None,
            },
        }
    }

    fn resource_version(domain_id: &str, identifier: &str, version: u64) -> ResourceVersion {
        ResourceVersion {
            id: ResourceId::new(
                domain(domain_id),
                ResourceName::parse(identifier).expect("valid resource name"),
                version,
            ),
            root_checksum: format!("root-{version}"),
            manifest_checksum: format!("manifest-{version}"),
            file_count: 2,
            total_bytes: 128,
            archive_bytes: 2048,
            created_at: nervix_models::Timestamp::from_unix_nanos(42),
            created_by_node: ClusterNodeName::parse("node-1").expect("valid name"),
        }
    }

    pub(super) fn temp_database() -> Database {
        let dir = tempdir().expect("tempdir");
        Database::builder(dir.keep())
            .open()
            .expect("database should open")
    }

    fn committed_leader(term: u64) -> CommittedLeaderIdOf<TypeConfig> {
        <LeaderIdOf<TypeConfig> as RaftLeaderIdExt>::new_committed(
            term,
            ClusterNodeName::parse("node-1").expect("valid name"),
        )
    }

    fn blank_log_entries(term: u64, indexes: RangeInclusive<u64>) -> Vec<EntryOf<TypeConfig>> {
        let leader = committed_leader(term);
        indexes
            .map(|index| {
                <EntryOf<TypeConfig> as RaftEntry>::new_blank(LogIdOf::new(leader.clone(), index))
            })
            .collect()
    }

    async fn read_log_indexes(reader: &mut FjallLogReader) -> Vec<u64> {
        reader
            .try_get_log_entries(..)
            .await
            .expect("log should read")
            .iter()
            .map(|entry| entry.log_id.index)
            .collect()
    }

    #[test]
    fn consensus_command_display_distinguishes_change_and_clear() {
        let empty = StateMachineData::default();
        let change = ConsensusCommand::ChangeDomainSchedule {
            tenure: None,
            change: schedule_change(&empty, "tenant", Some(&scheduled_domain("tenant"))),
            mutation: None,
        };
        let scheduled = StateMachineData {
            schedule: ClusterSchedule::from_iter([scheduled_domain("tenant")]).into(),
            ..Default::default()
        };
        let clear = ConsensusCommand::ChangeDomainSchedule {
            tenure: None,
            change: schedule_change(&scheduled, "tenant", None),
            mutation: None,
        };

        assert_eq!(change.to_string(), "change-domain-schedule:tenant");
        assert_eq!(clear.to_string(), "clear-domain-schedule:tenant");
        assert_eq!(ConsensusResponse::Applied.to_string(), "ok");
    }

    #[test]
    fn encode_decode_roundtrip_and_invalid_bytes_fail() {
        let state = StateMachineData::default();
        let command = ConsensusCommand::ChangeDomainSchedule {
            tenure: None,
            change: schedule_change(&state, "tenant", Some(&scheduled_domain("tenant"))),
            mutation: None,
        };

        let bytes = crate::durable_batch::DurableBatch::encode(&command, 1024)
            .expect("command should encode");
        let decoded: ConsensusCommand = storage_decode(&bytes).expect("command should decode");
        assert_eq!(decoded, command);

        let err = storage_decode::<ConsensusCommand>(b"invalid archive")
            .expect_err("invalid bytes must fail");
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn io_error_uses_display_message() {
        let err = io_error("raft transport failed");
        assert_eq!(err.kind(), std::io::ErrorKind::Other);
        assert_eq!(err.to_string(), "raft transport failed");
    }

    #[test]
    fn apply_consensus_command_changes_sorts_and_clears_schedule() {
        let mut state = StateMachineData {
            schedule: ClusterSchedule::from_iter([scheduled_domain("zeta")]).into(),
            ..Default::default()
        };

        let alpha = scheduled_domain("alpha");
        let change = schedule_change(&state, "alpha", Some(&alpha));
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change,
                mutation: None,
            },
        );
        assert_eq!(scheduled_domains(&state), vec!["alpha", "zeta"]);

        let change = schedule_change(&state, "alpha", Some(&alpha));
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change,
                mutation: None,
            },
        );
        assert_eq!(scheduled_domains(&state).len(), 2);

        let change = schedule_change(&state, "zeta", None);
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change,
                mutation: None,
            },
        );
        assert_eq!(scheduled_domains(&state), vec!["alpha"]);
    }

    #[test]
    fn schedule_publication_rejects_a_changed_base() {
        let committed = scheduled_domain("tenant");
        let mut state = StateMachineData {
            schedule: ClusterSchedule::from_iter([committed.clone()]).into(),
            ..Default::default()
        };
        let stale = schedule_change(&StateMachineData::default(), "tenant", None);

        let applied = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: stale,
                mutation: None,
            },
        );

        assert_eq!(
            applied.response,
            ConsensusResponse::Conflict(ConsensusConflict::DomainReads {
                cause: DomainReadConflict::Schedule(domain("tenant")),
            })
        );
        assert_eq!(state.schedule.scheduled(&domain("tenant")), Some(committed));
        assert!(!applied.schedule_changed);
    }

    #[test]
    fn schedule_publication_accepts_the_pause_derived_from_its_captured_state() {
        let tenant = domain("tenant");
        let mut state = StateMachineData::default();
        state
            .domains
            .insert(tenant.clone(), running_domain_state("tenant"));
        let inputs = state.domain_planning_inputs(&tenant).after_domain_pause();
        let change = inputs.placement_change(Some(&scheduled_domain("tenant")));
        let pause = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PauseDomain {
                domain_id: tenant.clone(),
                mutation: None,
            },
        );
        assert_eq!(pause.response, ConsensusResponse::Applied);

        let applied = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: Box::new(change),
                mutation: None,
            },
        );

        assert_eq!(applied.response, ConsensusResponse::Applied);
        assert!(state.schedule.schedule(&tenant).is_some());
    }

    #[test]
    fn partition_topology_can_advance_under_domain_ownership_and_fences_the_broader_plan() {
        let mut state = StateMachineData::default();
        let topology = schedule_change(&state, "tenant", Some(&scheduled_domain("tenant")));
        let stale = schedule_change(&state, "tenant", None);
        let owner = super::DomainMutationOwner::transaction("transaction".to_string());
        let lease = super::DomainMutationAdmission::decide(
            None,
            &owner,
            super::DomainMutationRecoveryFence::at_revision(7),
        )
        .into_admitted()
        .assured("an unowned domain admits the transaction");
        state.domain_mutations.insert(domain("tenant"), lease);

        let topology_update = apply_consensus_command(
            &mut state,
            &ConsensusCommand::UpdatePartitionTopology {
                tenure: LeaderTenure {
                    leader_id: ClusterNodeName::parse("node-1").assured("valid fixture node"),
                    term: 0,
                },
                change: topology,
            },
        );
        assert_eq!(topology_update.response, ConsensusResponse::Applied);

        let mutation = state.domain_mutations.get(&domain("tenant")).cloned();
        let broader = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: stale,
                mutation: mutation.map(Box::new),
            },
        );
        assert_eq!(
            broader.response,
            ConsensusResponse::Conflict(ConsensusConflict::DomainReads {
                cause: DomainReadConflict::Schedule(domain("tenant")),
            })
        );
        assert!(state.schedule.schedule(&domain("tenant")).is_some());
    }

    #[test]
    fn partition_topology_waits_until_the_last_admitted_step_commits() {
        let mut state = StateMachineData::default();
        let before = vhost_schedule("tenant", 1);
        let after = vhost_schedule("tenant", 2);
        let observed = vhost_schedule("tenant", 3);
        let impact = admitted_model_step(
            &mut state,
            &before,
            &DomainWrites::between(Some(&before), Some(&after)),
        );
        let observation = |state: &StateMachineData| ConsensusCommand::UpdatePartitionTopology {
            tenure: LeaderTenure {
                leader_id: ClusterNodeName::parse("node-1").assured("valid fixture node"),
                term: 0,
            },
            change: schedule_change(state, "tenant", Some(&observed)),
        };

        let proposal = observation(&state);
        let deferred = apply_consensus_command(&mut state, &proposal);
        assert_eq!(
            deferred.response,
            ConsensusResponse::Conflict(ConsensusConflict::PartitionTopologyCommitPending {
                domain: domain("tenant"),
            }),
        );
        assert!(!deferred.schedule_changed);
        assert_eq!(state.schedule.scheduled(&domain("tenant")), Some(before));

        let change = captured_inputs(&state, "tenant").model_change(Some(&after));
        let transaction = advance_model_step(&mut state, impact, change)
            .result
            .expect("the admitted step retains the schedule it read");
        assert!(matches!(transaction.state, TransactionState::Committing(_)));

        let proposal = observation(&state);
        let applied = apply_consensus_command(&mut state, &proposal);
        assert_eq!(applied.response, ConsensusResponse::Applied);
        assert_eq!(state.schedule.scheduled(&domain("tenant")), Some(observed));
    }

    #[test]
    fn automatic_schedule_publication_rejects_a_stale_leader_tenure() {
        let proposed = scheduled_domain("tenant");
        let mut state = StateMachineData::default();
        let change = schedule_change(&state, "tenant", Some(&proposed));
        let applied = apply_consensus_command_at(
            &mut state,
            &ConsensusCommand::ApplyAutomaticDomainSchedule {
                fence: AutomaticScheduleFence {
                    leader_tenure: LeaderTenure {
                        leader_id: ClusterNodeName::parse("node-1")
                            .assured("the test node name is valid"),
                        term: 7,
                    },
                },
                change,
            },
            AppliedEntryContext { leader_term: 8 },
        );

        assert_eq!(
            applied.response,
            ConsensusResponse::Conflict(ConsensusConflict::Reason(
                "automatic schedule decision leader tenure changed".to_string()
            ))
        );
        assert!(scheduled_domains(&state).is_empty());
        assert!(!applied.schedule_changed);
    }

    /// The leadership of node-1 in `term`, which holds the planned moves the tests propose.
    fn held_under(term: u64) -> LeaderTenure {
        LeaderTenure {
            leader_id: ClusterNodeName::parse("node-1").assured("the test node name is valid"),
            term,
        }
    }

    #[test]
    fn a_planned_move_commits_only_under_the_leadership_that_holds_it() {
        let proposed = scheduled_domain("tenant");
        for (applied_under, commits) in [(6, false), (7, true), (8, false)] {
            let mut state = StateMachineData::default();
            let change = schedule_change(&state, "tenant", Some(&proposed));
            let applied = apply_consensus_command_at(
                &mut state,
                &ConsensusCommand::ChangeDomainSchedule {
                    change,
                    mutation: None,
                    tenure: Some(held_under(7)),
                },
                AppliedEntryContext {
                    leader_term: applied_under,
                },
            );

            if commits {
                assert_eq!(applied.response, ConsensusResponse::Applied);
                assert_eq!(
                    state.schedule.scheduled(&domain("tenant")).as_ref(),
                    Some(&proposed)
                );
                assert!(applied.schedule_changed);
            } else {
                assert_eq!(
                    applied.response,
                    ConsensusResponse::Conflict(ConsensusConflict::Reason(
                        "the leadership that took the hold of this planned move (term 7) ended \
                         before the move was committed"
                            .to_string()
                    ))
                );
                assert!(state.schedule.scheduled(&domain("tenant")).is_none());
                assert!(!applied.schedule_changed);
            }
        }
    }

    #[test]
    fn a_transaction_step_of_a_planned_move_commits_only_under_the_leadership_that_holds_it() {
        let before = vhost_schedule("tenant", 1);
        let after = vhost_schedule("tenant", 2);
        let mut state = StateMachineData::default();
        let writes = DomainWrites::between(Some(&before), Some(&after));
        let impact = admitted_model_step(&mut state, &before, &writes);
        let change = captured_inputs(&state, "tenant").model_change(Some(&after));
        let proposal = model_step_proposal(impact, change, Some(held_under(7)));

        let refused = apply_consensus_command_at(
            &mut state,
            &proposal,
            AppliedEntryContext { leader_term: 8 },
        );
        let ConsensusResponse::Transaction(response) = refused.response else {
            panic!("a transaction step answers with a transaction response");
        };
        let error = response
            .result
            .expect_err("a later leadership's entry cannot commit the move");
        assert!(
            matches!(
                &error,
                TransactionMutationError::StepConflict { id, reason }
                    if id == "tx-1"
                        && reason == "the leadership that took the hold of this planned move (term 7) \
                                      ended before the move was committed"
            ),
            "{error}"
        );
        assert_eq!(
            state.schedule.scheduled(&domain("tenant")).as_ref(),
            Some(&before)
        );

        let committed = apply_consensus_command_at(
            &mut state,
            &proposal,
            AppliedEntryContext { leader_term: 7 },
        );
        let ConsensusResponse::Transaction(response) = committed.response else {
            panic!("a transaction step answers with a transaction response");
        };
        response
            .result
            .expect("the leadership that holds the move commits it");
        assert_eq!(
            state.schedule.scheduled(&domain("tenant")).as_ref(),
            Some(&after)
        );

        // A later leader that proposes the recorded step again finds it recorded, whatever its own
        // leadership is.
        let ConsensusCommand::AdvanceTransactionCommit { tenure, .. } = &proposal else {
            panic!("the proposal advances the transaction's commit");
        };
        assert_eq!(tenure, &Some(held_under(7)));
        let mut repeated = proposal.clone();
        let ConsensusCommand::AdvanceTransactionCommit { tenure, .. } = &mut repeated else {
            panic!("the proposal advances the transaction's commit");
        };
        *tenure = Some(held_under(9));
        let repeated = apply_consensus_command_at(
            &mut state,
            &repeated,
            AppliedEntryContext { leader_term: 9 },
        );
        let ConsensusResponse::Transaction(response) = repeated.response else {
            panic!("a transaction step answers with a transaction response");
        };
        response
            .result
            .expect("the recorded step is recognized under a later leadership");
        assert_eq!(
            state.schedule.scheduled(&domain("tenant")).as_ref(),
            Some(&after)
        );
    }

    #[test]
    fn automatic_schedule_publication_ignores_an_unrelated_state_change() {
        let proposed = scheduled_domain("tenant");
        let mut state = StateMachineData::default();
        let change = schedule_change(&state, "tenant", Some(&proposed));
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::InitializeUserDirectory {
                user: Box::new(UserRecord {
                    labels: nervix_models::EntityLabels::default(),
                    name: UserName::parse("unrelated_user").assured("the test user name is valid"),
                    password_credential: nervix_models::PasswordCredential::from_parts(
                        210000, [171; 16], [171; 64],
                    )
                    .assured("the fixed credential has a bounded iteration count"),
                    status: nervix_models::UserAccessStatus::Enabled,
                }),
            },
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::SetNodeCordoned {
                node_id: ClusterNodeName::parse("nonmember").assured("the test node name is valid"),
                cordoned: true,
            },
        );
        let applied = apply_consensus_command_at(
            &mut state,
            &ConsensusCommand::ApplyAutomaticDomainSchedule {
                fence: AutomaticScheduleFence {
                    leader_tenure: LeaderTenure {
                        leader_id: ClusterNodeName::parse("node-1")
                            .assured("the test node name is valid"),
                        term: 7,
                    },
                },
                change,
            },
            AppliedEntryContext { leader_term: 7 },
        );

        assert_eq!(applied.response, ConsensusResponse::Applied);
        assert_eq!(scheduled_domains(&state), vec!["tenant"]);
        assert!(applied.schedule_changed);
    }

    #[test]
    fn automatic_schedule_publication_applies_a_current_fence() {
        let proposed = scheduled_domain("tenant");
        let mut state = StateMachineData::default();
        let change = schedule_change(&state, "tenant", Some(&proposed));
        let applied = apply_consensus_command_at(
            &mut state,
            &ConsensusCommand::ApplyAutomaticDomainSchedule {
                fence: AutomaticScheduleFence {
                    leader_tenure: LeaderTenure {
                        leader_id: ClusterNodeName::parse("node-1")
                            .assured("the test node name is valid"),
                        term: 7,
                    },
                },
                change,
            },
            AppliedEntryContext { leader_term: 7 },
        );

        assert_eq!(applied.response, ConsensusResponse::Applied);
        assert_eq!(state.schedule.scheduled(&domain("tenant")), Some(proposed));
        assert!(applied.schedule_changed);
    }

    #[test]
    fn runtime_revision_advances_only_for_runtime_state_changes() {
        let mut state = StateMachineData::default();
        let domain_change = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PutDomain {
                domain: Box::new(running_domain_state("tenant")),
                mutation: None,
            },
        );
        state.record_runtime_revision(41, &domain_change, false);
        assert_eq!(state.runtime_revision, 41);

        let user_change = apply_consensus_command(
            &mut state,
            &ConsensusCommand::InitializeUserDirectory {
                user: Box::new(UserRecord {
                    labels: nervix_models::EntityLabels::default(),
                    name: UserName::parse("app_user").expect("valid user name"),
                    password_credential: nervix_models::PasswordCredential::from_parts(
                        210000, [51; 16], [51; 64],
                    )
                    .assured("the fixed credential has a bounded iteration count"),
                    status: nervix_models::UserAccessStatus::Enabled,
                }),
            },
        );
        state.record_runtime_revision(42, &user_change, false);
        assert_eq!(state.runtime_revision, 41);

        let first = mqtt_domain("tenant", "orders");
        let moved_unit = first
            .nodes()
            .next()
            .and_then(|placed| {
                placed
                    .placement
                    .units
                    .keys()
                    .next()
                    .map(|unit| nervix_models::NodeUnitRef::new(placed.identity(), *unit))
            })
            .assured("mqtt_domain places one ingestor unit");
        let change = schedule_change(&state, "tenant", Some(&first));
        let changed = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change,
                mutation: None,
            },
        );
        state.record_runtime_revision(43, &changed, false);
        assert_eq!(state.runtime_revision, 43);

        let placement_only = AppliedConsensusCommand::applied(StateMachineChanges {
            placement_changed: true,
            ..StateMachineChanges::default()
        });
        state.record_runtime_revision(44, &placement_only, false);
        assert_eq!(
            state.runtime_revision, 43,
            "an unrelated node return does not invalidate an inspection continuation"
        );
        state.record_runtime_revision(45, &placement_only, true);
        assert_eq!(
            state.runtime_revision, 45,
            "an owner's new checkpoint history wakes the runtime installer"
        );

        let move_id = nervix_models::MoveId::from_u128(1);
        let begin_inputs = state.domain_planning_inputs(&domain("tenant"));
        let unit_move = nervix_models::UnitMove {
            id: move_id,
            kind: nervix_models::MoveKind::Planned,
            source: nervix_models::NodeRun {
                node: mqtt_owner(),
                incarnation: ClusterNodeIncarnation::new(1),
            },
            destination: Some(nervix_models::NodeRun {
                node: ClusterNodeName::parse("node-2").assured("a valid node name"),
                incarnation: ClusterNodeIncarnation::new(2),
            }),
            planned_against: begin_inputs.unit_generation(&moved_unit),
            origin: None,
        };
        let mut begin_moves = BTreeMap::new();
        begin_moves.insert(
            moved_unit.clone(),
            nervix_models::MoveWrite::Begin(Box::new(unit_move)),
        );
        let begin_change = begin_inputs.move_step_change(nervix_models::DomainWrites {
            models: nervix_models::ModelsWrite::Keep,
            units: BTreeMap::new(),
            moves: begin_moves,
        });
        let begun = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: Box::new(begin_change),
                mutation: None,
            },
        );
        assert!(matches!(begun.response, ConsensusResponse::Applied));
        assert!(begun.moves_changed);
        assert!(!begun.schedule_changed);
        state.record_runtime_revision(46, &begun, false);
        assert_eq!(
            state.runtime_revision, 45,
            "recording a move's beginning alters nothing the runtime installs"
        );

        let end_inputs = state.domain_planning_inputs(&domain("tenant"));
        let mut end_moves = BTreeMap::new();
        end_moves.insert(
            moved_unit,
            nervix_models::MoveWrite::End {
                id: move_id,
                from: nervix_models::MovePhase::Preparing,
            },
        );
        let end_change = end_inputs.move_step_change(nervix_models::DomainWrites {
            models: nervix_models::ModelsWrite::Keep,
            units: BTreeMap::new(),
            moves: end_moves,
        });
        let ended = apply_consensus_command(
            &mut state,
            &ConsensusCommand::RecordMoveStep {
                tenure: LeaderTenure::new(mqtt_owner(), 0),
                change: Box::new(end_change),
            },
        );
        assert!(matches!(ended.response, ConsensusResponse::Applied));
        assert!(ended.schedule_changed);
        state.record_runtime_revision(47, &ended, false);
        assert_eq!(
            state.runtime_revision, 47,
            "ending a move wakes the runtime installer to discard any prepared copy"
        );
    }

    /// A domain whose one ingestor, `events`, reads the persistent MQTT topic `topic` with one
    /// instance.
    fn mqtt_domain(raw: &str, topic: &str) -> ScheduledDomain {
        use nervix_models::{
            CreateIngestor, IngestQuiesceMode, IngestorEntity, IngestorInstances, Model,
            MqttIngestMode, MqttIngestor, MqttQos, MqttSession, MqttTopicFilter, MqttTopicIngestor,
            NodeSchedule, ProcessorOutputs, SchemaFingerprint,
        };
        let input = MqttTopicIngestor {
            client: "broker".try_into().assured("a valid client name"),
            topic: MqttTopicFilter::parse(topic).assured("a valid topic filter"),
            instances: IngestorInstances::ONE,
            session: MqttSession::Persistent,
            qos: MqttQos::Qos1,
            mode: MqttIngestMode::NoAck,
            rate_limits: nervix_models::RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        let ingestor = Model::Ingestor(CreateIngestor {
            labels: nervix_models::EntityLabels::default(),
            memory_request: None,
            name: "events".try_into().assured("a valid ingestor name"),
            output_routes: ProcessorOutputs::new(Vec::new()),
            input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source: IngestorEntity::Mqtt(MqttIngestor::Topic(input)),
                codec: "codec".try_into().assured("a valid codec name"),
            }),
            timestamp_source: None,
            error_arms: nervix_models::ErrorArms::NONE,
            filter_where: None,
        });
        let mut node = NodeSchedule::new(ingestor, SchemaFingerprint::from_digest([1; 32]));
        // Its one instance runs on node-1.
        for scheduled in node.placement.units.values_mut() {
            scheduled.primary_node = Some(mqtt_owner());
            scheduled.assigned_nodes = vec![mqtt_owner()];
        }
        ScheduledDomain::new(domain(raw), [node], Vec::new())
    }

    fn mqtt_owner() -> ClusterNodeName {
        ClusterNodeName::parse("node-1").assured("a valid node name")
    }

    #[test]
    fn a_changed_mqtt_topic_owes_a_retirement_that_only_its_own_payment_clears() {
        let mut state = StateMachineData::default();
        let first = mqtt_domain("tenant", "orders");
        let change = schedule_change(&state, "tenant", Some(&first));
        let applied = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change,
                mutation: None,
            },
        );
        assert!(applied.schedule_changed);
        assert!(
            state.schedule.owed_session_retirements().is_empty(),
            "a new ingestor owes nothing"
        );

        let altered = mqtt_domain("tenant", "invoices");
        let change = schedule_change(&state, "tenant", Some(&altered));
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change,
                mutation: None,
            },
        );
        let generation = state
            .schedule
            .models_generation(&domain("tenant"))
            .assured("the domain has Models");
        let owed = state.schedule.owed_session_retirements();
        let debts = owed
            .get(&domain("tenant"))
            .assured("the altered topic leaves the instance's session owing");
        let mut owing = Vec::new();
        for (unit, owed) in debts.iter() {
            owing.push((unit.clone(), owed));
        }
        let unit = nervix_models::NodeUnitRef::new(
            nervix_models::NodeRef::new(
                nervix_models::ModelKind::Ingestor,
                nervix_models::ModelName::try_from("events").assured("a valid model name"),
            ),
            nervix_models::Unit::FIRST_INSTANCE,
        );
        assert_eq!(owing, [(unit.clone(), generation)]);
        assert_eq!(
            state.runtime_state().mqtt_session_retirements,
            owed,
            "every node reads the debts with the runtime state"
        );

        let earlier = nervix_models::RecordGeneration::FIRST;
        let stale = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PayMqttSessionRetirement {
                domain: domain("tenant"),
                unit: unit.clone(),
                generation: earlier,
                payer: mqtt_owner(),
            },
        );
        assert!(
            !stale.schedule_changed,
            "a payment of an earlier debt leaves the later one owed"
        );
        assert!(!state.schedule.owed_session_retirements().is_empty());

        let elsewhere = ClusterNodeName::parse("node-2").assured("a valid node name");
        let left_behind = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PayMqttSessionRetirement {
                domain: domain("tenant"),
                unit: unit.clone(),
                generation,
                payer: elsewhere.clone(),
            },
        );
        assert_eq!(
            left_behind.response,
            ConsensusResponse::Conflict(ConsensusConflict::MqttSessionRetirementPayer {
                payer: elsewhere,
            }),
            "a node the placement does not run the instance on cannot pay its debt"
        );
        assert!(!state.schedule.owed_session_retirements().is_empty());

        let paid = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PayMqttSessionRetirement {
                domain: domain("tenant"),
                unit,
                generation,
                payer: mqtt_owner(),
            },
        );
        assert!(
            paid.schedule_changed,
            "a payment advances the runtime revision"
        );
        assert!(state.schedule.owed_session_retirements().is_empty());
    }

    #[test]
    fn command_execution_identity_retains_one_terminal_outcome() {
        fn execution(
            reference: &nervix_models::CommandExecutionReference,
            owner: UserAccountId,
            domain: DomainName,
            position: Option<TransactionPosition>,
            request_digest: [u8; 32],
        ) -> CommandExecution {
            CommandExecution::applying_at_position(
                reference.clone(),
                owner,
                Some(domain.clone()),
                position,
                request_digest,
                Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
                CommandExecutionEffect::CreateDomain {
                    if_not_exists: true,
                    existed_at_admission: false,
                    state: Box::new(running_domain_state(domain.as_str())),
                },
            )
        }

        fn assert_identity_conflict(
            state: &mut StateMachineData,
            execution: CommandExecution,
            expected_kind: CommandExecutionRequestConflict,
        ) {
            let reference = execution.reference.clone();
            let response = apply_consensus_command(
                state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(execution),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(10),
                },
            );
            assert_eq!(
                response.response,
                ConsensusResponse::Conflict(ConsensusConflict::ExecutionReferenceConflict {
                    reference,
                    kind: expected_kind,
                })
            );
        }

        let reference = command_reference(1);
        let owner = UserAccountId::FIRST;
        let original = execution(&reference, owner, domain("tenant"), None, [7; 32]);
        let mut state = StateMachineData::default();

        for admitted in [original.clone(), original.clone()] {
            let response = apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(admitted),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(10),
                },
            );
            assert!(matches!(response.response, ConsensusResponse::Applied));
        }
        assert_eq!(state.command_executions.len(), 1);

        let conflicting = execution(&reference, owner, domain("tenant"), None, [8; 32]);
        assert_identity_conflict(
            &mut state,
            conflicting,
            CommandExecutionRequestConflict::Content,
        );

        let conflicting = execution(&reference, owner, domain("other_tenant"), None, [7; 32]);
        assert_identity_conflict(
            &mut state,
            conflicting,
            CommandExecutionRequestConflict::Domain,
        );

        let conflicting = execution(
            &reference,
            UserAccountId::FIRST
                .next()
                .assured("the conflicting test account id does not overflow"),
            domain("tenant"),
            None,
            [7; 32],
        );
        assert_identity_conflict(
            &mut state,
            conflicting,
            CommandExecutionRequestConflict::Owner,
        );

        let conflicting = execution(
            &reference,
            owner,
            domain("tenant"),
            Some(TransactionPosition::new(1)),
            [7; 32],
        );
        assert_identity_conflict(
            &mut state,
            conflicting,
            CommandExecutionRequestConflict::Position,
        );

        let result = CommandExecutionResult {
            disposition: CommandExecutionDisposition::Completed {
                already_existed: false,
            },
            message: "created".to_string(),
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        };
        for terminal in [result.clone(), result.clone()] {
            let response = apply_consensus_command(
                &mut state,
                &ConsensusCommand::FinishCommandExecution {
                    reference: reference.clone(),
                    owner,
                    request_digest: [7; 32],
                    at: Timestamp::from_unix_nanos(1_700_000_011_000_000_000),
                    result: Box::new(terminal),
                },
            );
            assert!(matches!(response.response, ConsensusResponse::Applied));
        }
        assert!(matches!(
            &state
                .command_executions
                .get(&reference)
                .verified("the execution was admitted into this record set above")
                .state,
            CommandExecutionState::Finished { .. }
        ));
        assert!(
            state
                .command_executions
                .get(&reference)
                .verified("the execution was finished above")
                .effect()
                .is_none(),
            "finished command state must release its executable effect"
        );

        let retry = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(original.clone()),
                mutation_domains: BTreeSet::new(),
                policy: command_policy(10),
            },
        );
        assert_eq!(retry.response, ConsensusResponse::Applied);
        state
            .transaction_reports
            .insert(crate::transaction_report::test_report_archive(
                "independent-report",
                &domain("tenant"),
                1,
            ))
            .assured("the test report archive is internally consistent");
        let retained_reports = state.transaction_reports.clone();

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ReclaimCommandExecutions {
                finished_before: Timestamp::from_unix_nanos(1_700_000_011_000_000_000),
                retry_fence: Timestamp::from_unix_nanos(1_699_999_999_000_000_000),
            },
        );
        assert!(
            state
                .command_executions
                .get(&reference)
                .verified("the retry fence has not reached this execution reference")
                .is_expired()
        );
        let retained_retry = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(original.clone()),
                mutation_domains: BTreeSet::new(),
                policy: command_policy(10),
            },
        );
        assert_eq!(
            retained_retry.response,
            ConsensusResponse::Conflict(ConsensusConflict::ExecutionReferenceAdmissionRefused {
                reference: reference.clone(),
                refusal: crate::CommandExecutionAdmissionError::Expired,
            })
        );

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ReclaimCommandExecutions {
                finished_before: Timestamp::from_unix_nanos(1_700_000_011_000_000_000),
                retry_fence: Timestamp::from_unix_nanos(1_700_000_020_000_000_000),
            },
        );
        assert!(state.command_executions.get(&reference).is_none());
        assert_eq!(state.transaction_reports, retained_reports);
        let response = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(original),
                mutation_domains: BTreeSet::new(),
                policy: command_policy(10),
            },
        );
        assert_eq!(
            response.response,
            ConsensusResponse::Conflict(ConsensusConflict::ExecutionReferenceAdmissionRefused {
                reference: reference.clone(),
                refusal: crate::CommandExecutionAdmissionError::Expired,
            })
        );
        assert!(state.command_executions.get(&reference).is_none());
    }

    #[test]
    fn domain_mutation_ownership_joins_conflicts_releases_and_fences() {
        fn execution(
            reference: u64,
            owner: UserAccountId,
            domain: &DomainName,
            request_digest: [u8; 32],
        ) -> CommandExecution {
            CommandExecution::applying(
                command_reference(reference),
                owner,
                Some(domain.clone()),
                request_digest,
                Timestamp::from_unix_nanos(1),
                CommandExecutionEffect::CreateDomain {
                    if_not_exists: true,
                    existed_at_admission: false,
                    state: Box::new(running_domain_state(domain.as_str())),
                },
            )
        }

        let tenant = domain("tenant");
        let independent = domain("independent");
        let owner = UserAccountId::FIRST;
        let first = execution(1, owner, &tenant, [1; 32]);
        let second = execution(2, owner, &tenant, [2; 32]);
        let mutation_domains = BTreeSet::from([tenant.clone()]);
        let mut state = StateMachineData {
            last_applied_log_id: Some(LogIdOf::new(committed_leader(1), 11)),
            ..Default::default()
        };

        for admitted in [first.clone(), first.clone()] {
            let response = apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(admitted),
                    mutation_domains: mutation_domains.clone(),
                    policy: command_policy(10),
                },
            );
            assert_eq!(response.response, ConsensusResponse::Applied);
        }
        let first_lease = state
            .command_executions
            .get(&first.reference)
            .and_then(|execution| execution.domain_mutation(&tenant))
            .cloned()
            .verified("the admitted execution owns its requested domain mutation");
        assert_eq!(first_lease.recovery_fence().revision(), 11);
        assert_eq!(state.domain_mutations.get(&tenant), Some(&first_lease));

        let conflict = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(second.clone()),
                mutation_domains: mutation_domains.clone(),
                policy: command_policy(10),
            },
        );
        assert!(matches!(
            conflict.response,
            ConsensusResponse::Conflict(ConsensusConflict::Reason(reason))
                if reason.contains(&format!("mutation is owned by command '{}'", first.reference))
        ));
        assert!(!state.command_executions.contains_key(&second.reference));

        let blocked = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PutDomain {
                domain: Box::new(running_domain_state("tenant")),
                mutation: None,
            },
        );
        assert!(matches!(blocked.response, ConsensusResponse::Conflict(_)));
        let blocked_lifecycle = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PauseDomain {
                domain_id: tenant.clone(),
                mutation: None,
            },
        );
        assert!(matches!(
            blocked_lifecycle.response,
            ConsensusResponse::Conflict(_)
        ));
        let change = schedule_change(&state, "tenant", Some(&scheduled_domain("tenant")));
        let blocked_schedule = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change,
                mutation: None,
            },
        );
        assert!(matches!(
            blocked_schedule.response,
            ConsensusResponse::Conflict(_)
        ));

        let dynamic = execution(3, owner, &tenant, [3; 32]);
        let admitted_dynamic = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(dynamic.clone()),
                mutation_domains: BTreeSet::new(),
                policy: command_policy(10),
            },
        );
        assert_eq!(admitted_dynamic.response, ConsensusResponse::Applied);
        let blocked_dynamic = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AcquireCommandDomainMutation {
                reference: dynamic.reference,
                owner,
                request_digest: [3; 32],
                domain: tenant.clone(),
            },
        );
        assert!(matches!(
            blocked_dynamic.response,
            ConsensusResponse::Conflict(_)
        ));

        let authorized = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PutDomain {
                domain: Box::new(running_domain_state("tenant")),
                mutation: Some(Box::new(first_lease.clone())),
            },
        );
        assert_eq!(authorized.response, ConsensusResponse::Applied);
        let independent_write = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PutDomain {
                domain: Box::new(running_domain_state("independent")),
                mutation: None,
            },
        );
        assert_eq!(independent_write.response, ConsensusResponse::Applied);
        assert!(state.domains.contains_key(&independent));
        let resource_write = apply_consensus_command(
            &mut state,
            &ConsensusCommand::CreateResourceCatalog {
                labels: EntityLabels::default(),
                domain: tenant.clone(),
                identifier: ResourceName::parse("bundle")
                    .assured("the resource name is an accepted literal"),
            },
        );
        assert_eq!(resource_write.response, ConsensusResponse::Applied);

        let finished = apply_consensus_command(
            &mut state,
            &ConsensusCommand::FinishCommandExecution {
                reference: first.reference.clone(),
                owner,
                request_digest: [1; 32],
                at: Timestamp::from_unix_nanos(2),
                result: Box::new(CommandExecutionResult {
                    disposition: CommandExecutionDisposition::Completed {
                        already_existed: false,
                    },
                    message: "finished".to_string(),
                    diagnostics: Vec::new(),
                    statements: Vec::new(),
                    transaction: None,
                    transaction_admission: None,
                    backup: None,
                    restore: None,
                    drop_report: None,
                    stop_report: None,
                    memory_warnings: None,
                }),
            },
        );
        assert_eq!(finished.response, ConsensusResponse::Applied);
        assert!(!state.domain_mutations.contains_key(&tenant));

        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(2), 20));
        let acquired = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(second.clone()),
                mutation_domains,
                policy: command_policy(10),
            },
        );
        assert_eq!(acquired.response, ConsensusResponse::Applied);
        let second_lease = state
            .command_executions
            .get(&second.reference)
            .and_then(|execution| execution.domain_mutation(&tenant))
            .verified("the succeeding execution owns the released domain mutation");
        assert_eq!(second_lease.recovery_fence().revision(), 20);
        assert_ne!(second_lease, &first_lease);

        let stale = apply_consensus_command(
            &mut state,
            &ConsensusCommand::PutDomain {
                domain: Box::new(running_domain_state("tenant")),
                mutation: Some(Box::new(first_lease)),
            },
        );
        assert!(matches!(stale.response, ConsensusResponse::Conflict(_)));
    }

    #[test]
    fn command_releases_one_domain_mutation_while_it_keeps_applying() {
        let owner = UserAccountId::FIRST;
        let first_domain = domain("first_domain");
        let second_domain = domain("second_domain");
        let execution = CommandExecution::applying(
            command_reference(99),
            owner,
            Some(first_domain.clone()),
            [9; 32],
            Timestamp::from_unix_nanos(1),
            CommandExecutionEffect::CreateDomain {
                if_not_exists: true,
                existed_at_admission: false,
                state: Box::new(running_domain_state(first_domain.as_str())),
            },
        );
        let mut state = StateMachineData {
            last_applied_log_id: Some(LogIdOf::new(committed_leader(1), 11)),
            ..Default::default()
        };
        let admitted = apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(execution.clone()),
                mutation_domains: BTreeSet::from([first_domain.clone(), second_domain.clone()]),
                policy: command_policy(10),
            },
        );
        assert_eq!(admitted.response, ConsensusResponse::Applied);
        let release = ConsensusCommand::ReleaseCommandDomainMutation {
            reference: execution.reference.clone(),
            owner,
            request_digest: [9; 32],
            domain: first_domain.clone(),
        };
        for _ in 0..2 {
            let response = apply_consensus_command(&mut state, &release);
            assert_eq!(response.response, ConsensusResponse::Applied);
        }
        assert!(!state.domain_mutations.contains_key(&first_domain));
        assert!(state.domain_mutations.contains_key(&second_domain));
        let applying = state
            .command_executions
            .get(&execution.reference)
            .assured("the admitted command remains present");
        assert!(applying.is_applying());
        assert!(applying.domain_mutation(&first_domain).is_none());
        assert!(applying.domain_mutation(&second_domain).is_some());
        let unauthorized = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ReleaseCommandDomainMutation {
                reference: execution.reference,
                owner,
                request_digest: [8; 32],
                domain: second_domain.clone(),
            },
        );
        assert!(matches!(
            unauthorized.response,
            ConsensusResponse::Conflict(_)
        ));
        assert!(state.domain_mutations.contains_key(&second_domain));
    }

    #[test]
    fn transaction_append_identity_and_position_are_exact() {
        let owner = UserAccountId::FIRST;
        let domain_id = domain("tenant");
        let mut transaction = ReplicatedTransaction::open(
            "tx-append".to_string(),
            domain_id.clone(),
            owner,
            transaction_activity(1),
        );
        let limits = TransactionQueueLimits {
            max_statements: 4,
            max_source_bytes: 1024,
        };
        let first = TransactionStatement::test_admitted(TransactionStatementRequest {
            request_reference: nervix_models::CommandExecutionReference::parse("append-1")
                .assured("the test append reference contains only admitted characters"),
            expected_position: 0,
            source: "STOP".to_string(),
            statement: Statement::StopDomain(nervix_models::StopDomain::default()),
        });
        transaction
            .queue(
                owner,
                &domain_id,
                transaction_activity(2),
                2,
                first.clone(),
                limits,
            )
            .assured("the first append has the transaction owner, domain, and position");
        transaction
            .queue(
                owner,
                &domain_id,
                transaction_activity(3),
                3,
                first.clone(),
                limits,
            )
            .assured("an exact duplicate joins the append already admitted above");
        assert_eq!(transaction.statements.len(), 1);
        assert_eq!(
            transaction.last_activity_at(),
            Timestamp::from_unix_nanos(2)
        );
        assert_eq!(
            transaction
                .queue_admission(owner, &domain_id, &first.request, limits)
                .assured("the exact request returns its retained admission"),
            crate::TransactionQueueAdmission::Existing(first.admission.clone())
        );

        let mut changed = first;
        changed.request.source = "STOP;".to_string();
        assert!(matches!(
            transaction
                .queue(
                    owner,
                    &domain_id,
                    transaction_activity(4),
                    4,
                    changed,
                    limits,
                )
                .as_ref()
                .map_err(Report::current_context),
            Err(TransactionMutationError::RequestConflict { .. })
        ));
        assert_eq!(
            transaction.last_activity_at(),
            Timestamp::from_unix_nanos(2)
        );

        let mut second = TransactionStatement::test_admitted(TransactionStatementRequest {
            request_reference: nervix_models::CommandExecutionReference::parse("append-2")
                .assured("the test append reference contains only admitted characters"),
            expected_position: 0,
            source: "STOP".to_string(),
            statement: Statement::StopDomain(nervix_models::StopDomain::default()),
        });
        assert!(matches!(
            transaction
                .queue(
                    owner,
                    &domain_id,
                    transaction_activity(5),
                    5,
                    second.clone(),
                    limits,
                )
                .as_ref()
                .map_err(Report::current_context),
            Err(TransactionMutationError::PositionConflict {
                expected: 0,
                actual: 1,
                ..
            })
        ));
        assert_eq!(
            transaction.last_activity_at(),
            Timestamp::from_unix_nanos(2)
        );
        second.request.expected_position = 1;
        transaction
            .queue(
                owner,
                &domain_id,
                transaction_activity(6),
                6,
                second,
                limits,
            )
            .assured("the corrected append uses the current position and a new reference");
        assert_eq!(transaction.statements.len(), 2);
    }

    #[test]
    fn transaction_tombstone_retention_starts_at_the_terminal_decision_inclusively() {
        let owner = UserAccountId::FIRST;
        let mut transaction = ReplicatedTransaction::open(
            "retained".to_string(),
            domain("tenant"),
            owner,
            transaction_activity(1),
        );
        transaction
            .revert(owner, transaction_activity(2), 7)
            .assured("the open test transaction can be reverted");
        let TransactionState::Finished(finished) = &transaction.state else {
            panic!("revert must make the test transaction terminal");
        };
        assert_eq!(finished.finished_at, Timestamp::from_unix_nanos(2));

        let mut state = StateMachineData::default();
        state
            .transactions
            .insert(transaction.id.clone(), transaction);
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::RemoveFinishedTransactions {
                finished_before: Timestamp::from_unix_nanos(1),
            },
        );
        assert!(state.transactions.contains_key("retained"));
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::RemoveFinishedTransactions {
                finished_before: Timestamp::from_unix_nanos(2),
            },
        );
        assert!(!state.transactions.contains_key("retained"));
    }

    fn vhost_schedule(raw: &str, tls_version: u64) -> ScheduledDomain {
        let vhost = nervix_models::Model::Vhost(nervix_models::CreateVhost {
            labels: Default::default(),
            name: nervix_models::VhostName::try_from("edge").expect("valid vhost name"),
            hostnames: vec!["edge.example.com".to_string()],
            tls: Some(nervix_models::VhostTlsResource {
                resource: ResourceName::try_from("tls_bundle").expect("valid resource name"),
                version: tls_version,
            }),
        });
        ScheduledDomain::new(
            domain(raw),
            vec![nervix_models::NodeSchedule::new(
                vhost,
                nervix_models::SchemaFingerprint::from_digest([1; 32]),
            )],
            Vec::new(),
        )
    }

    /// A domain of one relay, which runs on `owner`.
    fn relay_schedule(raw: &str, owner: &str) -> ScheduledDomain {
        let relay = nervix_models::Model::Relay(nervix_models::CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: nervix_models::RelayName::parse("events")
                .assured("the test relay is an identifier-shaped literal"),
            schema: nervix_models::SchemaName::parse("event")
                .assured("the test schema is an identifier-shaped literal"),
            buffer: std::num::NonZeroUsize::MIN,
            parametrization: nervix_models::RelayParametrization::Unparametrized,
            materialized_state: None,
        });
        let owner = nervix_models::ClusterNodeName::parse(owner)
            .assured("the test node name is a valid literal");
        ScheduledDomain::new(
            domain(raw),
            vec![
                nervix_models::NodeSchedule::new(
                    relay,
                    nervix_models::SchemaFingerprint::from_digest([1; 32]),
                )
                .placed_on(Some(owner.clone()), vec![owner]),
            ],
            Vec::new(),
        )
    }

    /// Opens `tx-1` with one model mutation and admits its commit, whose one step makes `writes` of
    /// `before`. Answers the impact of the step while it applies.
    fn admitted_model_step(
        state: &mut StateMachineData,
        before: &ScheduledDomain,
        writes: &DomainWrites,
    ) -> nervix_models::ExecutionStepImpactReport {
        let owner = UserAccountId::FIRST;
        let domain_id = domain("tenant");
        state
            .domains
            .insert(domain_id.clone(), running_domain_state("tenant"));
        state.schedule_domain(&domain_id, Some(before));
        apply_consensus_command(
            state,
            &ConsensusCommand::OpenTransaction {
                transaction: Box::new(ReplicatedTransaction::open(
                    "tx-1".to_string(),
                    domain_id.clone(),
                    owner,
                    transaction_activity(1),
                )),
                max_open_transactions: 4,
            },
        );
        apply_consensus_command(
            state,
            &ConsensusCommand::QueueTransactionStatement {
                id: "tx-1".to_string(),
                owner,
                domain: domain_id.clone(),
                activity: transaction_activity(2),
                statement: Box::new(TransactionStatement::test_admitted(
                    TransactionStatementRequest {
                        request_reference: nervix_models::CommandExecutionReference::parse(
                            "request-rebind".to_string(),
                        )
                        .assured("the test reference uses accepted characters"),
                        expected_position: 0,
                        source: "rebind".to_string(),
                        statement: Statement::Drop(nervix_models::DropModel {
                            kind: nervix_models::ModelKind::Vhost,
                            name: nervix_models::ModelName::try_from("edge")
                                .expect("valid model name"),
                        }),
                    },
                )),
                report: Box::new(crate::transaction_report::test_report_archive(
                    "tx-1", &domain_id, 1,
                )),
                limits: TransactionQueueLimits {
                    max_statements: 4,
                    max_source_bytes: 1024,
                },
            },
        );
        let report = crate::transaction_report::test_report_archive("tx-1", &domain_id, 1);
        let mut decision = crate::transaction::test_commit_plan("tx-1", 1);
        decision.steps[0].kind = crate::transaction::test_schedule_step(writes);
        let plan = crate::transaction_plan::test_admission_plan(state, &domain_id, decision);
        let mut step_impact = plan.decision().steps[0].impact.clone();
        *step_impact.actual_mut() = nervix_models::ActualExecutionStepImpact::applying();
        apply_consensus_command(
            state,
            &ConsensusCommand::StartTransactionCommit {
                id: "tx-1".to_string(),
                owner,
                activity: transaction_activity(3),
                expected_preview: report.identity().clone(),
                report: Box::new(report),
                plan: Box::new(plan),
            },
        );
        step_impact
    }

    /// The proposal that applies `change` as the admitted step of `tx-1`, with `impact`, and that
    /// `tenure` holds when the step commits a planned move.
    fn model_step_proposal(
        impact: nervix_models::ExecutionStepImpactReport,
        change: DomainChange,
        tenure: Option<LeaderTenure>,
    ) -> ConsensusCommand {
        ConsensusCommand::AdvanceTransactionCommit {
            id: "tx-1".to_string(),
            expected_next_statement: 0,
            next_statement: 1,
            at: nervix_models::Timestamp::from_unix_nanos(4),
            result: Box::new(TransactionStepResult {
                published_drop: None,
                impact,
                result: TransactionCommandResult {
                    success: true,
                    message: "rebound".to_string(),
                    diagnostics: Vec::new(),
                    already_existed: false,
                    admission: None,
                },
            }),
            effect: Some(Box::new(TransactionStepEffect::ChangeDomainSchedule {
                change: Box::new(change),
            })),
            completion: Some(TransactionOutcome::Committed),
            tenure,
        }
    }

    /// Applies `change` as the admitted step of `tx-1`, with `impact`.
    fn advance_model_step(
        state: &mut StateMachineData,
        impact: nervix_models::ExecutionStepImpactReport,
        change: DomainChange,
    ) -> super::TransactionMutationResponse {
        let advanced = apply_consensus_command(state, &model_step_proposal(impact, change, None));
        let ConsensusResponse::Transaction(response) = advanced.response else {
            panic!("a transaction step answers with a transaction response");
        };
        *response
    }

    /// Opens `tx-1` with one model mutation and applies its step, which replaces `before` with
    /// `after`, leaving the step applying.
    fn applying_model_step(
        state: &mut StateMachineData,
        before: &ScheduledDomain,
        after: &ScheduledDomain,
    ) {
        let writes = DomainWrites::between(Some(before), Some(after));
        let impact = admitted_model_step(state, before, &writes);
        let change = captured_inputs(state, "tenant").model_change(Some(after));
        advance_model_step(state, impact, change)
            .result
            .expect("the model step applies against the captured schedule");
        assert_eq!(
            state.schedule.scheduled(&domain("tenant")).as_ref(),
            Some(after)
        );
    }

    /// What putting back the schedule the applying step of `tx-1` found reads of the domain as it is
    /// in `state`.
    fn rollback_reads_of_applying_step(state: &StateMachineData) -> super::DomainReads {
        let transaction = state
            .transactions
            .get("tx-1")
            .verified("the model step of this transaction is applying");
        let TransactionState::Committing(progress) = &transaction.state else {
            panic!("the transaction must still be committing");
        };
        let preceding = progress
            .applying
            .as_ref()
            .and_then(|applying| applying.preceding.as_deref())
            .verified("the applied model step records the schedule it found");
        captured_inputs(state, "tenant").rollback_reads(preceding)
    }

    /// Ends the applying step of `tx-1` as rolled back, with `reads` as the domain its rollback was
    /// decided from.
    fn roll_back_applying_step(
        state: &mut StateMachineData,
        reads: super::DomainReads,
    ) -> super::AppliedConsensusCommand {
        apply_consensus_command(
            state,
            &ConsensusCommand::CompleteTransactionApplication {
                id: "tx-1".to_string(),
                expected_next_statement: 0,
                at: nervix_models::Timestamp::from_unix_nanos(5),
                actual: Box::new(nervix_models::ActualExecutionStepImpact::applying()),
                outcome: TransactionApplicationOutcome::RolledBack {
                    error: "listener failed".to_string(),
                    reads: Box::new(reads),
                },
            },
        )
    }

    /// The domain `scheduled` with one more Model, as another change of its Models leaves it.
    fn with_one_more_vhost(mut scheduled: ScheduledDomain) -> ScheduledDomain {
        let added = nervix_models::Model::Vhost(nervix_models::CreateVhost {
            labels: Default::default(),
            name: nervix_models::VhostName::try_from("other").expect("valid vhost name"),
            hostnames: vec!["other.example.com".to_string()],
            tls: None,
        });
        let node = nervix_models::ScheduledNode::new(
            added,
            nervix_models::SchemaFingerprint::from_digest([1; 32]),
        );
        scheduled.schedule.nodes.insert(node.identity(), node);
        scheduled
    }

    #[test]
    fn a_transaction_step_that_reads_less_than_it_was_admitted_with_is_refused_whole() {
        let before = relay_schedule("tenant", "node-1");
        let after = relay_schedule("tenant", "node-2");
        let writes = DomainWrites::between(Some(&before), Some(&after));
        let mut state = StateMachineData::default();
        let impact = admitted_model_step(&mut state, &before, &writes);
        let unread = DomainChange {
            reads: captured_inputs(&state, "tenant").planning_reads(),
            writes,
        };
        let admitted = state.clone();

        let refused = advance_model_step(&mut state, impact, unread)
            .result
            .expect_err("a step makes its change from what it was admitted with");

        assert!(
            matches!(
                &refused,
                TransactionMutationError::InvalidStepResult { id } if id == "tx-1"
            ),
            "{refused:?}"
        );
        assert_eq!(state, admitted);
    }

    /// The relay of `scheduled`, placed on `destination` under the ownership transition of move
    /// `id`, as the step of a transaction that moves it leaves it.
    fn relay_switched_to(
        scheduled: &ScheduledDomain,
        id: nervix_models::MoveId,
        destination: &str,
    ) -> ScheduledDomain {
        let (unit, _) = scheduled
            .placement
            .units()
            .next()
            .verified("the fixture places its relay");
        let mut after = scheduled.clone();
        let destination = nervix_models::ClusterNodeName::parse(destination)
            .assured("the test node name is a valid literal");
        let placed = after
            .placement
            .unit_mut(&unit)
            .verified("the fixture places its relay");
        let source = placed
            .primary_node
            .clone()
            .verified("the fixture's relay runs on a node");
        placed.primary_node = Some(destination.clone());
        placed.assigned_nodes = vec![destination.clone()];
        placed.ownership_transition = Some(nervix_models::OwnershipTransition {
            id: id.transition_id(),
            source,
            destination,
            state_recovery: nervix_models::OwnershipStateRecoveryOutcome::Complete,
            resets: Vec::new(),
        });
        after
    }

    #[test]
    fn a_transaction_step_switches_the_move_that_carries_its_units_and_adds_nothing_else() {
        let before = relay_schedule("tenant", "node-1");
        let id = nervix_models::MoveId::from_u128(9);
        let after = relay_switched_to(&before, id, "node-2");
        let writes = DomainWrites::between(Some(&before), Some(&after));
        let mut state = StateMachineData::default();
        let impact = admitted_model_step(&mut state, &before, &writes);
        let (unit, _) = before
            .placement
            .units()
            .next()
            .verified("the fixture places its relay");
        let run = |raw: &str| nervix_models::NodeRun {
            node: nervix_models::ClusterNodeName::parse(raw)
                .assured("the test node name is a valid literal"),
            incarnation: ClusterNodeIncarnation::new(1),
        };
        let unit_move = nervix_models::UnitMove {
            id,
            kind: nervix_models::MoveKind::Planned,
            source: run("node-1"),
            destination: Some(run("node-2")),
            planned_against: None,
            origin: None,
        };
        // The step's change is planned before the move that carries the relay begins.
        let planned = captured_inputs(&state, "tenant").model_change(Some(&after));
        let begin = captured_inputs(&state, "tenant").move_step_change(DomainWrites {
            models: nervix_models::ModelsWrite::Keep,
            units: BTreeMap::new(),
            moves: BTreeMap::from([(
                unit.clone(),
                nervix_models::MoveWrite::Begin(Box::new(unit_move.clone())),
            )]),
        });
        // The step's handoff records the begin under the transaction's own domain mutation.
        let mutation = state
            .domain_mutations
            .get(&domain("tenant"))
            .verified("the committing transaction holds its domain's mutation")
            .clone();
        let begun = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: Box::new(begin),
                mutation: Some(Box::new(mutation)),
            },
        );
        assert_eq!(begun.response, ConsensusResponse::Applied);
        let admitted = state.clone();

        // A step that also ends the move adds what its plan never admitted.
        let mut ending = planned.clone();
        ending.writes.moves.insert(
            unit.clone(),
            nervix_models::MoveWrite::End {
                id,
                from: nervix_models::MovePhase::Preparing,
            },
        );
        let refused = advance_model_step(&mut state, impact.clone(), ending)
            .result
            .expect_err("a step writes no more than its plan and the switch of its move");
        assert!(
            matches!(
                &refused,
                TransactionMutationError::InvalidStepResult { id } if id == "tx-1"
            ),
            "{refused:?}"
        );
        assert_eq!(state, admitted);

        let mut switching = planned;
        switching.writes.moves.insert(
            unit.clone(),
            nervix_models::MoveWrite::Switch(Box::new(unit_move)),
        );
        advance_model_step(&mut state, impact, switching)
            .result
            .expect("the step switches the move its plan placed the relay for");
        let record = state
            .schedule
            .unit(&domain("tenant"), &unit)
            .verified("the moved relay stays scheduled");
        assert_eq!(
            record
                .actual
                .primary_node
                .as_ref()
                .map(|node| node.as_str()),
            Some("node-2")
        );
        let recorded = record
            .moving
            .as_ref()
            .verified("the switch keeps the move recorded until its end");
        assert_eq!(recorded.unit_move.id, id);
        assert_eq!(recorded.phase, nervix_models::MovePhase::Switched);
    }

    #[test]
    fn a_transaction_step_whose_writes_fit_no_schedule_is_refused_whole() {
        let before = relay_schedule("tenant", "node-1");
        let (unit, placed) = before
            .placement
            .units()
            .next()
            .verified("the fixture places its relay");
        let unscheduled = nervix_models::NodeUnitRef::new(
            nervix_models::NodeRef::new(
                unit.node.kind,
                nervix_models::ModelName::parse("missing")
                    .assured("the test entity is an identifier-shaped literal"),
            ),
            unit.unit,
        );
        let writes = DomainWrites {
            models: nervix_models::ModelsWrite::Keep,
            units: BTreeMap::from([(
                unscheduled,
                nervix_models::UnitWrite::Place(Box::new(placed.clone())),
            )]),
            moves: BTreeMap::new(),
        };
        let mut state = StateMachineData::default();
        let impact = admitted_model_step(&mut state, &before, &writes);
        let reads = captured_inputs(&state, "tenant")
            .model_step_reads(&writes, &nervix_models::ChangeDependencies::default());
        let admitted = state.clone();

        let refused = advance_model_step(&mut state, impact, DomainChange { reads, writes })
            .result
            .expect_err("a unit of a node the Models do not schedule cannot be placed");

        assert!(
            matches!(
                &refused,
                TransactionMutationError::StepConflict { id, reason }
                    if id == "tx-1" && reason.contains("missing")
            ),
            "{refused:?}"
        );
        assert_eq!(state, admitted);
    }

    #[test]
    fn transaction_step_validation_reports_exact_mutation_refusals() {
        let missing =
            super::mutate_transaction(&mut StateMachineData::default(), "missing", |_| Ok(()))
                .expect_err("an unknown transaction cannot be mutated");
        assert!(matches!(
            missing.current_context(),
            TransactionMutationError::Unknown { id } if id == "missing"
        ));

        let before = vhost_schedule("tenant", 1);
        let after = vhost_schedule("tenant", 2);
        let mut state = StateMachineData::default();
        applying_model_step(&mut state, &before, &after);
        let transaction = state
            .transactions
            .get("tx-1")
            .expect("transaction remains retained");
        let TransactionState::Committing(progress) = &transaction.state else {
            panic!("the transaction must still be committing");
        };
        let applying = progress.applying.as_ref().expect("the step is applying");
        let effect = applying
            .effect
            .as_ref()
            .expect("the model step has an effect");
        let completion = applying.completion.as_ref();

        let range = super::validate_transaction_step_contract(
            transaction,
            2,
            3,
            &applying.result,
            completion,
        )
        .expect_err("the step cannot address an unqueued statement");
        assert!(matches!(
            range.current_context(),
            TransactionMutationError::EffectMismatch { .. }
        ));
        let completion_mismatch =
            super::validate_transaction_step_contract(transaction, 0, 1, &applying.result, None)
                .expect_err("the last successful step must name its completion");
        assert!(matches!(
            completion_mismatch.current_context(),
            TransactionMutationError::EffectMismatch { .. }
        ));

        let changed_inputs = super::validate_transaction_step_effect(
            &state,
            transaction,
            0,
            1,
            &applying.result,
            effect,
            completion,
        )
        .expect_err("the schedule after applying the step no longer matches its captured inputs");
        assert!(matches!(
            changed_inputs.current_context(),
            TransactionMutationError::StepConflict { .. }
        ));

        let wrong_domain = TransactionStepEffect::ChangeDomainSchedule {
            change: schedule_change(&state, "another", Some(&scheduled_domain("another"))),
        };
        let wrong_effect = super::validate_transaction_step_effect(
            &state,
            transaction,
            0,
            1,
            &applying.result,
            &wrong_domain,
            completion,
        )
        .expect_err("a step cannot publish an effect in another domain");
        assert!(matches!(
            wrong_effect.current_context(),
            TransactionMutationError::EffectMismatch { .. }
        ));

        let owner = UserAccountId::FIRST;
        let domain_id = domain("tenant");
        let mut listing = ReplicatedTransaction::open(
            "listing".to_string(),
            domain_id.clone(),
            owner,
            transaction_activity(1),
        );
        for (position, at, revision) in [(0, 2, 2), (1, 3, 3)] {
            listing
                .queue(
                    owner,
                    &domain_id,
                    transaction_activity(at),
                    revision,
                    TransactionStatement::test_admitted(TransactionStatementRequest {
                        request_reference: nervix_models::CommandExecutionReference::parse(
                            format!("listing.{position}"),
                        )
                        .expect("the test request reference is valid"),
                        expected_position: position,
                        source: "SHOW TRANSACTIONS".to_string(),
                        statement: Statement::ShowTransactions(nervix_models::ShowTransactions),
                    }),
                    TransactionQueueLimits {
                        max_statements: 2,
                        max_source_bytes: 1024,
                    },
                )
                .expect("the test listing statement fits its queue limits");
        }
        let without_effect = super::validate_transaction_step_without_effect(
            &listing,
            0,
            2,
            &applying.result,
            Some(&TransactionOutcome::Committed),
        )
        .expect_err("two read-only statements cannot complete as one no-effect step");
        assert!(matches!(
            without_effect.current_context(),
            TransactionMutationError::EffectMismatch { .. }
        ));

        let mut failed_result = applying.result.clone();
        failed_result.result.success = false;
        failed_result.result.message = "failed".to_string();
        let failed = super::validate_transaction_step_effect(
            &state,
            transaction,
            0,
            1,
            &failed_result,
            effect,
            Some(&TransactionOutcome::Failed {
                failing_step: 0,
                error: "failed".to_string(),
            }),
        )
        .expect_err("a failed command cannot publish a committed effect");
        assert!(matches!(
            failed.current_context(),
            TransactionMutationError::EffectMismatch { .. }
        ));
    }

    #[test]
    fn a_rolled_back_model_step_restores_the_schedule_it_replaced_with_its_failure() {
        let domain_id = domain("tenant");
        let before = vhost_schedule("tenant", 1);
        let after = vhost_schedule("tenant", 2);
        let mut state = StateMachineData::default();
        applying_model_step(&mut state, &before, &after);
        let current = rollback_reads_of_applying_step(&state);

        let applied = roll_back_applying_step(&mut state, current);

        assert!(applied.schedule_changed);
        assert_eq!(state.schedule.scheduled(&domain_id), Some(before));
        let transaction = state.transactions.get("tx-1").expect("tombstone remains");
        assert!(matches!(
            transaction.finished_outcome(),
            Some(TransactionOutcome::Failed {
                failing_step: 0,
                error,
            }) if error == "listener failed"
        ));
    }

    #[test]
    fn a_rollback_planned_against_a_stale_domain_changes_nothing() {
        let domain_id = domain("tenant");
        let before = vhost_schedule("tenant", 1);
        let after = vhost_schedule("tenant", 2);
        let mut state = StateMachineData::default();
        applying_model_step(&mut state, &before, &after);
        let stale = rollback_reads_of_applying_step(&state);
        let since = with_one_more_vhost(after);
        state.schedule_domain(&domain_id, Some(&since));

        let applied = roll_back_applying_step(&mut state, stale);

        let ConsensusResponse::Transaction(response) = applied.response else {
            panic!("a rollback answers with a transaction response");
        };
        assert!(matches!(
            response.result,
            Err(TransactionMutationError::StepConflict { .. })
        ));
        assert_eq!(state.schedule.scheduled(&domain_id), Some(since));
        let transaction = state.transactions.get("tx-1").expect("transaction remains");
        assert!(matches!(transaction.state, TransactionState::Committing(_)));

        let current = rollback_reads_of_applying_step(&state);
        let applied = roll_back_applying_step(&mut state, current);
        assert!(applied.schedule_changed);
        assert_eq!(
            state.schedule.scheduled(&domain_id),
            Some(before),
            "a rollback puts back exactly the schedule its step found"
        );
    }

    #[test]
    fn a_hostname_an_applying_step_gave_up_stays_its_domains_until_the_step_finishes() {
        let before = vhost_schedule("tenant", 1);
        let after = ScheduledDomain::new(domain("tenant"), Vec::new(), Vec::new());
        let mut state = StateMachineData::default();
        applying_model_step(&mut state, &before, &after);
        let edge = nervix_models::VhostName::try_from("edge").expect("valid vhost name");

        let owners = state.transaction_control(&domain("orders")).hostname_owners;
        let claim = ScheduledDomain::new(
            domain("orders"),
            vec![nervix_models::NodeSchedule::new(
                nervix_models::Model::Vhost(nervix_models::CreateVhost {
                    labels: Default::default(),
                    name: nervix_models::VhostName::try_from("front").expect("valid vhost name"),
                    hostnames: vec!["edge.example.com".to_string()],
                    tls: None,
                }),
                nervix_models::SchemaFingerprint::from_digest([1; 32]),
            )],
            Vec::new(),
        );
        let change = captured_inputs(&state, "orders").model_change(Some(&claim));
        let refused = apply_consensus_command(
            &mut state,
            &ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: Box::new(change),
                mutation: None,
            },
        );

        assert_eq!(
            owners.owner_of("edge.example.com"),
            Some(&nervix_models::HostnameOwner {
                domain: domain("tenant"),
                vhost: edge.clone(),
            }),
            "undoing the step would give the hostname back to the domain that gave it up"
        );
        assert!(matches!(
            refused.response,
            ConsensusResponse::Conflict(ConsensusConflict::DomainReads {
                cause: DomainReadConflict::Hostname { owner_domain, owner_vhost, .. },
            }) if owner_domain == domain("tenant") && owner_vhost == edge
        ));
    }

    #[test]
    fn replicated_append_retry_and_commit_preview_validation_are_exact() {
        let owner = UserAccountId::FIRST;
        let domain_id = domain("tenant");
        let mut state = StateMachineData::default();
        let transaction = ReplicatedTransaction::open(
            "tx-preview".to_string(),
            domain_id.clone(),
            owner,
            transaction_activity(1),
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::OpenTransaction {
                transaction: Box::new(transaction),
                max_open_transactions: 4,
            },
        );
        let report = crate::transaction_report::test_report_archive("tx-preview", &domain_id, 1);
        let preview = report.identity().clone();
        let admission = nervix_models::TransactionOperationAdmission {
            operation: nervix_models::TransactionOperationNumber::from_index(0)
                .assured("the first test operation is addressable"),
            preview: preview.clone(),
        };
        let command = ConsensusCommand::QueueTransactionStatement {
            id: "tx-preview".to_string(),
            owner,
            domain: domain_id.clone(),
            activity: transaction_activity(2),
            statement: Box::new(TransactionStatement::admitted(
                TransactionStatementRequest {
                    request_reference: nervix_models::CommandExecutionReference::parse(
                        "append-preview",
                    )
                    .assured("the test request reference is an accepted literal"),
                    expected_position: 0,
                    source: "START".to_string(),
                    statement: Statement::StartDomain(nervix_models::StartDomain {
                        start: DomainStartPoint::Resume,
                    }),
                },
                TransactionCommandResult {
                    success: true,
                    message: "queued".to_string(),
                    diagnostics: Vec::new(),
                    already_existed: false,
                    admission: Some(admission.clone()),
                },
            )),
            report: Box::new(report.clone()),
            limits: TransactionQueueLimits {
                max_statements: 4,
                max_source_bytes: 1024,
            },
        };
        let mut mismatched = command.clone();
        let ConsensusCommand::QueueTransactionStatement { report, .. } = &mut mismatched else {
            panic!("the test command queues a statement");
        };
        **report = crate::transaction_report::test_report_archive("tx-preview", &domain_id, 2);
        let rejected = apply_consensus_command(&mut state, &mismatched);
        let ConsensusResponse::Transaction(rejected) = rejected.response else {
            panic!("a rejected queue operation keeps the typed transaction response");
        };
        assert!(matches!(
            rejected.result,
            Err(TransactionMutationError::ReportMismatch { id }) if id == "tx-preview"
        ));
        assert!(
            state
                .transactions
                .get("tx-preview")
                .verified("the rejected queue operation leaves the transaction open")
                .statements
                .is_empty()
        );

        let first = apply_consensus_command(&mut state, &command);
        let ConsensusResponse::Transaction(first) = first.response else {
            panic!("transaction append must return its replicated transaction");
        };
        let first = first
            .result
            .assured("the first append has a matching report revision");
        let retained_after_first = state.clone();
        let retried = apply_consensus_command(&mut state, &command);
        let ConsensusResponse::Transaction(retried) = retried.response else {
            panic!("transaction append retry must return its replicated transaction");
        };
        let retried = retried
            .result
            .assured("the exact append retry joins its retained revision");
        assert_eq!(retried, first);
        assert_eq!(retried.latest_preview(), Some(&preview));
        assert_eq!(retried.statements[0].admission.admission, Some(admission));
        assert_eq!(state, retained_after_first);

        let fresh_report = crate::transaction_report::test_report_archive_with_basis(
            "tx-preview",
            &domain_id,
            1,
            nervix_models::ImpactPlanningBasis::new([9; 32]),
        );
        let fresh_preview = fresh_report.identity().clone();
        let mut plan = crate::transaction::test_commit_plan("tx-preview", 1);
        plan.preview = fresh_preview.clone();
        let stale_admission_plan =
            crate::transaction_plan::test_admission_plan(&state, &domain_id, plan.clone());
        let rejected = apply_consensus_command(
            &mut state,
            &ConsensusCommand::StartTransactionCommit {
                id: "tx-preview".to_string(),
                owner,
                activity: transaction_activity(3),
                expected_preview: preview.clone(),
                report: Box::new(fresh_report.clone()),
                plan: Box::new(stale_admission_plan),
            },
        );
        let ConsensusResponse::Transaction(rejected) = rejected.response else {
            panic!("stale commit admission must return a transaction error");
        };
        assert!(matches!(
            rejected.result,
            Err(TransactionMutationError::PreviewStale {
                expected,
                current,
            }) if *expected == preview && *current == fresh_preview
        ));
        let refreshed = state
            .transactions
            .get("tx-preview")
            .verified("the rejected transaction remains retained");
        assert!(matches!(refreshed.state, TransactionState::Open(_)));
        assert_eq!(refreshed.latest_preview(), Some(&fresh_preview));
        state
            .transaction_reports
            .report(&fresh_preview)
            .assured("the fresh validated preview is retained for the exact retry");
        assert!(
            state
                .transaction_commit_plans
                .step("tx-preview", 0)
                .is_err()
        );

        let retained_after_refresh = state.clone();
        let delayed_append = apply_consensus_command(&mut state, &command);
        let ConsensusResponse::Transaction(delayed_append) = delayed_append.response else {
            panic!("delayed append retry must return its replicated transaction");
        };
        let delayed_append = delayed_append
            .result
            .assured("the delayed append retry joins its retained operation");
        assert_eq!(delayed_append.latest_preview(), Some(&fresh_preview));
        assert_eq!(state, retained_after_refresh);

        let changed_inputs_plan =
            crate::transaction_plan::test_admission_plan(&state, &domain_id, plan.clone());
        state.resources.ensure_catalog(
            &domain_id,
            &ResourceName::parse("changed_input")
                .assured("the test resource is an identifier-shaped literal"),
            &EntityLabels::default(),
        );
        let rejected = apply_consensus_command(
            &mut state,
            &ConsensusCommand::StartTransactionCommit {
                id: "tx-preview".to_string(),
                owner,
                activity: transaction_activity(4),
                expected_preview: fresh_preview.clone(),
                report: Box::new(fresh_report.clone()),
                plan: Box::new(changed_inputs_plan),
            },
        );
        let ConsensusResponse::Transaction(rejected) = rejected.response else {
            panic!("changed planning inputs must return a transaction error");
        };
        assert!(matches!(
            rejected.result,
            Err(TransactionMutationError::PlanningInputsChanged { .. })
        ));
        assert!(matches!(
            state
                .transactions
                .get("tx-preview")
                .verified("the rejected transaction remains retained")
                .state,
            TransactionState::Open(_)
        ));
        assert!(
            state
                .transaction_commit_plans
                .step("tx-preview", 0)
                .is_err()
        );

        let incomplete =
            crate::transaction_report::test_incomplete_report_archive("tx-preview", &domain_id, 1);
        let incomplete_admission_plan =
            crate::transaction_plan::test_admission_plan(&state, &domain_id, plan.clone());
        let rejected = apply_consensus_command(
            &mut state,
            &ConsensusCommand::StartTransactionCommit {
                id: "tx-preview".to_string(),
                owner,
                activity: transaction_activity(5),
                expected_preview: incomplete.identity().clone(),
                report: Box::new(incomplete),
                plan: Box::new(incomplete_admission_plan),
            },
        );
        let ConsensusResponse::Transaction(rejected) = rejected.response else {
            panic!("incomplete commit admission must return a transaction error");
        };
        assert!(matches!(
            rejected.result,
            Err(TransactionMutationError::InvalidCommitPlan { .. })
        ));
        assert!(matches!(
            state
                .transactions
                .get("tx-preview")
                .verified("the rejected transaction remains retained")
                .state,
            TransactionState::Open(_)
        ));

        let admitted_plan = crate::transaction_plan::test_admission_plan(&state, &domain_id, plan);
        let start = ConsensusCommand::StartTransactionCommit {
            id: "tx-preview".to_string(),
            owner,
            activity: transaction_activity(6),
            expected_preview: fresh_preview.clone(),
            report: Box::new(fresh_report),
            plan: Box::new(admitted_plan),
        };
        let started = apply_consensus_command(&mut state, &start);
        let ConsensusResponse::Transaction(started) = started.response else {
            panic!("the refreshed preview must admit the frozen commit plan");
        };
        let started = started
            .result
            .assured("the exact refreshed preview admits commit");
        assert!(matches!(started.state, TransactionState::Committing(_)));
        assert_eq!(started.latest_preview(), Some(&fresh_preview));
        state
            .transaction_commit_plans
            .step("tx-preview", 0)
            .assured("commit admission freezes the first execution step");

        state.resources.ensure_catalog(
            &domain_id,
            &ResourceName::parse("after_admission")
                .assured("the test resource is an identifier-shaped literal"),
            &EntityLabels::default(),
        );
        let retained_after_start = state.clone();
        let retried = apply_consensus_command(&mut state, &start);
        let ConsensusResponse::Transaction(retried) = retried.response else {
            panic!("exact commit retry must return its replicated transaction");
        };
        assert_eq!(
            retried
                .result
                .assured("the exact commit retry joins the frozen plan"),
            started
        );
        assert_eq!(state, retained_after_start);
    }

    #[test]
    fn incomplete_commit_failure_refreshes_then_replays_its_retained_outcome() {
        let owner = UserAccountId::FIRST;
        let domain_id = domain("tenant");
        let mut state = StateMachineData::default();
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::OpenTransaction {
                transaction: Box::new(ReplicatedTransaction::open(
                    "tx-incomplete".to_string(),
                    domain_id.clone(),
                    owner,
                    transaction_activity(1),
                )),
                max_open_transactions: 4,
            },
        );
        let queued_report =
            crate::transaction_report::test_report_archive("tx-incomplete", &domain_id, 1);
        let queued_preview = queued_report.identity().clone();
        let queued = apply_consensus_command(
            &mut state,
            &ConsensusCommand::QueueTransactionStatement {
                id: "tx-incomplete".to_string(),
                owner,
                domain: domain_id.clone(),
                activity: transaction_activity(2),
                statement: Box::new(TransactionStatement::test_admitted(
                    TransactionStatementRequest {
                        request_reference: nervix_models::CommandExecutionReference::parse(
                            "append-incomplete",
                        )
                        .assured("the test request reference is an accepted literal"),
                        expected_position: 0,
                        source: "START".to_string(),
                        statement: Statement::StartDomain(nervix_models::StartDomain {
                            start: DomainStartPoint::Resume,
                        }),
                    },
                )),
                report: Box::new(queued_report),
                limits: TransactionQueueLimits {
                    max_statements: 4,
                    max_source_bytes: 1024,
                },
            },
        );
        let ConsensusResponse::Transaction(queued) = queued.response else {
            panic!("the append must return its replicated transaction");
        };
        queued
            .result
            .assured("the incomplete-plan fixture first admits its statement");

        let incomplete = crate::transaction_report::test_incomplete_report_archive_with_basis(
            "tx-incomplete",
            &domain_id,
            1,
            nervix_models::ImpactPlanningBasis::new([2; 32]),
        );
        let incomplete_preview = incomplete.identity().clone();
        let operation = nervix_models::TransactionOperationNumber::from_index(0)
            .assured("the first test operation is addressable");
        let failure_message = "the planned domain transition is invalid".to_string();
        let stale_failure = ConsensusCommand::FailTransactionCommitAdmission {
            failure: Box::new(TransactionCommitAdmissionFailure {
                id: "tx-incomplete".to_string(),
                owner,
                activity: transaction_activity(3),
                expected_preview: queued_preview.clone(),
                report: incomplete.clone(),
                reads: state.domain_planning_inputs(&domain_id).planning_reads(),
                operation,
                error: failure_message.clone(),
            }),
        };
        let refreshed = apply_consensus_command(&mut state, &stale_failure);
        let ConsensusResponse::Transaction(refreshed) = refreshed.response else {
            panic!("stale incomplete admission must return a transaction error");
        };
        assert!(matches!(
            refreshed.result,
            Err(TransactionMutationError::PreviewStale {
                expected,
                current,
            }) if *expected == queued_preview && *current == incomplete_preview
        ));
        let refreshed = state
            .transactions
            .get("tx-incomplete")
            .verified("the refreshed incomplete preview remains attached to its transaction");
        assert!(matches!(refreshed.state, TransactionState::Open(_)));
        assert_eq!(refreshed.latest_preview(), Some(&incomplete_preview));

        let failure = ConsensusCommand::FailTransactionCommitAdmission {
            failure: Box::new(TransactionCommitAdmissionFailure {
                id: "tx-incomplete".to_string(),
                owner,
                activity: transaction_activity(4),
                expected_preview: incomplete_preview.clone(),
                report: incomplete,
                reads: state.domain_planning_inputs(&domain_id).planning_reads(),
                operation,
                error: failure_message.clone(),
            }),
        };
        let failed = apply_consensus_command(&mut state, &failure);
        let ConsensusResponse::Transaction(failed) = failed.response else {
            panic!("the exact incomplete preview must return its terminal transaction");
        };
        let failed = failed
            .result
            .assured("the exact incomplete preview records its planning failure");
        assert!(matches!(
            &failed.state,
            TransactionState::Finished(finished)
                if matches!(
                    &finished.outcome,
                    TransactionOutcome::Failed {
                        failing_step: 0,
                        error,
                    } if error == &failure_message
                )
        ));
        let retained_report = state
            .transaction_reports
            .report(&incomplete_preview)
            .assured("the terminal planning failure retains its identified report");
        assert!(matches!(
            &retained_report.execution_steps()[0].actual().outcome,
            nervix_models::ExecutionStepOutcome::Failed { diagnostic }
                if diagnostic.message == failure_message
        ));

        state.resources.ensure_catalog(
            &domain_id,
            &ResourceName::parse("after_failure")
                .assured("the test resource is an identifier-shaped literal"),
            &EntityLabels::default(),
        );
        let retained_after_failure = state.clone();
        let retried = apply_consensus_command(&mut state, &failure);
        let ConsensusResponse::Transaction(retried) = retried.response else {
            panic!("the exact failure retry must return its retained transaction");
        };
        assert_eq!(
            retried
                .result
                .assured("the exact failure retry joins the retained outcome"),
            failed
        );
        assert_eq!(state, retained_after_failure);
    }

    #[test]
    fn transaction_step_effect_and_progress_are_applied_once() {
        let owner = UserAccountId::FIRST;
        let domain_id = domain("tenant");
        let mut state = StateMachineData::default();
        state
            .domains
            .insert(domain_id.clone(), running_domain_state("tenant"));
        let resource = |raw: &str| {
            nervix_models::ResourceName::parse(raw)
                .assured("the test resource name is an identifier-shaped literal")
        };

        let transaction = ReplicatedTransaction::open(
            "tx-1".to_string(),
            domain_id.clone(),
            owner,
            transaction_activity(1),
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::OpenTransaction {
                transaction: Box::new(transaction),
                max_open_transactions: 4,
            },
        );
        // The test commit plan creates one resource per operation, named by its index.
        for (at, name) in ["resource_0", "resource_1"].into_iter().enumerate() {
            let statement = Statement::CreateResource(nervix_models::CreateStatement::new(
                nervix_models::CreateResource {
                    identifier: resource(name),
                    labels: nervix_models::EntityLabels::default(),
                },
                false,
            ));
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::QueueTransactionStatement {
                    id: "tx-1".to_string(),
                    owner,
                    domain: domain_id.clone(),
                    activity: transaction_activity(
                        i64::try_from(at)
                            .unwrap_or_default()
                            .checked_add(2)
                            .assured("the test clock counts from zero"),
                    ),
                    statement: Box::new(TransactionStatement::test_admitted(
                        TransactionStatementRequest {
                            request_reference: nervix_models::CommandExecutionReference::parse(
                                format!("request-{at}"),
                            )
                            .assured("the bounded test index produces an admitted reference"),
                            expected_position: at,
                            source: "statement".to_string(),
                            statement,
                        },
                    )),
                    report: Box::new(crate::transaction_report::test_report_archive(
                        "tx-1",
                        &domain_id,
                        at.checked_add(1)
                            .assured("the test queues two addressable operations"),
                    )),
                    limits: TransactionQueueLimits {
                        max_statements: 4,
                        max_source_bytes: 1024,
                    },
                },
            );
        }
        let commit_plan = crate::transaction::test_commit_plan("tx-1", 2);
        let preview = commit_plan.preview.clone();
        let mut first_impact = commit_plan.steps[0].impact.clone();
        *first_impact.actual_mut() = nervix_models::ActualExecutionStepImpact::applying();
        let mut second_impact = commit_plan.steps[1].impact.clone();
        *second_impact.actual_mut() = nervix_models::ActualExecutionStepImpact::applying();
        let commit_plan =
            crate::transaction_plan::test_admission_plan(&state, &domain_id, commit_plan);
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::StartTransactionCommit {
                id: "tx-1".to_string(),
                owner,
                activity: transaction_activity(4),
                expected_preview: commit_plan.decision().preview.clone(),
                report: Box::new(crate::transaction_report::test_report_archive(
                    "tx-1", &domain_id, 2,
                )),
                plan: Box::new(commit_plan),
            },
        );

        let reads = captured_inputs(&state, "tenant").catalog_reads();
        let first_step = ConsensusCommand::AdvanceTransactionCommit {
            tenure: None,
            id: "tx-1".to_string(),
            expected_next_statement: 0,
            next_statement: 1,
            at: nervix_models::Timestamp::from_unix_nanos(5),
            result: Box::new(TransactionStepResult {
                published_drop: None,
                impact: first_impact,
                result: TransactionCommandResult {
                    success: true,
                    message: "created resource 'resource_0'".to_string(),
                    diagnostics: Vec::new(),
                    already_existed: false,
                    admission: None,
                },
            }),
            effect: Some(Box::new(TransactionStepEffect::CreateResourceCatalog {
                reads: Box::new(reads),
                identifier: resource("resource_0"),
                labels: nervix_models::EntityLabels::default(),
            })),
            completion: None,
        };
        let first = apply_consensus_command(&mut state, &first_step);
        assert!(
            first.resources_changed,
            "the first step creates its resource"
        );
        let created = nervix_models::ResourceCatalogKey::new(&domain_id, &resource("resource_0"));
        assert!(state.resources.catalog.contains_key(&created));
        let transaction = state
            .transactions
            .get("tx-1")
            .verified("the transaction was opened and has not reached terminal cleanup");
        assert_eq!(transaction.completed_statement_count(), 0);
        let TransactionState::Committing(progress) = &transaction.state else {
            panic!("transaction should remain committing during application");
        };
        assert!(progress.applying.is_some());
        let applying_report = state
            .transaction_reports
            .report(&preview)
            .assured("the applying transaction retains its admitted report");
        assert!(matches!(
            applying_report.execution_steps()[0].actual().outcome,
            nervix_models::ExecutionStepOutcome::Applying
        ));
        assert!(matches!(
            applying_report.execution_steps()[1].actual().outcome,
            nervix_models::ExecutionStepOutcome::Unattempted
        ));

        let duplicate = apply_consensus_command(&mut state, &first_step);
        let ConsensusResponse::Transaction(response) = duplicate.response else {
            panic!("duplicate transaction step must return a transaction response");
        };
        assert!(response.result.is_ok());
        assert!(
            !duplicate.resources_changed,
            "a duplicate of the applied step applies nothing again"
        );
        assert!(state.resources.catalog.contains_key(&created));
        let first_operation = nervix_models::TransactionOperationNumber::from_index(0)
            .assured("the first transaction operation is addressable");
        let completed_actual = nervix_models::ActualExecutionStepImpact {
            outcome: nervix_models::ExecutionStepOutcome::Applying,
            quiescence: vec![nervix_models::ActualQuiescence {
                requirement: nervix_models::PauseRequirement::Domain {
                    domain: domain_id.clone(),
                },
                outcomes: vec![
                    nervix_models::QuiescenceOutcome::Requested,
                    nervix_models::QuiescenceOutcome::Confirmed,
                    nervix_models::QuiescenceOutcome::Failed {
                        diagnostic: nervix_models::ImpactDiagnostic {
                            kind: nervix_models::ImpactDiagnosticKind::Quiescence,
                            operation: Some(first_operation),
                            message: "drain failed".to_string(),
                        },
                    },
                    nervix_models::QuiescenceOutcome::Uncertain {
                        diagnostic: nervix_models::ImpactDiagnostic {
                            kind: nervix_models::ImpactDiagnosticKind::Recovery,
                            operation: Some(first_operation),
                            message: "remote release was not acknowledged".to_string(),
                        },
                    },
                    nervix_models::QuiescenceOutcome::Released,
                ],
            }],
            effects: Default::default(),
        };
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::CompleteTransactionApplication {
                id: "tx-1".to_string(),
                expected_next_statement: 0,
                at: nervix_models::Timestamp::from_unix_nanos(6),
                actual: Box::new(completed_actual),
                outcome: TransactionApplicationOutcome::Applied,
            },
        );
        let transaction = state
            .transactions
            .get("tx-1")
            .verified("the completed application is still part of the open commit");
        assert_eq!(transaction.completed_statement_count(), 1);
        assert!(matches!(
            transaction.commit_results()[0].impact.actual().outcome,
            nervix_models::ExecutionStepOutcome::Applied
        ));
        let completed_prefix_report = state
            .transaction_reports
            .report(&preview)
            .assured("the completed prefix remains in the retained report");
        assert!(matches!(
            completed_prefix_report.execution_steps()[0]
                .actual()
                .outcome,
            nervix_models::ExecutionStepOutcome::Applied
        ));
        assert!(matches!(
            completed_prefix_report.execution_steps()[0]
                .actual()
                .quiescence[0]
                .outcomes
                .as_slice(),
            [
                nervix_models::QuiescenceOutcome::Requested,
                nervix_models::QuiescenceOutcome::Confirmed,
                nervix_models::QuiescenceOutcome::Failed { .. },
                nervix_models::QuiescenceOutcome::Uncertain { .. },
                nervix_models::QuiescenceOutcome::Released,
            ]
        ));
        assert_eq!(
            completed_prefix_report.execution_steps()[0].actual_quiesce_level(),
            nervix_models::QuiesceLevel::DomainPause
        );
        assert!(matches!(
            completed_prefix_report.execution_steps()[1]
                .actual()
                .outcome,
            nervix_models::ExecutionStepOutcome::Unattempted
        ));

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::AdvanceTransactionCommit {
                tenure: None,
                id: "tx-1".to_string(),
                expected_next_statement: 1,
                next_statement: 2,
                at: nervix_models::Timestamp::from_unix_nanos(7),
                result: Box::new(TransactionStepResult {
                    published_drop: None,
                    impact: second_impact,
                    result: TransactionCommandResult {
                        success: false,
                        message: "validation failed".to_string(),
                        diagnostics: Vec::new(),
                        already_existed: false,
                        admission: None,
                    },
                }),
                effect: None,
                completion: Some(TransactionOutcome::Failed {
                    failing_step: 1,
                    error: "validation failed".to_string(),
                }),
            },
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::CompleteTransactionApplication {
                id: "tx-1".to_string(),
                expected_next_statement: 1,
                at: nervix_models::Timestamp::from_unix_nanos(8),
                actual: Box::new(nervix_models::ActualExecutionStepImpact::applying()),
                outcome: TransactionApplicationOutcome::Applied,
            },
        );
        let transaction = state.transactions.get("tx-1").expect("tombstone remains");
        assert!(matches!(
            transaction.finished_outcome(),
            Some(TransactionOutcome::Failed {
                failing_step: 1,
                ..
            })
        ));
        assert_eq!(transaction.commit_results().len(), 2);
        assert!(matches!(
            transaction.commit_results()[0].impact.actual().outcome,
            nervix_models::ExecutionStepOutcome::Applied
        ));
        assert!(matches!(
            transaction.commit_results()[1].impact.actual().outcome,
            nervix_models::ExecutionStepOutcome::Failed { .. }
        ));
        assert!(transaction.statements.is_empty());
        let terminal_report = state
            .transaction_reports
            .report(&preview)
            .assured("the failed tombstone retains its final report");
        assert_eq!(terminal_report.operations().len(), 2);
        assert!(matches!(
            terminal_report.execution_steps()[0].actual().outcome,
            nervix_models::ExecutionStepOutcome::Applied
        ));
        assert!(matches!(
            terminal_report.execution_steps()[1].actual().outcome,
            nervix_models::ExecutionStepOutcome::Failed { .. }
        ));
        assert_eq!(
            terminal_report.execution_steps()[0]
                .planned()
                .effects
                .topology
                .before
                .nodes
                .len(),
            1
        );
    }

    #[test]
    fn pause_and_resume_preserve_domain_start_state() {
        let domain = domain("tenant");
        let original = running_domain_state("tenant");
        let mut state = StateMachineData::default();
        state.domains.insert(domain.clone(), original.clone());

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::PauseDomain {
                domain_id: domain.clone(),
                mutation: None,
            },
        );
        let paused = state.domains.get(&domain).expect("domain should remain");
        assert_eq!(paused.status, DomainStatus::Paused);
        assert_eq!(paused.start_version, original.start_version);
        assert_eq!(paused.last_start, original.last_start);

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ResumeDomain {
                domain_id: domain.clone(),
                mutation: None,
            },
        );
        let resumed = state.domains.get(&domain).expect("domain should remain");
        assert_eq!(resumed.status, DomainStatus::Running);
        assert_eq!(resumed.start_version, original.start_version);
        assert_eq!(resumed.last_start, original.last_start);
    }

    #[test]
    fn apply_consensus_command_tracks_resource_versions_and_replicas() {
        let mut state = StateMachineData {
            resources: ResourceRecords::default(),
            ..Default::default()
        };

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::CreateResourceCatalog {
                labels: EntityLabels::default(),
                domain: domain("tenant"),
                identifier: ResourceName::parse("fraud_model").expect("valid resource name"),
            },
        );
        let upload_key = ResourceUploadKey::new(
            UserAccountId::FIRST,
            domain("tenant"),
            ResourceName::parse("fraud_model").expect("valid resource name"),
            ResourceUploadIdentity::parse("retry-one").expect("valid upload identity"),
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::BeginResourceUpload {
                key: Box::new(upload_key.clone()),
                root_checksum: "root-1".to_string(),
            },
        );
        assert_eq!(
            ResourceVersionStatus::from(&state.resources)
                .next_version_by_resource
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            vec![ResourceVersionCounter {
                domain: domain("tenant"),
                identifier: ResourceName::parse("fraud_model").expect("valid resource name"),
                next_version: 2,
            }]
        );
        assert!(
            !state.resources.declares(
                &domain("other"),
                &ResourceName::parse("fraud_model").expect("valid resource name")
            ),
            "a resource declared in one domain must not appear in another"
        );

        let version = resource_version("tenant", "fraud_model", 1);
        let replica = ResourceNodeStatus {
            key: ResourceReplicaKey::new(
                domain("tenant"),
                ResourceName::parse("fraud_model").expect("valid resource name"),
                1,
                ClusterNodeIdentity::new(
                    ClusterNodeName::parse("node-2")
                        .assured("the test node name is a valid identifier"),
                    ClusterNodeIncarnation::new(2),
                ),
            ),
            state: ResourceNodeState::Ready,
            root_checksum: Some("root-1".to_string()),
            last_verified_at: Some(nervix_models::Timestamp::from_unix_nanos(77)),
            source_node: Some(ClusterNodeIdentity::new(
                ClusterNodeName::parse("node-1")
                    .assured("the test node name is a valid identifier"),
                ClusterNodeIncarnation::new(1),
            )),
            error: None,
        };
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::PublishResourceUpload {
                key: Box::new(upload_key.clone()),
                resource: Box::new(version.clone()),
                replica: Box::new(replica.clone()),
            },
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::CompleteResourceUpload {
                key: Box::new(upload_key.clone()),
            },
        );
        let resources = ResourceVersionStatus::from(&state.resources);
        assert_eq!(
            resources.versions.iter().cloned().collect::<Vec<_>>(),
            vec![version]
        );
        assert_eq!(
            resources.replicas.iter().cloned().collect::<Vec<_>>(),
            vec![replica]
        );
        let upload = resources
            .upload(&upload_key)
            .expect("the durable upload outcome should remain addressable");
        assert_eq!(upload.version, 1);
        assert_eq!(
            upload.state,
            ResourceUploadState::Completed {
                root_checksum: "root-1".to_string(),
                outcome_revision: 0,
            }
        );

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::BeginResourceUpload {
                key: Box::new(upload_key),
                root_checksum: "root-1".to_string(),
            },
        );
        assert_eq!(
            ResourceVersionStatus::from(&state.resources).versions.len(),
            1,
            "reusing an upload identity must not allocate another version"
        );
    }

    #[test]
    fn apply_consensus_command_tracks_cordoned_nodes() {
        let mut state = StateMachineData::default();

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::SetNodeCordoned {
                node_id: ClusterNodeName::parse("node-2").expect("valid name"),
                cordoned: true,
            },
        );
        assert!(state.cordoned_node_ids.contains_key("node-2"));

        apply_consensus_command(
            &mut state,
            &ConsensusCommand::SetNodeCordoned {
                node_id: ClusterNodeName::parse("node-2").expect("valid name"),
                cordoned: false,
            },
        );
        assert!(!state.cordoned_node_ids.contains_key("node-2"));
    }

    #[test]
    fn apply_consensus_command_advances_node_admission_fences() {
        let mut state = StateMachineData::default();

        for incarnation in [7, 5, 9] {
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::FenceNodeAdmission {
                    identity: node_identity("node-2", incarnation),
                },
            );
        }

        assert_eq!(
            state.node_admission_fences.get("node-2"),
            Some(&ClusterNodeIncarnation::new(9))
        );
    }

    #[test]
    fn apply_consensus_command_tracks_users_without_overwriting_existing_password_credential() {
        let mut state = StateMachineData::default();
        let name = UserName::parse("app_user").expect("valid user name");
        let other = UserName::parse("other_user").expect("valid user name");

        assert_eq!(
            state.user_directory_bootstrap,
            nervix_models::UserDirectoryBootstrap::Uninitialized
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::InitializeUserDirectory {
                user: Box::new(UserRecord {
                    labels: nervix_models::EntityLabels::default(),
                    name: name.clone(),
                    password_credential: nervix_models::PasswordCredential::from_parts(
                        210000, [13; 16], [13; 64],
                    )
                    .assured("the fixed credential has a bounded iteration count"),
                    status: nervix_models::UserAccessStatus::Enabled,
                }),
            },
        );
        assert_eq!(
            state.user_directory_bootstrap,
            nervix_models::UserDirectoryBootstrap::Initialized
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::InitializeUserDirectory {
                user: Box::new(UserRecord {
                    labels: nervix_models::EntityLabels::default(),
                    name: name.clone(),
                    password_credential: nervix_models::PasswordCredential::from_parts(
                        210000, [14; 16], [14; 64],
                    )
                    .assured("the fixed credential has a bounded iteration count"),
                    status: nervix_models::UserAccessStatus::Enabled,
                }),
            },
        );
        // Once initialized, a bootstrap attempt with another user name is also ignored.
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::InitializeUserDirectory {
                user: Box::new(UserRecord {
                    labels: nervix_models::EntityLabels::default(),
                    name: other.clone(),
                    password_credential: nervix_models::PasswordCredential::from_parts(
                        210000, [15; 16], [15; 64],
                    )
                    .assured("the fixed credential has a bounded iteration count"),
                    status: nervix_models::UserAccessStatus::Enabled,
                }),
            },
        );

        assert_eq!(
            state
                .users
                .get(&name)
                .map(|user| user.record.password_credential.clone()),
            Some(
                nervix_models::PasswordCredential::from_parts(210000, [13; 16], [13; 64])
                    .assured("the fixture cost is bounded")
            )
        );
        assert!(!state.users.contains_key(&other));
    }

    #[test]
    fn delete_user_guards_identity_retry_and_prevents_bootstrap_resurrection() {
        let mut state = StateMachineData {
            last_applied_log_id: Some(LogIdOf::new(committed_leader(1), 1)),
            ..Default::default()
        };
        let initial = UserName::parse("default").expect("valid user name");
        let admin = UserName::parse("admin").expect("valid user name");
        let sam = UserName::parse("sam").expect("valid user name");
        let credential = |seed: u8| {
            nervix_models::PasswordCredential::from_parts(210000, [seed; 16], [seed; 64])
                .assured("the fixture cost is bounded")
        };
        let at = Timestamp::from_unix_nanos(1_700_000_010_000_000_000);

        // Bootstrap initial user at rev 1.
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::InitializeUserDirectory {
                user: Box::new(UserRecord {
                    labels: EntityLabels::default(),
                    name: initial.clone(),
                    password_credential: credential(1),
                    status: nervix_models::UserAccessStatus::Enabled,
                }),
            },
        );
        let initial_id = state.users.get(&initial).expect("initial user").account_id;
        assert_eq!(initial_id, UserAccountId::FIRST);

        // Create admin and sam at rev 2 and 3.
        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(1), 2));
        let create_admin = CommandExecution::applying(
            command_reference(1),
            initial_id,
            None,
            [1; 32],
            at,
            CommandExecutionEffect::CreateUser {
                if_not_exists: false,
                name: admin.clone(),
                password_credential: credential(2),
                labels: EntityLabels::default(),
                authenticated_at: nervix_models::CredentialRevision::at_revision(1),
            },
        );
        assert_eq!(
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(create_admin),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(16),
                },
            )
            .response,
            ConsensusResponse::Applied
        );
        let admin_id = state.users.get(&admin).expect("admin user").account_id;
        assert_ne!(admin_id, initial_id);

        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(1), 3));
        let create_sam = CommandExecution::applying(
            command_reference(2),
            admin_id,
            None,
            [2; 32],
            at,
            CommandExecutionEffect::CreateUser {
                if_not_exists: false,
                name: sam.clone(),
                password_credential: credential(3),
                labels: EntityLabels::default(),
                authenticated_at: nervix_models::CredentialRevision::at_revision(2),
            },
        );
        assert_eq!(
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(create_sam),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(16),
                },
            )
            .response,
            ConsensusResponse::Applied
        );
        let sam_old_id = state.users.get(&sam).expect("old sam").account_id;

        // Admin deletes initial user; subsequent InitializeUserDirectory does not resurrect it.
        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(1), 4));
        let delete_initial = CommandExecution::applying(
            command_reference(3),
            admin_id,
            None,
            [3; 32],
            at,
            CommandExecutionEffect::DeleteUser {
                name: initial.clone(),
                expected_target: Some(initial_id),
                authenticated_at: nervix_models::CredentialRevision::at_revision(2),
            },
        );
        assert_eq!(
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(delete_initial),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(16),
                },
            )
            .response,
            ConsensusResponse::Applied
        );
        assert!(!state.users.contains_key(&initial));
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::InitializeUserDirectory {
                user: Box::new(UserRecord {
                    labels: EntityLabels::default(),
                    name: initial.clone(),
                    password_credential: credential(9),
                    status: nervix_models::UserAccessStatus::Enabled,
                }),
            },
        );
        assert!(
            !state.users.contains_key(&initial),
            "deleted initial user must never be recreated by bootstrap"
        );

        // Admin deletes old sam, creates new sam with a fresh account ID, then replays old delete ref.
        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(1), 5));
        let delete_sam_ref = command_reference(4);
        let delete_sam = CommandExecution::applying(
            delete_sam_ref.clone(),
            admin_id,
            None,
            [4; 32],
            at,
            CommandExecutionEffect::DeleteUser {
                name: sam.clone(),
                expected_target: Some(sam_old_id),
                authenticated_at: nervix_models::CredentialRevision::at_revision(2),
            },
        );
        assert_eq!(
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(delete_sam.clone()),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(16),
                },
            )
            .response,
            ConsensusResponse::Applied
        );
        assert!(!state.users.contains_key(&sam));

        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(1), 6));
        let recreate_sam = CommandExecution::applying(
            command_reference(5),
            admin_id,
            None,
            [5; 32],
            at,
            CommandExecutionEffect::CreateUser {
                if_not_exists: false,
                name: sam.clone(),
                password_credential: credential(3),
                labels: EntityLabels::default(),
                authenticated_at: nervix_models::CredentialRevision::at_revision(2),
            },
        );
        assert_eq!(
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(recreate_sam),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(16),
                },
            )
            .response,
            ConsensusResponse::Applied
        );
        let sam_new_id = state.users.get(&sam).expect("new sam").account_id;
        assert_ne!(sam_new_id, sam_old_id);

        // Exact retry of the first delete returns retained outcome without deleting new sam.
        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(1), 7));
        assert_eq!(
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(delete_sam),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(16),
                },
            )
            .response,
            ConsensusResponse::Applied
        );
        assert_eq!(
            state.users.get(&sam).map(|u| u.account_id),
            Some(sam_new_id),
            "replaying the original delete reference must not delete replacement sam"
        );

        // A stale delete carrying expected_target = Some(sam_old_id) under a fresh reference misses.
        state.last_applied_log_id = Some(LogIdOf::new(committed_leader(1), 8));
        let stale_delete = CommandExecution::applying(
            command_reference(6),
            admin_id,
            None,
            [6; 32],
            at,
            CommandExecutionEffect::DeleteUser {
                name: sam.clone(),
                expected_target: Some(sam_old_id),
                authenticated_at: nervix_models::CredentialRevision::at_revision(2),
            },
        );
        assert!(matches!(
            apply_consensus_command(
                &mut state,
                &ConsensusCommand::AdmitCommandExecution {
                    execution: Box::new(stale_delete),
                    mutation_domains: BTreeSet::new(),
                    policy: command_policy(16),
                },
            )
            .response,
            ConsensusResponse::Conflict(ConsensusConflict::UserAccessTargetMissing { .. })
        ));
        assert_eq!(
            state.users.get(&sam).map(|u| u.account_id),
            Some(sam_new_id)
        );
    }

    /// The handle `get_log_reader` returns reads the log and the vote and carries nothing else.
    ///
    /// `AmbiguousIfImpl` has one impl that covers every type and one per mutating storage trait.
    /// Only the blanket impl can apply to a reader, so the marker below infers to `()`. Were the
    /// reader ever to gain log storage or state machine authority, two impls would apply and
    /// inference here would fail.
    const _: fn() = || {
        fn reads_the_raft_log<T: RaftLogReader<TypeConfig>>() {}
        reads_the_raft_log::<FjallLogReader>();

        trait AmbiguousIfImpl<Marker> {
            fn probe() {}
        }
        impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
        impl<T: ?Sized + RaftLogStorage<TypeConfig>> AmbiguousIfImpl<u8> for T {}
        impl<T: ?Sized + RaftStateMachine<TypeConfig>> AmbiguousIfImpl<u16> for T {}

        let _ = <FjallLogReader as AmbiguousIfImpl<_>>::probe;
    };

    #[nervix_primitives::test]
    async fn log_reader_returns_the_requested_range_in_index_order() {
        let mut store = FjallStore::from_database(
            temp_database(),
            nervix_execution::Executor::default(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            crate::LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await
        .expect("store should open");
        let vote = VoteOf::new(4, ClusterNodeName::parse("node-1").expect("valid name"));
        RaftLogStorage::<TypeConfig>::save_vote(&mut store, &vote)
            .await
            .expect("vote should save");
        RaftLogStorageExt::<TypeConfig>::blocking_append(&mut store, blank_log_entries(4, 1..=5))
            .await
            .expect("entries should append");

        let mut reader = RaftLogStorage::<TypeConfig>::get_log_reader(&mut store).await;

        assert_eq!(read_log_indexes(&mut reader).await, vec![1, 2, 3, 4, 5]);
        assert_eq!(
            reader
                .try_get_log_entries(2..=4)
                .await
                .expect("bounded range should read")
                .iter()
                .map(|entry| entry.log_id.index)
                .collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        assert_eq!(
            reader
                .try_get_log_entries(4..)
                .await
                .expect("open range should read")
                .iter()
                .map(|entry| entry.log_id.index)
                .collect::<Vec<_>>(),
            vec![4, 5]
        );
        assert!(
            reader
                .try_get_log_entries(6..9)
                .await
                .expect("range beyond the log should read")
                .is_empty()
        );
        assert_eq!(
            reader.read_vote().await.expect("vote should read"),
            Some(vote)
        );
    }

    #[nervix_primitives::test]
    async fn log_reader_observes_writes_the_storage_owner_makes() {
        let mut store = FjallStore::from_database(
            temp_database(),
            nervix_execution::Executor::default(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            crate::LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await
        .expect("store should open");
        let mut reader = RaftLogStorage::<TypeConfig>::get_log_reader(&mut store).await;
        assert!(
            reader
                .read_vote()
                .await
                .expect("vote should read")
                .is_none()
        );
        assert!(read_log_indexes(&mut reader).await.is_empty());

        let vote = VoteOf::new(2, ClusterNodeName::parse("node-1").expect("valid name"));
        RaftLogStorage::<TypeConfig>::save_vote(&mut store, &vote)
            .await
            .expect("vote should save");
        RaftLogStorageExt::<TypeConfig>::blocking_append(&mut store, blank_log_entries(2, 1..=6))
            .await
            .expect("entries should append");
        assert_eq!(
            reader.read_vote().await.expect("vote should read"),
            Some(vote)
        );
        assert_eq!(read_log_indexes(&mut reader).await, vec![1, 2, 3, 4, 5, 6]);

        let leader = committed_leader(2);
        RaftLogStorage::<TypeConfig>::truncate_after(
            &mut store,
            Some(LogIdOf::new(leader.clone(), 4)),
        )
        .await
        .expect("log should truncate");
        assert_eq!(read_log_indexes(&mut reader).await, vec![1, 2, 3, 4]);

        RaftLogStorage::<TypeConfig>::purge(&mut store, LogIdOf::new(leader, 2))
            .await
            .expect("log should purge");
        assert_eq!(read_log_indexes(&mut reader).await, vec![3, 4]);

        let state = RaftLogStorage::<TypeConfig>::get_log_state(&mut store)
            .await
            .expect("log state should read");
        assert_eq!(state.last_purged_log_id.map(|log_id| log_id.index), Some(2));
        assert_eq!(state.last_log_id.map(|log_id| log_id.index), Some(4));
    }
}

#[cfg(test)]
mod durability_tests {
    use openraft::{entry::EntryPayload, storage::RaftStateMachine as _, vote::RaftLeaderId as _};

    use super::*;

    #[nervix_primitives::test]
    async fn failed_application_does_not_publish_state_or_applied_position()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let database = Database::builder(directory.path()).open()?;
        let mut store = FjallStore::from_database(
            database,
            nervix_execution::Executor::default(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            crate::LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await?;
        let mut notifications = store.inner.resource_tx.subscribe();
        let domain = DomainName::try_from("durability")?;
        let identifier = ResourceName::parse("artifact")?;
        let command = ConsensusCommand::CreateResourceCatalog {
            domain,
            identifier,
            labels: nervix_models::EntityLabels::default(),
        };
        store
            .inner
            .faults
            .fail_next(command.to_string(), StorageBoundary::BeforeCommit);
        let entry = EntryOf::<TypeConfig> {
            log_id: LogIdOf::new(
                CommittedLeaderIdOf::<TypeConfig>::new(1, ClusterNodeName::parse("node-1")?),
                1,
            ),
            payload: EntryPayload::Normal(command),
        };
        let result = store
            .apply(futures_util::stream::iter([Ok((entry, None))]))
            .await;
        assert!(result.is_err());
        assert!(!notifications.has_changed()?);
        assert_eq!(store.applied_state().await?.0, None);
        assert_eq!(
            *store.inner.state_machine.read(),
            StateMachineData::default()
        );
        notifications.borrow_and_update();
        Ok(())
    }
}
