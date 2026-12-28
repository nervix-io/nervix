//! Typed identities of the command boundaries controlled by the server test harness.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The private key identifying each command pause in the shared fault owner.
//! - **Depends on.** Vocabulary identities and the harness's typed boundary selectors.
//! - **Must not know.** Command execution, expected outcomes or graph configuration.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns private keys of testing-only command pauses")
)]

use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, CommandExecutionReference, DomainName, DomainNodeRef,
    DomainNodeUnitRef, ParametrizerName, RestoreStep, Unit,
};

use super::{DomainResumeBoundary, StandaloneTransactionBoundary, StartPlacementBoundary};

/// The command boundary a test controls without racing an election against a request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum CommandPausePoint {
    /// The owner's answer to a count read of one unit of an inspected entity.
    StateCountAnswer(DomainNodeRef, Unit),
    /// A planned reply of a state table read that is about to ask one unit of the entity for a page.
    StateTablePage(DomainNodeRef, Unit),
    /// The next page of a statement's change of one unit's state, before it takes the unit's turn.
    StateChange(DomainNodeUnitRef),
    /// One owner's holdings answer to an operator's parametrizer description.
    ParametrizerHoldingsAnswer {
        domain: DomainName,
        parametrizer: ParametrizerName,
        owner: ClusterNodeName,
    },
    /// One node's answer to another node's question about its memory, once it took the reading.
    NodeMemoryAnswer(ClusterNodeName),
    ExplicitCommitFailure {
        node: ClusterNodeName,
        transaction_id: String,
    },
    TransactionCleanup {
        node: ClusterNodeName,
        domain: DomainName,
    },
    StandaloneTransaction {
        node: ClusterNodeName,
        domain: DomainName,
        boundary: StandaloneTransactionBoundary,
    },
    DomainResume {
        node: ClusterNodeName,
        domain: DomainName,
        boundary: DomainResumeBoundary,
    },
    StartPlacement {
        node: ClusterNodeName,
        domain: DomainName,
        boundary: StartPlacementBoundary,
    },
    Admission(ClusterNodeName),
    ClientInspectionAdmission(DomainName),
    RuntimeInstallation(ClusterNodeName),
    /// A node's installation of a revision, after it applied the first domain the revision changes
    /// and before it goes on to the next one or publishes anything further.
    RuntimeInstallationDomain(ClusterNodeName),
    /// A node's build of the registry view of an admitted revision, after it built one domain and
    /// before it builds the next or publishes the view.
    RegistryViewBuild(ClusterNodeName),
    /// A command's confirmation that every live HTTPS listener installed its runtime revision.
    HttpsListenerConfirmation(ClusterNodeName),
    BackgroundReconciliation(ClusterNodeName),
    DomainTeardown(DomainName),
    /// The teardown of the next rebuild of a domain that one node begins.
    NodeDomainTeardown {
        node: ClusterNodeName,
        domain: DomainName,
    },
    InitialClusterParameters(ClusterNodeName),
    ForcedRecoveryMissingSchedule(ClusterNodeName),
    RuntimePreparation(ClusterNodeName),
    /// The start of a domain's ingestors on one node, once the revision that runs the domain is
    /// prepared.
    RuntimeActivation {
        node: ClusterNodeName,
        domain: DomainName,
    },
    RuntimeReadiness {
        node: ClusterNodeName,
        domain: DomainName,
    },
    ApplicationRevisionResponse(ClusterNodeName),
    ApplicationProgressReport(ClusterNodeName),
    ReferenceLookup(ClusterNodeName),
    DurableAdmission(ClusterNodeName),
    /// A wait for a committed change on this node between two rounds: after a round whose barriers
    /// waited out their whole budget, before the next round begins.
    CompletionRound(ClusterNodeName),
    Reconciliation {
        node: ClusterNodeName,
        reference: CommandExecutionReference,
    },
    Finalization(ClusterNodeName),
    RelocationPublication(DomainName),
    ResponseDelivery(ClusterNodeName),
    SubscriptionResponseDelivery(ClusterNodeName),
    ResourceInstallation(ClusterNodeName),
    ResourceFetchChunk(ClusterNodeName),
    /// The next transfer of what a graph node remembers that one node receives, once its first
    /// chunk is stored.
    StateTransferChunk(ClusterNodeName),
    ResourceSourceDiscovery(ClusterNodeName),
    RestoreStep {
        node_id: ClusterNodeName,
        step: RestoreStep,
    },
    BackupDownload(ClusterNodeName),
    MaterializedSnapshotOpening(DomainNodeRef),
    RestoreStatePublication {
        domain: DomainName,
        coordinator: ClusterNodeName,
    },
    RestoreBranchStateConversion(DomainName),
    IngestorRoutePoll(DomainNodeRef),
    ProcessorInputBeforePoll(DomainNodeRef),
    ProcessorInputAfterPoll(DomainNodeRef),
    IngestorBranchBuffer(DomainNodeRef, BranchKeyFingerprint),
    OwnershipHandoffFlush(DomainName),
    ProcessorFlushCompletion(DomainNodeRef),
    ProcessorPartitionInstall(DomainNodeRef),
    ProcessorPartitionForget(DomainNodeRef),
    ProcessorBranchRestore(DomainNodeRef),
    ProcessorRestoreInputDrain(DomainNodeRef),
    WasmStateResetPreparation(DomainNodeRef),
    MaterializedRowRelease(DomainNodeRef),
    MaterializedRowTake(DomainNodeRef),
    MaterializedCheckpointSeal(DomainNodeRef),
    /// The units of an entity, each before it asks another unit for a key that moved to it.
    PartitionTakeover(DomainNodeRef),
    /// A participant holding a coordinator's request for the hold of a planned move, before it
    /// judges whether that coordinator leads.
    PlannedMoveHoldRequest {
        domain: DomainName,
        participant: ClusterNodeName,
    },
    OwnershipHandoffCommit(DomainName),
    OwnershipHandoffActivation(DomainName),
    OwnershipHandoffRelease(DomainName),
    /// A leader's watcher about to ask the brokers for the partitions of a domain's sources.
    PartitionObservationPass(DomainName),
    /// A leader's watcher holding the changed partition topology it observed for a domain, before
    /// it publishes it.
    PartitionObservationPublication(DomainName),
    GracefulDrain(ClusterNodeName),
    TransactionCommit {
        node_id: ClusterNodeName,
        domain: String,
        completed_statements: usize,
    },
}
