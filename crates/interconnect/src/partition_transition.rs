//! The requests through which the units of a branch-keyed entity move the keys a parametrizer's
//! previous partition count placed elsewhere, and through which a node reports how far that move
//! is.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The subject of a claim between two units of one entity, the claim exchange (the
//!   release of one key, followed by a forget that can name several) with its typed outcomes, the
//!   offer through which a holding unit has a key claimed that no record waits for, the demand
//!   through which a holding unit whose own records wait has a key claimed, the catalog shard a
//!   claimant reads from each unit of its entity, the holder's question whether a claimant has a
//!   key by now, the request kinds a step of a claim travels as and which stream carries each, the
//!   holdings a node reports for a parametrizer's transition, and the drain question through which
//!   the leader waits for a node's units to settle.
//! - **Depends on.** The vocabulary a unit, a key and an epoch name, the runtime state envelopes,
//!   the coordination identity a drain question carries, and the typed request contract.
//! - **Must not know.** How a runtime parks input, stops a branch, stores the state it moves,
//!   decides which key is still in use or decides that a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::BTreeSet;

use meticulous::OptionExt as _;
use nervix_models::{
    BranchKeyFingerprint, CoordinationIdentity, DomainName, HolderStart, ModelKind, NodeRef,
    NodeUnitRef, ParametrizerName, PartitionEpochNumber, RemoteRuntimeRecordMetadata, Timestamp,
    Unit, UnitPartitionCounts,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    BranchPartitionSubject, InterconnectRequest, PoolClass, RemoteOperationFailure,
    RemoteOperationSubject, RequestAnswer, RequestSubquota,
    runtime_state::{StatePlacementEnvelope, StateSnapshotEnvelope},
};

/// The two units of one entity a claim concerns, in the epoch whose count placed the key in the
/// claimant while its previous count placed it in the holder.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionClaimSubject {
    pub domain: DomainName,
    /// The parametrizer, processor or relay whose units the key moves between.
    pub entity: NodeRef,
    pub epoch: PartitionEpochNumber,
    /// The unit that may hold the key under the previous count.
    pub holder: Unit,
    /// The unit the current count places the key in.
    pub claimant: Unit,
}

impl PartitionClaimSubject {
    /// The partition that may hold the key, when the key's branch moves between the partitions of a
    /// parametrizer.
    pub fn held_partition(&self) -> Option<BranchPartitionSubject> {
        self.partition(self.holder)
    }

    /// The partition that takes the key over, when the key's branch moves between the partitions of
    /// a parametrizer.
    pub fn claiming_partition(&self) -> Option<BranchPartitionSubject> {
        self.partition(self.claimant)
    }

    /// The partition that `unit`, one of the two, is, when the key's branch moves between the
    /// partitions of a parametrizer.
    pub fn partition(&self, unit: Unit) -> Option<BranchPartitionSubject> {
        if self.entity.kind != ModelKind::Parametrizer {
            return None;
        }
        Some(BranchPartitionSubject {
            domain: self.domain.clone(),
            parametrizer: ParametrizerName::from(&self.entity.identifier),
            unit,
            epoch: self.epoch,
        })
    }

    /// The entity the key moves within, as a refusal of the claim names it.
    pub fn operation(&self) -> RemoteOperationSubject {
        RemoteOperationSubject::Entity {
            domain: self.domain.clone(),
            entity: self.entity.clone(),
        }
    }
}

/// When a holder releases a key it is asked for.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionReleaseTime {
    /// Once the key's branch finished the work it holds: input of the key waits in the claimant.
    WorkFinished,
    /// Now, and only while the key's branch holds no work: the claimant has no input of it that
    /// waits, so the holder refuses rather than let the key's state wait anywhere.
    AtRest,
}

/// One checkpoint of a released key's state, as its holder persisted it. Its bytes travel through
/// the bulk pool as a `FetchStateCheckpoint` of the holder's placement.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct ReleasedCheckpoint {
    pub placement: StatePlacementEnvelope,
    pub snapshot: StateSnapshotEnvelope,
}

/// The state a holding unit of a processor released for one key's branch.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct ReleasedBranch {
    /// The registry lifetime the key's branch had in its holder, which its state is stamped with.
    pub incarnation: u64,
    /// The domain time of the key's last input in its holder.
    pub last_activity: Timestamp,
    /// Every checkpoint the key's branch state consists of.
    pub checkpoints: Vec<ReleasedCheckpoint>,
}

/// The row a holding unit of a materialized relay released for one key.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct ReleasedRow {
    /// The row as a one-row Arrow IPC stream of the relay's schema.
    pub batch: Vec<u8>,
    pub metadata: RemoteRuntimeRecordMetadata,
}

/// What a holding unit released for one key.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum ReleasedKey {
    Branch(ReleasedBranch),
    Row(ReleasedRow),
}

/// What a holding unit answers a release with.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum PartitionClaimOutcome {
    /// The holding unit holds no state for the key: it expired there or never reached it.
    NotHeld,
    /// The holding partition of a parametrizer gave the key's branch to this other one before, and
    /// has a copy only until that one has it forgotten. A branch goes on in one partition, so
    /// whoever else asks for it learns there what became of it.
    GivenTo(Unit),
    Released {
        key: ReleasedKey,
        /// The start under which the holding unit released the key. A unit that starts anew before
        /// it was asked to forget the key holds it unreleased again.
        start: HolderStart,
    },
}

/// One key of a catalog page or of a forget: its fingerprint, which orders a catalog shard, and its
/// fields, which name the key in a claim.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionCatalogKey {
    pub fingerprint: BranchKeyFingerprint,
    pub key: nervix_models::RemoteBranchKey,
}

/// Whether a cataloged key can still be released from its holder. A locally saved removal remains
/// listed until the holder's assigned replicas save it, so a restored claimant can finish the
/// confirmation without trying to take the holder's already removed copy.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionCatalogStatus {
    Claimable,
    AwaitingReplicaRemoval,
}

/// One key of a holder's catalog, with the state of its copy on that holder.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionCatalogEntry {
    pub key: PartitionCatalogKey,
    pub status: PartitionCatalogStatus,
}

/// One page of a catalog shard: the keys one holding unit still counts that the current count
/// places in the claimant, in fingerprint order.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionCatalogShard {
    pub keys: Vec<PartitionCatalogEntry>,
    /// Present when the shard continues after this page.
    pub next: Option<BranchKeyFingerprint>,
}

/// The holdings of one unit of one entity a node owns.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnitPartitionHoldings {
    pub entity: NodeRef,
    pub unit: Unit,
    pub counts: UnitPartitionCounts,
}

/// How far a holder must save a forgotten key before answering its claimant.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionForgetConfirmation {
    /// The holder stored the removal locally so an older input can continue. Its published
    /// holdings still name the key until its assigned replicas confirm the removal.
    Stored,
    /// The holder and every assigned replica stored the removal, so the transition can settle.
    Replicated,
}

/// Whether a claimant unit has taken over a key that a moved holding unit still restored.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionKeyTakeover {
    /// The claimant holds the key's branch, so the holding unit's restored copy stays quiet until
    /// the claimant's forget drops it.
    Taken,
    /// The claimant is still claiming the key, so the holding unit keeps resting the branch and
    /// asks again once the claimant's holdings change.
    Claiming,
    /// The claimant neither holds nor claims the key, so the holding unit's restored branch may
    /// wake and run its timers.
    Absent,
}

/// What the owner of one of two units is asked about the keys that move between them during a
/// parametrizer's partition transition. The claimant asks the holder, except for
/// [`Self::Takeover`] and [`Self::ClaimStatus`], which the claimant is asked. What the units hold,
/// and what waits for the answer, decide the request it travels as: a [`BranchClaimRequest`], a
/// [`StateClaimRequest`], a [`ProcessorClaimRequest`] or a [`ProcessorForgetRequest`].
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum PartitionTransitionRequest {
    /// Locate one demanded key when the external publisher's partitioner is unknown. This never
    /// broadcasts a complete key catalog to every destination partition.
    Locate {
        subject: PartitionClaimSubject,
        fingerprint: BranchKeyFingerprint,
    },
    /// Release one key at its holding unit. The holder keeps the key's state until it is asked to
    /// forget it, so neither side's failure loses the state.
    Release {
        subject: PartitionClaimSubject,
        key: nervix_models::RemoteBranchKey,
        time: PartitionReleaseTime,
    },
    /// Forget keys at their holding unit, once the claimant has stored what it installed of each.
    /// One save there can serve every key of a request, which is why a request can name several.
    /// The confirmation says whether an older input may continue after the local save or the
    /// claimant must wait until the holder's replicas also save the removal.
    Forget {
        subject: PartitionClaimSubject,
        keys: Vec<PartitionCatalogKey>,
        confirmation: PartitionForgetConfirmation,
    },
    /// The keys one holding unit holds that land in the claimant's unit, after the cursor a
    /// previous page returned.
    CatalogShard {
        subject: PartitionClaimSubject,
        after: Option<BranchKeyFingerprint>,
    },
    /// Ask the claimant unit named by `subject.claimant` whether it has taken over the key with
    /// `fingerprint`, so a moved holding unit knows whether a restored misplaced branch may wake
    /// its timers or must stay resting until forgotten.
    ClaimStatus {
        subject: PartitionClaimSubject,
        fingerprint: BranchKeyFingerprint,
    },
    /// Whether the claimant has a key that the holder released to it.
    ///
    /// Another partition of the parametrizer asks this while a record of such a key waits there: the
    /// holder, since the external partition the key left can still hand out an older one, or a third
    /// partition, which the holder told of the claimant. The claimant has the holder forget the key
    /// only once its own replicas have it, and the record is not to wait for them.
    Takeover {
        subject: PartitionClaimSubject,
        key: nervix_models::RemoteBranchKey,
    },
}

impl PartitionTransitionRequest {
    /// The class its answer travels in, whose payload limit bounds a catalog page.
    pub const CLASS: PoolClass = PoolClass::Commands;

    /// The two units the request concerns, whatever it asks one of them.
    pub fn subject(&self) -> &PartitionClaimSubject {
        match self {
            Self::Locate { subject, .. }
            | Self::Release { subject, .. }
            | Self::Forget { subject, .. }
            | Self::CatalogShard { subject, .. }
            | Self::ClaimStatus { subject, .. }
            | Self::Takeover { subject, .. } => subject,
        }
    }

    /// The unit whose owner answers the request.
    pub fn asked_unit(&self) -> Unit {
        match self {
            Self::Locate { subject, .. }
            | Self::Release { subject, .. }
            | Self::Forget { subject, .. }
            | Self::CatalogShard { subject, .. } => subject.holder,
            Self::ClaimStatus { subject, .. } | Self::Takeover { subject, .. } => subject.claimant,
        }
    }
}

/// Asks the owner of one parametrizer partition for another. The partition that asks keeps
/// placements waiting meanwhile, and the one that answers may first tell its followers. So these
/// claims have Commands streams of their own, which neither placements nor publications can hold.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct BranchClaimRequest(pub PartitionTransitionRequest);

/// Asks one unit of a processor or a materialized relay which keys it holds, or one unit of a
/// materialized relay for a row. The unit answers from what it holds itself, and a forget once its
/// node has saved. No answer waits for room in a relay or for another claim, so each of these
/// requests has a stream of its own among the Commands streams of the claims on state.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct StateClaimRequest(pub PartitionTransitionRequest);

/// Asks one unit of a processor to release a key to another unit, or to forget a copy that something
/// waits to be gone: the other unit's claim, which takes the key's latest state next, or input of
/// the key that the asked unit itself keeps waiting.
///
/// The unit answers a release once the key's branch has passed on everything it holds. That waits
/// for room in the next relay, and whatever the unit is asked behind that release waits with it.
/// What makes the room is the next processor, which may first need the answer to a claim of its own.
/// So all of these requests from one node to another share a stream, and however many of them wait,
/// the next one reaches its unit. A unit takes no further input while it holds a batch whose key it
/// has yet to claim, or has yet to leave to another unit by a [`PartitionKeyDemandRequest`], so the
/// units whose input waits bound how many wait.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct ProcessorClaimRequest(pub PartitionTransitionRequest);

/// Asks one unit of a processor to forget keys that the asking unit took over and stored.
///
/// The answer can wait behind a release, as the answer to a claim can, but nothing waits for it
/// except the end of the transition. Forgets travel on their own `StateForget` lane apart from
/// `StateClaim`, so claims never wait behind them and HTTP/2 flow control provides natural
/// backpressure. A forget that input waits for is a [`ProcessorClaimRequest`].
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct ProcessorForgetRequest(pub PartitionTransitionRequest);

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum PartitionTransitionAnswer {
    Located(Option<PartitionKeyLocation>),
    Claim(PartitionClaimOutcome),
    /// The holding unit gave up every key the forget named, and its node has stored that.
    Forgotten,
    CatalogShard(PartitionCatalogShard),
    /// Whether the claimant has taken the key over, is still claiming it, or does not hold it.
    ClaimStatus(PartitionKeyTakeover),
    Takeover(KeyTakeover),
}

/// How far a claimant is with a key that its holder released to it.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum KeyTakeover {
    /// The claimant's node has stored the key, and every running node that follows the claimant
    /// knows it there. So the branch goes on there, and the holder may give its copy up.
    Settled,
    /// The holder still has to keep its copy. The claimant goes on with its claim by itself.
    Pending,
}

/// The admitted origin and same-epoch standing of a retained copy, used to select the newest
/// installed claimant when several topology changes occur before a previous holder has forgotten
/// its copy or when a key became active in two partitions during the same epoch.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionKeyLocation {
    pub origin: Option<nervix_models::InheritedPartitionOrigin>,
    pub standing: nervix_models::InheritedCopyStanding,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionTransitionResponse {
    pub result: Result<PartitionTransitionAnswer, RemoteOperationFailure>,
}

/// Asks a node for the keys every unit of the parametrizer's entities it owns still holds outside
/// their partition, and the keys each claimed in the epoch.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionHoldingsRequest {
    pub domain: DomainName,
    pub parametrizer: ParametrizerName,
    pub epoch: PartitionEpochNumber,
}

/// The holdings each unit the asked node owns publishes in the asked epoch.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionHoldingsResponse {
    pub units: Vec<UnitPartitionHoldings>,
}

/// Asks the node that runs some of a parametrizer's keyed units to answer once each of them
/// publishes holdings in the parametrizer's epoch with no key held, claimed or parked outside its
/// partition. The node holds the question until then; the leader that asked withdraws it once its
/// committed schedule moves one of the units or retires the transition, or once it stops leading.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionTransitionDrainRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub parametrizer: ParametrizerName,
    pub epoch: PartitionEpochNumber,
    /// The keyed units the asking leader's committed schedule runs on the node.
    pub units: Vec<NodeUnitRef>,
}

/// The holdings the asked units publish in the asked epoch, as a reading or as the answer. An asked
/// unit that has published none in that epoch yet is absent.
#[derive(Debug, Clone, Default, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionTransitionDrainStatus {
    pub units: Vec<UnitPartitionHoldings>,
}

impl PartitionTransitionDrainStatus {
    /// Whether every unit of `asked` published holdings that hold, claim and park nothing outside
    /// their partition.
    pub fn settles(&self, asked: &[NodeUnitRef]) -> bool {
        let mut settled = BTreeSet::new();
        for holdings in &self.units {
            if holdings.counts.is_settled() {
                settled.insert(NodeUnitRef::new(holdings.entity.clone(), holdings.unit));
            }
        }
        asked.iter().all(|unit| settled.contains(unit))
    }

    /// The keys the reported units claimed in the epoch.
    pub fn claimed(&self) -> u64 {
        let mut claimed: u64 = 0;
        for holdings in &self.units {
            claimed = claimed
                .checked_add(holdings.counts.claimed)
                .assured("a parametrizer's units claim fewer than 2^64 keys in one epoch");
        }
        claimed
    }
}

impl InterconnectRequest for BranchClaimRequest {
    type Response = PartitionTransitionResponse;

    const NAME: &'static str = "branch_claim";
    const CLASS: PoolClass = PartitionTransitionRequest::CLASS;
    const SUBQUOTA: RequestSubquota = RequestSubquota::BranchClaim;
}

impl InterconnectRequest for StateClaimRequest {
    type Response = PartitionTransitionResponse;

    const NAME: &'static str = "state_claim";
    const CLASS: PoolClass = PartitionTransitionRequest::CLASS;
    const SUBQUOTA: RequestSubquota = RequestSubquota::StateClaim;
}

impl InterconnectRequest for ProcessorClaimRequest {
    type Response = PartitionTransitionResponse;

    const NAME: &'static str = "processor_claim";
    const CLASS: PoolClass = PartitionTransitionRequest::CLASS;
    const SUBQUOTA: RequestSubquota = RequestSubquota::StateClaim;
}

impl InterconnectRequest for ProcessorForgetRequest {
    type Response = PartitionTransitionResponse;

    const NAME: &'static str = "processor_forget";
    const CLASS: PoolClass = PartitionTransitionRequest::CLASS;
    const SUBQUOTA: RequestSubquota = RequestSubquota::StateForget;
}

impl InterconnectRequest for PartitionHoldingsRequest {
    type Response = PartitionHoldingsResponse;

    const NAME: &'static str = "partition_holdings";
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
}

/// Offers a key its holder still holds to the unit the current count places it in, although no
/// record of the key waits for it there.
///
/// A unit claims a key for the first record of it that arrives. A key in use whose records no
/// longer reach the entity would therefore stay where the previous count placed it, and keep the
/// transition open for as long as it is in use. Its holder offers it instead, and the claimant
/// claims it with the same steps.
///
/// The claimant holds the request until it installed the key's state or gave the claim up, so a
/// holder that offers one key at a time starts one claim at a time. Offered again, the key's answer
/// waits until the claimant stored that it holds the key. The request has no deadline of its own:
/// like every typed request it ends with its answer, with the holder that withdraws it, or when
/// liveness or membership end the peer.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionKeyOfferRequest {
    pub subject: PartitionClaimSubject,
    pub key: nervix_models::RemoteBranchKey,
}

/// What a holder does with its copy of a key it offered.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionKeyOfferEnd {
    /// Keep it, and offer the key again unless the claimant asks to forget it first. The claimant
    /// only just installed the key's state, claims the key for a record of it, or could not claim
    /// it, or a replica of the claimant lacks the key.
    Keep,
    /// Forget it: a stored lifecycle of the claimant names the key, and each of its replicas has
    /// the key. The copy can be an outdated one that came back with the holder after a crash.
    Forget,
}

/// The answer to a [`PartitionKeyOfferRequest`]. A failure says that the claimant takes no key now,
/// so the holder offers it none for a while.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionKeyOfferResponse {
    pub result: Result<PartitionKeyOfferEnd, RemoteOperationFailure>,
}

impl InterconnectRequest for PartitionKeyOfferRequest {
    type Response = PartitionKeyOfferResponse;

    const NAME: &'static str = "partition_key_offer";
    // The claim an offer waits for takes command slots of both directions between the two nodes, so
    // offers held in command slots could keep each other's claims waiting for ever.
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    const ANSWER: RequestAnswer = RequestAnswer::Held;
}

/// Has the claimant take over a key now, because records of the key wait in its holder.
///
/// While external partitions change, records of one key can arrive in two partitions. The partition
/// that took the key's branch over goes on with it, and an older record begins the key anew in the
/// partition it left. The unit there still has the state of the branch that moved, which belongs to
/// the claimant, so the older record waits until the claimant took that state over. No record has to
/// reach the claimant for it to claim the key, so its holder says that it is waited for.
///
/// The claimant's node answers at once, without waiting until its unit takes the demand, and the
/// holder learns from its own state that the claim ended. A demand for a key that the claimant is
/// claiming already, or has, changes nothing there but that an outdated copy is forgotten, so it can
/// be sent again.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionKeyDemandRequest {
    pub subject: PartitionClaimSubject,
    pub key: nervix_models::RemoteBranchKey,
}

/// The answer to a [`PartitionKeyDemandRequest`]: the claimant's node hands its unit the demand, or
/// why the unit takes none now.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionKeyDemandResponse {
    pub result: Result<(), RemoteOperationFailure>,
}

impl InterconnectRequest for PartitionKeyDemandRequest {
    type Response = PartitionKeyDemandResponse;

    // A command, because a claim is one: a key that can be claimed must fit into the demand for it.
    const NAME: &'static str = "partition_key_demand";
}

/// What one unit of a branch-keyed entity publishes about its part of a partition transition on
/// the answering node.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum UnitHoldingsRevision {
    /// The node publishes no holdings of the unit: no owner of it there runs its part yet.
    Unpublished,
    /// The node publishes holdings of the unit at `revision`, which every registration and
    /// publication of a unit's holdings on that node advances.
    Published { revision: u64 },
}

/// One holding unit a [`PartitionHoldingsAwaitedRequest`] names, with what the asking node last
/// learned of its holdings.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct AwaitedUnitHoldings {
    pub domain: DomainName,
    pub entity: NodeRef,
    pub unit: Unit,
    /// What the asking node learned of the unit's holdings; absent when it learned nothing yet,
    /// which the node answers at once.
    pub known: Option<UnitHoldingsRevision>,
}

/// Asks the addressed node to answer once the holdings one of `units` publishes differ from what
/// the asking node learned of them, at once when they do now.
///
/// A claimant whose step a holder refused as not ready, or that found indistinguishable copies of
/// a key among holders, waits for the holders' holdings to change before it takes the step again.
/// Its node keeps at most one such request outstanding to each node that owns a holder, naming
/// every such unit, so the waits hold one shared command slot per pair of nodes however many steps
/// wait. The request has no deadline of its own: like every typed request it ends with its
/// answer, with the asking node that withdraws it, or when liveness or membership end the peer.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionHoldingsAwaitedRequest {
    pub units: Vec<AwaitedUnitHoldings>,
}

/// One unit of a [`PartitionHoldingsAwaitedRequest`] whose holdings differ from what the request
/// named, as the answering node publishes them.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChangedUnitHoldings {
    pub domain: DomainName,
    pub entity: NodeRef,
    pub unit: Unit,
    pub holdings: UnitHoldingsRevision,
}

/// The units of a [`PartitionHoldingsAwaitedRequest`] whose holdings changed. A node that stops
/// answers too, as long as it runs.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionHoldingsAwaitedResponse {
    pub changed: Vec<ChangedUnitHoldings>,
}

impl InterconnectRequest for PartitionHoldingsAwaitedRequest {
    type Response = PartitionHoldingsAwaitedResponse;

    const NAME: &'static str = "partition_holdings_awaited";
    // The answer waits for as long as the awaited holdings do not change, so it takes a shared
    // slot and never one kept for a short exchange.
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    const ANSWER: RequestAnswer = RequestAnswer::Held;
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod properties {
    use meticulous::ResultExt as _;
    use nervix_execution::Executor;
    use nervix_models::{
        CheckpointLineage, ClusterNodeName, ModelKind, ModelName, RemoteRuntimeField,
        RemoteRuntimeValue, SchemaFingerprint,
    };

    use super::*;
    use crate::{
        RkyvMessage, RuntimeState,
        runtime_state::{StatePlacementEnvelope, StateSnapshotEnvelope},
    };

    /// The values one generated case varies every message of the claim exchange by.
    #[derive(Debug, bolero::TypeGenerator)]
    struct ClaimWireCase {
        epoch: u64,
        holder: u32,
        claimant: u32,
        value: i64,
        fingerprint: [u8; 32],
        lsm: u64,
        length: u64,
        incarnation: u64,
        watermark: i64,
        held: u64,
        claiming: u64,
        waiting: u64,
        claimed: u64,
        keys: u8,
        row: Vec<u8>,
        last_page: bool,
        lineage: u64,
        sequence: u64,
    }

    impl ClaimWireCase {
        fn subject(&self) -> PartitionClaimSubject {
            PartitionClaimSubject {
                domain: DomainName::parse("orders").assured("the domain name is valid"),
                entity: NodeRef::new(
                    ModelKind::Relay,
                    ModelName::parse("profiles").assured("the relay name is valid"),
                ),
                epoch: PartitionEpochNumber::new(
                    std::num::NonZeroU64::new(self.epoch.max(1)).assured("the epoch is positive"),
                ),
                holder: Unit::partition(self.holder),
                claimant: Unit::partition(self.claimant),
            }
        }

        fn key(&self) -> nervix_models::RemoteBranchKey {
            let fields = vec![RemoteRuntimeField {
                name: "tenant".to_string(),
                value: RemoteRuntimeValue::I64(self.value),
            }]
            .into_boxed_slice();
            nervix_models::RemoteBranchKey::parametrized(fields, self.origin())
        }

        fn origin(&self) -> Option<nervix_models::InheritedPartitionOrigin> {
            (!self.keys.is_multiple_of(2)).then(|| nervix_models::InheritedPartitionOrigin {
                partition: nervix_models::ExternalPartition::new(self.holder),
                epoch: self.subject().epoch,
                unit: self.subject().holder,
            })
        }

        fn requests(&self) -> Vec<PartitionTransitionRequest> {
            let fingerprint = BranchKeyFingerprint::new(self.fingerprint);
            vec![
                PartitionTransitionRequest::Locate {
                    subject: self.subject(),
                    fingerprint,
                },
                PartitionTransitionRequest::Release {
                    subject: self.subject(),
                    key: self.key(),
                    time: PartitionReleaseTime::WorkFinished,
                },
                PartitionTransitionRequest::Release {
                    subject: self.subject(),
                    key: self.key(),
                    time: PartitionReleaseTime::AtRest,
                },
                PartitionTransitionRequest::Forget {
                    subject: self.subject(),
                    keys: self.named_keys(),
                    confirmation: PartitionForgetConfirmation::Replicated,
                },
                PartitionTransitionRequest::Forget {
                    subject: self.subject(),
                    keys: self.named_keys(),
                    confirmation: PartitionForgetConfirmation::Stored,
                },
                PartitionTransitionRequest::CatalogShard {
                    subject: self.subject(),
                    after: None,
                },
                PartitionTransitionRequest::CatalogShard {
                    subject: self.subject(),
                    after: Some(fingerprint),
                },
                PartitionTransitionRequest::ClaimStatus {
                    subject: self.subject(),
                    fingerprint,
                },
                PartitionTransitionRequest::Takeover {
                    subject: self.subject(),
                    key: self.key(),
                },
            ]
        }

        /// Up to three named keys, as a catalog page and a forget carry them.
        fn named_keys(&self) -> Vec<PartitionCatalogKey> {
            let mut keys = Vec::new();
            for index in 0..self.keys % 4 {
                let mut fingerprint = self.fingerprint;
                fingerprint[0] = index;
                keys.push(PartitionCatalogKey {
                    fingerprint: BranchKeyFingerprint::new(fingerprint),
                    key: self.key(),
                });
            }
            keys
        }

        fn holdings_request(&self) -> PartitionHoldingsRequest {
            PartitionHoldingsRequest {
                domain: self.subject().domain,
                parametrizer: ParametrizerName::parse("by_tenant")
                    .assured("the parametrizer name is valid"),
                epoch: self.subject().epoch,
            }
        }

        fn holdings(&self) -> PartitionHoldingsResponse {
            PartitionHoldingsResponse {
                units: vec![UnitPartitionHoldings {
                    entity: self.subject().entity,
                    unit: Unit::partition(self.holder),
                    counts: UnitPartitionCounts {
                        held: self.held,
                        claiming: self.claiming,
                        waiting: self.waiting,
                        claimed: self.claimed,
                    },
                }],
            }
        }

        fn answers(&self) -> Vec<Result<PartitionTransitionAnswer, RemoteOperationFailure>> {
            let metadata = RemoteRuntimeRecordMetadata {
                ingested_at_low_watermark: Timestamp::from_unix_nanos(self.watermark),
                ingested_at_high_watermark: Timestamp::from_unix_nanos(self.watermark),
            };
            let checkpoint = ReleasedCheckpoint {
                placement: StatePlacementEnvelope {
                    domain: self.subject().domain,
                    state: RuntimeState::Deduplicator {
                        schema: SchemaFingerprint::from_digest(self.fingerprint),
                    },
                    kind: ModelKind::Deduplicator,
                    identifier: ModelName::parse("distinct").assured("the name is valid"),
                    unit: Unit::partition(self.holder),
                    branch_key: self.key(),
                },
                snapshot: StateSnapshotEnvelope {
                    lineage: CheckpointLineage::new(0),
                    lsm: self.lsm,
                    length: self.length,
                    digest: self.fingerprint,
                },
            };
            let next = if self.last_page {
                None
            } else {
                Some(BranchKeyFingerprint::new(self.fingerprint))
            };
            let start = HolderStart {
                lineage: CheckpointLineage::new(self.lineage),
                sequence: self.sequence,
            };
            vec![
                Ok(PartitionTransitionAnswer::Located(None)),
                Ok(PartitionTransitionAnswer::Located(Some(
                    PartitionKeyLocation {
                        origin: self.origin(),
                        standing: nervix_models::InheritedCopyStanding::Retained,
                    },
                ))),
                Ok(PartitionTransitionAnswer::Located(Some(
                    PartitionKeyLocation {
                        origin: self.origin(),
                        standing: nervix_models::InheritedCopyStanding::Begun,
                    },
                ))),
                Ok(PartitionTransitionAnswer::Located(Some(
                    PartitionKeyLocation {
                        origin: self.origin(),
                        standing: nervix_models::InheritedCopyStanding::Claimed,
                    },
                ))),
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::NotHeld,
                )),
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::GivenTo(Unit::partition(self.claimant)),
                )),
                Ok(PartitionTransitionAnswer::Forgotten),
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::Released {
                        key: ReleasedKey::Row(ReleasedRow {
                            batch: self.row.clone(),
                            metadata,
                        }),
                        start,
                    },
                )),
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::Released {
                        key: ReleasedKey::Branch(ReleasedBranch {
                            incarnation: self.incarnation,
                            last_activity: Timestamp::from_unix_nanos(self.watermark),
                            checkpoints: vec![checkpoint],
                        }),
                        start,
                    },
                )),
                Ok(PartitionTransitionAnswer::CatalogShard(
                    PartitionCatalogShard {
                        keys: self
                            .named_keys()
                            .into_iter()
                            .map(|key| PartitionCatalogEntry {
                                key,
                                status: PartitionCatalogStatus::Claimable,
                            })
                            .collect(),
                        next,
                    },
                )),
                Ok(PartitionTransitionAnswer::CatalogShard(
                    PartitionCatalogShard {
                        keys: self
                            .named_keys()
                            .into_iter()
                            .map(|key| PartitionCatalogEntry {
                                key,
                                status: PartitionCatalogStatus::AwaitingReplicaRemoval,
                            })
                            .collect(),
                        next,
                    },
                )),
                Ok(PartitionTransitionAnswer::ClaimStatus(
                    PartitionKeyTakeover::Taken,
                )),
                Ok(PartitionTransitionAnswer::ClaimStatus(
                    PartitionKeyTakeover::Claiming,
                )),
                Ok(PartitionTransitionAnswer::ClaimStatus(
                    PartitionKeyTakeover::Absent,
                )),
                Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Settled)),
                Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Pending)),
                Err(self.refusal()),
                Err(RemoteOperationFailure::not_ready(
                    RemoteOperationSubject::moving_unit(
                        &self.subject().domain,
                        NodeUnitRef::new(self.subject().entity, Unit::partition(self.holder)),
                        &ClusterNodeName::parse("node-1").assured("a fixed node name is valid"),
                    ),
                )),
            ]
        }

        fn refusal(&self) -> RemoteOperationFailure {
            RemoteOperationFailure::not_ready(RemoteOperationSubject::Entity {
                domain: self.subject().domain,
                entity: self.subject().entity,
            })
        }

        fn offer(&self) -> PartitionKeyOfferRequest {
            PartitionKeyOfferRequest {
                subject: self.subject(),
                key: self.key(),
            }
        }

        fn demand(&self) -> PartitionKeyDemandRequest {
            PartitionKeyDemandRequest {
                subject: self.subject(),
                key: self.key(),
            }
        }

        fn demand_answers(&self) -> [PartitionKeyDemandResponse; 2] {
            [Ok(()), Err(self.refusal())].map(|result| PartitionKeyDemandResponse { result })
        }

        fn offer_ends(&self) -> [PartitionKeyOfferResponse; 3] {
            [
                Ok(PartitionKeyOfferEnd::Keep),
                Ok(PartitionKeyOfferEnd::Forget),
                Err(self.refusal()),
            ]
            .map(|result| PartitionKeyOfferResponse { result })
        }
    }

    impl ClaimWireCase {
        /// The question about holding units' holdings and its answer, which an owner that stops
        /// leaves empty.
        fn holdings_awaited(
            &self,
        ) -> (
            PartitionHoldingsAwaitedRequest,
            PartitionHoldingsAwaitedResponse,
        ) {
            let subject = self.subject();
            let published = UnitHoldingsRevision::Published { revision: self.lsm };
            let known = match self.keys % 3 {
                0 => None,
                1 => Some(UnitHoldingsRevision::Unpublished),
                _ => Some(published),
            };
            let request = PartitionHoldingsAwaitedRequest {
                units: vec![AwaitedUnitHoldings {
                    domain: subject.domain.clone(),
                    entity: subject.entity.clone(),
                    unit: Unit::partition(self.holder),
                    known,
                }],
            };
            let changed = if self.last_page {
                Vec::new()
            } else {
                vec![ChangedUnitHoldings {
                    domain: subject.domain,
                    entity: subject.entity,
                    unit: Unit::partition(self.holder),
                    holdings: published,
                }]
            };
            (request, PartitionHoldingsAwaitedResponse { changed })
        }
    }

    /// `message` as the peer of a request of `class` reads it.
    async fn assert_round_trip<M>(executor: &Executor, class: PoolClass, message: M)
    where
        M: RkyvMessage + Clone + std::fmt::Debug + PartialEq,
    {
        let limit = class.payload_limit(executor);
        let (bytes, charge) = message
            .clone()
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("a bounded claim exchange message fits its class's payload limit");
        let (decoded, decoded_charge) = M::decode_rkyv(executor.clone(), class, bytes)
            .await
            .assured("the production encoder's message decodes");
        assert_eq!(decoded, message);
        drop(decoded_charge);
        drop(charge);
    }

    /// Every request and answer of the claim exchange keeps its complete value through the
    /// production wire codec of its class: every lookup, release at either time, forget, catalog
    /// cursor and takeover question under every kind of claim, every location, claim outcome with
    /// the start that released a key, confirmed forget, catalog page and takeover answer, including
    /// a refusal, the offer of a key with each of its ends, the demand for a key with its answers,
    /// the holdings question with its answer, and the held question about holding units' holdings
    /// with its answer.
    #[test]
    fn bolero_partition_transition_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the ordinary test runtime builds");
        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .with_type::<ClaimWireCase>()
            .for_each(|case| {
                runtime.block_on(async {
                    let executor = Executor::default();
                    let claims = PartitionTransitionRequest::CLASS;
                    for request in case.requests() {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, claims, BranchClaimRequest(request.clone()))
                            .await;
                        assert_round_trip(&executor, claims, StateClaimRequest(request.clone()))
                            .await;
                        assert_round_trip(
                            &executor,
                            claims,
                            ProcessorClaimRequest(request.clone()),
                        )
                        .await;
                        assert_round_trip(&executor, claims, ProcessorForgetRequest(request)).await;
                    }
                    for result in case.answers() {
                        nervix_primitives::task::consume_budget().await;
                        let answer = PartitionTransitionResponse { result };
                        assert_round_trip(&executor, claims, answer).await;
                    }
                    let offers = PartitionKeyOfferRequest::CLASS;
                    assert_round_trip(&executor, offers, case.offer()).await;
                    for end in case.offer_ends() {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, offers, end).await;
                    }
                    let demands = PartitionKeyDemandRequest::CLASS;
                    assert_round_trip(&executor, demands, case.demand()).await;
                    for answer in case.demand_answers() {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, demands, answer).await;
                    }
                    let holdings = PartitionHoldingsRequest::CLASS;
                    assert_round_trip(&executor, holdings, case.holdings_request()).await;
                    assert_round_trip(&executor, holdings, case.holdings()).await;
                    let awaited = PartitionHoldingsAwaitedRequest::CLASS;
                    let (question, answered) = case.holdings_awaited();
                    assert_round_trip(&executor, awaited, question).await;
                    assert_round_trip(&executor, awaited, answered).await;
                    let snapshot = executor.snapshot();
                    assert_eq!(snapshot.management_memory.reserved_bytes, 0);
                    assert_eq!(snapshot.bulk_memory.reserved_bytes, 0);
                });
            });
    }

    /// Two nodes that offer each other keys hold their offers while each claims from the other. An
    /// offer in a command slot could take the last one a claim it waits for needs.
    #[test]
    fn a_held_offer_waits_in_no_slot_its_claim_needs() {
        assert_eq!(StateClaimRequest::CLASS, PoolClass::Commands);
        assert_eq!(ProcessorClaimRequest::CLASS, PoolClass::Commands);
        assert_eq!(PartitionKeyOfferRequest::CLASS, PoolClass::Management);
        assert_eq!(PartitionKeyOfferRequest::SUBQUOTA, RequestSubquota::Shared);
        assert_eq!(PartitionKeyOfferRequest::ANSWER, RequestAnswer::Held);
    }

    /// The keys whose records wait can be demanded all at once, and each has its claim made. No
    /// demand keeps its slot until that claim ends, or takes one that only claims have, and none
    /// refuses a key as too long that a claim would carry.
    #[test]
    fn a_demand_carries_every_key_a_claim_does_and_waits_in_no_slot() {
        assert_eq!(PartitionKeyDemandRequest::CLASS, StateClaimRequest::CLASS);
        assert_eq!(PartitionKeyDemandRequest::SUBQUOTA, RequestSubquota::Shared);
        assert_ne!(StateClaimRequest::SUBQUOTA, RequestSubquota::Shared);
        assert_eq!(PartitionKeyDemandRequest::ANSWER, RequestAnswer::Immediate);
    }
}
