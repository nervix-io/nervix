//! The requests through which the units of a branch-keyed entity move the keys a parametrizer's
//! previous partition count placed elsewhere, and through which a node reports how far that move
//! is.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The subject of a claim between two units of one entity, the claim exchange (a
//!   release followed by a forget) with its typed outcomes, the offer through which a holding unit
//!   has a key claimed that no record waits for, the catalog shard a claimant reads from each unit
//!   of its entity, the holdings a node reports for a parametrizer's transition, and the drain
//!   question through which the leader waits for a node's units to settle.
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
    BranchKeyFingerprint, CoordinationIdentity, DomainName, NodeRef, NodeUnitRef, ParametrizerName,
    PartitionEpochNumber, RemoteRuntimeRecordMetadata, Timestamp, Unit, UnitPartitionCounts,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    InterconnectRequest, PoolClass, RemoteOperationFailure, RequestAnswer, RequestSubquota,
    runtime_state::{StatePlacementEnvelope, StateSnapshotEnvelope},
};

/// The two units of one entity a claim concerns, in the epoch whose count placed the key in the
/// claimant while its previous count placed it in the holder.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionClaimSubject {
    pub domain: DomainName,
    /// The processor or relay whose units the key moves between.
    pub entity: NodeRef,
    pub epoch: PartitionEpochNumber,
    /// The unit that may hold the key under the previous count.
    pub holder: Unit,
    /// The unit the current count places the key in.
    pub claimant: Unit,
}

/// One step of a claim. A holder keeps the key's state after releasing it, until the claimant
/// installed it and asks the holder to forget it, so neither side's failure loses the state.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionClaimStep {
    /// Release the key for input of it that waits in the claimant, once its branch finished the
    /// work it holds.
    Release,
    /// Release the key only while its branch holds no work: the claimant has no input of it that
    /// waits, so the holder refuses rather than let the key's state wait anywhere.
    ReleaseAtRest,
    Forget,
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

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum PartitionClaimOutcome {
    /// The holding unit holds no state for the key: it expired there or never reached it.
    NotHeld,
    Released(ReleasedKey),
    Forgotten,
}

/// One key of a catalog page: its fingerprint, which orders the shard, and its fields, which name
/// the key in a claim.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionCatalogKey {
    pub fingerprint: BranchKeyFingerprint,
    pub key: nervix_models::RemoteBranchKey,
}

/// One page of a catalog shard: the keys one holding unit holds that the current count places in
/// the claimant, in fingerprint order.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionCatalogShard {
    pub keys: Vec<PartitionCatalogKey>,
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

/// What one unit's owner is asked about a parametrizer's partition transition.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum PartitionTransitionRequest {
    /// Locate one demanded key when the external publisher's partitioner is unknown. This never
    /// broadcasts a complete key catalog to every destination partition.
    Locate {
        subject: PartitionClaimSubject,
        fingerprint: BranchKeyFingerprint,
    },
    /// Release or forget one key at its holding unit.
    Claim {
        subject: PartitionClaimSubject,
        key: nervix_models::RemoteBranchKey,
        step: PartitionClaimStep,
    },
    /// The keys one holding unit holds that land in the claimant's unit, after the cursor a
    /// previous page returned.
    CatalogShard {
        subject: PartitionClaimSubject,
        after: Option<BranchKeyFingerprint>,
    },
    /// The keys every unit of the parametrizer's entities this node owns still holds outside their
    /// partition, and the keys each claimed in the epoch.
    Holdings {
        domain: DomainName,
        parametrizer: ParametrizerName,
        epoch: PartitionEpochNumber,
    },
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum PartitionTransitionAnswer {
    Located(Option<PartitionKeyLocation>),
    Claim(PartitionClaimOutcome),
    CatalogShard(PartitionCatalogShard),
    Holdings(Vec<UnitPartitionHoldings>),
}

/// The admitted origin of a retained copy, used to select the newest installed claimant when
/// several topology changes occur before a previous holder has forgotten its copy.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionKeyLocation {
    pub origin: Option<nervix_models::InheritedPartitionOrigin>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PartitionTransitionResponse {
    pub result: Result<PartitionTransitionAnswer, RemoteOperationFailure>,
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

impl InterconnectRequest for PartitionTransitionRequest {
    type Response = PartitionTransitionResponse;

    const NAME: &'static str = "partition_transition";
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
    /// Keep it, and offer the key again: no stored lifecycle of the claimant names the key yet. The
    /// claimant only just installed the key's state, claims the key for a record of it, or could
    /// not claim it.
    Keep,
    /// Forget it: a stored lifecycle of the claimant names the key, or the copy is an outdated one
    /// that came back with the holder after a crash.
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

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod properties {
    use meticulous::ResultExt as _;
    use nervix_execution::Executor;
    use nervix_models::{
        ModelKind, ModelName, RemoteRuntimeField, RemoteRuntimeValue, SchemaFingerprint,
    };

    use super::*;
    use crate::{
        RemoteOperationSubject, RkyvMessage, RuntimeState,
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
            let origin =
                (!self.keys.is_multiple_of(2)).then(|| nervix_models::InheritedPartitionOrigin {
                    partition: nervix_models::ExternalPartition::new(self.holder),
                    epoch: self.subject().epoch,
                    unit: self.subject().holder,
                });
            nervix_models::RemoteBranchKey::parametrized(fields, origin)
        }

        fn requests(&self) -> Vec<PartitionTransitionRequest> {
            let fingerprint = BranchKeyFingerprint::new(self.fingerprint);
            vec![
                PartitionTransitionRequest::Claim {
                    subject: self.subject(),
                    key: self.key(),
                    step: PartitionClaimStep::Release,
                },
                PartitionTransitionRequest::Claim {
                    subject: self.subject(),
                    key: self.key(),
                    step: PartitionClaimStep::ReleaseAtRest,
                },
                PartitionTransitionRequest::Claim {
                    subject: self.subject(),
                    key: self.key(),
                    step: PartitionClaimStep::Forget,
                },
                PartitionTransitionRequest::CatalogShard {
                    subject: self.subject(),
                    after: None,
                },
                PartitionTransitionRequest::CatalogShard {
                    subject: self.subject(),
                    after: Some(fingerprint),
                },
                PartitionTransitionRequest::Holdings {
                    domain: self.subject().domain,
                    parametrizer: ParametrizerName::parse("by_tenant")
                        .assured("the parametrizer name is valid"),
                    epoch: self.subject().epoch,
                },
            ]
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
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: self.lsm,
                    length: self.length,
                    digest: self.fingerprint,
                },
            };
            let mut keys = Vec::new();
            for index in 0..self.keys % 4 {
                let mut fingerprint = self.fingerprint;
                fingerprint[0] = index;
                keys.push(PartitionCatalogKey {
                    fingerprint: BranchKeyFingerprint::new(fingerprint),
                    key: self.key(),
                });
            }
            let next = if self.last_page {
                None
            } else {
                Some(BranchKeyFingerprint::new(self.fingerprint))
            };
            vec![
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::NotHeld,
                )),
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::Forgotten,
                )),
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::Released(ReleasedKey::Row(ReleasedRow {
                        batch: self.row.clone(),
                        metadata,
                    })),
                )),
                Ok(PartitionTransitionAnswer::Claim(
                    PartitionClaimOutcome::Released(ReleasedKey::Branch(ReleasedBranch {
                        incarnation: self.incarnation,
                        last_activity: Timestamp::from_unix_nanos(self.watermark),
                        checkpoints: vec![checkpoint],
                    })),
                )),
                Ok(PartitionTransitionAnswer::CatalogShard(
                    PartitionCatalogShard { keys, next },
                )),
                Ok(PartitionTransitionAnswer::Holdings(vec![
                    UnitPartitionHoldings {
                        entity: self.subject().entity,
                        unit: Unit::partition(self.holder),
                        counts: UnitPartitionCounts {
                            held: self.held,
                            claiming: self.claiming,
                            waiting: self.waiting,
                            claimed: self.claimed,
                        },
                    },
                ])),
                Err(self.refusal()),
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

        fn offer_ends(&self) -> [PartitionKeyOfferResponse; 3] {
            [
                Ok(PartitionKeyOfferEnd::Keep),
                Ok(PartitionKeyOfferEnd::Forget),
                Err(self.refusal()),
            ]
            .map(|result| PartitionKeyOfferResponse { result })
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
    /// production wire codec of its class: every claim step, catalog cursor and holdings request,
    /// every claim outcome, catalog page and holdings answer, including a refusal, and the offer of
    /// a key with each of its ends.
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
                        assert_round_trip(&executor, claims, request).await;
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
        assert_eq!(PartitionTransitionRequest::CLASS, PoolClass::Commands);
        assert_eq!(PartitionKeyOfferRequest::CLASS, PoolClass::Management);
        assert_eq!(PartitionKeyOfferRequest::SUBQUOTA, RequestSubquota::Shared);
        assert_eq!(PartitionKeyOfferRequest::ANSWER, RequestAnswer::Held);
    }
}
