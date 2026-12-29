//! Typed branch decisions and follower reports exchanged between cluster nodes.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The request and response shapes for one parametrizer partition.
//! - **Depends on.** Typed partition, key, time and request vocabulary.
//! - **Must not know.** Which branch to remove or how a follower runs its branch part.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "carries typed partition decisions over interconnect")
)]

use nervix_models::{
    BranchWasmStates, ClusterNodeName, CommandExecutionReference, DomainName, ModelName,
    NodeUnitRef, ParametrizerName, PartitionEpochNumber, RemoteBranchKey, Timestamp, Unit,
    WasmSavedStateRejection, WasmStateGeneration, WasmStateRecoveryAdmission,
    WasmStateRecoveryOutcome,
};
use rkyv::{Archive, Deserialize, Serialize};
use thiserror::Error;

use crate::{InterconnectRequest, PoolClass, RemoteOperationFailure, RequestSubquota};

/// The one scheduled unit whose registry decides a branch's lifetime.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct BranchPartitionSubject {
    pub domain: DomainName,
    pub parametrizer: ParametrizerName,
    pub unit: Unit,
    pub epoch: PartitionEpochNumber,
}

/// The two ways a route may ask for a place. The draining wait is implemented by the later
/// graceful-lifecycle task; carrying the distinction now keeps its request protocol stable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum BranchPlaceMode {
    EvictBusy,
    DrainedOnly,
}

/// A generator's own output is identified separately because it does not refresh branch TTL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum BranchActivitySource {
    EntrypointInput,
    ProcessorInput,
    GeneratorInput,
    GeneratorOutput,
}

/// A typed transition the owner chose; a follower may apply it but never choose a replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum BranchDecisionKind {
    Create,
    Keep,
    Drain,
    Remove,
    /// The same lifetime, whose WASM guest-state record changed.
    Record,
}

impl BranchDecisionKind {
    /// Whether the decision ends a lifetime of the branch, or begins to end it. Whoever holds
    /// something of that lifetime then has to look at it again.
    pub fn ends_lifetime(self) -> bool {
        match self {
            Self::Drain | Self::Remove => true,
            Self::Create | Self::Keep | Self::Record => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct BranchDecisionChange {
    pub key: RemoteBranchKey,
    pub incarnation: u64,
    pub kind: BranchDecisionKind,
    /// The lifetime's WASM guest-state record after the change, for a change that keeps or records
    /// the lifetime. Empty for a drain or a removal.
    pub wasm: BranchWasmStates,
}

/// One committed table revision. Removal and creation caused by one admission travel together.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct BranchTablePublication {
    pub subject: BranchPartitionSubject,
    /// The revision the changes were made to. A view at any other one missed something, so it
    /// needs the complete table instead.
    pub follows: u64,
    pub version: u64,
    pub changes: Vec<BranchDecisionChange>,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct BranchTableEntryWire {
    pub key: RemoteBranchKey,
    pub incarnation: u64,
    pub draining: bool,
    pub wasm: BranchWasmStates,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub enum BranchOwnershipRequest {
    /// The entry point retains its one source record and acknowledgement until this is answered.
    Place {
        subject: BranchPartitionSubject,
        key: RemoteBranchKey,
        source: ClusterNodeName,
        request: u64,
        mode: BranchPlaceMode,
        accepted_at: Timestamp,
    },
    /// Cancels a place request that the entry point no longer needs.
    Withdraw {
        subject: BranchPartitionSubject,
        source: ClusterNodeName,
        request: u64,
    },
    /// Activity of an input or output, with generator output distinguished from input because
    /// it cannot refresh TTL.
    Report {
        subject: BranchPartitionSubject,
        key: RemoteBranchKey,
        incarnation: u64,
        source: BranchActivitySource,
        accepted_at: Timestamp,
    },
    /// The work this follower's part still owns that must finish before a drain is complete.
    /// Zero expresses that its part contributes nothing; subscriptions send no report at all.
    Progress {
        subject: BranchPartitionSubject,
        key: RemoteBranchKey,
        incarnation: u64,
        part: NodeUnitRef,
        pending_work: u64,
    },
    /// The owner of a WASM processor's unit asks the owner to record, in the entry of the branch's
    /// lifetime `incarnation`, that the branch began `generation` of `processor`'s guest state, as
    /// a coordinated reset of that one branch commits. Answered once the record is saved and
    /// published.
    BeginWasmGeneration {
        subject: BranchPartitionSubject,
        key: RemoteBranchKey,
        incarnation: u64,
        processor: ModelName,
        generation: WasmStateGeneration,
    },
    /// The leader asks the owner what the refused `generation` of `processor`'s guest state in the
    /// branch's lifetime `incarnation` is entitled to, recording an admitted attempt in the entry
    /// before it answers.
    AdmitWasmRecovery {
        subject: BranchPartitionSubject,
        key: RemoteBranchKey,
        incarnation: u64,
        processor: ModelName,
        generation: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
    },
    /// The leader records what the admitted recovery attempt `request` achieved.
    SettleWasmRecovery {
        subject: BranchPartitionSubject,
        key: RemoteBranchKey,
        incarnation: u64,
        processor: ModelName,
        request: CommandExecutionReference,
        outcome: WasmStateRecoveryOutcome,
    },
    /// A follower asks whether the table it holds is still the owner's. Its node may have been out
    /// of reach, or stood still, without noticing, so it cannot tell by itself. The owner answers
    /// once the follower holds its present table, which it sends first to one that missed a change.
    ConfirmTable {
        subject: BranchPartitionSubject,
        /// What the follower holds of the owner's table. One that lost the table it had confirmed,
        /// as a restarted node has, names none, and the owner could not know that otherwise.
        held: HeldBranchTable,
    },
}

/// What a partition's owner tells one follower. The placements and activity reports that wait for
/// the owner hold shared command streams meanwhile, on every node. The owner's news travels on
/// reserved Commands streams, so it never waits for a stream that only its own answer can free.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub enum BranchPublicationRequest {
    /// The owner sends its committed transition to a node's one view of this partition.
    Publish(BranchTablePublication),
    /// The owner asks a follower to fetch its complete table in bounded pages before another
    /// place is answered. The follower installs the assembled view only after every page arrives.
    ReplaceTable {
        subject: BranchPartitionSubject,
        version: u64,
    },
}

impl BranchPublicationRequest {
    /// The partition whose owner sends this news.
    pub fn subject(&self) -> &BranchPartitionSubject {
        match self {
            Self::Publish(publication) => &publication.subject,
            Self::ReplaceTable { subject, .. } => subject,
        }
    }
}

/// Why a node answered a question about a partition, or its owner's news, with nothing.
#[derive(Debug, Clone, PartialEq, Eq, Error, Archive, Serialize, Deserialize)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the fixed wire response classifies why a node took no part in a partition's \
                  exchange"
    )
)]
pub enum BranchExchangeRefusal {
    /// The node could not build the committed graphs and runs none. It owns no partition and
    /// follows none, whatever the schedule says, and asking again changes nothing until it loads
    /// its graphs. So whoever asked goes on without it, as without a node that is down.
    #[error("the node that answered runs no graph")]
    RunsNoGraph,
    /// The node runs graphs, and refused or failed this operation.
    #[error("{0}")]
    Operation(RemoteOperationFailure),
}

/// The table a follower holds, as it answers an owner's news and as it asks whether that table is
/// still the owner's. It names what the follower has rather than what it was sent, so an owner that
/// reads another revision here knows what is missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct HeldBranchTable {
    /// The revision of the asking owner's table, absent when the follower holds none of it.
    pub version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct BranchPublicationResponse {
    pub result: Result<HeldBranchTable, BranchExchangeRefusal>,
}

/// A follower reads one bounded page while it may hold a branch placement request open. Page
/// reads use a reserved Commands stream, so a full shared command quota cannot keep the owner
/// waiting for a page that the follower has no stream to request.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct BranchTablePageRequest {
    pub subject: BranchPartitionSubject,
    pub version: Option<u64>,
    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub enum BranchOwnershipAnswer {
    Placed {
        incarnation: u64,
        version: u64,
    },
    Withdrawn,
    Reported,
    /// The follower that asked holds the table the owner had when it answered.
    TableConfirmed,
    Table {
        version: u64,
        total: u64,
        entries: Vec<BranchTableEntryWire>,
    },
    /// The WASM guest-state record is saved and published at `version`.
    WasmRecorded {
        version: u64,
    },
    /// What a refused lifetime is entitled to. A lifetime the branch has already left, or a
    /// branch that ended, is answered as already recovered: there is nothing left to discard.
    WasmRecovery(WasmStateRecoveryAdmission),
    /// Whether the settled attempt was the one recorded and still unresolved.
    WasmRecoverySettled {
        settled: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct BranchOwnershipResponse {
    pub result: Result<BranchOwnershipAnswer, BranchExchangeRefusal>,
}

impl InterconnectRequest for BranchOwnershipRequest {
    type Response = BranchOwnershipResponse;

    const NAME: &'static str = "branch_ownership";
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
}

impl InterconnectRequest for BranchPublicationRequest {
    type Response = BranchPublicationResponse;

    const NAME: &'static str = "branch_publication";
    const CLASS: PoolClass = PoolClass::Commands;
    const SUBQUOTA: RequestSubquota = RequestSubquota::BranchPublication;
}

impl InterconnectRequest for BranchTablePageRequest {
    type Response = BranchOwnershipResponse;

    const NAME: &'static str = "branch_table_page";
    const CLASS: PoolClass = PoolClass::Commands;
    const SUBQUOTA: RequestSubquota = RequestSubquota::BranchTable;
}

#[cfg(test)]
mod properties {
    use std::num::NonZeroUsize;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_execution::Executor;
    use nervix_models::{ModelKind, ModelName, NodeRef, RemoteRuntimeField, RemoteRuntimeValue};

    use super::*;
    use crate::{RemoteOperationSubject, RkyvMessage};

    #[derive(Debug, bolero::TypeGenerator)]
    struct OwnershipWireCase {
        epoch: u64,
        partition: u32,
        value: i64,
        incarnation: u64,
        follows: u64,
        revision: u64,
        request: u64,
        time: i64,
        pending: u64,
        draining: bool,
        generation: u64,
        rejection: bool,
        outcome: u8,
        change_count: u8,
    }

    impl OwnershipWireCase {
        fn subject(&self) -> BranchPartitionSubject {
            BranchPartitionSubject {
                domain: DomainName::parse("orders").assured("valid domain"),
                parametrizer: ParametrizerName::parse("tenants").assured("valid branch"),
                unit: Unit::partition(self.partition),
                epoch: PartitionEpochNumber::new(
                    std::num::NonZeroU64::new(self.epoch.max(1)).assured("positive epoch"),
                ),
            }
        }

        fn unit(&self) -> NodeUnitRef {
            NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::Parametrizer,
                    ModelName::parse("tenants").assured("valid branch"),
                ),
                Unit::partition(self.partition),
            )
        }

        fn key(&self) -> RemoteBranchKey {
            RemoteBranchKey::parametrized(
                vec![RemoteRuntimeField {
                    name: "tenant".to_owned(),
                    value: RemoteRuntimeValue::I64(self.value),
                }]
                .into_boxed_slice(),
                None,
            )
        }

        fn processor(&self) -> ModelName {
            ModelName::parse("guest").assured("valid processor")
        }

        fn generation(&self) -> WasmStateGeneration {
            WasmStateGeneration::try_from(self.generation.max(1)).assured("positive generation")
        }

        fn rejection(&self) -> WasmSavedStateRejection {
            match self.rejection {
                true => WasmSavedStateRejection::SnapshotEnvelope,
                false => WasmSavedStateRejection::ApplicationState,
            }
        }

        fn reset(&self) -> CommandExecutionReference {
            CommandExecutionReference::parse(format!("wasm-recovery.{}", self.generation()))
                .assured("a generation renders as reference characters")
        }

        fn outcome(&self) -> WasmStateRecoveryOutcome {
            match self.outcome % 3 {
                0 => WasmStateRecoveryOutcome::Attempted,
                1 => WasmStateRecoveryOutcome::Recovered,
                _ => WasmStateRecoveryOutcome::Failed,
            }
        }

        /// A lifetime's WASM record: a generation of its own, and a recovery attempt that may be
        /// settled.
        fn wasm(&self) -> BranchWasmStates {
            let mut wasm = BranchWasmStates::none();
            wasm.begin_generation(self.processor(), self.generation());
            let budget = wasm.recovery_of(self.processor());
            budget.admit(self.generation(), self.rejection(), self.reset());
            budget.settle(&self.reset(), self.outcome());
            wasm
        }

        fn change(&self, kind: BranchDecisionKind) -> BranchDecisionChange {
            BranchDecisionChange {
                key: self.key(),
                incarnation: self.incarnation,
                kind,
                wasm: self.wasm(),
            }
        }

        fn publication(&self) -> BranchTablePublication {
            let kinds = [
                BranchDecisionKind::Create,
                BranchDecisionKind::Keep,
                BranchDecisionKind::Drain,
                BranchDecisionKind::Remove,
                BranchDecisionKind::Record,
            ];
            BranchTablePublication {
                subject: self.subject(),
                follows: self.follows,
                version: self.revision,
                changes: kinds
                    .into_iter()
                    .take(usize::from(self.change_count % 6))
                    .map(|kind| self.change(kind))
                    .collect(),
            }
        }

        fn entries(&self) -> Vec<BranchTableEntryWire> {
            vec![BranchTableEntryWire {
                key: self.key(),
                incarnation: self.incarnation,
                draining: self.draining,
                wasm: self.wasm(),
            }]
        }

        fn requests(&self) -> Vec<BranchOwnershipRequest> {
            let source = ClusterNodeName::parse("node-1").assured("valid node");
            let part = NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::Deduplicator,
                    ModelName::parse("distinct").assured("valid processor"),
                ),
                Unit::partition(self.partition),
            );
            let mut requests = Vec::new();
            for mode in [BranchPlaceMode::EvictBusy, BranchPlaceMode::DrainedOnly] {
                requests.push(BranchOwnershipRequest::Place {
                    subject: self.subject(),
                    key: self.key(),
                    source: source.clone(),
                    request: self.request,
                    mode,
                    accepted_at: Timestamp::from_unix_nanos(self.time),
                });
            }
            requests.push(BranchOwnershipRequest::Withdraw {
                subject: self.subject(),
                source,
                request: self.request,
            });
            for source in [
                BranchActivitySource::EntrypointInput,
                BranchActivitySource::ProcessorInput,
                BranchActivitySource::GeneratorInput,
                BranchActivitySource::GeneratorOutput,
            ] {
                requests.push(BranchOwnershipRequest::Report {
                    subject: self.subject(),
                    key: self.key(),
                    incarnation: self.incarnation,
                    source,
                    accepted_at: Timestamp::from_unix_nanos(self.time),
                });
            }
            requests.push(BranchOwnershipRequest::Progress {
                subject: self.subject(),
                key: self.key(),
                incarnation: self.incarnation,
                part,
                pending_work: self.pending,
            });
            requests.push(BranchOwnershipRequest::BeginWasmGeneration {
                subject: self.subject(),
                key: self.key(),
                incarnation: self.incarnation,
                processor: self.processor(),
                generation: self.generation(),
            });
            requests.push(BranchOwnershipRequest::AdmitWasmRecovery {
                subject: self.subject(),
                key: self.key(),
                incarnation: self.incarnation,
                processor: self.processor(),
                generation: self.generation(),
                rejection: self.rejection(),
            });
            requests.push(BranchOwnershipRequest::SettleWasmRecovery {
                subject: self.subject(),
                key: self.key(),
                incarnation: self.incarnation,
                processor: self.processor(),
                request: self.reset(),
                outcome: self.outcome(),
            });
            for version in [Some(self.revision), None] {
                requests.push(BranchOwnershipRequest::ConfirmTable {
                    subject: self.subject(),
                    held: HeldBranchTable { version },
                });
            }
            requests
        }

        fn publications(&self) -> Vec<BranchPublicationRequest> {
            vec![
                BranchPublicationRequest::Publish(self.publication()),
                BranchPublicationRequest::ReplaceTable {
                    subject: self.subject(),
                    version: self.revision,
                },
            ]
        }

        fn refusals(&self) -> Vec<BranchExchangeRefusal> {
            let owner = ClusterNodeName::parse("node-1").assured("valid node");
            let subjects = [
                RemoteOperationSubject::Entity {
                    domain: self.subject().domain,
                    entity: self.unit().node,
                },
                RemoteOperationSubject::moving_unit(&self.subject().domain, self.unit(), &owner),
                RemoteOperationSubject::MovingUnit {
                    domain: self.subject().domain,
                    unit: self.unit(),
                    node: owner,
                    claimant: Some(ClusterNodeName::parse("node-2").assured("valid node")),
                },
            ];
            let mut refusals = vec![BranchExchangeRefusal::RunsNoGraph];
            for subject in subjects {
                refusals.push(BranchExchangeRefusal::Operation(
                    RemoteOperationFailure::not_ready(subject),
                ));
            }
            refusals
        }

        fn held_tables(&self) -> Vec<BranchPublicationResponse> {
            let mut answers = vec![
                BranchPublicationResponse {
                    result: Ok(HeldBranchTable {
                        version: Some(self.revision),
                    }),
                },
                BranchPublicationResponse {
                    result: Ok(HeldBranchTable { version: None }),
                },
            ];
            for refusal in self.refusals() {
                answers.push(BranchPublicationResponse {
                    result: Err(refusal),
                });
            }
            answers
        }

        fn answers(&self) -> Vec<BranchOwnershipResponse> {
            let mut answers = vec![
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::Placed {
                        incarnation: self.incarnation,
                        version: self.revision,
                    }),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::Withdrawn),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::Reported),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::TableConfirmed),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::Table {
                        version: self.revision,
                        total: self
                            .entries()
                            .len()
                            .try_into()
                            .assured("bounded property entries"),
                        entries: self.entries(),
                    }),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::WasmRecorded {
                        version: self.revision,
                    }),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::WasmRecovery(
                        WasmStateRecoveryAdmission::Admitted(self.reset()),
                    )),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::WasmRecovery(
                        WasmStateRecoveryAdmission::Resumed(self.reset()),
                    )),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::WasmRecovery(
                        WasmStateRecoveryAdmission::AlreadyRecovered,
                    )),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::WasmRecovery(
                        WasmStateRecoveryAdmission::Exhausted,
                    )),
                },
                BranchOwnershipResponse {
                    result: Ok(BranchOwnershipAnswer::WasmRecoverySettled {
                        settled: self.draining,
                    }),
                },
            ];
            for refusal in self.refusals() {
                answers.push(BranchOwnershipResponse {
                    result: Err(refusal),
                });
            }
            answers
        }
    }

    async fn assert_round_trip<M>(executor: &Executor, class: PoolClass, message: M)
    where
        M: RkyvMessage + Clone + std::fmt::Debug + PartialEq,
    {
        let limit = class.payload_limit(executor);
        let (bytes, charge) = message
            .clone()
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("a bounded branch ownership message fits its class");
        let (decoded, decoded_charge) = M::decode_rkyv(executor.clone(), class, bytes)
            .await
            .assured("the production encoder's message decodes");
        assert_eq!(decoded, message);
        drop(decoded_charge);
        drop(charge);
    }

    #[test]
    fn bolero_branch_ownership_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary test runtime builds");
        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .with_type::<OwnershipWireCase>()
            .for_each(|case| {
                runtime.block_on(async {
                    let executor = Executor::default();
                    for request in case.requests() {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, PoolClass::Commands, request).await;
                    }
                    for publication in case.publications() {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, PoolClass::Commands, publication).await;
                    }
                    assert_round_trip(
                        &executor,
                        PoolClass::Commands,
                        BranchTablePageRequest {
                            subject: case.subject(),
                            version: Some(case.revision),
                            offset: 0,
                        },
                    )
                    .await;
                    for answer in case.answers() {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, PoolClass::Commands, answer).await;
                    }
                    for held in case.held_tables() {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, PoolClass::Commands, held).await;
                    }
                    let snapshot = executor.snapshot();
                    assert_eq!(snapshot.management_memory.reserved_bytes, 0);
                    assert_eq!(snapshot.bulk_memory.reserved_bytes, 0);
                })
            });
    }

    /// Up to four changes a partition's owner made to its table, under keys of every type a field
    /// can have.
    fn publication(arbitrary: &mut Arbitrary<'_>) -> BranchPublicationRequest {
        let subject = BranchPartitionSubject {
            domain: arbitrary.name(),
            parametrizer: arbitrary.name(),
            unit: arbitrary.unit(),
            epoch: PartitionEpochNumber::FIRST,
        };
        let mut changes = Vec::new();
        for _ in 0..arbitrary.entropy().count(4) {
            let kind = arbitrary.entropy().pick([
                BranchDecisionKind::Create,
                BranchDecisionKind::Keep,
                BranchDecisionKind::Drain,
                BranchDecisionKind::Record,
                BranchDecisionKind::Remove,
            ]);
            changes.push(BranchDecisionChange {
                key: arbitrary.remote_branch_key(),
                incarnation: arbitrary.entropy().any_u64(),
                kind,
                wasm: arbitrary.branch_wasm_states(),
            });
        }
        BranchPublicationRequest::Publish(BranchTablePublication {
            subject,
            follows: arbitrary.entropy().any_u64(),
            version: arbitrary.entropy().any_u64(),
            changes,
        })
    }

    /// One page of a table with up to four branches, under keys of every type a field can have.
    fn table_page(arbitrary: &mut Arbitrary<'_>) -> BranchOwnershipResponse {
        let mut entries = Vec::new();
        for _ in 0..arbitrary.entropy().count(4) {
            entries.push(BranchTableEntryWire {
                key: arbitrary.remote_branch_key(),
                incarnation: arbitrary.entropy().any_u64(),
                draining: arbitrary.entropy().flag(),
                wasm: arbitrary.branch_wasm_states(),
            });
        }
        BranchOwnershipResponse {
            result: Ok(BranchOwnershipAnswer::Table {
                version: arbitrary.entropy().any_u64(),
                total: arbitrary.entropy().any_u64(),
                entries,
            }),
        }
    }

    /// Cuts `encoded` short or changes up to four of its bytes.
    fn damage(encoded: &mut Vec<u8>, arbitrary: &mut Arbitrary<'_>) {
        if arbitrary.entropy().flag() {
            let kept = arbitrary.entropy().count(encoded.len());
            encoded.truncate(kept);
        }
        let Some(length) = NonZeroUsize::new(encoded.len()) else {
            return;
        };
        for _ in 0..arbitrary.entropy().count(4) {
            let at = arbitrary.entropy().index(length);
            encoded[at] = arbitrary.entropy().byte();
        }
    }

    /// Reads `message` after its bytes were damaged. The codec refuses it with a typed error or
    /// reads another message, which it then keeps: a peer that passed it on would send the same
    /// bytes. The bytes are compared because a damaged number of a key may be no number at all,
    /// which equals nothing.
    async fn assert_damage_is_refused_or_read<M: RkyvMessage>(
        executor: &Executor,
        message: M,
        arbitrary: &mut Arbitrary<'_>,
    ) {
        let class = PoolClass::Commands;
        let limit = class.payload_limit(executor);
        let (mut encoded, _charge) = message
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("a table record of four keys fits its class");
        damage(&mut encoded, arbitrary);
        let Ok((read, _charge)) = M::decode_rkyv(executor.clone(), class, encoded).await else {
            return;
        };
        let (sent_on, _charge) = read
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("a message that was read can be sent on");
        let (read_again, _charge) = M::decode_rkyv(executor.clone(), class, sent_on.clone())
            .await
            .assured("the production encoder's message decodes");
        let (sent_again, _charge) = read_again
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("a message that was read can be sent on");
        assert_eq!(sent_again, sent_on);
    }

    #[test]
    fn bolero_damaged_branch_table_records_fail_typed() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary test runtime builds");
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                runtime.block_on(async {
                    let executor = Executor::default();
                    if arbitrary.entropy().flag() {
                        let sent = publication(&mut arbitrary);
                        assert_damage_is_refused_or_read(&executor, sent, &mut arbitrary).await;
                    } else {
                        let sent = table_page(&mut arbitrary);
                        assert_damage_is_refused_or_read(&executor, sent, &mut arbitrary).await;
                    }
                    let memory = executor.snapshot().commands_memory;
                    assert_eq!(
                        memory.reserved_bytes, 0,
                        "a refused message gives back the memory it was read into"
                    );
                });
            });
    }
}
