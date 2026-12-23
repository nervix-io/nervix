//! What state each kind of graph node keeps, and whether a replica keeps a copy of it.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The one declaration of every state each graph node kind keeps, the configuration
//!   under which a graph node keeps a state only some graph nodes of its kind keep, and whether a
//!   replica keeps a copy of each state, naming the open task that gives a replica to a state none
//!   keeps.
//! - **Depends on.** The node kinds, and the Models whose configuration decides a state only some
//!   graph nodes of a kind keep.
//! - **Must not know.** How a runtime saves, replicates, recovers, archives or reports a state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumIter};

use crate::{
    EmitterEntity, IngestorEntity, IngestorInput, KafkaIngestor, KafkaOffsetMode,
    MaterializedStatePolicy, Model, ModelKind, OwnershipStateReset, OwnershipStateResetCause,
    RelayStateReadWay,
};

/// One state a graph node keeps, as a recovery reports it and a backup archives it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Serialize,
    Deserialize,
    AsRefStr,
    EnumIter,
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
#[strum(serialize_all = "snake_case")]
pub enum OwnershipStateComponent {
    /// The metrics a graph node aggregates over its branches.
    BranchAggregated,
    /// The branches a graph node has, which name the branches whose own states it keeps.
    BranchLifecycle,
    /// The keys a deduplicator has seen within its time.
    Deduplicator,
    /// The positions a Kafka topic ingestor has read, which the domain keeps.
    KafkaOffsets,
    /// The rows of a relay's materialized state.
    MaterializedRelay,
    /// What a WASM processor's guest saved.
    WasmProcessor,
    /// The windows a window processor has open.
    WindowProcessor,
    /// The tensors an inferencer carries from one message to the next.
    Inferencer,
    /// Rows a reorderer holds until their release time.
    ReordererRows,
    /// Records a correlator holds until their partner arrives.
    CorrelatorRecords,
    /// Messages a `REQUIRED WAIT` retains until their state is present.
    RequiredWaitMessages,
    /// Records an emitter has not completed at its completion point: the publish confirmation, or
    /// the commit.
    EmitterUncommittedRecords,
    /// Rows an Iceberg emitter staged for its next commit.
    IcebergStagedRows,
    /// What an ingestor's `RATE LIMIT` still allows.
    RateLimitAllowances,
}

/// Whether a replica keeps a copy of one state a graph node keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateReplication {
    /// The owner saves the state and its replicas keep copies of it, so a failover continues it
    /// from the newest copy that survives.
    Replicated,
    /// Only the owner's memory holds the state: nothing saves it and no replica keeps a copy, so a
    /// failover starts the graph node without it and reports that. Each such state is known debt,
    /// which only shrinks: `repair` is the open task that gives it a replica.
    HeldWithoutReplica { repair: &'static str },
}

impl StateReplication {
    /// Whether the owner saves the state and its replicas keep copies of it.
    pub fn is_replicated(self) -> bool {
        match self {
            Self::Replicated => true,
            Self::HeldWithoutReplica { .. } => false,
        }
    }
}

impl ModelKind {
    /// Every state a graph node of this kind keeps, in component order. A graph node keeps some of
    /// them only under a configuration, which [`OwnershipStateComponent::is_kept_by`] decides.
    ///
    /// The match names every kind and has no arm for the rest, so a new kind does not compile until
    /// it declares what it keeps. A kind that is configuration rather than a graph node runs nowhere
    /// and keeps nothing.
    pub fn kept_states(self) -> &'static [OwnershipStateComponent] {
        use OwnershipStateComponent as State;
        match self {
            Self::Schema
            | Self::WireJsonSchema
            | Self::WireCborSchema
            | Self::WireAvroSchema
            | Self::Codec
            | Self::Client
            | Self::Vhost
            | Self::Endpoint
            | Self::SignalingProtocol
            | Self::Placement
            | Self::Udf => &[],
            Self::Parametrizer => &[State::BranchLifecycle],
            Self::Relay => &[State::MaterializedRelay],
            Self::Generator | Self::Lookup => &[State::BranchAggregated],
            Self::Ingestor => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::KafkaOffsets,
                State::RateLimitAllowances,
            ],
            Self::Reingestor | Self::Junction => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::RequiredWaitMessages,
            ],
            Self::Deduplicator => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::Deduplicator,
                State::RequiredWaitMessages,
            ],
            Self::WasmProcessor => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::WasmProcessor,
                State::RequiredWaitMessages,
            ],
            Self::WindowProcessor => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::WindowProcessor,
                State::RequiredWaitMessages,
            ],
            Self::Inferencer => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::Inferencer,
                State::RequiredWaitMessages,
            ],
            Self::Reorderer => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::ReordererRows,
                State::RequiredWaitMessages,
            ],
            Self::Correlator => &[
                State::BranchAggregated,
                State::BranchLifecycle,
                State::CorrelatorRecords,
                State::RequiredWaitMessages,
            ],
            Self::Emitter => &[
                State::BranchAggregated,
                State::RequiredWaitMessages,
                State::EmitterUncommittedRecords,
                State::IcebergStagedRows,
            ],
        }
    }

    /// Whether every graph node of this kind keeps a branch lifecycle, which names the branches a
    /// move or a recovery carries the states of. No configuration decides it.
    pub fn keeps_branch_lifecycle(self) -> bool {
        // A kind declares each state once, a handful in all.
        self.kept_states()
            .contains(&OwnershipStateComponent::BranchLifecycle)
    }
}

impl OwnershipStateComponent {
    /// Whether a replica keeps a copy of this state, and for a state none keeps, the open task that
    /// gives it one. The match names every state, so a new state does not compile until it says.
    pub fn replication(self) -> StateReplication {
        match self {
            Self::BranchAggregated
            | Self::BranchLifecycle
            | Self::Deduplicator
            | Self::KafkaOffsets
            | Self::MaterializedRelay
            | Self::WasmProcessor
            | Self::WindowProcessor
            | Self::Inferencer
            | Self::ReordererRows => StateReplication::Replicated,
            Self::CorrelatorRecords => StateReplication::HeldWithoutReplica {
                repair: "https://app.clickup.com/t/1k5v1m77hfz",
            },
            Self::RequiredWaitMessages => StateReplication::HeldWithoutReplica {
                repair: "https://app.clickup.com/t/86bd1jt5r",
            },
            Self::EmitterUncommittedRecords => StateReplication::HeldWithoutReplica {
                repair: "https://app.clickup.com/t/86bd1jtd5",
            },
            Self::IcebergStagedRows => StateReplication::HeldWithoutReplica {
                repair: "https://app.clickup.com/t/86bd1juhh",
            },
            Self::RateLimitAllowances => StateReplication::HeldWithoutReplica {
                repair: "https://app.clickup.com/t/86bcxur83",
            },
        }
    }

    /// Whether `model`, a graph node of a kind that declares this state, keeps it. Every such graph
    /// node keeps most states; the rest only under the configuration each arm names.
    pub fn is_kept_by(self, model: &Model) -> bool {
        match self {
            Self::BranchAggregated
            | Self::BranchLifecycle
            | Self::Deduplicator
            | Self::WasmProcessor
            | Self::WindowProcessor
            | Self::ReordererRows
            | Self::CorrelatorRecords
            | Self::EmitterUncommittedRecords => true,
            // A relay keeps rows only `WITH MATERIALIZED STATE`.
            Self::MaterializedRelay => {
                matches!(model, Model::Relay(relay) if relay.materialized_state.is_some())
            }
            // A Kafka topic ingestor keeps the positions it read only `OFFSET BY DOMAIN`.
            Self::KafkaOffsets => {
                if let Model::Ingestor(ingestor) = model
                    && let IngestorInput::Transport(input) = &ingestor.input
                    && let IngestorEntity::Kafka(KafkaIngestor::Topic(topic)) = &input.source
                {
                    topic.offset_mode == KafkaOffsetMode::Domain
                } else {
                    false
                }
            }
            // An inferencer carries tensors only between the `STATE` inputs and outputs it
            // declares.
            Self::Inferencer => {
                matches!(model, Model::Inferencer(inferencer) if inferencer.state.is_some())
            }
            // Messages wait only for a `REQUIRED WAIT` among the materialized state a graph node
            // reads.
            Self::RequiredWaitMessages => model.relay_access().state_reads.iter().any(|read| {
                read.way == RelayStateReadWay::Dependency(&MaterializedStatePolicy::RequiredWait)
            }),
            // Rows wait for a commit only on their way to an Iceberg table.
            Self::IcebergStagedRows => matches!(
                model,
                Model::Emitter(emitter)
                    if matches!(emitter.connector.as_ref(), EmitterEntity::Iceberg(_))
            ),
            // An ingestor keeps allowances only for the `RATE LIMIT` clauses its body writes.
            Self::RateLimitAllowances => {
                matches!(model, Model::Ingestor(ingestor) if !ingestor.input.rate_limits().is_empty())
            }
        }
    }

    /// Whether a backup archive carries this state. A state no replica keeps has no saved form, so
    /// no archive carries it either, and an archive leaves out two states that replicas do keep.
    /// Branch-aggregated metrics are never archived: a restored entity starts its metrics afresh.
    /// The rows a reorderer holds are left out until Graceful Lifecycle 05
    /// (<https://app.clickup.com/t/86bd1jrzn>) archives them together with their acknowledgements:
    /// a source sends a row it was never answered for again after a restore, so an archived copy
    /// would come out beside it.
    pub fn is_archived(self) -> bool {
        match self.replication() {
            StateReplication::Replicated => {
                !matches!(self, Self::BranchAggregated | Self::ReordererRows)
            }
            StateReplication::HeldWithoutReplica { .. } => false,
        }
    }

    /// How a failover reports this state when it could not continue it, where `cause` is why it
    /// could not continue the states replicas keep. A state no replica keeps is lost because none
    /// keeps it, whatever became of the others.
    pub fn failover_reset(self, cause: OwnershipStateResetCause) -> OwnershipStateReset {
        let cause = match self.replication() {
            StateReplication::Replicated => cause,
            StateReplication::HeldWithoutReplica { .. } => OwnershipStateResetCause::NoReplica,
        };
        OwnershipStateReset {
            component: self,
            cause,
        }
    }
}

#[cfg(test)]
#[path = "node_state_tests.rs"]
mod tests;
