//! Semantic questions shared by text completion and typed choice controls.
//!
//! Layer: vocabulary.
//! - **Owns.** The kind of entity or value a completion candidate denotes, and which codecs and
//!   relays a reference position accepts: the one rule text completion and the typed choices
//!   both apply to each candidate.
//! - **Depends on.** Model identity vocabulary and the codec and relay Models.
//! - **Must not know.** Parser labels, source spans, registries, sessions or presentation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    BuiltinFunctionName, CodecWireFormat, CorrelatorName, CreateRelay, EmitterEntityKind,
    FieldName, IngestorEntityKind, IngestorReferenceKind, ModelKind, NodeRef, ParametrizerName,
    RelayName, RelayParametrization, ReordererName, SchemaName, StateInspectedProcessor,
    WasmProcessorName, WindowBound, WindowStateLimit, WireSchemaName,
};

/// The graph node a statement names as `<kind> <name> [MATERIALIZED] STATE` to read or change one
/// of its state tables.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum StateTableTarget {
    MaterializedRelay(RelayName),
    Processor(StateInspectedProcessor),
}

impl StateTableTarget {
    pub const fn model_kind(&self) -> ModelKind {
        match self {
            Self::MaterializedRelay(_) => ModelKind::Relay,
            Self::Processor(processor) => processor.model_kind(),
        }
    }

    pub fn node_ref(&self) -> NodeRef {
        match self {
            Self::MaterializedRelay(name) => NodeRef::new(ModelKind::Relay, name.clone()),
            Self::Processor(processor) => processor.node_ref(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BuiltinFunctionScope {
    Ordinary,
    /// The value an update of state rows assigns, which calls only functions that give the same
    /// row the same value every time.
    StateRowValue,
    NodeSelector,
    IngestorEntity(IngestorEntityKind),
    EmitterInvocation(EmitterEntityKind),
    /// The value a window processor route's `SET` assigns, where the window's aggregates stand
    /// beside the ordinary functions.
    WindowRoute(WindowRouteValue),
}

/// What the builtins of a window route's `SET` value depend on: the bound its window declares,
/// which decides the aggregates a route may call, and the builtin calls the position is written
/// inside, since an aggregate's argument admits no aggregate.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WindowRouteValue {
    /// The window's `WIDTH`.
    pub width: WindowBound,
    /// The window's `MAX STATE SIZE`, or that it declares none.
    pub state_limit: WindowStateLimit,
    /// The builtin calls whose arguments hold the position, outermost first.
    pub enclosing_calls: Vec<BuiltinFunctionName>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SemanticReference {
    Model(ModelKind),
    /// The client or endpoint an ingestor's body reads through, which the pair its head names
    /// narrows to one connector or one endpoint type.
    IngestorReference(IngestorReferenceKind),
    /// A codec a clause uses in one direction.
    Codec(CodecDirection),
    /// A relay that has to agree with relays its statement already names.
    Relay(RelayQuestion),
    SchemaField(SchemaName),
    WireSchemaField(ModelKind, WireSchemaName),
    RelayField(RelayName),
    /// Fields of the first (schema-equivalent) input of an existing processor, which the key its
    /// `ALTER` constructs reads as `input`.
    KeyInputField(KeyedProcessor),
    /// Branch key fields of the graph node a state-table `WHERE` filters.
    StateTableBranchField(StateTableTarget),
    /// Columns of the named state table in a state-table `WHERE`.
    StateTableColumn {
        target: StateTableTarget,
        table: FieldName,
    },
    /// Guest-declared state table names of a bound WASM processor module, optionally filtered to
    /// tables that accept `operation` (`DELETE` or `UPDATE`).
    WasmStateTable {
        processor: WasmProcessorName,
        operation: Option<crate::StateChangeOperation>,
    },
    /// Fields of the key a reorderer orders the rows of its `pending` table by, in a state-table
    /// `WHERE`.
    StateTableOrderingKeyField(ReordererName),
    /// Fields of the key the records of a correlator's `left` and `right` tables wait under, in a
    /// state-table `WHERE`.
    StateTableCorrelationKeyField(CorrelatorName),
    BuiltinFunction(BuiltinFunctionScope),
    Resource,
    ResourceVersion,
    CompletedResourceVersion,
    SessionSubscription,
    RuntimeNode,
    Domain,
    User,
}

/// A processor that constructs a named key from its input, named by its own kind.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyedProcessor {
    Deduplicator(crate::DeduplicatorName),
    Reorderer(crate::ReordererName),
}

/// The direction a clause uses the codec it names in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CodecDirection {
    /// `DECODE USING`: the codec turns incoming payloads into records.
    Decoding,
    /// `ENCODE USING`: the codec turns records into outgoing payloads.
    Encoding,
}

impl CodecDirection {
    /// Whether a codec of `format` works in this direction, by the format's own rule, which the
    /// clause's validation applies too.
    pub fn admits<Version>(self, format: &CodecWireFormat<Version>) -> bool {
        match self {
            Self::Decoding => format.supports_decoding(),
            Self::Encoding => format.supports_encoding(),
        }
    }
}

/// Which relays a relay reference accepts, given the relays its statement already names.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RelayQuestion {
    /// A processor's further input beside its `first` input: the same schema on exactly the same
    /// parametrization. A correlator's form also asks it for a side's timeout relay beside that side's
    /// `first` input, although validation accepts any timeout relay whose schema provides the
    /// side's fields.
    ProcessorInput { first: RelayName },
    /// The output or error relay of a processor that keeps the parametrization of `source`, its
    /// first input or a generator's materialized relay; a correlator's first right input, whose
    /// `source` is its first left input because a correlator's parametrization covers both sides;
    /// and, where text completion leaves the schema to validation, a correlator side's timeout
    /// relay beside that side's first input: exactly that parametrization.
    ProcessorParametrization { source: RelayName },
    /// Materialized state a processor reads beside its `first` input: a relay with materialized
    /// state on exactly that input's parametrization.
    ProcessorState { first: RelayName },
    /// An emitter's further input beside its `first` input: the same schema on any parametrization.
    EmitterInput { first: RelayName },
    /// Materialized state an emitter reads: a relay with materialized state on the one parametrization
    /// all its `inputs` share.
    EmitterState { inputs: Vec<RelayName> },
    /// An emitter's error relay: the one parametrization all its `inputs` share.
    EmitterError { inputs: Vec<RelayName> },
    /// A relay on exactly that parametrizer, or an unparametrized one for `None`: the relay of an
    /// ingestor route on a chosen parametrization, and an ingestor's error relay, which is never
    /// parametrized.
    OnParametrization(Option<ParametrizerName>),
    /// A generator's materialized relay once the generator's parametrization is chosen: a relay
    /// with materialized state on exactly that parametrizer, or an unparametrized one for `None`.
    MaterializedOnParametrization(Option<ParametrizerName>),
    /// A generator's materialized relay where its statement names it, before the parametrization clause that
    /// the relay must then match: a relay with materialized state on any parametrization.
    GeneratorState,
}

impl RelayQuestion {
    /// The rule this question applies, with the relays it names read through `configured`.
    /// `None` when one of them is not configured, so no relay can agree with it.
    pub fn rule<'a>(
        &'a self,
        configured: impl Fn(&RelayName) -> Option<&'a CreateRelay>,
    ) -> Option<RelayRule<'a>> {
        let rule = match self {
            Self::ProcessorInput { first } => RelayRule::ProcessorInput {
                first: configured(first)?,
            },
            Self::ProcessorParametrization { source } => RelayRule::ProcessorParametrization {
                source: configured(source)?,
            },
            Self::ProcessorState { first } => RelayRule::ProcessorState {
                first: configured(first)?,
            },
            Self::EmitterInput { first } => RelayRule::EmitterInput {
                first: configured(first)?,
            },
            Self::EmitterState { inputs } => RelayRule::EmitterState {
                inputs: configured_relays(inputs, &configured)?,
            },
            Self::EmitterError { inputs } => RelayRule::EmitterError {
                inputs: configured_relays(inputs, &configured)?,
            },
            Self::OnParametrization(branch) => RelayRule::OnParametrization(branch.as_ref()),
            Self::MaterializedOnParametrization(branch) => {
                RelayRule::MaterializedOnParametrization(branch.as_ref())
            }
            Self::GeneratorState => RelayRule::GeneratorState,
        };
        Some(rule)
    }
}

/// Every relay of `names` read through `configured`, in order, or `None` when one is missing.
fn configured_relays<'a>(
    names: &[RelayName],
    configured: &impl Fn(&RelayName) -> Option<&'a CreateRelay>,
) -> Option<Vec<&'a CreateRelay>> {
    let mut relays = Vec::with_capacity(names.len());
    for name in names {
        relays.push(configured(name)?);
    }
    Some(relays)
}

/// A relay question with the relays it names read from one configuration: the one rule text
/// completion and the typed choices both apply to every candidate relay.
#[derive(Debug, Clone)]
pub enum RelayRule<'a> {
    /// [`RelayQuestion::ProcessorInput`] beside the configured `first` input.
    ProcessorInput { first: &'a CreateRelay },
    /// [`RelayQuestion::ProcessorParametrization`] beside the configured `source`.
    ProcessorParametrization { source: &'a CreateRelay },
    /// [`RelayQuestion::ProcessorState`] beside the configured `first` input.
    ProcessorState { first: &'a CreateRelay },
    /// [`RelayQuestion::EmitterInput`] beside the configured `first` input.
    EmitterInput { first: &'a CreateRelay },
    /// [`RelayQuestion::EmitterState`] beside every configured input.
    EmitterState { inputs: Vec<&'a CreateRelay> },
    /// [`RelayQuestion::EmitterError`] beside every configured input.
    EmitterError { inputs: Vec<&'a CreateRelay> },
    /// [`RelayQuestion::OnParametrization`].
    OnParametrization(Option<&'a ParametrizerName>),
    /// [`RelayQuestion::MaterializedOnParametrization`].
    MaterializedOnParametrization(Option<&'a ParametrizerName>),
    /// [`RelayQuestion::GeneratorState`].
    GeneratorState,
}

impl<'a> RelayRule<'a> {
    /// Whether the position accepts `candidate`.
    pub fn admits(&self, candidate: &CreateRelay) -> bool {
        match self {
            Self::ProcessorInput { first } => {
                first.schema == candidate.schema
                    && first.parametrization == candidate.parametrization
            }
            Self::ProcessorParametrization { source } => {
                source.parametrization == candidate.parametrization
            }
            Self::ProcessorState { first } => {
                candidate.materialized_state.is_some()
                    && first.parametrization == candidate.parametrization
            }
            Self::EmitterInput { first } => first.schema == candidate.schema,
            Self::EmitterState { inputs } => {
                candidate.materialized_state.is_some()
                    && Self::shared_parametrization(inputs) == Some(&candidate.parametrization)
            }
            Self::EmitterError { inputs } => {
                Self::shared_parametrization(inputs) == Some(&candidate.parametrization)
            }
            Self::OnParametrization(branch) => candidate.parametrization.parametrizer() == *branch,
            Self::MaterializedOnParametrization(branch) => {
                candidate.materialized_state.is_some()
                    && candidate.parametrization.parametrizer() == *branch
            }
            Self::GeneratorState => candidate.materialized_state.is_some(),
        }
    }

    /// The configured relays the rule compares candidates with, in the order its question names
    /// them.
    pub fn named(&self) -> Vec<&'a CreateRelay> {
        match self {
            Self::ProcessorInput { first }
            | Self::ProcessorState { first }
            | Self::EmitterInput { first } => vec![*first],
            Self::ProcessorParametrization { source } => vec![*source],
            Self::EmitterState { inputs } | Self::EmitterError { inputs } => inputs.clone(),
            Self::OnParametrization(_)
            | Self::MaterializedOnParametrization(_)
            | Self::GeneratorState => Vec::new(),
        }
    }

    /// The parametrization every relay of `inputs` shares, when they share one.
    fn shared_parametrization(inputs: &[&'a CreateRelay]) -> Option<&'a RelayParametrization> {
        let (first, rest) = inputs.split_first()?;
        for input in rest {
            if input.parametrization != first.parametrization {
                return None;
            }
        }
        Some(&first.parametrization)
    }
}

#[cfg(test)]
mod tests;
