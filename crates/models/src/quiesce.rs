//! Quiescence and model-change vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** Typed quiescence modes and model-change classification.
//! - **Depends on.** Self-contained model primitives.
//! - **Must not know.** Parsing, planning, persistence, runtime buffers or coordination.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{collections::BTreeSet, num::NonZeroUsize};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, IntoStaticStr};

use crate::{
    ClientName, CreateDeduplicator, CreateEmitter, CreateGenerator, CreateIngestor, CreateJunction,
    CreateReingestor, CreateRelay, CreateReorderer, CreateSchema, CreateWireSchema, EmitterName,
    IngestorInput, Model, ModelKind, ModelName, NodeRef, ProcessorInputs, ProcessorOutput,
    ProcessorOutputs, RelayName, VhostName, WasmStateReset,
};

#[cfg(test)]
mod client_mount_tests;
mod commit;
mod impact;
mod inspection;
mod wait_limit;

pub use commit::*;
pub use impact::*;
pub use inspection::*;
pub use wait_limit::*;

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    IntoStaticStr,
    Hash,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum QuiesceLevel {
    Dynamic,
    EntityPause,
    DomainPause,
}

impl QuiesceLevel {
    pub fn as_str(self) -> &'static str {
        self.into()
    }

    pub const fn requires_domain_pause(self) -> bool {
        matches!(self, Self::DomainPause)
    }

    pub const fn requires_entity_pause(self) -> bool {
        matches!(self, Self::EntityPause)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DynamicModelUpdate {
    RelayCapacity {
        relay: RelayName,
        capacity: NonZeroUsize,
    },
    Processor {
        kind: ModelKind,
        processor: ModelName,
    },
    /// A committed WASM guest-state generation transition, or the readiness publication that
    /// admits the selected scope after its initial checkpoint became durable.
    WasmStateReset {
        processor: ModelName,
        reset: WasmStateReset,
    },
    Emitter {
        emitter: EmitterName,
        config: Box<CreateEmitter>,
    },
    /// The VHOST presents another version of the TLS resource it already binds. Endpoint routing
    /// does not read the certificate, so no execution node changes; every node's HTTPS listener
    /// installs the new certificate instead.
    VhostTlsVersion { vhost: VhostName },
    /// The client mounts another version of the resource it already binds, with every other
    /// setting unchanged. Running emitters using the client reload their connector generation in
    /// place without pausing the domain or discarding buffered writes.
    ClientMountVersion { client: ClientName },
    /// The partition transition of the parametrizer dividing a node that keeps state per key
    /// retired: every key lies in its partition. The node's units stop claiming keys where they
    /// run, and the units that held only keys the previous count placed in them end.
    PartitionTransitionRetired { node: NodeRef },
}

impl DynamicModelUpdate {
    /// The node this update changes in place.
    pub fn node(&self) -> NodeRef {
        match self {
            Self::RelayCapacity { relay, .. } => NodeRef::new(ModelKind::Relay, relay.clone()),
            Self::Processor { kind, processor } => NodeRef::new(*kind, processor.clone()),
            Self::WasmStateReset { processor, .. } => {
                NodeRef::new(ModelKind::WasmProcessor, processor.clone())
            }
            Self::Emitter { emitter, .. } => NodeRef::new(ModelKind::Emitter, emitter.clone()),
            Self::VhostTlsVersion { vhost } => NodeRef::new(ModelKind::Vhost, vhost.clone()),
            Self::ClientMountVersion { client } => NodeRef::new(ModelKind::Client, client.clone()),
            Self::PartitionTransitionRetired { node } => node.clone(),
        }
    }

    /// How the update takes effect: an execution node activates its new configuration in place,
    /// while a VHOST's new TLS version is an HTTPS listener refresh on every node.
    pub const fn activation(&self) -> ActivationAction {
        match self {
            Self::RelayCapacity { .. }
            | Self::Processor { .. }
            | Self::WasmStateReset { .. }
            | Self::Emitter { .. }
            | Self::ClientMountVersion { .. }
            | Self::PartitionTransitionRetired { .. } => ActivationAction::Activate,
            Self::VhostTlsVersion { .. } => ActivationAction::RefreshHttpsListener,
        }
    }
}

/// Node-owned runtime state that a model change makes meaningless even though the schemas around
/// it are unchanged, so fingerprint-keyed staleness cannot detect it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum StatePurge {
    DeduplicatorKeyspace,
    ReordererBuffer,
    WindowAccumulator,
    CorrelationBuffer,
    InferencerWarmState,
    WasmGuestState,
}

macro_rules! declare_model_change_aspects {
    ($($Aspect:ident => $Level:ident, $state_purge:expr, $control_plane_only:literal;)+) => {
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            Serialize,
            Deserialize,
            Archive,
            RkyvSerialize,
            RkyvDeserialize,
            AsRefStr,
        )]
        #[serde(rename_all = "SCREAMING_SNAKE_CASE")]
        #[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
        pub enum ModelChangeAspect {
            $($Aspect,)+
        }

        impl ModelChangeAspect {
            /// True when this change only redefines a control-plane scheduling input.
            pub const fn is_control_plane_only(self) -> bool {
                match self {
                    $(Self::$Aspect => $control_plane_only,)+
                }
            }

            /// The runtime state this change invalidates, if any.
            pub const fn state_purge(self) -> Option<StatePurge> {
                match self {
                    $(Self::$Aspect => $state_purge,)+
                }
            }

            pub const fn quiesce_level(self) -> QuiesceLevel {
                match self {
                    $(Self::$Aspect => QuiesceLevel::$Level,)+
                }
            }
        }
    };
}

declare_model_change_aspects! {
    EntityLabels => Dynamic, None, true;
    MemoryRequest => Dynamic, None, true;
    RelayCapacity => Dynamic, None, false;
    RelaySchema => DomainPause, None, false;
    RelayParametrization => DomainPause, None, false;
    RelayMaterializedState => EntityPause, None, false;
    ProcessorFilter => Dynamic, None, false;
    ProcessorInputWhere => Dynamic, None, false;
    ProcessorRouteConstruction => Dynamic, None, false;
    ProcessorRouteFlushPolicy => Dynamic, None, false;
    ProcessorCollectPolicy => Dynamic, None, false;
    ProcessorErrorArms => Dynamic, None, false;
    ProcessorErrorRouteTargets => EntityPause, None, false;
    ProcessorInputs => EntityPause, None, false;
    ProcessorRoutes => EntityPause, None, false;
    ProcessorMode => EntityPause, None, false;
    ProcessorParametrization => EntityPause, None, false;
    ProcessorMaterializedState => EntityPause, None, false;
    DeduplicatorKeyspace => EntityPause, Some(StatePurge::DeduplicatorKeyspace), false;
    DeduplicatorMaxTime => Dynamic, None, false;
    ReordererOrdering => EntityPause, Some(StatePurge::ReordererBuffer), false;
    ReordererMaxTime => Dynamic, None, false;
    EmitterInput => DomainPause, None, false;
    EmitterInputWhere => EntityPause, None, false;
    EmitterConnector => EntityPause, None, false;
    EmitterClient => EntityPause, None, false;
    EmitterCodec => EntityPause, None, false;
    EmitterCollectPolicy => EntityPause, None, false;
    EmitterMode => EntityPause, None, false;
    EmitterPublishingMode => EntityPause, None, false;
    EmitterFlushPolicy => Dynamic, None, false;
    EmitterBatchPolicy => EntityPause, None, false;
    EmitterConstruction => EntityPause, None, false;
    EmitterErrorArms => EntityPause, None, false;
    EmitterMaterializedState => EntityPause, None, false;
    EmitterInstances => EntityPause, None, false;
    IngestorSource => EntityPause, None, false;
    IngestorCodec => EntityPause, None, false;
    IngestorTimestamp => EntityPause, None, false;
    IngestorFilter => EntityPause, None, false;
    IngestorRoutes => EntityPause, None, false;
    IngestorErrorArms => EntityPause, None, false;
    ReingestorInputs => EntityPause, None, false;
    ReingestorRoutes => EntityPause, None, false;
    ReingestorMode => EntityPause, None, false;
    ReingestorFilter => EntityPause, None, false;
    ReingestorMaterializedState => EntityPause, None, false;
    ReingestorErrorArms => EntityPause, None, false;
    GeneratorMaterializedState => EntityPause, None, false;
    GeneratorCadence => EntityPause, None, false;
    GeneratorParametrization => EntityPause, None, false;
    GeneratorRoutes => EntityPause, None, false;
    CorrelatorCorrelation => EntityPause, Some(StatePurge::CorrelationBuffer), false;
    CorrelatorMatchPolicy => EntityPause, Some(StatePurge::CorrelationBuffer), false;
    CorrelatorMaxTime => EntityPause, None, false;
    CorrelatorTimeoutPolicy => EntityPause, None, false;
    WindowBounds => EntityPause, Some(StatePurge::WindowAccumulator), false;
    InferencerBinding => EntityPause, Some(StatePurge::InferencerWarmState), false;
    InferencerTensors => EntityPause, Some(StatePurge::InferencerWarmState), false;
    WasmBinding => EntityPause, Some(StatePurge::WasmGuestState), false;
    WasmLimits => EntityPause, None, false;
    WasmRejectedState => EntityPause, None, false;
    SchemaDefinition => DomainPause, None, false;
    WireSchemaDefinition => DomainPause, None, false;
    CodecDefinition => DomainPause, None, false;
    ClientConfig => DomainPause, None, false;
    ClientMountVersion => Dynamic, None, false;
    VhostHostnames => DomainPause, None, false;
    VhostTls => DomainPause, None, false;
    VhostTlsVersion => Dynamic, None, false;
    EndpointDefinition => DomainPause, None, false;
    SignalingProtocolDefinition => DomainPause, None, false;
    LookupDefinition => DomainPause, None, false;
    ParametrizerSchema => DomainPause, None, false;
    ParametrizerLifecycle => DomainPause, None, false;
    UdfDefinition => DomainPause, None, false;
    PlacementDefinition => Dynamic, None, true;
    EntityReplaced => Dynamic, None, false;
    EntityCreated => Dynamic, None, false;
    EntityDropped => Dynamic, None, false;
    ParametrizerPartitions => EntityPause, None, false;
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ModelChangeAspects {
    aspects: Vec<ModelChangeAspect>,
    dynamic_updates: Vec<DynamicModelUpdate>,
}

impl ModelChangeAspect {
    /// True for a change of a processor's named key, a deduplicator's keyspace, a reorderer's
    /// ordering or a correlator's correlation, which may name another key schema.
    pub const fn replaces_processor_key(self) -> bool {
        matches!(
            self,
            Self::DeduplicatorKeyspace | Self::ReordererOrdering | Self::CorrelatorCorrelation
        )
    }
}

impl ModelChangeAspects {
    pub fn aspects(&self) -> &[ModelChangeAspect] {
        &self.aspects
    }

    /// True when the change set replaces a processor's named key. The fields of the key schema it
    /// names join the processor's schema fingerprint, so the entity swap that replaces the key
    /// replaces the fingerprint with it.
    pub fn replaces_processor_key(&self) -> bool {
        self.aspects
            .iter()
            .any(|aspect| aspect.replaces_processor_key())
    }

    pub fn dynamic_updates(&self) -> &[DynamicModelUpdate] {
        &self.dynamic_updates
    }

    /// Every runtime state this change set invalidates. The replacement node must drop these
    /// before it starts, otherwise it would keep interpreting state the change redefined.
    pub fn state_purges(&self) -> Vec<StatePurge> {
        let mut purges = self
            .aspects
            .iter()
            .copied()
            .filter_map(ModelChangeAspect::state_purge)
            .collect::<Vec<_>>();
        purges.dedup();
        purges
    }

    pub fn is_empty(&self) -> bool {
        self.aspects.is_empty()
    }

    /// True when the change set only redefines control-plane scheduling inputs. Such a change has
    /// no runtime work of its own: whatever it decides reaches the runtime as the published
    /// schedule's assignments.
    pub fn is_control_plane_only(&self) -> bool {
        !self.aspects.is_empty()
            && self
                .aspects
                .iter()
                .copied()
                .all(ModelChangeAspect::is_control_plane_only)
    }

    pub fn quiesce_level(&self) -> QuiesceLevel {
        self.aspects
            .iter()
            .copied()
            .map(ModelChangeAspect::quiesce_level)
            .max()
            .unwrap_or(QuiesceLevel::Dynamic)
    }

    fn push(&mut self, aspect: ModelChangeAspect) {
        if !self.aspects.contains(&aspect) {
            self.aspects.push(aspect);
        }
    }

    fn push_dynamic(&mut self, aspect: ModelChangeAspect, update: DynamicModelUpdate) {
        self.push(aspect);
        if !self.dynamic_updates.contains(&update) {
            self.dynamic_updates.push(update);
        }
    }

    fn replaced() -> Self {
        Self {
            aspects: vec![ModelChangeAspect::EntityReplaced],
            dynamic_updates: Vec::new(),
        }
    }
}

impl Model {
    pub fn change_aspects_against(&self, candidate: &Self) -> ModelChangeAspects {
        let base_configuration = self.execution_configuration();
        let candidate_configuration = candidate.execution_configuration();
        let mut changes =
            base_configuration.configuration_change_aspects_against(&candidate_configuration);
        if self.labels() != candidate.labels() {
            changes.aspects.push(ModelChangeAspect::EntityLabels);
        }
        if self.memory_request() != candidate.memory_request() {
            changes.aspects.push(ModelChangeAspect::MemoryRequest);
        }
        changes
    }

    fn configuration_change_aspects_against(&self, candidate: &Self) -> ModelChangeAspects {
        if self == candidate {
            return ModelChangeAspects::default();
        }

        if self.kind() == ModelKind::Client {
            let is_same_client_type = candidate.kind() == ModelKind::Client
                && std::mem::discriminant(self) == std::mem::discriminant(candidate);
            if !is_same_client_type || self.name() != candidate.name() {
                return ModelChangeAspects::replaced();
            }
            if client_changes_only_mount_version(self, candidate) {
                let mut changes = ModelChangeAspects::default();
                changes.push_dynamic(
                    ModelChangeAspect::ClientMountVersion,
                    DynamicModelUpdate::ClientMountVersion {
                        client: ClientName::from(&candidate.name()),
                    },
                );
                return changes;
            }
            return definition_change_aspect(ModelChangeAspect::ClientConfig);
        }

        match (self, candidate) {
            (Self::Relay(base), Self::Relay(candidate)) => relay_change_aspects(base, candidate),
            (Self::Junction(base), Self::Junction(candidate)) => {
                junction_change_aspects(base, candidate)
            }
            (Self::Deduplicator(base), Self::Deduplicator(candidate)) => {
                deduplicator_change_aspects(base, candidate)
            }
            (Self::Reorderer(base), Self::Reorderer(candidate)) => {
                reorderer_change_aspects(base, candidate)
            }
            (Self::Emitter(base), Self::Emitter(candidate)) => {
                emitter_change_aspects(base, candidate)
            }
            (Self::Ingestor(base), Self::Ingestor(candidate)) => {
                ingestor_change_aspects(base, candidate)
            }
            (Self::Reingestor(base), Self::Reingestor(candidate)) => {
                reingestor_change_aspects(base, candidate)
            }
            (Self::Generator(base), Self::Generator(candidate)) => {
                generator_change_aspects(base, candidate)
            }
            (Self::Schema(base), Self::Schema(candidate)) => {
                let CreateSchema {
                    labels: _,
                    name: base_name,
                    fields: base_fields,
                } = base;
                let CreateSchema {
                    labels: _,
                    name: candidate_name,
                    fields: candidate_fields,
                } = candidate;
                if base_name == candidate_name && base_fields != candidate_fields {
                    ModelChangeAspects {
                        aspects: vec![ModelChangeAspect::SchemaDefinition],
                        dynamic_updates: Vec::new(),
                    }
                } else {
                    ModelChangeAspects::replaced()
                }
            }
            (Self::WireJsonSchema(base), Self::WireJsonSchema(candidate)) => {
                wire_schema_change_aspects(base, candidate)
            }
            (Self::WireCborSchema(base), Self::WireCborSchema(candidate)) => {
                wire_schema_change_aspects(base, candidate)
            }
            (Self::WireAvroSchema(base), Self::WireAvroSchema(candidate)) => {
                wire_schema_change_aspects(base, candidate)
            }
            (Self::Correlator(base), Self::Correlator(candidate)) => {
                correlator_change_aspects(base, candidate)
            }
            (Self::WindowProcessor(base), Self::WindowProcessor(candidate)) => {
                window_processor_change_aspects(base, candidate)
            }
            (Self::Inferencer(base), Self::Inferencer(candidate)) => {
                inferencer_change_aspects(base, candidate)
            }
            (Self::WasmProcessor(base), Self::WasmProcessor(candidate)) => {
                wasm_processor_change_aspects(base, candidate)
            }
            (Self::Vhost(base), Self::Vhost(candidate)) => vhost_change_aspects(base, candidate),
            (Self::Parametrizer(base), Self::Parametrizer(candidate)) => {
                parametrizer_change_aspects(base, candidate)
            }
            (Self::Codec(base), Self::Codec(candidate)) => {
                if base.name == candidate.name {
                    definition_change_aspect(ModelChangeAspect::CodecDefinition)
                } else {
                    ModelChangeAspects::replaced()
                }
            }
            (Self::Endpoint(base), Self::Endpoint(candidate)) => {
                if base.name == candidate.name {
                    definition_change_aspect(ModelChangeAspect::EndpointDefinition)
                } else {
                    ModelChangeAspects::replaced()
                }
            }
            (Self::SignalingProtocol(base), Self::SignalingProtocol(candidate)) => {
                if base.name == candidate.name {
                    definition_change_aspect(ModelChangeAspect::SignalingProtocolDefinition)
                } else {
                    ModelChangeAspects::replaced()
                }
            }
            (Self::Lookup(base), Self::Lookup(candidate)) => {
                if base.name == candidate.name {
                    definition_change_aspect(ModelChangeAspect::LookupDefinition)
                } else {
                    ModelChangeAspects::replaced()
                }
            }
            (Self::Udf(base), Self::Udf(candidate)) => {
                if base.name == candidate.name {
                    definition_change_aspect(ModelChangeAspect::UdfDefinition)
                } else {
                    ModelChangeAspects::replaced()
                }
            }
            (Self::Placement(base), Self::Placement(candidate)) => {
                if base.name == candidate.name {
                    definition_change_aspect(ModelChangeAspect::PlacementDefinition)
                } else {
                    ModelChangeAspects::replaced()
                }
            }
            _ => ModelChangeAspects::replaced(),
        }
    }
}

fn reingestor_change_aspects(
    base: &CreateReingestor,
    candidate: &CreateReingestor,
) -> ModelChangeAspects {
    let CreateReingestor {
        labels: _,
        memory_request: _,
        name: base_name,
        from: base_from,
        output_routes: base_outputs,
        mode: base_mode,
        materialized_state: base_materialized_state,
        filter_where: base_filter,
        error_arms: base_error_arms,
    } = base;
    let CreateReingestor {
        labels: _,
        memory_request: _,
        name: candidate_name,
        from: candidate_from,
        output_routes: candidate_outputs,
        mode: candidate_mode,
        materialized_state: candidate_materialized_state,
        filter_where: candidate_filter,
        error_arms: candidate_error_arms,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    if base_from != candidate_from {
        changes.push(ModelChangeAspect::ReingestorInputs);
    }
    if base_outputs != candidate_outputs {
        changes.push(ModelChangeAspect::ReingestorRoutes);
    }
    if base_mode != candidate_mode {
        changes.push(ModelChangeAspect::ReingestorMode);
    }
    if base_filter != candidate_filter {
        changes.push(ModelChangeAspect::ReingestorFilter);
    }
    if base_materialized_state != candidate_materialized_state {
        changes.push(ModelChangeAspect::ReingestorMaterializedState);
    }
    if base_error_arms != candidate_error_arms {
        changes.push(ModelChangeAspect::ReingestorErrorArms);
    }
    changes
}

fn generator_change_aspects(
    base: &CreateGenerator,
    candidate: &CreateGenerator,
) -> ModelChangeAspects {
    let CreateGenerator {
        labels: _,
        memory_request: _,
        name: base_name,
        materialized_relay: base_materialized_relay,
        parametrized_by: base_parametrization,
        each: base_each,
        output_routes: base_outputs,
    } = base;
    let CreateGenerator {
        labels: _,
        memory_request: _,
        name: candidate_name,
        materialized_relay: candidate_materialized_relay,
        parametrized_by: candidate_parametrization,
        each: candidate_each,
        output_routes: candidate_outputs,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    if base_materialized_relay != candidate_materialized_relay {
        changes.push(ModelChangeAspect::GeneratorMaterializedState);
    }
    if base_each != candidate_each {
        changes.push(ModelChangeAspect::GeneratorCadence);
    }
    if base_parametrization != candidate_parametrization {
        changes.push(ModelChangeAspect::GeneratorParametrization);
    }
    if base_outputs != candidate_outputs {
        changes.push(ModelChangeAspect::GeneratorRoutes);
    }
    changes
}

fn ingestor_change_aspects(
    base: &CreateIngestor,
    candidate: &CreateIngestor,
) -> ModelChangeAspects {
    let CreateIngestor {
        labels: _,
        memory_request: _,
        name: base_name,
        output_routes: base_output_routes,
        input: base_input,
        timestamp_source: base_timestamp,
        filter_where: base_filter,
        error_arms: base_error_arms,
    } = base;
    let CreateIngestor {
        labels: _,
        memory_request: _,
        name: candidate_name,
        output_routes: candidate_output_routes,
        input: candidate_input,
        timestamp_source: candidate_timestamp,
        filter_where: candidate_filter,
        error_arms: candidate_error_arms,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    match (base_input, candidate_input) {
        (IngestorInput::Transport(base), IngestorInput::Transport(candidate)) => {
            if base.source != candidate.source {
                changes.push(ModelChangeAspect::IngestorSource);
            }
            if base.codec != candidate.codec {
                changes.push(ModelChangeAspect::IngestorCodec);
            }
        }
        (base, candidate) => {
            if base != candidate {
                changes.push(ModelChangeAspect::IngestorSource);
            }
        }
    }
    if base_timestamp != candidate_timestamp {
        changes.push(ModelChangeAspect::IngestorTimestamp);
    }
    if base_filter != candidate_filter {
        changes.push(ModelChangeAspect::IngestorFilter);
    }
    if base_output_routes != candidate_output_routes {
        changes.push(ModelChangeAspect::IngestorRoutes);
    }
    if base_error_arms != candidate_error_arms {
        changes.push(ModelChangeAspect::IngestorErrorArms);
    }
    changes
}

fn relay_change_aspects(base: &CreateRelay, candidate: &CreateRelay) -> ModelChangeAspects {
    let CreateRelay {
        labels: _,
        memory_request: _,
        name: base_name,
        schema: base_schema,
        buffer: base_buffer,
        parametrization: base_parametrization,
        materialized_state: base_materialized_state,
    } = base;
    let CreateRelay {
        labels: _,
        memory_request: _,
        name: candidate_name,
        schema: candidate_schema,
        buffer: candidate_buffer,
        parametrization: candidate_parametrization,
        materialized_state: candidate_materialized_state,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    if base_buffer != candidate_buffer {
        changes.push_dynamic(
            ModelChangeAspect::RelayCapacity,
            DynamicModelUpdate::RelayCapacity {
                relay: candidate_name.clone(),
                capacity: *candidate_buffer,
            },
        );
    }
    if base_schema != candidate_schema {
        changes.push(ModelChangeAspect::RelaySchema);
    }
    if base_parametrization != candidate_parametrization {
        changes.push(ModelChangeAspect::RelayParametrization);
    }
    if base_materialized_state != candidate_materialized_state {
        changes.push(ModelChangeAspect::RelayMaterializedState);
    }
    changes
}

fn junction_change_aspects(
    base: &CreateJunction,
    candidate: &CreateJunction,
) -> ModelChangeAspects {
    let CreateJunction {
        labels: _,
        memory_request: _,
        name: base_name,
        from: base_from,
        output_routes: base_outputs,
        parametrized_by: base_parametrization,
        mode: base_mode,
        filter_where: base_filter,
        materialized_state: base_materialized_state,
        error_arms: base_error_arms,
    } = base;
    let CreateJunction {
        labels: _,
        memory_request: _,
        name: candidate_name,
        from: candidate_from,
        output_routes: candidate_outputs,
        parametrized_by: candidate_parametrization,
        mode: candidate_mode,
        filter_where: candidate_filter,
        materialized_state: candidate_materialized_state,
        error_arms: candidate_error_arms,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    let mut has_dynamic_change = false;
    compare_processor_common(
        ProcessorConfigView {
            from: base_from,
            outputs: base_outputs,
            parametrization: base_parametrization,
            mode: base_mode,
            filter: base_filter,
            materialized_state: base_materialized_state,
            error_arms: base_error_arms,
        },
        ProcessorConfigView {
            from: candidate_from,
            outputs: candidate_outputs,
            parametrization: candidate_parametrization,
            mode: candidate_mode,
            filter: candidate_filter,
            materialized_state: candidate_materialized_state,
            error_arms: candidate_error_arms,
        },
        &mut changes,
        &mut has_dynamic_change,
    );
    if has_dynamic_change {
        changes.dynamic_updates.push(DynamicModelUpdate::Processor {
            kind: ModelKind::Junction,
            processor: candidate_name.into(),
        });
    }
    changes
}

fn deduplicator_change_aspects(
    base: &CreateDeduplicator,
    candidate: &CreateDeduplicator,
) -> ModelChangeAspects {
    let CreateDeduplicator {
        labels: _,
        memory_request: _,
        name: base_name,
        from: base_from,
        output_routes: base_outputs,
        parametrized_by: base_parametrization,
        deduplicate_on: base_deduplicate_on,
        max_time: base_max_time,
        mode: base_mode,
        filter_where: base_filter,
        materialized_state: base_materialized_state,
        error_arms: base_error_arms,
    } = base;
    let CreateDeduplicator {
        labels: _,
        memory_request: _,
        name: candidate_name,
        from: candidate_from,
        output_routes: candidate_outputs,
        parametrized_by: candidate_parametrization,
        deduplicate_on: candidate_deduplicate_on,
        max_time: candidate_max_time,
        mode: candidate_mode,
        filter_where: candidate_filter,
        materialized_state: candidate_materialized_state,
        error_arms: candidate_error_arms,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    let mut has_dynamic_change = false;
    compare_processor_common(
        ProcessorConfigView {
            from: base_from,
            outputs: base_outputs,
            parametrization: base_parametrization,
            mode: base_mode,
            filter: base_filter,
            materialized_state: base_materialized_state,
            error_arms: base_error_arms,
        },
        ProcessorConfigView {
            from: candidate_from,
            outputs: candidate_outputs,
            parametrization: candidate_parametrization,
            mode: candidate_mode,
            filter: candidate_filter,
            materialized_state: candidate_materialized_state,
            error_arms: candidate_error_arms,
        },
        &mut changes,
        &mut has_dynamic_change,
    );
    if base_deduplicate_on != candidate_deduplicate_on {
        changes.push(ModelChangeAspect::DeduplicatorKeyspace);
    }
    if base_max_time != candidate_max_time {
        changes.push(ModelChangeAspect::DeduplicatorMaxTime);
        has_dynamic_change = true;
    }
    if has_dynamic_change {
        changes.dynamic_updates.push(DynamicModelUpdate::Processor {
            kind: ModelKind::Deduplicator,
            processor: candidate_name.into(),
        });
    }
    changes
}

fn reorderer_change_aspects(
    base: &CreateReorderer,
    candidate: &CreateReorderer,
) -> ModelChangeAspects {
    let CreateReorderer {
        labels: _,
        memory_request: _,
        name: base_name,
        from: base_from,
        output_routes: base_outputs,
        parametrized_by: base_parametrization,
        order_by: base_order_by,
        max_time: base_max_time,
        mode: base_mode,
        filter_where: base_filter,
        materialized_state: base_materialized_state,
        error_arms: base_error_arms,
    } = base;
    let CreateReorderer {
        labels: _,
        memory_request: _,
        name: candidate_name,
        from: candidate_from,
        output_routes: candidate_outputs,
        parametrized_by: candidate_parametrization,
        order_by: candidate_order_by,
        max_time: candidate_max_time,
        mode: candidate_mode,
        filter_where: candidate_filter,
        materialized_state: candidate_materialized_state,
        error_arms: candidate_error_arms,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    let mut has_dynamic_change = false;
    compare_processor_common(
        ProcessorConfigView {
            from: base_from,
            outputs: base_outputs,
            parametrization: base_parametrization,
            mode: base_mode,
            filter: base_filter,
            materialized_state: base_materialized_state,
            error_arms: base_error_arms,
        },
        ProcessorConfigView {
            from: candidate_from,
            outputs: candidate_outputs,
            parametrization: candidate_parametrization,
            mode: candidate_mode,
            filter: candidate_filter,
            materialized_state: candidate_materialized_state,
            error_arms: candidate_error_arms,
        },
        &mut changes,
        &mut has_dynamic_change,
    );
    if base_order_by != candidate_order_by {
        changes.push(ModelChangeAspect::ReordererOrdering);
    }
    if base_max_time != candidate_max_time {
        changes.push(ModelChangeAspect::ReordererMaxTime);
        has_dynamic_change = true;
    }
    if has_dynamic_change {
        changes.dynamic_updates.push(DynamicModelUpdate::Processor {
            kind: ModelKind::Reorderer,
            processor: candidate_name.into(),
        });
    }
    changes
}

fn correlator_change_aspects(
    base: &crate::CreateCorrelator,
    candidate: &crate::CreateCorrelator,
) -> ModelChangeAspects {
    if base.name != candidate.name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    let mut has_dynamic_change = false;
    // A correlator has two independent input sides, so its inputs are compared side by side
    // rather than through the single-input processor view.
    compare_processor_inputs(
        &base.left,
        &candidate.left,
        &mut changes,
        &mut has_dynamic_change,
    );
    compare_processor_inputs(
        &base.right,
        &candidate.right,
        &mut changes,
        &mut has_dynamic_change,
    );
    compare_processor_outputs(
        &base.output_routes,
        &candidate.output_routes,
        &mut changes,
        &mut has_dynamic_change,
    );
    if base.filter_where != candidate.filter_where {
        changes.push(ModelChangeAspect::ProcessorFilter);
        has_dynamic_change = true;
    }
    if base.parametrized_by != candidate.parametrized_by {
        changes.push(ModelChangeAspect::ProcessorParametrization);
    }
    if base.mode != candidate.mode {
        changes.push(ModelChangeAspect::ProcessorMode);
    }
    if base.materialized_state != candidate.materialized_state {
        changes.push(ModelChangeAspect::ProcessorMaterializedState);
    }
    if base.correlate_by != candidate.correlate_by {
        changes.push(ModelChangeAspect::CorrelatorCorrelation);
    }
    if base.match_policy != candidate.match_policy {
        changes.push(ModelChangeAspect::CorrelatorMatchPolicy);
    }
    if base.max_time != candidate.max_time {
        changes.push(ModelChangeAspect::CorrelatorMaxTime);
    }
    if base.timeout_policy != candidate.timeout_policy {
        changes.push(ModelChangeAspect::CorrelatorTimeoutPolicy);
    }
    if has_dynamic_change {
        changes.dynamic_updates.push(DynamicModelUpdate::Processor {
            kind: ModelKind::Correlator,
            processor: (&candidate.name).into(),
        });
    }
    changes
}

fn window_processor_change_aspects(
    base: &crate::CreateWindowProcessor,
    candidate: &crate::CreateWindowProcessor,
) -> ModelChangeAspects {
    if base.name != candidate.name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    let mut has_dynamic_change = false;
    compare_processor_common(
        ProcessorConfigView {
            from: &base.from,
            outputs: &base.output_routes,
            parametrization: &base.parametrized_by,
            mode: &base.mode,
            filter: &base.filter_where,
            materialized_state: &base.materialized_state,
            error_arms: &base.error_arms,
        },
        ProcessorConfigView {
            from: &candidate.from,
            outputs: &candidate.output_routes,
            parametrization: &candidate.parametrized_by,
            mode: &candidate.mode,
            filter: &candidate.filter_where,
            materialized_state: &candidate.materialized_state,
            error_arms: &candidate.error_arms,
        },
        &mut changes,
        &mut has_dynamic_change,
    );
    if base.width != candidate.width
        || base.step != candidate.step
        || base.state_limit != candidate.state_limit
    {
        changes.push(ModelChangeAspect::WindowBounds);
    }
    if has_dynamic_change {
        changes.dynamic_updates.push(DynamicModelUpdate::Processor {
            kind: ModelKind::WindowProcessor,
            processor: (&candidate.name).into(),
        });
    }
    changes
}

fn inferencer_change_aspects(
    base: &crate::CreateInferencer,
    candidate: &crate::CreateInferencer,
) -> ModelChangeAspects {
    if base.name != candidate.name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    let mut has_dynamic_change = false;
    compare_processor_common(
        ProcessorConfigView {
            from: &base.from,
            outputs: &base.output_routes,
            parametrization: &base.parametrized_by,
            mode: &base.mode,
            filter: &base.filter_where,
            materialized_state: &base.materialized_state,
            error_arms: &base.error_arms,
        },
        ProcessorConfigView {
            from: &candidate.from,
            outputs: &candidate.output_routes,
            parametrization: &candidate.parametrized_by,
            mode: &candidate.mode,
            filter: &candidate.filter_where,
            materialized_state: &candidate.materialized_state,
            error_arms: &candidate.error_arms,
        },
        &mut changes,
        &mut has_dynamic_change,
    );
    // The working memory is an option of the session every branch loads its model into, so a
    // change to it reloads those sessions exactly as a change of the model itself does.
    if base.resource != candidate.resource
        || base.resource_version != candidate.resource_version
        || base.file != candidate.file
        || base.working_memory != candidate.working_memory
    {
        changes.push(ModelChangeAspect::InferencerBinding);
    }
    if base.inputs != candidate.inputs
        || base.output_schema != candidate.output_schema
        || base.state != candidate.state
    {
        changes.push(ModelChangeAspect::InferencerTensors);
    }
    if has_dynamic_change {
        changes.dynamic_updates.push(DynamicModelUpdate::Processor {
            kind: ModelKind::Inferencer,
            processor: (&candidate.name).into(),
        });
    }
    changes
}

fn wasm_processor_change_aspects(
    base: &crate::CreateWasmProcessor,
    candidate: &crate::CreateWasmProcessor,
) -> ModelChangeAspects {
    if base.name != candidate.name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    let mut has_dynamic_change = false;
    compare_processor_common(
        ProcessorConfigView {
            from: &base.from,
            outputs: &base.output_routes,
            parametrization: &base.parametrized_by,
            mode: &base.mode,
            filter: &base.filter_where,
            materialized_state: &base.materialized_state,
            error_arms: &base.error_arms,
        },
        ProcessorConfigView {
            from: &candidate.from,
            outputs: &candidate.output_routes,
            parametrization: &candidate.parametrized_by,
            mode: &candidate.mode,
            filter: &candidate.filter_where,
            materialized_state: &candidate.materialized_state,
            error_arms: &candidate.error_arms,
        },
        &mut changes,
        &mut has_dynamic_change,
    );
    if base.resource != candidate.resource
        || base.resource_version != candidate.resource_version
        || base.file != candidate.file
    {
        changes.push(ModelChangeAspect::WasmBinding);
    }
    if base.limits != candidate.limits {
        changes.push(ModelChangeAspect::WasmLimits);
    }
    if base.rejected_state_policy != candidate.rejected_state_policy {
        changes.push(ModelChangeAspect::WasmRejectedState);
    }
    if has_dynamic_change {
        changes.dynamic_updates.push(DynamicModelUpdate::Processor {
            kind: ModelKind::WasmProcessor,
            processor: (&candidate.name).into(),
        });
    }
    changes
}

fn vhost_change_aspects(
    base: &crate::CreateVhost,
    candidate: &crate::CreateVhost,
) -> ModelChangeAspects {
    if base.name != candidate.name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    if base.hostnames != candidate.hostnames {
        changes.push(ModelChangeAspect::VhostHostnames);
    }
    match (&base.tls, &candidate.tls) {
        (Some(base_tls), Some(candidate_tls)) if base_tls.resource == candidate_tls.resource => {
            if base_tls.version != candidate_tls.version {
                changes.push_dynamic(
                    ModelChangeAspect::VhostTlsVersion,
                    DynamicModelUpdate::VhostTlsVersion {
                        vhost: candidate.name.clone(),
                    },
                );
            }
        }
        (base_tls, candidate_tls) => {
            if base_tls != candidate_tls {
                changes.push(ModelChangeAspect::VhostTls);
            }
        }
    }
    changes
}

fn parametrizer_change_aspects(
    base: &crate::CreateParametrizer,
    candidate: &crate::CreateParametrizer,
) -> ModelChangeAspects {
    if base.name != candidate.name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    if base.schema != candidate.schema {
        // The branch schema types every branch key in the domain, exactly like a relay schema.
        changes.push(ModelChangeAspect::ParametrizerSchema);
    }
    if base.ttl != candidate.ttl || base.max_branches != candidate.max_branches {
        // TTL and the branch maximum are baked into branch node specs when a branch task spawns, so they
        // only take effect once the domain rebuilds around the new models.
        changes.push(ModelChangeAspect::ParametrizerLifecycle);
    }
    if base.partitions != candidate.partitions {
        // The count decides which unit of every node the parametrizer divides owns each key. A
        // change begins the parametrizer's next partition epoch: its nodes and the nodes writing to
        // its relays pause while they take the new units, and every key the previous count placed
        // elsewhere moves when its next record reaches its new partition.
        changes.push(ModelChangeAspect::ParametrizerPartitions);
    }
    changes
}

/// Reports a whole-definition change for a model kind whose every field participates in typing,
/// routing, or connection identity, so no part of it can change without quiescing the domain.
fn client_changes_only_mount_version(base: &Model, candidate: &Model) -> bool {
    let normalize = |model: &Model| {
        let normalized: Result<Model, std::convert::Infallible> =
            model.clone().try_map_resource_versions(|_, _| Ok(0));
        let Ok(model) = normalized;
        model
    };
    normalize(base) == normalize(candidate)
}

fn definition_change_aspect(aspect: ModelChangeAspect) -> ModelChangeAspects {
    ModelChangeAspects {
        aspects: vec![aspect],
        dynamic_updates: Vec::new(),
    }
}

struct ProcessorConfigView<'a> {
    from: &'a ProcessorInputs,
    outputs: &'a ProcessorOutputs,
    parametrization: &'a crate::NodeParametrization,
    mode: &'a crate::AckMode,
    filter: &'a Option<crate::Expression>,
    materialized_state: &'a [crate::MaterializedStateDependency],
    error_arms: &'a crate::ErrorArms,
}

fn compare_processor_common(
    base: ProcessorConfigView<'_>,
    candidate: ProcessorConfigView<'_>,
    changes: &mut ModelChangeAspects,
    has_dynamic_change: &mut bool,
) {
    if base.filter != candidate.filter {
        changes.push(ModelChangeAspect::ProcessorFilter);
        *has_dynamic_change = true;
    }
    compare_processor_inputs(base.from, candidate.from, changes, has_dynamic_change);
    compare_processor_outputs(base.outputs, candidate.outputs, changes, has_dynamic_change);
    if base.error_arms != candidate.error_arms {
        // A changed set of relays the node's arms send to changes the graph's edges, as one of a
        // route's arms does; any other change rebinds the node's arms where they run.
        if base.error_arms.send_relays() != candidate.error_arms.send_relays() {
            changes.push(ModelChangeAspect::ProcessorErrorRouteTargets);
        } else {
            changes.push(ModelChangeAspect::ProcessorErrorArms);
            *has_dynamic_change = true;
        }
    }
    if base.parametrization != candidate.parametrization {
        changes.push(ModelChangeAspect::ProcessorParametrization);
    }
    if base.mode != candidate.mode {
        changes.push(ModelChangeAspect::ProcessorMode);
    }
    if base.materialized_state != candidate.materialized_state {
        changes.push(ModelChangeAspect::ProcessorMaterializedState);
    }
}

fn compare_processor_inputs(
    base: &ProcessorInputs,
    candidate: &ProcessorInputs,
    changes: &mut ModelChangeAspects,
    has_dynamic_change: &mut bool,
) {
    let ProcessorInputs {
        from: base_relays,
        r#where: base_where,
        collect_policy: base_collect,
    } = base;
    let ProcessorInputs {
        from: candidate_relays,
        r#where: candidate_where,
        collect_policy: candidate_collect,
    } = candidate;

    if base_relays != candidate_relays {
        changes.push(ModelChangeAspect::ProcessorInputs);
    }
    if base_where != candidate_where {
        changes.push(ModelChangeAspect::ProcessorInputWhere);
        *has_dynamic_change = true;
    }
    if base_collect != candidate_collect {
        changes.push(ModelChangeAspect::ProcessorCollectPolicy);
        *has_dynamic_change = true;
    }
}

fn compare_processor_outputs(
    base: &ProcessorOutputs,
    candidate: &ProcessorOutputs,
    changes: &mut ModelChangeAspects,
    has_dynamic_change: &mut bool,
) {
    let ProcessorOutputs {
        routes: base_routes,
    } = base;
    let ProcessorOutputs {
        routes: candidate_routes,
    } = candidate;
    let same_route_shape = base_routes.len() == candidate_routes.len()
        && base_routes
            .iter()
            .zip(candidate_routes)
            .all(|(base, candidate)| base.relay == candidate.relay);
    if !same_route_shape {
        changes.push(ModelChangeAspect::ProcessorRoutes);
        return;
    }
    if base_routes != candidate_routes && routes_are_permutation(base_routes, candidate_routes) {
        changes.push(ModelChangeAspect::ProcessorRoutes);
        return;
    }

    if error_route_targets(base_routes) != error_route_targets(candidate_routes) {
        changes.push(ModelChangeAspect::ProcessorErrorRouteTargets);
    }

    for (base, candidate) in base_routes.iter().zip(candidate_routes) {
        let ProcessorOutput {
            relay: base_relay,
            construction: base_construction,
            flush_policy: base_flush,
            error_arms: base_error_arms,
            parametrization: base_branch,
        } = base;
        let ProcessorOutput {
            relay: candidate_relay,
            construction: candidate_construction,
            flush_policy: candidate_flush,
            error_arms: candidate_error_arms,
            parametrization: candidate_branch,
        } = candidate;
        debug_assert_eq!(base_relay, candidate_relay);
        if base_branch != candidate_branch {
            changes.push(ModelChangeAspect::ProcessorRoutes);
        }
        if base_construction != candidate_construction {
            changes.push(ModelChangeAspect::ProcessorRouteConstruction);
            *has_dynamic_change = true;
        }
        if base_flush != candidate_flush {
            changes.push(ModelChangeAspect::ProcessorRouteFlushPolicy);
            *has_dynamic_change = true;
        }
        if base_error_arms != candidate_error_arms
            && !changes
                .aspects
                .contains(&ModelChangeAspect::ProcessorErrorRouteTargets)
        {
            changes.push(ModelChangeAspect::ProcessorErrorArms);
            *has_dynamic_change = true;
        }
    }
}

fn routes_are_permutation(base: &[ProcessorOutput], candidate: &[ProcessorOutput]) -> bool {
    if base.len() != candidate.len() {
        return false;
    }
    let mut matched = vec![false; candidate.len()];
    for base_route in base {
        let Some((index, _)) = candidate
            .iter()
            .enumerate()
            .find(|(index, candidate_route)| !matched[*index] && *candidate_route == base_route)
        else {
            return false;
        };
        matched[index] = true;
    }
    true
}

/// Every relay an error arm of a route sends to, once each.
fn error_route_targets(routes: &[ProcessorOutput]) -> BTreeSet<&RelayName> {
    let mut targets = BTreeSet::new();
    for route in routes {
        targets.extend(route.error_arms.send_relays());
    }
    targets
}

fn emitter_change_aspects(base: &CreateEmitter, candidate: &CreateEmitter) -> ModelChangeAspects {
    let CreateEmitter {
        labels: _,
        memory_request: _,
        name: base_name,
        from: base_from,
        instances: base_instances,
        body: base_body,
        envelope: base_envelope,
        connector: base_emitter,
        batch: base_batch,
        flush_policy: base_flush_policy,
        error_arms: base_error_arms,
        mode: base_mode,
        construction: base_construction,
        materialized_state: base_materialized_state,
    } = base;
    let CreateEmitter {
        labels: _,
        memory_request: _,
        name: candidate_name,
        from: candidate_from,
        instances: candidate_instances,
        body: candidate_body,
        envelope: candidate_envelope,
        connector: candidate_emitter,
        batch: candidate_batch,
        flush_policy: candidate_flush_policy,
        error_arms: candidate_error_arms,
        mode: candidate_mode,
        construction: candidate_construction,
        materialized_state: candidate_materialized_state,
    } = candidate;

    if base_name != candidate_name {
        return ModelChangeAspects::replaced();
    }

    let mut changes = ModelChangeAspects::default();
    if base_from.from != candidate_from.from {
        changes.push(ModelChangeAspect::EmitterInput);
    }
    if base_from.r#where != candidate_from.r#where {
        changes.push(ModelChangeAspect::EmitterInputWhere);
    }
    if base_emitter.client() != candidate_emitter.client() {
        changes.push(ModelChangeAspect::EmitterClient);
    }
    // The envelope is written in the destination's section, and SET TO replaces it with the rest
    // of the destination, so a changed envelope changes what the destination receives.
    if !base_emitter.same_definition(candidate_emitter) || base_envelope != candidate_envelope {
        changes.push(ModelChangeAspect::EmitterConnector);
    }
    if base_body != candidate_body {
        changes.push(ModelChangeAspect::EmitterCodec);
    }
    if base_from.collect_policy != candidate_from.collect_policy {
        changes.push(ModelChangeAspect::EmitterCollectPolicy);
    }
    if base_mode != candidate_mode {
        changes.push(ModelChangeAspect::EmitterMode);
    }
    if base_emitter.publishing() != candidate_emitter.publishing() {
        changes.push(ModelChangeAspect::EmitterPublishingMode);
    }
    if base_construction != candidate_construction {
        changes.push(ModelChangeAspect::EmitterConstruction);
    }
    if base_error_arms != candidate_error_arms {
        changes.push(ModelChangeAspect::EmitterErrorArms);
    }
    if base_materialized_state != candidate_materialized_state {
        changes.push(ModelChangeAspect::EmitterMaterializedState);
    }
    if base_batch != candidate_batch {
        changes.push(ModelChangeAspect::EmitterBatchPolicy);
    }
    if base_instances != candidate_instances {
        changes.push(ModelChangeAspect::EmitterInstances);
    }
    if base_flush_policy != candidate_flush_policy {
        changes.push_dynamic(
            ModelChangeAspect::EmitterFlushPolicy,
            DynamicModelUpdate::Emitter {
                emitter: candidate_name.clone(),
                config: Box::new(candidate.clone()),
            },
        );
    }
    changes
}

fn wire_schema_change_aspects<T>(
    base: &CreateWireSchema<T>,
    candidate: &CreateWireSchema<T>,
) -> ModelChangeAspects {
    if base.name == candidate.name {
        ModelChangeAspects {
            aspects: vec![ModelChangeAspect::WireSchemaDefinition],
            dynamic_updates: Vec::new(),
        }
    } else {
        ModelChangeAspects::replaced()
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nonzero_ext::nonzero;

    use crate::{
        AckMode, CreateDeduplicator, CreateEmitter, CreateGenerator, CreateIngestor,
        CreateJunction, CreateReingestor, CreateRelay, CreateReorderer, EmitterBody, EmitterEntity,
        EndpointIngestMode, ErrorArm, ErrorArmAction, ErrorArmBody, ErrorArmPosition, ErrorArms,
        ErrorArmsAlteration, ErrorClassSelector, FlushPolicy, HttpEndpointIngestor, HttpIngestor,
        IngestTimestampSource, IngestorEntity, InputCollectPolicy, Literal, MaterializedRelayState,
        MaterializedStateDependency, MaterializedStatePolicy, MessageErrorClassGroup, Model,
        ModelChangeAspect, ModelKind, NatsEmitter, NatsSubjectEmitter, NodeParametrization,
        ProcessorInputWhere, ProcessorInputs, ProcessorOutput, ProcessorOutputs, QuiesceLevel,
        RelayParametrization, RetryPolicy, ZeroMqEmitter, ZeroMqPushEmitter,
    };

    fn named<N>(raw: &str) -> N
    where
        N: for<'a> TryFrom<&'a str>,
        for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
    {
        N::try_from(raw).expect("valid name")
    }

    fn relay() -> CreateRelay {
        CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("events"),
            schema: named("event"),
            buffer: nonzero!(1usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }
    }

    fn junction() -> CreateJunction {
        CreateJunction {
            labels: Default::default(),
            memory_request: None,
            name: named("merge"),
            from: ProcessorInputs::single(named("input")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("output"),
                FlushPolicy::Each {
                    interval: "1s".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            parametrized_by: NodeParametrization::unparametrized(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: crate::ErrorArms::NONE,
        }
    }

    fn deduplicator() -> CreateDeduplicator {
        CreateDeduplicator {
            labels: Default::default(),
            memory_request: None,
            name: named("dedup"),
            from: ProcessorInputs::single(named("input")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("output"),
                FlushPolicy::Each {
                    interval: "1s".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            parametrized_by: NodeParametrization::unparametrized(),
            deduplicate_on: crate::ProcessorKey {
                schema: named("key"),
                inherit: Some(crate::Inheritance::All),
                assignments: Vec::new(),
            },
            max_time: "10m".to_string(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: crate::ErrorArms::NONE,
        }
    }

    fn reorderer() -> CreateReorderer {
        CreateReorderer {
            labels: Default::default(),
            memory_request: None,
            name: named("order"),
            from: ProcessorInputs::single(named("input")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("output"),
                FlushPolicy::Each {
                    interval: "1s".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            parametrized_by: NodeParametrization::unparametrized(),
            order_by: crate::ProcessorKey {
                schema: named("order_key"),
                inherit: Some(crate::Inheritance::All),
                assignments: Vec::new(),
            },
            max_time: "10m".to_string(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: crate::ErrorArms::NONE,
        }
    }

    fn emitter() -> CreateEmitter {
        CreateEmitter {
            labels: Default::default(),
            memory_request: None,
            instances: crate::EmitterInstances::ONE,
            name: named("emit"),
            from: ProcessorInputs::single(named("events")),
            body: EmitterBody::Codec {
                codec: named("event_codec"),
            },
            envelope: Box::new(crate::EmitterEnvelope::default()),
            connector: Box::new(EmitterEntity::ZeroMq(ZeroMqEmitter::Push(
                ZeroMqPushEmitter {
                    mode: crate::ZeroMqPushPublishingMode::NoAck {
                        retry_policy: crate::EmitterRetryPolicy {
                            pacing: RetryPolicy {
                                backoff: "250ms".to_string(),
                                max_backoff: "30s".to_string(),
                            },
                            give_up_after: None,
                            lost_in_flight: None,
                        },
                    },
                    client: named("emitter"),
                },
            ))),
            batch: None,
            flush_policy: FlushPolicy::Each {
                interval: "1s".to_string(),
                max_batch_size: "1MiB".to_string(),
            },
            error_arms: ErrorArms::NONE,
            mode: AckMode::Attached,
            construction: crate::RouteConstruction::default(),
            materialized_state: Vec::new(),
        }
    }

    fn reingestor() -> CreateReingestor {
        CreateReingestor {
            labels: Default::default(),
            memory_request: None,
            name: named("repartition"),
            from: ProcessorInputs::single(named("input")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("output"),
                FlushPolicy::Each {
                    interval: "1s".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            mode: AckMode::Attached,
            materialized_state: Vec::new(),
            filter_where: None,
            error_arms: crate::ErrorArms::NONE,
        }
    }

    fn generator() -> CreateGenerator {
        CreateGenerator {
            labels: Default::default(),
            memory_request: None,
            name: named("synth"),
            materialized_relay: named("state"),
            parametrized_by: NodeParametrization::unparametrized(),
            each: "1s"
                .parse()
                .assured("the fixture cadence is a positive duration"),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("output"),
                FlushPolicy::Each {
                    interval: "1s".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
        }
    }

    fn ingestor() -> CreateIngestor {
        CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named("ingest"),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("events"),
                FlushPolicy::Each {
                    interval: "1s".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            )]),
            input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
                source: IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
                    endpoint: named("ingress_a"),
                    mode: EndpointIngestMode::NoAck,
                    quiesce: crate::IngestQuiesceMode::EndpointBuffer {
                        max_size: "1MiB".to_string(),
                        response: crate::EndpointPauseResponse::Immediate,
                    },
                })),
                codec: named("event_codec"),
            }),
            timestamp_source: None,
            error_arms: crate::ErrorArms::NONE,
            filter_where: None,
        }
    }

    fn assert_single_aspect(
        base: Model,
        candidate: Model,
        aspect: ModelChangeAspect,
        level: QuiesceLevel,
    ) {
        let changes = base.change_aspects_against(&candidate);
        assert_eq!(changes.aspects(), &[aspect]);
        assert_eq!(changes.quiesce_level(), level);
    }

    #[test]
    fn no_op_has_no_aspects_and_is_dynamic() {
        let model = Model::Relay(relay());
        let changes = model.change_aspects_against(&model);
        assert!(changes.is_empty());
        assert_eq!(changes.quiesce_level(), QuiesceLevel::Dynamic);
    }

    #[test]
    fn relay_aspects_have_their_contract_levels() {
        let base = relay();

        let mut capacity = base.clone();
        capacity.buffer = nonzero!(5usize);
        assert_single_aspect(
            Model::Relay(base.clone()),
            Model::Relay(capacity),
            ModelChangeAspect::RelayCapacity,
            QuiesceLevel::Dynamic,
        );

        let mut schema = base.clone();
        schema.schema = named("event_v2");
        assert_single_aspect(
            Model::Relay(base.clone()),
            Model::Relay(schema),
            ModelChangeAspect::RelaySchema,
            QuiesceLevel::DomainPause,
        );

        let mut parametrization = base.clone();
        parametrization.parametrization = RelayParametrization::parametrized_by(named("tenant"));
        assert_single_aspect(
            Model::Relay(base.clone()),
            Model::Relay(parametrization),
            ModelChangeAspect::RelayParametrization,
            QuiesceLevel::DomainPause,
        );

        let mut materialized = base.clone();
        materialized.materialized_state = Some(MaterializedRelayState::LastByTimestamp);
        assert_single_aspect(
            Model::Relay(base),
            Model::Relay(materialized),
            ModelChangeAspect::RelayMaterializedState,
            QuiesceLevel::EntityPause,
        );
    }

    #[test]
    fn junction_dynamic_aspects_are_classified_individually() {
        let base = junction();

        let mut filter = base.clone();
        filter.filter_where = Some(crate::Expression::Literal(crate::Literal::Bool(true)));
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(filter),
            ModelChangeAspect::ProcessorFilter,
            QuiesceLevel::Dynamic,
        );

        let mut input_where = base.clone();
        input_where.from.r#where.push(ProcessorInputWhere {
            relay: named("input"),
            where_clause: crate::Expression::Literal(crate::Literal::Bool(true)),
        });
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(input_where),
            ModelChangeAspect::ProcessorInputWhere,
            QuiesceLevel::Dynamic,
        );

        let mut collect = base.clone();
        collect.from.collect_policy = Some(InputCollectPolicy {
            collect_for: "10ms".to_string(),
            max_batch_size: None,
        });
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(collect),
            ModelChangeAspect::ProcessorCollectPolicy,
            QuiesceLevel::Dynamic,
        );

        let mut construction = base.clone();
        construction.output_routes.routes[0]
            .construction
            .where_clause = Some(crate::Expression::Literal(crate::Literal::Bool(true)));
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(construction),
            ModelChangeAspect::ProcessorRouteConstruction,
            QuiesceLevel::Dynamic,
        );

        let mut flush = base.clone();
        flush.output_routes.routes[0].flush_policy = Some(FlushPolicy::Each {
            interval: "2s".to_string(),
            max_batch_size: "2MiB".to_string(),
        });
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(flush),
            ModelChangeAspect::ProcessorRouteFlushPolicy,
            QuiesceLevel::Dynamic,
        );

        let mut error_arms = base.clone();
        error_arms.output_routes.routes[0].error_arms = ErrorArms::new(vec![ErrorArm {
            class: ErrorClassSelector::Any,
            where_clause: None,
            body: ErrorArmBody::Handle(ErrorArmAction::Drop.into()),
        }]);
        assert_single_aspect(
            Model::Junction(base),
            Model::Junction(error_arms),
            ModelChangeAspect::ProcessorErrorArms,
            QuiesceLevel::Dynamic,
        );
    }

    #[test]
    fn junction_entity_pause_aspects_are_classified_individually() {
        let base = junction();

        let mut inputs = base.clone();
        inputs.from.from.push(named("input_two"));
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(inputs),
            ModelChangeAspect::ProcessorInputs,
            QuiesceLevel::EntityPause,
        );

        let mut routes = base.clone();
        routes
            .output_routes
            .routes
            .push(ProcessorOutput::new(named("other")));
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(routes),
            ModelChangeAspect::ProcessorRoutes,
            QuiesceLevel::EntityPause,
        );

        let mut reordered = base.clone();
        reordered
            .output_routes
            .routes
            .push(ProcessorOutput::new(named("other")));
        let mut reordered_candidate = reordered.clone();
        reordered_candidate.output_routes.routes.swap(0, 1);
        assert_single_aspect(
            Model::Junction(reordered),
            Model::Junction(reordered_candidate),
            ModelChangeAspect::ProcessorRoutes,
            QuiesceLevel::EntityPause,
        );

        let mut mode = base.clone();
        mode.mode = AckMode::Detached;
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(mode),
            ModelChangeAspect::ProcessorMode,
            QuiesceLevel::EntityPause,
        );

        let mut parametrization = base.clone();
        parametrization.parametrized_by = NodeParametrization::parametrized_by(named("tenant"));
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(parametrization),
            ModelChangeAspect::ProcessorParametrization,
            QuiesceLevel::EntityPause,
        );

        let mut materialized = base.clone();
        materialized
            .materialized_state
            .push(MaterializedStateDependency {
                relay: named("state"),
                policy: MaterializedStatePolicy::RequiredSkip,
            });
        assert_single_aspect(
            Model::Junction(base.clone()),
            Model::Junction(materialized),
            ModelChangeAspect::ProcessorMaterializedState,
            QuiesceLevel::EntityPause,
        );

        let mut error_route = base;
        error_route.output_routes.routes[0].error_arms = ErrorArms::new(vec![ErrorArm {
            class: ErrorClassSelector::Any,
            where_clause: None,
            body: ErrorArmBody::Handle(
                ErrorArmAction::SendTo {
                    relay: named("errors"),
                    assignments: Vec::new(),
                }
                .into(),
            ),
        }]);
        assert_single_aspect(
            Model::Junction(junction()),
            Model::Junction(error_route.clone()),
            ModelChangeAspect::ProcessorErrorRouteTargets,
            QuiesceLevel::EntityPause,
        );

        // The relays are the same, so what changed is only which errors reach them.
        let mut narrower = error_route.clone();
        narrower.output_routes.routes[0]
            .error_arms
            .apply_alteration(&ErrorArmsAlteration::Add {
                arm: ErrorArm {
                    class: ErrorClassSelector::Group(MessageErrorClassGroup::Failed),
                    where_clause: None,
                    body: ErrorArmBody::Rethrow(Vec::new()),
                },
                position: Some(ErrorArmPosition::new(nonzero!(1u64))),
            })
            .expect("an arm is added above the first");
        assert_single_aspect(
            Model::Junction(error_route),
            Model::Junction(narrower),
            ModelChangeAspect::ProcessorErrorArms,
            QuiesceLevel::Dynamic,
        );
    }

    #[test]
    fn deduplicator_specific_aspects_have_their_contract_levels() {
        let base = deduplicator();

        let mut max_time = base.clone();
        max_time.max_time = "20m".to_string();
        let changes = Model::Deduplicator(base.clone())
            .change_aspects_against(&Model::Deduplicator(max_time));
        assert_eq!(changes.aspects(), &[ModelChangeAspect::DeduplicatorMaxTime]);
        assert_eq!(changes.quiesce_level(), QuiesceLevel::Dynamic);
        assert_eq!(
            changes.dynamic_updates(),
            &[super::DynamicModelUpdate::Processor {
                kind: ModelKind::Deduplicator,
                processor: named("dedup"),
            }]
        );

        let mut keyspace = base;
        keyspace.deduplicate_on.schema = named("another_key");
        assert_single_aspect(
            Model::Deduplicator(deduplicator()),
            Model::Deduplicator(keyspace),
            ModelChangeAspect::DeduplicatorKeyspace,
            QuiesceLevel::EntityPause,
        );
    }

    #[test]
    fn reorderer_specific_aspects_have_their_contract_levels() {
        let base = reorderer();

        let mut max_time = base.clone();
        max_time.max_time = "20m".to_string();
        let changes =
            Model::Reorderer(base.clone()).change_aspects_against(&Model::Reorderer(max_time));
        assert_eq!(changes.aspects(), &[ModelChangeAspect::ReordererMaxTime]);
        assert_eq!(changes.quiesce_level(), QuiesceLevel::Dynamic);
        assert_eq!(
            changes.dynamic_updates(),
            &[super::DynamicModelUpdate::Processor {
                kind: ModelKind::Reorderer,
                processor: named("order"),
            }]
        );

        let mut ordering = base;
        ordering.order_by.schema = named("another_order_key");
        assert_single_aspect(
            Model::Reorderer(reorderer()),
            Model::Reorderer(ordering.clone()),
            ModelChangeAspect::ReordererOrdering,
            QuiesceLevel::EntityPause,
        );
        // A key on another schema replaces the processor's fingerprint with its key, while a
        // holding time change keeps both.
        assert!(
            Model::Reorderer(reorderer())
                .change_aspects_against(&Model::Reorderer(ordering))
                .replaces_processor_key()
        );
        assert!(ModelChangeAspect::DeduplicatorKeyspace.replaces_processor_key());
        assert!(ModelChangeAspect::CorrelatorCorrelation.replaces_processor_key());
        assert!(!ModelChangeAspect::ReordererMaxTime.replaces_processor_key());
        assert!(!ModelChangeAspect::DeduplicatorMaxTime.replaces_processor_key());
    }

    #[test]
    fn emitter_aspects_have_dynamic_entity_and_domain_levels() {
        let base = emitter();

        let mut flush = base.clone();
        flush.flush_policy = FlushPolicy::Immediate;
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(flush.clone()),
            ModelChangeAspect::EmitterFlushPolicy,
            QuiesceLevel::Dynamic,
        );
        let dynamic = Model::Emitter(base.clone()).change_aspects_against(&Model::Emitter(flush));
        assert_eq!(dynamic.dynamic_updates().len(), 1);

        let mut client = base.clone();
        client.connector = Box::new(EmitterEntity::ZeroMq(ZeroMqEmitter::Push(
            ZeroMqPushEmitter {
                mode: crate::ZeroMqPushPublishingMode::NoAck {
                    retry_policy: crate::EmitterRetryPolicy {
                        pacing: crate::RetryPolicy {
                            backoff: "250ms".to_string(),
                            max_backoff: "30s".to_string(),
                        },
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("emitter_two"),
            },
        )));
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(client),
            ModelChangeAspect::EmitterClient,
            QuiesceLevel::EntityPause,
        );

        let mut connector = base.clone();
        connector.connector = Box::new(EmitterEntity::Nats(NatsEmitter::Subject(
            NatsSubjectEmitter {
                mode: crate::NatsSubjectPublishingMode::NoAck {
                    retry_policy: crate::EmitterRetryPolicy {
                        pacing: crate::RetryPolicy {
                            backoff: "250ms".to_string(),
                            max_backoff: "30s".to_string(),
                        },
                        give_up_after: None,
                        lost_in_flight: Some(crate::LostInFlightAction::Resend),
                    },
                },
                client: named("emitter"),
                subject: named("events"),
            },
        )));
        let changes =
            Model::Emitter(base.clone()).change_aspects_against(&Model::Emitter(connector));
        assert_eq!(
            changes.aspects(),
            &[
                ModelChangeAspect::EmitterConnector,
                ModelChangeAspect::EmitterPublishingMode,
            ]
        );
        assert_eq!(changes.quiesce_level(), QuiesceLevel::EntityPause);

        // The envelope is written in the destination's section, so a changed envelope is a
        // changed destination.
        let mut envelope = base.clone();
        envelope.envelope.persistent = true;
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(envelope),
            ModelChangeAspect::EmitterConnector,
            QuiesceLevel::EntityPause,
        );

        let mut batch = base.clone();
        batch.batch = Some(crate::EmitterBatchPolicy {
            max_messages: crate::BatchMessageLimit::try_from(100u32)
                .assured("100 is within the message limit range"),
            max_size: "1MiB".parse().assured("1MiB is a whole number of bytes"),
        });
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(batch),
            ModelChangeAspect::EmitterBatchPolicy,
            QuiesceLevel::EntityPause,
        );

        let mut codec = base.clone();
        codec.body = EmitterBody::Codec {
            codec: named("event_codec_v2"),
        };
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(codec),
            ModelChangeAspect::EmitterCodec,
            QuiesceLevel::EntityPause,
        );

        let mut collect = base.clone();
        collect.from.collect_policy = Some(InputCollectPolicy {
            collect_for: "10ms".to_string(),
            max_batch_size: Some("1MiB".to_string()),
        });
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(collect),
            ModelChangeAspect::EmitterCollectPolicy,
            QuiesceLevel::EntityPause,
        );

        let mut source_where = base.clone();
        source_where.from.r#where = vec![ProcessorInputWhere {
            relay: named("events"),
            where_clause: crate::Expression::Literal(Literal::Bool(true)),
        }];
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(source_where),
            ModelChangeAspect::EmitterInputWhere,
            QuiesceLevel::EntityPause,
        );

        let mut mode = base.clone();
        mode.mode = AckMode::Detached;
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(mode),
            ModelChangeAspect::EmitterMode,
            QuiesceLevel::EntityPause,
        );

        let mut publishing_mode = base.clone();
        let EmitterEntity::ZeroMq(ZeroMqEmitter::Push(destination)) =
            publishing_mode.connector.as_mut()
        else {
            panic!("expected ZeroMQ");
        };
        destination.mode = crate::ZeroMqPushPublishingMode::NoAck {
            retry_policy: crate::EmitterRetryPolicy {
                pacing: RetryPolicy {
                    backoff: "500ms".to_string(),
                    max_backoff: "45s".to_string(),
                },
                give_up_after: None,
                lost_in_flight: None,
            },
        };
        assert_single_aspect(
            Model::Emitter(base.clone()),
            Model::Emitter(publishing_mode),
            ModelChangeAspect::EmitterPublishingMode,
            QuiesceLevel::EntityPause,
        );

        let mut source = base;
        source.from.from = vec![named("other_events")];
        assert_single_aspect(
            Model::Emitter(emitter()),
            Model::Emitter(source),
            ModelChangeAspect::EmitterInput,
            QuiesceLevel::DomainPause,
        );
    }

    #[test]
    fn every_ingestor_aspect_requires_entity_pause() {
        let base = ingestor();
        let cases = [
            (
                {
                    let mut candidate = base.clone();
                    let crate::IngestorInput::Transport(input) = &mut candidate.input else {
                        panic!("the fixture ingestor reads an endpoint");
                    };
                    input.source.set_quiesce(crate::IngestQuiesceMode::Reject {
                        retry_after: "7s".to_string(),
                    });
                    candidate
                },
                ModelChangeAspect::IngestorSource,
            ),
            (
                {
                    let mut candidate = base.clone();
                    let crate::IngestorInput::Transport(input) = &mut candidate.input else {
                        panic!("the fixture ingestor reads an endpoint");
                    };
                    input.source =
                        IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
                            endpoint: named("ingress_b"),
                            mode: EndpointIngestMode::NoAck,
                            quiesce: crate::IngestQuiesceMode::EndpointBuffer {
                                max_size: "1MiB".to_string(),
                                response: crate::EndpointPauseResponse::Immediate,
                            },
                        }));
                    candidate
                },
                ModelChangeAspect::IngestorSource,
            ),
            (
                {
                    let mut candidate = base.clone();
                    let crate::IngestorInput::Transport(input) = &mut candidate.input else {
                        panic!("the fixture ingestor reads an endpoint");
                    };
                    input.codec = named("event_codec_v2");
                    candidate
                },
                ModelChangeAspect::IngestorCodec,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.timestamp_source = Some(IngestTimestampSource::Now);
                    candidate
                },
                ModelChangeAspect::IngestorTimestamp,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.filter_where =
                        Some(crate::Expression::Literal(crate::Literal::Bool(true)));
                    candidate
                },
                ModelChangeAspect::IngestorFilter,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.output_routes.routes[0].flush_policy = Some(FlushPolicy::Each {
                        interval: "2s".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    });
                    candidate
                },
                ModelChangeAspect::IngestorRoutes,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.error_arms = crate::ErrorArms::new(vec![crate::ErrorArm {
                        class: crate::ErrorClassSelector::Any,
                        where_clause: None,
                        body: crate::ErrorArmBody::new(vec![crate::ErrorArmAction::Drop], false)
                            .expect("one action makes an arm body"),
                    }]);
                    candidate
                },
                ModelChangeAspect::IngestorErrorArms,
            ),
        ];

        for (candidate, aspect) in cases {
            assert_single_aspect(
                Model::Ingestor(base.clone()),
                Model::Ingestor(candidate),
                aspect,
                QuiesceLevel::EntityPause,
            );
        }
    }

    #[test]
    fn every_reingestor_aspect_requires_entity_pause() {
        let base = reingestor();
        let cases = [
            (
                {
                    let mut candidate = base.clone();
                    candidate.from.from.push(named("secondary"));
                    candidate
                },
                ModelChangeAspect::ReingestorInputs,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.output_routes.routes[0].flush_policy = Some(FlushPolicy::Each {
                        interval: "2s".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    });
                    candidate
                },
                ModelChangeAspect::ReingestorRoutes,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.mode = AckMode::Detached;
                    candidate
                },
                ModelChangeAspect::ReingestorMode,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.filter_where =
                        Some(crate::Expression::Literal(crate::Literal::Bool(true)));
                    candidate
                },
                ModelChangeAspect::ReingestorFilter,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate
                        .materialized_state
                        .push(MaterializedStateDependency {
                            relay: named("state"),
                            policy: MaterializedStatePolicy::RequiredSkip,
                        });
                    candidate
                },
                ModelChangeAspect::ReingestorMaterializedState,
            ),
        ];

        for (candidate, aspect) in cases {
            assert_single_aspect(
                Model::Reingestor(base.clone()),
                Model::Reingestor(candidate),
                aspect,
                QuiesceLevel::EntityPause,
            );
        }
        assert!(
            Model::Reingestor(base.clone())
                .change_aspects_against(&Model::Reingestor(base))
                .is_empty()
        );
    }

    #[test]
    fn every_generator_aspect_requires_entity_pause() {
        let base = generator();
        let cases = [
            (
                {
                    let mut candidate = base.clone();
                    candidate.materialized_relay = named("state_v2");
                    candidate
                },
                ModelChangeAspect::GeneratorMaterializedState,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.each = "2s"
                        .parse()
                        .assured("the fixture cadence is a positive duration");
                    candidate
                },
                ModelChangeAspect::GeneratorCadence,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.parametrized_by =
                        NodeParametrization::parametrized_by(named("tenant"));
                    candidate
                },
                ModelChangeAspect::GeneratorParametrization,
            ),
            (
                {
                    let mut candidate = base.clone();
                    candidate.output_routes.routes[0].flush_policy = Some(FlushPolicy::Each {
                        interval: "2s".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    });
                    candidate
                },
                ModelChangeAspect::GeneratorRoutes,
            ),
        ];

        for (candidate, aspect) in cases {
            assert_single_aspect(
                Model::Generator(base.clone()),
                Model::Generator(candidate),
                aspect,
                QuiesceLevel::EntityPause,
            );
        }
        assert!(
            Model::Generator(base.clone())
                .change_aspects_against(&Model::Generator(base))
                .is_empty()
        );
    }
}

#[cfg(test)]
mod catch_all_kind_tests {
    use nonzero_ext::nonzero;

    use crate::{
        AckMode, ActivationAction, CodecWireFormat, CorrelationTimeoutAction,
        CorrelationTimeoutPolicy, CorrelatorMatchPolicy, CreateCodec, CreateCorrelator,
        CreateInferencer, CreateParametrizer, CreateVhost, CreateWasmProcessor,
        CreateWindowProcessor, DynamicModelUpdate, FlushPolicy, InferencerWorkingMemory, Literal,
        Model, ModelChangeAspect, ModelKind, ModelName, NodeParametrization, NodeRef,
        ProcessorInputs, ProcessorOutput, ProcessorOutputs, QuiesceLevel, VhostTlsResource,
        WasmProcessorLimits, WindowBound,
    };

    fn named<N>(raw: &str) -> N
    where
        N: for<'a> TryFrom<&'a str>,
        for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
    {
        N::try_from(raw).expect("valid name")
    }

    fn expression(value: i64) -> crate::Expression {
        crate::Expression::Literal(Literal::I64(value))
    }

    fn outputs() -> ProcessorOutputs {
        ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
            named("output"),
            FlushPolicy::Each {
                interval: "1s".to_string(),
                max_batch_size: "1MiB".to_string(),
            },
        )])
    }

    fn assert_single_aspect(
        base: Model,
        candidate: Model,
        aspect: ModelChangeAspect,
        level: QuiesceLevel,
    ) {
        let changes = base.change_aspects_against(&candidate);
        assert_eq!(changes.aspects(), &[aspect]);
        assert_eq!(changes.quiesce_level(), level);
    }

    /// A correlation key of schema `order_key` whose left side assigns `value`.
    fn correlation_key(value: i64) -> crate::CorrelationKey {
        let side = |value| crate::KeyConstruction {
            inherit: None,
            assignments: vec![crate::Assignment {
                target: crate::AssignmentTarget::bare(named("order_id")),
                value,
            }],
        };
        crate::CorrelationKey {
            schema: named("order_key"),
            left: side(expression(value)),
            right: side(expression(1)),
        }
    }

    fn correlator() -> CreateCorrelator {
        CreateCorrelator {
            labels: Default::default(),
            memory_request: None,
            name: named("correlate"),
            left: ProcessorInputs::single(named("left_input")),
            right: ProcessorInputs::single(named("right_input")),
            output_routes: outputs(),
            parametrized_by: NodeParametrization::unparametrized(),
            correlate_by: correlation_key(1),
            match_policy: CorrelatorMatchPolicy::Earliest,
            max_time: "1m".to_string(),
            timeout_policy: CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::Drop,
                right: CorrelationTimeoutAction::Drop,
            },
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: crate::ErrorArms::NONE,
        }
    }

    fn codec() -> CreateCodec {
        CreateCodec {
            labels: Default::default(),
            name: named("event_codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: named("event_wire"),
            },
            schema: named("event"),
            encoding_rules: Vec::new(),
        }
    }

    #[test]
    fn correlator_aspects_pause_only_the_entity() {
        let base = correlator();

        let mut correlation = base.clone();
        correlation.correlate_by = correlation_key(2);
        assert_single_aspect(
            Model::Correlator(base.clone()),
            Model::Correlator(correlation),
            ModelChangeAspect::CorrelatorCorrelation,
            QuiesceLevel::EntityPause,
        );

        let mut max_time = base.clone();
        max_time.max_time = "5m".to_string();
        assert_single_aspect(
            Model::Correlator(base.clone()),
            Model::Correlator(max_time),
            ModelChangeAspect::CorrelatorMaxTime,
            QuiesceLevel::EntityPause,
        );

        let mut right = base.clone();
        right.right = ProcessorInputs::single(named("other_right"));
        assert_single_aspect(
            Model::Correlator(base),
            Model::Correlator(right),
            ModelChangeAspect::ProcessorInputs,
            QuiesceLevel::EntityPause,
        );
    }

    #[test]
    fn window_bound_changes_pause_only_the_entity() {
        let base = CreateWindowProcessor {
            labels: Default::default(),
            memory_request: None,
            name: named("window"),
            from: ProcessorInputs::single(named("input")),
            output_routes: outputs(),
            parametrized_by: NodeParametrization::unparametrized(),
            width: WindowBound {
                messages: Some(10),
                duration: None,
            },
            step: WindowBound {
                messages: Some(5),
                duration: None,
            },
            state_limit: crate::WindowStateLimit::Unbounded,
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: crate::ErrorArms::NONE,
        };
        let mut widened = base.clone();
        widened.width = WindowBound {
            messages: Some(20),
            duration: None,
        };
        assert_single_aspect(
            Model::WindowProcessor(base),
            Model::WindowProcessor(widened),
            ModelChangeAspect::WindowBounds,
            QuiesceLevel::EntityPause,
        );
    }

    #[test]
    fn wasm_binding_changes_pause_only_the_entity() {
        let base = CreateWasmProcessor {
            labels: Default::default(),
            memory_request: None,
            name: named("guest"),
            from: ProcessorInputs::single(named("input")),
            output_routes: outputs(),
            parametrized_by: NodeParametrization::unparametrized(),
            resource: named("guest_bundle"),
            resource_version: 1,
            file: "processors/guest.wasm".to_string(),
            limits: WasmProcessorLimits {
                max_fuel: nonzero!(1_000_000u64),
                max_memory_bytes: nonzero!(67_108_864u64),
                max_table_elements: 4_096,
            },
            error_arms: crate::ErrorArms::NONE,
            rejected_state_policy: Default::default(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        };
        let mut rebound = base.clone();
        rebound.resource_version = 2;
        assert_single_aspect(
            Model::WasmProcessor(base),
            Model::WasmProcessor(rebound),
            ModelChangeAspect::WasmBinding,
            QuiesceLevel::EntityPause,
        );
    }

    #[test]
    fn wasm_limit_changes_pause_only_the_entity_without_purging_guest_state() {
        let base = CreateWasmProcessor {
            labels: Default::default(),
            memory_request: None,
            name: named("guest"),
            from: ProcessorInputs::single(named("input")),
            output_routes: outputs(),
            parametrized_by: NodeParametrization::unparametrized(),
            resource: named("guest_bundle"),
            resource_version: 1,
            file: "processors/guest.wasm".to_string(),
            limits: WasmProcessorLimits {
                max_fuel: nonzero!(1_000_000u64),
                max_memory_bytes: nonzero!(67_108_864u64),
                max_table_elements: 4_096,
            },
            error_arms: crate::ErrorArms::NONE,
            rejected_state_policy: Default::default(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        };
        let mut tightened = base.clone();
        tightened.limits.max_fuel = nonzero!(500_000u64);
        let mut fewer_table_elements = base.clone();
        fewer_table_elements.limits.max_table_elements = 1;
        assert_single_aspect(
            Model::WasmProcessor(base.clone()),
            Model::WasmProcessor(fewer_table_elements),
            ModelChangeAspect::WasmLimits,
            QuiesceLevel::EntityPause,
        );
        assert_single_aspect(
            Model::WasmProcessor(base),
            Model::WasmProcessor(tightened),
            ModelChangeAspect::WasmLimits,
            QuiesceLevel::EntityPause,
        );
        assert_eq!(ModelChangeAspect::WasmLimits.state_purge(), None);
    }

    #[test]
    fn inferencer_binding_changes_pause_only_the_entity() {
        let base = CreateInferencer {
            labels: Default::default(),
            name: named("score"),
            from: ProcessorInputs::single(named("input")),
            output_routes: outputs(),
            parametrized_by: NodeParametrization::unparametrized(),
            resource: named("model_bundle"),
            resource_version: 1,
            file: "models/score.onnx".to_string(),
            working_memory: InferencerWorkingMemory::Released,
            inputs: Vec::new(),
            state: None,
            output_schema: Vec::new(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: crate::ErrorArms::NONE,
        };
        let mut rebound = base.clone();
        rebound.file = "models/score_v2.onnx".to_string();
        assert_single_aspect(
            Model::Inferencer(base.clone()),
            Model::Inferencer(rebound),
            ModelChangeAspect::InferencerBinding,
            QuiesceLevel::EntityPause,
        );
        // Every branch's session is built with the working memory, so changing it alone reloads
        // the sessions as a new model would.
        let mut retained = base.clone();
        retained.working_memory = InferencerWorkingMemory::Retained;
        assert_single_aspect(
            Model::Inferencer(base),
            Model::Inferencer(retained),
            ModelChangeAspect::InferencerBinding,
            QuiesceLevel::EntityPause,
        );
    }

    #[test]
    fn config_entity_definitions_pause_the_domain() {
        let base_codec = codec();
        let mut recoded = base_codec.clone();
        recoded.schema = named("event_v2");
        assert_single_aspect(
            Model::Codec(base_codec),
            Model::Codec(recoded),
            ModelChangeAspect::CodecDefinition,
            QuiesceLevel::DomainPause,
        );

        let base_vhost = CreateVhost {
            labels: Default::default(),
            name: named("edge"),
            hostnames: vec!["edge.example.com".to_string()],
            tls: None,
        };
        let mut renamed_host = base_vhost.clone();
        renamed_host.hostnames = vec!["edge2.example.com".to_string()];
        assert_single_aspect(
            Model::Vhost(base_vhost.clone()),
            Model::Vhost(renamed_host),
            ModelChangeAspect::VhostHostnames,
            QuiesceLevel::DomainPause,
        );

        let mut secured = base_vhost.clone();
        secured.tls = Some(VhostTlsResource {
            resource: named("edge_tls"),
            version: 1,
        });
        assert_single_aspect(
            Model::Vhost(base_vhost),
            Model::Vhost(secured),
            ModelChangeAspect::VhostTls,
            QuiesceLevel::DomainPause,
        );

        let base_branch = CreateParametrizer {
            labels: Default::default(),
            name: named("by_tenant"),
            schema: named("tenant_branch"),
            ttl: "5m".to_string(),
            partitions: crate::ParametrizerPartitions::ONE,
            max_branches: nonzero_ext::nonzero!(1024u64),
        };
        let mut retimed = base_branch.clone();
        retimed.ttl = "10m".to_string();
        assert_single_aspect(
            Model::Parametrizer(base_branch.clone()),
            Model::Parametrizer(retimed),
            ModelChangeAspect::ParametrizerLifecycle,
            QuiesceLevel::DomainPause,
        );

        let mut bounded = base_branch.clone();
        bounded.max_branches = nonzero_ext::nonzero!(512u64);
        assert_single_aspect(
            Model::Parametrizer(base_branch.clone()),
            Model::Parametrizer(bounded),
            ModelChangeAspect::ParametrizerLifecycle,
            QuiesceLevel::DomainPause,
        );

        let mut reschemad = base_branch.clone();
        reschemad.schema = named("tenant_branch_v2");
        assert_single_aspect(
            Model::Parametrizer(base_branch),
            Model::Parametrizer(reschemad),
            ModelChangeAspect::ParametrizerSchema,
            QuiesceLevel::DomainPause,
        );
    }

    #[test]
    fn a_tls_version_change_refreshes_the_https_listener_without_a_pause() {
        let base = CreateVhost {
            labels: Default::default(),
            name: named("edge"),
            hostnames: vec!["edge.example.com".to_string()],
            tls: Some(VhostTlsResource {
                resource: named("edge_tls"),
                version: 1,
            }),
        };
        let mut rotated = base.clone();
        rotated.tls = Some(VhostTlsResource {
            resource: named("edge_tls"),
            version: 2,
        });
        let changes = Model::Vhost(base.clone()).change_aspects_against(&Model::Vhost(rotated));
        assert_eq!(changes.aspects(), &[ModelChangeAspect::VhostTlsVersion]);
        assert_eq!(changes.quiesce_level(), QuiesceLevel::Dynamic);
        assert_eq!(
            changes.dynamic_updates(),
            &[DynamicModelUpdate::VhostTlsVersion {
                vhost: named("edge"),
            }]
        );
        let update = &changes.dynamic_updates()[0];
        assert_eq!(
            update.node(),
            NodeRef::new(ModelKind::Vhost, named::<ModelName>("edge"))
        );
        assert_eq!(update.activation(), ActivationAction::RefreshHttpsListener);

        let mut rebound = base.clone();
        rebound.tls = Some(VhostTlsResource {
            resource: named("other_tls"),
            version: 1,
        });
        assert_single_aspect(
            Model::Vhost(base.clone()),
            Model::Vhost(rebound),
            ModelChangeAspect::VhostTls,
            QuiesceLevel::DomainPause,
        );

        let mut unsecured = base.clone();
        unsecured.tls = None;
        assert_single_aspect(
            Model::Vhost(base.clone()),
            Model::Vhost(unsecured),
            ModelChangeAspect::VhostTls,
            QuiesceLevel::DomainPause,
        );

        let mut renamed_and_rotated = base.clone();
        renamed_and_rotated.hostnames = vec!["edge2.example.com".to_string()];
        renamed_and_rotated.tls = Some(VhostTlsResource {
            resource: named("edge_tls"),
            version: 2,
        });
        let changes = Model::Vhost(base).change_aspects_against(&Model::Vhost(renamed_and_rotated));
        assert_eq!(
            changes.aspects(),
            &[
                ModelChangeAspect::VhostHostnames,
                ModelChangeAspect::VhostTlsVersion
            ]
        );
        assert_eq!(changes.quiesce_level(), QuiesceLevel::DomainPause);
    }

    #[test]
    fn semantic_state_purges_follow_their_aspects() {
        use crate::StatePurge;

        let base = correlator();
        let mut recorrelated = base.clone();
        recorrelated.correlate_by = correlation_key(2);
        assert_eq!(
            Model::Correlator(base)
                .change_aspects_against(&Model::Correlator(recorrelated))
                .state_purges(),
            vec![StatePurge::CorrelationBuffer],
            "a changed correlation key invalidates the buffered pairs it was matching on"
        );

        let unchanged = codec();
        let mut recoded = unchanged.clone();
        recoded.schema = named("event_v2");
        assert!(
            Model::Codec(unchanged)
                .change_aspects_against(&Model::Codec(recoded))
                .state_purges()
                .is_empty(),
            "a schema-driven change is already covered by fingerprint-keyed staleness"
        );
    }

    #[test]
    fn a_renamed_entity_of_any_kind_is_a_replacement() {
        let base = codec();
        let mut renamed = base.clone();
        renamed.name = named("other_codec");
        assert_single_aspect(
            Model::Codec(base),
            Model::Codec(renamed),
            ModelChangeAspect::EntityReplaced,
            QuiesceLevel::Dynamic,
        );
    }
}
