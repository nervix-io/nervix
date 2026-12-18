//! Structured creation of the entities operators configure before and around a graph.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser-local create drafts, typed choice presentation, canonical previews, dialog
//!   accessibility, the state shown for one submission, and how a completed draft is dispatched:
//!   as a durable command or as a session subscription.
//! - **Depends on.** Public semantic models, the canonical client statement renderer, the session
//!   choice contract, and the console request dispatcher owned by the parent module.
//! - **Must not know.** Registry state, command execution internals, subscription tabs, or how the
//!   server resolves a choice.
//!
//! Every form editor, and every large section of one, returns its view erased with `into_any` at
//! its component boundary. The dialog renders every form in one view, so an editor that returned
//! its concrete view would spell that whole nested type in the name of every generic the dialog
//! instantiates over it, and in the debug information of each, while an unoptimized server-side
//! render would move the complete view value through every enclosing frame. Erased at its
//! boundary, a section is named once and rendered from the frames of the component that owns it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use leptos::{ev, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    Choice, ChoiceLookupRequest, ChoiceOutcome, ChoiceSelection, ChoiceStatus, ChoiceTarget,
    ChoiceValue, DomainPaceChoice,
};
use nervix_models::{
    CanonicalPlexusError, CreateDomain, CreateResource, CreateStatement, CreateSubscription,
    CreateUser, DomainClockPeriod, DomainClockSkew, DomainConfig, DomainName, DomainPace,
    IngestorName, Model, ModelKind, ModelName, RelayName, RequestedResourceVersion, ResourceName,
    Statement, SubscriptionName, UserName,
};
use nervix_plexus::client_statement::ClientStatement;
use nervix_recovery::Discarded as _;
use thiserror::Error;
use wasm_bindgen::JsCast as _;

use super::{ConsoleConnectionState, ConsoleRequest, request_handoff::RequestSender};

mod choice_group;
mod client_draft;
mod client_editor;
mod codec_draft;
mod codec_editor;
mod creation_family;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod creation_matrix_tests;
mod emitter_choices;
mod emitter_construction_editor;
mod emitter_destination_draft;
mod emitter_destination_editor;
mod emitter_draft;
mod emitter_editor;
mod emitter_envelope_draft;
#[cfg(test)]
mod emitter_form_tests;
#[cfg(test)]
mod emitter_model_tests;
mod emitter_policy_editor;
mod emitter_publication_draft;
mod emitter_rows;
mod emitter_state_editor;
mod endpoint_draft;
mod endpoint_editor;
mod endpoint_pause_editor;
mod error_arms_draft;
mod error_arms_editor;

mod hash_map_draft;
mod hash_map_editor;
mod ingestor_draft;
mod ingestor_editor;
mod ingestor_route_draft;
mod ingestor_route_editor;
mod ingestor_source_draft;
mod inserted_reference;
mod labels_draft;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod labels_draft_tests;
mod labels_editor;
mod placement_draft;
mod placement_editor;
mod processor_assignment_editor;
mod processor_binding_draft;
mod processor_binding_editor;
mod processor_choices;
mod processor_correlation_editor;
mod processor_correlator_draft;
mod processor_draft;
mod processor_editor;
#[cfg(test)]
mod processor_family_form_tests;
#[cfg(test)]
mod processor_generated_family_form_tests;
mod processor_generator_draft;
mod processor_generator_editor;
mod processor_inferencer_draft;
mod processor_inheritance_editor;
mod processor_input_draft;
mod processor_input_editor;
mod processor_invocation_editor;
mod processor_key_editor;
#[cfg(test)]
mod processor_model_tests;
mod processor_node_parametrization_editor;
mod processor_route_editor;
mod processor_route_references;
mod processor_state_editor;
mod processor_tensor_editor;
mod processor_wasm_draft;
mod processor_wasm_editor;
mod processor_window_draft;
mod processor_window_editor;
mod relay_draft;
mod relay_editor;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod render_stack_tests;
mod resource_binding_draft;
mod resource_binding_editor;
mod resource_pin_draft;
mod schema_draft;
mod schema_editor;
mod signaling_draft;
mod signaling_editor;
mod subscription_draft;
mod subscription_editor;
mod udf_draft;
mod udf_editor;
mod vhost_draft;
mod vhost_editor;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod visual_forms_tests;

use choice_group::ChoiceGroup;
#[cfg(test)]
use choice_group::{ChoiceGroupProps, select_choice, selected_choice};
use client_draft::{ClientDraft, ClientDraftError, ClientTransport};
use client_editor::ClientEditor;
use codec_draft::{CodecDraft, CodecDraftError, CodecFormatDraft, CodecFormatKind};
use codec_editor::CodecEditor;
pub(crate) use creation_family::CreateKind;
use emitter_draft::{EmitterDraft, EmitterDraftError};
use emitter_editor::EmitterEditor;
use endpoint_draft::{EndpointDraft, EndpointDraftError};
use endpoint_editor::EndpointEditor;
pub(crate) use endpoint_pause_editor::EndpointPauseSettingsResponse;
use endpoint_pause_editor::{EndpointPauseDraft, EndpointPauseEditor};
use hash_map_draft::{HashMapDraft, HashMapDraftError};
use hash_map_editor::HashMapEditor;
use ingestor_draft::{IngestorDraft, IngestorDraftError, TimestampDraft};
use ingestor_editor::IngestorEditor;
use ingestor_route_draft::{InheritDraft, RouteParametrizationDraft};
use ingestor_source_draft::IngestorEntityDraftError;
use labels_draft::{CreationLabelsDraft, LabelEditDraft, LabelsDraftError};
pub(crate) use labels_draft::{LabelTarget, LabelTargetKind};
#[cfg(test)]
use labels_editor::ignore_test_label_read;
use labels_editor::{CreationLabelsEditor, LabelEditEditor};
pub(crate) use labels_editor::{KnownLabelTarget, LabelReadResponse};
use placement_draft::{PlacementCoverage, PlacementDraft, PlacementDraftError, PlacementForm};
use placement_editor::PlacementEditor;
use processor_draft::{ProcessorDraft, ProcessorDraftError, ProcessorFamily};
use processor_editor::ProcessorEditor;
use relay_draft::{RelayDraft, RelayDraftError};
use relay_editor::RelayEditor;
use schema_draft::{SchemaDraftError, StructuredDrafts, WireFormat};
use schema_editor::{ParametrizerEditor, SchemaEditor, WireSchemaEditor};
use signaling_draft::{SignalingDraft, SignalingDraftError, SignalingFormatDraft};
use signaling_editor::SignalingEditor;
use subscription_draft::{SubscriptionDraft, SubscriptionDraftError};
use subscription_editor::SubscriptionEditor;
use udf_draft::{UdfDraft, UdfDraftError};
use udf_editor::UdfEditor;
use vhost_draft::{VhostDraft, VhostDraftError};
use vhost_editor::VhostEditor;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ChoiceControl {
    DomainPace,
    PlacementPolicy,
    /// Adds a runtime node to the end of a corridor placement's `FROM` members.
    PlacementFromMember,
    /// Adds a runtime node to the end of a corridor placement's `TO` members.
    PlacementToMember,
    /// Adds a runtime node to the end of a node rule's `FOR` members.
    PlacementForMember,
    BranchSchema,
    RelaySchema,
    RelayParametrizer,
    SubscriptionRelay,
    /// Inserts typed references to the selected relay's fields into the subscription filter.
    SubscriptionField,
    CodecSchema,
    CodecWireSchema,
    CodecResource,
    CodecVersion,
    SignalingResource,
    SignalingVersion,
    ClientResource,
    ClientVersion,
    ClientSignaling,
    VhostResource,
    VhostVersion,
    EndpointVhost,
    EndpointSignaling,
    HashResource,
    HashVersion,
    HashCodec,
    HashKey,
    IngestSourceRef,
    IngestCodec,
    IngestTimestampField,
    IngestInputField,
    IngestRouteParametrizer,
    IngestRouteRelay,
    IngestOutputField,
    IngestBranchField,
    IngestErrorRelay,
    IngestErrorField,
    EmitterReference,
    EmitterCatalog,
    EmitterInputRelay,
    EmitterCodec,
    EmitterInputField,
    EmitterOutputField,
    EmitterStateRelay,
    EmitterStateField,
    EmitterErrorRelay,
    EmitterErrorField,
    DeduplicatorKeySchema,
    ProcessorInputRelay,
    ProcessorParametrizer,
    ProcessorStateRelay,
    ProcessorStateField,
    ProcessorRouteParametrizer,
    ProcessorRouteRelay,
    ProcessorInputField,
    ProcessorOutputField,
    ProcessorBranchField,
    ProcessorErrorRelay,
    ProcessorErrorField,
    ProcessorRightInputRelay,
    ProcessorLeftTimeoutRelay,
    ProcessorRightTimeoutRelay,
    /// Inserts a window input field as the argument of the window's aggregate.
    ProcessorAggregateField,
    /// Inserts a field of the left side's record into `CORRELATE WHERE`.
    ProcessorCorrelateLeftField,
    /// Inserts a field of the right side's record into `CORRELATE WHERE`.
    ProcessorCorrelateRightField,
    /// Inserts a field of the left side's record into the last output assignment.
    ProcessorRouteLeftField,
    /// Inserts a field of the right side's record into the last output assignment.
    ProcessorRouteRightField,
    /// A generator's materialized relay, under exactly the generator's parametrization.
    GeneratorRelay,
    /// Inserts a field of a generator's materialized state into the last output assignment.
    GeneratorStateField,
    /// The resource an inferencer or WASM processor loads.
    ProcessorResource,
    /// The completed version of that resource, or `LATEST`.
    ProcessorResourceVersion,
    /// Inserts a live input field into the inferencer `INPUTS` mapping being edited.
    InferencerInputField,
    /// The internal schema an inferencer's `STATE SCHEMA` names.
    InferencerStateSchema,
    /// Lists a field of the inferencer's state schema in its carried state.
    InferencerStateField,
    /// The field of the state schema the inferencer `INPUTS` mapping being edited reads whole.
    InferencerInputStateField,
    /// Inserts a field of the branch's key into the last output assignment.
    ProcessorBranchKeyField,
    /// Inserts a WASM guest's output field, aligned to the route's relay, into the last output
    /// assignment.
    WasmGuestField,
}

impl ChoiceControl {
    /// The form whose draft this control edits.
    fn form(self) -> CreateKind {
        match self {
            Self::DomainPace => CreateKind::Domain,
            Self::PlacementPolicy
            | Self::PlacementFromMember
            | Self::PlacementToMember
            | Self::PlacementForMember => CreateKind::Model(ModelKind::Placement),
            Self::BranchSchema => CreateKind::Model(ModelKind::Parametrizer),
            Self::RelaySchema | Self::RelayParametrizer => CreateKind::Model(ModelKind::Relay),
            Self::SubscriptionRelay | Self::SubscriptionField => CreateKind::Subscription,
            Self::CodecSchema
            | Self::CodecWireSchema
            | Self::CodecResource
            | Self::CodecVersion => CreateKind::Model(ModelKind::Codec),
            Self::SignalingResource | Self::SignalingVersion => {
                CreateKind::Model(ModelKind::SignalingProtocol)
            }
            Self::ClientResource | Self::ClientVersion | Self::ClientSignaling => {
                CreateKind::Model(ModelKind::Client)
            }
            Self::VhostResource | Self::VhostVersion => CreateKind::Model(ModelKind::Vhost),
            Self::EndpointVhost | Self::EndpointSignaling => CreateKind::Model(ModelKind::Endpoint),
            Self::HashResource | Self::HashVersion | Self::HashCodec | Self::HashKey => {
                CreateKind::Model(ModelKind::Lookup)
            }
            Self::IngestSourceRef
            | Self::IngestCodec
            | Self::IngestTimestampField
            | Self::IngestInputField
            | Self::IngestRouteParametrizer
            | Self::IngestRouteRelay
            | Self::IngestOutputField
            | Self::IngestBranchField
            | Self::IngestErrorRelay
            | Self::IngestErrorField => CreateKind::Model(ModelKind::Ingestor),
            Self::EmitterReference
            | Self::EmitterCatalog
            | Self::EmitterInputRelay
            | Self::EmitterCodec
            | Self::EmitterInputField
            | Self::EmitterOutputField
            | Self::EmitterStateRelay
            | Self::EmitterStateField
            | Self::EmitterErrorRelay
            | Self::EmitterErrorField => CreateKind::Model(ModelKind::Emitter),
            Self::DeduplicatorKeySchema => CreateKind::Model(ModelKind::Deduplicator),
            Self::ProcessorInputRelay
            | Self::ProcessorParametrizer
            | Self::ProcessorStateRelay
            | Self::ProcessorStateField
            | Self::ProcessorRouteParametrizer
            | Self::ProcessorRouteRelay
            | Self::ProcessorInputField
            | Self::ProcessorOutputField
            | Self::ProcessorBranchField
            | Self::ProcessorErrorRelay
            | Self::ProcessorErrorField
            | Self::ProcessorRightInputRelay
            | Self::ProcessorLeftTimeoutRelay
            | Self::ProcessorRightTimeoutRelay
            | Self::ProcessorAggregateField
            | Self::ProcessorCorrelateLeftField
            | Self::ProcessorCorrelateRightField
            | Self::ProcessorRouteLeftField
            | Self::ProcessorRouteRightField
            | Self::GeneratorRelay
            | Self::GeneratorStateField
            | Self::ProcessorResource
            | Self::ProcessorResourceVersion
            | Self::InferencerInputField
            | Self::InferencerStateSchema
            | Self::InferencerStateField
            | Self::InferencerInputStateField
            | Self::ProcessorBranchKeyField
            | Self::WasmGuestField => CreateKind::Model(ModelKind::Junction),
        }
    }

    fn applies_to(self, kind: CreateKind) -> bool {
        if self.form() == kind {
            return true;
        }
        self.form() == CreateKind::Model(ModelKind::Junction) && kind.processor_family().is_some()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChoiceRequestContext {
    pub(crate) control: ChoiceControl,
    pub(crate) draft_revision: u64,
    pub(crate) session_generation: u64,
    pub(crate) append: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ChoiceLoad {
    Waiting,
    Loading,
    Ready {
        choices: Vec<Choice>,
        page_cursor: Option<String>,
    },
    Empty,
    MissingPrerequisite(&'static str),
    StaleContext,
    Failed(String),
}

/// The search text and the loaded choices of one structured control.
#[derive(Clone, Copy)]
struct ChoiceControlSignals {
    search: RwSignal<String>,
    load: RwSignal<ChoiceLoad>,
}

impl ChoiceControlSignals {
    fn new() -> Self {
        Self {
            search: RwSignal::new(String::new()),
            load: RwSignal::new(ChoiceLoad::Waiting),
        }
    }
}

/// Every structured control's signals, one set per control so each owns its own latest request.
#[derive(Clone, Copy)]
struct ChoiceControls {
    domain_pace: ChoiceControlSignals,
    placement_policy: ChoiceControlSignals,
    placement_from_member: ChoiceControlSignals,
    placement_to_member: ChoiceControlSignals,
    placement_for_member: ChoiceControlSignals,
    branch_schema: ChoiceControlSignals,
    relay_schema: ChoiceControlSignals,
    relay_branch: ChoiceControlSignals,
    subscription_relay: ChoiceControlSignals,
    subscription_field: ChoiceControlSignals,
    codec_schema: ChoiceControlSignals,
    codec_wire_schema: ChoiceControlSignals,
    codec_resource: ChoiceControlSignals,
    codec_version: ChoiceControlSignals,
    signaling_resource: ChoiceControlSignals,
    signaling_version: ChoiceControlSignals,
    client_resource: ChoiceControlSignals,
    client_version: ChoiceControlSignals,
    client_signaling: ChoiceControlSignals,
    vhost_resource: ChoiceControlSignals,
    vhost_version: ChoiceControlSignals,
    endpoint_vhost: ChoiceControlSignals,
    endpoint_signaling: ChoiceControlSignals,
    hash_resource: ChoiceControlSignals,
    hash_version: ChoiceControlSignals,
    hash_codec: ChoiceControlSignals,
    hash_key: ChoiceControlSignals,
    ingest_source_ref: ChoiceControlSignals,
    ingest_codec: ChoiceControlSignals,
    ingest_timestamp_field: ChoiceControlSignals,
    ingest_input_field: ChoiceControlSignals,
    ingest_route_branch: ChoiceControlSignals,
    ingest_route_relay: ChoiceControlSignals,
    ingest_output_field: ChoiceControlSignals,
    ingest_branch_field: ChoiceControlSignals,
    ingest_error_relay: ChoiceControlSignals,
    ingest_error_field: ChoiceControlSignals,
    emitter_reference: ChoiceControlSignals,
    emitter_catalog: ChoiceControlSignals,
    emitter_input_relay: ChoiceControlSignals,
    emitter_codec: ChoiceControlSignals,
    emitter_input_field: ChoiceControlSignals,
    emitter_output_field: ChoiceControlSignals,
    emitter_state_relay: ChoiceControlSignals,
    emitter_state_field: ChoiceControlSignals,
    emitter_error_relay: ChoiceControlSignals,
    emitter_error_field: ChoiceControlSignals,
    deduplicator_key_schema: ChoiceControlSignals,
    processor_input_relay: ChoiceControlSignals,
    processor_branch: ChoiceControlSignals,
    processor_state_relay: ChoiceControlSignals,
    processor_state_field: ChoiceControlSignals,
    processor_route_branch: ChoiceControlSignals,
    processor_route_relay: ChoiceControlSignals,
    processor_input_field: ChoiceControlSignals,
    processor_output_field: ChoiceControlSignals,
    processor_branch_field: ChoiceControlSignals,
    processor_error_relay: ChoiceControlSignals,
    processor_error_field: ChoiceControlSignals,
    processor_right_input_relay: ChoiceControlSignals,
    processor_left_timeout_relay: ChoiceControlSignals,
    processor_right_timeout_relay: ChoiceControlSignals,
    processor_aggregate_field: ChoiceControlSignals,
    processor_correlate_left_field: ChoiceControlSignals,
    processor_correlate_right_field: ChoiceControlSignals,
    processor_route_left_field: ChoiceControlSignals,
    processor_route_right_field: ChoiceControlSignals,
    generator_relay: ChoiceControlSignals,
    generator_state_field: ChoiceControlSignals,
    processor_resource: ChoiceControlSignals,
    processor_resource_version: ChoiceControlSignals,
    inferencer_input_field: ChoiceControlSignals,
    inferencer_state_schema: ChoiceControlSignals,
    inferencer_state_field: ChoiceControlSignals,
    inferencer_input_state_field: ChoiceControlSignals,
    processor_branch_key_field: ChoiceControlSignals,
    wasm_guest_field: ChoiceControlSignals,
}

impl ChoiceControls {
    fn new() -> Self {
        Self {
            domain_pace: ChoiceControlSignals::new(),
            placement_policy: ChoiceControlSignals::new(),
            placement_from_member: ChoiceControlSignals::new(),
            placement_to_member: ChoiceControlSignals::new(),
            placement_for_member: ChoiceControlSignals::new(),
            branch_schema: ChoiceControlSignals::new(),
            relay_schema: ChoiceControlSignals::new(),
            relay_branch: ChoiceControlSignals::new(),
            subscription_relay: ChoiceControlSignals::new(),
            subscription_field: ChoiceControlSignals::new(),
            codec_schema: ChoiceControlSignals::new(),
            codec_wire_schema: ChoiceControlSignals::new(),
            codec_resource: ChoiceControlSignals::new(),
            codec_version: ChoiceControlSignals::new(),
            signaling_resource: ChoiceControlSignals::new(),
            signaling_version: ChoiceControlSignals::new(),
            client_resource: ChoiceControlSignals::new(),
            client_version: ChoiceControlSignals::new(),
            client_signaling: ChoiceControlSignals::new(),
            vhost_resource: ChoiceControlSignals::new(),
            vhost_version: ChoiceControlSignals::new(),
            endpoint_vhost: ChoiceControlSignals::new(),
            endpoint_signaling: ChoiceControlSignals::new(),
            hash_resource: ChoiceControlSignals::new(),
            hash_version: ChoiceControlSignals::new(),
            hash_codec: ChoiceControlSignals::new(),
            hash_key: ChoiceControlSignals::new(),
            ingest_source_ref: ChoiceControlSignals::new(),
            ingest_codec: ChoiceControlSignals::new(),
            ingest_timestamp_field: ChoiceControlSignals::new(),
            ingest_input_field: ChoiceControlSignals::new(),
            ingest_route_branch: ChoiceControlSignals::new(),
            ingest_route_relay: ChoiceControlSignals::new(),
            ingest_output_field: ChoiceControlSignals::new(),
            ingest_branch_field: ChoiceControlSignals::new(),
            ingest_error_relay: ChoiceControlSignals::new(),
            ingest_error_field: ChoiceControlSignals::new(),
            emitter_reference: ChoiceControlSignals::new(),
            emitter_catalog: ChoiceControlSignals::new(),
            emitter_input_relay: ChoiceControlSignals::new(),
            emitter_codec: ChoiceControlSignals::new(),
            emitter_input_field: ChoiceControlSignals::new(),
            emitter_output_field: ChoiceControlSignals::new(),
            emitter_state_relay: ChoiceControlSignals::new(),
            emitter_state_field: ChoiceControlSignals::new(),
            emitter_error_relay: ChoiceControlSignals::new(),
            emitter_error_field: ChoiceControlSignals::new(),
            deduplicator_key_schema: ChoiceControlSignals::new(),
            processor_input_relay: ChoiceControlSignals::new(),
            processor_branch: ChoiceControlSignals::new(),
            processor_state_relay: ChoiceControlSignals::new(),
            processor_state_field: ChoiceControlSignals::new(),
            processor_route_branch: ChoiceControlSignals::new(),
            processor_route_relay: ChoiceControlSignals::new(),
            processor_input_field: ChoiceControlSignals::new(),
            processor_output_field: ChoiceControlSignals::new(),
            processor_branch_field: ChoiceControlSignals::new(),
            processor_error_relay: ChoiceControlSignals::new(),
            processor_error_field: ChoiceControlSignals::new(),
            processor_right_input_relay: ChoiceControlSignals::new(),
            processor_left_timeout_relay: ChoiceControlSignals::new(),
            processor_right_timeout_relay: ChoiceControlSignals::new(),
            processor_aggregate_field: ChoiceControlSignals::new(),
            processor_correlate_left_field: ChoiceControlSignals::new(),
            processor_correlate_right_field: ChoiceControlSignals::new(),
            processor_route_left_field: ChoiceControlSignals::new(),
            processor_route_right_field: ChoiceControlSignals::new(),
            generator_relay: ChoiceControlSignals::new(),
            generator_state_field: ChoiceControlSignals::new(),
            processor_resource: ChoiceControlSignals::new(),
            processor_resource_version: ChoiceControlSignals::new(),
            inferencer_input_field: ChoiceControlSignals::new(),
            inferencer_state_schema: ChoiceControlSignals::new(),
            inferencer_state_field: ChoiceControlSignals::new(),
            inferencer_input_state_field: ChoiceControlSignals::new(),
            processor_branch_key_field: ChoiceControlSignals::new(),
            wasm_guest_field: ChoiceControlSignals::new(),
        }
    }

    fn of(&self, control: ChoiceControl) -> ChoiceControlSignals {
        match control {
            ChoiceControl::DomainPace => self.domain_pace,
            ChoiceControl::PlacementPolicy => self.placement_policy,
            ChoiceControl::PlacementFromMember => self.placement_from_member,
            ChoiceControl::PlacementToMember => self.placement_to_member,
            ChoiceControl::PlacementForMember => self.placement_for_member,
            ChoiceControl::BranchSchema => self.branch_schema,
            ChoiceControl::RelaySchema => self.relay_schema,
            ChoiceControl::RelayParametrizer => self.relay_branch,
            ChoiceControl::SubscriptionRelay => self.subscription_relay,
            ChoiceControl::SubscriptionField => self.subscription_field,
            ChoiceControl::CodecSchema => self.codec_schema,
            ChoiceControl::CodecWireSchema => self.codec_wire_schema,
            ChoiceControl::CodecResource => self.codec_resource,
            ChoiceControl::CodecVersion => self.codec_version,
            ChoiceControl::SignalingResource => self.signaling_resource,
            ChoiceControl::SignalingVersion => self.signaling_version,
            ChoiceControl::ClientResource => self.client_resource,
            ChoiceControl::ClientVersion => self.client_version,
            ChoiceControl::ClientSignaling => self.client_signaling,
            ChoiceControl::VhostResource => self.vhost_resource,
            ChoiceControl::VhostVersion => self.vhost_version,
            ChoiceControl::EndpointVhost => self.endpoint_vhost,
            ChoiceControl::EndpointSignaling => self.endpoint_signaling,
            ChoiceControl::HashResource => self.hash_resource,
            ChoiceControl::HashVersion => self.hash_version,
            ChoiceControl::HashCodec => self.hash_codec,
            ChoiceControl::HashKey => self.hash_key,
            ChoiceControl::IngestSourceRef => self.ingest_source_ref,
            ChoiceControl::IngestCodec => self.ingest_codec,
            ChoiceControl::IngestTimestampField => self.ingest_timestamp_field,
            ChoiceControl::IngestInputField => self.ingest_input_field,
            ChoiceControl::IngestRouteParametrizer => self.ingest_route_branch,
            ChoiceControl::IngestRouteRelay => self.ingest_route_relay,
            ChoiceControl::IngestOutputField => self.ingest_output_field,
            ChoiceControl::IngestBranchField => self.ingest_branch_field,
            ChoiceControl::IngestErrorRelay => self.ingest_error_relay,
            ChoiceControl::IngestErrorField => self.ingest_error_field,
            ChoiceControl::EmitterReference => self.emitter_reference,
            ChoiceControl::EmitterCatalog => self.emitter_catalog,
            ChoiceControl::EmitterInputRelay => self.emitter_input_relay,
            ChoiceControl::EmitterCodec => self.emitter_codec,
            ChoiceControl::EmitterInputField => self.emitter_input_field,
            ChoiceControl::EmitterOutputField => self.emitter_output_field,
            ChoiceControl::EmitterStateRelay => self.emitter_state_relay,
            ChoiceControl::EmitterStateField => self.emitter_state_field,
            ChoiceControl::EmitterErrorRelay => self.emitter_error_relay,
            ChoiceControl::EmitterErrorField => self.emitter_error_field,
            ChoiceControl::DeduplicatorKeySchema => self.deduplicator_key_schema,
            ChoiceControl::ProcessorInputRelay => self.processor_input_relay,
            ChoiceControl::ProcessorParametrizer => self.processor_branch,
            ChoiceControl::ProcessorStateRelay => self.processor_state_relay,
            ChoiceControl::ProcessorStateField => self.processor_state_field,
            ChoiceControl::ProcessorRouteParametrizer => self.processor_route_branch,
            ChoiceControl::ProcessorRouteRelay => self.processor_route_relay,
            ChoiceControl::ProcessorInputField => self.processor_input_field,
            ChoiceControl::ProcessorOutputField => self.processor_output_field,
            ChoiceControl::ProcessorBranchField => self.processor_branch_field,
            ChoiceControl::ProcessorErrorRelay => self.processor_error_relay,
            ChoiceControl::ProcessorErrorField => self.processor_error_field,
            ChoiceControl::ProcessorRightInputRelay => self.processor_right_input_relay,
            ChoiceControl::ProcessorLeftTimeoutRelay => self.processor_left_timeout_relay,
            ChoiceControl::ProcessorRightTimeoutRelay => self.processor_right_timeout_relay,
            ChoiceControl::ProcessorAggregateField => self.processor_aggregate_field,
            ChoiceControl::ProcessorCorrelateLeftField => self.processor_correlate_left_field,
            ChoiceControl::ProcessorCorrelateRightField => self.processor_correlate_right_field,
            ChoiceControl::ProcessorRouteLeftField => self.processor_route_left_field,
            ChoiceControl::ProcessorRouteRightField => self.processor_route_right_field,
            ChoiceControl::GeneratorRelay => self.generator_relay,
            ChoiceControl::GeneratorStateField => self.generator_state_field,
            ChoiceControl::ProcessorResource => self.processor_resource,
            ChoiceControl::ProcessorResourceVersion => self.processor_resource_version,
            ChoiceControl::InferencerInputField => self.inferencer_input_field,
            ChoiceControl::InferencerStateSchema => self.inferencer_state_schema,
            ChoiceControl::InferencerStateField => self.inferencer_state_field,
            ChoiceControl::InferencerInputStateField => self.inferencer_input_state_field,
            ChoiceControl::ProcessorBranchKeyField => self.processor_branch_key_field,
            ChoiceControl::WasmGuestField => self.wasm_guest_field,
        }
    }
}

/// A reference a picker selected, kept visible after the context it was chosen in changes.
///
/// A draft that moves to another domain keeps showing the name, but no longer offers it to its
/// Model until the operator selects it again.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SelectedReference<N> {
    name: N,
    /// Whether the draft still holds the captured domain the reference was selected in.
    current: bool,
}

impl<N> SelectedReference<N> {
    fn chosen(name: N) -> Self {
        Self {
            name,
            current: true,
        }
    }

    fn name(&self) -> &N {
        &self.name
    }

    fn is_current(&self) -> bool {
        self.current
    }

    /// The selected name, while it still belongs to the draft's context.
    fn current_name(&self) -> Option<&N> {
        if self.current { Some(&self.name) } else { None }
    }

    fn invalidate(&mut self) {
        self.current = false;
    }
}

impl<N> SelectedReference<N>
where
    for<'a> &'a N: Into<ModelName>,
{
    /// Whether this is a current selection of `node`, a Model of `kind`.
    fn selects(&self, kind: ModelKind, node: &nervix_models::NodeRef) -> bool {
        self.current && *node == nervix_models::NodeRef::new(kind, &self.name)
    }
}

/// The question a control asks the session, or why it cannot ask one yet.
struct ChoiceQuery {
    target: ChoiceTarget,
    dependencies: Vec<ChoiceSelection>,
    page_size: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CreateProgress {
    Editing,
    Submitting,
    QueuedReconnect,
    QueuedTransaction { position: usize },
    Completed,
    Failed(String),
}

impl CreateProgress {
    fn label(&self) -> String {
        match self {
            Self::Editing => "Editing".to_string(),
            Self::Submitting => "Submitting".to_string(),
            Self::QueuedReconnect => "Queued until reconnect".to_string(),
            Self::QueuedTransaction { position } => {
                format!("Queued in transaction · position {position}")
            }
            Self::Completed => "Completed".to_string(),
            Self::Failed(_) => "Failed".to_string(),
        }
    }

    fn is_pending(&self) -> bool {
        matches!(self, Self::Submitting | Self::QueuedReconnect)
    }

    fn blocks_repeat_submit(&self) -> bool {
        matches!(
            self,
            Self::Submitting
                | Self::QueuedReconnect
                | Self::QueuedTransaction { .. }
                | Self::Completed
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DomainDraft {
    name: String,
    if_not_exists: bool,
    pace: DomainPaceChoice,
    period: String,
    skew: String,
}

impl Default for DomainDraft {
    fn default() -> Self {
        Self {
            name: String::new(),
            if_not_exists: false,
            pace: DomainPaceChoice::Unpaced,
            period: "1s".to_string(),
            skew: "0s".to_string(),
        }
    }
}

impl DomainDraft {
    fn submission(
        &self,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let name = DomainName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(CreateDraftError::DomainName))?;
        let pace = match self.pace {
            DomainPaceChoice::Unpaced => DomainPace::Unpaced,
            DomainPaceChoice::Paced => DomainPace::Paced {
                period: self
                    .period
                    .trim()
                    .parse::<DomainClockPeriod>()
                    .map_err(|_| Report::new(CreateDraftError::Period))?,
                skew: self
                    .skew
                    .trim()
                    .parse::<DomainClockSkew>()
                    .map_err(|_| Report::new(CreateDraftError::Skew))?,
            },
        };
        let statement = Statement::CreateDomain(CreateStatement::new(
            CreateDomain {
                labels,
                id: name.clone(),
                config: DomainConfig { pace },
            },
            self.if_not_exists,
        ));
        let query = statement
            .to_canonical_plexus()
            .change_context(CreateDraftError::CanonicalPlexus)?;
        Ok(CreateSubmission {
            kind: CreateKind::Domain,
            presentation: query.clone(),
            dispatch: CreateDispatch::Command(CommandDispatch {
                query,
                domain: None,
                resource: None,
                created_domain: Some(name),
            }),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct UserDraft {
    name: String,
    password: String,
    if_not_exists: bool,
}

impl UserDraft {
    /// The submitted statement carries the password; its presentation masks it, so the cleartext
    /// never reaches the preview or the terminal.
    fn submission(
        &self,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let name = UserName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(CreateDraftError::UserName))?;
        if self.password.is_empty() {
            return Err(Report::new(CreateDraftError::PasswordRequired));
        }
        let statement = Statement::CreateUser(CreateStatement::new(
            CreateUser {
                labels: labels.clone(),
                name: name.clone(),
                password: self.password.clone(),
            },
            self.if_not_exists,
        ));
        let presentation_statement = Statement::CreateUser(CreateStatement::new(
            CreateUser {
                labels,
                name,
                password: "********".to_string(),
            },
            self.if_not_exists,
        ));
        Ok(CreateSubmission {
            kind: CreateKind::User,
            presentation: presentation_statement
                .to_canonical_plexus()
                .change_context(CreateDraftError::CanonicalPlexus)?,
            dispatch: CreateDispatch::Command(CommandDispatch {
                query: statement
                    .to_canonical_plexus()
                    .change_context(CreateDraftError::CanonicalPlexus)?,
                domain: None,
                resource: None,
                created_domain: None,
            }),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct ResourceDraft {
    name: String,
    if_not_exists: bool,
}

impl ResourceDraft {
    fn submission(
        &self,
        captured_domain: Option<DomainName>,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let scope =
            captured_domain.ok_or_else(|| Report::new(CreateDraftError::ResourceDomainRequired))?;
        let name = ResourceName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(CreateDraftError::ResourceName))?;
        let statement = Statement::CreateResource(CreateStatement::new(
            CreateResource {
                labels,
                identifier: name.clone(),
            },
            self.if_not_exists,
        ));
        let query = statement
            .to_canonical_plexus()
            .change_context(CreateDraftError::CanonicalPlexus)?;
        Ok(CreateSubmission {
            kind: CreateKind::Resource,
            presentation: query.clone(),
            dispatch: CreateDispatch::Command(CommandDispatch {
                query,
                domain: Some(scope),
                resource: Some(name.to_string()),
                created_domain: None,
            }),
        })
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
enum CreateDraftError {
    #[error("Choose what to create")]
    KindRequired,
    #[error("Domain name is invalid")]
    DomainName,
    #[error("{0}")]
    Placement(#[from] PlacementDraftError),
    #[error("Period is invalid")]
    Period,
    #[error("Skew is invalid")]
    Skew,
    #[error("User name is invalid")]
    UserName,
    #[error("Password is required")]
    PasswordRequired,
    #[error("Select a domain before creating a resource")]
    ResourceDomainRequired,
    #[error("Resource name is invalid")]
    ResourceName,
    #[error("Select a domain before creating this entity")]
    ScopedDomainRequired,
    #[error("{0}")]
    Structured(#[from] SchemaDraftError),
    #[error("{0}")]
    Relay(#[from] RelayDraftError),
    #[error("{0}")]
    Subscription(#[from] SubscriptionDraftError),
    #[error("{0}")]
    Codec(#[from] CodecDraftError),
    #[error("{0}")]
    Signaling(#[from] SignalingDraftError),
    #[error("{0}")]
    Client(#[from] ClientDraftError),
    #[error("{0}")]
    Vhost(#[from] VhostDraftError),
    #[error("{0}")]
    Endpoint(#[from] EndpointDraftError),
    #[error("{0}")]
    HashMap(#[from] HashMapDraftError),
    #[error("{0}")]
    Udf(#[from] UdfDraftError),
    #[error("{0}")]
    Ingestor(#[from] IngestorDraftError),
    #[error("{0}")]
    EndpointPause(#[from] IngestorEntityDraftError),
    #[error("Load the endpoint's pause settings before saving")]
    EndpointPauseUnavailable,
    #[error("{0}")]
    Labels(#[from] LabelsDraftError),
    #[error("{0}")]
    Emitter(#[from] EmitterDraftError),
    #[error("{0}")]
    Processor(#[from] ProcessorDraftError),
    #[error("Canonical Plexus could not be rendered")]
    CanonicalPlexus,
}

/// Carries a draft's own error as the create dialog's, keeping the draft's report beneath it.
fn draft_error<E>(error: Report<E>) -> Report<CreateDraftError>
where
    E: error_stack::Context + Clone + Into<CreateDraftError>,
{
    let context = error.current_context().clone().into();
    error.change_context(context)
}

/// A completed draft, the statement it previews, and how it is dispatched.
#[derive(Debug, Clone)]
pub(crate) struct CreateSubmission {
    pub(crate) kind: CreateKind,
    /// The canonical statement as the preview and the terminal show it, with secrets masked.
    pub(crate) presentation: String,
    pub(crate) dispatch: CreateDispatch,
}

/// Where a completed draft goes: a persistent statement runs on the durable command path, and a
/// session subscription opens a tab under the subscription lifecycle.
#[derive(Debug, Clone)]
pub(crate) enum CreateDispatch {
    Command(CommandDispatch),
    Subscription(SubscriptionDispatch),
}

#[derive(Debug, Clone)]
pub(crate) struct CommandDispatch {
    pub(crate) query: String,
    pub(crate) domain: Option<DomainName>,
    pub(crate) resource: Option<String>,
    pub(crate) created_domain: Option<DomainName>,
}

/// A session subscription, the canonical statement that opens it, and the domain it reads.
#[derive(Debug, Clone)]
pub(crate) struct SubscriptionDispatch {
    pub(crate) domain: DomainName,
    pub(crate) subscription: CreateSubscription,
    pub(crate) statement: String,
}

impl SubscriptionDispatch {
    /// Renders `subscription` as the canonical client statement a subscribe request carries.
    pub(crate) fn new(
        domain: DomainName,
        subscription: CreateSubscription,
    ) -> error_stack::Result<Self, CanonicalPlexusError> {
        let statement =
            ClientStatement::CreateSubscription(subscription.clone()).to_canonical_plexus()?;
        Ok(Self {
            domain,
            subscription,
            statement,
        })
    }
}

impl CreateSubmission {
    /// A domain-owned Model created through the durable command path, carrying `labels`.
    fn domain_model(
        kind: CreateKind,
        model: Model,
        if_not_exists: bool,
        scope: DomainName,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<Self, CreateDraftError> {
        Self::domain_requested_model(kind, model.into(), if_not_exists, scope, labels)
    }

    fn domain_requested_model(
        kind: CreateKind,
        model: Model<RequestedResourceVersion>,
        if_not_exists: bool,
        scope: DomainName,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<Self, CreateDraftError> {
        let presentation = model.clone();
        Self::domain_requested_model_with_presentation(
            kind,
            model,
            presentation,
            if_not_exists,
            scope,
            labels,
        )
    }

    /// The created Model and the one the preview shows carry the same labels: a form's masked
    /// presentation differs only in the secrets it hides.
    fn domain_requested_model_with_presentation(
        kind: CreateKind,
        mut model: Model<RequestedResourceVersion>,
        mut presentation_model: Model<RequestedResourceVersion>,
        if_not_exists: bool,
        scope: DomainName,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<Self, CreateDraftError> {
        *presentation_model.labels_mut() = labels.clone();
        *model.labels_mut() = labels;
        let statement = Statement::Create(CreateStatement::new(Box::new(model), if_not_exists));
        let query = statement
            .to_canonical_plexus()
            .change_context(CreateDraftError::CanonicalPlexus)?;
        let presentation = Statement::Create(CreateStatement::new(
            Box::new(presentation_model),
            if_not_exists,
        ))
        .to_canonical_plexus()
        .change_context(CreateDraftError::CanonicalPlexus)?;
        Ok(Self {
            kind,
            presentation,
            dispatch: CreateDispatch::Command(CommandDispatch {
                query,
                domain: Some(scope),
                resource: None,
                created_domain: None,
            }),
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CreateCommandContext {
    pub(crate) attempt: u64,
    pub(crate) draft_revision: u64,
    pub(crate) kind: CreateKind,
    pub(crate) presentation: String,
    pub(crate) domain: Option<DomainName>,
    pub(crate) resource: Option<String>,
    pub(crate) created_domain: Option<DomainName>,
}

#[derive(Clone, Copy)]
struct CreateAttempt {
    number: u64,
    draft_revision: u64,
    kind: CreateKind,
}

#[derive(Clone, Copy)]
pub(crate) struct CreateSignals {
    open: RwSignal<Option<CreateKind>>,
    return_focus: RwSignal<Option<String>>,
    captured_domain: RwSignal<Option<DomainName>>,
    captured_scopes: RwSignal<BTreeMap<CreateKind, Option<DomainName>>>,
    revision: RwSignal<u64>,
    next_attempt: RwSignal<u64>,
    active_attempt: RwSignal<Option<CreateAttempt>>,
    progress: RwSignal<CreateProgress>,
    validation: RwSignal<Option<String>>,
    domain: RwSignal<DomainDraft>,
    placement: RwSignal<PlacementDraft>,
    user: RwSignal<UserDraft>,
    resource: RwSignal<ResourceDraft>,
    structured: RwSignal<StructuredDrafts>,
    relay: RwSignal<RelayDraft>,
    subscription: RwSignal<SubscriptionDraft>,
    codec: RwSignal<CodecDraft>,
    signaling: RwSignal<SignalingDraft>,
    client: RwSignal<ClientDraft>,
    vhost: RwSignal<VhostDraft>,
    endpoint: RwSignal<EndpointDraft>,
    hash_map: RwSignal<HashMapDraft>,
    udf: RwSignal<UdfDraft>,
    ingestor: RwSignal<IngestorDraft>,
    endpoint_pause: RwSignal<Option<EndpointPauseDraft>>,
    emitter: RwSignal<EmitterDraft>,
    junction: RwSignal<ProcessorDraft>,
    deduplicator: RwSignal<ProcessorDraft>,
    reorderer: RwSignal<ProcessorDraft>,
    window: RwSignal<ProcessorDraft>,
    correlator: RwSignal<ProcessorDraft>,
    reingestor: RwSignal<ProcessorDraft>,
    generator: RwSignal<ProcessorDraft>,
    inferencer: RwSignal<ProcessorDraft>,
    wasm: RwSignal<ProcessorDraft>,
    /// The labels each create form adds to the entity it creates, kept with that form.
    creation_labels: RwSignal<BTreeMap<CreateKind, CreationLabelsDraft>>,
    /// The edit of an existing entity's labels.
    label_edit: RwSignal<LabelEditDraft>,
    /// The number the next generated subscription name carries. Numbers only increase, so no two
    /// generated names of one console coincide.
    next_subscription_name: RwSignal<u64>,
    /// Every structured control's signals, behind one stored handle. The dialog's views copy
    /// `CreateSignals` into each closure they keep, so holding the controls by value would copy
    /// every control's signals into each such closure and into each unoptimized render frame
    /// that moves one.
    choices: StoredValue<ChoiceControls>,
}

impl CreateSignals {
    /// The search text and the loaded choices of one structured control.
    fn choice_signals(self, control: ChoiceControl) -> ChoiceControlSignals {
        self.choices.with_value(|choices| choices.of(control))
    }

    fn processor(self, family: ProcessorFamily) -> RwSignal<ProcessorDraft> {
        match family {
            ProcessorFamily::Junction => self.junction,
            ProcessorFamily::Deduplicator => self.deduplicator,
            ProcessorFamily::Reorderer => self.reorderer,
            ProcessorFamily::Window => self.window,
            ProcessorFamily::Correlator => self.correlator,
            ProcessorFamily::Reingestor => self.reingestor,
            ProcessorFamily::Generator => self.generator,
            ProcessorFamily::Inferencer => self.inferencer,
            ProcessorFamily::Wasm => self.wasm,
        }
    }

    fn active_processor(self) -> Option<RwSignal<ProcessorDraft>> {
        let family = self.open.get_untracked()?.processor_family()?;
        Some(self.processor(family))
    }

    /// The submission of one processor form: its complete Model, with `labels`, in the captured
    /// domain, with any resource binding at its requested version.
    fn processor_submission(
        self,
        kind: CreateKind,
        family: ProcessorFamily,
        captured_domain: Option<DomainName>,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let scope =
            captured_domain.ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
        let draft = self.processor(family).get_untracked();
        let model = draft.build().map_err(draft_error)?;
        CreateSubmission::domain_requested_model(kind, model, draft.if_not_exists, scope, labels)
    }

    pub(crate) fn new() -> Self {
        Self {
            open: RwSignal::new(None),
            return_focus: RwSignal::new(None),
            captured_domain: RwSignal::new(None),
            captured_scopes: RwSignal::new(BTreeMap::new()),
            revision: RwSignal::new(0),
            next_attempt: RwSignal::new(0),
            active_attempt: RwSignal::new(None),
            progress: RwSignal::new(CreateProgress::Editing),
            validation: RwSignal::new(None),
            domain: RwSignal::new(DomainDraft::default()),
            placement: RwSignal::new(PlacementDraft::default()),
            user: RwSignal::new(UserDraft::default()),
            resource: RwSignal::new(ResourceDraft::default()),
            structured: RwSignal::new(StructuredDrafts::default()),
            relay: RwSignal::new(RelayDraft::default()),
            subscription: RwSignal::new(SubscriptionDraft::named(
                SubscriptionName::parse("web_console_subscription_1")
                    .assured("the first generated subscription name is a valid name"),
            )),
            codec: RwSignal::new(CodecDraft::default()),
            signaling: RwSignal::new(SignalingDraft::default()),
            client: RwSignal::new(ClientDraft::default()),
            vhost: RwSignal::new(VhostDraft::default()),
            endpoint: RwSignal::new(EndpointDraft::default()),
            hash_map: RwSignal::new(HashMapDraft::default()),
            udf: RwSignal::new(UdfDraft::default()),
            ingestor: RwSignal::new(IngestorDraft::default()),
            endpoint_pause: RwSignal::new(None),
            emitter: RwSignal::new(EmitterDraft::default()),
            junction: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Junction)),
            deduplicator: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Deduplicator)),
            reorderer: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Reorderer)),
            window: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Window)),
            correlator: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Correlator)),
            reingestor: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Reingestor)),
            generator: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Generator)),
            inferencer: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Inferencer)),
            wasm: RwSignal::new(ProcessorDraft::new(ProcessorFamily::Wasm)),
            creation_labels: RwSignal::new(BTreeMap::new()),
            label_edit: RwSignal::new(LabelEditDraft::default()),
            next_subscription_name: RwSignal::new(2),
            choices: StoredValue::new(ChoiceControls::new()),
        }
    }

    pub(crate) fn open(self, kind: CreateKind, domain: Option<DomainName>, return_focus: &str) {
        if self.reopen_pending(return_focus) {
            return;
        }
        if kind.domain_scoped() {
            let captured = match self.captured_scopes.get_untracked().get(&kind) {
                Some(captured) => captured.clone(),
                None => {
                    self.captured_scopes.update(|scopes| {
                        scopes.insert(kind, domain.clone());
                    });
                    domain
                }
            };
            self.captured_domain.set(captured);
        } else {
            self.captured_domain.set(None);
        }
        self.return_focus.set(Some(return_focus.to_string()));
        self.progress.set(CreateProgress::Editing);
        self.active_attempt.set(None);
        self.validation.set(None);
        self.open.set(Some(kind));
        self.advance_revision();
    }

    /// Every create entry point restores the pending form before it can replace any draft.
    fn reopen_pending(self, return_focus: &str) -> bool {
        if !self.progress.get_untracked().is_pending() {
            return false;
        }
        let attempt = self.active_attempt.get_untracked().verified(
            "begin_submission retains the attempt before marking it pending, until an edit",
        );
        self.return_focus.set(Some(return_focus.to_string()));
        self.open.set(Some(attempt.kind));
        self.advance_revision();
        true
    }

    /// Opens a new corridor placement draft whose first `FROM` member is `member`, in `domain`, as
    /// a runtime node's graph action does. The action names where the corridor starts, so it
    /// replaces a retained placement draft rather than editing it.
    pub(crate) fn open_placement_from(
        self,
        domain: DomainName,
        member: ModelName,
        return_focus: &'static str,
    ) {
        if self.reopen_pending(return_focus) {
            return;
        }
        let kind = CreateKind::Model(ModelKind::Placement);
        self.placement.set(PlacementDraft::starting_from(member));
        self.captured_scopes.update(|scopes| {
            scopes.insert(kind, Some(domain.clone()));
        });
        self.open(kind, Some(domain), return_focus);
    }

    /// Opens a new subscription draft that reads `relay` in `domain`, as the graph's relay action
    /// does. The action names what the operator wants to read, so it replaces a retained
    /// subscription draft rather than editing it, under a newly generated name.
    pub(crate) fn open_subscription(
        self,
        domain: DomainName,
        relay: RelayName,
        return_focus: &'static str,
    ) {
        if self.reopen_pending(return_focus) {
            return;
        }
        let name = self.generate_subscription_name();
        self.subscription
            .set(SubscriptionDraft::for_relay(name, relay));
        self.captured_scopes.update(|scopes| {
            scopes.insert(CreateKind::Subscription, Some(domain.clone()));
        });
        self.open(CreateKind::Subscription, Some(domain), return_focus);
    }

    fn generate_subscription_name(self) -> SubscriptionName {
        let number = self.next_subscription_name.get_untracked();
        self.next_subscription_name.set(
            number
                .checked_add(1)
                .assured("a console cannot generate 2^64 subscription names"),
        );
        SubscriptionName::parse(&format!("web_console_subscription_{number}"))
            .assured("lower-case letters, underscores and at most 20 digits form a valid name")
    }

    /// Opens the pause form in the selected ingestor's domain and returns the revision its
    /// configuration read belongs to.
    pub(crate) fn open_endpoint_pause(
        self,
        scope: DomainName,
        ingestor: IngestorName,
    ) -> Option<u64> {
        const RETURN_FOCUS: &str = "graph-search";
        if self.reopen_pending(RETURN_FOCUS) {
            return None;
        }
        let kind = CreateKind::EndpointPause;
        self.endpoint_pause
            .set(Some(EndpointPauseDraft::loading(ingestor)));
        self.captured_scopes.update(|scopes| {
            scopes.insert(kind, Some(scope.clone()));
        });
        self.open(kind, Some(scope), RETURN_FOCUS);
        Some(self.revision.get_untracked())
    }

    pub(crate) fn endpoint_pause_loaded(
        self,
        revision: u64,
        response: EndpointPauseSettingsResponse,
    ) {
        if self.open.get_untracked() != Some(CreateKind::EndpointPause)
            || self.revision.get_untracked() != revision
        {
            return;
        }
        self.endpoint_pause.update(|draft| {
            if let Some(draft) = draft {
                draft.loaded(response);
            }
        });
        // The canonical preview depends on the draft revision.
        self.advance_revision();
    }

    fn close(self) {
        self.open.set(None);
        self.advance_revision();
        let focus_id = self.return_focus.get_untracked();
        self.return_focus.set(None);
        if let Some(focus_id) = focus_id
            && let Some(document) = web_sys::window().and_then(|window| window.document())
            && let Some(element) = document.get_element_by_id(&focus_id)
            && let Ok(element) = element.dyn_into::<web_sys::HtmlElement>()
        {
            element
                .focus()
                .discarded("the create trigger remains focusable while its dialog closes");
        }
    }

    fn edit(self) {
        self.progress.set(CreateProgress::Editing);
        self.active_attempt.set(None);
        self.validation.set(None);
        self.advance_revision();
    }

    /// Moves the open draft to `domain`. References the draft selected in its previous domain stay
    /// visible but must be selected again before the draft completes.
    fn change_scope(self, domain: Option<DomainName>) {
        if self.progress.get_untracked().is_pending() {
            return;
        }
        let Some(kind) = self.open.get_untracked() else {
            return;
        };
        if !kind.domain_scoped() || kind.changes_existing() {
            return;
        }
        if self.captured_domain.get_untracked() != domain {
            match kind {
                CreateKind::Model(ModelKind::Parametrizer) => self
                    .structured
                    .update(|drafts| drafts.parametrizer.invalidate_references()),
                CreateKind::Model(ModelKind::Relay) => {
                    self.relay.update(RelayDraft::invalidate_references)
                }
                CreateKind::Subscription => self
                    .subscription
                    .update(SubscriptionDraft::invalidate_references),
                CreateKind::Model(ModelKind::Codec) => {
                    self.codec.update(CodecDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::SignalingProtocol) => {
                    self.signaling.update(SignalingDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Client) => {
                    self.client.update(ClientDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Vhost) => {
                    self.vhost.update(VhostDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Endpoint) => {
                    self.endpoint.update(EndpointDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Lookup) => {
                    self.hash_map.update(HashMapDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Ingestor) => {
                    self.ingestor.update(IngestorDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Emitter) => {
                    self.emitter.update(EmitterDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Junction) => {
                    self.junction.update(ProcessorDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Deduplicator) => self
                    .deduplicator
                    .update(ProcessorDraft::invalidate_references),
                CreateKind::Model(ModelKind::Reorderer) => {
                    self.reorderer.update(ProcessorDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::WindowProcessor) => {
                    self.window.update(ProcessorDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Correlator) => self
                    .correlator
                    .update(ProcessorDraft::invalidate_references),
                CreateKind::Model(ModelKind::Reingestor) => self
                    .reingestor
                    .update(ProcessorDraft::invalidate_references),
                CreateKind::Model(ModelKind::Generator) => {
                    self.generator.update(ProcessorDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Inferencer) => self
                    .inferencer
                    .update(ProcessorDraft::invalidate_references),
                CreateKind::Model(ModelKind::WasmProcessor) => {
                    self.wasm.update(ProcessorDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Placement) => {
                    self.placement.update(PlacementDraft::invalidate_references)
                }
                CreateKind::Model(ModelKind::Udf) => {}
                CreateKind::Domain
                | CreateKind::User
                | CreateKind::Resource
                | CreateKind::EndpointPause
                | CreateKind::EntityLabels
                | CreateKind::Model(ModelKind::Schema)
                | CreateKind::Model(ModelKind::WireJsonSchema)
                | CreateKind::Model(ModelKind::WireCborSchema)
                | CreateKind::Model(ModelKind::WireAvroSchema) => {}
            }
        }
        self.captured_scopes.update(|scopes| {
            scopes.insert(kind, domain.clone());
        });
        self.captured_domain.set(domain);
        self.edit();
    }

    fn advance_revision(self) {
        self.revision.update(|revision| {
            *revision = revision
                .checked_add(1)
                .assured("a browser draft cannot be edited 2^64 times");
        });
    }

    pub(crate) fn begin_submission(self, connected: bool) -> (u64, u64) {
        let kind = self
            .open
            .get_untracked()
            .verified("only an open create form begins a submission");
        self.next_attempt.update(|attempt| {
            *attempt = attempt
                .checked_add(1)
                .assured("a browser cannot submit 2^64 create attempts");
        });
        let attempt = self.next_attempt.get_untracked();
        let revision = self.revision.get_untracked();
        self.active_attempt.set(Some(CreateAttempt {
            number: attempt,
            draft_revision: revision,
            kind,
        }));
        self.progress.set(if connected {
            CreateProgress::Submitting
        } else {
            CreateProgress::QueuedReconnect
        });
        (attempt, revision)
    }

    fn is_active_attempt(self, attempt: u64, revision: u64) -> bool {
        self.active_attempt
            .get_untracked()
            .is_some_and(|active| active.number == attempt && active.draft_revision == revision)
    }

    pub(crate) fn queued_reconnect(self, attempt: u64, revision: u64) {
        if self.is_active_attempt(attempt, revision) {
            self.progress.set(CreateProgress::QueuedReconnect);
        }
    }

    pub(crate) fn connection_lost(self) {
        if self.progress.get_untracked() == CreateProgress::Submitting {
            self.progress.set(CreateProgress::QueuedReconnect);
        }
    }

    pub(crate) fn completed(self, attempt: u64, revision: u64) -> bool {
        if !self.is_active_attempt(attempt, revision) {
            return false;
        }
        self.progress.set(CreateProgress::Completed);
        true
    }

    /// Records that the attempt's command waits in the attached transaction, and returns whether
    /// it is still the form's current attempt.
    pub(crate) fn queued_transaction(self, attempt: u64, revision: u64, position: usize) -> bool {
        if !self.is_active_attempt(attempt, revision) {
            return false;
        }
        self.progress
            .set(CreateProgress::QueuedTransaction { position });
        true
    }

    pub(crate) fn failed(self, attempt: u64, revision: u64, reason: String) {
        if self.is_active_attempt(attempt, revision) {
            self.progress.set(CreateProgress::Failed(reason));
        }
    }

    pub(crate) fn apply_choice(
        self,
        context: ChoiceRequestContext,
        current_generation: u64,
        outcome: ChoiceOutcome,
    ) {
        if !self
            .open
            .get_untracked()
            .is_some_and(|kind| context.control.applies_to(kind))
            || self.revision.get_untracked() != context.draft_revision
            || current_generation != context.session_generation
        {
            return;
        }
        let target = self.choice_signals(context.control).load;
        match outcome.status {
            ChoiceStatus::Ready if outcome.choices.is_empty() && !context.append => {
                target.set(ChoiceLoad::Empty);
            }
            ChoiceStatus::Ready => {
                let mut choices = if context.append {
                    match target.get_untracked() {
                        ChoiceLoad::Ready { choices, .. } => choices,
                        ChoiceLoad::Waiting
                        | ChoiceLoad::Loading
                        | ChoiceLoad::Empty
                        | ChoiceLoad::MissingPrerequisite(_)
                        | ChoiceLoad::StaleContext
                        | ChoiceLoad::Failed(_) => Vec::new(),
                    }
                } else {
                    Vec::new()
                };
                choices.extend(outcome.choices);
                target.set(ChoiceLoad::Ready {
                    choices,
                    page_cursor: outcome.page_cursor,
                });
            }
            ChoiceStatus::MissingContext => target.set(ChoiceLoad::MissingPrerequisite(
                "Choose the fields this control depends on",
            )),
            ChoiceStatus::StaleContext => target.set(ChoiceLoad::StaleContext),
            ChoiceStatus::LookupFailed => {
                target.set(ChoiceLoad::Failed(
                    "Choices could not be loaded".to_string(),
                ));
            }
        }
    }

    pub(crate) fn fail_choice(
        self,
        context: ChoiceRequestContext,
        current_generation: u64,
        reason: String,
    ) {
        if self.revision.get_untracked() == context.draft_revision
            && current_generation == context.session_generation
        {
            self.choice_signals(context.control)
                .load
                .set(ChoiceLoad::Failed(reason));
        }
    }

    /// The typed question `control` asks, or why it cannot ask one while the draft lacks what the
    /// question depends on.
    fn choice_query(self, control: ChoiceControl) -> Result<ChoiceQuery, &'static str> {
        match control {
            ChoiceControl::DomainPace => Ok(ChoiceQuery {
                target: ChoiceTarget::DomainPace,
                dependencies: Vec::new(),
                page_size: 2,
            }),
            ChoiceControl::PlacementPolicy => Ok(ChoiceQuery {
                target: ChoiceTarget::PlacementPolicy,
                dependencies: Vec::new(),
                // Every policy fits one page, so the form offers all of them without paging.
                page_size: 100,
            }),
            ChoiceControl::PlacementFromMember
            | ChoiceControl::PlacementToMember
            | ChoiceControl::PlacementForMember => self.domain_question(
                ChoiceTarget::PlacementMember,
                "Select a domain before choosing placement members",
            ),
            ChoiceControl::BranchSchema | ChoiceControl::RelaySchema => self.domain_question(
                ChoiceTarget::Schema,
                "Select a domain before choosing a schema",
            ),
            ChoiceControl::CodecSchema | ChoiceControl::DeduplicatorKeySchema => self
                .domain_question(
                    ChoiceTarget::Schema,
                    "Select a domain before choosing a schema",
                ),
            ChoiceControl::CodecWireSchema => {
                let target = match self
                    .codec
                    .get_untracked()
                    .format
                    .as_ref()
                    .map(CodecFormatDraft::kind)
                {
                    Some(CodecFormatKind::WireJson) => ChoiceTarget::WireJsonSchema,
                    Some(CodecFormatKind::WireCbor) => ChoiceTarget::WireCborSchema,
                    Some(CodecFormatKind::WireAvro) => ChoiceTarget::WireAvroSchema,
                    _ => return Err("Choose a wire schema format first"),
                };
                self.domain_question(target, "Select a domain before choosing a wire schema")
            }
            ChoiceControl::CodecResource
            | ChoiceControl::SignalingResource
            | ChoiceControl::ClientResource
            | ChoiceControl::VhostResource
            | ChoiceControl::HashResource => self.domain_question(
                ChoiceTarget::Resource,
                "Select a domain before choosing a resource",
            ),
            ChoiceControl::CodecVersion
            | ChoiceControl::SignalingVersion
            | ChoiceControl::ClientVersion
            | ChoiceControl::VhostVersion
            | ChoiceControl::HashVersion => {
                let Some(domain) = self.captured_domain.get_untracked() else {
                    return Err("Select a domain before choosing a resource version");
                };
                let resource = match control {
                    ChoiceControl::CodecVersion => self
                        .codec
                        .get_untracked()
                        .binding()
                        .and_then(|binding| binding.current_resource().cloned()),
                    ChoiceControl::SignalingVersion => self
                        .signaling
                        .get_untracked()
                        .binding()
                        .and_then(|binding| binding.current_resource().cloned()),
                    ChoiceControl::ClientVersion => {
                        self.client.get_untracked().current_resource().cloned()
                    }
                    ChoiceControl::VhostVersion => {
                        self.vhost.get_untracked().current_resource().cloned()
                    }
                    ChoiceControl::HashVersion => self
                        .hash_map
                        .get_untracked()
                        .pin
                        .current_resource()
                        .cloned(),
                    _ => None,
                };
                let Some(resource) = resource else {
                    return Err("Select a resource to list its completed versions");
                };
                Ok(ChoiceQuery {
                    target: ChoiceTarget::CompletedResourceVersion,
                    dependencies: vec![
                        ChoiceSelection {
                            value: ChoiceValue::Domain(domain),
                        },
                        ChoiceSelection {
                            value: ChoiceValue::Resource(resource),
                        },
                    ],
                    page_size: 100,
                })
            }
            ChoiceControl::RelayParametrizer => self.domain_question(
                ChoiceTarget::Parametrizer,
                "Select a domain before choosing a parametrizer",
            ),
            ChoiceControl::ClientSignaling | ChoiceControl::EndpointSignaling => self
                .domain_question(
                    ChoiceTarget::SignalingProtocol,
                    "Select a domain before choosing a signaling protocol",
                ),
            ChoiceControl::EndpointVhost => self.domain_question(
                ChoiceTarget::Vhost,
                "Select a domain before choosing a VHOST",
            ),
            // A hash map decodes its resource file, so it offers the codecs that decode.
            ChoiceControl::HashCodec => self.domain_question(
                ChoiceTarget::IngestCodec,
                "Select a domain before choosing a codec",
            ),
            ChoiceControl::HashKey => {
                let Some(domain) = self.captured_domain.get_untracked() else {
                    return Err("Select a domain before choosing a key field");
                };
                let draft = self.hash_map.get_untracked();
                let Some(codec) = draft.current_codec() else {
                    return Err("Select a codec to list the fields of its output schema");
                };
                Ok(ChoiceQuery {
                    target: ChoiceTarget::CodecField,
                    dependencies: vec![
                        ChoiceSelection {
                            value: ChoiceValue::Domain(domain),
                        },
                        ChoiceSelection {
                            value: ChoiceValue::Model(nervix_models::NodeRef::new(
                                ModelKind::Codec,
                                codec,
                            )),
                        },
                    ],
                    page_size: 100,
                })
            }
            ChoiceControl::SubscriptionRelay => self.domain_question(
                ChoiceTarget::Relay,
                "Select a domain before choosing a relay",
            ),
            ChoiceControl::SubscriptionField => {
                let Some(domain) = self.captured_domain.get_untracked() else {
                    return Err("Select a domain before choosing a relay");
                };
                let draft = self.subscription.get_untracked();
                let Some(relay) = draft.current_relay() else {
                    return Err("Select a relay to list the fields of its records");
                };
                Ok(ChoiceQuery {
                    target: ChoiceTarget::RelayField,
                    dependencies: vec![
                        ChoiceSelection {
                            value: ChoiceValue::Domain(domain),
                        },
                        ChoiceSelection {
                            value: ChoiceValue::Model(nervix_models::NodeRef::new(
                                ModelKind::Relay,
                                relay,
                            )),
                        },
                    ],
                    page_size: 100,
                })
            }
            ChoiceControl::IngestSourceRef => {
                let kind = self
                    .ingestor
                    .get_untracked()
                    .source
                    .kind
                    .ok_or("Choose a source type before its client or endpoint")?;
                self.domain_question(
                    ChoiceTarget::for_ingest_source(kind),
                    "Select a domain before choosing a source",
                )
            }
            ChoiceControl::IngestCodec => self.domain_question(
                ChoiceTarget::IngestCodec,
                "Select a domain before choosing a decoding codec",
            ),
            ChoiceControl::IngestTimestampField | ChoiceControl::IngestInputField => {
                let Some(domain) = self.captured_domain.get_untracked() else {
                    return Err("Select a domain before choosing decoded fields");
                };
                let draft = self.ingestor.get_untracked();
                let Some(codec) = draft.current_codec() else {
                    return Err("Choose a decoding codec before its fields");
                };
                Ok(ChoiceQuery {
                    target: ChoiceTarget::CodecField,
                    dependencies: vec![
                        ChoiceSelection {
                            value: ChoiceValue::Domain(domain),
                        },
                        ChoiceSelection {
                            value: ChoiceValue::Model(nervix_models::NodeRef::new(
                                ModelKind::Codec,
                                codec,
                            )),
                        },
                    ],
                    page_size: 100,
                })
            }
            ChoiceControl::IngestRouteParametrizer => self.domain_question(
                ChoiceTarget::Parametrizer,
                "Select a domain before choosing a route parametrizer",
            ),
            ChoiceControl::IngestErrorRelay => self.domain_question(
                ChoiceTarget::IngestUnparametrizedRelay,
                "Select a domain before choosing an ingestor error relay",
            ),
            ChoiceControl::IngestRouteRelay => {
                let Some(domain) = self.captured_domain.get_untracked() else {
                    return Err("Select a domain before choosing a route relay");
                };
                let draft = self.ingestor.get_untracked();
                let Some(route) = draft.active_route() else {
                    return Err("Add a route before choosing a relay");
                };
                let mut dependencies = vec![ChoiceSelection {
                    value: ChoiceValue::Domain(domain),
                }];
                let target = match &route.parametrization {
                    RouteParametrizationDraft::Unselected => {
                        return Err("Choose the route’s parametrization before its relay");
                    }
                    RouteParametrizationDraft::Unparametrized => {
                        ChoiceTarget::IngestUnparametrizedRelay
                    }
                    RouteParametrizationDraft::Parametrized { .. } => {
                        let Some(parametrizer) = route.parametrization.current_parametrizer()
                        else {
                            return Err("Choose the parametrizer before its relay");
                        };
                        dependencies.push(ChoiceSelection {
                            value: ChoiceValue::Model(nervix_models::NodeRef::new(
                                ModelKind::Parametrizer,
                                parametrizer,
                            )),
                        });
                        ChoiceTarget::IngestParametrizedRelay
                    }
                };
                Ok(ChoiceQuery {
                    target,
                    dependencies,
                    page_size: 20,
                })
            }
            ChoiceControl::IngestOutputField | ChoiceControl::IngestErrorField => {
                let Some(domain) = self.captured_domain.get_untracked() else {
                    return Err("Select a domain before choosing an output field");
                };
                let draft = self.ingestor.get_untracked();
                let relay = if control == ChoiceControl::IngestErrorField {
                    let Some(arms) = draft.edited_error_arms() else {
                        return Err("Add a route before choosing an output field");
                    };
                    arms.current_relay()
                } else {
                    let Some(route) = draft.active_route() else {
                        return Err("Add a route before choosing an output field");
                    };
                    route.current_relay()
                };
                let Some(relay) = relay else {
                    return Err("Choose the relay before its output fields");
                };
                Ok(ChoiceQuery {
                    target: ChoiceTarget::RelayField,
                    dependencies: vec![
                        ChoiceSelection {
                            value: ChoiceValue::Domain(domain),
                        },
                        ChoiceSelection {
                            value: ChoiceValue::Model(nervix_models::NodeRef::new(
                                ModelKind::Relay,
                                relay,
                            )),
                        },
                    ],
                    page_size: 100,
                })
            }
            ChoiceControl::IngestBranchField => {
                let Some(domain) = self.captured_domain.get_untracked() else {
                    return Err("Select a domain before choosing a branch field");
                };
                let draft = self.ingestor.get_untracked();
                let Some(parametrizer) = draft
                    .active_route()
                    .and_then(|route| route.parametrization.current_parametrizer())
                else {
                    return Err("Choose a parametrizer before its key fields");
                };
                Ok(ChoiceQuery {
                    target: ChoiceTarget::BranchField,
                    dependencies: vec![
                        ChoiceSelection {
                            value: ChoiceValue::Domain(domain),
                        },
                        ChoiceSelection {
                            value: ChoiceValue::Model(nervix_models::NodeRef::new(
                                ModelKind::Parametrizer,
                                parametrizer,
                            )),
                        },
                    ],
                    page_size: 100,
                })
            }
            ChoiceControl::EmitterReference
            | ChoiceControl::EmitterCatalog
            | ChoiceControl::EmitterInputRelay
            | ChoiceControl::EmitterCodec
            | ChoiceControl::EmitterInputField
            | ChoiceControl::EmitterOutputField
            | ChoiceControl::EmitterStateRelay
            | ChoiceControl::EmitterStateField
            | ChoiceControl::EmitterErrorRelay
            | ChoiceControl::EmitterErrorField => self.emitter_choice_query(control),
            ChoiceControl::ProcessorInputRelay
            | ChoiceControl::ProcessorParametrizer
            | ChoiceControl::ProcessorStateRelay
            | ChoiceControl::ProcessorStateField
            | ChoiceControl::ProcessorRouteParametrizer
            | ChoiceControl::ProcessorRouteRelay
            | ChoiceControl::ProcessorInputField
            | ChoiceControl::ProcessorOutputField
            | ChoiceControl::ProcessorBranchField
            | ChoiceControl::ProcessorErrorRelay
            | ChoiceControl::ProcessorErrorField
            | ChoiceControl::ProcessorRightInputRelay
            | ChoiceControl::ProcessorLeftTimeoutRelay
            | ChoiceControl::ProcessorRightTimeoutRelay
            | ChoiceControl::ProcessorAggregateField
            | ChoiceControl::ProcessorCorrelateLeftField
            | ChoiceControl::ProcessorCorrelateRightField
            | ChoiceControl::ProcessorRouteLeftField
            | ChoiceControl::ProcessorRouteRightField
            | ChoiceControl::GeneratorRelay
            | ChoiceControl::GeneratorStateField
            | ChoiceControl::ProcessorResource
            | ChoiceControl::ProcessorResourceVersion
            | ChoiceControl::InferencerInputField
            | ChoiceControl::InferencerStateSchema
            | ChoiceControl::InferencerStateField
            | ChoiceControl::InferencerInputStateField
            | ChoiceControl::ProcessorBranchKeyField
            | ChoiceControl::WasmGuestField => self.processor_choice_query(control),
        }
    }

    /// A lookup of the models of the draft's captured domain.
    fn domain_question(
        self,
        target: ChoiceTarget,
        missing_domain: &'static str,
    ) -> Result<ChoiceQuery, &'static str> {
        let Some(domain) = self.captured_domain.get_untracked() else {
            return Err(missing_domain);
        };
        Ok(ChoiceQuery {
            target,
            dependencies: vec![ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            }],
            page_size: 20,
        })
    }

    fn submission(self) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let kind = self
            .open
            .get_untracked()
            .ok_or_else(|| Report::new(CreateDraftError::KindRequired))?;
        let captured_domain = self.captured_domain.get_untracked();
        // The label rows of the open form; a form that stores no entity has none.
        let labels = self.creation_labels_of(kind)?;
        match kind {
            CreateKind::Domain => self.domain.get_untracked().submission(labels),
            CreateKind::Model(ModelKind::Placement) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.placement.get_untracked();
                CreateSubmission::domain_model(
                    CreateKind::Model(ModelKind::Placement),
                    Model::Placement(draft.build().map_err(draft_error)?),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::User => self.user.get_untracked().submission(labels),
            CreateKind::Resource => self
                .resource
                .get_untracked()
                .submission(captured_domain, labels),
            CreateKind::Model(ModelKind::Schema)
            | CreateKind::Model(ModelKind::WireJsonSchema)
            | CreateKind::Model(ModelKind::WireCborSchema)
            | CreateKind::Model(ModelKind::WireAvroSchema)
            | CreateKind::Model(ModelKind::Parametrizer) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let drafts = self.structured.get_untracked();
                let (model, if_not_exists) = match kind {
                    CreateKind::Model(ModelKind::Schema) => (
                        Model::Schema(drafts.schema.build().map_err(draft_error)?),
                        drafts.schema.if_not_exists,
                    ),
                    CreateKind::Model(ModelKind::Parametrizer) => (
                        Model::Parametrizer(drafts.parametrizer.build().map_err(draft_error)?),
                        drafts.parametrizer.if_not_exists,
                    ),
                    _ => {
                        let format = kind.wire_format().assured(
                            "the structured kinds left after schema and parametrizer are wire \
                             schemas",
                        );
                        let draft = drafts.wire(format);
                        (
                            draft.build(format).map_err(draft_error)?,
                            draft.if_not_exists,
                        )
                    }
                };
                CreateSubmission::domain_model(kind, model, if_not_exists, scope, labels)
            }
            CreateKind::Model(ModelKind::Relay) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.relay.get_untracked();
                let relay = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_model(
                    kind,
                    Model::Relay(relay),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Codec) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.codec.get_untracked();
                let codec = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_requested_model(
                    kind,
                    Model::Codec(codec),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::SignalingProtocol) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.signaling.get_untracked();
                let protocol = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_requested_model(
                    kind,
                    Model::SignalingProtocol(protocol),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Client) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.client.get_untracked();
                let completed = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_requested_model_with_presentation(
                    kind,
                    completed.actual,
                    completed.presentation,
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Vhost) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.vhost.get_untracked();
                let vhost = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_requested_model(
                    kind,
                    Model::Vhost(vhost),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Endpoint) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.endpoint.get_untracked();
                let endpoint = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_model(
                    kind,
                    Model::Endpoint(endpoint),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Lookup) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.hash_map.get_untracked();
                let lookup = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_requested_model(
                    kind,
                    Model::Lookup(lookup),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Udf) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.udf.get_untracked();
                let udf = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_model(
                    kind,
                    Model::Udf(udf),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Ingestor) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.ingestor.get_untracked();
                let ingestor = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_model(
                    kind,
                    Model::Ingestor(ingestor),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(ModelKind::Emitter) => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let draft = self.emitter.get_untracked();
                let emitter = draft.build().map_err(draft_error)?;
                CreateSubmission::domain_model(
                    kind,
                    Model::Emitter(emitter),
                    draft.if_not_exists,
                    scope,
                    labels,
                )
            }
            CreateKind::Model(
                ModelKind::Junction
                | ModelKind::Deduplicator
                | ModelKind::Reorderer
                | ModelKind::WindowProcessor
                | ModelKind::Correlator
                | ModelKind::Reingestor
                | ModelKind::Generator
                | ModelKind::Inferencer
                | ModelKind::WasmProcessor,
            ) => {
                let family = kind
                    .processor_family()
                    .assured("every processor kind names its processor family");
                self.processor_submission(kind, family, captured_domain, labels)
            }
            CreateKind::Subscription => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                let subscription = self
                    .subscription
                    .get_untracked()
                    .build()
                    .map_err(draft_error)?;
                let dispatch = SubscriptionDispatch::new(scope, subscription)
                    .change_context(CreateDraftError::CanonicalPlexus)?;
                Ok(CreateSubmission {
                    kind,
                    presentation: dispatch.statement.clone(),
                    dispatch: CreateDispatch::Subscription(dispatch),
                })
            }
            CreateKind::EndpointPause => {
                let scope = captured_domain
                    .ok_or_else(|| Report::new(CreateDraftError::ScopedDomainRequired))?;
                self.endpoint_pause.with_untracked(|draft| {
                    draft
                        .as_ref()
                        .ok_or_else(|| Report::new(CreateDraftError::EndpointPauseUnavailable))?
                        .submission(scope)
                })
            }
            CreateKind::EntityLabels => self.label_edit_submission(),
        }
    }
}

#[component]
pub(crate) fn CreateMenu(
    signals: CreateSignals,
    active_domain: RwSignal<Option<DomainName>>,
) -> impl IntoView {
    let menu_open = RwSignal::new(false);
    // Every menu item's click handler holds this callback, a handle to one stored closure, rather
    // than its own copy of a closure that carries all of the dialog's signals.
    let choose = Callback::new(move |kind| {
        signals.open(kind, active_domain.get_untracked(), "global-create-button");
        menu_open.set(false);
    });
    view! {
        <div
            class="menu-wrap create-menu-wrap"
            on:keydown=move |event: ev::KeyboardEvent| {
                if event.key() == "Escape" {
                    menu_open.set(false);
                }
            }
        >
            <button
                id="global-create-button"
                class="create-menu-button"
                type="button"
                aria-haspopup="menu"
                aria-expanded=move || menu_open.get().to_string()
                on:click=move |_| menu_open.update(|open| *open = !*open)
            >
                <span aria-hidden="true">"＋"</span>
                <span>"Create"</span>
            </button>
            <div class="popup-menu create-menu" class:open=move || menu_open.get() role="menu">
                {CreateKind::MENU
                    .into_iter()
                    .map(|kind| view! { <CreateMenuItem kind=kind choose=choose /> })
                    .collect_view()}
            </div>
        </div>
    }
}

/// One Create menu item, which opens its family's form.
#[component]
fn CreateMenuItem(kind: CreateKind, choose: Callback<CreateKind>) -> impl IntoView {
    let entry = kind.menu_entry();
    view! {
        <button type="button" role="menuitem" data-create-kind=kind.key() on:click=move |_| choose.run(kind)>
            <span>{entry.name}</span><em>{entry.summary}</em>
        </button>
    }
}

fn request_choices(
    signals: CreateSignals,
    control: ChoiceControl,
    request_tx: RwSignal<Option<RequestSender>>,
    generation: u64,
    append: bool,
) {
    let control_signals = signals.choice_signals(control);
    let query = match signals.choice_query(control) {
        Ok(query) => query,
        Err(reason) => {
            control_signals
                .load
                .set(ChoiceLoad::MissingPrerequisite(reason));
            return;
        }
    };
    let cursor = if append {
        page_cursor(control_signals.load)
    } else {
        None
    };
    if append && cursor.is_none() {
        return;
    }
    let request = ChoiceLookupRequest::new(
        query.target,
        query.dependencies,
        control_signals.search.get_untracked(),
    )
    .with_page(query.page_size, cursor)
    .assured("the create dialog uses a bounded choice page size");
    let context = ChoiceRequestContext {
        control,
        draft_revision: signals.revision.get_untracked(),
        session_generation: generation,
        append,
    };
    if !append {
        control_signals.load.set(ChoiceLoad::Loading);
    }
    let Some(request_tx) = request_tx.get_untracked() else {
        control_signals.load.set(ChoiceLoad::Failed(
            "The session is not available".to_string(),
        ));
        return;
    };
    if let Err(refusal) = request_tx.send(ConsoleRequest::Choice { request, context }) {
        control_signals
            .load
            .set(ChoiceLoad::Failed(refusal.current_context().to_string()));
    }
}

fn page_cursor(load: RwSignal<ChoiceLoad>) -> Option<String> {
    match load.get_untracked() {
        ChoiceLoad::Ready { page_cursor, .. } => page_cursor,
        ChoiceLoad::Waiting
        | ChoiceLoad::Loading
        | ChoiceLoad::Empty
        | ChoiceLoad::MissingPrerequisite(_)
        | ChoiceLoad::StaleContext
        | ChoiceLoad::Failed(_) => None,
    }
}

/// The controls the open form asks the session about. Each asks again whenever its draft changes,
/// so a reply to an older draft or connection never fills it.
fn open_form_controls(signals: CreateSignals, kind: CreateKind) -> Vec<ChoiceControl> {
    match kind {
        CreateKind::Domain => vec![ChoiceControl::DomainPace],
        CreateKind::EndpointPause | CreateKind::EntityLabels => Vec::new(),
        CreateKind::Model(ModelKind::Placement) => {
            let draft = signals.placement.get_untracked();
            match (draft.form, draft.coverage) {
                (PlacementForm::Colocation, PlacementCoverage::DomainWide) => {
                    vec![ChoiceControl::PlacementPolicy]
                }
                (
                    PlacementForm::Colocation,
                    PlacementCoverage::Corridor | PlacementCoverage::Members,
                ) => vec![
                    ChoiceControl::PlacementPolicy,
                    ChoiceControl::PlacementFromMember,
                    ChoiceControl::PlacementToMember,
                ],
                (PlacementForm::Nodes, PlacementCoverage::DomainWide) => Vec::new(),
                (
                    PlacementForm::Nodes,
                    PlacementCoverage::Corridor | PlacementCoverage::Members,
                ) => {
                    vec![ChoiceControl::PlacementForMember]
                }
            }
        }
        CreateKind::Model(ModelKind::Parametrizer) => vec![ChoiceControl::BranchSchema],
        CreateKind::Model(ModelKind::Relay) => {
            let mut controls = vec![ChoiceControl::RelaySchema];
            if signals
                .relay
                .get_untracked()
                .parametrization
                .is_parametrized()
            {
                controls.push(ChoiceControl::RelayParametrizer);
            }
            controls
        }
        CreateKind::Subscription => vec![
            ChoiceControl::SubscriptionRelay,
            ChoiceControl::SubscriptionField,
        ],
        CreateKind::Model(ModelKind::Codec) => {
            let mut controls = vec![ChoiceControl::CodecSchema];
            match signals.codec.get_untracked().format {
                Some(CodecFormatDraft::Wire { .. }) => {
                    controls.push(ChoiceControl::CodecWireSchema)
                }
                Some(CodecFormatDraft::Protobuf { .. }) => {
                    controls.push(ChoiceControl::CodecResource);
                    controls.push(ChoiceControl::CodecVersion);
                }
                _ => {}
            }
            controls
        }
        CreateKind::Model(ModelKind::SignalingProtocol) => {
            if matches!(
                signals.signaling.get_untracked().format,
                Some(SignalingFormatDraft::Protobuf { .. })
            ) {
                vec![
                    ChoiceControl::SignalingResource,
                    ChoiceControl::SignalingVersion,
                ]
            } else {
                Vec::new()
            }
        }
        CreateKind::Model(ModelKind::Client) => {
            let draft = signals.client.get_untracked();
            let mut controls = Vec::new();
            if draft.mount_enabled {
                controls.push(ChoiceControl::ClientResource);
                controls.push(ChoiceControl::ClientVersion);
            }
            if draft.transport.is_some_and(ClientTransport::websockets) {
                controls.push(ChoiceControl::ClientSignaling);
            }
            controls
        }
        CreateKind::Model(ModelKind::Vhost) => {
            if signals.vhost.get_untracked().tls_enabled {
                vec![ChoiceControl::VhostResource, ChoiceControl::VhostVersion]
            } else {
                Vec::new()
            }
        }
        CreateKind::Model(ModelKind::Endpoint) => {
            let mut controls = vec![ChoiceControl::EndpointVhost];
            if signals.endpoint.get_untracked().endpoint_type()
                == Some(nervix_models::EndpointType::Websockets)
            {
                controls.push(ChoiceControl::EndpointSignaling);
            }
            controls
        }
        CreateKind::Model(ModelKind::Lookup) => vec![
            ChoiceControl::HashResource,
            ChoiceControl::HashVersion,
            ChoiceControl::HashCodec,
            ChoiceControl::HashKey,
        ],
        CreateKind::Model(ModelKind::Ingestor) => {
            let draft = signals.ingestor.get_untracked();
            let mut controls = vec![ChoiceControl::IngestCodec, ChoiceControl::IngestRouteRelay];
            if draft.source.kind.is_some() {
                controls.push(ChoiceControl::IngestSourceRef);
            }
            if matches!(draft.timestamp, TimestampDraft::At(_)) {
                controls.push(ChoiceControl::IngestTimestampField);
            }
            if let Some(route) = draft.active_route() {
                if matches!(
                    route.inherit,
                    InheritDraft::AllExcept(_) | InheritDraft::Fields(_)
                ) {
                    controls.push(ChoiceControl::IngestInputField);
                }
                if matches!(
                    route.parametrization,
                    RouteParametrizationDraft::Parametrized { .. }
                ) {
                    controls.push(ChoiceControl::IngestRouteParametrizer);
                    controls.push(ChoiceControl::IngestBranchField);
                }
                controls.push(ChoiceControl::IngestOutputField);
            }
            if draft
                .edited_error_arms()
                .is_some_and(|arms| arms.active_record().is_some())
            {
                controls.push(ChoiceControl::IngestErrorRelay);
                controls.push(ChoiceControl::IngestErrorField);
            }
            controls
        }
        CreateKind::Model(ModelKind::Emitter) => signals.emitter_open_controls(),
        CreateKind::Model(ModelKind::Junction)
        | CreateKind::Model(ModelKind::Deduplicator)
        | CreateKind::Model(ModelKind::Reorderer)
        | CreateKind::Model(ModelKind::WindowProcessor)
        | CreateKind::Model(ModelKind::Correlator)
        | CreateKind::Model(ModelKind::Reingestor)
        | CreateKind::Model(ModelKind::Generator)
        | CreateKind::Model(ModelKind::Inferencer)
        | CreateKind::Model(ModelKind::WasmProcessor) => signals.processor_open_controls(),
        CreateKind::Model(ModelKind::Udf) => Vec::new(),
        CreateKind::User
        | CreateKind::Resource
        | CreateKind::Model(ModelKind::Schema)
        | CreateKind::Model(ModelKind::WireJsonSchema)
        | CreateKind::Model(ModelKind::WireCborSchema)
        | CreateKind::Model(ModelKind::WireAvroSchema) => Vec::new(),
    }
}

#[component]
pub(crate) fn CreateDialog(
    signals: CreateSignals,
    active_domain: RwSignal<Option<DomainName>>,
    connection_state: RwSignal<ConsoleConnectionState>,
    session_generation: RwSignal<u64>,
    request_tx: RwSignal<Option<RequestSender>>,
    submit: impl Fn(CreateSubmission, u64, u64) + Copy + Send + Sync + 'static,
    /// Reads the labels of the target the label editor shows.
    read_labels: Callback<LabelTarget>,
    /// The entities the label editor offers by name.
    known_label_targets: Signal<Vec<KnownLabelTarget>>,
) -> impl IntoView {
    let name_input = NodeRef::<leptos::html::Input>::new();
    let close_button = NodeRef::<leptos::html::Button>::new();
    Effect::new(move |_| {
        let Some(kind) = signals.open.get() else {
            return;
        };
        if signals.progress.get_untracked().is_pending() || kind == CreateKind::EndpointPause {
            if let Some(button) = close_button.get() {
                button
                    .focus()
                    .discarded("the pending create dialog keeps its enabled Close control");
            }
        } else if let Some(input) = name_input.get() {
            input
                .focus()
                .discarded("the create name input may already hold focus");
        }
    });
    Effect::new(move |_| {
        let open = signals.open.get();
        signals.revision.track();
        let generation = session_generation.get();
        let connected = connection_state.get() == ConsoleConnectionState::Connected;
        let Some(kind) = open else {
            return;
        };
        for control in open_form_controls(signals, kind) {
            if connected {
                request_choices(signals, control, request_tx, generation, false);
            } else {
                signals
                    .choice_signals(control)
                    .load
                    .set(ChoiceLoad::Waiting);
            }
        }
    });
    let scope_changed = move || {
        signals.captured_domain.get() != active_domain.get()
            && signals
                .open
                .get()
                .is_some_and(|kind| kind.domain_scoped() && !kind.changes_existing())
    };
    let changes_pause = move || signals.open.get() == Some(CreateKind::EndpointPause);
    let edits_labels = move || signals.open.get() == Some(CreateKind::EntityLabels);
    let changes_existing = move || signals.open.get().is_some_and(CreateKind::changes_existing);
    // The drafts own validation and report it inline, so the form is `novalidate`: the browser's
    // constraint checks, such as a number input's minimum, never keep a submit from reaching them.
    let submit_form = move |event: ev::SubmitEvent| {
        event.prevent_default();
        // A submitted draft is not submitted again until it is edited. The handler holds the rule
        // the disabled button shows, because a form can be submitted without clicking it.
        if signals.progress.get_untracked().blocks_repeat_submit() {
            return;
        }
        match signals.submission() {
            Ok(submission) => {
                signals.validation.set(None);
                let (attempt, revision) = signals.begin_submission(
                    connection_state.get_untracked() == ConsoleConnectionState::Connected,
                );
                submit(submission, attempt, revision);
            }
            Err(error) => signals
                .validation
                .set(Some(error.current_context().to_string())),
        }
    };
    view! {
        <Show when=move || signals.open.get().is_some() fallback=|| ()>
            <div
                class="modal-scrim create-scrim"
                on:click=move |_| signals.close()
                on:keydown=move |event: ev::KeyboardEvent| {
                    if event.key() == "Escape" {
                        event.prevent_default();
                        signals.close();
                    }
                }
            >
                <section
                    class="create-dialog"
                    role="dialog"
                    aria-modal="true"
                    aria-labelledby="create-dialog-title"
                    on:click=move |event| event.stop_propagation()
                >
                    <header class="create-head">
                        <div>
                            <span>{move || if changes_existing() { "Change" } else { "Create" }}</span>
                            <h2 id="create-dialog-title">{move || {
                                match signals.open.get() {
                                    Some(CreateKind::EndpointPause) => "Change pause settings".to_string(),
                                    Some(CreateKind::EntityLabels) => "Edit labels".to_string(),
                                    Some(kind) => format!("Create {}", kind.label()),
                                    None => "Create entity".to_string(),
                                }
                            }}</h2>
                        </div>
                        <button node_ref=close_button class="dialog-close create-close" type="button" title="Close" aria-label=move || match signals.open.get() {
                            Some(CreateKind::EndpointPause) => "Close pause settings",
                            Some(CreateKind::EntityLabels) => "Close label editor",
                            Some(_) | None => "Close create dialog",
                        } on:click=move |_| signals.close()>"×"</button>
                    </header>
                    <form novalidate on:submit=submit_form>
                        <div class="create-scope-row">
                            <span>"Scope"</span>
                            <strong class="create-scope">{move || match signals.open.get() {
                                // A domain or a user is addressed by its own name, in no domain.
                                Some(CreateKind::EntityLabels) if !signals.label_edit.with(|draft| {
                                    draft.chosen_kind.is_some_and(LabelTargetKind::domain_scoped)
                                }) => "Cluster".to_string(),
                                Some(kind) if kind.domain_scoped() => match signals.captured_domain.get() {
                                    Some(domain) => domain.to_string(),
                                    None => "No domain selected".to_string(),
                                },
                                Some(_) | None => "Cluster".to_string(),
                            }}</strong>
                            <Show when=scope_changed fallback=|| ()>
                                <button
                                    class="create-scope-change"
                                    type="button"
                                    disabled=move || signals.progress.get().is_pending()
                                    on:click=move |_| {
                                        signals.change_scope(active_domain.get_untracked());
                                    }
                                >
                                    "Use current domain"
                                </button>
                            </Show>
                        </div>

                        <CreateKindFields signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation read_labels=read_labels known_label_targets=known_label_targets />

                        <IfNotExistsField signals=signals />

                        <CreationLabelsEditor signals=signals />

                        <div class="create-preview-block">
                            <span>"Canonical Plexus preview"</span>
                            <code class="create-preview">{move || {
                                let _revision = signals.revision.get();
                                match signals.submission() {
                                    Ok(submission) => submission.presentation,
                                    Err(_) => String::new(),
                                }
                            }}</code>
                        </div>
                        <Show when=move || signals.validation.get().is_some() fallback=|| ()>
                            <p class="create-validation" role="alert">{move || signals.validation.get().unwrap_or_default()}</p>
                        </Show>
                        <p class="create-status" aria-live="polite">{move || signals.progress.get().label()}</p>
                        <Show when=move || matches!(signals.progress.get(), CreateProgress::Failed(_)) fallback=|| ()>
                            <p class="create-error" role="alert">{move || match signals.progress.get() {
                                CreateProgress::Failed(reason) => reason,
                                _ => String::new(),
                            }}</p>
                        </Show>
                        <footer class="create-actions">
                            <button class="create-cancel" type="button" on:click=move |_| signals.close()>"Close"</button>
                            <button class="create-submit" type="submit" disabled=move || {
                                signals.progress.get().blocks_repeat_submit()
                                    || (changes_pause() && !signals.endpoint_pause.with(|draft| draft.as_ref().is_some_and(EndpointPauseDraft::ready)))
                                    || (edits_labels() && !signals.label_edit.with(|draft| matches!(draft.read(), labels_draft::LabelRead::Read(_))))
                            }>{move || if changes_existing() { "Save" } else { "Create" }}</button>
                        </footer>
                    </form>
                </section>
            </div>
        </Show>
    }
}

/// The fields of the form the dialog has open: each kind's fields render only while it is open.
#[component]
fn CreateKindFields(
    signals: CreateSignals,
    name_input: NodeRef<leptos::html::Input>,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
    read_labels: Callback<LabelTarget>,
    known_label_targets: Signal<Vec<KnownLabelTarget>>,
) -> impl IntoView {
    view! {
        <Show when=move || signals.open.get() == Some(CreateKind::Domain) fallback=|| ()>
            <label class="create-field">
                <span>"Domain name"</span>
                <input
                    node_ref=name_input
                    class="create-name"
                    type="text"
                    autocomplete="off"
                    prop:value=move || signals.domain.get().name
                    disabled=move || signals.progress.get().is_pending()
                    on:input=move |event| {
                        signals.domain.update(|draft| draft.name = event_target_value(&event));
                        signals.edit();
                    }
                />
            </label>
            <ChoiceGroup
                class_name="create-pace-options"
                label="Pace"
                control=ChoiceControl::DomainPace
                signals=signals
                request_tx=request_tx
                session_generation=session_generation
            />
            <Show when=move || signals.domain.get().pace == DomainPaceChoice::Paced fallback=|| ()>
                <div class="create-field-row">
                    <label class="create-field">
                        <span>"Period"</span>
                        <input class="create-period" type="text" prop:value=move || signals.domain.get().period on:input=move |event| {
                            signals.domain.update(|draft| draft.period = event_target_value(&event));
                            signals.edit();
                        } />
                    </label>
                    <label class="create-field">
                        <span>"Skew"</span>
                        <input class="create-skew" type="text" prop:value=move || signals.domain.get().skew on:input=move |event| {
                            signals.domain.update(|draft| draft.skew = event_target_value(&event));
                            signals.edit();
                        } />
                    </label>
                </div>
            </Show>
        </Show>

        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Placement)) fallback=|| ()>
            <PlacementEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>

        <Show when=move || signals.open.get() == Some(CreateKind::User) fallback=|| ()>
            <label class="create-field">
                <span>"User name"</span>
                <input node_ref=name_input class="create-name" type="text" autocomplete="off" prop:value=move || signals.user.get().name disabled=move || signals.progress.get().is_pending() on:input=move |event| {
                    signals.user.update(|draft| draft.name = event_target_value(&event));
                    signals.edit();
                } />
            </label>
            <label class="create-field">
                <span>"Password"</span>
                <input class="create-password" type="password" autocomplete="new-password" prop:value=move || signals.user.get().password disabled=move || signals.progress.get().is_pending() on:input=move |event| {
                    signals.user.update(|draft| draft.password = event_target_value(&event));
                    signals.edit();
                } />
            </label>
        </Show>

        <Show when=move || signals.open.get() == Some(CreateKind::Resource) fallback=|| ()>
            <label class="create-field">
                <span>"Resource name"</span>
                <input node_ref=name_input class="create-name" type="text" autocomplete="off" prop:value=move || signals.resource.get().name disabled=move || signals.progress.get().is_pending() on:input=move |event| {
                    signals.resource.update(|draft| draft.name = event_target_value(&event));
                    signals.edit();
                } />
            </label>
        </Show>

        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Schema)) fallback=|| ()>
            <SchemaEditor signals=signals name_input=name_input />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::WireJsonSchema)) fallback=|| ()>
            <WireSchemaEditor signals=signals name_input=name_input format=WireFormat::Json />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::WireCborSchema)) fallback=|| ()>
            <WireSchemaEditor signals=signals name_input=name_input format=WireFormat::Cbor />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::WireAvroSchema)) fallback=|| ()>
            <WireSchemaEditor signals=signals name_input=name_input format=WireFormat::Avro />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Parametrizer)) fallback=|| ()>
            <ParametrizerEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Relay)) fallback=|| ()>
            <RelayEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Subscription) fallback=|| ()>
            <SubscriptionEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::EndpointPause) fallback=|| ()>
            <EndpointPauseEditor signals=signals />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::EntityLabels) fallback=|| ()>
            <LabelEditEditor signals=signals name_input=name_input read_labels=read_labels known_targets=known_label_targets />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Codec)) fallback=|| ()>
            <CodecEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::SignalingProtocol)) fallback=|| ()>
            <SignalingEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Client)) fallback=|| ()>
            <ClientEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Vhost)) fallback=|| ()>
            <VhostEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Endpoint)) fallback=|| ()>
            <EndpointEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Lookup)) fallback=|| ()>
            <HashMapEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Udf)) fallback=|| ()>
            <UdfEditor signals=signals name_input=name_input />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Ingestor)) fallback=|| ()>
            <IngestorEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Emitter)) fallback=|| ()>
            <EmitterEditor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Junction)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Junction signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Deduplicator)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Deduplicator signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Reorderer)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Reorderer signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::WindowProcessor)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Window signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Correlator)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Correlator signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Reingestor)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Reingestor signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Generator)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Generator signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::Inferencer)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Inferencer signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
        <Show when=move || signals.open.get() == Some(CreateKind::Model(ModelKind::WasmProcessor)) fallback=|| ()>
            <ProcessorEditor family=ProcessorFamily::Wasm signals=signals name_input=name_input request_tx=request_tx session_generation=session_generation />
        </Show>
    }
    .into_any()
}

/// Whether the open form's statement creates its entity only if it does not exist yet.
#[component]
fn IfNotExistsField(signals: CreateSignals) -> impl IntoView {
    view! {
        <Show when=move || signals.open.get().is_some_and(CreateKind::takes_if_not_exists) fallback=|| ()>
            <label class="create-check">
                <input
                    class="create-if-not-exists"
                    type="checkbox"
                    prop:checked=move || match signals.open.get() {
                        Some(CreateKind::Domain) => signals.domain.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Placement)) => signals.placement.get().if_not_exists,
                        Some(CreateKind::User) => signals.user.get().if_not_exists,
                        Some(CreateKind::Resource) => signals.resource.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Schema)) => signals.structured.get().schema.if_not_exists,
                        Some(CreateKind::Model(ModelKind::WireJsonSchema)) => signals.structured.get().wire_json.if_not_exists,
                        Some(CreateKind::Model(ModelKind::WireCborSchema)) => signals.structured.get().wire_cbor.if_not_exists,
                        Some(CreateKind::Model(ModelKind::WireAvroSchema)) => signals.structured.get().wire_avro.if_not_exists,
                        Some(CreateKind::Model(ModelKind::Parametrizer)) => signals.structured.get().parametrizer.if_not_exists,
                        Some(CreateKind::Model(ModelKind::Relay)) => signals.relay.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Codec)) => signals.codec.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::SignalingProtocol)) => signals.signaling.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Client)) => signals.client.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Vhost)) => signals.vhost.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Endpoint)) => signals.endpoint.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Lookup)) => signals.hash_map.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Udf)) => signals.udf.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Ingestor)) => signals.ingestor.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Emitter)) => signals.emitter.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Junction)) => signals.junction.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Deduplicator)) => signals.deduplicator.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Reorderer)) => signals.reorderer.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::WindowProcessor)) => signals.window.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Correlator)) => signals.correlator.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Reingestor)) => signals.reingestor.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Generator)) => signals.generator.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::Inferencer)) => signals.inferencer.get().if_not_exists,
                        Some(CreateKind::Model(ModelKind::WasmProcessor)) => signals.wasm.get().if_not_exists,
                        Some(CreateKind::Subscription | CreateKind::EndpointPause | CreateKind::EntityLabels) | None => false,
                    }
                    disabled=move || signals.progress.get().is_pending()
                    on:change=move |event| {
                        let checked = event_target_checked(&event);
                        match signals.open.get_untracked() {
                            Some(CreateKind::Domain) => signals.domain.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Placement)) => signals.placement.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::User) => signals.user.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Resource) => signals.resource.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Schema)) => signals.structured.update(|draft| draft.schema.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::WireJsonSchema)) => signals.structured.update(|draft| draft.wire_json.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::WireCborSchema)) => signals.structured.update(|draft| draft.wire_cbor.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::WireAvroSchema)) => signals.structured.update(|draft| draft.wire_avro.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Parametrizer)) => signals.structured.update(|draft| draft.parametrizer.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Relay)) => signals.relay.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Codec)) => signals.codec.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::SignalingProtocol)) => signals.signaling.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Client)) => signals.client.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Vhost)) => signals.vhost.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Endpoint)) => signals.endpoint.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Lookup)) => signals.hash_map.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Udf)) => signals.udf.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Ingestor)) => signals.ingestor.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Emitter)) => signals.emitter.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Junction)) => signals.junction.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Deduplicator)) => signals.deduplicator.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Reorderer)) => signals.reorderer.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::WindowProcessor)) => signals.window.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Correlator)) => signals.correlator.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Reingestor)) => signals.reingestor.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Generator)) => signals.generator.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::Inferencer)) => signals.inferencer.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Model(ModelKind::WasmProcessor)) => signals.wasm.update(|draft| draft.if_not_exists = checked),
                            Some(CreateKind::Subscription | CreateKind::EndpointPause | CreateKind::EntityLabels) | None => {}
                        }
                        signals.edit();
                    }
                />
                <span>"If not exists"</span>
            </label>
        </Show>
    }
    .into_any()
}

fn event_target_value(event: &ev::Event) -> String {
    event_target::<web_sys::HtmlInputElement>(event).value()
}

fn event_target_textarea_value(event: &ev::Event) -> String {
    event_target::<web_sys::HtmlTextAreaElement>(event).value()
}

fn event_target_checked(event: &ev::Event) -> bool {
    event_target::<web_sys::HtmlInputElement>(event).checked()
}

/// The submission handler of every test that renders the dialog and ignores what it submits. The
/// dialog is generic over its handler and each closure written in a test is a type of its own, so
/// one named function lets all of those tests render a single instantiation of the dialog's views.
#[cfg(test)]
fn ignore_test_submission(_submission: CreateSubmission, _attempt: u64, _revision: u64) {}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
