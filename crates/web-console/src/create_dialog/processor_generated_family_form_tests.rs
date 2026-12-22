//! Native rendering, typed-choice and submission checks for the generator, inferencer and WASM
//! processor forms.
//!
//! Layer: test harness, outside product layer order.
//! - **Owns.** Focused checks of the rendered generator, inferencer and WASM processor controls,
//!   the typed questions their materialized-relay, binding, state schema and field pickers ask,
//!   the references those pickers insert or select, their canonical submissions, and their
//!   invalidation by a changed domain.
//! - **Depends on.** Processor drafts, typed choices and the create dialog component.
//! - **Must not know.** Browser transport, registry validation or runtime processing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use leptos::prelude::*;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{ChoiceSelection, ChoiceTarget, ChoiceValue};
use nervix_models::{
    DomainName, FieldName, InferencerWorkingMemory, ModelKind, ModelName, NodeRef,
    RequestedResourceVersion, ResourceName, WasmRejectedStatePolicy,
};
use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};

use super::{
    ChoiceControl, CreateDialog, CreateDialogProps, CreateDispatch, CreateKind, CreateSignals,
    ingestor_route_draft::FlushDraft,
    processor_draft::ProcessorDraftError,
    processor_inferencer_draft::{EditedShape, InputSourceKind, StateInitialDraft},
    resource_pin_draft::ResourcePinError,
    select_choice, selected_choice,
};

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, ModelName::parse(name).assured("test name is valid"))
}

fn field(name: &str) -> FieldName {
    FieldName::parse(name).assured("test field is valid")
}

fn resource(name: &str) -> ResourceName {
    ResourceName::parse(name).assured("test resource is valid")
}

fn models() -> DomainName {
    DomainName::parse("models").assured("valid domain")
}

fn render(signals: CreateSignals) -> String {
    let dialog = CreateDialog(
        CreateDialogProps::builder()
            .signals(signals)
            .active_domain(RwSignal::new(Some(models())))
            .connection_state(RwSignal::new(super::super::ConsoleConnectionState::Waiting))
            .session_generation(RwSignal::new(1))
            .request_tx(RwSignal::new(None))
            .submit(super::ignore_test_submission)
            .read_labels(super::ignore_test_label_read())
            .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
            .build(),
    );
    any_spawner::Executor::poll_local();
    dialog.to_html()
}

/// The typed question `control` asks, as the session receives it.
fn question(signals: CreateSignals, control: ChoiceControl) -> (ChoiceTarget, Vec<ChoiceValue>) {
    let query = signals
        .choice_query(control)
        .assured("the control has its prerequisites");
    let dependencies = query
        .dependencies
        .into_iter()
        .map(|dependency: ChoiceSelection| dependency.value)
        .collect();
    (query.target, dependencies)
}

fn missing(signals: CreateSignals, control: ChoiceControl) -> &'static str {
    signals
        .choice_query(control)
        .err()
        .assured("the control lacks a prerequisite")
}

fn assert_renders(rendered: &str, form: &str, present: &[&str], absent: &[&str]) {
    for control in present {
        assert!(rendered.contains(control), "{form}: {control} must render");
    }
    for control in absent {
        assert!(
            !rendered.contains(control),
            "{form}: {control} must not render"
        );
    }
}

#[test]
fn generated_family_forms_render_their_own_sections_and_omit_what_they_do_not_declare() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Generator),
            Some(models()),
            "global-create-button",
        );
        signals
            .generator
            .update(|draft| draft.choose_parametrized());
        let generator = render(signals);
        assert_renders(
            &generator,
            "generator",
            &[
                "create-generator-source",
                "create-processor-parametrization",
                "create-processor-parametrizer",
                "create-generator-relay",
                "create-generator-each",
                "create-processor-route-relay",
                "create-processor-output-fields",
                "create-generator-state-fields",
                "create-processor-branch-key-fields",
                "create-processor-flush",
                "create-error-arm-add",
            ],
            &[
                "create-processor-input-list",
                "create-processor-mode",
                "create-processor-filter",
                "create-processor-state-list",
                "create-processor-inherit",
                "create-processor-invocations",
                "create-processor-binding",
                "create-wasm-guest-fields",
            ],
        );

        signals.open(
            CreateKind::Model(ModelKind::Inferencer),
            Some(models()),
            "global-create-button",
        );
        signals
            .inferencer
            .update(|draft| draft.choose_unparametrized());
        let stateless = render(signals);
        assert_renders(
            &stateless,
            "stateless inferencer",
            &[
                "create-processor-input-list",
                "create-processor-mode",
                "create-processor-filter",
                "create-processor-binding",
                "create-processor-resource",
                "create-processor-resource-version",
                "create-processor-file",
                "create-inferencer-memory",
                "create-inferencer-working-memory",
                "data-memory=\"released\"",
                "data-memory=\"retained\"",
                "WORKING MEMORY has no default",
                "create-inferencer-tensors",
                "create-inferencer-execution-mode",
                "create-inferencer-input-name",
                "create-inferencer-input-source",
                "data-source=\"expression\"",
                "data-source=\"state\"",
                "create-inferencer-input-shape",
                "create-tensor-dimension-size",
                "create-tensor-add-dimension",
                "create-inferencer-input-expression",
                "create-inferencer-input-fields",
                "create-inferencer-state",
                "create-inferencer-add-state",
                "create-inferencer-output-name",
                "create-inferencer-output-shape",
                "create-processor-state-list",
                "create-processor-flush",
                "create-inferencer-generated",
            ],
            &[
                "create-processor-inherit",
                "create-processor-invocations",
                "create-generator-relay",
                "create-wasm-max-fuel",
                "create-processor-branch-key-fields",
                "create-inferencer-remove-state",
                "create-inferencer-state-schema",
                "create-inferencer-state-fields",
                "create-inferencer-input-state-field",
            ],
        );

        // Carried state offers its schema, the schema's fields and, for the field being edited,
        // its INITIALIZE value, SAVE output and tensor.
        signals.inferencer.update(|draft| {
            if let Some(inferencer) = draft.inferencer_mut() {
                inferencer.carry_state();
                inferencer.select_state_schema(&node(ModelKind::Schema, "running_state"));
                inferencer.select_state_field(field("total"));
                if let Some(listed) = inferencer.active_state_field_mut() {
                    listed.initial = StateInitialDraft::Constant(String::new());
                }
            }
        });
        let stateful = render(signals);
        assert_renders(
            &stateful,
            "stateful inferencer",
            &[
                "create-inferencer-remove-state",
                "create-inferencer-state-schema",
                "create-inferencer-state-fields",
                "create-inferencer-state-field-list",
                "data-state-field=\"total\"",
                "create-inferencer-state-initialize",
                "data-initialize=\"zeros\"",
                "data-initialize=\"constant\"",
                "create-inferencer-state-constant",
                "create-inferencer-state-save",
                "create-inferencer-state-shape",
                "create-inferencer-state-type",
                "create-inferencer-input-expression",
            ],
            &[
                "create-inferencer-add-state",
                "create-inferencer-input-state-field",
            ],
        );

        // A mapping that reads a state field offers the state schema's fields instead of the live
        // input's, and declares no shape of its own.
        signals.inferencer.update(|draft| {
            if let Some(inferencer) = draft.inferencer_mut() {
                inferencer.read_active_input_from(InputSourceKind::State);
            }
        });
        let reading_state = render(signals);
        assert_renders(
            &reading_state,
            "inferencer reading a state field",
            &[
                "create-inferencer-input-state-field",
                "create-inferencer-input-state-tensor",
            ],
            &[
                "create-inferencer-input-expression",
                "create-inferencer-input-fields",
                "create-inferencer-input-shape",
            ],
        );

        signals.open(
            CreateKind::Model(ModelKind::WasmProcessor),
            Some(models()),
            "global-create-button",
        );
        signals.wasm.update(|draft| draft.choose_parametrized());
        let wasm = render(signals);
        assert_renders(
            &wasm,
            "WASM processor",
            &[
                "create-processor-input-list",
                "create-processor-mode",
                "create-processor-filter",
                "create-processor-binding",
                "create-wasm-limits",
                "create-wasm-max-fuel",
                "create-wasm-max-memory",
                "create-processor-state-list",
                "create-wasm-guest-fields",
                "create-processor-branch-key-fields",
                "create-wasm-policies",
                "create-wasm-rejected-state",
                "create-wasm-rejected-state-consequence",
                "create-error-arms-list",
                "keeps the snapshot",
            ],
            &[
                "create-processor-flush",
                "create-processor-inherit",
                "create-processor-invocations",
                "create-inferencer-tensors",
                "create-inferencer-working-memory",
                "create-generator-relay",
            ],
        );
    });
}

#[test]
fn a_generator_asks_for_materialized_relays_on_exactly_its_branch_and_routes_by_that_relay() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Generator),
            Some(models()),
            "global-create-button",
        );
        assert_eq!(
            missing(signals, ChoiceControl::GeneratorRelay),
            "Choose the generator’s parametrization before its materialized relay"
        );
        signals
            .generator
            .update(|draft| draft.choose_unparametrized());
        assert_eq!(
            question(signals, ChoiceControl::GeneratorRelay),
            (
                ChoiceTarget::GeneratorMaterializedRelay,
                vec![ChoiceValue::Domain(models())]
            )
        );
        signals
            .generator
            .update(|draft| draft.choose_parametrized());
        assert_eq!(
            missing(signals, ChoiceControl::GeneratorRelay),
            "Choose the generator’s parametrizer before its materialized relay"
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorParametrizer,
            ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant")),
        );
        assert_eq!(
            question(signals, ChoiceControl::GeneratorRelay),
            (
                ChoiceTarget::GeneratorMaterializedRelay,
                vec![
                    ChoiceValue::Domain(models()),
                    ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant")),
                ]
            )
        );
        // The routes keep the materialized relay's parametrization, so they wait for that relay.
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorRouteRelay),
            "Choose the materialized relay before its output relay"
        );
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorInputRelay),
            "A generator reads the materialized state of one relay, not inputs"
        );
        let notifications = ChoiceValue::Model(node(ModelKind::Relay, "notifications"));
        select_choice(
            signals,
            ChoiceControl::GeneratorRelay,
            notifications.clone(),
        );
        assert!(selected_choice(
            signals,
            ChoiceControl::GeneratorRelay,
            &notifications
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::GeneratorRelay,
            &ChoiceValue::Model(node(ModelKind::Relay, "other"))
        ));
        assert_eq!(
            question(signals, ChoiceControl::ProcessorRouteRelay),
            (
                ChoiceTarget::ProcessorInputParametrizationRelay,
                vec![ChoiceValue::Domain(models()), notifications.clone()]
            )
        );
        assert_eq!(
            question(signals, ChoiceControl::ProcessorErrorRelay),
            (
                ChoiceTarget::ProcessorInputParametrizationRelay,
                vec![ChoiceValue::Domain(models()), notifications.clone()]
            )
        );

        // A route's state and branch-key pickers insert into its last output assignment.
        assert_eq!(
            missing(signals, ChoiceControl::GeneratorStateField),
            "Add an output assignment before a field to assign"
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorRouteRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "generated")),
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorOutputField,
            ChoiceValue::Field(field("tenant")),
        );
        assert_eq!(
            question(signals, ChoiceControl::ProcessorBranchKeyField),
            (
                ChoiceTarget::BranchField,
                vec![
                    ChoiceValue::Domain(models()),
                    ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant")),
                ]
            )
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorBranchKeyField,
            ChoiceValue::Field(field("tenant")),
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorOutputField,
            ChoiceValue::Field(field("total")),
        );
        assert_eq!(
            question(signals, ChoiceControl::GeneratorStateField),
            (
                ChoiceTarget::RelayField,
                vec![ChoiceValue::Domain(models()), notifications]
            )
        );
        select_choice(
            signals,
            ChoiceControl::GeneratorStateField,
            ChoiceValue::Field(field("amount")),
        );
        let draft = signals.generator.get_untracked();
        let route = draft.active_route().assured("the route exists");
        assert_eq!(route.assignments[0].expression, "branch.tenant");
        assert_eq!(
            route.assignments[1].expression,
            "relay_state.notifications.amount"
        );
        assert!(
            !signals
                .processor_open_controls()
                .contains(&ChoiceControl::ProcessorInputRelay)
        );

        // Another materialized relay requires the routes it offered again.
        select_choice(
            signals,
            ChoiceControl::GeneratorRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "other_state")),
        );
        let draft = signals.generator.get_untracked();
        assert!(
            draft
                .active_route()
                .assured("the route exists")
                .current_relay()
                .is_none()
        );
    });
}

#[test]
fn inferencer_and_wasm_pickers_ask_for_their_binding_and_the_fields_their_routes_may_read() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Inferencer),
            Some(models()),
            "global-create-button",
        );
        assert_eq!(
            question(signals, ChoiceControl::ProcessorResource),
            (ChoiceTarget::Resource, vec![ChoiceValue::Domain(models())])
        );
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorResourceVersion),
            "Select a resource to list its completed versions"
        );
        let bundle = ChoiceValue::Resource(resource("scoring"));
        select_choice(signals, ChoiceControl::ProcessorResource, bundle.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::ProcessorResource,
            &bundle
        ));
        assert_eq!(
            question(signals, ChoiceControl::ProcessorResourceVersion),
            (
                ChoiceTarget::CompletedResourceVersion,
                vec![ChoiceValue::Domain(models()), bundle.clone()]
            )
        );
        let latest = ChoiceValue::ResourceVersion(RequestedResourceVersion::Latest);
        select_choice(
            signals,
            ChoiceControl::ProcessorResourceVersion,
            latest.clone(),
        );
        assert!(selected_choice(
            signals,
            ChoiceControl::ProcessorResourceVersion,
            &latest
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::ProcessorResourceVersion,
            &ChoiceValue::ResourceVersion(RequestedResourceVersion::Number(1))
        ));

        assert_eq!(
            missing(signals, ChoiceControl::InferencerInputField),
            "Choose an input relay before its fields"
        );
        // Its input relays are offered by the node-wide parametrization, which comes first.
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorInputRelay),
            "Choose the inferencer’s parametrization before its input relays"
        );
        signals
            .inferencer
            .update(|draft| draft.choose_parametrized());
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorInputRelay),
            "Choose the inferencer’s parametrizer before its input relays"
        );
        signals
            .inferencer
            .update(|draft| draft.choose_unparametrized());
        select_choice(
            signals,
            ChoiceControl::ProcessorInputRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "features")),
        );
        assert_eq!(
            question(signals, ChoiceControl::InferencerInputField),
            (
                ChoiceTarget::RelayField,
                vec![
                    ChoiceValue::Domain(models()),
                    ChoiceValue::Model(node(ModelKind::Relay, "features")),
                ]
            )
        );
        select_choice(
            signals,
            ChoiceControl::InferencerInputField,
            ChoiceValue::Field(field("vector")),
        );
        // An unparametrized inferencer has no branch key to read.
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorBranchKeyField),
            "Choose the parametrizer before its key fields"
        );
        signals.inferencer.update(|draft| {
            if let Some(route) = draft.active_route_mut() {
                route.add_assignment(field("score"));
            }
        });
        signals
            .inferencer
            .update(|draft| draft.insert_generated_reference(field("score")));
        let draft = signals.inferencer.get_untracked();
        assert_eq!(
            draft
                .inferencer()
                .assured("an inferencer draft holds its model")
                .inputs
                .active()
                .assured("one input exists")
                .expression(),
            Some("input.vector")
        );
        assert_eq!(
            draft.active_route().assured("the route exists").assignments[0].expression,
            "score"
        );

        // Carried state names an internal schema of the domain and lists the fields of it.
        assert_eq!(
            missing(signals, ChoiceControl::InferencerStateSchema),
            "Carry state before choosing its schema"
        );
        signals.inferencer.update(|draft| {
            if let Some(inferencer) = draft.inferencer_mut() {
                inferencer.carry_state();
            }
        });
        assert_eq!(
            question(signals, ChoiceControl::InferencerStateSchema),
            (ChoiceTarget::Schema, vec![ChoiceValue::Domain(models())])
        );
        assert_eq!(
            missing(signals, ChoiceControl::InferencerStateField),
            "Choose the state schema before its fields"
        );
        let running_state = ChoiceValue::Model(node(ModelKind::Schema, "running_state"));
        select_choice(
            signals,
            ChoiceControl::InferencerStateSchema,
            running_state.clone(),
        );
        assert!(selected_choice(
            signals,
            ChoiceControl::InferencerStateSchema,
            &running_state
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::InferencerStateSchema,
            &ChoiceValue::Model(node(ModelKind::Schema, "other_state"))
        ));
        assert_eq!(
            question(signals, ChoiceControl::InferencerStateField),
            (
                ChoiceTarget::SchemaField,
                vec![ChoiceValue::Domain(models()), running_state.clone()]
            )
        );
        let total = ChoiceValue::Field(field("total"));
        assert!(!selected_choice(
            signals,
            ChoiceControl::InferencerStateField,
            &total
        ));
        select_choice(signals, ChoiceControl::InferencerStateField, total.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::InferencerStateField,
            &total
        ));
        let controls = signals.processor_open_controls();
        assert!(controls.contains(&ChoiceControl::InferencerStateSchema));
        assert!(controls.contains(&ChoiceControl::InferencerStateField));
        assert!(controls.contains(&ChoiceControl::InferencerInputField));
        assert!(!controls.contains(&ChoiceControl::InferencerInputStateField));

        // A second mapping reads a field of that schema whole instead of the live input.
        signals.inferencer.update(|draft| {
            if let Some(inferencer) = draft.inferencer_mut() {
                inferencer.inputs.add();
            }
        });
        assert_eq!(
            missing(signals, ChoiceControl::InferencerInputStateField),
            "Make the INPUTS tensor read a state field before choosing it"
        );
        signals.inferencer.update(|draft| {
            if let Some(inferencer) = draft.inferencer_mut() {
                inferencer.read_active_input_from(InputSourceKind::State);
            }
        });
        assert_eq!(
            missing(signals, ChoiceControl::InferencerInputField),
            "This INPUTS tensor reads a state field, not the live input"
        );
        assert_eq!(
            question(signals, ChoiceControl::InferencerInputStateField),
            (
                ChoiceTarget::SchemaField,
                vec![ChoiceValue::Domain(models()), running_state]
            )
        );
        let controls = signals.processor_open_controls();
        assert!(controls.contains(&ChoiceControl::InferencerInputStateField));
        assert!(!controls.contains(&ChoiceControl::InferencerInputField));
        assert!(!selected_choice(
            signals,
            ChoiceControl::InferencerInputStateField,
            &total
        ));
        select_choice(
            signals,
            ChoiceControl::InferencerInputStateField,
            total.clone(),
        );
        assert!(selected_choice(
            signals,
            ChoiceControl::InferencerInputStateField,
            &total
        ));
        let draft = signals.inferencer.get_untracked();
        let inferencer = draft
            .inferencer()
            .assured("an inferencer draft holds its model");
        assert_eq!(
            inferencer
                .inputs
                .active()
                .and_then(|mapping| mapping.state_field())
                .map(|bound| bound.name().as_str()),
            Some("total")
        );
        // The first mapping keeps its expression.
        assert_eq!(
            inferencer.inputs.items[0].expression(),
            Some("input.vector")
        );

        signals.open(
            CreateKind::Model(ModelKind::WasmProcessor),
            Some(models()),
            "global-create-button",
        );
        assert_eq!(
            missing(signals, ChoiceControl::WasmGuestField),
            "Choose the output relay before the guest fields aligned to it"
        );
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorInputRelay),
            "Choose the WASM processor’s parametrization before its input relays"
        );
        signals.wasm.update(|draft| draft.choose_parametrized());
        assert_eq!(
            missing(signals, ChoiceControl::ProcessorInputRelay),
            "Choose the WASM processor’s parametrizer before its input relays"
        );
        signals.wasm.update(|draft| draft.choose_unparametrized());
        select_choice(
            signals,
            ChoiceControl::ProcessorInputRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "events")),
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorRouteRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "tagged")),
        );
        assert_eq!(
            missing(signals, ChoiceControl::WasmGuestField),
            "Add an output assignment before a field to assign"
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorOutputField,
            ChoiceValue::Field(field("bucket")),
        );
        assert_eq!(
            question(signals, ChoiceControl::WasmGuestField),
            (
                ChoiceTarget::RelayField,
                vec![
                    ChoiceValue::Domain(models()),
                    ChoiceValue::Model(node(ModelKind::Relay, "tagged")),
                ]
            )
        );
        select_choice(
            signals,
            ChoiceControl::WasmGuestField,
            ChoiceValue::Field(field("bucket")),
        );
        let draft = signals.wasm.get_untracked();
        assert_eq!(
            draft.active_route().assured("the route exists").assignments[0].expression,
            "bucket"
        );
        // Each form keeps its own binding.
        assert!(!selected_choice(
            signals,
            ChoiceControl::ProcessorResource,
            &bundle
        ));
    });
}

fn submitted_statement(signals: CreateSignals) -> String {
    let submission = signals.submission().assured("the draft is complete");
    let CreateDispatch::Command(command) = &submission.dispatch else {
        panic!("a processor form dispatches a command");
    };
    assert_eq!(command.domain, Some(models()));
    let parsed =
        parse_client_statement(&command.query).assured("the submitted statement is executable");
    assert!(matches!(parsed, ClientStatement::Server(_)));
    submission.presentation
}

#[test]
fn generated_family_submissions_render_their_canonical_statements() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(CreateKind::Model(ModelKind::Generator), Some(models()), "global-create-button");
        signals.generator.update(|draft| {
            draft.name = "synth".into();
            draft.choose_unparametrized();
            draft.select_generator_relay(&node(ModelKind::Relay, "notifications"));
            if let Some(generator) = draft.generator_mut() {
                generator.each = "250ms".into();
            }
            if let Some(route) = draft.active_route_mut() {
                route.select_relay(&node(ModelKind::Relay, "generated"));
                route.add_assignment(field("total"));
                route.assignments[0].expression = "relay_state.notifications.amount".into();
                route.flush = FlushDraft::Immediate;
            }
        });
        let generator = submitted_statement(signals);
        assert!(
            generator.contains(
                "CREATE GENERATOR synth\n  USING MATERIALIZED STATE notifications\n  EACH 250ms\n  UNPARAMETRIZED"
            ),
            "{generator}"
        );

        signals.open(CreateKind::Model(ModelKind::Inferencer), Some(models()), "global-create-button");
        signals.inferencer.update(|draft| {
            draft.name = "running_total".into();
            draft.choose_unparametrized();
            draft.select_input(&node(ModelKind::Relay, "features"));
            if let Some(inferencer) = draft.inferencer_mut() {
                inferencer.binding.pin.select_resource(resource("scoring"));
                inferencer
                    .binding
                    .pin
                    .select_version(RequestedResourceVersion::Latest);
                inferencer.binding.file = "models/running_sum.onnx".into();
                inferencer.working_memory = Some(InferencerWorkingMemory::Retained);
                if let Some(mapping) = inferencer.inputs.active_mut() {
                    mapping.tensor = "features".into();
                    mapping.set_expression("input.vector".into());
                }
                if let Some(shape) = inferencer.edited_shape_mut(EditedShape::Input) {
                    shape.set_size(0, "2".into());
                }
                inferencer.carry_state();
                inferencer.select_state_schema(&node(ModelKind::Schema, "running_state"));
                inferencer.select_state_field(field("total"));
                if let Some(listed) = inferencer.active_state_field_mut() {
                    listed.shape.set_size(0, "2".into());
                    listed.initial = StateInitialDraft::Zeros;
                    listed.save = "state_out".into();
                }
                inferencer.inputs.add();
                if let Some(mapping) = inferencer.inputs.active_mut() {
                    mapping.tensor = "state_in".into();
                }
                inferencer.read_active_input_from(InputSourceKind::State);
                inferencer.bind_active_input(field("total"));
                if let Some(shape) = inferencer.edited_shape_mut(EditedShape::Output) {
                    shape.set_size(0, "1".into());
                }
                if let Some(declaration) = inferencer.outputs.active_mut() {
                    declaration.tensor = "score".into();
                }
            }
            if let Some(route) = draft.active_route_mut() {
                route.select_relay(&node(ModelKind::Relay, "scores"));
                route.add_assignment(field("score"));
                route.assignments[0].expression = "score".into();
                route.flush = FlushDraft::Immediate;
            }
        });
        let inferencer = submitted_statement(signals);
        for clause in [
            "USING RESOURCE scoring VERSION LATEST",
            "FILE 'models/running_sum.onnx'",
            "WORKING MEMORY RETAINED",
            // The state field's binding and its SAVE output declare the one tensor the carried
            // state gives the field, each entry on its own line.
            "  INPUTS {\n    'features' DENSE TENSOR<F32>[2] = input.vector,\n    'state_in' \
             DENSE TENSOR<F32>[2] = state.total\n  }\n  STATE SCHEMA running_state\n    \
             INITIALIZE {\n      total = ZEROS\n    }\n    SAVE {\n      total = 'state_out' \
             DENSE TENSOR<F32>[2]\n    }\n  OUTPUT SCHEMA {\n    'score' DENSE TENSOR<F32>[1]\n  }",
        ] {
            assert!(inferencer.contains(clause), "{clause}: {inferencer}");
        }
        // The working memory is stated right after the FILE, before the model's tensors.
        assert!(
            inferencer.contains("FILE 'models/running_sum.onnx'\n  WORKING MEMORY RETAINED\n  INPUTS"),
            "{inferencer}"
        );

        signals.open(
            CreateKind::Model(ModelKind::WasmProcessor),
            Some(models()),
            "global-create-button",
        );
        signals.wasm.update(|draft| {
            draft.name = "normalize".into();
            draft.choose_unparametrized();
            draft.select_input(&node(ModelKind::Relay, "events"));
            if let Some(wasm) = draft.wasm_mut() {
                wasm.binding.pin.select_resource(resource("guests"));
                wasm.binding
                    .pin
                    .select_version(RequestedResourceVersion::Number(2));
                wasm.binding.file = "processors/filter_even.wasm".into();
                wasm.max_fuel = "1000000000".into();
                wasm.max_memory = "64MiB".into();
                wasm.max_table_elements = "4096".into();
                wasm.rejected_state = WasmRejectedStatePolicy::Reset;
            }
            if let Some(route) = draft.active_route_mut() {
                route.select_relay(&node(ModelKind::Relay, "tagged"));
                route.add_assignment(field("value"));
                route.assignments[0].expression = "value".into();
            }
        });
        let wasm = submitted_statement(signals);
        for clause in [
            "USING RESOURCE guests VERSION 2",
            "FILE 'processors/filter_even.wasm'",
            "MAX FUEL 1000000000",
            "MAX MEMORY 64MiB",
            "MAX TABLE ELEMENTS 4096",
            "ON REJECTED STATE RESET",
            "",
        ] {
            assert!(wasm.contains(clause), "{clause}: {wasm}");
        }
        assert!(!wasm.contains("FLUSH"), "{wasm}");
    });
}

fn refusal(signals: CreateSignals, kind: CreateKind) -> ProcessorDraftError {
    let family = kind
        .processor_family()
        .assured("the kind has a processor form");
    signals
        .processor(family)
        .get_untracked()
        .build()
        .err()
        .assured("the draft is incomplete")
        .current_context()
        .clone()
}

#[test]
fn a_changed_domain_requires_the_materialized_relay_and_the_binding_again() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Generator),
            Some(models()),
            "global-create-button",
        );
        signals.generator.update(|draft| {
            draft.name = "synth".into();
            draft.choose_unparametrized();
            draft.select_generator_relay(&node(ModelKind::Relay, "notifications"));
        });
        signals.change_scope(Some(DomainName::parse("other").assured("valid domain")));
        assert_eq!(
            refusal(signals, CreateKind::Model(ModelKind::Generator)),
            ProcessorDraftError::GeneratorRelayChanged
        );

        signals.open(
            CreateKind::Model(ModelKind::Inferencer),
            Some(models()),
            "global-create-button",
        );
        signals.inferencer.update(|draft| {
            draft.name = "score".into();
            draft.choose_unparametrized();
            draft.select_input(&node(ModelKind::Relay, "features"));
            if let Some(binding) = draft.binding_mut() {
                binding.pin.select_resource(resource("scoring"));
                binding
                    .pin
                    .select_version(RequestedResourceVersion::Number(1));
                binding.file = "models/simple_score.onnx".into();
            }
        });
        signals.inferencer.update(|draft| {
            if let Some(inferencer) = draft.inferencer_mut() {
                inferencer.carry_state();
                inferencer.select_state_schema(&node(ModelKind::Schema, "running_state"));
                inferencer.select_state_field(field("total"));
                inferencer.read_active_input_from(InputSourceKind::State);
                inferencer.bind_active_input(field("total"));
            }
        });
        signals.change_scope(Some(DomainName::parse("other").assured("valid domain")));
        signals.inferencer.update(|draft| {
            draft.select_input(&node(ModelKind::Relay, "features"));
        });
        assert_eq!(
            refusal(signals, CreateKind::Model(ModelKind::Inferencer)),
            ProcessorDraftError::Binding(ResourcePinError::ResourceChanged)
        );
        let draft = signals.inferencer.get_untracked();
        assert_eq!(
            draft
                .binding()
                .assured("an inferencer binds a resource")
                .file,
            "models/simple_score.onnx"
        );
        // The state schema, the field the state lists and the field the mapping reads were all
        // chosen in the domain the draft left, so each stays visible but must be chosen again.
        let inferencer = draft
            .inferencer()
            .assured("an inferencer draft holds its model");
        let state = inferencer.state.as_ref().assured("the draft carries state");
        assert_eq!(state.current_schema(), None);
        assert!(state.fields.contains_key(&field("total")));
        assert!(!state.lists_current(&field("total")));
        assert!(!inferencer.active_input_reads(&field("total")));
    });
}
