//! Native rendering and typed-choice checks for the visual create forms.
//!
//! Layer: edges.
//!
//! - **Owns.** Focused checks of the rendered current visual create controls.
//! - **Depends on.** Browser drafts, typed choices, and the dialog component.
//! - **Must not know.** Browser transport or runtime codec and handshake execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{ChoiceTarget, ChoiceValue};
use nervix_models::{
    DomainName, FieldName, HttpIngestorEntity, KafkaIngestorEntity, ModelKind, ModelName,
    MqttIngestorEntity, NatsIngestorEntity, NodeRef, ParseAsType, PrometheusIngestorEntity,
    PulsarIngestorEntity, RabbitMqIngestorEntity, RedisIngestorEntity, RequestedResourceVersion,
    ResourceName, SqsIngestorEntity, SyslogIngestorEntity, WebsocketsIngestorEntity,
    ZeroMqIngestorEntity,
};

use super::{
    ChoiceControl, CreateDialog, CreateDialogProps, CreateDispatch, CreateKind, CreateSignals,
    ProcessorFamily,
    client_draft::{ClientConfigDraft, ClientTransport},
    codec_draft::{CodecFormatDraft, CodecFormatKind},
    open_form_controls,
    resource_binding_draft::ConfigEntryDraft,
    schema_draft::CollectionLayer,
    select_choice, selected_choice,
    signaling_draft::{SignalingFormatDraft, SignalingFormatKind, SignalingStepDraft},
    udf_draft::UdfArgumentDraft,
};

#[test]
fn hash_map_and_roto_udf_forms_render_current_model_controls() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        let active_domain = RwSignal::new(Some(domain.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(active_domain)
                    .connection_state(connection_state)
                    .session_generation(generation)
                    .request_tx(request_tx)
                    .submit(super::ignore_test_submission)
                    .read_labels(super::ignore_test_label_read())
                    .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                    .build(),
            );
            any_spawner::Executor::poll_local();
            dialog.to_html()
        };

        signals.open(
            CreateKind::Model(ModelKind::Lookup),
            Some(domain.clone()),
            "global-create-button",
        );
        signals.hash_map.update(|draft| {
            draft.name = "by_id".to_string();
            draft.path = "lookup.jsonl".to_string();
            draft
                .pin
                .select_resource(ResourceName::parse("bundle").assured("valid resource"));
            draft.pin.select_version(RequestedResourceVersion::Latest);
            draft.select_codec(&node(ModelKind::Codec, "entry_codec"));
            draft.select_key(FieldName::parse("id").assured("valid field"));
        });
        let lookup = render();
        for control in [
            "create-hash-resource",
            "create-hash-version",
            "create-hash-codec",
            "create-hash-key",
            "create-hash-path",
        ] {
            assert!(lookup.contains(control), "{control} must render");
        }
        assert!(lookup.contains("KEY id"));
        assert!(lookup.contains("VERSION LATEST"));
        assert!(lookup.contains("Selected key: id"));
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Lookup)).len(),
            4
        );

        signals.open(
            CreateKind::Model(ModelKind::Udf),
            Some(domain),
            "global-create-button",
        );
        signals.udf.update(|draft| {
            draft.name = "reflect".to_string();
            let mut argument = UdfArgumentDraft {
                name: "value".to_string(),
                ..UdfArgumentDraft::default()
            };
            argument.ty.scalar = Some(ParseAsType::I64);
            draft.arguments.push(argument);
            draft.returns.scalar = Some(ParseAsType::I64);
            draft.code = "fn reflect(value: I64Column) -> I64Column { value }".to_string();
        });
        let udf = render();
        for control in [
            "create-udf-language",
            "create-udf-add-argument",
            "create-udf-argument-name",
            "create-udf-argument-type",
            "create-udf-return-type",
            "create-udf-volatile",
            "create-udf-code",
        ] {
            assert!(udf.contains(control), "{control} must render");
        }
        assert!(udf.contains("ARGS (value I64)"));
        assert!(udf.contains("RETURNS I64"));
        assert!(udf.contains("fn reflect(value: I64Column)"));
        assert!(open_form_controls(signals, CreateKind::Model(ModelKind::Udf)).is_empty());

        signals.udf.update(|draft| {
            draft.arguments[0].ty.layers.push(CollectionLayer::Vector);
            draft.returns.layers.push(CollectionLayer::Array {
                length: "4".to_string(),
            });
        });
        let collections = render();
        assert!(collections.contains("Vector"));
        assert!(collections.contains("Fixed array"));
        assert!(collections.contains("create-udf-array-length"));
        assert!(collections.contains("RETURNS ARRAY&lt;I64, 4&gt;"));
    });
}

#[test]
fn junction_and_reingestor_render_ordered_route_and_state_controls() {
    use super::{
        ingestor_route_draft::{AssignmentDraft, FlushDraft, InheritDraft, InheritedFieldDraft},
        processor_draft::StatePolicyDraft,
    };

    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(RwSignal::new(Some(domain.clone())))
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
        };

        signals.open(
            CreateKind::Model(ModelKind::Junction),
            Some(domain.clone()),
            "global-create-button",
        );
        signals.junction.update(|draft| {
            draft.choose_unparametrized();
            draft.select_input(&node(ModelKind::Relay, "incoming"));
            draft.from.add();
            draft.add_state();
            draft.active_state_mut().assured("state exists").policy =
                StatePolicyDraft::Default(Vec::new());
            let route = draft.active_route_mut().assured("route exists");
            route.inherit = InheritDraft::Fields(Vec::new());
            route.flush = FlushDraft::Each {
                interval: "25ms".into(),
                max_batch_size: "1MiB".into(),
            };
            route.error_arms.start_send();
            route.invocations.push(Default::default());
        });
        let junction = render();
        for control in [
            "create-processor-parametrization",
            "create-processor-input-list",
            "create-processor-state-policy",
            "create-processor-state-default",
            "create-processor-route-list",
            "create-processor-inherit",
            "create-processor-invocations",
            "create-processor-flush-interval",
            "create-error-arm-class",
            "create-error-relay",
        ] {
            assert!(junction.contains(control), "{control} must render");
        }

        signals.junction.update(|draft| {
            draft.active_state_mut().assured("state exists").policy =
                StatePolicyDraft::Default(vec![AssignmentDraft::selected(
                    FieldName::parse("message").assured("valid field"),
                )]);
            let route = draft.active_route_mut().assured("route exists");
            route.inherit = InheritDraft::Fields(vec![InheritedFieldDraft {
                field: super::SelectedReference::chosen(
                    FieldName::parse("message").assured("valid field"),
                ),
                leak_sensitive: true,
            }]);
            route.add_assignment(FieldName::parse("result").assured("valid field"));
            route.assignments[0].expression = "input.message".into();
            route.invocations[0].function = "lower".into();
            route.invocations[0].arguments = vec!["input.message".into()];
            route
                .error_arms
                .add_assignment(FieldName::parse("reason").assured("valid field"));
        });
        let ordered_rows = render();
        for control in [
            "create-processor-inherited-field",
            "create-processor-assignment-row",
            "create-processor-invocation-argument-row",
            "create-processor-state-assignment-expression",
            "create-error-assignment-expression",
        ] {
            assert!(ordered_rows.contains(control), "{control} must render");
        }
        assert!(ordered_rows.contains("LEAK SENSITIVE"));

        signals.open(
            CreateKind::Model(ModelKind::Reingestor),
            Some(domain.clone()),
            "global-create-button",
        );
        signals.reingestor.update(|draft| {
            draft.select_input(&node(ModelKind::Relay, "incoming"));
            draft.routes[0].parametrization.choose_parametrized();
            draft.routes[0]
                .parametrization
                .select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
            draft.add_route();
            draft.routes[1].parametrization.choose_unparametrized();
            draft.active_route = 0;
        });
        let reingestor = render();
        for control in [
            "create-processor-route-parametrization",
            "create-processor-route-parametrizer",
            "create-processor-branch-fields",
            "create-processor-key-assignments",
            "create-processor-route-list",
        ] {
            assert!(reingestor.contains(control), "{control} must render");
        }
    });
}

#[test]
fn processor_choices_follow_branch_schema_and_incoming_state_context() {
    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Junction),
            Some(domain.clone()),
            "global-create-button",
        );
        assert_eq!(
            signals
                .choice_query(ChoiceControl::ProcessorInputRelay)
                .err(),
            Some("Choose the junction’s parametrization before its input relays")
        );
        signals.junction.update(|draft| draft.choose_parametrized());
        select_choice(
            signals,
            ChoiceControl::ProcessorParametrizer,
            ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant")),
        );
        let input = signals
            .choice_query(ChoiceControl::ProcessorInputRelay)
            .assured("branch selected");
        assert_eq!(input.target, ChoiceTarget::IngestParametrizedRelay);
        assert_eq!(
            input.dependencies[1].value,
            ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant"))
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorInputRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "orders")),
        );
        signals.junction.update(|draft| draft.from.add());
        let another = signals
            .choice_query(ChoiceControl::ProcessorInputRelay)
            .assured("first input selected");
        assert_eq!(another.target, ChoiceTarget::ProcessorCompatibleInputRelay);
        assert_eq!(
            another.dependencies[1].value,
            ChoiceValue::Model(node(ModelKind::Relay, "orders"))
        );
        signals.junction.update(|draft| draft.add_state());
        let state = signals
            .choice_query(ChoiceControl::ProcessorStateRelay)
            .assured("incoming branch selected");
        assert_eq!(state.target, ChoiceTarget::ProcessorMaterializedRelay);
        assert_eq!(
            state.dependencies[1].value,
            ChoiceValue::Model(node(ModelKind::Relay, "orders"))
        );
        let output = signals
            .choice_query(ChoiceControl::ProcessorRouteRelay)
            .assured("incoming branch selected");
        assert_eq!(
            output.target,
            ChoiceTarget::ProcessorInputParametrizationRelay
        );

        signals.open(
            CreateKind::Model(ModelKind::Reingestor),
            Some(domain),
            "global-create-button",
        );
        assert_eq!(
            signals
                .choice_query(ChoiceControl::ProcessorInputRelay)
                .assured("domain selected")
                .target,
            ChoiceTarget::Relay
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorInputRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "orders")),
        );
        signals
            .reingestor
            .update(|draft| draft.routes[0].parametrization.choose_parametrized());
        let destination = ChoiceValue::Model(node(ModelKind::Parametrizer, "by_destination"));
        select_choice(
            signals,
            ChoiceControl::ProcessorRouteParametrizer,
            destination.clone(),
        );
        let output = signals
            .choice_query(ChoiceControl::ProcessorRouteRelay)
            .assured("named route selected");
        assert_eq!(output.target, ChoiceTarget::IngestParametrizedRelay);
        assert_eq!(output.dependencies[1].value, destination);
        signals
            .reingestor
            .update(|draft| draft.routes[0].parametrization.choose_unparametrized());
        assert_eq!(
            signals
                .choice_query(ChoiceControl::ProcessorRouteRelay)
                .assured("unparametrized route")
                .target,
            ChoiceTarget::IngestUnparametrizedRelay
        );
    });
}

#[test]
fn processor_choices_update_each_selected_ordered_section() {
    use super::{ingestor_route_draft::InheritDraft, processor_draft::StatePolicyDraft};

    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        signals.open(CreateKind::Model(ModelKind::Junction), Some(domain.clone()), "global-create-button");
        signals.junction.update(|draft| draft.choose_parametrized());
        let junction_parametrizer = ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant"));
        select_choice(signals, ChoiceControl::ProcessorParametrizer, junction_parametrizer.clone());
        assert!(selected_choice(signals, ChoiceControl::ProcessorParametrizer, &junction_parametrizer));

        signals.open(CreateKind::Model(ModelKind::Reingestor), Some(domain), "global-create-button");
        assert_eq!(
            signals.choice_query(ChoiceControl::ProcessorStateRelay).err(),
            Some("Choose an input relay before materialized state")
        );
        let input = ChoiceValue::Model(node(ModelKind::Relay, "incoming"));
        select_choice(signals, ChoiceControl::ProcessorInputRelay, input.clone());
        assert!(selected_choice(signals, ChoiceControl::ProcessorInputRelay, &input));
        signals.reingestor.update(|draft| {
            draft.add_state();
            draft.active_state_mut().assured("state exists").policy =
                StatePolicyDraft::Default(Vec::new());
            let route = draft.active_route_mut().assured("route exists");
            route.parametrization.choose_parametrized();
            route.inherit = InheritDraft::Fields(Vec::new());
            route.error_arms.start_send();
        });

        let state = ChoiceValue::Model(node(ModelKind::Relay, "profile"));
        select_choice(signals, ChoiceControl::ProcessorStateRelay, state.clone());
        assert!(selected_choice(signals, ChoiceControl::ProcessorStateRelay, &state));
        let state_fields = signals
            .choice_query(ChoiceControl::ProcessorStateField)
            .assured("materialized relay selected");
        assert_eq!(state_fields.target, ChoiceTarget::RelayField);
        assert_eq!(state_fields.dependencies[1].value, state);
        select_choice(
            signals,
            ChoiceControl::ProcessorStateField,
            ChoiceValue::Field(FieldName::parse("message").assured("valid field")),
        );
        let parametrizer = ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant"));
        select_choice(signals, ChoiceControl::ProcessorRouteParametrizer, parametrizer.clone());
        assert!(selected_choice(signals, ChoiceControl::ProcessorRouteParametrizer, &parametrizer));
        let branch_fields = signals
            .choice_query(ChoiceControl::ProcessorBranchField)
            .assured("route parametrizer selected");
        assert_eq!(branch_fields.target, ChoiceTarget::BranchField);
        assert_eq!(branch_fields.dependencies[1].value, parametrizer);
        assert_eq!(
            signals
                .choice_query(ChoiceControl::ProcessorRouteRelay)
                .assured("route parametrizer selected")
                .target,
            ChoiceTarget::IngestParametrizedRelay
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorBranchField,
            ChoiceValue::Field(FieldName::parse("tenant").assured("valid field")),
        );
        let output = ChoiceValue::Model(node(ModelKind::Relay, "outgoing"));
        select_choice(signals, ChoiceControl::ProcessorRouteRelay, output.clone());
        assert!(selected_choice(signals, ChoiceControl::ProcessorRouteRelay, &output));
        let input_fields = signals
            .choice_query(ChoiceControl::ProcessorInputField)
            .assured("input selected");
        assert_eq!(input_fields.target, ChoiceTarget::RelayField);
        assert_eq!(input_fields.dependencies[1].value, input);
        let output_fields = signals
            .choice_query(ChoiceControl::ProcessorOutputField)
            .assured("output selected");
        assert_eq!(output_fields.target, ChoiceTarget::RelayField);
        assert_eq!(output_fields.dependencies[1].value, output);
        select_choice(
            signals,
            ChoiceControl::ProcessorInputField,
            ChoiceValue::Field(FieldName::parse("message").assured("valid field")),
        );
        select_choice(
            signals,
            ChoiceControl::ProcessorOutputField,
            ChoiceValue::Field(FieldName::parse("result").assured("valid field")),
        );
        let errors = ChoiceValue::Model(node(ModelKind::Relay, "errors"));
        let error_relays = signals
            .choice_query(ChoiceControl::ProcessorErrorRelay)
            .assured("input selected");
        assert_eq!(error_relays.target, ChoiceTarget::ProcessorInputParametrizationRelay);
        assert_eq!(error_relays.dependencies[1].value, input);
        select_choice(signals, ChoiceControl::ProcessorErrorRelay, errors.clone());
        assert!(selected_choice(signals, ChoiceControl::ProcessorErrorRelay, &errors));
        let error_fields = signals
            .choice_query(ChoiceControl::ProcessorErrorField)
            .assured("error relay selected");
        assert_eq!(error_fields.target, ChoiceTarget::RelayField);
        assert_eq!(error_fields.dependencies[1].value, errors);
        select_choice(
            signals,
            ChoiceControl::ProcessorErrorField,
            ChoiceValue::Field(FieldName::parse("reason").assured("valid field")),
        );

        let draft = signals.reingestor.get();
        assert!(matches!(draft.state[0].policy, StatePolicyDraft::Default(ref rows) if rows.len() == 1));
        let route = &draft.routes[0];
        assert!(matches!(route.inherit, InheritDraft::Fields(ref fields) if fields.len() == 1));
        assert!(matches!(route.parametrization, super::ingestor_route_draft::RouteParametrizationDraft::Parametrized { ref assignments, .. } if assignments.len() == 1));
        assert_eq!(route.assignments.len(), 1);
        assert!(route.error_arms.active_record().is_some_and(|record| record.assignments.len() == 1));
        assert!(open_form_controls(signals, CreateKind::Model(ModelKind::Reingestor))
            .contains(&ChoiceControl::ProcessorErrorField));
    });
}

#[test]
fn hash_map_choices_bind_the_key_to_the_selected_codec_and_domain() {
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let elsewhere = DomainName::parse("elsewhere").assured("valid domain");
        let resource =
            ChoiceValue::Resource(ResourceName::parse("bundle").assured("valid resource"));
        let version = ChoiceValue::ResourceVersion(RequestedResourceVersion::Latest);
        let codec = ChoiceValue::Model(node(ModelKind::Codec, "entry_codec"));
        let key = ChoiceValue::Field(FieldName::parse("id").assured("valid field"));
        let signals = CreateSignals::new();
        for control in open_form_controls(signals, CreateKind::Model(ModelKind::Lookup)) {
            assert_eq!(control.form(), CreateKind::Model(ModelKind::Lookup));
        }
        assert_eq!(CreateKind::Model(ModelKind::Lookup).wire_format(), None);
        assert_eq!(CreateKind::Model(ModelKind::Udf).wire_format(), None);

        signals.open(
            CreateKind::Model(ModelKind::Lookup),
            Some(scope.clone()),
            "global-create-button",
        );
        assert_eq!(
            signals.choice_query(ChoiceControl::HashVersion).err(),
            Some("Select a resource to list its completed versions")
        );
        assert_eq!(
            signals.choice_query(ChoiceControl::HashKey).err(),
            Some("Select a codec to list the fields of its output schema")
        );
        select_choice(signals, ChoiceControl::HashResource, resource.clone());
        select_choice(signals, ChoiceControl::HashVersion, version.clone());
        select_choice(signals, ChoiceControl::HashCodec, codec.clone());
        select_choice(signals, ChoiceControl::HashKey, key.clone());
        for (control, value) in [
            (ChoiceControl::HashResource, &resource),
            (ChoiceControl::HashVersion, &version),
            (ChoiceControl::HashCodec, &codec),
            (ChoiceControl::HashKey, &key),
        ] {
            assert!(selected_choice(signals, control, value));
        }
        let versions = signals
            .choice_query(ChoiceControl::HashVersion)
            .assured("version choices depend on the selected resource");
        assert_eq!(versions.target, ChoiceTarget::CompletedResourceVersion);
        assert_eq!(versions.dependencies[1].value, resource);
        let codecs = signals
            .choice_query(ChoiceControl::HashCodec)
            .assured("codec choices are scoped to the domain");
        assert_eq!(codecs.target, ChoiceTarget::IngestCodec);
        assert_eq!(
            codecs.dependencies[0].value,
            ChoiceValue::Domain(scope.clone())
        );
        let keys = signals
            .choice_query(ChoiceControl::HashKey)
            .assured("key choices depend on the selected codec");
        assert_eq!(keys.target, ChoiceTarget::CodecField);
        assert_eq!(keys.dependencies[0].value, ChoiceValue::Domain(scope));
        assert_eq!(keys.dependencies[1].value, codec);

        signals.change_scope(Some(elsewhere));
        for (control, value) in [
            (ChoiceControl::HashResource, &resource),
            (ChoiceControl::HashVersion, &version),
            (ChoiceControl::HashCodec, &keys.dependencies[1].value),
            (ChoiceControl::HashKey, &key),
        ] {
            assert!(!selected_choice(signals, control, value));
        }
    });
}

#[test]
fn ingestor_form_renders_every_source_and_keeps_its_typed_references_in_scope() {
    use nervix_models::IngestorEntityKind;

    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Ingestor),
            Some(scope.clone()),
            "global-create-button",
        );
        let dialog = CreateDialog(
            CreateDialogProps::builder()
                .signals(signals)
                .active_domain(RwSignal::new(Some(scope.clone())))
                .connection_state(RwSignal::new(super::super::ConsoleConnectionState::Waiting))
                .session_generation(RwSignal::new(1))
                .request_tx(RwSignal::new(None))
                .submit(super::ignore_test_submission)
                .read_labels(super::ignore_test_label_read())
                .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                .build(),
        );
        any_spawner::Executor::poll_local();
        let html = dialog.to_html();
        for kind in IngestorEntityKind::modeled() {
            assert!(html.contains(&format!("data-source=\"{}\"", kind.form_key())));
        }
        for control in [
            "create-ingestor-codec",
            "create-ingestor-routes",
            "create-ingestor-parametrization",
            "create-ingestor-relay",
            "create-ingestor-flush",
            "create-error-arm-add",
            "create-error-arms-list",
        ] {
            assert!(html.contains(control), "{control} must render");
        }
        signals.ingestor.update(|draft| {
            draft
                .source
                .choose_kind(IngestorEntityKind::Http(HttpIngestorEntity::Endpoint))
        });
        let source = ChoiceValue::Model(node(ModelKind::Endpoint, "incoming"));
        select_choice(signals, ChoiceControl::IngestSourceRef, source.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::IngestSourceRef,
            &source
        ));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestSourceRef)
                .assured("endpoint lookup has a captured domain")
                .target,
            ChoiceTarget::IngestHttpEndpointSource,
        );
        signals.ingestor.update(|draft| {
            draft.routes[0].parametrization.choose_parametrized();
            draft.routes[0]
                .parametrization
                .select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
        });
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestRouteRelay)
                .assured("the parametrizer limits the output relay")
                .target,
            ChoiceTarget::IngestParametrizedRelay,
        );
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestErrorRelay)
                .assured("ingestor errors remain unparametrized")
                .target,
            ChoiceTarget::IngestUnparametrizedRelay,
        );
        signals.change_scope(Some(
            DomainName::parse("new_orders").assured("valid domain"),
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::IngestSourceRef,
            &source
        ));
    });
}

#[test]
fn ingestor_choices_follow_the_selected_source_codec_branch_and_relays() {
    use nervix_models::IngestorEntityKind;

    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Ingestor),
            Some(domain.clone()),
            "global-create-button",
        );
        assert_eq!(
            signals.choice_query(ChoiceControl::IngestSourceRef).err(),
            Some("Choose a source type before its client or endpoint")
        );
        for kind in IngestorEntityKind::modeled() {
            signals
                .ingestor
                .update(|draft| draft.source.choose_kind(kind));
            let query = signals
                .choice_query(ChoiceControl::IngestSourceRef)
                .assured("every selected source asks a typed question");
            assert_eq!(query.target, ChoiceTarget::for_ingest_source(kind));
            assert_eq!(
                query.dependencies[0].value,
                ChoiceValue::Domain(domain.clone())
            );
            let reference_kind = kind.capabilities().reference.model_kind();
            let source = ChoiceValue::Model(node(reference_kind, "source"));
            select_choice(signals, ChoiceControl::IngestSourceRef, source.clone());
            assert!(selected_choice(
                signals,
                ChoiceControl::IngestSourceRef,
                &source
            ));
        }

        let codec = ChoiceValue::Model(node(ModelKind::Codec, "decode"));
        select_choice(signals, ChoiceControl::IngestCodec, codec.clone());
        assert!(selected_choice(signals, ChoiceControl::IngestCodec, &codec));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestCodec)
                .assured("domain captured")
                .target,
            ChoiceTarget::IngestCodec
        );
        signals.ingestor.update(|draft| {
            draft.timestamp = super::ingestor_draft::TimestampDraft::At(None);
            draft.routes[0].inherit.choose("fields");
        });
        for control in [
            ChoiceControl::IngestTimestampField,
            ChoiceControl::IngestInputField,
        ] {
            let query = signals.choice_query(control).assured("codec selected");
            assert_eq!(query.target, ChoiceTarget::CodecField);
            assert_eq!(query.dependencies[1].value, codec);
        }
        let occurred_at =
            ChoiceValue::Field(FieldName::parse("occurred_at").assured("valid field"));
        select_choice(signals, ChoiceControl::IngestTimestampField, occurred_at);
        let inherited = ChoiceValue::Field(FieldName::parse("message").assured("valid field"));
        select_choice(signals, ChoiceControl::IngestInputField, inherited);
        assert!(matches!(
            signals.ingestor.get().routes[0].inherit,
            super::ingestor_route_draft::InheritDraft::Fields(ref fields) if fields.len() == 1
        ));

        assert_eq!(
            signals.choice_query(ChoiceControl::IngestRouteRelay).err(),
            Some("Choose the route’s parametrization before its relay")
        );
        signals
            .ingestor
            .update(|draft| draft.choose_route_parametrized());
        assert_eq!(
            signals.choice_query(ChoiceControl::IngestRouteRelay).err(),
            Some("Choose the parametrizer before its relay")
        );
        let parametrizer = ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant"));
        select_choice(
            signals,
            ChoiceControl::IngestRouteParametrizer,
            parametrizer.clone(),
        );
        assert!(selected_choice(
            signals,
            ChoiceControl::IngestRouteParametrizer,
            &parametrizer
        ));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestBranchField)
                .assured("branch selected")
                .target,
            ChoiceTarget::BranchField
        );
        let route_query = signals
            .choice_query(ChoiceControl::IngestRouteRelay)
            .assured("branch selected");
        assert_eq!(route_query.target, ChoiceTarget::IngestParametrizedRelay);
        assert_eq!(route_query.dependencies[1].value, parametrizer);
        select_choice(
            signals,
            ChoiceControl::IngestBranchField,
            ChoiceValue::Field(FieldName::parse("tenant").assured("valid field")),
        );
        let output = ChoiceValue::Model(node(ModelKind::Relay, "output"));
        select_choice(signals, ChoiceControl::IngestRouteRelay, output.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::IngestRouteRelay,
            &output
        ));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestOutputField)
                .assured("output relay selected")
                .dependencies[1]
                .value,
            output
        );
        select_choice(
            signals,
            ChoiceControl::IngestOutputField,
            ChoiceValue::Field(FieldName::parse("message").assured("valid field")),
        );

        signals.ingestor.update(|draft| {
            draft.routes[0].error_arms.start_send();
        });
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestErrorRelay)
                .assured("domain captured")
                .target,
            ChoiceTarget::IngestUnparametrizedRelay
        );
        let errors = ChoiceValue::Model(node(ModelKind::Relay, "errors"));
        select_choice(signals, ChoiceControl::IngestErrorRelay, errors.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::IngestErrorRelay,
            &errors
        ));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::IngestErrorField)
                .assured("error relay selected")
                .dependencies[1]
                .value,
            errors
        );
        select_choice(
            signals,
            ChoiceControl::IngestErrorField,
            ChoiceValue::Field(FieldName::parse("reason").assured("valid field")),
        );
        assert!(
            signals.ingestor.get().routes[0]
                .error_arms
                .active_record()
                .is_some_and(|record| record.assignments.len() == 1)
        );
        assert!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Ingestor))
                .contains(&ChoiceControl::IngestErrorField)
        );
    });
}

#[test]
fn ingestor_editor_shows_source_specific_fields_and_route_construction_sections() {
    use nervix_models::IngestorEntityKind;

    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        let active_domain = RwSignal::new(Some(scope.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(active_domain)
                    .connection_state(connection_state)
                    .session_generation(generation)
                    .request_tx(request_tx)
                    .submit(super::ignore_test_submission)
                    .read_labels(super::ignore_test_label_read())
                    .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                    .build(),
            );
            any_spawner::Executor::poll_local();
            dialog.to_html()
        };
        signals.open(
            CreateKind::Model(ModelKind::Ingestor),
            Some(scope),
            "global-create-button",
        );
        for (kind, field) in [
            (
                IngestorEntityKind::Http(HttpIngestorEntity::Request),
                "create-ingestor-every",
            ),
            (
                IngestorEntityKind::Http(HttpIngestorEntity::Request),
                "create-ingestor-response-arms",
            ),
            (
                IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic),
                "create-ingestor-offset",
            ),
            (
                IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic),
                "create-ingestor-subscription",
            ),
            (
                IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic),
                "create-ingestor-mqtt-session",
            ),
            (
                IngestorEntityKind::Nats(NatsIngestorEntity::Subject),
                "create-ingestor-queue-group",
            ),
            (
                IngestorEntityKind::Nats(NatsIngestorEntity::Stream),
                "create-ingestor-stream",
            ),
            (
                IngestorEntityKind::Nats(NatsIngestorEntity::Stream),
                "create-ingestor-consumer",
            ),
            (
                IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue),
                "create-ingestor-queue",
            ),
            (
                IngestorEntityKind::Redis(RedisIngestorEntity::PubSub),
                "create-ingestor-channel",
            ),
            (
                IngestorEntityKind::Prometheus(PrometheusIngestorEntity::Query),
                "create-ingestor-query",
            ),
            (
                IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull),
                "create-ingestor-quiesce",
            ),
            (
                IngestorEntityKind::Sqs(SqsIngestorEntity::Queue),
                "create-ingestor-queue",
            ),
            (
                IngestorEntityKind::Http(HttpIngestorEntity::Endpoint),
                "create-ingestor-timestamp",
            ),
            (
                IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Connection),
                "create-ingestor-quiesce",
            ),
            (
                IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener),
                "create-ingestor-quiesce",
            ),
        ] {
            signals
                .ingestor
                .update(|draft| draft.source.choose_kind(kind));
            assert!(
                render().contains(field),
                "{} must show {field}",
                kind.form_label()
            );
        }
        signals.ingestor.update(|draft| {
            draft
                .source
                .choose_kind(IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic));
            draft.source.delivery = Some(nervix_models::IngestDeliveryKind::AckParallel);
            draft.source.quiesce = Some(nervix_models::IngestQuiesceKind::Buffer);
            let route = draft.active_route_mut().assured("first route exists");
            route.parametrization.choose_parametrized();
            route.inherit.choose("fields");
            route.flush = super::ingestor_route_draft::FlushDraft::Each {
                interval: "1s".into(),
                max_batch_size: "1MiB".into(),
            };
            route.error_arms.start_send();
            route
                .invocations
                .push(super::ingestor_route_draft::InvocationDraft {
                    function: "lower".into(),
                    arguments: vec!["message.value".into()],
                });
        });
        let html = render();
        for section in [
            "create-ingestor-ack-max",
            "create-ingestor-overflow",
            "create-ingestor-branch-fields",
            "create-ingestor-input-fields",
            "create-ingestor-flush-interval",
            "create-error-relay",
            "create-ingestor-invocation-argument",
        ] {
            assert!(html.contains(section), "{section} must render");
        }
    });
}

#[test]
fn client_vhost_and_endpoint_forms_render_every_transport_and_typed_reference_control() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let active_domain = RwSignal::new(Some(scope.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        let signals = CreateSignals::new();
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(active_domain)
                    .connection_state(connection_state)
                    .session_generation(generation)
                    .request_tx(request_tx)
                    .submit(super::ignore_test_submission)
                    .read_labels(super::ignore_test_label_read())
                    .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                    .build(),
            );
            any_spawner::Executor::poll_local();
            dialog.to_html()
        };

        signals.open(
            CreateKind::Model(ModelKind::Client),
            Some(scope.clone()),
            "global-create-button",
        );
        let client = render();
        for transport in ClientTransport::all() {
            assert!(client.contains(&format!("data-client-type=\"{}\"", transport.key())));
            assert!(client.contains(&transport.label()));
        }
        signals.client.update(|draft| {
            draft.set_transport(ClientTransport::Redis);
            draft.mount_enabled = true;
        });
        let pooled = render();
        assert!(pooled.contains("create-client-pool-min"));
        assert!(pooled.contains("create-client-pool-max"));
        assert!(pooled.contains("create-client-resource"));
        assert!(pooled.contains("create-client-version"));
        signals.client.update(|draft| {
            draft.config.push(ClientConfigDraft {
                block: Default::default(),
                key: "password".to_string(),
                value: "hidden-value".to_string(),
                secret: false,
            });
        });
        let configured = render();
        assert!(configured.contains("create-client-config-entry"));
        assert!(configured.contains("type=\"password\""));
        assert!(configured.contains("create-client-config-secret"));
        signals
            .client
            .update(|draft| draft.set_transport(ClientTransport::Websockets));
        assert!(render().contains("create-client-signaling"));
        assert!(!render().contains("create-client-config-entry"));
        signals.client.update(|draft| {
            draft.select_signaling(&node(ModelKind::SignalingProtocol, "handshake"));
        });
        assert!(render().contains("create-client-signaling-clear"));

        signals.open(
            CreateKind::Model(ModelKind::Vhost),
            Some(scope.clone()),
            "global-create-button",
        );
        assert!(open_form_controls(signals, CreateKind::Model(ModelKind::Vhost)).is_empty());
        signals.vhost.update(|draft| draft.tls_enabled = true);
        let vhost = render();
        assert!(vhost.contains("create-vhost-hostname"));
        assert!(vhost.contains("create-vhost-resource"));
        assert!(vhost.contains("create-vhost-version"));

        signals.open(
            CreateKind::Model(ModelKind::Endpoint),
            Some(scope),
            "global-create-button",
        );
        signals.endpoint.update(|draft| draft.select_websockets());
        let endpoint = render();
        assert!(endpoint.contains("create-endpoint-vhost"));
        assert!(endpoint.contains("create-endpoint-signaling"));
        signals.endpoint.update(|draft| {
            draft.select_signaling(&node(ModelKind::SignalingProtocol, "handshake"));
        });
        assert!(render().contains("create-endpoint-signaling-clear"));
    });
}

#[test]
fn client_vhost_and_endpoint_submissions_use_current_models_and_mask_secrets() {
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();

        signals.open(
            CreateKind::Model(ModelKind::Client),
            Some(scope.clone()),
            "global-create-button",
        );
        signals.client.update(|draft| {
            draft.name = "external_http".to_string();
            draft.set_transport(ClientTransport::Http);
            draft.config.push(ClientConfigDraft {
                block: Default::default(),
                key: "password".to_string(),
                value: "private-value".to_string(),
                secret: false,
            });
        });
        let client = signals.submission().assured("client draft is complete");
        assert!(!client.presentation.contains("private-value"));
        let CreateDispatch::Command(command) = client.dispatch else {
            panic!("client creation must use the command dispatcher");
        };
        assert!(command.query.contains("private-value"));
        assert_eq!(command.domain, Some(scope.clone()));

        signals.open(
            CreateKind::Model(ModelKind::Vhost),
            Some(scope.clone()),
            "global-create-button",
        );
        signals.vhost.update(|draft| {
            draft.name = "external_edge".to_string();
            draft.hostnames = vec!["api.example.com".to_string()];
        });
        let vhost = signals.submission().assured("VHOST draft is complete");
        assert!(
            vhost
                .presentation
                .contains("CREATE VHOST external_edge api.example.com")
        );

        signals.open(
            CreateKind::Model(ModelKind::Endpoint),
            Some(scope),
            "global-create-button",
        );
        signals.endpoint.update(|draft| {
            draft.name = "external_path".to_string();
            draft.select_vhost(&node(ModelKind::Vhost, "external_edge"));
            draft.path = "/external".to_string();
            draft.select_http();
        });
        let endpoint = signals.submission().assured("endpoint draft is complete");
        assert!(
            endpoint
                .presentation
                .contains("CREATE HTTP ENDPOINT external_path ON external_edge PATH '/external'")
        );
    });
}

#[test]
fn client_vhost_and_endpoint_choices_keep_their_typed_dependencies() {
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let elsewhere = DomainName::parse("elsewhere").assured("valid domain");
        let resource =
            ChoiceValue::Resource(ResourceName::parse("bundle").assured("valid resource"));
        let version = ChoiceValue::ResourceVersion(RequestedResourceVersion::Number(2));
        let protocol = ChoiceValue::Model(node(ModelKind::SignalingProtocol, "handshake"));
        let vhost = ChoiceValue::Model(node(ModelKind::Vhost, "edge"));
        let signals = CreateSignals::new();
        for (control, kind) in [
            (
                ChoiceControl::ClientResource,
                CreateKind::Model(ModelKind::Client),
            ),
            (
                ChoiceControl::ClientVersion,
                CreateKind::Model(ModelKind::Client),
            ),
            (
                ChoiceControl::ClientSignaling,
                CreateKind::Model(ModelKind::Client),
            ),
            (
                ChoiceControl::VhostResource,
                CreateKind::Model(ModelKind::Vhost),
            ),
            (
                ChoiceControl::VhostVersion,
                CreateKind::Model(ModelKind::Vhost),
            ),
            (
                ChoiceControl::EndpointVhost,
                CreateKind::Model(ModelKind::Endpoint),
            ),
            (
                ChoiceControl::EndpointSignaling,
                CreateKind::Model(ModelKind::Endpoint),
            ),
        ] {
            assert_eq!(control.form(), kind);
        }
        assert_eq!(CreateKind::Model(ModelKind::Endpoint).wire_format(), None);

        signals.open(
            CreateKind::Model(ModelKind::Client),
            Some(scope.clone()),
            "global-create-button",
        );
        signals.client.update(|draft| {
            draft.set_transport(ClientTransport::Websockets);
            draft.mount_enabled = true;
        });
        assert_eq!(
            signals.choice_query(ChoiceControl::ClientVersion).err(),
            Some("Select a resource to list its completed versions")
        );
        select_choice(signals, ChoiceControl::ClientResource, resource.clone());
        select_choice(signals, ChoiceControl::ClientVersion, version.clone());
        select_choice(signals, ChoiceControl::ClientSignaling, protocol.clone());
        for (control, value) in [
            (ChoiceControl::ClientResource, &resource),
            (ChoiceControl::ClientVersion, &version),
            (ChoiceControl::ClientSignaling, &protocol),
        ] {
            assert!(selected_choice(signals, control, value));
        }
        assert_eq!(
            signals
                .choice_query(ChoiceControl::ClientSignaling)
                .assured("signaling choices are scoped")
                .target,
            ChoiceTarget::SignalingProtocol
        );
        assert_eq!(
            signals
                .choice_query(ChoiceControl::ClientVersion)
                .assured("selected resource is a typed dependency")
                .dependencies[1]
                .value,
            resource
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Client)),
            [
                ChoiceControl::ClientResource,
                ChoiceControl::ClientVersion,
                ChoiceControl::ClientSignaling,
            ]
        );
        signals.change_scope(Some(elsewhere.clone()));
        assert!(!selected_choice(
            signals,
            ChoiceControl::ClientResource,
            &resource
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::ClientVersion,
            &version
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::ClientSignaling,
            &protocol
        ));

        signals.open(
            CreateKind::Model(ModelKind::Vhost),
            Some(scope.clone()),
            "global-create-button",
        );
        signals.vhost.update(|draft| draft.tls_enabled = true);
        select_choice(signals, ChoiceControl::VhostResource, resource.clone());
        select_choice(signals, ChoiceControl::VhostVersion, version.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::VhostResource,
            &resource
        ));
        assert!(selected_choice(
            signals,
            ChoiceControl::VhostVersion,
            &version
        ));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::VhostVersion)
                .assured("TLS resource is a typed dependency")
                .dependencies[1]
                .value,
            resource
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Vhost)),
            [ChoiceControl::VhostResource, ChoiceControl::VhostVersion]
        );
        signals.change_scope(Some(elsewhere.clone()));
        assert!(!selected_choice(
            signals,
            ChoiceControl::VhostResource,
            &resource
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::VhostVersion,
            &version
        ));

        signals.open(
            CreateKind::Model(ModelKind::Endpoint),
            Some(scope.clone()),
            "global-create-button",
        );
        signals.endpoint.update(|draft| {
            draft.select_websockets();
        });
        select_choice(signals, ChoiceControl::EndpointVhost, vhost.clone());
        select_choice(signals, ChoiceControl::EndpointSignaling, protocol.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::EndpointVhost,
            &vhost
        ));
        assert!(selected_choice(
            signals,
            ChoiceControl::EndpointSignaling,
            &protocol
        ));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::EndpointVhost)
                .assured("VHOST choices are scoped")
                .target,
            ChoiceTarget::Vhost
        );
        assert_eq!(
            signals
                .choice_query(ChoiceControl::EndpointSignaling)
                .assured("signaling choices are scoped")
                .target,
            ChoiceTarget::SignalingProtocol
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Endpoint)),
            [
                ChoiceControl::EndpointVhost,
                ChoiceControl::EndpointSignaling
            ]
        );
        signals.change_scope(Some(elsewhere));
        assert!(!selected_choice(
            signals,
            ChoiceControl::EndpointVhost,
            &vhost
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::EndpointSignaling,
            &protocol
        ));
    });
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("test reference name is valid"),
    )
}

#[test]
fn codec_and_signaling_forms_render_every_current_editor_family() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("test domain is valid");
        let active_domain = RwSignal::new(Some(scope.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        let signals = CreateSignals::new();
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(active_domain)
                    .connection_state(connection_state)
                    .session_generation(generation)
                    .request_tx(request_tx)
                    .submit(super::ignore_test_submission)
                    .read_labels(super::ignore_test_label_read())
                    .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                    .build(),
            );
            any_spawner::Executor::poll_local();
            dialog.to_html()
        };

        signals.open(
            CreateKind::Model(ModelKind::Codec),
            Some(scope.clone()),
            "global-create-button",
        );
        signals.codec.update(|draft| {
            draft.name = "wire_codec".to_string();
            draft.select_schema(&node(ModelKind::Schema, "payload"));
            draft.set_format(CodecFormatKind::WireJson);
            draft.select_wire_schema(&node(ModelKind::WireJsonSchema, "payload_wire"));
        });
        let wire = render();
        assert!(wire.contains("Create codec"));
        assert!(wire.contains("CREATE WIRE JSON CODEC wire_codec"));
        assert!(wire.contains("FROM WIRE SCHEMA payload_wire"));
        assert!(wire.contains("create-codec-wire-schema"));

        signals.codec.update(|draft| {
            draft.set_format(CodecFormatKind::JaqJson);
            let transforms = draft
                .transformations_mut()
                .verified("JAQ format has transformations");
            transforms.ingestion = Some(".".to_string());
            transforms.emitting = Some("{message: .message}".to_string());
            transforms.emitting_batch = Some("{records: .}".to_string());
        });
        let jaq = render();
        assert!(jaq.contains("create-codec-ingestion-program"));
        assert!(jaq.contains("create-codec-emitting-program"));
        assert!(jaq.contains("create-codec-batch-program"));
        assert!(jaq.contains("ON EMITTING BATCH"));

        signals.codec.update(|draft| {
            draft.set_format(CodecFormatKind::Protobuf);
            if let Some(CodecFormatDraft::Protobuf {
                binding,
                message,
                transformations,
                ..
            }) = &mut draft.format
            {
                binding.select_resource(
                    ResourceName::parse("proto_bundle").assured("test resource is valid"),
                );
                binding.select_version(RequestedResourceVersion::Latest);
                binding.file = "payload.proto".to_string();
                binding.config.push(ConfigEntryDraft {
                    key: "optimize_for".to_string(),
                    value: "SPEED".to_string(),
                });
                *message = "pkg.Payload".to_string();
                transformations.ingestion = Some(".".to_string());
            }
        });
        let protobuf = render();
        assert!(protobuf.contains("create-protobuf-resource"));
        assert!(protobuf.contains("Requested version: LATEST"));
        assert!(protobuf.contains("create-config-key"));
        assert!(protobuf.contains("USING RESOURCE proto_bundle VERSION LATEST"));

        signals.open(
            CreateKind::Model(ModelKind::SignalingProtocol),
            Some(scope),
            "global-create-button",
        );
        signals.signaling.update(|draft| {
            draft.name = "handshake".to_string();
            draft.set_format(SignalingFormatKind::Json);
            draft.steps.push(SignalingStepDraft::Send {
                programs: vec!["{id: 1}".to_string()],
            });
            draft.steps.push(SignalingStepDraft::Wait {
                matchers: vec![".id == 1".to_string()],
                capture: Some("{token: .token}".to_string()),
                fail_matchers: vec![".error".to_string()],
                accept_data: true,
            });
            draft.fail_matchers.push(".fatal".to_string());
            draft.timeout = "5s".to_string();
        });
        let signaling = render();
        assert!(signaling.contains("Create signaling protocol"));
        assert!(signaling.contains("create-signaling-send-program"));
        assert!(signaling.contains("create-signaling-wait-matcher"));
        assert!(signaling.contains("create-signaling-capture"));
        assert!(signaling.contains("CAPTURE"));

        signals.signaling.update(|draft| {
            draft.set_format(SignalingFormatKind::Protobuf);
            if let Some(SignalingFormatDraft::Protobuf {
                binding,
                send_message,
                wait_message,
            }) = &mut draft.format
            {
                binding.select_resource(
                    ResourceName::parse("proto_bundle").assured("test resource is valid"),
                );
                binding.select_version(RequestedResourceVersion::Number(2));
                *send_message = "pkg.Send".to_string();
                *wait_message = "pkg.Wait".to_string();
            }
        });
        let protocol_protobuf = render();
        assert!(protocol_protobuf.contains("create-signaling-send-message"));
        assert!(protocol_protobuf.contains("Requested version: 2"));
        assert!(protocol_protobuf.contains("SEND MESSAGE 'pkg.Send' WAIT MESSAGE 'pkg.Wait'"));
    });
}

#[test]
fn typed_resource_and_wire_schema_choices_select_only_the_matching_form() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals
            .codec
            .update(|draft| draft.set_format(CodecFormatKind::WireJson));
        let wire = ChoiceValue::Model(node(ModelKind::WireJsonSchema, "payload_wire"));
        select_choice(signals, ChoiceControl::CodecWireSchema, wire.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::CodecWireSchema,
            &wire
        ));
        let cbor = ChoiceValue::Model(node(ModelKind::WireCborSchema, "payload_wire"));
        assert!(!selected_choice(
            signals,
            ChoiceControl::CodecWireSchema,
            &cbor
        ));

        signals
            .codec
            .update(|draft| draft.set_format(CodecFormatKind::Protobuf));
        let resource =
            ChoiceValue::Resource(ResourceName::parse("proto_bundle").assured("valid resource"));
        select_choice(signals, ChoiceControl::CodecResource, resource.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::CodecResource,
            &resource
        ));
        let version = ChoiceValue::ResourceVersion(RequestedResourceVersion::Latest);
        select_choice(signals, ChoiceControl::CodecVersion, version.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::CodecVersion,
            &version
        ));

        signals
            .signaling
            .update(|draft| draft.set_format(SignalingFormatKind::Protobuf));
        select_choice(signals, ChoiceControl::SignalingResource, resource.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::SignalingResource,
            &resource
        ));
        select_choice(signals, ChoiceControl::SignalingVersion, version.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::SignalingVersion,
            &version
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::SignalingVersion,
            &resource
        ));
    });
}

#[test]
fn changing_domain_invalidates_codec_and_signaling_references() {
    Owner::new().with(|| {
        let orders = DomainName::parse("orders").assured("test domain is valid");
        let other = DomainName::parse("other").assured("test domain is valid");
        let signals = CreateSignals::new();

        signals.open(CreateKind::Model(ModelKind::Codec), Some(orders.clone()), "global-create-button");
        signals.codec.update(|draft| {
            draft.name = "selected_codec".to_string();
            draft.select_schema(&node(ModelKind::Schema, "payload"));
            draft.set_format(CodecFormatKind::WireJson);
            draft.select_wire_schema(&node(ModelKind::WireJsonSchema, "payload_wire"));
        });
        signals.change_scope(Some(other.clone()));
        let codec = signals.codec.get_untracked();
        assert!(codec.schema.as_ref().is_some_and(|selected| !selected.is_current()));
        assert!(matches!(codec.format, Some(CodecFormatDraft::Wire { schema: Some(ref selected), .. }) if !selected.is_current()));

        signals.open(CreateKind::Model(ModelKind::SignalingProtocol), Some(orders), "global-create-button");
        signals.signaling.update(|draft| {
            draft.set_format(SignalingFormatKind::Protobuf);
            let binding = draft.binding_mut().verified("Protobuf signaling has a binding");
            binding.select_resource(ResourceName::parse("proto_bundle").assured("valid resource"));
            binding.select_version(RequestedResourceVersion::Latest);
        });
        signals.change_scope(Some(other));
        let signaling = signals.signaling.get_untracked();
        let binding = signaling.binding().verified("Protobuf signaling has a binding");
        assert!(binding.resource.as_ref().is_some_and(|selected| !selected.is_current()));
        assert!(binding.version.as_ref().is_some_and(|selected| !selected.is_current()));
    });
}

#[test]
fn codec_and_signaling_choice_queries_follow_format_and_resource_dependencies() {
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("test domain is valid");
        let resource = ResourceName::parse("proto_bundle").assured("test resource is valid");
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Codec),
            None,
            "global-create-button",
        );
        assert_eq!(
            signals.choice_query(ChoiceControl::CodecVersion).err(),
            Some("Select a domain before choosing a resource version")
        );
        signals.change_scope(Some(scope.clone()));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::CodecSchema)
                .assured("codec schema lookup is scoped")
                .target,
            ChoiceTarget::Schema
        );
        for (format, target) in [
            (CodecFormatKind::WireJson, ChoiceTarget::WireJsonSchema),
            (CodecFormatKind::WireCbor, ChoiceTarget::WireCborSchema),
            (CodecFormatKind::WireAvro, ChoiceTarget::WireAvroSchema),
        ] {
            signals.codec.update(|draft| draft.set_format(format));
            let query = signals
                .choice_query(ChoiceControl::CodecWireSchema)
                .assured("wire lookup has a format");
            assert_eq!(query.target, target);
            assert_eq!(
                query.dependencies[0].value,
                ChoiceValue::Domain(scope.clone())
            );
        }
        signals
            .codec
            .update(|draft| draft.set_format(CodecFormatKind::Protobuf));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::CodecResource)
                .assured("resource lookup is scoped")
                .target,
            ChoiceTarget::Resource
        );
        assert_eq!(
            signals.choice_query(ChoiceControl::CodecVersion).err(),
            Some("Select a resource to list its completed versions")
        );
        signals.codec.update(|draft| {
            draft
                .binding_mut()
                .verified("codec is Protobuf")
                .select_resource(resource.clone())
        });
        let version = signals
            .choice_query(ChoiceControl::CodecVersion)
            .assured("codec resource is selected");
        assert_eq!(version.target, ChoiceTarget::CompletedResourceVersion);
        assert_eq!(
            version
                .dependencies
                .iter()
                .map(|selection| selection.value.clone())
                .collect::<Vec<_>>(),
            [
                ChoiceValue::Domain(scope.clone()),
                ChoiceValue::Resource(resource.clone()),
            ]
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Codec)),
            [
                ChoiceControl::CodecSchema,
                ChoiceControl::CodecResource,
                ChoiceControl::CodecVersion,
            ]
        );

        signals.open(
            CreateKind::Model(ModelKind::SignalingProtocol),
            Some(scope.clone()),
            "global-create-button",
        );
        signals
            .signaling
            .update(|draft| draft.set_format(SignalingFormatKind::Protobuf));
        assert_eq!(
            signals
                .choice_query(ChoiceControl::SignalingResource)
                .assured("signaling resource lookup is scoped")
                .target,
            ChoiceTarget::Resource
        );
        assert_eq!(
            signals.choice_query(ChoiceControl::SignalingVersion).err(),
            Some("Select a resource to list its completed versions")
        );
        signals.signaling.update(|draft| {
            draft
                .binding_mut()
                .verified("signaling is Protobuf")
                .select_resource(resource.clone())
        });
        let version = signals
            .choice_query(ChoiceControl::SignalingVersion)
            .assured("signaling resource is selected");
        assert_eq!(version.target, ChoiceTarget::CompletedResourceVersion);
        assert_eq!(
            version.dependencies[1].value,
            ChoiceValue::Resource(resource)
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::SignalingProtocol)),
            [
                ChoiceControl::SignalingResource,
                ChoiceControl::SignalingVersion,
            ]
        );
        assert_eq!(
            ChoiceControl::SignalingVersion.form(),
            CreateKind::Model(ModelKind::SignalingProtocol)
        );
        assert_eq!(
            ChoiceControl::CodecVersion.form(),
            CreateKind::Model(ModelKind::Codec)
        );
    });
}

#[test]
fn deduplicator_and_reorderer_forms_edit_ordered_keys_after_their_node_branch() {
    use super::ingestor_route_draft::{FlushDraft, InheritDraft};

    /// One keyed processor form and what it must show and submit.
    struct KeyedForm {
        kind: CreateKind,
        prerequisite: &'static str,
        unnamed: &'static str,
        heading: &'static str,
        parametrization_label: &'static str,
        statement: &'static str,
        keys: &'static str,
    }

    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(RwSignal::new(Some(domain.clone())))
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
        };

        assert_eq!(
            signals
                .choice_query(ChoiceControl::ProcessorInputRelay)
                .err(),
            Some("Open a processor form first")
        );
        assert!(
            !ChoiceControl::ProcessorParametrizer.applies_to(CreateKind::Model(ModelKind::Emitter))
        );
        assert_eq!(
            CreateKind::Model(ModelKind::Emitter).processor_family(),
            None
        );
        signals.open(
            CreateKind::Model(ModelKind::Junction),
            Some(domain.clone()),
            "global-create-button",
        );
        let junction = render();
        assert!(junction.contains("Junction parametrization"));
        assert!(!junction.contains("create-processor-keys"));

        let forms = [
            KeyedForm {
                kind: CreateKind::Model(ModelKind::Deduplicator),
                prerequisite: "Choose the deduplicator’s parametrization before its input relays",
                unnamed: "Choose the deduplicator’s parametrizer before its input relays",
                heading: "Ordered DEDUPLICATE ON assignments",
                parametrization_label: "Deduplicator parametrization",
                statement: "CREATE DEDUPLICATOR keyed_orders",
                keys: "DEDUPLICATE ON SCHEMA order_key\n  SET id = input.id,\n      note = \
                       lower(input.note)\n  MAX TIME 10m\n  PARAMETRIZED BY by_tenant",
            },
            KeyedForm {
                kind: CreateKind::Model(ModelKind::Reorderer),
                prerequisite: "Choose the reorderer’s parametrization before its input relays",
                unnamed: "Choose the reorderer’s parametrizer before its input relays",
                heading: "Ordered BY expressions",
                parametrization_label: "Reorderer parametrization",
                statement: "CREATE REORDERER keyed_orders",
                keys: "BY input.id, lower(input.note)\n  MAX TIME 10m\n  PARAMETRIZED BY by_tenant",
            },
        ];
        for form in forms {
            let family = form
                .kind
                .processor_family()
                .assured("the keyed kinds are processor kinds");
            let draft = signals.processor(family);
            signals.open(form.kind, Some(domain.clone()), "global-create-button");
            assert!(ChoiceControl::ProcessorParametrizer.applies_to(form.kind));
            assert!(!ChoiceControl::EmitterCodec.applies_to(form.kind));
            assert_eq!(
                signals
                    .choice_query(ChoiceControl::ProcessorInputRelay)
                    .err(),
                Some(form.prerequisite)
            );

            draft.update(|state| state.choose_unparametrized());
            assert_eq!(
                signals
                    .choice_query(ChoiceControl::ProcessorInputRelay)
                    .assured("an unparametrized processor needs no parametrizer choice")
                    .target,
                ChoiceTarget::IngestUnparametrizedRelay
            );
            assert!(
                !open_form_controls(signals, form.kind)
                    .contains(&ChoiceControl::ProcessorParametrizer)
            );
            draft.update(|state| state.choose_parametrized());
            assert_eq!(
                signals
                    .choice_query(ChoiceControl::ProcessorInputRelay)
                    .err(),
                Some(form.unnamed)
            );
            assert!(
                open_form_controls(signals, form.kind)
                    .contains(&ChoiceControl::ProcessorParametrizer)
            );
            let parametrizer = ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant"));
            select_choice(
                signals,
                ChoiceControl::ProcessorParametrizer,
                parametrizer.clone(),
            );
            let input = signals
                .choice_query(ChoiceControl::ProcessorInputRelay)
                .assured("the node parametrizer is selected");
            assert_eq!(input.target, ChoiceTarget::IngestParametrizedRelay);
            assert_eq!(input.dependencies[1].value, parametrizer);
            select_choice(
                signals,
                ChoiceControl::ProcessorInputRelay,
                ChoiceValue::Model(node(ModelKind::Relay, "orders")),
            );
            let output = signals
                .choice_query(ChoiceControl::ProcessorRouteRelay)
                .assured("the first input is selected");
            assert_eq!(
                output.target,
                ChoiceTarget::ProcessorInputParametrizationRelay
            );
            assert_eq!(
                output.dependencies[1].value,
                ChoiceValue::Model(node(ModelKind::Relay, "orders"))
            );

            let rendered = render();
            for control in [
                "create-processor-parametrization",
                "create-processor-keys",
                "create-processor-key-list",
                "create-processor-add-key",
                "create-processor-key-up",
                "create-processor-remove-key",
                "create-processor-key-expression",
                "create-processor-max-time",
            ] {
                assert!(rendered.contains(control), "{control} must render");
            }
            assert!(rendered.contains(form.heading));
            assert!(rendered.contains(form.parametrization_label));

            let named = family == ProcessorFamily::Deduplicator;
            let id_expression = if named { "id = input.id" } else { "input.id" };
            if named {
                assert!(rendered.contains("create-processor-key-schema"));
                select_choice(
                    signals,
                    ChoiceControl::DeduplicatorKeySchema,
                    ChoiceValue::Model(node(ModelKind::Schema, "order_key")),
                );
            }
            draft.update(|state| {
                state.name = "keyed_orders".to_string();
                let keyed = state.keyed_mut().assured("a keyed form holds its keys");
                keyed.expressions = vec![
                    if named {
                        "note = lower(input.note)"
                    } else {
                        "lower(input.note)"
                    }
                    .into(),
                ];
                keyed.add();
                *keyed
                    .active_expression_mut()
                    .assured("the added expression is active") = id_expression.into();
                keyed.move_active(true);
                keyed.max_time = "10m".to_string();
                let route = state.active_route_mut().assured("a route exists");
                route.select_relay(&node(ModelKind::Relay, "keyed"));
                route.inherit = InheritDraft::All;
                route.flush = FlushDraft::Immediate;
            });
            let submission = signals.submission().assured("the keyed draft is complete");
            assert!(
                submission.presentation.contains(form.statement),
                "{}",
                submission.presentation
            );
            assert!(
                submission.presentation.contains(form.keys),
                "{}",
                submission.presentation
            );
            let CreateDispatch::Command(command) = submission.dispatch else {
                panic!("processor creation must use the command dispatcher");
            };
            assert_eq!(command.domain, Some(domain.clone()));

            let elsewhere = DomainName::parse("elsewhere").assured("valid domain");
            signals.change_scope(Some(elsewhere));
            let changed = draft.get_untracked();
            let keyed = changed.keyed().assured("a keyed form keeps its keys");
            assert_eq!(
                keyed.active_expression().map(String::as_str),
                Some(id_expression)
            );
            assert_eq!(keyed.max_time, "10m");
            assert!(changed.current_first_input().is_none());
            assert!(signals.submission().is_err());
        }
    });
}

#[test]
fn a_corridor_placement_asks_for_members_and_renders_their_ordered_rows() {
    use super::placement_draft::{CorridorSide, MemberChange, MemberMove, PlacementCoverage};

    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let placement = CreateKind::Model(ModelKind::Placement);
        let signals = CreateSignals::new();
        signals.open(placement, Some(scope.clone()), "global-create-button");
        assert_eq!(
            open_form_controls(signals, placement),
            vec![ChoiceControl::PlacementPolicy],
            "a domain-wide rule asks for no members"
        );
        assert_eq!(
            signals
                .choice_query(ChoiceControl::PlacementPolicy)
                .assured("policies need no dependency")
                .page_size,
            100,
            "every policy fits the first page"
        );

        signals
            .placement
            .update(|draft| draft.coverage = PlacementCoverage::Corridor);
        assert_eq!(
            open_form_controls(signals, placement),
            vec![
                ChoiceControl::PlacementPolicy,
                ChoiceControl::PlacementFromMember,
                ChoiceControl::PlacementToMember,
            ]
        );
        for control in [
            ChoiceControl::PlacementFromMember,
            ChoiceControl::PlacementToMember,
        ] {
            let query = signals
                .choice_query(control)
                .assured("a captured domain asks for members");
            assert_eq!(query.target, ChoiceTarget::PlacementMember);
            assert_eq!(query.dependencies.len(), 1);
            assert_eq!(
                query.dependencies[0].value,
                ChoiceValue::Domain(scope.clone())
            );
        }

        let input = ChoiceValue::Model(node(ModelKind::Relay, "input"));
        let normalize = ChoiceValue::Model(node(ModelKind::Junction, "normalize"));
        let publish = ChoiceValue::Model(node(ModelKind::Emitter, "publish"));
        select_choice(signals, ChoiceControl::PlacementFromMember, input.clone());
        select_choice(
            signals,
            ChoiceControl::PlacementFromMember,
            normalize.clone(),
        );
        select_choice(signals, ChoiceControl::PlacementToMember, publish.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::PlacementFromMember,
            &input
        ));
        assert!(selected_choice(
            signals,
            ChoiceControl::PlacementToMember,
            &publish
        ));
        assert!(
            !selected_choice(signals, ChoiceControl::PlacementToMember, &input),
            "each side keeps its own members"
        );

        let dialog = CreateDialog(
            CreateDialogProps::builder()
                .signals(signals)
                .active_domain(RwSignal::new(Some(scope.clone())))
                .connection_state(RwSignal::new(super::super::ConsoleConnectionState::Waiting))
                .session_generation(RwSignal::new(1))
                .request_tx(RwSignal::new(None))
                .submit(super::ignore_test_submission)
                .read_labels(super::ignore_test_label_read())
                .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                .build(),
        );
        any_spawner::Executor::poll_local();
        let html = dialog.to_html();
        for control in [
            "create-placement-coverage",
            "create-placement-from",
            "create-placement-to",
            "create-placement-from-members",
            "create-placement-to-members",
            "Move input down",
            "Move normalize up",
            "Remove publish",
        ] {
            assert!(html.contains(control), "{control} must render");
        }

        signals.placement.update(|draft| {
            draft.name = "corridor".to_string();
            draft.change_member(
                CorridorSide::From,
                1,
                MemberChange::Move(MemberMove::Earlier),
            );
        });
        let built = signals
            .placement
            .get_untracked()
            .build()
            .assured("a complete corridor builds");
        assert_eq!(
            built
                .to_canonical_plexus()
                .assured("a placement renders canonical Plexus"),
            "CREATE PLACEMENT corridor FROM normalize, input TO publish NEUTRAL;",
            "the moved member leads the FROM side"
        );

        signals.change_scope(Some(DomainName::parse("refunds").assured("valid domain")));
        assert!(signals.placement.get_untracked().has_changed_members());
        assert!(!selected_choice(
            signals,
            ChoiceControl::PlacementFromMember,
            &input
        ));
        select_choice(signals, ChoiceControl::PlacementFromMember, input.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::PlacementFromMember,
            &input
        ));
    });
}

#[test]
fn the_graph_place_action_replaces_the_draft_with_a_corridor_in_its_domain() {
    use super::placement_draft::{CorridorSide, PlacementCoverage};

    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let scope = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        signals
            .placement
            .update(|draft| draft.name = "retained".to_string());
        signals.open_placement_from(
            scope.clone(),
            ModelName::parse("normalize").assured("valid name"),
            "graph-search",
        );
        let draft = signals.placement.get_untracked();
        assert_eq!(draft.coverage, PlacementCoverage::Corridor);
        assert_eq!(draft.name, "", "the action starts a new draft");
        assert!(draft.selects_member(CorridorSide::From, &node(ModelKind::Junction, "normalize")));
        assert!(draft.members(CorridorSide::To).is_empty());
        assert_eq!(
            signals.open.get_untracked(),
            Some(CreateKind::Model(ModelKind::Placement))
        );
        assert_eq!(signals.captured_domain.get_untracked(), Some(scope));
    });
}

#[test]
fn the_parametrizer_form_offers_every_partition_declaration() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        let active_domain = RwSignal::new(Some(domain.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(active_domain)
                    .connection_state(connection_state)
                    .session_generation(generation)
                    .request_tx(request_tx)
                    .submit(super::ignore_test_submission)
                    .read_labels(super::ignore_test_label_read())
                    .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                    .build(),
            );
            any_spawner::Executor::poll_local();
            dialog.to_html()
        };

        signals.open(
            CreateKind::Model(ModelKind::Parametrizer),
            Some(domain),
            "global-create-button",
        );
        signals.structured.update(|drafts| {
            drafts.parametrizer.name = "by_tenant".to_string();
            drafts
                .parametrizer
                .select_schema(&node(ModelKind::Schema, "tenant_key"));
            drafts.parametrizer.ttl = "5m".to_string();
            drafts.parametrizer.max_branches = "8".to_string();
        });
        let form = render();
        assert!(
            form.contains("create-partitions-options"),
            "the partition declarations are offered as one choice"
        );
        for choice in [
            "data-value=\"&lt;count&gt;\"",
            "data-value=\"INHERITED\"",
            "data-value=\"&lt;count&gt; INHERITED\"",
        ] {
            assert!(form.contains(choice), "{choice} must be offered");
        }
        assert!(
            form.contains("create-partitions\""),
            "a new draft writes its partition count"
        );
        assert!(
            form.contains(
                "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 8 EVICT LRU;"
            ),
            "the single partition a new draft declares is left out of the preview"
        );
    });
}

#[test]
fn the_parametrizer_form_checks_only_a_count_its_declaration_writes() {
    use nervix_models::ParametrizerPartitionsKind;

    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let domain = DomainName::parse("orders").assured("valid domain");
        let signals = CreateSignals::new();
        let active_domain = RwSignal::new(Some(domain.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        let render = || {
            let dialog = CreateDialog(
                CreateDialogProps::builder()
                    .signals(signals)
                    .active_domain(active_domain)
                    .connection_state(connection_state)
                    .session_generation(generation)
                    .request_tx(request_tx)
                    .submit(super::ignore_test_submission)
                    .read_labels(super::ignore_test_label_read())
                    .known_label_targets(leptos::prelude::Signal::derive(Vec::new))
                    .build(),
            );
            any_spawner::Executor::poll_local();
            dialog.to_html()
        };
        let refusal = || {
            signals
                .submission()
                .err()
                .verified("each draft checked for a refusal declares more partitions than branches")
                .current_context()
                .to_string()
        };

        signals.open(
            CreateKind::Model(ModelKind::Parametrizer),
            Some(domain),
            "global-create-button",
        );
        signals.structured.update(|drafts| {
            drafts.parametrizer.name = "by_tenant".to_string();
            drafts
                .parametrizer
                .select_schema(&node(ModelKind::Schema, "tenant_key"));
            drafts.parametrizer.ttl = "5m".to_string();
            drafts.parametrizer.partitions = "8".to_string();
            drafts.parametrizer.max_branches = "4".to_string();
        });
        assert_eq!(
            refusal(),
            "Maximum branches must be at least the partition count, 8"
        );

        signals.structured.update(|drafts| {
            drafts.parametrizer.partitions_kind = ParametrizerPartitionsKind::Inherited;
        });
        let inherited = render();
        assert!(
            !inherited.contains("create-partitions\""),
            "an inherited count is observed after the commit, never typed"
        );
        assert!(
            inherited.contains(
                "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX \
                 BRANCHES 4 EVICT LRU;"
            ),
            "the observed count is checked against the maximum only once it is known"
        );
        signals
            .structured
            .update(|drafts| drafts.parametrizer.partitions = "four".to_string());
        assert!(
            signals.submission().is_ok(),
            "a count the inherited declaration does not write cannot refuse it"
        );

        signals.structured.update(|drafts| {
            drafts.parametrizer.partitions = "8".to_string();
            drafts.parametrizer.partitions_kind = ParametrizerPartitionsKind::InheritedGrouped;
        });
        let grouped = render();
        assert!(
            grouped.contains("create-partitions\""),
            "a grouped declaration writes its count"
        );
        assert_eq!(
            refusal(),
            "Maximum branches must be at least the partition count, 8"
        );
        signals
            .structured
            .update(|drafts| drafts.parametrizer.partitions = "4".to_string());
        assert!(render().contains(
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 INHERITED MAX \
             BRANCHES 4 EVICT LRU;"
        ));

        signals.structured.update(|drafts| {
            drafts.parametrizer.partitions_kind = ParametrizerPartitionsKind::Direct;
        });
        assert!(render().contains(
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 4 \
             EVICT LRU;"
        ));
    });
}
