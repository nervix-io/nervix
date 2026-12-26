//! Rendering and typed-choice contracts for the emitter form.
//!
//! Layer: test harness, outside product layer order.
//! - **Owns.** Checks that every current declaration is editable and dependency changes fence choices.
//! - **Depends on.** Leptos rendering, the current form and the public choice vocabulary.
//! - **Must not know.** Runtime publishing or external transport clients.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns visual emitter form tests")
)]

use leptos::prelude::*;
use meticulous::ResultExt as _;
use nervix_client_wire::{ChoiceTarget, ChoiceValue};
use nervix_models::{
    DomainName, EmitterEntityCapabilities, EmitterEntityKind, FieldName, HttpEmitterEntity,
    ModelKind, ModelName, NodeRef, PrometheusEmitterEntity, PrometheusHistogramBuckets,
    PrometheusMetricKind,
};

use super::{
    ChoiceControl, CreateDialog, CreateDialogProps, CreateKind, CreateSignals,
    emitter_destination_draft::{EmitterDestinationDraft, MetricChoice},
    emitter_draft::BodyChoice,
    emitter_envelope_draft::ValueDraft,
    ingestor_route_draft::InheritDraft,
    select_choice,
};

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("the fixture names are valid"),
    )
}

#[test]
fn every_declared_emitter_renders_its_entity_options_body_modes_and_policies() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let domain = DomainName::parse("orders").assured("valid domain");
        let active_domain = RwSignal::new(Some(domain.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        signals.open(
            CreateKind::Model(ModelKind::Emitter),
            Some(domain),
            "global-create-button",
        );
        for kind in EmitterEntityKind::all() {
            signals.emitter.update(|draft| draft.choose_kind(kind));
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
            let rendered = dialog.to_html();
            assert!(
                !rendered.contains("This declared entity option has no visual editor"),
                "{}",
                kind.phrase()
            );
            for control in [
                "create-emitter-input",
                "create-emitter-attachment",
                "create-emitter-collect",
                "create-emitter-state",
                "create-emitter-construction",
                "create-emitter-flush",
                "create-error-arm-add",
            ] {
                assert!(rendered.contains(control), "{}: {control}", kind.phrase());
            }
            let capabilities = EmitterEntityCapabilities::of(kind);
            if !capabilities.publishing_modes.is_empty() {
                for control in ["create-emitter-retry-backoff", "create-emitter-retry-max"] {
                    assert!(rendered.contains(control), "{}: {control}", kind.phrase());
                }
            } else {
                assert!(
                    !rendered.contains("create-emitter-retry-backoff"),
                    "{} declares no publishing modes",
                    kind.phrase()
                );
            }
            for option in capabilities.options {
                assert!(
                    rendered.contains(option.keywords),
                    "{}: {}",
                    kind.phrase(),
                    option.keywords
                );
            }
            for mode in capabilities.publishing_modes {
                assert!(
                    rendered.contains(&format!("data-mode=\"{}\"", mode.kind.label())),
                    "{}: {}",
                    kind.phrase(),
                    mode.kind.label()
                );
            }
            if capabilities.batch.is_available() {
                assert!(
                    rendered.contains("create-emitter-batch-enabled"),
                    "{}",
                    kind.phrase()
                );
            }
            if capabilities.writes_headers() {
                assert!(
                    rendered.contains("create-emitter-add-invocation"),
                    "{}",
                    kind.phrase()
                );
            }
        }
    });
}

#[test]
fn emitter_questions_keep_output_schema_inputs_and_all_branch_dependencies_separate() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let domain = DomainName::parse("orders").assured("valid domain");
        signals.open(
            CreateKind::Model(ModelKind::Emitter),
            Some(domain),
            "global-create-button",
        );
        signals
            .emitter
            .update(|draft| draft.choose_kind(EmitterEntityKind::Http(HttpEmitterEntity::Request)));
        select_choice(
            signals,
            ChoiceControl::EmitterReference,
            ChoiceValue::Model(node(ModelKind::Client, "api")),
        );
        select_choice(
            signals,
            ChoiceControl::EmitterInputRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "first")),
        );
        signals.emitter.update(|draft| draft.add_input());
        let inputs = signals
            .choice_query(ChoiceControl::EmitterInputRelay)
            .assured("additional inputs have a first input dependency");
        assert_eq!(inputs.target, ChoiceTarget::EmitterCompatibleInputRelay);
        select_choice(
            signals,
            ChoiceControl::EmitterInputRelay,
            ChoiceValue::Model(node(ModelKind::Relay, "second")),
        );
        let state = signals
            .choice_query(ChoiceControl::EmitterStateRelay)
            .assured("state sees every input");
        assert_eq!(state.dependencies.len(), 3);
        assert_eq!(state.target, ChoiceTarget::EmitterMaterializedRelay);
        let codec = signals
            .choice_query(ChoiceControl::EmitterCodec)
            .assured("output encoding is independent of the input schema");
        assert_eq!(codec.dependencies.len(), 1);
        select_choice(
            signals,
            ChoiceControl::EmitterCodec,
            ChoiceValue::Model(node(ModelKind::Codec, "encoder")),
        );
        select_choice(
            signals,
            ChoiceControl::EmitterOutputField,
            ChoiceValue::Field(FieldName::parse("body").assured("valid field")),
        );
        signals.emitter.update(|draft| {
            draft.inherit = InheritDraft::Fields(Vec::new());
            draft
                .inherit
                .add_field(FieldName::parse("secret").assured("valid field"));
            draft.inherit.set_leak(0, true);
        });
        assert_eq!(
            signals.emitter.get_untracked().inherit.leak_at(0),
            Some(true)
        );
        select_choice(
            signals,
            ChoiceControl::EmitterCodec,
            ChoiceValue::Model(node(ModelKind::Codec, "other_encoder")),
        );
        assert!(
            signals.emitter.get_untracked().assignments[0]
                .field
                .as_ref()
                .is_some_and(|field| !field.is_current())
        );
        signals
            .emitter
            .update(|draft| draft.choose_body(BodyChoice::WithoutBody));
        assert!(signals.emitter.get_untracked().assignments.is_empty());
        assert_eq!(signals.emitter.get_untracked().inherit, InheritDraft::None);
        signals.emitter.update(|draft| {
            draft.active_input = 0;
            draft.select_input(&node(ModelKind::Relay, "replacement"));
        });
        assert!(
            signals.emitter.get_untracked().inputs[1]
                .current_relay()
                .is_none()
        );
    });
}

#[test]
fn prometheus_exposition_histogram_renders_buckets_and_validates_draft() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let domain = DomainName::parse("shop").assured("valid domain");
        let active_domain = RwSignal::new(Some(domain.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(1);
        let request_tx = RwSignal::new(None);
        signals.open(
            CreateKind::Model(ModelKind::Emitter),
            Some(domain),
            "global-create-button",
        );
        signals.emitter.update(|draft| {
            draft.choose_kind(EmitterEntityKind::Prometheus(
                PrometheusEmitterEntity::Exposition,
            ));
            draft.destination.metric_kind = Some(MetricChoice::Counter);
        });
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
        assert!(!render().contains("create-emitter-metric-buckets"));

        signals.emitter.update(|draft| {
            draft.destination.metric_kind = Some(MetricChoice::Histogram);
        });
        assert!(render().contains("create-emitter-metric-buckets"));
    });

    let base_draft = |buckets: &str| {
        let mut draft = EmitterDestinationDraft {
            kind: Some(EmitterEntityKind::Prometheus(
                PrometheusEmitterEntity::Exposition,
            )),
            ..EmitterDestinationDraft::default()
        };
        draft.select_reference(&node(ModelKind::Endpoint, "metrics_ep"));
        draft.metric_name = "latency_seconds".to_owned();
        draft.metric_help = Some("Request latency".to_owned());
        draft.metric_kind = Some(MetricChoice::Histogram);
        draft.metric_buckets = buckets.to_owned();
        draft.max_series = "128".to_owned();
        draft.values = vec![ValueDraft {
            name: "value".to_owned(),
            expression: "input.elapsed".to_owned(),
        }];
        draft
    };

    let built = base_draft("0.005, 0.1, 1, 10")
        .build()
        .expect("valid histogram draft builds");
    match built {
        nervix_models::EmitterEntity::Prometheus(nervix_models::PrometheusEmitter::Exposition(
            exposition,
        )) => {
            assert_eq!(
                exposition.metric.kind,
                PrometheusMetricKind::Histogram {
                    buckets: PrometheusHistogramBuckets::parse(vec![0.005, 0.1, 1.0, 10.0])
                        .expect("valid buckets"),
                }
            );
        }
        other => panic!("expected Prometheus exposition emitter, got {other:?}"),
    }

    for invalid in ["", "   ", "0.1, , 1", "1, 1", "2, 1", "+Inf", "NaN", "abc"] {
        assert!(
            base_draft(invalid).build().is_err(),
            "invalid histogram buckets '{invalid}' must be rejected"
        );
    }
}
