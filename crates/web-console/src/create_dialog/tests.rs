//! Form state and rendering tests for the visual create dialog.
//!
//! Layer: edges.
//!
//! - **Owns.** Direct tests of create form state, choices, and rendering.
//! - **Depends on.** Browser draft Models and presentation components.
//! - **Must not know.** Connector execution or cluster placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::{GetUntracked as _, Owner, RenderHtml as _, RwSignal, Set as _, Update as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    Choice, ChoiceOutcome, ChoicePresentation, ChoiceStatus, ChoiceTarget, ChoiceValue,
    DomainPaceChoice,
};
use nervix_models::{
    AvroType, CborType, DomainName, FieldName, JsonType, MaterializedRelayState, ModelKind,
    ModelName, NodeRef, PlacementPolicy, RelayName, ScalarKind, SchemaName,
    SubscriptionDeliveryBehavior, WireSchemaStrictness,
};

use super::{
    super::{ConsoleRequest, request_handoff::request_handoff},
    ChoiceControl, ChoiceGroup, ChoiceGroupProps, ChoiceLoad, ChoiceRequestContext, CreateDialog,
    CreateDialogProps, CreateDispatch, CreateDraftError, CreateKind, CreateMenu, CreateMenuProps,
    CreateProgress, CreateSignals, CreateSubmission, DomainDraft, ResourceDraft, SelectedReference,
    UserDraft, open_form_controls, request_choices,
    schema_draft::{SchemaFieldDraft, SchemaTypeDraft, WireFieldDraft, WireFieldType},
    select_choice, selected_choice,
};

fn domain(name: &str) -> DomainName {
    DomainName::parse(name).assured("the test domain names are valid")
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("the test names are valid"),
    )
}

fn command_query(submission: &CreateSubmission) -> &str {
    let CreateDispatch::Command(command) = &submission.dispatch else {
        panic!("the submission runs on the durable command path");
    };
    &command.query
}

fn command_domain(submission: &CreateSubmission) -> Option<&DomainName> {
    let CreateDispatch::Command(command) = &submission.dispatch else {
        panic!("the submission runs on the durable command path");
    };
    command.domain.as_ref()
}

fn outcome(value: ChoiceValue, label: &str) -> ChoiceOutcome {
    ChoiceOutcome {
        status: ChoiceStatus::Ready,
        choices: vec![Choice {
            value,
            presentation: ChoicePresentation {
                label: label.to_string(),
                detail: None,
                group: None,
            },
        }],
        page_cursor: None,
    }
}

#[test]
fn typed_drafts_render_the_canonical_statements_the_dispatcher_sends() {
    let domain_draft = DomainDraft {
        name: "orders".to_string(),
        if_not_exists: true,
        ..DomainDraft::default()
    };
    let submission = domain_draft
        .submission(nervix_models::EntityLabels::default())
        .assured("the domain draft is valid");
    assert_eq!(
        command_query(&submission),
        "CREATE IF NOT EXISTS UNPACED DOMAIN orders;"
    );

    let resource = ResourceDraft {
        name: "bundle".to_string(),
        if_not_exists: false,
    };
    let scope = domain("orders");
    let submission = resource
        .submission(Some(scope.clone()), nervix_models::EntityLabels::default())
        .assured("the resource draft and scope are valid");
    assert_eq!(command_query(&submission), "CREATE RESOURCE bundle;");
    assert_eq!(command_domain(&submission), Some(&scope));
}

#[test]
fn a_domain_wide_placement_keeps_its_scope_policy_and_full_width_rank() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let scope = domain("orders");
        signals.open(
            CreateKind::Model(ModelKind::Placement),
            Some(scope.clone()),
            "trigger",
        );
        signals.placement.update(|draft| {
            draft.name = "whole_domain".to_owned();
            draft.policy = PlacementPolicy::PreferColocation;
            draft.rank = u64::MAX.to_string();
            draft.if_not_exists = true;
        });
        let submitted = signals
            .submission()
            .assured("the placement draft is complete");
        assert_eq!(command_domain(&submitted), Some(&scope));
        assert_eq!(
            command_query(&submitted),
            format!(
                "CREATE IF NOT EXISTS PLACEMENT whole_domain DOMAIN WIDE PREFER COLOCATION RANK \
                 {};",
                u64::MAX
            )
        );
        signals
            .placement
            .update(|draft| draft.rank = "0".to_owned());
        assert!(signals.submission().is_err());
        signals.placement.update(|draft| draft.rank = String::new());
        assert_eq!(
            command_query(&signals.submission().assured("rank is optional")),
            "CREATE IF NOT EXISTS PLACEMENT whole_domain DOMAIN WIDE PREFER COLOCATION;"
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Placement)),
            [ChoiceControl::PlacementPolicy]
        );
    });
}

#[test]
fn credential_presentation_is_masked_while_the_submitted_statement_keeps_the_secret() {
    let user = UserDraft {
        name: "operator".to_string(),
        password: "it's-secret".to_string(),
        if_not_exists: false,
    };
    let submission = user
        .submission(nervix_models::EntityLabels::default())
        .assured("the user draft is valid");
    assert!(command_query(&submission).contains("it's-secret"));
    assert!(!submission.presentation.contains("it's-secret"));
    assert_eq!(
        submission.presentation,
        "CREATE USER operator WITH PASSWORD '********';"
    );
}

#[test]
fn a_resource_requires_the_scope_captured_when_the_dialog_opened() {
    let resource = ResourceDraft {
        name: "bundle".to_string(),
        if_not_exists: false,
    };
    let error = resource
        .submission(None, nervix_models::EntityLabels::default())
        .expect_err("resource creation needs a selected domain");
    assert_eq!(
        error.current_context(),
        &CreateDraftError::ResourceDomainRequired
    );
}

#[test]
fn independent_choice_controls_discard_older_drafts_and_session_generations() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Relay),
            Some(domain("orders")),
            "trigger",
        );
        let revision = signals.revision.get_untracked();
        let pace_context = ChoiceRequestContext {
            control: ChoiceControl::RelaySchema,
            draft_revision: revision,
            session_generation: 7,
            append: false,
        };
        let placement_context = ChoiceRequestContext {
            control: ChoiceControl::RelayParametrizer,
            ..pace_context
        };
        let pace = signals.choice_signals(ChoiceControl::RelaySchema).load;
        let placement = signals
            .choice_signals(ChoiceControl::RelayParametrizer)
            .load;

        signals.apply_choice(
            placement_context,
            7,
            outcome(
                ChoiceValue::Model(node(ModelKind::Parametrizer, "tenant")),
                "tenant",
            ),
        );
        signals.apply_choice(
            pace_context,
            7,
            outcome(
                ChoiceValue::Model(node(ModelKind::Schema, "event")),
                "event",
            ),
        );
        assert!(matches!(
            pace.get_untracked(),
            ChoiceLoad::Ready { choices, .. } if choices[0].presentation.label == "event"
        ));
        assert!(matches!(
            placement.get_untracked(),
            ChoiceLoad::Ready { choices, .. } if choices[0].presentation.label == "tenant"
        ));

        signals.edit();
        signals.apply_choice(
            pace_context,
            7,
            outcome(
                ChoiceValue::Model(node(ModelKind::Schema, "revised")),
                "revised",
            ),
        );
        signals.apply_choice(
            ChoiceRequestContext {
                draft_revision: signals.revision.get_untracked(),
                ..placement_context
            },
            8,
            outcome(
                ChoiceValue::Model(node(ModelKind::Parametrizer, "region")),
                "region",
            ),
        );
        assert!(matches!(
            pace.get_untracked(),
            ChoiceLoad::Ready { choices, .. } if choices[0].presentation.label == "event"
        ));
        assert!(matches!(
            placement.get_untracked(),
            ChoiceLoad::Ready { choices, .. } if choices[0].presentation.label == "tenant"
        ));
    });
}

#[test]
fn a_reply_fills_only_a_control_of_the_open_form() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Relay),
            Some(domain("orders")),
            "trigger",
        );
        let context = |control| ChoiceRequestContext {
            control,
            draft_revision: signals.revision.get_untracked(),
            session_generation: 1,
            append: false,
        };
        let relay = ChoiceValue::Model(node(ModelKind::Relay, "orders"));
        signals.apply_choice(
            context(ChoiceControl::SubscriptionRelay),
            1,
            outcome(relay.clone(), "orders"),
        );
        assert_eq!(
            signals
                .choice_signals(ChoiceControl::SubscriptionRelay)
                .load
                .get_untracked(),
            ChoiceLoad::Waiting
        );
        let schema = ChoiceValue::Model(node(ModelKind::Schema, "order_record"));
        signals.apply_choice(
            context(ChoiceControl::RelaySchema),
            1,
            outcome(schema, "order_record"),
        );
        assert!(matches!(
            signals
                .choice_signals(ChoiceControl::RelaySchema)
                .load
                .get_untracked(),
            ChoiceLoad::Ready { .. }
        ));

        signals.open(CreateKind::Subscription, Some(domain("orders")), "trigger");
        signals.apply_choice(
            context(ChoiceControl::SubscriptionRelay),
            1,
            outcome(relay, "orders"),
        );
        assert!(matches!(
            signals
                .choice_signals(ChoiceControl::SubscriptionRelay)
                .load
                .get_untracked(),
            ChoiceLoad::Ready { .. }
        ));
    });
}

#[test]
fn a_finished_attempt_requires_an_edit_before_it_can_be_submitted_again() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(CreateKind::Resource, None, "trigger");
        let (attempt, revision) = signals.begin_submission(true);
        assert!(signals.progress.get_untracked().blocks_repeat_submit());

        signals.queued_transaction(attempt, revision, 1);
        assert_eq!(
            signals.progress.get_untracked(),
            CreateProgress::QueuedTransaction { position: 1 }
        );
        assert!(signals.progress.get_untracked().blocks_repeat_submit());

        signals.edit();
        assert_eq!(signals.progress.get_untracked(), CreateProgress::Editing);
        assert!(!signals.progress.get_untracked().blocks_repeat_submit());
    });
}

#[test]
fn reopening_a_pending_create_keeps_its_family_draft_scope_and_outcome() {
    Owner::new().with(|| {
        for connected in [true, false] {
            let signals = CreateSignals::new();
            let kind = CreateKind::Resource;
            let scope = domain("orders");
            signals.open(kind, Some(scope.clone()), "trigger");
            signals
                .resource
                .update(|draft| draft.name = "bundle".to_string());
            let (attempt, revision) = signals.begin_submission(connected);
            let pending = signals.progress.get_untracked();
            // Native owner tests have no DOM trigger to restore focus to.
            signals.return_focus.set(None);
            signals.close();
            assert_eq!(signals.open.get_untracked(), None);
            assert_eq!(signals.progress.get_untracked(), pending);

            signals.open(CreateKind::User, Some(domain("elsewhere")), "other-trigger");
            assert_eq!(signals.open.get_untracked(), Some(kind));
            assert_eq!(signals.progress.get_untracked(), pending);
            assert_eq!(signals.captured_domain.get_untracked(), Some(scope.clone()));
            assert_eq!(signals.resource.get_untracked().name, "bundle");
            signals.change_scope(Some(domain("elsewhere")));
            assert_eq!(signals.captured_domain.get_untracked(), Some(scope));
            assert_eq!(signals.progress.get_untracked(), pending);
            assert!(signals.completed(attempt, revision));
            assert_eq!(signals.progress.get_untracked(), CreateProgress::Completed);
        }
    });
}

#[test]
fn contextual_open_actions_cannot_replace_a_pending_create_draft() {
    Owner::new().with(|| {
        for connected in [true, false] {
            let signals = CreateSignals::new();
            let kind = CreateKind::Subscription;
            let scope = domain("orders");
            let relay = RelayName::parse("orders_in").assured("valid relay name");
            signals.open_subscription(scope.clone(), relay, "graph-search");
            let draft = signals.subscription.get_untracked();
            let next_name = signals.next_subscription_name.get_untracked();
            let (attempt, revision) = signals.begin_submission(connected);
            let pending = signals.progress.get_untracked();
            signals.return_focus.set(None);
            signals.close();

            signals.open_placement_from(
                domain("elsewhere"),
                ModelName::parse("other").assured("valid model name"),
                "graph-search",
            );
            assert_eq!(signals.open.get_untracked(), Some(kind));
            assert_eq!(signals.progress.get_untracked(), pending);
            signals.open_subscription(
                domain("elsewhere"),
                RelayName::parse("another").assured("valid relay name"),
                "graph-search",
            );
            assert_eq!(signals.subscription.get_untracked(), draft);
            assert_eq!(signals.next_subscription_name.get_untracked(), next_name);
            assert_eq!(signals.captured_domain.get_untracked(), Some(scope));
            assert_eq!(signals.progress.get_untracked(), pending);
            assert!(signals.completed(attempt, revision));
        }
    });
}

#[test]
fn a_pending_create_cannot_move_scope_or_invalidate_its_references() {
    Owner::new().with(|| {
        for connected in [true, false] {
            let signals = CreateSignals::new();
            let scope = domain("orders");
            signals.open(
                CreateKind::Model(ModelKind::Relay),
                Some(scope.clone()),
                "trigger",
            );
            signals.relay.update(|draft| {
                draft.name = "orders_in".to_string();
                draft.select_schema(&node(ModelKind::Schema, "record"));
            });
            let draft = signals.relay.get_untracked();
            let (attempt, revision) = signals.begin_submission(connected);
            let pending = signals.progress.get_untracked();

            signals.change_scope(Some(domain("elsewhere")));

            assert_eq!(signals.captured_domain.get_untracked(), Some(scope));
            assert_eq!(signals.relay.get_untracked(), draft);
            assert_eq!(signals.revision.get_untracked(), revision);
            assert_eq!(signals.progress.get_untracked(), pending);
            signals.failed(attempt, revision, "refused".to_string());
            assert_eq!(
                signals.progress.get_untracked(),
                CreateProgress::Failed("refused".to_string())
            );
        }
    });
}

#[test]
fn a_new_form_after_a_pending_create_finishes_ignores_the_previous_outcome() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(CreateKind::Domain, None, "trigger");
        let (attempt, revision) = signals.begin_submission(true);
        assert!(signals.completed(attempt, revision));

        signals.open(CreateKind::User, None, "other-trigger");
        assert_eq!(signals.open.get_untracked(), Some(CreateKind::User));
        signals.failed(attempt, revision, "late reply".to_string());
        assert_eq!(signals.progress.get_untracked(), CreateProgress::Editing);
        assert!(!signals.completed(attempt, revision));
    });
}

#[test]
fn submission_state_changes_only_for_the_active_attempt() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(CreateKind::User, None, "trigger");
        let (attempt, revision) = signals.begin_submission(true);
        assert_eq!(signals.progress.get_untracked().label(), "Submitting");

        assert!(!signals.completed(0, revision));
        signals.queued_reconnect(0, revision);
        assert_eq!(signals.progress.get_untracked(), CreateProgress::Submitting);

        signals.connection_lost();
        assert_eq!(
            signals.progress.get_untracked().label(),
            "Queued until reconnect"
        );
        signals.queued_reconnect(attempt, revision);
        assert!(signals.completed(attempt, revision));
        assert_eq!(signals.progress.get_untracked().label(), "Completed");

        signals.queued_transaction(attempt, revision, 2);
        assert_eq!(
            signals.progress.get_untracked().label(),
            "Queued in transaction · position 2"
        );
    });
}

#[test]
fn choice_outcomes_keep_missing_stale_and_failed_states_distinct() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(CreateKind::Domain, None, "trigger");
        let pace = signals.choice_signals(ChoiceControl::DomainPace).load;
        let revision = signals.revision.get_untracked();
        let context = ChoiceRequestContext {
            control: ChoiceControl::DomainPace,
            draft_revision: revision,
            session_generation: 3,
            append: false,
        };
        let outcome = |status, choices, page_cursor| ChoiceOutcome {
            status,
            choices,
            page_cursor,
        };
        signals.apply_choice(context, 3, outcome(ChoiceStatus::Ready, Vec::new(), None));
        assert_eq!(pace.get_untracked(), ChoiceLoad::Empty);

        let choice = |pace, label: &str| Choice {
            value: ChoiceValue::DomainPace(pace),
            presentation: ChoicePresentation {
                label: label.to_string(),
                detail: None,
                group: None,
            },
        };
        signals.apply_choice(
            context,
            3,
            outcome(
                ChoiceStatus::Ready,
                vec![choice(DomainPaceChoice::Unpaced, "UNPACED")],
                Some("next".to_string()),
            ),
        );
        signals.apply_choice(
            ChoiceRequestContext {
                append: true,
                ..context
            },
            3,
            outcome(
                ChoiceStatus::Ready,
                vec![choice(DomainPaceChoice::Paced, "PACED")],
                None,
            ),
        );
        assert!(matches!(
            pace.get_untracked(),
            ChoiceLoad::Ready { choices, page_cursor: None } if choices.len() == 2
        ));

        for (status, expected) in [
            (
                ChoiceStatus::MissingContext,
                ChoiceLoad::MissingPrerequisite("Choose the fields this control depends on"),
            ),
            (ChoiceStatus::StaleContext, ChoiceLoad::StaleContext),
            (
                ChoiceStatus::LookupFailed,
                ChoiceLoad::Failed("Choices could not be loaded".to_string()),
            ),
        ] {
            signals.apply_choice(context, 3, outcome(status, Vec::new(), None));
            assert_eq!(pace.get_untracked(), expected);
        }
        signals.fail_choice(context, 3, "transport ended".to_string());
        assert_eq!(
            pace.get_untracked(),
            ChoiceLoad::Failed("transport ended".to_string())
        );
        signals.fail_choice(context, 4, "stale transport".to_string());
        assert_eq!(
            pace.get_untracked(),
            ChoiceLoad::Failed("transport ended".to_string())
        );
    });
}

#[test]
fn choice_states_render_hints_and_failures_with_their_own_presentation() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let load = signals.choice_signals(ChoiceControl::DomainPace).load;
        let request_tx = RwSignal::new(None);
        let session_generation = RwSignal::new(1);
        let render = || {
            ChoiceGroup(
                ChoiceGroupProps::builder()
                    .class_name("create-pace-options")
                    .label("Pace")
                    .control(ChoiceControl::DomainPace)
                    .signals(signals)
                    .request_tx(request_tx)
                    .session_generation(session_generation)
                    .build(),
            )
            .to_html()
        };

        load.set(ChoiceLoad::MissingPrerequisite("Choose a domain"));
        let missing = render();
        assert!(missing.contains("create-choice-missing"));
        assert!(missing.contains("Choose a domain"));

        load.set(ChoiceLoad::StaleContext);
        let stale = render();
        assert!(stale.contains("create-choice-stale"));
        assert!(stale.contains("create-choice-retry"));
        assert!(stale.contains("The form context changed"));

        load.set(ChoiceLoad::Failed(
            "Choices could not be loaded".to_string(),
        ));
        let failed = render();
        assert!(failed.contains("choice-failed"));
        assert!(failed.contains("role=\"alert\""));
        assert!(failed.contains("Choices could not be loaded"));
    });
}

/// Whether a rendered choice group's fieldset, which holds its search, its choices and its retry and
/// paging buttons, is disabled.
fn choice_group_disabled(markup: &str) -> bool {
    let start = markup
        .find("<fieldset")
        .assured("a choice group renders as one fieldset");
    let tag = &markup[start..];
    let end = tag.find('>').assured("the rendered fieldset tag is closed");
    tag[..end].contains("disabled")
}

#[test]
fn a_pending_attempt_disables_its_choice_controls_until_its_outcome_arrives() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(CreateKind::Domain, None, "trigger");
        let pace = |value, label: &str| Choice {
            value: ChoiceValue::DomainPace(value),
            presentation: ChoicePresentation {
                label: label.to_string(),
                detail: None,
                group: None,
            },
        };
        signals
            .choice_signals(ChoiceControl::DomainPace)
            .load
            .set(ChoiceLoad::Ready {
                choices: vec![
                    pace(DomainPaceChoice::Unpaced, "UNPACED"),
                    pace(DomainPaceChoice::Paced, "PACED"),
                ],
                page_cursor: Some("more-pace".to_string()),
            });
        let request_tx = RwSignal::new(None);
        let session_generation = RwSignal::new(1);
        let render = || {
            ChoiceGroup(
                ChoiceGroupProps::builder()
                    .class_name("create-pace-options")
                    .label("Pace")
                    .control(ChoiceControl::DomainPace)
                    .signals(signals)
                    .request_tx(request_tx)
                    .session_generation(session_generation)
                    .build(),
            )
            .to_html()
        };

        let editing = render();
        assert!(editing.contains("data-value=\"PACED\""));
        assert!(editing.contains("Load more"));
        assert!(!choice_group_disabled(&editing));

        let (attempt, revision) = signals.begin_submission(true);
        assert_eq!(signals.progress.get_untracked(), CreateProgress::Submitting);
        assert!(choice_group_disabled(&render()));

        signals.connection_lost();
        assert_eq!(
            signals.progress.get_untracked(),
            CreateProgress::QueuedReconnect
        );
        assert!(choice_group_disabled(&render()));

        assert!(signals.completed(attempt, revision));
        assert!(!choice_group_disabled(&render()));

        signals.edit();
        let (staged, staged_revision) = signals.begin_submission(false);
        assert!(choice_group_disabled(&render()));
        signals.queued_transaction(staged, staged_revision, 1);
        assert!(!choice_group_disabled(&render()));

        signals.edit();
        let (refused, refused_revision) = signals.begin_submission(true);
        assert!(choice_group_disabled(&render()));
        signals.failed(refused, refused_revision, "already exists".to_string());
        assert!(!choice_group_disabled(&render()));
    });
}

#[test]
fn paced_domain_and_password_validation_report_the_owning_field() {
    let mut draft = DomainDraft {
        name: "orders".to_string(),
        pace: DomainPaceChoice::Paced,
        period: "2s".to_string(),
        skew: "500ms".to_string(),
        ..DomainDraft::default()
    };
    let submission = draft
        .submission(nervix_models::EntityLabels::default())
        .assured("the paced domain draft is valid");
    assert!(command_query(&submission).contains("PACED"));
    assert!(command_query(&submission).contains("PERIOD 2s"));

    draft.period = "soon".to_string();
    assert_eq!(
        draft
            .submission(nervix_models::EntityLabels::default())
            .expect_err("an invalid period is rejected")
            .current_context(),
        &CreateDraftError::Period
    );
    draft.period = "2s".to_string();
    draft.skew = "later".to_string();
    assert_eq!(
        draft
            .submission(nervix_models::EntityLabels::default())
            .expect_err("an invalid skew is rejected")
            .current_context(),
        &CreateDraftError::Skew
    );

    let user = UserDraft {
        name: "operator".to_string(),
        password: String::new(),
        if_not_exists: false,
    };
    assert_eq!(
        user.submission(nervix_models::EntityLabels::default())
            .expect_err("an empty password is rejected")
            .current_context(),
        &CreateDraftError::PasswordRequired
    );
}

#[test]
fn choice_requests_preserve_control_context_and_report_unavailable_channels() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(CreateKind::Domain, None, "trigger");
        let pace = signals.choice_signals(ChoiceControl::DomainPace);
        pace.search.set("wall".to_string());
        let (sender, mut receiver) = request_handoff();
        let request_tx = RwSignal::new(Some(sender));
        request_choices(signals, ChoiceControl::DomainPace, request_tx, 8, false);
        let ConsoleRequest::Choice { request, context } = receiver
            .try_take()
            .assured("the choice channel remains open")
        else {
            panic!("the create dialog sends a typed choice request");
        };
        assert_eq!(request.target(), ChoiceTarget::DomainPace);
        assert_eq!(request.search(), "wall");
        assert!(request.dependencies().is_empty());
        assert_eq!(context.session_generation, 8);
        assert!(!context.append);

        pace.load.set(ChoiceLoad::Ready {
            choices: Vec::new(),
            page_cursor: Some("page-two".to_string()),
        });
        request_choices(signals, ChoiceControl::DomainPace, request_tx, 8, true);
        let ConsoleRequest::Choice { request, context } = receiver
            .try_take()
            .assured("the choice channel remains open")
        else {
            panic!("the create dialog sends a typed choice request");
        };
        assert_eq!(request.page_cursor(), Some("page-two"));
        assert!(context.append);

        signals.open(
            CreateKind::Model(ModelKind::Placement),
            Some(domain("orders")),
            "trigger",
        );
        request_choices(
            signals,
            ChoiceControl::PlacementPolicy,
            request_tx,
            8,
            false,
        );
        let ConsoleRequest::Choice { request, .. } = receiver
            .try_take()
            .assured("the choice channel remains open")
        else {
            panic!("the create dialog sends a typed choice request");
        };
        assert!(request.dependencies().is_empty());

        signals.open(CreateKind::Domain, None, "trigger");
        let unavailable = RwSignal::new(None);
        request_choices(signals, ChoiceControl::DomainPace, unavailable, 8, false);
        assert_eq!(
            pace.load.get_untracked(),
            ChoiceLoad::Failed("The session is not available".to_string())
        );

        let (closed_sender, closed_receiver) = request_handoff();
        drop(closed_receiver);
        request_choices(
            signals,
            ChoiceControl::DomainPace,
            RwSignal::new(Some(closed_sender)),
            8,
            false,
        );
        assert_eq!(
            pace.load.get_untracked(),
            ChoiceLoad::Failed("websocket command channel is closed".to_string())
        );

        pace.load.set(ChoiceLoad::Empty);
        request_choices(signals, ChoiceControl::DomainPace, request_tx, 8, true);
        assert!(receiver.try_take().is_none());
    });
}

#[test]
fn typed_choice_selection_updates_only_the_draft_its_control_edits() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        select_choice(
            signals,
            ChoiceControl::DomainPace,
            ChoiceValue::DomainPace(DomainPaceChoice::Paced),
        );
        select_choice(
            signals,
            ChoiceControl::PlacementPolicy,
            ChoiceValue::PlacementPolicy(PlacementPolicy::RequireColocation),
        );
        assert_eq!(signals.domain.get_untracked().pace, DomainPaceChoice::Paced);
        assert_eq!(
            signals.placement.get_untracked().policy,
            PlacementPolicy::RequireColocation
        );
        select_choice(
            signals,
            ChoiceControl::DomainPace,
            ChoiceValue::Domain(domain("orders")),
        );
        assert_eq!(signals.domain.get_untracked().pace, DomainPaceChoice::Paced);

        let schema = ChoiceValue::Model(node(ModelKind::Schema, "order_record"));
        select_choice(signals, ChoiceControl::RelaySchema, schema.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::RelaySchema,
            &schema
        ));
        assert!(!selected_choice(
            signals,
            ChoiceControl::BranchSchema,
            &schema
        ));
        assert!(
            signals
                .structured
                .get_untracked()
                .parametrizer
                .schema
                .is_none()
        );

        let parametrizer = ChoiceValue::Model(node(ModelKind::Parametrizer, "by_tenant"));
        select_choice(
            signals,
            ChoiceControl::RelayParametrizer,
            parametrizer.clone(),
        );
        assert!(selected_choice(
            signals,
            ChoiceControl::RelayParametrizer,
            &parametrizer
        ));

        let relay = ChoiceValue::Model(node(ModelKind::Relay, "orders"));
        select_choice(signals, ChoiceControl::SubscriptionRelay, relay.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::SubscriptionRelay,
            &relay
        ));

        let field = ChoiceValue::Field(FieldName::parse("amount").assured("valid field"));
        select_choice(signals, ChoiceControl::SubscriptionField, field.clone());
        select_choice(signals, ChoiceControl::SubscriptionField, field.clone());
        assert_eq!(
            signals.subscription.get_untracked().filter,
            "input.amount input.amount"
        );
        assert!(!selected_choice(
            signals,
            ChoiceControl::SubscriptionField,
            &field
        ));
        select_choice(signals, ChoiceControl::RelaySchema, field);
        assert!(selected_choice(
            signals,
            ChoiceControl::RelaySchema,
            &schema
        ));
    });
}

#[test]
fn branch_scope_change_keeps_the_draft_and_requires_reselecting_its_schema() {
    Owner::new().with(|| {
        let first = domain("first");
        let second = domain("second");
        let schema = SchemaName::parse("tenant_key").assured("valid schema");
        let signals = CreateSignals::new();

        signals.change_scope(Some(first.clone()));
        assert_eq!(signals.captured_domain.get_untracked(), None);
        signals.open(CreateKind::Domain, None, "trigger");
        signals.change_scope(Some(first.clone()));
        assert_eq!(signals.captured_domain.get_untracked(), None);

        signals.open(
            CreateKind::Model(ModelKind::Parametrizer),
            Some(first.clone()),
            "trigger",
        );
        signals.structured.update(|drafts| {
            drafts.parametrizer.name = "by_tenant".to_string();
            drafts.parametrizer.schema = Some(SelectedReference::chosen(schema.clone()));
            drafts.parametrizer.ttl = "5m".to_string();
            drafts.parametrizer.max_branches = "1024".to_string();
        });
        signals.change_scope(Some(first.clone()));
        assert!(
            signals
                .structured
                .get_untracked()
                .parametrizer
                .schema
                .assured("the schema stays selected")
                .is_current()
        );

        signals.change_scope(Some(second.clone()));
        let retained = signals.structured.get_untracked().parametrizer;
        let retained_schema = retained.schema.assured("the schema stays selected");
        assert_eq!(retained_schema.name(), &schema);
        assert!(!retained_schema.is_current());
        assert_eq!(retained.ttl, "5m");
        assert_eq!(
            signals.captured_domain.get_untracked(),
            Some(second.clone())
        );

        signals.open(
            CreateKind::Model(ModelKind::Parametrizer),
            Some(first),
            "trigger",
        );
        assert_eq!(signals.captured_domain.get_untracked(), Some(second));
        assert_eq!(
            signals.structured.get_untracked().parametrizer.name,
            "by_tenant"
        );
    });
}

#[test]
fn relay_and_subscription_scope_changes_invalidate_their_references() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.open(
            CreateKind::Model(ModelKind::Relay),
            Some(domain("first")),
            "trigger",
        );
        signals.relay.update(|draft| {
            draft.select_schema(&node(ModelKind::Schema, "order_record"));
            draft.select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
        });
        signals.change_scope(Some(domain("second")));
        let relay = signals.relay.get_untracked();
        assert!(!relay.selects_schema(&node(ModelKind::Schema, "order_record")));
        assert!(!relay.selects_branch(&node(ModelKind::Parametrizer, "by_tenant")));

        signals.open_subscription(
            domain("first"),
            RelayName::parse("orders").assured("valid relay"),
            "trigger",
        );
        signals.change_scope(Some(domain("first")));
        assert!(
            signals
                .subscription
                .get_untracked()
                .current_relay()
                .is_some()
        );
        signals.change_scope(Some(domain("second")));
        assert!(
            signals
                .subscription
                .get_untracked()
                .current_relay()
                .is_none()
        );
        assert_eq!(
            signals
                .submission()
                .expect_err("the relay must be selected again")
                .current_context()
                .to_string(),
            "The selected relay belongs to a changed context; select it again"
        );
    });
}

#[test]
fn branch_schema_requests_bind_the_captured_domain_and_page_cursor() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let branch_schema = signals.choice_signals(ChoiceControl::BranchSchema);
        let (sender, mut receiver) = request_handoff();
        let request_tx = RwSignal::new(Some(sender));
        signals.open(CreateKind::Model(ModelKind::Parametrizer), None, "trigger");
        request_choices(signals, ChoiceControl::BranchSchema, request_tx, 9, false);
        assert_eq!(
            branch_schema.load.get_untracked(),
            ChoiceLoad::MissingPrerequisite("Select a domain before choosing a schema")
        );
        assert!(receiver.try_take().is_none());

        let scope = domain("orders");
        signals.change_scope(Some(scope.clone()));
        branch_schema.search.set("tenant".to_string());
        request_choices(signals, ChoiceControl::BranchSchema, request_tx, 9, false);
        let ConsoleRequest::Choice { request, context } = receiver
            .try_take()
            .assured("the schema picker requests a typed page")
        else {
            panic!("the schema picker must send a choice request");
        };
        assert_eq!(request.target(), ChoiceTarget::Schema);
        assert_eq!(request.search(), "tenant");
        assert_eq!(request.page_size(), 20);
        assert_eq!(request.dependencies()[0].value, ChoiceValue::Domain(scope));
        assert_eq!(context.control, ChoiceControl::BranchSchema);

        branch_schema.load.set(ChoiceLoad::Ready {
            choices: Vec::new(),
            page_cursor: Some("next-page".to_string()),
        });
        request_choices(signals, ChoiceControl::BranchSchema, request_tx, 9, true);
        let ConsoleRequest::Choice { request, context } = receiver
            .try_take()
            .assured("a page cursor requests the next schema page")
        else {
            panic!("the schema picker must send a choice request");
        };
        assert_eq!(request.page_cursor(), Some("next-page"));
        assert!(context.append);

        branch_schema.load.set(ChoiceLoad::Empty);
        request_choices(signals, ChoiceControl::BranchSchema, request_tx, 9, true);
        assert!(receiver.try_take().is_none());
    });
}

#[test]
fn relay_and_subscription_controls_ask_typed_questions_of_the_captured_domain() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let (sender, mut receiver) = request_handoff();
        let request_tx = RwSignal::new(Some(sender));
        let mut next_request = || {
            let ConsoleRequest::Choice { request, context } = receiver
                .try_take()
                .assured("the control sends a typed choice request")
            else {
                panic!("a control sends a choice request");
            };
            (request, context)
        };

        signals.open(CreateKind::Subscription, None, "trigger");
        for (control, reason) in [
            (
                ChoiceControl::RelaySchema,
                "Select a domain before choosing a schema",
            ),
            (
                ChoiceControl::RelayParametrizer,
                "Select a domain before choosing a parametrizer",
            ),
            (
                ChoiceControl::SubscriptionRelay,
                "Select a domain before choosing a relay",
            ),
            (
                ChoiceControl::SubscriptionField,
                "Select a domain before choosing a relay",
            ),
        ] {
            request_choices(signals, control, request_tx, 2, false);
            assert_eq!(
                signals.choice_signals(control).load.get_untracked(),
                ChoiceLoad::MissingPrerequisite(reason)
            );
        }

        let scope = domain("orders");
        signals.change_scope(Some(scope.clone()));
        request_choices(
            signals,
            ChoiceControl::SubscriptionField,
            request_tx,
            2,
            false,
        );
        assert_eq!(
            signals
                .choice_signals(ChoiceControl::SubscriptionField)
                .load
                .get_untracked(),
            ChoiceLoad::MissingPrerequisite("Select a relay to list the fields of its records")
        );
        for (control, target) in [
            (ChoiceControl::RelaySchema, ChoiceTarget::Schema),
            (ChoiceControl::RelayParametrizer, ChoiceTarget::Parametrizer),
            (ChoiceControl::SubscriptionRelay, ChoiceTarget::Relay),
        ] {
            request_choices(signals, control, request_tx, 2, false);
            let (request, context) = next_request();
            assert_eq!(request.target(), target);
            assert_eq!(request.page_size(), 20);
            assert_eq!(
                request.dependencies()[0].value,
                ChoiceValue::Domain(scope.clone())
            );
            assert_eq!(context.control, control);
        }

        signals.subscription.update(|draft| {
            draft.select_relay(&node(ModelKind::Relay, "orders"));
        });
        request_choices(
            signals,
            ChoiceControl::SubscriptionField,
            request_tx,
            2,
            false,
        );
        let (request, _) = next_request();
        assert_eq!(request.target(), ChoiceTarget::RelayField);
        assert_eq!(request.page_size(), 100);
        assert_eq!(
            request.dependencies()[1].value,
            ChoiceValue::Model(node(ModelKind::Relay, "orders"))
        );
    });
}

#[test]
fn branch_schema_selection_is_exact_and_does_not_clear_an_invalid_reference() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        let choice = ChoiceValue::Model(node(ModelKind::Schema, "tenant_key"));
        assert!(!selected_choice(
            signals,
            ChoiceControl::BranchSchema,
            &choice
        ));
        select_choice(signals, ChoiceControl::BranchSchema, choice.clone());
        assert!(selected_choice(
            signals,
            ChoiceControl::BranchSchema,
            &choice
        ));

        signals
            .structured
            .update(|drafts| drafts.parametrizer.invalidate_references());
        assert!(!selected_choice(
            signals,
            ChoiceControl::BranchSchema,
            &choice
        ));
        assert_eq!(
            signals
                .structured
                .get_untracked()
                .parametrizer
                .schema
                .assured("the schema stays selected")
                .name(),
            &SchemaName::parse("tenant_key").assured("valid schema")
        );

        select_choice(
            signals,
            ChoiceControl::BranchSchema,
            ChoiceValue::Model(node(ModelKind::Relay, "tenant_key")),
        );
        assert!(!selected_choice(
            signals,
            ChoiceControl::BranchSchema,
            &choice
        ));
    });
}

#[test]
fn a_contextual_subscription_opens_a_fresh_named_draft_for_its_relay() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        assert_eq!(
            signals.subscription.get_untracked().name,
            "web_console_subscription_1"
        );
        signals.subscription.update(|draft| {
            draft.filter = "input.amount > 1".to_string();
        });
        let scope = domain("orders");
        let relay = RelayName::parse("orders").assured("valid relay");
        signals.open_subscription(scope.clone(), relay.clone(), "graph-search");
        assert_eq!(signals.open.get_untracked(), Some(CreateKind::Subscription));
        assert_eq!(signals.captured_domain.get_untracked(), Some(scope.clone()));
        let draft = signals.subscription.get_untracked();
        assert_eq!(draft.name, "web_console_subscription_2");
        assert_eq!(draft.current_relay(), Some(&relay));
        assert!(draft.filter.is_empty());
        assert_eq!(draft.delivery, SubscriptionDeliveryBehavior::Blocking);

        let submission = signals
            .submission()
            .assured("a contextual draft is complete");
        let CreateDispatch::Subscription(dispatch) = submission.dispatch else {
            panic!("a subscription opens under the subscription lifecycle");
        };
        assert_eq!(dispatch.domain, scope);
        assert_eq!(
            dispatch.statement,
            "CREATE SUBSCRIPTION web_console_subscription_2 TO orders;"
        );
        assert_eq!(submission.presentation, dispatch.statement);

        signals.open_subscription(scope, relay, "graph-search");
        assert_eq!(
            signals.subscription.get_untracked().name,
            "web_console_subscription_3"
        );
    });
}

#[test]
fn domain_scoped_forms_need_their_captured_domain_and_run_where_they_belong() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        signals.relay.update(|draft| {
            draft.name = "orders".to_string();
            draft.select_schema(&node(ModelKind::Schema, "order_record"));
            draft.choose_unparametrized();
            draft.materialized_state = Some(MaterializedRelayState::LastByTimestamp);
            draft.if_not_exists = true;
        });
        signals.open(CreateKind::Model(ModelKind::Relay), None, "trigger");
        assert_eq!(
            signals
                .submission()
                .expect_err("a relay needs a domain")
                .current_context(),
            &CreateDraftError::ScopedDomainRequired
        );
        signals.open(CreateKind::Subscription, None, "trigger");
        assert_eq!(
            signals
                .submission()
                .expect_err("a subscription needs a domain")
                .current_context(),
            &CreateDraftError::ScopedDomainRequired
        );

        let scope = domain("orders");
        signals.open(
            CreateKind::Model(ModelKind::Relay),
            Some(scope.clone()),
            "trigger",
        );
        assert_eq!(signals.captured_domain.get_untracked(), None);
        signals.change_scope(Some(scope.clone()));
        signals.relay.update(|draft| {
            draft.select_schema(&node(ModelKind::Schema, "order_record"));
        });
        let submission = signals.submission().assured("the relay draft is complete");
        assert_eq!(
            command_query(&submission),
            "CREATE IF NOT EXISTS RELAY orders SCHEMA order_record UNPARAMETRIZED CAPACITY 1 WITH \
             MATERIALIZED STATE LAST BY TIMESTAMP;"
        );
        assert_eq!(command_domain(&submission), Some(&scope));

        signals
            .relay
            .update(|draft| draft.capacity = "none".to_string());
        assert_eq!(
            signals
                .submission()
                .expect_err("capacity must be a count")
                .current_context()
                .to_string(),
            "Capacity must be a positive integer"
        );
        assert!(CreateKind::Model(ModelKind::Relay).takes_if_not_exists());
        assert!(!CreateKind::Subscription.takes_if_not_exists());
        assert_eq!(
            ChoiceControl::SubscriptionField.form(),
            CreateKind::Subscription
        );
        assert_eq!(
            ChoiceControl::RelayParametrizer.form(),
            CreateKind::Model(ModelKind::Relay)
        );
    });
}

#[test]
fn each_form_asks_only_the_questions_its_draft_needs() {
    Owner::new().with(|| {
        let signals = CreateSignals::new();
        assert_eq!(
            open_form_controls(signals, CreateKind::Domain),
            [ChoiceControl::DomainPace]
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Parametrizer)),
            [ChoiceControl::BranchSchema]
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Relay)),
            [ChoiceControl::RelaySchema]
        );
        signals.relay.update(|draft| draft.choose_parametrized());
        assert_eq!(
            open_form_controls(signals, CreateKind::Model(ModelKind::Relay)),
            [ChoiceControl::RelaySchema, ChoiceControl::RelayParametrizer]
        );
        assert_eq!(
            open_form_controls(signals, CreateKind::Subscription),
            [
                ChoiceControl::SubscriptionRelay,
                ChoiceControl::SubscriptionField
            ]
        );
        for kind in [
            CreateKind::User,
            CreateKind::Resource,
            CreateKind::Model(ModelKind::Schema),
            CreateKind::Model(ModelKind::WireJsonSchema),
        ] {
            assert!(open_form_controls(signals, kind).is_empty());
        }
    });
}

#[test]
fn creation_components_render_each_typed_draft_and_accessible_status() {
    super::super::initialize_test_executor();
    Owner::new().with(|| {
        let scope = domain("orders");
        let active_domain = RwSignal::new(Some(scope.clone()));
        let connection_state = RwSignal::new(super::super::ConsoleConnectionState::Waiting);
        let generation = RwSignal::new(4);
        let request_tx = RwSignal::new(None);
        let signals = CreateSignals::new();

        let menu = CreateMenu(
            CreateMenuProps::builder()
                .signals(signals)
                .active_domain(active_domain)
                .build(),
        );
        let menu_markup = menu.to_html();
        assert!(menu_markup.contains("global-create-button"));
        assert!(menu_markup.contains("Create"));
        assert!(menu_markup.contains("Resource"));
        assert!(menu_markup.contains("data-create-kind=\"relay\""));
        assert!(menu_markup.contains("data-create-kind=\"subscription\""));

        signals.domain.update(|draft| {
            draft.name = "analytics".to_string();
            draft.if_not_exists = true;
        });
        signals.open(CreateKind::Domain, None, "global-create-button");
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
            if signals.open.get_untracked() == Some(CreateKind::Domain) {
                signals
                    .choice_signals(ChoiceControl::DomainPace)
                    .load
                    .set(ChoiceLoad::Ready {
                        choices: vec![Choice {
                            value: ChoiceValue::DomainPace(DomainPaceChoice::Unpaced),
                            presentation: ChoicePresentation {
                                label: "UNPACED".to_string(),
                                detail: Some("No domain clock".to_string()),
                                group: None,
                            },
                        }],
                        page_cursor: Some("more-pace".to_string()),
                    });
            }
            if signals.open.get_untracked() == Some(CreateKind::Subscription) {
                signals
                    .choice_signals(ChoiceControl::SubscriptionField)
                    .load
                    .set(ChoiceLoad::Ready {
                        choices: vec![Choice {
                            value: ChoiceValue::Field(
                                FieldName::parse("amount").assured("valid field"),
                            ),
                            presentation: ChoicePresentation {
                                label: "amount".to_string(),
                                detail: Some("I64 OPTIONAL".to_string()),
                                group: None,
                            },
                        }],
                        page_cursor: None,
                    });
            }
            dialog.to_html()
        };
        let domain_markup = render();
        assert!(domain_markup.contains("role=\"dialog\""));
        assert!(domain_markup.contains("Create domain"));
        assert!(domain_markup.contains("CREATE IF NOT EXISTS UNPACED DOMAIN analytics;"));
        assert!(domain_markup.contains("UNPACED"));
        assert!(domain_markup.contains("Load more"));

        signals.user.update(|draft| {
            draft.name = "operator".to_string();
            draft.password = "never-render-me".to_string();
        });
        signals.open(CreateKind::User, None, "global-create-button");
        let user_markup = render();
        assert!(user_markup.contains("Create user"));
        assert!(user_markup.contains("********"));
        assert!(!user_markup.contains("never-render-me"));

        signals
            .resource
            .update(|draft| draft.name = "bundle".to_string());
        signals.open(
            CreateKind::Resource,
            Some(scope.clone()),
            "sidebar-create-resource",
        );
        let (attempt, revision) = signals.begin_submission(false);
        let resource_markup = render();
        assert!(resource_markup.contains("Create resource"));
        assert!(resource_markup.contains("Queued until reconnect"));
        assert!(resource_markup.contains("CREATE RESOURCE bundle;"));

        signals.failed(attempt, revision, "resource already exists".to_string());
        let failed_markup = render();
        assert!(failed_markup.contains("Failed"));
        assert!(failed_markup.contains("resource already exists"));

        signals.structured.update(|drafts| {
            drafts.schema.name = "visual_record".to_string();
            drafts.schema.fields.push(SchemaFieldDraft {
                name: "tenant".to_string(),
                ty: SchemaTypeDraft {
                    scalar: Some(ScalarKind::U32),
                    ..SchemaTypeDraft::default()
                },
                optional: true,
                sensitive: true,
            });
        });
        signals.open(
            CreateKind::Model(ModelKind::Schema),
            Some(scope.clone()),
            "global-create-button",
        );
        let schema_markup = render();
        assert!(schema_markup.contains("Create schema"));
        assert!(schema_markup.contains("tenant U32 OPTIONAL SENSITIVE"));
        assert!(schema_markup.contains("Wrap in fixed array"));

        for (kind, field_type, format_name, field_type_name) in [
            (
                CreateKind::Model(ModelKind::WireJsonSchema),
                WireFieldType::Json(JsonType::String),
                "JSON",
                "STRING",
            ),
            (
                CreateKind::Model(ModelKind::WireCborSchema),
                WireFieldType::Cbor(CborType::Text),
                "CBOR",
                "TEXT",
            ),
            (
                CreateKind::Model(ModelKind::WireAvroSchema),
                WireFieldType::Avro(AvroType::String),
                "AVRO",
                "STRING",
            ),
        ] {
            signals.structured.update(|drafts| {
                let wire = drafts.wire_mut(kind.wire_format().assured("a wire kind has a format"));
                wire.name = "visual_wire".to_string();
                wire.mode = Some(WireSchemaStrictness::Loose);
                wire.fields.push(WireFieldDraft {
                    name: "payload".to_string(),
                    ty: Some(field_type),
                    optional: true,
                });
            });
            signals.open(kind, Some(scope.clone()), "global-create-button");
            let wire_markup = render();
            assert!(wire_markup.contains(&format!("CREATE WIRE {format_name} SCHEMA visual_wire")));
            assert!(wire_markup.contains(&format!("payload {field_type_name} OPTIONAL")));
        }

        signals.structured.update(|drafts| {
            drafts.parametrizer.name = "by_tenant".to_string();
            drafts.parametrizer.schema = Some(SelectedReference::chosen(
                SchemaName::parse("visual_record").assured("valid name"),
            ));
            drafts.parametrizer.ttl = "5m".to_string();
            drafts.parametrizer.max_branches = "1024".to_string();
        });
        signals.open(
            CreateKind::Model(ModelKind::Parametrizer),
            Some(scope.clone()),
            "global-create-button",
        );
        let parametrizer_markup = render();
        assert!(parametrizer_markup.contains("Create parametrizer"));
        assert!(parametrizer_markup.contains("Selected schema: visual_record"));
        assert!(parametrizer_markup.contains(
            "CREATE PARAMETRIZER by_tenant SCHEMA visual_record TTL 5m MAX BRANCHES 1024 EVICT \
             LRU;"
        ));

        signals.relay.update(|draft| {
            draft.name = "visual_orders".to_string();
            draft.select_schema(&node(ModelKind::Schema, "visual_record"));
            draft.select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
            draft.capacity = "4".to_string();
        });
        signals.open(
            CreateKind::Model(ModelKind::Relay),
            Some(scope.clone()),
            "global-create-button",
        );
        let relay_markup = render();
        assert!(relay_markup.contains("Create relay"));
        assert!(relay_markup.contains("Selected schema: visual_record"));
        assert!(relay_markup.contains("Selected parametrizer: by_tenant"));
        assert!(relay_markup.contains("LAST BY TIMESTAMP"));
        assert!(relay_markup.contains(
            "CREATE RELAY visual_orders SCHEMA visual_record PARAMETRIZED BY by_tenant CAPACITY 4;"
        ));
        signals.change_scope(Some(domain("elsewhere")));
        let changed_markup = render();
        assert!(changed_markup.contains("domain changed. Select a schema again."));
        assert!(changed_markup.contains("domain changed. Select a parametrizer again."));

        signals.open_subscription(
            scope,
            RelayName::parse("visual_orders").assured("valid relay"),
            "graph-search",
        );
        signals.subscription.update(|draft| {
            draft.filter = "input.amount=1".to_string();
            draft.delivery = SubscriptionDeliveryBehavior::Dropping;
            draft.sampled = true;
            draft.sample_rate = "0.5".to_string();
        });
        let subscription_markup = render();
        assert!(subscription_markup.contains("Create subscription"));
        assert!(subscription_markup.contains("Selected relay: visual_orders"));
        assert!(subscription_markup.contains("Reads as WHERE input.amount = 1"));
        assert!(subscription_markup.contains("I64 OPTIONAL"));
        assert!(!subscription_markup.contains("create-if-not-exists"));
        assert!(
            subscription_markup.contains(
                "TO visual_orders DROPPING BATCH SAMPLE RATE 0.5 WHERE input.amount = 1;"
            )
        );
        signals
            .subscription
            .update(|draft| draft.filter = "input.amount =".to_string());
        let invalid_markup = render();
        assert!(invalid_markup.contains("create-filter-reading invalid"));
    });
}

#[test]
fn create_signals_clear_passwords_on_completion_and_sign_out() {
    Owner::new().with(|| {
        let create = CreateSignals::new();
        create.open(CreateKind::User, None, "users-create-button");
        create.user.update(|draft| {
            draft.name = "alice".to_owned();
            draft.password = "create-secret-123".to_owned();
        });
        let (attempt, revision) = create.begin_submission(true);
        assert!(create.completed(attempt, revision));
        assert!(create.user.get_untracked().password.is_empty());

        create.user.update(|draft| {
            draft.name = "bob".to_owned();
            draft.password = "bob-secret-456".to_owned();
        });
        create.clear_for_sign_out();
        assert_eq!(create.open.get_untracked(), None);
        let cleared = create.user.get_untracked();
        assert!(cleared.name.is_empty() && cleared.password.is_empty());
    });
}
