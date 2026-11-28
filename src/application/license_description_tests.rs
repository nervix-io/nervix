//! `DESCRIBE LICENSE` reports every fact in a typed column of its own: no composite text, no JSON
//! text and no debug rendering in any cell.

use arrow_array::{
    Array as _, BooleanArray, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array,
};
use nervix_consensus::{
    ActivationBinding, ActivationState, ClusterIdentity, ClusterLicensingState,
    LicenseDecisionError, LicensingEnvironment, LicensingMode, LicensingRecord, LicensingSnapshot,
    ReceivedLicenseDecision, ReleaseConfirmation, ReleaseState, StoredDecision,
    StoredDecisionOperation, StoredLicenseTransitions, VerifiedLicenseDecision,
};
use nervix_licensing_protocol::{
    documents::{Decision, DecisionResponse, TransitionTrigger},
    test_fixture::{self, Fixture},
};
use nervix_models::{
    ClusterNodeName, LicensingConnectionState, LicensingConnectivity, LicensingTransportFailure,
    ParseAsType, Timestamp,
};
use nervix_primitives::sync::Arc;

use super::*;
use crate::licensing::policy::evaluate_policy;

/// A cluster that holds a verified persistent activation of the shared fixture decision, at the
/// decision's issue time.
fn activated() -> (ClusterLicensingState, Decision) {
    let fixture = Fixture::new();
    let decision = fixture.decision();
    let now = Timestamp::try_from(decision.issued_at).assured("fixture timestamp fits");
    let received = ReceivedLicenseDecision::from_response(
        DecisionResponse {
            decision: fixture.sign(&decision),
            trust: fixture.documents(),
            server_time: decision.issued_at,
        },
        now,
        decision.in_reply_to,
        &[],
        &LicensingEnvironment::testing(
            decision.service.clone(),
            fixture.embedded(),
            test_fixture::limits().bytes,
        ),
    )
    .assured("the shared fixture's trust verifies through the production owner");
    let state = ClusterLicensingState {
        identity: ClusterIdentity {
            cluster_uid: decision.activation.cluster_uid,
            created_at: Timestamp::try_from(decision.activation.created_at)
                .assured("fixture creation time fits"),
            key_generation: std::num::NonZeroU64::new(decision.activation.generation)
                .assured("fixture generation is nonzero"),
            ever_activated: true,
            kid: fixture.cluster.key_id().clone(),
            public_jwk: fixture.cluster.public_key().clone(),
        },
        record: Arc::new(LicensingRecord {
            licensing_time: now,
            trust: received.trust,
            mode: LicensingMode::Activated(Box::new(ActivationState {
                binding: ActivationBinding::from_verified(&decision, "TESTABCD".to_owned())
                    .assured("the current fixture has a valid activation binding"),
                decision: StoredDecision {
                    bytes: received.bytes,
                    revision: decision.decision_revision,
                    conditions_revision: decision.conditions.conditions_revision,
                    transition_conditions_revisions: Vec::new(),
                    operation: StoredDecisionOperation::Apply,
                    issued_at: now,
                    received_at: now,
                    request_id: decision.in_reply_to,
                },
                transitions: nervix_consensus::CommittedLicenseTransitions::default(),
            })),
        }),
        verification: Some(Ok(VerifiedLicenseDecision {
            decision: Arc::new(decision.clone()),
            signing_key_revoked: false,
            conditions_not_understood: 0,
        })),
        rotation: None,
    };
    (state, decision)
}

/// The cluster after the operator released `activated`'s activation, which the service has
/// confirmed, with `transitions` committed by the release.
fn released(
    activated: &ClusterLicensingState,
    transitions: &[nervix_licensing_protocol::documents::Transition],
) -> ClusterLicensingState {
    let LicensingMode::Activated(activation) = &activated.record.mode else {
        panic!("the release fixture starts from an activated cluster");
    };
    let released_at = activated.record.licensing_time;
    let request_id = test_fixture::id(9);
    let mut released = activated.clone();
    released.record = Arc::new(LicensingRecord {
        licensing_time: released_at,
        trust: activated.record.trust.clone(),
        mode: LicensingMode::Released(Box::new(ReleaseState {
            reference: nervix_models::CommandExecutionReference::parse(request_id.to_string())
                .assured("a UUID is a valid execution reference"),
            activation: activation.as_ref().clone(),
            identity: activated.identity.clone(),
            request_id,
            released_at,
            grants_until: None,
            transitions: StoredLicenseTransitions::new(transitions, test_fixture::limits())
                .assured("one fixture transition fits every document bound"),
            confirmation: ReleaseConfirmation::Confirmed,
        })),
    });
    released
}

/// `state` with its activation binding changed by `edit`, as the stop gate reads it.
fn with_binding(
    state: &ClusterLicensingState,
    edit: impl FnOnce(&mut ActivationBinding),
) -> ClusterLicensingState {
    let LicensingMode::Activated(activation) = &state.record.mode else {
        panic!("the binding fixture starts from an activated cluster");
    };
    let mut activation = activation.as_ref().clone();
    edit(&mut activation.binding);
    let mut edited = state.clone();
    edited.record = Arc::new(LicensingRecord {
        licensing_time: state.record.licensing_time,
        trust: state.record.trust.clone(),
        mode: LicensingMode::Activated(Box::new(activation)),
    });
    edited
}

fn policy_of(state: &ClusterLicensingState) -> crate::licensing::LicensingPolicy {
    evaluate_policy(LicensingSnapshot {
        initialized: Some(state.clone()),
        revision: Some(1),
    })
}

fn service() -> url::Url {
    url::Url::parse("https://licensing.example.test/").assured("a fixed absolute URL parses")
}

/// The summary `state` reports under `policy` with `connectivity` observed on the leader, or
/// published by `reported_by` when a follower answers.
fn summary(
    state: &ClusterLicensingState,
    policy: &crate::licensing::LicensingPolicy,
    connectivity: LicensingConnectivity,
    reported_by: Option<&ClusterNodeName>,
) -> RecordBatch {
    let service = service();
    LicenseObservation {
        initialized: state,
        policy,
        connectivity,
        reported_by,
        service: &service,
    }
    .summary()
}

/// Each column of a section: its name, its Row type and whether a cell of it may be null.
fn columns(batch: &RecordBatch) -> Vec<(String, ParseAsType, bool)> {
    let mut columns = Vec::new();
    for field in batch.schema().fields() {
        let ty = parse_as_type_from_arrow(field.data_type())
            .assured("licensing columns use the shared scalar types");
        columns.push((field.name().clone(), ty, field.is_nullable()));
    }
    columns
}

fn expected(columns: &[(&str, ParseAsType, bool)]) -> Vec<(String, ParseAsType, bool)> {
    let mut expected = Vec::with_capacity(columns.len());
    for (name, ty, optional) in columns {
        expected.push(((*name).to_owned(), ty.clone(), *optional));
    }
    expected
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str, row: usize) -> (&'a T, usize) {
    let Some(column) = batch.column_by_name(name) else {
        panic!("the section has no `{name}` column: {:?}", columns(batch));
    };
    let Some(typed) = column.as_any().downcast_ref::<T>() else {
        panic!("`{name}` has another type: {:?}", column.data_type());
    };
    (typed, row)
}

fn text<'a>(batch: &'a RecordBatch, name: &str) -> &'a str {
    let (column, row) = column::<StringArray>(batch, name, 0);
    column.value(row)
}

fn count(batch: &RecordBatch, name: &str, row: usize) -> u64 {
    let (column, row) = column::<UInt64Array>(batch, name, row);
    column.value(row)
}

/// A datetime cell, absent when the cell is null.
fn time(batch: &RecordBatch, name: &str, row: usize) -> Option<Timestamp> {
    let (column, row) = column::<TimestampNanosecondArray>(batch, name, row);
    if column.is_null(row) {
        return None;
    }
    Some(Timestamp::from_unix_nanos(column.value(row)))
}

fn flag(batch: &RecordBatch, name: &str, row: usize) -> bool {
    let (column, row) = column::<BooleanArray>(batch, name, row);
    column.value(row)
}

fn signed(at: chrono::DateTime<chrono::Utc>) -> Timestamp {
    Timestamp::try_from(at).assured("fixture times fit Timestamp")
}

const SHARED_SUMMARY: [(&str, ParseAsType, bool); 9] = [
    ("mode", ParseAsType::String, false),
    ("transitions_active", ParseAsType::U64, false),
    ("policy", ParseAsType::String, false),
    ("cluster_uid", ParseAsType::String, false),
    ("cluster_key", ParseAsType::String, false),
    ("cluster_key_generation", ParseAsType::U64, false),
    ("licensing_time", ParseAsType::Datetime, false),
    ("processing", ParseAsType::String, false),
    ("conditions_not_understood", ParseAsType::U64, false),
];

const ACTIVATION_SUMMARY: [(&str, ParseAsType, bool); 6] = [
    ("service", ParseAsType::String, false),
    ("activation_id", ParseAsType::String, false),
    ("activation_kind", ParseAsType::String, false),
    ("activation_created_at", ParseAsType::Datetime, false),
    ("license_key", ParseAsType::String, false),
    ("verification", ParseAsType::String, false),
];

const VERIFIED_SUMMARY: [(&str, ParseAsType, bool); 11] = [
    ("signing_key_revoked", ParseAsType::Bool, false),
    ("status", ParseAsType::String, false),
    ("license_id", ParseAsType::String, false),
    ("organization_id", ParseAsType::String, false),
    ("plan_code", ParseAsType::String, false),
    ("plan_version", ParseAsType::U64, false),
    ("term_starts_at", ParseAsType::Datetime, false),
    ("term_ends_at", ParseAsType::Datetime, false),
    ("refresh_after", ParseAsType::Datetime, false),
    ("overdue_at", ParseAsType::Datetime, false),
    ("valid_until", ParseAsType::Datetime, true),
];

const DECISION_SUMMARY: [(&str, ParseAsType, bool); 4] = [
    ("decision_revision", ParseAsType::U64, false),
    ("conditions_revision", ParseAsType::U64, false),
    ("issued_at", ParseAsType::Datetime, false),
    ("received_at", ParseAsType::Datetime, false),
];

const CONNECTIVITY_SUMMARY: [(&str, ParseAsType, bool); 3] = [
    ("connectivity", ParseAsType::String, false),
    ("last_success_at", ParseAsType::Datetime, true),
    ("last_failure_at", ParseAsType::Datetime, true),
];

#[test]
fn a_verified_activation_reports_each_fact_in_a_typed_column() {
    let (state, decision) = activated();
    let policy = policy_of(&state);
    let succeeded = Timestamp::from_unix_nanos(1_800_000_000_000_000_000);
    let batch = summary(
        &state,
        &policy,
        LicensingConnectivity {
            last_success: Some(succeeded),
            last_failure: None,
            state: LicensingConnectionState::Reachable,
        },
        None,
    );

    let mut schema = expected(&SHARED_SUMMARY);
    schema.extend(expected(&ACTIVATION_SUMMARY));
    schema.extend(expected(&VERIFIED_SUMMARY));
    schema.extend(expected(&DECISION_SUMMARY));
    schema.extend(expected(&CONNECTIVITY_SUMMARY));
    assert_eq!(
        columns(&batch),
        schema,
        "one typed column per fact, in order"
    );
    assert_eq!(batch.num_rows(), 1);

    assert_eq!(text(&batch, "mode"), "activated");
    assert_eq!(
        text(&batch, "policy"),
        "licensed_fresh",
        "the declared state name"
    );
    assert_eq!(text(&batch, "processing"), "running");
    assert_eq!(text(&batch, "service"), service().as_str());
    assert_eq!(
        text(&batch, "activation_id"),
        decision.activation.activation_id.to_string()
    );
    assert_eq!(text(&batch, "activation_kind"), "persistent");
    assert_eq!(
        time(&batch, "activation_created_at", 0),
        Some(signed(decision.activation.created_at))
    );
    assert_eq!(text(&batch, "license_key"), "TESTABCD");
    assert_eq!(text(&batch, "verification"), "verified");
    assert!(!flag(&batch, "signing_key_revoked", 0));
    assert_eq!(text(&batch, "status"), "active");
    assert_eq!(
        text(&batch, "license_id"),
        decision.license.license_id.to_string()
    );
    assert_eq!(
        text(&batch, "organization_id"),
        decision.license.organization_id.to_string()
    );
    assert_eq!(text(&batch, "plan_code"), decision.license.plan.plan_code);
    assert_eq!(
        count(&batch, "plan_version", 0),
        decision.license.plan.version
    );
    assert_eq!(
        time(&batch, "term_starts_at", 0),
        Some(signed(decision.license.term_starts_at))
    );
    assert_eq!(
        time(&batch, "term_ends_at", 0),
        Some(signed(decision.license.term_ends_at))
    );
    assert_eq!(
        time(&batch, "refresh_after", 0),
        Some(signed(decision.timing.refresh_after))
    );
    assert_eq!(
        time(&batch, "overdue_at", 0),
        Some(signed(decision.timing.overdue_at))
    );
    assert_eq!(
        time(&batch, "valid_until", 0),
        None,
        "a decision without a validity bound reports a null `valid_until`"
    );
    assert_eq!(
        count(&batch, "decision_revision", 0),
        decision.decision_revision
    );
    assert_eq!(
        count(&batch, "conditions_revision", 0),
        decision.conditions.conditions_revision
    );
    assert_eq!(text(&batch, "connectivity"), "reachable");
    assert_eq!(time(&batch, "last_success_at", 0), Some(succeeded));
    assert_eq!(time(&batch, "last_failure_at", 0), None);
}

#[test]
fn a_revoked_signing_key_and_a_validity_bound_are_typed_facts() {
    let (mut state, decision) = activated();
    let bounded = decision
        .timing
        .overdue_at
        .checked_add_signed(chrono::TimeDelta::seconds(60))
        .assured("the fixture's validity bound stays in range");
    let mut verified = decision.clone();
    verified.timing.valid_until = Some(bounded);
    state.verification = Some(Ok(VerifiedLicenseDecision {
        decision: Arc::new(verified),
        signing_key_revoked: true,
        conditions_not_understood: 2,
    }));
    let policy = policy_of(&state);
    let batch = summary(&state, &policy, LicensingConnectivity::default(), None);

    assert_eq!(text(&batch, "verification"), "verified");
    assert!(flag(&batch, "signing_key_revoked", 0));
    assert_eq!(time(&batch, "valid_until", 0), Some(signed(bounded)));
    assert_eq!(count(&batch, "conditions_not_understood", 0), 2);
    assert_eq!(text(&batch, "connectivity"), "unknown");
    assert_eq!(time(&batch, "last_success_at", 0), None);
}

#[test]
fn an_unverifiable_decision_reports_its_rejection_as_free_text_and_no_signed_fact() {
    let (mut state, _) = activated();
    state.verification = Some(Err(LicenseDecisionError::Trust));
    let policy = policy_of(&state);
    let batch = summary(&state, &policy, LicensingConnectivity::default(), None);

    let mut schema = expected(&SHARED_SUMMARY);
    schema.extend(expected(&ACTIVATION_SUMMARY));
    schema.extend(expected(&[
        ("warning", ParseAsType::String, false),
        ("rejection", ParseAsType::String, false),
    ]));
    schema.extend(expected(&DECISION_SUMMARY));
    schema.extend(expected(&CONNECTIVITY_SUMMARY));
    assert_eq!(columns(&batch), schema);
    assert_eq!(text(&batch, "policy"), "degraded");
    assert_eq!(text(&batch, "verification"), "unverifiable");
    assert_eq!(text(&batch, "warning"), "decision_unverifiable");
    assert_eq!(
        text(&batch, "rejection"),
        format!("{:#}", Report::new(LicenseDecisionError::Trust)),
        "the rejection's rendered cause chain stays one free-text cell"
    );
}

#[test]
fn connectivity_reports_its_state_cause_since_and_reporter_in_columns_of_their_own() {
    let (state, _) = activated();
    let policy = policy_of(&state);
    let succeeded = Timestamp::from_unix_nanos(1_800_000_000_000_000_000);
    let failed = Timestamp::from_unix_nanos(1_800_000_060_000_000_000);
    let leader: ClusterNodeName = "node-2".parse().assured("a valid node name");

    let unreachable = summary(
        &state,
        &policy,
        LicensingConnectivity {
            last_success: Some(succeeded),
            last_failure: Some(failed),
            state: LicensingConnectionState::Unreachable {
                since: failed,
                last_failure: LicensingTransportFailure::Timeout,
            },
        },
        Some(&leader),
    );
    let connectivity_columns: Vec<_> = columns(&unreachable)
        .into_iter()
        .skip_while(|(name, _, _)| name != "connectivity")
        .collect();
    assert_eq!(
        connectivity_columns,
        expected(&[
            ("connectivity", ParseAsType::String, false),
            ("connectivity_since", ParseAsType::Datetime, false),
            ("connectivity_failure", ParseAsType::String, false),
            ("last_success_at", ParseAsType::Datetime, true),
            ("last_failure_at", ParseAsType::Datetime, true),
            ("connectivity_reported_by", ParseAsType::String, false),
        ])
    );
    assert_eq!(text(&unreachable, "connectivity"), "unreachable");
    assert_eq!(time(&unreachable, "connectivity_since", 0), Some(failed));
    assert_eq!(text(&unreachable, "connectivity_failure"), "timeout");
    assert_eq!(time(&unreachable, "last_success_at", 0), Some(succeeded));
    assert_eq!(time(&unreachable, "last_failure_at", 0), Some(failed));
    assert_eq!(text(&unreachable, "connectivity_reported_by"), "node-2");

    let refusing = summary(
        &state,
        &policy,
        LicensingConnectivity {
            last_success: None,
            last_failure: Some(failed),
            state: LicensingConnectionState::Refusing {
                since: failed,
                last_refusal: nervix_licensing_vocabulary::ProblemCode::LicenseKeyRevoked,
            },
        },
        None,
    );
    assert_eq!(text(&refusing, "connectivity"), "refusing");
    assert_eq!(time(&refusing, "connectivity_since", 0), Some(failed));
    assert_eq!(
        text(&refusing, "connectivity_refusal"),
        "license_key_revoked"
    );
    assert!(refusing.column_by_name("connectivity_failure").is_none());
    assert!(
        refusing
            .column_by_name("connectivity_reported_by")
            .is_none()
    );
}

#[test]
fn an_expired_ephemeral_activation_reports_stopped_processing_and_its_reason_by_name() {
    let (state, _) = activated();
    let expired_at = state.record.licensing_time;
    let state = with_binding(&state, |binding| {
        binding.kind = nervix_models::ActivationKind::Ephemeral;
        binding.ephemeral_expires_at = Some(expired_at);
    });
    let policy = policy_of(&state);
    let batch = summary(&state, &policy, LicensingConnectivity::default(), None);

    assert_eq!(text(&batch, "policy"), "stopped");
    assert_eq!(text(&batch, "processing"), "stopped");
    assert_eq!(text(&batch, "processing_stop_reason"), "ephemeral_expired");
    assert_eq!(text(&batch, "activation_kind"), "ephemeral");
    assert_eq!(
        time(&batch, "ephemeral_expires_at", 0),
        Some(expired_at),
        "the instant the stop reason names is the activation's typed expiry"
    );
    let names: Vec<String> = columns(&batch)
        .into_iter()
        .map(|(name, _, _)| name)
        .collect();
    let processing = names
        .iter()
        .position(|name| name == "processing")
        .assured("the summary reports processing");
    assert_eq!(names[processing + 1], "processing_stop_reason");
}

#[test]
fn a_release_reports_its_confirmation_by_name_and_each_transition_quota_as_kind_and_bound() {
    let (state, _) = activated();
    let transition = test_fixture::fixture_transition(TransitionTrigger::Release {
        request_id: test_fixture::id(9),
    });
    let state = released(&state, std::slice::from_ref(&transition));
    let policy = policy_of(&state);
    let batch = summary(&state, &policy, LicensingConnectivity::default(), None);

    assert_eq!(text(&batch, "mode"), "released");
    assert_eq!(text(&batch, "policy"), "releasing");
    assert_eq!(text(&batch, "release"), "confirmed");
    assert_eq!(
        time(&batch, "released_at", 0),
        Some(state.record.licensing_time)
    );

    let transitions = transitions_batch(&policy);
    assert_eq!(
        columns(&transitions),
        expected(&[
            ("transition_id", ParseAsType::String, false),
            ("condition", ParseAsType::String, false),
            ("started_at", ParseAsType::Datetime, false),
            ("deadline", ParseAsType::Datetime, false),
            ("effective_until", ParseAsType::Datetime, false),
            ("previous_kind", ParseAsType::String, false),
            ("previous_value", ParseAsType::U64, true),
            ("target_kind", ParseAsType::String, false),
            ("target_value", ParseAsType::U64, true),
            ("usage_at_start", ParseAsType::U64, false),
            ("acknowledged", ParseAsType::Bool, false),
        ]),
        "a quota is a typed kind and value, and the acknowledgement a boolean"
    );
    assert_eq!(transitions.num_rows(), 1);
    let (previous_value, row) = column::<UInt64Array>(&transitions, "previous_value", 0);
    assert!(
        previous_value.is_null(row),
        "an unlimited quota has no value"
    );
    let (previous_kind, row) = column::<StringArray>(&transitions, "previous_kind", 0);
    assert_eq!(previous_kind.value(row), "unlimited");
    let (target_kind, row) = column::<StringArray>(&transitions, "target_kind", 0);
    assert_eq!(target_kind.value(row), "bounded");
    assert_eq!(count(&transitions, "target_value", 0), 3);
    assert_eq!(count(&transitions, "usage_at_start", 0), 7);
    assert!(
        flag(&transitions, "acknowledged", 0),
        "a released transition is acknowledged"
    );
}

#[test]
fn the_free_policy_reports_only_the_shared_facts() {
    let (state, _) = activated();
    let mut free = state.clone();
    free.record = Arc::new(LicensingRecord {
        licensing_time: state.record.licensing_time,
        trust: Vec::new(),
        mode: LicensingMode::Free { last_release: None },
    });
    free.verification = None;
    let policy = policy_of(&free);
    let batch = summary(&free, &policy, LicensingConnectivity::default(), None);

    assert_eq!(columns(&batch), expected(&SHARED_SUMMARY));
    assert_eq!(text(&batch, "mode"), "free");
    assert_eq!(text(&batch, "policy"), "free");
    assert_eq!(text(&batch, "processing"), "running");
    let transitions = transitions_batch(&policy);
    assert_eq!(transitions.num_rows(), 0);
    assert_eq!(
        columns(&transitions).len(),
        11,
        "an empty transitions section keeps its typed schema"
    );
}
