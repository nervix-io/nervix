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
    activated_with(|_| {})
}

/// [`activated`] with the fixture decision changed by `edit` before it is signed.
fn activated_with(edit: impl FnOnce(&mut Decision)) -> (ClusterLicensingState, Decision) {
    let fixture = Fixture::new();
    let mut decision = fixture.decision();
    edit(&mut decision);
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
            grants_until: transitions
                .iter()
                .map(|transition| transition.deadline)
                .max()
                .map(signed),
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

/// One column of a section: its name, its Row type and whether a cell of it may be null.
#[derive(Debug, PartialEq)]
struct Column<'a> {
    name: &'a str,
    ty: ParseAsType,
    optional: bool,
}

impl<'a> Column<'a> {
    /// A column that holds a value in every row.
    const fn required(name: &'a str, ty: ParseAsType) -> Self {
        Self {
            name,
            ty,
            optional: false,
        }
    }

    /// A column whose cell is null in a row that has no value for it.
    const fn optional(name: &'a str, ty: ParseAsType) -> Self {
        Self {
            name,
            ty,
            optional: true,
        }
    }
}

/// The columns a section declares, in order.
fn columns(batch: &RecordBatch) -> Vec<Column<'_>> {
    let mut columns = Vec::with_capacity(batch.num_columns());
    for field in batch.schema_ref().fields() {
        columns.push(Column {
            name: field.name(),
            ty: crate::runtime_schema::parse_as_type_from_arrow(field.data_type())
                .assured("licensing columns use the shared scalar types"),
            optional: field.is_nullable(),
        });
    }
    columns
}

fn cells<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    let Some(column) = batch.column_by_name(name) else {
        panic!("the section has no `{name}` column: {:?}", columns(batch));
    };
    let Some(typed) = column.as_any().downcast_ref::<T>() else {
        panic!("`{name}` has another type: {:?}", column.data_type());
    };
    typed
}

/// The text the first row holds in `name`.
fn text<'a>(batch: &'a RecordBatch, name: &str) -> &'a str {
    cells::<StringArray>(batch, name).value(0)
}

fn count(batch: &RecordBatch, name: &str) -> u64 {
    cells::<UInt64Array>(batch, name).value(0)
}

/// The datetime the first row holds in `name`, or none when its cell is null.
fn time(batch: &RecordBatch, name: &str) -> Option<Timestamp> {
    let instants = cells::<TimestampNanosecondArray>(batch, name);
    if instants.is_null(0) {
        return None;
    }
    Some(Timestamp::from_unix_nanos(instants.value(0)))
}

fn flag(batch: &RecordBatch, name: &str) -> bool {
    cells::<BooleanArray>(batch, name).value(0)
}

fn signed(at: chrono::DateTime<chrono::Utc>) -> Timestamp {
    Timestamp::try_from(at).assured("fixture times fit Timestamp")
}

const SHARED_SUMMARY: [Column<'static>; 9] = [
    Column::required("mode", ParseAsType::String),
    Column::required("transitions_active", ParseAsType::U64),
    Column::required("policy", ParseAsType::String),
    Column::required("cluster_uid", ParseAsType::String),
    Column::required("cluster_key", ParseAsType::String),
    Column::required("cluster_key_generation", ParseAsType::U64),
    Column::required("licensing_time", ParseAsType::Datetime),
    Column::required("processing", ParseAsType::String),
    Column::required("conditions_not_understood", ParseAsType::U64),
];

const RELEASE_SUMMARY: [Column<'static>; 3] = [
    Column::required("release", ParseAsType::String),
    Column::required("released_at", ParseAsType::Datetime),
    Column::required("grants_until", ParseAsType::Datetime),
];

const ACTIVATION_SUMMARY: [Column<'static>; 6] = [
    Column::required("service", ParseAsType::String),
    Column::required("activation_id", ParseAsType::String),
    Column::required("activation_kind", ParseAsType::String),
    Column::required("activation_created_at", ParseAsType::Datetime),
    Column::required("license_key", ParseAsType::String),
    Column::required("verification", ParseAsType::String),
];

const VERIFIED_SUMMARY: [Column<'static>; 11] = [
    Column::required("signing_key_revoked", ParseAsType::Bool),
    Column::required("status", ParseAsType::String),
    Column::required("license_id", ParseAsType::String),
    Column::required("organization_id", ParseAsType::String),
    Column::required("plan_code", ParseAsType::String),
    Column::required("plan_version", ParseAsType::U64),
    Column::required("term_starts_at", ParseAsType::Datetime),
    Column::required("term_ends_at", ParseAsType::Datetime),
    Column::required("refresh_after", ParseAsType::Datetime),
    Column::required("overdue_at", ParseAsType::Datetime),
    Column::optional("valid_until", ParseAsType::Datetime),
];

const DECISION_SUMMARY: [Column<'static>; 4] = [
    Column::required("decision_revision", ParseAsType::U64),
    Column::required("conditions_revision", ParseAsType::U64),
    Column::required("issued_at", ParseAsType::Datetime),
    Column::required("received_at", ParseAsType::Datetime),
];

const CONNECTIVITY_SUMMARY: [Column<'static>; 3] = [
    Column::required("connectivity", ParseAsType::String),
    Column::optional("last_success_at", ParseAsType::Datetime),
    Column::optional("last_failure_at", ParseAsType::Datetime),
];

const TRANSITIONS: [Column<'static>; 11] = [
    Column::required("transition_id", ParseAsType::String),
    Column::required("condition", ParseAsType::String),
    Column::required("started_at", ParseAsType::Datetime),
    Column::required("deadline", ParseAsType::Datetime),
    Column::required("effective_until", ParseAsType::Datetime),
    Column::required("previous_kind", ParseAsType::String),
    Column::optional("previous_value", ParseAsType::U64),
    Column::required("target_kind", ParseAsType::String),
    Column::optional("target_value", ParseAsType::U64),
    Column::optional("usage_at_start", ParseAsType::U64),
    Column::required("acknowledged", ParseAsType::Bool),
];

/// The summary of an activation whose decision verified, with connectivity that has no cause.
fn verified_schema() -> Vec<Column<'static>> {
    let mut schema = Vec::from(SHARED_SUMMARY);
    schema.extend(ACTIVATION_SUMMARY);
    schema.extend(VERIFIED_SUMMARY);
    schema.extend(DECISION_SUMMARY);
    schema.extend(CONNECTIVITY_SUMMARY);
    schema
}

/// Adds `columns` to `schema` right after the column named `previous`.
fn insert_after(
    schema: &mut Vec<Column<'static>>,
    previous: &str,
    columns: impl IntoIterator<Item = Column<'static>>,
) {
    let position = schema
        .iter()
        .position(|column| column.name == previous)
        .assured("the schema lists the column the others follow");
    schema.splice(position + 1..position + 1, columns);
}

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

    assert_eq!(
        columns(&batch),
        verified_schema(),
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
        time(&batch, "activation_created_at"),
        Some(signed(decision.activation.created_at))
    );
    assert_eq!(text(&batch, "license_key"), "TESTABCD");
    assert_eq!(text(&batch, "verification"), "verified");
    assert!(!flag(&batch, "signing_key_revoked"));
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
    assert_eq!(count(&batch, "plan_version"), decision.license.plan.version);
    assert_eq!(
        time(&batch, "term_starts_at"),
        Some(signed(decision.license.term_starts_at))
    );
    assert_eq!(
        time(&batch, "term_ends_at"),
        Some(signed(decision.license.term_ends_at))
    );
    assert_eq!(
        time(&batch, "refresh_after"),
        Some(signed(decision.timing.refresh_after))
    );
    assert_eq!(
        time(&batch, "overdue_at"),
        Some(signed(decision.timing.overdue_at))
    );
    assert_eq!(
        time(&batch, "valid_until"),
        None,
        "a decision without a validity bound reports a null `valid_until`"
    );
    assert_eq!(
        count(&batch, "decision_revision"),
        decision.decision_revision
    );
    assert_eq!(
        count(&batch, "conditions_revision"),
        decision.conditions.conditions_revision
    );
    assert_eq!(text(&batch, "connectivity"), "reachable");
    assert_eq!(time(&batch, "last_success_at"), Some(succeeded));
    assert_eq!(time(&batch, "last_failure_at"), None);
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
    assert!(flag(&batch, "signing_key_revoked"));
    assert_eq!(time(&batch, "valid_until"), Some(signed(bounded)));
    assert_eq!(count(&batch, "conditions_not_understood"), 2);
    assert_eq!(text(&batch, "connectivity"), "unknown");
    assert_eq!(time(&batch, "last_success_at"), None);
}

#[test]
fn an_unverifiable_decision_reports_its_rejection_as_free_text_and_no_signed_fact() {
    let (mut state, _) = activated();
    state.verification = Some(Err(LicenseDecisionError::Trust));
    let policy = policy_of(&state);
    let batch = summary(&state, &policy, LicensingConnectivity::default(), None);

    let mut schema = Vec::from(SHARED_SUMMARY);
    schema.extend(ACTIVATION_SUMMARY);
    schema.extend([
        Column::required("warning", ParseAsType::String),
        Column::required("rejection", ParseAsType::String),
    ]);
    schema.extend(DECISION_SUMMARY);
    schema.extend(CONNECTIVITY_SUMMARY);
    assert_eq!(columns(&batch), schema);
    assert_eq!(text(&batch, "policy"), "degraded");
    assert_eq!(text(&batch, "verification"), "unverifiable");
    assert_eq!(text(&batch, "warning"), "decision_unverifiable");
    assert_eq!(
        text(&batch, "rejection"),
        format!("{:#}", Report::new(LicenseDecisionError::Trust)),
        "the rejection's rendered cause chain stays one free-text cell"
    );

    state.verification = None;
    let policy = policy_of(&state);
    let batch = summary(&state, &policy, LicensingConnectivity::default(), None);
    assert_eq!(text(&batch, "policy"), "degraded");
    assert_eq!(text(&batch, "verification"), "unverifiable");
    assert_eq!(text(&batch, "warning"), "decision_unverifiable");
    assert!(
        batch.column_by_name("rejection").is_none(),
        "a decision that has no verification result has no rejection to report"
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
        .skip_while(|column| column.name != "connectivity")
        .collect();
    assert_eq!(
        connectivity_columns,
        [
            Column::required("connectivity", ParseAsType::String),
            Column::required("connectivity_since", ParseAsType::Datetime),
            Column::required("connectivity_failure", ParseAsType::String),
            Column::optional("last_success_at", ParseAsType::Datetime),
            Column::optional("last_failure_at", ParseAsType::Datetime),
            Column::required("connectivity_reported_by", ParseAsType::String),
        ]
    );
    assert_eq!(text(&unreachable, "connectivity"), "unreachable");
    assert_eq!(time(&unreachable, "connectivity_since"), Some(failed));
    assert_eq!(text(&unreachable, "connectivity_failure"), "timeout");
    assert_eq!(time(&unreachable, "last_success_at"), Some(succeeded));
    assert_eq!(time(&unreachable, "last_failure_at"), Some(failed));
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
    assert_eq!(time(&refusing, "connectivity_since"), Some(failed));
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
        time(&batch, "ephemeral_expires_at"),
        Some(expired_at),
        "the instant the stop reason names is the activation's typed expiry"
    );
    let mut schema = verified_schema();
    insert_after(
        &mut schema,
        "processing",
        [Column::required(
            "processing_stop_reason",
            ParseAsType::String,
        )],
    );
    insert_after(
        &mut schema,
        "activation_created_at",
        [Column::required(
            "ephemeral_expires_at",
            ParseAsType::Datetime,
        )],
    );
    assert_eq!(columns(&batch), schema);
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
        time(&batch, "released_at"),
        Some(state.record.licensing_time)
    );
    assert_eq!(
        time(&batch, "grants_until"),
        Some(signed(transition.deadline)),
        "a released grant holds until its transition's deadline"
    );
    let mut schema = verified_schema();
    insert_after(&mut schema, "conditions_not_understood", RELEASE_SUMMARY);
    assert_eq!(columns(&batch), schema);

    let transitions = transitions_batch(&policy);
    assert_eq!(
        columns(&transitions),
        TRANSITIONS,
        "a quota is a typed kind and value, and the acknowledgement a boolean"
    );
    assert_eq!(transitions.num_rows(), 1);
    assert_eq!(text(&transitions, "previous_kind"), "unlimited");
    assert!(
        cells::<UInt64Array>(&transitions, "previous_value").is_null(0),
        "an unlimited quota has no value"
    );
    assert_eq!(text(&transitions, "target_kind"), "bounded");
    assert_eq!(count(&transitions, "target_value"), 3);
    assert_eq!(count(&transitions, "usage_at_start"), 7);
    assert!(
        flag(&transitions, "acknowledged"),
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

    assert_eq!(columns(&batch), SHARED_SUMMARY);
    assert_eq!(text(&batch, "mode"), "free");
    assert_eq!(text(&batch, "policy"), "free");
    assert_eq!(text(&batch, "processing"), "running");
    let transitions = transitions_batch(&policy);
    assert_eq!(transitions.num_rows(), 0);
    assert_eq!(
        columns(&transitions),
        TRANSITIONS,
        "an empty transitions section keeps its typed schema"
    );
}

/// `state` at committed licensing time `at`.
fn at_licensing_time(state: &ClusterLicensingState, at: Timestamp) -> ClusterLicensingState {
    let mut moved = state.clone();
    moved.record = Arc::new(LicensingRecord {
        licensing_time: at,
        trust: state.record.trust.clone(),
        mode: state.record.mode.clone(),
    });
    moved
}

/// The `state` and `permitted_until` cells the `capabilities` section reports for `name`.
fn capability_row(batch: &RecordBatch, name: CapabilityName) -> (String, Option<Timestamp>) {
    let conditions = cells::<StringArray>(batch, "condition");
    let row = (0..batch.num_rows())
        .find(|row| conditions.value(*row) == name.as_str())
        .assured("the capabilities section lists every catalog capability");
    let deadlines = cells::<TimestampNanosecondArray>(batch, "permitted_until");
    let deadline = if deadlines.is_null(row) {
        None
    } else {
        Some(Timestamp::from_unix_nanos(deadlines.value(row)))
    };
    (
        cells::<StringArray>(batch, "state").value(row).to_owned(),
        deadline,
    )
}

#[test]
fn a_decision_that_enables_storage_encryption_permits_it_until_the_stop_gate_closes() {
    let (state, _) = activated_with(|decision| {
        decision.conditions.usage.capabilities.insert(
            nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION.to_owned(),
            nervix_licensing_protocol::conditions::ConditionValue::Known(
                nervix_licensing_protocol::conditions::Capability::Enabled,
            ),
        );
    });
    let policy = policy_of(&state);
    assert_eq!(
        policy.capability(CapabilityName::StorageEncryption),
        CapabilityVerdict::Enabled
    );
    assert_eq!(
        policy.capability(CapabilityName::Dummy),
        CapabilityVerdict::Disabled,
        "a capability the decision leaves disabled is disabled"
    );
    let capabilities = capabilities_batch(&policy);
    assert_eq!(capabilities.num_rows(), CapabilityName::ALL.len());
    assert_eq!(
        capability_row(&capabilities, CapabilityName::StorageEncryption),
        ("enabled".to_owned(), None)
    );
    let expired_at = state.record.licensing_time;
    let expired = with_binding(&state, |binding| {
        binding.kind = nervix_models::ActivationKind::Ephemeral;
        binding.ephemeral_expires_at = Some(expired_at);
    });
    let stopped = policy_of(&expired);
    assert!(stopped.processing_stop().is_some());
    assert_eq!(
        stopped.capability(CapabilityName::StorageEncryption),
        CapabilityVerdict::Disabled,
        "an ephemeral activation that ended ends every capability it enabled"
    );
}

#[test]
fn a_released_storage_encryption_stays_permitted_until_its_grace_ends_and_is_disabled_from_then_on()
{
    let (state, _) = activated();
    let transition = test_fixture::capability_transition(TransitionTrigger::Release {
        request_id: test_fixture::id(9),
    });
    let deadline = signed(transition.deadline);
    let released = released(&state, std::slice::from_ref(&transition));
    let policy = policy_of(&released);
    assert_eq!(
        policy.capability(CapabilityName::StorageEncryption),
        CapabilityVerdict::PermittedUntil { deadline }
    );
    assert_eq!(
        policy.capability(CapabilityName::Dummy),
        CapabilityVerdict::Disabled,
        "a transition keeps only the capabilities it names"
    );
    assert_eq!(policy.active_transition_count(), 1);
    let capabilities = capabilities_batch(&policy);
    assert_eq!(
        capability_row(&capabilities, CapabilityName::StorageEncryption),
        ("permitted".to_owned(), Some(deadline))
    );
    assert_eq!(
        capability_row(&capabilities, CapabilityName::Dummy),
        ("disabled".to_owned(), None)
    );

    let transitions = transitions_batch(&policy);
    assert_eq!(columns(&transitions), TRANSITIONS);
    assert_eq!(transitions.num_rows(), 1);
    assert_eq!(
        text(&transitions, "condition"),
        nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION
    );
    assert_eq!(text(&transitions, "previous_kind"), "enabled");
    assert_eq!(text(&transitions, "target_kind"), "disabled");
    for column in ["previous_value", "target_value", "usage_at_start"] {
        assert!(
            cells::<UInt64Array>(&transitions, column).is_null(0),
            "a removed capability has no {column}"
        );
    }

    let just_before = deadline
        .checked_sub(std::time::Duration::from_nanos(1))
        .assured("the fixture deadline is after the epoch");
    assert_eq!(
        policy_of(&at_licensing_time(&released, just_before))
            .capability(CapabilityName::StorageEncryption),
        CapabilityVerdict::PermittedUntil { deadline },
        "the grace holds until its deadline"
    );
    let ended = policy_of(&at_licensing_time(&released, deadline));
    assert_eq!(
        ended.capability(CapabilityName::StorageEncryption),
        CapabilityVerdict::Disabled,
        "the grace ends at its deadline"
    );
    assert_eq!(ended.active_transition_count(), 0);
    assert_eq!(
        capability_row(
            &capabilities_batch(&ended),
            CapabilityName::StorageEncryption
        ),
        ("disabled".to_owned(), None)
    );
}

#[test]
fn every_external_key_provider_reports_its_own_grant_in_catalog_order() {
    use crate::licensing::ExternalKeyProvider;
    let (state, _) = activated_with(|decision| {
        for name in [
            CapabilityName::StorageEncryption,
            ExternalKeyProvider::Vault.capability(),
            ExternalKeyProvider::AzureKeyVault.capability(),
        ] {
            decision.conditions.usage.capabilities.insert(
                name.as_str().to_owned(),
                nervix_licensing_protocol::conditions::ConditionValue::Known(
                    nervix_licensing_protocol::conditions::Capability::Enabled,
                ),
            );
        }
    });
    let capabilities = capabilities_batch(&policy_of(&state));
    let conditions = cells::<StringArray>(&capabilities, "condition");
    let mut listed = Vec::new();
    for row in 0..capabilities.num_rows() {
        listed.push(conditions.value(row));
    }
    assert_eq!(
        listed,
        [
            "licensing.dummy",
            "storage.encryption",
            "storage.encryption.vault",
            "storage.encryption.aws_kms",
            "storage.encryption.google_kms",
            "storage.encryption.azure_key_vault",
            "audit.log",
            "audit.log.streaming",
        ]
    );
    for (provider, state) in [
        (ExternalKeyProvider::Vault, "enabled"),
        (ExternalKeyProvider::AwsKms, "disabled"),
        (ExternalKeyProvider::GoogleKms, "disabled"),
        (ExternalKeyProvider::AzureKeyVault, "enabled"),
    ] {
        assert_eq!(
            capability_row(&capabilities, provider.capability()),
            (state.to_owned(), None),
            "{provider:?} reports its own grant"
        );
    }
}

#[test]
fn each_released_provider_keeps_its_own_deadline_and_a_use_ends_with_the_earliest_it_needs() {
    use crate::licensing::{ExternalKeyProvider, KeyProviderKind, StorageEncryptionUse};
    let (state, _) = activated();
    let release = test_fixture::capability_transition(TransitionTrigger::Release {
        request_id: test_fixture::id(9),
    });
    let removed = |names: &[CapabilityName]| {
        nervix_licensing_protocol::documents::AffectedConditions::Capabilities(
            names
                .iter()
                .map(
                    |name| nervix_licensing_protocol::documents::AffectedCapability {
                        condition: name.as_str().to_owned(),
                    },
                )
                .collect(),
        )
    };
    // The release keeps storage.encryption and Vault; an earlier removal of Azure Key Vault, still
    // under its own grace, carries into the release with its earlier deadline.
    let at_release = nervix_licensing_protocol::documents::Transition {
        affected: removed(&[
            CapabilityName::StorageEncryption,
            ExternalKeyProvider::Vault.capability(),
        ]),
        ..release.clone()
    };
    let earlier_removal = nervix_licensing_protocol::documents::Transition {
        transition_id: test_fixture::id(92),
        deadline: test_fixture::at(40),
        affected: removed(&[ExternalKeyProvider::AzureKeyVault.capability()]),
        ..release
    };
    let later = signed(at_release.deadline);
    let earlier = signed(earlier_removal.deadline);
    assert!(earlier < later);
    let released = released(&state, &[at_release, earlier_removal]);
    let policy = policy_of(&released);
    let capabilities = capabilities_batch(&policy);
    for (name, row) in [
        (
            CapabilityName::StorageEncryption,
            ("permitted".to_owned(), Some(later)),
        ),
        (
            ExternalKeyProvider::Vault.capability(),
            ("permitted".to_owned(), Some(later)),
        ),
        (
            ExternalKeyProvider::AzureKeyVault.capability(),
            ("permitted".to_owned(), Some(earlier)),
        ),
        (
            ExternalKeyProvider::AwsKms.capability(),
            ("disabled".to_owned(), None),
        ),
    ] {
        assert_eq!(capability_row(&capabilities, name), row, "{name:?}");
    }
    assert_eq!(policy.active_transition_count(), 2);

    let vault = KeyProviderKind::External(ExternalKeyProvider::Vault);
    let azure = KeyProviderKind::External(ExternalKeyProvider::AzureKeyVault);
    let aws = KeyProviderKind::External(ExternalKeyProvider::AwsKms);
    let vault_only = StorageEncryptionUse::Write {
        selected: vault,
        metadata: KeyProviderKind::Local,
    };
    let vault_and_azure = StorageEncryptionUse::Read {
        protected_by: vault,
        metadata: azure,
    };
    assert_eq!(
        policy.storage_encryption(vault_only),
        CapabilityVerdict::PermittedUntil { deadline: later }
    );
    assert_eq!(
        policy.storage_encryption(vault_and_azure),
        CapabilityVerdict::PermittedUntil { deadline: earlier },
        "a use ends with the earliest grace it needs"
    );
    assert_eq!(
        policy.storage_encryption(StorageEncryptionUse::Write {
            selected: aws,
            metadata: KeyProviderKind::Local,
        }),
        CapabilityVerdict::Disabled,
        "a provider the license never granted permits nothing"
    );

    let just_before = |deadline: Timestamp| {
        deadline
            .checked_sub(std::time::Duration::from_nanos(1))
            .assured("a fixture deadline is after the epoch")
    };
    let before_earlier = policy_of(&at_licensing_time(&released, just_before(earlier)));
    assert_eq!(
        before_earlier.storage_encryption(vault_and_azure),
        CapabilityVerdict::PermittedUntil { deadline: earlier },
        "the earlier grace holds until its deadline"
    );
    let at_earlier = policy_of(&at_licensing_time(&released, earlier));
    assert_eq!(
        at_earlier.storage_encryption(vault_and_azure),
        CapabilityVerdict::Disabled,
        "the earlier grace ends at its deadline"
    );
    assert_eq!(
        at_earlier.storage_encryption(vault_only),
        CapabilityVerdict::PermittedUntil { deadline: later },
        "the end of Azure Key Vault's grace leaves Vault's use as it was"
    );
    assert_eq!(
        capability_row(
            &capabilities_batch(&at_earlier),
            ExternalKeyProvider::AzureKeyVault.capability()
        ),
        ("disabled".to_owned(), None)
    );
    let before_later = policy_of(&at_licensing_time(&released, just_before(later)));
    assert_eq!(
        before_later.storage_encryption(vault_only),
        CapabilityVerdict::PermittedUntil { deadline: later }
    );
    let at_later = policy_of(&at_licensing_time(&released, later));
    assert_eq!(
        at_later.storage_encryption(vault_only),
        CapabilityVerdict::Disabled
    );
    assert_eq!(at_later.active_transition_count(), 0);
}

#[test]
fn audit_log_capabilities_report_listed_grants_deadlines_and_effective_verdicts_from_one_cut() {
    use crate::licensing::AuditLogUse;

    // Listed vs effective permission: audit.log.streaming enabled alone reports as enabled in
    // DESCRIBE LICENSE while effective Streaming remains Disabled.
    let (streaming_only_state, _) = activated_with(|decision| {
        decision.conditions.usage.capabilities.insert(
            CapabilityName::AuditLogStreaming.as_str().to_owned(),
            nervix_licensing_protocol::conditions::ConditionValue::Known(
                nervix_licensing_protocol::conditions::Capability::Enabled,
            ),
        );
    });
    let streaming_only_policy = policy_of(&streaming_only_state);
    let streaming_only_caps = capabilities_batch(&streaming_only_policy);
    assert_eq!(
        capability_row(&streaming_only_caps, CapabilityName::AuditLog),
        ("disabled".to_owned(), None)
    );
    assert_eq!(
        capability_row(&streaming_only_caps, CapabilityName::AuditLogStreaming),
        ("enabled".to_owned(), None)
    );
    assert_eq!(
        streaming_only_policy.audit_log(AuditLogUse::Collection),
        CapabilityVerdict::Disabled
    );
    assert_eq!(
        streaming_only_policy.audit_log(AuditLogUse::Streaming),
        CapabilityVerdict::Disabled
    );

    // Independent deadlines across release: audit.log.streaming has an earlier removal deadline
    // while audit.log receives the later release deadline.
    let (state, _) = activated();
    let release = test_fixture::capability_transition(TransitionTrigger::Release {
        request_id: test_fixture::id(19),
    });
    let removed = |names: &[CapabilityName]| {
        nervix_licensing_protocol::documents::AffectedConditions::Capabilities(
            names
                .iter()
                .map(
                    |name| nervix_licensing_protocol::documents::AffectedCapability {
                        condition: name.as_str().to_owned(),
                    },
                )
                .collect(),
        )
    };
    let at_release = nervix_licensing_protocol::documents::Transition {
        affected: removed(&[CapabilityName::AuditLog]),
        ..release.clone()
    };
    let earlier_streaming = nervix_licensing_protocol::documents::Transition {
        transition_id: test_fixture::id(93),
        deadline: test_fixture::at(40),
        affected: removed(&[CapabilityName::AuditLogStreaming]),
        ..release
    };
    let later = signed(at_release.deadline);
    let earlier = signed(earlier_streaming.deadline);
    assert!(earlier < later);

    let released = released(&state, &[at_release, earlier_streaming]);
    let policy = policy_of(&released);
    let capabilities = capabilities_batch(&policy);
    assert_eq!(
        capability_row(&capabilities, CapabilityName::AuditLog),
        ("permitted".to_owned(), Some(later))
    );
    assert_eq!(
        capability_row(&capabilities, CapabilityName::AuditLogStreaming),
        ("permitted".to_owned(), Some(earlier))
    );
    assert_eq!(
        policy.audit_log(AuditLogUse::Collection),
        CapabilityVerdict::PermittedUntil { deadline: later }
    );
    assert_eq!(
        policy.audit_log(AuditLogUse::Streaming),
        CapabilityVerdict::PermittedUntil { deadline: earlier }
    );

    let just_before = |deadline: Timestamp| {
        deadline
            .checked_sub(std::time::Duration::from_nanos(1))
            .assured("fixture deadline is after epoch")
    };
    let before_earlier = policy_of(&at_licensing_time(&released, just_before(earlier)));
    assert_eq!(
        before_earlier.audit_log(AuditLogUse::Streaming),
        CapabilityVerdict::PermittedUntil { deadline: earlier }
    );
    let at_earlier = policy_of(&at_licensing_time(&released, earlier));
    assert_eq!(
        at_earlier.audit_log(AuditLogUse::Streaming),
        CapabilityVerdict::Disabled,
        "streaming ends at the exact instant of its deadline"
    );
    assert_eq!(
        at_earlier.audit_log(AuditLogUse::Collection),
        CapabilityVerdict::PermittedUntil { deadline: later },
        "collection stays permitted until its own later deadline"
    );
    assert_eq!(
        capability_row(
            &capabilities_batch(&at_earlier),
            CapabilityName::AuditLogStreaming
        ),
        ("disabled".to_owned(), None)
    );
    let at_later = policy_of(&at_licensing_time(&released, later));
    assert_eq!(
        at_later.audit_log(AuditLogUse::Collection),
        CapabilityVerdict::Disabled
    );
    assert_eq!(at_later.active_transition_count(), 0);
}
