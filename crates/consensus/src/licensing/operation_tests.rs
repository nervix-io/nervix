//! Durable licensing operations through the production state machine.
//!
//! Layer: test harness.
//! - **Owns.** Atomic key/decision installation, stale reply fences and release grant lifetimes.
//! - **Depends on.** Real protocol signatures, current records and production archive codecs.
//! - **Must not know.** Network scheduling, application policy or physical clocks.

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_licensing_protocol::test_fixture;
use uuid::Uuid;

use super::{
    verification_tests::{SignedFixture, admit_activation},
    *,
};
use crate::{
    ConsensusCommand, ConsensusResponse, StateMachineData, apply_consensus_command,
    cluster_identity::tests::{rotation_candidate, rotation_request},
};

fn applied(state: &mut StateMachineData, command: ConsensusCommand) {
    assert_eq!(
        apply_consensus_command(state, &command).response,
        ConsensusResponse::Applied,
        "{command}"
    );
}

fn activated(fixture: &SignedFixture) -> StateMachineData {
    let mut state = fixture.state();
    let decision = fixture.received(&fixture.decision, &[]);
    let binding = ActivationBinding::from_verified(&fixture.decision, "TESTABCD".to_owned())
        .assured("fixture binding");
    let activate = admit_activation(&mut state, binding, decision);
    applied(&mut state, activate);
    state
}

fn record(state: &StateMachineData) -> &LicensingRecord {
    state.licensing.as_ref().verified("licensing installed")
}

fn binding(state: &StateMachineData) -> ActivationBinding {
    let LicensingMode::Activated(activation) = &record(state).mode else {
        panic!("fixture activated");
    };
    activation.binding.clone()
}

fn admit_licensing_effect(
    state: &mut StateMachineData,
    reference: nervix_models::CommandExecutionReference,
    effect: crate::CommandExecutionEffect,
) {
    let at = nervix_models::Timestamp::from_unix_nanos(1);
    let execution = crate::CommandExecution::applying(
        reference,
        nervix_models::UserAccountId::FIRST,
        None,
        [3; 32],
        at,
        effect,
    );
    state.command_executions.insert_admitted(
        execution,
        &crate::CommandExecutionAdmissionPolicy::at(at, std::time::Duration::from_secs(60), 32),
    );
}

fn finish_licensing_command(
    state: &mut StateMachineData,
    reference: &nervix_models::CommandExecutionReference,
    disposition: crate::CommandExecutionDisposition,
) {
    applied(
        state,
        ConsensusCommand::FinishCommandExecution {
            reference: reference.clone(),
            owner: nervix_models::UserAccountId::FIRST,
            request_digest: [3; 32],
            at: nervix_models::Timestamp::from_unix_nanos(2),
            result: Box::new(crate::CommandExecutionResult {
                disposition,
                message: "fixture terminal result".into(),
                diagnostics: Vec::new(),
                statements: Vec::new(),
                transaction: None,
                transaction_admission: None,
                backup: None,
                restore: None,
                drop_report: None,
                stop_report: None,
                memory_warnings: None,
            }),
        },
    );
}

#[test]
fn an_activation_replay_keeps_a_release_pending_and_then_confirmed() {
    let fixture = SignedFixture::new();
    let mut state = fixture.state();
    let decision = fixture.received(&fixture.decision, &[]);
    let binding = fixture.binding(&decision);
    let activate = admit_activation(&mut state, binding.clone(), decision);
    let ConsensusCommand::ActivateLicense { reference } = &activate else {
        panic!("expected an admitted activation");
    };
    assert_eq!(state.licensing_command_outcome(reference), None);
    assert!(matches!(record(&state).mode, LicensingMode::Free { .. }));
    applied(&mut state, activate.clone());
    assert_eq!(
        state.licensing_command_outcome(reference),
        Some(crate::LicensingCommandOutcome::Applied)
    );

    let request_id = test_fixture::id(601);
    let released_at = record(&state).licensing_time;
    applied(
        &mut state,
        ConsensusCommand::ReleaseLicense {
            reference: crate::cluster_identity::tests::reference(request_id),
            binding: Box::new(binding),
            request_id,
            released_at,
        },
    );
    assert!(matches!(&record(&state).mode, LicensingMode::Released(release) if release.awaiting()));
    let pending = state.licensing.clone();
    applied(&mut state, activate.clone());
    assert_eq!(state.licensing, pending);

    applied(
        &mut state,
        ConsensusCommand::ConfirmRelease {
            request_id,
            decision: None,
        },
    );
    assert!(
        matches!(record(&state).mode, LicensingMode::Free { last_release: Some(last) } if last == request_id)
    );
    let confirmed = state.licensing.clone();
    applied(&mut state, activate.clone());
    assert_eq!(state.licensing, confirmed);

    finish_licensing_command(
        &mut state,
        reference,
        crate::CommandExecutionDisposition::Failed,
    );
    assert!(
        state
            .command_executions
            .get(reference)
            .verified("retained activation")
            .is_applying()
    );
    finish_licensing_command(
        &mut state,
        reference,
        crate::CommandExecutionDisposition::Completed {
            already_existed: false,
        },
    );
    assert!(
        !state
            .command_executions
            .get(reference)
            .verified("retained activation")
            .is_applying()
    );
    let replay = apply_consensus_command(&mut state, &activate);
    assert_eq!(
        replay.response,
        ConsensusResponse::Conflict(crate::ConsensusConflict::LicenseDecision {
            reason: LicenseDecisionError::ActivationExecutionMissing,
        })
    );
    assert_eq!(state.licensing, confirmed);
}

#[test]
fn pending_rotation_keeps_its_execution_applying_until_a_terminal_operation_outcome() {
    let fixture = SignedFixture::new();
    let mut state = activated(&fixture);
    let identity = state
        .cluster_identity
        .as_ref()
        .verified("identity")
        .as_ref()
        .clone();
    let request_id = test_fixture::id(721);
    let reference = crate::cluster_identity::tests::reference(request_id);
    admit_licensing_effect(
        &mut state,
        reference.clone(),
        crate::CommandExecutionEffect::RotateLicenseClusterKey {
            identity: Box::new(identity.public()),
            outcome: None,
        },
    );
    applied(
        &mut state,
        ConsensusCommand::BeginClusterKeyRotation {
            identity: Box::new(identity.public()),
            pending_key: Box::new(rotation_candidate(&identity, request_id)),
        },
    );
    for disposition in [
        crate::CommandExecutionDisposition::Failed,
        crate::CommandExecutionDisposition::Completed {
            already_existed: false,
        },
    ] {
        finish_licensing_command(&mut state, &reference, disposition);
        assert!(
            state
                .command_executions
                .get(&reference)
                .verified("admitted execution")
                .is_applying(),
            "a pending rotation has no definitive command outcome"
        );
    }
    applied(
        &mut state,
        ConsensusCommand::AbandonClusterKeyRotation {
            reference: reference.clone(),
            request_id,
            code: nervix_licensing_vocabulary::ProblemCode::ProofInvalid,
        },
    );
    finish_licensing_command(
        &mut state,
        &reference,
        crate::CommandExecutionDisposition::Failed,
    );
    assert!(matches!(
        &state.command_executions.get(&reference).verified("retained outcome").state,
        crate::CommandExecutionState::Finished { result, .. }
            if result.disposition == crate::CommandExecutionDisposition::Failed
    ));
}

#[test]
fn committed_rotation_outcomes_survive_later_keys_before_response_storage() {
    let fixture = SignedFixture::new();
    let mut state = fixture.state();
    let mut first = None;
    for id in [701, 702, 703] {
        let identity = state
            .cluster_identity
            .as_ref()
            .verified("identity installed")
            .as_ref()
            .clone();
        let pending = rotation_candidate(&identity, test_fixture::id(id));
        let reference = crate::cluster_identity::tests::reference(test_fixture::id(id));
        admit_licensing_effect(
            &mut state,
            reference.clone(),
            crate::CommandExecutionEffect::RotateLicenseClusterKey {
                identity: Box::new(identity.public()),
                outcome: None,
            },
        );
        let command = ConsensusCommand::BeginClusterKeyRotation {
            identity: Box::new(identity.public()),
            pending_key: Box::new(pending),
        };
        applied(&mut state, command.clone());
        assert_eq!(
            state.licensing_command_outcome(&reference),
            Some(crate::LicensingCommandOutcome::Applied)
        );
        if first.is_none() {
            first = Some((reference, command));
        }
    }
    let (reference, command) = first.verified("three commands ran");
    let saved = state.cluster_identity.clone();
    applied(&mut state, command);
    assert_eq!(state.cluster_identity, saved);
    assert_eq!(
        saved
            .as_ref()
            .verified("identity")
            .public()
            .key_generation
            .get(),
        4
    );
    let execution = state
        .command_executions
        .get(&reference)
        .verified("original applying execution retained");
    let bytes = crate::durable_batch::DurableBatch::encode(execution, 65536)
        .assured("bounded command fits");
    let restored: crate::CommandExecution =
        crate::storage_decode(&bytes).assured("complete command progress decodes");
    assert_eq!(&restored, execution);
}

#[test]
fn committed_rotation_defers_a_stale_failure_until_its_success_is_recovered() {
    let fixture = SignedFixture::new();
    let mut state = fixture.state();
    let identity = state
        .cluster_identity
        .as_ref()
        .verified("identity")
        .as_ref()
        .clone();
    let request_id = test_fixture::id(722);
    let reference = crate::cluster_identity::tests::reference(request_id);
    admit_licensing_effect(
        &mut state,
        reference.clone(),
        crate::CommandExecutionEffect::RotateLicenseClusterKey {
            identity: Box::new(identity.public()),
            outcome: None,
        },
    );
    applied(
        &mut state,
        ConsensusCommand::BeginClusterKeyRotation {
            identity: Box::new(identity.public()),
            pending_key: Box::new(rotation_candidate(&identity, request_id)),
        },
    );
    let before = state.command_executions.get(&reference).cloned();
    finish_licensing_command(
        &mut state,
        &reference,
        crate::CommandExecutionDisposition::Failed,
    );
    assert_eq!(
        state.command_executions.get(&reference),
        before.as_ref(),
        "a stale failure cannot overwrite the committed rotation"
    );
    finish_licensing_command(
        &mut state,
        &reference,
        crate::CommandExecutionDisposition::Completed {
            already_existed: false,
        },
    );
    assert!(matches!(
        &state.command_executions.get(&reference).verified("retained outcome").state,
        crate::CommandExecutionState::Finished { result, .. }
            if result.disposition == crate::CommandExecutionDisposition::Completed { already_existed: false }
    ));
    assert_eq!(
        state
            .cluster_identity
            .as_ref()
            .verified("identity")
            .public()
            .key_generation
            .get(),
        2
    );
}

#[test]
fn abandoned_rotation_defers_a_stale_success_until_its_refusal_is_recovered() {
    let fixture = SignedFixture::new();
    let mut state = activated(&fixture);
    let identity = state
        .cluster_identity
        .as_ref()
        .verified("identity")
        .as_ref()
        .clone();
    let request_id = test_fixture::id(723);
    let reference = crate::cluster_identity::tests::reference(request_id);
    admit_licensing_effect(
        &mut state,
        reference.clone(),
        crate::CommandExecutionEffect::RotateLicenseClusterKey {
            identity: Box::new(identity.public()),
            outcome: None,
        },
    );
    applied(
        &mut state,
        ConsensusCommand::BeginClusterKeyRotation {
            identity: Box::new(identity.public()),
            pending_key: Box::new(rotation_candidate(&identity, request_id)),
        },
    );
    applied(
        &mut state,
        ConsensusCommand::AbandonClusterKeyRotation {
            reference: reference.clone(),
            request_id,
            code: nervix_licensing_vocabulary::ProblemCode::ProofInvalid,
        },
    );
    let before = state.command_executions.get(&reference).cloned();
    finish_licensing_command(
        &mut state,
        &reference,
        crate::CommandExecutionDisposition::Completed {
            already_existed: false,
        },
    );
    assert_eq!(
        state.command_executions.get(&reference),
        before.as_ref(),
        "a stale success cannot overwrite the committed refusal"
    );
    finish_licensing_command(
        &mut state,
        &reference,
        crate::CommandExecutionDisposition::Failed,
    );
    assert!(
        !state
            .command_executions
            .get(&reference)
            .verified("retained outcome")
            .is_applying()
    );
}

#[test]
fn committed_release_defers_a_stale_failure_until_its_success_is_recovered() {
    let fixture = SignedFixture::new();
    let mut state = activated(&fixture);
    let binding = binding(&state);
    let request_id = test_fixture::id(724);
    let reference = crate::cluster_identity::tests::reference(request_id);
    admit_licensing_effect(
        &mut state,
        reference.clone(),
        crate::CommandExecutionEffect::ReleaseLicense {
            binding: Box::new(binding.clone()),
            outcome: None,
        },
    );
    let released_at = record(&state).licensing_time;
    applied(
        &mut state,
        ConsensusCommand::ReleaseLicense {
            reference: reference.clone(),
            binding: Box::new(binding),
            request_id,
            released_at,
        },
    );
    let before = state.command_executions.get(&reference).cloned();
    finish_licensing_command(
        &mut state,
        &reference,
        crate::CommandExecutionDisposition::Failed,
    );
    assert_eq!(
        state.command_executions.get(&reference),
        before.as_ref(),
        "a stale failure cannot overwrite the committed release"
    );
    finish_licensing_command(
        &mut state,
        &reference,
        crate::CommandExecutionDisposition::Completed {
            already_existed: false,
        },
    );
    assert!(
        !state
            .command_executions
            .get(&reference)
            .verified("retained outcome")
            .is_applying()
    );
    let LicensingMode::Released(release) = &record(&state).mode else {
        panic!("release remains committed")
    };
    assert!(
        release.awaiting(),
        "command completion does not await remote capacity confirmation"
    );
}

#[test]
fn abandoned_rotation_retains_its_refusal_without_touching_the_next_pending_key() {
    let fixture = SignedFixture::new();
    let mut state = activated(&fixture);
    let original = state
        .cluster_identity
        .as_ref()
        .verified("identity")
        .as_ref()
        .clone();
    let request_id = test_fixture::id(711);
    let pending = rotation_candidate(&original, request_id);
    let reference = crate::cluster_identity::tests::reference(request_id);
    admit_licensing_effect(
        &mut state,
        reference.clone(),
        crate::CommandExecutionEffect::RotateLicenseClusterKey {
            identity: Box::new(original.public()),
            outcome: None,
        },
    );
    let command = ConsensusCommand::BeginClusterKeyRotation {
        identity: Box::new(original.public()),
        pending_key: Box::new(pending),
    };
    applied(&mut state, command.clone());
    applied(
        &mut state,
        ConsensusCommand::AbandonClusterKeyRotation {
            reference: reference.clone(),
            request_id,
            code: nervix_licensing_vocabulary::ProblemCode::ProofInvalid,
        },
    );
    let later = rotation_candidate(&original, test_fixture::id(712));
    applied(
        &mut state,
        ConsensusCommand::BeginClusterKeyRotation {
            identity: Box::new(original.public()),
            pending_key: Box::new(later),
        },
    );
    let saved = state.cluster_identity.clone();
    applied(&mut state, command);
    assert_eq!(state.cluster_identity, saved);
    assert_eq!(
        state.licensing_command_outcome(&reference),
        Some(crate::LicensingCommandOutcome::Refused {
            code: nervix_licensing_vocabulary::ProblemCode::ProofInvalid
        })
    );
}

fn start_rotation(
    fixture: &SignedFixture,
    state: &mut StateMachineData,
    request_id: Uuid,
) -> crate::ClusterKeyRotation {
    let identity = state
        .cluster_identity
        .as_ref()
        .verified("identity installed")
        .as_ref()
        .clone();
    let pending = rotation_candidate(&identity, request_id);
    applied(
        state,
        ConsensusCommand::BeginClusterKeyRotation {
            identity: Box::new(identity.public()),
            pending_key: Box::new(pending.clone()),
        },
    );
    let prepared = rotation_request(
        &identity,
        &pending,
        fixture.decision.activation.activation_id,
        fixture.decision.decision_revision,
        fixture.decision.conditions.conditions_revision,
        record(state).licensing_time,
        fixture.decision.service.clone(),
    );
    applied(
        state,
        ConsensusCommand::PrepareClusterKeyRotationRequest {
            request_id,
            request: Box::new(prepared),
        },
    );
    state
        .cluster_identity
        .as_ref()
        .verified("identity installed")
        .pending_rotation()
        .verified("pending rotation retained")
}

#[test]
fn rotated_key_and_decision_commit_atomically_without_moving_any_deadline() {
    let mut fixture = SignedFixture::new();
    fixture.decision.activation.kind = nervix_models::ActivationKind::Ephemeral;
    fixture.decision.activation.ephemeral_expires_at = Some(test_fixture::at(3600));
    fixture.decision.timing.ephemeral_expires_at = Some(test_fixture::at(3600));
    let mut state = activated(&fixture);
    let request_id = test_fixture::id(101);
    let rotation = start_rotation(&fixture, &mut state, request_id);
    assert_eq!(
        state
            .cluster_identity
            .as_ref()
            .verified("identity")
            .public()
            .key_generation
            .get(),
        1
    );
    let mut decision = fixture.decision.clone();
    decision.decision_revision += 1;
    decision.decision_id = test_fixture::id(102);
    decision.issued_at = nervix_models::Timestamp::try_from(fixture.decision.timing.refresh_after)
        .assured("fixture time")
        .checked_add(std::time::Duration::from_secs(1))
        .assured("bounded receipt")
        .into_datetime();
    decision.in_reply_to = request_id;
    decision.activation.generation = 2;
    decision.activation.cluster_key_kid = rotation.next_identity.kid;
    let received = fixture.received(&decision, &record(&state).trust);
    let before = record(&state).clone();
    let wrong = ConsensusCommand::ApplyLicenseDecision {
        decision: Box::new(received.clone()),
        expected_revision: fixture.decision.decision_revision,
    };
    assert!(matches!(
        apply_consensus_command(&mut state, &wrong).response,
        ConsensusResponse::Conflict(_)
    ));
    assert_eq!(record(&state), &before);
    let mut shifted = decision.clone();
    shifted.timing.refresh_after = nervix_models::Timestamp::try_from(shifted.timing.refresh_after)
        .assured("fixture time")
        .checked_add(std::time::Duration::from_secs(1))
        .assured("bounded deadline")
        .into_datetime();
    let bad = fixture.received(&shifted, &record(&state).trust);
    assert!(matches!(
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::CompleteClusterKeyRotation {
                request_id,
                decision: Box::new(bad)
            }
        )
        .response,
        ConsensusResponse::Conflict(_)
    ));
    assert_eq!(record(&state), &before);
    applied(
        &mut state,
        ConsensusCommand::CompleteClusterKeyRotation {
            request_id,
            decision: Box::new(received),
        },
    );
    let identity = state
        .cluster_identity
        .as_ref()
        .verified("identity retained")
        .public();
    assert_eq!(identity.key_generation.get(), 2);
    assert_eq!(identity.cluster_uid, fixture.identity.public().cluster_uid);
    assert!(
        state
            .cluster_identity
            .as_ref()
            .verified("identity")
            .pending_rotation()
            .is_none()
    );
    let verified = state
        .licensing_verification
        .as_ref()
        .verified("view")
        .as_ref()
        .assured("rotated decision verifies");
    assert_eq!(verified.decision.timing, fixture.decision.timing);
    assert_eq!(
        verified.decision.activation.ephemeral_expires_at,
        fixture.decision.activation.ephemeral_expires_at
    );
    let encoded =
        crate::durable_batch::DurableBatch::encode(record(&state), 65536).assured("record fits");
    let restored: LicensingRecord = crate::storage_decode(&encoded).assured("record decodes");
    assert_eq!(
        restored.verify(&identity, &fixture.environment),
        state.licensing_verification
    );
}

#[test]
fn release_commits_before_confirmation_and_keeps_its_signer_across_local_rotations() {
    let fixture = SignedFixture::new();
    let mut state = activated(&fixture);
    let original = state
        .cluster_identity
        .as_ref()
        .verified("identity")
        .public();
    let binding = binding(&state);
    let request_id = test_fixture::id(201);
    let released_at = record(&state).licensing_time;
    applied(
        &mut state,
        ConsensusCommand::ReleaseLicense {
            reference: crate::cluster_identity::tests::reference(test_fixture::id(1)),
            binding: Box::new(binding.clone()),
            request_id,
            released_at,
        },
    );
    let LicensingMode::Released(release) = &record(&state).mode else {
        panic!("release committed");
    };
    assert!(release.awaiting());
    assert_eq!(release.grants_until, None);
    let mut common = fixture.signing.common();
    common.cluster_uid = release.identity.cluster_uid;
    common.key_generation = release.identity.key_generation.get();
    common.request_id = release.request_id;
    common.sent_at = release.released_at.into_datetime();
    common.aud = fixture.decision.service.clone();
    let request = nervix_licensing_protocol::requests::Request::Release {
        common,
        activation_id: release.activation.binding.activation_id,
        state: nervix_licensing_protocol::requests::CommittedState {
            applied_decision_revision: release.activation.decision.revision,
            applied_conditions_revision: release.activation.decision.conditions_revision,
            licensing_time: release.released_at.into_datetime(),
        },
        grants_until: release.released_at.into_datetime(),
        reason: "operator_release".to_owned(),
    };
    let signer = nervix_licensing_protocol::document::DocumentSigner::from_pkcs8(
        &fixture.identity.retain_release_key().private_pkcs8.0,
    )
    .assured("release fixture signer");
    let prepared = PreparedLicensingRequest::new(
        signer
            .sign(&request, test_fixture::limits())
            .assured("bounded release request signs"),
        released_at
            .checked_add(std::time::Duration::from_secs(1))
            .assured("bounded challenge"),
        test_fixture::limits(),
    )
    .assured("bounded request retained");
    applied(
        &mut state,
        ConsensusCommand::PrepareLicenseReleaseRequest {
            request_id,
            request: Box::new(prepared),
        },
    );
    for id in [202, 203] {
        let identity = state
            .cluster_identity
            .as_ref()
            .verified("identity")
            .as_ref()
            .clone();
        let pending = rotation_candidate(&identity, test_fixture::id(id));
        applied(
            &mut state,
            ConsensusCommand::BeginClusterKeyRotation {
                identity: Box::new(identity.public()),
                pending_key: Box::new(pending),
            },
        );
    }
    let LicensingMode::Released(release) = &record(&state).mode else {
        panic!("confirmation still pending");
    };
    assert_eq!(release.identity, original);
    assert!(release.signing_key().is_some());
    record(&state)
        .validate(
            &state
                .cluster_identity
                .as_ref()
                .verified("identity")
                .public(),
        )
        .assured("retained release validates after rotations");
    applied(
        &mut state,
        ConsensusCommand::ConfirmRelease {
            request_id,
            decision: None,
        },
    );
    assert!(
        matches!(record(&state).mode, LicensingMode::Free { last_release: Some(id) } if id == request_id)
    );
    applied(
        &mut state,
        ConsensusCommand::ConfirmRelease {
            request_id,
            decision: None,
        },
    );
    applied(
        &mut state,
        ConsensusCommand::ReleaseLicense {
            reference: crate::cluster_identity::tests::reference(test_fixture::id(1)),
            binding: Box::new(binding),
            request_id,
            released_at,
        },
    );
}

#[test]
fn a_release_awaits_its_confirmation_past_the_former_offline_deadline() {
    let mut fixture = SignedFixture::new();
    fixture.decision.timing.valid_until = Some(test_fixture::at(600));
    let mut state = activated(&fixture);
    let binding = binding(&state);
    let released_at = record(&state).licensing_time;
    applied(
        &mut state,
        ConsensusCommand::ReleaseLicense {
            reference: crate::cluster_identity::tests::reference(test_fixture::id(801)),
            binding: Box::new(binding),
            request_id: test_fixture::id(802),
            released_at,
        },
    );
    let until = fixture
        .decision
        .timing
        .valid_until
        .verified("bounded fixture allowance");
    applied(
        &mut state,
        ConsensusCommand::AdvanceLicensingTime {
            observed_at: nervix_models::Timestamp::try_from(until).assured("fixture deadline fits"),
        },
    );
    assert!(matches!(&record(&state).mode, LicensingMode::Released(release) if release.awaiting()));
}

#[test]
fn expired_release_is_a_typed_conflict_and_leaves_every_record_intact() {
    let mut fixture = SignedFixture::new();
    fixture.decision.activation.kind = nervix_models::ActivationKind::Ephemeral;
    fixture.decision.activation.ephemeral_expires_at = Some(test_fixture::at(3600));
    fixture.decision.timing.ephemeral_expires_at = Some(test_fixture::at(3600));
    let mut state = activated(&fixture);
    let binding = binding(&state);
    let before = state.licensing.clone();
    let result = apply_consensus_command(
        &mut state,
        &ConsensusCommand::ReleaseLicense {
            reference: crate::cluster_identity::tests::reference(test_fixture::id(1)),
            binding: Box::new(binding),
            request_id: test_fixture::id(301),
            released_at: nervix_models::Timestamp::try_from(test_fixture::at(3600))
                .assured("fixture time"),
        },
    );
    assert_eq!(
        result.response,
        ConsensusResponse::Conflict(crate::ConsensusConflict::LicenseDecision {
            reason: LicenseDecisionError::Expired
        })
    );
    assert_eq!(state.licensing, before);
    let report = crate::Proposer::applied_response(result.response)
        .expect_err("expiry remains a typed refusal at the proposer");
    assert_eq!(
        report.downcast_ref::<LicenseDecisionError>(),
        Some(&LicenseDecisionError::Expired)
    );
    assert!(
        crate::ConsensusError::report_message(&report)
            .contains("expired ephemeral activation cannot be released")
    );
}

#[test]
fn admission_bindings_fence_late_release_and_rotation_commands() {
    let fixture = SignedFixture::new();
    let mut state = activated(&fixture);
    let original = state
        .cluster_identity
        .as_ref()
        .verified("identity")
        .as_ref()
        .clone();
    let mut unrelated = binding(&state);
    unrelated.activation_id = test_fixture::id(401);
    let before = state.licensing.clone();
    let released_at = record(&state).licensing_time;
    let result = apply_consensus_command(
        &mut state,
        &ConsensusCommand::ReleaseLicense {
            reference: crate::cluster_identity::tests::reference(test_fixture::id(1)),
            binding: Box::new(unrelated),
            request_id: test_fixture::id(402),
            released_at,
        },
    );
    assert_eq!(
        result.response,
        ConsensusResponse::Conflict(crate::ConsensusConflict::LicenseDecision {
            reason: LicenseDecisionError::Binding
        })
    );
    assert_eq!(state.licensing, before);
    let mut wrong = original.public();
    wrong.key_generation = std::num::NonZeroU64::new(2).verified("nonzero fixture");
    let result = apply_consensus_command(
        &mut state,
        &ConsensusCommand::BeginClusterKeyRotation {
            identity: Box::new(wrong),
            pending_key: Box::new(rotation_candidate(&original, test_fixture::id(403))),
        },
    );
    assert!(matches!(
        result.response,
        ConsensusResponse::Conflict(crate::ConsensusConflict::ClusterKeyRotation {
            reason: crate::ClusterIdentityError::StaleRotation
        })
    ));
    assert_eq!(state.cluster_identity.as_deref(), Some(&original));
}

#[test]
fn new_activation_supersedes_release_and_late_confirmation_cannot_replace_it() {
    let fixture = SignedFixture::new();
    let mut state = activated(&fixture);
    let binding = binding(&state);
    let released_at = record(&state).licensing_time;
    let request_id = test_fixture::id(601);
    let reference = crate::cluster_identity::tests::reference(test_fixture::id(1));
    admit_licensing_effect(
        &mut state,
        reference.clone(),
        crate::CommandExecutionEffect::ReleaseLicense {
            binding: Box::new(binding.clone()),
            outcome: None,
        },
    );
    let release = ConsensusCommand::ReleaseLicense {
        reference,
        binding: Box::new(binding),
        request_id,
        released_at,
    };
    applied(&mut state, release.clone());
    let mut decision = fixture.decision.clone();
    decision.activation.activation_id = test_fixture::id(602);
    decision.decision_revision = 1;
    decision.decision_id = test_fixture::id(603);
    decision.in_reply_to = test_fixture::id(604);
    let received = fixture.received(&decision, &record(&state).trust);
    let binding = ActivationBinding::from_verified(&decision, "TESTABCD".to_owned())
        .assured("new independent binding");
    let activate = admit_activation(&mut state, binding, received);
    applied(&mut state, activate);
    let current = state.licensing.clone();
    applied(&mut state, release);
    assert_eq!(state.licensing, current);
    assert!(matches!(
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::ConfirmRelease {
                request_id,
                decision: None
            }
        )
        .response,
        ConsensusResponse::Conflict(_)
    ));
    assert_eq!(state.licensing, current);
}

/// A signed fixture whose decision enables `storage.encryption`.
fn enabling_storage_encryption() -> SignedFixture {
    use nervix_licensing_protocol::conditions::{Capability, ConditionValue, STORAGE_ENCRYPTION};
    let mut fixture = SignedFixture::new();
    fixture.decision.conditions.usage.capabilities.insert(
        STORAGE_ENCRYPTION.to_owned(),
        ConditionValue::Known(Capability::Enabled),
    );
    fixture
}

/// The entries that keep `storage.encryption` after its removal.
fn storage_encryption_removed() -> nervix_licensing_protocol::documents::AffectedConditions {
    nervix_licensing_protocol::documents::AffectedConditions::Capabilities(vec![
        nervix_licensing_protocol::documents::AffectedCapability {
            condition: nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION.to_owned(),
        },
    ])
}

/// The capability removal grace the fixture decision signs.
fn capability_grace(fixture: &SignedFixture) -> std::time::Duration {
    let policy = nervix_licensing_protocol::impact::TransitionPolicy::from_operating(
        &fixture.decision.conditions.operating,
    )
    .assured("the fixture plan bounds both graces");
    std::time::Duration::from_secs(policy.capability_removal_grace_seconds)
}

/// The transitions an activated cluster has committed.
fn committed(state: &StateMachineData) -> Vec<CommittedTransition> {
    let LicensingMode::Activated(activation) = &record(state).mode else {
        panic!("the cluster holds its activation");
    };
    activation.transitions.values().cloned().collect()
}

#[test]
fn a_decision_that_removes_storage_encryption_commits_a_grace_from_its_receipt_until_enabled_again()
{
    use nervix_licensing_protocol::conditions::{Capability, ConditionValue, STORAGE_ENCRYPTION};
    let fixture = enabling_storage_encryption();
    let mut state = activated(&fixture);
    assert!(committed(&state).is_empty());

    let mut removal = fixture.decision.clone();
    removal
        .conditions
        .usage
        .capabilities
        .remove(STORAGE_ENCRYPTION);
    removal.conditions.conditions_revision += 1;
    removal.decision_revision += 1;
    removal.decision_id = test_fixture::id(101);
    removal.in_reply_to = test_fixture::id(11);
    let received = fixture.received(&removal, &record(&state).trust);
    let received_at = received.received_at;
    applied(
        &mut state,
        ConsensusCommand::ApplyLicenseDecision {
            decision: Box::new(received.clone()),
            expected_revision: fixture.decision.decision_revision,
        },
    );
    let entries = committed(&state);
    let [entry] = entries.as_slice() else {
        panic!("one transition keeps the removed capability: {entries:?}");
    };
    assert_eq!(entry.transition.affected, storage_encryption_removed());
    assert_eq!(
        entry.transition.reason,
        nervix_licensing_protocol::documents::TransitionReason::PlanChanged
    );
    assert_eq!(
        entry.transition.started_at,
        received_at.into_datetime(),
        "the grace starts when the cluster receives the removal"
    );
    let deadline = received_at
        .checked_add(capability_grace(&fixture))
        .assured("the fixture grace fits the timestamp coordinate");
    assert_eq!(entry.transition.deadline, deadline.into_datetime());
    assert_eq!(
        entry.until(),
        deadline,
        "an unbounded allowance bounds nothing"
    );
    assert!(
        !entry.acknowledged(),
        "the service has not acknowledged it yet"
    );

    let saved = record(&state).clone();
    applied(
        &mut state,
        ConsensusCommand::ApplyLicenseDecision {
            decision: Box::new(received),
            expected_revision: u64::MAX,
        },
    );
    assert_eq!(
        record(&state),
        &saved,
        "a replayed decision starts no second grace and moves no deadline"
    );

    let mut restored = removal.clone();
    restored.conditions.usage.capabilities.insert(
        STORAGE_ENCRYPTION.to_owned(),
        ConditionValue::Known(Capability::Enabled),
    );
    restored.conditions.conditions_revision += 1;
    restored.decision_revision += 1;
    restored.decision_id = test_fixture::id(102);
    restored.in_reply_to = test_fixture::id(12);
    let received = fixture.received(&restored, &record(&state).trust);
    applied(
        &mut state,
        ConsensusCommand::ApplyLicenseDecision {
            decision: Box::new(received),
            expected_revision: removal.decision_revision,
        },
    );
    assert!(
        committed(&state).is_empty(),
        "a decision that enables the capability again ends its grace"
    );
}

#[test]
fn a_suspension_a_revocation_and_a_transfer_keep_an_enabled_storage_encryption_for_its_grace() {
    use nervix_licensing_protocol::{conditions::FREE_POLICY, documents::DecisionStatus};
    for (offset, status) in [
        DecisionStatus::Suspended,
        DecisionStatus::Revoked,
        DecisionStatus::Transferred,
    ]
    .into_iter()
    .enumerate()
    {
        let fixture = enabling_storage_encryption();
        let mut state = activated(&fixture);
        let offset = u128::try_from(offset).assured("three statuses fit u128");
        let mut ended = fixture.decision.clone();
        ended.status = status;
        // A status other than active resolves to the free policy, a new conditions revision.
        ended.conditions.usage = FREE_POLICY.usage();
        ended.conditions.conditions_revision += 1;
        ended.decision_revision += 1;
        ended.decision_id = test_fixture::id(301 + offset);
        ended.in_reply_to = test_fixture::id(311 + offset);
        let received = fixture.received(&ended, &record(&state).trust);
        let received_at = received.received_at;
        applied(
            &mut state,
            ConsensusCommand::ApplyLicenseDecision {
                decision: Box::new(received),
                expected_revision: fixture.decision.decision_revision,
            },
        );
        let entries = committed(&state);
        let [entry] = entries.as_slice() else {
            panic!("a {status:?} decision keeps the capability under one transition: {entries:?}");
        };
        assert_eq!(entry.transition.affected, storage_encryption_removed());
        assert_eq!(
            entry.transition.started_at,
            received_at.into_datetime(),
            "a {status:?} decision's grace starts at its receipt"
        );
        let deadline = received_at
            .checked_add(capability_grace(&fixture))
            .assured("the fixture grace fits the timestamp coordinate");
        assert_eq!(entry.transition.deadline, deadline.into_datetime());
    }
}

#[test]
fn the_end_of_the_term_and_a_release_keep_an_enabled_storage_encryption_for_its_grace() {
    let fixture = enabling_storage_encryption();
    let mut state = activated(&fixture);
    let term_ended = nervix_models::Timestamp::try_from(fixture.decision.timing.term_ends_at)
        .assured("the fixture term end fits the timestamp coordinate");
    applied(
        &mut state,
        ConsensusCommand::AdvanceLicensingTime {
            observed_at: term_ended,
        },
    );
    let entries = committed(&state);
    let [entry] = entries.as_slice() else {
        panic!("the term's end keeps the capability under one transition: {entries:?}");
    };
    assert_eq!(entry.transition.affected, storage_encryption_removed());
    assert_eq!(
        entry.transition.reason,
        nervix_licensing_protocol::documents::TransitionReason::TermEnded
    );
    assert_eq!(entry.transition.started_at, term_ended.into_datetime());

    let fixture = enabling_storage_encryption();
    let mut state = activated(&fixture);
    let released_at = record(&state).licensing_time;
    let released = binding(&state);
    applied(
        &mut state,
        ConsensusCommand::ReleaseLicense {
            reference: crate::cluster_identity::tests::reference(test_fixture::id(1)),
            binding: Box::new(released),
            request_id: test_fixture::id(201),
            released_at,
        },
    );
    let LicensingMode::Released(release) = &record(&state).mode else {
        panic!("release committed");
    };
    let [transition] = release.transitions.values() else {
        panic!("the release keeps the capability under one transition");
    };
    assert_eq!(transition.affected, storage_encryption_removed());
    assert_eq!(
        transition.reason,
        nervix_licensing_protocol::documents::TransitionReason::Released
    );
    assert_eq!(transition.started_at, released_at.into_datetime());
    let deadline = released_at
        .checked_add(capability_grace(&fixture))
        .assured("the fixture grace fits the timestamp coordinate");
    assert_eq!(
        release.grants_until,
        Some(deadline),
        "the release keeps its mode until the grace ends"
    );
    record(&state)
        .validate(
            &state
                .cluster_identity
                .as_ref()
                .verified("identity")
                .public(),
        )
        .assured("a release that keeps a removed capability validates as a stored record");
}

#[test]
fn a_new_activation_after_a_release_starts_from_the_free_policy_and_keeps_no_earlier_grant() {
    let fixture = enabling_storage_encryption();
    let mut state = activated(&fixture);
    let binding = binding(&state);
    let released_at = record(&state).licensing_time;
    let reference = crate::cluster_identity::tests::reference(test_fixture::id(1));
    admit_licensing_effect(
        &mut state,
        reference.clone(),
        crate::CommandExecutionEffect::ReleaseLicense {
            binding: Box::new(binding.clone()),
            outcome: None,
        },
    );
    applied(
        &mut state,
        ConsensusCommand::ReleaseLicense {
            reference,
            binding: Box::new(binding),
            request_id: test_fixture::id(601),
            released_at,
        },
    );
    let mut decision = fixture.decision.clone();
    decision
        .conditions
        .usage
        .capabilities
        .remove(nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION);
    decision.activation.activation_id = test_fixture::id(602);
    decision.decision_revision = 1;
    // A new activation numbers its own conditions revisions.
    decision.conditions.conditions_revision = 1;
    decision.decision_id = test_fixture::id(603);
    decision.in_reply_to = test_fixture::id(604);
    let received = fixture.received(&decision, &record(&state).trust);
    let binding = ActivationBinding::from_verified(&decision, "TESTABCD".to_owned())
        .assured("new independent binding");
    let activate = admit_activation(&mut state, binding, received);
    applied(&mut state, activate);
    assert!(
        committed(&state).is_empty(),
        "a license that does not enable storage.encryption removes nothing another activation \
         granted"
    );
}

/// `storage.encryption` and its four external key providers, in catalog order.
const STORAGE_CAPABILITIES: [&str; 5] = [
    nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION,
    nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION_VAULT,
    nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION_AWS_KMS,
    nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION_GOOGLE_KMS,
    nervix_licensing_protocol::conditions::STORAGE_ENCRYPTION_AZURE_KEY_VAULT,
];

/// A signed fixture whose decision enables each of `names`.
fn enabling(names: &[&str]) -> SignedFixture {
    use nervix_licensing_protocol::conditions::{Capability, ConditionValue};
    let mut fixture = SignedFixture::new();
    for name in names {
        fixture.decision.conditions.usage.capabilities.insert(
            (*name).to_owned(),
            ConditionValue::Known(Capability::Enabled),
        );
    }
    fixture
}

/// The entries that keep `names` after their removal, in the order a transition lists them.
fn kept(names: &[&str]) -> nervix_licensing_protocol::documents::AffectedConditions {
    nervix_licensing_protocol::documents::AffectedConditions::Capabilities(
        names
            .iter()
            .map(
                |name| nervix_licensing_protocol::documents::AffectedCapability {
                    condition: (*name).to_owned(),
                },
            )
            .collect(),
    )
}

/// The decision after `previous` that gives each capability `changes` names its state, issued and
/// received `seconds` after `previous`, with the next decision and conditions revisions.
fn changing(
    previous: &nervix_licensing_protocol::documents::Decision,
    changes: &[(&str, nervix_licensing_protocol::conditions::Capability)],
    seconds: u64,
    id: u128,
) -> nervix_licensing_protocol::documents::Decision {
    use nervix_licensing_protocol::conditions::ConditionValue;
    let mut next = previous.clone();
    for (name, state) in changes {
        next.conditions
            .usage
            .capabilities
            .insert((*name).to_owned(), ConditionValue::Known(*state));
    }
    next.conditions.conditions_revision += 1;
    next.decision_revision += 1;
    next.decision_id = test_fixture::id(id);
    next.in_reply_to = test_fixture::id(id + 1_000);
    next.issued_at = nervix_models::Timestamp::try_from(previous.issued_at)
        .assured("the fixture issue time fits the timestamp coordinate")
        .checked_add(std::time::Duration::from_secs(seconds))
        .assured("a few seconds later fits the timestamp coordinate")
        .into_datetime();
    next
}

/// Applies `decision`, which follows the one at `expected_revision`, and returns its receipt time.
fn apply_decision(
    state: &mut StateMachineData,
    fixture: &SignedFixture,
    decision: &nervix_licensing_protocol::documents::Decision,
    expected_revision: u64,
) -> nervix_models::Timestamp {
    let received = fixture.received(decision, &record(state).trust);
    let received_at = received.received_at;
    applied(
        state,
        ConsensusCommand::ApplyLicenseDecision {
            decision: Box::new(received),
            expected_revision,
        },
    );
    received_at
}

/// The committed transition that keeps `name`; exactly one does.
fn keeping(state: &StateMachineData, name: &str) -> CommittedTransition {
    let entries: Vec<CommittedTransition> = committed(state)
        .into_iter()
        .filter(|entry| entry.transition.affected.keeps_capability(name))
        .collect();
    let [entry] = entries.as_slice() else {
        panic!("one transition keeps {name}: {entries:?}");
    };
    entry.clone()
}

#[test]
fn each_external_key_provider_removal_keeps_its_own_grace_and_a_later_removal_moves_no_deadline() {
    use nervix_licensing_protocol::conditions::{
        Capability, STORAGE_ENCRYPTION_AZURE_KEY_VAULT, STORAGE_ENCRYPTION_GOOGLE_KMS,
        STORAGE_ENCRYPTION_VAULT,
    };
    let fixture = enabling(&STORAGE_CAPABILITIES);
    let mut state = activated(&fixture);
    let grace = capability_grace(&fixture);

    let vault_removal = changing(
        &fixture.decision,
        &[(STORAGE_ENCRYPTION_VAULT, Capability::Disabled)],
        10,
        701,
    );
    let vault_received = apply_decision(
        &mut state,
        &fixture,
        &vault_removal,
        fixture.decision.decision_revision,
    );
    let vault = keeping(&state, STORAGE_ENCRYPTION_VAULT);
    assert_eq!(vault.transition.affected, kept(&[STORAGE_ENCRYPTION_VAULT]));
    assert_eq!(vault.transition.started_at, vault_received.into_datetime());
    let vault_deadline = vault_received
        .checked_add(grace)
        .assured("the fixture grace fits the timestamp coordinate");
    assert_eq!(vault.transition.deadline, vault_deadline.into_datetime());
    assert_eq!(
        committed(&state).len(),
        1,
        "only the removed provider is kept"
    );

    let cloud_removal = changing(
        &vault_removal,
        &[
            (STORAGE_ENCRYPTION_GOOGLE_KMS, Capability::Disabled),
            (STORAGE_ENCRYPTION_AZURE_KEY_VAULT, Capability::Disabled),
        ],
        20,
        702,
    );
    let cloud_received = apply_decision(
        &mut state,
        &fixture,
        &cloud_removal,
        vault_removal.decision_revision,
    );
    let cloud = keeping(&state, STORAGE_ENCRYPTION_GOOGLE_KMS);
    assert_eq!(
        cloud.transition.affected,
        kept(&[
            STORAGE_ENCRYPTION_GOOGLE_KMS,
            STORAGE_ENCRYPTION_AZURE_KEY_VAULT
        ]),
        "one decision's removals share one transition, in catalog order"
    );
    assert_eq!(cloud.transition.started_at, cloud_received.into_datetime());
    let cloud_deadline = cloud_received
        .checked_add(grace)
        .assured("the fixture grace fits the timestamp coordinate");
    assert_eq!(cloud.transition.deadline, cloud_deadline.into_datetime());
    assert!(
        cloud_deadline > vault_deadline,
        "the later removal ends later"
    );
    assert_eq!(
        keeping(&state, STORAGE_ENCRYPTION_VAULT),
        vault,
        "a later removal moves no running deadline"
    );
    assert_eq!(committed(&state).len(), 2);

    let saved = record(&state).clone();
    let replayed = fixture.received(&cloud_removal, &record(&state).trust);
    applied(
        &mut state,
        ConsensusCommand::ApplyLicenseDecision {
            decision: Box::new(replayed),
            expected_revision: u64::MAX,
        },
    );
    assert_eq!(
        record(&state),
        &saved,
        "a replayed decision starts no second grace and moves no deadline"
    );

    let google_again = changing(
        &cloud_removal,
        &[(STORAGE_ENCRYPTION_GOOGLE_KMS, Capability::Enabled)],
        5,
        703,
    );
    apply_decision(
        &mut state,
        &fixture,
        &google_again,
        cloud_removal.decision_revision,
    );
    let azure = keeping(&state, STORAGE_ENCRYPTION_AZURE_KEY_VAULT);
    assert_eq!(
        azure.transition.affected,
        kept(&[STORAGE_ENCRYPTION_AZURE_KEY_VAULT]),
        "enabling one provider again ends only its grace"
    );
    assert_eq!(
        azure.transition.transition_id,
        cloud.transition.transition_id
    );
    assert_eq!(azure.transition.deadline, cloud.transition.deadline);
    assert_eq!(keeping(&state, STORAGE_ENCRYPTION_VAULT), vault);

    let every_provider_again = changing(
        &google_again,
        &[
            (STORAGE_ENCRYPTION_VAULT, Capability::Enabled),
            (STORAGE_ENCRYPTION_AZURE_KEY_VAULT, Capability::Enabled),
        ],
        5,
        704,
    );
    apply_decision(
        &mut state,
        &fixture,
        &every_provider_again,
        google_again.decision_revision,
    );
    assert!(
        committed(&state).is_empty(),
        "enabling every removed provider again ends every grace"
    );
}

#[test]
fn a_suspension_and_the_end_of_the_term_keep_every_enabled_storage_capability_under_one_grace() {
    use nervix_licensing_protocol::{
        conditions::{
            FREE_POLICY, STORAGE_ENCRYPTION, STORAGE_ENCRYPTION_AWS_KMS, STORAGE_ENCRYPTION_VAULT,
        },
        documents::{DecisionStatus, TransitionReason},
    };
    let enabled = [
        STORAGE_ENCRYPTION,
        STORAGE_ENCRYPTION_VAULT,
        STORAGE_ENCRYPTION_AWS_KMS,
    ];

    let fixture = enabling(&enabled);
    let mut state = activated(&fixture);
    let mut suspended = changing(&fixture.decision, &[], 10, 711);
    suspended.status = DecisionStatus::Suspended;
    // A status other than active resolves to the free policy, a new conditions revision.
    suspended.conditions.usage = FREE_POLICY.usage();
    let received_at = apply_decision(
        &mut state,
        &fixture,
        &suspended,
        fixture.decision.decision_revision,
    );
    let entries = committed(&state);
    let [entry] = entries.as_slice() else {
        panic!("a suspension keeps every enabled capability under one transition: {entries:?}");
    };
    assert_eq!(
        entry.transition.affected,
        kept(&enabled),
        "storage.encryption and only the providers the license enabled, in catalog order"
    );
    assert_eq!(entry.transition.started_at, received_at.into_datetime());
    assert_eq!(entry.transition.reason, TransitionReason::PlanChanged);

    let fixture = enabling(&enabled);
    let mut state = activated(&fixture);
    let term_ended = nervix_models::Timestamp::try_from(fixture.decision.timing.term_ends_at)
        .assured("the fixture term end fits the timestamp coordinate");
    applied(
        &mut state,
        ConsensusCommand::AdvanceLicensingTime {
            observed_at: term_ended,
        },
    );
    let entries = committed(&state);
    let [entry] = entries.as_slice() else {
        panic!("the term's end keeps every enabled capability under one transition: {entries:?}");
    };
    assert_eq!(entry.transition.affected, kept(&enabled));
    assert_eq!(entry.transition.reason, TransitionReason::TermEnded);
    assert_eq!(entry.transition.started_at, term_ended.into_datetime());
}

#[test]
fn audit_log_and_streaming_keep_independent_deadlines_across_regrant_and_snapshot_reload() {
    use nervix_licensing_protocol::conditions::{AUDIT_LOG, AUDIT_LOG_STREAMING, Capability};
    let fixture = enabling(&[AUDIT_LOG, AUDIT_LOG_STREAMING]);
    let mut state = activated(&fixture);
    let grace = capability_grace(&fixture);

    // Withdraw streaming alone: collection remains enabled without a transition.
    let streaming_removed = changing(
        &fixture.decision,
        &[(AUDIT_LOG_STREAMING, Capability::Disabled)],
        10,
        801,
    );
    let streaming_received = apply_decision(
        &mut state,
        &fixture,
        &streaming_removed,
        fixture.decision.decision_revision,
    );
    let streaming = keeping(&state, AUDIT_LOG_STREAMING);
    assert_eq!(streaming.transition.affected, kept(&[AUDIT_LOG_STREAMING]));
    assert_eq!(
        streaming.transition.started_at,
        streaming_received.into_datetime()
    );
    let streaming_deadline = streaming_received
        .checked_add(grace)
        .assured("the fixture grace fits the timestamp coordinate");
    assert_eq!(
        streaming.transition.deadline,
        streaming_deadline.into_datetime()
    );
    assert_eq!(committed(&state).len(), 1);

    // Withdraw collection later: starts its own transition without moving streaming's deadline.
    let collection_removed = changing(
        &streaming_removed,
        &[(AUDIT_LOG, Capability::Disabled)],
        20,
        802,
    );
    let collection_received = apply_decision(
        &mut state,
        &fixture,
        &collection_removed,
        streaming_removed.decision_revision,
    );
    let collection = keeping(&state, AUDIT_LOG);
    assert_eq!(collection.transition.affected, kept(&[AUDIT_LOG]));
    let collection_deadline = collection_received
        .checked_add(grace)
        .assured("the fixture grace fits the timestamp coordinate");
    assert_eq!(
        collection.transition.deadline,
        collection_deadline.into_datetime()
    );
    assert!(collection_deadline > streaming_deadline);
    assert_eq!(keeping(&state, AUDIT_LOG_STREAMING), streaming);
    assert_eq!(committed(&state).len(), 2);

    // Snapshot / reload round trip through the durable storage codec rebuilds verified state and
    // keeps both independent audit capability transitions intact.
    let identity = state
        .cluster_identity
        .as_ref()
        .verified("activated state has cluster identity")
        .public();
    let encoded = crate::durable_batch::DurableBatch::encode(record(&state), 65536)
        .assured("licensing record encodes");
    let restored_record: LicensingRecord =
        crate::storage_decode(&encoded).assured("licensing record decodes");
    assert_eq!(&restored_record, record(&state));
    let restored_verification = restored_record.verify(&identity, &fixture.environment);
    assert_eq!(restored_verification, state.licensing_verification);
    assert!(
        restored_verification
            .as_ref()
            .verified("verification rebuilt on reload")
            .is_ok()
    );
    state.licensing = Some(nervix_primitives::sync::Arc::new(restored_record));
    state.licensing_verification = restored_verification;
    assert_eq!(keeping(&state, AUDIT_LOG_STREAMING), streaming);
    assert_eq!(keeping(&state, AUDIT_LOG), collection);
    assert_eq!(committed(&state).len(), 2);

    // Re-enable collection alone: ends only collection's grace while keeping streaming's grace.
    let collection_restored = changing(
        &collection_removed,
        &[(AUDIT_LOG, Capability::Enabled)],
        5,
        803,
    );
    apply_decision(
        &mut state,
        &fixture,
        &collection_restored,
        collection_removed.decision_revision,
    );
    assert_eq!(committed(&state).len(), 1);
    assert_eq!(keeping(&state, AUDIT_LOG_STREAMING), streaming);

    // Re-enable streaming: clears the remaining grace.
    let both_restored = changing(
        &collection_restored,
        &[(AUDIT_LOG_STREAMING, Capability::Enabled)],
        5,
        804,
    );
    apply_decision(
        &mut state,
        &fixture,
        &both_restored,
        collection_restored.decision_revision,
    );
    assert!(committed(&state).is_empty());

    // Simultaneous removal of both audit capabilities shares one transition in catalog order.
    let both_removed = changing(
        &both_restored,
        &[
            (AUDIT_LOG, Capability::Disabled),
            (AUDIT_LOG_STREAMING, Capability::Disabled),
        ],
        10,
        805,
    );
    apply_decision(
        &mut state,
        &fixture,
        &both_removed,
        both_restored.decision_revision,
    );
    let entries = committed(&state);
    let [shared] = entries.as_slice() else {
        panic!("simultaneous removal shares one transition: {entries:?}");
    };
    assert_eq!(
        shared.transition.affected,
        kept(&[AUDIT_LOG, AUDIT_LOG_STREAMING])
    );
}

#[test]
fn ended_or_narrowed_capability_transitions_never_resurrect_when_a_later_decision_echoes_them() {
    use nervix_licensing_protocol::conditions::{
        AUDIT_LOG, AUDIT_LOG_STREAMING, CAPABILITY_GRACE, Capability, ConditionDuration,
        ConditionValue,
    };
    let fixture = enabling(&[AUDIT_LOG, AUDIT_LOG_STREAMING]);
    let mut state = activated(&fixture);

    // 1. Remove both audit capabilities together -> creates one shared transition.
    let both_removed = changing(
        &fixture.decision,
        &[
            (AUDIT_LOG, Capability::Disabled),
            (AUDIT_LOG_STREAMING, Capability::Disabled),
        ],
        10,
        821,
    );
    apply_decision(
        &mut state,
        &fixture,
        &both_removed,
        fixture.decision.decision_revision,
    );
    let entries = committed(&state);
    let [shared] = entries.as_slice() else {
        panic!("one shared transition keeps both audit capabilities");
    };
    let echoed_shared = shared.transition.clone();
    assert!(!shared.acknowledged());

    // 2. Service acknowledges the shared transition while re-enabling audit.log alone:
    // audit.log's grace ends, leaving only audit.log.streaming under the acknowledged transition.
    let mut collection_restored =
        changing(&both_removed, &[(AUDIT_LOG, Capability::Enabled)], 5, 822);
    collection_restored.transitions = vec![echoed_shared.clone()];
    apply_decision(
        &mut state,
        &fixture,
        &collection_restored,
        both_removed.decision_revision,
    );
    let narrowed = keeping(&state, AUDIT_LOG_STREAMING);
    assert!(narrowed.acknowledged());
    assert_eq!(narrowed.transition.affected, kept(&[AUDIT_LOG_STREAMING]));
    assert_eq!(committed(&state).len(), 1);

    // 3. Remove audit.log again while the service still echoes the original un-narrowed shared
    // transition (with an administrator extension on its deadline): audit.log.streaming receives
    // the extended deadline on the narrowed transition, while audit.log gets its own new
    // transition and is never re-added to the old one.
    let mut extended_shared = echoed_shared.clone();
    extended_shared.deadline = nervix_models::Timestamp::try_from(extended_shared.deadline)
        .assured("shared deadline fits Timestamp")
        .checked_add(std::time::Duration::from_secs(600))
        .assured("extended deadline fits Timestamp")
        .into_datetime();
    let mut collection_removed_again = changing(
        &collection_restored,
        &[(AUDIT_LOG, Capability::Disabled)],
        10,
        823,
    );
    collection_removed_again.transitions = vec![extended_shared.clone()];
    apply_decision(
        &mut state,
        &fixture,
        &collection_removed_again,
        collection_restored.decision_revision,
    );
    assert_eq!(committed(&state).len(), 2);
    let streaming_after = keeping(&state, AUDIT_LOG_STREAMING);
    assert_eq!(
        streaming_after.transition.transition_id,
        echoed_shared.transition_id
    );
    assert_eq!(
        streaming_after.transition.affected,
        kept(&[AUDIT_LOG_STREAMING]),
        "acknowledgement must not restore a capability already ended by an earlier regrant"
    );
    assert_eq!(
        streaming_after.transition.deadline, extended_shared.deadline,
        "an administrator extension still updates the remaining active transition"
    );
    let collection_after = keeping(&state, AUDIT_LOG);
    assert_ne!(
        collection_after.transition.transition_id,
        echoed_shared.transition_id
    );
    assert_eq!(collection_after.transition.affected, kept(&[AUDIT_LOG]));

    // 4. Re-enable both capabilities (clearing every transition), then remove audit.log with
    // zero grace while the service still echoes the old extended transition: the ended
    // transition must never resurrect and grant extra time over the zero-grace removal.
    let mut both_restored = changing(
        &collection_removed_again,
        &[
            (AUDIT_LOG, Capability::Enabled),
            (AUDIT_LOG_STREAMING, Capability::Enabled),
        ],
        5,
        824,
    );
    both_restored.transitions = vec![extended_shared.clone()];
    apply_decision(
        &mut state,
        &fixture,
        &both_restored,
        collection_removed_again.decision_revision,
    );
    assert!(committed(&state).is_empty());

    let mut zero_grace_removal = changing(
        &both_restored,
        &[(AUDIT_LOG, Capability::Disabled)],
        10,
        825,
    );
    zero_grace_removal.conditions.operating.durations.insert(
        CAPABILITY_GRACE.to_owned(),
        ConditionValue::Known(ConditionDuration::Bounded { seconds: 0 }),
    );
    zero_grace_removal.transitions = vec![extended_shared];
    apply_decision(
        &mut state,
        &fixture,
        &zero_grace_removal,
        both_restored.decision_revision,
    );
    let entries = committed(&state);
    let [only] = entries.as_slice() else {
        panic!("only the new zero-grace transition exists, never the ended one: {entries:?}");
    };
    assert_eq!(only.transition.affected, kept(&[AUDIT_LOG]));
    assert_eq!(only.transition.started_at, only.transition.deadline);
}
