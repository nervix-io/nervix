//! Every enum maps to the schema enum of the same name and back, and nothing else maps back.

use std::{collections::BTreeSet, fmt::Debug};

use error_stack::Report;

use crate::{
    backup::{ALL_BACKUP_CUT_KINDS, ALL_BACKUP_DOWNLOAD_FAILURES, ALL_BACKUP_RESOURCES},
    choice::{
        ALL_CHOICE_PLACEMENT_POLICIES, ALL_CHOICE_STATUSES, ALL_CHOICE_TARGETS,
        ALL_DOMAIN_PACE_CHOICES,
    },
    codec::UndeclaredEnumValue,
    command::{ALL_EXECUTION_REFERENCE_CONFLICTS, ALL_UNKNOWN_OUTCOME_CAUSES},
    command_reports::{
        ALL_DISCARDED_WORK_KINDS, ALL_STOP_CUT_KINDS,
        sync_report::{ALL_OWNERSHIP_STATE_COMPONENTS, ALL_SYNC_FAILURES},
    },
    common::{ALL_MODEL_KINDS, ALL_OUTCOME_ORIGINS},
    consumer::{
        ALL_EMITTER_CLOSE_DISPOSITIONS, ALL_EMITTER_OPEN_REFUSALS, ALL_EMITTER_SETTLEMENTS,
    },
    domain::ALL_DOMAIN_STATUSES,
    domain_clock::ALL_DOMAIN_CLOCK_ATTACHMENT_END_REASONS,
    event::{ALL_NOTICE_KINDS, ALL_NOTICE_LEVELS},
    impact::{
        ALL_ACTIVATION_ACTIONS, ALL_IMPACT_DIAGNOSTIC_KINDS, ALL_IMPACT_EDGE_KINDS,
        ALL_MODEL_CHANGE_ASPECTS, ALL_REBUILD_REASONS, ALL_RESOURCE_CATALOG_ACTIONS,
        ALL_STATE_PURGES,
    },
    operation::ALL_WAITING_OPERATION_KINDS,
    producer::{
        ALL_OUTCOME_UNCERTAINTIES, ALL_PROCESSING_FAILURES, ALL_PRODUCER_ADMISSIONS,
        ALL_PRODUCER_CREDIT_REFUSALS, ALL_PRODUCER_END_REASONS, ALL_PRODUCER_REFUSALS,
    },
    refused_open::{ALL_REFUSAL_RECOVERIES, ALL_REFUSED_OPEN_KINDS},
    reply::{
        ALL_CANCEL_STATES, ALL_CANCELLATION_STAGES, ALL_INSPECTION_REJECTIONS,
        ALL_REQUEST_REJECTIONS, ALL_SUGGESTION_KINDS,
    },
    restore::{
        ALL_RESTORE_MODES, ALL_RESTORE_STEP_KINDS, ALL_RESTORE_STEP_OUTCOMES,
        ALL_RESTORE_UPLOAD_FAILURES,
    },
    row::ALL_SCALAR_TYPES,
    state_change::{
        ALL_STATE_CHANGE_CANCELLATIONS, ALL_STATE_CHANGE_FAILURES, ALL_STATE_CHANGE_OPERATIONS,
    },
    subscription::{ALL_ROWS_SKIPPED_CAUSES, ALL_SUBSCRIPTION_END_REASONS, ALL_SUBSCRIPTION_TYPES},
    upload::ALL_UPLOAD_FAILURES,
    wire,
};

/// Checks one enum against its schema enum: every value maps to a distinct schema value and back,
/// and the schema declares no value the enum lacks.
fn assert_exact_mapping<V, W>(values: &[V], declared: &[W])
where
    V: Clone + PartialEq + Debug + Into<W> + TryFrom<W, Error = Report<UndeclaredEnumValue>>,
    W: Copy + Ord + Debug,
{
    let declared = declared.iter().copied().collect::<BTreeSet<W>>();
    let mut mapped = BTreeSet::new();
    for value in values {
        let wire_value: W = value.clone().into();
        assert!(
            declared.contains(&wire_value),
            "{value:?} maps to a declared value"
        );
        assert!(
            mapped.insert(wire_value),
            "{value:?} maps to a distinct value"
        );
        match V::try_from(wire_value) {
            Ok(decoded) => assert_eq!(&decoded, value),
            Err(error) => panic!("{value:?} does not map back: {error:?}"),
        }
    }
    assert_eq!(
        mapped, declared,
        "the schema declares exactly one value per variant"
    );
}

/// Refuses every byte past the schema's last declared value.
fn assert_undeclared_refused<V, W>(maximum: u8, construct: fn(u8) -> W)
where
    V: Debug + TryFrom<W, Error = Report<UndeclaredEnumValue>>,
{
    let Some(first_undeclared) = maximum.checked_add(1) else {
        panic!("every schema enum leaves bytes undeclared");
    };
    for byte in first_undeclared..=u8::MAX {
        let error = match V::try_from(construct(byte)) {
            Ok(value) => panic!("undeclared byte {byte} maps to {value:?}"),
            Err(error) => error,
        };
        assert_eq!(
            error.current_context(),
            &UndeclaredEnumValue { value: byte }
        );
    }
}

#[test]
fn every_enum_maps_exactly_to_its_schema_enum() {
    assert_exact_mapping(ALL_CHOICE_TARGETS, wire::ChoiceTarget::ENUM_VALUES);
    assert_exact_mapping(ALL_DOMAIN_PACE_CHOICES, wire::DomainPaceChoice::ENUM_VALUES);
    assert_exact_mapping(
        ALL_CHOICE_PLACEMENT_POLICIES,
        wire::PlacementPolicyChoice::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_CHOICE_STATUSES, wire::ChoiceStatus::ENUM_VALUES);
    assert_exact_mapping(ALL_OUTCOME_ORIGINS, wire::OutcomeOrigin::ENUM_VALUES);
    assert_exact_mapping(ALL_MODEL_KINDS, wire::ModelKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_UNKNOWN_OUTCOME_CAUSES,
        wire::UnknownOutcomeCause::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_EXECUTION_REFERENCE_CONFLICTS,
        wire::ExecutionReferenceConflictKind::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_DISCARDED_WORK_KINDS,
        wire::DiscardedWorkKind::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_STOP_CUT_KINDS, wire::StopCutKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_STATE_CHANGE_OPERATIONS,
        wire::StateChangeOperation::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_STATE_CHANGE_CANCELLATIONS,
        wire::StateChangeCancellation::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_STATE_CHANGE_FAILURES,
        wire::StateChangeFailure::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_OWNERSHIP_STATE_COMPONENTS,
        wire::OwnershipStateComponent::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_SYNC_FAILURES, wire::SyncFailure::ENUM_VALUES);
    assert_exact_mapping(ALL_DOMAIN_STATUSES, wire::DomainStatus::ENUM_VALUES);
    assert_exact_mapping(
        ALL_WAITING_OPERATION_KINDS,
        wire::WaitingOperationKind::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_NOTICE_LEVELS, wire::NoticeLevel::ENUM_VALUES);
    assert_exact_mapping(ALL_NOTICE_KINDS, wire::NoticeKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_IMPACT_DIAGNOSTIC_KINDS,
        wire::ImpactDiagnosticKind::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_IMPACT_EDGE_KINDS, wire::ImpactEdgeKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_RESOURCE_CATALOG_ACTIONS,
        wire::ResourceCatalogAction::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_ACTIVATION_ACTIONS, wire::ActivationAction::ENUM_VALUES);
    assert_exact_mapping(ALL_REBUILD_REASONS, wire::RebuildReason::ENUM_VALUES);
    assert_exact_mapping(ALL_STATE_PURGES, wire::StatePurge::ENUM_VALUES);
    assert_exact_mapping(
        ALL_MODEL_CHANGE_ASPECTS,
        wire::ModelChangeAspect::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_SUGGESTION_KINDS, wire::SuggestionKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_INSPECTION_REJECTIONS,
        wire::InspectionRejection::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_CANCEL_STATES, wire::CancelState::ENUM_VALUES);
    assert_exact_mapping(
        ALL_CANCELLATION_STAGES,
        wire::CancellationStage::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_REQUEST_REJECTIONS, wire::RequestRejection::ENUM_VALUES);
    assert_exact_mapping(ALL_SCALAR_TYPES, wire::ScalarType::ENUM_VALUES);
    assert_exact_mapping(ALL_SUBSCRIPTION_TYPES, wire::SubscriptionType::ENUM_VALUES);
    assert_exact_mapping(ALL_ROWS_SKIPPED_CAUSES, wire::RowsSkippedCause::ENUM_VALUES);
    assert_exact_mapping(
        ALL_SUBSCRIPTION_END_REASONS,
        wire::SubscriptionEndReason::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_UPLOAD_FAILURES, wire::UploadFailure::ENUM_VALUES);
    assert_exact_mapping(ALL_BACKUP_RESOURCES, wire::BackupResources::ENUM_VALUES);
    assert_exact_mapping(ALL_BACKUP_CUT_KINDS, wire::BackupCutKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_BACKUP_DOWNLOAD_FAILURES,
        wire::BackupDownloadFailure::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_DOMAIN_CLOCK_ATTACHMENT_END_REASONS,
        wire::DomainClockAttachmentEndReason::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_PRODUCER_ADMISSIONS,
        wire::ProducerAdmission::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_PRODUCER_REFUSALS, wire::ProducerRefusal::ENUM_VALUES);
    assert_exact_mapping(ALL_REFUSAL_RECOVERIES, wire::RefusalRecovery::ENUM_VALUES);
    assert_exact_mapping(ALL_REFUSED_OPEN_KINDS, wire::RefusedOpenKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_EMITTER_OPEN_REFUSALS,
        wire::EmitterOpenRefusal::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_EMITTER_SETTLEMENTS,
        wire::EmitterSettlement::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_EMITTER_CLOSE_DISPOSITIONS,
        wire::EmitterCloseDisposition::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_PROCESSING_FAILURES,
        wire::ProcessingFailure::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_OUTCOME_UNCERTAINTIES,
        wire::OutcomeUncertainty::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_PRODUCER_END_REASONS,
        wire::ProducerEndReason::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_PRODUCER_CREDIT_REFUSALS,
        wire::ProducerCreditRefusal::ENUM_VALUES,
    );
    assert_exact_mapping(ALL_RESTORE_MODES, wire::RestoreMode::ENUM_VALUES);
    assert_exact_mapping(ALL_RESTORE_STEP_KINDS, wire::RestoreStepKind::ENUM_VALUES);
    assert_exact_mapping(
        ALL_RESTORE_STEP_OUTCOMES,
        wire::RestoreStepOutcome::ENUM_VALUES,
    );
    assert_exact_mapping(
        ALL_RESTORE_UPLOAD_FAILURES,
        wire::RestoreUploadFailure::ENUM_VALUES,
    );
}

#[test]
fn every_undeclared_enum_byte_is_refused() {
    assert_undeclared_refused::<crate::ChoiceTarget, _>(
        wire::ChoiceTarget::ENUM_MAX,
        wire::ChoiceTarget,
    );
    assert_undeclared_refused::<crate::DomainPaceChoice, _>(
        wire::DomainPaceChoice::ENUM_MAX,
        wire::DomainPaceChoice,
    );
    assert_undeclared_refused::<nervix_models::PlacementPolicy, _>(
        wire::PlacementPolicyChoice::ENUM_MAX,
        wire::PlacementPolicyChoice,
    );
    assert_undeclared_refused::<crate::ChoiceStatus, _>(
        wire::ChoiceStatus::ENUM_MAX,
        wire::ChoiceStatus,
    );
    assert_undeclared_refused::<crate::OutcomeOrigin, _>(
        wire::OutcomeOrigin::ENUM_MAX,
        wire::OutcomeOrigin,
    );
    assert_undeclared_refused::<nervix_models::ModelKind, _>(
        wire::ModelKind::ENUM_MAX,
        wire::ModelKind,
    );
    assert_undeclared_refused::<crate::UnknownOutcomeCause, _>(
        wire::UnknownOutcomeCause::ENUM_MAX,
        wire::UnknownOutcomeCause,
    );
    assert_undeclared_refused::<crate::ExecutionReferenceConflict, _>(
        wire::ExecutionReferenceConflictKind::ENUM_MAX,
        wire::ExecutionReferenceConflictKind,
    );
    assert_undeclared_refused::<nervix_models::DiscardedWorkKind, _>(
        wire::DiscardedWorkKind::ENUM_MAX,
        wire::DiscardedWorkKind,
    );
    assert_undeclared_refused::<nervix_models::StopCutKind, _>(
        wire::StopCutKind::ENUM_MAX,
        wire::StopCutKind,
    );
    assert_undeclared_refused::<nervix_models::OwnershipStateComponent, _>(
        wire::OwnershipStateComponent::ENUM_MAX,
        wire::OwnershipStateComponent,
    );
    assert_undeclared_refused::<nervix_models::SyncFailure, _>(
        wire::SyncFailure::ENUM_MAX,
        wire::SyncFailure,
    );
    assert_undeclared_refused::<nervix_models::DomainStatus, _>(
        wire::DomainStatus::ENUM_MAX,
        wire::DomainStatus,
    );
    assert_undeclared_refused::<crate::NoticeLevel, _>(
        wire::NoticeLevel::ENUM_MAX,
        wire::NoticeLevel,
    );
    assert_undeclared_refused::<crate::NoticeKind, _>(wire::NoticeKind::ENUM_MAX, wire::NoticeKind);
    assert_undeclared_refused::<nervix_models::ImpactDiagnosticKind, _>(
        wire::ImpactDiagnosticKind::ENUM_MAX,
        wire::ImpactDiagnosticKind,
    );
    assert_undeclared_refused::<nervix_models::ImpactEdgeKind, _>(
        wire::ImpactEdgeKind::ENUM_MAX,
        wire::ImpactEdgeKind,
    );
    assert_undeclared_refused::<nervix_models::ResourceCatalogAction, _>(
        wire::ResourceCatalogAction::ENUM_MAX,
        wire::ResourceCatalogAction,
    );
    assert_undeclared_refused::<nervix_models::ActivationAction, _>(
        wire::ActivationAction::ENUM_MAX,
        wire::ActivationAction,
    );
    assert_undeclared_refused::<nervix_models::RebuildReason, _>(
        wire::RebuildReason::ENUM_MAX,
        wire::RebuildReason,
    );
    assert_undeclared_refused::<nervix_models::StatePurge, _>(
        wire::StatePurge::ENUM_MAX,
        wire::StatePurge,
    );
    assert_undeclared_refused::<nervix_models::ModelChangeAspect, _>(
        wire::ModelChangeAspect::ENUM_MAX,
        wire::ModelChangeAspect,
    );
    assert_undeclared_refused::<nervix_models::BackupResources, _>(
        wire::BackupResources::ENUM_MAX,
        wire::BackupResources,
    );
    assert_undeclared_refused::<crate::BackupDownloadFailure, _>(
        wire::BackupDownloadFailure::ENUM_MAX,
        wire::BackupDownloadFailure,
    );
    assert_undeclared_refused::<nervix_models::RestoreMode, _>(
        wire::RestoreMode::ENUM_MAX,
        wire::RestoreMode,
    );
    assert_undeclared_refused::<crate::restore::RestoreStepKind, _>(
        wire::RestoreStepKind::ENUM_MAX,
        wire::RestoreStepKind,
    );
    assert_undeclared_refused::<nervix_models::RestoreStepOutcome, _>(
        wire::RestoreStepOutcome::ENUM_MAX,
        wire::RestoreStepOutcome,
    );
    assert_undeclared_refused::<crate::RestoreUploadFailure, _>(
        wire::RestoreUploadFailure::ENUM_MAX,
        wire::RestoreUploadFailure,
    );
    assert_undeclared_refused::<crate::SuggestionKind, _>(
        wire::SuggestionKind::ENUM_MAX,
        wire::SuggestionKind,
    );
    assert_undeclared_refused::<nervix_models::TransactionInspectionRejection, _>(
        wire::InspectionRejection::ENUM_MAX,
        wire::InspectionRejection,
    );
    assert_undeclared_refused::<crate::CancelState, _>(
        wire::CancelState::ENUM_MAX,
        wire::CancelState,
    );
    assert_undeclared_refused::<crate::CancellationStage, _>(
        wire::CancellationStage::ENUM_MAX,
        wire::CancellationStage,
    );
    assert_undeclared_refused::<crate::RequestRejection, _>(
        wire::RequestRejection::ENUM_MAX,
        wire::RequestRejection,
    );
    assert_undeclared_refused::<crate::row::ScalarType, _>(
        wire::ScalarType::ENUM_MAX,
        wire::ScalarType,
    );
    assert_undeclared_refused::<crate::SubscriptionType, _>(
        wire::SubscriptionType::ENUM_MAX,
        wire::SubscriptionType,
    );
    assert_undeclared_refused::<crate::RowsSkippedCause, _>(
        wire::RowsSkippedCause::ENUM_MAX,
        wire::RowsSkippedCause,
    );
    assert_undeclared_refused::<crate::SubscriptionEndReason, _>(
        wire::SubscriptionEndReason::ENUM_MAX,
        wire::SubscriptionEndReason,
    );
    assert_undeclared_refused::<crate::UploadFailure, _>(
        wire::UploadFailure::ENUM_MAX,
        wire::UploadFailure,
    );
    assert_undeclared_refused::<crate::DomainClockAttachmentEndReason, _>(
        wire::DomainClockAttachmentEndReason::ENUM_MAX,
        wire::DomainClockAttachmentEndReason,
    );
    assert_undeclared_refused::<nervix_models::ClientProducerAdmission, _>(
        wire::ProducerAdmission::ENUM_MAX,
        wire::ProducerAdmission,
    );
    assert_undeclared_refused::<nervix_models::ClientProducerRefusal, _>(
        wire::ProducerRefusal::ENUM_MAX,
        wire::ProducerRefusal,
    );
    assert_undeclared_refused::<crate::RefusalRecovery, _>(
        wire::RefusalRecovery::ENUM_MAX,
        wire::RefusalRecovery,
    );
    assert_undeclared_refused::<crate::RefusedOpenKind, _>(
        wire::RefusedOpenKind::ENUM_MAX,
        wire::RefusedOpenKind,
    );
    assert_undeclared_refused::<nervix_models::ClientProcessingFailure, _>(
        wire::ProcessingFailure::ENUM_MAX,
        wire::ProcessingFailure,
    );
    assert_undeclared_refused::<nervix_models::ClientOutcomeUncertainty, _>(
        wire::OutcomeUncertainty::ENUM_MAX,
        wire::OutcomeUncertainty,
    );
    assert_undeclared_refused::<nervix_models::ClientProducerEndReason, _>(
        wire::ProducerEndReason::ENUM_MAX,
        wire::ProducerEndReason,
    );
}

/// The names a node's traffic series label a session's requests, rejections and cancellation
/// stages with, and that each vocabulary iterates exactly the variants the wire declares.
#[test]
fn traffic_labels_are_the_snake_case_names_of_their_variants() {
    use strum::IntoEnumIterator as _;

    assert_eq!(
        crate::RequestRejection::iter().collect::<Vec<_>>(),
        ALL_REQUEST_REJECTIONS.to_vec()
    );
    let rejections: Vec<&'static str> = crate::RequestRejection::iter()
        .map(<&'static str>::from)
        .collect();
    assert_eq!(
        rejections,
        [
            "invalid_request",
            "unsupported_request",
            "unsupported_value",
            "duplicate_request_id",
            "reply_too_large",
            "too_many_requests_in_flight",
            "server_busy",
        ]
    );

    assert_eq!(
        crate::CancellationStage::iter().collect::<Vec<_>>(),
        ALL_CANCELLATION_STAGES.to_vec()
    );
    let stages: Vec<&'static str> = crate::CancellationStage::iter()
        .map(<&'static str>::from)
        .collect();
    assert_eq!(stages, ["before_admission", "after_admission"]);

    let kinds: Vec<&'static str> = crate::ClientRequestKind::iter()
        .map(<&'static str>::from)
        .collect();
    assert_eq!(
        kinds,
        [
            "command",
            "suggest",
            "choice",
            "list_domains",
            "select_domain",
            "attach_transaction",
            "inspect_transaction",
            "subscribe",
            "unsubscribe",
            "cancel",
            "attach_domain_clock",
            "detach_domain_clock",
            "open_ingestor",
            "producer_credit",
            "submit_batch",
            "close_ingestor",
            "open_emitter",
            "read_emitter_batch",
            "settle_emitter_batch",
            "close_emitter",
        ]
    );
    assert_eq!(
        crate::ClientRequestKind::from(&crate::ClientRequest::ListDomains),
        crate::ClientRequestKind::ListDomains
    );
}
