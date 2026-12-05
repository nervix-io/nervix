//! Outcomes reported by the Iceberg table emitter.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading typed catalog and object-store causes and projecting the declared outcomes.
//! - **Depends on.** Iceberg, OpenDAL, the REST client and the connector outcome vocabulary.
//! - **Must not know.** The graph, the host's retry state or which rows are staged.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the external Iceberg error boundary")
)]

use std::error::Error as _;

use ::iceberg::Error as IcebergError;
use error_stack::Report;
use iceberg_catalog_rest::RestResponseError;
use meticulous::OptionExt as _;
use nervix_connector::EmitterWriteError;
use nervix_models::{
    ConnectorOutcome, ExternalCodeDeclaration, ExternalErrorCode, ExternalResponseCode,
};

use super::{ICEBERG, IcebergEmitterError, IcebergTableEmitter};

pub(super) fn declaration() -> ExternalCodeDeclaration {
    IcebergTableEmitter::KIND
        .capabilities()
        .external_code
        .verified("the Iceberg table emitter declares its external failures")
}

/// Reads the API's typed answer while the original driver causes are still present. A token
/// endpoint can refuse credentials with a 400 and a declared OAuth error code.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "reads the borrowed error causes retained by the external drivers")
)]
fn answer(error: &IcebergError) -> ExternalResponseCode<'_> {
    let mut fallback = error.kind().into_static();
    let mut source = error.source();
    while let Some(cause) = source {
        if let Some(response) = cause.downcast_ref::<RestResponseError>() {
            if let Some(code) = response.oauth_error_code().map(ExternalResponseCode::Code)
                && declaration().outcome_of(code).is_some()
            {
                return code;
            }
            return ExternalResponseCode::Number(response.status().as_u16().into());
        }
        if let Some(storage) = cause.downcast_ref::<opendal::Error>() {
            let kind = storage.kind();
            if kind != opendal::ErrorKind::Unexpected {
                return ExternalResponseCode::Code(kind.into_static());
            }
            // OpenDAL wraps request signing failures in Unexpected and keeps the signer cause.
            fallback = kind.into_static();
        }
        if let Some(signer) = cause.downcast_ref::<reqsign_core::Error>() {
            use reqsign_core::ErrorKind;
            let name = match signer.kind() {
                ErrorKind::CredentialInvalid => "CredentialInvalid",
                ErrorKind::PermissionDenied => "PermissionDenied",
                ErrorKind::ConfigInvalid => "ConfigInvalid",
                ErrorKind::RateLimited => "RateLimited",
                ErrorKind::Unexpected | ErrorKind::RequestInvalid => fallback,
            };
            return ExternalResponseCode::Code(name);
        }
        source = cause.source();
    }
    ExternalResponseCode::Code(fallback)
}

pub(super) fn outcome(answer: ExternalResponseCode<'_>) -> ConnectorOutcome {
    declaration()
        .outcome_of(answer)
        .unwrap_or(ConnectorOutcome::Transient)
}

pub(super) fn commit_error(outcome: ConnectorOutcome) -> EmitterWriteError {
    match outcome {
        ConnectorOutcome::Misconfiguration => {
            EmitterWriteError::Misconfigured { connector: ICEBERG }
        }
        ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
            EmitterWriteError::Commit { connector: ICEBERG }
        }
    }
}

pub(super) fn classify(error: IcebergError) -> (ConnectorOutcome, Report<IcebergError>) {
    let answer = answer(&error);
    let declared = declaration().outcome_of(answer);
    let code = declared.and_then(|_| ExternalErrorCode::new(answer.to_string()));
    let report = Report::new(error);
    let report = match code {
        Some(code) => report.attach(code),
        None => report,
    };
    (declared.unwrap_or(ConnectorOutcome::Transient), report)
}

pub(super) fn commit_failure(error: IcebergError) -> Report<EmitterWriteError> {
    let (outcome, report) = classify(error);
    report_commit(report, outcome)
}

pub(super) fn commit_operation_failure(
    error: IcebergError,
    operation: IcebergEmitterError,
) -> Report<EmitterWriteError> {
    let (outcome, report) = classify(error);
    report_commit(report.change_context(operation), outcome)
}

pub(super) fn local_commit_failure(error: IcebergEmitterError) -> Report<EmitterWriteError> {
    report_commit(Report::new(error), ConnectorOutcome::Transient)
}

pub(super) fn data_file_failure(error: IcebergError) -> Report<EmitterWriteError> {
    commit_operation_failure(error, IcebergEmitterError::WriteDataFiles)
}

fn report_commit<C: error_stack::Context>(
    report: Report<C>,
    outcome: ConnectorOutcome,
) -> Report<EmitterWriteError> {
    let report = report.change_context(IcebergEmitterError::Commit);
    IcebergEmitterError::host_report(report, commit_error(outcome))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the Iceberg outcome round-trip evidence")
)]
mod tests {
    use ::iceberg::ErrorKind;

    use super::*;

    #[test]
    fn signing_failures_keep_their_outcome_through_the_storage_wrapper() {
        use meticulous::OptionExt as _;
        use reqsign_core::ErrorKind as SignError;

        use super::super::storage::ObjectStoreOperation;

        for (kind, expected) in [
            (
                SignError::CredentialInvalid,
                ConnectorOutcome::Misconfiguration,
            ),
            (
                SignError::PermissionDenied,
                ConnectorOutcome::Misconfiguration,
            ),
            (SignError::ConfigInvalid, ConnectorOutcome::Misconfiguration),
            (SignError::RateLimited, ConnectorOutcome::Transient),
            (SignError::Unexpected, ConnectorOutcome::Transient),
        ] {
            let signing = reqsign_core::Error::new(kind, "signing detail");
            let storage = opendal::raw::new_request_sign_error(signing.into());
            let error = ObjectStoreOperation::Write.failure(storage);
            let report = data_file_failure(error);
            assert_eq!(report.current_context().outcome(), expected);
            let driver = report
                .downcast_ref::<IcebergError>()
                .assured("the emitted report retains the driver error");
            let failure = driver
                .source()
                .and_then(|source| source.downcast_ref::<IcebergEmitterError>())
                .assured("the driver error carries the connector's object-store operation");
            let IcebergEmitterError::ObjectStore { operation, source } = failure else {
                panic!("expected a typed storage failure, got {failure:?}");
            };
            assert_eq!(*operation, ObjectStoreOperation::Write);
            let signing = source
                .source()
                .and_then(|source| source.downcast_ref::<reqsign_core::Error>())
                .assured("the signer error is still present beneath OpenDAL");
            assert_eq!(signing.kind(), kind);
        }
    }

    #[test]
    fn bolero_iceberg_commit_causes_keep_their_declared_outcomes() {
        assert!(
            declaration()
                .outcomes
                .iter()
                .all(|rule| rule.outcome != ConnectorOutcome::RecordRejection)
        );
        bolero::check!().for_each(|bytes: &[u8]| {
            let detail = String::from_utf8_lossy(&bytes[..bytes.len().min(96)]);
            let misleading_message = format!("403 Forbidden: {detail}");
            for kind in [
                ErrorKind::CatalogCommitConflicts,
                ErrorKind::NamespaceNotFound,
                ErrorKind::TableNotFound,
                ErrorKind::Unexpected,
            ] {
                let name = kind.into_static();
                let error = IcebergError::new(kind, &misleading_message);
                let report = commit_failure(error);
                assert_eq!(
                    report.current_context().outcome(),
                    declaration()
                        .outcome_of(ExternalResponseCode::Code(name))
                        .unwrap()
                );
                assert_eq!(
                    report
                        .downcast_ref::<ExternalErrorCode>()
                        .map(ExternalErrorCode::as_str),
                    Some(name)
                );
                assert_eq!(report.downcast_ref::<IcebergError>().unwrap().kind(), kind);
            }
            for kind in [
                opendal::ErrorKind::PermissionDenied,
                opendal::ErrorKind::ConfigInvalid,
                opendal::ErrorKind::Unexpected,
                opendal::ErrorKind::RateLimited,
            ] {
                let name = kind.into_static();
                let error = IcebergError::new(ErrorKind::Unexpected, &misleading_message)
                    .with_source(opendal::Error::new(kind, &misleading_message));
                let report = commit_failure(error);
                assert_eq!(
                    report.current_context().outcome(),
                    declaration()
                        .outcome_of(ExternalResponseCode::Code(name))
                        .unwrap()
                );
                assert_eq!(
                    report
                        .downcast_ref::<ExternalErrorCode>()
                        .map(ExternalErrorCode::as_str),
                    Some(name)
                );
                assert_eq!(
                    report
                        .downcast_ref::<IcebergError>()
                        .and_then(|error| error.source())
                        .and_then(|cause| cause.downcast_ref::<opendal::Error>())
                        .map(opendal::Error::kind),
                    Some(kind)
                );
            }
        });
    }
}
