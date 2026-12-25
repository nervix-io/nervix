//! Outcomes reported by the Iceberg table emitter.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading typed catalog and object-store causes, projecting the declared outcomes and
//!   attaching the external code of an answer the declaration names.
//! - **Depends on.** Iceberg, OpenDAL, the REST client and the connector outcome vocabulary.
//! - **Must not know.** The graph, the host's retry state or which rows are staged.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the external Iceberg error boundary")
)]

use std::error::Error as _;

use ::iceberg::{Error as IcebergError, ErrorKind as IcebergErrorKind};
use error_stack::Report;
use iceberg_catalog_rest::RestResponseError;
use meticulous::OptionExt as _;
use nervix_connector::EmitterWriteError;
use nervix_models::{
    ConnectorOutcome, EmitterEntityCapabilities, ExternalCodeDeclaration, ExternalErrorCode,
    ExternalResponseCode,
};

use super::{IcebergEmitterError, IcebergTableEmitter, storage::ObjectStoreOperation};

pub(super) fn declaration() -> ExternalCodeDeclaration {
    EmitterEntityCapabilities::of(IcebergTableEmitter::KIND)
        .external_code
        .verified("the Iceberg table emitter declares its external failures")
}

/// What a failed catalog or object-store operation tells the emitter, as the typed causes its
/// drivers keep say it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IcebergFailure<'error> {
    /// A driver names the failure: the HTTP status or OAuth error code the catalog or its token
    /// endpoint answered, or the name the Iceberg library, OpenDAL or the request signer gives
    /// it. The names the declaration lists are the answers of an outside system.
    Named(ExternalResponseCode<'error>),
    /// OpenDAL refused the object store's configuration while it built its operator, before it
    /// sent any request.
    ConfigurationRefused(opendal::ErrorKind),
    /// The drivers name the failure only `Unexpected`, which they give alike to a request no
    /// outside system answered (a refused or lost connection, a host name that did not resolve,
    /// a call past its deadline), to a server error whose status they do not keep, and to an
    /// answer they could not read.
    Unnamed,
}

impl<'error> IcebergFailure<'error> {
    /// Reads `error` while the original driver causes are still present. A token endpoint can
    /// refuse credentials with a 400 and a declared OAuth error code.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "reads the borrowed error causes retained by the external drivers"
        )
    )]
    fn of(error: &'error IcebergError) -> Self {
        let mut fallback = match error.kind() {
            IcebergErrorKind::Unexpected => Self::Unnamed,
            kind => Self::Named(ExternalResponseCode::Code(kind.into_static())),
        };
        let mut source = error.source();
        while let Some(cause) = source {
            if let Some(response) = cause.downcast_ref::<RestResponseError>() {
                if let Some(code) = response.oauth_error_code().map(ExternalResponseCode::Code)
                    && declaration().outcome_of(code).is_some()
                {
                    return Self::Named(code);
                }
                return Self::Named(ExternalResponseCode::Number(
                    response.status().as_u16().into(),
                ));
            }
            if let Some(IcebergEmitterError::ObjectStore {
                operation: ObjectStoreOperation::Configure,
                source: refused,
            }) = cause.downcast_ref::<IcebergEmitterError>()
            {
                return Self::ConfigurationRefused(refused.kind());
            }
            if let Some(storage) = cause.downcast_ref::<opendal::Error>() {
                let kind = storage.kind();
                if kind != opendal::ErrorKind::Unexpected {
                    return Self::Named(ExternalResponseCode::Code(kind.into_static()));
                }
                // OpenDAL wraps request signing failures in Unexpected and keeps the signer cause.
                fallback = Self::Unnamed;
            }
            if let Some(signer) = cause.downcast_ref::<reqsign_core::Error>() {
                use reqsign_core::ErrorKind;
                let name = match signer.kind() {
                    ErrorKind::CredentialInvalid => "CredentialInvalid",
                    ErrorKind::PermissionDenied => "PermissionDenied",
                    ErrorKind::ConfigInvalid => "ConfigInvalid",
                    ErrorKind::RateLimited => "RateLimited",
                    ErrorKind::Unexpected | ErrorKind::RequestInvalid => return fallback,
                };
                return Self::Named(ExternalResponseCode::Code(name));
            }
            source = cause.source();
        }
        fallback
    }

    /// The failure's outcome, and the external code it carries: only an answer the declaration
    /// names carries one, because nothing else repeats what an outside system said.
    fn outcome_and_code(self) -> (ConnectorOutcome, Option<ExternalErrorCode>) {
        match self {
            Self::Named(answer) => match declaration().outcome_of(answer) {
                Some(outcome) => (outcome, ExternalErrorCode::new(answer.to_string())),
                None => (ConnectorOutcome::Transient, None),
            },
            // The storage client's configuration must change before any request can succeed.
            Self::ConfigurationRefused(opendal::ErrorKind::ConfigInvalid) => {
                (ConnectorOutcome::Misconfiguration, None)
            }
            Self::ConfigurationRefused(_) | Self::Unnamed => (ConnectorOutcome::Transient, None),
        }
    }
}

pub(super) fn commit_error(outcome: ConnectorOutcome) -> EmitterWriteError {
    match outcome {
        ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
            connector: IcebergTableEmitter::connector_name(),
        },
        ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
            EmitterWriteError::Commit {
                connector: IcebergTableEmitter::connector_name(),
            }
        }
    }
}

pub(super) fn classify(error: IcebergError) -> (ConnectorOutcome, Report<IcebergError>) {
    let (outcome, code) = IcebergFailure::of(&error).outcome_and_code();
    let report = Report::new(error);
    let report = match code {
        Some(code) => report.attach(code),
        None => report,
    };
    (outcome, report)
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
    fn a_storage_configuration_refused_before_any_request_carries_no_code_and_stays_misconfigured()
    {
        use super::super::storage::ObjectStoreOperation;

        // OpenDAL refuses an object-store configuration it cannot work with, such as an S3 client
        // without a region, while it builds its operator, so no request reached the store.
        let refused = opendal::Error::new(opendal::ErrorKind::ConfigInvalid, "region is missing");
        let error = ObjectStoreOperation::Configure.failure(refused);

        let (outcome, report) = classify(error);

        assert_eq!(outcome, ConnectorOutcome::Misconfiguration);
        assert!(
            report.downcast_ref::<ExternalErrorCode>().is_none(),
            "a refusal no outside system answered carries no external code: {report:#}"
        );
        assert_eq!(
            storage_kind(&report),
            Some(opendal::ErrorKind::ConfigInvalid)
        );
    }

    /// The kind of the OpenDAL error beneath the connector's object-store operation in `report`.
    fn storage_kind<C>(report: &Report<C>) -> Option<opendal::ErrorKind> {
        let driver = report.downcast_ref::<IcebergError>()?;
        let failure = driver.source()?.downcast_ref::<IcebergEmitterError>()?;
        let IcebergEmitterError::ObjectStore { source, .. } = failure else {
            return None;
        };
        Some(source.kind())
    }

    /// Asserts that `report` carries `name` as its external code and the outcome the declaration
    /// gives that answer.
    fn assert_declared_answer(report: &Report<EmitterWriteError>, name: &str) {
        let declared = declaration()
            .outcome_of(ExternalResponseCode::Code(name))
            .assured("the property only names answers the declaration names");
        assert_eq!(report.current_context().outcome(), declared);
        assert_eq!(
            report
                .downcast_ref::<ExternalErrorCode>()
                .map(ExternalErrorCode::as_str),
            Some(name)
        );
    }

    /// Asserts that `report` carries no external code and the transient outcome.
    fn assert_unnamed_failure(report: &Report<EmitterWriteError>) {
        assert_eq!(
            report.current_context().outcome(),
            ConnectorOutcome::Transient
        );
        assert!(
            report.downcast_ref::<ExternalErrorCode>().is_none(),
            "a failure no driver names carries no external code: {report:#}"
        );
    }

    #[test]
    fn bolero_iceberg_commit_causes_keep_their_declared_outcomes() {
        use super::super::storage::ObjectStoreOperation;

        bolero::check!().for_each(|bytes: &[u8]| {
            let detail = String::from_utf8_lossy(&bytes[..bytes.len().min(96)]);
            let misleading_message = format!("403 Forbidden: {detail}");
            // The catalog's answers the Iceberg library names.
            for kind in [
                ErrorKind::CatalogCommitConflicts,
                ErrorKind::NamespaceNotFound,
                ErrorKind::TableNotFound,
            ] {
                let report = commit_failure(IcebergError::new(kind, &misleading_message));
                assert_declared_answer(&report, kind.into_static());
                assert_eq!(
                    report
                        .downcast_ref::<IcebergError>()
                        .map(IcebergError::kind),
                    Some(kind)
                );
            }
            // The object store's answers OpenDAL names, beneath the operation that received them.
            for kind in [
                opendal::ErrorKind::PermissionDenied,
                opendal::ErrorKind::ConfigInvalid,
                opendal::ErrorKind::RateLimited,
            ] {
                let answer = opendal::Error::new(kind, &misleading_message);
                let report = data_file_failure(ObjectStoreOperation::Write.failure(answer));
                assert_declared_answer(&report, kind.into_static());
                assert_eq!(storage_kind(&report), Some(kind));
            }
            // A catalog commit answered with a server error, which the Iceberg library reports
            // as `Unexpected` without its status.
            let catalog = IcebergError::new(ErrorKind::Unexpected, &misleading_message);
            let report = commit_failure(catalog);
            assert_unnamed_failure(&report);
            assert_eq!(
                report
                    .downcast_ref::<IcebergError>()
                    .map(IcebergError::kind),
                Some(ErrorKind::Unexpected)
            );
            // An object-store server error and a call past its deadline, which OpenDAL reports
            // alike as a temporary `Unexpected` failure.
            let storage = opendal::Error::new(opendal::ErrorKind::Unexpected, &misleading_message)
                .set_temporary();
            let report = data_file_failure(ObjectStoreOperation::Write.failure(storage));
            assert_unnamed_failure(&report);
            assert_eq!(storage_kind(&report), Some(opendal::ErrorKind::Unexpected));
            // A configuration OpenDAL refuses before it sends any request.
            let refused =
                opendal::Error::new(opendal::ErrorKind::ConfigInvalid, &misleading_message);
            let (outcome, report) = classify(ObjectStoreOperation::Configure.failure(refused));
            assert_eq!(outcome, ConnectorOutcome::Misconfiguration);
            assert!(report.downcast_ref::<ExternalErrorCode>().is_none());
            assert_eq!(
                storage_kind(&report),
                Some(opendal::ErrorKind::ConfigInvalid)
            );
        });
    }
}
