//! Pure routing requirements of semantic server statements.
//!
//! Layer: decisions.
//!
//! - **Owns.** Whether a statement needs a request domain, an existing domain, leadership or
//!   durable command admission.
//! - **Depends on.** Semantic statement Models from the vocabulary.
//! - **Must not know.** Parsing, sessions, consensus, runtime state or transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        decisions,
        reason = "classifies statement routing from semantic Models only"
    )
)]

use nervix_models::Statement;

pub(in crate::application) fn requires_request_domain(statement: &Statement) -> bool {
    match statement {
        Statement::MutateEntityLabels(edit) => return edit.entity.requires_selected_domain(),
        Statement::ShowLabels(show) => return show.entity.requires_selected_domain(),
        _ => {}
    }
    !matches!(
        statement,
        Statement::AlterCluster(_)
            | Statement::ActivateLicense(_)
            | Statement::RefreshLicense(_)
            | Statement::ReleaseLicense(_)
            | Statement::RotateLicenseClusterKey(_)
            | Statement::RotateContinuationSecret(_)
            | Statement::CreateDomain(_)
            | Statement::CreateUser(_)
            | Statement::SetUserPassword(_)
            | Statement::SetUserAccess(_)
            | Statement::DeleteUser(_)
            | Statement::ShowUsers(_)
            | Statement::ShowCurrentUser(_)
            | Statement::DescribeUser(_)
            | Statement::ShowCreateUser(_)
            | Statement::Backup(_)
            | Statement::Restore(_)
            | Statement::StopDomain(_)
            | Statement::ResolveOperation(_)
            | Statement::ShowOperations(_)
            | Statement::ShowClusterStatus(_)
            | Statement::ShowNodes(_)
            | Statement::DescribeCluster(_)
            | Statement::DescribeLicense(_)
            | Statement::ShowTransactions(_)
            | Statement::DescribeTransaction(_)
            | Statement::DropNode(_)
            | Statement::CordonNode(_)
            | Statement::UncordonNode(_)
            | Statement::DrainNode(_)
    )
}

/// Whether a statement is refused before it is dispatched when its domain does not exist. A
/// statement that changes state rows checks its domain itself, once its own wait for this node to
/// catch up is over.
pub(in crate::application) fn requires_existing_domain(statement: &Statement) -> bool {
    match statement {
        Statement::MutateEntityLabels(edit) => return edit.entity.requires_selected_domain(),
        Statement::ShowLabels(show) => return show.entity.requires_selected_domain(),
        Statement::ChangeState(_) => return false,
        _ => {}
    }
    !matches!(
        statement,
        Statement::AlterCluster(_)
            | Statement::ActivateLicense(_)
            | Statement::RefreshLicense(_)
            | Statement::ReleaseLicense(_)
            | Statement::RotateLicenseClusterKey(_)
            | Statement::RotateContinuationSecret(_)
            | Statement::CreateDomain(_)
            | Statement::CreateUser(_)
            | Statement::SetUserPassword(_)
            | Statement::SetUserAccess(_)
            | Statement::DeleteUser(_)
            | Statement::ShowUsers(_)
            | Statement::ShowCurrentUser(_)
            | Statement::DescribeUser(_)
            | Statement::ShowCreateUser(_)
            | Statement::Backup(_)
            | Statement::Restore(_)
            | Statement::StopDomain(_)
            | Statement::ResolveOperation(_)
            | Statement::ShowOperations(_)
            | Statement::ShowClusterStatus(_)
            | Statement::ShowNodes(_)
            | Statement::DescribeCluster(_)
            | Statement::DescribeLicense(_)
            | Statement::ShowTransactions(_)
            | Statement::DescribeTransaction(_)
            | Statement::DropNode(_)
            | Statement::CordonNode(_)
            | Statement::UncordonNode(_)
            | Statement::DrainNode(_)
    )
}

pub(in crate::application) fn requires_leader(statement: &Statement) -> bool {
    !matches!(
        statement,
        Statement::ShowClusterStatus(_)
            | Statement::ShowNodes(_)
            | Statement::DescribeCluster(_)
            | Statement::DescribeLicense(_)
            | Statement::ShowTransactions(_)
            | Statement::DescribeResource(_)
            | Statement::DescribeDomain(_)
            | Statement::DescribeEndpoint(_)
            | Statement::DescribeClient(_)
            | Statement::DescribeIngestor(_)
            | Statement::DescribeRelay(_)
            | Statement::DescribeLookup(_)
            | Statement::DescribeJunction(_)
            | Statement::DescribeDeduplicator(_)
            | Statement::DescribeParametrizer(_)
            | Statement::DescribeReingestor(_)
            | Statement::DescribeCorrelator(_)
            | Statement::DescribeReorderer(_)
            | Statement::DescribeEmitter(_)
            | Statement::DescribeUdf(_)
            | Statement::DescribeWasmProcessor(_)
            | Statement::DescribeWindowProcessor(_)
            | Statement::DescribeInferencer(_)
            | Statement::DescribePlacement(_)
            | Statement::DescribeRelocation(_)
            | Statement::LookupQuery(_)
            | Statement::ShowLabels(_)
            | Statement::ShowUsers(_)
            | Statement::ShowCurrentUser(_)
            | Statement::DescribeUser(_)
            | Statement::ShowCreateUser(_)
            | Statement::ShowCreate(_)
            | Statement::ShowUdfs(_)
            | Statement::ShowIngestors(_)
            | Statement::ShowEmitters(_)
            | Statement::ShowPlacements(_)
            | Statement::ShowRelayMaterializedState(_)
            | Statement::ShowProcessorState(_)
            | Statement::ShowWasmProcessorState(_)
            | Statement::ChangeState(_)
    )
}

/// Whether a statement this node answers itself reads graph definitions or domains, and so waits
/// until this node has caught up with a majority and published the registry view of that revision.
/// The cluster diagnostics describe this node's own recovery, and answer at once. A statement that
/// changes state rows waits by itself, because calling it off and its own limit end that wait too.
pub(in crate::application) fn waits_for_admitted_view(statement: &Statement) -> bool {
    !requires_leader(statement)
        && !matches!(
            statement,
            Statement::ShowClusterStatus(_)
                | Statement::ShowNodes(_)
                | Statement::DescribeCluster(_)
                | Statement::DescribeLicense(_)
                | Statement::ShowTransactions(_)
                | Statement::ShowCurrentUser(_)
                | Statement::ChangeState(_)
        )
}

pub(in crate::application) fn is_persistent_statement(statement: &Statement) -> bool {
    statement.is_model_mutation()
        || matches!(
            statement,
            Statement::MutateEntityLabels(_)
                | Statement::AlterCluster(_)
                | Statement::ActivateLicense(_)
                | Statement::ReleaseLicense(_)
                | Statement::RotateLicenseClusterKey(_)
                | Statement::RotateContinuationSecret(_)
                | Statement::CreateDomain(_)
                | Statement::CreateUser(_)
                | Statement::SetUserPassword(_)
                | Statement::SetUserAccess(_)
                | Statement::DeleteUser(_)
                | Statement::CreateResource(_)
                | Statement::StartDomain(_)
                | Statement::StopDomain(_)
                | Statement::ResolveOperation(_)
                | Statement::DropNode(_)
                | Statement::CordonNode(_)
                | Statement::UncordonNode(_)
                | Statement::DrainNode(_)
                | Statement::Relocate(_)
                | Statement::ResetWasmState(_)
                | Statement::Backup(_)
        )
}
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns direct statement admission policy checks")
)]
mod tests {
    //! Layer: test harness.
    //! - **Owns.** Typed admission contracts for domain and cluster inspection.
    //! - **Depends on.** The routing decisions and semantic statement constructors.
    //! - **Must not know.** Sessions, storage or runtime execution.

    use std::time::Duration;

    use meticulous::ResultExt as _;
    use nervix_models::{
        AlterCluster, ChangeState, ClientName, ClusterParameterChange, ClusterParameterUpdates,
        DescribeClient, DescribeCluster, EntityLabelTarget, FieldName, InspectionFormat, ModelKind,
        ModelName, NodeRef, RelayName, ShowLabels, StateRowChange, StateTableTarget, SyncDomain,
        SyncLevel, SyncTarget,
    };

    use super::*;

    #[test]
    fn a_sync_runs_on_the_leader_for_one_domain_and_leaves_no_durable_command() {
        let statement = Statement::SyncDomain(SyncDomain {
            level: SyncLevel::Durable(SyncTarget::Owner),
            cancel_after: None,
        });
        assert!(requires_request_domain(&statement));
        assert!(requires_existing_domain(&statement));
        assert!(requires_leader(&statement));
        assert!(!is_persistent_statement(&statement));
    }

    #[test]
    fn entity_label_inspection_is_a_domain_read() {
        let statement = Statement::ShowLabels(ShowLabels {
            entity: EntityLabelTarget::Model(NodeRef::new(
                ModelKind::Schema,
                ModelName::parse("events").assured("events is a valid model name"),
            )),
            format: InspectionFormat::Text,
        });
        assert!(requires_request_domain(&statement));
        assert!(requires_existing_domain(&statement));
        assert!(!requires_leader(&statement));
        assert!(!is_persistent_statement(&statement));
    }

    #[test]
    fn configured_client_inspection_is_a_domain_read() {
        let statement = Statement::DescribeClient(DescribeClient {
            name: ClientName::parse("warehouse").assured("warehouse is a valid client name"),
        });
        assert!(requires_request_domain(&statement));
        assert!(requires_existing_domain(&statement));
        assert!(!requires_leader(&statement));
        assert!(!is_persistent_statement(&statement));
    }

    #[test]
    fn a_change_of_state_rows_runs_on_any_node_and_leaves_nothing_to_replay() {
        let statement = Statement::ChangeState(ChangeState {
            target: StateTableTarget::MaterializedRelay(
                RelayName::parse("profiles").assured("profiles is a valid relay name"),
            ),
            table: FieldName::parse("record").assured("record is a valid table name"),
            change: StateRowChange::Delete,
            where_clause: None,
            cancel_after: None,
        });
        assert!(requires_request_domain(&statement));
        assert!(!requires_leader(&statement));
        assert!(!is_persistent_statement(&statement));
        // It can be called off while it waits for this node to catch up, so it waits and checks
        // its domain itself.
        assert!(!waits_for_admitted_view(&statement));
        assert!(!requires_existing_domain(&statement));
    }

    #[test]
    fn cluster_inspection_needs_no_domain_or_mutation() {
        let statement = Statement::DescribeCluster(DescribeCluster);
        assert!(!requires_request_domain(&statement));
        assert!(!requires_existing_domain(&statement));
        assert!(!requires_leader(&statement));
        assert!(!is_persistent_statement(&statement));
    }

    #[test]
    fn user_inspection_statements_are_cluster_reads() {
        let sam = nervix_models::UserName::parse("sam").assured("valid user name");
        for statement in [
            Statement::ShowUsers(nervix_models::ShowUsers {
                page: None,
                format: InspectionFormat::Text,
            }),
            Statement::ShowCurrentUser(nervix_models::ShowCurrentUser {
                format: InspectionFormat::Json,
            }),
            Statement::DescribeUser(nervix_models::DescribeUser {
                name: sam.clone(),
                format: InspectionFormat::Text,
            }),
            Statement::ShowCreateUser(nervix_models::ShowCreateUser {
                name: sam,
                format: InspectionFormat::Json,
            }),
        ] {
            assert!(!requires_request_domain(&statement), "{statement:?}");
            assert!(!requires_existing_domain(&statement), "{statement:?}");
            assert!(!requires_leader(&statement), "{statement:?}");
            assert!(!is_persistent_statement(&statement), "{statement:?}");
        }
    }

    #[test]
    fn parameter_changes_use_durable_cluster_admission() {
        let parameters = ClusterParameterUpdates::try_from(vec![
            ClusterParameterChange::NodeUnavailabilityTimeout(Duration::from_secs(15)),
        ])
        .assured("a positive timeout is a valid cluster parameter change");
        let statement = Statement::AlterCluster(AlterCluster { parameters });
        assert!(!requires_request_domain(&statement));
        assert!(!requires_existing_domain(&statement));
        assert!(requires_leader(&statement));
        assert!(is_persistent_statement(&statement));
    }
    #[test]
    fn licensing_activation_is_durable_and_refresh_is_an_immediate_cluster_operation() {
        let activation = Statement::ActivateLicense(nervix_models::ActivateLicense {
            kind: nervix_models::ActivationKind::Persistent,
            license_key: "NVXK-TESTABCD-fixture-secret".to_owned(),
        });
        let refresh = Statement::RefreshLicense(nervix_models::RefreshLicense);
        for (statement, persistent) in [(activation, true), (refresh, false)] {
            assert!(!requires_request_domain(&statement));
            assert!(!requires_existing_domain(&statement));
            assert!(requires_leader(&statement));
            assert_eq!(is_persistent_statement(&statement), persistent);
        }
    }

    #[test]
    fn a_continuation_secret_rotation_is_a_durable_cluster_command_on_the_leader() {
        let statement =
            Statement::RotateContinuationSecret(nervix_models::RotateContinuationSecret);
        assert!(!requires_request_domain(&statement));
        assert!(!requires_existing_domain(&statement));
        assert!(requires_leader(&statement));
        assert!(is_persistent_statement(&statement));
    }
}
