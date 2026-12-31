//! Password credential recovery and session invalidation through the real Raft store.
//!
//! Layer: test harness.
//! - **Owns.** Checks that reopened state retains credentials and that snapshot installation
//!   publishes credential changes to signed-in sessions.
//! - **Depends on.** The consensus storage harness, committed command inputs and snapshots.
//! - **Must not know.** Session transports or how an operator enters a password.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "exercises credential persistence and session invalidation"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use meticulous::OptionExt as _;
use nervix_models::{PasswordCredential, PasswordIterations};
use openraft::storage::{RaftSnapshotBuilder as _, RaftStateMachine as _};

use super::{Harness, TestResult};
use crate::ConsensusCommand;

#[nervix_primitives::test]
async fn password_work_and_complete_credentials_survive_recovery() -> TestResult {
    let mut harness = Harness::new().await?;
    let parameters = nervix_models::ClusterParameterValues::resolve(
        nervix_models::ClusterParameterSeedValues {
            password_iterations: Some(PasswordIterations::MINIMUM),
            ..Default::default()
        },
    )?;
    harness
        .apply(
            1,
            ConsensusCommand::SeedClusterParameters {
                values: Box::new(parameters),
            },
        )
        .await?;
    let mut expected = BTreeMap::new();
    let first = crate::UserRecord {
        labels: nervix_models::EntityLabels::default(),
        name: nervix_models::UserName::parse("first")?,
        password_credential: PasswordCredential::from_parts(1000, [1; 16], [1; 64])?,
        status: nervix_models::UserAccessStatus::Enabled,
    };
    expected.insert(first.name.clone(), first.clone());
    harness
        .apply(
            2,
            ConsensusCommand::InitializeUserDirectory {
                user: Box::new(first),
            },
        )
        .await?;
    let second = crate::UserRecord {
        labels: nervix_models::EntityLabels::default(),
        name: nervix_models::UserName::parse("second")?,
        password_credential: PasswordCredential::from_parts(2000, [2; 16], [2; 64])?,
        status: nervix_models::UserAccessStatus::Enabled,
    };
    expected.insert(second.name.clone(), second.clone());
    let create_second = crate::CommandExecution::applying(
        Harness::command_reference(1),
        nervix_models::UserAccountId::FIRST,
        None,
        [2; 32],
        nervix_models::Timestamp::from_unix_nanos(1_700_000_000_000_000_000),
        crate::CommandExecutionEffect::CreateUser {
            if_not_exists: false,
            name: second.name,
            password_credential: second.password_credential,
            labels: second.labels,
            authenticated_at: nervix_models::CredentialRevision::at_revision(2),
        },
    );
    harness
        .apply(
            3,
            ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(create_second),
                mutation_domains: BTreeSet::new(),
                policy: Harness::command_policy(),
            },
        )
        .await?;
    let unchanged = crate::UserRecord {
        labels: nervix_models::EntityLabels::default(),
        name: nervix_models::UserName::parse("first")?,
        password_credential: PasswordCredential::from_parts(3000, [3; 16], [3; 64])?,
        status: nervix_models::UserAccessStatus::Enabled,
    };
    harness
        .apply(
            4,
            ConsensusCommand::InitializeUserDirectory {
                user: Box::new(unchanged),
            },
        )
        .await?;
    let harness = harness.reopen().await?;
    let state = harness.store.inner.state();
    assert_eq!(state.password_work.map(|cost| cost.get().get()), Some(2000));
    assert_eq!(state.user_records(), expected);
    assert_eq!(
        state.parameters.map(|record| record.values),
        Some(parameters)
    );
    Ok(())
}

#[nervix_primitives::test]
async fn a_snapshot_revokes_a_skipped_credential_and_keeps_the_original_rotation_outcome()
-> TestResult {
    use nervix_models::{CredentialRevision, Timestamp, UserName};

    use crate::{CommandExecution, CommandExecutionEffect, CommandExecutionState, UserRecord};

    let mut source = Harness::with_committed_parameters().await?;
    let mut target = Harness::with_committed_parameters().await?;
    let name = UserName::parse("operator")?;
    let first = UserRecord {
        name: name.clone(),
        password_credential: PasswordCredential::from_parts(1000, [1; 16], [1; 64])?,
        labels: serde_json::from_value(serde_json::json!({"team": "operations"}))?,
        status: nervix_models::UserAccessStatus::Enabled,
    };
    for node in [&mut source, &mut target] {
        nervix_primitives::task::consume_budget().await;
        node.apply(
            2,
            ConsensusCommand::InitializeUserDirectory {
                user: Box::new(first.clone()),
            },
        )
        .await?;
    }
    let account_id = nervix_models::UserAccountId::FIRST;
    let authentication = target
        .store
        .inner
        .authenticate_current_credential(
            account_id,
            name.clone(),
            CredentialRevision::at_revision(2),
        )
        .assured("the destination has applied the original account");
    let at = Timestamp::from_unix_nanos(1_700_000_010_000_000_000);
    let change = |reference,
                  authenticated_at,
                  seed|
     -> Result<ConsensusCommand, Box<dyn std::error::Error>> {
        let effect = CommandExecutionEffect::SetUserPassword {
            name: name.clone(),
            expected_target: Some(account_id),
            password_credential: PasswordCredential::from_parts(1000, [seed; 16], [seed; 64])?,
            authenticated_at: CredentialRevision::at_revision(authenticated_at),
        };
        let execution = CommandExecution::applying(
            Harness::command_reference(reference),
            account_id,
            None,
            [seed; 32],
            at,
            effect,
        );
        Ok(ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy: Harness::command_policy(),
        })
    };
    source.apply(3, change(1, 2, 2)?).await?;
    source.apply(4, change(2, 3, 3)?).await?;
    source.apply(5, change(1, 4, 2)?).await?;
    let snapshot = source.store.build_snapshot().await?;
    let staged = target.receive(&snapshot.snapshot).await?;
    target
        .store
        .install_snapshot(&snapshot.meta, staged)
        .await?;

    let revoked = nervix_primitives::declare_timer!(
        deadline,
        "bounds the test's wait for a published snapshot to end a credential",
        nervix_primitives::time::timeout(Duration::from_secs(30), authentication.revoked())
    )
    .await?;
    assert_eq!(
        revoked.command, None,
        "the snapshot skipped the credential that issued the last change"
    );
    assert!(authentication.while_current(|| ()).is_none());
    assert!(
        target
            .store
            .inner
            .authenticate_current_credential(
                account_id,
                name.clone(),
                CredentialRevision::at_revision(2)
            )
            .is_none()
    );
    let target = target.reopen().await?;
    let recovered = target.store.inner.state();
    let user = recovered
        .users
        .get(&name)
        .assured("the snapshot installed the user");
    assert_eq!(user.record.labels, first.labels);
    assert_eq!(
        user.record.password_credential,
        PasswordCredential::from_parts(1000, [3; 16], [3; 64])?
    );
    assert_eq!(user.credential_revision, CredentialRevision::at_revision(4));
    let execution = recovered
        .command_executions
        .get(&Harness::command_reference(1))
        .assured("the admitted rotation's outcome survives the snapshot");
    assert!(matches!(
        execution.state,
        CommandExecutionState::Finished {
            outcome_revision: 3,
            ..
        }
    ));
    assert_eq!(
        execution.password_credential(),
        Some(&PasswordCredential::from_parts(1000, [2; 16], [2; 64])?)
    );
    Ok(())
}

#[nervix_primitives::test]
async fn a_snapshot_revokes_a_session_across_skipped_disable_and_reenable() -> TestResult {
    use nervix_models::{CredentialRevision, Timestamp, UserAccessStatus, UserName};

    use crate::{
        CommandExecution, CommandExecutionDisposition, CommandExecutionEffect,
        CommandExecutionState, UserRecord,
    };

    let mut source = Harness::with_committed_parameters().await?;
    let mut target = Harness::with_committed_parameters().await?;
    let admin = UserName::parse("admin")?;
    let sam = UserName::parse("sam")?;
    let admin_record = UserRecord {
        name: admin.clone(),
        password_credential: PasswordCredential::from_parts(1000, [1; 16], [1; 64])?,
        labels: nervix_models::EntityLabels::default(),
        status: UserAccessStatus::Enabled,
    };
    let sam_record = UserRecord {
        name: sam.clone(),
        password_credential: PasswordCredential::from_parts(1000, [2; 16], [2; 64])?,
        labels: serde_json::from_value(serde_json::json!({"team": "platform"}))?,
        status: UserAccessStatus::Enabled,
    };
    let at = Timestamp::from_unix_nanos(1_700_000_020_000_000_000);
    let admin_id = nervix_models::UserAccountId::FIRST;
    let sam_id = admin_id.next()?;
    for node in [&mut source, &mut target] {
        nervix_primitives::task::consume_budget().await;
        node.apply(
            2,
            ConsensusCommand::InitializeUserDirectory {
                user: Box::new(admin_record.clone()),
            },
        )
        .await?;
        let create_sam = CommandExecution::applying(
            Harness::command_reference(9),
            admin_id,
            None,
            [9; 32],
            at,
            CommandExecutionEffect::CreateUser {
                if_not_exists: false,
                name: sam_record.name.clone(),
                password_credential: sam_record.password_credential.clone(),
                labels: sam_record.labels.clone(),
                authenticated_at: CredentialRevision::at_revision(2),
            },
        );
        node.apply(
            3,
            ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(create_sam),
                mutation_domains: BTreeSet::new(),
                policy: Harness::command_policy(),
            },
        )
        .await?;
    }
    let authentication = target
        .store
        .inner
        .authenticate_current_credential(sam_id, sam.clone(), CredentialRevision::at_revision(3))
        .assured("target applied sam before suspension");
    let access_cmd = |reference, status, seed| {
        let execution = CommandExecution::applying(
            Harness::command_reference(reference),
            admin_id,
            None,
            [seed; 32],
            at,
            CommandExecutionEffect::SetUserAccess {
                name: sam.clone(),
                expected_target: Some(sam_id),
                status,
                authenticated_at: CredentialRevision::at_revision(2),
            },
        );
        ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy: Harness::command_policy(),
        }
    };
    // Source disables sam at rev 4, re-enables sam at rev 5, and replays the disable reference
    // at rev 6 without toggling sam back to disabled.
    source
        .apply(4, access_cmd(10, UserAccessStatus::Disabled, 10))
        .await?;
    source
        .apply(5, access_cmd(11, UserAccessStatus::Enabled, 11))
        .await?;
    source
        .apply(6, access_cmd(10, UserAccessStatus::Disabled, 10))
        .await?;

    let snapshot = source.store.build_snapshot().await?;
    let staged = target.receive(&snapshot.snapshot).await?;
    target
        .store
        .install_snapshot(&snapshot.meta, staged)
        .await?;

    let revoked = nervix_primitives::declare_timer!(
        deadline,
        "bounds the test's wait for a published snapshot to end a suspended-and-restored session",
        nervix_primitives::time::timeout(Duration::from_secs(30), authentication.revoked())
    )
    .await?;
    assert_eq!(revoked.command, None);
    assert!(authentication.while_current(|| ()).is_none());
    assert!(
        target
            .store
            .inner
            .authenticate_current_credential(
                sam_id,
                sam.clone(),
                CredentialRevision::at_revision(3)
            )
            .is_none()
    );
    let target = target.reopen().await?;
    let recovered = target.store.inner.state();
    let user = recovered.users.get(&sam).assured("snapshot installed sam");
    assert_eq!(user.record.status, UserAccessStatus::Enabled);
    assert_eq!(user.record.labels, sam_record.labels);
    assert_eq!(
        user.record.password_credential,
        sam_record.password_credential
    );
    assert_eq!(user.credential_revision, CredentialRevision::at_revision(5));
    let disable_exec = recovered
        .command_executions
        .get(&Harness::command_reference(10))
        .assured("the disable outcome survives the snapshot");
    assert!(matches!(
        &disable_exec.state,
        CommandExecutionState::Finished {
            outcome_revision: 4,
            result,
            ..
        } if result.disposition == CommandExecutionDisposition::Completed { already_existed: false }
    ));
    assert!(
        target
            .store
            .inner
            .authenticate_current_credential(sam_id, sam, CredentialRevision::at_revision(5))
            .is_some()
    );
    Ok(())
}
