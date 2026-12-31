//! Coherent user directory and account inspection tests over the production publication owner.
//!
//! Layer: test harness.
//! - **Owns.** Keyset paging order, missing-user distinction, label/policy/revision coherence and
//!   Shuttle interleaving checks of directory and description reads against user label commits.
//! - **Depends on.** The production capture functions and the selected publication lock.
//! - **Must not know.** Sessions, display parsing, transport or execution tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns user directory publication invariants")
)]

use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};
#[cfg(feature = "shuttle")]
use nervix_models::{
    AdministrativeLabelTarget, CommandExecutionReference, EntityLabelMutation, LabelChange,
    LabelEdit, Timestamp,
};
use nervix_models::{
    ClusterParameterChange, ClusterParameterRecord, ClusterParameterUpdates,
    ClusterParameterValues, EntityLabels, PasswordCredential, UserAccessStatus, UserName,
};

use super::*;
use crate::UserRecord;
#[cfg(feature = "shuttle")]
use crate::{
    CommandExecution, CommandExecutionAdmissionPolicy, CommandExecutionEffect, ConsensusCommand,
    ConsensusResponse,
};

fn user(name: &str) -> UserName {
    UserName::parse(name).assured("fixture user name is valid")
}

fn synthetic_credential() -> PasswordCredential {
    PasswordCredential::from_parts(210_000, [13; 16], [29; 64])
        .assured("synthetic credential has a bounded cost")
}

fn make_record(name: &str, labels: EntityLabels) -> UserRecord {
    UserRecord {
        name: user(name),
        password_credential: synthetic_credential(),
        labels,
        status: UserAccessStatus::Enabled,
    }
}

fn labels_json(value: serde_json::Value) -> EntityLabels {
    serde_json::from_value(value).assured("fixture labels are valid")
}

fn log_id(revision: u64) -> crate::LogIdOf {
    use openraft::vote::RaftLeaderId as _;
    crate::LogIdOf::new(
        openraft::type_config::alias::CommittedLeaderIdOf::<crate::TypeConfig>::new(
            1,
            nervix_models::ClusterNodeName::parse("node").assured("fixture node is valid"),
        ),
        revision,
    )
}

fn base_state(revision: u64, policy_revision: NonZeroU64, max_count: u64) -> StateMachineData {
    let parameters = ClusterParameterValues::default()
        .changed(
            &ClusterParameterUpdates::try_from(vec![ClusterParameterChange::EntityLabelsMaxCount(
                max_count,
            )])
            .assured("single valid parameter change"),
        )
        .assured("parameter value is within policy range");
    let mut state = StateMachineData {
        parameters: Some(ClusterParameterRecord {
            revision: policy_revision,
            values: parameters,
        }),
        last_applied_log_id: Some(log_id(revision)),
        ..StateMachineData::default()
    };
    for (name, labels) in [
        ("alex", EntityLabels::default()),
        ("default", EntityLabels::default()),
        (
            "sam",
            labels_json(serde_json::json!({ "team": "Operations" })),
        ),
        (
            "zoe",
            labels_json(serde_json::json!({ "role": "Observer" })),
        ),
    ] {
        let _ = state.install_new_user(make_record(name, labels));
    }
    state
}

#[test]
fn keyset_paging_walks_every_user_in_canonical_order_without_duplicates_or_gaps() {
    let published = RwLock::new(base_state(11, NonZeroU64::MIN, 20));
    let mut collected = Vec::new();
    let mut after = None;
    loop {
        let page = capture_user_directory_page(&published, after.as_ref(), 2)
            .assured("directory page succeeds");
        assert_eq!(page.revision(), 11);
        for entry in page.users() {
            assert_eq!(entry.status, UserAccessStatus::Enabled);
            collected.push(entry.name.as_str().to_string());
        }
        after = page.next_after().cloned();
        if after.is_none() {
            break;
        }
    }
    assert_eq!(collected, vec!["alex", "default", "sam", "zoe"]);
}

#[test]
fn missing_user_is_distinct_from_existing_user_with_no_labels() {
    let published = RwLock::new(base_state(11, NonZeroU64::MIN, 20));

    let alex = capture_user_description(&published, &user("alex"))
        .assured("existing user with empty labels succeeds");
    assert_eq!(alex.name().as_str(), "alex");
    assert_eq!(alex.status(), UserAccessStatus::Enabled);
    assert_eq!(alex.revision(), 11);
    assert!(alex.labels().is_empty());

    let missing = capture_user_description(&published, &user("ghost"))
        .expect_err("missing user returns UserNotFound");
    assert!(matches!(
        missing.current_context(),
        UserDirectoryReadError::UserNotFound { name } if name.as_str() == "ghost"
    ));

    let missing_create = capture_user_create_declaration(&published, &user("ghost"))
        .expect_err("missing user create declaration returns UserNotFound");
    assert!(matches!(
        missing_create.current_context(),
        UserDirectoryReadError::UserNotFound { name } if name.as_str() == "ghost"
    ));
}

#[test]
fn description_and_create_declaration_agree_and_redact_password() {
    let published = RwLock::new(base_state(15, NonZeroU64::MIN, 20));
    let desc =
        capture_user_description(&published, &user("sam")).assured("sam description succeeds");
    let decl = capture_user_create_declaration(&published, &user("sam"))
        .assured("sam create declaration succeeds");

    assert_eq!(desc.name(), decl.name());
    assert_eq!(desc.status(), decl.status());
    assert_eq!(desc.revision(), decl.revision());
    assert_eq!(desc.labels(), decl.labels());
    assert_eq!(desc.policy(), decl.policy());
    assert!(
        decl.declaration()
            .starts_with("CREATE USER sam WITH PASSWORD <redacted>")
    );
    assert!(decl.declaration().contains("'team' = 'Operations'"));
}

#[test]
fn disabled_user_status_appears_in_directory_description_and_create_declaration() {
    let mut state = base_state(16, NonZeroU64::MIN, 20);
    state
        .users
        .get_mut(&user("sam"))
        .assured("sam exists in base state")
        .record
        .status = UserAccessStatus::Disabled;
    let published = RwLock::new(state);

    let page = capture_user_directory_page(&published, None, 10).assured("directory page succeeds");
    let sam_entry = page
        .users()
        .iter()
        .find(|entry| entry.name.as_str() == "sam")
        .assured("sam appears in directory page");
    assert_eq!(sam_entry.status, UserAccessStatus::Disabled);
    let default_entry = page
        .users()
        .iter()
        .find(|entry| entry.name.as_str() == "default")
        .assured("default appears in directory page");
    assert_eq!(default_entry.status, UserAccessStatus::Enabled);

    let desc = capture_user_description(&published, &user("sam"))
        .assured("disabled sam description succeeds");
    assert_eq!(desc.status(), UserAccessStatus::Disabled);
    assert_eq!(desc.labels().get("team"), Some("Operations"));

    let decl = capture_user_create_declaration(&published, &user("sam"))
        .assured("disabled sam create declaration succeeds");
    assert_eq!(decl.status(), UserAccessStatus::Disabled);
    assert!(decl.render_text_contains_disabled());
}

trait UserCreateDeclarationTestExt {
    fn render_text_contains_disabled(&self) -> bool;
}

impl UserCreateDeclarationTestExt for nervix_models::UserCreateDeclaration {
    fn render_text_contains_disabled(&self) -> bool {
        nervix_models::UserInspection::CreateDeclaration(self.clone())
            .render_text()
            .contains("status: disabled")
    }
}

#[test]
fn prefix_lookup_returns_canonical_matching_names() {
    let published = RwLock::new(base_state(11, NonZeroU64::MIN, 20));
    let names = capture_user_names_with_prefix(&published, "s");
    assert_eq!(names, vec![user("sam")]);
    let all = capture_user_names_with_prefix(&published, "");
    assert_eq!(
        all,
        vec![user("alex"), user("default"), user("sam"), user("zoe")]
    );
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_user_directory_and_description_reads_hold_one_revision_against_label_commit() {
    use nervix_primitives::{runtime, sync::Arc, task};

    nervix_model_harness::shuttle::check_interleavings(|| {
        runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(async {
                let initial = base_state(11, NonZeroU64::MIN, 20);
                let published = Arc::new(RwLock::new(initial));
                let sam = user("sam");

                let writer = task::spawn({
                    let published = published.clone();
                    let sam = sam.clone();
                    async move {
                        let reference = CommandExecutionReference::parse(
                            "018bcfe5-6800-7000-8000-000000000001",
                        )
                        .assured("valid UUIDv7");
                        let admitted_at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
                        let mutation = EntityLabelMutation::try_from(vec![
                            LabelEdit {
                                key: nervix_models::LabelKey::try_from("team".to_string())
                                    .assured("valid key"),
                                change: LabelChange::Set("Platform".to_string()),
                            },
                            LabelEdit {
                                key: nervix_models::LabelKey::try_from("tier".to_string())
                                    .assured("valid key"),
                                change: LabelChange::Set("Core".to_string()),
                            },
                        ])
                        .assured("valid mutation");
                        let sam_id = published
                            .read()
                            .users
                            .get(&sam)
                            .assured("sam exists in the base state")
                            .account_id;
                        let execution = CommandExecution::applying(
                            reference.clone(),
                            sam_id,
                            None,
                            [0; 32],
                            admitted_at,
                            CommandExecutionEffect::EditAdministrativeLabels {
                                target: AdministrativeLabelTarget::User(sam.clone()),
                                target_account: Some(sam_id),
                                authenticated_at: Some(
                                    nervix_models::CredentialRevision::at_revision(11),
                                ),
                                mutation,
                                outcome: None,
                            },
                        );
                        let policy = CommandExecutionAdmissionPolicy::at(
                            admitted_at,
                            std::time::Duration::from_secs(60),
                            5,
                        );
                        {
                            let mut next = published.read().clone();
                            let admit = crate::apply_consensus_command(
                                &mut next,
                                &ConsensusCommand::AdmitCommandExecution {
                                    execution: Box::new(execution),
                                    mutation_domains: std::collections::BTreeSet::new(),
                                    policy,
                                },
                            );
                            assert_eq!(admit.response, ConsensusResponse::Applied);
                            next.last_applied_log_id = Some(log_id(12));
                            *published.write() = next;
                        }
                        task::yield_now().await;
                        {
                            let mut next = published.read().clone();
                            let applied = crate::apply_consensus_command(
                                &mut next,
                                &ConsensusCommand::EditAdministrativeLabels { reference },
                            );
                            assert_eq!(applied.response, ConsensusResponse::Applied);
                            let updated_parameters = next
                                .parameters
                                .assured("parameters exist")
                                .values
                                .changed(
                                    &ClusterParameterUpdates::try_from(vec![
                                        ClusterParameterChange::EntityLabelsMaxCount(25),
                                    ])
                                    .assured("valid update"),
                                )
                                .assured("valid range");
                            next.parameters = Some(ClusterParameterRecord {
                                revision: NonZeroU64::new(2).assured("two is non-zero"),
                                values: updated_parameters,
                            });
                            next.last_applied_log_id = Some(log_id(13));
                            *published.write() = next;
                        }
                    }
                });

                let reader = task::spawn({
                    let published = published.clone();
                    let sam = sam.clone();
                    async move {
                        for _ in 0..3 {
                            let page = capture_user_directory_page(&published, None, 10)
                                .assured("directory read succeeds");
                            assert!(matches!(page.revision(), 11..=13));
                            assert_eq!(page.users().len(), 4);

                            let desc = capture_user_description(&published, &sam)
                                .assured("description read succeeds");
                            let decl = capture_user_create_declaration(&published, &sam)
                                .assured("declaration read succeeds");

                            let check = |rev: u64,
                                         team: Option<&str>,
                                         tier: Option<&str>,
                                         max_count: u64| {
                                match rev {
                                    11 | 12 => {
                                        assert_eq!(team, Some("Operations"));
                                        assert_eq!(tier, None);
                                        assert_eq!(max_count, 20);
                                    }
                                    13 => {
                                        assert_eq!(team, Some("Platform"));
                                        assert_eq!(tier, Some("Core"));
                                        assert_eq!(max_count, 25);
                                    }
                                    other => panic!("unexpected revision {other}"),
                                }
                            };
                            check(
                                desc.revision(),
                                desc.labels().get("team"),
                                desc.labels().get("tier"),
                                desc.policy().limits.count,
                            );
                            check(
                                decl.revision(),
                                decl.labels().get("team"),
                                decl.labels().get("tier"),
                                decl.policy().limits.count,
                            );
                            task::yield_now().await;
                        }
                    }
                });

                writer.await.assured("writer finished");
                reader.await.assured("reader finished");
            });
    });
}
