//! Whole-value round trips, malformed-frame refusal oracles and Bolero properties for cluster user
//! inspections at the session wire boundary.
//!
//! Layer: test harness.
//! - **Owns.** Lossless wire and JSON round trips for every `UserInspection` variant and current
//!   decoder refusals for malformed tables.
//! - **Depends on.** Production wire codecs, generated FlatBuffers tables and session limits.
//! - **Must not know.** Consensus storage, password hashing or execution tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns user inspection wire invariants")
)]

use std::num::NonZeroU64;

use flatbuffers::FlatBufferBuilder;
use meticulous::ResultExt as _;
use nervix_models::{
    ClusterParameterValues, CurrentUserInspection, EntityLabelLimits, EntityLabelPolicy,
    EntityLabels, UserAccessStatus, UserCreateDeclaration, UserDescription, UserDirectoryEntry,
    UserDirectoryPage, UserInspection, UserInspectionRefusal, UserInspectionRefused, UserName,
};

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody, SessionLimits,
    tests::{
        fixtures::{name, request, round_trip_reply},
        samples::command_outcome,
    },
};

fn policy() -> EntityLabelPolicy {
    EntityLabelPolicy {
        revision: NonZeroU64::MIN,
        limits: EntityLabelLimits::from(&ClusterParameterValues::default()),
    }
}

fn exact_labels() -> EntityLabels {
    serde_json::from_str(r#"{"empty":"","region/zone":"East / Δ","team":"Operations"}"#)
        .assured("exact fixture labels are valid")
}

pub(crate) fn directory_sample() -> UserInspection {
    UserInspection::Directory(
        UserDirectoryPage::new(
            42,
            vec![
                UserDirectoryEntry {
                    name: name("alex"),
                    status: UserAccessStatus::Disabled,
                },
                UserDirectoryEntry {
                    name: name("default"),
                    status: UserAccessStatus::Enabled,
                },
            ],
            Some(name("default")),
        )
        .assured("valid directory page"),
    )
}

pub(crate) fn current_user_sample() -> UserInspection {
    UserInspection::CurrentUser(CurrentUserInspection {
        current_user: name("sam"),
    })
}

pub(crate) fn description_sample() -> UserInspection {
    UserInspection::Description(
        UserDescription::new(
            name("sam"),
            UserAccessStatus::Enabled,
            42,
            exact_labels(),
            policy(),
        )
        .assured("valid user description"),
    )
}

pub(crate) fn create_declaration_sample() -> UserInspection {
    UserInspection::CreateDeclaration(
        UserCreateDeclaration::new(
            name("sam"),
            UserAccessStatus::Enabled,
            42,
            exact_labels(),
            policy(),
        )
        .assured("valid user create declaration"),
    )
}

pub(crate) fn refused_sample() -> UserInspection {
    UserInspection::Refused(UserInspectionRefused {
        reason: UserInspectionRefusal::UserNotFound,
        detail: Some("user 'ghost' does not exist".to_string()),
    })
}

fn round_trip(value: UserInspection, disposition: CommandDisposition) -> UserInspection {
    let mut original = command_outcome(disposition);
    original.message = value.render_text();
    original.user_inspection = Some(Box::new(value));
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));
    let ReplyBody::Command(outcome) = decoded.body else {
        panic!("the reply is a command outcome");
    };
    *outcome
        .user_inspection
        .assured("the outcome retains its typed user inspection")
}

#[test]
fn every_user_inspection_variant_round_trips_wire_and_json_at_boundary_revisions() {
    for revision in [0_u64, 42, u64::MAX] {
        let samples = [
            (
                UserInspection::Directory(
                    UserDirectoryPage::new(revision, Vec::new(), None).assured("empty page"),
                ),
                CommandDisposition::Completed {
                    already_existed: false,
                },
            ),
            (
                UserInspection::Directory(
                    UserDirectoryPage::new(
                        revision,
                        vec![
                            UserDirectoryEntry {
                                name: name("alex"),
                                status: UserAccessStatus::Enabled,
                            },
                            UserDirectoryEntry {
                                name: name("sam"),
                                status: UserAccessStatus::Enabled,
                            },
                        ],
                        Some(name("sam")),
                    )
                    .assured("paged directory"),
                ),
                CommandDisposition::Completed {
                    already_existed: false,
                },
            ),
            (
                current_user_sample(),
                CommandDisposition::Completed {
                    already_existed: false,
                },
            ),
            (
                UserInspection::Description(
                    UserDescription::new(
                        name("sam"),
                        UserAccessStatus::Enabled,
                        revision,
                        exact_labels(),
                        policy(),
                    )
                    .assured("user description"),
                ),
                CommandDisposition::Completed {
                    already_existed: false,
                },
            ),
            (
                UserInspection::CreateDeclaration(
                    UserCreateDeclaration::new(
                        name("sam"),
                        UserAccessStatus::Enabled,
                        revision,
                        exact_labels(),
                        policy(),
                    )
                    .assured("create declaration"),
                ),
                CommandDisposition::Completed {
                    already_existed: false,
                },
            ),
        ];
        for (sample, disposition) in samples {
            assert_eq!(round_trip(sample.clone(), disposition), sample);
            let json = sample.render_json();
            let parsed: UserInspection =
                serde_json::from_str(&json).assured("JSON projection round-trips losslessly");
            assert_eq!(parsed, sample);
        }
    }

    for &status in ALL_USER_ACCESS_STATUSES {
        let sample = UserInspection::Description(
            UserDescription::new(name("sam"), status, 1, exact_labels(), policy())
                .assured("description"),
        );
        assert_eq!(
            round_trip(
                sample.clone(),
                CommandDisposition::Completed {
                    already_existed: false,
                },
            ),
            sample
        );
        let json = sample.render_json();
        let parsed: UserInspection =
            serde_json::from_str(&json).assured("status JSON projection round-trips losslessly");
        assert_eq!(parsed, sample);
    }

    for &reason in ALL_USER_INSPECTION_REFUSALS {
        for detail in [None, Some(format!("detail for {reason}"))] {
            let sample = UserInspection::Refused(UserInspectionRefused { reason, detail });
            assert_eq!(
                round_trip(sample.clone(), CommandDisposition::Failed),
                sample
            );
            let json = sample.render_json();
            let parsed: UserInspection =
                serde_json::from_str(&json).assured("refusal JSON round-trips");
            assert_eq!(parsed, sample);
        }
    }
}

#[test]
fn malformed_user_directory_and_declaration_tables_are_refused() {
    let decoder = Decoder::new(&SessionLimits::DEFAULT);

    // 1. Out-of-order directory entries are refused.
    let mut fbb = FlatBufferBuilder::new();
    let sam_name = fbb.create_string("sam");
    let alex_name = fbb.create_string("alex");
    let first = wire::UserDirectoryEntry::create(
        &mut fbb,
        &wire::UserDirectoryEntryArgs {
            name: Some(sam_name),
            status: Some(wire::UserAccessStatus::Enabled),
        },
    );
    let second = wire::UserDirectoryEntry::create(
        &mut fbb,
        &wire::UserDirectoryEntryArgs {
            name: Some(alex_name),
            status: Some(wire::UserAccessStatus::Enabled),
        },
    );
    let users = fbb.create_vector(&[first, second]);
    let page = wire::UserDirectoryPage::create(
        &mut fbb,
        &wire::UserDirectoryPageArgs {
            revision: 7,
            users: Some(users),
            next_after: None,
        },
    );
    let root = wire::UserInspection::create(
        &mut fbb,
        &wire::UserInspectionArgs {
            body_type: wire::UserInspectionBody::UserDirectoryPage,
            body: Some(page.as_union_value()),
        },
    );
    fbb.finish(root, None);
    let table = flatbuffers::root::<wire::UserInspection<'_>>(fbb.finished_data())
        .assured("flatbuffer verifies structurally");
    assert!(decode_user_inspection(decoder, table).is_err());

    // 2. next_after on an empty page is refused.
    let mut fbb = FlatBufferBuilder::new();
    let empty = fbb.create_vector::<flatbuffers::WIPOffset<wire::UserDirectoryEntry<'_>>>(&[]);
    let cursor = fbb.create_string("alex");
    let page = wire::UserDirectoryPage::create(
        &mut fbb,
        &wire::UserDirectoryPageArgs {
            revision: 7,
            users: Some(empty),
            next_after: Some(cursor),
        },
    );
    let root = wire::UserInspection::create(
        &mut fbb,
        &wire::UserInspectionArgs {
            body_type: wire::UserInspectionBody::UserDirectoryPage,
            body: Some(page.as_union_value()),
        },
    );
    fbb.finish(root, None);
    let table = flatbuffers::root::<wire::UserInspection<'_>>(fbb.finished_data())
        .assured("flatbuffer verifies structurally");
    assert!(decode_user_inspection(decoder, table).is_err());

    // 3. A tampered SHOW CREATE USER declaration carrying a literal password is refused.
    let mut fbb = FlatBufferBuilder::new();
    let sam = fbb.create_string("sam");
    let empty_labels = fbb.create_vector::<flatbuffers::WIPOffset<wire::LabelEntry<'_>>>(&[]);
    let limits = wire::EntityLabelLimits::create(
        &mut fbb,
        &wire::EntityLabelLimitsArgs {
            count: 64,
            key_bytes: 128,
            value_bytes: 256,
            bytes: 4096,
        },
    );
    let policy_table = wire::EntityLabelPolicy::create(
        &mut fbb,
        &wire::EntityLabelPolicyArgs {
            revision: 1,
            limits: Some(limits),
        },
    );
    let tampered = fbb.create_string("CREATE USER sam WITH PASSWORD 'leaked-password';");
    let decl = wire::UserCreateDeclaration::create(
        &mut fbb,
        &wire::UserCreateDeclarationArgs {
            name: Some(sam),
            status: Some(wire::UserAccessStatus::Enabled),
            revision: 9,
            labels: Some(empty_labels),
            policy: Some(policy_table),
            declaration: Some(tampered),
        },
    );
    let root = wire::UserInspection::create(
        &mut fbb,
        &wire::UserInspectionArgs {
            body_type: wire::UserInspectionBody::UserCreateDeclaration,
            body: Some(decl.as_union_value()),
        },
    );
    fbb.finish(root, None);
    let table = flatbuffers::root::<wire::UserInspection<'_>>(fbb.finished_data())
        .assured("flatbuffer verifies structurally");
    assert!(decode_user_inspection(decoder, table).is_err());

    // 4. Unknown refusal enum value is refused.
    let mut fbb = FlatBufferBuilder::new();
    let refused = wire::UserInspectionRefused::create(
        &mut fbb,
        &wire::UserInspectionRefusedArgs {
            reason: Some(wire::UserInspectionRefusal(
                wire::UserInspectionRefusal::ENUM_MAX + 1,
            )),
            detail: None,
        },
    );
    let root = wire::UserInspection::create(
        &mut fbb,
        &wire::UserInspectionArgs {
            body_type: wire::UserInspectionBody::UserInspectionRefused,
            body: Some(refused.as_union_value()),
        },
    );
    fbb.finish(root, None);
    let table = flatbuffers::root::<wire::UserInspection<'_>>(fbb.finished_data())
        .assured("flatbuffer verifies structurally");
    assert!(decode_user_inspection(decoder, table).is_err());
}

fn generated_user_name(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> UserName {
    arbitrary.name()
}

fn generated_user_inspection(bytes: &[u8]) -> UserInspection {
    let mut arbitrary =
        nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
    let variant = arbitrary.entropy().byte() % 5;
    let revision = arbitrary.entropy().between(0..=u64::MAX);
    match variant {
        0 => {
            let count = arbitrary.entropy().count(6);
            let mut names = std::collections::BTreeSet::new();
            for _ in 0..count {
                names.insert(generated_user_name(&mut arbitrary));
            }
            let users: Vec<_> = names
                .into_iter()
                .map(|name| UserDirectoryEntry {
                    name,
                    status: arbitrary
                        .entropy()
                        .pick([UserAccessStatus::Enabled, UserAccessStatus::Disabled]),
                })
                .collect();
            let next_after = if !users.is_empty() && arbitrary.entropy().flag() {
                users.last().map(|entry| entry.name.clone())
            } else {
                None
            };
            UserInspection::Directory(
                UserDirectoryPage::new(revision, users, next_after)
                    .assured("generated directory page satisfies invariants"),
            )
        }
        1 => UserInspection::CurrentUser(CurrentUserInspection {
            current_user: generated_user_name(&mut arbitrary),
        }),
        2 => {
            let labels = arbitrary.entity_labels();
            let policy = policy();
            let labels = if labels.validate(&policy.limits).is_ok() {
                labels
            } else {
                EntityLabels::default()
            };
            UserInspection::Description(
                UserDescription::new(
                    generated_user_name(&mut arbitrary),
                    arbitrary
                        .entropy()
                        .pick([UserAccessStatus::Enabled, UserAccessStatus::Disabled]),
                    revision,
                    labels,
                    policy,
                )
                .assured("generated description fits policy"),
            )
        }
        3 => {
            let labels = arbitrary.entity_labels();
            let policy = policy();
            let labels = if labels.validate(&policy.limits).is_ok() {
                labels
            } else {
                EntityLabels::default()
            };
            UserInspection::CreateDeclaration(
                UserCreateDeclaration::new(
                    generated_user_name(&mut arbitrary),
                    arbitrary
                        .entropy()
                        .pick([UserAccessStatus::Enabled, UserAccessStatus::Disabled]),
                    revision,
                    labels,
                    policy,
                )
                .assured("generated create declaration fits policy"),
            )
        }
        _ => {
            let reason = match arbitrary.entropy().byte() % 3 {
                0 => UserInspectionRefusal::InvalidLimit,
                1 => UserInspectionRefusal::UserNotFound,
                _ => UserInspectionRefusal::ReplyTooLarge,
            };
            let detail = arbitrary
                .entropy()
                .flag()
                .then(|| format!("refused: {reason}"));
            UserInspection::Refused(UserInspectionRefused { reason, detail })
        }
    }
}

#[test]
fn bolero_user_inspection_round_trips_completely() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let sample = generated_user_inspection(bytes);
            let disposition = match &sample {
                UserInspection::Refused(_) => CommandDisposition::Failed,
                _ => CommandDisposition::Completed {
                    already_existed: false,
                },
            };
            let decoded = round_trip(sample.clone(), disposition);
            assert_eq!(decoded, sample);
            let json = sample.render_json();
            let reparsed: UserInspection =
                serde_json::from_str(&json).assured("JSON round-trip preserves user inspection");
            assert_eq!(reparsed, sample);
        });
}

#[test]
fn bolero_malformed_user_inspection_refuses_invalid_frames() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let limits = SessionLimits::DEFAULT;
            let opts = limits.verifier_options(bytes.len());
            if let Ok(table) = flatbuffers::root_with_opts::<wire::UserInspection<'_>>(&opts, bytes)
            {
                let decoder = Decoder::new(&limits);
                let _ = decode_user_inspection(decoder, table);
            }
        });
}
