//! Bounded typed cluster user directory and account inspections at the session boundary.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Wire encoding and strict validation decoding of `UserInspection` tables
//!   (`UserDirectoryPage`, `CurrentUserInspection`, `UserDescription`, `UserCreateDeclaration`
//!   and `UserInspectionRefused`).
//! - **Depends on.** Validated user-inspection vocabulary, entity label codecs and session bounds.
//! - **Must not know.** Password credentials, consensus storage, Plexus parsing or execution tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the cluster user inspection wire boundary")
)]

use error_stack::{Report, ResultExt as _};
use flatbuffers::WIPOffset;
use meticulous::OptionExt as _;
use nervix_models::{
    CurrentUserInspection, EntityLabelLimits, EntityLabelPolicy, EntityLabels, LabelAssignment,
    LabelKey, UserAccessStatus, UserCreateDeclaration, UserDescription, UserDirectoryEntry,
    UserDirectoryPage, UserInspection, UserInspectionRefusal, UserInspectionRefused,
};

use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    wire,
};

wire_enum!(ALL_USER_ACCESS_STATUSES: UserAccessStatus => wire::UserAccessStatus {
    Enabled,
    Disabled,
});

wire_enum!(ALL_USER_INSPECTION_REFUSALS: UserInspectionRefusal => wire::UserInspectionRefusal {
    InvalidLimit,
    UserNotFound,
    ReplyTooLarge,
});

/// Lossless JSON projection shared by the server and client bindings.
pub fn user_inspection_json(inspection: &UserInspection) -> String {
    inspection.render_json()
}

type EncodedLabelsAndPolicy<'fbb> = (
    WIPOffset<flatbuffers::Vector<'fbb, flatbuffers::ForwardsUOffset<wire::LabelEntry<'fbb>>>>,
    WIPOffset<wire::EntityLabelPolicy<'fbb>>,
);

fn encode_labels_and_policy<'fbb>(
    labels: &EntityLabels,
    policy: EntityLabelPolicy,
    labels_field: &'static str,
    encoder: &mut Encoder<'fbb>,
) -> Result<EncodedLabelsAndPolicy<'fbb>, Report<WireEncodeError>> {
    encoder.entries(labels_field, labels.len())?;
    let mut entries = Vec::with_capacity(labels.len());
    for (key, value) in labels.iter() {
        let key = encoder.text("LabelEntry.key", key.as_str())?;
        let value = encoder.text("LabelEntry.value", value)?;
        entries.push(wire::LabelEntry::create(
            encoder.fbb(),
            &wire::LabelEntryArgs {
                key: Some(key),
                value: Some(value),
            },
        ));
        encoder.within_limit(labels_field)?;
    }
    let encoded_labels = encoder.tables(labels_field, &entries)?;
    let limits = wire::EntityLabelLimits::create(
        encoder.fbb(),
        &wire::EntityLabelLimitsArgs {
            count: policy.limits.count,
            key_bytes: policy.limits.key_bytes,
            value_bytes: policy.limits.value_bytes,
            bytes: policy.limits.bytes,
        },
    );
    let encoded_policy = wire::EntityLabelPolicy::create(
        encoder.fbb(),
        &wire::EntityLabelPolicyArgs {
            revision: policy.revision.get(),
            limits: Some(limits),
        },
    );
    Ok((encoded_labels, encoded_policy))
}

fn decode_labels_and_policy(
    decoder: Decoder<'_>,
    entries: flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<wire::LabelEntry<'_>>>,
    captured: wire::EntityLabelPolicy<'_>,
    labels_field: &'static str,
) -> Result<(EntityLabels, EntityLabelPolicy), Report<WireDecodeError>> {
    let revision = decoder.non_zero("EntityLabelPolicy.revision", captured.revision())?;
    let limits = captured.limits();
    let policy = EntityLabelPolicy {
        revision,
        limits: EntityLabelLimits {
            count: limits.count(),
            key_bytes: limits.key_bytes(),
            value_bytes: limits.value_bytes(),
            bytes: limits.bytes(),
        },
    };
    decoder.entries(labels_field, entries.len())?;
    let mut assignments = Vec::with_capacity(entries.len());
    let mut previous: Option<&str> = None;
    for entry in entries {
        let key = decoder.check_text("LabelEntry.key", entry.key())?;
        if previous.is_some_and(|previous| previous >= key) {
            return Err(Report::new(WireDecodeError::NonCanonicalSet {
                field: labels_field,
            }));
        }
        previous = Some(key);
        let key =
            LabelKey::try_from(key.to_owned()).change_context(WireDecodeError::InvalidValue {
                field: "LabelEntry.key",
                kind: "exact ASCII label key",
            })?;
        let value = decoder.text("LabelEntry.value", entry.value())?;
        assignments.push(LabelAssignment { key, value });
    }
    let labels =
        EntityLabels::try_from(assignments).change_context(WireDecodeError::NonCanonicalSet {
            field: labels_field,
        })?;
    Ok((labels, policy))
}

pub(crate) fn encode_user_inspection<'fbb>(
    value: &UserInspection,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::UserInspection<'fbb>>, Report<WireEncodeError>> {
    let body = match value {
        UserInspection::Directory(page) => {
            encoder.entries("UserDirectoryPage.users", page.users().len())?;
            let mut entries = Vec::with_capacity(page.users().len());
            for entry in page.users() {
                let name = encoder.text("UserDirectoryEntry.name", entry.name.as_str())?;
                entries.push(wire::UserDirectoryEntry::create(
                    encoder.fbb(),
                    &wire::UserDirectoryEntryArgs {
                        name: Some(name),
                        status: Some(entry.status.into()),
                    },
                ));
                encoder.within_limit("UserDirectoryPage.users")?;
            }
            let users = encoder.tables("UserDirectoryPage.users", &entries)?;
            let next_after = match page.next_after() {
                Some(cursor) => {
                    Some(encoder.text("UserDirectoryPage.next_after", cursor.as_str())?)
                }
                None => None,
            };
            EncodedUnion::new(
                wire::UserInspectionBody::UserDirectoryPage,
                wire::UserDirectoryPage::create(
                    encoder.fbb(),
                    &wire::UserDirectoryPageArgs {
                        revision: page.revision(),
                        users: Some(users),
                        next_after,
                    },
                ),
            )
        }
        UserInspection::CurrentUser(current) => {
            let current_user = encoder.text(
                "CurrentUserInspection.current_user",
                current.current_user.as_str(),
            )?;
            EncodedUnion::new(
                wire::UserInspectionBody::CurrentUserInspection,
                wire::CurrentUserInspection::create(
                    encoder.fbb(),
                    &wire::CurrentUserInspectionArgs {
                        current_user: Some(current_user),
                    },
                ),
            )
        }
        UserInspection::Description(description) => {
            let name = encoder.text("UserDescription.name", description.name().as_str())?;
            let (labels, policy) = encode_labels_and_policy(
                description.labels(),
                description.policy(),
                "UserDescription.labels",
                encoder,
            )?;
            EncodedUnion::new(
                wire::UserInspectionBody::UserDescription,
                wire::UserDescription::create(
                    encoder.fbb(),
                    &wire::UserDescriptionArgs {
                        name: Some(name),
                        status: Some(description.status().into()),
                        revision: description.revision(),
                        labels: Some(labels),
                        policy: Some(policy),
                    },
                ),
            )
        }
        UserInspection::CreateDeclaration(created) => {
            let name = encoder.text("UserCreateDeclaration.name", created.name().as_str())?;
            let (labels, policy) = encode_labels_and_policy(
                created.labels(),
                created.policy(),
                "UserCreateDeclaration.labels",
                encoder,
            )?;
            let declaration =
                encoder.text("UserCreateDeclaration.declaration", created.declaration())?;
            EncodedUnion::new(
                wire::UserInspectionBody::UserCreateDeclaration,
                wire::UserCreateDeclaration::create(
                    encoder.fbb(),
                    &wire::UserCreateDeclarationArgs {
                        name: Some(name),
                        status: Some(created.status().into()),
                        revision: created.revision(),
                        labels: Some(labels),
                        policy: Some(policy),
                        declaration: Some(declaration),
                    },
                ),
            )
        }
        UserInspection::Refused(refused) => {
            let detail = match &refused.detail {
                Some(detail) => Some(encoder.text("UserInspectionRefused.detail", detail)?),
                None => None,
            };
            EncodedUnion::new(
                wire::UserInspectionBody::UserInspectionRefused,
                wire::UserInspectionRefused::create(
                    encoder.fbb(),
                    &wire::UserInspectionRefusedArgs {
                        reason: Some(refused.reason.into()),
                        detail,
                    },
                ),
            )
        }
    };
    Ok(wire::UserInspection::create(
        encoder.fbb(),
        &wire::UserInspectionArgs {
            body_type: body.discriminant,
            body: Some(body.value),
        },
    ))
}

pub(crate) fn decode_user_inspection(
    decoder: Decoder<'_>,
    value: wire::UserInspection<'_>,
) -> Result<UserInspection, Report<WireDecodeError>> {
    match value.body_type() {
        wire::UserInspectionBody::UserDirectoryPage => {
            let page = value
                .body_as_user_directory_page()
                .assured("the verified union discriminant names a user directory page");
            let entries = page.users();
            decoder.entries("UserDirectoryPage.users", entries.len())?;
            let mut users = Vec::with_capacity(entries.len());
            for entry in entries {
                let name = decoder.name("UserDirectoryEntry.name", entry.name())?;
                let status =
                    decoder.required_enumeration("UserDirectoryEntry.status", entry.status())?;
                users.push(UserDirectoryEntry { name, status });
            }
            let next_after = match page.next_after() {
                Some(cursor) => Some(decoder.name("UserDirectoryPage.next_after", cursor)?),
                None => None,
            };
            let decoded = UserDirectoryPage::new(page.revision(), users, next_after)
                .change_context(WireDecodeError::InvalidValue {
                    field: "UserDirectoryPage.users",
                    kind: "strictly ordered user directory page",
                })?;
            Ok(UserInspection::Directory(decoded))
        }
        wire::UserInspectionBody::CurrentUserInspection => {
            let current = value
                .body_as_current_user_inspection()
                .assured("the verified union discriminant names the current session user");
            let current_user =
                decoder.name("CurrentUserInspection.current_user", current.current_user())?;
            Ok(UserInspection::CurrentUser(CurrentUserInspection {
                current_user,
            }))
        }
        wire::UserInspectionBody::UserDescription => {
            let description = value
                .body_as_user_description()
                .assured("the verified union discriminant names a user description");
            let name = decoder.name("UserDescription.name", description.name())?;
            let status =
                decoder.required_enumeration("UserDescription.status", description.status())?;
            let (labels, policy) = decode_labels_and_policy(
                decoder,
                description.labels(),
                description.policy(),
                "UserDescription.labels",
            )?;
            let decoded =
                UserDescription::new(name, status, description.revision(), labels, policy)
                    .change_context(WireDecodeError::InvalidValue {
                        field: "UserDescription.labels",
                        kind: "labels within captured committed policy",
                    })?;
            Ok(UserInspection::Description(decoded))
        }
        wire::UserInspectionBody::UserCreateDeclaration => {
            let created = value
                .body_as_user_create_declaration()
                .assured("the verified union discriminant names a user create declaration");
            let name = decoder.name("UserCreateDeclaration.name", created.name())?;
            let status =
                decoder.required_enumeration("UserCreateDeclaration.status", created.status())?;
            let (labels, policy) = decode_labels_and_policy(
                decoder,
                created.labels(),
                created.policy(),
                "UserCreateDeclaration.labels",
            )?;
            let declaration =
                decoder.text("UserCreateDeclaration.declaration", created.declaration())?;
            let decoded = UserCreateDeclaration::from_parts(
                name,
                status,
                created.revision(),
                labels,
                policy,
                declaration,
            )
            .change_context(WireDecodeError::InvalidValue {
                field: "UserCreateDeclaration.declaration",
                kind: "redacted CREATE USER declaration matching name and labels",
            })?;
            Ok(UserInspection::CreateDeclaration(decoded))
        }
        wire::UserInspectionBody::UserInspectionRefused => {
            let refused = value
                .body_as_user_inspection_refused()
                .assured("the verified union discriminant names a user inspection refusal");
            let reason =
                decoder.required_enumeration("UserInspectionRefused.reason", refused.reason())?;
            let detail = match refused.detail() {
                Some(detail) => Some(decoder.text("UserInspectionRefused.detail", detail)?),
                None => None,
            };
            Ok(UserInspection::Refused(UserInspectionRefused {
                reason,
                detail,
            }))
        }
        unknown => Err(decoder.unknown_union("UserInspection.body", unknown.0)),
    }
}

#[cfg(test)]
pub(crate) mod tests;
