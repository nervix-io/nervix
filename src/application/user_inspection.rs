//! Session command adaptation of cluster user directory and account inspection reads.
//!
//! Layer: edges.
//! - **Owns.** Serving `SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER` and `SHOW CREATE USER`,
//!   bounding directory pages by session collection and byte limits, and returning typed refusals
//!   for invalid limits, missing users and oversized single-user replies.
//! - **Depends on.** The session service, read-only consensus directory projections, session
//!   limits and wire reply encoding.
//! - **Must not know.** Password credentials, Raft writes, transport framing or runtime graphs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "adapts typed cluster user directory reads to session command outcomes"
    )
)]

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_client_wire::{
    CommandDisposition as WireCommandDisposition, CommandOutcome as WireCommandOutcome,
    OutcomeOrigin, Reply, ReplyBody, ReplyDelivery, RequestId, SessionLimits, WireEncodeError,
};
use nervix_consensus::UserDirectoryReadError;
use nervix_models::{
    CommandExecutionReference, CurrentUserInspection, DescribeUser, InspectionFormat,
    ShowCreateUser, ShowCurrentUser, ShowUsers, UserDirectoryPage, UserInspection,
    UserInspectionRefusal, UserInspectionRefused,
};

use super::{
    command_result::{CommandDisposition, CommandResult, RenderedUserInspection},
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
    transaction::InspectingSession,
};

/// Margin reserved inside a single-frame directory page for the real execution reference,
/// optional transaction status and framing overhead so shrinking happens before queuing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "reserves envelope room for execution reference and transaction status when \
                  fitting a directory page inside session frame bounds"
    )
)]
const DIRECTORY_PAGE_PROBE_OVERHEAD_BYTES: usize = 512;

fn probe_reference() -> CommandExecutionReference {
    CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000000")
        .assured("static UUIDv7 literal is valid")
}

fn completed_user_inspection(
    inspection: UserInspection,
    format: InspectionFormat,
) -> CommandResult {
    let message = inspection.render(format);
    CommandResult {
        user_inspection: Some(Box::new(RenderedUserInspection { inspection, format })),
        ..command_ok(message)
    }
}

fn refused_user_inspection(
    reason: UserInspectionRefusal,
    detail: String,
    format: InspectionFormat,
) -> CommandResult {
    let inspection = UserInspection::Refused(UserInspectionRefused {
        reason,
        detail: Some(detail),
    });
    let message = inspection.render(format);
    CommandResult {
        user_inspection: Some(Box::new(RenderedUserInspection { inspection, format })),
        ..CommandResult::new(CommandDisposition::Failed, message)
    }
}

fn probe_encode(
    inspection: &UserInspection,
    format: InspectionFormat,
    limits: &SessionLimits,
) -> Result<ReplyDelivery, Report<WireEncodeError>> {
    let outcome = WireCommandOutcome {
        execution_reference: probe_reference(),
        origin: OutcomeOrigin::Executed,
        disposition: WireCommandDisposition::Completed {
            already_existed: false,
        },
        message: inspection.render(format),
        diagnostics: Vec::new(),
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        entity_labels: None,
        node_inspection: None,
        domain_memory: None,
        state: None,
        resource: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: None,
        memory_warnings: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: Some(Box::new(inspection.clone())),
    };
    let reply = Reply {
        request_id: RequestId::new(std::num::NonZeroU64::MIN),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    reply.encode(limits)
}

fn fits_single_directory_page(
    page: &UserDirectoryPage,
    format: InspectionFormat,
    limits: &SessionLimits,
) -> bool {
    let inspection = UserInspection::Directory(page.clone());
    match probe_encode(&inspection, format, limits) {
        Ok(ReplyDelivery::Frame(frame)) => {
            let Some(max_frame) = limits
                .frame_bytes()
                .checked_sub(DIRECTORY_PAGE_PROBE_OVERHEAD_BYTES)
            else {
                return false;
            };
            frame.bytes().len() <= max_frame
        }
        Ok(ReplyDelivery::Transfer(_)) => page.users().len() <= 1,
        Err(_) => false,
    }
}

fn fit_directory_page(
    page: UserDirectoryPage,
    format: InspectionFormat,
    limits: &SessionLimits,
) -> Option<UserDirectoryPage> {
    if fits_single_directory_page(&page, format, limits) {
        return Some(page);
    }
    if page.users().len() <= 1 {
        let inspection = UserInspection::Directory(page.clone());
        return if probe_encode(&inspection, format, limits).is_ok() {
            Some(page)
        } else {
            None
        };
    }
    // Binary search for the largest non-empty prefix that fits within the session frame bound.
    let mut low = 1usize;
    let mut high = page.users().len() - 1;
    let mut best: Option<UserDirectoryPage> = None;
    while low <= high {
        let mid = low + (high - low) / 2;
        if let Some(candidate) = page.truncated(mid)
            && fits_single_directory_page(&candidate, format, limits)
        {
            best = Some(candidate);
            let Some(next_low) = mid.checked_add(1) else {
                break;
            };
            low = next_low;
        } else {
            if mid == 1 {
                break;
            }
            high = mid - 1;
        }
    }
    if best.is_some() {
        return best;
    }
    // Fall back to a single-entry transfer if transfer_bytes > frame_bytes.
    let single = page.truncated(1)?;
    let inspection = UserInspection::Directory(single.clone());
    if probe_encode(&inspection, format, limits).is_ok() {
        Some(single)
    } else {
        None
    }
}

fn fits_whole_inspection(
    inspection: &UserInspection,
    format: InspectionFormat,
    limits: &SessionLimits,
) -> bool {
    probe_encode(inspection, format, limits).is_ok()
}

impl SessionServiceImpl {
    pub(in crate::application) async fn show_users(&self, show: ShowUsers) -> CommandResult {
        let limits = self.inner.session_limits;
        let max_entries = limits.collection_entries();
        let (target_entries, after) = match &show.page {
            Some(page) => match usize::try_from(page.limit.get()) {
                Ok(limit) if limit > 0 && limit <= max_entries => (limit, page.after.as_ref()),
                _ => {
                    return refused_user_inspection(
                        UserInspectionRefusal::InvalidLimit,
                        format!(
                            "LIMIT {} exceeds session collection limit {max_entries}",
                            page.limit.get()
                        ),
                        show.format,
                    );
                }
            },
            None => (max_entries, None),
        };

        let page = match self
            .inner
            .consensus
            .user_directory_page(after, target_entries)
        {
            Ok(page) => page,
            Err(error) => return command_error(format!("{error:#}")),
        };

        match fit_directory_page(page, show.format, &limits) {
            Some(fitted) => {
                completed_user_inspection(UserInspection::Directory(fitted), show.format)
            }
            None => refused_user_inspection(
                UserInspectionRefusal::ReplyTooLarge,
                "user directory page exceeds the session limit".to_string(),
                show.format,
            ),
        }
    }

    pub(in crate::application) async fn show_current_user(
        &self,
        show: ShowCurrentUser,
        session: InspectingSession<'_>,
    ) -> CommandResult {
        completed_user_inspection(
            UserInspection::CurrentUser(CurrentUserInspection {
                current_user: session.user.clone(),
            }),
            show.format,
        )
    }

    pub(in crate::application) async fn describe_user(
        &self,
        describe: DescribeUser,
    ) -> CommandResult {
        let description = match self.inner.consensus.user_description(&describe.name) {
            Ok(description) => description,
            Err(error) => {
                if matches!(
                    error.current_context(),
                    UserDirectoryReadError::UserNotFound { .. }
                ) {
                    return refused_user_inspection(
                        UserInspectionRefusal::UserNotFound,
                        format!("user '{}' does not exist", describe.name.as_str()),
                        describe.format,
                    );
                }
                return command_error(format!("{error:#}"));
            }
        };
        let inspection = UserInspection::Description(description);
        if !fits_whole_inspection(&inspection, describe.format, &self.inner.session_limits) {
            return refused_user_inspection(
                UserInspectionRefusal::ReplyTooLarge,
                format!(
                    "user '{}' description exceeds the session limit",
                    describe.name.as_str()
                ),
                describe.format,
            );
        }
        completed_user_inspection(inspection, describe.format)
    }

    pub(in crate::application) async fn show_create_user(
        &self,
        show: ShowCreateUser,
    ) -> CommandResult {
        let declaration = match self.inner.consensus.user_create_declaration(&show.name) {
            Ok(declaration) => declaration,
            Err(error) => {
                if matches!(
                    error.current_context(),
                    UserDirectoryReadError::UserNotFound { .. }
                ) {
                    return refused_user_inspection(
                        UserInspectionRefusal::UserNotFound,
                        format!("user '{}' does not exist", show.name.as_str()),
                        show.format,
                    );
                }
                return command_error(format!("{error:#}"));
            }
        };
        let inspection = UserInspection::CreateDeclaration(declaration);
        if !fits_whole_inspection(&inspection, show.format, &self.inner.session_limits) {
            return refused_user_inspection(
                UserInspectionRefusal::ReplyTooLarge,
                format!(
                    "user '{}' creation declaration exceeds the session limit",
                    show.name.as_str()
                ),
                show.format,
            );
        }
        completed_user_inspection(inspection, show.format)
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use meticulous::OptionExt as _;
    use nervix_client_wire::SessionLimitSettings;
    use nervix_models::{
        ClusterParameterValues, EntityLabelLimits, EntityLabelPolicy, EntityLabels,
        UserAccessStatus, UserDescription, UserDirectoryEntry, UserName,
    };

    use super::*;

    fn tight_limits(
        frame_bytes: usize,
        string_bytes: usize,
        collection_entries: usize,
    ) -> SessionLimits {
        SessionLimits::try_from(SessionLimitSettings {
            frame_bytes: NonZeroUsize::new(frame_bytes).assured("positive frame_bytes"),
            transfer_bytes: NonZeroUsize::new(frame_bytes).assured("positive transfer_bytes"),
            nesting_depth: NonZeroUsize::new(SessionLimits::DEFAULT.nesting_depth())
                .assured("positive nesting"),
            collection_entries: NonZeroUsize::new(collection_entries)
                .assured("positive collection_entries"),
            string_bytes: NonZeroUsize::new(string_bytes).assured("positive string_bytes"),
        })
        .assured("valid tight session limits")
    }

    #[test]
    fn directory_page_shrinks_before_byte_limit_and_sets_next_after() {
        let users: Vec<_> = (0..40)
            .map(|idx| UserDirectoryEntry {
                name: UserName::parse(&format!("operator_account_{idx:03}_long_login_name"))
                    .assured("valid user name"),
                status: UserAccessStatus::Enabled,
            })
            .collect();
        let full = UserDirectoryPage::new(77, users, None).assured("ordered directory page");
        // Small string_bytes forces the JSON/TEXT message of all 40 entries over the limit while
        // allowing a smaller prefix to fit cleanly with next_after set.
        let limits = tight_limits(SessionLimits::OPENING.frame_bytes(), 1024, 100);
        let fitted = fit_directory_page(full, InspectionFormat::Json, &limits)
            .assured("a smaller prefix of the directory fits");
        assert!(
            fitted.users().len() < 40,
            "page must shrink under byte bound"
        );
        assert!(!fitted.users().is_empty(), "shrunk page must make progress");
        assert_eq!(
            fitted.next_after(),
            fitted.users().last().map(|entry| &entry.name)
        );
    }

    #[test]
    fn oversized_single_user_description_is_refused_whole_not_truncated() {
        let labels: EntityLabels = serde_json::from_value(serde_json::json!({
            "alpha": "a".repeat(500),
            "beta": "b".repeat(500),
            "gamma": "c".repeat(500),
        }))
        .assured("valid labels");
        let policy = EntityLabelPolicy {
            revision: NonZeroU64::MIN,
            limits: EntityLabelLimits::from(&ClusterParameterValues::default()),
        };
        let description = UserDescription::new(
            UserName::parse("sam").assured("valid user"),
            UserAccessStatus::Enabled,
            9,
            labels,
            policy,
        )
        .assured("labels fit policy");
        let inspection = UserInspection::Description(description);
        let limits = tight_limits(SessionLimits::OPENING.frame_bytes(), 512, 64);
        assert!(!fits_whole_inspection(
            &inspection,
            InspectionFormat::Json,
            &limits
        ));
        assert!(!fits_whole_inspection(
            &inspection,
            InspectionFormat::Text,
            &limits
        ));
    }
}
