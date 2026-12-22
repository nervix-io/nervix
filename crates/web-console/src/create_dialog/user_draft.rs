//! Browser draft for `CREATE USER`: its name and password.
//!
//! Layer: edges.
//!
//! - **Owns.** The user fields as edited and the submission whose presentation masks the password.
//! - **Depends on.** User Models, canonical Plexus and the create dialog's submission types.
//! - **Must not know.** Password hashing or how the cluster stores credentials.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{CreateStatement, CreateUser, Statement, UserName};

use super::{CommandDispatch, CreateDispatch, CreateDraftError, CreateKind, CreateSubmission};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct UserDraft {
    pub(super) name: String,
    pub(super) password: String,
    pub(super) if_not_exists: bool,
}

impl UserDraft {
    /// The submitted statement carries the password; its presentation masks it, so the cleartext
    /// never reaches the preview or the terminal.
    pub(super) fn submission(
        &self,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let name = UserName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(CreateDraftError::UserName))?;
        if self.password.is_empty() {
            return Err(Report::new(CreateDraftError::PasswordRequired));
        }
        let statement = Statement::CreateUser(CreateStatement::new(
            CreateUser {
                labels: labels.clone(),
                name: name.clone(),
                password: self.password.clone(),
            },
            self.if_not_exists,
        ));
        let presentation_statement = Statement::CreateUser(CreateStatement::new(
            CreateUser {
                labels,
                name,
                password: "********".to_string(),
            },
            self.if_not_exists,
        ));
        Ok(CreateSubmission {
            kind: CreateKind::User,
            presentation: presentation_statement
                .to_canonical_plexus()
                .change_context(CreateDraftError::CanonicalPlexus)?,
            dispatch: CreateDispatch::Command(CommandDispatch {
                query: statement
                    .to_canonical_plexus()
                    .change_context(CreateDraftError::CanonicalPlexus)?,
                domain: None,
                resource: None,
                created_domain: None,
            }),
        })
    }
}
