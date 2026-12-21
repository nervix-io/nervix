//! Browser draft for `CREATE RESOURCE`: its name in the selected domain.
//!
//! Layer: edges.
//!
//! - **Owns.** The resource fields as edited and the submission scoped to the selected domain.
//! - **Depends on.** Resource Models, canonical Plexus and the create dialog's submission types.
//! - **Must not know.** Resource uploads, versions or their installation on nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{CreateResource, CreateStatement, DomainName, ResourceName, Statement};

use super::{CommandDispatch, CreateDispatch, CreateDraftError, CreateKind, CreateSubmission};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ResourceDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
}

impl ResourceDraft {
    pub(super) fn submission(
        &self,
        captured_domain: Option<DomainName>,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let scope =
            captured_domain.ok_or_else(|| Report::new(CreateDraftError::ResourceDomainRequired))?;
        let name = ResourceName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(CreateDraftError::ResourceName))?;
        let statement = Statement::CreateResource(CreateStatement::new(
            CreateResource {
                labels,
                identifier: name.clone(),
            },
            self.if_not_exists,
        ));
        let query = statement
            .to_canonical_plexus()
            .change_context(CreateDraftError::CanonicalPlexus)?;
        Ok(CreateSubmission {
            kind: CreateKind::Resource,
            presentation: query.clone(),
            dispatch: CreateDispatch::Command(CommandDispatch {
                query,
                domain: Some(scope),
                resource: Some(name.to_string()),
                created_domain: None,
            }),
        })
    }
}
