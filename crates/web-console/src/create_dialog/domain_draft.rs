//! Browser draft for `CREATE DOMAIN`: its name, pace and the paced clock's period and skew.
//!
//! Layer: edges.
//!
//! - **Owns.** The typed domain fields as edited and the submission they build.
//! - **Depends on.** Domain Models, canonical Plexus and the create dialog's submission types.
//! - **Must not know.** How the cluster commits or schedules a domain.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_client_wire::DomainPaceChoice;
use nervix_models::{
    CreateDomain, CreateStatement, DomainClockPeriod, DomainClockSkew, DomainConfig, DomainName,
    DomainPace, Statement,
};

use super::{CommandDispatch, CreateDispatch, CreateDraftError, CreateKind, CreateSubmission};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DomainDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    pub(super) pace: DomainPaceChoice,
    pub(super) period: String,
    pub(super) skew: String,
}

impl Default for DomainDraft {
    fn default() -> Self {
        Self {
            name: String::new(),
            if_not_exists: false,
            pace: DomainPaceChoice::Unpaced,
            period: "1s".to_string(),
            skew: "0s".to_string(),
        }
    }
}

impl DomainDraft {
    pub(super) fn submission(
        &self,
        labels: nervix_models::EntityLabels,
    ) -> error_stack::Result<CreateSubmission, CreateDraftError> {
        let name = DomainName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(CreateDraftError::DomainName))?;
        let pace = match self.pace {
            DomainPaceChoice::Unpaced => DomainPace::Unpaced,
            DomainPaceChoice::Paced => DomainPace::Paced {
                period: self
                    .period
                    .trim()
                    .parse::<DomainClockPeriod>()
                    .map_err(|_| Report::new(CreateDraftError::Period))?,
                skew: self
                    .skew
                    .trim()
                    .parse::<DomainClockSkew>()
                    .map_err(|_| Report::new(CreateDraftError::Skew))?,
            },
        };
        let statement = Statement::CreateDomain(CreateStatement::new(
            CreateDomain {
                labels,
                id: name.clone(),
                config: DomainConfig { pace },
            },
            self.if_not_exists,
        ));
        let query = statement
            .to_canonical_plexus()
            .change_context(CreateDraftError::CanonicalPlexus)?;
        Ok(CreateSubmission {
            kind: CreateKind::Domain,
            presentation: query.clone(),
            dispatch: CreateDispatch::Command(CommandDispatch {
                query,
                domain: None,
                resource: None,
                created_domain: Some(name),
            }),
        })
    }
}
