//! Browser drafts for relay creation.
//!
//! Layer: edges.
//!
//! - **Owns.** Incomplete relay editor state — its schema and parametrizer references, the parametrization
//!   decision, capacity, and materialized state — and its one-way conversion into the current
//!   relay Model.
//! - **Depends on.** Vocabulary Models and names, and the create dialog's selected references.
//! - **Must not know.** Registry state, session transport, or how references are looked up.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::num::NonZeroUsize;

use error_stack::Report;
use nervix_models::{
    CreateRelay, MaterializedRelayState, ModelKind, NodeRef, ParametrizerName, RelayName,
    RelayParametrization, SchemaName, default_relay_buffer,
};
use thiserror::Error;

use super::SelectedReference;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RelayDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    pub(super) schema: Option<SelectedReference<SchemaName>>,
    pub(super) parametrization: RelayParametrizationDraft,
    pub(super) capacity: String,
    /// No materialized state is a relay's own valid configuration, not a missing choice.
    pub(super) materialized_state: Option<MaterializedRelayState>,
}

impl Default for RelayDraft {
    /// A new draft starts from the relay buffer the language uses when `CAPACITY` is omitted.
    fn default() -> Self {
        Self {
            name: String::new(),
            if_not_exists: false,
            schema: None,
            parametrization: RelayParametrizationDraft::Unselected,
            capacity: default_relay_buffer().to_string(),
            materialized_state: None,
        }
    }
}

/// How a relay's records are parametrized, as far as the operator has decided. Choosing nothing and
/// choosing unparametrized execution are different states, so a relay never becomes unparametrized by
/// omission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RelayParametrizationDraft {
    Unselected,
    Unparametrized,
    /// `PARAMETRIZED BY`, together with the branch its picker selected once there is one.
    ParametrizedBy(Option<SelectedReference<ParametrizerName>>),
}

impl RelayParametrizationDraft {
    pub(super) fn is_unparametrized(&self) -> bool {
        match self {
            Self::Unparametrized => true,
            Self::Unselected | Self::ParametrizedBy(_) => false,
        }
    }

    pub(super) fn is_parametrized(&self) -> bool {
        match self {
            Self::ParametrizedBy(_) => true,
            Self::Unselected | Self::Unparametrized => false,
        }
    }

    /// The branch the picker selected, whether or not it still belongs to the draft's domain.
    pub(super) fn selected_parametrizer(&self) -> Option<&SelectedReference<ParametrizerName>> {
        match self {
            Self::ParametrizedBy(parametrizer) => parametrizer.as_ref(),
            Self::Unselected | Self::Unparametrized => None,
        }
    }
}

impl RelayDraft {
    pub(super) fn select_schema(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::Schema {
            self.schema = Some(SelectedReference::chosen(SchemaName::from(
                &node.identifier,
            )));
        }
    }

    pub(super) fn selects_schema(&self, node: &NodeRef) -> bool {
        match &self.schema {
            Some(schema) => schema.selects(ModelKind::Schema, node),
            None => false,
        }
    }

    pub(super) fn choose_unparametrized(&mut self) {
        self.parametrization = RelayParametrizationDraft::Unparametrized;
    }

    /// Chooses `PARAMETRIZED BY`. Choosing it again keeps the branch already selected.
    pub(super) fn choose_parametrized(&mut self) {
        if let RelayParametrizationDraft::ParametrizedBy(_) = self.parametrization {
            return;
        }
        self.parametrization = RelayParametrizationDraft::ParametrizedBy(None);
    }

    pub(super) fn select_parametrizer(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::Parametrizer {
            let parametrizer = SelectedReference::chosen(ParametrizerName::from(&node.identifier));
            self.parametrization = RelayParametrizationDraft::ParametrizedBy(Some(parametrizer));
        }
    }

    pub(super) fn selects_branch(&self, node: &NodeRef) -> bool {
        match self.parametrization.selected_parametrizer() {
            Some(parametrizer) => parametrizer.selects(ModelKind::Parametrizer, node),
            None => false,
        }
    }

    /// Keeps the selected schema and branch visible after the draft moved to another domain, but
    /// requires selecting each of them again.
    pub(super) fn invalidate_references(&mut self) {
        if let Some(schema) = &mut self.schema {
            schema.invalidate();
        }
        if let RelayParametrizationDraft::ParametrizedBy(Some(parametrizer)) =
            &mut self.parametrization
        {
            parametrizer.invalidate();
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<CreateRelay, RelayDraftError> {
        let name = RelayName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(RelayDraftError::RelayName))?;
        let Some(schema) = &self.schema else {
            return Err(Report::new(RelayDraftError::SchemaRequired));
        };
        let Some(schema) = schema.current_name() else {
            return Err(Report::new(RelayDraftError::SchemaChanged));
        };
        let parametrization = match &self.parametrization {
            RelayParametrizationDraft::Unselected => {
                return Err(Report::new(RelayDraftError::ParametrizationRequired));
            }
            RelayParametrizationDraft::Unparametrized => RelayParametrization::unparametrized(),
            RelayParametrizationDraft::ParametrizedBy(None) => {
                return Err(Report::new(RelayDraftError::ParametrizerRequired));
            }
            RelayParametrizationDraft::ParametrizedBy(Some(parametrizer)) => {
                let Some(parametrizer) = parametrizer.current_name() else {
                    return Err(Report::new(RelayDraftError::ParametrizerChanged));
                };
                RelayParametrization::parametrized_by(parametrizer.clone())
            }
        };
        let buffer = self
            .capacity
            .trim()
            .parse::<NonZeroUsize>()
            .map_err(|cause| Report::new(cause).change_context(RelayDraftError::Capacity))?;
        Ok(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name,
            schema: schema.clone(),
            buffer,
            parametrization,
            materialized_state: self.materialized_state.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum RelayDraftError {
    #[error("Relay name is invalid")]
    RelayName,
    #[error("Choose a schema for the relay")]
    SchemaRequired,
    #[error("The selected schema belongs to a changed context; select it again")]
    SchemaChanged,
    #[error("Choose UNPARAMETRIZED or a parametrizer")]
    ParametrizationRequired,
    #[error("Choose a parametrizer for PARAMETRIZED BY")]
    ParametrizerRequired,
    #[error("The selected parametrizer belongs to a changed context; select it again")]
    ParametrizerChanged,
    #[error("Capacity must be a positive integer")]
    Capacity,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroUsize;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        CreateStatement, MaterializedRelayState, Model, ModelKind, ModelName, NodeRef,
        ParametrizerName, RelayParametrization, RequestedResourceVersion, SchemaName, Statement,
    };
    use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};
    use strum::IntoEnumIterator as _;

    use super::{RelayDraft, RelayDraftError, RelayParametrizationDraft};

    fn node(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(
            kind,
            ModelName::parse(name).assured("the test names are valid"),
        )
    }

    fn draft_error(draft: &RelayDraft) -> RelayDraftError {
        draft
            .build()
            .err()
            .verified("the draft in this assertion has a required value missing or invalid")
            .current_context()
            .clone()
    }

    fn assert_canonical_round_trip(model: Model, if_not_exists: bool) -> String {
        let model: Model<RequestedResourceVersion> = model.into();
        let statement = Statement::Create(CreateStatement::new(Box::new(model), if_not_exists));
        let source = statement
            .to_canonical_plexus()
            .assured("every completed relay has a canonical command");
        let parsed = parse_client_statement(&source)
            .assured("the canonical command must parse back to the same Model");
        assert_eq!(parsed, ClientStatement::Server(statement));
        source
    }

    #[test]
    fn every_parametrization_and_materialized_state_becomes_the_exact_relay_model() {
        let mut draft = RelayDraft {
            name: "orders".to_string(),
            ..RelayDraft::default()
        };
        assert_eq!(draft.capacity, "1");
        draft.select_schema(&node(ModelKind::Schema, "order_record"));
        draft.choose_parametrized();
        draft.select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
        draft.choose_parametrized();
        draft.capacity = " 4 ".to_string();
        for state in MaterializedRelayState::iter() {
            draft.materialized_state = Some(state.clone());
            let relay = draft.build().assured("the parametrized draft is complete");
            assert_eq!(
                relay.parametrization,
                RelayParametrization::parametrized_by(
                    ParametrizerName::parse("by_tenant").assured("valid parametrizer name")
                )
            );
            assert_eq!(relay.buffer.get(), 4);
            assert_eq!(relay.materialized_state, Some(state));
            let source = assert_canonical_round_trip(Model::Relay(relay), true);
            assert_eq!(
                source,
                "CREATE IF NOT EXISTS RELAY orders SCHEMA order_record PARAMETRIZED BY by_tenant \
                 CAPACITY 4 WITH MATERIALIZED STATE LAST BY TIMESTAMP;"
            );
        }

        draft.choose_unparametrized();
        draft.materialized_state = None;
        let relay = draft
            .build()
            .assured("the unparametrized draft is complete");
        assert_eq!(
            relay.buffer,
            NonZeroUsize::new(4).assured("four is nonzero")
        );
        assert_eq!(
            assert_canonical_round_trip(Model::Relay(relay), false),
            "CREATE RELAY orders SCHEMA order_record UNPARAMETRIZED CAPACITY 4;"
        );
    }

    #[test]
    fn unselected_parametrization_and_missing_references_remain_explicit_errors() {
        let mut draft = RelayDraft {
            name: "not a relay".to_string(),
            ..RelayDraft::default()
        };
        assert_eq!(draft_error(&draft), RelayDraftError::RelayName);
        draft.name = "orders".to_string();
        assert_eq!(draft_error(&draft), RelayDraftError::SchemaRequired);
        draft.select_schema(&node(ModelKind::Relay, "order_record"));
        assert_eq!(draft_error(&draft), RelayDraftError::SchemaRequired);
        draft.select_schema(&node(ModelKind::Schema, "order_record"));
        assert_eq!(draft.parametrization, RelayParametrizationDraft::Unselected);
        assert_eq!(
            draft_error(&draft),
            RelayDraftError::ParametrizationRequired
        );
        draft.choose_parametrized();
        assert_eq!(draft_error(&draft), RelayDraftError::ParametrizerRequired);
        draft.select_parametrizer(&node(ModelKind::Schema, "by_tenant"));
        assert_eq!(draft_error(&draft), RelayDraftError::ParametrizerRequired);
        draft.select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
        draft.capacity = "0".to_string();
        assert_eq!(draft_error(&draft), RelayDraftError::Capacity);
        draft.capacity = "many".to_string();
        assert_eq!(draft_error(&draft), RelayDraftError::Capacity);
    }

    #[test]
    fn a_changed_domain_keeps_both_references_visible_until_they_are_selected_again() {
        let schema = node(ModelKind::Schema, "order_record");
        let parametrizer = node(ModelKind::Parametrizer, "by_tenant");
        let mut draft = RelayDraft {
            name: "orders".to_string(),
            ..RelayDraft::default()
        };
        draft.select_schema(&schema);
        draft.select_parametrizer(&parametrizer);
        assert!(draft.selects_schema(&schema));
        assert!(draft.selects_branch(&parametrizer));
        assert!(draft.parametrization.is_parametrized());
        assert!(!draft.parametrization.is_unparametrized());

        draft.invalidate_references();
        assert!(!draft.selects_schema(&schema));
        assert!(!draft.selects_branch(&parametrizer));
        assert_eq!(
            draft
                .schema
                .as_ref()
                .map(|reference| reference.name().as_str()),
            Some("order_record")
        );
        assert_eq!(draft_error(&draft), RelayDraftError::SchemaChanged);
        draft.select_schema(&schema);
        assert_eq!(draft_error(&draft), RelayDraftError::ParametrizerChanged);
        draft.select_parametrizer(&parametrizer);
        assert!(draft.build().is_ok());

        draft.choose_unparametrized();
        assert!(!draft.selects_branch(&parametrizer));
        assert_eq!(draft.parametrization.selected_parametrizer(), None);
        draft.invalidate_references();
        assert_eq!(draft_error(&draft), RelayDraftError::SchemaChanged);
        assert_eq!(
            SchemaName::parse("order_record").assured("valid schema name"),
            *draft
                .schema
                .as_ref()
                .assured("the schema stays selected")
                .name()
        );
    }
}
