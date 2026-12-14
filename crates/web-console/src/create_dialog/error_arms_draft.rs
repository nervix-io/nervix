//! Browser drafts of the error arms a route or an emitter writes.
//!
//! Layer: edges.
//!
//! - **Owns.** The order of the arms, the class, `WHERE` and `RETHROW` of each, the order of its
//!   actions, the relay and assignments of each `SEND TO`, and conversion to the current Models.
//! - **Depends on.** Error arm Models, expression parsing and selected browser references.
//! - **Must not know.** Error execution, relay delivery or registry state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{
    ErrorArm, ErrorArmAction, ErrorArmBody, ErrorArms, ErrorClassSelector, FieldName, ModelKind,
    NodeRef, RelayName,
};
use nervix_plexus::parse_expression;

use super::{
    SelectedReference,
    ingestor_route_draft::{AssignmentDraft, IngestRouteDraftError},
};

/// The record one `SEND TO` constructs, and the relay that takes it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ErrorRecordDraft {
    pub(super) relay: Option<SelectedReference<RelayName>>,
    pub(super) assignments: Vec<AssignmentDraft>,
}

impl ErrorRecordDraft {
    fn select_relay(&mut self, node: &NodeRef) {
        if node.kind != ModelKind::Relay {
            return;
        }
        let selected = RelayName::from(&node.identifier);
        if self.current_relay() != Some(&selected) {
            for assignment in &mut self.assignments {
                assignment.invalidate();
            }
        }
        self.relay = Some(SelectedReference::chosen(selected));
    }

    fn current_relay(&self) -> Option<&RelayName> {
        self.relay
            .as_ref()
            .and_then(SelectedReference::current_name)
    }

    fn invalidate(&mut self) {
        if let Some(relay) = &mut self.relay {
            relay.invalidate();
        }
        for assignment in &mut self.assignments {
            assignment.invalidate();
        }
    }

    fn build(&self) -> error_stack::Result<ErrorArmAction, IngestRouteDraftError> {
        let relay = match &self.relay {
            Some(relay) => relay
                .current_name()
                .ok_or_else(|| Report::new(IngestRouteDraftError::ErrorRelayChanged))?,
            None => return Err(Report::new(IngestRouteDraftError::ErrorRelay)),
        };
        // `SEND TO` constructs its error record with `SET` alone, so it needs one.
        if self.assignments.is_empty() {
            return Err(Report::new(IngestRouteDraftError::ErrorAssignments));
        }
        let mut assignments = Vec::with_capacity(self.assignments.len());
        for assignment in &self.assignments {
            assignments.push(assignment.build()?);
        }
        Ok(ErrorArmAction::SendTo {
            relay: relay.clone(),
            assignments,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ErrorActionDraft {
    SendTo(ErrorRecordDraft),
    Log,
    Drop,
}

impl ErrorActionDraft {
    /// The action as its arm's list shows it.
    pub(super) fn label(&self) -> String {
        match self {
            Self::SendTo(record) => match &record.relay {
                Some(relay) => format!("SEND TO {}", relay.name()),
                None => "SEND TO".to_string(),
            },
            Self::Log => "LOG".to_string(),
            Self::Drop => "DROP".to_string(),
        }
    }
}

/// One arm. A class is always chosen, because a written arm never handles errors by default.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ErrorArmDraft {
    pub(super) class: Option<ErrorClassSelector>,
    pub(super) where_clause: String,
    pub(super) actions: Vec<ErrorActionDraft>,
    pub(super) active_action: usize,
    pub(super) rethrow: bool,
}

impl ErrorArmDraft {
    pub(super) fn add_action(&mut self, action: ErrorActionDraft) {
        self.active_action = self.actions.len();
        self.actions.push(action);
    }

    pub(super) fn active_action(&self) -> Option<&ErrorActionDraft> {
        self.actions.get(self.active_action)
    }

    pub(super) fn move_action(&mut self, up: bool) {
        self.active_action = moved(&mut self.actions, self.active_action, up);
    }

    pub(super) fn remove_action(&mut self) {
        self.active_action = removed(&mut self.actions, self.active_action);
    }

    fn build(&self) -> error_stack::Result<ErrorArm, IngestRouteDraftError> {
        let class = self
            .class
            .ok_or_else(|| Report::new(IngestRouteDraftError::ErrorArmClass))?;
        let where_clause = if self.where_clause.trim().is_empty() {
            None
        } else {
            Some(
                parse_expression(self.where_clause.trim())
                    .change_context(IngestRouteDraftError::ErrorArmWhere)?,
            )
        };
        let mut actions = Vec::with_capacity(self.actions.len());
        for action in &self.actions {
            actions.push(match action {
                ErrorActionDraft::SendTo(record) => record.build()?,
                ErrorActionDraft::Log => ErrorArmAction::Log,
                ErrorActionDraft::Drop => ErrorArmAction::Drop,
            });
        }
        let body = ErrorArmBody::new(actions, self.rethrow)
            .ok_or_else(|| Report::new(IngestRouteDraftError::ErrorArmActions))?;
        Ok(ErrorArm {
            class,
            where_clause,
            body,
        })
    }
}

/// The arms of one list in the order an error is offered to them, and the one being edited.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ErrorArmsDraft {
    pub(super) arms: Vec<ErrorArmDraft>,
    pub(super) active_arm: usize,
}

impl ErrorArmsDraft {
    pub(super) fn add_arm(&mut self) {
        self.active_arm = self.arms.len();
        self.arms.push(ErrorArmDraft::default());
    }

    pub(super) fn move_arm(&mut self, up: bool) {
        self.active_arm = moved(&mut self.arms, self.active_arm, up);
    }

    pub(super) fn remove_arm(&mut self) {
        self.active_arm = removed(&mut self.arms, self.active_arm);
    }

    pub(super) fn active_arm(&self) -> Option<&ErrorArmDraft> {
        self.arms.get(self.active_arm)
    }

    pub(super) fn active_arm_mut(&mut self) -> Option<&mut ErrorArmDraft> {
        self.arms.get_mut(self.active_arm)
    }

    /// The record the action being edited constructs, if that action is a `SEND TO`.
    pub(super) fn active_record(&self) -> Option<&ErrorRecordDraft> {
        match self.active_arm()?.active_action()? {
            ErrorActionDraft::SendTo(record) => Some(record),
            ErrorActionDraft::Log | ErrorActionDraft::Drop => None,
        }
    }

    pub(super) fn active_record_mut(&mut self) -> Option<&mut ErrorRecordDraft> {
        let arm = self.active_arm_mut()?;
        match arm.actions.get_mut(arm.active_action)? {
            ErrorActionDraft::SendTo(record) => Some(record),
            ErrorActionDraft::Log | ErrorActionDraft::Drop => None,
        }
    }

    pub(super) fn select_relay(&mut self, node: &NodeRef) {
        if let Some(record) = self.active_record_mut() {
            record.select_relay(node);
        }
    }

    pub(super) fn current_relay(&self) -> Option<&RelayName> {
        self.active_record()?.current_relay()
    }

    pub(super) fn add_assignment(&mut self, field: FieldName) {
        if let Some(record) = self.active_record_mut() {
            record.assignments.push(AssignmentDraft::selected(field));
        }
    }

    pub(super) fn invalidate(&mut self) {
        for arm in &mut self.arms {
            for action in &mut arm.actions {
                match action {
                    ErrorActionDraft::SendTo(record) => record.invalidate(),
                    ErrorActionDraft::Log | ErrorActionDraft::Drop => {}
                }
            }
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<ErrorArms, IngestRouteDraftError> {
        let mut arms = Vec::with_capacity(self.arms.len());
        for arm in &self.arms {
            arms.push(arm.build()?);
        }
        Ok(ErrorArms::new(arms))
    }
}

/// Which list of a node with routes the form edits: the node's own, whose arms handle the
/// failures before its routes, or that of the route being edited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum ErrorArmsList {
    /// The node's own list.
    Node,
    /// The list of the route being edited.
    #[default]
    Route,
}

#[cfg(test)]
impl ErrorArmsDraft {
    /// Adds an arm for every error and starts the record its `SEND TO` constructs.
    pub(super) fn start_send(&mut self) {
        self.add_arm();
        if let Some(arm) = self.active_arm_mut() {
            arm.class = Some(ErrorClassSelector::Any);
            arm.add_action(ErrorActionDraft::SendTo(ErrorRecordDraft::default()));
        }
    }
}

/// Moves the row at `index` one place up or down, and returns where it stands.
fn moved<T>(rows: &mut [T], index: usize, up: bool) -> usize {
    let other = if up {
        index.checked_sub(1)
    } else {
        index.checked_add(1)
    };
    match other {
        Some(other) if index < rows.len() && other < rows.len() => {
            rows.swap(index, other);
            other
        }
        _ => index,
    }
}

/// Removes the row at `index`, and returns the row that stays active: the one after it, or the
/// last.
fn removed<T>(rows: &mut Vec<T>, index: usize) -> usize {
    if index < rows.len() {
        rows.remove(index);
    }
    match rows.len().checked_sub(1) {
        Some(last) => index.min(last),
        None => 0,
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{MessageErrorClass, MessageErrorClassGroup, ModelName};

    use super::*;

    fn node(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(
            kind,
            ModelName::parse(name).assured("test model name is valid"),
        )
    }

    fn refusal(draft: &ErrorArmsDraft) -> IngestRouteDraftError {
        draft
            .build()
            .err()
            .assured("the arm is incomplete")
            .current_context()
            .clone()
    }

    fn active(draft: &mut ErrorArmsDraft) -> &mut ErrorArmDraft {
        draft.active_arm_mut().assured("an arm is being edited")
    }

    #[test]
    fn no_arm_is_a_complete_list() {
        assert!(
            ErrorArmsDraft::default()
                .build()
                .assured("a route needs no arm")
                .is_empty()
        );
    }

    #[test]
    fn an_arm_needs_its_class_and_something_to_do() {
        let mut draft = ErrorArmsDraft::default();
        draft.add_arm();
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorArmClass);
        active(&mut draft).class = Some(ErrorClassSelector::Any);
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorArmActions);
        active(&mut draft).where_clause = "error.node =".into();
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorArmWhere);
        active(&mut draft).where_clause = " error.node = 'a' ".into();
        active(&mut draft).rethrow = true;
        let arms = draft.build().assured("RETHROW alone is an arm");
        assert_eq!(arms.len(), 1);
        let arm = arms.iter().next().assured("the one arm is built");
        assert!(arm.where_clause.is_some());
        assert!(arm.body.rethrows());
        assert_eq!(arm.actions().count(), 0);
    }

    #[test]
    fn a_send_needs_its_relay_and_an_assignment_to_construct_its_record() {
        let mut draft = ErrorArmsDraft::default();
        draft.add_arm();
        active(&mut draft).class = Some(ErrorClassSelector::Class(
            MessageErrorClass::DESTINATION_LIMIT,
        ));
        assert!(draft.active_record().is_none());
        active(&mut draft).add_action(ErrorActionDraft::SendTo(ErrorRecordDraft::default()));
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorRelay);
        draft.select_relay(&node(ModelKind::Schema, "errors"));
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorRelay);
        draft.select_relay(&node(ModelKind::Relay, "errors"));
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorAssignments);
        draft.add_assignment(FieldName::parse("reason").assured("valid field"));
        draft
            .active_record_mut()
            .assured("the SEND TO is being edited")
            .assignments[0]
            .expression = "error.message".into();
        let arms = draft.build().assured("the record is constructed");
        let arm = arms.iter().next().assured("the one arm is built");
        let actions = arm.actions().collect::<Vec<_>>();
        assert!(matches!(
            actions.as_slice(),
            [ErrorArmAction::SendTo { relay, assignments }]
                if relay.as_str() == "errors" && assignments.len() == 1
        ));

        // Another relay has other fields, so the assignments are chosen again.
        draft.select_relay(&node(ModelKind::Relay, "audit"));
        assert_eq!(draft.current_relay().map(RelayName::as_str), Some("audit"));
        assert_eq!(refusal(&draft), IngestRouteDraftError::FieldChanged);
        draft.invalidate();
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorRelayChanged);
    }

    #[test]
    fn arms_and_actions_keep_the_order_they_are_moved_to() {
        let mut draft = ErrorArmsDraft::default();
        for class in [
            ErrorClassSelector::Any,
            ErrorClassSelector::Group(MessageErrorClassGroup::Rejected),
        ] {
            draft.add_arm();
            let arm = active(&mut draft);
            arm.class = Some(class);
            arm.add_action(ErrorActionDraft::Log);
            arm.add_action(ErrorActionDraft::Drop);
            arm.move_action(true);
            assert_eq!(arm.active_action, 0);
            arm.move_action(true);
            assert_eq!(arm.active_action, 0);
            assert_eq!(arm.actions, [ErrorActionDraft::Drop, ErrorActionDraft::Log]);
        }
        draft.move_arm(true);
        assert_eq!(draft.active_arm, 0);
        let classes = |draft: &ErrorArmsDraft| {
            draft
                .build()
                .assured("every arm is complete")
                .iter()
                .map(|arm| arm.class)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            classes(&draft),
            [
                ErrorClassSelector::Group(MessageErrorClassGroup::Rejected),
                ErrorClassSelector::Any
            ]
        );
        draft.move_arm(false);
        draft.move_arm(false);
        assert_eq!(draft.active_arm, 1);
        draft.remove_arm();
        assert_eq!(draft.active_arm, 0);
        assert_eq!(classes(&draft), [ErrorClassSelector::Any]);
        active(&mut draft).remove_action();
        assert_eq!(active(&mut draft).actions, [ErrorActionDraft::Log]);
        active(&mut draft).remove_action();
        assert_eq!(refusal(&draft), IngestRouteDraftError::ErrorArmActions);
        draft.remove_arm();
        assert!(draft.active_arm().is_none());
        assert!(draft.active_record().is_none());
    }
}
