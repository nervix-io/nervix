//! The arms a node writes for the errors of its rows.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** An arm's class selector, condition, actions and ending; the list of arms a route or
//!   a node writes; which arm of a list can never run; and the changes an `ALTER` makes to a list
//!   by position.
//! - **Depends on.** The error classes, relay names and the expression vocabulary.
//! - **Must not know.** Which statement or route holds a list, how an arm is validated against a
//!   graph, or how it executes.
//!
//! A route writes a list for the errors of its rows inside the route, and a node writes one for the
//! errors that happen before a row reaches a route; an emitter, which has no routes, writes only
//! its node list. The two levels are independent: an error a route's list does not finish never
//! reaches the node's list. Every list is matched, handled and altered the same way.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{collections::BTreeSet, fmt, num::NonZeroU64};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    Assignment, Expression, FailedErrorClass, FieldScope, MessageErrorClass,
    MessageErrorClassGroup, RejectedErrorClass, RelayName,
};

/// The classes of error an arm covers: every class, the classes of one group, or one class with
/// the classes that refine it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ErrorClassSelector {
    /// `ANY`, the root of the class tree.
    Any,
    /// `REJECTED` or `FAILED`.
    Group(MessageErrorClassGroup),
    /// One class, such as `LIMIT`, and every class beneath it.
    Class(MessageErrorClass),
}

impl ErrorClassSelector {
    /// Every selector, in the order the class tree lists them: the root, then each group before
    /// its classes.
    pub const ALL: [Self; 14] = [
        Self::Any,
        Self::Group(MessageErrorClassGroup::Rejected),
        Self::Class(MessageErrorClass::CODEC),
        Self::Class(MessageErrorClass::VALIDATION),
        Self::Class(MessageErrorClass::EVALUATION),
        Self::Class(MessageErrorClass::LIMIT),
        Self::Class(MessageErrorClass::DESTINATION_LIMIT),
        Self::Class(MessageErrorClass::REFUSED),
        Self::Group(MessageErrorClassGroup::Failed),
        Self::Class(MessageErrorClass::UNAVAILABLE),
        Self::Class(MessageErrorClass::THROTTLED),
        Self::Class(MessageErrorClass::TIMEOUT),
        Self::Class(MessageErrorClass::INTERRUPTED),
        Self::Class(MessageErrorClass::INTERNAL),
    ];

    /// The words a statement writes between `ON` and `ERROR` for this selector.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Any => "ANY",
            Self::Group(MessageErrorClassGroup::Rejected) => "REJECTED",
            Self::Group(MessageErrorClassGroup::Failed) => "FAILED",
            Self::Class(MessageErrorClass::Rejected(class)) => match class {
                RejectedErrorClass::Codec => "CODEC",
                RejectedErrorClass::Validation => "VALIDATION",
                RejectedErrorClass::Evaluation => "EVALUATION",
                RejectedErrorClass::Limit => "LIMIT",
                RejectedErrorClass::DestinationLimit => "DESTINATION LIMIT",
                RejectedErrorClass::Refused => "REFUSED",
            },
            Self::Class(MessageErrorClass::Failed(class)) => match class {
                FailedErrorClass::Unavailable => "UNAVAILABLE",
                FailedErrorClass::Throttled => "THROTTLED",
                FailedErrorClass::Timeout => "TIMEOUT",
                FailedErrorClass::Interrupted => "INTERRUPTED",
                FailedErrorClass::Internal => "INTERNAL",
            },
        }
    }

    /// Whether an error of `class` is one this selector covers.
    pub fn covers(self, class: MessageErrorClass) -> bool {
        match self {
            Self::Any => true,
            Self::Group(group) => class.group() == group,
            Self::Class(selected) => class.is_within(selected),
        }
    }

    /// Whether this selector covers every class `other` covers, as it covers itself.
    pub fn covers_selector(self, other: Self) -> bool {
        match other {
            Self::Any => self == Self::Any,
            Self::Group(group) => self == Self::Any || self == Self::Group(group),
            Self::Class(class) => self.covers(class),
        }
    }
}

impl fmt::Display for ErrorClassSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.keyword())
    }
}

/// `ON <class> ERROR [WHERE <condition>] <action> … [RETHROW]`: how a node handles the error of
/// one of its rows.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ErrorArm {
    /// The classes of error the arm covers, which a statement always writes.
    pub class: ErrorClassSelector,
    /// `WHERE`: the condition an error the arm covers must also meet.
    pub where_clause: Option<Expression>,
    pub body: ErrorArmBody,
}

impl ErrorArm {
    /// What the arm does, in the order it does it.
    pub fn actions(&self) -> impl Iterator<Item = &ErrorArmAction> {
        self.body.actions()
    }

    /// Visits every field the arm's condition and the records it sends read, in written order.
    pub fn visit_fields(&self, visitor: &mut impl FnMut(&crate::FieldReference)) {
        if let Some(condition) = &self.where_clause {
            condition.visit_fields(visitor);
        }
        for action in self.actions() {
            match action {
                ErrorArmAction::SendTo { assignments, .. } => {
                    for assignment in assignments {
                        assignment.value.visit_fields(visitor);
                    }
                }
                ErrorArmAction::Log | ErrorArmAction::Drop => {}
            }
        }
    }

    /// Whether the arm's condition or a record it sends reads a field of `scope`.
    pub fn reads_scope(&self, scope: &FieldScope) -> bool {
        let mut reads = false;
        self.visit_fields(&mut |field| reads |= field.scope == *scope);
        reads
    }

    /// Whether handling an error can read the row it names: the arm sends a record constructed from
    /// the row, or its condition reads more than the error itself.
    fn reads_row(&self) -> bool {
        let mut reads = false;
        if let Some(condition) = &self.where_clause {
            condition.visit_fields(&mut |field| reads |= field.scope != FieldScope::Error);
        }
        for action in self.actions() {
            match action {
                ErrorArmAction::SendTo { .. } => reads = true,
                ErrorArmAction::Log | ErrorArmAction::Drop => {}
            }
        }
        reads
    }

    /// Whether no error `other` covers can reach it below this arm: this arm has no condition and
    /// covers every class `other` covers.
    fn hides(&self, other: &Self) -> bool {
        self.where_clause.is_none() && self.class.covers_selector(other.class)
    }
}

/// What an arm does with the row whose error it handles, and what becomes of the row.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ErrorArmBody {
    /// The arm ends normally: every action runs, and the row counts as handled.
    Handle(ErrorArmActions),
    /// The arm ends with `RETHROW`: every action it writes runs, and the row counts as failed.
    Rethrow(Vec<ErrorArmAction>),
}

impl ErrorArmBody {
    /// The body that runs `actions` and then rethrows, or ends normally. An arm that does nothing
    /// and does not rethrow has no body.
    pub fn new(actions: Vec<ErrorArmAction>, rethrow: bool) -> Option<Self> {
        if rethrow {
            return Some(Self::Rethrow(actions));
        }
        ErrorArmActions::new(actions).map(Self::Handle)
    }

    /// What the arm does, in the order it does it.
    pub fn actions(&self) -> impl Iterator<Item = &ErrorArmAction> {
        let (first, rest) = match self {
            Self::Handle(ErrorArmActions { first, rest }) => (Some(first), rest.as_slice()),
            Self::Rethrow(actions) => (None, actions.as_slice()),
        };
        first.into_iter().chain(rest)
    }

    /// Whether the row counts as failed after the arm ran.
    pub const fn rethrows(&self) -> bool {
        match self {
            Self::Handle(_) => false,
            Self::Rethrow(_) => true,
        }
    }
}

/// The actions of an arm that ends normally, which does at least one thing.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ErrorArmActions {
    first: ErrorArmAction,
    rest: Vec<ErrorArmAction>,
}

impl ErrorArmActions {
    /// `actions` in the order they run, or `None` when there are none.
    pub fn new(actions: Vec<ErrorArmAction>) -> Option<Self> {
        let mut actions = actions.into_iter();
        let first = actions.next()?;
        Some(Self {
            first,
            rest: actions.collect(),
        })
    }
}

impl From<ErrorArmAction> for ErrorArmActions {
    fn from(action: ErrorArmAction) -> Self {
        Self {
            first: action,
            rest: Vec::new(),
        }
    }
}

/// One thing an arm does with the row whose error it handles.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ErrorArmAction {
    /// `SEND TO <relay> SET …`: sends the error record the assignments construct to the relay.
    SendTo {
        relay: RelayName,
        assignments: Vec<Assignment>,
    },
    /// `LOG`: reports the error as a runtime event and a warning.
    Log,
    /// `DROP`: does nothing, which says that losing the row is meant.
    Drop,
}

/// Where an arm stands in its list, counted from one in the order the list writes its arms.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct ErrorArmPosition(NonZeroU64);

impl ErrorArmPosition {
    pub const fn new(position: NonZeroU64) -> Self {
        Self(position)
    }

    /// The position of the arm `index` places after the first.
    pub fn of_index(index: usize) -> Self {
        let before = u64::try_from(index).assured("supported targets address at most 64 bits");
        let position = before.checked_add(1).assured(
            "an index into a list is below the list's length, which is a count of its own",
        );
        Self(NonZeroU64::new(position).assured("one more than an unsigned count is at least one"))
    }

    pub const fn get(self) -> NonZeroU64 {
        self.0
    }

    /// The index of the arm this position counts to, or `None` when it counts past every arm a
    /// list can hold.
    fn index(self) -> Option<usize> {
        let before = self
            .0
            .get()
            .checked_sub(1)
            .assured("a position counts from one, so it is at least one");
        usize::try_from(before).ok()
    }
}

impl fmt::Display for ErrorArmPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The arms a route or a node writes, in the order an error is offered to them. A list without arms
/// is valid: no error is handled.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct ErrorArms(Vec<ErrorArm>);

impl ErrorArms {
    /// The list of a route that writes no arm.
    pub const NONE: Self = Self(Vec::new());

    pub const fn new(arms: Vec<ErrorArm>) -> Self {
        Self(arms)
    }

    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub const fn len(&self) -> usize {
        self.0.len()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, ErrorArm> {
        self.0.iter()
    }

    /// The arms with the position of each, as `DESCRIBE` shows them and an `ALTER` names them.
    pub fn numbered(&self) -> impl Iterator<Item = (ErrorArmPosition, &ErrorArm)> {
        self.0
            .iter()
            .enumerate()
            .map(|(index, arm)| (ErrorArmPosition::of_index(index), arm))
    }

    /// The relay of every `SEND TO` this list writes, in written order: a relay that several of
    /// them name comes once for each.
    pub fn sends(&self) -> Vec<&RelayName> {
        let mut relays = Vec::new();
        for arm in &self.0 {
            let ErrorArm {
                class: _,
                where_clause: _,
                body,
            } = arm;
            for action in body.actions() {
                match action {
                    ErrorArmAction::SendTo {
                        relay,
                        assignments: _,
                    } => relays.push(relay),
                    ErrorArmAction::Log | ErrorArmAction::Drop => {}
                }
            }
        }
        relays
    }

    /// Every relay an arm of this list sends to, once each.
    pub fn send_relays(&self) -> BTreeSet<&RelayName> {
        self.sends().into_iter().collect()
    }

    /// Whether handling an error with these arms can read the row it names, so whoever lets go of
    /// its rows before they can fail keeps what the arms read. Arms that read nothing but `error`
    /// need no row.
    pub fn read_rows(&self) -> bool {
        self.0.iter().any(ErrorArm::reads_row)
    }

    /// Whether an arm of this list reads a field of `scope`.
    pub fn reads_scope(&self, scope: &FieldScope) -> bool {
        self.0.iter().any(|arm| arm.reads_scope(scope))
    }

    /// Whether an arm of this list reads the field `field` of the `error` scope, such as its
    /// `payload`.
    pub fn reads_error_field(&self, field: &str) -> bool {
        let mut reads = false;
        for arm in &self.0 {
            arm.visit_fields(&mut |reference| {
                reads |= reference.scope == FieldScope::Error && reference.field.as_str() == field;
            });
        }
        reads
    }

    /// The fields of `scope` the arms of this list read, once each.
    pub fn fields_read(&self, scope: &FieldScope) -> BTreeSet<crate::FieldName> {
        let mut fields = BTreeSet::new();
        for arm in &self.0 {
            arm.visit_fields(&mut |reference| {
                if reference.scope == *scope {
                    fields.insert(reference.field.clone());
                }
            });
        }
        fields
    }

    /// The first arm that can never run, because an arm above it has no condition and covers every
    /// class it covers.
    ///
    /// The arms are an ordered sequence one statement writes, and each is compared with those
    /// above it in that sequence and with nothing larger.
    pub fn unreachable_arm(&self) -> Option<UnreachableErrorArm> {
        for (index, arm) in self.0.iter().enumerate() {
            for (above, candidate) in self.0.iter().enumerate().take(index) {
                if candidate.hides(arm) {
                    return Some(UnreachableErrorArm {
                        position: ErrorArmPosition::of_index(index),
                        class: arm.class,
                        covered_by: ErrorArmPosition::of_index(above),
                        covering_class: candidate.class,
                    });
                }
            }
        }
        None
    }

    /// Applies `alteration` to this list, or leaves the list as it was and says why the alteration
    /// does not apply.
    pub fn apply_alteration(
        &mut self,
        alteration: &ErrorArmsAlteration,
    ) -> error_stack::Result<(), ErrorArmsAlterationError> {
        match alteration {
            ErrorArmsAlteration::Add { arm, position } => {
                let index = match position {
                    None => self.0.len(),
                    Some(position) => self.insertion_index(*position)?,
                };
                self.0.insert(index, arm.clone());
            }
            ErrorArmsAlteration::Drop { position } => {
                let index = self.arm_index(*position)?;
                self.0.remove(index);
            }
            ErrorArmsAlteration::Replace { position, arm } => {
                let index = self.arm_index(*position)?;
                self.0[index] = arm.clone();
            }
            ErrorArmsAlteration::Set { first, rest } => {
                let mut arms = vec![first.clone()];
                arms.extend(rest.iter().cloned());
                self.0 = arms;
            }
            ErrorArmsAlteration::DropAll => {
                if self.0.is_empty() {
                    return Err(Report::new(ErrorArmsAlterationError::NoArmWritten));
                }
                self.0.clear();
            }
        }
        Ok(())
    }

    /// The index of the arm `position` counts to.
    fn arm_index(
        &self,
        position: ErrorArmPosition,
    ) -> error_stack::Result<usize, ErrorArmsAlterationError> {
        match position.index() {
            Some(index) if index < self.0.len() => Ok(index),
            Some(_) | None => Err(Report::new(ErrorArmsAlterationError::ArmNotWritten {
                position,
                written: self.0.len(),
            })),
        }
    }

    /// The index an arm added at `position` takes: that of the arm standing there, which moves
    /// down, or the one past the last arm.
    fn insertion_index(
        &self,
        position: ErrorArmPosition,
    ) -> error_stack::Result<usize, ErrorArmsAlterationError> {
        match position.index() {
            Some(index) if index <= self.0.len() => Ok(index),
            Some(_) | None => Err(Report::new(ErrorArmsAlterationError::AddOutsideList {
                position,
                written: self.0.len(),
            })),
        }
    }
}

impl<'a> IntoIterator for &'a ErrorArms {
    type Item = &'a ErrorArm;
    type IntoIter = std::slice::Iter<'a, ErrorArm>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl FromIterator<ErrorArm> for ErrorArms {
    fn from_iter<T: IntoIterator<Item = ErrorArm>>(arms: T) -> Self {
        Self(arms.into_iter().collect())
    }
}

/// An arm that can never run, and the arm above it that handles every error it covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error(
    "error arm {position} (ON {class} ERROR) can never run, because error arm {covered_by} (ON \
     {covering_class} ERROR) above it covers every error it covers and has no WHERE"
)]
pub struct UnreachableErrorArm {
    pub position: ErrorArmPosition,
    pub class: ErrorClassSelector,
    pub covered_by: ErrorArmPosition,
    pub covering_class: ErrorClassSelector,
}

/// One change an `ALTER` makes to a list of arms where it stands.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ErrorArmsAlteration {
    /// `ADD <arm> [AT <n>]`: the arm takes the position, and the arms from there on move down.
    /// Without a position it is the last.
    Add {
        arm: ErrorArm,
        position: Option<ErrorArmPosition>,
    },
    /// `DROP ON ERROR <n>`: the list no longer holds the arm at the position.
    Drop { position: ErrorArmPosition },
    /// `REPLACE ON ERROR <n> <arm>`: the arm stands where the one at the position stood.
    Replace {
        position: ErrorArmPosition,
        arm: ErrorArm,
    },
    /// `SET <arm> …`: the list is exactly these arms, at least one.
    Set {
        first: ErrorArm,
        rest: Vec<ErrorArm>,
    },
    /// `DROP ON ERROR`: the list holds no arm.
    DropAll,
}

/// Why a list of arms does not take an alteration.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ErrorArmsAlterationError {
    #[error("{written} error arms are written, so there is no error arm {position}")]
    ArmNotWritten {
        position: ErrorArmPosition,
        written: usize,
    },
    #[error(
        "{written} error arms are written, so an error arm cannot be added at position {position}"
    )]
    AddOutsideList {
        position: ErrorArmPosition,
        written: usize,
    },
    #[error("no error arm is written, so there is none to drop")]
    NoArmWritten,
}

#[cfg(test)]
#[path = "error_arm_tests.rs"]
mod tests;
