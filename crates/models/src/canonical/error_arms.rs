//! Canonical Plexus of error arms and of the changes an `ALTER` makes to a list of them.
//!
//! Layer: vocabulary.
//! - **Owns.** The text of an arm, of a list in the order it is written, and of one change to a
//!   list by position.
//! - **Depends on.** The error arm Models and the canonical text of expressions and assignments.
//! - **Must not know.** Parser recovery, registry state or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use super::{CanonicalPlexusError, Clause, assignments_to_plexus, expression_to_plexus};
use crate::{ErrorArm, ErrorArmAction, ErrorArms, ErrorArmsAlteration};

impl ErrorArm {
    /// The complete arm, as canonical Plexus, inspection and an `ALTER` write it.
    pub fn to_canonical_plexus(&self) -> error_stack::Result<String, CanonicalPlexusError> {
        let mut text = format!("ON {} ERROR", self.class);
        if let Some(condition) = &self.where_clause {
            text.push_str(" WHERE ");
            text.push_str(&expression_to_plexus(condition)?);
        }
        for action in self.actions() {
            text.push(' ');
            text.push_str(&action.to_canonical_plexus()?);
        }
        if self.body.rethrows() {
            text.push_str(" RETHROW");
        }
        Ok(text)
    }
}

impl ErrorArmAction {
    fn to_canonical_plexus(&self) -> error_stack::Result<String, CanonicalPlexusError> {
        match self {
            Self::SendTo { relay, assignments } => Ok(format!(
                "SEND TO {} SET {}",
                relay.as_str(),
                assignments_to_plexus(assignments)?
            )),
            Self::Log => Ok("LOG".to_string()),
            Self::Drop => Ok("DROP".to_string()),
        }
    }
}

impl ErrorArms {
    /// The text of every arm, in the order an error is offered to them.
    fn arm_texts(&self) -> error_stack::Result<Vec<String>, CanonicalPlexusError> {
        let mut texts = Vec::with_capacity(self.len());
        for arm in self {
            texts.push(arm.to_canonical_plexus()?);
        }
        Ok(texts)
    }

    /// One clause per arm, which a route writes after its flush and a node before its first route
    /// (an emitter, after its flush).
    pub(super) fn clauses(&self) -> error_stack::Result<Vec<Clause>, CanonicalPlexusError> {
        let texts = self.arm_texts()?;
        Ok(texts.into_iter().map(Clause::line).collect())
    }

    /// The whole list on one line, after the space that separates it from what it follows, or
    /// nothing for a list without arms.
    pub(super) fn inline_suffix(&self) -> error_stack::Result<String, CanonicalPlexusError> {
        let mut suffix = String::new();
        for text in self.arm_texts()? {
            suffix.push(' ');
            suffix.push_str(&text);
        }
        Ok(suffix)
    }
}

impl ErrorArmsAlteration {
    /// The change as an `ALTER ROUTE TO` of a route, or an `ALTER` of a node, writes it.
    pub fn to_canonical_plexus(&self) -> error_stack::Result<String, CanonicalPlexusError> {
        match self {
            Self::Add { arm, position } => {
                let arm = arm.to_canonical_plexus()?;
                Ok(match position {
                    Some(position) => format!("ADD {arm} AT {position}"),
                    None => format!("ADD {arm}"),
                })
            }
            Self::Drop { position } => Ok(format!("DROP ON ERROR {position}")),
            Self::Replace { position, arm } => Ok(format!(
                "REPLACE ON ERROR {position} {}",
                arm.to_canonical_plexus()?
            )),
            Self::Set { first, rest } => {
                let mut text = format!("SET {}", first.to_canonical_plexus()?);
                for arm in rest {
                    text.push(' ');
                    text.push_str(&arm.to_canonical_plexus()?);
                }
                Ok(text)
            }
            Self::DropAll => Ok("DROP ON ERROR".to_string()),
        }
    }
}
