//! Browser drafts of the `ON RESPONSE` arms an HTTP request ingestor or emitter writes.
//!
//! Layer: edges.
//!
//! - **Owns.** The order of the arms, the statuses text and outcome of each as a form edits them,
//!   the outcome of the final `ANY` arm, and their conversion to the current Model.
//! - **Depends on.** The vocabulary's response arm Models, their status pattern parser and their
//!   validation.
//! - **Must not know.** How the HTTP connector sends a request or classifies its answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::{Context, Report};
use meticulous::OptionExt as _;
use nervix_models::{
    HttpResponseArm, HttpResponseOutcome, HttpResponseRules, HttpResponseRulesError,
    HttpStatusPattern,
};
use thiserror::Error;

/// One `ON RESPONSE <statuses> <outcome>` arm as a form edits it: its statuses as the author types
/// them, separated by commas, and the outcome once chosen.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(in crate::create_dialog) struct ResponseArmDraft {
    pub(in crate::create_dialog) statuses: String,
    pub(in crate::create_dialog) outcome: Option<HttpResponseOutcome>,
}

impl ResponseArmDraft {
    /// The arm, `position` counted from 1 as the statement writes it. The statuses are read only by
    /// the vocabulary's status pattern parser, one comma-separated piece at a time; `refusal` makes
    /// the context the form reports a wrong arm in.
    fn build<C: Context>(
        &self,
        position: usize,
        refusal: &impl Fn(ResponseArmsDraftError) -> C,
    ) -> error_stack::Result<HttpResponseArm, C> {
        let outcome = self.outcome.ok_or_else(|| {
            Report::new(refusal(ResponseArmsDraftError::Outcome { arm: position }))
        })?;
        let written = self.statuses.trim();
        let mut statuses = Vec::new();
        if !written.is_empty() {
            for piece in written.split(',') {
                let text = piece.trim();
                let pattern = text.parse::<HttpStatusPattern>().map_err(|error| {
                    error.change_context(refusal(ResponseArmsDraftError::Status {
                        arm: position,
                        text: text.to_owned(),
                    }))
                })?;
                statuses.push(pattern);
            }
        }
        Ok(HttpResponseArm { statuses, outcome })
    }
}

impl From<&HttpResponseArm> for ResponseArmDraft {
    fn from(arm: &HttpResponseArm) -> Self {
        let statuses = arm
            .statuses
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        Self {
            statuses,
            outcome: Some(arm.outcome),
        }
    }
}

/// Every `ON RESPONSE` arm a form edits: the arms that name statuses, in written order, and the
/// outcome of the final `ON RESPONSE ANY` arm, which the form always shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::create_dialog) struct ResponseArmsDraft {
    pub(in crate::create_dialog) arms: Vec<ResponseArmDraft>,
    pub(in crate::create_dialog) any: HttpResponseOutcome,
}

impl Default for ResponseArmsDraft {
    /// The arms a new HTTP request form starts with and shows for editing: every success is `OK`
    /// and every other answer is tried again.
    fn default() -> Self {
        Self {
            arms: vec![ResponseArmDraft {
                statuses: HttpStatusPattern::Hundred(2).to_string(),
                outcome: Some(HttpResponseOutcome::Ok),
            }],
            any: HttpResponseOutcome::Retry,
        }
    }
}

impl ResponseArmsDraft {
    /// The statuses text of the arm at `index`, empty for a row the list no longer holds.
    pub(in crate::create_dialog) fn statuses_of(&self, index: usize) -> String {
        match self.arms.get(index) {
            Some(arm) => arm.statuses.clone(),
            None => String::new(),
        }
    }

    /// The outcome chosen for the arm at `index`, if one is.
    pub(in crate::create_dialog) fn outcome_of(&self, index: usize) -> Option<HttpResponseOutcome> {
        match self.arms.get(index) {
            Some(arm) => arm.outcome,
            None => None,
        }
    }

    pub(in crate::create_dialog) fn set_statuses(&mut self, index: usize, statuses: String) {
        if let Some(arm) = self.arms.get_mut(index) {
            arm.statuses = statuses;
        }
    }

    pub(in crate::create_dialog) fn choose_outcome(
        &mut self,
        index: usize,
        outcome: HttpResponseOutcome,
    ) {
        if let Some(arm) = self.arms.get_mut(index) {
            arm.outcome = Some(outcome);
        }
    }

    pub(in crate::create_dialog) fn remove(&mut self, index: usize) {
        if index < self.arms.len() {
            self.arms.remove(index);
        }
    }

    /// Adds an empty arm before the `ANY` arm, for the author to fill.
    pub(in crate::create_dialog) fn add(&mut self) {
        self.arms.push(ResponseArmDraft::default());
    }

    /// The arms, each parsed and the whole list held to the vocabulary's rules. A wrong arm is
    /// reported in the context `refusal` makes of it, so the form names the arm and what is wrong.
    pub(in crate::create_dialog) fn build<C: Context>(
        &self,
        refusal: impl Fn(ResponseArmsDraftError) -> C,
    ) -> error_stack::Result<HttpResponseRules, C> {
        let mut arms = Vec::with_capacity(self.arms.len());
        for (index, arm) in self.arms.iter().enumerate() {
            let position = index
                .checked_add(1)
                .assured("a vector holds fewer than usize::MAX arms");
            arms.push(arm.build(position, &refusal)?);
        }
        let rules = HttpResponseRules {
            arms,
            any: self.any,
        };
        if let Err(error) = rules.validate() {
            let refused = ResponseArmsDraftError::refusing(error.current_context());
            return Err(error.change_context(refusal(refused)));
        }
        Ok(rules)
    }
}

impl From<&HttpResponseRules> for ResponseArmsDraft {
    fn from(rules: &HttpResponseRules) -> Self {
        Self {
            arms: rules.arms.iter().map(ResponseArmDraft::from).collect(),
            any: rules.any,
        }
    }
}

/// What is wrong with one arm of the form, named by the arm's position counted from 1.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(in crate::create_dialog) enum ResponseArmsDraftError {
    #[error("ON RESPONSE arm {arm}: choose what the answer means")]
    Outcome { arm: usize },
    #[error(
        "ON RESPONSE arm {arm}: '{text}' is not an HTTP status such as 409 or a hundred such as \
         4xx"
    )]
    Status { arm: usize, text: String },
    #[error("ON RESPONSE: '{pattern}' is not an HTTP status from 100 to 599")]
    NotAStatus { pattern: String },
    #[error("ON RESPONSE arm {arm}: name at least one status")]
    NoStatus { arm: usize },
    #[error(
        "ON RESPONSE arm {arm}: '{pattern}' can never match, arm {covered_by} already names it"
    )]
    Unreachable {
        pattern: String,
        arm: usize,
        covered_by: usize,
    },
}

impl ResponseArmsDraftError {
    /// The form's reading of the vocabulary's refusal of a list whose statuses all parsed: which
    /// arm is wrong, and why.
    fn refusing(refusal: &HttpResponseRulesError) -> Self {
        match refusal {
            HttpResponseRulesError::NoStatus { arm } => Self::NoStatus { arm: *arm },
            HttpResponseRulesError::Unreachable {
                pattern,
                arm,
                covered_by,
            } => Self::Unreachable {
                pattern: pattern.clone(),
                arm: *arm,
                covered_by: *covered_by,
            },
            HttpResponseRulesError::NotAStatus { pattern } => Self::NotAStatus {
                pattern: pattern.clone(),
            },
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{
        HttpResponseArm, HttpResponseOutcome, HttpResponseRules, HttpStatusPattern,
    };

    use super::{ResponseArmDraft, ResponseArmsDraft, ResponseArmsDraftError};

    #[test]
    fn a_new_form_starts_with_successes_ok_and_every_other_answer_retried() {
        let rules = ResponseArmsDraft::default()
            .build(|refused| refused)
            .verified("the starting arms name one valid hundred");
        assert_eq!(rules.option_value(), "2xx OK ON RESPONSE ANY RETRY");
    }

    #[test]
    fn comma_separated_statuses_become_one_arm_in_written_order() {
        let draft = ResponseArmsDraft {
            arms: vec![
                ResponseArmDraft {
                    statuses: "409".to_owned(),
                    outcome: Some(HttpResponseOutcome::Ok),
                },
                ResponseArmDraft {
                    statuses: " 429 ,5XX".to_owned(),
                    outcome: Some(HttpResponseOutcome::Retry),
                },
            ],
            any: HttpResponseOutcome::Refused,
        };
        let rules = draft
            .build(|refused| refused)
            .verified("both arms name valid, reachable statuses");
        assert_eq!(
            rules,
            HttpResponseRules {
                arms: vec![
                    HttpResponseArm {
                        statuses: vec![HttpStatusPattern::Status(409)],
                        outcome: HttpResponseOutcome::Ok,
                    },
                    HttpResponseArm {
                        statuses: vec![
                            HttpStatusPattern::Status(429),
                            HttpStatusPattern::Hundred(5),
                        ],
                        outcome: HttpResponseOutcome::Retry,
                    },
                ],
                any: HttpResponseOutcome::Refused,
            }
        );
        assert_eq!(
            ResponseArmsDraft::from(&rules)
                .build(|refused| refused)
                .ok(),
            Some(rules)
        );
    }

    #[test]
    fn statuses_outcomes_and_unreachable_arms_are_refused_by_arm() {
        let mut draft = ResponseArmsDraft::default();
        draft.arms.push(ResponseArmDraft {
            statuses: "409, teapot".to_owned(),
            outcome: Some(HttpResponseOutcome::Ok),
        });
        assert_eq!(
            draft
                .build(|refused| refused)
                .map_err(|error| error.current_context().to_string()),
            Err(ResponseArmsDraftError::Status {
                arm: 2,
                text: "teapot".to_owned(),
            }
            .to_string())
        );

        draft.arms[1] = ResponseArmDraft {
            statuses: "409".to_owned(),
            outcome: None,
        };
        assert_eq!(
            draft
                .build(|refused| refused)
                .map_err(|error| error.current_context().to_string()),
            Err(ResponseArmsDraftError::Outcome { arm: 2 }.to_string())
        );

        draft.arms[1] = ResponseArmDraft {
            statuses: "204".to_owned(),
            outcome: Some(HttpResponseOutcome::Retry),
        };
        assert_eq!(
            draft
                .build(|refused| refused)
                .map_err(|error| error.current_context().to_string()),
            Err(ResponseArmsDraftError::Unreachable {
                pattern: "204".to_owned(),
                arm: 2,
                covered_by: 1,
            }
            .to_string())
        );

        draft.arms[1] = ResponseArmDraft {
            statuses: "  ".to_owned(),
            outcome: Some(HttpResponseOutcome::Retry),
        };
        assert_eq!(
            draft
                .build(|refused| refused)
                .map_err(|error| error.current_context().to_string()),
            Err(ResponseArmsDraftError::NoStatus { arm: 2 }.to_string())
        );
    }
}
