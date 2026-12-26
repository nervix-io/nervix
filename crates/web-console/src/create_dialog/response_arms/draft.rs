//! Browser drafts of the `ON RESPONSE` arms an HTTP request ingestor or emitter writes.
//!
//! Layer: edges.
//!
//! - **Owns.** The order of the arms; the statuses text, condition, code and outcome of each as a
//!   form edits them; the outcome of the final `ANY` arm; whether the arms test an answer's body,
//!   and how they read it; and their conversion to the current Model.
//! - **Depends on.** The vocabulary's response arm Models, their status pattern parser, byte sizes
//!   and their validation.
//! - **Must not know.** How the HTTP connector sends a request or classifies its answer, or whether
//!   a JAQ program compiles, which the registry says.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::{Context, Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{
    HTTP_BODY_CODE_CLAUSE, HTTP_BODY_CONDITION_CLAUSE, HTTP_MAX_RESPONSE_SIZE_CLAUSE,
    HttpBodyCondition, HttpJudgedBody, HttpResponseArm, HttpResponseFormat, HttpResponseOutcome,
    HttpResponseReader, HttpResponseRules, HttpResponseRulesError, HttpStatusPattern,
    PayloadSizeLimit,
};
use thiserror::Error;

/// The declared choice of `ON RESPONSE` arms that judge answers by status alone.
const STATUS_ARMS: &str = "<statuses>";

/// One `ON RESPONSE <statuses> [WHERE JAQ …] <outcome> [CODE JAQ …]` arm as a form edits it: its
/// statuses as the author types them, separated by commas, its JAQ programs, blank where the arm
/// has none, and the outcome once chosen.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(in crate::create_dialog) struct ResponseArmDraft {
    pub(in crate::create_dialog) statuses: String,
    /// The `WHERE JAQ` matcher, written only while the arms read a body.
    pub(in crate::create_dialog) matcher: String,
    /// The `CODE JAQ` program, written only while the arms read a body.
    pub(in crate::create_dialog) code: String,
    pub(in crate::create_dialog) outcome: Option<HttpResponseOutcome>,
}

impl ResponseArmDraft {
    /// The arm, `position` counted from 1 as the statement writes it, with its programs where the
    /// form's arms read a body. The statuses are read only by the vocabulary's status pattern
    /// parser, one comma-separated piece at a time; `refusal` makes the context the form reports a
    /// wrong arm in.
    fn build<C: Context>(
        &self,
        position: usize,
        reads_body: bool,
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
        let condition = if reads_body {
            match self.condition(position) {
                Ok(condition) => condition,
                Err(error) => {
                    let refused = error.current_context().clone();
                    return Err(error.change_context(refusal(refused)));
                }
            }
        } else {
            None
        };
        Ok(HttpResponseArm {
            statuses,
            condition,
            outcome,
        })
    }

    /// The arm's test of the body, where it has one. A code is taken from the body the arm tests,
    /// so one without a matcher is refused.
    fn condition(
        &self,
        position: usize,
    ) -> error_stack::Result<Option<HttpBodyCondition>, ResponseArmsDraftError> {
        let matcher = self.matcher.trim();
        let code = self.code.trim();
        if matcher.is_empty() {
            if code.is_empty() {
                return Ok(None);
            }
            return Err(Report::new(ResponseArmsDraftError::CodeWithoutCondition {
                arm: position,
            }));
        }
        Ok(Some(HttpBodyCondition {
            matcher: matcher.to_owned(),
            code: (!code.is_empty()).then(|| code.to_owned()),
        }))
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
        let (matcher, code) = match &arm.condition {
            Some(condition) => (
                condition.matcher.clone(),
                condition.code.clone().unwrap_or_default(),
            ),
            None => Default::default(),
        };
        Self {
            statuses,
            matcher,
            code,
            outcome: Some(arm.outcome),
        }
    }
}

/// How the arms that test an answer's body read it, as a form edits it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::create_dialog) struct JudgedBodyDraft {
    pub(in crate::create_dialog) format: HttpResponseFormat,
    /// The `MAX RESPONSE SIZE` an emitter writes, as the author types it.
    pub(in crate::create_dialog) max_size: String,
}

impl Default for JudgedBodyDraft {
    /// JSON, which most services answer in, and no size: the language declares none.
    fn default() -> Self {
        Self {
            format: HttpResponseFormat::Json,
            max_size: String::new(),
        }
    }
}

impl JudgedBodyDraft {
    fn build(
        &self,
        reader: HttpResponseReader,
    ) -> Result<HttpJudgedBody, Report<ResponseArmsDraftError>> {
        let max_size = match reader {
            HttpResponseReader::Emitter => {
                let size = self
                    .max_size
                    .trim()
                    .parse::<PayloadSizeLimit>()
                    .change_context(ResponseArmsDraftError::MaxResponseSize)?;
                Some(size)
            }
            HttpResponseReader::PollingIngestor => None,
        };
        Ok(HttpJudgedBody {
            format: self.format,
            max_size,
        })
    }
}

impl From<&HttpJudgedBody> for JudgedBodyDraft {
    fn from(body: &HttpJudgedBody) -> Self {
        let max_size = match body.max_size {
            Some(size) => size.to_string(),
            None => String::new(),
        };
        Self {
            format: body.format,
            max_size,
        }
    }
}

/// Every `ON RESPONSE` arm a form edits: whether the arms test bodies, and how they read one, the
/// arms that name statuses, in written order, and the outcome of the final `ON RESPONSE ANY` arm,
/// which the form always shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::create_dialog) struct ResponseArmsDraft {
    /// Whether the author has the arms test bodies. While they do not, the statement writes none of
    /// what the form keeps for a body.
    pub(in crate::create_dialog) reads_bodies: bool,
    pub(in crate::create_dialog) body: JudgedBodyDraft,
    pub(in crate::create_dialog) arms: Vec<ResponseArmDraft>,
    pub(in crate::create_dialog) any: HttpResponseOutcome,
}

impl Default for ResponseArmsDraft {
    /// The arms a new HTTP request form starts with and shows for editing: every success is `OK`
    /// and every other answer is tried again.
    fn default() -> Self {
        Self {
            reads_bodies: false,
            body: JudgedBodyDraft::default(),
            arms: vec![ResponseArmDraft {
                statuses: HttpStatusPattern::Hundred(2).to_string(),
                outcome: Some(HttpResponseOutcome::Ok),
                ..ResponseArmDraft::default()
            }],
            any: HttpResponseOutcome::Retry,
        }
    }
}

impl ResponseArmsDraft {
    /// The declared choice of `ON RESPONSE` arms the form edits.
    pub(in crate::create_dialog) fn choice(&self) -> &'static str {
        if self.reads_bodies {
            HTTP_BODY_CONDITION_CLAUSE
        } else {
            STATUS_ARMS
        }
    }

    /// Has the form edit the declared `choice` of arms. The form keeps what the author entered for a
    /// body when the arms stop testing one, so choosing them again shows it.
    pub(in crate::create_dialog) fn choose(&mut self, choice: &str) {
        match choice {
            HTTP_BODY_CONDITION_CLAUSE => self.reads_bodies = true,
            STATUS_ARMS => self.reads_bodies = false,
            _ => {}
        }
    }

    /// The text `read` takes from the arm at `index`, empty for a row the list no longer holds.
    pub(in crate::create_dialog) fn text_of(
        &self,
        index: usize,
        read: fn(&ResponseArmDraft) -> &String,
    ) -> String {
        match self.arms.get(index) {
            Some(arm) => read(arm).clone(),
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

    /// Changes the arm at `index`, where the list still holds one.
    pub(in crate::create_dialog) fn edit(
        &mut self,
        index: usize,
        edit: impl FnOnce(&mut ResponseArmDraft),
    ) {
        if let Some(arm) = self.arms.get_mut(index) {
            edit(arm);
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

    /// The arms of the statement `reader` describes, each parsed and the whole list held to the
    /// vocabulary's rules. A wrong arm is reported in the context `refusal` makes of it, so the form
    /// names the arm and what is wrong.
    pub(in crate::create_dialog) fn build<C: Context>(
        &self,
        reader: HttpResponseReader,
        refusal: impl Fn(ResponseArmsDraftError) -> C,
    ) -> error_stack::Result<HttpResponseRules, C> {
        let body = if self.reads_bodies {
            match self.body.build(reader) {
                Ok(body) => Some(body),
                Err(error) => {
                    let refused = error.current_context().clone();
                    return Err(error.change_context(refusal(refused)));
                }
            }
        } else {
            None
        };
        let mut arms = Vec::with_capacity(self.arms.len());
        for (index, arm) in self.arms.iter().enumerate() {
            let position = index
                .checked_add(1)
                .assured("a vector holds fewer than usize::MAX arms");
            arms.push(arm.build(position, self.reads_bodies, &refusal)?);
        }
        let rules = HttpResponseRules {
            body,
            arms,
            any: self.any,
        };
        if let Err(error) = rules.validate(reader) {
            let refused = ResponseArmsDraftError::refusing(error.current_context());
            return Err(error.change_context(refusal(refused)));
        }
        Ok(rules)
    }
}

impl From<&HttpResponseRules> for ResponseArmsDraft {
    fn from(rules: &HttpResponseRules) -> Self {
        let body = match &rules.body {
            Some(body) => JudgedBodyDraft::from(body),
            None => JudgedBodyDraft::default(),
        };
        Self {
            reads_bodies: rules.read_bodies(),
            body,
            arms: rules.arms.iter().map(ResponseArmDraft::from).collect(),
            any: rules.any,
        }
    }
}

/// What is wrong with the arms of the form, an arm named by its position counted from 1.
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
    #[error(
        "{HTTP_MAX_RESPONSE_SIZE_CLAUSE}: enter the most of an answer's body the arms read, such \
         as 64KiB"
    )]
    MaxResponseSize,
    #[error(
        "ON RESPONSE: no arm tests the body yet; enter a {HTTP_BODY_CONDITION_CLAUSE} matcher, or \
         choose arms that judge by status"
    )]
    NoCondition,
    #[error("ON RESPONSE arm {arm}: choose arms that test the body to use a matcher")]
    BodyNotRead { arm: usize },
    #[error("ON RESPONSE: a polling ingestor's MAX BODY SIZE already bounds the body")]
    SizeOfPoll,
    #[error(
        "ON RESPONSE arm {arm}: {HTTP_BODY_CODE_CLAUSE} reads the body the arm tests, so enter a \
         {HTTP_BODY_CONDITION_CLAUSE} matcher too"
    )]
    CodeWithoutCondition { arm: usize },
    #[error("ON RESPONSE arm {arm}: an OK answer is no error, so it takes no code")]
    CodeWithoutError { arm: usize },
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
            HttpResponseRulesError::FormatRequired { arm } => Self::BodyNotRead { arm: *arm },
            HttpResponseRulesError::FormatUnused => Self::NoCondition,
            HttpResponseRulesError::SizeRequired => Self::MaxResponseSize,
            HttpResponseRulesError::SizeRefused => Self::SizeOfPoll,
            HttpResponseRulesError::CodeWithoutError { arm } => {
                Self::CodeWithoutError { arm: *arm }
            }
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
        HttpResponseArm, HttpResponseFormat, HttpResponseOutcome, HttpResponseReader,
        HttpResponseRules, HttpStatusPattern,
    };

    use super::{JudgedBodyDraft, ResponseArmDraft, ResponseArmsDraft, ResponseArmsDraftError};

    const READERS: [HttpResponseReader; 2] = [
        HttpResponseReader::Emitter,
        HttpResponseReader::PollingIngestor,
    ];

    /// Why both forms refuse `draft`, as the author reads it.
    fn refusal(draft: &ResponseArmsDraft) -> Result<HttpResponseRules, String> {
        let [emitter, ingestor] = READERS.map(|reader| refusal_of(draft, reader));
        assert_eq!(emitter.clone().err(), ingestor.err());
        emitter
    }

    fn refusal_of(
        draft: &ResponseArmsDraft,
        reader: HttpResponseReader,
    ) -> Result<HttpResponseRules, String> {
        draft
            .build(reader, |refused| refused)
            .map_err(|error| error.current_context().to_string())
    }

    #[test]
    fn a_new_form_starts_with_successes_ok_and_every_other_answer_retried() {
        let draft = ResponseArmsDraft::default();
        assert_eq!(draft.choice(), "<statuses>");
        for reader in READERS {
            let rules = draft
                .build(reader, |refused| refused)
                .verified("the starting arms name one valid hundred");
            assert_eq!(
                rules.to_canonical_plexus(),
                "ON RESPONSE 2xx OK ON RESPONSE ANY RETRY"
            );
        }
    }

    /// A service that answers 200 to every request and says in the body whether it failed, as an
    /// author fills in the form for it.
    fn testing_the_body() -> ResponseArmsDraft {
        let mut draft = ResponseArmsDraft {
            any: HttpResponseOutcome::Refused,
            ..ResponseArmsDraft::default()
        };
        draft.choose("WHERE JAQ");
        draft.arms.insert(
            0,
            ResponseArmDraft {
                statuses: "200".to_owned(),
                matcher: " .ok == false ".to_owned(),
                code: ".error".to_owned(),
                outcome: Some(HttpResponseOutcome::Refused),
            },
        );
        draft.body = JudgedBodyDraft {
            format: HttpResponseFormat::Yaml,
            max_size: " 64KiB".to_owned(),
        };
        draft
    }

    #[test]
    fn arms_that_test_the_body_write_how_it_is_read_and_fill_the_form_again() {
        let draft = testing_the_body();
        assert_eq!(draft.choice(), "WHERE JAQ");
        let arms = "ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON \
                    RESPONSE 2xx OK ON RESPONSE ANY REFUSED";
        for (reader, written) in [
            (
                HttpResponseReader::Emitter,
                format!("RESPONSE FORMAT YAML MAX RESPONSE SIZE 64KiB {arms}"),
            ),
            (
                HttpResponseReader::PollingIngestor,
                format!("RESPONSE FORMAT YAML {arms}"),
            ),
        ] {
            let rules = draft
                .build(reader, |refused| refused)
                .verified("the form above is filled in completely");
            assert_eq!(rules.to_canonical_plexus(), written);
            let filled = ResponseArmsDraft::from(&rules);
            assert!(filled.reads_bodies);
            assert_eq!(refusal_of(&filled, reader), Ok(rules));
        }
    }

    /// Choosing arms that judge by status writes none of what the author typed for a body, and
    /// choosing the others again still shows the programs.
    #[test]
    fn choosing_status_arms_writes_nothing_typed_for_a_body() {
        let mut draft = testing_the_body();
        draft.choose("<statuses>");
        draft.arms[0].statuses = "201".to_owned();
        let rules = refusal(&draft).verified("both arms name reachable statuses");
        assert!(!rules.read_bodies());
        assert_eq!(
            rules.to_canonical_plexus(),
            "ON RESPONSE 201 REFUSED ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED"
        );
        draft.choose("WHERE JAQ");
        assert_eq!(draft.arms[0].matcher, " .ok == false ");
        assert_eq!(draft.body, testing_the_body().body);
        draft.choose("another choice");
        assert_eq!(draft.choice(), "WHERE JAQ");
    }

    #[test]
    fn a_form_that_reads_a_body_is_refused_until_it_says_how_and_what_for() {
        let mut draft = testing_the_body();
        draft.arms[0].matcher = "  ".to_owned();
        assert_eq!(
            refusal(&draft),
            Err(ResponseArmsDraftError::CodeWithoutCondition { arm: 1 }.to_string())
        );
        draft.arms[0].code.clear();
        assert_eq!(
            refusal(&draft),
            Err(ResponseArmsDraftError::NoCondition.to_string())
        );

        let mut draft = testing_the_body();
        draft.arms[0].outcome = Some(HttpResponseOutcome::Ok);
        assert_eq!(
            refusal(&draft),
            Err(ResponseArmsDraftError::CodeWithoutError { arm: 1 }.to_string())
        );

        let mut draft = testing_the_body();
        for size in ["", "0B", "a lot"] {
            draft.body.max_size = size.to_owned();
            assert_eq!(
                refusal_of(&draft, HttpResponseReader::Emitter),
                Err(ResponseArmsDraftError::MaxResponseSize.to_string()),
                "{size:?}"
            );
            assert!(
                refusal_of(&draft, HttpResponseReader::PollingIngestor).is_ok(),
                "a polling ingestor writes no size"
            );
        }
    }

    #[test]
    fn comma_separated_statuses_become_one_arm_in_written_order() {
        let draft = ResponseArmsDraft {
            arms: vec![
                ResponseArmDraft {
                    statuses: "409".to_owned(),
                    outcome: Some(HttpResponseOutcome::Ok),
                    ..ResponseArmDraft::default()
                },
                ResponseArmDraft {
                    statuses: " 429 ,5XX".to_owned(),
                    outcome: Some(HttpResponseOutcome::Retry),
                    ..ResponseArmDraft::default()
                },
            ],
            any: HttpResponseOutcome::Refused,
            ..ResponseArmsDraft::default()
        };
        let rules = refusal(&draft).verified("both arms name valid, reachable statuses");
        assert_eq!(
            rules,
            HttpResponseRules {
                body: None,
                arms: vec![
                    HttpResponseArm {
                        statuses: vec![HttpStatusPattern::Status(409)],
                        condition: None,
                        outcome: HttpResponseOutcome::Ok,
                    },
                    HttpResponseArm {
                        statuses: vec![
                            HttpStatusPattern::Status(429),
                            HttpStatusPattern::Hundred(5),
                        ],
                        condition: None,
                        outcome: HttpResponseOutcome::Retry,
                    },
                ],
                any: HttpResponseOutcome::Refused,
            }
        );
        assert_eq!(refusal(&ResponseArmsDraft::from(&rules)), Ok(rules));
    }

    #[test]
    fn statuses_outcomes_and_unreachable_arms_are_refused_by_arm() {
        let mut draft = ResponseArmsDraft::default();
        draft.arms.push(ResponseArmDraft {
            statuses: "409, teapot".to_owned(),
            outcome: Some(HttpResponseOutcome::Ok),
            ..ResponseArmDraft::default()
        });
        assert_eq!(
            refusal(&draft),
            Err(ResponseArmsDraftError::Status {
                arm: 2,
                text: "teapot".to_owned(),
            }
            .to_string())
        );

        draft.arms[1] = ResponseArmDraft {
            statuses: "409".to_owned(),
            ..ResponseArmDraft::default()
        };
        assert_eq!(
            refusal(&draft),
            Err(ResponseArmsDraftError::Outcome { arm: 2 }.to_string())
        );

        draft.arms[1] = ResponseArmDraft {
            statuses: "204".to_owned(),
            outcome: Some(HttpResponseOutcome::Retry),
            ..ResponseArmDraft::default()
        };
        assert_eq!(
            refusal(&draft),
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
            ..ResponseArmDraft::default()
        };
        assert_eq!(
            refusal(&draft),
            Err(ResponseArmsDraftError::NoStatus { arm: 2 }.to_string())
        );
    }
}
