//! The statement's `ON RESPONSE` arms, as both entities of this crate judge an answer by them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The arms with their JAQ programs compiled once, when the entity opens; what an
//!   answer's final status decides alone, and whether its body has to be read first; reading such a
//!   body as one value of the format the statement declares; the verdict of the first arm whose
//!   statuses name the answer's and whose condition the body satisfies; and the service's own error
//!   code, where that arm takes it from the body.
//! - **Depends on.** The vocabulary's arms, outcomes and external codes; the JAQ engine, which
//!   reads the body and runs the programs; the contract's bounded body; and the node's bounded
//!   executor, behind whose data-path semaphore the programs run.
//! - **Must not know.** How a request is sent, how the body's bytes arrive, or what the host does
//!   with a verdict.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{BoundedBody, ReadBody};
use nervix_execution::{Cancellation, CpuSemaphore, DataKind, Executor};
use nervix_jaq::{CompiledJaqProgram, JaqFormatError, JaqInput, JaqNativeFormat};
use nervix_models::{
    ExternalErrorCode, HTTP_BODY_CODE_CLAUSE, HTTP_BODY_CONDITION_CLAUSE, HttpBodyCondition,
    HttpResponseFormat, HttpResponseOutcome, HttpResponseRules, HttpStatusPattern,
    PayloadSizeLimit,
};
use nervix_primitives::sync::Arc;
use serde_json::Value as JsonValue;
use thiserror::Error;

/// The most bytes of an error code an arm takes from a body. A longer one is no code, so the
/// answer keeps its status: a program that copies the body into the code cannot make an error's
/// code as large as the body.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the language declares a CODE JAQ code as a string or a number of at most 128 \
                  bytes"
    )
)]
const MAX_CODE_BYTES: usize = 128;

/// Why a statement's arms cannot judge answers once its entity opens.
#[derive(Debug, Error)]
pub(super) enum ResponseArmsError {
    #[error("the {clause} program of ON RESPONSE arm {arm} does not compile")]
    Program { arm: usize, clause: &'static str },
    /// The registry holds every arm that tests a body to a `RESPONSE FORMAT` and a bound.
    #[error("ON RESPONSE arm {arm} tests the body, but its plan does not say how to read one")]
    UnreadBody { arm: usize },
}

/// The node did not run the arms' programs over a body: it admits no more work as it stops, or a
/// program panicked.
#[derive(Debug, Error)]
#[error("the ON RESPONSE arms could not be run on the response body")]
pub(super) struct ProgramsNotRun;

/// The statement's arms, ready to judge every answer of one opened entity.
pub(super) struct ResponseArms {
    compiled: Arc<CompiledArms>,
    /// Whether some arm tests the body of an answer.
    reads_bodies: bool,
    /// What kind of work in motion these arms judge answers for: an emitter's send or a polling
    /// ingestor's already-read answer.
    kind: DataKind,
    executor: Executor,
}

struct CompiledArms {
    arms: Vec<CompiledArm>,
    /// The outcome of every answer no arm above decides.
    any: HttpResponseOutcome,
}

struct CompiledArm {
    statuses: Vec<HttpStatusPattern>,
    condition: Option<CompiledCondition>,
    outcome: HttpResponseOutcome,
}

/// An arm's test of the body, its programs compiled.
struct CompiledCondition {
    matcher: CompiledJaqProgram,
    code: Option<CompiledJaqProgram>,
    reading: BodyReading,
}

/// How the arms read a body: the statement's `RESPONSE FORMAT`, and the most of one they read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BodyReading {
    pub(super) format: HttpResponseFormat,
    pub(super) limit: PayloadSizeLimit,
}

/// What an answer's final status says before any of its body is read.
pub(super) enum ByStatus<'a> {
    /// The first arm that names the status, or the `ANY` arm, tests no body.
    Decided(HttpResponseOutcome),
    /// The first arm that names the status tests the body, so the body is read before any arm
    /// judges the answer.
    Undecided(BodyTest<'a>),
}

/// The test an answer's body is put to, because the first arm that names its status has a
/// condition.
#[derive(Clone, Copy)]
pub(super) struct BodyTest<'a> {
    arms: &'a ResponseArms,
    status: u16,
    reading: BodyReading,
}

/// What the arms say an answer means, with the service's own code where the arm that decided took
/// one from the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Verdict {
    pub(super) outcome: HttpResponseOutcome,
    pub(super) code: Option<ExternalErrorCode>,
}

/// An answer whose body the arms tested.
#[derive(Debug)]
pub(super) struct JudgedAnswer {
    /// The arms' verdict, or why the body is not one value of the declared format.
    pub(super) verdict: Result<Verdict, Report<JaqFormatError>>,
    /// The body, which a poll hands on.
    pub(super) body: ReadBody,
}

impl Verdict {
    /// The verdict of an arm that tested no body.
    pub(super) fn by_status(outcome: HttpResponseOutcome) -> Self {
        Self {
            outcome,
            code: None,
        }
    }
}

impl ResponseArms {
    /// Compiles `rules`, the arms of one statement. `poll_limit` is the bound of every body a
    /// polling ingestor reads, whose statement writes no bound beside its format; an emitter's
    /// writes one, and passes `None`.
    pub(super) fn open(
        rules: HttpResponseRules,
        poll_limit: Option<PayloadSizeLimit>,
        executor: Executor,
    ) -> Result<Self, Report<ResponseArmsError>> {
        let reading = match rules.body {
            Some(body) => body.max_size.or(poll_limit).map(|limit| BodyReading {
                format: body.format,
                limit,
            }),
            None => None,
        };
        let mut arms = Vec::with_capacity(rules.arms.len());
        for (index, arm) in rules.arms.into_iter().enumerate() {
            let position = index + 1;
            let condition = match (arm.condition, reading) {
                (None, _) => None,
                (Some(condition), Some(reading)) => {
                    Some(CompiledCondition::compile(position, &condition, reading)?)
                }
                (Some(_), None) => {
                    return Err(Report::new(ResponseArmsError::UnreadBody { arm: position }));
                }
            };
            arms.push(CompiledArm {
                statuses: arm.statuses,
                condition,
                outcome: arm.outcome,
            });
        }
        Ok(Self {
            reads_bodies: arms.iter().any(|arm| arm.condition.is_some()),
            kind: if poll_limit.is_some() {
                DataKind::Completion
            } else {
                DataKind::Emitting
            },
            compiled: Arc::new(CompiledArms {
                arms,
                any: rules.any,
            }),
            executor,
        })
    }

    /// Whether some arm tests the body of an answer.
    pub(super) fn read_bodies(&self) -> bool {
        self.reads_bodies
    }

    /// What `status` says of an answer before any of its body is read.
    pub(super) fn by_status(&self, status: u16) -> ByStatus<'_> {
        let Some(arm) = self.compiled.naming(status).next() else {
            return ByStatus::Decided(self.compiled.any);
        };
        match &arm.condition {
            None => ByStatus::Decided(arm.outcome),
            Some(condition) => ByStatus::Undecided(BodyTest {
                arms: self,
                status,
                reading: condition.reading,
            }),
        }
    }
}

impl BodyTest<'_> {
    /// How the body is read: its format, and the most of it that may be.
    pub(super) fn reading(&self) -> BodyReading {
        self.reading
    }

    /// Judges the answer by `body`, all the answer carried, and hands the body back.
    ///
    /// Reading the body and running the programs is one job behind the node's data-path semaphore:
    /// a program is operator code that can take any time, so it never runs on the entity's own
    /// task. The job is charged what it reads, at most what one relay body may encode into; the
    /// body itself stays counted as what the entity holds.
    pub(super) async fn judge(
        self,
        body: BoundedBody,
    ) -> Result<JudgedAnswer, Report<ProgramsNotRun>> {
        let Self {
            arms,
            status,
            reading,
        } = self;
        let executor = &arms.executor;
        let body = body.into_read();
        let read_bytes: u64 = body.bytes.len().arch_into();
        let charge = read_bytes.min(executor.limits().relay_encoded_bytes.as_u64());
        let reservation = executor
            .reserve(arms.kind, charge)
            .await
            .change_context(ProgramsNotRun)?;
        let compiled = Arc::clone(&arms.compiled);
        executor
            .run_behind(
                CpuSemaphore::DataPath,
                reservation,
                move |_charge, cancellation| {
                    let ReadBody { bytes, held } = body;
                    // The bytes are read where they are and handed back in the same allocation.
                    let bytes = Bytes::from(bytes);
                    let verdict = read_body(reading.format, &bytes)
                        .map(|value| compiled.verdict(status, &value, cancellation));
                    JudgedAnswer {
                        verdict,
                        body: ReadBody {
                            bytes: Vec::from(bytes),
                            held,
                        },
                    }
                },
            )
            .await
            .change_context(ProgramsNotRun)
    }
}

impl CompiledArms {
    /// The arms that name `status`, in written order.
    fn naming(&self, status: u16) -> impl Iterator<Item = &CompiledArm> {
        self.arms
            .iter()
            .filter(move |arm| arm.statuses.iter().any(|pattern| pattern.matches(status)))
    }

    /// The verdict of the first arm that names `status` and has no condition, or one `body`
    /// satisfies; the `ANY` arm's where none does. A caller that stopped waiting hears no verdict,
    /// so no further program runs for it.
    fn verdict(&self, status: u16, body: &JaqInput, cancellation: &Cancellation) -> Verdict {
        for arm in self.naming(status) {
            let Some(condition) = &arm.condition else {
                return Verdict::by_status(arm.outcome);
            };
            if cancellation.check().is_err() {
                break;
            }
            if condition.matcher.accepts(body.clone()) {
                return Verdict {
                    outcome: arm.outcome,
                    code: condition.code_from(body),
                };
            }
        }
        Verdict::by_status(self.any)
    }
}

impl CompiledCondition {
    fn compile(
        arm: usize,
        condition: &HttpBodyCondition,
        reading: BodyReading,
    ) -> Result<Self, Report<ResponseArmsError>> {
        let program = |clause, source: &str| {
            CompiledJaqProgram::compile(source)
                .change_context(ResponseArmsError::Program { arm, clause })
        };
        let matcher = program(HTTP_BODY_CONDITION_CLAUSE, &condition.matcher)?;
        let code = match &condition.code {
            Some(source) => Some(program(HTTP_BODY_CODE_CLAUSE, source)?),
            None => None,
        };
        Ok(Self {
            matcher,
            code,
            reading,
        })
    }

    /// The service's own code the arm's `CODE JAQ` program yields first from `body`: a string, or a
    /// number as JSON writes it, of at most [`MAX_CODE_BYTES`] bytes. A program that yields
    /// anything else, nothing, or an error gives the answer no code but its status.
    fn code_from(&self, body: &JaqInput) -> Option<ExternalErrorCode> {
        let program = self.code.as_ref()?;
        let output = program.outputs(body.clone()).next()?.ok()?;
        let code = match JsonValue::try_from(output).ok()? {
            JsonValue::String(code) => code,
            JsonValue::Number(code) => code.to_string(),
            JsonValue::Null | JsonValue::Bool(_) | JsonValue::Array(_) | JsonValue::Object(_) => {
                return None;
            }
        };
        if code.len() > MAX_CODE_BYTES {
            return None;
        }
        ExternalErrorCode::new(code)
    }
}

/// The one value of `format` that `body` holds. An answer without a body holds nothing to read, so
/// the programs see `null`, except in `RAW`, which gives every body as one string.
fn read_body(format: HttpResponseFormat, body: &Bytes) -> Result<JaqInput, Report<JaqFormatError>> {
    if body.is_empty() && format != HttpResponseFormat::Raw {
        return Ok(JaqInput::null());
    }
    JaqNativeFormat::from(format).read_single_input(body)
}

#[cfg(test)]
#[path = "arms_tests.rs"]
mod tests;
