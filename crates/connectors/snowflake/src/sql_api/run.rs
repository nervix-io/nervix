//! Runs one statement until it has ended, or until its attempt is out of time.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which request follows which answer: the pause before a running statement is asked
//!   about again, the time one attempt has, and ending a statement that outlasts it.
//! - **Depends on.** The exchanges and answers beside it, and the time of an attempt.
//! - **Must not know.** SQL, rows, what an outcome means for a write, or when a statement is run
//!   again.
//!
//! It makes one attempt. A failure that leaves the statement's outcome open goes to the caller, and
//! so does the statement's handle, as soon as Snowflake has given one: whoever makes the next
//! attempt asks about that statement instead of running another.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the course of one Snowflake statement")
)]

use std::time::Duration;

use error_stack::Report;
use nervix_connector::ConfiguredDeadline;
use nervix_recovery::Discarded as _;

use super::{
    AnswerRoom, OutcomeCodes, RequestError, SqlApi, StatementHandle, StatementNews,
    StatementOutput, StatementQuestion,
};
use crate::attempt_time::AttemptTime;

/// How a statement ended.
#[derive(Debug)]
pub(crate) enum StatementEnd<O> {
    /// It finished, and all of its result has been read. The room its answers were read into
    /// covers what this holds.
    Finished(O),
    /// It failed or was ended, and changed nothing.
    Failed(OutcomeCodes),
    /// It outlasted its attempt and ended because this connector asked for that, so it changed
    /// nothing. The report says what the attempt was waiting for when its time ran out.
    Cancelled(Report<RequestError>),
    /// Snowflake does not have the statement it was asked about, which leaves its outcome open.
    Unknown,
}

/// Runs the statements of one client.
pub(crate) struct StatementRunner {
    api: SqlApi,
    /// How long one attempt waits for Snowflake in all.
    timeout: ConfiguredDeadline,
    /// The pause before a running statement is asked about again.
    status_interval: Duration,
}

impl StatementRunner {
    pub(crate) fn new(api: SqlApi, timeout: ConfiguredDeadline, status_interval: Duration) -> Self {
        Self {
            api,
            timeout,
            status_interval,
        }
    }

    /// Asks `first` and follows its statement to the end.
    ///
    /// `known` is the statement's handle for as long as Snowflake has the statement. It is set the
    /// moment an answer names it, so it also holds when this future is dropped or fails.
    pub(crate) async fn run<O: StatementOutput>(
        &self,
        first: StatementQuestion,
        known: &mut Option<StatementHandle>,
        room: &mut AnswerRoom,
    ) -> error_stack::Result<StatementEnd<O>, RequestError> {
        let mut time = AttemptTime::start(self.timeout);
        let late = match self.follow(first, known, room, &mut time).await {
            Err(failed) if *failed.current_context() == RequestError::OutOfTime => failed,
            ended => return ended,
        };
        match known.clone() {
            Some(handle) => self.end(handle, known, room, late).await,
            // Nothing names the statement, so nothing can end it.
            None => Err(late),
        }
    }

    /// Asks `question`, and then for the status of its statement until that has ended.
    async fn follow<O: StatementOutput>(
        &self,
        mut question: StatementQuestion,
        known: &mut Option<StatementHandle>,
        room: &mut AnswerRoom,
        time: &mut AttemptTime,
    ) -> error_stack::Result<StatementEnd<O>, RequestError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let news = match self.api.ask(&question, room, time).await {
                Ok(news) => news,
                Err(unclear) => {
                    // An answer that settles nothing can still name the statement.
                    if let Some(named) = unclear.downcast_ref::<StatementHandle>() {
                        *known = Some(named.clone());
                    }
                    return Err(unclear);
                }
            };
            let running = match news {
                StatementNews::Finished(statement) => {
                    *known = Some(statement.handle().clone());
                    let output = self.api.complete(statement, room, time).await?;
                    return Ok(StatementEnd::Finished(output));
                }
                StatementNews::Running(handle) => handle,
                StatementNews::Failed(codes) => return Ok(StatementEnd::Failed(codes)),
                StatementNews::Unknown => {
                    *known = None;
                    return Ok(StatementEnd::Unknown);
                }
            };
            *known = Some(running.clone());
            // From here on the handle is enough, so the body of a submission goes.
            question = StatementQuestion::Status(running);
            let pause = nervix_primitives::declare_timer!(
                outside,
                "Snowflake cannot say by itself that a statement has ended",
                nervix_primitives::time::sleep(self.status_interval)
            );
            // The statement runs on meanwhile, so the pause is part of waiting for it.
            if let Err(elapsed) = time.spend("the statement", pause).await {
                return Err(elapsed.change_context(RequestError::OutOfTime));
            }
        }
    }

    /// Asks Snowflake to end the statement that outlasted its attempt, which failed with `late`,
    /// and learns what became of it.
    ///
    /// The request proves nothing: the statement may have finished just before it. The status
    /// tells, and both have a time of their own, because the attempt's is gone.
    async fn end<O: StatementOutput>(
        &self,
        handle: StatementHandle,
        known: &mut Option<StatementHandle>,
        room: &mut AnswerRoom,
        late: Report<RequestError>,
    ) -> error_stack::Result<StatementEnd<O>, RequestError> {
        let mut time = AttemptTime::start(self.timeout);
        let asked = self.api.cancel(&handle, room, &mut time).await;
        if asked.is_err() {
            asked.discarded("the attempt failed before this, and its own failure says why");
            return Err(late);
        }
        let status = StatementQuestion::Status(handle);
        match self.follow(status, known, room, &mut time).await {
            Ok(StatementEnd::Failed(codes)) if codes.say_cancelled() => {
                Ok(StatementEnd::Cancelled(late))
            }
            Ok(ended) => Ok(ended),
            unlearned @ Err(_) => {
                unlearned.discarded("the attempt failed before this, and its own failure says why");
                Err(late)
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "run_tests.rs"]
mod tests;
