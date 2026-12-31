//! Sends the requests of the SQL API and reads its answers.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The HTTP exchange of every request this connector makes: its method, its headers and
//!   the credential it carries, the most of an answer that is read, whether a failed exchange can
//!   have reached Snowflake, and running the reading of an answer where the node runs such work.
//! - **Depends on.** `reqwest`, the connector contract's deadlines and back-off hints, the node's
//!   bounded executor, and the addresses, bodies and answers beside it.
//! - **Must not know.** SQL, rows, what an answer means for a write, or when a request is made
//!   again.
//!
//! Every request goes to the client's own origin and follows no redirect, so the credential goes
//! nowhere else.
//!
//! An answer is read into room its caller already holds. Where that is too little, it grows while
//! the node has more to give and never waits for it, because such a wait could stall behind the
//! very memory its caller holds. It fails with the room it needs instead, so its caller can give
//! everything back, wait for that much and ask again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the exchanges of the Snowflake SQL API")
)]

use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use http::{
    HeaderName, HeaderValue, StatusCode,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{BackoffHint, ConfiguredDeadline, physical_time::actual_utc_now};
use nervix_dns::DnsLookupError;
use nervix_execution::{
    AdmissionError, BudgetedBuffer, BufferGrowthError, CpuForm, CpuSemaphore, Executor, Reservation,
};
use nervix_models::{SNOWFLAKE_ANSWER_BYTES, Timestamp};
use nervix_primitives::sync::Arc;
use reqwest::{Client as HttpClient, RequestBuilder, Response};
use thiserror::Error;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    AnswerError, CancellationAnswer, Endpoint, OutcomeCodes, Question, ResultRows, StatementAnswer,
    StatementHandle, StatementResult, Submission,
};
use crate::{attempt_time::AttemptTime, client::SnowflakeCredential, held_bytes::HeldBytes};

const JSON: HeaderValue = HeaderValue::from_static("application/json");
/// The API requires each client to name itself and its version.
const NERVIX: HeaderValue = HeaderValue::from_static(concat!("nervix/", env!("CARGO_PKG_VERSION")));
/// Says what kind of credential `Authorization` carries, so Snowflake does not have to guess.
const TOKEN_TYPE: HeaderName = HeaderName::from_static("x-snowflake-authorization-token-type");
const PROGRAMMATIC_ACCESS_TOKEN: HeaderValue =
    HeaderValue::from_static("PROGRAMMATIC_ACCESS_TOKEN");
const KEYPAIR_JWT: HeaderValue = HeaderValue::from_static("KEYPAIR_JWT");

/// How much room is taken for each byte of an answer: for the byte itself, for what is read from
/// it, and for the copies a list makes as it grows. An output that holds more is still charged in
/// full, only after it was read.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "follows from what the smallest members of an SQL API answer become in memory: a \
                  part of 15 bytes becomes 8, a column of 12 becomes 24, and a list that doubles \
                  holds up to three times its items for a moment"
    )
)]
const ROOM_PER_ANSWER_BYTE: u64 = 8;

/// Why a request ended without an outcome of its statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum RequestError {
    /// No connection was made, so Snowflake does not have the request. Beneath is the failed lookup
    /// of its host, or the transport's error with the connection's deadline where that passed.
    #[error("no connection could be made")]
    NotSent,
    /// Signing the request failed before sending, so Snowflake does not have the request. Beneath
    /// is the typed signing or clock failure.
    #[error("the request could not be signed")]
    NotSigned,
    /// The transport's error is beneath. Snowflake may have the request.
    #[error("the connection ended before the answer was complete")]
    Interrupted,
    /// The deadline is beneath. Snowflake may have the request.
    #[error("no complete answer arrived in time")]
    OutOfTime,
    /// The [`AnswerError`] is beneath.
    #[error("the answer gives no outcome")]
    NoOutcome,
    #[error("the answer is longer than the {limit} bytes this connector reads")]
    Oversized { limit: u64 },
    /// The node had no room now for the answer. `needed` is what all the answers about the
    /// statement take that were read so far, this one included.
    #[error("the node has no room now for the {needed} bytes the answers take")]
    NoRoom { needed: u64 },
    #[error("the node stopped before the answer was read")]
    Stopped,
}

/// The memory for the answers about one statement, which are read one after the other.
#[derive(Debug)]
pub(crate) struct AnswerRoom {
    /// Takes the next answer and what is read from it. It holds nothing while an answer is read.
    next: Reservation,
    /// Covers what is kept of the answers before that, once anything is.
    kept: Option<Reservation>,
}

impl AnswerRoom {
    pub(crate) fn new(charge: Reservation) -> Self {
        Self {
            next: charge,
            kept: None,
        }
    }

    fn lend(&mut self) -> Reservation {
        let bytes = self.next.bytes();
        self.next
            .split_off(bytes)
            .assured("a charge divides off every byte it holds")
    }

    fn give_back(&mut self, charge: Reservation) {
        self.next = charge;
    }

    fn kept_bytes(&self) -> u64 {
        match &self.kept {
            Some(kept) => kept.bytes(),
            None => 0,
        }
    }

    /// Takes room for an answer of `length` bytes and what is read from it.
    fn hold(&mut self, length: u64) -> error_stack::Result<(), RequestError> {
        let needed = Self::for_answer(length);
        self.grow(needed)
    }

    /// The room for an answer of `length` bytes and what is read from it.
    fn for_answer(length: u64) -> u64 {
        length
            .checked_mul(ROOM_PER_ANSWER_BYTE)
            .assured("an answer is read up to a fixed bound, far below the integer's range")
    }

    /// Covers `held`, all the bytes that are kept of the answers read so far.
    fn keep(&mut self, held: u64) -> error_stack::Result<(), RequestError> {
        let Some(more) = held.checked_sub(self.kept_bytes()) else {
            // What was kept only grows, and a charge that covers more than that covers it too.
            return Ok(());
        };
        self.grow(more)?;
        let more = self
            .next
            .split_off(more)
            .assured("the charge was grown to at least this much just above");
        self.kept = Some(match self.kept.take() {
            Some(kept) => kept
                .merge(more)
                .assured("both were divided off the one charge this room began with"),
            None => more,
        });
        Ok(())
    }

    /// Grows the room of the next answer to `bytes`, where it holds less.
    fn grow(&mut self, bytes: u64) -> error_stack::Result<(), RequestError> {
        match self.next.grow_to(bytes) {
            Ok(()) => Ok(()),
            Err(refused) => Err(self.refused(refused, bytes)),
        }
    }

    /// What it means that the node did not give the `bytes` the next answer takes.
    ///
    /// More than the node may ever give is told as missing room too: whoever asks for that much
    /// learns that no wait brings it.
    fn refused<C>(&self, refused: Report<C>, bytes: u64) -> Report<RequestError> {
        let closed = matches!(
            refused.downcast_ref(),
            Some(AdmissionError::BudgetClosed { .. })
        );
        if closed {
            return refused.change_context(RequestError::Stopped);
        }
        let needed = self
            .kept_bytes()
            .checked_add(bytes)
            .assured("both follow from answers whose length has a fixed bound");
        refused.change_context(RequestError::NoRoom { needed })
    }
}

/// One request that asks about a statement.
#[derive(Clone)]
pub(crate) enum StatementQuestion {
    Submission {
        id: Uuid,
        submission: Submission,
        body: Bytes,
    },
    Status(StatementHandle),
}

/// What is kept of a finished statement's result.
#[cfg_attr(
    nervix_lint,
    nervix::context(recurring, reason = "the answer to every write is read through this")
)]
pub(crate) trait StatementOutput: Sized + Send + 'static {
    /// Reads the first part of the result.
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError>;

    /// Reads the rows of the result's next part.
    fn read_part(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError>;

    /// How many bytes this holds beside itself.
    fn held_bytes(&self) -> u64;
}

/// What an answer says about a statement.
#[derive(Debug)]
pub(crate) enum StatementNews<O> {
    Finished(FinishedStatement<O>),
    /// Snowflake has the statement and has not finished it.
    Running(StatementHandle),
    /// The statement ended and changed nothing.
    Failed(OutcomeCodes),
    /// Snowflake does not have the statement asked about, or no longer has it.
    Unknown,
}

/// A finished statement, of whose result further parts may still have to be read.
#[derive(Debug)]
pub(crate) struct FinishedStatement<O> {
    handle: StatementHandle,
    columns: usize,
    /// How many rows each part after the first holds, in order.
    further_parts: Vec<u64>,
    output: O,
}

/// A complete answer.
struct Answer {
    status: StatusCode,
    hint: Option<BackoffHint>,
    body: Vec<u8>,
}

/// The SQL API of one account, as one client speaks to it.
pub(crate) struct SqlApi {
    http: HttpClient,
    endpoint: Endpoint,
    credential: SnowflakeCredential,
    /// How long a connection may take to make. The HTTP client enforces it.
    connect: ConfiguredDeadline,
    executor: Executor,
    /// Test-only controllable UTC clock (milliseconds since Unix epoch) for verifying per-call
    /// token renewal and clock-error handling without sleeping.
    #[cfg(test)]
    test_clock_millis: Option<Arc<nervix_primitives::sync::atomic::AtomicI64>>,
}

impl SqlApi {
    pub(crate) fn new(
        http: HttpClient,
        endpoint: Endpoint,
        credential: SnowflakeCredential,
        connect: ConfiguredDeadline,
        executor: Executor,
    ) -> Self {
        Self {
            http,
            endpoint,
            credential,
            connect,
            executor,
            #[cfg(test)]
            test_clock_millis: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_clock(
        mut self,
        clock_millis: Arc<nervix_primitives::sync::atomic::AtomicI64>,
    ) -> Self {
        self.test_clock_millis = Some(clock_millis);
        self
    }

    fn utc_now(&self) -> Timestamp {
        #[cfg(test)]
        if let Some(clock) = &self.test_clock_millis {
            let millis = clock.load(nervix_primitives::sync::atomic::Ordering::Relaxed);
            return Timestamp::from_unix_nanos(millis.saturating_mul(1_000_000));
        }
        actual_utc_now()
    }

    /// Asks `question` and reads what Snowflake says about the statement.
    pub(crate) async fn ask<O: StatementOutput>(
        &self,
        question: &StatementQuestion,
        room: &mut AnswerRoom,
        time: &mut AttemptTime,
    ) -> error_stack::Result<StatementNews<O>, RequestError> {
        let news = match question {
            StatementQuestion::Submission {
                id,
                submission,
                body,
            } => {
                let address = self.endpoint.submit(*id, *submission);
                let request = self.http.post(address).body(body.clone());
                let purpose = "submitting the statement";
                let answer = self.exchange(request, purpose, room, time).await?;
                self.read(answer, room, |status, body| {
                    StatementNews::read(Question::Submission, status, body)
                })
                .await?
            }
            StatementQuestion::Status(handle) => {
                let request = self.http.get(self.endpoint.status(handle));
                let purpose = "reading the status of the statement";
                let answer = self.exchange(request, purpose, room, time).await?;
                let asked = handle.clone();
                self.read(answer, room, move |status, body| {
                    StatementNews::read(Question::Status(&asked), status, body)
                })
                .await?
            }
        };
        if let StatementNews::Finished(statement) = &news {
            room.keep(statement.held_bytes())?;
        }
        Ok(news)
    }

    /// Reads all that is left of a finished statement's result. `room` covers what this returns.
    pub(crate) async fn complete<O: StatementOutput>(
        &self,
        mut statement: FinishedStatement<O>,
        room: &mut AnswerRoom,
        time: &mut AttemptTime,
    ) -> error_stack::Result<O, RequestError> {
        let further_parts = statement.further_parts.len();
        for index in 0..further_parts {
            nervix_primitives::task::consume_budget().await;
            // The first part has the number 0 and came with the statement's answer.
            let number = index
                .checked_add(1)
                .assured("the parts are items of a list that is held in memory");
            let request = self.http.get(self.endpoint.part(&statement.handle, number));
            let purpose = "reading the result of the statement";
            let answer = self.exchange(request, purpose, room, time).await?;
            statement = self
                .read(answer, room, move |status, body| {
                    statement.read_further_part(index, status, body)?;
                    Ok(statement)
                })
                .await?;
            room.keep(statement.held_bytes())?;
        }
        Ok(statement.output)
    }

    /// Asks Snowflake to end a statement, which says nothing about what became of it.
    pub(crate) async fn cancel(
        &self,
        handle: &StatementHandle,
        room: &mut AnswerRoom,
        time: &mut AttemptTime,
    ) -> error_stack::Result<CancellationAnswer, RequestError> {
        let request = self.http.post(self.endpoint.cancel(handle));
        let purpose = "cancelling the statement";
        let answer = self.exchange(request, purpose, room, time).await?;
        self.read(answer, room, CancellationAnswer::read).await
    }

    /// Builds the `Authorization` and `X-Snowflake-Authorization-Token-Type` headers for one HTTP
    /// call. Key-pair credentials sign a fresh short-lived RS256 JWT on demand behind the data-path
    /// CPU semaphore using the node UTC clock owner.
    async fn authorization_headers(
        &self,
        room: &mut AnswerRoom,
    ) -> error_stack::Result<(HeaderValue, HeaderValue), RequestError> {
        match &self.credential {
            SnowflakeCredential::AccessToken(token) => {
                let bearer = Zeroizing::new(format!("Bearer {}", token.as_str()));
                let mut value = HeaderValue::from_str(&bearer)
                    .assured("a validated access token holds visible ASCII characters");
                value.set_sensitive(true);
                Ok((value, PROGRAMMATIC_ACCESS_TOKEN))
            }
            SnowflakeCredential::KeyPair(key_pair) => {
                let now = self.utc_now();
                let key_pair = Arc::clone(key_pair);
                let form = CpuForm::Behind(CpuSemaphore::DataPath);
                let ran = self
                    .executor
                    .run(form, room.lend(), move |charge, _cancellation| {
                        let signed = key_pair.sign_at(now);
                        (signed, charge)
                    })
                    .await;
                let (signed, charge) = ran.change_context(RequestError::Stopped)?;
                room.give_back(charge);
                let jwt = signed.change_context(RequestError::NotSigned)?;
                let bearer = Zeroizing::new(format!("Bearer {}", jwt.as_str()));
                let mut value = HeaderValue::from_str(&bearer)
                    .assured("a compact JWT holds visible ASCII characters");
                value.set_sensitive(true);
                Ok((value, KEYPAIR_JWT))
            }
        }
    }

    /// Sends `request`, signed, and reads its answer into `room`.
    async fn exchange(
        &self,
        request: RequestBuilder,
        purpose: &'static str,
        room: &mut AnswerRoom,
        time: &mut AttemptTime,
    ) -> error_stack::Result<Answer, RequestError> {
        let (authorization, token_type) = self.authorization_headers(room).await?;
        let request = request
            .header(AUTHORIZATION, authorization)
            .header(TOKEN_TYPE, token_type)
            .header(ACCEPT, JSON)
            .header(CONTENT_TYPE, JSON)
            .header(USER_AGENT, NERVIX);
        let response = match time.spend(purpose, request.send()).await {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => return Err(self.unanswered(error)),
            Err(elapsed) => return Err(elapsed.change_context(RequestError::OutOfTime)),
        };
        let status = response.status();
        let hint = BackoffHint::slow_down(status, response.headers(), self.utc_now());
        let mut body = BudgetedBuffer::with_limit(room.lend(), SNOWFLAKE_ANSWER_BYTES);
        let arrived = self.arrive(response, purpose, &mut body, room, time).await;
        // The room goes back whole, whatever arrived, for the next answer.
        let (body, charge) = body.into_parts_keeping_charge();
        room.give_back(charge);
        arrived?;
        Ok(Answer { status, hint, body })
    }

    /// Reads the body of `response` as it arrives into `body`, which `room` lent its charge.
    async fn arrive(
        &self,
        mut response: Response,
        purpose: &'static str,
        body: &mut BudgetedBuffer,
        room: &AnswerRoom,
        time: &mut AttemptTime,
    ) -> error_stack::Result<(), RequestError> {
        if response
            .content_length()
            .is_some_and(|announced| announced > SNOWFLAKE_ANSWER_BYTES)
        {
            return Err(Report::new(RequestError::Oversized {
                limit: SNOWFLAKE_ANSWER_BYTES,
            }));
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let chunk = match time.spend(purpose, response.chunk()).await {
                Ok(Ok(Some(chunk))) => chunk,
                Ok(Ok(None)) => return Ok(()),
                Ok(Err(error)) => return Err(self.unanswered(error)),
                Err(elapsed) => return Err(elapsed.change_context(RequestError::OutOfTime)),
            };
            let Err(refused) = body.try_extend_from_slice(&chunk) else {
                continue;
            };
            return Err(match refused.current_context() {
                BufferGrowthError::LimitExceeded(_) | BufferGrowthError::Unaddressable => refused
                    .change_context(RequestError::Oversized {
                        limit: SNOWFLAKE_ANSWER_BYTES,
                    }),
                BufferGrowthError::NotCharged => {
                    let arrived = body
                        .len()
                        .checked_add(chunk.len())
                        .assured("both are held in memory");
                    room.refused(refused, AnswerRoom::for_answer(arrived.arch_into()))
                }
            });
        }
    }

    /// Reads `answer` with `read`, where the node runs work of that size.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller's function only reads an answer held in memory")
    )]
    async fn read<T: Send + 'static>(
        &self,
        answer: Answer,
        room: &mut AnswerRoom,
        read: impl FnOnce(StatusCode, &[u8]) -> error_stack::Result<T, AnswerError> + Send + 'static,
    ) -> error_stack::Result<T, RequestError> {
        let Answer { status, hint, body } = answer;
        room.hold(body.len().arch_into())?;
        let form = CpuForm::BySize(CpuSemaphore::DataPath);
        let ran = self
            .executor
            .run(form, room.lend(), move |charge, _cancellation| {
                let read = read(status, &body);
                drop(body);
                (read, charge)
            })
            .await;
        let (read, charge) = ran.change_context(RequestError::Stopped)?;
        room.give_back(charge);
        match read {
            Ok(read) => Ok(read),
            Err(unclear) => {
                let failure = unclear.change_context(RequestError::NoOutcome);
                Err(match hint {
                    Some(hint) => failure.attach(hint),
                    None => failure,
                })
            }
        }
    }

    /// What an exchange that failed says of its request.
    fn unanswered(&self, error: reqwest::Error) -> Report<RequestError> {
        if !error.is_connect() {
            return Report::new(error.without_url()).change_context(RequestError::Interrupted);
        }
        // What the node's resolver found says more than the transport that asked it.
        if let Some(lookup) = DnsLookupError::find_in(&error) {
            return Report::new(lookup.clone()).change_context(RequestError::NotSent);
        }
        let late = error.is_timeout();
        let failure = Report::new(error.without_url());
        if late {
            let elapsed = self.connect.elapsed("connecting");
            return failure
                .change_context(elapsed)
                .change_context(RequestError::NotSent);
        }
        failure.change_context(RequestError::NotSent)
    }
}

impl<O: StatementOutput> FinishedStatement<O> {
    /// Keeps what is wanted of `result`. Where that cannot be read, the statement's handle is
    /// attached to the failure, as it is where the answer describes no result.
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        let handle = result.handle().clone();
        match O::read(result) {
            Ok(output) => Ok(Self {
                handle,
                columns: result.columns().len(),
                further_parts: result.parts().iter().skip(1).copied().collect(),
                output,
            }),
            Err(unclear) => Err(unclear.attach(handle)),
        }
    }

    pub(crate) fn handle(&self) -> &StatementHandle {
        &self.handle
    }

    /// Reads the part after the first that is at `index` among them.
    fn read_further_part(
        &mut self,
        index: usize,
        status: StatusCode,
        body: &[u8],
    ) -> error_stack::Result<(), AnswerError> {
        let rows =
            ResultRows::of_further_part(status, body, self.columns, self.further_parts[index])?;
        self.output.read_part(rows)
    }

    /// How many bytes this holds beside itself.
    fn held_bytes(&self) -> u64 {
        let mut held = HeldBytes::default();
        held.list(&self.further_parts);
        held.include(self.output.held_bytes());
        held.total()
    }
}

impl<O: StatementOutput> StatementNews<O> {
    fn read(
        question: Question<'_>,
        status: StatusCode,
        body: &[u8],
    ) -> error_stack::Result<Self, AnswerError> {
        Ok(match StatementAnswer::read(question, status, body)? {
            StatementAnswer::Finished(result) => Self::Finished(FinishedStatement::read(&result)?),
            StatementAnswer::Running(handle) => Self::Running(handle),
            StatementAnswer::Failed(codes) => Self::Failed(codes),
            StatementAnswer::Unknown => Self::Unknown,
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "service_tests.rs"]
mod tests;
