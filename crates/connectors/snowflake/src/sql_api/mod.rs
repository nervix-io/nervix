//! The Snowflake SQL API, version 2, as far as this connector speaks it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Every byte exchanged with the API: the addresses of an account's statements, the body
//!   of a statement request with its bound values, and what each answer says. The specification is
//!   the "Snowflake SQL API" chapter of Snowflake's developer guide with its reference, and the
//!   OpenAPI description Snowflake publishes for it.
//! - **Depends on.** `reqwest` for HTTP, `serde_json` for JSON, `url` for addresses,
//!   `data-encoding` and `ryu` for the text of bytes and floats, the connector contract's deadlines
//!   and back-off hints, and the node's bounded executor.
//! - **Must not know.** Which SQL a statement holds, which rows it carries, when a request is
//!   repeated, or what an outcome means for a row.
//!
//! Its scope is version 2 of the API and four requests: submitting one statement, reading its
//! status, reading a part of its result, and asking to end it. Several statements in one request,
//! any other version and any other request are not part of it, and an answer the API does not
//! document is a typed error.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the Snowflake SQL API")
)]

mod answer;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod answer_properties;
mod binding;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod description_tests;
mod endpoint;
mod request;
mod run;
mod service;

pub(crate) use self::{
    answer::{
        AnswerError, CancellationAnswer, Contradiction, OutcomeCodes, Question, ResultRows,
        StatementAnswer, StatementHandle, StatementResult, Text,
    },
    binding::Binding,
    endpoint::{Endpoint, Submission},
    request::{StatementContext, StatementRequest},
    run::{StatementEnd, StatementRunner},
    service::{
        AnswerRoom, RequestError, SqlApi, StatementNews, StatementOutput, StatementQuestion,
    },
};
