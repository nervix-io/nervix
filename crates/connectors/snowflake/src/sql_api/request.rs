//! The body of a statement request.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The JSON object `POST /api/v2/statements` takes: one statement, the database, schema,
//!   warehouse and role it runs with, and its bound values, each under its number. The
//!   specification is "Body of the POST request to /api/v2/statements/" of the Snowflake SQL API's
//!   reference, version 2.
//! - **Depends on.** `serde_json`, and the text of a bound value.
//! - **Must not know.** SQL, how the request is sent, or how large it may be.
//!
//! The object leaves out `timeout`, so the account's own limit applies, and `parameters`, so one
//! request holds one statement, which is the API's default.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the request body of the Snowflake SQL API")
)]

use std::{fmt::Display, io};

use serde::{Serialize, Serializer, ser::SerializeStruct as _};

use super::Binding;

/// What a statement runs with. Every name is sent as it is written, and Snowflake reads each by its
/// case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StatementContext {
    pub(crate) database: String,
    pub(crate) schema: String,
    pub(crate) warehouse: String,
    pub(crate) role: String,
}

/// One statement to run, as the request that submits it carries it.
#[derive(Clone, Copy)]
pub(crate) struct StatementRequest<'a> {
    /// The text of exactly one SQL statement, with `?` for each bound value.
    pub(crate) statement: &'a dyn Display,
    pub(crate) context: &'a StatementContext,
    /// The bound values, the first placeholder's first.
    pub(crate) bindings: &'a [Binding<'a>],
}

impl StatementRequest<'_> {
    /// Writes the body, which is the same bytes every time for the same request.
    pub(crate) fn write_to(&self, writer: impl io::Write) -> serde_json::Result<()> {
        serde_json::to_writer(writer, self)
    }
}

impl Serialize for StatementRequest<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let StatementContext {
            database,
            schema,
            warehouse,
            role,
        } = self.context;
        let mut request = serializer.serialize_struct("StatementRequest", 6)?;
        request.serialize_field("statement", &StatementText(self.statement))?;
        request.serialize_field("database", database)?;
        request.serialize_field("schema", schema)?;
        request.serialize_field("warehouse", warehouse)?;
        request.serialize_field("role", role)?;
        if self.bindings.is_empty() {
            request.skip_field("bindings")?;
        } else {
            request.serialize_field("bindings", &NumberedBindings(self.bindings))?;
        }
        request.end()
    }
}

struct StatementText<'a>(&'a dyn Display);

impl Serialize for StatementText<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self.0)
    }
}

/// The bound values under their numbers, which count from 1. JSON writes a number that is a key as
/// text, which is how the API documents them.
struct NumberedBindings<'a>(&'a [Binding<'a>]);

impl Serialize for NumberedBindings<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map((1_usize..).zip(self.0))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use serde_json::json;

    use super::*;

    fn context() -> StatementContext {
        StatementContext {
            database: "TESTDB".to_owned(),
            schema: "TESTSCHEMA".to_owned(),
            warehouse: "TESTWH".to_owned(),
            role: "TESTROLE".to_owned(),
        }
    }

    fn body(request: StatementRequest<'_>) -> Vec<u8> {
        let mut body = Vec::new();
        request.write_to(&mut body).expect("the body is written");
        body
    }

    /// The request of the documentation's "Using bind variables in a statement", without the
    /// timeout it sets.
    #[test]
    fn the_documented_example_is_written() {
        let body = body(StatementRequest {
            statement: &"select * from T where c1=?",
            context: &context(),
            bindings: &[Binding::Integer(123)],
        });
        let read: serde_json::Value = serde_json::from_slice(&body).expect("the body is JSON");
        assert_eq!(
            read,
            json!({
                "statement": "select * from T where c1=?",
                "database": "TESTDB",
                "schema": "TESTSCHEMA",
                "warehouse": "TESTWH",
                "role": "TESTROLE",
                "bindings": {"1": {"type": "FIXED", "value": "123"}},
            })
        );
    }

    #[test]
    fn a_statement_without_values_has_no_bindings() {
        let body = body(StatementRequest {
            statement: &"SELECT 1",
            context: &context(),
            bindings: &[],
        });
        assert_eq!(
            String::from_utf8(body).expect("JSON is UTF-8"),
            r#"{"statement":"SELECT 1","database":"TESTDB","schema":"TESTSCHEMA","warehouse":"TESTWH","role":"TESTROLE"}"#
        );
    }

    #[test]
    fn bindings_are_numbered_in_order_past_nine() {
        let mut bindings = Vec::new();
        for value in 100..112 {
            bindings.push(Binding::Integer(value));
        }
        let body = body(StatementRequest {
            statement: &"SELECT 1",
            context: &context(),
            bindings: &bindings,
        });
        let read: serde_json::Value = serde_json::from_slice(&body).expect("the body is JSON");
        let read = read["bindings"]
            .as_object()
            .expect("bindings are an object");
        assert_eq!(read.len(), 12);
        for number in 1..=12 {
            assert_eq!(
                read[&number.to_string()],
                json!({"type": "FIXED", "value": (number + 99).to_string()})
            );
        }
    }

    #[test]
    fn text_is_escaped_as_json_wherever_it_stands() {
        let context = StatementContext {
            database: "a\"b\\".to_owned(),
            ..context()
        };
        let statement = "SELECT \"x\ty\" -- \u{1F600}\n";
        let body = body(StatementRequest {
            statement: &statement,
            context: &context,
            bindings: &[Binding::Text("\u{0}\u{7f}\"")],
        });
        let read: serde_json::Value = serde_json::from_slice(&body).expect("the body is JSON");
        assert_eq!(read["statement"], statement);
        assert_eq!(read["database"], "a\"b\\");
        assert_eq!(read["bindings"]["1"]["value"], "\u{0}\u{7f}\"");
    }
}
