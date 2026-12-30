//! The SQL statements a Snowflake emitter sends.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The syntax tree of every statement, the values bound to its placeholders in the
//!   order they are written, and the check that the text sent is that one statement and no other.
//! - **Depends on.** `sqlparser`, which writes every statement's text and reads it back.
//! - **Must not know.** Arrow, HTTP, when a statement is sent, or what its answer means for a write.
//!
//! Every name a user chooses becomes an identifier of the tree or a bound value, and every value of
//! a row is bound. No statement text is put together here.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the SQL statements of the Snowflake connector")
)]

mod column_type;
mod guard;
mod insert;
mod memory;
mod nodes;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod text_properties;

use error_stack::{Report, ResultExt as _};
use sqlparser::{
    ast::{DescribeAlias, Ident, ObjectName, Statement},
    dialect::SnowflakeDialect,
    parser::{Parser, ParserError},
};
use thiserror::Error;

pub(crate) use self::{
    column_type::ColumnType,
    guard::{ColumnFacts, FACT_COLUMNS, FactRow, TableFacts, facts_lookup},
    insert::{InsertColumn, InsertPlan, RowInsert},
};
use crate::sql_api::Binding;

/// How many types, queries or expressions inside one another the library reads before it refuses a
/// text. A deeper text would need more stack than a node's threads are sure to have.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "adopts DEFAULT_REMAINING_DEPTH of sqlparser 0.64.0, the library's own default"
    )
)]
const READ_DEPTH: usize = 50;

/// The parameter that has every statement commit what it wrote. An account, a user and a session
/// can each set it.
pub(crate) const AUTOCOMMIT: &str = "AUTOCOMMIT";

/// Asks how [`AUTOCOMMIT`] is set for the statements of the client. Of `SHOW PARAMETERS` the library
/// knows only that words follow `SHOW`, so the text the parameter is searched by is one of them.
pub(crate) fn autocommit_lookup() -> BoundStatement<'static> {
    BoundStatement {
        tree: Statement::ShowVariable {
            variable: vec![
                nodes::word("PARAMETERS"),
                nodes::word("LIKE"),
                Ident::with_quote('\'', AUTOCOMMIT),
                nodes::word("IN"),
                nodes::word("SESSION"),
            ],
        },
        bindings: Vec::new(),
    }
}

/// A reader of `text` that follows it no deeper than [`READ_DEPTH`].
fn reader_of<'a>(dialect: &'a SnowflakeDialect, text: &str) -> Result<Parser<'a>, ParserError> {
    Parser::new(dialect)
        .with_recursion_limit(READ_DEPTH)
        .try_with_sql(text)
}

/// A table by its exact names, each of which stands for itself whatever its letters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableReference {
    pub(crate) database: String,
    pub(crate) schema: String,
    pub(crate) table: String,
}

impl TableReference {
    fn name(&self) -> ObjectName {
        ObjectName::from(vec![
            nodes::exact(&self.database),
            nodes::exact(&self.schema),
            nodes::exact(&self.table),
        ])
    }

    /// The view `view` that describes this table's database.
    fn information_schema(&self, view: &str) -> ObjectName {
        ObjectName::from(vec![
            nodes::exact(&self.database),
            nodes::word("INFORMATION_SCHEMA"),
            nodes::word(view),
        ])
    }

    /// Reads the type of every column as Snowflake declares it, which is the one read-only answer
    /// that shows the element type of an array and the digits of an instant.
    pub(crate) fn description(&self) -> BoundStatement<'static> {
        BoundStatement {
            tree: Statement::ExplainTable {
                describe_alias: DescribeAlias::Describe,
                hive_format: None,
                has_table_keyword: true,
                table_name: self.name(),
            },
            bindings: Vec::new(),
        }
    }
}

/// Why the text of a statement does not say what its tree says.
#[derive(Debug, Error)]
pub(crate) enum StatementTextError {
    #[error("the text written for a Snowflake statement could not be read back")]
    Unreadable,
    /// A name holds characters the SQL library writes as other characters, or that end the name.
    #[error("the text written for a Snowflake statement reads back as another one")]
    Changed,
}

/// One statement and the values of its placeholders, the first placeholder's first.
///
/// `Debug` counts the bound values and never shows the statement, whose names are the user's.
pub(crate) struct BoundStatement<'a> {
    tree: Statement,
    bindings: Vec<Binding<'a>>,
}

impl std::fmt::Debug for BoundStatement<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BoundStatement")
            .field("bindings", &self.bindings.len())
            .finish_non_exhaustive()
    }
}

impl<'a> BoundStatement<'a> {
    /// The statement, whose `Display` is the text that is sent.
    pub(crate) fn tree(&self) -> &Statement {
        &self.tree
    }

    pub(crate) fn bindings(&self) -> &[Binding<'a>] {
        &self.bindings
    }

    /// Reads the statement's own text back and holds it to exactly one statement, the same one.
    fn check_text(&self) -> error_stack::Result<(), StatementTextError> {
        let read = reader_of(&SnowflakeDialect {}, &self.tree.to_string())
            .and_then(|mut reader| reader.parse_statements())
            .change_context(StatementTextError::Unreadable)?;
        match read.as_slice() {
            [only] if *only == self.tree => Ok(()),
            _ => Err(Report::new(StatementTextError::Changed)),
        }
    }
}
