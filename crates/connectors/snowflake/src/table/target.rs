//! Reads the definition of the table an emitter writes to, and checks that every mapped value can
//! be stored in it unchanged.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The three read-only lookups that check a table, what is kept of their answers, the
//!   rules a table, its columns and the client's user must meet, and how a lookup that failed or
//!   ruled the table out reads.
//! - **Depends on.** The statements and answers of the SQL API, Arrow's schema of the mapped
//!   values, and the contract's verification outcomes.
//! - **Must not know.** The rows of a write, when a table is checked, or what the host does while it
//!   cannot be used.
//!
//! The parameter `AUTOCOMMIT` is asked for first. The SQL API requires it to be on for every
//! statement, and no part of a table matters while it is off.
//!
//! `INFORMATION_SCHEMA` is read before `DESCRIBE TABLE`, because the guard of every insert compares
//! it, and `DESCRIBE TABLE` after it, because it alone shows a column's whole type. A definition that
//! changes between the two makes the guard fail, so nothing is written on a mixed view of a table.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the checked target of a Snowflake emitter")
)]

use std::{borrow::Cow, collections::BTreeMap};

use arrow_array::new_empty_array;
use arrow_schema::SchemaRef;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{EntityVerificationError, MissingExternalEntity};
use nervix_execution::{
    Attempt, CpuForm, CpuSemaphore, DataKind, Executor, GrowingCharge, INLINE_JOB_BYTES,
};
use nervix_models::ConnectorOutcome;
use nervix_primitives::time::uuid_v7;
use thiserror::Error;

use super::{
    encode::{EncodedRequest, StatementSource, encode},
    outcome::{Refusal, StatementFailure},
    values::ColumnValues,
};
use crate::{
    client::SnowflakeClient,
    held_bytes::HeldBytes,
    sql_api::{
        AnswerError, AnswerRoom, Contradiction, ResultRows, StatementOutput, StatementQuestion,
        StatementResult, Submission, Text,
    },
    statement::{
        AUTOCOMMIT, ColumnFacts, ColumnType, FACT_COLUMNS, FactRow, InsertColumn, InsertPlan,
        TableFacts, TableReference,
    },
};

/// The kind of entity a missing or unusable target names.
const TABLE: &str = "table";
/// What `INFORMATION_SCHEMA` calls a table that rows are inserted into.
const BASE_TABLE: &str = "BASE TABLE";
/// What `DESCRIBE TABLE` calls a column that stores what is written to it.
const STORED_COLUMN: &str = "COLUMN";
/// Why a table cannot take the mapped values, or could not be checked. A column's name is all that
/// it says of the table's definition.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum TargetError {
    #[error("AUTOCOMMIT is FALSE for the client's user, and the SQL API needs it to be TRUE")]
    AutocommitOff,
    #[error("it is no BASE TABLE, the kind of table rows are inserted into")]
    Kind,
    #[error("it has no column '{column}'")]
    MissingColumn { column: String },
    #[error("its column '{column}' is computed and takes no value")]
    ComputedColumn { column: String },
    /// What is wrong with the type is beneath.
    #[error("the type of its column '{column}' is not supported")]
    UnusableType { column: String },
    #[error("its column '{column}' is {column_type}, which does not take the type mapped to it")]
    OtherType {
        column: String,
        column_type: ColumnType,
    },
    #[error("its column '{column}' needs a value, and VALUES gives it none")]
    UnmappedColumn { column: String },
    /// How the statement reads back is beneath.
    #[error("one of its names cannot be written in a statement")]
    Name,
    #[error("its definition changed while it was read")]
    Changing,
    #[error("the node gave no memory to check it")]
    Memory,
}

impl TargetError {
    /// Whether the table or the user is ruled out, so that it takes the operator to change that.
    fn is_mismatch(&self) -> bool {
        match self {
            Self::AutocommitOff
            | Self::Kind
            | Self::MissingColumn { .. }
            | Self::ComputedColumn { .. }
            | Self::UnusableType { .. }
            | Self::OtherType { .. }
            | Self::UnmappedColumn { .. }
            | Self::Name => true,
            Self::Changing | Self::Memory => false,
        }
    }
}

/// The place of the column `name` in every row of a result. A lookup's result has a dozen columns at
/// most, and this looks for a few of them once.
fn place(columns: &[Cow<'_, str>], name: &str) -> error_stack::Result<usize, AnswerError> {
    match columns.iter().position(|column| column == name) {
        Some(place) => Ok(place),
        None => Err(contradictory(Contradiction::Column)),
    }
}

/// The text at `place` of a row, where the row has one there.
fn text<'a>(cells: &'a [Option<Text<'_>>], place: usize) -> Option<&'a str> {
    let Text(text) = cells.get(place)?.as_ref()?;
    Some(text.as_ref())
}

/// How the parameter `AUTOCOMMIT` is set for the statements of the client.
#[derive(Debug)]
struct Autocommit {
    is_on: bool,
}

impl Autocommit {
    /// What one row of `SHOW PARAMETERS` says about the parameter, unless it is about another one.
    fn of(key: Option<&str>, value: Option<&str>) -> Option<Self> {
        if key? != AUTOCOMMIT {
            return None;
        }
        let value = value?;
        let is_on = value.eq_ignore_ascii_case("true");
        let is_off = value.eq_ignore_ascii_case("false");
        (is_on || is_off).then_some(Self { is_on })
    }
}

impl StatementOutput for Autocommit {
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        let key = place(result.columns(), "key")?;
        let value = place(result.columns(), "value")?;
        // The name that was searched for is that of one parameter.
        if result.parts() != [1] {
            return Err(contradictory(Contradiction::Parameter));
        }
        let mut setting = None;
        result.first_rows().read(|cells| {
            setting = Self::of(text(cells, key), text(cells, value));
        })?;
        match setting {
            Some(setting) => Ok(setting),
            None => Err(contradictory(Contradiction::Parameter)),
        }
    }

    fn read_part(&mut self, _rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        Err(contradictory(Contradiction::Parameter))
    }

    fn held_bytes(&self) -> u64 {
        0
    }
}

/// What `INFORMATION_SCHEMA` says about each column of a table, and in each row about the table.
#[derive(Debug)]
struct TableColumns(Vec<FactRow>);

impl TableColumns {
    fn take(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        let mut unreadable = false;
        rows.read(|cells| {
            let mut texts = [None; FACT_COLUMNS];
            for (text, cell) in texts.iter_mut().zip(cells) {
                *text = cell.as_ref().map(|Text(cell)| cell.as_ref());
            }
            match FactRow::of(&texts) {
                Some(row) => self.0.push(row),
                None => unreadable = true,
            }
        })?;
        match unreadable {
            true => Err(contradictory(Contradiction::Value)),
            false => Ok(()),
        }
    }
}

impl StatementOutput for TableColumns {
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        if result.columns().len() != FACT_COLUMNS {
            return Err(contradictory(Contradiction::Column));
        }
        let mut columns = Self(Vec::new());
        columns.take(result.first_rows())?;
        Ok(columns)
    }

    fn read_part(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        self.take(rows)
    }

    fn held_bytes(&self) -> u64 {
        let mut held = HeldBytes::default();
        held.list(&self.0);
        for row in &self.0 {
            held.text(&row.table_type);
            held.text(&row.column.name);
            held.text(&row.column.data_type);
        }
        held.total()
    }
}

/// What `DESCRIBE TABLE` says about one column.
#[derive(Debug)]
struct DescribedColumn {
    name: String,
    /// The type as Snowflake writes it.
    data_type: String,
    /// Whether the column stores what is written to it, rather than computing its values.
    is_stored: bool,
    is_nullable: bool,
    has_default: bool,
}

/// Where the cells of `DESCRIBE TABLE` that are read stand in a row.
#[derive(Debug)]
struct DescribedPlaces {
    name: usize,
    data_type: usize,
    kind: usize,
    nullable: usize,
    default: usize,
}

impl DescribedPlaces {
    fn of(columns: &[Cow<'_, str>]) -> error_stack::Result<Self, AnswerError> {
        Ok(Self {
            name: place(columns, "name")?,
            data_type: place(columns, "type")?,
            kind: place(columns, "kind")?,
            nullable: place(columns, "null?")?,
            default: place(columns, "default")?,
        })
    }
}

/// What `DESCRIBE TABLE` says about a table, column by column.
#[derive(Debug)]
struct TableDescription {
    places: DescribedPlaces,
    columns: Vec<DescribedColumn>,
}

impl TableDescription {
    fn take(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        let mut unreadable = false;
        rows.read(|cells| match Self::column(&self.places, cells) {
            Some(column) => self.columns.push(column),
            None => unreadable = true,
        })?;
        match unreadable {
            true => Err(contradictory(Contradiction::Value)),
            false => Ok(()),
        }
    }

    fn column(places: &DescribedPlaces, cells: &[Option<Text<'_>>]) -> Option<DescribedColumn> {
        let is_nullable = match text(cells, places.nullable)? {
            "Y" => true,
            "N" => false,
            _ => return None,
        };
        Some(DescribedColumn {
            name: text(cells, places.name)?.to_owned(),
            data_type: text(cells, places.data_type)?.to_owned(),
            is_stored: text(cells, places.kind)? == STORED_COLUMN,
            is_nullable,
            has_default: text(cells, places.default).is_some(),
        })
    }
}

impl StatementOutput for TableDescription {
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        let mut description = Self {
            places: DescribedPlaces::of(result.columns())?,
            columns: Vec::new(),
        };
        description.take(result.first_rows())?;
        Ok(description)
    }

    fn read_part(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        self.take(rows)
    }

    fn held_bytes(&self) -> u64 {
        let mut held = HeldBytes::default();
        held.list(&self.columns);
        for column in &self.columns {
            held.text(&column.name);
            held.text(&column.data_type);
        }
        held.total()
    }
}

fn contradictory(contradiction: Contradiction) -> Report<AnswerError> {
    Report::new(AnswerError::Contradictory(contradiction))
}

/// Everything that was read of a table, beside the values mapped to it.
struct TargetCheck {
    table: TableReference,
    /// The mapped values' Arrow types under the names of the columns they are written to.
    mapped: SchemaRef,
    facts: TableColumns,
    description: TableDescription,
}

impl TargetCheck {
    /// The most bytes the check takes beside the insert it reads back: the columns by their names,
    /// and what the insert keeps of them, which together are smaller than both answers twice.
    fn held_bytes(&self) -> u64 {
        let mut held = HeldBytes::default();
        for answer in [self.facts.held_bytes(), self.description.held_bytes()] {
            held.include(answer);
            held.include(answer);
        }
        held.total()
    }

    /// The insert that writes the mapped values to the table, once nothing speaks against it.
    fn run(&self, charge: &mut GrowingCharge) -> error_stack::Result<InsertPlan, TargetError> {
        charge
            .grow_by(self.held_bytes())
            .change_context(TargetError::Memory)?;
        let Some(FactRow {
            table_type,
            last_ddl,
            ..
        }) = self.facts.0.first()
        else {
            return Err(Report::new(TargetError::Changing));
        };
        if table_type != BASE_TABLE {
            return Err(Report::new(TargetError::Kind));
        }
        let mut facts = BTreeMap::new();
        for row in &self.facts.0 {
            facts.insert(row.column.name.as_str(), row);
        }
        let mut described = BTreeMap::new();
        for column in &self.description.columns {
            described.insert(column.name.as_str(), column);
        }
        let mut column_facts: Vec<ColumnFacts> = Vec::with_capacity(self.mapped.fields().len());
        let mut columns = Vec::with_capacity(self.mapped.fields().len());
        for field in self.mapped.fields() {
            let name = field.name().as_str();
            let (described, facts) = match (described.remove(name), facts.get(name)) {
                (Some(described), Some(facts)) => (described, facts),
                (None, None) => {
                    return Err(Report::new(TargetError::MissingColumn {
                        column: name.to_owned(),
                    }));
                }
                // Only one of the two lookups shows the column.
                (Some(_), None) | (None, Some(_)) => {
                    return Err(Report::new(TargetError::Changing));
                }
            };
            if !described.is_stored {
                return Err(Report::new(TargetError::ComputedColumn {
                    column: name.to_owned(),
                }));
            }
            let column_type = ColumnType::read(&described.data_type).change_context_lazy(|| {
                TargetError::UnusableType {
                    column: name.to_owned(),
                }
            })?;
            let values = new_empty_array(field.data_type());
            if ColumnValues::pair(values.as_ref(), &column_type).is_none() {
                return Err(Report::new(TargetError::OtherType {
                    column: name.to_owned(),
                    column_type,
                }));
            }
            column_facts.push(facts.column.clone());
            columns.push(InsertColumn {
                name: name.to_owned(),
                column_type,
                is_required: !described.is_nullable,
            });
        }
        // What is left takes no mapped value, so the table itself must be able to fill it.
        for column in described.values() {
            let Some(facts) = facts.get(column.name.as_str()) else {
                return Err(Report::new(TargetError::Changing));
            };
            let is_filled =
                !column.is_stored || column.is_nullable || column.has_default || facts.is_identity;
            if !is_filled {
                return Err(Report::new(TargetError::UnmappedColumn {
                    column: column.name.clone(),
                }));
            }
        }
        let facts = TableFacts {
            table_type: table_type.clone(),
            last_ddl: *last_ddl,
            columns: column_facts,
        };
        let plan = InsertPlan::new(self.table.clone(), facts, columns);
        charge
            .grow_by(plan.text_check_bytes())
            .change_context(TargetError::Memory)?;
        plan.check_text().change_context(TargetError::Name)?;
        Ok(plan)
    }
}

/// One check of a table, which draws all of its memory from one allowance.
pub(super) struct TargetLookup<'a> {
    pub(super) client: &'a SnowflakeClient,
    pub(super) table: &'a TableReference,
    pub(super) allowance: Executor,
}

/// What a lookup gave, and the memory it is held in.
struct LookedUp<O> {
    output: O,
    room: AnswerRoom,
}

impl TargetLookup<'_> {
    /// The insert that writes values of the types `mapped` has to the table as it is now.
    pub(super) async fn check(
        &self,
        mapped: &SchemaRef,
    ) -> error_stack::Result<InsertPlan, EntityVerificationError> {
        let is_committed = {
            let autocommit = self.ask::<Autocommit>(StatementSource::Autocommit).await?;
            autocommit.output.is_on
        };
        if !is_committed {
            return Err(self.unusable(Report::new(TargetError::AutocommitOff)));
        }
        let facts = StatementSource::Facts(self.table.clone());
        let facts = self.ask::<TableColumns>(facts).await?;
        if facts.output.0.is_empty() {
            // Snowflake shows a table the role has no grant on the same way, as nothing.
            let missing = MissingExternalEntity {
                kind: TABLE,
                name: self.table.table.clone(),
            };
            return Err(Report::new(EntityVerificationError::Missing(missing)));
        }
        let description = StatementSource::Description(self.table.clone());
        let description = self.ask::<TableDescription>(description).await?;
        let check = TargetCheck {
            table: self.table.clone(),
            mapped: SchemaRef::clone(mapped),
            facts: facts.output,
            description: description.output,
        };
        let checked = self
            .allowance
            .run_growing(
                CpuForm::BySize(CpuSemaphore::DataPath),
                DataKind::Emitting,
                INLINE_JOB_BYTES,
                check,
                |check, charge, _cancellation| {
                    let checked = check.run(&mut GrowingCharge::new(charge));
                    Attempt::of(checked, check)
                },
            )
            .await;
        // The answers keep their memory until the check has read them.
        drop((facts.room, description.room));
        match checked {
            Ok(Ok(plan)) => Ok(plan),
            Ok(Err(unusable)) => Err(self.unusable(unusable)),
            Err(failure) => Err(self.unusable(failure.change_context(TargetError::Memory))),
        }
    }

    /// How a check reads that found the table unusable, or that could not be made.
    fn unusable(&self, error: Report<TargetError>) -> Report<EntityVerificationError> {
        let verified = match error.current_context().is_mismatch() {
            true => EntityVerificationError::Incompatible {
                kind: TABLE,
                name: self.table.table.clone(),
            },
            false => unavailable(self.table),
        };
        error.change_context(verified)
    }

    /// Runs the statement of `source` and reads its whole result.
    async fn ask<O: StatementOutput>(
        &self,
        source: StatementSource,
    ) -> error_stack::Result<LookedUp<O>, EntityVerificationError> {
        let context = &self.client.context;
        let EncodedRequest { body, mut room, .. } =
            encode(&self.allowance, source, context, INLINE_JOB_BYTES)
                .await
                .change_context_lazy(|| unavailable(self.table))?;
        let question = StatementQuestion::Submission {
            // A lookup changes nothing, so every attempt at one is a statement of its own.
            id: uuid_v7(),
            submission: Submission::First,
            body,
        };
        let mut handle = None;
        let end = self
            .client
            .statements
            .run(question, &mut handle, &mut room)
            .await;
        match StatementFailure::or_output(end) {
            Ok(output) => Ok(LookedUp { output, room }),
            Err(failure) => Err(self.failed(failure)),
        }
    }

    /// How a lookup that Snowflake did not answer with a result reads: refused where it takes the
    /// operator to change that, and undecided otherwise.
    fn failed(&self, failure: Report<StatementFailure>) -> Report<EntityVerificationError> {
        let mut verified = unavailable(self.table);
        let mut code = None;
        if let Some(refusal) = Refusal::beneath(&failure) {
            code = refusal.external_code();
            if refusal.outcome() == ConnectorOutcome::Misconfiguration {
                verified = EntityVerificationError::Refused {
                    kind: TABLE,
                    name: self.table.table.clone(),
                };
            }
        }
        let failure = failure.change_context(verified);
        match code {
            Some(code) => failure.attach(code),
            None => failure,
        }
    }
}

/// The outcome of a lookup that neither found `table` usable nor ruled it out.
pub(super) fn unavailable(table: &TableReference) -> EntityVerificationError {
    EntityVerificationError::Unavailable {
        kind: TABLE,
        name: table.table.clone(),
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "target_tests.rs"]
mod tests;
