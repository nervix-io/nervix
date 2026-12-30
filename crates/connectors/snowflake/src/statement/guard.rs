//! The condition under which a statement may write: the table is still the one that was checked.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The lookup that reads what `INFORMATION_SCHEMA` says about a table, how each of its
//!   rows is read, and the condition that holds while it still says the same.
//! - **Depends on.** The nodes of a statement, and bound values for every name and number.
//! - **Must not know.** How values reach the table, or what follows when the condition fails.
//!
//! `LAST_DDL` changes with every change of a table's definition, so it also stands for what
//! `COLUMNS` cannot show, such as the element type of an array or the digits of an instant. The
//! facts of each written column are compared beside it, because Snowflake leaves `LAST_DDL` empty
//! for a table that nothing changed since it began to record it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the guard of a Snowflake insert")
)]

use sqlparser::ast::{Expr, Parens, Query, Statement};

use super::{
    BoundStatement, TableReference,
    nodes::{self, SelectParts},
};
use crate::sql_api::Binding;

/// The view that lists the tables of a database.
const TABLES: &str = "TABLES";
/// The view that lists the columns of a database's tables.
const COLUMNS: &str = "COLUMNS";
const TABLE_SCHEMA: &str = "TABLE_SCHEMA";
const TABLE_NAME: &str = "TABLE_NAME";
const TABLE_TYPE: &str = "TABLE_TYPE";
const LAST_DDL: &str = "LAST_DDL";
const COLUMN_NAME: &str = "COLUMN_NAME";
const DATA_TYPE: &str = "DATA_TYPE";
/// The numeric facts of a column, each of which is missing where the column's type has none.
const COLUMN_SIZES: [&str; 3] = [
    "NUMERIC_PRECISION",
    "NUMERIC_SCALE",
    "CHARACTER_MAXIMUM_LENGTH",
];
/// Whether Snowflake numbers the rows of a table in the column itself.
const IS_IDENTITY: &str = "IS_IDENTITY";
/// What [`IS_IDENTITY`] says of such a column.
const IDENTITY: &str = "YES";
/// The relation a lookup of the table reads.
const TABLE: &str = "T";
/// The relation a lookup of its columns reads.
const COLUMN: &str = "C";
/// The facts the guard compares the columns with.
const EXPECTED: &str = "EXPECTED";

/// What `INFORMATION_SCHEMA` said about a table when it was checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableFacts {
    pub(crate) table_type: String,
    /// When the definition last changed, in nanoseconds since the Unix epoch, where Snowflake
    /// recorded it.
    pub(crate) last_ddl: Option<i64>,
    pub(crate) columns: Vec<ColumnFacts>,
}

/// What `INFORMATION_SCHEMA.COLUMNS` said about one column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnFacts {
    pub(crate) name: String,
    pub(crate) data_type: String,
    /// The values of `NUMERIC_PRECISION`, `NUMERIC_SCALE` and `CHARACTER_MAXIMUM_LENGTH`.
    pub(crate) sizes: [Option<i64>; COLUMN_SIZES.len()],
}

/// How many columns the answer to [`facts_lookup`] has, which [`FactRow::of`] reads.
pub(crate) const FACT_COLUMNS: usize = 5 + COLUMN_SIZES.len();

/// One row of the answer to [`facts_lookup`]: what it says about the table, and about one of its
/// columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FactRow {
    pub(crate) table_type: String,
    pub(crate) last_ddl: Option<i64>,
    pub(crate) column: ColumnFacts,
    /// Whether Snowflake fills the column of a new row with the row's number.
    pub(crate) is_identity: bool,
}

impl FactRow {
    /// Reads the cells of a row, in the order the lookup asks for them, or returns nothing where
    /// one of them is missing or holds something else.
    pub(crate) fn of(cells: &[Option<&str>]) -> Option<Self> {
        let [
            Some(table_type),
            last_ddl,
            Some(name),
            Some(data_type),
            sizes @ ..,
            is_identity,
        ] = cells
        else {
            return None;
        };
        let mut read_sizes = [None; COLUMN_SIZES.len()];
        if sizes.len() != read_sizes.len() {
            return None;
        }
        for (read, size) in read_sizes.iter_mut().zip(sizes) {
            *read = Self::optional_integer(*size)?;
        }
        Some(Self {
            table_type: (*table_type).to_owned(),
            last_ddl: Self::optional_integer(*last_ddl)?,
            column: ColumnFacts {
                name: (*name).to_owned(),
                data_type: (*data_type).to_owned(),
                sizes: read_sizes,
            },
            is_identity: *is_identity == Some(IDENTITY),
        })
    }

    /// The integer in a cell that may hold none, or nothing where the cell holds something else.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a missing integer and a cell that holds none are two answers")
    )]
    fn optional_integer(cell: Option<&str>) -> Option<Option<i64>> {
        match cell {
            Some(digits) => digits.parse::<i64>().ok().map(Some),
            None => Some(None),
        }
    }
}

/// Reads the facts of `table`: one row for each of its columns, and none when the table does not
/// exist or the role may not see it.
pub(crate) fn facts_lookup(table: &TableReference) -> BoundStatement<'_> {
    let mut projection = vec![
        nodes::item(nodes::column(TABLE, TABLE_TYPE)),
        nodes::item(last_ddl()),
        nodes::item(nodes::column(COLUMN, COLUMN_NAME)),
        nodes::item(nodes::column(COLUMN, DATA_TYPE)),
    ];
    for size in COLUMN_SIZES {
        projection.push(nodes::item(nodes::column(COLUMN, size)));
    }
    projection.push(nodes::item(nodes::column(COLUMN, IS_IDENTITY)));
    let columns = nodes::join(
        nodes::relation(table.information_schema(COLUMNS), COLUMN),
        nodes::all(
            nodes::equal(
                nodes::column(COLUMN, TABLE_SCHEMA),
                nodes::column(TABLE, TABLE_SCHEMA),
            ),
            [nodes::equal(
                nodes::column(COLUMN, TABLE_NAME),
                nodes::column(TABLE, TABLE_NAME),
            )],
        ),
    );
    let mut bindings = Vec::new();
    let named = is_named(TABLE, table, &mut bindings);
    let lookup = nodes::select(SelectParts {
        projection,
        from: nodes::from(
            nodes::relation(table.information_schema(TABLES), TABLE),
            vec![columns],
        ),
        selection: Some(named),
        group_by: Vec::new(),
    });
    BoundStatement {
        tree: Statement::Query(Box::new(lookup)),
        bindings,
    }
}

/// The condition that `table` still has the definition `facts` describe, with the values it binds
/// added to `bindings`.
pub(super) fn unchanged<'a>(
    table: &'a TableReference,
    facts: &'a TableFacts,
    bindings: &mut Vec<Binding<'a>>,
) -> Expr {
    let same_table = nodes::exists(same_table(table, facts, bindings));
    let same_columns = nodes::equal(
        nodes::subquery(same_columns(table, facts, bindings)),
        nodes::integer(facts.columns.len()),
    );
    nodes::all(same_table, [same_columns])
}

/// A row while the table is of the same kind and nothing changed its definition.
fn same_table<'a>(
    table: &'a TableReference,
    facts: &'a TableFacts,
    bindings: &mut Vec<Binding<'a>>,
) -> Query {
    let named = is_named(TABLE, table, bindings);
    bindings.push(Binding::Text(&facts.table_type));
    let same_type = nodes::equal(nodes::column(TABLE, TABLE_TYPE), nodes::placeholder());
    let last_change = optional_integer(facts.last_ddl, bindings);
    let selection = nodes::all(named, [same_type, nodes::same(last_ddl(), last_change)]);
    nodes::select(SelectParts {
        projection: vec![nodes::item(nodes::integer(1))],
        from: nodes::from(
            nodes::relation(table.information_schema(TABLES), TABLE),
            Vec::new(),
        ),
        selection: Some(selection),
        group_by: Vec::new(),
    })
}

/// How many of the written columns still have the facts they were checked with.
fn same_columns<'a>(
    table: &'a TableReference,
    facts: &'a TableFacts,
    bindings: &mut Vec<Binding<'a>>,
) -> Query {
    let mut expected = Vec::with_capacity(facts.columns.len());
    for column in &facts.columns {
        bindings.push(Binding::Text(&column.name));
        bindings.push(Binding::Text(&column.data_type));
        let mut row = vec![nodes::placeholder(), nodes::placeholder()];
        for size in column.sizes {
            row.push(optional_integer(size, bindings));
        }
        expected.push(Parens::with_empty_span(row));
    }
    let mut names = vec![nodes::word(COLUMN_NAME), nodes::word(DATA_TYPE)];
    let mut sizes = Vec::with_capacity(COLUMN_SIZES.len());
    for size in COLUMN_SIZES {
        names.push(nodes::word(size));
        // A column of `VALUES` that holds no number at all has no numeric type of its own.
        sizes.push(nodes::same(
            nodes::column(COLUMN, size),
            nodes::cast(nodes::column(EXPECTED, size), nodes::whole_number()),
        ));
    }
    let same_facts = nodes::all(
        nodes::equal(
            nodes::column(COLUMN, COLUMN_NAME),
            nodes::column(EXPECTED, COLUMN_NAME),
        ),
        std::iter::once(nodes::equal(
            nodes::column(COLUMN, DATA_TYPE),
            nodes::column(EXPECTED, DATA_TYPE),
        ))
        .chain(sizes),
    );
    let expected = nodes::derived(nodes::values(expected), EXPECTED, names);
    let named = is_named(COLUMN, table, bindings);
    nodes::select(SelectParts {
        projection: vec![nodes::item(nodes::count_rows())],
        from: nodes::from(
            nodes::relation(table.information_schema(COLUMNS), COLUMN),
            vec![nodes::join(expected, same_facts)],
        ),
        selection: Some(named),
        group_by: Vec::new(),
    })
}

/// The condition that a row of `relation` is about `table`.
fn is_named<'a>(
    relation: &str,
    table: &'a TableReference,
    bindings: &mut Vec<Binding<'a>>,
) -> Expr {
    bindings.push(Binding::Text(&table.schema));
    bindings.push(Binding::Text(&table.table));
    nodes::all(
        nodes::equal(nodes::column(relation, TABLE_SCHEMA), nodes::placeholder()),
        [nodes::equal(
            nodes::column(relation, TABLE_NAME),
            nodes::placeholder(),
        )],
    )
}

/// When the table's definition last changed, as one whole number, so that nothing depends on the
/// format a session shows instants in.
fn last_ddl() -> Expr {
    nodes::call(
        "DATE_PART",
        vec![
            nodes::own_column("EPOCH_NANOSECOND"),
            nodes::column(TABLE, LAST_DDL),
        ],
    )
}

fn optional_integer(value: Option<i64>, bindings: &mut Vec<Binding<'_>>) -> Expr {
    match value {
        Some(value) => {
            bindings.push(Binding::Integer(i128::from(value)));
            nodes::placeholder()
        }
        None => nodes::null(),
    }
}
