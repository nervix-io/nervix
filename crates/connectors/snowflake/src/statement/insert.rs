//! The insert that appends one write's rows, and does nothing once the table has changed.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The one statement a write is made of: its rows and list elements as bound `VALUES`,
//!   the typed projection that turns them into the column types of the table, and the guard.
//! - **Depends on.** The nodes of a statement, the types of the table's columns, and bound values.
//! - **Must not know.** Arrow, which rows belong together, or how large a request may be.
//!
//! ```sql
//! INSERT INTO "LAB"."PUBLIC"."Measurements" ("Device", "Values")
//! WITH LIST_1_LEVEL_1 AS (
//!        SELECT ROW_ID, POSITION_1, CAST(LEAF AS FLOAT) AS ITEM
//!        FROM (VALUES (0, 0, ?), (0, 1, ?)) AS LEAVES (ROW_ID, POSITION_1, LEAF)),
//!      LIST_1 AS (
//!        SELECT ROW_ID, COALESCE(ARRAY_AGG(ITEM) WITHIN GROUP (ORDER BY POSITION_1), ARRAY_CONSTRUCT()) AS ITEM
//!        FROM LIST_1_LEVEL_1 GROUP BY ROW_ID)
//! SELECT CAST(INPUT.VALUE_1 AS NUMBER(19, 0)), CAST(LIST_1.ITEM AS ARRAY(FLOAT NOT NULL))
//! FROM (VALUES (0, ?), (1, ?)) AS INPUT (ROW_ID, VALUE_1)
//! LEFT JOIN LIST_1 ON LIST_1.ROW_ID = INPUT.ROW_ID
//! WHERE <the table is still the one that was checked>
//! ```
//!
//! `VALUES` holds constants only, so a list cannot be written inside it. Each element of a list is
//! a row of its own instead, with the numbers of the row and the positions it belongs to, and the
//! statement puts the lists together, the innermost first. Every level is a step of its own that
//! reads the one before it, so the queries of deep lists do not nest. A list that is empty leaves
//! one row without an element, at the level that is empty. A missing list leaves no row, so the
//! join gives it `NULL`.
//!
//! The rows a write appends do not decide the guard, so the insert writes all of them or none.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the insert statement of a Snowflake write")
)]

use meticulous::OptionExt as _;
use sqlparser::ast::{
    Cte, DataType, Expr, Ident, Insert, ObjectName, Parens, Query, SelectItem, Statement,
    TableObject, helpers::attached_token::AttachedToken,
};

use super::{
    BoundStatement, ColumnType, StatementTextError, TableFacts, TableReference, guard,
    nodes::{self, SelectParts},
};
use crate::sql_api::Binding;

/// The relation of the write's rows.
const INPUT: &str = "INPUT";
/// The number of a row within the statement, which the elements of its lists repeat.
const ROW_ID: &str = "ROW_ID";
/// The relation of a list column's elements.
const LEAVES: &str = "LEAVES";
/// An element as it is bound.
const LEAF: &str = "LEAF";
/// An element, or a whole list, in its own type.
const ITEM: &str = "ITEM";

/// A column a write fills, with its type in the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InsertColumn {
    pub(crate) name: String,
    pub(crate) column_type: ColumnType,
    /// Whether the table takes no row without a value in it.
    pub(crate) is_required: bool,
}

/// Where the statement takes the values of a column from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnSource {
    /// The column of `INPUT` with this number, counted from 0.
    Value(usize),
    /// The relation of the list column with this number, counted from 0.
    List(usize),
}

/// Every insert into one checked table: what stays the same whatever rows a write has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InsertPlan {
    table: TableReference,
    facts: TableFacts,
    columns: Vec<InsertColumn>,
}

impl InsertPlan {
    /// The insert into `table`, which `facts` describe, that fills `columns`.
    pub(crate) fn new(
        table: TableReference,
        facts: TableFacts,
        columns: Vec<InsertColumn>,
    ) -> Self {
        Self {
            table,
            facts,
            columns,
        }
    }

    pub(crate) fn columns(&self) -> &[InsertColumn] {
        &self.columns
    }

    /// How many lists lie inside one another in the column that nests the most.
    pub(crate) fn deepest_list(&self) -> usize {
        let mut deepest = 0;
        for column in &self.columns {
            let (_, levels) = column.column_type.innermost();
            deepest = levels.max(deepest);
        }
        deepest
    }

    /// Reads the text of an insert back and holds it to exactly one statement, the same one.
    ///
    /// Two inserts of a plan differ only in how many constants and placeholders their `VALUES`
    /// hold, so an insert of one row, with one element in each list, answers for all of them.
    pub(crate) fn check_text(&self) -> error_stack::Result<(), StatementTextError> {
        // What is bound is no part of the text.
        let bound = || Some(Binding::Boolean(true));
        let mut values = Vec::with_capacity(self.columns.len());
        let mut depths = Vec::new();
        for (column, source) in self.sources() {
            match source {
                ColumnSource::Value(_) => values.push(bound()),
                ColumnSource::List(_) => depths.push(column.column_type.innermost().1),
            }
        }
        let mut insert = RowInsert::begin(self, 1);
        let row = insert.push_row(values);
        for (list, depth) in depths.into_iter().enumerate() {
            insert.push_element(list, row, &vec![0; depth], bound());
        }
        insert.finish().check_text()
    }

    /// Each column with the place its values come from: the columns of `INPUT` and the lists are
    /// numbered apart, both in column order.
    fn sources(&self) -> impl Iterator<Item = (&InsertColumn, ColumnSource)> {
        let mut values = 0..;
        let mut lists = 0..;
        self.columns.iter().map(move |column| {
            let source = match column.column_type {
                ColumnType::Array { .. } => ColumnSource::List(next(&mut lists)),
                _ => ColumnSource::Value(next(&mut values)),
            };
            (column, source)
        })
    }
}

fn next(numbers: &mut std::ops::RangeFrom<usize>) -> usize {
    numbers
        .next()
        .assured("a table has far fewer columns than a usize counts")
}

/// The rows of a `VALUES` and the values bound in them, in the order they are written.
#[derive(Debug, Default)]
struct BoundRows<'a> {
    rows: Vec<Parens<Vec<Expr>>>,
    bindings: Vec<Binding<'a>>,
}

impl<'a> BoundRows<'a> {
    fn with_capacity(rows: usize) -> Self {
        Self {
            rows: Vec::with_capacity(rows),
            bindings: Vec::with_capacity(rows),
        }
    }

    /// The expression that stands for `value`: a placeholder, or `NULL` for a missing one.
    fn bind(&mut self, value: Option<Binding<'a>>) -> Expr {
        match value {
            Some(value) => {
                self.bindings.push(value);
                nodes::placeholder()
            }
            None => nodes::null(),
        }
    }

    fn push(&mut self, row: Vec<Expr>) {
        self.rows.push(Parens::with_empty_span(row));
    }
}

/// The elements of one list column, each in a row of its own.
#[derive(Debug)]
struct ListRows<'a> {
    /// How many levels of lists lie above an element.
    depth: usize,
    elements: BoundRows<'a>,
}

/// The number of a row within its statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RowNumber(usize);

/// An insert while its rows are added.
#[derive(Debug)]
pub(crate) struct RowInsert<'a> {
    plan: &'a InsertPlan,
    input: BoundRows<'a>,
    /// The list columns, in column order.
    lists: Vec<ListRows<'a>>,
}

impl<'a> RowInsert<'a> {
    /// An insert that will take `rows` rows.
    pub(crate) fn begin(plan: &'a InsertPlan, rows: usize) -> Self {
        let mut lists = Vec::new();
        for (column, source) in plan.sources() {
            if let ColumnSource::List(_) = source {
                lists.push(ListRows {
                    depth: column.column_type.innermost().1,
                    elements: BoundRows::with_capacity(rows),
                });
            }
        }
        Self {
            plan,
            input: BoundRows::with_capacity(rows),
            lists,
        }
    }

    /// Adds a row with the value of each column that is no list, in column order.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller hands over the values of one row it holds")
    )]
    pub(crate) fn push_row(
        &mut self,
        values: impl IntoIterator<Item = Option<Binding<'a>>>,
    ) -> RowNumber {
        let number = self.input.rows.len();
        let mut row = Vec::with_capacity(self.plan.columns.len());
        if !self.lists.is_empty() {
            row.push(nodes::integer(number));
        }
        for value in values {
            let value = self.input.bind(value);
            row.push(value);
        }
        self.input.push(row);
        RowNumber(number)
    }

    /// Adds an element of the list column `list`, counted from 0 among the list columns, to the row
    /// `row`. `positions` lead to the element from the outermost list inward. Without an `element`,
    /// the list they lead to is empty, and they are fewer than the levels of the column.
    pub(crate) fn push_element(
        &mut self,
        list: usize,
        row: RowNumber,
        positions: &[usize],
        element: Option<Binding<'a>>,
    ) {
        let ListRows { depth, elements } = &mut self.lists[list];
        let depth = *depth;
        // The row, a position for each level, and the element.
        let width = depth
            .checked_add(2)
            .assured("a type held in memory has far fewer levels than a usize counts");
        let mut cells = Vec::with_capacity(width);
        cells.push(nodes::integer(row.0));
        for level in 0..depth {
            cells.push(match positions.get(level) {
                Some(position) => nodes::integer(*position),
                None => nodes::null(),
            });
        }
        let element = elements.bind(element);
        cells.push(element);
        elements.push(cells);
    }

    /// Gives every list column a row of elements, because `VALUES` takes no less than one. Where no
    /// row has a list, it is that of an empty list in the row after the last one, which joins none.
    fn fill_unused_lists(&mut self) {
        let after_the_last = RowNumber(self.input.rows.len());
        for list in 0..self.lists.len() {
            if self.lists[list].elements.rows.is_empty() {
                self.push_element(list, after_the_last, &[], None);
            }
        }
    }

    /// The finished statement. Its bound values are in the order their placeholders are written:
    /// the elements of each list, the rows, and the guard.
    pub(crate) fn finish(mut self) -> BoundStatement<'a> {
        self.fill_unused_lists();
        let plan = self.plan;
        let mut input = self.input;
        let mut bindings = Vec::new();
        let mut steps = Vec::new();
        let mut joins = Vec::with_capacity(self.lists.len());
        let mut projection = Vec::with_capacity(plan.columns.len());
        let mut input_columns = Vec::with_capacity(plan.columns.len());
        if !self.lists.is_empty() {
            input_columns.push(nodes::word(ROW_ID));
        }
        let mut lists = self.lists.into_iter();
        for (column, source) in plan.sources() {
            let value = match source {
                ColumnSource::Value(number) => {
                    let name = numbered("VALUE", number);
                    let value = typed(&column.column_type, nodes::column(INPUT, &name));
                    input_columns.push(nodes::word(&name));
                    value
                }
                ColumnSource::List(number) => {
                    let name = numbered("LIST", number);
                    let ListRows { mut elements, .. } = lists
                        .next()
                        .assured("begin opened one relation for every list column");
                    bindings.append(&mut elements.bindings);
                    add_list_steps(&name, &column.column_type, elements.rows, &mut steps);
                    joins.push(nodes::left_join(
                        nodes::result_of(&name),
                        nodes::equal(nodes::column(&name, ROW_ID), nodes::column(INPUT, ROW_ID)),
                    ));
                    nodes::cast(nodes::column(&name, ITEM), column.column_type.data_type())
                }
            };
            projection.push(nodes::item(value));
        }
        bindings.append(&mut input.bindings);
        let unchanged = guard::unchanged(&plan.table, &plan.facts, &mut bindings);
        let rows = nodes::select(SelectParts {
            projection,
            from: nodes::from(
                nodes::derived(nodes::values(input.rows), INPUT, input_columns),
                joins,
            ),
            selection: Some(unchanged),
            group_by: Vec::new(),
        });
        let mut columns = Vec::with_capacity(plan.columns.len());
        for column in &plan.columns {
            columns.push(ObjectName::from(vec![nodes::exact(&column.name)]));
        }
        BoundStatement {
            tree: insert_into(plan.table.name(), columns, nodes::after(steps, rows)),
            bindings,
        }
    }
}

/// The name of the column or relation with this number, which counts from 0 while names count
/// from 1.
fn numbered(kind: &str, number: usize) -> String {
    let number = number
        .checked_add(1)
        .assured("it numbers columns or levels that are held in memory");
    format!("{kind}_{number}")
}

/// The value bound as `bound` in the type of its column. A text is cast without the length of its
/// column: the insert itself refuses one that is too long, with the code Snowflake has for that. The
/// digits of bytes are read as hexadecimal by name, whatever format the session prefers.
fn typed(column_type: &ColumnType, bound: Expr) -> Expr {
    match column_type {
        ColumnType::Text { .. } => nodes::cast(bound, DataType::Varchar(None)),
        ColumnType::Binary { .. } => nodes::call("TO_BINARY", vec![bound, nodes::text("HEX")]),
        ColumnType::Boolean
        | ColumnType::Number { .. }
        | ColumnType::Double
        | ColumnType::Instant { .. }
        | ColumnType::Array { .. } => nodes::cast(bound, column_type.data_type()),
    }
}

/// Adds the steps that put the lists of a column together from the rows of their elements. The
/// last one is called `name` and returns one row for each input row that has a list, with the list
/// as `ITEM`.
fn add_list_steps(
    name: &str,
    column_type: &ColumnType,
    elements: Vec<Parens<Vec<Expr>>>,
    steps: &mut Vec<Cte>,
) {
    let (leaf, depth) = column_type.innermost();
    let mut names = vec![nodes::word(ROW_ID)];
    for level in 0..depth {
        names.push(position(level));
    }
    let mut typed_elements = columns_of(&names);
    typed_elements.push(nodes::named_item(
        typed(leaf, nodes::own_column(LEAF)),
        ITEM,
    ));
    let mut element_columns = names.clone();
    element_columns.push(nodes::word(LEAF));
    let typed_elements = nodes::select(SelectParts {
        projection: typed_elements,
        from: nodes::from(
            nodes::derived(nodes::values(elements), LEAVES, element_columns),
            Vec::new(),
        ),
        selection: None,
        group_by: Vec::new(),
    });
    let mut items = level_step(name, depth);
    steps.push(nodes::step(&items, typed_elements));
    // The innermost lists are put together first. Each step leaves the level above it one item for
    // every list, until the row alone is left.
    for level in (0..depth).rev() {
        // What is left are the row and the levels above this one.
        names.pop();
        // An aggregate over nothing but missing items is the empty list.
        let list = nodes::call(
            "COALESCE",
            vec![
                nodes::ordered_aggregate(
                    "ARRAY_AGG",
                    nodes::own_column(ITEM),
                    Expr::Identifier(position(level)),
                ),
                nodes::call("ARRAY_CONSTRUCT", Vec::new()),
            ],
        );
        let item = match level.checked_sub(1) {
            // The row that stands for an empty list above has no position at this level, and gives
            // that list no item.
            Some(above) => nodes::case_when(
                nodes::is_null(Expr::Identifier(position(above))),
                nodes::null(),
                list,
            ),
            None => list,
        };
        let mut projection = columns_of(&names);
        projection.push(nodes::named_item(item, ITEM));
        let mut group_by = Vec::with_capacity(names.len());
        for name in &names {
            group_by.push(Expr::Identifier(name.clone()));
        }
        let lists = nodes::select(SelectParts {
            projection,
            from: nodes::from(nodes::result_of(&items), Vec::new()),
            selection: None,
            group_by,
        });
        items = level_step(name, level);
        steps.push(nodes::step(&items, lists));
    }
}

/// The name of the step that returns the items of the list column `name` that lie below `levels`
/// lists. Below none lie the lists of the rows themselves.
fn level_step(name: &str, levels: usize) -> String {
    match levels {
        0 => name.to_owned(),
        levels => format!("{name}_LEVEL_{levels}"),
    }
}

/// The column that holds the position of an element within its list at `level`, counted from the
/// outermost.
fn position(level: usize) -> Ident {
    nodes::word(&numbered("POSITION", level))
}

fn columns_of(names: &[Ident]) -> Vec<SelectItem> {
    let mut columns = Vec::new();
    for name in names {
        columns.push(nodes::item(Expr::Identifier(name.clone())));
    }
    columns
}

fn insert_into(table: ObjectName, columns: Vec<ObjectName>, rows: Query) -> Statement {
    Statement::Insert(Insert {
        insert_token: AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        or: None,
        ignore: false,
        into: true,
        table: TableObject::TableName(table),
        table_alias: None,
        columns,
        by_name: false,
        overwrite: false,
        source: Some(Box::new(rows)),
        assignments: Vec::new(),
        partitioned: None,
        after_columns: Vec::new(),
        overriding: None,
        has_table_keyword: false,
        on: None,
        returning: None,
        output: None,
        replace_into: false,
        priority: None,
        insert_alias: None,
        settings: None,
        format_clause: None,
        multi_table_insert_type: None,
        multi_table_into_clauses: Vec::new(),
        multi_table_when_clauses: Vec::new(),
        multi_table_else_clause: None,
    })
}
