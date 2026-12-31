//! Outside the layer order: runs the connector's statements as Snowflake documents them.
//!
//! - **Owns.** Reading the text of a request with its bound values, each `?` standing for the value
//!   at its place in the text, and what the few forms of SQL in these statements return over the
//!   tables of an account that is held in memory.
//! - **Depends on.** `sqlparser` for the syntax of a text or a type, and tables as Snowflake shows
//!   them.
//! - **Must not know.** How the connector builds a statement, divides rows or reads a type. A form
//!   without a meaning here ends the test.
//!
//! Three things are stricter than Snowflake. A cast that would round, cut or refuse its value ends
//! the test, because no statement of this connector may ask for one. So does a value of another type
//! than its column has, which Snowflake would convert. And rows have no order in SQL, so every
//! relation is read backwards here: a statement that relied on an order would store something else.

use std::collections::BTreeMap;

use serde_json::Value as Json;
use sqlparser::{
    ast::{
        ArrayElemTypeDef, BinaryOperator, CastKind, CharacterLength, DataType, ExactNumberInfo,
        Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
        Insert, JoinConstraint, JoinOperator, ObjectName, Query, Select, SelectItem, SetExpr,
        Statement, TableFactor, TableObject, TableWithJoins, TypeModifier, Value, Values,
    },
    dialect::SnowflakeDialect,
    parser::Parser,
    tokenizer::{Location, Token, Tokenizer},
};

use crate::{
    statement::TableReference,
    test_catalog::{AccountTable, ShownColumn, yes_or_no},
};

/// An exact number. It has no zero that its point makes needless, so equal numbers are equal here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Number {
    unscaled: i128,
    /// How many of its digits follow the point.
    scale: u32,
}

impl Number {
    pub(crate) fn of(unscaled: i128, scale: u32) -> Self {
        let mut number = Self { unscaled, scale };
        while number.scale > 0 && number.unscaled % 10 == 0 {
            number.unscaled /= 10;
            number.scale -= 1;
        }
        number
    }

    /// The number that `text` writes out, as `-12.50` does.
    fn read(text: &str) -> Self {
        let (whole, fraction) = match text.split_once('.') {
            Some(parts) => parts,
            None => (text, ""),
        };
        let digits = match whole.strip_prefix('-') {
            Some(digits) => digits,
            None => whole,
        };
        let mut all = digits.bytes().chain(fraction.bytes());
        assert!(
            !digits.is_empty() && all.all(|byte| byte.is_ascii_digit()),
            "{text:?} is no number"
        );
        let unscaled = format!("{whole}{fraction}")
            .parse()
            .expect("Snowflake has no number of more than 38 digits");
        let scale = u32::try_from(fraction.len()).expect("a number has few digits");
        Self::of(unscaled, scale)
    }

    /// Whether a `NUMBER` of `precision` digits, `scale` of them after the point, holds it exactly.
    fn fits(self, precision: u32, scale: u32) -> bool {
        let Some(more) = scale.checked_sub(self.scale) else {
            return false;
        };
        let unit = 10_i128.pow(more);
        match self.unscaled.checked_mul(unit) {
            Some(unscaled) => unscaled.abs() < 10_i128.pow(precision),
            None => false,
        }
    }
}

/// A value as Snowflake holds it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Stored {
    Null,
    Boolean(bool),
    Number(Number),
    /// The bits of a 64-bit float.
    Double(u64),
    Text(String),
    Bytes(Vec<u8>),
    /// Nanoseconds since the Unix epoch.
    Instant(i64),
    List(Vec<Self>),
}

impl Stored {
    pub(crate) fn integer(number: i128) -> Self {
        Self::Number(Number::of(number, 0))
    }

    /// Snowflake has one `NaN`, whatever its bits were.
    pub(crate) fn double(value: f64) -> Self {
        let value = if value.is_nan() { f64::NAN } else { value };
        Self::Double(value.to_bits())
    }

    /// The value a `?` stands for, by the SQL API's table of bindings.
    fn bound(binding: &Json) -> Self {
        let members = binding.as_object().map(|members| members.len());
        assert_eq!(members, Some(2), "a binding has a type and a value");
        let member = |name: &str| binding[name].as_str().expect("a binding holds two texts");
        let value = member("value");
        match member("type") {
            "BOOLEAN" => match value {
                "true" => Self::Boolean(true),
                "false" => Self::Boolean(false),
                other => panic!("{other:?} is no BOOLEAN"),
            },
            "FIXED" => Self::integer(value.parse().expect("a FIXED value is an integer")),
            "TEXT" => Self::Text(value.to_owned()),
            "TIMESTAMP_LTZ" => {
                Self::Instant(value.parse().expect("an instant is bound in nanoseconds"))
            }
            other => panic!("no value of this connector is bound as {other}"),
        }
    }

    fn cast(self, data_type: &DataType) -> Self {
        match (data_type, self) {
            (_, Self::Null) => Self::Null,
            (DataType::Boolean, value @ Self::Boolean(_)) => value,
            (DataType::Float(ExactNumberInfo::None), value @ Self::Double(_)) => value,
            (DataType::Float(ExactNumberInfo::None), Self::Text(text)) => {
                Self::double(text.parse().expect("the text is a float"))
            }
            (DataType::Varchar(length), Self::Text(text)) => {
                if let Some(CharacterLength::IntegerLength { length, unit: None }) = length {
                    let characters: u64 = text.chars().count().try_into().expect("64 bits");
                    assert!(characters <= *length, "Snowflake refuses a longer text");
                }
                Self::Text(text)
            }
            (DataType::Binary(Some(length)), Self::Bytes(bytes)) => {
                let held: u64 = bytes.len().try_into().expect("64 bits");
                assert!(held <= *length, "Snowflake refuses more bytes");
                Self::Bytes(bytes)
            }
            (DataType::Array(element), Self::List(items)) => {
                let (element, required) = match element {
                    ArrayElemTypeDef::Parenthesis(element) => (element, false),
                    ArrayElemTypeDef::ParenthesisNotNull(element) => (element, true),
                    other => panic!("{other:?} is no structured array"),
                };
                let mut cast = Vec::new();
                for item in items {
                    let item = item.cast(element);
                    assert!(
                        !(required && item == Self::Null),
                        "Snowflake refuses a missing element"
                    );
                    cast.push(item);
                }
                Self::List(cast)
            }
            (DataType::Custom(name, modifiers), value) => {
                value.cast_sized(&name.to_string(), modifiers)
            }
            (data_type, value) => panic!("{value:?} is not cast to {data_type}"),
        }
    }

    /// The casts to types whose sizes stand behind their name.
    fn cast_sized(self, name: &str, modifiers: &[TypeModifier]) -> Self {
        let mut sizes = Vec::new();
        for modifier in modifiers {
            let TypeModifier::Number(size, false) = modifier else {
                panic!("{modifier:?} is no size");
            };
            sizes.push(size.parse::<u32>().expect("a size is a small number"));
        }
        match (name, sizes.as_slice(), self) {
            ("NUMBER", [precision, scale], value) => {
                let number = match value {
                    Self::Number(number) => number,
                    Self::Text(text) => Number::read(&text),
                    other => panic!("{other:?} is no number"),
                };
                assert!(
                    number.fits(*precision, *scale),
                    "Snowflake rounds or refuses {number:?} as NUMBER({precision}, {scale})"
                );
                Self::Number(number)
            }
            ("TIMESTAMP_LTZ", [digits], Self::Instant(instant)) => {
                let kept = 10_i64.pow(9_u32.checked_sub(*digits).expect("at most nine digits"));
                assert_eq!(instant % kept, 0, "Snowflake cuts the instant");
                Self::Instant(instant)
            }
            (name, sizes, value) => panic!("{value:?} is not cast to {name}{sizes:?}"),
        }
    }
}

/// What an insert appended to its table.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Appended {
    pub(crate) table: TableReference,
    /// The columns the insert fills, in its order.
    pub(crate) columns: Vec<String>,
    /// A value for each of the columns, row by row and in no order of the rows.
    pub(crate) rows: Vec<Vec<Stored>>,
}

/// One statement, ready to run over the tables of an account.
pub(crate) struct Engine<'a> {
    tables: &'a [AccountTable],
    /// The value of each `?` by its place in the text.
    bound: BTreeMap<Location, Stored>,
    statement: Statement,
}

/// What a query returned.
#[derive(Debug, Clone, Default)]
struct Returned {
    columns: Vec<String>,
    rows: Vec<Vec<Stored>>,
}

/// What the steps of a query returned, by their names.
type Steps = BTreeMap<String, Returned>;

/// A column by its own name and that of the relation it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ScopedColumn {
    relation: String,
    column: String,
}

/// The rows a `FROM` gives.
#[derive(Debug, Clone)]
struct Relation {
    columns: Vec<ScopedColumn>,
    rows: Vec<Vec<Stored>>,
}

/// What an expression is evaluated over: one row, or the rows of a group.
struct Scope<'a> {
    columns: &'a [ScopedColumn],
    rows: Vec<&'a [Stored]>,
    steps: &'a Steps,
}

impl<'a> Engine<'a> {
    /// Reads `text` as one statement whose placeholders stand for `bindings`, one after the other.
    /// The statement that was read has to be written as the same text.
    pub(crate) fn reading(text: &str, bindings: &[Json], tables: &'a [AccountTable]) -> Self {
        let tokens = Tokenizer::new(&SnowflakeDialect {}, text)
            .tokenize_with_location()
            .expect("the text has tokens");
        let mut bound = BTreeMap::new();
        let mut bindings = bindings.iter();
        for token in tokens {
            if token.token == Token::Placeholder("?".to_owned()) {
                let binding = bindings.next().expect("every placeholder has a value");
                bound.insert(token.span.start, Stored::bound(binding));
            }
        }
        assert!(bindings.next().is_none(), "every value has a placeholder");
        let mut statements =
            Parser::parse_sql(&SnowflakeDialect {}, text).expect("the text is SQL");
        assert_eq!(statements.len(), 1, "the text is one statement");
        let statement = statements.remove(0);
        assert_eq!(statement.to_string(), text);
        Self {
            tables,
            bound,
            statement,
        }
    }

    /// The same statement in an account with these tables.
    pub(crate) fn over<'b>(self, tables: &'b [AccountTable]) -> Engine<'b> {
        let Self {
            bound, statement, ..
        } = self;
        Engine {
            tables,
            bound,
            statement,
        }
    }

    /// Runs the statement, which is an insert. It returns nothing where the table or a column does
    /// not exist, because Snowflake refuses such a statement and writes nothing.
    pub(crate) fn insert(&self) -> Option<Appended> {
        let Statement::Insert(Insert {
            table: TableObject::TableName(table),
            columns,
            source: Some(source),
            ..
        }) = &self.statement
        else {
            panic!("{} is no insert of a query", self.statement);
        };
        let [database, schema, table] = exact_parts(table)
            .try_into()
            .expect("the table is named in full");
        let table = TableReference {
            database,
            schema,
            table,
        };
        let AccountTable { shown, .. } = self.tables.iter().find(|known| known.name == table)?;
        let mut names = Vec::new();
        let mut filled = Vec::new();
        for column in columns {
            let [name] = exact_parts(column)
                .try_into()
                .expect("a column is named by itself");
            filled.push(shown.columns.iter().find(|column| column.name == name)?);
            names.push(name);
        }
        let rows = self.query(source, &Steps::new()).rows;
        let SetExpr::Select(select) = source.body.as_ref() else {
            panic!("{source} selects its rows");
        };
        assert_eq!(
            select.projection.len(),
            filled.len(),
            "every column gets a value"
        );
        for (place, column) in filled.iter().enumerate() {
            for row in &rows {
                assign(&select.projection[place], &row[place], column);
            }
        }
        Some(Appended {
            table,
            columns: names,
            rows,
        })
    }

    /// Runs the statement, which is a query, and returns its rows.
    pub(crate) fn rows(&self) -> Vec<Vec<Stored>> {
        let Statement::Query(query) = &self.statement else {
            panic!("{} is no query", self.statement);
        };
        self.query(query, &Steps::new()).rows
    }

    fn query(&self, query: &Query, outer: &Steps) -> Returned {
        let mut steps = outer.clone();
        if let Some(with) = &query.with {
            assert!(!with.recursive, "no step reads itself");
            for step in &with.cte_tables {
                let returned = self.query(&step.query, &steps);
                let earlier = steps.insert(step.alias.name.value.clone(), returned);
                assert!(earlier.is_none(), "every step has a name of its own");
            }
        }
        match query.body.as_ref() {
            SetExpr::Values(values) => self.constants(values, &steps),
            SetExpr::Select(select) => self.select(select, &steps),
            other => panic!("{other} has no meaning here"),
        }
    }

    fn constants(&self, values: &Values, steps: &Steps) -> Returned {
        let scope = Scope {
            columns: &[],
            rows: Vec::new(),
            steps,
        };
        let mut rows = Vec::new();
        for row in &values.rows {
            let mut cells = Vec::new();
            for cell in &row.content {
                assert!(
                    matches!(cell, Expr::Value(_)),
                    "VALUES holds constants only, and not {cell}"
                );
                cells.push(self.value(cell, &scope));
            }
            rows.push(cells);
        }
        let width = rows.first().expect("VALUES has a row").len();
        assert!(
            rows.iter().all(|row| row.len() == width),
            "rows of one width"
        );
        let columns = (1..=width).map(|number| format!("COLUMN{number}"));
        Returned {
            columns: columns.collect(),
            rows,
        }
    }

    fn select(&self, select: &Select, steps: &Steps) -> Returned {
        let [from] = select.from.as_slice() else {
            panic!("{select} reads one relation and its joins");
        };
        let Relation { columns, rows } = self.from(from, steps);
        let mut kept = Vec::new();
        for row in &rows {
            let scope = Scope {
                columns: &columns,
                rows: vec![row],
                steps,
            };
            let holds = match &select.selection {
                Some(condition) => self.value(condition, &scope) == Stored::Boolean(true),
                None => true,
            };
            if holds {
                kept.push(row.as_slice());
            }
        }
        let GroupByExpr::Expressions(keys, modifiers) = &select.group_by else {
            panic!("{select} names what it groups by");
        };
        assert!(modifiers.is_empty(), "a plain GROUP BY");
        let mut names = Vec::new();
        let mut items = Vec::new();
        for item in &select.projection {
            let (name, item) = match item {
                SelectItem::ExprWithAlias { expr, alias } => (alias.value.clone(), expr),
                SelectItem::UnnamedExpr(expr @ Expr::Identifier(name)) => {
                    (name.value.clone(), expr)
                }
                SelectItem::UnnamedExpr(expr) => (expr.to_string(), expr),
                other => panic!("{other} has no meaning here"),
            };
            names.push(name);
            items.push(item);
        }
        let mut groups: Vec<Vec<&[Stored]>> = Vec::new();
        if !keys.is_empty() {
            let mut by_key: BTreeMap<Vec<Stored>, Vec<&[Stored]>> = BTreeMap::new();
            for row in kept {
                let scope = Scope {
                    columns: &columns,
                    rows: vec![row],
                    steps,
                };
                let key = keys.iter().map(|key| self.value(key, &scope)).collect();
                by_key.entry(key).or_default().push(row);
            }
            groups.extend(by_key.into_values());
        } else if items.iter().any(|item| is_aggregate(item)) {
            groups.push(kept);
        } else {
            groups.extend(kept.into_iter().map(|row| vec![row]));
        }
        let mut returned = Vec::new();
        for rows in groups {
            let scope = Scope {
                columns: &columns,
                rows,
                steps,
            };
            returned.push(items.iter().map(|item| self.value(item, &scope)).collect());
        }
        Returned {
            columns: names,
            rows: returned,
        }
    }

    fn from(&self, from: &TableWithJoins, steps: &Steps) -> Relation {
        let mut left = self.relation(&from.relation, steps);
        for join in &from.joins {
            let right = self.relation(&join.relation, steps);
            let (condition, keeps_left) = match &join.join_operator {
                JoinOperator::Join(JoinConstraint::On(condition)) => (condition, false),
                JoinOperator::Left(JoinConstraint::On(condition)) => (condition, true),
                other => panic!("{other:?} has no meaning here"),
            };
            let mut columns = left.columns.clone();
            columns.extend(right.columns.iter().cloned());
            let mut rows = Vec::new();
            for row in &left.rows {
                let mut is_matched = false;
                for other in &right.rows {
                    let mut joined = row.clone();
                    joined.extend(other.iter().cloned());
                    let scope = Scope {
                        columns: &columns,
                        rows: vec![&joined],
                        steps,
                    };
                    if self.value(condition, &scope) == Stored::Boolean(true) {
                        is_matched = true;
                        rows.push(joined);
                    }
                }
                if keeps_left && !is_matched {
                    let mut alone = row.clone();
                    alone.resize(columns.len(), Stored::Null);
                    rows.push(alone);
                }
            }
            left = Relation { columns, rows };
        }
        left
    }

    fn relation(&self, relation: &TableFactor, steps: &Steps) -> Relation {
        let (name, returned) = match relation {
            TableFactor::Derived {
                subquery,
                alias: Some(alias),
                ..
            } => {
                let mut returned = self.query(subquery, steps);
                assert_eq!(alias.columns.len(), returned.columns.len());
                for (name, column) in returned.columns.iter_mut().zip(&alias.columns) {
                    *name = column.name.value.clone();
                }
                (alias.name.value.clone(), returned)
            }
            TableFactor::Table { name, alias, .. } => match (name.0.as_slice(), alias) {
                ([step], None) => {
                    let step = step.to_string();
                    let returned = steps.get(&step).expect("a step reads earlier ones").clone();
                    (step, returned)
                }
                ([database, schema, view], Some(alias)) => {
                    assert_eq!(schema.to_string(), "INFORMATION_SCHEMA");
                    let database = database.as_ident().expect("a database has a name");
                    let returned = self.catalog(&database.value, &view.to_string());
                    (alias.name.value.clone(), returned)
                }
                _ => panic!("{name} is no relation of these statements"),
            },
            other => panic!("{other} has no meaning here"),
        };
        let Returned { columns, mut rows } = returned;
        rows.reverse();
        let mut scoped = Vec::new();
        for column in columns {
            scoped.push(ScopedColumn {
                relation: name.clone(),
                column,
            });
        }
        Relation {
            columns: scoped,
            rows,
        }
    }

    /// The view `view` of the `INFORMATION_SCHEMA` of `database`.
    fn catalog(&self, database: &str, view: &str) -> Returned {
        let text = |text: &str| Stored::Text(text.to_owned());
        let mut rows = Vec::new();
        let columns: &[&str] = match view {
            "TABLES" => &["TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE", "LAST_DDL"],
            "COLUMNS" => &[
                "TABLE_SCHEMA",
                "TABLE_NAME",
                "COLUMN_NAME",
                "DATA_TYPE",
                "NUMERIC_PRECISION",
                "NUMERIC_SCALE",
                "CHARACTER_MAXIMUM_LENGTH",
                "IS_IDENTITY",
            ],
            other => panic!("INFORMATION_SCHEMA.{other} is not read"),
        };
        for AccountTable { name, shown } in self.tables {
            if name.database != database {
                continue;
            }
            let named = vec![text(&name.schema), text(&name.table)];
            if view == "TABLES" {
                let mut row = named;
                row.push(text(&shown.table_type));
                row.push(match shown.last_ddl {
                    Some(instant) => Stored::Instant(instant),
                    None => Stored::Null,
                });
                rows.push(row);
                continue;
            }
            for column in &shown.columns {
                let mut row = named.clone();
                row.push(text(&column.name));
                row.push(text(&column.data_type));
                for size in column.sizes {
                    row.push(match size {
                        Some(size) => Stored::integer(size.into()),
                        None => Stored::Null,
                    });
                }
                row.push(Stored::Text(yes_or_no(column.is_identity, "YES", "NO")));
                rows.push(row);
            }
        }
        Returned {
            columns: columns.iter().map(|name| (*name).to_owned()).collect(),
            rows,
        }
    }

    fn value(&self, expr: &Expr, scope: &Scope<'_>) -> Stored {
        match expr {
            Expr::Value(value) => match &value.value {
                Value::Null => Stored::Null,
                Value::Number(digits, false) => {
                    Stored::integer(digits.parse().expect("a statement writes whole numbers"))
                }
                Value::SingleQuotedString(text) => Stored::Text(text.clone()),
                Value::Placeholder(_) => self.bound[&value.span.start].clone(),
                other => panic!("{other} has no meaning here"),
            },
            Expr::Identifier(name) => scope.column(None, name),
            Expr::CompoundIdentifier(parts) => {
                let [relation, name] = parts.as_slice() else {
                    panic!("{expr} is no column of a relation");
                };
                scope.column(Some(relation), name)
            }
            Expr::Cast {
                kind: CastKind::Cast,
                expr,
                data_type,
                format: None,
            } => self.value(expr, scope).cast(data_type),
            Expr::Case {
                operand: None,
                conditions,
                else_result: Some(otherwise),
                ..
            } => {
                for when in conditions {
                    if self.value(&when.condition, scope) == Stored::Boolean(true) {
                        return self.value(&when.result, scope);
                    }
                }
                self.value(otherwise, scope)
            }
            Expr::IsNull(expr) => Stored::Boolean(self.value(expr, scope) == Stored::Null),
            Expr::IsNotDistinctFrom(left, right) => {
                Stored::Boolean(self.value(left, scope) == self.value(right, scope))
            }
            Expr::BinaryOp { left, op, right } => {
                let left = self.value(left, scope);
                match op {
                    BinaryOperator::And => match (left, self.value(right, scope)) {
                        (Stored::Boolean(false), _) | (_, Stored::Boolean(false)) => {
                            Stored::Boolean(false)
                        }
                        (Stored::Boolean(true), Stored::Boolean(true)) => Stored::Boolean(true),
                        (Stored::Null | Stored::Boolean(_), Stored::Null | Stored::Boolean(_)) => {
                            Stored::Null
                        }
                        (left, right) => panic!("{left:?} and {right:?} are no conditions"),
                    },
                    BinaryOperator::Eq => same_kind(left, self.value(right, scope)),
                    other => panic!("{other} has no meaning here"),
                }
            }
            Expr::Exists {
                subquery,
                negated: false,
            } => Stored::Boolean(!self.query(subquery, scope.steps).rows.is_empty()),
            Expr::Subquery(subquery) => {
                let mut rows = self.query(subquery, scope.steps).rows;
                let mut row = rows.pop().unwrap_or_else(|| vec![Stored::Null]);
                assert!(
                    rows.is_empty() && row.len() == 1,
                    "{subquery} has one value"
                );
                row.remove(0)
            }
            Expr::Function(function) => self.call(function, scope),
            other => panic!("{other} has no meaning here"),
        }
    }

    fn call(&self, function: &Function, scope: &Scope<'_>) -> Stored {
        let mut arguments = Vec::new();
        for argument in arguments_of(function) {
            let FunctionArg::Unnamed(argument) = argument else {
                panic!("{argument} is an argument by its place");
            };
            arguments.push(argument);
        }
        match (function.name.to_string().as_str(), arguments.as_slice()) {
            ("COUNT", [FunctionArgExpr::Wildcard]) => {
                Stored::integer(scope.rows.len().try_into().expect("a number of rows"))
            }
            ("COALESCE", arguments) => {
                for argument in arguments {
                    let FunctionArgExpr::Expr(argument) = argument else {
                        panic!("{argument} is no value");
                    };
                    let value = self.value(argument, scope);
                    if value != Stored::Null {
                        return value;
                    }
                }
                Stored::Null
            }
            ("ARRAY_CONSTRUCT", []) => Stored::List(Vec::new()),
            ("ARRAY_AGG", [FunctionArgExpr::Expr(item)]) => {
                let [order] = function.within_group.as_slice() else {
                    panic!("{function} says in which order its items stand");
                };
                let mut items = BTreeMap::new();
                for row in &scope.rows {
                    let scope = Scope {
                        columns: scope.columns,
                        rows: vec![row],
                        steps: scope.steps,
                    };
                    let item = self.value(item, &scope);
                    if item == Stored::Null {
                        // Snowflake leaves out what is missing.
                        continue;
                    }
                    let position = self.value(&order.expr, &scope);
                    assert!(
                        matches!(position, Stored::Number(_)),
                        "an item stands at {position:?}"
                    );
                    let earlier = items.insert(position, item);
                    assert!(earlier.is_none(), "two items stand at the same place");
                }
                Stored::List(items.into_values().collect())
            }
            ("TO_BINARY", [FunctionArgExpr::Expr(digits), FunctionArgExpr::Expr(format)]) => {
                assert_eq!(self.value(format, scope), Stored::Text("HEX".to_owned()));
                match self.value(digits, scope) {
                    Stored::Null => Stored::Null,
                    Stored::Text(digits) => Stored::Bytes(bytes_of_hex(&digits)),
                    other => panic!("{other:?} holds no digits"),
                }
            }
            (
                "DATE_PART",
                [
                    FunctionArgExpr::Expr(Expr::Identifier(part)),
                    FunctionArgExpr::Expr(instant),
                ],
            ) => {
                assert_eq!(part.value, "EPOCH_NANOSECOND");
                match self.value(instant, scope) {
                    Stored::Null => Stored::Null,
                    Stored::Instant(instant) => Stored::integer(instant.into()),
                    other => panic!("{other:?} is no instant"),
                }
            }
            _ => panic!("{function} has no meaning here"),
        }
    }
}

impl Scope<'_> {
    /// The value of the one column with this name. All rows of a group must have the same.
    fn column(&self, relation: Option<&Ident>, name: &Ident) -> Stored {
        let mut places = Vec::new();
        for (place, column) in self.columns.iter().enumerate() {
            let is_from = relation.is_none_or(|relation| relation.value == column.relation);
            if is_from && column.column == name.value {
                places.push(place);
            }
        }
        let [place] = places.as_slice() else {
            panic!("{name} names {} columns", places.len());
        };
        let (first, others) = self.rows.split_first().expect("a column needs a row");
        assert!(
            others.iter().all(|row| row[*place] == first[*place]),
            "{name} has one value in a group"
        );
        first[*place].clone()
    }
}

/// Writes `value` to `column`, which `item` of the statement computes. Text and bytes are the only
/// values that may come without the size of their column.
fn assign(item: &SelectItem, value: &Stored, column: &ShownColumn) {
    let ShownColumn {
        name,
        described_type,
        ..
    } = column;
    assert!(
        column.is_nullable || *value != Stored::Null,
        "{name} needs a value"
    );
    let column_type = Parser::new(&SnowflakeDialect {})
        .try_with_sql(described_type)
        .and_then(|mut parser| parser.parse_data_type())
        .expect("a described type can be read");
    match (item, column_type) {
        (
            SelectItem::UnnamedExpr(Expr::Cast {
                data_type: DataType::Varchar(None),
                ..
            }),
            DataType::Varchar(Some(CharacterLength::IntegerLength { length, unit: None })),
        ) => {
            if let Stored::Text(text) = value {
                let characters: u64 = text.chars().count().try_into().expect("64 bits");
                assert!(characters <= length, "{name} refuses a longer text");
            }
        }
        (SelectItem::UnnamedExpr(Expr::Function(function)), DataType::Binary(Some(length))) => {
            assert_eq!(function.name.to_string(), "TO_BINARY");
            if let Stored::Bytes(bytes) = value {
                let bytes: u64 = bytes.len().try_into().expect("64 bits");
                assert!(bytes <= length, "{name} refuses more bytes");
            }
        }
        (SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }), column_type) => {
            assert_eq!(
                *data_type, column_type,
                "Snowflake converts what {name} gets"
            );
        }
        (item, column_type) => panic!("{item} is written to {name}, which is {column_type}"),
    }
}

fn arguments_of(function: &Function) -> &[FunctionArg] {
    let FunctionArguments::List(list) = &function.args else {
        panic!("{function} is called with a list of arguments");
    };
    &list.args
}

/// Whether `expr` returns one value for a whole group.
fn is_aggregate(expr: &Expr) -> bool {
    let Expr::Function(function) = expr else {
        return false;
    };
    matches!(function.name.to_string().as_str(), "COUNT" | "ARRAY_AGG")
}

/// `=` over two values, which must be of one kind.
fn same_kind(left: Stored, right: Stored) -> Stored {
    match (&left, &right) {
        (Stored::Null, _) | (_, Stored::Null) => Stored::Null,
        (Stored::Number(_), Stored::Number(_)) | (Stored::Text(_), Stored::Text(_)) => {
            Stored::Boolean(left == right)
        }
        _ => panic!("{left:?} is not compared with {right:?}"),
    }
}

fn bytes_of_hex(digits: &str) -> Vec<u8> {
    assert!(
        digits.is_ascii() && digits.len() % 2 == 0,
        "pairs of digits"
    );
    let mut bytes = Vec::new();
    for start in (0..digits.len()).step_by(2) {
        let pair = &digits[start..start + 2];
        bytes.push(u8::from_str_radix(pair, 16).expect("the digits are hexadecimal"));
    }
    bytes
}

/// The parts of a name that is taken exactly as it is spelled.
fn exact_parts(name: &ObjectName) -> Vec<String> {
    let mut parts = Vec::new();
    for part in &name.0 {
        let part = part.as_ident().expect("a name has identifiers for parts");
        assert_eq!(part.quote_style, Some('"'), "{part} is spelled exactly");
        parts.push(part.value.clone());
    }
    parts
}
