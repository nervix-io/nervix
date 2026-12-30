//! The nodes of the SQL library's tree that the Snowflake statements are made of.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Short constructors for the library's nodes, each of which fills every field the
//!   statements never use.
//! - **Depends on.** `sqlparser`, which writes and reads all SQL text.
//! - **Must not know.** What any statement is for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "builds the syntax tree of Snowflake statements")
)]

use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, Cte, DataType, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArgumentList, FunctionArguments, GroupByExpr, Ident, Join,
    JoinConstraint, JoinOperator, ObjectName, OrderByExpr, OrderByOptions, Parens, Query, Select,
    SelectFlavor, SelectItem, SetExpr, TableAlias, TableAliasColumnDef, TableFactor,
    TableWithJoins, Value, Values, With, helpers::attached_token::AttachedToken,
};

use super::ColumnType;

/// A name the statement itself introduces, such as an alias, or one of Snowflake's own. Such a name
/// is upper case, so written without quotes it stands for itself.
pub(super) fn word(name: &str) -> Ident {
    Ident::new(name)
}

/// A name taken exactly as it is spelled, whatever its letters.
pub(super) fn exact(name: &str) -> Ident {
    Ident::with_quote('"', name)
}

/// The column `column` of the relation named `relation`.
pub(super) fn column(relation: &str, column: &str) -> Expr {
    Expr::CompoundIdentifier(vec![word(relation), word(column)])
}

/// A column of the only relation a query reads.
pub(super) fn own_column(column: &str) -> Expr {
    Expr::Identifier(word(column))
}

pub(super) fn placeholder() -> Expr {
    value(Value::Placeholder("?".to_owned()))
}

pub(super) fn null() -> Expr {
    value(Value::Null)
}

/// An integer the statement writes itself, such as the position of an element.
pub(super) fn integer(number: usize) -> Expr {
    value(Value::Number(number.to_string(), false))
}

fn value(value: Value) -> Expr {
    Expr::Value(value.with_empty_span())
}

/// A text the statement writes itself. Everything a user can choose is a bound value or a name.
pub(super) fn text(text: &str) -> Expr {
    value(Value::SingleQuotedString(text.to_owned()))
}

/// The type of every whole number Snowflake holds.
pub(super) fn whole_number() -> DataType {
    ColumnType::Number {
        precision: 38,
        scale: 0,
    }
    .data_type()
}

pub(super) fn cast(expr: Expr, data_type: DataType) -> Expr {
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(expr),
        data_type,
        format: None,
    }
}

/// `CASE WHEN <condition> THEN <met> ELSE <otherwise> END`.
pub(super) fn case_when(condition: Expr, met: Expr, otherwise: Expr) -> Expr {
    Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: vec![CaseWhen {
            condition,
            result: met,
        }],
        else_result: Some(Box::new(otherwise)),
    }
}

pub(super) fn is_null(expr: Expr) -> Expr {
    Expr::IsNull(Box::new(expr))
}

pub(super) fn equal(left: Expr, right: Expr) -> Expr {
    binary(left, BinaryOperator::Eq, right)
}

/// Equality under which two missing values are the same.
pub(super) fn same(left: Expr, right: Expr) -> Expr {
    Expr::IsNotDistinctFrom(Box::new(left), Box::new(right))
}

/// Every condition of `conditions` must hold, the first one included.
pub(super) fn all(first: Expr, conditions: impl IntoIterator<Item = Expr>) -> Expr {
    let mut met = first;
    for condition in conditions {
        met = binary(met, BinaryOperator::And, condition);
    }
    met
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

/// A call of the function `name` with `arguments`.
pub(super) fn call(name: &str, arguments: Vec<Expr>) -> Expr {
    let mut args = Vec::with_capacity(arguments.len());
    for argument in arguments {
        args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)));
    }
    Expr::Function(function(name, args, Vec::new()))
}

/// `COUNT(*)`.
pub(super) fn count_rows() -> Expr {
    let every_row = vec![FunctionArg::Unnamed(FunctionArgExpr::Wildcard)];
    Expr::Function(function("COUNT", every_row, Vec::new()))
}

/// An aggregate of `item` over its group in ascending order of `position`.
pub(super) fn ordered_aggregate(name: &str, item: Expr, position: Expr) -> Expr {
    let order = OrderByExpr {
        expr: position,
        options: OrderByOptions::default(),
        with_fill: None,
    };
    let items = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(item))];
    Expr::Function(function(name, items, vec![order]))
}

fn function(name: &str, args: Vec<FunctionArg>, within_group: Vec<OrderByExpr>) -> Function {
    Function {
        name: ObjectName::from(vec![word(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args,
            clauses: Vec::new(),
        }),
        within_group,
        filter: None,
        null_treatment: None,
        over: None,
    }
}

pub(super) fn item(expr: Expr) -> SelectItem {
    SelectItem::UnnamedExpr(expr)
}

pub(super) fn named_item(expr: Expr, alias: &str) -> SelectItem {
    SelectItem::ExprWithAlias {
        expr,
        alias: word(alias),
    }
}

/// `EXISTS (<subquery>)`.
pub(super) fn exists(subquery: Query) -> Expr {
    Expr::Exists {
        subquery: Box::new(subquery),
        negated: false,
    }
}

/// The one value a subquery returns.
pub(super) fn subquery(subquery: Query) -> Expr {
    Expr::Subquery(Box::new(subquery))
}

/// The parts of a `SELECT` these statements use.
pub(super) struct SelectParts {
    pub(super) projection: Vec<SelectItem>,
    pub(super) from: TableWithJoins,
    pub(super) selection: Option<Expr>,
    pub(super) group_by: Vec<Expr>,
}

pub(super) fn select(parts: SelectParts) -> Query {
    query(SetExpr::Select(Box::new(Select {
        select_token: AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: parts.projection,
        exclude: None,
        into: None,
        from: vec![parts.from],
        lateral_views: Vec::new(),
        prewhere: None,
        selection: parts.selection,
        connect_by: Vec::new(),
        group_by: GroupByExpr::Expressions(parts.group_by, Vec::new()),
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: SelectFlavor::Standard,
    })))
}

pub(super) fn values(rows: Vec<Parens<Vec<Expr>>>) -> Query {
    query(SetExpr::Values(Values {
        explicit_row: false,
        value_keyword: false,
        rows,
    }))
}

fn query(body: SetExpr) -> Query {
    Query {
        with: None,
        body: Box::new(body),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

/// A step of a query: what `query` returns, under the name the steps after it read it by.
pub(super) fn step(name: &str, query: Query) -> Cte {
    Cte {
        alias: TableAlias {
            explicit: false,
            name: word(name),
            columns: Vec::new(),
            at: None,
        },
        query: Box::new(query),
        from: None,
        materialized: None,
        closing_paren_token: AttachedToken::empty(),
    }
}

/// `query` with `steps` before it, which it and every later step read by name.
pub(super) fn after(steps: Vec<Cte>, mut query: Query) -> Query {
    if !steps.is_empty() {
        query.with = Some(With {
            with_token: AttachedToken::empty(),
            recursive: false,
            cte_tables: steps,
        });
    }
    query
}

/// What the step `name` returned.
pub(super) fn result_of(name: &str) -> TableFactor {
    table(ObjectName::from(vec![word(name)]), None)
}

/// A named table or view, under `alias`.
pub(super) fn relation(name: ObjectName, alias: &str) -> TableFactor {
    table(name, Some(table_alias(alias, Vec::new())))
}

fn table(name: ObjectName, alias: Option<TableAlias>) -> TableFactor {
    TableFactor::Table {
        name,
        alias,
        args: None,
        with_hints: Vec::new(),
        version: None,
        with_ordinality: false,
        partitions: Vec::new(),
        json_path: None,
        sample: None,
        index_directives: Vec::new(),
        inheritance: None,
    }
}

/// A subquery under `alias`, whose columns take the names of `columns` where it gives any.
pub(super) fn derived(subquery: Query, alias: &str, columns: Vec<Ident>) -> TableFactor {
    TableFactor::Derived {
        lateral: false,
        subquery: Box::new(subquery),
        alias: Some(table_alias(alias, columns)),
        sample: None,
    }
}

fn table_alias(name: &str, columns: Vec<Ident>) -> TableAlias {
    let mut named = Vec::with_capacity(columns.len());
    for name in columns {
        named.push(TableAliasColumnDef {
            name,
            data_type: None,
        });
    }
    TableAlias {
        explicit: true,
        name: word(name),
        columns: named,
        at: None,
    }
}

pub(super) fn from(relation: TableFactor, joins: Vec<Join>) -> TableWithJoins {
    TableWithJoins { relation, joins }
}

pub(super) fn join(relation: TableFactor, on: Expr) -> Join {
    Join {
        relation,
        global: false,
        join_operator: JoinOperator::Join(JoinConstraint::On(on)),
    }
}

/// A join that keeps a row of the left side without a counterpart.
pub(super) fn left_join(relation: TableFactor, on: Expr) -> Join {
    Join {
        relation,
        global: false,
        join_operator: JoinOperator::Left(JoinConstraint::On(on)),
    }
}
