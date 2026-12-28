//! Layer: test harness.
//! - **Owns.** That a condition decides each branch of a page on its own: rows that match, rows it
//!   fails on, and rows too large to evaluate together or at all. That only an executor that closed
//!   ends a statement early.
//! - **Depends on.** The compiled condition and an executor whose bulk memory a test can outgrow.
//! - **Must not know.** Which task keeps the rows or what happens to the ones that match.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{ArrayRef, Int64Array, StringArray};
use meticulous::ResultExt as _;
use nervix_execution::{ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_models::{
    BinaryOperator, Expression, FieldName, FieldReference, FieldScope, Literal, ParseAsType,
    SchemaField,
};
use nervix_primitives::sync::StdArc;
use ubyte::ByteUnit;

use super::*;
use crate::runtime::{
    state_table_filter::StateTableScopes,
    test_fixtures::{named, string_branch_key},
};

/// One row of the table the tests judge.
#[derive(Clone)]
struct Row {
    divisor: i64,
    note: String,
}

/// Rows of the branches of a page, each with the key it has.
struct Rows {
    numbered: NumberedRows,
    branches: Vec<(BranchKey, Vec<Row>)>,
}

impl Rows {
    fn of(branches: impl IntoIterator<Item = (&'static str, Vec<Row>)>) -> Self {
        let branches = branches
            .into_iter()
            .map(|(tenant, rows)| {
                let key = string_branch_key("tenant", tenant)
                    .assured("the fixture's key names its tenant");
                (key, rows)
            })
            .collect::<Vec<_>>();
        Self {
            numbered: NumberedRows::of(branches.iter().map(|(_, rows)| rows.len())),
            branches,
        }
    }
}

impl RowsToJudge for Rows {
    fn numbered(&self) -> &NumberedRows {
        &self.numbered
    }

    fn key(&self, branch: usize) -> Option<&BranchKey> {
        Some(&self.branches[branch].0)
    }

    fn state_columns(
        &self,
        filter: &CompiledStateTableFilter,
        rows: Range<usize>,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        let rows = self
            .numbered
            .within(rows)
            .flat_map(|part| &self.branches[part.branch].1[part.rows])
            .collect::<Vec<_>>();
        let mut columns = Vec::new();
        for column in filter.state_columns() {
            let array: ArrayRef = match column {
                0 => StdArc::new(Int64Array::from_iter_values(
                    rows.iter().map(|row| row.divisor),
                )),
                _ => StdArc::new(StringArray::from_iter_values(
                    rows.iter().map(|row| &row.note),
                )),
            };
            columns.push(
                TypedArray::try_from_array_ref(array)
                    .assured("both fixture columns have a type the VM reads"),
            );
        }
        Ok(columns)
    }
}

fn short(divisor: i64) -> Row {
    Row {
        divisor,
        note: String::new(),
    }
}

fn long(divisor: i64, bytes: usize) -> Row {
    Row {
        divisor,
        note: "n".repeat(bytes),
    }
}

pub(in crate::runtime::state_change) fn field(name: &str, ty: ParseAsType) -> SchemaField {
    SchemaField {
        name: named(name),
        ty,
        optional: false,
        sensitive: false,
    }
}

pub(in crate::runtime::state_change) fn column(scope: FieldScope, name: &str) -> Expression {
    Expression::Field(FieldReference::scoped(scope, named::<FieldName>(name)))
}

pub(in crate::runtime::state_change) fn binary(
    operator: BinaryOperator,
    left: Expression,
    right: Expression,
) -> Expression {
    Expression::Binary {
        operator,
        left: Box::new(left),
        right: Box::new(right),
    }
}

fn condition(expression: &Expression) -> UnitCondition {
    let filter = CompiledStateTableFilter::compile(
        expression,
        StateTableScopes {
            parametrized: true,
            branch: &[field("tenant", ParseAsType::String)],
            state: &[
                field("divisor", ParseAsType::I64),
                field("note", ParseAsType::String),
            ],
            key: None,
        },
        None,
    )
    .assured("the fixture's condition compiles");
    UnitCondition {
        filter,
        partition: 0,
        now: Timestamp::from_unix_nanos(1),
    }
}

/// `100 / state.divisor > 10`, which fails on a row whose divisor is zero.
fn hundredth_above_ten() -> Expression {
    binary(
        BinaryOperator::GreaterThan,
        binary(
            BinaryOperator::Divide,
            Expression::Literal(Literal::I64(100)),
            column(FieldScope::State, "divisor"),
        ),
        Expression::Literal(Literal::I64(10)),
    )
}

/// `state.note != ''`, which reads the column a test makes large.
fn has_a_note() -> Expression {
    binary(
        BinaryOperator::NotEqual,
        column(FieldScope::State, "note"),
        Expression::Literal(Literal::String(String::new())),
    )
}

/// The verdict on each branch: the rows that match by their index in the branch, or the failure.
async fn verdicts(
    executor: &Executor,
    condition: &Expression,
    rows: &Rows,
) -> Vec<Result<Vec<usize>, StateChangeFailure>> {
    let Ok(judgement) = self::condition(condition).judge(executor, rows).await else {
        panic!("the fixture's executor admits work");
    };
    (0..rows.branches.len())
        .map(
            |branch| match judgement.of_branch(rows.numbered(), branch) {
                BranchVerdict::Decided { matched, .. } => {
                    assert_eq!(matched.len(), rows.branches[branch].1.len());
                    Ok(matched.set_indices().collect())
                }
                BranchVerdict::Failed(failure) => Err(failure),
            },
        )
        .collect()
}

/// An executor whose bulk memory holds one mebibyte.
fn one_mebibyte_of_bulk() -> Executor {
    Executor::new(ExecutionConfig {
        data: nervix_execution::DataLimits {
            data: ubyte::ByteUnit::Byte((ByteUnit::Mebibyte(1)).as_u64() / 2),
            completion_extra: ubyte::ByteUnit::Byte((ByteUnit::Mebibyte(1)).as_u64().div_ceil(2)),
            ..nervix_execution::ExecutionConfig::default().data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(1),
            snapshot_section_bytes: ByteUnit::Kibibyte(256),
            snapshot_record_bytes: ByteUnit::Kibibyte(64),
            snapshot_header_bytes: ByteUnit::Kibibyte(16),
            bulk_chunk_bytes: ByteUnit::Kibibyte(16),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("two sections, a header and a chunk fit one mebibyte")
}

#[test]
fn numbered_rows_name_the_branch_and_the_place_of_each_row() {
    let numbered = NumberedRows::of([2, 0, 3, 0, 1].into_iter());
    let parts = |rows: Range<usize>| {
        numbered
            .within(rows)
            .map(|part| (part.branch, part.rows))
            .collect::<Vec<_>>()
    };
    assert_eq!(parts(0..6), [(0, 0..2), (2, 0..3), (4, 0..1)]);
    assert_eq!(parts(1..4), [(0, 1..2), (2, 0..2)]);
    assert_eq!(parts(5..6), [(4, 0..1)]);
    assert_eq!(parts(2..2), []);
    let holding = (0..6)
        .map(|row| numbered.branch_of(row))
        .collect::<Vec<_>>();
    assert_eq!(holding, [0, 0, 2, 2, 2, 4]);
}

/// An executor closes as its node turns off, which is no failure of the rows. A chunk too large for
/// the node's memory is divided, and whatever else fails belongs to the rows of the chunk.
#[test]
fn only_a_closed_executor_ends_a_statement_early() {
    let closed_pool = Report::new(ExecutionError::PoolClosed { class: "data path" })
        .change_context(StateTableFilterError::Execution);
    let closed_budget = Report::new(AdmissionError::BudgetClosed { class: "bulk" })
        .change_context(StateTableFilterError::Admission);
    for closed in [closed_pool, closed_budget] {
        assert!(matches!(ChunkRefusal::of(&closed), ChunkRefusal::Closed));
    }

    let too_large = Report::new(AdmissionError::ExceedsBudget {
        class: "bulk",
        requested: 9,
        capacity: 8,
    })
    .change_context(StateTableFilterError::Admission);
    assert!(matches!(
        ChunkRefusal::of(&too_large),
        ChunkRefusal::TooLarge
    ));

    let failed = Report::new(StateTableFilterError::Execution);
    assert!(matches!(ChunkRefusal::of(&failed), ChunkRefusal::Failed));
}

#[nervix_primitives::test]
async fn a_condition_decides_each_branch_by_its_own_rows() {
    let rows = Rows::of([
        ("eta", vec![short(5), short(50), short(9)]),
        ("gamma", Vec::new()),
        ("beta", vec![short(50)]),
        ("lambda", vec![short(1)]),
    ]);
    let executor = Executor::default();
    assert_eq!(
        verdicts(&executor, &hundredth_above_ten(), &rows).await,
        [Ok(vec![0, 2]), Ok(vec![]), Ok(vec![]), Ok(vec![0])]
    );

    let of_one_tenant = binary(
        BinaryOperator::And,
        binary(
            BinaryOperator::Equal,
            column(FieldScope::Branch, "tenant"),
            Expression::Literal(Literal::String("eta".to_string())),
        ),
        binary(
            BinaryOperator::LessThan,
            column(FieldScope::State, "divisor"),
            Expression::Literal(Literal::I64(10)),
        ),
    );
    assert_eq!(
        verdicts(&executor, &of_one_tenant, &rows).await,
        [Ok(vec![0, 2]), Ok(vec![]), Ok(vec![]), Ok(vec![])]
    );
}

/// The rows of one branch are changed together or not at all, so a row the condition fails on keeps
/// the branch's other rows as well, while its neighbours in the same evaluation are decided.
#[nervix_primitives::test]
async fn a_row_the_condition_fails_on_leaves_only_its_branch_undecided() {
    let rows = Rows::of([
        ("eta", vec![short(5)]),
        ("gamma", vec![short(5), short(0), short(5)]),
        ("beta", vec![short(5), short(50)]),
    ]);
    assert_eq!(
        verdicts(&Executor::default(), &hundredth_above_ten(), &rows).await,
        [
            Ok(vec![0]),
            Err(StateChangeFailure::ConditionFailed),
            Ok(vec![0]),
        ]
    );
}

#[nervix_primitives::test]
async fn rows_beyond_one_evaluation_keep_their_places() {
    let evaluation = STATE_TABLE_FILTER_CHUNK_ROWS;
    let mut first = vec![short(50); evaluation - 1];
    first[7] = short(5);
    let mut second = vec![short(50); evaluation + 2];
    second[0] = short(5);
    second[1] = short(5);
    second[evaluation + 1] = short(5);
    let mut third = vec![short(5); 3];
    third[2] = short(0);
    let rows = Rows::of([("eta", first), ("gamma", second), ("beta", third)]);
    assert_eq!(
        verdicts(&Executor::default(), &hundredth_above_ten(), &rows).await,
        [
            Ok(vec![7]),
            Ok(vec![0, 1, evaluation + 1]),
            Err(StateChangeFailure::ConditionFailed),
        ]
    );
}

/// Four hundred rows of eight kibibytes need more than the node's bulk memory together, so they are
/// evaluated in parts, and a single row that needs more on its own fails its branch alone.
#[nervix_primitives::test]
async fn rows_too_large_to_evaluate_together_are_divided_down_to_one() {
    let mut first = vec![long(1, 8 * 1024); 400];
    first[3] = short(1);
    let rows = Rows::of([
        ("eta", first),
        (
            "gamma",
            vec![long(1, 16), long(1, 2 * 1024 * 1024), long(1, 16)],
        ),
        ("beta", vec![long(1, 16), short(1)]),
    ]);
    let mut noted = (0..400).collect::<Vec<_>>();
    noted.remove(3);
    assert_eq!(
        verdicts(&one_mebibyte_of_bulk(), &has_a_note(), &rows).await,
        [
            Ok(noted),
            Err(StateChangeFailure::RowsTooLarge),
            Ok(vec![0]),
        ]
    );
}
