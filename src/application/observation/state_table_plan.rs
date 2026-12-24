//! Pure direct-lookup planning and column layout for the statements that name a state table and an
//! optional `WHERE <condition>`.
//!
//! Layer: decisions.
//! - **Owns.** Extracting direct partition and branch lookups from top-level `WHERE` conjuncts,
//!   mapping scheduled units to partition numbers, building flat state-table column declarations,
//!   and formatting offered-table / offered-column refusal details.
//! - **Depends on.** Vocabulary models (`Expression`, `SchemaField`, `ResolvedParametrization`,
//!   `BranchKeyFingerprint`, `StateTableColumn`, `Unit`), typed runtime values and canonical JSON
//!   value serialization.
//! - **Must not know.** Runtime tasks, Arrow batches, interconnect exchanges, sessions or clocks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeMap;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_models::{
    BinaryOperator, BranchKeyFingerprint, ConversionFunction, Expression, FieldName,
    FieldReference, FieldScope, Literal, ModelKind, ParseAsType, ResolvedParametrization,
    ResolvedParametrizerPartitions, SchemaField, StateInspectionBranchSelection, StateTable,
    StateTableColumn, StateTableColumnScope, UnaryOperator, Unit, UnitKind,
};
use ordered_float::OrderedFloat;
use serde_json::{Number as JsonNumber, Value as JsonValue};

use crate::{runtime::state_table_filter::StateTableKey, runtime_schema::RuntimeValue};

/// Which partition owner(s) a state-table read must contact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionLookup {
    /// Contact every scheduled unit of the entity.
    All,
    /// Contact only the unit owning this partition number.
    Only(u32),
    /// The condition's partition constraints are contradictory; zero units need to be contacted.
    Empty,
}

impl PartitionLookup {
    fn intersect(self, other: Self) -> Self {
        match (self, other) {
            (Self::Empty, _) | (_, Self::Empty) => Self::Empty,
            (Self::All, next) | (next, Self::All) => next,
            (Self::Only(a), Self::Only(b)) if a == b => Self::Only(a),
            (Self::Only(_), Self::Only(_)) => Self::Empty,
        }
    }

    /// Whether a scheduled `unit` of a parametrized entity matches this partition filter.
    pub(crate) fn matches_unit(self, unit: Unit) -> bool {
        match self {
            Self::All => true,
            Self::Only(wanted) => partition_number_of_unit(unit) == wanted,
            Self::Empty => false,
        }
    }
}

/// Which branch(es) inside each contacted unit a state-table read must inspect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BranchLookup {
    /// Walk every branch in the unit's table.
    All,
    /// Look up this single branch directly by fingerprint.
    Only(BranchKeyFingerprint),
    /// The condition's branch constraints are contradictory; zero rows can match.
    Empty,
}

/// The direct partition and branch lookup plan extracted from a `WHERE` condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectStateTableLookup {
    pub(crate) partition: PartitionLookup,
    pub(crate) branch: BranchLookup,
}

impl DirectStateTableLookup {
    /// Whether the direct lookup already proves no row can match without contacting any owner.
    pub(crate) fn is_empty(self) -> bool {
        self.partition == PartitionLookup::Empty || self.branch == BranchLookup::Empty
    }

    /// The owner-side branch selection to send to each contacted unit.
    pub(crate) fn owner_selection(self, parametrized: bool) -> StateInspectionBranchSelection {
        if !parametrized {
            return StateInspectionBranchSelection::Unparametrized;
        }
        match self.branch {
            BranchLookup::Only(fingerprint) => StateInspectionBranchSelection::Branch(fingerprint),
            BranchLookup::All | BranchLookup::Empty => StateInspectionBranchSelection::All,
        }
    }
}

/// The `partition` column value (`U32`) for a scheduled unit of a parametrized node.
///
/// A single-partition parametrizer schedules `Unit::SINGLE`, whose partition number is `0`.
pub(crate) fn partition_number_of_unit(unit: Unit) -> u32 {
    match unit.kind() {
        UnitKind::Single => 0,
        UnitKind::Partition(index) => index,
        UnitKind::Instance(_) => 0,
    }
}

/// Extracts direct partition and single-branch lookup hints from top-level `AND` conjuncts of
/// `where_clause`.
///
/// Any conjunct that is not a simple literal equality on `partition` or `branch.<field>` is left
/// for the owner-side VM filter. On a non-transitioning direct-hash parametrizer, fixing every
/// branch field also narrows the partition lookup to the branch's single owning partition.
pub(crate) fn plan_direct_lookup(
    where_clause: Option<&Expression>,
    parametrization: &ResolvedParametrization,
    moving_partitions: bool,
) -> DirectStateTableLookup {
    let (branch_fields, partitions) = match parametrization {
        ResolvedParametrization::Parametrized {
            schema, partitions, ..
        } if !schema.fields.is_empty() => (schema.fields.as_slice(), Some(*partitions)),
        ResolvedParametrization::AwaitingTopology { schema, .. } if !schema.fields.is_empty() => {
            (schema.fields.as_slice(), None)
        }
        _ => {
            return DirectStateTableLookup {
                partition: PartitionLookup::All,
                branch: BranchLookup::All,
            };
        }
    };
    let Some(condition) = where_clause else {
        return DirectStateTableLookup {
            partition: PartitionLookup::All,
            branch: BranchLookup::All,
        };
    };

    let mut partition = fixed_partition(condition);
    let branch = match fixed_branch(condition, branch_fields) {
        FixedBranch::Open => BranchLookup::All,
        FixedBranch::Contradictory => BranchLookup::Empty,
        FixedBranch::Key(key) => {
            let fingerprint = BranchKeyFingerprint::of_canonical_text(&canonical_key_text(&key));
            if !moving_partitions
                && let Some(ResolvedParametrizerPartitions::Direct(count)) = partitions
            {
                let owner_unit = ResolvedParametrizerPartitions::Direct(count)
                    .unit_of(fingerprint.partition_seed());
                partition = partition
                    .intersect(PartitionLookup::Only(partition_number_of_unit(owner_unit)));
            }
            BranchLookup::Only(fingerprint)
        }
    };

    DirectStateTableLookup { partition, branch }
}

/// What the top-level `AND` conjuncts of a condition say about the branch key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FixedBranch {
    /// They leave at least one field of the key open.
    Open,
    /// They fix every field of the key to one value.
    Key(BTreeMap<FieldName, RuntimeValue>),
    /// They ask for two different values of one field, so no branch meets them.
    Contradictory,
}

/// The branch key the literal equalities among the top-level conjuncts of `condition` fix, for a
/// key of `branch_fields`.
///
/// A conjunct that is no such equality is left for the owner-side VM filter, which evaluates the
/// whole condition on whatever branch was found.
pub(crate) fn fixed_branch(condition: &Expression, branch_fields: &[SchemaField]) -> FixedBranch {
    let mut fixed = BTreeMap::new();
    for equality in literal_equalities(condition) {
        if equality.field.scope != FieldScope::Branch {
            continue;
        }
        let Some(declared) = branch_fields
            .iter()
            .find(|field| field.name == equality.field.field)
        else {
            continue;
        };
        let Some(value) = extract_branch_literal(equality.value, &declared.ty) else {
            continue;
        };
        if fixed
            .get(&declared.name)
            .is_some_and(|existing| existing != &value)
        {
            return FixedBranch::Contradictory;
        }
        fixed.insert(declared.name.clone(), value);
    }
    if branch_fields.is_empty() || fixed.len() != branch_fields.len() {
        return FixedBranch::Open;
    }
    FixedBranch::Key(fixed)
}

/// The partition the literal equalities among the top-level conjuncts of `condition` fix.
fn fixed_partition(condition: &Expression) -> PartitionLookup {
    let mut partition = PartitionLookup::All;
    for equality in literal_equalities(condition) {
        let reads_partition = equality.field.scope == FieldScope::Bare
            && equality
                .field
                .field
                .as_str()
                .eq_ignore_ascii_case("partition");
        if reads_partition && let Some(number) = extract_u32_literal(equality.value) {
            partition = partition.intersect(PartitionLookup::Only(number));
        }
    }
    partition
}

/// A conjunct that compares one field with something that is no field.
struct LiteralEquality<'a> {
    field: &'a FieldReference,
    value: &'a Expression,
}

fn literal_equalities(condition: &Expression) -> impl Iterator<Item = LiteralEquality<'_>> {
    let mut conjuncts = Vec::new();
    collect_conjuncts(condition, &mut conjuncts);
    conjuncts.into_iter().filter_map(|conjunct| {
        let Expression::Binary {
            operator: BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        } = conjunct
        else {
            return None;
        };
        match_field_equality(left, right)
    })
}

fn collect_conjuncts<'a>(expr: &'a Expression, out: &mut Vec<&'a Expression>) {
    if let Expression::Binary {
        operator: BinaryOperator::And,
        left,
        right,
    } = expr
    {
        collect_conjuncts(left, out);
        collect_conjuncts(right, out);
    } else {
        out.push(expr);
    }
}

fn match_field_equality<'a>(
    left: &'a Expression,
    right: &'a Expression,
) -> Option<LiteralEquality<'a>> {
    match (left, right) {
        (Expression::Field(field), value) | (value, Expression::Field(field))
            if !matches!(value, Expression::Field(_)) =>
        {
            Some(LiteralEquality { field, value })
        }
        _ => None,
    }
}

fn extract_signed_integer(expr: &Expression) -> Option<i128> {
    match expr {
        Expression::Literal(Literal::I64(value)) => Some(i128::from(*value)),
        Expression::Unary {
            operator: UnaryOperator::Negate,
            expression,
        } => match expression.as_ref() {
            Expression::Literal(Literal::I64(value)) if *value >= 0 => Some(-i128::from(*value)),
            _ => None,
        },
        _ => None,
    }
}

fn extract_u32_literal(expr: &Expression) -> Option<u32> {
    if let Some(value) = extract_signed_integer(expr) {
        return u32::try_from(value).ok();
    }
    if let Expression::Conversion {
        expression,
        function: ConversionFunction::Cast,
        target: Some(ParseAsType::U32),
    } = expr
        && let Some(value) = extract_signed_integer(expression)
    {
        return u32::try_from(value).ok();
    }
    None
}

/// The value of a branch key field of type `expected` that a literal expression writes. Returns
/// `None` when the expression is not a safely matchable literal (for example, float `0.0` / `-0.0`
/// or non-finite values, which fall back to VM evaluation).
fn extract_branch_literal(expr: &Expression, expected: &ParseAsType) -> Option<RuntimeValue> {
    let inner = match expr {
        Expression::Conversion {
            expression,
            function: ConversionFunction::Cast,
            target: Some(target),
        } if target == expected => expression.as_ref(),
        other => other,
    };
    match expected {
        ParseAsType::String => match inner {
            Expression::Literal(Literal::String(value)) => {
                Some(RuntimeValue::String(value.clone()))
            }
            _ => None,
        },
        ParseAsType::Bool => match inner {
            Expression::Literal(Literal::Bool(value)) => Some(RuntimeValue::Bool(*value)),
            _ => None,
        },
        ParseAsType::Duration => match inner {
            Expression::Literal(Literal::Duration(value)) => Some(RuntimeValue::Duration(*value)),
            _ => None,
        },
        ParseAsType::I8
        | ParseAsType::I16
        | ParseAsType::I32
        | ParseAsType::I64
        | ParseAsType::U8
        | ParseAsType::U16
        | ParseAsType::U32
        | ParseAsType::U64 => extract_branch_integer_literal(inner, expected),
        ParseAsType::F32 | ParseAsType::F64 => extract_branch_float_literal(inner, expected),
        // No literal writes a DECIMAL yet, so a decimal key field is never fixed by one.
        ParseAsType::Bytes
        | ParseAsType::Datetime
        | ParseAsType::Decimal(_)
        | ParseAsType::Array { .. }
        | ParseAsType::Vec { .. } => None,
    }
}

fn extract_branch_integer_literal(
    inner: &Expression,
    expected: &ParseAsType,
) -> Option<RuntimeValue> {
    let value = extract_signed_integer(inner)?;
    match expected {
        ParseAsType::I8 => i8::try_from(value).ok().map(RuntimeValue::I8),
        ParseAsType::I16 => i16::try_from(value).ok().map(RuntimeValue::I16),
        ParseAsType::I32 => i32::try_from(value).ok().map(RuntimeValue::I32),
        ParseAsType::I64 => i64::try_from(value).ok().map(RuntimeValue::I64),
        ParseAsType::U8 => u8::try_from(value).ok().map(RuntimeValue::U8),
        ParseAsType::U16 => u16::try_from(value).ok().map(RuntimeValue::U16),
        ParseAsType::U32 => u32::try_from(value).ok().map(RuntimeValue::U32),
        ParseAsType::U64 => u64::try_from(value).ok().map(RuntimeValue::U64),
        _ => None,
    }
}

fn extract_branch_float_literal(
    inner: &Expression,
    expected: &ParseAsType,
) -> Option<RuntimeValue> {
    let value = extract_float_literal(inner)?;
    if !value.is_finite() || value == 0.0 {
        return None;
    }
    match expected {
        ParseAsType::F32 => {
            let narrowed: f32 = value.approx_into();
            if !narrowed.is_finite() || narrowed == 0.0 {
                return None;
            }
            Some(RuntimeValue::F32(OrderedFloat(narrowed)))
        }
        ParseAsType::F64 => Some(RuntimeValue::F64(OrderedFloat(value))),
        _ => None,
    }
}

/// The canonical text of a branch key whose every field a literal fixed, exactly as the runtime
/// writes it for the same values, so both have one fingerprint.
fn canonical_key_text(key: &BTreeMap<FieldName, RuntimeValue>) -> String {
    let fields = key
        .iter()
        .map(|(name, value)| (name.as_str(), canonical_literal_json(value)))
        .collect::<BTreeMap<_, _>>();
    serde_json::to_string(&fields)
        .ok()
        .assured("canonical branch-key JSON values serialize without error")
}

/// The JSON value the canonical text of a branch key holds for a value a literal can fix.
fn canonical_literal_json(value: &RuntimeValue) -> JsonValue {
    match value {
        RuntimeValue::String(value) => JsonValue::String(value.clone()),
        RuntimeValue::Bool(value) => JsonValue::Bool(*value),
        RuntimeValue::Duration(value) => JsonValue::String(value.to_string()),
        RuntimeValue::I8(value) => JsonValue::from(*value),
        RuntimeValue::I16(value) => JsonValue::from(*value),
        RuntimeValue::I32(value) => JsonValue::from(*value),
        RuntimeValue::I64(value) => JsonValue::from(*value),
        RuntimeValue::U8(value) => JsonValue::from(*value),
        RuntimeValue::U16(value) => JsonValue::from(*value),
        RuntimeValue::U32(value) => JsonValue::from(*value),
        RuntimeValue::U64(value) => JsonValue::from(*value),
        RuntimeValue::F32(value) => canonical_float_json(f64::from(value.into_inner())),
        RuntimeValue::F64(value) => canonical_float_json(value.into_inner()),
        RuntimeValue::Datetime(value) => JsonValue::String(value.to_rfc3339()),
        RuntimeValue::Decimal(value) => JsonValue::String(value.to_string()),
        RuntimeValue::Array(values) | RuntimeValue::Vec(values) => {
            JsonValue::Array(values.iter().map(canonical_literal_json).collect())
        }
    }
}

fn canonical_float_json(value: f64) -> JsonValue {
    JsonNumber::from_f64(value)
        .map(JsonValue::Number)
        .assured("a float literal fixes a key field only while it is finite")
}

fn extract_float_literal(expr: &Expression) -> Option<f64> {
    match expr {
        Expression::Literal(Literal::F64(value)) => Some(value.value()),
        Expression::Unary {
            operator: UnaryOperator::Negate,
            expression,
        } => match expression.as_ref() {
            Expression::Literal(Literal::F64(value)) => Some(-value.value()),
            _ => None,
        },
        _ => None,
    }
}

/// Builds the ordered flat columns of a `StateTablePage`:
/// - when parametrized: `partition` (`U32`), every `branch.<field>`, then every `state.<column>`.
/// - when unparametrized: every `state.<column>`.
///
/// A keyed table ends with every field of `key`, the key its rows carry: a reorderer's `pending`
/// table its `ordering_key.<field>` columns and a correlator's `left` and `right` tables their
/// `correlation_key.<field>` columns. Every other table has no key.
pub(crate) fn state_table_columns(
    parametrized: bool,
    branch_fields: &[SchemaField],
    state_fields: &[SchemaField],
    key: Option<StateTableKey<'_>>,
) -> Vec<StateTableColumn> {
    let key_fields = match key {
        Some(key) => key.fields,
        None => &[],
    };
    let capacity =
        usize::from(parametrized) + branch_fields.len() + state_fields.len() + key_fields.len();
    let mut columns = Vec::with_capacity(capacity);
    if parametrized {
        columns.push(StateTableColumn {
            scope: StateTableColumnScope::Partition,
            field: SchemaField {
                name: FieldName::parse("partition").assured("partition is a valid field name"),
                ty: ParseAsType::U32,
                optional: false,
                sensitive: false,
            },
        });
        for field in branch_fields {
            columns.push(StateTableColumn {
                scope: StateTableColumnScope::Branch,
                field: field.clone(),
            });
        }
    }
    for field in state_fields {
        columns.push(StateTableColumn {
            scope: StateTableColumnScope::State,
            field: field.clone(),
        });
    }
    if let Some(key) = key {
        for field in key.fields {
            columns.push(StateTableColumn {
                scope: key.scope.column_scope(),
                field: field.clone(),
            });
        }
    }
    columns
}

/// Human-readable refusal detail listing the tables offered by an entity kind.
pub(crate) fn unknown_table_detail(kind: ModelKind, requested: &FieldName) -> String {
    let offered = kind
        .state_tables()
        .map(StateTable::name)
        .collect::<Vec<_>>();
    format!(
        "unknown state table '{requested}'; offered tables: {}",
        offered.join(", ")
    )
}

/// Human-readable refusal detail listing the columns offered by a state table.
pub(crate) fn unknown_column_detail(
    scope: &str,
    requested: &str,
    columns: &[StateTableColumn],
) -> String {
    let offered = columns
        .iter()
        .map(StateTableColumn::display_name)
        .collect::<Vec<_>>();
    format!(
        "unknown column '{scope}.{requested}'; offered columns: {}",
        offered.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use nervix_models::{CreateSchema, Float64Literal, ParametrizerName, SchemaName};

    use super::*;

    fn field(name: &str, ty: ParseAsType) -> SchemaField {
        SchemaField {
            name: FieldName::parse(name).assured("valid field name"),
            ty,
            optional: false,
            sensitive: false,
        }
    }

    fn direct_parametrization(fields: Vec<SchemaField>, count: u16) -> ResolvedParametrization {
        ResolvedParametrization::parametrized(
            ParametrizerName::parse("by_key").assured("valid name"),
            CreateSchema {
                labels: Default::default(),
                name: SchemaName::parse("key_schema").assured("valid name"),
                fields,
            },
            ResolvedParametrizerPartitions::Direct(
                NonZeroU16::new(count).assured("non-zero partition count"),
            ),
        )
    }

    fn inherited_parametrization(fields: Vec<SchemaField>, count: u16) -> ResolvedParametrization {
        ResolvedParametrization::parametrized(
            ParametrizerName::parse("by_key").assured("valid name"),
            CreateSchema {
                labels: Default::default(),
                name: SchemaName::parse("key_schema").assured("valid name"),
                fields,
            },
            ResolvedParametrizerPartitions::Inherited(
                NonZeroU16::new(count).assured("non-zero partition count"),
            ),
        )
    }

    fn eq(left: Expression, right: Expression) -> Expression {
        Expression::Binary {
            operator: BinaryOperator::Equal,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    fn and(left: Expression, right: Expression) -> Expression {
        Expression::Binary {
            operator: BinaryOperator::And,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    fn bare(name: &str) -> Expression {
        Expression::Field(FieldReference::bare(
            FieldName::parse(name).assured("valid name"),
        ))
    }

    fn branch_ref(name: &str) -> Expression {
        Expression::Field(FieldReference::scoped(
            FieldScope::Branch,
            FieldName::parse(name).assured("valid name"),
        ))
    }

    fn state_ref(name: &str) -> Expression {
        Expression::Field(FieldReference::scoped(
            FieldScope::State,
            FieldName::parse(name).assured("valid name"),
        ))
    }

    #[test]
    fn partition_equality_prunes_to_single_partition_and_detects_contradiction() {
        let param = direct_parametrization(vec![field("tenant", ParseAsType::String)], 4);
        let cond = and(
            eq(bare("partition"), Expression::Literal(Literal::I64(2))),
            eq(state_ref("txn_id"), Expression::Literal(Literal::I64(99))),
        );
        let plan = plan_direct_lookup(Some(&cond), &param, false);
        assert_eq!(plan.partition, PartitionLookup::Only(2));
        assert_eq!(plan.branch, BranchLookup::All);
        assert!(plan.partition.matches_unit(Unit::partition(2)));
        assert!(!plan.partition.matches_unit(Unit::partition(1)));

        let reversed = eq(Expression::Literal(Literal::I64(3)), bare("partition"));
        assert_eq!(
            plan_direct_lookup(Some(&reversed), &param, false).partition,
            PartitionLookup::Only(3)
        );

        let contradiction = and(
            eq(bare("partition"), Expression::Literal(Literal::I64(1))),
            eq(bare("partition"), Expression::Literal(Literal::I64(2))),
        );
        let empty = plan_direct_lookup(Some(&contradiction), &param, false);
        assert!(empty.is_empty());
        assert_eq!(empty.partition, PartitionLookup::Empty);
    }

    #[test]
    fn a_condition_fixes_a_key_only_by_one_value_for_every_field() {
        let fields = [
            field("tenant", ParseAsType::String),
            field("region", ParseAsType::U32),
        ];
        let tenant = |value: &str| {
            eq(
                branch_ref("tenant"),
                Expression::Literal(Literal::String(value.to_string())),
            )
        };
        let region = |value: i64| {
            eq(
                Expression::Literal(Literal::I64(value)),
                branch_ref("region"),
            )
        };
        let acme_in_seven = FixedBranch::Key(BTreeMap::from([
            (
                fields[0].name.clone(),
                RuntimeValue::String("acme".to_string()),
            ),
            (fields[1].name.clone(), RuntimeValue::U32(7)),
        ]));

        let whole_key = and(tenant("acme"), region(7));
        assert_eq!(fixed_branch(&whole_key, &fields), acme_in_seven);
        let said_twice = and(whole_key.clone(), tenant("acme"));
        assert_eq!(fixed_branch(&said_twice, &fields), acme_in_seven);
        let beside_state = and(
            eq(state_ref("txn_id"), Expression::Literal(Literal::I64(1))),
            whole_key.clone(),
        );
        assert_eq!(fixed_branch(&beside_state, &fields), acme_in_seven);

        let two_tenants = and(whole_key.clone(), tenant("beta"));
        assert_eq!(
            fixed_branch(&two_tenants, &fields),
            FixedBranch::Contradictory
        );

        let one_field = tenant("acme");
        let value_of_no_region = and(tenant("acme"), region(-1));
        let either_key = Expression::Binary {
            operator: BinaryOperator::Or,
            left: Box::new(whole_key),
            right: Box::new(tenant("beta")),
        };
        for open in [one_field, value_of_no_region, either_key] {
            assert_eq!(fixed_branch(&open, &fields), FixedBranch::Open, "{open:?}");
        }
        assert_eq!(
            fixed_branch(&eq(state_ref("a"), state_ref("b")), &[]),
            FixedBranch::Open
        );
    }

    /// A lookup finds a branch by the fingerprint of the key's text, so the text of the values a
    /// condition fixes is the one the branch's own key has.
    #[test]
    fn a_fixed_key_has_the_text_of_the_branch_that_runs() {
        let keys = [
            vec![("tenant", RuntimeValue::String("acme".to_string()))],
            vec![
                (
                    "tenant",
                    RuntimeValue::String("a\"b,c=\\d\n\u{1f600}".to_string()),
                ),
                ("region", RuntimeValue::U32(7)),
                ("active", RuntimeValue::Bool(true)),
            ],
            vec![
                ("b", RuntimeValue::I64(-5)),
                ("a", RuntimeValue::U8(255)),
                ("c", RuntimeValue::String(String::new())),
            ],
        ];
        for key in keys {
            let key = key
                .into_iter()
                .map(|(name, value)| {
                    let name = FieldName::parse(name).assured("valid field name");
                    (name, value)
                })
                .collect::<BTreeMap<_, _>>();
            let running = crate::runtime::BranchKey::from_fields(key.clone())
                .assured("the fixture's key has a field");
            let text = canonical_key_text(&key);
            assert_eq!(text, running.as_str());
            assert_eq!(
                BranchKeyFingerprint::of_canonical_text(&text),
                running.fingerprint()
            );
        }
    }

    #[test]
    fn full_branch_key_uses_direct_branch_lookup_and_prunes_direct_partition() {
        let param = direct_parametrization(
            vec![
                field("tenant", ParseAsType::String),
                field("region", ParseAsType::U32),
            ],
            4,
        );
        // Partial key cannot use direct lookup.
        let partial = eq(
            branch_ref("tenant"),
            Expression::Literal(Literal::String("acme".to_string())),
        );
        assert_eq!(
            plan_direct_lookup(Some(&partial), &param, false),
            DirectStateTableLookup {
                partition: PartitionLookup::All,
                branch: BranchLookup::All,
            }
        );

        // Full key resolves exact fingerprint and owning partition when direct & not moving.
        let full = and(
            eq(
                branch_ref("tenant"),
                Expression::Literal(Literal::String("acme".to_string())),
            ),
            eq(branch_ref("region"), Expression::Literal(Literal::I64(7))),
        );
        let expected_fp =
            BranchKeyFingerprint::of_canonical_text(r#"{"region":7,"tenant":"acme"}"#);
        let expected_unit = ResolvedParametrizerPartitions::Direct(NonZeroU16::new(4).assured("4"))
            .unit_of(expected_fp.partition_seed());
        let expected_part = partition_number_of_unit(expected_unit);

        let plan = plan_direct_lookup(Some(&full), &param, false);
        assert_eq!(plan.branch, BranchLookup::Only(expected_fp));
        assert_eq!(plan.partition, PartitionLookup::Only(expected_part));

        // During a partition transition or on inherited partitions, keep PartitionLookup::All.
        let moving = plan_direct_lookup(Some(&full), &param, true);
        assert_eq!(moving.branch, BranchLookup::Only(expected_fp));
        assert_eq!(moving.partition, PartitionLookup::All);

        let inherited = inherited_parametrization(
            vec![
                field("tenant", ParseAsType::String),
                field("region", ParseAsType::U32),
            ],
            4,
        );
        let inherited_plan = plan_direct_lookup(Some(&full), &inherited, false);
        assert_eq!(inherited_plan.branch, BranchLookup::Only(expected_fp));
        assert_eq!(inherited_plan.partition, PartitionLookup::All);

        // Contradictory partition + full direct branch key yields Empty.
        let wrong_part = (expected_part + 1) % 4;
        let conflicting = and(
            full,
            eq(
                bare("partition"),
                Expression::Literal(Literal::I64(i64::from(wrong_part))),
            ),
        );
        assert!(plan_direct_lookup(Some(&conflicting), &param, false).is_empty());
    }

    #[test]
    fn float_zero_declines_direct_branch_lookup_for_ieee_safety() {
        let param = direct_parametrization(vec![field("score", ParseAsType::F64)], 2);
        let zero = eq(
            branch_ref("score"),
            Expression::Literal(Literal::F64(Float64Literal::new(0.0))),
        );
        let plan = plan_direct_lookup(Some(&zero), &param, false);
        assert_eq!(plan.branch, BranchLookup::All);
        assert_eq!(plan.partition, PartitionLookup::All);
    }

    #[test]
    fn state_table_columns_include_partition_and_branch_only_when_parametrized() {
        let branch = vec![field("tenant", ParseAsType::String)];
        let state = vec![field("txn_id", ParseAsType::I64)];

        let param_cols = state_table_columns(true, &branch, &state, None);
        assert_eq!(
            param_cols
                .iter()
                .map(|c| c.display_name())
                .collect::<Vec<_>>(),
            vec!["partition", "branch.tenant", "state.txn_id"]
        );

        let unparam_cols = state_table_columns(false, &[], &state, None);
        assert_eq!(
            unparam_cols
                .iter()
                .map(|c| c.display_name())
                .collect::<Vec<_>>(),
            vec!["state.txn_id"]
        );
    }

    #[test]
    fn refusal_details_list_offered_tables_and_columns() {
        let missing = FieldName::parse("missing").assured("valid name");
        assert!(
            unknown_table_detail(ModelKind::WindowProcessor, &missing)
                .contains("rows, header, accumulators")
        );
        assert!(unknown_table_detail(ModelKind::Inferencer, &missing).contains("header, state"));
        let detail = unknown_column_detail(
            "state",
            "nope",
            &[
                StateTableColumn {
                    scope: StateTableColumnScope::State,
                    field: field("id", ParseAsType::I64),
                },
                StateTableColumn {
                    scope: StateTableColumnScope::State,
                    field: field("seen_at", ParseAsType::Datetime),
                },
            ],
        );
        assert!(detail.contains("state.id, state.seen_at"));
    }
}
