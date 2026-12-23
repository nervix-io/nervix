//! Pure partition lookup and column layout for `SHOW … STATE <table> [WHERE <condition>]`.
//!
//! Layer: decisions.
//! - **Owns.** Extracting the partitions a read has to visit from top-level `WHERE` conjuncts,
//!   mapping scheduled units to partition numbers, building flat state-table column declarations,
//!   and formatting offered-table / offered-column refusal details.
//! - **Depends on.** Vocabulary models (`Expression`, `SchemaField`, `ResolvedParametrization`,
//!   `BranchKeyFingerprint`, `StateTableColumn`, `Unit`) and canonical JSON value serialization.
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
    ResolvedParametrizerPartitions, SchemaField, StateTableColumn, StateTableColumnScope,
    UnaryOperator, Unit, UnitKind, fixed_state_tables,
};
use serde_json::{Number as JsonNumber, Value as JsonValue};

/// Which partition owner(s) a state-table read must contact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionLookup {
    /// Contact every scheduled unit of the entity.
    All,
    /// Contact only the unit owning this partition number.
    Only(u32),
    /// The condition contradicts itself on the partition or the branch, so no row can match and
    /// no unit needs to be contacted.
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

/// The partitions the top-level `AND` conjuncts of `where_clause` leave a read to visit.
///
/// Any conjunct that is not a simple literal equality on `partition` or `branch.<field>` is left
/// for the owner-side VM filter. On a non-transitioning direct-hash parametrizer, fixing every
/// branch field also narrows the lookup to the branch's single owning partition. Two different
/// values for one branch field leave none.
pub(crate) fn plan_partition_lookup(
    where_clause: Option<&Expression>,
    parametrization: &ResolvedParametrization,
    moving_partitions: bool,
) -> PartitionLookup {
    let (branch_fields, partitions) = match parametrization {
        ResolvedParametrization::Parametrized {
            schema, partitions, ..
        } if !schema.fields.is_empty() => (schema.fields.as_slice(), Some(*partitions)),
        ResolvedParametrization::AwaitingTopology { schema, .. } if !schema.fields.is_empty() => {
            (schema.fields.as_slice(), None)
        }
        _ => return PartitionLookup::All,
    };
    let Some(condition) = where_clause else {
        return PartitionLookup::All;
    };

    let mut conjuncts = Vec::new();
    collect_conjuncts(condition, &mut conjuncts);

    let mut partition = PartitionLookup::All;
    let mut fixed_branch: BTreeMap<String, JsonValue> = BTreeMap::new();

    for conjunct in conjuncts {
        let Expression::Binary {
            operator: BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        } = conjunct
        else {
            continue;
        };
        if let Some((reference, value_expr)) = match_field_equality(left, right) {
            match reference.scope {
                FieldScope::Bare if reference.field.as_str().eq_ignore_ascii_case("partition") => {
                    if let Some(part) = extract_u32_literal(value_expr) {
                        partition = partition.intersect(PartitionLookup::Only(part));
                    }
                }
                FieldScope::Branch => {
                    if let Some(declared) = branch_fields
                        .iter()
                        .find(|field| field.name == reference.field)
                        && let Some(json) = extract_branch_json_literal(value_expr, &declared.ty)
                    {
                        let name = declared.name.as_str().to_string();
                        match fixed_branch.get(&name) {
                            Some(existing) if existing != &json => {
                                return PartitionLookup::Empty;
                            }
                            _ => {
                                fixed_branch.insert(name, json);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    if fixed_branch.len() == branch_fields.len()
        && !moving_partitions
        && let Some(partitions @ ResolvedParametrizerPartitions::Direct(_)) = partitions
    {
        let canonical = serde_json::to_string(&fixed_branch)
            .ok()
            .assured("canonical branch-key JSON values serialize without error");
        let fingerprint = BranchKeyFingerprint::of_canonical_text(&canonical);
        let owner = partitions.unit_of(fingerprint.partition_seed());
        partition = partition.intersect(PartitionLookup::Only(partition_number_of_unit(owner)));
    }
    partition
}

pub(super) fn collect_conjuncts<'a>(expr: &'a Expression, out: &mut Vec<&'a Expression>) {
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
) -> Option<(&'a FieldReference, &'a Expression)> {
    match (left, right) {
        (Expression::Field(reference), value) | (value, Expression::Field(reference))
            if !matches!(value, Expression::Field(_)) =>
        {
            Some((reference, value))
        }
        _ => None,
    }
}

pub(super) fn extract_signed_integer(expr: &Expression) -> Option<i128> {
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

/// Converts a literal expression matching `expected` into the exact canonical JSON value produced
/// by `BranchKey::from_fields` (`CanonicalValueJson`). Returns `None` when the expression is not a
/// safely matchable literal (for example, float `0.0` / `-0.0` or non-finite values, which fall
/// back to VM evaluation).
fn extract_branch_json_literal(expr: &Expression, expected: &ParseAsType) -> Option<JsonValue> {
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
            Expression::Literal(Literal::String(value)) => Some(JsonValue::String(value.clone())),
            _ => None,
        },
        ParseAsType::Bool => match inner {
            Expression::Literal(Literal::Bool(value)) => Some(JsonValue::Bool(*value)),
            _ => None,
        },
        ParseAsType::Duration => match inner {
            Expression::Literal(Literal::Duration(value)) => {
                Some(JsonValue::String(value.to_string()))
            }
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

fn extract_branch_integer_literal(inner: &Expression, expected: &ParseAsType) -> Option<JsonValue> {
    let value = extract_signed_integer(inner)?;
    let number = match expected {
        ParseAsType::I8 => i8::try_from(value).ok().map(JsonNumber::from),
        ParseAsType::I16 => i16::try_from(value).ok().map(JsonNumber::from),
        ParseAsType::I32 => i32::try_from(value).ok().map(JsonNumber::from),
        ParseAsType::I64 => i64::try_from(value).ok().map(JsonNumber::from),
        ParseAsType::U8 => u8::try_from(value).ok().map(JsonNumber::from),
        ParseAsType::U16 => u16::try_from(value).ok().map(JsonNumber::from),
        ParseAsType::U32 => u32::try_from(value).ok().map(JsonNumber::from),
        ParseAsType::U64 => u64::try_from(value).ok().map(JsonNumber::from),
        _ => None,
    }?;
    Some(JsonValue::Number(number))
}

fn extract_branch_float_literal(inner: &Expression, expected: &ParseAsType) -> Option<JsonValue> {
    let value = extract_float_literal(inner)?;
    if !value.is_finite() || value == 0.0 {
        return None;
    }
    let normalized = match expected {
        ParseAsType::F32 => {
            let narrowed: f32 = value.approx_into();
            if !narrowed.is_finite() || narrowed == 0.0 {
                return None;
            }
            f64::from(narrowed)
        }
        ParseAsType::F64 => value,
        _ => return None,
    };
    JsonNumber::from_f64(normalized).map(JsonValue::Number)
}

pub(super) fn extract_float_literal(expr: &Expression) -> Option<f64> {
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
/// A reorderer's `pending` table ends with every `ordering_key.<field>` of `ordering_key`, the
/// fields of the key its rows are ordered by, which every other table leaves empty.
pub(crate) fn state_table_columns(
    parametrized: bool,
    branch_fields: &[SchemaField],
    state_fields: &[SchemaField],
    ordering_key: &[SchemaField],
) -> Vec<StateTableColumn> {
    let capacity =
        usize::from(parametrized) + branch_fields.len() + state_fields.len() + ordering_key.len();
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
    for field in ordering_key {
        columns.push(StateTableColumn {
            scope: StateTableColumnScope::OrderingKey,
            field: field.clone(),
        });
    }
    columns
}

/// Human-readable refusal detail listing the tables offered by an entity kind.
pub(crate) fn unknown_table_detail(kind: ModelKind, requested: &FieldName) -> String {
    format!(
        "unknown state table '{requested}'; offered tables: {}",
        fixed_state_tables(kind).join(", ")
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
        let lookup = plan_partition_lookup(Some(&cond), &param, false);
        assert_eq!(lookup, PartitionLookup::Only(2));
        assert!(lookup.matches_unit(Unit::partition(2)));
        assert!(!lookup.matches_unit(Unit::partition(1)));

        let reversed = eq(Expression::Literal(Literal::I64(3)), bare("partition"));
        assert_eq!(
            plan_partition_lookup(Some(&reversed), &param, false),
            PartitionLookup::Only(3)
        );

        let contradiction = and(
            eq(bare("partition"), Expression::Literal(Literal::I64(1))),
            eq(bare("partition"), Expression::Literal(Literal::I64(2))),
        );
        assert_eq!(
            plan_partition_lookup(Some(&contradiction), &param, false),
            PartitionLookup::Empty
        );

        let two_tenants = and(
            eq(
                branch_ref("tenant"),
                Expression::Literal(Literal::String("acme".to_string())),
            ),
            eq(
                branch_ref("tenant"),
                Expression::Literal(Literal::String("globex".to_string())),
            ),
        );
        assert_eq!(
            plan_partition_lookup(Some(&two_tenants), &param, false),
            PartitionLookup::Empty
        );
    }

    #[test]
    fn full_branch_key_prunes_to_the_partition_a_direct_parametrizer_places_it_in() {
        let param = direct_parametrization(
            vec![
                field("tenant", ParseAsType::String),
                field("region", ParseAsType::U32),
            ],
            4,
        );
        // A part of the key names no partition.
        let partial = eq(
            branch_ref("tenant"),
            Expression::Literal(Literal::String("acme".to_string())),
        );
        assert_eq!(
            plan_partition_lookup(Some(&partial), &param, false),
            PartitionLookup::All
        );

        // The whole key names its owning partition when that one is direct and not moving.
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

        assert_eq!(
            plan_partition_lookup(Some(&full), &param, false),
            PartitionLookup::Only(expected_part)
        );

        // During a partition transition or on inherited partitions, keep PartitionLookup::All.
        assert_eq!(
            plan_partition_lookup(Some(&full), &param, true),
            PartitionLookup::All
        );

        let inherited = inherited_parametrization(
            vec![
                field("tenant", ParseAsType::String),
                field("region", ParseAsType::U32),
            ],
            4,
        );
        assert_eq!(
            plan_partition_lookup(Some(&full), &inherited, false),
            PartitionLookup::All
        );

        // Contradictory partition + full direct branch key yields Empty.
        let wrong_part = (expected_part + 1) % 4;
        let conflicting = and(
            full,
            eq(
                bare("partition"),
                Expression::Literal(Literal::I64(i64::from(wrong_part))),
            ),
        );
        assert_eq!(
            plan_partition_lookup(Some(&conflicting), &param, false),
            PartitionLookup::Empty
        );
    }

    #[test]
    fn float_zero_names_no_partition_for_ieee_safety() {
        let param = direct_parametrization(vec![field("score", ParseAsType::F64)], 2);
        let zero = eq(
            branch_ref("score"),
            Expression::Literal(Literal::F64(Float64Literal::new(0.0))),
        );
        assert_eq!(
            plan_partition_lookup(Some(&zero), &param, false),
            PartitionLookup::All
        );
    }

    #[test]
    fn state_table_columns_include_partition_and_branch_only_when_parametrized() {
        let branch = vec![field("tenant", ParseAsType::String)];
        let state = vec![field("txn_id", ParseAsType::I64)];

        let param_cols = state_table_columns(true, &branch, &state, &[]);
        assert_eq!(
            param_cols
                .iter()
                .map(|c| c.display_name())
                .collect::<Vec<_>>(),
            vec!["partition", "branch.tenant", "state.txn_id"]
        );

        let unparam_cols = state_table_columns(false, &[], &state, &[]);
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
