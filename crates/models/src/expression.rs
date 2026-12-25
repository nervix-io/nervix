use meticulous::OptionExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    BuiltinFunctionName, DurationValue, FieldName, JsonPath, ParametrizerName, ParseAsType,
    RelayName, UdfName,
};

/// An executable Plexus expression with parser-only spans removed.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[rkyv(serialize_bounds(
    __S: rkyv::ser::Writer + rkyv::ser::Allocator,
    __S::Error: rkyv::rancor::Source,
))]
#[rkyv(deserialize_bounds(__D::Error: rkyv::rancor::Source))]
#[rkyv(bytecheck(bounds(__C: rkyv::validation::ArchiveContext)))]
pub enum Expression {
    Literal(Literal),
    Field(FieldReference),
    Unary {
        operator: UnaryOperator,
        #[rkyv(omit_bounds)]
        expression: Box<Self>,
    },
    Binary {
        operator: BinaryOperator,
        #[rkyv(omit_bounds)]
        left: Box<Self>,
        #[rkyv(omit_bounds)]
        right: Box<Self>,
    },
    Conversion {
        #[rkyv(omit_bounds)]
        expression: Box<Self>,
        function: ConversionFunction,
        /// The type argument the author wrote. A declared assignment can supply an omitted type.
        target: Option<ParseAsType>,
    },
    Call {
        function: BuiltinFunctionName,
        #[rkyv(omit_bounds)]
        arguments: Vec<Self>,
        /// The result type the author wrote after the name, as in `SUM::<I64>(input.small)`. Only
        /// a [`TotalFunction`] takes one, and the declared field a whole call fills supplies an
        /// omitted one.
        result_type: Option<ParseAsType>,
    },
    UdfCall {
        function: UdfName,
        #[rkyv(omit_bounds)]
        arguments: Vec<Self>,
    },
    Array(#[rkyv(omit_bounds)] Vec<Self>),
    If {
        #[rkyv(omit_bounds)]
        condition: Box<Self>,
        #[rkyv(omit_bounds)]
        then_result: Box<Self>,
        #[rkyv(omit_bounds)]
        else_result: Box<Self>,
    },
    Case {
        #[rkyv(omit_bounds)]
        operand: Option<Box<Self>>,
        #[rkyv(omit_bounds)]
        branches: Vec<CaseBranch>,
        #[rkyv(omit_bounds)]
        else_result: Option<Box<Self>>,
    },
    /// `<operand> [NOT] IN (<element>, ...)`: whether the operand equals an element of a set of
    /// constants. The set may be empty.
    Membership {
        operator: MembershipOperator,
        #[rkyv(omit_bounds)]
        operand: Box<Self>,
        #[rkyv(omit_bounds)]
        set: Vec<Self>,
    },
    /// `<operand> [NOT] BETWEEN <low> AND <high>`: whether the operand lies in an inclusive range.
    Range {
        operator: RangeOperator,
        #[rkyv(omit_bounds)]
        operand: Box<Self>,
        #[rkyv(omit_bounds)]
        low: Box<Self>,
        #[rkyv(omit_bounds)]
        high: Box<Self>,
    },
    /// `JSON_VALUE[::<target>](document, 'path')`: the value `path` leads to in the JSON text
    /// `document` holds, read as its type. A missing value and JSON null are a typed null, and a
    /// document or value that cannot be read as that type fails the message.
    JsonValue {
        #[rkyv(omit_bounds)]
        document: Box<Self>,
        path: JsonPath,
        /// The type argument the author wrote. A declared assignment can supply an omitted type.
        target: Option<ParseAsType>,
    },
    /// `TRY_JSON_VALUE[::<target>](document, 'path')`: the read `JsonValue` performs, except that a
    /// document or value that cannot be read as its type becomes a typed null instead of failing
    /// the message.
    TryJsonValue {
        #[rkyv(omit_bounds)]
        document: Box<Self>,
        path: JsonPath,
        /// The type argument the author wrote. A declared assignment can supply an omitted type.
        target: Option<ParseAsType>,
    },
    /// `JSON_EXISTS(document, 'path')`: whether `path` leads to a value, JSON null included, in
    /// the JSON text `document` holds. A document that cannot be read fails the message.
    JsonExists {
        #[rkyv(omit_bounds)]
        document: Box<Self>,
        path: JsonPath,
    },
}

/// A builtin whose call chooses its result type: the type written after its name, as in
/// `SUM::<I64>(input.small)`, or the type of the declared field the whole call fills. Every other
/// builtin returns its one result type.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::Display,
    strum::EnumIter,
)]
#[strum(ascii_case_insensitive, serialize_all = "snake_case")]
pub enum TotalFunction {
    /// `SUM` over the rows a window retains, and `sum` over the elements of a list.
    Sum,
    /// `AVG` over the rows a window retains.
    Avg,
    /// `mean` over the elements of a list.
    Mean,
}

impl TotalFunction {
    /// The total `function` names, when its call chooses its result type.
    pub fn of(function: &BuiltinFunctionName) -> Option<Self> {
        function.as_str().parse().ok()
    }
}

/// The function that converts a value or reads a typed value from text.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::Display,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum ConversionFunction {
    Cast,
    TryCast,
    Parse,
    TryParse,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[rkyv(serialize_bounds(
    __S: rkyv::ser::Writer + rkyv::ser::Allocator,
    __S::Error: rkyv::rancor::Source,
))]
#[rkyv(deserialize_bounds(__D::Error: rkyv::rancor::Source))]
#[rkyv(bytecheck(bounds(
    __C: rkyv::validation::ArchiveContext,
    __C::Error: rkyv::rancor::Source,
)))]
pub struct CaseBranch {
    #[rkyv(omit_bounds)]
    pub when: Expression,
    #[rkyv(omit_bounds)]
    pub result: Expression,
}

impl Expression {
    /// A written integer, optionally signed and explicitly cast to an integer type.
    /// This is a literal projection, not expression evaluation or constant folding.
    pub(crate) fn integer_literal(&self) -> Option<i128> {
        match self {
            Self::Literal(Literal::I64(value)) => Some(i128::from(*value)),
            Self::Unary {
                operator: UnaryOperator::Negate,
                expression,
            } => {
                let value = expression.integer_literal()?;
                Some(
                    value
                        .checked_neg()
                        .assured("a signed I64 literal fits within I128"),
                )
            }
            Self::Conversion {
                expression,
                function: ConversionFunction::Cast,
                target:
                    Some(
                        ParseAsType::U8
                        | ParseAsType::I8
                        | ParseAsType::U16
                        | ParseAsType::I16
                        | ParseAsType::U32
                        | ParseAsType::I32
                        | ParseAsType::U64
                        | ParseAsType::I64,
                    ),
            } => expression.integer_literal(),
            _ => None,
        }
    }

    /// Whether evaluating this expression requires a source branch's typed fields.
    pub fn reads_branch_fields(&self) -> bool {
        let mut reads = false;
        self.visit_fields(&mut |field| reads |= field.scope == FieldScope::Branch);
        reads
    }

    pub fn visit_fields(&self, visitor: &mut impl FnMut(&FieldReference)) {
        match self {
            Self::Literal(_) => {}
            Self::Field(field) => visitor(field),
            Self::Unary { expression, .. }
            | Self::Conversion { expression, .. }
            | Self::JsonValue {
                document: expression,
                ..
            }
            | Self::TryJsonValue {
                document: expression,
                ..
            }
            | Self::JsonExists {
                document: expression,
                ..
            } => {
                expression.visit_fields(visitor);
            }
            Self::Binary { left, right, .. } => {
                left.visit_fields(visitor);
                right.visit_fields(visitor);
            }
            Self::Call { arguments, .. } | Self::UdfCall { arguments, .. } => {
                for argument in arguments {
                    argument.visit_fields(visitor);
                }
            }
            Self::Array(items) => {
                for item in items {
                    item.visit_fields(visitor);
                }
            }
            Self::If {
                condition,
                then_result,
                else_result,
            } => {
                condition.visit_fields(visitor);
                then_result.visit_fields(visitor);
                else_result.visit_fields(visitor);
            }
            Self::Case {
                operand,
                branches,
                else_result,
            } => {
                if let Some(operand) = operand {
                    operand.visit_fields(visitor);
                }
                for branch in branches {
                    branch.when.visit_fields(visitor);
                    branch.result.visit_fields(visitor);
                }
                if let Some(else_result) = else_result {
                    else_result.visit_fields(visitor);
                }
            }
            Self::Membership { operand, set, .. } => {
                operand.visit_fields(visitor);
                for element in set {
                    element.visit_fields(visitor);
                }
            }
            Self::Range {
                operand, low, high, ..
            } => {
                operand.visit_fields(visitor);
                low.visit_fields(visitor);
                high.visit_fields(visitor);
            }
        }
    }

    pub fn visit_calls(&self, visitor: &mut impl FnMut(&BuiltinFunctionName, &[Self])) {
        match self {
            Self::Literal(_) | Self::Field(_) => {}
            Self::Unary { expression, .. }
            | Self::Conversion { expression, .. }
            | Self::JsonValue {
                document: expression,
                ..
            }
            | Self::TryJsonValue {
                document: expression,
                ..
            }
            | Self::JsonExists {
                document: expression,
                ..
            } => {
                expression.visit_calls(visitor);
            }
            Self::Binary { left, right, .. } => {
                left.visit_calls(visitor);
                right.visit_calls(visitor);
            }
            Self::Call {
                function,
                arguments,
                ..
            } => {
                visitor(function, arguments);
                for argument in arguments {
                    argument.visit_calls(visitor);
                }
            }
            Self::UdfCall { arguments, .. } => {
                for argument in arguments {
                    argument.visit_calls(visitor);
                }
            }
            Self::Array(items) => {
                for item in items {
                    item.visit_calls(visitor);
                }
            }
            Self::If {
                condition,
                then_result,
                else_result,
            } => {
                condition.visit_calls(visitor);
                then_result.visit_calls(visitor);
                else_result.visit_calls(visitor);
            }
            Self::Case {
                operand,
                branches,
                else_result,
            } => {
                if let Some(operand) = operand {
                    operand.visit_calls(visitor);
                }
                for branch in branches {
                    branch.when.visit_calls(visitor);
                    branch.result.visit_calls(visitor);
                }
                if let Some(else_result) = else_result {
                    else_result.visit_calls(visitor);
                }
            }
            Self::Membership { operand, set, .. } => {
                operand.visit_calls(visitor);
                for element in set {
                    element.visit_calls(visitor);
                }
            }
            Self::Range {
                operand, low, high, ..
            } => {
                operand.visit_calls(visitor);
                low.visit_calls(visitor);
                high.visit_calls(visitor);
            }
        }
    }

    pub fn visit_udf_calls(&self, visitor: &mut impl FnMut(&UdfName, &[Self])) {
        match self {
            Self::Literal(_) | Self::Field(_) => {}
            Self::Unary { expression, .. }
            | Self::Conversion { expression, .. }
            | Self::JsonValue {
                document: expression,
                ..
            }
            | Self::TryJsonValue {
                document: expression,
                ..
            }
            | Self::JsonExists {
                document: expression,
                ..
            } => {
                expression.visit_udf_calls(visitor);
            }
            Self::Binary { left, right, .. } => {
                left.visit_udf_calls(visitor);
                right.visit_udf_calls(visitor);
            }
            Self::Call { arguments, .. } => {
                for argument in arguments {
                    argument.visit_udf_calls(visitor);
                }
            }
            Self::UdfCall {
                function,
                arguments,
            } => {
                visitor(function, arguments);
                for argument in arguments {
                    argument.visit_udf_calls(visitor);
                }
            }
            Self::Array(items) => {
                for item in items {
                    item.visit_udf_calls(visitor);
                }
            }
            Self::If {
                condition,
                then_result,
                else_result,
            } => {
                condition.visit_udf_calls(visitor);
                then_result.visit_udf_calls(visitor);
                else_result.visit_udf_calls(visitor);
            }
            Self::Case {
                operand,
                branches,
                else_result,
            } => {
                if let Some(operand) = operand {
                    operand.visit_udf_calls(visitor);
                }
                for branch in branches {
                    branch.when.visit_udf_calls(visitor);
                    branch.result.visit_udf_calls(visitor);
                }
                if let Some(else_result) = else_result {
                    else_result.visit_udf_calls(visitor);
                }
            }
            Self::Membership { operand, set, .. } => {
                operand.visit_udf_calls(visitor);
                for element in set {
                    element.visit_udf_calls(visitor);
                }
            }
            Self::Range {
                operand, low, high, ..
            } => {
                operand.visit_udf_calls(visitor);
                low.visit_udf_calls(visitor);
                high.visit_udf_calls(visitor);
            }
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum Literal {
    I64(i64),
    F64(Float64Literal),
    Bool(bool),
    String(String),
    /// A duration literal such as `30s` or `1h 30m`, as the value its parts add up to.
    Duration(DurationValue),
    Null,
}

/// Bit-preserving floating-point literal representation with total equality.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct Float64Literal(u64);

impl Float64Literal {
    pub fn new(value: f64) -> Self {
        Self(value.to_bits())
    }

    pub fn value(self) -> f64 {
        f64::from_bits(self.0)
    }
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct FieldReference {
    pub scope: FieldScope,
    pub field: FieldName,
}

impl FieldReference {
    pub fn bare(field: FieldName) -> Self {
        Self {
            scope: FieldScope::Bare,
            field,
        }
    }

    pub fn scoped(scope: FieldScope, field: FieldName) -> Self {
        Self { scope, field }
    }
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum FieldScope {
    Bare,
    Message,
    Input,
    Output,
    Branch,
    Left,
    Right,
    RelayState {
        relay: RelayName,
    },
    Metadata,
    Payload,
    PartialOutput,
    Error,
    Node,
    State,
    /// The ordering key of a row a reorderer holds, as a `WHERE` on its `pending` state table reads
    /// it: `ordering_key.<field>` names a field of the reorderer's key schema.
    OrderingKey,
    /// The key a record a correlator holds waits under, as a `WHERE` on its `left` or `right` state
    /// table reads it: `correlation_key.<field>` names a field of the correlator's key schema.
    CorrelationKey,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum UnaryOperator {
    Negate,
    Not,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum BinaryOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Equal,
    NotEqual,
    GreaterThan,
    LessThan,
    GreaterThanOrEqual,
    LessThanOrEqual,
    And,
    Or,
    /// `IS DISTINCT FROM`: inequality under which two nulls are equal and a null differs from
    /// every value.
    IsDistinctFrom,
    /// `IS NOT DISTINCT FROM`: equality under which two nulls are equal and a null differs from
    /// every value.
    IsNotDistinctFrom,
}

/// Whether a membership test holds when the operand is an element of its set, `IN`, or when it is
/// not, `NOT IN`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum MembershipOperator {
    In,
    NotIn,
}

/// Whether a range test holds when the operand lies inside its range, `BETWEEN`, or when it does
/// not, `NOT BETWEEN`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum RangeOperator {
    Between,
    NotBetween,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct Assignment {
    pub target: AssignmentTarget,
    pub value: Expression,
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct AssignmentTarget {
    pub scope: AssignmentTargetScope,
    pub field: FieldName,
}

impl AssignmentTarget {
    pub fn bare(field: FieldName) -> Self {
        Self {
            scope: AssignmentTargetScope::Bare,
            field,
        }
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum AssignmentTargetScope {
    Bare,
    Message,
    Output,
    Branch,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum Inheritance {
    All,
    AllExcept(Vec<FieldName>),
    Fields(Vec<InheritedField>),
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InheritedField {
    pub field: FieldName,
    pub leak_sensitive: bool,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct Invocation {
    pub function: BuiltinFunctionName,
    pub arguments: Vec<Expression>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ExternalValue {
    pub name: String,
    pub value: Expression,
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Default,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RouteConstruction {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherit: Option<Inheritance>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assignments: Vec<Assignment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub where_clause: Option<Expression>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invocations: Vec<Invocation>,
}

impl RouteConstruction {
    pub fn is_empty(&self) -> bool {
        self.inherit.is_none()
            && self.assignments.is_empty()
            && self.where_clause.is_none()
            && self.invocations.is_empty()
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MaterializedStatePolicy {
    RequiredSkip,
    RequiredWait,
    Default(Vec<Assignment>),
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct MaterializedStateDependency {
    pub relay: RelayName,
    pub policy: MaterializedStatePolicy,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RouteParametrization {
    ParametrizedBy {
        parametrizer: ParametrizerName,
        assignments: Vec<Assignment>,
    },
    Unparametrized,
}

impl RouteParametrization {
    /// The branch this route constructs from fields. Empty assignments preserve its input key.
    pub fn constructed_parametrizer(&self) -> Option<&ParametrizerName> {
        match self {
            Self::ParametrizedBy {
                parametrizer,
                assignments,
            } if !assignments.is_empty() => Some(parametrizer),
            Self::ParametrizedBy { .. } | Self::Unparametrized => None,
        }
    }

    pub fn parametrizer(&self) -> Option<&ParametrizerName> {
        match self {
            Self::ParametrizedBy { parametrizer, .. } => Some(parametrizer),
            Self::Unparametrized => None,
        }
    }

    pub fn assignments(&self) -> &[Assignment] {
        match self {
            Self::ParametrizedBy { assignments, .. } => assignments,
            Self::Unparametrized => &[],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visitors_reach_the_document_of_every_json_extraction() {
        let path = crate::JsonPath::parse("$.a").expect("the path is valid");
        let document = || {
            Box::new(Expression::UdfCall {
                function: UdfName::parse("decode").expect("valid UDF name"),
                arguments: vec![Expression::Call {
                    function: BuiltinFunctionName::parse("lower").expect("valid function name"),
                    arguments: vec![Expression::Field(FieldReference::bare(
                        FieldName::parse("raw").expect("valid field name"),
                    ))],
                    result_type: None,
                }],
            })
        };
        for expression in [
            Expression::JsonValue {
                document: document(),
                path: path.clone(),
                target: Some(ParseAsType::I64),
            },
            Expression::TryJsonValue {
                document: document(),
                path: path.clone(),
                target: None,
            },
            Expression::JsonExists {
                document: document(),
                path: path.clone(),
            },
        ] {
            let mut fields = Vec::new();
            expression.visit_fields(&mut |field| fields.push(field.field.as_str().to_string()));
            assert_eq!(fields, ["raw"]);
            let mut calls = Vec::new();
            expression.visit_calls(&mut |function, _| calls.push(function.as_str().to_string()));
            assert_eq!(calls, ["lower"]);
            let mut udf_calls = Vec::new();
            expression
                .visit_udf_calls(&mut |function, _| udf_calls.push(function.as_str().to_string()));
            assert_eq!(udf_calls, ["decode"]);
        }
    }

    #[test]
    fn visitors_reach_the_operand_of_a_tolerant_conversion() {
        let amount = Expression::Field(FieldReference::bare(
            FieldName::parse("amount").expect("valid field name"),
        ));
        let scaled = Expression::UdfCall {
            function: UdfName::parse("scale").expect("valid UDF name"),
            arguments: vec![amount],
        };
        let expression = Expression::Conversion {
            expression: Box::new(Expression::Call {
                function: BuiltinFunctionName::parse("abs").expect("valid function name"),
                arguments: vec![scaled],
                result_type: None,
            }),
            function: crate::ConversionFunction::TryCast,
            target: Some(ParseAsType::I64),
        };

        let mut fields = Vec::new();
        expression.visit_fields(&mut |field| fields.push(field.field.as_str().to_string()));
        assert_eq!(fields, ["amount"]);
        let mut calls = Vec::new();
        expression.visit_calls(&mut |function, _| calls.push(function.as_str().to_string()));
        assert_eq!(calls, ["abs"]);
        let mut udf_calls = Vec::new();
        expression
            .visit_udf_calls(&mut |function, _| udf_calls.push(function.as_str().to_string()));
        assert_eq!(udf_calls, ["scale"]);
    }
}
