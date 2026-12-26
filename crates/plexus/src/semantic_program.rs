//! The expression grammar: expressions, expression lists and route constructions, read from the
//! tokens of the one Plexus lexer.
//!
//! Layer: language.
//!
//! - **Owns.** The grammar of an expression and of the route construction around it, the readers a
//!   statement applies to the tokens of an expression it embeds, and the standalone readers the
//!   web console's forms, `nervix-cli subscribe --where` and the client library call.
//! - **Depends on.** The shared lexer, its tokens and the shared grammar primitives, and the
//!   vocabulary's expression Models.
//! - **Must not know.** Statement grammars, VM programs, registry state or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use ahash_compile_time::{HashSet, HashSetExt};
use chumsky::{Boxed, prelude::*};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    Assignment, AssignmentTarget, AssignmentTargetScope, BinaryOperator, BuiltinFunctionName,
    CaseBranch, ConversionFunction, Expression, FieldName, FieldReference, FieldScope,
    Float64Literal, Inheritance, InheritedField, Invocation, JsonPath, Literal, MembershipOperator,
    NameError, ParseAsType, RangeOperator, RelayName, RouteConstruction, UdfName, UnaryOperator,
};

use crate::{
    duration_literal::duration_value_literal,
    lexer::{Identifier, Token, Word},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, into_parse_error, kw, kw_phrase, lex_input,
        tok,
    },
};

type Span = SimpleSpan<usize>;

/// The head of a call that takes a written type, a conversion, a JSON value read or a total, whose
/// punctuation and declared-type expectations stay visible in a statement.
pub(crate) const TYPED_CALL_HEAD: &str = "typed_call_head";

/// A plain word an expression reads where a keyword may also stand: any word but a keyword the
/// expression grammar reserves. It names a scope, a type, a call or a bare field.
fn raw_identifier<'src>()
-> impl Parser<'src, &'src [Token], String, extra::Err<ParseError<'src>>> + Clone {
    select! {
        Token::Word(Word::UnknownWord(raw)) => raw,
        Token::Word(Word::KnownWord { iden, raw }) if !iden.is_expression_keyword() => raw,
    }
    .labelled("identifier")
}

/// A name written between backticks, which reads as a name wherever it stands, even when it spells
/// a reserved word or holds a character a plain word cannot.
fn quoted_name<'src>()
-> impl Parser<'src, &'src [Token], String, extra::Err<ParseError<'src>>> + Clone {
    select! {
        Token::Word(Word::Quoted(raw)) => raw,
    }
    .labelled("identifier")
}

/// The text of a name written where a keyword may also stand, as a call or a bare field is: a plain
/// word the expression grammar does not reserve, or any name between backticks.
fn name_word<'src>()
-> impl Parser<'src, &'src [Token], String, extra::Err<ParseError<'src>>> + Clone {
    choice((raw_identifier(), quoted_name()))
}

/// The text of a name written after a scope's `.` or after `udf::`, where no keyword can stand: any
/// word, a reserved one too, or a name between backticks.
fn qualified_name_word<'src>()
-> impl Parser<'src, &'src [Token], String, extra::Err<ParseError<'src>>> + Clone {
    select! {
        Token::Word(Word::UnknownWord(raw)) => raw,
        Token::Word(Word::KnownWord { raw, .. }) => raw,
        Token::Word(Word::Quoted(raw)) => raw,
    }
    .labelled("identifier")
}

/// Parse a name written where a keyword may also stand as the named concept `N`, validated by the
/// name type's own constructor.
fn name<'src, N: Clone + 'static>(
    parse: fn(&str) -> Result<N, Report<NameError>>,
) -> impl Parser<'src, &'src [Token], N, extra::Err<ParseError<'src>>> + Clone {
    name_word().try_map(move |raw: String, span| {
        parse(&raw).map_err(|error| Rich::custom(span, error.to_string()))
    })
}

/// The name of a total whose call chooses its result type, `SUM`, `AVG` or `mean` in any case, as
/// the author wrote it. None of the three is reserved, so each is also a name of its own.
fn total_name<'src>()
-> impl Parser<'src, &'src [Token], BuiltinFunctionName, extra::Err<ParseError<'src>>> + Clone {
    select! {
        Token::Word(Word::KnownWord {
            iden: Identifier::Sum | Identifier::Avg | Identifier::Mean,
            raw,
        }) => raw,
    }
    .try_map(|raw: String, span| {
        BuiltinFunctionName::parse(&raw).map_err(|error| Rich::custom(span, error.to_string()))
    })
}

/// Parse a name written after a scope's `.` or after `udf::` as the named concept `N`, validated
/// by the name type's own constructor.
fn qualified_name<'src, N: Clone + 'static>(
    parse: fn(&str) -> Result<N, Report<NameError>>,
) -> impl Parser<'src, &'src [Token], N, extra::Err<ParseError<'src>>> + Clone {
    qualified_name_word().try_map(move |raw: String, span| {
        parse(&raw).map_err(|error| Rich::custom(span, error.to_string()))
    })
}

/// A field written bare where a keyword may also stand, as a `SET` or `DEFAULT` assignment writes
/// its target: a word the expression grammar does not reserve, or any name between backticks.
/// `label` names the reference for completion.
pub(crate) fn bare_field_name<'src>(
    label: &'static str,
) -> impl Parser<'src, &'src [Token], FieldName, extra::Err<ParseError<'src>>> + Clone {
    name(FieldName::parse).labelled(label)
}

/// A field written after a scope's `.`, where no keyword can stand: any word, or any name between
/// backticks. `label` names the reference for completion.
pub(crate) fn qualified_field_name<'src>(
    label: &'static str,
) -> impl Parser<'src, &'src [Token], FieldName, extra::Err<ParseError<'src>>> + Clone {
    qualified_name(FieldName::parse).labelled(label)
}

/// The scope a word written before a field's `.` names, in any case, if it names one. A
/// `relay_state` reference names its relay too, so its scope is read with the relay.
pub(crate) fn named_scope(name: &str) -> Option<FieldScope> {
    match name.to_ascii_lowercase().as_str() {
        "message" => Some(FieldScope::Message),
        "input" => Some(FieldScope::Input),
        "output" => Some(FieldScope::Output),
        "branch" => Some(FieldScope::Branch),
        "left" => Some(FieldScope::Left),
        "right" => Some(FieldScope::Right),
        "metadata" => Some(FieldScope::Metadata),
        "payload" => Some(FieldScope::Payload),
        nervix_models::NODE_SCOPE => Some(FieldScope::Node),
        "partial_output" => Some(FieldScope::PartialOutput),
        "error" => Some(FieldScope::Error),
        "state" => Some(FieldScope::State),
        nervix_models::ORDERING_KEY_SCOPE => Some(FieldScope::OrderingKey),
        nervix_models::CORRELATION_KEY_SCOPE => Some(FieldScope::CorrelationKey),
        _ => None,
    }
}

fn parse_scope<'src>(name: &str, span: Span) -> Result<FieldScope, ParseError<'src>> {
    named_scope(name).ok_or_else(|| {
        Rich::custom(
            span,
            format!("'{name}' is not an expression scope; relay names cannot qualify fields"),
        )
    })
}

fn field_reference<'src>()
-> impl Parser<'src, &'src [Token], FieldReference, extra::Err<ParseError<'src>>> + Clone {
    let scoped = raw_identifier()
        .then_ignore(tok(Token::Dot))
        .then(qualified_name_word().labelled("ref:expression_field"))
        .then(
            tok(Token::Dot)
                .ignore_then(qualified_name(FieldName::parse).labelled("ref:expression_field"))
                .or_not(),
        )
        .try_map(|((scope, second), third), span| match third {
            Some(field) if scope.eq_ignore_ascii_case("relay_state") => {
                let relay = RelayName::try_from(second.as_str())
                    .map_err(|error| Rich::custom(span, error.to_string()))?;
                Ok(FieldReference::scoped(
                    FieldScope::RelayState { relay },
                    field,
                ))
            }
            Some(field) if scope.eq_ignore_ascii_case(nervix_models::NODE_SCOPE) => {
                let field = FieldName::parse(&format!("{second}.{field}"))
                    .map_err(|error| Rich::custom(span, error.to_string()))?;
                Ok(FieldReference::scoped(FieldScope::Node, field))
            }
            Some(_) => Err(Rich::custom(
                span,
                "three field path segments require relay_state or node",
            )),
            None if scope.eq_ignore_ascii_case("relay_state") => Err(Rich::custom(
                span,
                "relay_state references require relay_state.<relay>.<field>",
            )),
            None => {
                let field = FieldName::try_from(second.as_str())
                    .map_err(|error| Rich::custom(span, error.to_string()))?;
                parse_scope(&scope, span).map(|scope| FieldReference::scoped(scope, field))
            }
        });
    let bare = name(FieldName::parse).map(FieldReference::bare);

    choice((scoped, bare)).boxed()
}

/// Types in expressions share the declared grammar. A type can also use a long scalar name.
fn declared_type<'src>()
-> impl Parser<'src, &'src [Token], ParseAsType, extra::Err<ParseError<'src>>> + Clone {
    let long_scalar_type = select! {
        Token::Word(Word::UnknownWord(raw)) => raw,
        Token::Word(Word::KnownWord { iden, raw }) if !iden.is_expression_keyword() => raw,
    }
    .try_map(|name, span| {
        let ty = match name.to_ascii_uppercase().as_str() {
            "UINT8" => ParseAsType::U8,
            "INT8" => ParseAsType::I8,
            "UINT16" => ParseAsType::U16,
            "INT16" => ParseAsType::I16,
            "UINT32" => ParseAsType::U32,
            "INT32" => ParseAsType::I32,
            "UINT64" => ParseAsType::U64,
            "INT64" => ParseAsType::I64,
            "UTF8" => ParseAsType::String,
            "FLOAT32" => ParseAsType::F32,
            "FLOAT64" => ParseAsType::F64,
            _ => return Err(Rich::custom(span, format!("unsupported type '{name}'"))),
        };
        Ok(ty)
    });
    let scalar = choice((
        crate::schema::nervix_scalar_type(),
        kw(Identifier::Boolean).to(ParseAsType::Bool),
        long_scalar_type,
    ));
    crate::schema::declared_type(scalar)
}

/// The string literal naming a JSON path, parsed into the steps it takes.
fn json_path<'src>()
-> impl Parser<'src, &'src [Token], JsonPath, extra::Err<ParseError<'src>>> + Clone {
    select! { Token::StringLiteral(text) => text }
        .labelled("json_path")
        .try_map(|text: String, span| {
            JsonPath::parse(&text).map_err(|error| {
                Rich::custom(
                    span,
                    format!("invalid JSON path '{text}': {}", error.current_context()),
                )
            })
        })
}

/// A number literal as an expression reads it: decimal digits are an `I64`, and digits with a
/// fraction an `F64`.
///
/// The lexer reads a number with its fraction and its exponent as one token, so the `.` of a float
/// is part of the literal only when no space separates it from the digits around it. A number with
/// an exponent is one token too, and an expression rejects it rather than reading it as another
/// number.
///
/// A number the literal cannot hold is reported at its own token through `validate`, and the
/// expression goes on with a zero in its place. Failing the literal instead would leave the
/// refusal behind the duration literal tried before it, which reads the same number and then
/// expects a unit after it, so the reported error would be about the token after the number.
fn number_literal<'src>()
-> impl Parser<'src, &'src [Token], Literal, extra::Err<ParseError<'src>>> + Clone {
    select! { Token::NumberLiteral(raw) => raw }
        .labelled("number_literal")
        .validate(|raw: String, extra, emitter| {
            if raw.contains(['e', 'E']) {
                emitter.emit(Rich::custom(
                    extra.span(),
                    format!(
                        "number literal '{raw}' has an exponent, which an expression does not \
                         read. Write PARSE::<F64>('{raw}')"
                    ),
                ));
                return Literal::I64(0);
            }
            if raw.contains('.') {
                let value = raw.parse::<f64>().assured(
                    "the lexer writes a fraction as digits, a dot and digits, which always read \
                     as an f64",
                );
                return Literal::F64(Float64Literal::new(value));
            }
            match raw.parse::<i64>() {
                Ok(value) => Literal::I64(value),
                Err(error) => {
                    emitter.emit(Rich::custom(
                        extra.span(),
                        format!("invalid integer literal '{raw}': {error}"),
                    ));
                    Literal::I64(0)
                }
            }
        })
}

/// One comparison-level operation, applied to the expression parsed before it.
///
/// Comparisons fold left, so each one takes the whole comparison to its left as its operand:
/// `a = b IN (TRUE)` tests whether `a = b` is an element of the set.
enum ComparisonSuffix {
    Binary {
        operator: BinaryOperator,
        right: Expression,
    },
    Membership {
        operator: MembershipOperator,
        set: Vec<Expression>,
    },
    Range {
        operator: RangeOperator,
        low: Expression,
        high: Expression,
    },
}

impl ComparisonSuffix {
    fn apply(self, operand: Expression) -> Expression {
        match self {
            Self::Binary { operator, right } => Expression::Binary {
                operator,
                left: Box::new(operand),
                right: Box::new(right),
            },
            Self::Membership { operator, set } => Expression::Membership {
                operator,
                operand: Box::new(operand),
                set,
            },
            Self::Range {
                operator,
                low,
                high,
            } => Expression::Range {
                operator,
                operand: Box::new(operand),
                low: Box::new(low),
                high: Box::new(high),
            },
        }
    }
}

/// An optional written type starts with the single completion phrase `::<`.
pub(crate) fn type_argument<'src>()
-> impl Parser<'src, &'src [Token], ParseAsType, extra::Err<ParseError<'src>>> + Clone {
    tok(Token::DoubleColon)
        .then_ignore(tok(Token::Lt))
        .labelled("::<")
        .ignore_then(declared_type())
        .then_ignore(tok(Token::Gt))
}

/// The head of a call that may write its result type: `name`, an optional `::<type>`, then the `(`
/// that opens its arguments. Conversions and JSON value reads share it, so completion offers `(` and
/// `::<` after each of their names and the declared types after `::<`.
fn typed_call_head<'src, T>(
    name: impl Parser<'src, &'src [Token], T, extra::Err<ParseError<'src>>> + Clone,
) -> impl Parser<'src, &'src [Token], (T, Option<ParseAsType>), extra::Err<ParseError<'src>>> + Clone
{
    name.then(type_argument().or_not())
        .then_ignore(tok(Token::LParen))
        .labelled(TYPED_CALL_HEAD)
        .as_context()
}

/// The prefix, arithmetic, comparison and logical operators, from the tightest binding to the
/// loosest. `set` reads the set of an `IN` test.
fn operator_ladder<'src>(
    atom: impl Parser<'src, &'src [Token], Expression, extra::Err<ParseError<'src>>> + Clone + 'src,
    set: impl Parser<'src, &'src [Token], Vec<Expression>, extra::Err<ParseError<'src>>> + Clone + 'src,
) -> impl Parser<'src, &'src [Token], Expression, extra::Err<ParseError<'src>>> + Clone {
    let unary = choice((
        tok(Token::Hyphen).to(UnaryOperator::Negate),
        kw(Identifier::Not).to(UnaryOperator::Not),
    ))
    .repeated()
    .collect::<Vec<_>>()
    .then(atom)
    .map(|(operators, value)| {
        operators
            .into_iter()
            .rev()
            .fold(value, |expression, operator| Expression::Unary {
                operator,
                expression: Box::new(expression),
            })
    })
    .boxed();
    let multiplicative = unary
        .clone()
        .foldl(
            choice((
                tok(Token::Star).to(BinaryOperator::Multiply),
                tok(Token::Slash).to(BinaryOperator::Divide),
                tok(Token::Percent).to(BinaryOperator::Remainder),
            ))
            .then(unary.clone())
            .repeated(),
            |left, (operator, right)| Expression::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            },
        )
        .boxed();
    let additive = multiplicative
        .clone()
        .foldl(
            choice((
                tok(Token::Plus).to(BinaryOperator::Add),
                tok(Token::Hyphen).to(BinaryOperator::Subtract),
            ))
            .then(multiplicative.clone())
            .repeated(),
            |left, (operator, right)| Expression::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            },
        )
        .boxed();
    let comparison_operator = choice((
        tok(Token::Eq).to(BinaryOperator::Equal),
        tok(Token::NotEq).to(BinaryOperator::NotEqual),
        tok(Token::GtEq).to(BinaryOperator::GreaterThanOrEqual),
        tok(Token::LtEq).to(BinaryOperator::LessThanOrEqual),
        tok(Token::Gt).to(BinaryOperator::GreaterThan),
        tok(Token::Lt).to(BinaryOperator::LessThan),
        kw_phrase([Identifier::Is, Identifier::Distinct, Identifier::From])
            .to(BinaryOperator::IsDistinctFrom),
        kw_phrase([
            Identifier::Is,
            Identifier::Not,
            Identifier::Distinct,
            Identifier::From,
        ])
        .to(BinaryOperator::IsNotDistinctFrom),
    ));
    let membership_operator = choice((
        kw(Identifier::In).to(MembershipOperator::In),
        kw_phrase([Identifier::Not, Identifier::In]).to(MembershipOperator::NotIn),
    ));
    let range_operator = choice((
        kw(Identifier::Between).to(RangeOperator::Between),
        kw_phrase([Identifier::Not, Identifier::Between]).to(RangeOperator::NotBetween),
    ));
    // Both bounds are read one level tighter than a comparison, so the `AND` that closes the low
    // bound belongs to the range and a later `AND` combines the whole range test.
    let comparison_suffix = choice((
        comparison_operator
            .then(additive.clone())
            .map(|(operator, right)| ComparisonSuffix::Binary { operator, right }),
        membership_operator
            .then(set)
            .map(|(operator, set)| ComparisonSuffix::Membership { operator, set }),
        range_operator
            .then(additive.clone())
            .then_ignore(kw(Identifier::And))
            .then(additive.clone())
            .map(|((operator, low), high)| ComparisonSuffix::Range {
                operator,
                low,
                high,
            }),
    ));
    let comparison = additive
        .clone()
        .foldl(comparison_suffix.repeated(), |operand, suffix| {
            suffix.apply(operand)
        })
        .boxed();
    let and = comparison
        .clone()
        .foldl(
            kw(Identifier::And)
                .to(BinaryOperator::And)
                .then(comparison.clone())
                .repeated(),
            |left, (operator, right)| Expression::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            },
        )
        .boxed();
    and.clone()
        .foldl(
            kw(Identifier::Or)
                .to(BinaryOperator::Or)
                .then(and)
                .repeated(),
            |left, (operator, right)| Expression::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            },
        )
        .boxed()
}

fn expression<'src>()
-> impl Parser<'src, &'src [Token], Expression, extra::Err<ParseError<'src>>> + Clone {
    recursive(|expression| {
        // A call's arguments and the set of an `IN` test share one written form, so a set may be
        // empty and may end with a comma.
        let arguments = expression
            .clone()
            .separated_by(tok(Token::Comma))
            .allow_trailing()
            .collect::<Vec<_>>()
            .delimited_by(tok(Token::LParen), tok(Token::RParen))
            .boxed();
        let set = arguments.clone();
        // A duration literal starts with a number too, so it is tried first: a number that no
        // unit follows falls through to the number literal.
        let literal = choice((
            duration_value_literal().map(|value| Expression::Literal(Literal::Duration(value))),
            number_literal().map(Expression::Literal),
            kw(Identifier::True).to(Expression::Literal(Literal::Bool(true))),
            kw(Identifier::False).to(Expression::Literal(Literal::Bool(false))),
            kw(Identifier::Null).to(Expression::Literal(Literal::Null)),
            select! { Token::StringLiteral(value) => Expression::Literal(Literal::String(value)) }
                .labelled("string_literal"),
        ));
        let udf_call = kw(Identifier::Udf)
            .then_ignore(tok(Token::DoubleColon))
            .then(qualified_name(UdfName::parse).labelled("ref:expression_udf"))
            .then(arguments.clone())
            .map(|(((), function), arguments)| Expression::UdfCall {
                function,
                arguments,
            });
        // `SUM`, `AVG` and `mean` choose their result type: the type written after the name as
        // `::<TYPE>`, or the type of the declared field the whole call fills.
        let total_call = typed_call_head(total_name().labelled("ref:expression_function"))
            .then(
                expression
                    .clone()
                    .separated_by(tok(Token::Comma))
                    .allow_trailing()
                    .collect::<Vec<_>>()
                    .then_ignore(tok(Token::RParen)),
            )
            .map(|((function, result_type), arguments)| Expression::Call {
                function,
                arguments,
                result_type,
            });
        let function_call = name(BuiltinFunctionName::parse)
            .labelled("ref:expression_function")
            .then(arguments.clone())
            .map(|(function, arguments)| Expression::Call {
                function,
                arguments,
                result_type: None,
            });
        let array = expression
            .clone()
            .separated_by(tok(Token::Comma))
            .at_least(1)
            .allow_trailing()
            .collect::<Vec<_>>()
            .delimited_by(tok(Token::LBracket), tok(Token::RBracket))
            .map(Expression::Array);
        let when_clause = kw(Identifier::When)
            .ignore_then(expression.clone())
            .then_ignore(kw(Identifier::Then))
            .then(expression.clone())
            .map(|(when, result)| CaseBranch { when, result });
        let case_expression = kw(Identifier::Case)
            .ignore_then(expression.clone().or_not())
            .then(when_clause.repeated().at_least(1).collect::<Vec<_>>())
            .then(
                kw(Identifier::Else)
                    .ignore_then(expression.clone())
                    .or_not(),
            )
            .then_ignore(kw(Identifier::End))
            .map(|((operand, branches), else_result)| Expression::Case {
                operand: operand.map(Box::new),
                branches,
                else_result: else_result.map(Box::new),
            });
        let if_expression = kw(Identifier::If)
            .ignore_then(expression.clone())
            .then_ignore(kw(Identifier::Then))
            .then(expression.clone())
            .then_ignore(kw(Identifier::Else))
            .then(expression.clone())
            .then_ignore(kw(Identifier::End))
            .map(|((condition, then_result), else_result)| Expression::If {
                condition: Box::new(condition),
                then_result: Box::new(then_result),
                else_result: Box::new(else_result),
            });
        let conversion = typed_call_head(choice((
            kw(Identifier::Cast).to(ConversionFunction::Cast),
            kw(Identifier::TryCast).to(ConversionFunction::TryCast),
            kw(Identifier::Parse).to(ConversionFunction::Parse),
            kw(Identifier::TryParse).to(ConversionFunction::TryParse),
        )))
        .then(expression.clone().then_ignore(tok(Token::RParen)))
        .map(|((function, target), expression)| Expression::Conversion {
            expression: Box::new(expression),
            function,
            target,
        });
        // `JSON_VALUE[::<type>](<document>, '<path>')` and its tolerant form read one value, of the
        // type written or of the field the read fills, and `JSON_EXISTS(<document>, '<path>')` tests
        // for one.
        let json_arguments = expression
            .clone()
            .then_ignore(tok(Token::Comma))
            .then(json_path())
            .then_ignore(tok(Token::RParen));
        let json_value = typed_call_head(kw(Identifier::JsonValue))
            .then(json_arguments.clone())
            .map(|(((), target), (document, path))| Expression::JsonValue {
                document: Box::new(document),
                path,
                target,
            });
        let try_json_value = typed_call_head(kw(Identifier::TryJsonValue))
            .then(json_arguments.clone())
            .map(
                |(((), target), (document, path))| Expression::TryJsonValue {
                    document: Box::new(document),
                    path,
                    target,
                },
            );
        let json_exists = kw(Identifier::JsonExists)
            .ignore_then(tok(Token::LParen))
            .ignore_then(json_arguments)
            .map(|(document, path)| Expression::JsonExists {
                document: Box::new(document),
                path,
            });
        let atom = choice((
            literal,
            udf_call,
            total_call,
            function_call,
            array,
            if_expression,
            case_expression,
            conversion,
            json_value,
            try_json_value,
            json_exists,
            field_reference().map(Expression::Field),
            expression
                .clone()
                .delimited_by(tok(Token::LParen), tok(Token::RParen)),
        ))
        .boxed();
        operator_ladder(atom, set)
    })
}

/// The field a `SET` or `DEFAULT` assignment writes: a bare field, or `message.`, `output.` or
/// `branch.` followed by the field. A scope is a plain word, so a name between backticks is always
/// a bare target.
fn assignment_target<'src>()
-> impl Parser<'src, &'src [Token], AssignmentTarget, extra::Err<ParseError<'src>>> + Clone {
    let quoted = quoted_name().try_map(|raw: String, span| {
        let mapping_input = FieldName::try_from(raw.as_str()).map(AssignmentTarget::bare);
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err(Rich::custom(span, error.to_string())),
        }
    });
    let plain = raw_identifier()
        .then(
            tok(Token::Dot)
                .ignore_then(qualified_name(FieldName::parse))
                .or_not(),
        )
        .try_map(|(first, field), span| match field {
            None => {
                let mapping_input = FieldName::try_from(first.as_str()).map(AssignmentTarget::bare);
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(error) => Err(Rich::custom(span, error.to_string())),
                }
            }
            Some(field) => {
                let scope = match first.to_ascii_lowercase().as_str() {
                    "message" => AssignmentTargetScope::Message,
                    "output" => AssignmentTargetScope::Output,
                    "branch" => AssignmentTargetScope::Branch,
                    _ => {
                        return Err(Rich::custom(
                            span,
                            "SET targets must be bare, message.<field>, output.<field>, or \
                             branch.<field>",
                        ));
                    }
                };
                Ok(AssignmentTarget { scope, field })
            }
        });
    choice((plain, quoted)).labelled("ref:expression_target")
}

/// One `<target> = <expression>` assignment.
fn assignment<'src>()
-> impl Parser<'src, &'src [Token], Assignment, extra::Err<ParseError<'src>>> + Clone {
    assignment_target()
        .then_ignore(tok(Token::Eq))
        .then(expression())
        .map(|(target, value)| Assignment { target, value })
}

/// The `<target> = <expression>` assignments that `SET` and a materialized-state `DEFAULT` write,
/// each after the `separator` before it.
fn assignments<'src, S>(
    separator: S,
) -> impl Parser<'src, &'src [Token], Vec<Assignment>, extra::Err<ParseError<'src>>> + Clone
where
    S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
{
    assignment()
        .separated_by(separator)
        .at_least(1)
        .collect::<Vec<_>>()
        .boxed()
}

/// What `INHERIT` inherits, read after the keyword: `ALL`, `ALL EXCEPT` fields, or fields each
/// optionally leaking their sensitivity. A listed field follows the `separator` before it.
fn inheritance<'src, S>(
    separator: S,
) -> impl Parser<'src, &'src [Token], Inheritance, extra::Err<ParseError<'src>>> + Clone
where
    S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
{
    let all = kw(Identifier::All)
        .ignore_then(
            kw(Identifier::Except)
                .ignore_then(
                    name(FieldName::parse)
                        .labelled("ref:inherit_field")
                        .separated_by(separator.clone())
                        .at_least(1)
                        .collect::<Vec<_>>(),
                )
                .or_not(),
        )
        .try_map(|except, span| {
            if let Some(fields) = except {
                reject_duplicate_identifiers(&fields, span)?;
                Ok(Inheritance::AllExcept(fields.to_vec()))
            } else {
                Ok(Inheritance::All)
            }
        });
    let explicit = name(FieldName::parse)
        .labelled("ref:inherit_field")
        .then(
            kw(Identifier::Leak)
                .ignore_then(kw(Identifier::Sensitive))
                .or_not(),
        )
        .map(|(field, leak_sensitive)| InheritedField {
            field,
            leak_sensitive: leak_sensitive.is_some(),
        })
        .separated_by(separator)
        .at_least(1)
        .collect::<Vec<_>>()
        .try_map(|fields, span| {
            reject_duplicate_identifiers(
                &fields
                    .iter()
                    .map(|field| field.field.clone())
                    .collect::<Vec<_>>(),
                span,
            )?;
            Ok(Inheritance::Fields(fields))
        });
    choice((all, explicit)).boxed()
}

fn reject_duplicate_identifiers<'src>(
    fields: &[FieldName],
    span: Span,
) -> Result<(), ParseError<'src>> {
    let mut seen = HashSet::new();
    for field in fields {
        if !seen.insert(field.as_str()) {
            return Err(Rich::custom(
                span,
                format!("duplicate field '{}'", field.as_str()),
            ));
        }
    }
    Ok(())
}

/// A clause of a route construction. A route writes its clauses in this order, each at most once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RouteClause {
    Inherit,
    Set,
    Where,
    Invoke,
}

impl RouteClause {
    /// Every clause, in the order a route writes them.
    const ALL: [Self; 4] = [Self::Inherit, Self::Set, Self::Where, Self::Invoke];

    /// The keyword that begins the clause.
    pub(crate) fn keyword(self) -> Identifier {
        match self {
            Self::Inherit => Identifier::Inherit,
            Self::Set => Identifier::Set,
            Self::Where => Identifier::Where,
            Self::Invoke => Identifier::Invoke,
        }
    }

    /// The clauses a route may write after this one, in the order it writes them.
    fn later(self) -> &'static [Self] {
        match self {
            Self::Inherit => &[Self::Set, Self::Where, Self::Invoke],
            Self::Set => &[Self::Where, Self::Invoke],
            Self::Where => &[Self::Invoke],
            Self::Invoke => &[],
        }
    }

    /// The label completion offers where the clause's body begins, right after its keyword.
    pub(crate) fn body_label(self) -> &'static str {
        match self {
            Self::Inherit => "inherit_targets",
            Self::Set => "set_assignments",
            Self::Where => "where_expression",
            Self::Invoke => "invocations",
        }
    }

    /// The clause's body, read after its keyword. A list the body holds continues past a comma only
    /// where `separator` accepts it.
    fn body<'src, S>(
        self,
        separator: S,
    ) -> Boxed<'src, 'src, &'src [Token], RoutePart, extra::Err<ParseError<'src>>>
    where
        S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
    {
        match self {
            Self::Inherit => inheritance(separator).map(RoutePart::Inherit).boxed(),
            Self::Set => assignments(separator).map(RoutePart::Set).boxed(),
            Self::Where => expression().map(RoutePart::Where).boxed(),
            Self::Invoke => invocations(separator).map(RoutePart::Invoke).boxed(),
        }
    }
}

/// One clause of a route construction, as its body reads.
enum RoutePart {
    Inherit(Inheritance),
    Set(Vec<Assignment>),
    Where(Expression),
    Invoke(Vec<Invocation>),
}

impl RoutePart {
    /// Records the clause in the construction it belongs to.
    fn apply_to(self, construction: &mut RouteConstruction) {
        match self {
            Self::Inherit(inherit) => construction.inherit = Some(inherit),
            Self::Set(assignments) => construction.assignments = assignments,
            Self::Where(where_clause) => construction.where_clause = Some(where_clause),
            Self::Invoke(invocations) => construction.invocations = invocations,
        }
    }
}

/// One call `INVOKE` makes: a builtin function and its arguments.
fn invocation<'src>()
-> impl Parser<'src, &'src [Token], Invocation, extra::Err<ParseError<'src>>> + Clone {
    name(BuiltinFunctionName::parse)
        .labelled("ref:expression_invocation")
        .then(
            expression()
                .separated_by(tok(Token::Comma))
                .allow_trailing()
                .collect::<Vec<_>>()
                .delimited_by(tok(Token::LParen), tok(Token::RParen)),
        )
        .map(|(function, arguments)| Invocation {
            function,
            arguments,
        })
}

/// The calls `INVOKE` makes, read after the keyword, each after the `separator` before it.
fn invocations<'src, S>(
    separator: S,
) -> impl Parser<'src, &'src [Token], Vec<Invocation>, extra::Err<ParseError<'src>>> + Clone
where
    S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
{
    invocation()
        .separated_by(separator)
        .at_least(1)
        .collect::<Vec<_>>()
        .boxed()
}

/// A route construction whose first clause is `first`, read from just after that clause's keyword:
/// its body, then each clause the route may write after it, in order.
fn route_construction_after<'src, S>(
    first: RouteClause,
    later_clauses: &'static [RouteClause],
    separator: S,
) -> impl Parser<'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> + Clone
where
    S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
{
    let mut parts = first.body(separator.clone()).map(|part| vec![part]).boxed();
    for later in later_clauses {
        let clause = kw(later.keyword())
            .ignore_then(later.body(separator.clone()))
            .or_not();
        parts = parts
            .then(clause)
            .map(|(mut parts, part)| {
                if let Some(part) = part {
                    parts.push(part);
                }
                parts
            })
            .boxed();
    }
    parts.map(|parts| {
        let mut construction = RouteConstruction::default();
        for part in parts {
            part.apply_to(&mut construction);
        }
        construction
    })
}

/// A route construction: `INHERIT`, `SET`, `WHERE` and `INVOKE` clauses in that order, each
/// optional but at least one of them written.
fn route_construction<'src>()
-> impl Parser<'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> + Clone {
    let starts = RouteClause::ALL.map(|first| {
        kw(first.keyword())
            .ignore_then(route_construction_after(
                first,
                first.later(),
                tok(Token::Comma),
            ))
            .boxed()
    });
    choice(starts).boxed()
}

/// What a reader took from the front of the tokens a statement handed it: what it read, and how
/// many tokens that was. The statement goes on right after them.
pub(crate) struct Prefix<O> {
    pub(crate) output: O,
    pub(crate) length: usize,
}

/// Reads the longest run at the front of `tokens` that `grammar` accepts.
///
/// A statement hands an embedded part every token after the keyword that introduces it, so the part
/// ends where its own grammar cannot go on, and the statement's next clause begins there. A word
/// the expression grammar does not reserve is a name wherever a name may stand, so the next clause
/// begins at its keyword only once the expression before it is complete.
///
/// The part ends before a token only when its grammar cannot go on with that token at all. Where
/// the grammar does go on, as it does into the `(` of an `IN` set that is never closed, and then
/// fails further along, the tokens after the run continue the part and the part is malformed: the
/// rejection is where that continuation fails, not at the token after the run.
fn read_prefix<'src, O>(
    grammar: impl Parser<'src, &'src [Token], O, extra::Err<ParseError<'src>>> + Clone,
    tokens: &'src [Token],
) -> Result<Prefix<O>, Vec<ParseError<'src>>> {
    let prefix = grammar
        .clone()
        .map_with(|output, extra| Prefix {
            output,
            length: extra.span().end,
        })
        .lazy()
        .parse(tokens)
        .into_result()?;
    let Err(errors) = grammar.then_ignore(end()).parse(tokens).into_result() else {
        return Ok(prefix);
    };
    let mut continued = false;
    for error in &errors {
        if error.span().start > prefix.length {
            continued = true;
        }
    }
    if continued {
        return Err(errors);
    }
    Ok(prefix)
}

/// Reads `tokens` as exactly one expression.
pub(crate) fn read_expression(tokens: &[Token]) -> Result<Expression, Vec<ParseError<'_>>> {
    expression().then_ignore(end()).parse(tokens).into_result()
}

/// Reads one or more comma-separated expressions from `tokens`, all of them.
pub(crate) fn read_expression_list(
    tokens: &[Token],
) -> Result<Vec<Expression>, Vec<ParseError<'_>>> {
    expression()
        .separated_by(tok(Token::Comma))
        .at_least(1)
        .collect::<Vec<_>>()
        .then_ignore(end())
        .parse(tokens)
        .into_result()
}

/// Reads `tokens` as a route construction: `INHERIT`, `SET`, `WHERE` and `INVOKE` clauses in that
/// order, each optional but at least one of them written.
pub(crate) fn read_route_construction(
    tokens: &[Token],
) -> Result<RouteConstruction, Vec<ParseError<'_>>> {
    route_construction()
        .then_ignore(end())
        .parse(tokens)
        .into_result()
}

/// Reads the expression at the front of `tokens`.
pub(crate) fn read_expression_prefix(
    tokens: &[Token],
) -> Result<Prefix<Expression>, Vec<ParseError<'_>>> {
    read_prefix(expression(), tokens)
}

/// Reads the route construction at the front of `tokens`, which begin just after the keyword of its
/// first clause, `first`. A list it holds goes on past a comma only where `separator` accepts it.
pub(crate) fn read_route_construction_prefix<'src, S>(
    tokens: &'src [Token],
    first: RouteClause,
    separator: S,
) -> Result<Prefix<RouteConstruction>, Vec<ParseError<'src>>>
where
    S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
{
    read_prefix(
        route_construction_after(first, first.later(), separator),
        tokens,
    )
}

/// Reads the shared INHERIT and SET clauses that follow a processor key's schema reference.
pub(crate) fn read_processor_key_prefix<'src, S>(
    tokens: &'src [Token],
    first: RouteClause,
    separator: S,
) -> Result<Prefix<RouteConstruction>, Vec<ParseError<'src>>>
where
    S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
{
    let later = match first {
        RouteClause::Inherit => &[RouteClause::Set][..],
        _ => &[],
    };
    read_prefix(route_construction_after(first, later, separator), tokens)
}

/// Reads what an inheritance inherits at the front of `tokens`, which begin just after its
/// `INHERIT`. A listed field goes on past a comma only where `separator` accepts it.
pub(crate) fn read_inheritance_prefix<'src, S>(
    tokens: &'src [Token],
    separator: S,
) -> Result<Prefix<Inheritance>, Vec<ParseError<'src>>>
where
    S: Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone + 'src,
{
    read_prefix(inheritance(separator), tokens)
}

/// Reads one `<target> = <expression>` assignment at the front of `tokens`.
pub(crate) fn read_assignment_prefix(
    tokens: &[Token],
) -> Result<Prefix<Assignment>, Vec<ParseError<'_>>> {
    read_prefix(assignment(), tokens)
}

/// The assignment a `SET` body is still writing where `tokens` end, as the tokens written for it so
/// far, or `None` when the body's assignments end before `tokens` do.
///
/// `tokens` follow the `SET` keyword. Each complete assignment is read as `SET` reads it, and a `,`
/// right after one begins the next. Any other token after a complete assignment ends the body: a
/// route's `WHERE`, its error arms or the statement's next clause follows it.
pub(crate) fn open_assignment(tokens: &[Token]) -> Option<&[Token]> {
    let mut rest = tokens;
    loop {
        let Ok(Prefix { length, .. }) = read_assignment_prefix(rest) else {
            return Some(rest);
        };
        let after = rest
            .get(length..)
            .assured("a reader's prefix never runs past the tokens it read");
        match after.split_first() {
            None => return Some(rest),
            Some((Token::Comma, next)) => rest = next,
            Some(_) => return None,
        }
    }
}

/// The builtin calls whose argument lists are still open where `tokens` end, outermost first: the
/// calls whose arguments hold a position written there.
///
/// `tokens` hold a construction the grammar accepts up to its end, so their parentheses nest. A
/// `(` right after a name the grammar reads as a builtin call opens that call's arguments. Every
/// other `(` opens a group, an `IN` set, a conversion, a JSON read or a UDF call, none of which calls
/// a builtin.
pub(crate) fn open_builtin_calls(tokens: &[Token]) -> Vec<BuiltinFunctionName> {
    let mut open = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => open.push(builtin_called_before(tokens, index)),
            Token::RParen => {
                // A construction the grammar accepts closes only a parenthesis it opened.
                if let Some(remaining) = open.len().checked_sub(1) {
                    open.truncate(remaining);
                }
            }
            _ => {}
        }
    }
    open.into_iter().flatten().collect()
}

/// The builtin a call whose arguments open at `open` in `tokens` names, when the grammar reads a
/// builtin call there: a name [`name`] accepts as a builtin's, which neither a scope's `.` nor
/// `udf::` qualifies, or a total's name with the type written after it.
fn builtin_called_before(tokens: &[Token], open: usize) -> Option<BuiltinFunctionName> {
    let name_at = open.checked_sub(1)?;
    if let Some(Token::Gt) = tokens.get(name_at) {
        return total_called_before(tokens, name_at);
    }
    if let Some(qualifier_at) = name_at.checked_sub(1)
        && let Some(Token::Dot | Token::DoubleColon) = tokens.get(qualifier_at)
    {
        return None;
    }
    let called = tokens.get(name_at)?;
    name(BuiltinFunctionName::parse)
        .parse(std::slice::from_ref(called))
        .into_output()
}

/// The total a call names whose written type, `::<TYPE>`, ends with the `>` at `close` in `tokens`.
fn total_called_before(tokens: &[Token], close: usize) -> Option<BuiltinFunctionName> {
    let mut nesting = 0_usize;
    let mut at = close;
    loop {
        match tokens.get(at)? {
            Token::Gt => {
                nesting = nesting
                    .checked_add(1)
                    .assured("a written type nests fewer angle brackets than it has tokens");
            }
            Token::Lt => {
                nesting = nesting.checked_sub(1)?;
                if nesting == 0 {
                    break;
                }
            }
            _ => {}
        }
        at = at.checked_sub(1)?;
    }
    let colons_at = at.checked_sub(1)?;
    let Some(Token::DoubleColon) = tokens.get(colons_at) else {
        return None;
    };
    let name_at = colons_at.checked_sub(1)?;
    total_name()
        .parse(std::slice::from_ref(tokens.get(name_at)?))
        .into_output()
}

/// Reads the field one assignment writes at the front of `tokens`, as `SET` spells it.
pub(crate) fn read_assignment_target_prefix(
    tokens: &[Token],
) -> Result<Prefix<AssignmentTarget>, Vec<ParseError<'_>>> {
    read_prefix(assignment_target(), tokens)
}

/// Reads one call `INVOKE` makes at the front of `tokens`.
pub(crate) fn read_invocation_prefix(
    tokens: &[Token],
) -> Result<Prefix<Invocation>, Vec<ParseError<'_>>> {
    read_prefix(invocation(), tokens)
}

/// Reads the assignments of a materialized-state `DEFAULT` at the front of `tokens`.
pub(crate) fn read_assignments_prefix(
    tokens: &[Token],
) -> Result<Prefix<Vec<Assignment>>, Vec<ParseError<'_>>> {
    read_prefix(assignments(tok(Token::Comma)), tokens)
}

/// Lexes `input` on its own and reads its tokens with `read`, reporting a rejection at its place in
/// `input`: the lexer and diagnostics of a statement, applied to text that is not one.
fn read_standalone<O>(
    input: &str,
    read: for<'tokens> fn(&'tokens [Token]) -> Result<O, Vec<ParseError<'tokens>>>,
) -> error_stack::Result<O, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    read(&tokens).map_err(|errors| into_parse_error(source, &spanned_tokens, input.len(), errors))
}

/// Reads `input` as one expression, lexed and parsed exactly as a statement reads an expression it
/// embeds.
pub fn parse_expression(input: &str) -> error_stack::Result<Expression, ParseFromSourceError> {
    read_standalone(input, read_expression)
}

/// Reads `input` as one or more comma-separated expressions, as a statement reads an expression
/// list it embeds.
pub fn parse_expression_list(
    input: &str,
) -> error_stack::Result<Vec<Expression>, ParseFromSourceError> {
    read_standalone(input, read_expression_list)
}

/// Reads `input` as a route construction, as a statement reads the construction of a route.
pub fn parse_route_construction(
    input: &str,
) -> error_stack::Result<RouteConstruction, ParseFromSourceError> {
    read_standalone(input, read_route_construction)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lexed(input: &str) -> Vec<Token> {
        let mut tokens = Vec::new();
        for token in crate::lexer::lex(input).expect("the test input lexes") {
            tokens.push(token.token);
        }
        tokens
    }

    #[test]
    fn the_open_assignment_is_the_one_a_set_body_is_still_writing() {
        let open = |body: &str| open_assignment(&lexed(body)).map(<[Token]>::to_vec);
        assert_eq!(open(""), Some(Vec::new()));
        assert_eq!(open("value ="), Some(lexed("value =")));
        assert_eq!(open("value = COUNT(input.x),"), Some(Vec::new()));
        assert_eq!(
            open("value = COUNT(input.x), other = list_mean("),
            Some(lexed("other = list_mean("))
        );
        assert_eq!(
            open("value = COUNT(input.x) +"),
            Some(lexed("value = COUNT(input.x) +"))
        );
        assert_eq!(
            open("value = COUNT(input.x)"),
            Some(lexed("value = COUNT(input.x)"))
        );
        assert_eq!(
            open("value = COUNT(input.x) WHERE output.value > 0 AND"),
            None
        );
        assert_eq!(open("value = COUNT(input.x) ON ANY ERROR"), None);
        assert_eq!(open("value = COUNT(input.x) LOG RETHROW"), None);
    }

    #[test]
    fn open_builtin_calls_are_the_calls_whose_arguments_hold_the_end() {
        let open = |expression: &str| {
            let mut names = Vec::new();
            for call in open_builtin_calls(&lexed(expression)) {
                names.push(call.as_str().to_string());
            }
            names
        };
        assert_eq!(
            open("list_flatten(COLLECT_VEC("),
            ["list_flatten", "collect_vec"]
        );
        assert_eq!(
            open("coalesce(list_mean(COLLECT_VEC(input.x)), "),
            ["coalesce"]
        );
        assert_eq!(open("`count`("), ["count"]);
        assert_eq!(open("abs(("), ["abs"]);
        assert_eq!(open("coalesce(SUM::<I64>("), ["coalesce", "sum"]);
        assert_eq!(open("mean::<VEC<ARRAY<F64, 2>>>("), ["mean"]);
        assert_eq!(open("AVG::<F64>(input.x) + avg("), ["avg"]);
        for closed_or_not_a_call in [
            "COUNT(input.x) + ",
            "(",
            "udf::scale(",
            "input.x IN (",
            "TRY_CAST(",
            "TRY_CAST::<I64>(",
            "JSON_VALUE(",
            "relay_state.limits.ceiling(",
            "abs::<I64>(",
            "input.x > 1 AND input.y < (",
            "SUM::<I64>(input.x) > CAST::<I64>(",
        ] {
            assert!(
                open(closed_or_not_a_call).is_empty(),
                "{closed_or_not_a_call}"
            );
        }
    }

    #[test]
    fn preserves_udf_namespace_in_the_public_expression_model() {
        let expression =
            parse_expression("udf::add_one(input.value)").expect("qualified UDF call must parse");
        assert!(matches!(
            expression,
            Expression::UdfCall {
                ref function,
                ref arguments,
            } if function.as_str() == "add_one" && arguments.len() == 1
        ));

        assert!(matches!(
            parse_expression("add_one(input.value)").expect("bare call remains valid syntax"),
            Expression::Call { ref function, .. } if function.as_str() == "add_one"
        ));
        assert!(parse_expression("builtin::add_one(input.value)").is_err());
    }

    #[test]
    fn parses_collection_expressions_and_rejects_incomplete_elements() {
        assert_eq!(
            parse_expression("[input.first, input.second]").expect("ARRAY elements parse"),
            Expression::Array(vec![field("first"), field("second")]),
        );
        for source in [
            "array(input.first, input.second)",
            "vec(input.first, input.second)",
            "vec()",
            "list_range(input.items, 0, 2)",
        ] {
            assert!(matches!(
                parse_expression(source).expect("collection call parses"),
                Expression::Call { .. }
            ));
        }
        for source in [
            "[input.first,,input.second]",
            "[input.first",
            "vec(,input.first)",
        ] {
            assert!(
                parse_expression(source).is_err(),
                "{source} must be rejected"
            );
        }
    }

    fn field(name: &str) -> Expression {
        Expression::Field(FieldReference::scoped(
            FieldScope::Input,
            FieldName::try_from(name).expect("test field names are valid"),
        ))
    }

    fn bare_field(name: &str) -> Expression {
        Expression::Field(FieldReference::bare(
            FieldName::try_from(name).expect("test field names are valid"),
        ))
    }

    fn integer(value: i64) -> Expression {
        Expression::Literal(Literal::I64(value))
    }

    fn string(value: &str) -> Expression {
        Expression::Literal(Literal::String(value.to_string()))
    }

    fn binary(operator: BinaryOperator, left: Expression, right: Expression) -> Expression {
        Expression::Binary {
            operator,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    #[test]
    fn parses_membership_tests_over_written_sets() {
        assert_eq!(
            parse_expression("input.status in ('open', 'held',)").expect("IN must parse"),
            Expression::Membership {
                operator: MembershipOperator::In,
                operand: Box::new(field("status")),
                set: vec![string("open"), string("held")],
            }
        );
        assert_eq!(
            parse_expression("input.code NOT IN ()").expect("an empty set must parse"),
            Expression::Membership {
                operator: MembershipOperator::NotIn,
                operand: Box::new(field("code")),
                set: Vec::new(),
            }
        );
        let Expression::Membership { set, .. } =
            parse_expression("input.code IN (-CAST::<I32>(1), CAST::<I32>((2)))")
                .expect("casts must parse")
        else {
            panic!("IN must parse as a membership test");
        };
        assert_eq!(
            set[0],
            Expression::Unary {
                operator: UnaryOperator::Negate,
                expression: Box::new(cast(integer(1), ParseAsType::I32)),
            }
        );
    }

    #[test]
    fn parses_ranges_whose_and_closes_the_low_bound() {
        assert_eq!(
            parse_expression("input.weight BETWEEN 1 AND 2 + 3 AND input.active")
                .expect("BETWEEN must parse"),
            binary(
                BinaryOperator::And,
                Expression::Range {
                    operator: RangeOperator::Between,
                    operand: Box::new(field("weight")),
                    low: Box::new(integer(1)),
                    high: Box::new(binary(BinaryOperator::Add, integer(2), integer(3))),
                },
                field("active"),
            )
        );
        assert_eq!(
            parse_expression("input.weight not between -1 and 1").expect("NOT BETWEEN must parse"),
            Expression::Range {
                operator: RangeOperator::NotBetween,
                operand: Box::new(field("weight")),
                low: Box::new(Expression::Unary {
                    operator: UnaryOperator::Negate,
                    expression: Box::new(integer(1)),
                }),
                high: Box::new(integer(1)),
            }
        );
    }

    #[test]
    fn parses_null_safe_equality_as_a_comparison() {
        assert_eq!(
            parse_expression(
                "input.region IS DISTINCT FROM input.home OR input.region is not distinct from \
                 'eu'"
            )
            .expect("distinctness must parse"),
            binary(
                BinaryOperator::Or,
                binary(
                    BinaryOperator::IsDistinctFrom,
                    field("region"),
                    field("home"),
                ),
                binary(
                    BinaryOperator::IsNotDistinctFrom,
                    field("region"),
                    string("eu"),
                ),
            )
        );
    }

    #[test]
    fn comparisons_fold_left_across_every_comparison_form() {
        assert_eq!(
            parse_expression("input.a = input.b IN (TRUE) IS DISTINCT FROM FALSE")
                .expect("chained comparisons must parse"),
            binary(
                BinaryOperator::IsDistinctFrom,
                Expression::Membership {
                    operator: MembershipOperator::In,
                    operand: Box::new(binary(BinaryOperator::Equal, field("a"), field("b"))),
                    set: vec![Expression::Literal(Literal::Bool(true))],
                },
                Expression::Literal(Literal::Bool(false)),
            )
        );
    }

    #[test]
    fn rejects_incomplete_comparison_phrases() {
        for source in [
            "input.region IS DISTINCT input.home",
            "input.region IS NOT input.home",
            "input.region IS NULL",
            "input.region DISTINCT FROM input.home",
            "input.region NOT 'eu'",
            "input.region NOT",
            "input.code IN 1",
            "input.code IN (1",
            "input.code IN [1]",
            "IN (1)",
            "input.weight BETWEEN 1",
            "input.weight BETWEEN 1 OR 2",
            "input.weight BETWEEN AND 2",
        ] {
            assert!(parse_expression(source).is_err(), "{source} must not parse");
        }
    }

    #[test]
    fn comparison_keywords_name_fields_only_after_a_scope_or_between_backticks() {
        for keyword in ["in", "between", "is", "distinct", "from"] {
            assert_eq!(
                parsed(&format!("input.{keyword} = 1")),
                binary(BinaryOperator::Equal, field(keyword), integer(1)),
                "input.{keyword} names a field"
            );
            assert!(
                parse_expression(&format!("{keyword} = 1")).is_err(),
                "{keyword} must not parse as a bare field"
            );
            assert_eq!(
                parsed(&format!("`{keyword}` = 1")),
                binary(BinaryOperator::Equal, bare_field(keyword), integer(1)),
                "`{keyword}` names a bare field"
            );
        }
        assert!(parse_expression("input.inbound IN (input.from_unix)").is_ok());
    }

    /// AMQP names a message's kind `type`, and a RabbitMQ delivery exposes it and its timestamp as
    /// `metadata.type` and `metadata.timestamp`: the word after the `metadata.` scope names the
    /// field even where a statement spells a keyword with it, such as `TYPE` or `TIMESTAMP AT`.
    #[test]
    fn a_metadata_field_may_be_named_by_a_keyword_after_its_scope() {
        for name in ["type", "timestamp", "priority", "exchange", "expiration"] {
            assert_eq!(
                parsed(&format!("metadata.{name}")),
                Expression::Field(FieldReference::scoped(
                    FieldScope::Metadata,
                    FieldName::try_from(name).expect("test field names are valid"),
                )),
                "metadata.{name} names a metadata field"
            );
        }
    }

    #[test]
    fn payload_is_a_case_insensitive_typed_scope() {
        for (scope, field) in [
            ("payload", "bytes"),
            ("PAYLOAD", "rows"),
            ("PaYlOaD", "bytes"),
        ] {
            assert_eq!(
                parsed(&format!("{scope}.{field}")),
                Expression::Field(FieldReference::scoped(
                    FieldScope::Payload,
                    FieldName::parse(field).assured("fixed payload field names are valid"),
                ))
            );
        }
        for source in [
            "payload.",
            "payload.bytes.extra",
            "payload.rows =",
            "payload..bytes",
        ] {
            assert!(parse_expression(source).is_err(), "{source}");
        }
    }

    fn conversion(
        function: ConversionFunction,
        expression: Expression,
        target: Option<ParseAsType>,
    ) -> Expression {
        Expression::Conversion {
            expression: Box::new(expression),
            function,
            target,
        }
    }

    fn cast(expression: Expression, target: ParseAsType) -> Expression {
        conversion(ConversionFunction::Cast, expression, Some(target))
    }

    fn try_cast(expression: Expression, target: ParseAsType) -> Expression {
        conversion(ConversionFunction::TryCast, expression, Some(target))
    }

    fn parsed(source: &str) -> Expression {
        parse_expression(source).unwrap_or_else(|error| panic!("`{source}` must parse: {error}"))
    }

    #[test]
    fn parses_each_conversion_with_a_written_or_omitted_type() {
        for (spelling, function) in [
            ("cAsT", ConversionFunction::Cast),
            ("TRY_cast", ConversionFunction::TryCast),
            ("Parse", ConversionFunction::Parse),
            ("tRy_pArSe", ConversionFunction::TryParse),
        ] {
            assert_eq!(
                parsed(&format!("{spelling}(input.raw)")),
                conversion(function, field("raw"), None)
            );
            assert_eq!(
                parsed(&format!("{spelling}::<int64>(input.raw)")),
                conversion(function, field("raw"), Some(ParseAsType::I64))
            );
        }
    }

    fn total(
        function: &str,
        arguments: Vec<Expression>,
        result_type: Option<ParseAsType>,
    ) -> Expression {
        Expression::Call {
            function: BuiltinFunctionName::parse(function)
                .assured("each total spells a valid name"),
            arguments,
            result_type,
        }
    }

    #[test]
    fn parses_each_total_with_a_written_or_omitted_result_type() {
        for spelling in ["SUM", "sum", "Avg", "AVG", "mean", "MeAn"] {
            let function = spelling.to_ascii_lowercase();
            assert_eq!(
                parsed(&format!("{spelling}(input.small)")),
                total(&function, vec![field("small")], None)
            );
            assert_eq!(
                parsed(&format!("{spelling}::<int64>(input.small)")),
                total(&function, vec![field("small")], Some(ParseAsType::I64))
            );
            assert_eq!(
                parsed(&format!("{spelling}::<F32>(input.small) > CAST::<F32>(1)")),
                binary(
                    BinaryOperator::GreaterThan,
                    total(&function, vec![field("small")], Some(ParseAsType::F32)),
                    cast(Expression::Literal(Literal::I64(1)), ParseAsType::F32),
                )
            );
        }
        assert_eq!(
            parsed("sum::<U16>(CAST::<VEC<U16>>(input.counts))"),
            total(
                "sum",
                vec![cast(field("counts"), vec_of(ParseAsType::U16))],
                Some(ParseAsType::U16)
            )
        );
    }

    #[test]
    fn a_total_is_also_a_name_and_only_a_total_takes_a_written_result_type() {
        assert_eq!(
            parsed("sum + mean"),
            binary(
                BinaryOperator::Add,
                Expression::Field(FieldReference::bare(
                    FieldName::parse("sum").assured("sum is a valid field name")
                )),
                Expression::Field(FieldReference::bare(
                    FieldName::parse("mean").assured("mean is a valid field name")
                )),
            )
        );
        assert_eq!(
            parsed("input.avg"),
            Expression::Field(FieldReference::scoped(
                FieldScope::Input,
                FieldName::parse("avg").assured("avg is a valid field name")
            ))
        );
        for source in [
            "abs::<I64>(input.small)",
            "count::<I64>(input.small)",
            "SUM::<I64> input.small",
            "SUM::<I64(input.small)",
            "SUM::<>(input.small)",
            "SUM::<NUMBER>(input.small)",
            "AVG::<F64>(input.small",
            "`sum`::<I64>(input.small)",
            "udf::sum::<I64>(input.small)",
        ] {
            assert!(parse_expression(source).is_err(), "{source}");
        }
    }

    #[test]
    fn a_conversion_takes_the_whole_expression_inside_its_parentheses() {
        let sum = binary(BinaryOperator::Add, field("low"), field("high"));
        assert_eq!(
            parsed("TRY_CAST::<STRING>(input.low + input.high)"),
            try_cast(sum, ParseAsType::String)
        );
        let parse = conversion(
            ConversionFunction::Parse,
            field("raw"),
            Some(ParseAsType::I64),
        );
        assert_eq!(
            parsed("TRY_CAST::<STRING>(PARSE::<I64>(input.raw))"),
            try_cast(parse, ParseAsType::String)
        );
    }

    #[test]
    fn rejects_a_malformed_conversion() {
        for source in [
            "TRY_CAST(input.raw, I64)",
            "CAST::<I64> input.raw",
            "PARSE::<I64(input.raw)",
            "TRY_PARSE::<I64>(input.raw",
            "TRY_PARSE::<>()",
            "TRY_CAST()",
        ] {
            assert!(
                parse_expression(source).is_err(),
                "`{source}` must be rejected"
            );
        }
        let error = parse_expression("TRY_CAST::<NUMBER>(input.raw)")
            .expect_err("an unknown target type must be rejected");
        assert!(
            error.to_string().contains("unsupported type 'NUMBER'"),
            "{error}"
        );
    }

    fn json_path(text: &str) -> JsonPath {
        JsonPath::parse(text).expect("test paths are valid")
    }

    fn json_value(document: Expression, path: &str, target: Option<ParseAsType>) -> Expression {
        Expression::JsonValue {
            document: Box::new(document),
            path: json_path(path),
            target,
        }
    }

    #[test]
    fn parses_json_extractions_with_and_without_a_written_type() {
        assert_eq!(
            parsed("JSON_VALUE(input.doc, '$.count')"),
            json_value(field("doc"), "$.count", None)
        );
        assert_eq!(
            parsed("JSON_VALUE::<I64>(input.doc, '$.count')"),
            json_value(field("doc"), "$.count", Some(ParseAsType::I64))
        );
        assert_eq!(
            parsed("json_value :: < vec<string> > (input.doc, '$.tags')"),
            json_value(
                field("doc"),
                "$.tags",
                Some(ParseAsType::Vec {
                    element: Box::new(ParseAsType::String),
                }),
            )
        );
        assert_eq!(
            parsed(
                r#"TRY_JSON_VALUE::<VEC<VEC<INT32>>>(CAST::<STRING>(input.doc), '$["odd key"][0]')"#
            ),
            Expression::TryJsonValue {
                document: Box::new(cast(field("doc"), ParseAsType::String)),
                path: json_path(r#"$["odd key"][0]"#),
                target: Some(ParseAsType::Vec {
                    element: Box::new(ParseAsType::Vec {
                        element: Box::new(ParseAsType::I32),
                    }),
                }),
            }
        );
        assert_eq!(
            parsed(r#"try_json_value(input.doc, '$["odd key"][0]')"#),
            Expression::TryJsonValue {
                document: Box::new(field("doc")),
                path: json_path(r#"$["odd key"][0]"#),
                target: None,
            }
        );
        assert_eq!(
            parsed("JSON_VALUE::<ARRAY<F32, 2, 3>>(input.doc, '$.m')"),
            json_value(
                field("doc"),
                "$.m",
                Some(ParseAsType::Array {
                    element: Box::new(ParseAsType::Array {
                        element: Box::new(ParseAsType::F32),
                        len: std::num::NonZeroU32::new(3).expect("three is positive"),
                    }),
                    len: std::num::NonZeroU32::new(2).expect("two is positive"),
                }),
            )
        );
        assert_eq!(
            parsed("JSON_EXISTS(input.doc, '$') AND NOT Json_Exists(input.doc, '$.a')"),
            Expression::Binary {
                operator: BinaryOperator::And,
                left: Box::new(Expression::JsonExists {
                    document: Box::new(field("doc")),
                    path: json_path("$"),
                }),
                right: Box::new(Expression::Unary {
                    operator: UnaryOperator::Not,
                    expression: Box::new(Expression::JsonExists {
                        document: Box::new(field("doc")),
                        path: json_path("$.a"),
                    }),
                }),
            }
        );
        assert_eq!(
            parsed("CAST::<STRING>(JSON_VALUE::<I64>(input.doc, '$.n'))"),
            cast(
                json_value(field("doc"), "$.n", Some(ParseAsType::I64)),
                ParseAsType::String
            )
        );
    }

    #[test]
    fn rejects_json_extractions_without_their_path_or_with_a_malformed_type() {
        for source in [
            "JSON_VALUE(input.doc)",
            "JSON_VALUE::<I64>(input.doc)",
            "JSON_VALUE(input.doc, input.path)",
            "JSON_VALUE(input.doc '$.a')",
            "JSON_VALUE::<VEC<I64>(input.doc, '$.a')",
            "JSON_VALUE::<VEC>(input.doc, '$.a')",
            "JSON_VALUE::<ARRAY<I64>>(input.doc, '$.a')",
            "JSON_VALUE::<ARRAY<I64, 0>>(input.doc, '$.a')",
            "JSON_VALUE::<ARRAY<I64, 2147483648>>(input.doc, '$.a')",
            "JSON_VALUE::<>(input.doc, '$.a')",
            "JSON_VALUE::<I64>",
            "JSON_VALUE(input.doc, '$.a'",
            "TRY_JSON_VALUE::<I64>(input.doc)",
            "JSON_EXISTS(input.doc)",
            "JSON_EXISTS::<BOOL>(input.doc, '$.a')",
            "JSON_EXISTS input.doc, '$.a'",
        ] {
            assert!(
                parse_expression(source).is_err(),
                "`{source}` must be rejected"
            );
        }
        let error = parse_expression("JSON_VALUE(input.doc, '$.a[-1]')")
            .expect_err("a malformed path must be rejected");
        assert!(
            error
                .to_string()
                .contains("invalid JSON path '$.a[-1]': expected an array index"),
            "{error}"
        );
        let error = parse_expression("JSON_VALUE::<ARRAY<I64, 0>>(input.doc, '$.a')")
            .expect_err("a zero-length array must be rejected");
        assert!(
            error
                .to_string()
                .contains("array length must be a positive unsigned integer"),
            "{error}"
        );
    }

    #[test]
    fn the_json_extraction_keywords_name_fields_only_after_a_scope_or_quoted() {
        for source in ["json_exists", "try_json_value(input.doc)"] {
            assert!(
                parse_expression(source).is_err(),
                "`{source}` must be rejected"
            );
        }
        assert_eq!(parsed("input.json_value"), field("json_value"));
        assert_eq!(parsed("input.JSON_EXISTS"), field("json_exists"));
        assert_eq!(parsed("`json_exists`"), bare_field("json_exists"));
    }

    #[test]
    fn a_rendered_json_extraction_reparses_to_the_same_expression() {
        for source in [
            "JSON_VALUE(input.doc, '$.count')",
            "JSON_VALUE::<I64>(input.doc, '$.count')",
            r#"TRY_JSON_VALUE::<VEC<ARRAY<F64, 2>>>(input.doc, $path$$["it's"]$path$)"#,
            r#"TRY_JSON_VALUE(input.doc, $path$$["it's"]$path$)"#,
            r#"CAST::<STRING>(JSON_VALUE::<ARRAY<U8, 2, 2>>(input.doc, '$["odd key"].y[3]'))"#,
            "JSON_EXISTS(coalesce(input.doc, '{}'), '$.a.b')",
            "NOT JSON_EXISTS(input.doc, '$')",
        ] {
            let expression = parsed(source);
            let rendered = nervix_models::expression_to_plexus(&expression)
                .unwrap_or_else(|error| panic!("`{source}` must render: {error}"));
            assert_eq!(parsed(&rendered), expression, "`{rendered}` changed");
        }
    }

    fn vec_of(element: ParseAsType) -> ParseAsType {
        ParseAsType::Vec {
            element: Box::new(element),
        }
    }

    fn array_of(element: ParseAsType, len: u32) -> ParseAsType {
        ParseAsType::Array {
            element: Box::new(element),
            len: std::num::NonZeroU32::new(len).expect("test array lengths are positive"),
        }
    }

    #[test]
    fn parses_a_conversion_to_a_declared_list_type_in_any_letter_case() {
        assert_eq!(
            parsed("CAST::<VEC<F32>>(input.readings)"),
            cast(field("readings"), vec_of(ParseAsType::F32))
        );
        assert_eq!(
            parsed("cast::<array<float32, 64>>(input.readings)"),
            cast(field("readings"), array_of(ParseAsType::F32, 64))
        );
        // `ARRAY<F64, 64, 2>` is 64 arrays of two, and `>>` closes two lists.
        assert_eq!(
            parsed("TRY_CAST::<ARRAY<F64, 64, 2>>(input.matrix)"),
            try_cast(field("matrix"), array_of(array_of(ParseAsType::F64, 2), 64))
        );
        assert_eq!(
            parsed("Try_Cast::<Vec<Vec<I32>>>(input.matrix)"),
            try_cast(field("matrix"), vec_of(vec_of(ParseAsType::I32)))
        );
        assert_eq!(
            parsed("CAST::<VEC<ARRAY<BOOL, 2>>>(input.matrix)"),
            cast(field("matrix"), vec_of(array_of(ParseAsType::Bool, 2)))
        );
    }

    #[test]
    fn a_list_conversion_binds_as_tightly_as_a_scalar_conversion() {
        // An operator after a list type applies to the converted value.
        assert_eq!(
            parsed("CAST::<VEC<I64>>(input.left) = input.right"),
            Expression::Binary {
                operator: BinaryOperator::Equal,
                left: Box::new(cast(field("left"), vec_of(ParseAsType::I64))),
                right: Box::new(field("right")),
            }
        );
        // A comparison after a scalar type is still a comparison, not the start of a list type.
        assert_eq!(
            parsed("CAST::<I64>(input.low) < input.high"),
            Expression::Binary {
                operator: BinaryOperator::LessThan,
                left: Box::new(cast(field("low"), ParseAsType::I64)),
                right: Box::new(field("high")),
            }
        );
        // The lengths of an argument's type end where the next argument begins.
        assert_eq!(
            parsed("nth(CAST::<ARRAY<F32, 2>>(input.pair), 0)"),
            Expression::Call {
                function: BuiltinFunctionName::parse("nth").expect("valid function name"),
                arguments: vec![
                    cast(field("pair"), array_of(ParseAsType::F32, 2)),
                    Expression::Literal(Literal::I64(0)),
                ],
                result_type: None,
            }
        );
        // The inner conversion supplies the operand of the outer conversion.
        assert_eq!(
            parsed("TRY_CAST::<ARRAY<STRING, 3>>(CAST::<VEC<I64>>(input.raw))"),
            try_cast(
                cast(field("raw"), vec_of(ParseAsType::I64)),
                array_of(ParseAsType::String, 3)
            )
        );
        assert_eq!(
            parsed("CAST::<VEC<F64>>(CAST::<VEC<I64>>(input.raw))"),
            cast(
                cast(field("raw"), vec_of(ParseAsType::I64)),
                vec_of(ParseAsType::F64)
            )
        );
    }

    #[test]
    fn rejects_a_list_conversion_target_a_schema_field_could_not_declare() {
        for source in [
            "CAST::<VEC<I64>(input.raw)",
            "CAST::<VEC>(input.raw)",
            "CAST::<VEC<>>(input.raw)",
            "CAST::<ARRAY<I64>>(input.raw)",
            "CAST::<ARRAY<, 2>>(input.raw)",
            "CAST::<ARRAY<I64, 0>>(input.raw)",
            "CAST::<ARRAY<I64, -1>>(input.raw)",
            "CAST::<ARRAY<I64, 2147483648>>(input.raw)",
            "CAST::<ARRAY<I64, 2,>>(input.raw)",
            "CAST::<LIST<I64>>(input.raw)",
            "TRY_CAST::<VEC<I64>(input.raw)",
            "TRY_CAST::<ARRAY<I64, 2)(input.raw)",
            "TRY_CAST::<VEC<UNKNOWN>>(input.raw)",
        ] {
            assert!(
                parse_expression(source).is_err(),
                "`{source}` must be rejected"
            );
        }
        let error = parse_expression("CAST::<ARRAY<I64, 0>>(input.raw)")
            .expect_err("a zero-length array must be rejected");
        assert!(
            error
                .to_string()
                .contains("array length must be a positive unsigned integer"),
            "{error}"
        );
    }

    #[test]
    fn a_rendered_list_conversion_reparses_to_the_same_expression() {
        for source in [
            "CAST::<VEC<F32>>(input.readings)",
            "TRY_CAST::<ARRAY<F64, 64, 2>>(input.matrix)",
            "CAST::<VEC<ARRAY<U8, 2>>>(TRY_CAST::<VEC<VEC<I32>>>(input.matrix))",
            "CAST::<STRING>(nth(CAST::<ARRAY<DATETIME, 2>>(input.pair), 0))",
            "CAST::<VEC<I64>>(input.left) IS NOT DISTINCT FROM CAST::<VEC<I64>>(input.right)",
            "CASE WHEN input.flag THEN CAST::<ARRAY<BYTES, 1>>(input.raw) END",
        ] {
            let expression = parsed(source);
            let rendered = nervix_models::expression_to_plexus(&expression)
                .unwrap_or_else(|error| panic!("`{source}` must render: {error}"));
            assert_eq!(parsed(&rendered), expression, "`{rendered}` changed");
        }
    }

    #[test]
    fn a_rendered_tolerant_conversion_reparses_to_the_same_expression() {
        for source in [
            "TRY_CAST(input.low + input.high)",
            "TRY_CAST::<STRING>(PARSE::<I64>(input.raw))",
            "CAST::<U8>(TRY_PARSE::<I64>(input.raw))",
            "TRY_CAST::<I64>(NOT CAST::<BOOL>(input.flag))",
            "-TRY_PARSE::<I64>(input.raw) * 2",
            "TRY_CAST::<STRING>(CASE WHEN input.flag THEN PARSE::<I64>(input.raw) END)",
        ] {
            let expression = parsed(source);
            let rendered = nervix_models::expression_to_plexus(&expression)
                .unwrap_or_else(|error| panic!("`{source}` must render: {error}"));
            assert_eq!(parsed(&rendered), expression, "`{rendered}` regrouped");
        }
    }

    /// Backslash sequences that other languages read as escapes, a lone backslash before the
    /// closing delimiter among them.
    const ESCAPE_LOOKALIKES: [&str; 11] = [
        r"a\\b",
        r"a\'b",
        r#"a\"b"#,
        r"a\nb",
        r"a\rb",
        r"a\tb",
        r"a\0b",
        r"a\x41b",
        r"a\u{e9}b",
        r"a\$b",
        r"a\",
    ];

    /// Every way to write `value` as a string literal that reads back verbatim: dollar-quoted, and
    /// in each quote style the value does not hold.
    fn verbatim_spellings(value: &str) -> Vec<String> {
        let mut spellings = vec![format!("$q${value}$q$")];
        if !value.contains('\'') {
            spellings.push(format!("'{value}'"));
        }
        if !value.contains('"') {
            spellings.push(format!("\"{value}\""));
        }
        spellings
    }

    /// Reads `predicate` as a statement reads an expression it embeds, here the `WHERE` clause of a
    /// subscription. The line break before the `;` ends a comment the predicate closes with.
    fn read_in_statement(
        predicate: &str,
    ) -> error_stack::Result<Option<Expression>, ParseFromSourceError> {
        let statement = format!("CREATE SUBSCRIPTION literal TO events WHERE {predicate}\n;");
        let parsed = crate::client_statement::parse_client_statement(&statement)?;
        let crate::client_statement::ClientStatement::CreateSubscription(subscription) = parsed
        else {
            panic!("`{statement}` must read as a subscription");
        };
        Ok(subscription.where_clause)
    }

    #[test]
    fn every_entry_point_reads_a_backslash_in_a_string_literal_verbatim() {
        for value in ESCAPE_LOOKALIKES {
            let expected = binary(BinaryOperator::Equal, field("tenant"), string(value));
            for literal in verbatim_spellings(value) {
                let predicate = format!("input.tenant = {literal}");
                let standalone = parse_expression(&predicate)
                    .unwrap_or_else(|error| panic!("`{predicate}` must parse: {error:?}"));
                assert_eq!(
                    standalone, expected,
                    "`{predicate}` read another value alone"
                );
                let embedded = read_in_statement(&predicate).unwrap_or_else(|error| {
                    panic!("`{predicate}` must parse in a statement: {error:?}")
                });
                assert_eq!(
                    embedded,
                    Some(expected.clone()),
                    "`{predicate}` read another value in a statement"
                );
            }
        }
    }

    /// Reads `predicate` alone and as a statement's `WHERE` clause, asserts that both read it the
    /// same way, as the same expression or not at all, and returns that reading.
    fn read_at_every_entry_point(predicate: &str) -> Option<Expression> {
        let alone = parse_expression(predicate).ok();
        let embedded = read_in_statement(predicate).ok().flatten();
        assert_eq!(
            alone, embedded,
            "`{predicate}` read differently alone and in a statement"
        );
        alone
    }

    #[test]
    fn whitespace_and_comments_between_tokens_read_alike_at_every_entry_point() {
        let expected = binary(BinaryOperator::Equal, field("a"), integer(1));
        for predicate in [
            "input.a = 1",
            "input.a=1",
            "input . a = 1",
            "input.a // a comment ends at its line\n = 1",
            "input.a\n\t=\r\n1 // a comment may end the text",
        ] {
            assert_eq!(
                read_at_every_entry_point(predicate),
                Some(expected.clone()),
                "{predicate:?}"
            );
        }
    }

    #[test]
    fn keywords_of_expression_forms_read_alike_at_every_entry_point() {
        assert_eq!(
            read_at_every_entry_point(
                "input.a is not distinct from 1 OR input.b IS DISTINCT FROM 2"
            ),
            Some(binary(
                BinaryOperator::Or,
                binary(BinaryOperator::IsNotDistinctFrom, field("a"), integer(1)),
                binary(BinaryOperator::IsDistinctFrom, field("b"), integer(2)),
            ))
        );
        for predicate in [
            "input.a BETWEEN 1 AND 2 AND input.b not between -1 and 1",
            "CASE input.a WHEN 1 THEN 'one' ELSE 'other' END = 'one'",
            "case when input.a then 1 end > 0",
            "if input.flag then 1 else 2 end > 0",
            "TRY_PARSE::<I64>(input.raw) IN (1, 2) AND input.c NOT IN ()",
            "JSON_EXISTS(input.doc, '$.a') AND json_value::<i64>(input.doc, '$.n') > \
             Try_Json_Value::<VEC<I64>>(input.doc, '$.m') IS NOT DISTINCT FROM NULL",
            "udf::mask(input.a) = input.b",
        ] {
            assert!(
                read_at_every_entry_point(predicate).is_some(),
                "`{predicate}` must parse"
            );
        }
    }

    #[test]
    fn statement_keywords_name_calls_scopes_and_fields_at_every_entry_point() {
        let call = |function: &str, arguments: Vec<Expression>| Expression::Call {
            function: BuiltinFunctionName::parse(function).expect("test functions are valid names"),
            arguments,
            result_type: None,
        };
        assert_eq!(
            read_at_every_entry_point("first(input.sum) > min(input.last, input.max)"),
            Some(binary(
                BinaryOperator::GreaterThan,
                call("first", vec![field("sum")]),
                call("min", vec![field("last"), field("max")]),
            ))
        );
        for predicate in [
            "output.total > 0",
            "left.status = right.key",
            "message.time = branch.timestamp",
            "status = 1",
            "input.name = input.kind",
            "count(input.value) > 0",
            "input.trace_id != input.span_id",
            "input.parent_span_id = input.status_code",
            "input.severity_text = input.status_message",
            "input.start_time < input.end_time",
            "input.severity_number > 0",
            "name = value",
        ] {
            assert!(
                read_at_every_entry_point(predicate).is_some(),
                "`{predicate}` must parse"
            );
        }
    }

    #[test]
    fn reserved_expression_keywords_name_fields_only_after_a_scope_or_quoted_at_every_entry_point()
    {
        let reserved = [
            "where",
            "set",
            "inherit",
            "all",
            "except",
            "leak",
            "sensitive",
            "invoke",
            "cast",
            "try_cast",
            "parse",
            "try_parse",
            "json_value",
            "try_json_value",
            "json_exists",
            "and",
            "or",
            "not",
            "true",
            "false",
            "null",
            "if",
            "case",
            "when",
            "then",
            "else",
            "end",
            "in",
            "between",
            "is",
            "distinct",
            "from",
            "udf",
        ];
        for keyword in reserved {
            let scoped = format!("input.{keyword} = 1");
            assert_eq!(
                read_at_every_entry_point(&scoped),
                Some(binary(BinaryOperator::Equal, field(keyword), integer(1))),
                "`{scoped}` names a field after the scope"
            );
            let quoted = format!("`{keyword}` = 1");
            assert_eq!(
                read_at_every_entry_point(&quoted),
                Some(binary(
                    BinaryOperator::Equal,
                    bare_field(keyword),
                    integer(1)
                )),
                "`{quoted}` names a bare field"
            );
            // A literal keyword is a value of its own rather than a name.
            if !matches!(keyword, "true" | "false" | "null") {
                let bare = format!("{keyword} = 1");
                assert_eq!(
                    read_at_every_entry_point(&bare),
                    None,
                    "`{bare}` must be rejected"
                );
            }
        }
    }

    #[test]
    fn as_names_a_field_wherever_an_expression_writes_a_name() {
        assert_eq!(
            read_at_every_entry_point("as = 1"),
            Some(binary(BinaryOperator::Equal, bare_field("as"), integer(1)))
        );
        assert_eq!(
            read_at_every_entry_point("input.as = 1"),
            Some(binary(BinaryOperator::Equal, field("as"), integer(1)))
        );
    }

    fn duration(nanoseconds: i64) -> Expression {
        Expression::Literal(Literal::Duration(
            nervix_models::DurationValue::from_nanoseconds(nanoseconds),
        ))
    }

    #[test]
    fn duration_literals_read_alike_at_every_entry_point() {
        const SECOND: i64 = 1_000_000_000;
        for (predicate, nanoseconds) in [
            ("input.x = 30s", 30 * SECOND),
            ("input.x = 250ms", 250_000_000),
            ("input.x = 1h 30m", 5_400 * SECOND),
            ("input.x = 1.5s", 1_500_000_000),
            ("input.x = 2d 3ns", 2 * 86_400 * SECOND + 3),
            ("input.x = 7us", 7_000),
            ("input.x = 0s", 0),
        ] {
            assert_eq!(
                read_at_every_entry_point(predicate),
                Some(binary(
                    BinaryOperator::Equal,
                    field("x"),
                    duration(nanoseconds)
                )),
                "{predicate}"
            );
        }
        // Unary minus applies to the whole literal, as it does to a number.
        assert_eq!(
            read_at_every_entry_point("input.x = -1h 30m"),
            Some(binary(
                BinaryOperator::Equal,
                field("x"),
                Expression::Unary {
                    operator: UnaryOperator::Negate,
                    expression: Box::new(duration(5_400 * SECOND)),
                },
            ))
        );
        // A number no unit follows stays a number, before an operator and before a clause.
        assert_eq!(
            read_at_every_entry_point("input.x = 30 AND input.y"),
            Some(binary(
                BinaryOperator::And,
                binary(BinaryOperator::Equal, field("x"), integer(30)),
                field("y"),
            ))
        );
    }

    #[test]
    fn a_duration_literal_refuses_units_without_a_fixed_length_and_other_spellings() {
        for (predicate, refusal) in [
            ("input.x = 1y", "duration unit 'y' has no fixed length"),
            ("input.x = 2M", "duration unit 'M' has no fixed length"),
            (
                "input.x = 3 months",
                "duration unit 'months' has no fixed length",
            ),
            (
                "input.x = 1w",
                "duration unit 'w' is not written in a literal",
            ),
            (
                "input.x = 5min",
                "duration unit 'min' is not written in a literal",
            ),
            (
                "input.x = 1h 2sec",
                "duration unit 'sec' is not written in a literal",
            ),
            ("input.x = 106752d", "does not fit a DURATION"),
            ("input.x = 1.5ns", "invalid duration literal '1.5ns'"),
            (
                "input.x = 1e3s",
                "has an exponent, which a duration literal does not read",
            ),
        ] {
            assert_eq!(read_at_every_entry_point(predicate), None, "{predicate}");
            let error = parse_expression(predicate).expect_err("the literal is refused");
            assert!(error.to_string().contains(refusal), "{predicate}: {error}");
        }
        // Each part keeps its own unit: `h30m` is one word that names no unit.
        assert_eq!(read_at_every_entry_point("input.x = 1h30m"), None);
    }

    /// Every length of time a literal can name, from zero to the longest `DURATION`, displays as
    /// literal text that reads back as the same value, alone and inside a statement.
    #[test]
    fn bolero_duration_literal_text_reads_back_as_its_value() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(64)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
                let value = if arbitrary.entropy().flag() {
                    arbitrary.duration_literal()
                } else {
                    let drawn = arbitrary
                        .entropy()
                        .boundary_biased(0..=i64::MAX.cast_unsigned());
                    let nanoseconds =
                        i64::try_from(drawn).verified("the draw ends at the largest i64");
                    nervix_models::DurationValue::from_nanoseconds(nanoseconds)
                };
                let predicate = format!("input.x = {value}");
                assert_eq!(
                    read_at_every_entry_point(&predicate),
                    Some(binary(
                        BinaryOperator::Equal,
                        field("x"),
                        duration(value.nanoseconds())
                    )),
                    "{predicate}"
                );
            });
    }

    /// The words a malformed duration literal is written from: digits, a decimal point, the
    /// literal units, units a literal refuses, misspellings and separators.
    const LITERAL_WORDS: [&str; 24] = [
        "0",
        "1",
        "7",
        "30",
        "1.5",
        "0.0000000001",
        "106752",
        "9223372036854775807",
        "ns",
        "us",
        "ms",
        "s",
        "m",
        "h",
        "d",
        "w",
        "y",
        "M",
        "min",
        "sec",
        "e3",
        " ",
        "-",
        ".",
    ];

    /// Text assembled from duration words reads, alone and inside a statement, either as a
    /// `DURATION` literal whose canonical text reads back as the same value, or as anything else
    /// the expression grammar admits, or is refused with a diagnostic inside the text; it never
    /// panics or reads differently at the two entry points.
    #[test]
    fn bolero_malformed_duration_literal_text_is_refused_or_reads_canonically() {
        bolero::check!()
            .with_iterations(512)
            .with_max_len(128)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
                let mut text = String::new();
                for _ in 0..=arbitrary.entropy().count(8) {
                    text.push_str(arbitrary.entropy().pick(LITERAL_WORDS));
                }
                let predicate = format!("input.x = {text}");
                let read = read_at_every_entry_point(&predicate);
                match read {
                    Some(Expression::Binary { right, .. }) => {
                        if let Expression::Literal(Literal::Duration(value)) = *right {
                            assert!(value.nanoseconds() >= 0, "{predicate}");
                            let canonical = format!("input.x = {value}");
                            assert_eq!(
                                read_at_every_entry_point(&canonical),
                                Some(binary(
                                    BinaryOperator::Equal,
                                    field("x"),
                                    duration(value.nanoseconds())
                                )),
                                "{predicate} reads as {canonical}"
                            );
                        }
                    }
                    Some(_) => {}
                    None => {
                        let error = parse_expression(&predicate)
                            .err()
                            .verified("an expression read at neither entry point is refused");
                        assert!(
                            !error.current_context().diagnostics().is_empty(),
                            "{predicate}"
                        );
                    }
                }
            });
    }

    #[test]
    fn number_literals_read_alike_at_every_entry_point() {
        assert_eq!(
            read_at_every_entry_point("input.x = 1.5"),
            Some(binary(
                BinaryOperator::Equal,
                field("x"),
                Expression::Literal(Literal::F64(Float64Literal::new(1.5))),
            ))
        );
        assert_eq!(
            read_at_every_entry_point("input.x = 9223372036854775807"),
            Some(binary(BinaryOperator::Equal, field("x"), integer(i64::MAX)))
        );
        assert_eq!(
            read_at_every_entry_point("input.x = 9223372036854775808"),
            None
        );
        for predicate in ["input.x = 1e5", "input.x = 1.5E+3", "input.x = 2e-1"] {
            assert_eq!(read_at_every_entry_point(predicate), None, "{predicate}");
            let error = parse_expression(predicate).expect_err("an exponent is rejected");
            assert!(error.to_string().contains("has an exponent"), "{error}");
        }
    }

    #[test]
    fn a_minus_reads_alike_at_every_entry_point() {
        let negated = |expression: Expression| Expression::Unary {
            operator: UnaryOperator::Negate,
            expression: Box::new(expression),
        };
        assert_eq!(
            read_at_every_entry_point("input.a-1"),
            Some(binary(BinaryOperator::Subtract, field("a"), integer(1)))
        );
        assert_eq!(
            read_at_every_entry_point("-input.a - -1"),
            Some(binary(
                BinaryOperator::Subtract,
                negated(field("a")),
                negated(integer(1)),
            ))
        );
    }

    #[test]
    fn punctuation_no_expression_reads_is_rejected_at_every_entry_point() {
        for predicate in [
            "input.a = {1}",
            "input.a : 1",
            "input.a = 1 }",
            "input.a :: b",
        ] {
            assert_eq!(
                read_at_every_entry_point(predicate),
                None,
                "`{predicate}` must be rejected"
            );
        }
    }

    #[test]
    fn a_number_split_at_its_dot_is_rejected_at_every_entry_point() {
        for predicate in ["input.x = 1 .5", "input.x = 1. 5", "input.x = 1 . 5"] {
            assert!(
                parse_expression(predicate).is_err(),
                "`{predicate}` must be rejected alone"
            );
            assert!(
                read_in_statement(predicate).is_err(),
                "`{predicate}` must be rejected in a statement"
            );
        }
    }

    #[test]
    fn a_backslash_leaves_the_closing_quote_closing_at_every_entry_point() {
        for predicate in [r"input.tenant = 'a\'b'", r#"input.tenant = "a\"b""#] {
            assert!(
                parse_expression(predicate).is_err(),
                "`{predicate}` must be rejected alone"
            );
            assert!(
                read_in_statement(predicate).is_err(),
                "`{predicate}` must be rejected in a statement"
            );
        }
    }
}
