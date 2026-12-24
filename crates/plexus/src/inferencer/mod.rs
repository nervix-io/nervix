//! Plexus inferencer statements.
//!
//! Layer: language.
//! - **Owns.** The inferencer grammar, lowering into Models and grammar-derived completion.
//! - **Depends on.** Shared parser clauses, tokens and the vocabulary.
//! - **Must not know.** Registry validation, execution planning or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use std::num::NonZeroU32;

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    CreateInferencer, CreateStatement, InferencerInputSource, InferencerStateDeclaration,
    InferencerStateInitial, InferencerStateInitialization, InferencerStateSave,
    InferencerTensorDeclaration, InferencerTensorDimension, InferencerTensorElementType,
    InferencerTensorMapping, InferencerTensorRepresentation, InferencerTensorSchema,
    InferencerWorkingMemory, RequestedResourceVersion,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, ack_mode, embedded_expression, error_arms,
        filter_where_clause, flushed_processor_outputs, from_relay_clauses, if_not_exists_clause,
        inferencer_name, into_parse_error, kw, kw_phrase2, lex_input,
        materialized_state_dependencies, node_parametrization, resource_ref,
        resource_version_clause, schema_ref, string_lit, suggest_from, tok,
    },
    semantic_program::{bare_field_name, qualified_field_name},
};

/// What a model input receives on every call: `state.<field>`, the whole value of one carried
/// field, or an expression over the admitted message.
fn input_source<'src>()
-> impl Parser<'src, &'src [Token], InferencerInputSource, extra::Err<ParseError<'src>>> + Clone {
    let state = kw(Identifier::State)
        .ignore_then(tok(Token::Dot))
        .ignore_then(qualified_field_name("ref:schema_field"))
        .map(InferencerInputSource::State);
    choice((
        state,
        embedded_expression("value_expression").map(InferencerInputSource::from),
    ))
}

fn field_mapping<'src>()
-> impl Parser<'src, &'src [Token], InferencerTensorMapping, extra::Err<ParseError<'src>>> + Clone {
    string_lit()
        .then(tensor_schema())
        .then_ignore(tok(Token::Eq))
        .then(input_source())
        .map(|((tensor, schema), source)| InferencerTensorMapping {
            tensor,
            schema,
            source,
        })
}

fn tensor_schema<'src>()
-> impl Parser<'src, &'src [Token], InferencerTensorSchema, extra::Err<ParseError<'src>>> + Clone {
    let dimension = choice((
        kw(Identifier::Batch).to(InferencerTensorDimension::Batch),
        kw(Identifier::Dynamic).to(InferencerTensorDimension::Dynamic),
        select! { Token::NumberLiteral(raw) => raw }.try_map(|raw, span| {
            let size =
                crate::parser_support::integer_literal::<NonZeroU32>(&raw).map_err(|_| {
                    Rich::custom(
                        span,
                        "tensor dimension must be a positive integer, DYNAMIC, or BATCH",
                    )
                })?;
            Ok(InferencerTensorDimension::Fixed(size))
        }),
    ));

    kw(Identifier::Dense)
        .to(InferencerTensorRepresentation::Dense)
        .then_ignore(kw(Identifier::Tensor))
        .then_ignore(tok(Token::Lt))
        .then(kw(Identifier::F32).to(InferencerTensorElementType::F32))
        .then_ignore(tok(Token::Gt))
        .then(
            dimension
                .separated_by(tok(Token::Comma))
                .collect::<Vec<_>>()
                .delimited_by(tok(Token::LBracket), tok(Token::RBracket)),
        )
        .map(
            |((representation, element_type), dimensions)| InferencerTensorSchema {
                representation,
                element_type,
                dimensions,
            },
        )
}

fn input_mappings<'src>()
-> impl Parser<'src, &'src [Token], Vec<InferencerTensorMapping>, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Inputs)
        .ignore_then(tok(Token::LBrace))
        .ignore_then(
            field_mapping()
                .separated_by(tok(Token::Comma))
                .allow_trailing()
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::RBrace))
}

/// A non-empty braced list of `entry`, comma-separated with an optional trailing comma.
fn braced_entries<'src, T: 'src>(
    entry: impl Parser<'src, &'src [Token], T, extra::Err<ParseError<'src>>> + Clone + 'src,
) -> impl Parser<'src, &'src [Token], Vec<T>, extra::Err<ParseError<'src>>> + Clone {
    entry
        .separated_by(tok(Token::Comma))
        .allow_trailing()
        .at_least(1)
        .collect::<Vec<_>>()
        .delimited_by(tok(Token::LBrace), tok(Token::RBrace))
}

/// One `INITIALIZE` entry: a state field and its first value, `ZEROS` when the word stands alone,
/// or a constant expression otherwise.
fn state_initialization<'src>()
-> impl Parser<'src, &'src [Token], InferencerStateInitialization, extra::Err<ParseError<'src>>> + Clone
{
    let value = choice((
        kw(Identifier::Zeros)
            .then_ignore(choice((tok(Token::Comma), tok(Token::RBrace))).rewind())
            .to(InferencerStateInitial::Zeros),
        embedded_expression("value_expression").map(InferencerStateInitial::Constant),
    ));
    bare_field_name("ref:schema_field")
        .then_ignore(tok(Token::Eq))
        .then(value)
        .map(|(field, value)| InferencerStateInitialization { field, value })
}

/// One `SAVE` entry: a state field and the model output, with its tensor type, that holds the
/// field's next value.
fn state_save<'src>()
-> impl Parser<'src, &'src [Token], InferencerStateSave, extra::Err<ParseError<'src>>> + Clone {
    bare_field_name("ref:schema_field")
        .then_ignore(tok(Token::Eq))
        .then(output_declaration())
        .map(|(field, output)| InferencerStateSave { field, output })
}

/// `STATE SCHEMA <schema> INITIALIZE { ... } SAVE { ... }`: the schema whose fields name the carried
/// state, the record a fresh branch starts from, and the outputs that hold the next values.
fn state_declaration<'src>()
-> impl Parser<'src, &'src [Token], InferencerStateDeclaration, extra::Err<ParseError<'src>>> + Clone
{
    kw_phrase2(Identifier::State, Identifier::Schema)
        .ignore_then(schema_ref())
        .then_ignore(kw(Identifier::Initialize))
        .then(braced_entries(state_initialization()))
        .then_ignore(kw(Identifier::Save))
        .then(braced_entries(state_save()))
        .map(|((schema, initialize), save)| InferencerStateDeclaration {
            schema,
            initialize,
            save,
        })
        .boxed()
}

/// `WORKING MEMORY RELEASED` or `WORKING MEMORY RETAINED`, which every inferencer states right
/// after its `FILE`; the language gives it no default.
fn working_memory<'src>()
-> impl Parser<'src, &'src [Token], InferencerWorkingMemory, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Working, Identifier::Memory).ignore_then(choice((
        kw(Identifier::Released).to(InferencerWorkingMemory::Released),
        kw(Identifier::Retained).to(InferencerWorkingMemory::Retained),
    )))
}

fn output_declaration<'src>()
-> impl Parser<'src, &'src [Token], InferencerTensorDeclaration, extra::Err<ParseError<'src>>> + Clone
{
    string_lit()
        .then(tensor_schema())
        .map(|(tensor, schema)| InferencerTensorDeclaration { tensor, schema })
}

fn output_schema<'src>()
-> impl Parser<'src, &'src [Token], Vec<InferencerTensorDeclaration>, extra::Err<ParseError<'src>>>
+ Clone {
    kw_phrase2(Identifier::Output, Identifier::Schema)
        .ignore_then(tok(Token::LBrace))
        .ignore_then(
            output_declaration()
                .separated_by(tok(Token::Comma))
                .allow_trailing()
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::RBrace))
}

pub fn create_inferencer_parser<'src>() -> impl Parser<
    'src,
    &'src [Token],
    CreateStatement<CreateInferencer<RequestedResourceVersion>>,
    extra::Err<ParseError<'src>>,
> + Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Inferencer))
            .then(inferencer_name())
            .then_ignore(kw(Identifier::From))
            .then(from_relay_clauses())
            .then(ack_mode().or_not())
            .then(filter_where_clause().or_not())
            .boxed()
            .then_ignore(kw(Identifier::Using))
            .then_ignore(kw(Identifier::Resource))
            .then(resource_ref())
            .then(resource_version_clause())
            .then_ignore(kw(Identifier::File))
            .then(string_lit())
            .then(working_memory())
            .boxed()
            .then(input_mappings())
            .then(state_declaration().or_not())
            .then(output_schema())
            .then(node_parametrization())
            .then(materialized_state_dependencies())
            .boxed()
            .then(error_arms().then(flushed_processor_outputs()))
            .map(|value| {
                let (
                    (
                        (
                            (
                                (
                                    (
                                        (
                                            (((base, resource), resource_version), file),
                                            working_memory,
                                        ),
                                        inputs,
                                    ),
                                    state,
                                ),
                                output_schema,
                            ),
                            parametrized_by,
                        ),
                        materialized_state,
                    ),
                    (error_arms, processor_outputs),
                ) = value;
                let ((((if_not_exists, name), from_input), mode), filter_where) = base;
                CreateStatement::new(
                    CreateInferencer {
                        labels: Default::default(),
                        name,
                        from: from_input,
                        output_routes: processor_outputs,
                        parametrized_by,
                        resource,
                        resource_version,
                        file,
                        working_memory,
                        inputs,
                        state,
                        output_schema,
                        mode: mode.unwrap_or_default(),
                        filter_where,
                        materialized_state,
                        error_arms,
                    },
                    if_not_exists,
                )
            })
            .boxed()
    })
}

pub fn parse_create_inferencer_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateInferencer<RequestedResourceVersion>>, Vec<ParseError<'_>>> {
    let out = create_inferencer_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_inferencer(
    input: &str,
) -> error_stack::Result<
    CreateStatement<CreateInferencer<RequestedResourceVersion>>,
    ParseFromSourceError,
> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_inferencer_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_inferencer(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_inferencer_parser())
}

/// `ALTER INFERENCER <name> <operation>, …`, which changes the processor's own error arms and the arms
/// of its routes, and nothing else.
pub fn alter_inferencer_parser<'src>()
-> impl Parser<'src, &'src [Token], nervix_models::AlterInferencer, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Inferencer))
        .ignore_then(crate::parser_support::inferencer_ref())
        .then(crate::parser_support::alter_error_arms_operations())
        .then_ignore(crate::parser_support::tok(Token::Semicolon).or_not())
        .map(|(inferencer, operations)| nervix_models::AlterInferencer {
            inferencer,
            operations,
        })
        .boxed()
}

pub fn parse_alter_inferencer(
    input: &str,
) -> error_stack::Result<nervix_models::AlterInferencer, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    let out = alter_inferencer_parser().then_ignore(end()).parse(&tokens);
    if out.has_errors() {
        return Err(into_parse_error(
            source,
            &spanned_tokens,
            input.len(),
            out.into_errors(),
        ));
    }
    Ok(out
        .into_output()
        .verified("has_errors returned false above, so this parse produced output"))
}

pub fn suggest_alter_inferencer(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_inferencer_parser())
}

#[cfg(test)]
mod tests {
    use nervix_models::{AckMode, FlushPolicy};
    use nonzero_ext::nonzero;

    use super::*;
    use crate::lexer::lex;

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE INFERENCER tested FROM incoming",
            "USING RESOURCE model VERSION 1 FILE 'model.onnx' WORKING MEMORY RELEASED INPUTS { \
             'features' DENSE TENSOR<F32>[2] = input.vector } OUTPUT SCHEMA { 'score' DENSE \
             TENSOR<F32>[1] } UNPARAMETRIZED TO outgoing SET value = score FLUSH IMMEDIATE",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE INFERENCER tested FROM incoming DETACHED ",
            &["FILTER WHERE", "USING RESOURCE"],
        );
    }

    /// One inferencer statement with `clause` in the place `WORKING MEMORY` takes, after `FILE`.
    fn working_memory_statement(clause: &str) -> String {
        format!(
            "CREATE INFERENCER scoring FROM events USING RESOURCE model VERSION 1 FILE \
             'model.onnx' {clause} INPUTS {{ 'features' DENSE TENSOR<F32>[2] = input.features }} \
             OUTPUT SCHEMA {{ 'score' DENSE TENSOR<F32>[1] }} UNPARAMETRIZED TO scores SET score \
             = score FLUSH IMMEDIATE;"
        )
    }

    #[test]
    fn each_working_memory_policy_parses_renders_after_file_and_reparses() {
        for (clause, expected) in [
            ("WORKING MEMORY RELEASED", InferencerWorkingMemory::Released),
            ("WORKING MEMORY RETAINED", InferencerWorkingMemory::Retained),
            ("working memory released", InferencerWorkingMemory::Released),
            ("Working Memory Retained", InferencerWorkingMemory::Retained),
        ] {
            let parsed = parse_create_inferencer(&working_memory_statement(clause))
                .expect("a stated working memory policy parses");
            assert_eq!(parsed.working_memory, expected, "{clause}");
            let canonical = nervix_models::Model::Inferencer(parsed.body.clone())
                .to_canonical_plexus()
                .expect("the current inferencer renders");
            let file = canonical
                .find("FILE 'model.onnx'")
                .expect("the canonical declaration names its file");
            let policy = canonical
                .find(&format!("WORKING MEMORY {}", expected.as_ref()))
                .expect("the canonical declaration states its working memory");
            let inputs = canonical
                .find("INPUTS")
                .expect("the canonical declaration maps its inputs");
            assert!(file < policy && policy < inputs, "{canonical}");
            assert_eq!(
                parse_create_inferencer(&canonical).expect("the canonical declaration reparses"),
                parsed
            );
        }
    }

    #[test]
    fn an_inferencer_without_its_working_memory_policy_is_refused_naming_the_clause() {
        let refusal = parse_create_inferencer(&working_memory_statement(""))
            .expect_err("the working memory policy has no default");
        let rendered = format!("{refusal:?}");
        assert!(
            rendered.contains("WORKING MEMORY"),
            "the refusal must name the clause it expected: {rendered}"
        );
    }

    #[test]
    fn a_working_memory_clause_without_one_of_its_two_policies_or_out_of_place_is_refused() {
        for clause in [
            "WORKING MEMORY",
            "WORKING MEMORY KEPT",
            "WORKING MEMORY RELEASED RETAINED",
            "MEMORY RELEASED",
            "WORKING RELEASED",
        ] {
            assert!(
                parse_create_inferencer(&working_memory_statement(clause)).is_err(),
                "{clause}"
            );
        }
        let after_inputs = "CREATE INFERENCER scoring FROM events USING RESOURCE model VERSION 1 \
                            FILE 'model.onnx' INPUTS { 'features' DENSE TENSOR<F32>[2] = \
                            input.features } WORKING MEMORY RELEASED OUTPUT SCHEMA { 'score' \
                            DENSE TENSOR<F32>[1] } UNPARAMETRIZED TO scores SET score = score \
                            FLUSH IMMEDIATE;";
        assert!(parse_create_inferencer(after_inputs).is_err());
    }

    #[test]
    fn completion_offers_the_working_memory_clause_after_file_and_then_its_two_policies() {
        crate::conformance_support::assert_offers_exactly(
            "CREATE INFERENCER scoring FROM events USING RESOURCE model VERSION 1 FILE \
             'model.onnx' ",
            &["WORKING MEMORY"],
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE INFERENCER scoring FROM events USING RESOURCE model VERSION 1 FILE \
             'model.onnx' WORKING MEMORY ",
            &["RELEASED", "RETAINED"],
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE INFERENCER scoring FROM events USING RESOURCE model VERSION 1 FILE \
             'model.onnx' WORKING MEMORY RETAINED ",
            &["INPUTS"],
        );
    }

    /// A running-sum inferencer whose carried state is `state` between `INPUTS` and `OUTPUT
    /// SCHEMA`, with `state_input` as the model input that reads it.
    fn stateful_statement(state_input: &str, state: &str) -> String {
        format!(
            "CREATE INFERENCER running FROM events USING RESOURCE model VERSION 1 FILE \
             'running_sum.onnx' WORKING MEMORY RELEASED INPUTS {{ 'features' DENSE TENSOR<F32>[2] \
             = input.features, {state_input} }} {state} OUTPUT SCHEMA {{ 'score' DENSE \
             TENSOR<F32>[1] }} UNPARAMETRIZED TO scores SET score = score FLUSH IMMEDIATE;"
        )
    }

    const STATE_INPUT: &str = "'state_in' DENSE TENSOR<F32>[2] = state.total";

    fn field(name: &str) -> nervix_models::FieldName {
        nervix_models::FieldName::parse(name).expect("a fixture field name")
    }

    #[test]
    fn parses_named_state_with_its_initialization_saved_outputs_and_input_binding() {
        let parsed = parse_create_inferencer(&stateful_statement(
            "'carry-count' DENSE TENSOR<F32>[] = state.count, 'carry_total' DENSE TENSOR<F32>[2] \
             = STATE.total",
            "STATE SCHEMA paired_state INITIALIZE { total = [CAST::<F32>(1), CAST::<F32>(10)], \
             count = ZEROS, } SAVE { total = 'next_total' DENSE TENSOR<F32>[2], count = \
             'next-count' DENSE TENSOR<F32>[] }",
        ))
        .expect("a named state declaration parses");
        let state = parsed
            .state
            .as_ref()
            .expect("the inferencer declares state");
        assert_eq!(state.schema.as_str(), "paired_state");
        assert_eq!(
            state
                .initialize
                .iter()
                .map(|entry| entry.field.as_str())
                .collect::<Vec<_>>(),
            ["total", "count"]
        );
        assert!(matches!(
            state.initialize[0].value,
            InferencerStateInitial::Constant(_)
        ));
        assert_eq!(state.initialize[1].value, InferencerStateInitial::Zeros);
        assert_eq!(
            state
                .save
                .iter()
                .map(|entry| (entry.field.as_str(), entry.output.tensor.as_str()))
                .collect::<Vec<_>>(),
            [("total", "next_total"), ("count", "next-count")]
        );
        assert!(state.save[1].output.schema.dimensions.is_empty());
        assert_eq!(parsed.inputs[0].state_field(), None);
        assert!(parsed.inputs[0].expression().is_some());
        assert_eq!(parsed.inputs[1].state_field(), Some(&field("count")));
        assert_eq!(parsed.inputs[2].state_field(), Some(&field("total")));
        assert_eq!(parsed.inputs[2].expression(), None);
        let canonical = nervix_models::Model::Inferencer(parsed.body.clone())
            .to_canonical_plexus()
            .expect("the current inferencer renders");
        assert!(
            canonical.contains(
                "  STATE SCHEMA paired_state\n    INITIALIZE {\n      total = [CAST::<F32>(1), \
                 CAST::<F32>(10)],\n      count = ZEROS\n    }\n    SAVE {\n      total = \
                 'next_total' DENSE TENSOR<F32>[2],\n      count = 'next-count' DENSE \
                 TENSOR<F32>[]\n    }\n"
            ),
            "{canonical}"
        );
        assert!(
            canonical.contains("'carry_total' DENSE TENSOR<F32>[2] = state.total"),
            "{canonical}"
        );
        assert_eq!(
            parse_create_inferencer(&canonical).expect("the canonical declaration reparses"),
            parsed
        );
    }

    #[test]
    fn a_stateless_inferencer_declares_no_state() {
        let parsed = parse_create_inferencer(&working_memory_statement("WORKING MEMORY RELEASED"))
            .expect("a stateless inferencer parses");
        assert_eq!(parsed.state, None);
    }

    #[test]
    fn initialize_reads_zeros_only_as_a_whole_value_and_every_other_value_as_a_constant() {
        for (initial, zeros) in [
            ("ZEROS", true),
            ("zeros", true),
            ("[CAST::<F32>(1), CAST::<F32>(2)]", false),
            ("(zeros)", false),
            ("zeros()", false),
            ("zeros + 1", false),
            ("`zeros`", false),
        ] {
            let text = stateful_statement(
                STATE_INPUT,
                &format!(
                    "STATE SCHEMA running_state INITIALIZE {{ total = {initial} }} SAVE {{ total \
                     = 'state_out' DENSE TENSOR<F32>[2] }}"
                ),
            );
            let parsed = parse_create_inferencer(&text).expect("every INITIALIZE value parses");
            let state = parsed
                .state
                .as_ref()
                .expect("the inferencer declares state");
            assert_eq!(
                state.initialize[0].value == InferencerStateInitial::Zeros,
                zeros,
                "{initial}"
            );
            let canonical = nervix_models::Model::Inferencer(parsed.body.clone())
                .to_canonical_plexus()
                .expect("the current inferencer renders");
            assert_eq!(
                parse_create_inferencer(&canonical).expect("the canonical declaration reparses"),
                parsed,
                "{initial}: {canonical}"
            );
        }
    }

    #[test]
    fn stateful_inferencer_completion_offers_the_state_schema_after_inputs() {
        let input = "CREATE INFERENCER running FROM events USING RESOURCE model VERSION 1 FILE \
                     'running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
                     TENSOR<F32>[2] = input.features } ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(
            suggestions.contains(&"STATE SCHEMA".to_string()),
            "{suggestions:?}"
        );
        assert!(suggestions.contains(&"OUTPUT SCHEMA".to_string()));
    }

    #[test]
    fn stateful_inferencer_completion_offers_a_state_field_binding_among_input_values() {
        let input = "CREATE INFERENCER running FROM events USING RESOURCE model VERSION 1 FILE \
                     'running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'state_in' DENSE \
                     TENSOR<F32>[2] = ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(
            suggestions.contains(&"STATE".to_string()),
            "{suggestions:?}"
        );
        let field = format!("{input}state.");
        let suggestions = suggest_create_inferencer(&field, field.len());
        assert_eq!(suggestions, ["ref:schema_field"], "{suggestions:?}");
    }

    #[test]
    fn stateful_inferencer_completion_keeps_each_state_clause_in_its_place() {
        let head = "CREATE INFERENCER running FROM events USING RESOURCE model VERSION 1 FILE \
                    'running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
                    TENSOR<F32>[2] = input.features } STATE SCHEMA running_state ";
        for (written, offered, refused) in [
            ("", "INITIALIZE", "SAVE"),
            ("INITIALIZE { ", "ref:schema_field", "ZEROS"),
            ("INITIALIZE { total = ", "ZEROS", "SAVE"),
            ("INITIALIZE { total = ZEROS } ", "SAVE", "OUTPUT SCHEMA"),
            (
                "INITIALIZE { total = ZEROS } SAVE { ",
                "ref:schema_field",
                "OUTPUT SCHEMA",
            ),
            (
                "INITIALIZE { total = ZEROS } SAVE { total = 'state_out' ",
                "DENSE",
                "OUTPUT SCHEMA",
            ),
            (
                "INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } ",
                "OUTPUT SCHEMA",
                "STATE SCHEMA",
            ),
        ] {
            let input = format!("{head}{written}");
            let suggestions = suggest_create_inferencer(&input, input.len());
            assert!(
                suggestions.contains(&offered.to_string()),
                "{written:?} offers {offered}: {suggestions:?}"
            );
            assert!(
                !suggestions.contains(&refused.to_string()),
                "{written:?} does not offer {refused}: {suggestions:?}"
            );
        }
    }

    #[test]
    fn stateful_inferencer_requires_complete_nonempty_state_clauses() {
        for state in [
            "STATE SCHEMA running_state",
            "STATE SCHEMA INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE \
             TENSOR<F32>[2] }",
            "STATE SCHEMA running_state INITIALIZE {} SAVE { total = 'state_out' DENSE \
             TENSOR<F32>[2] }",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE {}",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS }",
            "STATE SCHEMA running_state SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }",
            "STATE SCHEMA running_state SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } \
             INITIALIZE { total = ZEROS }",
            "STATE SCHEMA running_state INITIALIZE { total } SAVE { total = 'state_out' DENSE \
             TENSOR<F32>[2] }",
            "STATE SCHEMA running_state INITIALIZE { total = } SAVE { total = 'state_out' DENSE \
             TENSOR<F32>[2] }",
            "STATE SCHEMA running_state INITIALIZE { input.total = ZEROS } SAVE { total = \
             'state_out' DENSE TENSOR<F32>[2] }",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' }",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = \
             greatest(score_a, score_b) }",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = \
             CAST::<F32>('state_out') }",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = state_out \
             DENSE TENSOR<F32>[2] }",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' \
             DENSE TENSOR<F64>[2] }",
            "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' \
             DENSE TENSOR<F32>[0] }",
        ] {
            let input = stateful_statement(STATE_INPUT, state);
            assert!(parse_create_inferencer(&input).is_err(), "{input}");
        }
    }

    #[test]
    fn a_state_field_is_the_whole_value_of_its_model_input() {
        let complete = "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = \
                        'state_out' DENSE TENSOR<F32>[2] }";
        for state_input in [
            "'state_in' DENSE TENSOR<F32>[2] = state.total * 2",
            "'state_in' DENSE TENSOR<F32>[2] = state.",
        ] {
            let input = stateful_statement(state_input, complete);
            assert!(parse_create_inferencer(&input).is_err(), "{input}");
        }
        let refusal = parse_create_inferencer(&stateful_statement(
            "'state_in' DENSE TENSOR<F32>[2] = state.total * 2",
            complete,
        ))
        .expect_err("arithmetic over a state field is refused");
        assert!(format!("{refusal:?}").contains("found *"), "{refusal:?}");
        // A state field inside a call or a cast is an ordinary expression input, never the
        // binding of a state field; registry validation refuses it before activation.
        for state_input in [
            "'state_in' DENSE TENSOR<F32>[2] = abs(state.total)",
            "'state_in' DENSE TENSOR<F32>[2] = CAST::<F32>(state.total)",
        ] {
            let parsed = parse_create_inferencer(&stateful_statement(state_input, complete))
                .expect("an expression input parses");
            assert_eq!(parsed.inputs[1].state_field(), None, "{state_input}");
            assert!(parsed.inputs[1].expression().is_some(), "{state_input}");
        }
    }

    /// Parentheses around a state field leave it the binding it is without them. A longer
    /// expression that begins with one is an ordinary input, and its canonical text keeps the
    /// parentheses that let it read back as one.
    #[test]
    fn a_model_input_reads_back_as_itself_whatever_parentheses_surround_a_state_field() {
        let complete = "STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = \
                        'state_out' DENSE TENSOR<F32>[2] }";
        let bound = "state.total";
        for (value, canonical_value) in [
            ("state.total", bound),
            ("(state.total)", bound),
            ("((state.total))", bound),
            ("(state.total * 2)", "(state.total * 2)"),
            ("(state.total) * 2 + 1", "(state.total * 2 + 1)"),
            ("(state.total) IN (1, 2)", "(state.total IN (1, 2))"),
            (
                "(state.total) BETWEEN 1 AND 2",
                "(state.total BETWEEN 1 AND 2)",
            ),
            ("abs(state.total)", "abs(state.total)"),
        ] {
            let text = stateful_statement(
                &format!("'state_in' DENSE TENSOR<F32>[2] = {value}"),
                complete,
            );
            let parsed = parse_create_inferencer(&text).expect("every one of these values parses");
            let canonical = nervix_models::Model::Inferencer(parsed.body.clone())
                .to_canonical_plexus()
                .expect("the current inferencer renders");
            assert_eq!(
                parse_create_inferencer(&canonical).expect("the canonical declaration reparses"),
                parsed,
                "{value}: {canonical}"
            );
            assert!(
                canonical.contains(&format!(
                    "'state_in' DENSE TENSOR<F32>[2] = {canonical_value}\n"
                )),
                "{value}: {canonical}"
            );
            assert_eq!(
                parsed.inputs[1].state_field().is_some(),
                canonical_value == bound,
                "{value}"
            );
        }
    }

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|t| t.token)
            .collect()
    }

    #[test]
    fn parses_create_inferencer() {
        let input = r#"
            CREATE INFERENCER score_model
            FROM features DETACHED FILTER WHERE input.present
            USING RESOURCE fraud_model VERSION 3
            FILE 'models/fraud.onnx' WORKING MEMORY RELEASED
            INPUTS { "features" DENSE TENSOR<F32>[BATCH, 2] = input.vector }
            OUTPUT SCHEMA { "score" DENSE TENSOR<F32>[BATCH, 1] }
            PARAMETRIZED BY tenant
            TO scored SET ready = true, score = score FLUSH EACH 100ms MAX BATCH SIZE 1MiB
            TO audited SET model_input = score
            FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        "#;

        let parsed = parse_create_inferencer_tokens(&to_tokens(input)).expect("parse should work");

        assert_eq!(parsed.name.as_str(), "score_model");
        assert_eq!(parsed.from.from[0].as_str(), "features");
        assert_eq!(
            parsed
                .output_routes
                .routes
                .first()
                .expect("output route should parse")
                .relay
                .as_str(),
            "scored"
        );
        assert_eq!(parsed.resource.as_str(), "fraud_model");
        assert_eq!(parsed.resource_version, RequestedResourceVersion::Number(3));
        assert_eq!(parsed.file, "models/fraud.onnx");
        assert_eq!(parsed.mode, AckMode::Detached);
        assert_eq!(
            parsed.output_routes.routes[0]
                .flush_policy
                .as_ref()
                .expect("output flush policy should parse"),
            &FlushPolicy::Each {
                interval: "100ms".to_string(),
                max_batch_size: "1MiB".to_string()
            }
        );
        assert_eq!(parsed.inputs[0].tensor, "features");
        assert_eq!(
            parsed.inputs[0].source,
            InferencerInputSource::Expression(
                crate::parse_expression("input.vector").expect("valid expression")
            )
        );
        assert_eq!(parsed.output_schema[0].tensor, "score");
        assert_eq!(parsed.output_routes.routes.len(), 2);
        assert_eq!(
            parsed.output_routes.routes[0]
                .construction
                .assignments
                .len(),
            2
        );
        assert_eq!(
            parsed.output_routes.routes[1]
                .construction
                .assignments
                .len(),
            1
        );
    }

    #[test]
    fn parses_inferencer_bound_to_the_latest_resource_version() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r VERSION LATEST FILE 'm.onnx' \
                     WORKING MEMORY RELEASED INPUTS { \"x\" DENSE TENSOR<F32>[1] = input.x } \
                     OUTPUT SCHEMA { \"y\" DENSE TENSOR<F32>[1] } UNPARAMETRIZED TO b SET y = y \
                     FLUSH IMMEDIATE;";

        let parsed = parse_create_inferencer(input).expect("parse should work");

        assert_eq!(parsed.resource_version, RequestedResourceVersion::Latest);
    }

    #[test]
    fn a_tensor_input_reads_a_field_named_like_a_keyword() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING \
                     MEMORY RELEASED INPUTS { \"x\" DENSE TENSOR<F32>[1] = output, \"z\" DENSE \
                     TENSOR<F32>[1] = `in` } OUTPUT SCHEMA { \"y\" DENSE TENSOR<F32>[1] } \
                     UNPARAMETRIZED TO b SET y = y FLUSH IMMEDIATE;";

        let parsed = parse_create_inferencer(input).expect("parse should work");

        let expressions = parsed
            .inputs
            .iter()
            .map(|mapping| mapping.source.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            expressions,
            crate::parse_expression_list("output, `in`")
                .expect("valid expressions")
                .into_iter()
                .map(InferencerInputSource::Expression)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn requires_a_resource_version() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r FILE 'm.onnx' WORKING MEMORY \
                     RELEASED INPUTS { \"x\" DENSE TENSOR<F32>[1] = input.x } OUTPUT SCHEMA { \
                     \"y\" DENSE TENSOR<F32>[1] } UNPARAMETRIZED TO b SET y = y FLUSH IMMEDIATE;";

        assert!(parse_create_inferencer(input).is_err());
    }

    #[test]
    fn suggests_only_version_after_the_resource() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(suggestions.contains(&"VERSION".to_string()));
        assert!(!suggestions.contains(&"FILE".to_string()));
    }

    #[test]
    fn suggests_latest_and_a_completed_version_after_version() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r VERSION ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(suggestions.contains(&"LATEST".to_string()));
        assert!(suggestions.contains(&"completed_resource_version".to_string()));
        assert!(!suggestions.contains(&"FILE".to_string()));
    }

    #[test]
    fn parses_scalar_fixed_dynamic_and_non_leading_batch_tensor_dimensions() {
        let input = r#"
            CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING MEMORY RELEASED
            INPUTS {
                "scalar" DENSE TENSOR<F32>[] = input.scalar,
                "image" DENSE TENSOR<F32>[3, 224, 224] = input.image,
                "sequence" DENSE TENSOR<F32>[DYNAMIC, 64] = input.sequence,
                "tokens" DENSE TENSOR<F32>[128, BATCH] = input.tokens
            }
            OUTPUT SCHEMA { "score" DENSE TENSOR<F32>[10, BATCH] }
            UNPARAMETRIZED
            TO b SET score = score FLUSH EACH 10ms MAX BATCH SIZE 16mb;
        "#;

        let parsed = parse_create_inferencer_tokens(&to_tokens(input)).expect("parse should work");

        assert!(parsed.inputs[0].schema.dimensions.is_empty());
        assert_eq!(
            parsed.inputs[1].schema.dimensions,
            vec![
                nervix_models::InferencerTensorDimension::Fixed(nonzero!(3u32)),
                nervix_models::InferencerTensorDimension::Fixed(nonzero!(224u32)),
                nervix_models::InferencerTensorDimension::Fixed(nonzero!(224u32)),
            ]
        );
        assert_eq!(
            parsed.inputs[2].schema.dimensions,
            vec![
                nervix_models::InferencerTensorDimension::Dynamic,
                nervix_models::InferencerTensorDimension::Fixed(nonzero!(64u32)),
            ]
        );
        assert_eq!(parsed.inputs[3].schema.batch_axis(), Some(1));
        assert_eq!(parsed.output_schema[0].schema.batch_axis(), Some(1));
    }

    #[test]
    fn rejects_zero_sized_tensor_dimension() {
        let input = r#"
            CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING MEMORY RELEASED
            INPUTS { "x" DENSE TENSOR<F32>[0] = input.x }
            OUTPUT SCHEMA { "y" DENSE TENSOR<F32>[1] }
            UNPARAMETRIZED TO b SET y = y FLUSH IMMEDIATE;
        "#;
        assert!(parse_create_inferencer_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn rejects_unsupported_tensor_representation_and_element_type() {
        let sparse = r#"
            CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING MEMORY RELEASED
            INPUTS { "x" SPARSE TENSOR<F32>[1] = input.x }
            OUTPUT SCHEMA { "y" DENSE TENSOR<F32>[1] }
            UNPARAMETRIZED TO b SET y = y FLUSH IMMEDIATE;
        "#;
        let f64 = r#"
            CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING MEMORY RELEASED
            INPUTS { "x" DENSE TENSOR<F64>[1] = input.x }
            OUTPUT SCHEMA { "y" DENSE TENSOR<F32>[1] }
            UNPARAMETRIZED TO b SET y = y FLUSH IMMEDIATE;
        "#;
        assert!(parse_create_inferencer_tokens(&to_tokens(sparse)).is_err());
        assert!(parse_create_inferencer_tokens(&to_tokens(f64)).is_err());
    }

    #[test]
    fn rejects_binding_without_complete_tensor_schema() {
        let input = r#"
            CREATE INFERENCER p FROM a TO b FLUSH IMMEDIATE UNPARAMETRIZED USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING MEMORY RELEASED
            INPUTS { "x" = a.x }
            OUTPUT SCHEMA { "y" DENSE TENSOR<F32>[1] };
        "#;
        assert!(parse_create_inferencer_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn rejects_inferencer_without_flush_policy() {
        let input = r#"
            CREATE INFERENCER p FROM a TO b UNPARAMETRIZED USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING MEMORY RELEASED
            INPUTS { "x" DENSE TENSOR<F32>[1] = a.x }
            OUTPUT SCHEMA { "y" DENSE TENSOR<F32>[1] };
        "#;
        assert!(parse_create_inferencer_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn suggests_inputs_after_filter_map_without_schema_leakage() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING \
                     MEMORY RELEASED ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(suggestions.contains(&"INPUTS".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_braced_tensor_mapping_without_branch_value_leakage() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING \
                     MEMORY RELEASED INPUTS ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(suggestions.contains(&"{".to_string()));
        assert!(!suggestions.contains(&"VALUES".to_string()));
        assert!(!suggestions.contains(&"PARAMETRIZED BY".to_string()));
    }

    #[test]
    fn suggests_dense_tensor_schema_without_output_keyword_leakage() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING \
                     MEMORY RELEASED INPUTS { \"x\" ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(suggestions.contains(&"DENSE".to_string()));
        assert!(!suggestions.contains(&"OUTPUT SCHEMA".to_string()));
        assert!(!suggestions.contains(&"PARAMETRIZED BY".to_string()));
    }

    #[test]
    fn suggests_composed_output_schema_without_flush_leakage() {
        let input = "CREATE INFERENCER p FROM a USING RESOURCE r VERSION 1 FILE 'm.onnx' WORKING \
                     MEMORY RELEASED INPUTS { \"x\" DENSE TENSOR<F32>[1] = input.x } ";
        let suggestions = suggest_create_inferencer(input, input.len());
        assert!(suggestions.contains(&"OUTPUT SCHEMA".to_string()));
        assert!(!suggestions.contains(&"OUTPUT_SCHEMA".to_string()));
        assert!(!suggestions.contains(&"FLUSH".to_string()));
    }
}
