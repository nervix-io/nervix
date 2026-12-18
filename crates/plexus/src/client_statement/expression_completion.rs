//! Semantic offers for the expression positions the composed client grammar expects.
//!
//! Layer: language.
//! - **Owns.** Resolving expression expectations through the statement's typed entity head.
//! - **Depends on.** Shared head grammar, expression labels and vocabulary declarations.
//! - **Must not know.** Registries, sessions, connector drivers or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        language,
        reason = "owns the semantic completion boundary declared above"
    )
)]

use nervix_models::{IngestorMetadataType, NODE_SCOPE, NodeSelectorField};
use strum::IntoEnumIterator as _;

use super::{
    BuiltinFunctionScope, CompletionExpectation, IngestorEntityKind, IngestorReferenceKind,
    Keyword, ModelKind, SemanticReference, Token, Word, emitter_connector_kind,
    ingestor_source_kind, junction_input_relay, junction_output_relay,
};

/// One immutable statement prefix, with the ingestor head its composed grammar recognizes.
pub(super) struct ExpressionCompletion<'a> {
    tokens: &'a [Token],
    ingestor: Option<IngestorEntityKind>,
    processor_key: Option<(nervix_models::SchemaName, SemanticReference)>,
}

impl<'a> ExpressionCompletion<'a> {
    pub(super) fn new(tokens: &'a [Token]) -> Self {
        Self {
            tokens,
            ingestor: ingestor_source_kind(tokens),
            processor_key: crate::deduplicator::key_completion(tokens),
        }
    }

    /// Whether the expression being written selects cluster nodes: a `SHOW NODES` filter or a
    /// node rule's selector, which read the `node` scope and the node selector builtins only.
    fn selects_nodes(&self) -> bool {
        crate::show_nodes::has_head(self.tokens) || crate::placement::selects_nodes(self.tokens)
    }

    pub(super) fn ingestor_reference(&self) -> Option<IngestorReferenceKind> {
        self.ingestor.map(|kind| kind.capabilities().reference)
    }

    /// `None` means the label belongs to another grammar concept. A recognized expression
    /// position may have no candidate, such as metadata on an entity that declares none.
    pub(super) fn expectations(&self, label: &str) -> Option<Vec<CompletionExpectation>> {
        let expectations = match label {
            "ref:expression_function" => self.functions(),
            "ref:expression_invocation" | "invocations" => self.invocations(),
            "ref:expression_field" => self.fields(),
            "ref:expression_target" | "set_assignments" => self.targets(),
            "ref:inherit_field" | "inherit_targets" if self.processor_key.is_some() => self
                .processor_key
                .as_ref()
                .into_iter()
                .map(|(_, input)| CompletionExpectation::Semantic(input.clone()))
                .collect(),
            "ref:expression_udf" => {
                if self.selects_nodes() {
                    Vec::new()
                } else {
                    vec![CompletionExpectation::Semantic(SemanticReference::Model(
                        ModelKind::Udf,
                    ))]
                }
            }
            "ref:ingestor_timestamp_metadata" => {
                self.metadata_fields(Some(IngestorMetadataType::Datetime))
            }
            _ if label.ends_with("_expression") => self.functions(),
            _ => return None,
        };
        Some(expectations)
    }

    fn functions(&self) -> Vec<CompletionExpectation> {
        if self.selects_nodes() {
            return vec![
                CompletionExpectation::Literal(format!("{NODE_SCOPE}.")),
                CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                    BuiltinFunctionScope::NodeSelector,
                )),
            ];
        }
        vec![CompletionExpectation::Semantic(
            SemanticReference::BuiltinFunction(self.function_scope()),
        )]
    }

    /// Which builtins the statement lets a function position call: the header reads of its ingestor
    /// entity, the aggregates of the window whose route value is being written, or the ordinary
    /// functions alone.
    fn function_scope(&self) -> BuiltinFunctionScope {
        if let Some(kind) = self.ingestor {
            return BuiltinFunctionScope::IngestorEntity(kind);
        }
        if let Some(value) = crate::window_processor::route_value(self.tokens) {
            return BuiltinFunctionScope::WindowRoute(value);
        }
        BuiltinFunctionScope::Ordinary
    }

    fn invocations(&self) -> Vec<CompletionExpectation> {
        let Some(kind) = emitter_connector_kind(self.tokens) else {
            return self.functions();
        };
        vec![CompletionExpectation::Semantic(
            SemanticReference::BuiltinFunction(BuiltinFunctionScope::EmitterInvocation(kind)),
        )]
    }

    fn fields(&self) -> Vec<CompletionExpectation> {
        if self.selects_nodes() {
            return self.node_fields();
        }
        let scope = self.tokens.last_chunk::<2>();
        if let Some((schema, input)) = &self.processor_key {
            return match scope {
                Some(
                    [
                        Token::Word(Word::KnownWord {
                            iden: Keyword::Input,
                            ..
                        }),
                        Token::Dot,
                    ],
                ) => {
                    vec![CompletionExpectation::Semantic(input.clone())]
                }
                Some(
                    [
                        Token::Word(Word::KnownWord {
                            iden: Keyword::Output,
                            ..
                        }),
                        Token::Dot,
                    ],
                ) => {
                    vec![CompletionExpectation::Semantic(
                        SemanticReference::SchemaField(schema.clone()),
                    )]
                }
                _ => Vec::new(),
            };
        }
        match scope {
            Some(
                [
                    Token::Word(Word::KnownWord {
                        iden: Keyword::Metadata,
                        ..
                    }),
                    Token::Dot,
                ],
            ) => self.metadata_fields(None),
            Some(
                [
                    Token::Word(Word::KnownWord {
                        iden: Keyword::Payload,
                        ..
                    }),
                    Token::Dot,
                ],
            ) => self.payload_fields(),
            Some(
                [
                    Token::Word(Word::KnownWord {
                        iden: Keyword::Input,
                        ..
                    }),
                    Token::Dot,
                ],
            ) => {
                let Some(relay) = junction_input_relay(self.tokens) else {
                    return Vec::new();
                };
                vec![CompletionExpectation::Semantic(
                    SemanticReference::RelayField(relay),
                )]
            }
            _ => Vec::new(),
        }
    }

    fn node_fields(&self) -> Vec<CompletionExpectation> {
        let prefix = match self.tokens {
            [
                ..,
                Token::Word(Word::KnownWord {
                    iden: Keyword::Node,
                    ..
                }),
                Token::Dot,
            ] => String::new(),
            [
                ..,
                Token::Word(Word::KnownWord {
                    iden: Keyword::Node,
                    ..
                }),
                Token::Dot,
                Token::Word(Word::KnownWord { raw, .. } | Word::UnknownWord(raw)),
                Token::Dot,
            ] => {
                format!("{}.", raw.to_ascii_lowercase())
            }
            _ => return Vec::new(),
        };
        NodeSelectorField::iter()
            .filter_map(|field| field.name().strip_prefix(&prefix))
            .map(|suffix| CompletionExpectation::Literal(suffix.to_string()))
            .collect()
    }

    fn targets(&self) -> Vec<CompletionExpectation> {
        if let Some((schema, _)) = &self.processor_key {
            return vec![CompletionExpectation::Semantic(
                SemanticReference::SchemaField(schema.clone()),
            )];
        }
        if junction_input_relay(self.tokens).is_none() {
            return Vec::new();
        }
        let Some(relay) = junction_output_relay(self.tokens) else {
            return Vec::new();
        };
        vec![CompletionExpectation::Semantic(
            SemanticReference::RelayField(relay),
        )]
    }

    fn payload_fields(&self) -> Vec<CompletionExpectation> {
        let Some(kind) = self.ingestor else {
            return Vec::new();
        };
        kind.capabilities()
            .payload
            .fields()
            .iter()
            .map(|field| CompletionExpectation::Literal(field.name().to_string()))
            .collect()
    }

    fn metadata_fields(
        &self,
        expected_type: Option<IngestorMetadataType>,
    ) -> Vec<CompletionExpectation> {
        let Some(kind) = self.ingestor else {
            return Vec::new();
        };
        let mut expectations = Vec::new();
        for field in kind.capabilities().metadata.fields() {
            if let Some(expected_type) = expected_type
                && field.ty() != expected_type
            {
                continue;
            }
            expectations.push(CompletionExpectation::Literal(field.name().to_string()));
        }
        expectations
    }
}
