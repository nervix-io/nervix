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

use nervix_models::{
    FieldName, FieldScope, IngestorEntityCapabilities, IngestorMetadataType, NODE_SCOPE,
    NodeSelectorField, ProcessorStateSection, StateChangeOperation, StateInspectedProcessor,
    StateTable, StateTableKeyScope, StateTableTarget,
};
use strum::IntoEnumIterator as _;

use super::{
    BuiltinFunctionScope, CompletionExpectation, IngestorEntityKind, IngestorReferenceKind,
    Keyword, ModelKind, SemanticReference, Token, Word, emitter_connector_kind,
    ingestor_source_kind, junction_input_relay, junction_output_relay,
};

/// The state table statement being written: a read, or a change of the table's rows.
struct StateTableStatement {
    target: StateTableTarget,
    /// The table, once its name is written.
    table: Option<FieldName>,
    /// What the statement does to the table's rows; nothing for a read.
    change: Option<StateChangeOperation>,
    /// Whether the cursor is inside the `SET` list of an update.
    assigning: bool,
}

impl StateTableStatement {
    /// The state table statement `tokens` begin, or nothing when they begin another one.
    fn begun_by(tokens: &[Token]) -> Option<Self> {
        let read = crate::show_stream_state::state_table_head(tokens)
            .or_else(|| crate::show_processor_state::state_table_head(tokens));
        if let Some((target, table)) = read {
            return Some(Self {
                target,
                table,
                change: None,
                assigning: false,
            });
        }
        let change = crate::change_state::written_change(tokens)?;
        Some(Self {
            target: change.target,
            table: change.table,
            change: Some(change.operation),
            assigning: change.assigning,
        })
    }

    /// The tables the statement can name: each one its graph node offers, and for a change only
    /// those that accept it.
    fn tables(&self) -> impl Iterator<Item = StateTable> {
        let change = self.change;
        self.target
            .model_kind()
            .state_tables()
            .filter(move |table| change.is_none_or(|operation| table.accepts(operation)))
    }

    /// The fields a `SET` list can write into a row of the named table, or nothing for a table no
    /// update accepts.
    fn assigned_fields(&self) -> Option<SemanticReference> {
        let named = self.table.as_ref()?;
        if let StateTableTarget::Processor(StateInspectedProcessor::WasmProcessor(_)) = &self.target
        {
            if named
                .as_str()
                .eq_ignore_ascii_case(ProcessorStateSection::Header.name())
            {
                return None;
            }
            return Some(SemanticReference::StateTableColumn {
                target: self.target.clone(),
                table: named.clone(),
            });
        }
        let table = self.tables().find(|table| table.name() == named.as_str())?;
        match (&self.target, table) {
            (StateTableTarget::MaterializedRelay(relay), StateTable::Record) => {
                Some(SemanticReference::RelayField(relay.clone()))
            }
            (
                StateTableTarget::Processor(StateInspectedProcessor::Inferencer(_)),
                StateTable::Section(ProcessorStateSection::State),
            ) => Some(SemanticReference::StateTableColumn {
                target: self.target.clone(),
                table: named.clone(),
            }),
            (StateTableTarget::MaterializedRelay(_), StateTable::Section(_))
            | (StateTableTarget::Processor(_), _) => None,
        }
    }
}

/// One immutable statement prefix, with the ingestor head its composed grammar recognizes.
pub(super) struct ExpressionCompletion<'a> {
    tokens: &'a [Token],
    ingestor: Option<IngestorEntityKind>,
    /// The key construction the cursor is inside, of a deduplicator, a reorderer or a correlator side.
    processor_key: Option<crate::parser_support::ProcessorKeyCompletion>,
    state_table: Option<StateTableStatement>,
}

impl<'a> ExpressionCompletion<'a> {
    pub(super) fn new(tokens: &'a [Token]) -> Self {
        Self {
            tokens,
            ingestor: ingestor_source_kind(tokens),
            processor_key: Self::processor_key(tokens),
            state_table: StateTableStatement::begun_by(tokens),
        }
    }

    /// The key construction the cursor is inside: a deduplicator's, a reorderer's or a
    /// correlator side's, whichever statement the tokens write.
    fn processor_key(tokens: &[Token]) -> Option<crate::parser_support::ProcessorKeyCompletion> {
        if let Some(key) = crate::deduplicator::key_completion(tokens) {
            return Some(key);
        }
        if let Some(key) = crate::reorderer::key_completion(tokens) {
            return Some(key);
        }
        crate::correlator::key_completion::key_completion(tokens)
    }

    /// Whether the expression being written selects cluster nodes: a `SHOW NODES` filter or a
    /// node rule's selector, which read the `node` scope and the node selector builtins only.
    fn selects_nodes(&self) -> bool {
        crate::show_nodes::has_head(self.tokens) || crate::placement::selects_nodes(self.tokens)
    }

    pub(super) fn ingestor_reference(&self) -> Option<IngestorReferenceKind> {
        self.ingestor
            .map(|kind| IngestorEntityCapabilities::of(kind).reference)
    }

    /// `None` means the label belongs to another grammar concept. A recognized expression
    /// position may have no candidate, such as metadata on an entity that declares none.
    pub(super) fn expectations(&self, label: &str) -> Option<Vec<CompletionExpectation>> {
        let expectations = match label {
            "ref:state_table" => self.state_tables(),
            "ref:expression_function" => self.functions(),
            "ref:expression_invocation" | "invocations" => self.invocations(),
            "ref:expression_field" => self.fields(),
            "ref:expression_target" | "set_assignments" => self.targets(),
            "ref:inherit_field" | "inherit_targets" if self.processor_key.is_some() => self
                .processor_key
                .as_ref()
                .into_iter()
                .map(|key| CompletionExpectation::Semantic(key.input.clone()))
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

    /// The key the rows of the filtered table carry after their `state` columns, and where its
    /// fields come from: a reorderer's `pending` rows carry their ordering key, and a correlator's
    /// `left` and `right` records the key they wait under.
    fn keyed_table(&self) -> Option<(StateTableKeyScope, SemanticReference)> {
        let Some(StateTableStatement {
            target: StateTableTarget::Processor(processor),
            table: Some(table),
            ..
        }) = &self.state_table
        else {
            return None;
        };
        let scope = ProcessorStateSection::from_table_name(processor.model_kind(), table.as_str())?
            .key_scope()?;
        let fields = match processor {
            StateInspectedProcessor::Reorderer(reorderer) => {
                SemanticReference::StateTableOrderingKeyField(reorderer.clone())
            }
            StateInspectedProcessor::Correlator(correlator) => {
                SemanticReference::StateTableCorrelationKeyField(correlator.clone())
            }
            StateInspectedProcessor::Inferencer(_)
            | StateInspectedProcessor::Deduplicator(_)
            | StateInspectedProcessor::WindowProcessor(_)
            | StateInspectedProcessor::WasmProcessor(_) => return None,
        };
        Some((scope, fields))
    }

    fn state_tables(&self) -> Vec<CompletionExpectation> {
        let Some(statement) = &self.state_table else {
            return Vec::new();
        };
        let mut expectations: Vec<CompletionExpectation> = statement
            .tables()
            .map(|table| CompletionExpectation::Literal(table.name().to_string()))
            .collect();
        if let StateTableTarget::Processor(StateInspectedProcessor::WasmProcessor(name)) =
            &statement.target
        {
            expectations.push(CompletionExpectation::Semantic(
                SemanticReference::WasmStateTable {
                    processor: name.clone(),
                    operation: statement.change,
                },
            ));
        }
        expectations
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
        if let Some(statement) = &self.state_table {
            let mut scopes = Vec::new();
            // A `SET` list writes into a row, so it reads the row and its branch. Which partition
            // runs the branch only a condition asks.
            if !statement.assigning {
                scopes.push(CompletionExpectation::Literal("partition".to_string()));
            }
            scopes.push(CompletionExpectation::Literal("branch.".to_string()));
            scopes.push(CompletionExpectation::Literal("state.".to_string()));
            if let Some((key, _)) = self.keyed_table() {
                scopes.push(CompletionExpectation::Literal(format!("{}.", key.name())));
            }
            let functions = if statement.assigning {
                BuiltinFunctionScope::StateRowValue
            } else {
                BuiltinFunctionScope::Ordinary
            };
            scopes.push(CompletionExpectation::Semantic(
                SemanticReference::BuiltinFunction(functions),
            ));
            return scopes;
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
        if let Some(StateTableStatement { target, table, .. }) = &self.state_table {
            return match scope {
                Some(
                    [
                        Token::Word(Word::KnownWord {
                            iden: Keyword::Branch,
                            ..
                        }),
                        Token::Dot,
                    ],
                ) => vec![CompletionExpectation::Semantic(
                    SemanticReference::StateTableBranchField(target.clone()),
                )],
                Some(
                    [
                        Token::Word(Word::KnownWord {
                            iden: Keyword::State,
                            ..
                        }),
                        Token::Dot,
                    ],
                ) => match table {
                    Some(table) => vec![CompletionExpectation::Semantic(
                        SemanticReference::StateTableColumn {
                            target: target.clone(),
                            table: table.clone(),
                        },
                    )],
                    None => Vec::new(),
                },
                Some(
                    [
                        Token::Word(Word::KnownWord { raw, .. } | Word::UnknownWord(raw)),
                        Token::Dot,
                    ],
                ) if matches!(
                    crate::semantic_program::named_scope(raw),
                    Some(FieldScope::OrderingKey | FieldScope::CorrelationKey)
                ) =>
                {
                    match self.keyed_table() {
                        Some((key, fields))
                            if crate::semantic_program::named_scope(raw)
                                == Some(key.field_scope()) =>
                        {
                            vec![CompletionExpectation::Semantic(fields)]
                        }
                        Some(_) | None => Vec::new(),
                    }
                }
                _ => Vec::new(),
            };
        }
        if let Some(key) = &self.processor_key {
            return match scope {
                Some([Token::Word(Word::KnownWord { iden, .. }), Token::Dot])
                    if *iden == key.scope =>
                {
                    vec![CompletionExpectation::Semantic(key.input.clone())]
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
                        SemanticReference::SchemaField(key.schema.clone()),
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
        if let Some(statement) = &self.state_table {
            return statement
                .assigned_fields()
                .into_iter()
                .map(CompletionExpectation::Semantic)
                .collect();
        }
        if let Some(key) = &self.processor_key {
            return vec![CompletionExpectation::Semantic(
                SemanticReference::SchemaField(key.schema.clone()),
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
        IngestorEntityCapabilities::of(kind)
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
        for field in IngestorEntityCapabilities::of(kind).metadata.fields() {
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
