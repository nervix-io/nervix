//! The composed client grammar, source diagnostics and completion context.
//!
//! Layer: language.
//! - **Owns.** Session-local statement Models and their composition with server statements.
//! - **Depends on.** Shared lexer tokens, vocabulary and the top-level server grammar.
//! - **Must not know.** Registry state, session transport or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns composed client statement parsing")
)]

mod expression_completion;
mod reference_completion;

use std::ops::Range;

use chumsky::{
    cache::{Cache, Cached},
    prelude::*,
};
use meticulous::OptionExt as _;
use nervix_models::{
    Backup, BuiltinFunctionScope, CanonicalPlexusError, CreateSubscription, DeleteSubscription,
    DescribeBackup, DomainName, EmitterEntityKind, IngestorEntityKind, IngestorReferenceKind,
    ModelKind, RelayName, Restore, SchemaName, SemanticReference, StateRowChange, Statement,
    UploadResource, WireSchemaName,
};

use crate::{
    lexer::{Identifier as Keyword, Token, Word},
    parser_support::{
        ExpectedSuggestion, LexedInput, ParseError, ParseFromSourceError, completion_context,
        completion_tokens, domain_ref, expected_suggestions_from_errors, filter_by_prefix,
        if_not_exists_clause, into_parse_error, junction_name, kw, kw_phrase3, lex_input,
        relay_ref, schema_name, tok, wire_schema_name,
    },
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientStatement {
    UseDomain(DomainName),
    ListDomains,
    /// Attaches the session to the clock of its active domain.
    AttachDomainClock,
    /// Detaches the session from the clock of its active domain.
    DetachDomainClock,
    BeginTransaction,
    CommitTransaction,
    RevertTransaction,
    UploadResource(UploadResource),
    /// Describes a local archive file without asking a server.
    DescribeBackup(DescribeBackup),
    CreateSubscription(CreateSubscription),
    DeleteSubscription(DeleteSubscription),
    Server(Statement),
}

impl ClientStatement {
    /// Renders this statement as canonical Plexus.
    ///
    /// Server statements delegate to [`Statement::to_canonical_plexus`]; the session-local forms are
    /// rendered here because they belong to the client protocol rather than to a stored model.
    pub fn to_canonical_plexus(&self) -> error_stack::Result<String, CanonicalPlexusError> {
        match self {
            Self::UseDomain(domain) => Ok(format!("USE {};", domain.as_str())),
            Self::ListDomains => Ok("LIST DOMAINS;".to_string()),
            Self::AttachDomainClock => Ok("ATTACH DOMAIN CLOCK;".to_string()),
            Self::DetachDomainClock => Ok("DETACH DOMAIN CLOCK;".to_string()),
            Self::BeginTransaction => Ok("BEGIN;".to_string()),
            Self::CommitTransaction => Ok("COMMIT;".to_string()),
            Self::RevertTransaction => Ok("REVERT;".to_string()),
            Self::UploadResource(upload) => {
                Statement::UploadResource(upload.clone()).to_canonical_plexus()
            }
            Self::DescribeBackup(describe) => Ok(describe.to_canonical_plexus()),
            Self::CreateSubscription(subscription) => {
                Ok(crate::subscribe::create_subscription_query(
                    subscription.name.as_str(),
                    subscription.relay.as_str(),
                    subscription.delivery_behavior,
                    subscription.batch_sample_rate.as_deref(),
                    subscription.where_clause.as_ref(),
                ))
            }
            Self::DeleteSubscription(subscription) => Ok(
                crate::subscribe::delete_subscription_query(subscription.name.as_str()),
            ),
            Self::Server(statement) => statement.to_canonical_plexus(),
        }
    }

    /// Whether the client serves this statement itself, alone, rather than as one statement of a
    /// command batch.
    ///
    /// A `BACKUP` is also executed by the server, but its client writes the archive the server
    /// assembles to a local file, so it too is sent on its own. A `RESTORE` is executed by the
    /// server from an archive its client reads and streams, so it is sent on its own as well.
    pub fn requires_local_handling(&self) -> bool {
        match self {
            Self::UseDomain(_)
            | Self::ListDomains
            | Self::AttachDomainClock
            | Self::DetachDomainClock
            | Self::UploadResource(_)
            | Self::DescribeBackup(_)
            | Self::Server(Statement::Backup(_) | Statement::Restore(_)) => true,
            Self::BeginTransaction
            | Self::CommitTransaction
            | Self::RevertTransaction
            | Self::CreateSubscription(_)
            | Self::DeleteSubscription(_)
            | Self::Server(_) => false,
        }
    }

    /// Whether this statement saves, streams or reads a backup archive on its client's machine: a
    /// `BACKUP` saves the archive the server assembles, a `RESTORE` streams one to the server, and
    /// a `DESCRIBE BACKUP` reads one without asking a server.
    pub fn handles_backup_archive(&self) -> bool {
        match self {
            Self::DescribeBackup(_)
            | Self::Server(Statement::Backup(_) | Statement::Restore(_)) => true,
            Self::UseDomain(_)
            | Self::ListDomains
            | Self::AttachDomainClock
            | Self::DetachDomainClock
            | Self::BeginTransaction
            | Self::CommitTransaction
            | Self::RevertTransaction
            | Self::UploadResource(_)
            | Self::CreateSubscription(_)
            | Self::DeleteSubscription(_)
            | Self::Server(_) => false,
        }
    }

    /// Whether this statement reads a transaction's impact report instead of changing anything.
    ///
    /// An inspection is answered before transaction queueing: it never becomes transaction
    /// content, never takes a queue position, and never shares a request with statements that
    /// change the transaction it reads.
    pub fn inspects_transaction(&self) -> bool {
        matches!(self, Self::Server(Statement::DescribeTransaction(_)))
    }

    /// Transaction catalog and candidate metadata reads run beside an attached transaction
    /// without taking a queue position or changing its binding.
    pub fn reads_transaction_state(&self) -> bool {
        self.inspects_transaction()
            || matches!(
                self,
                Self::Server(
                    Statement::ShowTransactions(_)
                        | Statement::ShowLabels(_)
                        | Statement::ShowUsers(_)
                        | Statement::ShowCurrentUser(_)
                        | Statement::DescribeUser(_)
                        | Statement::ShowCreateUser(_)
                )
            )
    }

    /// Whether this statement writes values into the rows of a state table.
    ///
    /// The server keeps no outcome of it, and a second run computes its values from the ones the
    /// first one wrote. A client that sent it and lost the answer therefore never sends it again
    /// by itself.
    pub fn updates_state_rows(&self) -> bool {
        match self {
            Self::Server(Statement::ChangeState(change)) => match change.change {
                StateRowChange::Update(_) => true,
                StateRowChange::Delete => false,
            },
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedClientStatement {
    /// Byte range of the statement in the original input, from its first token through the byte
    /// after its terminating semicolon.
    ///
    /// Ending past the semicolon means the gaps between consecutive statements hold only
    /// whitespace and comments, which is what lets a caller recover comments by scanning them.
    pub span: Range<usize>,
    pub statement: ClientStatement,
}

impl ParsedClientStatement {
    /// The original source text of this statement.
    ///
    /// `input` must be the same string the statement was parsed from.
    pub fn source<'a>(&self, input: &'a str) -> &'a str {
        &input[self.span.clone()]
    }
}

pub fn use_domain_parser<'src>()
-> impl Parser<'src, &'src [Token], DomainName, extra::Err<ParseError<'src>>> + Clone {
    kw(Keyword::Use)
        .ignore_then(domain_ref())
        .then_ignore(tok(Token::Semicolon).or_not())
}

pub fn list_domains_parser<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    kw(Keyword::List)
        .ignore_then(kw(Keyword::Domains))
        .then_ignore(tok(Token::Semicolon).or_not())
        .to(())
}

/// `ATTACH DOMAIN CLOCK`, one composed phrase that completion offers as one item.
pub fn attach_domain_clock_parser<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Keyword::Attach, Keyword::Domain, Keyword::Clock)
        .then_ignore(tok(Token::Semicolon).or_not())
}

/// `DETACH DOMAIN CLOCK`, one composed phrase that completion offers as one item.
pub fn detach_domain_clock_parser<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Keyword::Detach, Keyword::Domain, Keyword::Clock)
        .then_ignore(tok(Token::Semicolon).or_not())
}

pub fn begin_transaction_parser<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    kw(Keyword::Begin)
        .then_ignore(tok(Token::Semicolon).or_not())
        .to(())
}

pub fn commit_transaction_parser<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    kw(Keyword::Commit)
        .then_ignore(tok(Token::Semicolon).or_not())
        .to(())
}

pub fn revert_transaction_parser<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    kw(Keyword::Revert)
        .then_ignore(tok(Token::Semicolon).or_not())
        .to(())
}

pub fn client_command_parser<'src>()
-> impl Parser<'src, &'src [Token], ClientStatement, extra::Err<ParseError<'src>>> + Clone {
    choice((
        use_domain_parser().map(ClientStatement::UseDomain),
        list_domains_parser().to(ClientStatement::ListDomains),
        attach_domain_clock_parser().to(ClientStatement::AttachDomainClock),
        detach_domain_clock_parser().to(ClientStatement::DetachDomainClock),
        begin_transaction_parser().to(ClientStatement::BeginTransaction),
        commit_transaction_parser().to(ClientStatement::CommitTransaction),
        revert_transaction_parser().to(ClientStatement::RevertTransaction),
        crate::upload_resource::upload_resource_parser().map(ClientStatement::UploadResource),
        crate::backup::backup_parser()
            .map(|backup| ClientStatement::Server(Statement::Backup(backup))),
        crate::backup::restore_parser()
            .map(|restore| ClientStatement::Server(Statement::Restore(restore))),
        crate::backup::describe_backup_parser().map(ClientStatement::DescribeBackup),
        crate::subscribe::create_subscription_parser().map(ClientStatement::CreateSubscription),
        crate::subscribe::delete_subscription_parser().map(ClientStatement::DeleteSubscription),
    ))
}

/// The one grammar the public client uses for both local commands and server statements.
pub fn client_statement_parser<'src>()
-> impl Parser<'src, &'src [Token], ClientStatement, extra::Err<ParseError<'src>>> + Clone {
    choice((
        client_command_parser(),
        crate::statement::statement_parser().map(ClientStatement::Server),
    ))
}

/// A grammar expectation that a semantic candidate owner can resolve without reading labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompletionExpectation {
    Literal(String),
    Semantic(SemanticReference),
}

impl CompletionExpectation {
    /// The expectation a grammar label states. `source` is what the body of the ingestor statement
    /// being written reads through, which narrows its client or endpoint to the pair its head
    /// names.
    fn from_label(
        label: String,
        schema: Option<&SchemaFieldContext>,
        source: Option<IngestorReferenceKind>,
    ) -> Option<Self> {
        if let Some(kind) = ModelKind::from_completion_label(&label) {
            if let Some(source) = source
                && source.model_kind() == kind
            {
                return Some(Self::Semantic(SemanticReference::IngestorReference(source)));
            }
            return Some(Self::Semantic(SemanticReference::Model(kind)));
        }
        let expectation = match label.as_str() {
            "ref:resource" => Self::Semantic(SemanticReference::Resource),
            "resource_version" => Self::Semantic(SemanticReference::ResourceVersion),
            "completed_resource_version" => {
                Self::Semantic(SemanticReference::CompletedResourceVersion)
            }
            "ref:session_subscription" => Self::Semantic(SemanticReference::SessionSubscription),
            "ref:runtime_node" => Self::Semantic(SemanticReference::RuntimeNode),
            "ref:domain" => Self::Semantic(SemanticReference::Domain),
            "ref:user" => Self::Semantic(SemanticReference::User),
            "ref:schema_field" => {
                return match schema {
                    Some(SchemaFieldContext::Schema(name)) => {
                        Some(Self::Semantic(SemanticReference::SchemaField(name.clone())))
                    }
                    Some(SchemaFieldContext::Wire(kind, name)) => Some(Self::Semantic(
                        SemanticReference::WireSchemaField(*kind, name.clone()),
                    )),
                    None => None,
                };
            }
            _ if label
                .chars()
                .next()
                .is_some_and(|first| !first.is_ascii_lowercase()) =>
            {
                Self::Literal(label)
            }
            _ => return None,
        };
        Some(expectation)
    }
}

/// The completion expectations at `cursor` in `input`, with a grammar built for this call; see
/// [`ClientStatementGrammar::suggest_expectations`].
pub fn suggest_client_expectations(input: &str, cursor: usize) -> Vec<CompletionExpectation> {
    ClientStatementGrammar::new().suggest_expectations(input, cursor)
}

fn junction_input_relay(tokens: &[Token]) -> Option<RelayName> {
    kw(Keyword::Create)
        .ignore_then(if_not_exists_clause())
        .then_ignore(kw(Keyword::Junction))
        .then_ignore(junction_name())
        .then_ignore(kw(Keyword::From))
        .ignore_then(relay_ref())
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()
}

fn junction_output_relay(tokens: &[Token]) -> Option<RelayName> {
    let to_index = tokens.iter().rposition(|token| {
        matches!(
            token,
            Token::Word(Word::KnownWord {
                iden: Keyword::To,
                ..
            })
        )
    })?;
    let relay_index = to_index.checked_add(1)?;
    let relay = tokens.get(relay_index)?;
    relay_ref()
        .then_ignore(end())
        .parse(std::slice::from_ref(relay))
        .into_output()
}

/// The connector and entity the head of the ingestor statement being written names, which every
/// later clause of the statement reads.
fn ingestor_source_kind(tokens: &[Token]) -> Option<IngestorEntityKind> {
    let create = kw(Keyword::Create)
        .ignore_then(if_not_exists_clause())
        .ignore_then(crate::ingestor::head_kind());
    let alter = kw(Keyword::Alter).ignore_then(crate::ingestor::head_kind());
    choice((create, alter))
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()
}

fn emitter_connector_kind(tokens: &[Token]) -> Option<EmitterEntityKind> {
    let create = kw(Keyword::Create)
        .ignore_then(if_not_exists_clause())
        .ignore_then(crate::emitter::head_kind());
    let alter = kw(Keyword::Alter).ignore_then(crate::emitter::head_kind());
    choice((create, alter))
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()
}

enum SchemaFieldContext {
    Schema(SchemaName),
    Wire(ModelKind, WireSchemaName),
}

/// The schema whose fields a `ref:schema_field` position names: the schema an `ALTER` alters, or the
/// state schema a `CREATE INFERENCER` names before its `INITIALIZE` and `SAVE` entries.
fn schema_field_context(tokens: &[Token]) -> Option<SchemaFieldContext> {
    alter_schema_context(tokens).or_else(|| inferencer_state_schema(tokens))
}

/// The schema `STATE SCHEMA` names in the inferencer statement being written, once it is written.
fn inferencer_state_schema(tokens: &[Token]) -> Option<SchemaFieldContext> {
    kw(Keyword::Create)
        .ignore_then(if_not_exists_clause())
        .ignore_then(kw(Keyword::Inferencer))
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()?;
    let name = tokens.windows(3).find_map(|window| match window {
        [
            Token::Word(Word::KnownWord {
                iden: Keyword::State,
                ..
            }),
            Token::Word(Word::KnownWord {
                iden: Keyword::Schema,
                ..
            }),
            name,
        ] => Some(name),
        _ => None,
    })?;
    schema_name()
        .then_ignore(end())
        .parse(std::slice::from_ref(name))
        .into_output()
        .map(SchemaFieldContext::Schema)
}

fn alter_schema_context(tokens: &[Token]) -> Option<SchemaFieldContext> {
    let internal = kw(Keyword::Schema)
        .ignore_then(schema_name())
        .map(SchemaFieldContext::Schema);
    let wire_kind = choice((
        kw(Keyword::Json).to(ModelKind::WireJsonSchema),
        kw(Keyword::Cbor).to(ModelKind::WireCborSchema),
        kw(Keyword::Avro).to(ModelKind::WireAvroSchema),
    ));
    let wire = kw(Keyword::Wire)
        .ignore_then(wire_kind)
        .then_ignore(kw(Keyword::Schema))
        .then(wire_schema_name())
        .map(|(kind, name)| SchemaFieldContext::Wire(kind, name));
    kw(Keyword::Alter)
        .ignore_then(choice((internal, wire)))
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()
}

pub fn parse_use_domain(input: &str) -> error_stack::Result<DomainName, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    let out = use_domain_parser()
        .then_ignore(end())
        .parse(tokens.as_slice());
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

pub fn parse_upload_resource_query(
    input: &str,
) -> error_stack::Result<UploadResource, ParseFromSourceError> {
    crate::upload_resource::parse_upload_resource(input)
}

/// The client statement grammar, built once and reused for every statement parsed and every
/// completion read with it.
///
/// Building the grammar constructs the parser of every statement Plexus defines, which costs far
/// more than parsing a short statement with it. A caller that parses or completes repeatedly holds
/// one grammar and reads with it; [`parse_client_statement`], [`parse_client_statement_sources`],
/// [`suggest_client_expectations`], [`suggest_client_statement`] and [`local_path_fragment`] build a
/// grammar for each call instead.
///
/// A grammar is not `Send`: its parsers share their parts through non-atomic reference counts, so
/// a caller that parses on several threads holds one grammar on each of them.
pub struct ClientStatementGrammar {
    parser: Cache<ClientStatementParser>,
}

impl ClientStatementGrammar {
    pub fn new() -> Self {
        Self {
            parser: Cache::new(ClientStatementParser),
        }
    }

    /// Parses `input` as exactly one statement.
    pub fn parse_statement(
        &self,
        input: &str,
    ) -> error_stack::Result<ClientStatement, ParseFromSourceError> {
        let lexed = lex_input(input)?;
        let tokens = 0..lexed.tokens.len();
        self.parse_lexed_statement(&lexed, tokens, input.len())
    }

    /// Parses a batch of semicolon-separated statements, keeping where each one sits in `input`.
    ///
    /// The batch is lexed once and every statement is parsed from its own run of those tokens. A
    /// rejected statement is therefore reported against the whole batch: its diagnostics index
    /// `input`, wherever in the batch that statement starts.
    pub fn parse_sources(
        &self,
        input: &str,
    ) -> error_stack::Result<Vec<ParsedClientStatement>, ParseFromSourceError> {
        /// The statement being read: where its first token sits among the batch's tokens and in
        /// the batch's source.
        struct OpenStatement {
            first_token: usize,
            start: usize,
        }

        let lexed = lex_input(input)?;
        let mut statements = Vec::new();
        let mut open: Option<OpenStatement> = None;

        for (index, token) in lexed.spanned_tokens.iter().enumerate() {
            if token.token == Token::Semicolon {
                // A segment is a statement only when it actually contains tokens, so a stray
                // semicolon or a trailing comment does not become an empty statement.
                if let Some(statement) = open.take() {
                    let tokens = statement.first_token..index;
                    let parsed = self.parse_lexed_statement(&lexed, tokens, token.span.start)?;
                    statements.push(ParsedClientStatement {
                        span: statement.start..token.span.end,
                        statement: parsed,
                    });
                }
            } else if open.is_none() {
                open = Some(OpenStatement {
                    first_token: index,
                    start: token.span.start,
                });
            }
        }

        if let Some(statement) = open {
            let end = match lexed.spanned_tokens.last() {
                Some(token) => token.span.end,
                None => input.len(),
            };
            let tokens = statement.first_token..lexed.spanned_tokens.len();
            let parsed = self.parse_lexed_statement(&lexed, tokens, input.len())?;
            statements.push(ParsedClientStatement {
                span: statement.start..end,
                statement: parsed,
            });
        }

        Ok(statements)
    }

    /// What completion expects at `cursor` in `input`: the literal words the grammar can continue
    /// with, and the semantic references a caller resolves against what it knows.
    ///
    /// Completion parses the statement up to the cursor with this grammar and reads what it expected
    /// where that statement ends. Only the few parsers that read the statement's head, for the scope
    /// of its expressions and fields, are built for each completion.
    pub fn suggest_expectations(&self, input: &str, cursor: usize) -> Vec<CompletionExpectation> {
        let (suggestions, tokens) = self.completion(input, cursor);
        let labels: Vec<String> = suggestions
            .iter()
            .filter_map(|suggestion| suggestion.label().map(str::to_owned))
            .collect();
        let schema = schema_field_context(&tokens);
        let expression = expression_completion::ExpressionCompletion::new(&tokens);
        let source = expression.ingestor_reference();
        let references = reference_completion::ReferenceCompletion::new(&tokens, &labels);
        let mut expectations = Vec::new();
        for suggestion in suggestions {
            match suggestion {
                ExpectedSuggestion::Token(literal) => {
                    expectations.push(CompletionExpectation::Literal(literal));
                }
                ExpectedSuggestion::Label(label) => {
                    if let Some(offers) = expression.expectations(&label) {
                        expectations.extend(offers);
                        continue;
                    }
                    if let Some(expectation) = references.expectation(&label) {
                        expectations.push(expectation);
                        continue;
                    }
                    if let Some(expectation) =
                        CompletionExpectation::from_label(label, schema.as_ref(), source)
                    {
                        expectations.push(expectation);
                    }
                }
            }
        }
        expectations
    }

    /// The grammar labels completion offers at `cursor` in `input`.
    pub fn suggest_statement(&self, input: &str, cursor: usize) -> Vec<String> {
        self.completion(input, cursor)
            .0
            .into_iter()
            .map(ExpectedSuggestion::into_text)
            .collect()
    }

    /// Finds the local path being written at `cursor`, if this grammar expects one there.
    ///
    /// A client-local statement names a file it reads or writes as a quoted `local_path`. Inside an
    /// unterminated quote the source no longer lexes, so the grammar is asked what it expects where
    /// the quote opens; outside a quote it is asked at the cursor itself. Only a position that
    /// expects a `local_path` answers, which is what keeps a path lookup out of every other string
    /// literal.
    pub fn local_path_fragment<'input>(
        &self,
        input: &'input str,
        cursor: usize,
    ) -> Option<LocalPathFragment<'input>> {
        let cursor = input.floor_char_boundary(cursor.min(input.len()));
        let head = &input[..cursor];
        let opening = head
            .char_indices()
            .rev()
            .find(|(_, character)| matches!(character, '\'' | '"'));
        if let Some((quote_at, quote)) = opening {
            let fragment_start = quote_at
                .checked_add(quote.len_utf8())
                .verified("a quote found in the head is followed by at least the cursor");
            let fragment = &head[fragment_start..];
            if !fragment.contains('\n') && self.expects_local_path(&head[..quote_at]) {
                let rest = &input[cursor..];
                let line_end = rest.find('\n').unwrap_or(rest.len());
                let closing = rest[..line_end].find(quote).unwrap_or(line_end);
                let end = cursor
                    .checked_add(closing)
                    .verified("the closing quote is found within the input after the cursor");
                return Some(LocalPathFragment {
                    fragment,
                    range: fragment_start..end,
                });
            }
        }
        if self.expects_local_path(head) {
            return Some(LocalPathFragment {
                fragment: "",
                range: cursor..cursor,
            });
        }
        None
    }

    /// Parses the one statement that `tokens` of `lexed` hold.
    ///
    /// The tokens keep the spans they have in the lexed source, so a rejection is located in that
    /// whole source rather than in the statement alone, and its diagnostics index the text it
    /// names. `source_end` is where the statement's source ends, at its terminating semicolon or at
    /// the end of the source; a rejection that expected another token points there.
    fn parse_lexed_statement(
        &self,
        lexed: &LexedInput,
        tokens: Range<usize>,
        source_end: usize,
    ) -> error_stack::Result<ClientStatement, ParseFromSourceError> {
        let spanned_tokens = &lexed.spanned_tokens[tokens.clone()];
        let out = self.parser.get().parse(&lexed.tokens[tokens]);
        if out.has_errors() {
            return Err(into_parse_error(
                lexed.source.clone(),
                spanned_tokens,
                source_end,
                out.into_errors(),
            ));
        }
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }

    /// The expectations completion offers at `cursor` in `input`, with the tokens of the statement
    /// up to the cursor that they were read from.
    fn completion(&self, input: &str, cursor: usize) -> (Vec<ExpectedSuggestion>, Vec<Token>) {
        let (source, prefix) = completion_context(input, cursor);

        let Some(mut tokens) = completion_tokens(&source) else {
            return (Vec::new(), Vec::new());
        };

        let probed = crate::statement::completion_probe(&tokens, &source);
        if probed {
            tokens.push(Token::RParen);
        }

        let out = self.parser.get().parse(tokens.as_slice());
        let suggestions = if out.has_errors() {
            expected_suggestions_from_errors(out.into_errors(), &prefix)
        } else {
            let tail = match out.into_output() {
                Some(ClientStatement::Server(Statement::Backup(backup))) => {
                    backup_tail(&backup, &source, &prefix)
                }
                Some(ClientStatement::Server(Statement::Restore(restore))) => {
                    restore_tail(&restore, &tokens, &source, &prefix)
                }
                Some(ClientStatement::Server(statement)) => {
                    crate::statement::statement_tail(&statement, &tokens, &source, &prefix)
                }
                Some(ClientStatement::DescribeBackup(describe)) => {
                    describe_backup_tail(&describe, &tokens, &source, &prefix)
                }
                _ => Vec::new(),
            };
            tail.into_iter().map(ExpectedSuggestion::Label).collect()
        };
        if probed {
            let _ = tokens.pop();
        }
        (suggestions, tokens)
    }

    /// Whether this grammar expects a `local_path` right after `head`.
    fn expects_local_path(&self, head: &str) -> bool {
        self.suggest_statement(head, head.len())
            .iter()
            .any(|label| label == "local_path")
    }
}

impl Default for ClientStatementGrammar {
    fn default() -> Self {
        Self::new()
    }
}

/// Builds the parser a [`ClientStatementGrammar`] holds: one whole client statement, ending where
/// the statement's tokens end.
///
/// The cache lets the one parser it builds read inputs of any lifetime. That holds because the
/// parser captures nothing borrowed: `make_parser` builds it for a lifetime it cannot name.
struct ClientStatementParser;

impl Cached for ClientStatementParser {
    type Parser<'src> =
        Boxed<'src, 'src, &'src [Token], ClientStatement, extra::Err<ParseError<'src>>>;

    fn make_parser<'src>(self) -> Self::Parser<'src> {
        client_statement_parser().then_ignore(end()).boxed()
    }
}

/// Parses `input` as exactly one statement, with a grammar built for this call.
pub fn parse_client_statement(
    input: &str,
) -> error_stack::Result<ClientStatement, ParseFromSourceError> {
    ClientStatementGrammar::new().parse_statement(input)
}

pub fn parse_client_statements(
    input: &str,
) -> error_stack::Result<Vec<ClientStatement>, ParseFromSourceError> {
    parse_client_statement_sources(input).map(|statements| {
        statements
            .into_iter()
            .map(|parsed| parsed.statement)
            .collect()
    })
}

/// Parses a batch of semicolon-separated statements, keeping where each one sits in `input`, with
/// one grammar built for this call; see [`ClientStatementGrammar::parse_sources`].
pub fn parse_client_statement_sources(
    input: &str,
) -> error_stack::Result<Vec<ParsedClientStatement>, ParseFromSourceError> {
    ClientStatementGrammar::new().parse_sources(input)
}

/// The grammar labels completion offers at `cursor` in `input`, with a grammar built for this call;
/// see [`ClientStatementGrammar::suggest_statement`].
pub fn suggest_client_statement(input: &str, cursor: usize) -> Vec<String> {
    ClientStatementGrammar::new().suggest_statement(input, cursor)
}

/// The optional clause completion offers after a complete `BACKUP`.
///
/// Nothing may follow a terminated statement, and a clause is offered only once the word before
/// it has ended, so a statement still being typed is left to its own expectations.
fn backup_tail(backup: &Backup, source: &str, prefix: &str) -> Vec<String> {
    let trimmed = source.trim_end();
    let open = source.len() > trimmed.len() && !trimmed.ends_with(';');
    if !open {
        return Vec::new();
    }
    filter_by_prefix(crate::backup::backup_tail(backup), prefix)
}

/// The optional clauses completion offers after a complete `RESTORE`.
///
/// Nothing may follow a terminated statement, and a clause is offered only once the word before
/// it has ended, so a statement still being typed is left to its own expectations.
fn restore_tail(restore: &Restore, tokens: &[Token], source: &str, prefix: &str) -> Vec<String> {
    let trimmed = source.trim_end();
    let open = source.len() > trimmed.len() && !trimmed.ends_with(';');
    if !open {
        return Vec::new();
    }
    filter_by_prefix(crate::backup::restore_tail(restore, tokens), prefix)
}

/// The optional clauses completion offers after a complete `DESCRIBE BACKUP`.
///
/// Nothing may follow a terminated statement, and a clause is offered only once the word before
/// it has ended, so a statement still being typed is left to its own expectations.
fn describe_backup_tail(
    describe: &DescribeBackup,
    tokens: &[Token],
    source: &str,
    prefix: &str,
) -> Vec<String> {
    let trimmed = source.trim_end();
    let open = source.len() > trimmed.len() && !trimmed.ends_with(';');
    if !open {
        return Vec::new();
    }
    filter_by_prefix(
        crate::backup::describe_backup_tail(describe, tokens),
        prefix,
    )
}

/// A local path being written at the cursor, which a client completes from its own filesystem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalPathFragment<'input> {
    /// The part of the path already written, from its opening quote to the cursor. Empty when the
    /// cursor is where a quoted path may begin.
    pub fragment: &'input str,
    /// The source bytes a candidate path replaces: the path written so far, and the rest of it up
    /// to its closing quote.
    pub range: Range<usize>,
}

/// Finds the local path being written at `cursor`, if the grammar expects one there, with a grammar
/// built for this call; see [`ClientStatementGrammar::local_path_fragment`].
pub fn local_path_fragment(input: &str, cursor: usize) -> Option<LocalPathFragment<'_>> {
    ClientStatementGrammar::new().local_path_fragment(input, cursor)
}

#[cfg(test)]
mod connector_completion_tests;

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{
        BuiltinFunctionName, ClientIngestorEntity, CreateStatement, HttpIngestorEntity,
        KafkaEmitterEntity, Model, MqttIngestorEntity, RequestedResourceVersion,
        SentryEmitterEntity, WindowBound, WindowRouteValue, WindowStateLimit,
    };

    use super::*;

    #[test]
    fn route_expression_expectations_keep_their_semantic_scope() {
        let prefix =
            "CREATE JUNCTION normalizer FROM incoming UNPARAMETRIZED TO outgoing SET value = ";
        let source = format!("{prefix}co");
        let functions = suggest_client_expectations(&source, source.len());
        assert!(functions.contains(&CompletionExpectation::Semantic(
            SemanticReference::BuiltinFunction(BuiltinFunctionScope::Ordinary),
        )));

        let source = format!("{prefix}input.va");
        let fields = suggest_client_expectations(&source, source.len());
        assert!(fields.iter().any(|expectation| matches!(
            expectation,
            CompletionExpectation::Semantic(SemanticReference::RelayField(relay))
                if relay.as_str() == "incoming"
        )));

        let source = "CREATE JUNCTION normalizer FROM incoming UNPARAMETRIZED TO outgoing SET va";
        let output_fields = suggest_client_expectations(source, source.len());
        assert!(output_fields.iter().any(|expectation| matches!(
            expectation,
            CompletionExpectation::Semantic(SemanticReference::RelayField(relay))
                if relay.as_str() == "outgoing"
        )));

        let source = format!("{prefix}udf::plus");
        let udfs = suggest_client_expectations(&source, source.len());
        assert!(
            udfs.contains(&CompletionExpectation::Semantic(SemanticReference::Model(
                ModelKind::Udf
            ),))
        );

        let required = "ALTER GENERATOR source ADD ROUTE TO outgoing ";
        assert!(
            suggest_client_expectations(required, required.len())
                .contains(&CompletionExpectation::Literal("SET".to_string()))
        );
    }

    #[test]
    fn named_deduplicator_completion_uses_the_key_schema_and_input_relay() {
        let expect = |text: &str, reference| {
            assert!(
                suggest_client_expectations(text, text.len())
                    .contains(&CompletionExpectation::Semantic(reference),),
                "{text}"
            );
        };
        let schema =
            SemanticReference::SchemaField(SchemaName::parse("remembered").expect("schema name"));
        let incoming =
            SemanticReference::RelayField(RelayName::parse("incoming").expect("relay name"));
        let create = "CREATE DEDUPLICATOR unique_orders FROM incoming DEDUPLICATE ON SCHEMA";
        expect(
            &format!("{create} "),
            SemanticReference::Model(ModelKind::Schema),
        );
        expect(&format!("{create} remembered SET "), schema.clone());
        expect(
            &format!("{create} remembered SET order_id = input."),
            incoming.clone(),
        );
        expect(&format!("{create} remembered INHERIT "), incoming);
        expect(
            &format!("{create} remembered SET order_id = input.id, copy = output."),
            schema,
        );
        expect(
            "ALTER DEDUPLICATOR unique_orders SET DEDUPLICATE ON SCHEMA remembered SET order_id = \
             input.",
            SemanticReference::KeyInputField(nervix_models::KeyedProcessor::Deduplicator(
                nervix_models::DeduplicatorName::parse("unique_orders").expect("deduplicator name"),
            )),
        );
        let route = format!(
            "{create} remembered INHERIT ALL MAX TIME 1m UNPARAMETRIZED TO outgoing SET value = \
             output."
        );
        assert!(
            !suggest_client_expectations(&route, route.len())
                .iter()
                .any(|candidate| {
                    matches!(
                        candidate,
                        CompletionExpectation::Semantic(SemanticReference::SchemaField(_))
                    )
                })
        );
    }

    #[test]
    fn named_reorderer_completion_uses_the_key_schema_and_input_relay() {
        let expect = |text: &str, reference| {
            assert!(
                suggest_client_expectations(text, text.len())
                    .contains(&CompletionExpectation::Semantic(reference),),
                "{text}"
            );
        };
        let schema =
            SemanticReference::SchemaField(SchemaName::parse("event_order").expect("schema name"));
        let incoming =
            SemanticReference::RelayField(RelayName::parse("incoming").expect("relay name"));
        let create = "CREATE REORDERER held_events FROM incoming BY SCHEMA";
        expect(
            &format!("{create} "),
            SemanticReference::Model(ModelKind::Schema),
        );
        expect(&format!("{create} event_order SET "), schema.clone());
        expect(
            &format!("{create} event_order SET sequence = input."),
            incoming.clone(),
        );
        expect(&format!("{create} event_order INHERIT "), incoming.clone());
        expect(
            &format!("{create} event_order INHERIT priority SET "),
            schema.clone(),
        );
        expect(
            &format!("{create} event_order SET sequence = input.id, copy = output."),
            schema,
        );
        expect(
            &format!("{create} event_order INHERIT priority MAX TIME 1m PARAMETRIZED BY "),
            SemanticReference::Model(ModelKind::Parametrizer),
        );
        expect(
            "ALTER REORDERER held_events SET BY SCHEMA event_order SET sequence = input.",
            SemanticReference::KeyInputField(nervix_models::KeyedProcessor::Reorderer(
                nervix_models::ReordererName::parse("held_events").expect("reorderer name"),
            )),
        );
        let route = format!(
            "{create} event_order INHERIT ALL MAX TIME 1m UNPARAMETRIZED TO outgoing SET value = \
             output."
        );
        let route_expectations = suggest_client_expectations(&route, route.len());
        assert!(
            !route_expectations.iter().any(|candidate| {
                matches!(
                    candidate,
                    CompletionExpectation::Semantic(SemanticReference::SchemaField(_))
                )
            }),
            "a route's output is its relay, not the key: {route_expectations:?}"
        );
    }

    #[test]
    fn an_ingestor_head_narrows_the_reference_its_body_names() {
        let expected = |input: &str, reference: IngestorReferenceKind| {
            let expectations = suggest_client_expectations(input, input.len());
            assert!(
                expectations.contains(&CompletionExpectation::Semantic(
                    SemanticReference::IngestorReference(reference)
                )),
                "{input}: {expectations:?}"
            );
            assert!(
                !expectations.contains(&CompletionExpectation::Semantic(SemanticReference::Model(
                    reference.model_kind()
                ))),
                "{input}: {expectations:?}"
            );
        };
        expected(
            "CREATE KAFKA TOPIC INGESTOR orders_in FROM ",
            IngestorReferenceKind::Client(nervix_models::ConnectorKind::Kafka),
        );
        expected(
            "CREATE IF NOT EXISTS REDIS PUBSUB INGESTOR orders_in FROM ",
            IngestorReferenceKind::Client(nervix_models::ConnectorKind::Redis),
        );
        expected(
            "CREATE WEBSOCKETS ENDPOINT INGESTOR orders_in FROM ",
            IngestorReferenceKind::Endpoint(nervix_models::EndpointType::Websockets),
        );
        expected(
            "ALTER HTTP ENDPOINT INGESTOR orders_in SET FROM ",
            IngestorReferenceKind::Endpoint(nervix_models::EndpointType::Http),
        );

        let emitter = "CREATE KAFKA TOPIC EMITTER orders_out FROM orders TO ";
        assert!(
            suggest_client_expectations(emitter, emitter.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::Model(ModelKind::Client))
            )
        );
    }

    #[test]
    fn header_function_expectations_carry_the_transport_kind() {
        let endpoint = "CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE \
                        BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec TO outgoing SET \
                        value = read_";
        assert!(
            suggest_client_expectations(endpoint, endpoint.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                    BuiltinFunctionScope::IngestorEntity(IngestorEntityKind::Http(
                        HttpIngestorEntity::Endpoint
                    )),
                ))
            )
        );

        let mqtt = "CREATE MQTT TOPIC INGESTOR source FROM broker TOPIC 'events' SESSION \
                    PERSISTENT QOS 1 MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec TO \
                    outgoing SET value = read_";
        assert!(suggest_client_expectations(mqtt, mqtt.len()).contains(
            &CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                BuiltinFunctionScope::IngestorEntity(IngestorEntityKind::Mqtt(
                    MqttIngestorEntity::Topic
                )),
            ))
        ));

        let client = "CREATE CLIENT PRODUCER INGESTOR source FROM SCHEMA event MODE ACK \
                      SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 2s ON QUIESCE SUSPEND \
                      TO outgoing SET value = read_";
        assert!(suggest_client_expectations(client, client.len()).contains(
            &CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                BuiltinFunctionScope::IngestorEntity(IngestorEntityKind::Client(
                    ClientIngestorEntity::Producer
                )),
            ))
        ));

        let kafka = "CREATE KAFKA TOPIC EMITTER emitter FROM incoming TO broker TOPIC 'events' \
                     MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING codec INVOKE \
                     write_";
        assert!(suggest_client_expectations(kafka, kafka.len()).contains(
            &CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                BuiltinFunctionScope::EmitterInvocation(EmitterEntityKind::Kafka(
                    KafkaEmitterEntity::Topic
                )),
            ))
        ));

        let sentry = "CREATE SENTRY EVENT EMITTER emitter FROM incoming TO client MODE ACK RETRY \
                      POLICY BACKOFF 250ms MAX 30s ENCODE USING codec INVOKE write_";
        assert!(suggest_client_expectations(sentry, sentry.len()).contains(
            &CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                BuiltinFunctionScope::EmitterInvocation(EmitterEntityKind::Sentry(
                    SentryEmitterEntity::Event
                )),
            ))
        ));
    }

    /// The builtin scopes completion expects at the end of `input`.
    fn builtin_scopes(input: &str) -> Vec<BuiltinFunctionScope> {
        let mut scopes = Vec::new();
        for expectation in suggest_client_expectations(input, input.len()) {
            if let CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(scope)) =
                expectation
            {
                scopes.push(scope);
            }
        }
        scopes
    }

    /// The scope of a window route's value under `width` and `state_limit`, written inside the
    /// builtin calls `enclosing`, outermost first.
    fn window_route(
        width: WindowBound,
        state_limit: WindowStateLimit,
        enclosing: &[&str],
    ) -> BuiltinFunctionScope {
        let mut enclosing_calls = Vec::new();
        for name in enclosing {
            enclosing_calls.push(BuiltinFunctionName::parse(name).expect("a valid builtin name"));
        }
        BuiltinFunctionScope::WindowRoute(WindowRouteValue {
            width,
            state_limit,
            enclosing_calls,
        })
    }

    #[test]
    fn a_window_route_value_carries_its_window_and_the_calls_it_is_inside() {
        let count = "CREATE WINDOW PROCESSOR history FROM readings WIDTH 3 MESSAGES STEP 1 \
                     MESSAGES UNPARAMETRIZED TO histories SET ";
        let unbounded = WindowStateLimit::Unbounded;
        for (tail, enclosing) in [
            ("cpu_values = ", &[][..]),
            ("cpu_values = list_flatten(", &["list_flatten"][..]),
            (
                "cpu_values = list_flatten(COLLECT_VEC(",
                &["list_flatten", "COLLECT_VEC"][..],
            ),
            (
                "cpu_values = coalesce(list_mean(COLLECT_VEC(input.cpu)), ",
                &["coalesce"][..],
            ),
            ("cpu_values = `count`(", &["count"][..]),
            ("cpu_values = abs((", &["abs"][..]),
            ("device = LAST(input.device), cpu_values = ", &[][..]),
            ("cpu_values = COUNT(input.cpu) + ", &[][..]),
            ("cpu_values = (", &[][..]),
            ("cpu_values = udf::scale(", &[][..]),
            ("cpu_values = TRY_CAST(", &[][..]),
            ("cpu_values = COUNT(input.cpu) IN (", &[][..]),
        ] {
            assert_eq!(
                builtin_scopes(&format!("{count}{tail}")),
                [window_route(
                    WindowBound::of_messages(3),
                    unbounded,
                    enclosing
                )],
                "{tail}"
            );
        }

        let later_route =
            format!("{count}cpu_values = COLLECT_ARRAY(input.cpu) TO others SET total = ");
        assert_eq!(
            builtin_scopes(&later_route),
            [window_route(WindowBound::of_messages(3), unbounded, &[])]
        );

        let duration = "CREATE IF NOT EXISTS WINDOW PROCESSOR history FROM readings WIDTH 10s \
                        DURATION STEP 1s DURATION MAX STATE SIZE 1MiB PARAMETRIZED BY by_device \
                        TO histories SET cpu_values = ";
        let one_mebibyte = NonZeroU64::new(1_048_576).expect("one mebibyte is positive");
        assert_eq!(
            builtin_scopes(duration),
            [window_route(
                WindowBound::of_duration("10s".to_string()),
                WindowStateLimit::MaxBytes(one_mebibyte),
                &[]
            )]
        );

        let combined = "CREATE WINDOW PROCESSOR history FROM readings WIDTH 3 MESSAGES 10s \
                        DURATION STEP 1 MESSAGES UNPARAMETRIZED TO histories SET cpu_values = ";
        let both = WindowBound {
            messages: Some(3),
            duration: Some("10s".to_string()),
        };
        assert_eq!(
            builtin_scopes(combined),
            [window_route(both, unbounded, &[])]
        );
    }

    #[test]
    fn positions_outside_a_window_route_value_keep_the_ordinary_functions() {
        let window = "CREATE WINDOW PROCESSOR history FROM readings WIDTH 3 MESSAGES STEP 1 \
                      MESSAGES UNPARAMETRIZED";
        for input in [
            format!(
                "{window} TO histories SET cpu_values = COLLECT_ARRAY(input.cpu) WHERE \
                 output.device = "
            ),
            format!(
                "{window} TO histories SET cpu_values = COLLECT_ARRAY(input.cpu) ON ANY ERROR \
                 SEND TO failures SET reason = "
            ),
            "CREATE WINDOW PROCESSOR history FROM readings WHERE ".to_string(),
            "CREATE WINDOW PROCESSOR history FROM readings FILTER WHERE input.cpu > ".to_string(),
            "CREATE JUNCTION copy FROM readings UNPARAMETRIZED TO histories SET cpu_values = "
                .to_string(),
        ] {
            assert_eq!(
                builtin_scopes(&input),
                [BuiltinFunctionScope::Ordinary],
                "{input}"
            );
        }
    }

    /// Bytes that differ from seed to seed, so a generated statement takes more than one shape.
    fn generator_bytes(seed: u8) -> Vec<u8> {
        (0..1024_u16)
            .map(|index| {
                let low = index.to_le_bytes()[0];
                low.wrapping_mul(29).wrapping_add(seed.wrapping_mul(53))
            })
            .collect()
    }

    /// The tokens of the canonical Plexus that creates `model`.
    fn canonical_tokens(model: Model<RequestedResourceVersion>) -> Vec<Token> {
        let statement = Statement::Create(CreateStatement::new(Box::new(model), false));
        let canonical = statement
            .to_canonical_plexus()
            .expect("a generated Model renders as canonical Plexus");
        completion_tokens(&canonical).assured("canonical Plexus lexes")
    }

    #[test]
    fn an_ingestor_s_tokens_name_the_source_pair_it_reads() {
        for kind in IngestorEntityKind::all() {
            for seed in 0..4 {
                let bytes = generator_bytes(seed);
                let mut arbitrary = Arbitrary::new(&bytes, Domain::Plexus);
                let ingestor = arbitrary.create_ingestor_from(kind);
                let tokens = canonical_tokens(Model::Ingestor(ingestor));
                assert_eq!(ingestor_source_kind(&tokens), Some(kind));
            }
        }
    }

    #[test]
    fn an_emitter_s_tokens_name_the_emitter_pair_a_client_serves() {
        for kind in EmitterEntityKind::all() {
            for seed in 0..4 {
                let bytes = generator_bytes(seed);
                let mut arbitrary = Arbitrary::new(&bytes, Domain::Plexus);
                let emitter = arbitrary.create_emitter_to(kind);
                let tokens = canonical_tokens(Model::Emitter(emitter));
                assert_eq!(emitter_connector_kind(&tokens), Some(kind), "{kind:?}");
            }
        }
    }

    #[test]
    fn an_otel_head_names_its_entity_before_the_body_is_written() {
        for (entity, kind) in [
            ("LOGS", nervix_models::OtelEmitterEntity::Logs),
            ("TRACES", nervix_models::OtelEmitterEntity::Traces),
            ("METRICS", nervix_models::OtelEmitterEntity::Metrics),
        ] {
            let tokens = completion_tokens(&format!("CREATE OTEL {entity} EMITTER telemetry"))
                .expect("prefix lexes");
            assert_eq!(
                emitter_connector_kind(&tokens),
                Some(EmitterEntityKind::Otel(kind))
            );
        }
    }

    #[test]
    fn parses_use_domain() {
        assert_eq!(
            parse_use_domain("USE prod;").expect("parse should succeed"),
            DomainName::try_from("prod").expect("valid domain")
        );
        assert_eq!(
            parse_use_domain(" use tenant_a ; ").expect("parse should succeed"),
            DomainName::try_from("tenant_a").expect("valid domain")
        );
        assert!(parse_use_domain("USE two words;").is_err());
    }

    #[test]
    fn parses_client_upload_resource_query() {
        let parsed = parse_upload_resource_query("UPLOAD RESOURCE proto VERSION '/tmp/proto';")
            .expect("parse should succeed");
        assert_eq!(parsed.identifier.as_str(), "proto");
        assert_eq!(parsed.source_path, "/tmp/proto");
    }

    #[test]
    fn parses_list_domains() {
        let parsed = parse_client_statement("LIST DOMAINS;").expect("parse should succeed");
        assert!(matches!(parsed, ClientStatement::ListDomains));
    }

    #[test]
    fn parses_domain_clock_attachment_statements_in_any_case() {
        for (source, expected) in [
            ("ATTACH DOMAIN CLOCK;", ClientStatement::AttachDomainClock),
            ("attach domain clock", ClientStatement::AttachDomainClock),
            (
                " Detach Domain Clock ; ",
                ClientStatement::DetachDomainClock,
            ),
            ("DETACH DOMAIN CLOCK", ClientStatement::DetachDomainClock),
        ] {
            let parsed = parse_client_statement(source)
                .unwrap_or_else(|error| panic!("{source:?} must parse: {error:?}"));
            assert_eq!(parsed, expected, "{source:?}");
            assert!(parsed.requires_local_handling(), "{source:?}");
        }
    }

    #[test]
    fn only_backup_restore_and_describe_backup_handle_backup_archives() {
        for (source, handles) in [
            ("BACKUP CLUSTER TO '/tmp/cluster.nvxb';", true),
            (
                "RESTORE DOMAIN prod AS prod_copy FROM './arch.nvxb' DRY RUN;",
                true,
            ),
            ("DESCRIBE BACKUP './cluster.nvxb' FORMAT JSON;", true),
            ("UPLOAD RESOURCE proto VERSION '/tmp/proto';", false),
            ("LIST DOMAINS;", false),
            ("SHOW TRANSACTIONS;", false),
        ] {
            let parsed = parse_client_statement(source)
                .unwrap_or_else(|error| panic!("{source:?} must parse: {error:?}"));
            assert_eq!(parsed.handles_backup_archive(), handles, "{source:?}");
        }
    }

    #[test]
    fn rejects_incomplete_or_qualified_domain_clock_statements() {
        for source in [
            "ATTACH;",
            "ATTACH DOMAIN;",
            "ATTACH CLOCK;",
            "DETACH DOMAIN;",
            "ATTACH DOMAIN CLOCK sim;",
            "ATTACH DOMAIN sim CLOCK;",
            "DETACH DOMAIN CLOCK NOW;",
            "ATTACH DOMAIN CLOCK; DETACH",
        ] {
            assert!(
                parse_client_statements(source).is_err(),
                "{source:?} must be rejected"
            );
        }
    }

    #[test]
    fn completion_offers_each_domain_clock_statement_as_one_phrase() {
        for (source, phrase) in [
            ("AT", "ATTACH DOMAIN CLOCK"),
            ("", "ATTACH DOMAIN CLOCK"),
            ("DET", "DETACH DOMAIN CLOCK"),
            ("", "DETACH DOMAIN CLOCK"),
        ] {
            let suggestions = suggest_client_statement(source, source.len());
            assert!(
                suggestions.contains(&phrase.to_string()),
                "{source:?} must offer {phrase:?}: {suggestions:?}"
            );
        }
        assert_eq!(
            suggest_client_statement("ATTACH ", "ATTACH ".len()),
            ["DOMAIN"]
        );
        assert_eq!(
            suggest_client_statement("DETACH DOMAIN ", "DETACH DOMAIN ".len()),
            ["CLOCK"]
        );
        assert_eq!(
            suggest_client_statement("ATTACH DOMAIN CL", "ATTACH DOMAIN CL".len()),
            ["CLOCK"]
        );
    }

    #[test]
    fn domain_clock_phrases_stay_out_of_other_statement_contexts() {
        for source in ["SHOW ", "CREATE ", "DROP ", "DESCRIBE ", "START ", "LIST "] {
            let suggestions = suggest_client_statement(source, source.len());
            for phrase in [
                "ATTACH DOMAIN CLOCK",
                "DETACH DOMAIN CLOCK",
                "ATTACH",
                "DETACH",
                "CLOCK",
            ] {
                assert!(
                    !suggestions.contains(&phrase.to_string()),
                    "{source:?} leaks {phrase:?}: {suggestions:?}"
                );
            }
        }
    }

    #[test]
    fn parses_transaction_controls() {
        assert!(matches!(
            parse_client_statement("BEGIN;").expect("parse should succeed"),
            ClientStatement::BeginTransaction
        ));
        assert!(matches!(
            parse_client_statement("COMMIT;").expect("parse should succeed"),
            ClientStatement::CommitTransaction
        ));
        assert!(matches!(
            parse_client_statement("REVERT;").expect("parse should succeed"),
            ClientStatement::RevertTransaction
        ));
    }

    #[test]
    fn parses_create_subscription_as_client_statement() {
        let parsed =
            parse_client_statement("CREATE SUBSCRIPTION live_notifications TO notifications;")
                .expect("parse should succeed");
        match parsed {
            ClientStatement::CreateSubscription(subscription) => {
                assert_eq!(subscription.name.as_str(), "live_notifications");
                assert_eq!(subscription.relay.as_str(), "notifications");
            }
            other => panic!("unexpected statement: {other:?}"),
        }
    }

    #[test]
    fn parses_server_statement_inside_client_statement() {
        let parsed = parse_client_statement("SHOW CLUSTER STATUS;").expect("parse should succeed");
        assert!(matches!(parsed, ClientStatement::Server(_)));
    }

    #[test]
    fn parses_server_statement_without_trailing_semicolon() {
        let parsed = parse_client_statement("CREATE DOMAIN prod").expect("parse should succeed");
        assert!(matches!(parsed, ClientStatement::Server(_)));
    }

    #[test]
    fn parses_semicolon_separated_client_statement_batch() {
        let parsed = parse_client_statements(
            "CREATE DOMAIN prod; CREATE SCHEMA notification ( user_id U32 )",
        )
        .expect("parse should succeed");
        assert_eq!(parsed.len(), 2);
        assert!(
            parsed
                .iter()
                .all(|statement| matches!(statement, ClientStatement::Server(_)))
        );
    }

    /// A held grammar parses every input as a grammar built for that input does, after statements
    /// of other kinds and after rejected ones, so a parse leaves nothing behind for the next.
    #[test]
    fn held_grammar_parses_as_a_grammar_built_for_each_input() {
        let inputs = [
            "DESCRIBE DOMAIN;",
            "CREATE SCHEMA event ( seq I64 ); CREATE RELAY events SCHEMA event UNPARAMETRIZED;",
            "CREATE RELAY;",
            "SHOW CLUSTER STATUS;",
            "CREATE SCHEMA broken ( value BOGUS );",
            "USE analytics; LIST DOMAINS;",
            "-- a comment and no statement",
            "CREATE DOMAIN 'never closed",
            "BEGIN; COMMIT;",
            "DESCRIBE DOMAIN;",
        ];
        let held = ClientStatementGrammar::new();
        for input in inputs {
            let reused = held.parse_sources(input);
            let built = ClientStatementGrammar::new().parse_sources(input);
            match (reused, built) {
                (Ok(reused), Ok(built)) => assert_eq!(reused, built, "{input}"),
                (Err(reused), Err(built)) => {
                    assert_eq!(reused.current_context(), built.current_context(), "{input}");
                }
                (reused, built) => {
                    panic!("{input}: a held grammar gave {reused:?} and a built one {built:?}")
                }
            }
        }
    }

    /// A held grammar completes every input as a grammar built for that input does: after
    /// completions read from rejections, from the tail of a complete statement and from a local
    /// path, and between parses, so a completion leaves nothing behind for the next read.
    #[test]
    fn held_grammar_completes_as_a_grammar_built_for_each_input() {
        let inputs = [
            "",
            "CREATE SCHE",
            "CREATE JUNCTION normalizer FROM incoming UNPARAMETRIZED TO outgoing SET value = co",
            "ALTER SCHEMA event ADD ",
            "CREATE RELAY events SCHEMA event UNPARAMETRIZED ",
            "BACKUP DOMAIN TO '/tmp/c.nvxb' WI",
            "RESTORE DOMAIN prod FROM 'p.nvxb' ",
            "DESCRIBE BACKUP '/tmp/c.nvxb' ",
            "UPLOAD RESOURCE proto VERSION '/tmp/pro",
            "UPLOAD RESOURCE proto VERSION ",
            "CREATE DOMAIN 'never closed",
            "CREATE SCHEMA broken ( id STRING @",
            "USE analytics; CREATE RE",
        ];
        let held = ClientStatementGrammar::new();
        for input in inputs {
            for cursor in [input.len(), input.floor_char_boundary(input.len() / 2)] {
                let built = ClientStatementGrammar::new();
                assert_eq!(
                    held.suggest_expectations(input, cursor),
                    built.suggest_expectations(input, cursor),
                    "{input:?} at {cursor}"
                );
                assert_eq!(
                    held.suggest_statement(input, cursor),
                    built.suggest_statement(input, cursor),
                    "{input:?} at {cursor}"
                );
                assert_eq!(
                    held.local_path_fragment(input, cursor),
                    built.local_path_fragment(input, cursor),
                    "{input:?} at {cursor}"
                );
                assert_eq!(
                    held.parse_sources(input).ok(),
                    built.parse_sources(input).ok(),
                    "{input:?}"
                );
            }
        }
        let relay = "CREATE RELAY events SCHEMA ";
        assert!(
            held.suggest_expectations(relay, relay.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::Model(ModelKind::Schema))
            ),
            "{relay:?} expects a schema"
        );
        let upload = "UPLOAD RESOURCE proto VERSION '/tmp/pro";
        let Some(local_path) = held.local_path_fragment(upload, upload.len()) else {
            panic!("{upload:?} writes a local path");
        };
        assert_eq!(local_path.fragment, "/tmp/pro");
    }

    #[test]
    fn parsed_client_statement_sources_preserve_upload_segments() {
        let input = "CREATE RESOURCE proto; UPLOAD RESOURCE proto VERSION '/tmp/proto'; DESCRIBE \
                     RESOURCE proto;";
        let parsed = parse_client_statement_sources(input).expect("parse should succeed");

        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].source(input), "CREATE RESOURCE proto;");
        assert_eq!(
            parsed[1].source(input),
            "UPLOAD RESOURCE proto VERSION '/tmp/proto';"
        );
        assert!(matches!(
            parsed[1].statement,
            ClientStatement::UploadResource(_)
        ));
        assert_eq!(parsed[2].source(input), "DESCRIBE RESOURCE proto;");
    }

    #[test]
    fn a_rejected_statement_is_located_in_the_whole_source() {
        for (input, rejected) in [
            ("CREATE SCHEMA broken (id BOGUS);", 25..30),
            ("  CREATE SCHEMA broken (id BOGUS);", 27..32),
            (
                "CREATE SCHEMA valid (id STRING);\nCREATE SCHEMA broken (id BOGUS);",
                58..63,
            ),
            ("// why\nCREATE SCHEMA broken (id BOGUS)", 32..37),
        ] {
            let error = parse_client_statement_sources(input).expect_err("BOGUS is not a type");
            let ParseFromSourceError::Parse { text, diagnostics } = error.current_context() else {
                panic!("every statement lexes, so parsing rejects the batch: {error:?}");
            };
            assert_eq!(text, input, "the diagnostics index the text they name");
            assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
            assert_eq!(diagnostics[0].span, rejected, "{input:?}");
            assert_eq!(&input[diagnostics[0].span.clone()], "BOGUS");
            assert!(
                diagnostics[0].message.ends_with("found BOGUS"),
                "{}",
                diagnostics[0].message
            );
        }
    }

    #[test]
    fn an_incomplete_statement_is_located_at_its_own_end() {
        let input = "USE demo;\nCREATE RELAY;\nBEGIN;";
        let error = parse_client_statement_sources(input).expect_err("a relay needs a name");
        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("every statement lexes, so parsing rejects the batch: {error:?}");
        };
        assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
        assert_eq!(
            diagnostics[0].span,
            22..22,
            "the relay name is missing before the `;`"
        );
    }

    #[test]
    fn an_unlexable_batch_is_rejected_at_the_lex_stage() {
        let input = "USE demo;\nUSE 'unterminated;";
        let error = parse_client_statement_sources(input).expect_err("the string never closes");
        let ParseFromSourceError::Lex { text, diagnostics } = error.current_context() else {
            panic!("an unterminated string cannot be lexed: {error:?}");
        };
        assert_eq!(text, input);
        assert!(!diagnostics.is_empty());
        assert!(
            diagnostics
                .iter()
                .all(|diagnostic| diagnostic.span.end <= input.len())
        );
    }

    #[test]
    fn client_statement_batch_ignores_semicolon_inside_strings() {
        let parsed = parse_client_statements(
            "CREATE HTTP CLIENT http_main CONFIG { 'endpoint' = 'http://localhost/a;b', \
             'timeout_ms' = 5000 }; CREATE DOMAIN prod;",
        )
        .expect("parse should succeed");
        assert_eq!(parsed.len(), 2);
    }

    /// Parse an example script and lower each window route against the schema of the relay it
    /// writes, which the script declares before the window.
    fn parse_example_script(name: &str, source: &str) {
        let statements = parse_client_statement_sources(source)
            .unwrap_or_else(|error| panic!("{name} example should parse: {error:?}"));
        let mut schemas = std::collections::BTreeMap::new();
        let mut relays = std::collections::BTreeMap::new();
        for statement in &statements {
            let ClientStatement::Server(nervix_models::Statement::Create(create)) =
                &statement.statement
            else {
                continue;
            };
            match create.body.as_ref() {
                nervix_models::Model::Schema(schema) => {
                    schemas.insert(schema.name.clone(), schema.fields.clone());
                }
                nervix_models::Model::Relay(relay) => {
                    relays.insert(relay.name.clone(), relay.schema.clone());
                }
                nervix_models::Model::WindowProcessor(window_processor) => {
                    for output in window_processor.output_routes.outputs() {
                        let fields = &schemas[&relays[&output.relay]];
                        nervix_vm::window::lower_window_assignments(
                            &output.construction,
                            &nervix_models::SchemaField::arrow_schema(fields),
                        )
                        .unwrap_or_else(|error| {
                            panic!("{name} window aggregate should lower: {error}")
                        });
                    }
                }
                _ => {}
            }
        }
    }

    #[test]
    fn parses_runnable_example_scripts() {
        parse_example_script("iot", include_str!("../../../examples/iot/iot.plexus"));
        parse_example_script(
            "nats_factory_windows",
            include_str!("../../../examples/nats-factory-windows/nats_factory_windows.plexus"),
        );
        parse_example_script(
            "datalake",
            include_str!("../../../examples/datalake/datalake.plexus"),
        );
        parse_example_script(
            "wasm_dual",
            include_str!("../../../examples/wasm-processors/wasm-dual.plexus"),
        );
        parse_example_script(
            "paced_simulation",
            include_str!("../../../examples/paced-simulation/paced_simulation.plexus"),
        );
    }

    /// Renders every statement of `source` and asserts each one reparses to the same statement.
    fn roundtrip_example_script(name: &str, source: &str) {
        let statements =
            parse_client_statements(source).unwrap_or_else(|error| panic!("{name}: {error:?}"));

        for statement in statements {
            let canonical = statement
                .to_canonical_plexus()
                .unwrap_or_else(|error| panic!("{name}: must render {statement:?}: {error}"));
            let reparsed = parse_client_statement(&canonical)
                .unwrap_or_else(|error| panic!("{name}: {canonical} must reparse: {error:?}"));
            assert_eq!(statement, reparsed, "{name}: {canonical} changed meaning");
        }
    }

    #[test]
    fn canonical_roundtrip_of_statements_outside_the_example_scripts() {
        // Kinds the runnable examples never use: the lifecycle, administration, and query forms.
        const STATEMENTS: &[&str] = &[
            "USE demo;",
            "LIST DOMAINS;",
            "ATTACH DOMAIN CLOCK;",
            "DETACH DOMAIN CLOCK;",
            "BEGIN;",
            "COMMIT;",
            "REVERT;",
            "CREATE UNPACED DOMAIN demo;",
            "CREATE IF NOT EXISTS UNPACED DOMAIN demo;",
            "CREATE PACED DOMAIN sim WITH PERIOD 100ms SKEW 10ms;",
            "CREATE USER alice WITH PASSWORD 'secret';",
            "CREATE RESOURCE refdata;",
            "UPLOAD RESOURCE refdata VERSION './reference-data';",
            "BACKUP CLUSTER TO './cluster.nvxb';",
            "BACKUP DOMAIN demo TO './demo.nvxb' WITHOUT RESOURCES;",
            "BACKUP DOMAIN TO './current.nvxb';",
            "DESCRIBE BACKUP './cluster.nvxb';",
            "DESCRIBE BACKUP './cluster.nvxb' FORMAT JSON;",
            "START;",
            "START AT NOW TIME RATE 1.0;",
            "START AT '2026-01-01T00:00:00Z' TIME RATE 2.0;",
            "STOP;",
            "STOP ENFORCE AFTER 30s;",
            "STOP ENFORCE AFTER 0s;",
            "STOP CANCEL AFTER 1500ms;",
            "DROP RELAY orders;",
            "DROP WIRE JSON SCHEMA orders_wire;",
            "DROP NODE node3;",
            "CORDON NODE node3;",
            "UNCORDON NODE node3;",
            "DRAIN NODE node3;",
            "DESCRIBE CLUSTER;",
            "DESCRIBE DOMAIN;",
            "DESCRIBE RELAY orders;",
            "DESCRIBE RELAY orders WHERE (tenant = 'acme');",
            "DESCRIBE INGESTOR ing;",
            "DESCRIBE RESOURCE refdata VERSION 2;",
            "DESCRIBE RESOURCE refdata;",
            "DESCRIBE HASH MAP sites;",
            "DESCRIBE UDF risk_band;",
            "DESCRIBE PLACEMENT scoring_local;",
            "DESCRIBE WINDOW PROCESSOR windows;",
            "DESCRIBE WASM PROCESSOR guest;",
            "SHOW CREATE RELAY orders;",
            "SHOW CREATE WIRE AVRO SCHEMA orders_wire;",
            "SHOW CREATE HASH MAP sites;",
            "SHOW UDFS;",
            "SHOW INGESTORS;",
            "SHOW PLACEMENTS;",
            "SHOW CLUSTER STATUS;",
            "SHOW TRANSACTIONS;",
            "SHOW RELAY orders MATERIALIZED STATE record;",
            "SHOW RELAY orders MATERIALIZED STATE record WHERE partition = 0 AND branch.tenant = \
             'acme' AND state.amount > 10 LIMIT 5 FORMAT JSON;",
            "SHOW DEDUPLICATOR seen STATE keys WHERE state.txn_id = 21234;",
            "SHOW WINDOW PROCESSOR latency STATE rows WHERE partition = 3 AND state.latency > \
             1000;",
            "DELETE DEDUPLICATOR seen STATE keys WHERE state.txn_id = 21234;",
            "DELETE RELAY orders MATERIALIZED STATE record WHERE branch.tenant = 'acme' CANCEL \
             AFTER 30s;",
            "UPDATE RELAY orders MATERIALIZED STATE record SET amount = state.amount * 2, note = \
             concat(branch.tenant, state.note) WHERE branch.tenant = 'acme' CANCEL AFTER 30s;",
            "LOOKUP sites KEY 'edge-7';",
            "ALTER PLACEMENT scoring SET RANK 2;",
            "ALTER PLACEMENT scoring SET POLICY NEUTRAL, DROP RANK;",
            "ALTER PLACEMENT scoring SET FROM a, b TO c, d;",
            "ALTER PLACEMENT scoring RENAME TO scoring_local;",
            "CREATE SUBSCRIPTION alerts TO critical_alerts;",
            "DELETE SUBSCRIPTION alerts;",
        ];

        for source in STATEMENTS {
            let statement = parse_client_statement(source)
                .unwrap_or_else(|error| panic!("{source} must parse: {error:?}"));
            let canonical = statement
                .to_canonical_plexus()
                .unwrap_or_else(|error| panic!("{source} must render: {error}"));
            let reparsed = parse_client_statement(&canonical)
                .unwrap_or_else(|error| panic!("{canonical} must reparse: {error:?}"));
            assert_eq!(statement, reparsed, "{source} rendered as {canonical}");
        }
    }

    #[test]
    fn canonical_roundtrip_of_every_runnable_example_statement() {
        roundtrip_example_script("iot", include_str!("../../../examples/iot/iot.plexus"));
        roundtrip_example_script(
            "nats_factory_windows",
            include_str!("../../../examples/nats-factory-windows/nats_factory_windows.plexus"),
        );
        roundtrip_example_script(
            "datalake",
            include_str!("../../../examples/datalake/datalake.plexus"),
        );
        roundtrip_example_script(
            "wasm_dual",
            include_str!("../../../examples/wasm-processors/wasm-dual.plexus"),
        );
        roundtrip_example_script(
            "binance_websocket",
            include_str!("../../../examples/binance-websocket/binance_websocket.plexus"),
        );
        roundtrip_example_script(
            "onnx_batched",
            include_str!("../../../examples/onnx-inference/batched.plexus"),
        );
        roundtrip_example_script(
            "onnx_per_message",
            include_str!("../../../examples/onnx-inference/per-message.plexus"),
        );
        roundtrip_example_script(
            "quickstart",
            include_str!("../../../scripts/console-screenshots/quickstart.plexus"),
        );
    }

    #[test]
    fn suggests_client_statement_keywords() {
        let suggestions = suggest_client_statement("UP", 2);
        assert!(suggestions.contains(&"UPLOAD".to_string()));
        let suggestions = suggest_client_statement("CR", 2);
        assert!(suggestions.contains(&"CREATE SUBSCRIPTION".to_string()));
        let suggestions = suggest_client_statement("CREATE ", "CREATE ".len());
        assert!(suggestions.contains(&"SUBSCRIPTION".to_string()));
        let suggestions = suggest_client_statement("DEL", 3);
        assert!(suggestions.contains(&"DELETE SUBSCRIPTION".to_string()));
        let suggestions = suggest_client_statement("LI", 2);
        assert!(suggestions.contains(&"LIST".to_string()));
        let suggestions = suggest_client_statement("BE", 2);
        assert!(suggestions.contains(&"BEGIN".to_string()));
        let suggestions = suggest_client_statement("RE", 2);
        assert!(suggestions.contains(&"REVERT".to_string()));
    }

    #[test]
    fn client_statement_suggestions_do_not_leak_transaction_controls_into_server_context() {
        let suggestions = suggest_client_statement("SHOW ", "SHOW ".len());
        assert!(suggestions.contains(&"CLUSTER".to_string()));
        assert!(suggestions.contains(&"CREATE".to_string()));
        assert!(!suggestions.contains(&"BEGIN".to_string()));
        assert!(!suggestions.contains(&"COMMIT".to_string()));
        assert!(!suggestions.contains(&"REVERT".to_string()));
    }

    #[test]
    fn composed_client_expectations_preserve_semantic_reference_kinds() {
        let source = "CREATE RELAY output SCHEMA ";
        let suggestions = suggest_client_expectations(source, source.len());
        assert!(
            suggestions.contains(&CompletionExpectation::Semantic(SemanticReference::Model(
                ModelKind::Schema
            )))
        );
        assert!(
            !suggestions.contains(&CompletionExpectation::Semantic(SemanticReference::Model(
                ModelKind::Relay
            )))
        );

        let source = "DROP RELAY ";
        let suggestions = suggest_client_expectations(source, source.len());
        assert!(
            suggestions.contains(&CompletionExpectation::Semantic(SemanticReference::Model(
                ModelKind::Relay
            )))
        );
        assert!(
            !suggestions.contains(&CompletionExpectation::Semantic(SemanticReference::Model(
                ModelKind::Schema
            )))
        );

        let source = "USE ";
        let suggestions = suggest_client_expectations(source, source.len());
        assert!(suggestions.contains(&CompletionExpectation::Semantic(SemanticReference::Domain)));

        let source = "CREATE DOMAIN ";
        let suggestions = suggest_client_expectations(source, source.len());
        assert!(!suggestions.contains(&CompletionExpectation::Semantic(SemanticReference::Domain)));
    }

    #[test]
    fn schema_field_expectation_carries_its_schema() {
        let source = "ALTER SCHEMA order_event DROP FIELD val";
        let suggestions = suggest_client_expectations(source, source.len());
        assert!(suggestions.iter().any(|suggestion| matches!(
            suggestion,
            CompletionExpectation::Semantic(SemanticReference::SchemaField(schema))
                if schema.as_str() == "order_event"
        )));

        let source = "ALTER WIRE JSON SCHEMA event_wire RENAME FIELD val";
        let suggestions = suggest_client_expectations(source, source.len());
        assert!(suggestions.iter().any(|suggestion| matches!(
            suggestion,
            CompletionExpectation::Semantic(SemanticReference::WireSchemaField(
                ModelKind::WireJsonSchema,
                schema,
            )) if schema.as_str() == "event_wire"
        )));
    }

    #[test]
    fn grammar_placeholders_do_not_become_text_candidates() {
        let source = "CREATE SCHEMA ";
        assert!(!suggest_client_expectations(source, source.len())
            .iter()
            .any(|candidate| matches!(candidate, CompletionExpectation::Literal(value) if value == "schema_name")));
    }

    #[test]
    fn protobuf_config_completion_offers_declared_lower_case_keys() {
        for source in [
            "CREATE PROTOBUF CODEC c USING RESOURCE r VERSION 1 CONFIG { ",
            "CREATE SIGNALING PROTOCOL s FORMAT PROTOBUF USING RESOURCE r VERSION 1 CONFIG { ",
        ] {
            let expectations = suggest_client_expectations(source, source.len());
            for expected in ["file", "files", "include", "includes", "}"] {
                assert!(
                    expectations.contains(&CompletionExpectation::Literal(expected.to_string())),
                    "missing '{expected}' in {expectations:?} for {source:?}"
                );
            }
            assert!(
                !expectations.contains(&CompletionExpectation::Literal("config_key".to_string())),
                "unexpected placeholder in {expectations:?}"
            );
        }
    }

    fn fragment_at_marker(input: &str) -> (String, Option<(String, Range<usize>)>) {
        let cursor = input
            .find('|')
            .assured("the test input contains a cursor marker");
        let source = input.replace('|', "");
        let found = local_path_fragment(&source, cursor)
            .map(|found| (found.fragment.to_string(), found.range));
        (source, found)
    }

    #[test]
    fn finds_the_local_path_of_every_client_local_statement() {
        for (input, expected_fragment) in [
            ("UPLOAD RESOURCE proto VERSION '/tmp/pro|to';", "/tmp/pro"),
            ("BACKUP CLUSTER TO '/tmp/cl|';", "/tmp/cl"),
            (
                "BACKUP DOMAIN prod TO \"~/ba|ck.nvxb\" WITHOUT RESOURCES;",
                "~/ba",
            ),
            ("BACKUP DOMAIN TO './|", "./"),
            ("DESCRIBE BACKUP 'arch|ives/c.nvxb' FORMAT JSON;", "arch"),
            ("RESTORE CLUSTER FROM '/tmp/re|';", "/tmp/re"),
            (
                "RESTORE DOMAIN prod AS prod_copy FROM './ar|ch.nvxb' DRY RUN;",
                "./ar",
            ),
        ] {
            let (source, found) = fragment_at_marker(input);
            let (fragment, range) = found.unwrap_or_else(|| panic!("{input:?} names a local path"));
            assert_eq!(fragment, expected_fragment, "{input:?}");
            let quote_at = input
                .find(['\'', '"'])
                .assured("each input quotes its path");
            assert_eq!(range.start, quote_at + 1, "{input:?}");
            let replaced = &source[range];
            assert!(
                replaced.starts_with(expected_fragment) && !replaced.contains(['\'', '"']),
                "{input:?} replaces {replaced:?}"
            );
        }
    }

    #[test]
    fn offers_a_path_lookup_where_a_quoted_path_may_begin() {
        for input in [
            "UPLOAD RESOURCE proto VERSION |",
            "BACKUP CLUSTER TO |",
            "DESCRIBE BACKUP |",
            "RESTORE CLUSTER FROM |",
            "RESTORE DOMAIN prod AS prod_copy FROM |",
        ] {
            let (_, found) = fragment_at_marker(input);
            let cursor = input
                .find('|')
                .assured("the test input contains a cursor marker");
            assert_eq!(
                found,
                Some((String::new(), cursor..cursor)),
                "{input:?} expects a local path"
            );
        }
    }

    #[test]
    fn other_strings_are_not_local_paths() {
        for input in [
            "UPLOAD RESOURCE proto VERSION '/tmp/pro';|",
            "BACKUP CLUSTER TO '/tmp/c.nvxb' |",
            "DESCRIBE RESOURCE proto VERSION |",
            "CREATE USER alice WITH PASSWORD 'sec|",
            "CREATE HTTP CLIENT http_main CONFIG { 'endpoint' = 'http://lo|",
            "DESCRIBE TRANSACTION 'tx|",
            "BACKUP CLUSTER |",
            "RESTORE CLUSTER FROM '/tmp/c.nvxb' |",
            "RESTORE DOMAIN |",
        ] {
            let (_, found) = fragment_at_marker(input);
            assert_eq!(found, None, "{input:?} is not a local path");
        }
    }

    #[test]
    fn an_update_offers_the_fields_it_writes_and_the_scopes_its_values_read() {
        use meticulous::ResultExt as _;
        use nervix_models::{
            BuiltinFunctionScope, FieldName, RelayName, SemanticReference, StateTableTarget,
        };

        let relay = RelayName::parse("events").assured("valid relay name");
        let written = |clauses: &str| {
            let input = format!("UPDATE RELAY events MATERIALIZED STATE record {clauses}");
            suggest_client_expectations(&input, input.len())
        };

        for list in ["SET ", "SET amount = 1, "] {
            assert_eq!(
                written(list),
                [CompletionExpectation::Semantic(
                    SemanticReference::RelayField(relay.clone())
                )],
                "{list:?} names a field of the record"
            );
        }

        for value in ["SET amount = ", "SET amount = 1, note = lower("] {
            let offered = written(value);
            for scope in [
                CompletionExpectation::Literal("branch.".to_string()),
                CompletionExpectation::Literal("state.".to_string()),
                CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                    BuiltinFunctionScope::StateRowValue,
                )),
            ] {
                assert!(
                    offered.contains(&scope),
                    "{value:?} should offer {scope:?}, got {offered:?}"
                );
            }
            assert!(
                !offered.contains(&CompletionExpectation::Literal("partition".to_string())),
                "{value:?} reads the row and its branch, got {offered:?}"
            );
        }
        let condition = written("SET amount = 1 WHERE ");
        for offer in [
            CompletionExpectation::Literal("partition".to_string()),
            CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                BuiltinFunctionScope::Ordinary,
            )),
        ] {
            assert!(
                condition.contains(&offer),
                "a condition also reads the partition and calls every ordinary function, got \
                 {condition:?}"
            );
        }

        let target = StateTableTarget::MaterializedRelay(relay);
        assert_eq!(
            written("SET amount = state."),
            [CompletionExpectation::Semantic(
                SemanticReference::StateTableColumn {
                    target: target.clone(),
                    table: FieldName::parse("record").assured("valid table name"),
                }
            )]
        );
        assert_eq!(
            written("SET amount = branch."),
            [CompletionExpectation::Semantic(
                SemanticReference::StateTableBranchField(target)
            )]
        );

        // An inferencer's state table accepts UPDATE and offers its state schema fields in SET,
        // while header stays read-only.
        let inferencer_target =
            StateTableTarget::Processor(nervix_models::StateInspectedProcessor::Inferencer(
                nervix_models::InferencerName::parse("running").assured("valid inferencer name"),
            ));
        let inferencer_table = FieldName::parse("state").assured("valid table name");
        for list in [
            "UPDATE INFERENCER running STATE state SET ",
            "UPDATE INFERENCER running STATE state SET total = [0.0, 0.0], ",
        ] {
            assert_eq!(
                suggest_client_expectations(list, list.len()),
                [CompletionExpectation::Semantic(
                    SemanticReference::StateTableColumn {
                        target: inferencer_target.clone(),
                        table: inferencer_table.clone(),
                    }
                )],
                "{list:?} names a field of the inferencer state"
            );
        }
        assert_eq!(
            suggest_client_expectations(
                "UPDATE INFERENCER running STATE header SET ",
                "UPDATE INFERENCER running STATE header SET ".len()
            ),
            Vec::new()
        );

        // No update accepts the table, so no field of it can be named.
        let refused = "UPDATE DEDUPLICATOR seen STATE keys SET ";
        assert_eq!(
            suggest_client_expectations(refused, refused.len()),
            Vec::new()
        );
        assert_eq!(
            suggest_client_statement(
                "UPDATE RELAY events MATERIALIZED STATE record ",
                "UPDATE RELAY events MATERIALIZED STATE record ".len()
            ),
            ["SET"]
        );
    }

    #[test]
    fn state_table_completion_offers_tables_and_three_where_scopes() {
        use meticulous::ResultExt as _;
        use nervix_models::{
            BuiltinFunctionScope, FieldName, RelayName, SemanticReference, StateInspectedProcessor,
            StateTableTarget, WindowProcessorName,
        };

        let table_cases = [
            (
                "SHOW RELAY events MATERIALIZED STATE ",
                vec![CompletionExpectation::Literal("record".to_string())],
            ),
            (
                "SHOW DEDUPLICATOR seen STATE ",
                vec![CompletionExpectation::Literal("keys".to_string())],
            ),
            (
                "SHOW REORDERER held STATE ",
                vec![CompletionExpectation::Literal("pending".to_string())],
            ),
            (
                "SHOW CORRELATOR settle STATE ",
                vec![
                    CompletionExpectation::Literal("left".to_string()),
                    CompletionExpectation::Literal("right".to_string()),
                ],
            ),
            (
                "SHOW WINDOW PROCESSOR latency STATE ",
                vec![
                    CompletionExpectation::Literal("accumulators".to_string()),
                    CompletionExpectation::Literal("header".to_string()),
                    CompletionExpectation::Literal("rows".to_string()),
                ],
            ),
            (
                "SHOW INFERENCER score STATE ",
                vec![
                    CompletionExpectation::Literal("header".to_string()),
                    CompletionExpectation::Literal("state".to_string()),
                ],
            ),
        ];
        for (input, expected) in table_cases {
            let suggestions = suggest_client_expectations(input, input.len());
            for item in expected {
                assert!(
                    suggestions.contains(&item),
                    "{input:?} should offer {item:?}, got {suggestions:?}"
                );
            }
        }

        // WHERE start offers partition, branch., state., and ordinary builtins; UDF:: offers UDFs.
        let where_input = "SHOW DEDUPLICATOR seen STATE keys WHERE ";
        let where_suggestions = suggest_client_expectations(where_input, where_input.len());
        for expected in [
            CompletionExpectation::Literal("partition".to_string()),
            CompletionExpectation::Literal("branch.".to_string()),
            CompletionExpectation::Literal("state.".to_string()),
            CompletionExpectation::Semantic(SemanticReference::BuiltinFunction(
                BuiltinFunctionScope::Ordinary,
            )),
        ] {
            assert!(
                where_suggestions.contains(&expected),
                "{where_input:?} should offer {expected:?}, got {where_suggestions:?}"
            );
        }
        // A change offers only the tables that accept it, and filters rows with the same scopes.
        for (input, offered) in [
            ("DELETE RELAY events MATERIALIZED STATE ", vec!["record"]),
            ("DELETE DEDUPLICATOR seen STATE ", vec!["keys"]),
            ("DELETE REORDERER held STATE ", Vec::new()),
            ("DELETE CORRELATOR settle STATE ", Vec::new()),
            ("DELETE WINDOW PROCESSOR latency STATE ", Vec::new()),
            ("DELETE INFERENCER score STATE ", vec!["state"]),
            ("UPDATE RELAY events MATERIALIZED STATE ", vec!["record"]),
            ("UPDATE DEDUPLICATOR seen STATE ", Vec::new()),
            ("UPDATE REORDERER held STATE ", Vec::new()),
            ("UPDATE CORRELATOR settle STATE ", Vec::new()),
            ("UPDATE WINDOW PROCESSOR latency STATE ", Vec::new()),
            ("UPDATE INFERENCER score STATE ", vec!["state"]),
        ] {
            let mut tables = Vec::new();
            for offer in offered {
                tables.push(CompletionExpectation::Literal(offer.to_string()));
            }
            assert_eq!(
                suggest_client_expectations(input, input.len()),
                tables,
                "{input:?}"
            );
        }
        for change in [
            "DELETE DEDUPLICATOR seen STATE keys WHERE ",
            "UPDATE RELAY events MATERIALIZED STATE record SET amount = 1 WHERE ",
        ] {
            assert_eq!(
                suggest_client_expectations(change, change.len()),
                where_suggestions,
                "a change selects rows with what a read filters by: {change:?}"
            );
        }
        for (input, offered) in [
            (
                "DELETE DEDUPLICATOR seen STATE keys ",
                vec![";", "CANCEL AFTER", "WHERE"],
            ),
            (
                "DELETE DEDUPLICATOR seen STATE keys WHERE state.txn_id = 1 ",
                vec![";", "CANCEL AFTER"],
            ),
        ] {
            assert_eq!(
                suggest_client_statement(input, input.len()),
                offered,
                "{input:?}"
            );
        }

        let udf_input = "SHOW DEDUPLICATOR seen STATE keys WHERE UDF::";
        assert!(
            suggest_client_expectations(udf_input, udf_input.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::Model(ModelKind::Udf))
            ),
            "{udf_input:?} should offer UDF names"
        );

        // branch. and state. resolve against the inspected entity and table.
        let target_relay = StateTableTarget::MaterializedRelay(
            RelayName::parse("events").assured("valid relay name"),
        );
        let branch_input = "SHOW RELAY events MATERIALIZED STATE record WHERE branch.";
        assert!(
            suggest_client_expectations(branch_input, branch_input.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::StateTableBranchField(
                    target_relay.clone(),
                ))
            )
        );
        let state_input = "SHOW RELAY events MATERIALIZED STATE record WHERE state.";
        assert!(
            suggest_client_expectations(state_input, state_input.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::StateTableColumn {
                    target: target_relay,
                    table: FieldName::parse("record").assured("valid table name"),
                })
            )
        );

        // Only a reorderer's pending table carries the ordering_key scope, whose fields are the
        // reorderer's key fields.
        let ordered_where = "SHOW REORDERER held STATE pending WHERE ";
        assert!(
            suggest_client_expectations(ordered_where, ordered_where.len())
                .contains(&CompletionExpectation::Literal("ordering_key.".to_string())),
            "{ordered_where:?} should offer the ordering_key scope"
        );
        assert!(
            !where_suggestions
                .contains(&CompletionExpectation::Literal("ordering_key.".to_string())),
            "{where_input:?} offers no ordering_key scope"
        );
        let ordering_key_input = "SHOW REORDERER held STATE pending WHERE ordering_key.";
        assert!(
            suggest_client_expectations(ordering_key_input, ordering_key_input.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::StateTableOrderingKeyField(
                    nervix_models::ReordererName::parse("held").assured("valid reorderer name"),
                ))
            ),
            "{ordering_key_input:?} should offer the reorderer's key fields"
        );
        let other_scope = "SHOW REORDERER held STATE pending WHERE state.";
        assert!(
            !suggest_client_expectations(other_scope, other_scope.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::StateTableOrderingKeyField(
                    nervix_models::ReordererName::parse("held").assured("valid reorderer name"),
                ))
            ),
            "{other_scope:?} offers the table's state columns, not the key's fields"
        );

        // A correlator's left and right tables carry the correlation_key scope, whose fields are
        // the correlator's key fields; the reorderer's pending table offers no such scope.
        let waiting_where = "SHOW CORRELATOR pair STATE right WHERE ";
        let waiting_suggestions = suggest_client_expectations(waiting_where, waiting_where.len());
        assert!(
            waiting_suggestions.contains(&CompletionExpectation::Literal(
                "correlation_key.".to_string()
            )) && !waiting_suggestions
                .contains(&CompletionExpectation::Literal("ordering_key.".to_string())),
            "{waiting_where:?} should offer the correlation_key scope alone"
        );
        assert!(
            !suggest_client_expectations(ordered_where, ordered_where.len()).contains(
                &CompletionExpectation::Literal("correlation_key.".to_string())
            ),
            "{ordered_where:?} offers no correlation_key scope"
        );
        let correlator = || nervix_models::CorrelatorName::parse("pair").assured("valid name");
        let correlation_key_input = "SHOW CORRELATOR pair STATE left WHERE correlation_key.";
        assert!(
            suggest_client_expectations(correlation_key_input, correlation_key_input.len())
                .contains(&CompletionExpectation::Semantic(
                    SemanticReference::StateTableCorrelationKeyField(correlator())
                )),
            "{correlation_key_input:?} should offer the correlator's key fields"
        );
        let mismatched = "SHOW CORRELATOR pair STATE left WHERE ordering_key.";
        assert!(
            !suggest_client_expectations(mismatched, mismatched.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::StateTableCorrelationKeyField(
                    correlator()
                ))
            ),
            "{mismatched:?} names a scope the table does not carry"
        );

        let proc_state_input = "SHOW WINDOW PROCESSOR latency STATE accumulators WHERE state.";
        assert!(
            suggest_client_expectations(proc_state_input, proc_state_input.len()).contains(
                &CompletionExpectation::Semantic(SemanticReference::StateTableColumn {
                    target: StateTableTarget::Processor(StateInspectedProcessor::WindowProcessor(
                        WindowProcessorName::parse("latency").assured("valid processor name"),
                    )),
                    table: FieldName::parse("accumulators").assured("valid table name"),
                })
            )
        );

        // FOR is refused on all six non-WASM SHOW ... STATE statements.
        for refused in [
            "SHOW RELAY events MATERIALIZED STATE FOR ALL BRANCHES;",
            "SHOW RELAY events MATERIALIZED STATE FOR UNPARAMETRIZED;",
            "SHOW RELAY events MATERIALIZED STATE FOR BRANCH KEY { tenant = 'acme' };",
            "SHOW DEDUPLICATOR seen STATE FOR ALL BRANCHES;",
            "SHOW REORDERER held STATE FOR ALL BRANCHES;",
            "SHOW CORRELATOR settle STATE FOR ALL BRANCHES;",
            "SHOW WINDOW PROCESSOR latency STATE FOR ALL BRANCHES;",
            "SHOW INFERENCER score STATE FOR ALL BRANCHES;",
        ] {
            assert!(
                parse_client_statement(refused).is_err(),
                "{refused:?} must be refused"
            );
        }
    }
}
