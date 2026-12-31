//! Shared emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** Kinded emitter heads, shared statement tails, ALTER operations and connector dispatch.
//! - **Depends on.** Shared parser clauses and each connector's declared entity Models.
//! - **Must not know.** Connector drivers, execution planning or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use std::borrow::Cow;

use chumsky::{error::LabelError, prelude::*, util::MaybeRef};
use delivery::{
    AcknowledgedPolicy, LostInFlightClause, acknowledged_policy, lost_in_flight_actions,
    request_policy, unconfirmed_policy,
};
use envelope::entity_envelope;
use meticulous::OptionExt as _;
use nervix_models::*;

use crate::{
    lexer::{Identifier, Token, Word},
    parser_support::*,
};

/// SHOW EMITTERS lists the configured emitters of the selected domain.
pub fn show_emitters_parser<'src>()
-> impl Parser<'src, &'src [Token], ShowEmitters, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Show, Identifier::Emitters)
        .to(ShowEmitters)
        .then_ignore(tok(Token::Semicolon).or_not())
}

// Typed constructors share lexical patterns; each entity's closed enum owns its mode set. Each
// policy reads `ON LOST IN FLIGHT` after its retry policy exactly where the entity declares that a
// transfer can break partway in that mode, and refuses it by name elsewhere.
macro_rules! broker_mode {
    ($Mode:ident, $Entity:ty) => {
        choice((
            unconfirmed_policy(LostInFlightClause::of::<$Entity>(
                EmitterPublishingModeKind::NoAck,
            ))
            .map(|retry_policy| $Mode::NoAck { retry_policy }),
            acknowledged_policy(LostInFlightClause::of::<$Entity>(
                EmitterPublishingModeKind::BrokerAck,
            ))
            .map(
                |AcknowledgedPolicy {
                     window,
                     ack_timeout,
                     retry_policy,
                 }| $Mode::Ack {
                    window,
                    ack_timeout,
                    retry_policy,
                },
            ),
        ))
        .boxed()
    };
}
macro_rules! unconfirmed_mode {
    ($Mode:ident, $Entity:ty) => {
        unconfirmed_policy(LostInFlightClause::of::<$Entity>(
            EmitterPublishingModeKind::NoAck,
        ))
        .map(|retry_policy| $Mode::NoAck { retry_policy })
        .boxed()
    };
}
macro_rules! request_mode {
    ($Mode:ident, $Entity:ty) => {
        request_policy(LostInFlightClause::of::<$Entity>(
            EmitterPublishingModeKind::RequestAck,
        ))
        .map(|retry_policy| $Mode::Ack { retry_policy })
        .boxed()
    };
}
/// An acknowledged mode whose kind, `$Kind`, is the one the entity's mode enum declares for its
/// `Ack` variant.
macro_rules! consumer_mode {
    ($Mode:ident, $Entity:ty, $Kind:ident) => {
        acknowledged_policy(LostInFlightClause::of::<$Entity>(
            EmitterPublishingModeKind::$Kind,
        ))
        .map(
            |AcknowledgedPolicy {
                 window,
                 ack_timeout,
                 retry_policy,
             }| $Mode::Ack {
                window,
                ack_timeout,
                retry_policy,
            },
        )
        .boxed()
    };
}

mod bigquery;
mod clickhouse;
mod client;
mod delivery;
mod elasticsearch;
mod envelope;
mod http;
mod iceberg;
mod kafka;
mod mongodb;
mod mqtt;
mod mysql;
mod nats;
mod otel;
mod postgres;
mod prometheus;
mod pulsar;
mod rabbitmq;
mod redis;
mod sentry;
mod snowflake;
mod sqs;
mod syslog;
mod zeromq;

#[cfg(test)]
mod kind_tests;

fn value_mapping_expression<'src>()
-> impl Parser<'src, &'src [Token], nervix_models::Expression, extra::Err<ParseError<'src>>> + Clone
{
    embedded_expression("value_expression")
}

fn value_mapping<'src>()
-> impl Parser<'src, &'src [Token], EmitterValueMapping, extra::Err<ParseError<'src>>> + Clone {
    string_lit()
        .labelled("column_name")
        .then_ignore(tok(Token::Eq))
        .then(value_mapping_expression())
        .map(|(column, expression)| EmitterValueMapping { column, expression })
}

fn value_mappings<'src>()
-> impl Parser<'src, &'src [Token], Vec<EmitterValueMapping>, extra::Err<ParseError<'src>>> + Clone
{
    value_mapping()
        .separated_by(tok(Token::Comma))
        .at_least(1)
        .allow_trailing()
        .collect::<Vec<_>>()
        .delimited_by(tok(Token::LBrace), tok(Token::RBrace))
}

/// The exact lower-case keyword token for one declared closed `VALUES` key.
fn declared_value_token(field: &ClosedValueField) -> Token {
    use meticulous::ResultExt as _;
    let iden = field
        .key
        .parse::<Identifier>()
        .assured("every declared closed VALUES key belongs to the shared token definition");
    Token::Word(Word::KnownWord {
        iden,
        raw: field.key.to_string(),
    })
}

/// `VALUES { <key> = <expression>, ... }` for an emitter entity whose connector declares a closed
/// set of lower-case `VALUES` keys. Each remaining key is offered as its exact lower-case token so
/// completion cannot repeat a key already written; an unknown, wrong-case, quoted, or repeated key
/// is refused at that token.
fn closed_value_mappings<'src>(
    declared: &'static [ClosedValueField],
) -> impl Parser<'src, &'src [Token], Vec<EmitterValueMapping>, extra::Err<ParseError<'src>>> + Clone
{
    let value = value_mapping_expression();
    custom(move |input| {
        let mut mappings: Vec<EmitterValueMapping> = Vec::with_capacity(declared.len());
        input.parse(tok(Token::LBrace))?;
        // Every entry consumes one distinct declared key, bounding the loop by `declared.len()`.
        loop {
            if let Some(Token::Word(Word::KnownWord { iden, raw })) = input.peek_ref()
                && declared.iter().any(|field| field.key == raw.as_str())
                && mappings.iter().any(|mapping| mapping.column == *raw)
            {
                let name = raw.clone();
                let token = Token::Word(Word::KnownWord {
                    iden: *iden,
                    raw: name.clone(),
                });
                return input.parse(just(token).try_map(move |_, span| {
                    Err(Rich::custom(span, format!("duplicate VALUES key '{name}'")))
                }));
            }
            let mut next: Vec<_> = declared
                .iter()
                .filter(|field| !mappings.iter().any(|mapping| mapping.column == field.key))
                .map(|field| {
                    just(declared_value_token(field))
                        .to(Some(field.key))
                        .boxed()
                })
                .collect();
            if !mappings.is_empty() {
                next.push(tok(Token::RBrace).to(None).boxed());
            }
            let Some(key) = input.parse(choice(next))? else {
                return Ok(mappings);
            };
            input.parse(tok(Token::Eq))?;
            let expression = input.parse(value.clone())?;
            mappings.push(EmitterValueMapping {
                column: key.to_owned(),
                expression,
            });
            let more = input.parse(choice((
                tok(Token::Comma).to(true),
                tok(Token::RBrace).to(false),
            )))?;
            if !more {
                return Ok(mappings);
            }
        }
    })
}

fn batch_clause<'src>()
-> impl Parser<'src, &'src [Token], EmitterBatchPolicy, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::Batch, Identifier::Max, Identifier::Messages)
        .ignore_then(u64_value("message_count").try_map(|value, span| {
            BatchMessageLimit::try_from(value)
                .map_err(|error| Rich::custom(span, error.to_string()))
        }))
        .then_ignore(kw_phrase2(Identifier::Max, Identifier::Size))
        .then(payload_size_lit("BATCH MAX SIZE"))
        .map(|(max_messages, max_size)| EmitterBatchPolicy {
            max_messages,
            max_size,
        })
        .boxed()
}

#[derive(Clone, Copy)]
enum ConflictVerb {
    DoNothing,
    DoUpdate,
}

fn conflict_target<'src>()
-> impl Parser<'src, &'src [Token], Vec<String>, extra::Err<ParseError<'src>>> + Clone {
    string_lit()
        .labelled("column_name")
        .separated_by(tok(Token::Comma))
        .at_least(1)
        .allow_trailing()
        .collect::<Vec<_>>()
        .delimited_by(tok(Token::LParen), tok(Token::RParen))
}

fn expected_label_error<'src>(
    label: &'static str,
    found: Option<MaybeRef<'src, Token>>,
    span: <&'src [Token] as chumsky::input::Input<'src>>::Span,
) -> ParseError<'src> {
    <ParseError<'src> as LabelError<
        'src,
        &'src [Token],
        chumsky::error::RichPattern<'src, Token>,
    >>::expected_found(
        [chumsky::error::RichPattern::Label(Cow::Borrowed(label))],
        found,
        span,
    )
}

fn on_conflict_phrase<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    whole_phrase(&[Identifier::On, Identifier::Conflict], "ON CONFLICT")
}

/// `ON LOST IN FLIGHT`, read as one unit where an alteration sets the action.
fn on_lost_in_flight_phrase<'src>()
-> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    whole_phrase(
        &[
            Identifier::On,
            Identifier::Lost,
            Identifier::In,
            Identifier::Flight,
        ],
        "ON LOST IN FLIGHT",
    )
}

/// Reads `words` as one unit labelled `label`. On any mismatch it consumes nothing and reports the
/// label at the phrase's first word, so an alternative that shares its first words, such as an
/// error arm after `SET ON`, keeps its own expectations, and completion offers the phrase as one
/// item.
fn whole_phrase<'src>(
    words: &'static [Identifier],
    label: &'static str,
) -> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    custom(move |inp| {
        let before = inp.save();
        let start = inp.cursor();
        let first = inp.next_maybe();
        let first_span = inp.span_since(&start);
        let Some(first_token) = first.as_deref() else {
            return Err(expected_label_error(label, first, first_span));
        };
        let (first_word, rest) = words
            .split_first()
            .assured("every phrase this parser reads names at least one word");
        let mut matched = first_token.is_keyword(*first_word);
        for word in rest {
            if !matched {
                break;
            }
            let next = inp.next_maybe();
            matched = next
                .as_deref()
                .is_some_and(|token: &Token| token.is_keyword(*word));
        }
        if matched {
            return Ok(());
        }
        inp.rewind(before);
        Err(expected_label_error(label, first, first_span))
    })
}

fn encode_using_clause<'src>()
-> impl Parser<'src, &'src [Token], CodecName, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Encode, Identifier::Using)
        .ignore_then(codec_for(CodecDirection::Encoding))
        .boxed()
}

/// `<count>` or `PER PARTITION`, the instances an `INSTANCES` clause or `SET INSTANCES` declares.
fn instances_form<'src>()
-> impl Parser<'src, &'src [Token], EmitterInstances, extra::Err<ParseError<'src>>> + Clone {
    choice((
        kw_phrase2(Identifier::Per, Identifier::Partition).to(EmitterInstances::PerPartition),
        nonzero_u64_value("instance_count", "instances must be greater than 0")
            .map(EmitterInstances::Count),
    ))
    .boxed()
}

/// The optional `INSTANCES` clause after an emitter's inputs, where its entity runs more than one
/// instance; [`EmitterInstances::ONE`] where the statement writes none. An entity that runs one
/// instance refuses the clause with its declared reason.
fn instances_clause<'src, S>()
-> Boxed<'src, 'src, &'src [Token], EmitterInstances, extra::Err<ParseError<'src>>>
where
    S: EmitterEntityModel + 'src,
{
    match EmitterEntityCapabilities::of(S::KIND)
        .instancing
        .refusal(S::KIND)
    {
        None => kw(Identifier::Instances)
            .ignore_then(instances_form())
            .or_not()
            .map(|instances| instances.unwrap_or(EmitterInstances::ONE))
            .boxed(),
        Some(refusal) => refused_words(&[Identifier::Instances], refusal)
            .to(EmitterInstances::ONE)
            .boxed(),
    }
}

/// Consumes nothing and succeeds unless the next words are exactly `words`, which it refuses with
/// `refusal`. The refusal is a custom error recorded where this parser starts, so it wins over
/// the other alternatives failing on the same word, and it never adds an expectation completion
/// would offer: an entity that runs one instance neither offers `INSTANCES` nor accepts it, and
/// one whose transfers cannot break partway neither offers `ON LOST IN FLIGHT` nor accepts it.
fn refused_words<'src, R>(
    words: &'static [Identifier],
    refusal: R,
) -> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone
where
    R: std::fmt::Display + Clone + 'src,
{
    custom(move |inp| {
        let before = inp.save();
        let start = inp.cursor();
        for word in words {
            let next = inp.next_maybe();
            let matched = next
                .as_deref()
                .is_some_and(|token: &Token| token.is_keyword(*word));
            if !matched {
                inp.rewind(before);
                return Ok(());
            }
        }
        let span = inp.span_since(&start);
        inp.rewind(before);
        Err(Rich::custom(span, refusal.to_string()))
    })
}
/// A complete body of one statically selected emitter entity. The statement converts the
/// concrete entity into the public union exactly once, after its kinded head has parsed.
struct ParsedDestination<S> {
    destination: S,
    body: EmitterBody,
    envelope: EmitterEnvelope,
    construction: Option<RouteConstruction>,
    batch: Option<EmitterBatchPolicy>,
}

/// The enclosing statement determines where a construction's comma-separated lists end.
#[derive(Clone, Copy)]
enum EmitterContext {
    Create,
    Alter,
}

impl EmitterContext {
    fn construction<'src>(
        self,
    ) -> Boxed<'src, 'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> {
        match self {
            Self::Create => route_construction().boxed(),
            Self::Alter => alter_route_construction().boxed(),
        }
    }

    fn bodyless_construction<'src>(
        self,
    ) -> Boxed<'src, 'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> {
        match self {
            Self::Create => bodyless_route_construction().boxed(),
            Self::Alter => bodyless_alter_route_construction().boxed(),
        }
    }
}

fn encoded_destination<'src, S, P>(
    context: EmitterContext,
    definition: P,
) -> impl Parser<'src, &'src [Token], ParsedDestination<S>, extra::Err<ParseError<'src>>> + Clone
where
    S: EmitterEntityModel + Clone + 'src,
    P: Parser<'src, &'src [Token], S, extra::Err<ParseError<'src>>> + Clone + 'src,
{
    definition
        .then(encode_using_clause())
        .then(entity_envelope::<S>())
        .then(context.construction().or_not())
        .map(
            |(((destination, codec), envelope), construction)| ParsedDestination {
                destination,
                body: EmitterBody::Codec { codec },
                envelope,
                construction,
                batch: None,
            },
        )
        .boxed()
}

fn values_destination<'src, S, P>(
    definition: P,
) -> impl Parser<'src, &'src [Token], ParsedDestination<S>, extra::Err<ParseError<'src>>> + Clone
where
    S: EmitterEntityModel + Clone + 'src,
    P: Parser<'src, &'src [Token], S, extra::Err<ParseError<'src>>> + Clone + 'src,
{
    definition
        .then(entity_envelope::<S>())
        .then(where_only_route_construction().or_not())
        .map(
            |((destination, envelope), construction)| ParsedDestination {
                destination,
                body: EmitterBody::Values,
                envelope,
                construction,
                batch: None,
            },
        )
        .boxed()
}

fn head<'src>(
    kind: EmitterEntityKind,
) -> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    connector_entity_head(kind.connector(), kind.entity_keyword(), Identifier::Emitter)
}

pub(crate) fn head_kind<'src>()
-> impl Parser<'src, &'src [Token], EmitterEntityKind, extra::Err<ParseError<'src>>> + Clone {
    let heads = EmitterEntityKind::all()
        .map(|kind| head(kind).to(kind).boxed())
        .collect::<Vec<_>>();
    choice(heads).boxed()
}

fn with_batch<'src, S, P>(
    definition: P,
) -> Boxed<'src, 'src, &'src [Token], ParsedDestination<S>, extra::Err<ParseError<'src>>>
where
    S: EmitterEntityModel + Clone + 'src,
    P: Parser<'src, &'src [Token], ParsedDestination<S>, extra::Err<ParseError<'src>>>
        + Clone
        + 'src,
{
    match EmitterEntityCapabilities::of(S::KIND).batch {
        EmitterBatchLegality::Required { .. } => definition
            .then(batch_clause())
            .map(|(destination, batch)| ParsedDestination {
                batch: Some(batch),
                ..destination
            })
            .boxed(),
        EmitterBatchLegality::Optional { .. } => definition
            .then(batch_clause().or_not())
            .map(|(destination, batch)| ParsedDestination {
                batch,
                ..destination
            })
            .boxed(),
        EmitterBatchLegality::Unavailable { .. } => definition.boxed(),
    }
}

struct DeclaredEmitter {
    name: EmitterName,
    from: ProcessorInputs,
    instances: EmitterInstances,
    mode: AckMode,
    materialized_state: Vec<MaterializedStateDependency>,
    memory_request: Option<MemoryRequest>,
    destination: ParsedDestination<EmitterEntity>,
}

fn creation<'src, S, P>(
    definition: P,
) -> impl Parser<'src, &'src [Token], DeclaredEmitter, extra::Err<ParseError<'src>>> + Clone
where
    S: EmitterEntityModel + Into<EmitterEntity> + Clone + 'src,
    P: Parser<'src, &'src [Token], ParsedDestination<S>, extra::Err<ParseError<'src>>>
        + Clone
        + 'src,
{
    head(S::KIND)
        .ignore_then(emitter_name())
        .then_ignore(kw(Identifier::From))
        .then(from_relay_clauses())
        .then(instances_clause::<S>())
        .then(ack_mode().or_not())
        .then(materialized_state_dependencies())
        .then(memory_request())
        .then_ignore(kw(Identifier::To))
        .then(with_batch::<S, _>(definition))
        .map(
            |(
                (((((name, from), instances), mode), materialized_state), memory_request),
                parsed,
            )| DeclaredEmitter {
                name,
                from,
                instances,
                mode: mode.unwrap_or_default(),
                materialized_state,
                memory_request,
                destination: ParsedDestination {
                    destination: parsed.destination.into(),
                    body: parsed.body,
                    envelope: parsed.envelope,
                    construction: parsed.construction,
                    batch: parsed.batch,
                },
            },
        )
        .boxed()
}

pub fn create_emitter_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateEmitter>, extra::Err<ParseError<'src>>> + Clone
{
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then(declared_creation())
            .then(flush_each())
            .then(error_arms())
            .map(|(((if_not_exists, declared), flush_policy), error_arms)| {
                let parsed = declared.destination;
                CreateStatement::new(
                    CreateEmitter {
                        labels: Default::default(),
                        memory_request: declared.memory_request,
                        instances: declared.instances,
                        name: declared.name,
                        from: declared.from,
                        materialized_state: declared.materialized_state,
                        connector: Box::new(parsed.destination),
                        body: parsed.body,
                        envelope: Box::new(parsed.envelope),
                        batch: parsed.batch,
                        construction: parsed.construction.unwrap_or_default(),
                        mode: declared.mode,
                        flush_policy,
                        error_arms,
                    },
                    if_not_exists,
                )
            })
            .boxed()
    })
}

fn alteration<'src, S, P, C>(
    definition: P,
    change: C,
) -> impl Parser<'src, &'src [Token], AlterEmitter, extra::Err<ParseError<'src>>> + Clone
where
    S: EmitterEntityModel + Into<EmitterEntity> + Clone + 'src,
    S::Change: Into<EmitterChange> + 'src,
    P: Parser<'src, &'src [Token], ParsedDestination<S>, extra::Err<ParseError<'src>>>
        + Clone
        + 'src,
    C: Parser<'src, &'src [Token], S::Change, extra::Err<ParseError<'src>>> + Clone + 'src,
{
    head(S::KIND)
        .ignore_then(emitter_ref())
        .then(
            operation::<S, _, _>(definition, change)
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .map(|(emitter, operations)| AlterEmitter {
            emitter,
            kind: S::KIND,
            operations,
        })
        .boxed()
}

pub fn alter_emitter_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterEmitter, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Alter)
        .ignore_then(declared_alteration())
        .then_ignore(tok(Token::Semicolon).or_not())
        .boxed()
}

/// A parser of one `ALTER EMITTER` operation.
type Operation<'src> =
    Boxed<'src, 'src, &'src [Token], AlterEmitterOperation, extra::Err<ParseError<'src>>>;

/// One operation of an `ALTER` of an emitter of `S`: those every emitter accepts, the entity's own
/// changes `change` reads, `SET TO` with the complete body `definition` reads, and those the
/// entity's declaration admits.
fn operation<'src, S, P, C>(definition: P, change: C) -> Operation<'src>
where
    S: EmitterEntityModel + Into<EmitterEntity> + Clone + 'src,
    S::Change: Into<EmitterChange> + 'src,
    P: Parser<'src, &'src [Token], ParsedDestination<S>, extra::Err<ParseError<'src>>>
        + Clone
        + 'src,
    C: Parser<'src, &'src [Token], S::Change, extra::Err<ParseError<'src>>> + Clone + 'src,
{
    let set_to = kw_phrase2(Identifier::Set, Identifier::To)
        .ignore_then(definition)
        .map(|parsed| AlterEmitterOperation::SetTo {
            destination: Box::new(parsed.destination.into()),
            body: parsed.body,
            envelope: Box::new(parsed.envelope),
            construction: parsed.construction,
        })
        .boxed();
    let entity_change = change
        .map(|change| AlterEmitterOperation::Change {
            change: change.into(),
        })
        .boxed();
    let mut choices = input_operations();
    choices.push(set_to);
    choices.push(entity_change);
    choices.extend(delivery_operations());
    choices.extend(declared_operations(S::KIND));
    choice(choices).boxed()
}

/// `ADD FROM`, `DROP FROM` and `ALTER FROM`: the relays an emitter reads and how it filters each.
fn input_operations<'src>() -> Vec<Operation<'src>> {
    let add_from = kw_phrase2(Identifier::Add, Identifier::From)
        .ignore_then(relay_ref())
        .then(where_expression().or_not())
        .map(|(relay, where_clause)| AlterEmitterOperation::AddFrom {
            relay,
            where_clause,
        });
    let drop_from = kw_phrase2(Identifier::Drop, Identifier::From)
        .ignore_then(relay_ref())
        .map(|relay| AlterEmitterOperation::DropFrom { relay });
    let alter_from = kw_phrase2(Identifier::Alter, Identifier::From)
        .ignore_then(relay_ref())
        .then(choice((
            kw(Identifier::Set)
                .ignore_then(where_expression())
                .map(Some),
            kw_phrase2(Identifier::Drop, Identifier::Where).to(None),
        )))
        .map(|(relay, clause)| match clause {
            Some(where_clause) => AlterEmitterOperation::AlterFromSetWhere {
                relay,
                where_clause,
            },
            None => AlterEmitterOperation::AlterFromDropWhere { relay },
        });
    vec![add_from.boxed(), drop_from.boxed(), alter_from.boxed()]
}

/// The operations every emitter accepts on how it collects, attaches and flushes, on what it does
/// with the errors of its rows, and on the memory it is planned with.
fn delivery_operations<'src>() -> Vec<Operation<'src>> {
    let set_collect = kw(Identifier::Set)
        .ignore_then(collect_for())
        .map(|policy| AlterEmitterOperation::SetCollect { policy });
    let drop_collect =
        kw_phrase2(Identifier::Drop, Identifier::Collect).to(AlterEmitterOperation::DropCollect);
    let set_attachment = kw(Identifier::Set)
        .ignore_then(ack_mode())
        .map(|mode| AlterEmitterOperation::SetAttachment { mode });
    let set_flush = kw(Identifier::Set)
        .ignore_then(flush_each())
        .map(|flush_policy| AlterEmitterOperation::SetFlush { flush_policy });
    let alter_error_arms = error_arms_alteration()
        .map(|alteration| AlterEmitterOperation::AlterErrorArms { alteration });
    let alter_memory_request = memory_request_alteration()
        .map(|alteration| AlterEmitterOperation::AlterMemoryRequest { alteration });
    vec![
        set_collect.boxed(),
        drop_collect.boxed(),
        set_attachment.boxed(),
        set_flush.boxed(),
        alter_error_arms.boxed(),
        alter_memory_request.boxed(),
    ]
}

/// The operations an emitter of `kind` accepts because its declaration admits them: its client,
/// its codec, its batching, the clauses and properties of its envelope, and as much of its
/// construction as its body form lets it write.
/// `SET <leading> <words>`, which the entity refuses with `refusal`. The refusal starts at the
/// first of `words`, after `SET` and the `leading` words another `SET` operation also reads, so
/// every other `SET` operation fails on that word or before it: the merged error is the entity's
/// reason, and completion never offers `words`.
fn refused_set<'src, R>(
    leading: &'static [Identifier],
    words: &'static [Identifier],
    refusal: R,
) -> Operation<'src>
where
    R: std::fmt::Display + Clone + 'src,
{
    let mut head = kw(Identifier::Set).boxed();
    for word in leading {
        head = head.ignore_then(kw(*word)).boxed();
    }
    head.ignore_then(refused_words(words, refusal))
        .ignore_then(empty().try_map(|(), span| {
            Err(<ParseError<'src> as LabelError<
                'src,
                &'src [Token],
                chumsky::error::RichPattern<'src, Token>,
            >>::expected_found(
                [chumsky::error::RichPattern::SomethingElse],
                None,
                span,
            ))
        }))
        .boxed()
}

fn declared_operations<'src>(kind: EmitterEntityKind) -> Vec<Operation<'src>> {
    let capabilities = EmitterEntityCapabilities::of(kind);
    let mut choices = Vec::new();
    match capabilities.instancing.refusal(kind) {
        None => choices.push(
            kw_phrase2(Identifier::Set, Identifier::Instances)
                .ignore_then(instances_form())
                .map(|instances| AlterEmitterOperation::SetInstances { instances })
                .boxed(),
        ),
        Some(refusal) => choices.push(refused_set(&[], &[Identifier::Instances], refusal)),
    }
    match capabilities.lost_in_flight.alteration_refusal(kind) {
        None => choices.push(
            kw(Identifier::Set)
                .ignore_then(on_lost_in_flight_phrase())
                .ignore_then(lost_in_flight_actions())
                .map(|action| AlterEmitterOperation::SetLostInFlight { action })
                .boxed(),
        ),
        // An error arm's `SET ON <class>` also reads `ON`, so the refusal starts at `LOST`.
        Some(refusal) => choices.push(refused_set(&[Identifier::On], &[Identifier::Lost], refusal)),
    }
    if let EmitterReferenceKind::Client(_) | EmitterReferenceKind::StorageClient(_) =
        capabilities.reference
    {
        choices.push(
            kw_phrase2(Identifier::Set, Identifier::Client)
                .ignore_then(client_ref())
                .map(|client| AlterEmitterOperation::SetClient { client })
                .boxed(),
        );
    }
    if let EmitterBodyForm::Codec | EmitterBodyForm::CodecOrWithoutBody = capabilities.body {
        choices.push(
            kw(Identifier::Set)
                .ignore_then(encode_using_clause())
                .map(|codec| AlterEmitterOperation::SetEncodeUsing { codec })
                .boxed(),
        );
        choices.push(
            kw_phrase2(Identifier::Drop, Identifier::Encode)
                .to(AlterEmitterOperation::DropEncode)
                .boxed(),
        );
    }
    if !matches!(capabilities.batch, EmitterBatchLegality::Unavailable { .. }) {
        choices.push(
            kw(Identifier::Set)
                .ignore_then(batch_clause())
                .map(|policy| AlterEmitterOperation::SetBatch { policy })
                .boxed(),
        );
        choices.push(
            kw_phrase2(Identifier::Drop, Identifier::Batch)
                .to(AlterEmitterOperation::DropBatch)
                .boxed(),
        );
    }
    choices.extend(envelope::alterations(kind, &capabilities));
    let changes = match capabilities.body {
        EmitterBodyForm::Values => ConstructionChanges::FilterOnly,
        EmitterBodyForm::Codec | EmitterBodyForm::CodecOrWithoutBody | EmitterBodyForm::Native => {
            ConstructionChanges::Every
        }
    };
    choices.push(
        construction_alteration(changes)
            .map(|alteration| AlterEmitterOperation::Construction { alteration })
            .boxed(),
    );
    choices
}

fn declared_creation<'src>()
-> impl Parser<'src, &'src [Token], DeclaredEmitter, extra::Err<ParseError<'src>>> + Clone {
    boxed_choice!(
        creation::<ClientConsumerEmitter, _>(client::consumer_body(EmitterContext::Create)),
        creation::<HttpRequestEmitter, _>(http::request_body(EmitterContext::Create)),
        creation::<KafkaTopicEmitter, _>(kafka::topic_body(EmitterContext::Create)),
        creation::<PulsarTopicEmitter, _>(pulsar::topic_body(EmitterContext::Create)),
        creation::<RabbitMqQueueEmitter, _>(rabbitmq::queue_body(EmitterContext::Create)),
        creation::<RabbitMqExchangeEmitter, _>(rabbitmq::exchange_body(EmitterContext::Create)),
        creation::<RedisPubSubEmitter, _>(redis::pubsub_body(EmitterContext::Create)),
        creation::<MqttTopicEmitter, _>(mqtt::topic_body(EmitterContext::Create)),
        creation::<NatsSubjectEmitter, _>(nats::subject_body(EmitterContext::Create)),
        creation::<NatsStreamEmitter, _>(nats::stream_body(EmitterContext::Create)),
        creation::<ZeroMqPushEmitter, _>(zeromq::push_body(EmitterContext::Create)),
        creation::<SqsQueueEmitter, _>(sqs::queue_body(EmitterContext::Create)),
        creation::<SentryEventEmitter, _>(sentry::event_body(EmitterContext::Create)),
        creation::<SyslogCollectorEmitter, _>(syslog::collector_body(EmitterContext::Create)),
        creation::<OtelLogsEmitter, _>(otel::logs_body()),
        creation::<OtelTracesEmitter, _>(otel::traces_body()),
        creation::<OtelMetricsEmitter, _>(otel::metrics_body()),
        creation::<ClickHouseTableEmitter, _>(clickhouse::table_body()),
        creation::<BigQueryTableEmitter, _>(bigquery::table_body()),
        creation::<ElasticsearchIndexEmitter, _>(elasticsearch::index_body()),
        creation::<ElasticsearchDataStreamEmitter, _>(elasticsearch::data_stream_body()),
        creation::<PostgresTableEmitter, _>(postgres::table_body()),
        creation::<MySqlTableEmitter, _>(mysql::table_body()),
        creation::<MongoDbCollectionEmitter, _>(mongodb::collection_body()),
        creation::<SnowflakeTableEmitter, _>(snowflake::table_body()),
        creation::<IcebergTableEmitter, _>(iceberg::table_body()),
        creation::<PrometheusExpositionEmitter, _>(prometheus::exposition_body())
    )
}
fn declared_alteration<'src>()
-> impl Parser<'src, &'src [Token], AlterEmitter, extra::Err<ParseError<'src>>> + Clone {
    boxed_choice!(
        alteration::<ClientConsumerEmitter, _, _>(
            client::consumer_body(EmitterContext::Alter),
            client::change()
        ),
        alteration::<HttpRequestEmitter, _, _>(
            http::request_body(EmitterContext::Alter),
            http::change()
        ),
        alteration::<KafkaTopicEmitter, _, _>(
            kafka::topic_body(EmitterContext::Alter),
            kafka::change()
        ),
        alteration::<PulsarTopicEmitter, _, _>(
            pulsar::topic_body(EmitterContext::Alter),
            pulsar::change()
        ),
        alteration::<RabbitMqQueueEmitter, _, _>(
            rabbitmq::queue_body(EmitterContext::Alter),
            rabbitmq::queue_change()
        ),
        alteration::<RabbitMqExchangeEmitter, _, _>(
            rabbitmq::exchange_body(EmitterContext::Alter),
            rabbitmq::exchange_change()
        ),
        alteration::<RedisPubSubEmitter, _, _>(
            redis::pubsub_body(EmitterContext::Alter),
            redis::change()
        ),
        alteration::<MqttTopicEmitter, _, _>(
            mqtt::topic_body(EmitterContext::Alter),
            mqtt::change()
        ),
        alteration::<NatsSubjectEmitter, _, _>(
            nats::subject_body(EmitterContext::Alter),
            nats::subject_change()
        ),
        alteration::<NatsStreamEmitter, _, _>(
            nats::stream_body(EmitterContext::Alter),
            nats::stream_change()
        ),
        alteration::<ZeroMqPushEmitter, _, _>(
            zeromq::push_body(EmitterContext::Alter),
            zeromq::change()
        ),
        alteration::<SqsQueueEmitter, _, _>(sqs::queue_body(EmitterContext::Alter), sqs::change()),
        alteration::<SentryEventEmitter, _, _>(
            sentry::event_body(EmitterContext::Alter),
            sentry::change()
        ),
        alteration::<SyslogCollectorEmitter, _, _>(
            syslog::collector_body(EmitterContext::Alter),
            syslog::change()
        ),
        alteration::<OtelLogsEmitter, _, _>(otel::logs_body(), otel::logs_change()),
        alteration::<OtelTracesEmitter, _, _>(otel::traces_body(), otel::traces_change()),
        alteration::<OtelMetricsEmitter, _, _>(otel::metrics_body(), otel::metrics_change()),
        alteration::<ClickHouseTableEmitter, _, _>(clickhouse::table_body(), clickhouse::change()),
        alteration::<BigQueryTableEmitter, _, _>(bigquery::table_body(), bigquery::change()),
        alteration::<ElasticsearchIndexEmitter, _, _>(
            elasticsearch::index_body(),
            elasticsearch::change()
        ),
        alteration::<ElasticsearchDataStreamEmitter, _, _>(
            elasticsearch::data_stream_body(),
            elasticsearch::data_stream_change()
        ),
        alteration::<PostgresTableEmitter, _, _>(postgres::table_body(), postgres::change()),
        alteration::<MySqlTableEmitter, _, _>(mysql::table_body(), mysql::change()),
        alteration::<MongoDbCollectionEmitter, _, _>(mongodb::collection_body(), mongodb::change()),
        alteration::<SnowflakeTableEmitter, _, _>(snowflake::table_body(), snowflake::change()),
        alteration::<IcebergTableEmitter, _, _>(iceberg::table_body(), iceberg::change()),
        alteration::<PrometheusExpositionEmitter, _, _>(
            prometheus::exposition_body(),
            prometheus::change()
        )
    )
}

pub fn parse_create_emitter_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateEmitter>, Vec<ParseError<'_>>> {
    let out = create_emitter_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_emitter_tokens(tokens: &[Token]) -> Result<AlterEmitter, Vec<ParseError<'_>>> {
    let out = alter_emitter_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_emitter(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateEmitter>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_emitter_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_emitter(input: &str) -> error_stack::Result<AlterEmitter, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_emitter_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_emitter(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_emitter_parser())
}

pub fn suggest_alter_emitter(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_emitter_parser())
}

#[cfg(test)]
mod conformance_tests;

#[cfg(test)]
mod instances_tests;
#[cfg(test)]
mod lost_in_flight_tests;
#[cfg(test)]
mod tests;
