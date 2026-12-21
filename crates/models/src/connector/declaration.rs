//! The shapes in which an entity declares what a statement can say about it, on either side.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The declaration of the name that locates an entity, of the options a statement
//!   writes for it with their values and choices, of the option choices a mode needs written
//!   beside it, of the envelope clauses and properties an emitter can set, of the codes an
//!   emitter's outside system answers with and their outcomes, and the capabilities a statement can make an entity
//!   exercise at run time, which a scenario observes.
//! - **Depends on.** The connector kinds and the schema types a declared value has.
//! - **Must not know.** Any one connector or entity, the grammar that spells a declaration, or how
//!   a host executes what an entity declares.
//!
//! Each connector's module writes its entities' declarations in these shapes, and every layer
//! reads them from there: the grammar its labels, generated statements its examples, the registry
//! its rules, documentation all of it. An example is a complete clause written as a statement
//! writes it, so documentation shows it and generated conformance tests parse it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt::{Display, Formatter};

use strum::EnumIter;

mod events;
pub use events::{ConnectorEvent, DeclaredEvents};

use crate::{
    ConnectorKind, DeadlineKey, DeclaredBounds, EmitterPublishingModeKind, EndpointPauseResponse,
    IngestDeliveryKind, ParseAsType,
};

/// What completion and documentation say about the external names of one kind, which a
/// statement writes as string literals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternalNameDeclaration {
    /// The label completion offers where a name of this kind is expected, such as `kafka_topic`.
    pub label: &'static str,
    /// One name its rule admits, which documentation and generated statements write.
    pub example: &'static str,
}

/// An external name type: text an external system names an entity by, checked by its rule.
///
/// `external_names!` implements it for every name type it declares, so the grammar reads a
/// name's label from the type it constructs rather than restating it.
pub trait ExternalName: Clone + 'static {
    const DECLARATION: ExternalNameDeclaration;

    /// Checks `raw` against this kind's rule and keeps it exactly as written.
    fn parse(raw: &str) -> error_stack::Result<Self, crate::ExternalNameError>;
}

/// How a statement writes the name that locates an entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocatorName {
    /// A string literal the entity's external-name rule checks, which a connector sends exactly
    /// as written.
    External(ExternalNameDeclaration),
    /// Words a statement writes unquoted, as the entity's grammar reads them, which completion
    /// offers under `label`.
    Unquoted { label: &'static str },
}

/// The name that locates what an entity reads or writes, and the keywords a statement writes
/// before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocatorDeclaration {
    /// The keywords that open the locator, such as `TOPIC` or `INSERT TO TABLE`.
    pub keywords: &'static str,
    pub name: LocatorName,
}

impl LocatorDeclaration {
    /// The locator written in full, as documentation and generated statements write it.
    pub fn example(&self) -> String {
        match self.name {
            LocatorName::External(name) => format!("{} '{}'", self.keywords, name.example),
            LocatorName::Unquoted { .. } => format!("{} {}", self.keywords, UNQUOTED_EXAMPLE),
        }
    }
}

/// The word documentation and generated statements write where an unquoted name locates an
/// entity.
const UNQUOTED_EXAMPLE: &str = "orders";

/// The type of the value a statement writes after an option's keywords.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionValue {
    /// A whole count greater than zero.
    Count,
    /// A duration literal.
    Duration,
    /// A string literal Nervix passes on as written, such as a PromQL query or a location.
    Text,
    /// A string literal an external system names something by, checked by its rule.
    Name(ExternalNameDeclaration),
    /// An expression evaluated for every record.
    Expression,
    /// `{ '<name>' = <expression>, … }`: named expressions.
    Mapping,
    /// `{ '<name>' = '<value>' | CLIENT SECRET '<key>', … }`: named string literals, or the secret
    /// keys of the client that read them.
    RequestHeaders,
    /// A configured client of one connector.
    Client(ConnectorKind),
    /// A clause of several parts, as the option's example writes them.
    Clause,
    /// A byte size: a whole number greater than zero followed by its unit, such as `16MiB`.
    Size,
    /// `ON RESPONSE <statuses> <outcome> … ON RESPONSE ANY <outcome>`: the ordered arms that say
    /// what each answer of an HTTP service means, the last one naming every other status.
    ResponseArms,
    /// `RESPONSE FORMAT <format> … ON RESPONSE <statuses> WHERE JAQ '<matcher>' <outcome> … ON
    /// RESPONSE ANY <outcome>`: such arms, of which some also test the answer's body. This is the one
    /// value a statement opens before its option's keywords, with the clauses that say how the arms
    /// read a body.
    ResponseBodyArms,
}

/// One choice an option offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OptionChoice {
    /// What names the choice: its keywords, the literal it writes, or the kind of value it takes
    /// in angle brackets. A requirement and a capability name the choice by it.
    pub name: &'static str,
    /// The value a statement writes with the choice, where it takes one: after the choice's own
    /// words, or before or among them where the example writes it there.
    pub value: Option<OptionValue>,
    /// The option written in full with this choice, its keywords included.
    pub example: &'static str,
}

/// How an option is written after its keywords.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionForm {
    /// One value of a type, as `example` writes the option in full.
    Value {
        value: OptionValue,
        example: &'static str,
    },
    /// One of a closed set of choices.
    Choice(&'static [OptionChoice]),
}

/// Whether a statement may leave an option out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionPresence {
    /// Every statement writes the option.
    Required,
    /// A statement may leave the option out. `default` names the choice or the value that holds
    /// then, for an option that has one; without one, leaving the option out turns off what it
    /// configures.
    Optional { default: Option<&'static str> },
}

/// One option a statement writes for an entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OptionDeclaration {
    /// The keywords that open the option, such as `OFFSET BY` or `INSTANCES`.
    pub keywords: &'static str,
    pub presence: OptionPresence,
    pub form: OptionForm,
}

impl OptionDeclaration {
    /// Independent consumers by count, which compete for the same source: what an entity whose
    /// transport keeps no partitions offers.
    pub const INSTANCES: Self = Self {
        keywords: "INSTANCES",
        presence: OptionPresence::Optional { default: Some("1") },
        form: OptionForm::Choice(&[Self::INSTANCE_COUNT]),
    };

    /// Independent consumers by count, or one consumer for each constructed parametrizer partition
    /// with the transport's partitions dealt among them: what an entity whose transport keeps
    /// partitions offers.
    pub const TRANSPORT_PARTITION_INSTANCES: Self = Self {
        keywords: "INSTANCES",
        presence: OptionPresence::Optional { default: Some("1") },
        form: OptionForm::Choice(&[
            Self::INSTANCE_COUNT,
            OptionChoice {
                name: crate::IngestorInstances::PerTransportPartition.choice(),
                value: None,
                example: "INSTANCES PER TRANSPORT PARTITION",
            },
        ]),
    };

    /// `INSTANCES <count>`: a positive count of independent consumers.
    const INSTANCE_COUNT: OptionChoice = OptionChoice {
        name: "<count>",
        value: Some(OptionValue::Count),
        example: "INSTANCES 2",
    };

    /// `EVERY <duration>`: the domain-time cadence on which a polled ingestor reads.
    pub const EVERY: Self = Self {
        keywords: "EVERY",
        presence: OptionPresence::Required,
        form: OptionForm::Value {
            value: OptionValue::Duration,
            example: "EVERY 1s",
        },
    };

    /// This option, written by every statement.
    pub const fn required(self) -> Self {
        Self {
            presence: OptionPresence::Required,
            ..self
        }
    }

    /// The option written in full: once for an option that takes a value, once per choice for
    /// one that offers choices.
    pub fn examples(&self) -> Vec<&'static str> {
        match self.form {
            OptionForm::Value { example, .. } => vec![example],
            OptionForm::Choice(choices) => choices.iter().map(|choice| choice.example).collect(),
        }
    }

    /// The choice named `name`, for an option that offers it.
    ///
    /// An option offers a handful of choices, all declared in the option's own constant, so
    /// scanning them is bounded by the declaration rather than by any statement.
    pub fn choice(&self, name: &str) -> Option<&'static OptionChoice> {
        let OptionForm::Choice(choices) = self.form else {
            return None;
        };
        choices.iter().find(|choice| choice.name == name)
    }

    pub fn is_required(&self) -> bool {
        self.presence == OptionPresence::Required
    }
}

/// The choices of one of an entity's options of which a mode needs one written beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChoiceRequirement {
    /// The keywords of the option.
    pub option: &'static str,
    /// The names of the choices that meet the requirement, in the order the option declares them.
    /// A statement makes one of them.
    pub choices: &'static [&'static str],
}

impl ChoiceRequirement {
    /// Whether the choice named `chosen` meets this requirement.
    ///
    /// A requirement names a handful of the choices its option declares in one constant, so the
    /// scan is bounded by the declaration rather than by any statement.
    pub fn accepts(&self, chosen: &str) -> bool {
        self.choices.contains(&chosen)
    }

    /// Whether a statement makes one of the choices this requirement accepts, where `chosen` names
    /// the choice it makes for an option by the option's keywords.
    fn met_by(&self, chosen: &dyn Fn(&str) -> Option<&'static str>) -> bool {
        let Some(choice) = chosen(self.option) else {
            return false;
        };
        self.accepts(choice)
    }

    /// Whether a statement meets every one of `requirements`, where `chosen` names the choice it
    /// makes for an option by the option's keywords.
    pub fn all_met(requirements: &[Self], chosen: &dyn Fn(&str) -> Option<&'static str>) -> bool {
        requirements
            .iter()
            .all(|requirement| requirement.met_by(chosen))
    }

    /// The option with the choices that meet the requirement, as a statement writes them, such as
    /// `QOS 1 or 2`.
    pub fn phrase(&self) -> String {
        format!("{} {}", self.option, self.choices.join(" or "))
    }

    /// Every requirement of `requirements`, as a statement meets them together, such as
    /// `SESSION PERSISTENT and QOS 1 or 2`.
    pub fn conjunction(requirements: &[Self]) -> String {
        let phrases: Vec<String> = requirements.iter().map(Self::phrase).collect();
        phrases.join(" and ")
    }
}

/// The choice a statement makes for one declared option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrittenChoice {
    /// The keywords of the option.
    pub option: &'static str,
    /// The name of the choice the statement makes, where its body answers for the option.
    pub choice: Option<&'static str>,
}

impl WrittenChoice {
    /// The choice a statement makes for each option `requirements` name, in their order, where
    /// `chosen` names the choice it makes for an option by the option's keywords.
    pub(crate) fn of(
        requirements: &[ChoiceRequirement],
        chosen: &dyn Fn(&str) -> Option<&'static str>,
    ) -> Vec<Self> {
        let mut written = Vec::with_capacity(requirements.len());
        for requirement in requirements {
            written.push(Self {
                option: requirement.option,
                choice: chosen(requirement.option),
            });
        }
        written
    }

    /// Every choice of `written`, as a statement writes them together, such as
    /// `SESSION CLEAN and QOS 0`.
    pub(crate) fn conjunction(written: &[Self]) -> String {
        let phrases: Vec<String> = written.iter().map(ToString::to_string).collect();
        phrases.join(" and ")
    }
}

/// A choice is written as its option's keywords, then the choice's own name.
impl Display for WrittenChoice {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self.choice {
            Some(choice) => write!(f, "{} {choice}", self.option),
            None => write!(f, "no {}", self.option),
        }
    }
}

/// A clause an emitter writes to set what its transport carries beside each payload.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    EnumIter,
    serde::Serialize,
    serde::Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum EnvelopeClauseKind {
    Key,
    PartitionFromBranch,
    Persistent,
    Mandatory,
    Retain,
    Timestamp,
    DeliverAfter,
    Delay,
    ReplyTo,
    MessageId,
    DeduplicationId,
}

impl EnvelopeClauseKind {
    /// The keywords that open the clause.
    pub const fn keywords(self) -> &'static str {
        match self {
            Self::Key => "KEY",
            Self::PartitionFromBranch => "PARTITION FROM BRANCH",
            Self::Persistent => "PERSISTENT",
            Self::Mandatory => "MANDATORY",
            Self::Retain => "RETAIN",
            Self::Timestamp => "TIMESTAMP",
            Self::DeliverAfter => "DELIVER AFTER",
            Self::Delay => "DELAY",
            Self::ReplyTo => "REPLY TO",
            Self::MessageId => "MESSAGE ID",
            Self::DeduplicationId => "DEDUPLICATION ID",
        }
    }

    /// The clause written in full, as documentation and generated statements write it.
    pub const fn example(self) -> &'static str {
        match self {
            Self::Key => "KEY 'record-key'",
            Self::PartitionFromBranch => "PARTITION FROM BRANCH",
            Self::Persistent => "PERSISTENT",
            Self::Mandatory => "MANDATORY",
            Self::Retain => "RETAIN",
            Self::Timestamp => "TIMESTAMP occurred_at",
            Self::DeliverAfter => "DELIVER AFTER 5s",
            Self::Delay => "DELAY 5s",
            Self::ReplyTo => "REPLY TO reply_queue",
            Self::MessageId => "MESSAGE ID id",
            Self::DeduplicationId => "DEDUPLICATION ID id",
        }
    }

    /// What a statement writes after the clause's keywords.
    pub fn form(self) -> EnvelopeClauseForm {
        match self {
            Self::PartitionFromBranch | Self::Persistent | Self::Mandatory | Self::Retain => {
                EnvelopeClauseForm::Flag
            }
            Self::DeliverAfter | Self::Delay => EnvelopeClauseForm::Duration,
            Self::Key => EnvelopeClauseForm::Expression(EnvelopeValueType::Key),
            Self::Timestamp => {
                EnvelopeClauseForm::Expression(EnvelopeValueType::Exact(PropertyType::Datetime))
            }
            Self::ReplyTo | Self::MessageId | Self::DeduplicationId => {
                EnvelopeClauseForm::Expression(EnvelopeValueType::Exact(PropertyType::String))
            }
        }
    }
}

/// What a statement writes after an envelope clause's keywords.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvelopeClauseForm {
    /// Nothing: writing the clause turns on what it names for every record.
    Flag,
    /// A duration literal, the same for every record.
    Duration,
    /// An expression evaluated for every record, with a non-null, non-sensitive value admitted
    /// by this constraint.
    Expression(EnvelopeValueType),
}

/// The exact scalar type of an envelope value, or the two exact types a record key admits.
///
/// A key keeps its inferred STRING or BYTES type; this constraint never requests a conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvelopeValueType {
    Exact(PropertyType),
    Key,
}

impl Display for EnvelopeValueType {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exact(ty) => ty.fmt(formatter),
            Self::Key => formatter.write_str("STRING or BYTES"),
        }
    }
}

impl From<PropertyType> for EnvelopeValueType {
    fn from(ty: PropertyType) -> Self {
        Self::Exact(ty)
    }
}

/// One key of an emitter's closed `PROPERTIES { … }` set, and the exact type of its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PropertyDeclaration {
    pub name: &'static str,
    pub ty: PropertyType,
}

/// What a connector's failed interaction means for its caller and the records it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr)]
pub enum ConnectorOutcome {
    /// The external system refused a particular record. That record has a terminal answer.
    #[strum(serialize = "record rejection")]
    RecordRejection,
    /// The interaction can be tried again on the normal schedule.
    #[strum(serialize = "transient")]
    Transient,
    /// The external system requires a change to the connection or destination setup.
    #[strum(serialize = "misconfigured")]
    Misconfiguration,
}

/// A transport response an entity can classify with its declared outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalResponseCode<'a> {
    Number(u32),
    Code(&'a str),
    /// Every code of a class, as a declaration names it: an answered [`Code`](Self::Code) belongs
    /// to the class it begins with, the way the first two characters of a SQLSTATE name its class.
    /// A driver answers with one code, never with a class.
    Class(&'a str),
    /// A driver's text when it supplies no typed response code. A declaration names a fragment
    /// to look for in that text.
    Text(&'a str),
    /// A named code with the text the answer carries beside it, for a code that covers several
    /// refusals only that text tells apart. A declaration names the code and a fragment to look
    /// for in the text, in any letter case. A declared [`Code`](Self::Code) classifies every
    /// answer of its code, and a declared [`Class`](Self::Class) every answer whose code it begins,
    /// whatever text the answer carries.
    CodeWithText {
        code: &'a str,
        text: &'a str,
    },
}

impl Display for ExternalResponseCode<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(number) => Display::fmt(number, formatter),
            Self::Code(code) => formatter.write_str(code),
            Self::Class(class) => write!(formatter, "class {class}"),
            Self::Text(text) => write!(formatter, "text containing {text}"),
            Self::CodeWithText { code, text } => {
                write!(formatter, "{code} with text containing {text}")
            }
        }
    }
}

/// The outcome a connector declares for a particular external answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternalOutcomeDeclaration {
    pub answer: ExternalResponseCode<'static>,
    pub outcome: ConnectorOutcome,
}

impl ExternalOutcomeDeclaration {
    /// Returns the first outcome `declared` gives the driver's answer. Named and numeric codes
    /// compare exactly, and a named code also matches a declared class it begins with, so a
    /// declaration names a particular code before the class it belongs to. A text-only driver
    /// matches a declared fragment within its answer. A code with text matches a declared code
    /// alone and a declared class its code begins with, whatever its text, and a declared code with
    /// a fragment where the codes are equal and the answer's text holds the fragment in any letter
    /// case.
    #[inline]
    pub fn outcome_of(
        declared: &[Self],
        answer: ExternalResponseCode<'_>,
    ) -> Option<ConnectorOutcome> {
        for rule in declared {
            let matches = match (rule.answer, answer) {
                (ExternalResponseCode::Text(fragment), ExternalResponseCode::Text(text)) => {
                    text.contains(fragment)
                }
                (ExternalResponseCode::Class(class), ExternalResponseCode::Code(code)) => {
                    code.starts_with(class)
                }
                (
                    ExternalResponseCode::Code(declared),
                    ExternalResponseCode::CodeWithText { code, .. },
                ) => declared == code,
                (
                    ExternalResponseCode::Class(class),
                    ExternalResponseCode::CodeWithText { code, .. },
                ) => code.starts_with(class),
                (
                    ExternalResponseCode::CodeWithText {
                        code: declared,
                        text: fragment,
                    },
                    ExternalResponseCode::CodeWithText { code, text },
                ) => declared == code && Self::holds_in_any_case(text, fragment),
                (declared, actual) => declared == actual,
            };
            if matches {
                return Some(rule.outcome);
            }
        }
        None
    }

    /// Whether `declared` gives any answer the record-rejection outcome, which an entity checks in a
    /// constant against what its outside system's answers can judge.
    pub const fn rejects_a_record(declared: &[Self]) -> bool {
        let mut index = 0;
        while index < declared.len() {
            match declared[index].outcome {
                ConnectorOutcome::RecordRejection => return true,
                ConnectorOutcome::Transient | ConnectorOutcome::Misconfiguration => {}
            }
            index += 1;
        }
        false
    }

    /// Whether `text` holds `fragment`, whatever the ASCII letter case of either.
    fn holds_in_any_case(text: &str, fragment: &str) -> bool {
        if fragment.is_empty() {
            return true;
        }
        for window in text.as_bytes().windows(fragment.len()) {
            if window.eq_ignore_ascii_case(fragment.as_bytes()) {
                return true;
            }
        }
        false
    }
}

/// The codes an emitter's outside system answers a refused record or a failed write with, which
/// the emitter's error route reads as `error.external_code`, in that system's own spelling.
///
/// The connector fills the code where it sorts the system's answer, from the typed value the
/// answer carries; an answer without a code leaves `error.external_code` null.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternalCodeDeclaration {
    /// The name the outside system documents its codes under, such as `SQLSTATE`.
    pub space: &'static str,
    /// What one code is, as `error.external_code` holds it, such as `five characters`.
    pub form: &'static str,
    /// One code as `error.external_code` holds it, such as `23505`.
    pub example: &'static str,
    /// The outcomes the entity declares for specific answers from that system.
    pub outcomes: &'static [ExternalOutcomeDeclaration],
}

impl ExternalCodeDeclaration {
    /// Returns the first declared outcome for the driver's answer, as
    /// [`ExternalOutcomeDeclaration::outcome_of`] finds it.
    #[inline]
    pub fn outcome_of(self, answer: ExternalResponseCode<'_>) -> Option<ConnectorOutcome> {
        ExternalOutcomeDeclaration::outcome_of(self.outcomes, answer)
    }
}

/// Whether an entity's outside system answers its connector at all, and what an answer can judge,
/// which decides what a failure can tell the connector about the work it holds.
///
/// Where the outside system answers, the entity classifies the particular answers it knows by the
/// outcomes it declares: an ingestor's
/// [`EXTERNAL_OUTCOMES`](crate::IngestorDeclaration::EXTERNAL_OUTCOMES), an emitter's
/// [external code](ExternalCodeDeclaration). Where its transport carries no answer, the entity has
/// nothing to classify, so it declares no outcome and no external code, and where every answer
/// judges a whole operation, it declares no record rejection; the declaration of every entity kind
/// checks both at compile time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum ExternalAnswers {
    /// The outside system answers what the connector sends or asks, and the outcomes the entity
    /// declares classify the answers they name.
    Classified,
    /// The outside system answers, but every answer judges a whole operation of the connector,
    /// such as a table check or a commit, and never a single record. No answer rejects a record:
    /// an operation's outcome applies alike to every record it covers. The outcomes the entity
    /// declares classify the answers they name, and every other answer is transient.
    WholeOperation,
    /// The outside system answers, and the entity's statement writes what every answer means:
    /// its arms name each answer's outcome, the last of them every answer the earlier arms do not
    /// name. The entity declares no outcome of its own, so no reader keeps a second table.
    Statement,
    /// The transport carries no answer from the outside system: nothing its peer sends refuses a
    /// record or reports a misconfiguration, and what the connector addresses is a peer, never an
    /// external entity a lookup could confirm. Every failed send or receive is transient, no record
    /// is rejected by the peer, and the connector verifies no entity.
    None,
}

impl ExternalAnswers {
    /// What the declaration means for a failure, as the capability matrix states it.
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Classified => "the outcomes the entity declares classify the answers they name",
            Self::WholeOperation => {
                "every answer judges a whole operation, never a single record: no answer rejects a \
                 record, and an answer no declared outcome names is transient"
            }
            Self::Statement => {
                "the statement's arms name the outcome of every answer, in written order, the last \
                 arm every answer the others do not name; the entity declares no outcome of its own"
            }
            Self::None => {
                "the peer answers nothing; every failed send or receive is transient, no answer \
                 rejects a record or reports a misconfiguration, and no external entity is verified"
            }
        }
    }

    /// Whether the outside system answers nothing, so the entity declares no outcome.
    pub const fn is_none(self) -> bool {
        match self {
            Self::Classified | Self::WholeOperation | Self::Statement => false,
            Self::None => true,
        }
    }

    /// Whether the entity's statement, not its declaration, names the outcome of every answer, so
    /// the entity declares none.
    pub const fn written_by_statement(self) -> bool {
        match self {
            Self::Statement => true,
            Self::Classified | Self::WholeOperation | Self::None => false,
        }
    }

    /// Whether an answer of the outside system can judge a single record, so the entity may
    /// declare a record rejection.
    pub const fn judges_records(self) -> bool {
        match self {
            Self::Classified | Self::Statement => true,
            Self::WholeOperation | Self::None => false,
        }
    }
}

/// The exact type of a scalar a transport carries beside a payload: the value of a property, or
/// of a header on a side whose [header model](crate::HeaderModel) declares typed values.
///
/// Such a value is never a float, whose values do not all equal themselves, so two records whose
/// properties and headers are equal can always share a payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumIter)]
pub enum PropertyType {
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    U64,
    I64,
    Bool,
    String,
    Datetime,
    Bytes,
}

impl From<PropertyType> for ParseAsType {
    fn from(ty: PropertyType) -> Self {
        match ty {
            PropertyType::U8 => Self::U8,
            PropertyType::I8 => Self::I8,
            PropertyType::U16 => Self::U16,
            PropertyType::I16 => Self::I16,
            PropertyType::U32 => Self::U32,
            PropertyType::I32 => Self::I32,
            PropertyType::U64 => Self::U64,
            PropertyType::I64 => Self::I64,
            PropertyType::Bool => Self::Bool,
            PropertyType::String => Self::String,
            PropertyType::Datetime => Self::Datetime,
            PropertyType::Bytes => Self::Bytes,
        }
    }
}

/// A property's type is written as the schema type its value has.
impl Display for PropertyType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        ParseAsType::from(*self).fmt(f)
    }
}

/// One thing a statement can make an entity do at run time, which a scenario observes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RuntimeCapability {
    /// An entity counting one declared transport observation.
    Event(ConnectorEvent),
    /// An ingestor delivering in one declared mode.
    Delivery(IngestDeliveryKind),
    /// A request endpoint buffering data with its declared reply timing.
    EndpointPause(EndpointPauseResponse),
    /// An emitter publishing in one declared mode.
    Publishing(EmitterPublishingModeKind),
    /// An emitter giving up the work its destination did not take once its retry policy's
    /// `GIVE UP AFTER` has passed since the work's first failed attempt.
    GiveUp,
    /// An emitter's error route reading the code its outside system gave a refused record or a
    /// failed write as `error.external_code`.
    ExternalCode,
    /// An emitter settling the records a transfer that broke partway had written by one
    /// `ON LOST IN FLIGHT` action.
    LostInFlight(crate::LostInFlightAction),
    /// A statement writing an option that takes a value.
    Option { keywords: &'static str },
    /// A statement making one choice of an option, or leaving the option out where that choice
    /// is its default.
    OptionChoice {
        keywords: &'static str,
        choice: &'static str,
    },
    /// An ingestor's programs reading one typed metadata field.
    Metadata { field: &'static str },
    /// An enumerable ingestor constructing keys with their native external partition.
    InheritedPartitions,
    /// An ingestor's programs reading one required payload fact.
    Payload { field: &'static str },
    /// An emitter publishing in batches.
    Batch,
    /// An emitter setting one envelope clause.
    Envelope(EnvelopeClauseKind),
    /// A peer that stops answering during a wait the deadline key bounds surfacing as the
    /// entity's transient status within that key's bound, or, for a listener, which serves many
    /// peers, closing that peer's connection no sooner than the bound.
    StalledPeer(DeadlineKey),
    /// An emitter setting one property.
    Property { name: &'static str },
}

impl RuntimeCapability {
    /// The capabilities a statement exercises by writing the declared options.
    pub(crate) fn of_options(options: &[OptionDeclaration]) -> Vec<Self> {
        let mut capabilities = Vec::new();
        for option in options {
            match option.form {
                OptionForm::Value { .. } => capabilities.push(Self::Option {
                    keywords: option.keywords,
                }),
                OptionForm::Choice(choices) => {
                    for choice in choices {
                        capabilities.push(Self::OptionChoice {
                            keywords: option.keywords,
                            choice: choice.name,
                        });
                    }
                }
            }
        }
        capabilities
    }

    /// The capabilities an entity's bounds give it: a stalled-peer check for each deadline key its
    /// waits name.
    pub(crate) fn of_bounds(bounds: DeclaredBounds) -> Vec<Self> {
        let mut capabilities = Vec::new();
        for key in bounds.deadline_keys() {
            capabilities.push(Self::StalledPeer(key));
        }
        capabilities
    }
}

/// A capability is named the way its statement writes it, so an inventory of the scenarios that
/// observe one reads like the statements they run: `MODE NO ACK`, `OFFSET BY DOMAIN`,
/// `metadata.topic`, `BATCH`.
impl Display for RuntimeCapability {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Event(event) => write!(f, "EVENT {event}"),
            Self::Delivery(kind) => write!(f, "MODE {}", kind.phrase()),
            Self::EndpointPause(response) => write!(f, "ON QUIESCE BUFFER {}", response.phrase()),
            Self::Publishing(kind) => write!(f, "MODE {}", kind.label()),
            Self::GiveUp => f.write_str("GIVE UP AFTER"),
            Self::ExternalCode => f.write_str("error.external_code"),
            Self::LostInFlight(action) => write!(f, "ON LOST IN FLIGHT {}", action.keywords()),
            Self::Option { keywords } => f.write_str(keywords),
            Self::OptionChoice { keywords, choice } => write!(f, "{keywords} {choice}"),
            Self::Metadata { field } => write!(f, "metadata.{field}"),
            Self::InheritedPartitions => f.write_str("PARTITIONS INHERITED"),
            Self::Payload { field } => write!(f, "payload.{field}"),
            Self::Batch => f.write_str("BATCH"),
            Self::Envelope(kind) => f.write_str(kind.keywords()),
            Self::StalledPeer(key) => write!(f, "STALLED PEER {}", key.key()),
            Self::Property { name } => write!(f, "PROPERTIES {name}"),
        }
    }
}

#[cfg(test)]
#[path = "declaration_tests.rs"]
mod tests;
