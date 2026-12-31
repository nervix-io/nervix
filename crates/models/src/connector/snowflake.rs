//! The Snowflake connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The Snowflake client and table emitter Models, the rule every Snowflake name
//!   follows, the native type each mapped value is written as, what each code Snowflake answers with
//!   means for an insert, and what the table emitter declares.
//! - **Depends on.** The connector's driver-free declarations, the shared emitter declarations and
//!   the names a body references.
//! - **Must not know.** The Snowflake SQL API, the statement an insert is written as, or how an
//!   answer is read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use error_stack::Report;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::connector_emitters,
    external_name::{ExternalNameError, refuse_control_characters},
};
use crate::{
    ClientConfigEntry, ClientConfigKey, ClientConfigSchemaError, ClientName, ConnectorKind,
    ConnectorOutcome, EmitterBatchLegality, EmitterBodyForm, EmitterClientReference,
    EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities, EmitterReference,
    EmitterReferenceKind, EmitterValueMapping, EmitterValueMappings, ExternalCodeDeclaration,
    ExternalOutcomeDeclaration, ExternalResponseCode, LocatorDeclaration, LocatorName,
    ScalarEncoding, StoreEncoding, StoreEncodings, StorePrecision, StoreScalar,
};

configured_client!(
    Snowflake: required_request_limit, CreateClientSnowflake => SnowflakeConfigEntry
);

/// Holds a Snowflake client to the rule of every Snowflake name, account identifier and user
/// identifier its settings give, in addition to the declared key and value schema. Validation
/// happens after configuration templates and resource mounts have been rendered.
pub fn validate_snowflake_client_config(
    entries: &[ClientConfigEntry],
) -> Result<(), Report<ClientConfigSchemaError>> {
    use nervix_connector_snowflake_declarations::{
        ACCOUNT, NAMES, SNOWFLAKE_ACCOUNT_FORM, SNOWFLAKE_NAME_FORM, SNOWFLAKE_USER_FORM, USER,
    };

    for entry in entries {
        if entry.key == ACCOUNT.name {
            if let Err(refusal) = normalize_snowflake_account(&entry.value) {
                return Err(Report::new(refusal).change_context(
                    ClientConfigSchemaError::InvalidValue {
                        key: entry.key.clone(),
                        expected: SNOWFLAKE_ACCOUNT_FORM,
                    },
                ));
            }
            continue;
        }
        if entry.key == USER.name {
            if let Err(refusal) = normalize_snowflake_user(&entry.value) {
                return Err(Report::new(refusal).change_context(
                    ClientConfigSchemaError::InvalidValue {
                        key: entry.key.clone(),
                        expected: SNOWFLAKE_USER_FORM,
                    },
                ));
            }
            continue;
        }
        // Four declared settings give a name, which bounds this scan.
        if !NAMES.iter().any(|key| key.name == entry.key) {
            continue;
        }
        if let Err(refusal) = snowflake_name(&entry.value) {
            return Err(Report::new(refusal).change_context(
                ClientConfigSchemaError::InvalidValue {
                    key: entry.key.clone(),
                    expected: SNOWFLAKE_NAME_FORM,
                },
            ));
        }
    }
    CreateClientSnowflake::<u64>::DECLARATION
        .config
        .validate_rendered(entries)
}

/// Validates and normalizes a Snowflake account identifier for SQL API key-pair JWT claims
/// (`iss` and `sub`).
///
/// Follows Snowflake's documented SQL API JWT rules: uppercase ASCII spelling, replacing a single
/// organization-account separator period (`ORG.ACCOUNT`) with a hyphen (`ORG-ACCOUNT`), while
/// rejecting URLs, hostnames, region/cloud suffixes and ambiguous punctuation.
pub fn normalize_snowflake_account(raw: &str) -> Result<String, ExternalNameError> {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a Snowflake account identifier holds at most 255 ASCII characters"
        )
    )]
    const MAX_ACCOUNT_CHARACTERS: usize = 255;

    if raw.is_empty() {
        return Err(ExternalNameError::Empty);
    }
    let characters = raw.chars().count();
    if characters > MAX_ACCOUNT_CHARACTERS {
        return Err(ExternalNameError::TooManyCharacters {
            max: MAX_ACCOUNT_CHARACTERS,
            actual: characters,
        });
    }
    refuse_control_characters(raw)?;
    if !raw.is_ascii() {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "non-ASCII characters",
        });
    }
    if raw
        .to_ascii_lowercase()
        .ends_with(".snowflakecomputing.com")
    {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "a Snowflake domain name instead of an account identifier",
        });
    }
    let dot_count = raw.bytes().filter(|&b| b == b'.').count();
    if dot_count > 1 {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "multiple periods (omit region, cloud provider and domain suffixes)",
        });
    }
    if dot_count == 1 {
        let Some((org, account)) = raw.split_once('.') else {
            return Err(ExternalNameError::InvalidSequence {
                sequence: "an invalid dotted account identifier",
            });
        };
        if !is_snowflake_account_segment(org) || !is_snowflake_account_segment(account) {
            return Err(ExternalNameError::InvalidSequence {
                sequence: "an ambiguous dotted account identifier (use ORG-ACCOUNT or bare \
                           locator)",
            });
        }
        if matches!(
            account.to_ascii_lowercase().as_str(),
            "global" | "aws" | "azure" | "gcp"
        ) {
            return Err(ExternalNameError::InvalidSequence {
                sequence: "a region or cloud suffix after a period",
            });
        }
        return Ok(format!(
            "{}-{}",
            org.to_ascii_uppercase(),
            account.to_ascii_uppercase()
        ));
    }
    let hyphen_count = raw.bytes().filter(|&b| b == b'-').count();
    if hyphen_count > 1 {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "multiple hyphens (use ORG-ACCOUNT or a bare account locator)",
        });
    }
    if !raw.split('-').all(is_snowflake_account_segment) {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "characters outside ASCII letters, digits, '_' and a single '-' separator",
        });
    }
    Ok(raw.to_ascii_uppercase())
}

fn is_snowflake_account_segment(segment: &str) -> bool {
    let mut bytes = segment.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphanumeric() && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Validates and normalizes a Snowflake user name for SQL API key-pair JWT claims (`iss` and
/// `sub`), returning its uppercase spelling and rejecting ambiguous delimiters (periods, quotes,
/// colons, whitespace or non-ASCII).
pub fn normalize_snowflake_user(raw: &str) -> Result<String, ExternalNameError> {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a Snowflake user identifier holds at most 255 ASCII characters"
        )
    )]
    const MAX_USER_CHARACTERS: usize = 255;

    if raw.is_empty() {
        return Err(ExternalNameError::Empty);
    }
    let characters = raw.chars().count();
    if characters > MAX_USER_CHARACTERS {
        return Err(ExternalNameError::TooManyCharacters {
            max: MAX_USER_CHARACTERS,
            actual: characters,
        });
    }
    refuse_control_characters(raw)?;
    let mut bytes = raw.bytes();
    let Some(first) = bytes.next() else {
        return Err(ExternalNameError::Empty);
    };
    let valid_first = first.is_ascii_alphanumeric() || first == b'_';
    let valid_rest = bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'-'));
    if !(valid_first && valid_rest) {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "characters outside an unquoted ASCII Snowflake user identifier",
        });
    }
    Ok(raw.to_ascii_uppercase())
}

/// The native type each mapped value of a `SNOWFLAKE TABLE` insert is written as, including the
/// elements of a list at every depth. The emitter checks each value against the definition of the
/// column it is written to.
pub const SNOWFLAKE_STORE_ENCODINGS: StoreEncodings = {
    use StoreEncoding as E;
    use StoreScalar as S;
    const INTEGER: StoreEncoding = E::exact("NUMBER with scale 0");
    const VALUES: [ScalarEncoding; StoreScalar::COUNT] = [
        ScalarEncoding::new(S::Bool, E::exact("BOOLEAN")),
        ScalarEncoding::new(S::U8, INTEGER),
        ScalarEncoding::new(S::I8, INTEGER),
        ScalarEncoding::new(S::U16, INTEGER),
        ScalarEncoding::new(S::I16, INTEGER),
        ScalarEncoding::new(S::U32, INTEGER),
        ScalarEncoding::new(S::I32, INTEGER),
        ScalarEncoding::new(S::U64, INTEGER),
        ScalarEncoding::new(S::I64, INTEGER),
        ScalarEncoding::new(
            S::F32,
            E::Rejected {
                reason: "Snowflake holds every float as a 64-bit one; convert the value to F64 or \
                         DECIMAL in VALUES",
            },
        ),
        ScalarEncoding::new(S::F64, E::exact("FLOAT, including NaN and infinities")),
        ScalarEncoding::new(S::String, E::exact("VARCHAR")),
        ScalarEncoding::new(S::Bytes, E::exact("BINARY")),
        ScalarEncoding::new(
            S::Datetime,
            E::exact("TIMESTAMP_LTZ, checked against the destination column's precision"),
        ),
        ScalarEncoding::new(
            S::Duration,
            E::Rejected {
                reason: "no Snowflake column holds a DURATION losslessly",
            },
        ),
        ScalarEncoding::new(
            S::Decimal,
            E::narrowed(
                "NUMBER(P, S)",
                StorePrecision::BoundedDestinationDecimal {
                    maximum_digits: SNOWFLAKE_NUMBER_DIGITS,
                    maximum_scale: SNOWFLAKE_NUMBER_SCALE,
                },
            ),
        ),
    ];
    StoreEncodings::new(VALUES, "native structured ARRAY", VALUES)
        .with_maximum_list_levels(SNOWFLAKE_LIST_LEVELS)
};

/// The most lists a value written to Snowflake may nest inside one another. Snowflake documents no
/// limit of its own.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an insert names the type of a list with every level of it, and the emitter \
                  reads each such statement back with a parser that follows a fixed number of \
                  levels; the connector's own test holds this value to that"
    )
)]
pub const SNOWFLAKE_LIST_LEVELS: usize = 32;

/// The most digits a Snowflake `NUMBER` holds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "a Snowflake NUMBER holds at most 38 digits")
)]
const SNOWFLAKE_NUMBER_DIGITS: u8 = 38;

/// The most digits a Snowflake `NUMBER` holds after the decimal point.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a Snowflake NUMBER holds at most 37 digits after the decimal point"
    )
)]
const SNOWFLAKE_NUMBER_SCALE: u8 = 37;

pub type SnowflakeValueMapping = EmitterValueMapping;

/// One table a Snowflake client appends rows to.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SnowflakeTableEmitter {
    pub mode: SnowflakeTablePublishingMode,
    pub client: ClientName,
    pub table: SnowflakeTableName,
    pub values: Vec<SnowflakeValueMapping>,
}

/// One answer Snowflake gives a statement or a request, and its declared outcome.
const fn answer(
    answer: ExternalResponseCode<'static>,
    outcome: ConnectorOutcome,
) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration { answer, outcome }
}

/// What Snowflake's answers mean for an insert or for the lookup of its table, which
/// `error.external_code` names.
///
/// A statement that ran and failed answers with Snowflake's own six-digit code and a SQLSTATE of five
/// characters. The emitter looks the six-digit code up first, compared whole, and the SQLSTATE after
/// it. A request the SQL API refused before it ran a statement is looked up in the same way, and
/// where its answer names no declared code, by its HTTP status.
///
/// Only an answer that can mean nothing but a value the table will not take refuses its rows: a null
/// for a column that holds none (`100072`), a text longer than its column (`100078`), and the
/// SQLSTATEs the SQL standard gives a value that is too long (`22001`), out of its type's range
/// (`22003`), no instant (`22007` and `22008`) or not of its type (`22018`). SQLSTATE `22000` and the
/// rest of its class name no outcome, because Snowflake also gives them to a session without a current
/// database or schema (`090105`, `090106`). A request the service refuses as too large (`413`) is
/// refused for its rows as over the destination's limit.
///
/// A setup the operator has to repair is a misconfiguration: no active warehouse (`000606`), an
/// object that does not exist or that the role cannot see (`002003`, `002043`), a resource monitor
/// that used up its quota (`090073`), a session without a current database or schema, a role the
/// user was not granted (`390186`), a warehouse that does not exist or was not granted (`390201`),
/// every refusal of what a statement names or may do (class `42`), and every request the SQL API
/// refuses as it was sent (`400`, `401`, `403`, `404`, `405` and `415`).
///
/// A cancelled statement and a statement that reached a time limit of the account (class `57`) are
/// transient, and so are a throttled request (`429`) and a service that failed or did not answer in
/// time (`500`, `503`, `504`). Every other answer is transient too, so nothing Snowflake answers in a
/// way named nowhere here ever refuses a row.
pub const SNOWFLAKE_ERROR_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "Snowflake error code and SQLSTATE, or the HTTP status of a refused request",
    form: "Snowflake's six-digit code, then the SQLSTATE in parentheses, as Snowflake writes an \
           error, or the three-digit HTTP status of a request it refused without a code",
    example: "100072 (22000)",
    outcomes: &[
        answer(
            ExternalResponseCode::Code("100072"),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Code("100078"),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Code("22001"),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Code("22003"),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Code("22007"),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Code("22008"),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Code("22018"),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Number(413),
            ConnectorOutcome::RecordRejection,
        ),
        answer(
            ExternalResponseCode::Code("000606"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Code("002003"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Code("002043"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Code("090073"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Code("090105"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Code("090106"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Code("390186"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Code("390201"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Class("42"),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Number(400),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Number(401),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Number(403),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Number(404),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Number(405),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Number(415),
            ConnectorOutcome::Misconfiguration,
        ),
        answer(
            ExternalResponseCode::Class("57"),
            ConnectorOutcome::Transient,
        ),
        answer(
            ExternalResponseCode::Number(429),
            ConnectorOutcome::Transient,
        ),
        answer(
            ExternalResponseCode::Number(500),
            ConnectorOutcome::Transient,
        ),
        answer(
            ExternalResponseCode::Number(503),
            ConnectorOutcome::Transient,
        ),
        answer(
            ExternalResponseCode::Number(504),
            ConnectorOutcome::Transient,
        ),
    ],
};

/// The largest answer of the SQL API a Snowflake emitter reads, including after decompression. A
/// larger one ends its publish, whose rows stay unresolved and are asked about again.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the longest answer an emitter reads describes one table, Snowflake limits a \
                  table's definition to 1 MB, and JSON writes one of its characters in at most \
                  six bytes"
    )
)]
pub const SNOWFLAKE_ANSWER_BYTES: u64 = 8 * 1024 * 1024;

/// The pause between two status reads, which a statement that is still running costs.
const STATUS_INTERVAL: WaitBound = WaitBound::ClientKey {
    key: nervix_connector_snowflake_declarations::STATUS_INTERVAL.name,
    rule: "one interval of it before each status read, within the timeout_ms of the statement it \
           asks about",
};

/// What the connector of a SNOWFLAKE TABLE holds and how long it waits.
const SNOWFLAKE_BOUNDS: DeclaredBounds = DeclaredBounds {
    // BATCH is required, so every statement request is divided at the emitter's MAX SIZE: a
    // candidate above it is halved, and a record that alone exceeds it is rejected. The memory of
    // a request and of its answers is reserved through the emitter's executor, which counts it.
    buffers: &[
        DeclaredBuffer {
            name: BufferName::new("statement_request"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::WithHolder,
            holds: "one statement request while it is sent: the insert's SQL text, its bound \
                    values and the statement's context as one JSON document, at most BATCH MAX \
                    SIZE bytes",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::BatchBytes(crate::BufferLimitScope::PerRequest),
                overflow: BufferOverflow::Backpressure,
            },
        },
        super::bounds::HTTP2_RESPONSE_WINDOW,
        DeclaredBuffer {
            name: BufferName::new("statement_answer"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::WithHolder,
            holds: "an answer of the SQL API, read as it arrives, including after decompression",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Bytes(SNOWFLAKE_ANSWER_BYTES),
                overflow: BufferOverflow::FailPublish,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "room to run a statement within the client's MAX REQUESTS",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "a new connection to the account: name resolution, TCP and TLS",
            bound: WaitBound::Key {
                key: ClientConfigKey::CONNECT_TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "an insert: connection, submission, the status reads of a statement that is \
                   still running, and the answer",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "each lookup that checks the table: connection, submission, status reads and \
                   the answer",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "the next status read of a statement that is still running",
            bound: STATUS_INTERVAL,
        },
        DeclaredWait {
            wait: "the cancellation of a statement that outlived timeout_ms, and the status reads \
                   that learn how it ended",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
    ],
    driver_limits: &[
        "One statement takes at most 200,000 elements of one list column, counted over all its \
         rows. A batch with more is divided, and a row that alone holds more is refused.",
    ],
};

impl EmitterDeclaration for SnowflakeTableEmitter {
    const STORE_ENCODINGS: Option<&'static StoreEncodings> = Some(&SNOWFLAKE_STORE_ENCODINGS);

    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::Snowflake),
        body: EmitterBodyForm::Values,
        payload: super::EmitterPayloadFormat::SnowflakeStatement,
        batch: EmitterBatchLegality::Required { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: SnowflakeTablePublishingMode::KINDS,
        // One statement writes every row of a request or none of them, and commits itself. The
        // emitter writes only for a user whose statements do.
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "TABLE",
            name: LocatorName::External(SnowflakeTableName::DECLARATION),
        }),
        options: &[],
        envelope: &[],
        external_code: Some(SNOWFLAKE_ERROR_CODES),
        bounds: SNOWFLAKE_BOUNDS,
    };
}

impl EmitterEntityBody for SnowflakeTableEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Snowflake,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    fn mapped_value_types(&self) -> Option<crate::MappedValueTypes> {
        Self::STORE_ENCODINGS.map(crate::MappedValueTypes::Columns)
    }

    fn value_mappings(&self) -> EmitterValueMappings<'_> {
        EmitterValueMappings::values(&self.values)
    }

    /// A key names one column exactly as Snowflake stores it, so it follows the rule of every
    /// Snowflake name.
    fn check_value_key(&self, key: &str) -> Result<(), ExternalNameError> {
        snowflake_name(key)
    }
}

/// One change an `ALTER SNOWFLAKE TABLE EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SnowflakeTableEmitterChange {
    /// `SET TABLE '<name>'`.
    Table(SnowflakeTableName),
    /// `SET MODE <mode>`.
    Mode(SnowflakeTablePublishingMode),
}

impl crate::EmitterEntityChange for SnowflakeTableEmitterChange {
    type Entity = SnowflakeTableEmitter;

    fn apply_to(
        &self,
        entity: &mut SnowflakeTableEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Table(name) => entity.table = name.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Table(name) => format!("SET TABLE {}", crate::string_literal(name.as_str())),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Snowflake = "SNOWFLAKE";
    /// What a Snowflake emitter writes.
    pub enum SnowflakeEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum SnowflakeTableEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum SnowflakeEmitterChange;
    /// The entities a Snowflake emitter writes.
    pub enum SnowflakeEmitterEntity {
        Table(SnowflakeTableEmitter, SnowflakeTablePublishingMode, SnowflakeTableEmitterChange) = "TABLE";
    }
}

super::publishing::emitter_modes! {
    pub enum SnowflakeTablePublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::external_name::external_names! {
    /// The name of one table exactly as Snowflake stores it, upper and lower case included. It is one
    /// component: the client names the database and the schema, and a dot is part of the name.
    pub struct SnowflakeTableName => snowflake_name,
        label "snowflake_table", example "Measurements";
}

/// The rule of every name a Snowflake statement or client writes: a table, a column, a database, a
/// schema, a role or a warehouse.
///
/// Snowflake holds 255 characters in a name. The two sequences are the ones the connector's SQL
/// library writes as another name, so a name holding one would address an object nobody named.
fn snowflake_name(text: &str) -> Result<(), ExternalNameError> {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "a Snowflake identifier holds at most 255 characters")
    )]
    const MAX_NAME_CHARACTERS: usize = 255;

    if text.is_empty() {
        return Err(ExternalNameError::Empty);
    }
    let characters = text.chars().count();
    if characters > MAX_NAME_CHARACTERS {
        return Err(ExternalNameError::TooManyCharacters {
            max: MAX_NAME_CHARACTERS,
            actual: characters,
        });
    }
    refuse_control_characters(text)?;
    if text.contains("\"\"") {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "two double quotes in a row",
        });
    }
    if text.contains("\\\"") {
        return Err(ExternalNameError::InvalidSequence {
            sequence: "a backslash before a double quote",
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "snowflake/tests.rs"]
mod tests;
