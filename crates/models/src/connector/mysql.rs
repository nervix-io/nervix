//! The MySQL connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The MySQL client Model with its connection pool, the table emitter Model with its
//!   conflict action, and what it declares.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared emitter declarations and the names a body references.
//! - **Must not know.** The MySQL driver, or how rows are inserted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DeadlineKey, DeclaredBounds, DeclaredBuffer,
        DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::connector_emitters,
};
use crate::{
    ClientName, ConnectorKind, ConnectorOutcome, EmitterBatchLegality, EmitterBodyForm,
    EmitterClientReference, EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities,
    EmitterReference, EmitterReferenceKind, EmitterValueMapping, EmitterValueMappings,
    ExternalCodeDeclaration, ExternalOutcomeDeclaration, ExternalResponseCode, LocatorDeclaration,
    LocatorName, OptionChoice, OptionDeclaration, OptionForm, OptionPresence, ParseAsType,
};

configured_client!(MySql: pooled, config CLIENT_CONFIG, CreateClientMySql => MySqlConfigEntry);

/// The current keys this connector reads, shared by validation, completion and inspection.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{ClientConfigKey as K, ClientConfigSchema, ClientConfigValue as V};
    ClientConfigSchema::new(
        &[
            K::required("addr", V::DriverAddress),
            K::defaulted("pool_acquire_timeout_ms", V::Milliseconds, "30000"),
            K::defaulted("pool_idle_timeout_ms", V::NonnegativeMilliseconds, "0"),
            K::defaulted("pool_maintenance_interval_ms", V::Milliseconds, "1000"),
            K::optional("pool_max_lifetime_ms", V::WholeSecondsMilliseconds),
            K::TIMEOUT,
            K::TLS_CA,
            K::TLS_CERT,
            K::TLS_KEY,
        ],
        &[],
        &[],
    )
};

pub type MySqlValueMapping = EmitterValueMapping;

/// One table a MySQL client inserts rows into.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct MySqlTableEmitter {
    pub mode: MySqlTablePublishingMode,
    pub client: ClientName,
    pub table: MySqlTableName,
    pub values: Vec<MySqlValueMapping>,
    pub conflict_action: MySqlConflictAction,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MySqlConflictAction {
    /// An ordinary insert, with the server's duplicate-key outcome.
    None,
    /// A duplicate-key update assigning the first mapped column to itself, including triggers.
    DoNothing,
    /// A duplicate-key update of every mapped column, including mapped primary/unique keys.
    DoUpdate,
}

/// The two-byte prepared-statement parameter count bounds every MySQL insert.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "MySQL COM_STMT_PREPARE_OK encodes num_params in two bytes"
    )
)]
pub const MYSQL_MAX_PLACEHOLDERS: usize = 65_535;

/// The binary-protocol representation of a declared direct-value type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum MySqlValueEncoding {
    #[strum(serialize = "integer 0 or 1")]
    BooleanInteger,
    #[strum(serialize = "signed 64-bit integer")]
    SignedInteger,
    #[strum(serialize = "signed integer through i64::MAX, unsigned integer above it")]
    UnsignedInteger,
    #[strum(serialize = "double, including non-finite values")]
    Double,
    #[strum(serialize = "UTF-8 bytes")]
    Utf8Bytes,
    #[strum(serialize = "original octets")]
    Bytes,
    #[strum(serialize = "RFC 3339 timestamp bytes")]
    TimestampBytes,
    #[strum(serialize = "rejected: no MySQL column holds a DURATION losslessly")]
    Rejected,
    #[strum(
        serialize = "recursive JSON text; bytes use padded base64 and non-finite floats use null"
    )]
    JsonText,
}

impl MySqlValueEncoding {
    /// Every current Plexus scalar or collection has an explicit binding; nullability is separate.
    /// A `DURATION`, alone or as the element of a list at any depth, is declared rejected.
    pub fn for_type(ty: &ParseAsType) -> Self {
        match ty {
            ParseAsType::Bool => Self::BooleanInteger,
            ParseAsType::U8
            | ParseAsType::I8
            | ParseAsType::U16
            | ParseAsType::I16
            | ParseAsType::U32
            | ParseAsType::I32
            | ParseAsType::I64 => Self::SignedInteger,
            ParseAsType::U64 => Self::UnsignedInteger,
            ParseAsType::F32 | ParseAsType::F64 => Self::Double,
            ParseAsType::String => Self::Utf8Bytes,
            ParseAsType::Bytes => Self::Bytes,
            ParseAsType::Datetime => Self::TimestampBytes,
            ParseAsType::Duration => Self::Rejected,
            ParseAsType::Array { .. } | ParseAsType::Vec { .. } => {
                if ty.holds_duration() {
                    Self::Rejected
                } else {
                    Self::JsonText
                }
            }
        }
    }
}

/// What the connector of a MYSQL TABLE holds and how long it waits.
const MYSQL_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        holds: "connections the pool holds",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("POOL SIZE MAX"),
            overflow: BufferOverflow::Backpressure,
        },
    }],
    waits: &[
        DeclaredWait {
            wait: "room in the client pool",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "opening or testing a connection after a pool place is granted, including \
                   authentication; timeout_ms also applies when shorter",
            bound: WaitBound::Key {
                key: DeadlineKey::PoolAcquireTimeout,
                omitted: OmittedDeadline::Derived(
                    "the client's declared pool_acquire_timeout_ms default",
                ),
            },
        },
        DeclaredWait {
            wait: "initial validation and each insert; also bounds opening or testing a \
                   connection when shorter",
            bound: WaitBound::Key {
                key: DeadlineKey::Timeout,
                omitted: OmittedDeadline::Unbounded,
            },
        },
    ],
    driver_limits: &[
        "Without timeout_ms, initial validation after checkout and inserts have no operation \
         deadline.",
        "Maximum connection age is checked on reuse, return and the driver's idle scan; active \
         inserts are not interrupted.",
        "TLS identity keys use the driver's RSA PKCS#1 private-key format.",
        "A prepared insert binds at most 65,535 placeholders; mapped column count narrows its row \
         limit.",
    ],
};

/// One answer of the MySQL error table and what it means for the rows of an insert.
const fn server_answer(
    answer: ExternalResponseCode<'static>,
    outcome: ConnectorOutcome,
) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration { answer, outcome }
}

/// What each answer a MySQL server gives a MySQL table emitter means, by its error number and its
/// SQLSTATE, which an error route reads together as `error.external_code`.
///
/// The emitter looks an answer up by its error number first and by its SQLSTATE after, so a number
/// this table names decides before the class of its SQLSTATE: 1153, a packet above the server's
/// `max_allowed_packet`, refuses its row although its SQLSTATE `08S01` belongs to the connection
/// exceptions. A SQLSTATE's first two characters name its class.
///
/// A row the table will never take is refused for its rows: a data exception (class `22`), an
/// integrity constraint violation (`23`), a packet above `max_allowed_packet` (1153), an ENUM or SET
/// value the column does not allow (1265, which MySQL answers in strict mode with the warning class
/// `01000`), a value its column cannot hold (1366) and a violated CHECK constraint (3819). A setup
/// the operator has to repair is a misconfiguration: a refused login (1045), a locked account
/// (3118), an expired password (1862), a database the user may not use (1044) or that does not
/// exist (1049), a missing table (1146) or column (1054), a missing privilege on the table or on one
/// of its columns (1142, 1143), a NOT NULL column without a default that the emitter leaves out
/// (1364), a generated column it writes (3105) and a target that cannot take inserts (1471). A lost
/// or refused connection (class `08`), a lock wait that timed out (1205) and a deadlock (1213) are
/// transient, and so is any answer this table does not name and any failure the server did not
/// answer.
pub const MYSQL_SERVER_ERROR_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "MySQL server error number and SQLSTATE",
    form: "the error number, then the SQLSTATE in parentheses, as MySQL writes an error",
    example: "1062 (23000)",
    outcomes: &[
        server_answer(
            ExternalResponseCode::Number(1153),
            ConnectorOutcome::RecordRejection,
        ),
        server_answer(
            ExternalResponseCode::Number(1265),
            ConnectorOutcome::RecordRejection,
        ),
        server_answer(
            ExternalResponseCode::Number(1366),
            ConnectorOutcome::RecordRejection,
        ),
        server_answer(
            ExternalResponseCode::Number(3819),
            ConnectorOutcome::RecordRejection,
        ),
        server_answer(
            ExternalResponseCode::Number(1044),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1045),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1049),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1054),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1142),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1143),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1146),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1364),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1471),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1862),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(3105),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(3118),
            ConnectorOutcome::Misconfiguration,
        ),
        server_answer(
            ExternalResponseCode::Number(1205),
            ConnectorOutcome::Transient,
        ),
        server_answer(
            ExternalResponseCode::Number(1213),
            ConnectorOutcome::Transient,
        ),
        server_answer(
            ExternalResponseCode::Class("22"),
            ConnectorOutcome::RecordRejection,
        ),
        server_answer(
            ExternalResponseCode::Class("23"),
            ConnectorOutcome::RecordRejection,
        ),
        server_answer(
            ExternalResponseCode::Class("08"),
            ConnectorOutcome::Transient,
        ),
    ],
};

impl EmitterDeclaration for MySqlTableEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::MySql),
        body: EmitterBodyForm::Values,
        payload: super::EmitterPayloadFormat::Parameters,
        batch: EmitterBatchLegality::Required { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: MySqlTablePublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "TABLE",
            name: LocatorName::External(MySqlTableName::DECLARATION),
        }),
        options: &[OptionDeclaration {
            keywords: "ON CONFLICT",
            presence: OptionPresence::Optional { default: None },
            form: OptionForm::Choice(&[
                OptionChoice {
                    name: "DO NOTHING",
                    value: None,
                    example: "ON CONFLICT DO NOTHING",
                },
                OptionChoice {
                    name: "DO UPDATE",
                    value: None,
                    example: "ON CONFLICT DO UPDATE",
                },
            ]),
        }],
        envelope: &[],
        properties: &[],
        external_code: Some(MYSQL_SERVER_ERROR_CODES),
        bounds: MYSQL_BOUNDS,
    };
}

impl EmitterEntityBody for MySqlTableEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::MySql,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    fn mapped_value_types(&self) -> Option<crate::MappedValueTypes> {
        Some(crate::MappedValueTypes::Columns)
    }

    fn value_mappings(&self) -> EmitterValueMappings<'_> {
        EmitterValueMappings::values(&self.values)
    }
}

/// One change an `ALTER MYSQL TABLE EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MySqlTableEmitterChange {
    /// `SET TABLE '<table>'`.
    Table(MySqlTableName),
    /// `SET ON CONFLICT … DO NOTHING|UPDATE`, or `DROP ON CONFLICT` where the action is the
    /// ordinary insert a statement that writes no `ON CONFLICT` makes.
    OnConflict(MySqlConflictAction),
    /// `SET MODE <mode>`.
    Mode(MySqlTablePublishingMode),
}

impl crate::EmitterEntityChange for MySqlTableEmitterChange {
    type Entity = MySqlTableEmitter;

    fn apply_to(
        &self,
        entity: &mut MySqlTableEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Table(table) => entity.table = table.clone(),
            Self::OnConflict(action) => {
                if *action == MySqlConflictAction::None
                    && entity.conflict_action == MySqlConflictAction::None
                {
                    return Err(error_stack::Report::new(
                        crate::AlterEmitterError::OptionNotWritten {
                            entity: <MySqlTableEmitter as crate::EmitterEntityModel>::KIND,
                            option: "ON CONFLICT",
                        },
                    ));
                }
                entity.conflict_action = action.clone();
            }
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Table(table) => format!("SET TABLE {}", crate::string_literal(table.as_str())),
            Self::OnConflict(action) => match action.conflict_clause() {
                Some(clause) => format!("SET {clause}"),
                None => "DROP ON CONFLICT".to_owned(),
            },
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector MySql = "MYSQL";
    /// What a MySQL emitter writes.
    pub enum MySqlEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum MySqlTableEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum MySqlEmitterChange;
    /// The entities a MySQL emitter writes.
    pub enum MySqlEmitterEntity {
        Table(MySqlTableEmitter, MySqlTablePublishingMode, MySqlTableEmitterChange) = "TABLE";
    }
}

super::publishing::emitter_modes! {
    pub enum MySqlTablePublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::external_name::external_names! {
    /// The case-preserving external table identifier this connector publishes to.
    pub struct MySqlTableName => table_path,
        label "mysql_table", example "Orders";
}

impl MySqlTableName {
    /// The validated database/table parts, with their exact spelling, for separate SQL quoting.
    pub fn parts(&self) -> impl Iterator<Item = &str> {
        self.as_str().split('.')
    }
}

fn table_path(text: &str) -> Result<(), super::external_name::ExternalNameError> {
    use super::external_name::{ExternalNameError, external_identifier};

    external_identifier(text)?;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the Plexus MYSQL TABLE locator has at most database and table parts"
        )
    )]
    const MAX_PARTS: usize = 2;
    // The shared lexical rule bounds the complete path to 128 bytes.
    if text.split('.').any(str::is_empty) {
        return Err(ExternalNameError::EmptyLevel { separator: '.' });
    }
    let levels = text.split('.').count();
    if levels > MAX_PARTS {
        return Err(ExternalNameError::TooManyLevels {
            max: MAX_PARTS,
            actual: levels,
        });
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the declared MySQL client contract")
)]
mod tests {
    use meticulous::OptionExt as _;

    use super::*;
    use crate::{ClientConfigEntry, ClientConfigSchemaError};

    #[test]
    fn pool_keys_declare_the_effective_defaults_and_current_overrides() {
        let config = vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: "mysql://127.0.0.1/nervix".to_string(),
        }];
        let effective = CLIENT_CONFIG.effective_entries(&config);
        for (key, expected) in [
            ("pool_acquire_timeout_ms", "30000"),
            ("pool_idle_timeout_ms", "0"),
            ("pool_maintenance_interval_ms", "1000"),
        ] {
            assert_eq!(
                effective
                    .iter()
                    .find(|entry| entry.key == key)
                    .map(|entry| entry.value.as_str()),
                Some(expected)
            );
        }
        let mut configured = config;
        for (key, value) in [
            ("pool_acquire_timeout_ms", "250"),
            ("pool_idle_timeout_ms", "1000"),
            ("pool_max_lifetime_ms", "1000"),
            ("pool_maintenance_interval_ms", "100"),
        ] {
            configured.push(ClientConfigEntry {
                key: key.to_string(),
                value: value.to_string(),
            });
        }
        CLIENT_CONFIG
            .validate(&configured)
            .expect("the MySQL pool declares these keys");
        assert_eq!(CLIENT_CONFIG.effective_entries(&configured), configured);
    }

    #[test]
    fn operation_deadlines_and_tls_identity_follow_the_shared_schema_rules() {
        let entries = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(key, value)| ClientConfigEntry {
                    key: (*key).to_string(),
                    value: (*value).to_string(),
                })
                .collect::<Vec<_>>()
        };
        let complete = entries(&[
            ("addr", "mysql://127.0.0.1/nervix?require_ssl=true"),
            ("timeout_ms", "1500"),
            ("tls_cert_file", "/mount/client.pem"),
            ("tls_key_file", "/mount/client-key.pem"),
        ]);
        CLIENT_CONFIG
            .validate(&complete)
            .expect("the declared deadline and paired identity are valid");
        for key in ["tls_cert_file", "tls_key_file"] {
            let mut incomplete = complete.clone();
            incomplete.retain(|entry| entry.key != key);
            let report = CLIENT_CONFIG
                .validate(&incomplete)
                .expect_err("identity files are paired");
            assert!(
                matches!(report.current_context(), ClientConfigSchemaError::RequiresKey { required, .. } if *required == key)
            );
        }
        for value in ["0", "-1", "1.5", "18446744073709551615"] {
            let invalid = entries(&[("addr", "mysql://127.0.0.1/nervix"), ("timeout_ms", value)]);
            let report = CLIENT_CONFIG
                .validate(&invalid)
                .expect_err("the operation bound must be schedulable");
            assert!(
                matches!(report.current_context(), ClientConfigSchemaError::InvalidValue { key, .. } if key == "timeout_ms")
            );
        }
    }

    #[test]
    fn every_plexus_type_has_its_declared_binding_and_a_duration_at_any_depth_is_rejected() {
        let length = std::num::NonZeroU32::new(2).assured("two is positive");
        for (ty, encoding) in [
            (ParseAsType::Bool, MySqlValueEncoding::BooleanInteger),
            (ParseAsType::U8, MySqlValueEncoding::SignedInteger),
            (ParseAsType::I8, MySqlValueEncoding::SignedInteger),
            (ParseAsType::U16, MySqlValueEncoding::SignedInteger),
            (ParseAsType::I16, MySqlValueEncoding::SignedInteger),
            (ParseAsType::U32, MySqlValueEncoding::SignedInteger),
            (ParseAsType::I32, MySqlValueEncoding::SignedInteger),
            (ParseAsType::I64, MySqlValueEncoding::SignedInteger),
            (ParseAsType::U64, MySqlValueEncoding::UnsignedInteger),
            (ParseAsType::F32, MySqlValueEncoding::Double),
            (ParseAsType::F64, MySqlValueEncoding::Double),
            (ParseAsType::String, MySqlValueEncoding::Utf8Bytes),
            (ParseAsType::Bytes, MySqlValueEncoding::Bytes),
            (ParseAsType::Datetime, MySqlValueEncoding::TimestampBytes),
            (
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::I64),
                },
                MySqlValueEncoding::JsonText,
            ),
            (
                ParseAsType::Array {
                    element: Box::new(ParseAsType::Vec {
                        element: Box::new(ParseAsType::String),
                    }),
                    len: length,
                },
                MySqlValueEncoding::JsonText,
            ),
            (ParseAsType::Duration, MySqlValueEncoding::Rejected),
            (
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::Duration),
                },
                MySqlValueEncoding::Rejected,
            ),
            (
                ParseAsType::Array {
                    element: Box::new(ParseAsType::Vec {
                        element: Box::new(ParseAsType::Duration),
                    }),
                    len: length,
                },
                MySqlValueEncoding::Rejected,
            ),
        ] {
            assert_eq!(MySqlValueEncoding::for_type(&ty), encoding, "{ty}");
        }
    }
}
