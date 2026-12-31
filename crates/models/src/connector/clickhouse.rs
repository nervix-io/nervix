//! The ClickHouse connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The ClickHouse client and table emitter Models, their configuration and locator
//!   rules, the public mapped-value encoding contract, and what each exception ClickHouse answers
//!   with means for an insert.
//! - **Depends on.** The shared emitter declarations and the names a body references.
//! - **Must not know.** The ClickHouse driver or the row writer's implementation.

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
};
use crate::{
    ClientConfigEntry, ClientConfigKey, ClientConfigSchemaError, ClientName, ConnectorKind,
    EmitterBatchLegality, EmitterBodyForm, EmitterClientReference, EmitterDeclaration,
    EmitterEntityBody, EmitterEntityCapabilities, EmitterReference, EmitterReferenceKind,
    EmitterValueMapping, EmitterValueMappings, LocatorDeclaration, LocatorName, ScalarEncoding,
    StoreEncoding, StoreEncodings, StorePrecision, StoreScalar,
};

configured_client!(ClickHouse: request_limit, CreateClientClickHouse => ClickHouseConfigEntry);

/// The ClickHouse transport relationship in addition to the declared key and value schema.
/// Validation happens after configuration templates and resource mounts have been rendered.
pub fn validate_clickhouse_client_config(
    entries: &[ClientConfigEntry],
) -> Result<(), Report<ClientConfigSchemaError>> {
    use nervix_connector_clickhouse_declarations::{ADDR, TLS_FILES};

    if entries
        .iter()
        .find(|entry| entry.key == ADDR.name)
        .and_then(|entry| url::Url::parse(&entry.value).ok())
        .is_some_and(|address| address.scheme() == "http")
    {
        for key in TLS_FILES {
            if entries.iter().any(|entry| entry.key == key.name) {
                return Err(Report::new(ClientConfigSchemaError::InvalidValue {
                    key: key.name.to_string(),
                    expected: "an HTTPS addr when TLS files are configured",
                }));
            }
        }
    }
    CreateClientClickHouse::<u64>::DECLARATION
        .config
        .validate_rendered(entries)
}

/// The native types of values in a `CLICKHOUSE TABLE` insert, including array elements.
/// The emitter checks each value against the destination column's declared type and precision.
pub const CLICKHOUSE_STORE_ENCODINGS: StoreEncodings = {
    use StoreEncoding as E;
    use StoreScalar as S;
    const VALUES: [ScalarEncoding; StoreScalar::COUNT] = [
        ScalarEncoding::new(S::Bool, E::exact("Bool")),
        ScalarEncoding::new(S::U8, E::exact("UInt8")),
        ScalarEncoding::new(S::I8, E::exact("Int8")),
        ScalarEncoding::new(S::U16, E::exact("UInt16")),
        ScalarEncoding::new(S::I16, E::exact("Int16")),
        ScalarEncoding::new(S::U32, E::exact("UInt32")),
        ScalarEncoding::new(S::I32, E::exact("Int32")),
        ScalarEncoding::new(S::U64, E::exact("UInt64")),
        ScalarEncoding::new(S::I64, E::exact("Int64")),
        ScalarEncoding::new(S::F32, E::exact("Float32, including NaN and infinities")),
        ScalarEncoding::new(S::F64, E::exact("Float64, including NaN and infinities")),
        ScalarEncoding::new(S::String, E::exact("UTF-8 bytes in String")),
        ScalarEncoding::new(S::Bytes, E::exact("raw octets in String")),
        ScalarEncoding::new(
            S::Datetime,
            E::exact("DateTime64, checked against the destination column's precision"),
        ),
        ScalarEncoding::new(
            S::Duration,
            E::Rejected {
                reason: "no ClickHouse column holds a DURATION losslessly",
            },
        ),
        ScalarEncoding::new(
            S::Decimal,
            E::narrowed("Decimal(P, S)", StorePrecision::DestinationDecimal),
        ),
    ];
    StoreEncodings::new(VALUES, "ClickHouse Array", VALUES)
};

pub type ClickHouseValueMapping = EmitterValueMapping;

/// One table a ClickHouse client inserts rows into.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ClickHouseTableEmitter {
    pub mode: ClickHouseTablePublishingMode,
    pub client: ClientName,
    pub table: ClickHouseTableName,
    pub values: Vec<ClickHouseValueMapping>,
}

/// One answer of the exception table and what it means for the rows of an insert.
const fn exception(
    answer: &'static str,
    outcome: crate::ConnectorOutcome,
) -> crate::ExternalOutcomeDeclaration {
    crate::ExternalOutcomeDeclaration {
        answer: crate::ExternalResponseCode::Text(answer),
        outcome,
    }
}

/// What each answer ClickHouse gives a ClickHouse table emitter means, by the exception it names.
///
/// ClickHouse's HTTP interface answers a refusal with text only, which names its exception in
/// parentheses after the message, such as `Table default.orders does not exist. (UNKNOWN_TABLE)`.
/// Each row names one exception that way, and the emitter reads the exception the answer names
/// last, because the message before it can quote the refused row. The name without its
/// parentheses is what an error route reads as `error.external_code`.
///
/// A row the table will never take is refused for its rows: a value ClickHouse cannot parse as its
/// column's type (the `CANNOT_PARSE_*` exceptions of a row's value), a null for a column that holds
/// none, a string longer than its column and a violated constraint. A body larger than the HTTP
/// interface accepts is refused as over the destination's limit, and names no exception. A setup the
/// operator has to repair is a misconfiguration: a refused login (`AUTHENTICATION_FAILED`, and
/// `REQUIRED_PASSWORD`, which ClickHouse answers a wrong password of its `default` user with), a
/// missing privilege, a read-only user, and a database, table or mapped column that does not exist.
/// Every other answer, and every failure ClickHouse did not answer, is transient.
pub const CLICKHOUSE_EXCEPTION_NAMES: crate::ExternalCodeDeclaration =
    crate::ExternalCodeDeclaration {
        space: "ClickHouse exception name",
        form: "upper-case words joined by underscores, the exception ClickHouse refused a row or \
               the write with",
        example: "VIOLATED_CONSTRAINT",
        outcomes: &[
            exception(
                "(CANNOT_PARSE_TEXT)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_ESCAPE_SEQUENCE)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_QUOTED_STRING)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_INPUT_ASSERTION_FAILED)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_DATE)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_DATETIME)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_NUMBER)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_UUID)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_BOOL)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_IPV4)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_PARSE_IPV6)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(TOO_LARGE_STRING_SIZE)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(VIOLATED_CONSTRAINT)",
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                CLICKHOUSE_PAYLOAD_TOO_LARGE,
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                CLICKHOUSE_REQUEST_ENTITY_TOO_LARGE,
                crate::ConnectorOutcome::RecordRejection,
            ),
            exception(
                "(AUTHENTICATION_FAILED)",
                crate::ConnectorOutcome::Misconfiguration,
            ),
            exception(
                "(REQUIRED_PASSWORD)",
                crate::ConnectorOutcome::Misconfiguration,
            ),
            exception("(ACCESS_DENIED)", crate::ConnectorOutcome::Misconfiguration),
            exception("(READONLY)", crate::ConnectorOutcome::Misconfiguration),
            exception(
                "(UNKNOWN_DATABASE)",
                crate::ConnectorOutcome::Misconfiguration,
            ),
            exception("(UNKNOWN_TABLE)", crate::ConnectorOutcome::Misconfiguration),
            exception(
                "(NO_SUCH_COLUMN_IN_TABLE)",
                crate::ConnectorOutcome::Misconfiguration,
            ),
            exception("(INCORRECT_DATA)", crate::ConnectorOutcome::Transient),
            exception("(TYPE_MISMATCH)", crate::ConnectorOutcome::Transient),
        ],
    };

/// The answer of an HTTP interface that refused an insert body as larger than it accepts, as the
/// driver renders a `413` that carries no ClickHouse exception, under each name HTTP gives it.
pub const CLICKHOUSE_PAYLOAD_TOO_LARGE: &str = "413 Payload Too Large";
/// See [`CLICKHOUSE_PAYLOAD_TOO_LARGE`].
pub const CLICKHOUSE_REQUEST_ENTITY_TOO_LARGE: &str = "413 Request Entity Too Large";

/// What the connector of a CLICKHOUSE TABLE holds and how long it waits.
const CLICKHOUSE_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        name: BufferName::new("encoded_rows"),
        owner: crate::BufferOwner::Operation,
        counting: BufferCounting::Unknown,
        holds: "the rows of one write, encoded whole in the insert's format before the first \
                insert that carries them is sent",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting(
                "MAX BATCH SIZE of the emitter's FLUSH, which counts the rows before they are \
                 encoded; FLUSH IMMEDIATE sends a write of any size",
            ),
            overflow: BufferOverflow::Backpressure,
        },
    }],
    waits: &[
        DeclaredWait {
            wait: "room to run a request when the client sets MAX REQUESTS",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "an insert: connection, TLS, upload and the response",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "the table's column description, a DESCRIBE TABLE query: connection, TLS and \
                   the response",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
    ],
    driver_limits: &[],
};

impl EmitterDeclaration for ClickHouseTableEmitter {
    const STORE_ENCODINGS: Option<&'static StoreEncodings> = Some(&CLICKHOUSE_STORE_ENCODINGS);

    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::ClickHouse),
        body: EmitterBodyForm::Values,
        payload: super::EmitterPayloadFormat::ClickHouseRowBinary,
        batch: EmitterBatchLegality::Required { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: ClickHouseTablePublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Partial(crate::PartialTransfers {
            unit: crate::TransferUnit::ClickHouseInsertRows,
            modes: &[crate::EmitterPublishingModeKind::RequestAck],
            transports: crate::LostInFlightTransports::Any,
        }),
        locator: Some(LocatorDeclaration {
            keywords: "TABLE",
            name: LocatorName::External(ClickHouseTableName::DECLARATION),
        }),
        options: &[],
        envelope: &[],
        external_code: Some(CLICKHOUSE_EXCEPTION_NAMES),
        bounds: CLICKHOUSE_BOUNDS,
    };
}

impl EmitterEntityBody for ClickHouseTableEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::ClickHouse,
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
}

/// One change an `ALTER CLICKHOUSE TABLE EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ClickHouseTableEmitterChange {
    /// `SET TABLE '<name>'`.
    Table(ClickHouseTableName),
    /// `SET MODE <mode>`.
    Mode(ClickHouseTablePublishingMode),
}

impl crate::EmitterEntityChange for ClickHouseTableEmitterChange {
    type Entity = ClickHouseTableEmitter;

    fn apply_to(
        &self,
        entity: &mut ClickHouseTableEmitter,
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
    connector ClickHouse = "CLICKHOUSE";
    /// What a ClickHouse emitter writes.
    pub enum ClickHouseEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum ClickHouseTableEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum ClickHouseEmitterChange;
    /// The entities a ClickHouse emitter writes.
    pub enum ClickHouseEmitterEntity {
        Table(ClickHouseTableEmitter, ClickHouseTablePublishingMode, ClickHouseTableEmitterChange) = "TABLE";
    }
}

super::publishing::emitter_modes! {
    pub enum ClickHouseTablePublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::external_name::external_names! {
    /// The case-preserving external table identifier this connector publishes to.
    pub struct ClickHouseTableName => clickhouse_table_name,
        label "clickhouse_table", example "sales.Orders";
}

fn clickhouse_table_name(text: &str) -> Result<(), super::external_name::ExternalNameError> {
    use super::external_name::ExternalNameError;

    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "ClickHouse table locators name a table or database.table"
        )
    )]
    const MAX_TABLE_LEVELS: usize = 2;

    super::external_name::external_identifier(text)?;
    let mut levels = 0;
    for level in text.split('.') {
        if level.is_empty() {
            return Err(ExternalNameError::EmptyLevel { separator: '.' });
        }
        levels += 1;
    }
    if levels > MAX_TABLE_LEVELS {
        return Err(ExternalNameError::TooManyLevels {
            max: MAX_TABLE_LEVELS,
            actual: levels,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    #[test]
    fn client_declares_positive_connection_intervals() {
        let entries = vec![
            ClientConfigEntry {
                key: "addr".into(),
                value: "http://localhost:8123".into(),
            },
            ClientConfigEntry {
                key: "timeout_ms".into(),
                value: "5000".into(),
            },
            ClientConfigEntry {
                key: "tcp_keepalive_ms".into(),
                value: "30000".into(),
            },
            ClientConfigEntry {
                key: "pool_idle_timeout_ms".into(),
                value: "250".into(),
            },
        ];
        let schema = CreateClientClickHouse::<u64>::DECLARATION.config;
        schema
            .validate_rendered(&entries)
            .assured("the declared connection intervals configure a ClickHouse client");
        for name in ["tcp_keepalive_ms", "pool_idle_timeout_ms"] {
            for invalid in ["0", "invalid", "-1", "1.5", "18446744073709551615"] {
                let mut invalid_entries = entries.clone();
                let entry = invalid_entries
                    .iter_mut()
                    .find(|entry| entry.key == name)
                    .assured("the fixture contains both connection intervals");
                entry.value = invalid.to_string();
                let refusal = schema
                    .validate_rendered(&invalid_entries)
                    .expect_err("connection intervals must be positive schedulable milliseconds");
                assert!(
                    matches!(refusal.current_context(),
                    ClientConfigSchemaError::InvalidValue { key, .. } if key == name),
                    "{name}={invalid}: {refusal:#}"
                );
            }
        }
    }

    #[test]
    fn table_name_keeps_one_or_two_nonempty_case_sensitive_levels() {
        for name in ["Orders", "sales.Orders", "A-1.B_2"] {
            assert_eq!(ClickHouseTableName::parse(name).unwrap().as_str(), name);
        }
        for name in ["", ".", ".Orders", "sales.", "sales..Orders", "a.b.c"] {
            assert!(ClickHouseTableName::parse(name).is_err(), "{name:?}");
        }
    }

    #[test]
    fn client_requires_a_positive_timeout_and_trust_for_https() {
        let entries = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(key, value)| crate::ClientConfigEntry {
                    key: (*key).to_string(),
                    value: (*value).to_string(),
                })
                .collect::<Vec<_>>()
        };
        let schema = CreateClientClickHouse::<u64>::DECLARATION.config;
        let missing = schema.validate_rendered(&entries(&[("addr", "http://localhost:8123")]));
        assert!(matches!(
            missing.unwrap_err().current_context(),
            crate::ClientConfigSchemaError::MissingRequired { key: "timeout_ms" }
        ));
        let zero = schema.validate_rendered(&entries(&[
            ("addr", "http://localhost:8123"),
            ("timeout_ms", "0"),
        ]));
        assert!(matches!(
            zero.unwrap_err().current_context(),
            crate::ClientConfigSchemaError::InvalidValue { key, .. } if key == "timeout_ms"
        ));
        let no_trust = schema.validate_rendered(&entries(&[
            ("addr", "https://localhost:8123"),
            ("timeout_ms", "100"),
        ]));
        assert!(matches!(
            no_trust.unwrap_err().current_context(),
            crate::ClientConfigSchemaError::RequiresKey {
                key: "addr",
                required: "tls_ca_file"
            }
        ));
        for key in ["tls_ca_file", "tls_cert_file", "tls_key_file"] {
            let config = entries(&[
                ("addr", "http://localhost:8123"),
                ("timeout_ms", "100"),
                (key, "/tmp/tls.pem"),
            ]);
            let error = validate_clickhouse_client_config(&config).unwrap_err();
            assert!(matches!(
                error.current_context(),
                crate::ClientConfigSchemaError::InvalidValue { key: actual, .. } if actual == key
            ));
        }
        assert!(
            validate_clickhouse_client_config(&entries(&[
                ("addr", "https://localhost:8123"),
                ("timeout_ms", "100"),
                ("tls_ca_file", "/tmp/ca.pem"),
            ]))
            .is_ok()
        );
    }

    #[test]
    fn bolero_clickhouse_tls_pairing_matches_the_transport_contract() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(32)
            .with_type::<[u8; 16]>()
            .for_each(|bytes| {
                let hosts = ["localhost", "127.0.0.1", "[::1]", "warehouse.example.test"];
                let host = hosts[usize::from(bytes[0]) % hosts.len()];
                let port = u16::from_le_bytes([bytes[1], bytes[2]]).max(1);
                let timeout = u32::from(u16::from_le_bytes([bytes[3], bytes[4]])) + 1;
                for scheme in ["http", "https"] {
                    for mask in 0_u8..8 {
                        let trust = mask & 1 != 0;
                        let certificate = mask & 2 != 0;
                        let private_key = mask & 4 != 0;
                        let mut entries = vec![
                            ClientConfigEntry {
                                key: "addr".into(),
                                value: format!("{scheme}://{host}:{port}/warehouse/{}", bytes[5]),
                            },
                            ClientConfigEntry {
                                key: "timeout_ms".into(),
                                value: timeout.to_string(),
                            },
                        ];
                        for (present, key) in [
                            (trust, "tls_ca_file"),
                            (certificate, "tls_cert_file"),
                            (private_key, "tls_key_file"),
                        ] {
                            if present {
                                entries.push(ClientConfigEntry {
                                    key: key.into(),
                                    value: format!("/mounted trust/{}/{key}.pem", bytes[6]),
                                });
                            }
                        }
                        let offset = usize::from(bytes[7]) % entries.len();
                        entries.rotate_left(offset);
                        if bytes[8] & 1 != 0 {
                            entries.reverse();
                        }

                        let result = validate_clickhouse_client_config(&entries);
                        let accepted = match scheme {
                            "http" => mask == 0,
                            _ => trust && certificate == private_key,
                        };
                        assert_eq!(result.is_ok(), accepted, "{scheme}, TLS mask {mask}");
                        if let Err(report) = result {
                            let expected = if scheme == "http" {
                                let key = match mask {
                                    1 | 3 | 5 | 7 => "tls_ca_file",
                                    2 | 6 => "tls_cert_file",
                                    _ => "tls_key_file",
                                };
                                matches!(report.current_context(), ClientConfigSchemaError::InvalidValue { key: actual, .. } if actual == key)
                            } else {
                                let (key, required) = match (certificate, private_key) {
                                    (true, false) => ("tls_cert_file", "tls_key_file"),
                                    (false, true) => ("tls_key_file", "tls_cert_file"),
                                    _ => ("addr", "tls_ca_file"),
                                };
                                matches!(report.current_context(), ClientConfigSchemaError::RequiresKey { key: actual, required: actual_required } if *actual == key && *actual_required == required)
                            };
                            assert!(expected, "{scheme}, TLS mask {mask}: {report:#}");
                        }
                    }
                }
            });
    }
}
