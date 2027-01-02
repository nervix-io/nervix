//! The BigQuery connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The BigQuery client and table emitter Models, their configuration and locator
//!   rules, the public mapped-value encoding contract, and the Google API error codes the
//!   connector classifies.
//! - **Depends on.** The shared emitter declarations, driver-free BigQuery declarations, and
//!   validated names.
//! - **Must not know.** The BigQuery Storage Write gRPC driver, HTTP client, protobuf encoder,
//!   or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::num::NonZeroU64;

use error_stack::Report;
use nervix_connector_bigquery_declarations as bigquery_decl;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferLimitScope, BufferLimitUnit, BufferName,
        BufferOverflow, BufferOwner, DeclaredBounds, DeclaredBuffer, DeclaredWait, OmittedDeadline,
        WaitBound,
    },
    configured_client::configured_client,
    entity_union::connector_emitters,
};
use crate::{
    ClientConfigEntry, ClientConfigSchemaError, ClientName, ConnectorKind, ConnectorOutcome,
    DeclaredEvents, EmitterBatchLegality, EmitterBodyForm, EmitterClientReference,
    EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities, EmitterReference,
    EmitterReferenceKind, EmitterValueMapping, EmitterValueMappings, ExternalCodeDeclaration,
    ExternalOutcomeDeclaration, ExternalResponseCode, LocatorDeclaration, LocatorName,
    LostInFlightDeclaration, ScalarEncoding, StoreEncoding, StoreEncodings, StorePrecision,
    StoreScalar,
};

configured_client!(BigQuery: required_request_limit, CreateClientBigQuery => BigQueryConfigEntry);

/// Validates the BigQuery client's rendered configuration beyond the shared schema rules:
/// HTTPS origins without userinfo/path/query/fragment, valid project/dataset IDs, and, for a client
/// that names `workload_service_account`, the account's address and Google's own origins alone.
///
/// The entries of `CONFIG` arrive alone and again with those of each block, so a rule about a
/// block's key holds only where the key is present.
pub fn validate_bigquery_client_config(
    entries: &[ClientConfigEntry],
) -> Result<(), Report<ClientConfigSchemaError>> {
    CreateClientBigQuery::<u64>::DECLARATION
        .config
        .validate_rendered(entries)?;
    let sign_in =
        bigquery_decl::SignInMethod::chosen_by(entries.iter().map(|entry| entry.key.as_str()));
    for entry in entries {
        if entry.key == bigquery_decl::ENDPOINT.name {
            sign_in.validate_endpoint(&entry.value)?;
        } else if entry.key == bigquery_decl::WRITE_ENDPOINT.name {
            sign_in.validate_write_endpoint(&entry.value)?;
        } else if entry.key == bigquery_decl::PROJECT.name {
            bigquery_decl::validate_project_id(&entry.value)?;
        } else if entry.key == bigquery_decl::DATASET.name {
            bigquery_decl::validate_dataset_id(&entry.value)?;
        } else if entry.key == bigquery_decl::WORKLOAD_SERVICE_ACCOUNT.name {
            bigquery_decl::ServiceAccountEmail::parse(&entry.value)?;
        }
    }
    Ok(())
}

/// The native types of values in a `BIGQUERY TABLE` append, including repeated and wrapped list
/// elements. The emitter checks each value against the destination table's schema recursively.
pub const BIGQUERY_STORE_ENCODINGS: StoreEncodings = {
    use StoreEncoding as E;
    use StoreScalar as S;
    const VALUES: [ScalarEncoding; StoreScalar::COUNT] = [
        ScalarEncoding::new(S::Bool, E::exact("BOOL")),
        ScalarEncoding::new(S::U8, E::exact("INT64")),
        ScalarEncoding::new(S::I8, E::exact("INT64")),
        ScalarEncoding::new(S::U16, E::exact("INT64")),
        ScalarEncoding::new(S::I16, E::exact("INT64")),
        ScalarEncoding::new(S::U32, E::exact("INT64")),
        ScalarEncoding::new(S::I32, E::exact("INT64")),
        ScalarEncoding::new(
            S::U64,
            E::exact("NUMERIC (scale-zero decimal digits, no floating-point step)"),
        ),
        ScalarEncoding::new(S::I64, E::exact("INT64")),
        ScalarEncoding::new(
            S::F32,
            E::Rejected {
                reason: "BigQuery has no 32-bit float column; cast explicitly to F64",
            },
        ),
        ScalarEncoding::new(
            S::F64,
            E::narrowed("FLOAT64", StorePrecision::NoNegativeZeroOrNaN),
        ),
        ScalarEncoding::new(S::String, E::exact("STRING")),
        ScalarEncoding::new(S::Bytes, E::exact("BYTES")),
        ScalarEncoding::new(
            S::Datetime,
            E::narrowed("TIMESTAMP", StorePrecision::WholeMicroseconds),
        ),
        ScalarEncoding::new(
            S::Duration,
            E::Rejected {
                reason: "no BigQuery column holds a DURATION losslessly",
            },
        ),
        ScalarEncoding::new(
            S::Decimal,
            E::narrowed(
                "NUMERIC or BIGNUMERIC (checked against column precision and scale)",
                StorePrecision::DestinationDecimal,
            ),
        ),
    ];
    StoreEncodings::new(
        VALUES,
        "BigQuery REPEATED field (or STRUCT<items ARRAY<...>> for optional and nested lists)",
        VALUES,
    )
};

pub type BigQueryValueMapping = EmitterValueMapping;

/// One table a BigQuery client appends rows into through the Storage Write API `_default` stream.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct BigQueryTableEmitter {
    pub mode: BigQueryTablePublishingMode,
    pub client: ClientName,
    pub table: BigQueryTableName,
    pub values: Vec<BigQueryValueMapping>,
}

impl BigQueryTableEmitter {
    /// Whether `column` is a valid writable BigQuery column name (excluding reserved system and
    /// change-data pseudocolumns).
    pub fn admits_value_key(&self, column: &str) -> bool {
        bigquery_decl::is_valid_column_name(column)
            && !bigquery_decl::is_reserved_pseudocolumn(column)
    }
}

const fn code(answer: &'static str, outcome: ConnectorOutcome) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Text(answer),
        outcome,
    }
}

/// Safe Google REST error reasons, Storage Write API row-error codes and gRPC status codes that
/// BigQuery emitters classify and expose in `error.external_code`.
pub const BIGQUERY_ERROR_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "BigQuery gRPC status, Google REST error reason or Storage Write row error code",
    form: "canonical Google reason, gRPC status name or Storage Write row error code",
    example: "FIELDS_ERROR",
    outcomes: &[
        code("FIELDS_ERROR", ConnectorOutcome::RecordRejection),
        code(
            "ROW_ERROR_CODE_UNSPECIFIED",
            ConnectorOutcome::RecordRejection,
        ),
        code("INVALID_VALUE", ConnectorOutcome::RecordRejection),
        code("PAYLOAD_TOO_LARGE", ConnectorOutcome::RecordRejection),
        code("UNAUTHENTICATED", ConnectorOutcome::Misconfiguration),
        code("PERMISSION_DENIED", ConnectorOutcome::Misconfiguration),
        code("NOT_FOUND", ConnectorOutcome::Misconfiguration),
        code("FAILED_PRECONDITION", ConnectorOutcome::Misconfiguration),
        code("SCHEMA_MISMATCH", ConnectorOutcome::Misconfiguration),
        code("authError", ConnectorOutcome::Misconfiguration),
        code("accessDenied", ConnectorOutcome::Misconfiguration),
        code("forbidden", ConnectorOutcome::Misconfiguration),
        code("billingNotEnabled", ConnectorOutcome::Misconfiguration),
        code("notFound", ConnectorOutcome::Misconfiguration),
        code("RESOURCE_EXHAUSTED", ConnectorOutcome::Transient),
        code("UNAVAILABLE", ConnectorOutcome::Transient),
        code("DEADLINE_EXCEEDED", ConnectorOutcome::Transient),
        code("ABORTED", ConnectorOutcome::Transient),
        code("INTERNAL", ConnectorOutcome::Transient),
        code("rateLimitExceeded", ConnectorOutcome::Transient),
        code("userRateLimitExceeded", ConnectorOutcome::Transient),
        code("quotaExceeded", ConnectorOutcome::Transient),
        code("backendError", ConnectorOutcome::Transient),
        code("internalError", ConnectorOutcome::Transient),
    ],
};

/// The buffer that holds one Storage Write API `AppendRows` request while it is encoded and sent.
pub const BIGQUERY_APPEND_REQUEST: BufferName = BufferName::new("append_request");
/// The largest protobuf message accepted by Storage Write, strictly below 20 MB.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Storage Write requires an AppendRows request below 20 MB"
    )
)]
pub const BIGQUERY_MAX_APPEND_ROWS_BYTES: NonZeroU64 = match NonZeroU64::new(19_999_999) {
    Some(limit) => limit,
    None => unreachable!(),
};
/// The capacity of an emitter's outbound AppendRows channel.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds the outbound channel of a sequential AppendRows stream"
    )
)]
pub const BIGQUERY_APPEND_STREAM_REQUESTS: u64 = 2;
/// The initial HTTP/2 receive window per stream for BigQuery's gRPC and REST clients.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "bounds admitted HTTP/2 response bytes per stream")
)]
pub const BIGQUERY_HTTP2_STREAM_WINDOW_BYTES: u64 = 256 * 1024;
/// The initial HTTP/2 receive window per connection for BigQuery's gRPC and REST clients.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "bounds admitted HTTP/2 response bytes per connection")
)]
pub const BIGQUERY_HTTP2_CONNECTION_WINDOW_BYTES: u64 = 512 * 1024;
/// The maximum decoded Storage Write API `AppendRowsResponse` size, in bytes (4 MiB).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "4 MiB holds AppendRowsResponse including updated_schema and row_errors while \
                  preventing unbounded allocation"
    )
)]
pub const BIGQUERY_GRPC_RESPONSE_BYTES: u64 = 4 * 1024 * 1024;
/// The maximum REST `tables.get` metadata response size, in bytes (4 MiB).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "4 MiB comfortably holds any BigQuery table schema metadata response while \
                  bounding memory against a misbehaving peer"
    )
)]
pub const BIGQUERY_TABLE_METADATA_BYTES: u64 = 4 * 1024 * 1024;

/// The maximum reply of Google's metadata server or IAM service to a client that signs in as a
/// service account, in bytes (16 KiB).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google documents at most 12,288 bytes for its longest access token, a federated \
                  one; 16 KiB holds it with the reply's other fields"
    )
)]
pub const BIGQUERY_SIGN_IN_REPLY_BYTES: u64 = 16 * 1024;

/// What the connector of a `BIGQUERY TABLE` holds and how long it waits.
const BIGQUERY_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            name: BIGQUERY_APPEND_REQUEST,
            owner: BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "serialized proto2 row allocations while sizing, packing and sending an \
                    AppendRows request, including the rows held in the outbound stream channel",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Within {
                    capacity: &BufferCapacity::CappedBatchBytes(
                        BIGQUERY_MAX_APPEND_ROWS_BYTES.get(),
                    ),
                    enclosing: &BufferCapacity::Scoped {
                        capacity: &BufferCapacity::Items {
                            count: BIGQUERY_APPEND_STREAM_REQUESTS,
                            unit: BufferLimitUnit::Requests,
                            detail: "requests queued for AppendRows",
                        },
                        scope: BufferLimitScope::PerStream,
                    },
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("response_window"),
            owner: BufferOwner::Operation,
            counting: BufferCounting::Unknown,
            holds: "BigQuery response bytes admitted by HTTP/2 flow control before the gRPC or \
                    REST client consumes them",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Within {
                    capacity: &BufferCapacity::Scoped {
                        capacity: &BufferCapacity::Bytes(BIGQUERY_HTTP2_STREAM_WINDOW_BYTES),
                        scope: BufferLimitScope::PerStream,
                    },
                    enclosing: &BufferCapacity::Scoped {
                        capacity: &BufferCapacity::Bytes(BIGQUERY_HTTP2_CONNECTION_WINDOW_BYTES),
                        scope: BufferLimitScope::PerConnection,
                    },
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("grpc_response"),
            owner: BufferOwner::Operation,
            counting: BufferCounting::Unknown,
            holds: "a decoded Storage Write API AppendRowsResponse, bounded by the gRPC client's \
                    max decoding message size",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Scoped {
                    capacity: &BufferCapacity::Bytes(BIGQUERY_GRPC_RESPONSE_BYTES),
                    scope: BufferLimitScope::PerResponse,
                },
                overflow: BufferOverflow::FailPublish,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("table_metadata"),
            owner: BufferOwner::Operation,
            counting: BufferCounting::Unknown,
            holds: "a REST tables.get metadata response read while verifying the destination table",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Scoped {
                    capacity: &BufferCapacity::Bytes(BIGQUERY_TABLE_METADATA_BYTES),
                    scope: BufferLimitScope::PerResponse,
                },
                overflow: BufferOverflow::FailPublish,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("sign_in_reply"),
            owner: BufferOwner::Operation,
            counting: BufferCounting::NoData,
            holds: "a reply of Google's metadata server or IAM service, read while a client that \
                    names workload_service_account signs in; the token of the machine's own \
                    identity is forgotten when the sign-in ends",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Scoped {
                    capacity: &BufferCapacity::Bytes(BIGQUERY_SIGN_IN_REPLY_BYTES),
                    scope: BufferLimitScope::PerResponse,
                },
                overflow: BufferOverflow::FailPublish,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("sign_in_token"),
            owner: BufferOwner::ClientPool,
            counting: BufferCounting::NoData,
            holds: "the access token of the client's workload_service_account, no longer than the \
                    reply it came in, which the client's emitters on a node share until it is \
                    renewed",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Bytes(BIGQUERY_SIGN_IN_REPLY_BYTES),
                overflow: BufferOverflow::FailPublish,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "a client place under the required MAX REQUESTS ceiling",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "DNS resolution, TCP connect and TLS handshake for REST and gRPC endpoints, and \
                   for each Google service a client that names workload_service_account signs in \
                   at",
            bound: WaitBound::Key {
                key: bigquery_decl::CONNECT_TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "one sign-in as the client's workload_service_account, its own or the one \
                   another emitter of the client is carrying out: the answers of Google's \
                   metadata server and IAM service together",
            bound: WaitBound::Key {
                key: bigquery_decl::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "one Storage Write API AppendRows attempt or tables.get metadata verification",
            bound: WaitBound::Key {
                key: bigquery_decl::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
    ],
    driver_limits: &[],
};

impl EmitterDeclaration for BigQueryTableEmitter {
    const STORE_ENCODINGS: Option<&'static StoreEncodings> = Some(&BIGQUERY_STORE_ENCODINGS);

    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::BigQuery),
        body: EmitterBodyForm::Values,
        payload: super::EmitterPayloadFormat::BigQueryProtoRows,
        batch: EmitterBatchLegality::Required { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: BigQueryTablePublishingMode::KINDS,
        lost_in_flight: LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "TABLE",
            name: LocatorName::External(BigQueryTableName::DECLARATION),
        }),
        options: &[],
        envelope: &[],
        external_code: Some(BIGQUERY_ERROR_CODES),
        bounds: BIGQUERY_BOUNDS,
    };
}

impl EmitterEntityBody for BigQueryTableEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::BigQuery,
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

    fn check_value_key(&self, key: &str) -> Result<(), super::external_name::ExternalNameError> {
        bigquery_column_name(key)
    }
}

fn bigquery_column_name(name: &str) -> Result<(), super::external_name::ExternalNameError> {
    use super::external_name::ExternalNameError;

    if name.is_empty() {
        return Err(ExternalNameError::Empty);
    }
    if name.len() > bigquery_decl::MAX_COLUMN_NAME_LEN {
        return Err(ExternalNameError::TooLong {
            max: bigquery_decl::MAX_COLUMN_NAME_LEN,
            actual: name.len(),
        });
    }
    let mut chars = name.chars();
    if let Some(first) = chars.next()
        && !(first.is_ascii_alphabetic() || first == '_')
    {
        return Err(ExternalNameError::InvalidFirstChar { ch: first });
    }
    if let Some(ch) = chars.find(|ch| !(ch.is_ascii_alphanumeric() || *ch == '_')) {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    if let Some(&reserved) = bigquery_decl::RESERVED_PSEUDOCOLUMNS
        .iter()
        .find(|reserved| name.eq_ignore_ascii_case(reserved))
    {
        return Err(ExternalNameError::Reserved { name: reserved });
    }
    Ok(())
}

/// One change an `ALTER BIGQUERY TABLE EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum BigQueryTableEmitterChange {
    /// `SET TABLE '<name>'`.
    Table(BigQueryTableName),
    /// `SET MODE <mode>`.
    Mode(BigQueryTablePublishingMode),
}

impl crate::EmitterEntityChange for BigQueryTableEmitterChange {
    type Entity = BigQueryTableEmitter;

    fn apply_to(
        &self,
        entity: &mut BigQueryTableEmitter,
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
    connector BigQuery = "BIGQUERY";
    /// What a BigQuery emitter writes.
    pub enum BigQueryEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum BigQueryTableEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum BigQueryEmitterChange;
    /// The entities a BigQuery emitter writes.
    pub enum BigQueryEmitterEntity {
        Table(BigQueryTableEmitter, BigQueryTablePublishingMode, BigQueryTableEmitterChange) = "TABLE";
    }
}

super::publishing::emitter_modes! {
    pub enum BigQueryTablePublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::external_name::external_names! {
    /// The literal BigQuery table identifier inside the client's project and dataset.
    pub struct BigQueryTableName => bigquery_table_name,
        label "bigquery_table", example "Readings";
}

fn bigquery_table_name(text: &str) -> Result<(), super::external_name::ExternalNameError> {
    use super::external_name::ExternalNameError;

    super::external_name::external_identifier(text)?;
    if text.len() > bigquery_decl::MAX_BIGQUERY_IDENTIFIER_LEN {
        return Err(ExternalNameError::TooLong {
            max: bigquery_decl::MAX_BIGQUERY_IDENTIFIER_LEN,
            actual: text.len(),
        });
    }
    if let Some(ch) = text
        .chars()
        .find(|ch| !(ch.is_ascii_alphanumeric() || *ch == '_' || *ch == '-'))
    {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    Ok(())
}

#[cfg(test)]
mod sign_in_properties;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the BigQuery vocabulary declarations")
)]
mod tests {
    use super::*;

    #[test]
    fn valid_bigquery_client_config_passes_and_rejects_bad_origins_and_ids() {
        let valid = vec![
            ClientConfigEntry {
                key: "endpoint".into(),
                value: "https://bigquery.googleapis.com".into(),
            },
            ClientConfigEntry {
                key: "project".into(),
                value: "nervix-test".into(),
            },
            ClientConfigEntry {
                key: "dataset".into(),
                value: "lab".into(),
            },
            ClientConfigEntry {
                key: "token_file".into(),
                value: "/tmp/access-token".into(),
            },
            ClientConfigEntry {
                key: "connect_timeout_ms".into(),
                value: "5000".into(),
            },
            ClientConfigEntry {
                key: "write_endpoint".into(),
                value: "https://bigquerystorage.googleapis.com".into(),
            },
            ClientConfigEntry {
                key: "timeout_ms".into(),
                value: "30000".into(),
            },
        ];
        assert!(validate_bigquery_client_config(&valid).is_ok());

        let mut bad_origin = valid.clone();
        bad_origin[0].value = "https://bigquery.googleapis.com/v2".into();
        assert!(validate_bigquery_client_config(&bad_origin).is_err());

        let mut bad_dataset = valid;
        bad_dataset[2].value = "bad-dataset".into();
        assert!(validate_bigquery_client_config(&bad_dataset).is_err());
    }

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }

    /// The `CONFIG` entries of a client that signs in as a Google service account.
    fn workload_config() -> Vec<ClientConfigEntry> {
        vec![
            entry("endpoint", "https://bigquery.googleapis.com"),
            entry("project", "nervix-test"),
            entry("dataset", "lab"),
            entry(
                "workload_service_account",
                "writer@nervix-test.iam.gserviceaccount.com",
            ),
            entry("connect_timeout_ms", "5000"),
        ]
    }

    fn refusal(entries: &[ClientConfigEntry]) -> ClientConfigSchemaError {
        validate_bigquery_client_config(entries)
            .expect_err("the configuration must be refused")
            .current_context()
            .clone()
    }

    #[test]
    fn a_client_signs_in_with_exactly_one_method() {
        let workload = workload_config();
        assert!(validate_bigquery_client_config(&workload).is_ok());

        let mut both = workload.clone();
        both.push(entry("token_file", "/tmp/access-token"));
        let refused = refusal(&both);
        assert!(
            refused.to_string().contains("token_file")
                && refused.to_string().contains("workload_service_account"),
            "{refused}"
        );

        let neither: Vec<_> = workload
            .iter()
            .filter(|entry| entry.key != "workload_service_account")
            .cloned()
            .collect();
        assert_eq!(
            refusal(&neither),
            ClientConfigSchemaError::MissingKeyGroup {
                groups: &[&["token_file"], &["workload_service_account"]],
            }
        );
    }

    #[test]
    fn a_service_accounts_credential_goes_to_google_alone() {
        let mut complete = workload_config();
        complete.push(entry(
            "write_endpoint",
            "https://bigquerystorage.googleapis.com",
        ));
        complete.push(entry("timeout_ms", "30000"));
        assert!(validate_bigquery_client_config(&complete).is_ok());

        for (key, value, expected) in [
            (
                "endpoint",
                "https://bigquery.example.com",
                bigquery_decl::GOOGLE_ENDPOINT_FORM,
            ),
            (
                "write_endpoint",
                "https://127.0.0.1:9060",
                bigquery_decl::GOOGLE_WRITE_ENDPOINT_FORM,
            ),
            (
                "workload_service_account",
                "someone@example.com",
                bigquery_decl::SERVICE_ACCOUNT_FORM,
            ),
        ] {
            let mut changed = complete.clone();
            let position = changed
                .iter()
                .position(|entry| entry.key == key)
                .expect("the complete configuration sets every key");
            changed[position].value = value.to_owned();
            assert_eq!(
                refusal(&changed),
                ClientConfigSchemaError::InvalidValue {
                    key: key.to_owned(),
                    expected,
                }
            );
        }

        complete.push(entry("tls_ca_file", "/tmp/ca.pem"));
        assert_eq!(
            refusal(&complete),
            ClientConfigSchemaError::MutuallyExclusive {
                first: "tls_ca_file",
                second: "workload_service_account",
            }
        );
    }

    #[test]
    fn table_name_rejects_decorators_and_qualifiers() {
        assert!(BigQueryTableName::parse("Readings").is_ok());
        assert!(BigQueryTableName::parse("Readings$20260101").is_err());
        assert!(BigQueryTableName::parse("dataset.Readings").is_err());
        assert!(BigQueryTableName::parse("Readings*").is_err());
    }
}
