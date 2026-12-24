//! The MongoDB connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The MongoDB client Model with its connection pool, the collection emitter Model with
//!   its conflict action, native BSON mapping, field-name admission, collection namespace budget
//!   and what it declares.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared emitter declarations and the names a body references.
//! - **Must not know.** The MongoDB driver, or how documents are written.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use meticulous::OptionExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DeclaredBounds, DeclaredBuffer, DeclaredWait,
        WaitBound,
    },
    configured_client::configured_client,
    entity_union::connector_emitters,
    external_name::{ExternalNameError, require_length},
};
use crate::{
    ClientName, ConnectorKind, ConnectorOutcome, EmitterBatchLegality, EmitterBodyForm,
    EmitterClientReference, EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities,
    EmitterReference, EmitterReferenceKind, EmitterValueMapping, EmitterValueMappings,
    ExternalCodeDeclaration, ExternalOutcomeDeclaration, ExternalResponseCode, LocatorDeclaration,
    LocatorName, OptionChoice, OptionDeclaration, OptionForm, OptionPresence, ScalarEncoding,
    StoreEncoding, StoreEncodings, StorePrecision, StoreScalar,
};

configured_client!(MongoDb: pooled, config CLIENT_CONFIG, CreateClientMongoDb => MongoDbConfigEntry);

/// The current keys this connector reads, shared by validation, completion and inspection.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{ClientConfigKey as K, ClientConfigSchema, ClientConfigValue as V};
    ClientConfigSchema::new(
        &[
            K::required("addr", V::DriverAddress),
            K::optional("database", V::String),
            K::TLS_CA,
            K::TLS_CERT,
            K::TLS_KEY,
        ],
        &[],
        &[],
    )
};

pub type MongoDbValueMapping = EmitterValueMapping;

impl MongoDbCollectionEmitter {
    /// BSON encodes a field name as a NUL-terminated string. Other characters retain their
    /// external spelling; server-side query and index restrictions are separate contracts.
    pub fn admits_value_key(&self, key: &str) -> bool {
        !key.contains('\0')
    }
}

/// The BSON document limit, including an identifier the driver or server adds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the BSON document limit enforced by MongoDB is 16 MiB"
    )
)]
pub const MONGODB_MAX_DOCUMENT_BYTES: u64 = 16 * 1024 * 1024;

/// The public Nervix collection contract bounds database, separator and collection together.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Plexus MONGODB COLLECTION namespace contract fixes its UTF-8 budget at 120 \
                  bytes"
    )
)]
pub const MONGODB_NAMESPACE_MAX_BYTES: usize = 120;

// A database is nonempty and its separator is one byte.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a namespace joins a nonempty database and a one-byte separator to its \
                  collection, which keeps the namespace budget less those two bytes"
    )
)]
const MAX_COLLECTION_BYTES: usize = MONGODB_NAMESPACE_MAX_BYTES - 2;
const _: () = assert!(MAX_COLLECTION_BYTES > 0);

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the BSON Decimal128 specification allows 34 coefficient digits"
    )
)]
const DECIMAL128_PRECISION: u8 = 34;

/// How a MongoDB write holds each mapped value as a native BSON value, at the top level and as the
/// element of an array alike. A `U64` above the signed 64-bit range has no BSON integer and a BSON
/// Date holds whole milliseconds, so values beyond those are refused; no BSON type holds a
/// `DURATION` losslessly.
pub const MONGODB_STORE_ENCODINGS: StoreEncodings = {
    use StoreEncoding as E;
    use StoreScalar as S;
    const INT32: StoreEncoding = E::exact("Int32");
    const INT64: StoreEncoding = E::exact("Int64");
    const VALUES: [ScalarEncoding; StoreScalar::COUNT] = [
        ScalarEncoding::new(S::Bool, E::exact("Boolean")),
        ScalarEncoding::new(S::U8, INT32),
        ScalarEncoding::new(S::I8, INT32),
        ScalarEncoding::new(S::U16, INT32),
        ScalarEncoding::new(S::I16, INT32),
        ScalarEncoding::new(S::U32, INT64),
        ScalarEncoding::new(S::I32, INT32),
        ScalarEncoding::new(
            S::U64,
            E::narrowed("Int64", StorePrecision::SignedSixtyFourBit),
        ),
        ScalarEncoding::new(S::I64, INT64),
        ScalarEncoding::new(
            S::F32,
            E::exact("Double, widened from F32, including NaN and infinities"),
        ),
        ScalarEncoding::new(S::F64, E::exact("Double, including NaN and infinities")),
        ScalarEncoding::new(S::String, E::exact("String")),
        ScalarEncoding::new(S::Bytes, E::exact("Binary with the Generic subtype")),
        ScalarEncoding::new(
            S::Datetime,
            E::narrowed(
                "Date, in Unix milliseconds",
                StorePrecision::WholeMilliseconds,
            ),
        ),
        ScalarEncoding::new(
            S::Duration,
            E::Rejected {
                reason: "no BSON type holds a DURATION losslessly",
            },
        ),
        ScalarEncoding::new(
            S::Decimal,
            E::narrowed(
                "Decimal128",
                StorePrecision::DecimalDigits {
                    maximum: DECIMAL128_PRECISION,
                },
            ),
        ),
    ];
    StoreEncodings::new(VALUES, "Array", VALUES)
};

/// One collection a MongoDB client writes documents into.
///
/// Its direct-value contract is [`MONGODB_STORE_ENCODINGS`]. Nulls retain their type's null
/// position, including within sequences, and field order follows `VALUES`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct MongoDbCollectionEmitter {
    pub mode: MongoDbCollectionPublishingMode,
    pub client: ClientName,
    pub collection: MongoDbCollectionName,
    pub values: Vec<MongoDbValueMapping>,
    pub conflict_action: MongoDbConflictAction,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MongoDbConflictAction {
    None,
    DoNothing { target: Vec<String> },
    DoUpdate { target: Vec<String> },
}

/// What the connector of a MONGODB COLLECTION holds and how long it waits.
const MONGODB_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        holds: "connections the pool holds",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("POOL SIZE MAX"),
            overflow: BufferOverflow::Backpressure,
        },
    }],
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, TCP and TLS",
            bound: WaitBound::Driver("connectTimeoutMS, 10 s"),
        },
        DeclaredWait {
            wait: "server selection",
            bound: WaitBound::Driver("30 s"),
        },
        DeclaredWait {
            wait: "the handshake, a pool wait, and a write",
            bound: WaitBound::Unbounded,
        },
    ],
    driver_limits: &[
        "A document above the declared BSON document limit is rejected.",
        "The driver sends a write again by itself: once after a network error or a retryable \
         server error on a replica set or sharded cluster, and up to twice with its own backoff \
         after an error the server labels as overload. A resent write carries the same \
         transaction number, so the server applies each document once. The connection string's \
         retryWrites, retryReads and maxAdaptiveRetries change this, and RETRY POLICY retries \
         what the driver leaves unresolved.",
    ],
};

/// MongoDB's NamespaceNotFound command code.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "MongoDB assigns NamespaceNotFound code 26")
)]
pub const MONGODB_NAMESPACE_NOT_FOUND_CODE: u32 = 26;

/// MongoDB's BSONObjectTooLarge document code.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "MongoDB assigns BSONObjectTooLarge code 10334")
)]
pub const MONGODB_BSON_OBJECT_TOO_LARGE_CODE: u32 = 10334;

/// The MongoDB codes that settle a document or identify a setup the operator needs to repair.
/// Other answers and failures without a server answer use the ordinary retry schedule.
pub const MONGODB_ERROR_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "MongoDB error code",
    form: "a decimal number",
    example: "11000",
    outcomes: &[
        mongo_code(13, ConnectorOutcome::Misconfiguration),
        mongo_code(18, ConnectorOutcome::Misconfiguration),
        mongo_code(
            MONGODB_NAMESPACE_NOT_FOUND_CODE,
            ConnectorOutcome::Misconfiguration,
        ),
        mongo_code(121, ConnectorOutcome::RecordRejection),
        mongo_code(
            MONGODB_BSON_OBJECT_TOO_LARGE_CODE,
            ConnectorOutcome::RecordRejection,
        ),
        mongo_code(11000, ConnectorOutcome::RecordRejection),
    ],
};

const fn mongo_code(code: u32, outcome: ConnectorOutcome) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(code),
        outcome,
    }
}

impl EmitterDeclaration for MongoDbCollectionEmitter {
    const STORE_ENCODINGS: Option<&'static StoreEncodings> = Some(&MONGODB_STORE_ENCODINGS);

    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::MongoDb),
        body: EmitterBodyForm::Values,
        payload: super::EmitterPayloadFormat::Bson,
        batch: EmitterBatchLegality::Required { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: MongoDbCollectionPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "COLLECTION",
            name: LocatorName::External(MongoDbCollectionName::DECLARATION),
        }),
        options: &[OptionDeclaration {
            keywords: "ON CONFLICT",
            presence: OptionPresence::Optional { default: None },
            form: OptionForm::Choice(&[
                OptionChoice {
                    name: "DO NOTHING",
                    value: None,
                    example: "ON CONFLICT ('id') DO NOTHING",
                },
                OptionChoice {
                    name: "DO UPDATE",
                    value: None,
                    example: "ON CONFLICT ('id') DO UPDATE",
                },
            ]),
        }],
        envelope: &[],
        properties: &[],
        external_code: Some(MONGODB_ERROR_CODES),
        bounds: MONGODB_BOUNDS,
    };
}

impl EmitterEntityBody for MongoDbCollectionEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::MongoDb,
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

/// Why an `ON CONFLICT` clause cannot be written for a MongoDB collection's `VALUES`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "conflict-clause validation returns pure declaration refusals"
    )
)]
pub enum MongoDbConflictError {
    #[error(
        "{connector} ON CONFLICT target column '{column}' is not mapped in VALUES",
        connector = ConnectorKind::MongoDb
    )]
    UnmappedTarget { column: String },
    #[error(
        "{connector} ON CONFLICT DO UPDATE requires at least one non-conflict VALUES field to update",
        connector = ConnectorKind::MongoDb
    )]
    NothingToUpdate,
}

impl MongoDbConflictAction {
    /// Checks this clause against the fields its write maps: every target field is mapped, and
    /// `DO UPDATE` leaves a mapped field outside its target to update.
    pub fn validate(&self, values: &[MongoDbValueMapping]) -> Result<(), MongoDbConflictError> {
        let target = match self {
            Self::None => return Ok(()),
            Self::DoNothing { target } | Self::DoUpdate { target } => target,
        };
        let mapped: std::collections::BTreeSet<&str> = values
            .iter()
            .map(|mapping| mapping.column.as_str())
            .collect();
        for column in target {
            if !mapped.contains(column.as_str()) {
                return Err(MongoDbConflictError::UnmappedTarget {
                    column: column.clone(),
                });
            }
        }
        if let Self::DoUpdate { target } = self {
            let targeted: std::collections::BTreeSet<&str> =
                target.iter().map(String::as_str).collect();
            let updates_a_field = values
                .iter()
                .any(|mapping| !targeted.contains(mapping.column.as_str()));
            if !updates_a_field {
                return Err(MongoDbConflictError::NothingToUpdate);
            }
        }
        Ok(())
    }
}

/// One change an `ALTER MONGODB COLLECTION EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MongoDbCollectionEmitterChange {
    /// `SET COLLECTION '<collection>'`.
    Collection(MongoDbCollectionName),
    /// `SET ON CONFLICT … DO NOTHING|UPDATE`, or `DROP ON CONFLICT` where the action is the
    /// ordinary insert a statement that writes no `ON CONFLICT` makes.
    OnConflict(MongoDbConflictAction),
    /// `SET MODE <mode>`.
    Mode(MongoDbCollectionPublishingMode),
}

impl crate::EmitterEntityChange for MongoDbCollectionEmitterChange {
    type Entity = MongoDbCollectionEmitter;

    fn apply_to(
        &self,
        entity: &mut MongoDbCollectionEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Collection(collection) => entity.collection = collection.clone(),
            Self::OnConflict(action) => {
                if *action == MongoDbConflictAction::None
                    && entity.conflict_action == MongoDbConflictAction::None
                {
                    return Err(error_stack::Report::new(
                        crate::AlterEmitterError::OptionNotWritten {
                            entity: <MongoDbCollectionEmitter as crate::EmitterEntityModel>::KIND,
                            option: "ON CONFLICT",
                        },
                    ));
                }
                action.validate(&entity.values).map_err(|error| {
                    error_stack::Report::new(error).change_context(
                        crate::AlterEmitterError::ConflictAction {
                            entity: <MongoDbCollectionEmitter as crate::EmitterEntityModel>::KIND,
                        },
                    )
                })?;
                entity.conflict_action = action.clone();
            }
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Collection(collection) => format!(
                "SET COLLECTION {}",
                crate::string_literal(collection.as_str())
            ),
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
    connector MongoDb = "MONGODB";
    /// What a MongoDB emitter writes.
    pub enum MongoDbEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum MongoDbCollectionEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum MongoDbEmitterChange;
    /// The entities a MongoDB emitter writes.
    pub enum MongoDbEmitterEntity {
        Collection(MongoDbCollectionEmitter, MongoDbCollectionPublishingMode, MongoDbCollectionEmitterChange) = "COLLECTION";
    }
}

super::publishing::emitter_modes! {
    pub enum MongoDbCollectionPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::external_name::external_names! {
    /// The case-preserving external collection identifier this connector publishes to.
    pub struct MongoDbCollectionName => mongodb_collection_rule,
        label "mongodb_collection", example "Orders";
}

fn mongodb_collection_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, MAX_COLLECTION_BYTES)?;
    if let Some(ch) = text.chars().find(|ch| matches!(ch, '\0' | '$')) {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    if text.starts_with("system.") || text.contains(".system.") {
        return Err(ExternalNameError::Reserved {
            name: "a system collection",
        });
    }
    Ok(())
}

impl MongoDbCollectionName {
    /// Check the complete namespace after the client's database has been resolved.
    pub fn validate_namespace(&self, database: &str) -> error_stack::Result<(), ExternalNameError> {
        if database.is_empty() {
            return Err(error_stack::Report::new(ExternalNameError::Empty));
        }
        let bytes = database
            .len()
            .checked_add(1)
            .assured("a Rust string is at most isize::MAX bytes before adding its separator");
        let bytes = bytes.checked_add(self.as_str().len()).assured(
            "the database fits isize::MAX and the validated collection holds at most 118 bytes, \
             so their namespace fits usize",
        );
        if bytes > MONGODB_NAMESPACE_MAX_BYTES {
            return Err(error_stack::Report::new(ExternalNameError::TooLong {
                max: MONGODB_NAMESPACE_MAX_BYTES,
                actual: bytes,
            }));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
