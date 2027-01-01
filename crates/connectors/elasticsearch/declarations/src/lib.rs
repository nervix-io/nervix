//! The names and limits Elasticsearch client statements declare.
//!
//! Layer: connector declarations.
//! - **Owns.** Setting names, client block and file roles, and transfer buffer bounds.
//! - **Depends on.** The driver-free connector declaration contract.
//! - **Must not know.** Models, HTTP libraries, resource loading or runtime scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the Elasticsearch configuration vocabulary"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "describes Elasticsearch without a driver dependency"
    )
)]

use nervix_connector_declarations::{
    ClientConfigBlock, ClientConfigEntity, ClientConfigFile, ClientConfigKey, ClientConfigReaders,
    ClientConfigSchema, ClientConfigValue, ClosedValueField, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind, ElasticsearchEmitterEntity,
    EmitterEntityKind, ValueFieldPresence, ValueFieldRule,
};

pub const INDEX_WRITER: EmitterEntityKind =
    EmitterEntityKind::Elasticsearch(ElasticsearchEmitterEntity::Index);
pub const DATA_STREAM_WRITER: EmitterEntityKind =
    EmitterEntityKind::Elasticsearch(ElasticsearchEmitterEntity::DataStream);
pub const DATA_STREAM_TIMESTAMP: ClosedValueField = ClosedValueField {
    key: "@timestamp",
    presence: ValueFieldPresence::Required,
    rule: ValueFieldRule::Timestamp,
};
pub const ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("endpoint", ClientConfigValue::Origin(&["https"]));
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT.as_required();
pub const API_KEY_FILE: ClientConfigKey = ClientConfigKey::optional(
    "api_key_file",
    ClientConfigValue::File(ClientConfigFile::MountedFile),
)
.secret()
.from_mount();
pub const BEARER_TOKEN_FILE: ClientConfigKey = ClientConfigKey::optional(
    "bearer_token_file",
    ClientConfigValue::File(ClientConfigFile::AccessToken),
)
.secret()
.from_mount();
pub const PASSWORD_FILE: ClientConfigKey = ClientConfigKey::optional(
    "password_file",
    ClientConfigValue::File(ClientConfigFile::MountedFile),
)
.secret()
.from_mount();
pub const USERNAME: ClientConfigKey =
    ClientConfigKey::optional("username", ClientConfigValue::String);
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.from_mount();
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.as_required().in_block(
    ClientConfigBlock::Emitter,
    ClientConfigReaders::Only(&[
        ClientConfigEntity::Emitter(INDEX_WRITER),
        ClientConfigEntity::Emitter(DATA_STREAM_WRITER),
    ]),
);

/// Elasticsearch measures an explicitly supplied document ID in UTF-8 bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Elasticsearch accepts at most 512 bytes for a document ID"
    )
)]
pub const MAX_DOCUMENT_ID_BYTES: usize = 512;

/// Elasticsearch measures a concrete index name in UTF-8 bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Elasticsearch accepts at most 255 bytes for an index name"
    )
)]
pub const MAX_INDEX_NAME_BYTES: usize = 255;

/// A supplied ID has a nonzero, representable UTF-8 byte count.
pub const fn admits_document_id_size(bytes: usize) -> bool {
    bytes > 0 && bytes <= MAX_DOCUMENT_ID_BYTES
}
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "one millisecond contains one million nanoseconds")
)]
const NANOS_PER_MILLISECOND: i64 = 1_000_000;

/// An Elasticsearch `date` holds a timestamp only at whole-millisecond precision.
pub const fn admits_date_millis(nanos: i64) -> bool {
    is_whole_millisecond(nanos % NANOS_PER_MILLISECOND)
}

const fn is_whole_millisecond(nanosecond_remainder: i64) -> bool {
    nanosecond_remainder == 0
}

/// An Elasticsearch `date_nanos` holds nanoseconds from the Unix epoch.
pub const fn admits_date_nanos(nanos: i64) -> bool {
    nanos >= 0
}

/// One mounted file contains a single credential.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the mounted Elasticsearch credential file holds one bounded line of at most 4 \
                  KiB"
    )
)]
pub const MAX_CREDENTIAL_FILE_BYTES: u64 = 4096;
/// The maximum mounted CA bundle the client reads.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the mounted CA reader contract admits one PEM bundle up to 1 MiB"
    )
)]
pub const MAX_CA_FILE_BYTES: u64 = 1024 * 1024;
/// Bound the part of a reply that may be retained, even when the service returns rich errors.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the projected-result reader admits 16 MiB, which also bounds the number of \
                  documents admitted per attempt"
    )
)]
pub const MAX_BULK_REPLY_BYTES: u64 = 16 * 1024 * 1024;
/// Room for the projected top-level results and request error type.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the supported projected response envelope contains only fixed JSON keys, scalar \
                  counters and a bounded service error type"
    )
)]
pub const BULK_REPLY_ENVELOPE_BYTES: u64 = 512;
/// Room for one projected item, including maximum JSON escapes in the index and supplied ID.
/// A string's encoded JSON needs at most six bytes for every byte of UTF-8 it holds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the projection needs up to six bytes per index and ID byte, plus 512 bytes for \
                  its fixed keys, result, status and shard counters"
    )
)]
pub const BULK_REPLY_ITEM_BYTES: usize = (MAX_INDEX_NAME_BYTES + MAX_DOCUMENT_ID_BYTES) * 6 + 512;
/// Bound the metadata used to verify a single provisioned index.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the index verification reader admits a single concrete index metadata document \
                  up to 4 MiB"
    )
)]
pub const MAX_INDEX_METADATA_BYTES: u64 = 4 * 1024 * 1024;

pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        API_KEY_FILE,
        BEARER_TOKEN_FILE,
        CONNECT_TIMEOUT,
        ENDPOINT,
        PASSWORD_FILE,
        TIMEOUT,
        TLS_CA,
        USERNAME,
    ],
    &[],
    &[],
)
.with_required_key_groups(&[
    &[API_KEY_FILE.name],
    &[PASSWORD_FILE.name, USERNAME.name],
    &[BEARER_TOKEN_FILE.name],
])
.with_single_use(&[ClientConfigBlock::Emitter]);

pub struct ElasticsearchDeclarations;

impl ConnectorDeclarations for ElasticsearchDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Elasticsearch,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Elasticsearch,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[],
    };
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn only_nonempty_ids_through_the_exact_byte_limit_are_admitted() {
        let bytes: usize = kani::any();
        let accepted = admits_document_id_size(bytes);
        assert_eq!(accepted, (1..=512).contains(&bytes));
        kani::cover!(bytes == 0 && !accepted);
        kani::cover!(bytes == 512 && accepted);
        kani::cover!(bytes == 513 && !accepted);
    }

    #[kani::proof]
    fn date_encodings_accept_only_exact_representable_timestamps() {
        let nanos: i64 = kani::any();
        let remainder: i64 = kani::any();
        // The production call takes Rust's signed remainder by one million.
        kani::assume((-999_999..=999_999).contains(&remainder));
        let millis = is_whole_millisecond(remainder);
        let fine = admits_date_nanos(nanos);
        assert_eq!(millis, remainder.signum() == 0);
        assert_eq!(fine, i128::from(nanos) == i128::from(nanos.unsigned_abs()));
        kani::cover!(nanos == -1 && remainder == -1 && !millis && !fine);
        kani::cover!(nanos == 0 && remainder == 0 && millis && fine);
        kani::cover!(nanos == i64::MAX && remainder == 775_807 && !millis && fine);
    }
}
