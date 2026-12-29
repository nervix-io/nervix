//! Driver-free declaration of the names the NATS connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The NATS client `CONFIG` keys, readers, exclusion group, types and confidentiality
//!   exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The NATS driver, JetStream runtime, Models or registry decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free NATS connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the NATS connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigBlock, ClientConfigEntity, ClientConfigFile, ClientConfigKey, ClientConfigReaders,
    ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration, ConnectorDeclarations,
    ConnectorDefinedNames, ConnectorKind, EmitterEntityKind, IngestorEntityKind, NatsEmitterEntity,
    NatsIngestorEntity,
};

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::DriverAddress);
pub const CREDENTIALS_FILE: ClientConfigKey = ClientConfigKey::optional(
    "credentials_file",
    ClientConfigValue::File(ClientConfigFile::MountedFile),
)
.secret();
/// The required byte limit of one incoming NATS protocol frame, set on the client.
pub const MAX_MESSAGE_SIZE: ClientConfigKey =
    ClientConfigKey::required("max_message_size", ClientConfigValue::PositiveInteger);
/// The required byte limit of a NATS STREAM pull.
pub const MAX_PULL_BYTES: ClientConfigKey =
    ClientConfigKey::required("max_pull_bytes", ClientConfigValue::PositiveInteger).in_block(
        ClientConfigBlock::Ingestor,
        ClientConfigReaders::Only(&[ClientConfigEntity::Ingestor(IngestorEntityKind::Nats(
            NatsIngestorEntity::Stream,
        ))]),
    );
pub const NKEY_SEED: ClientConfigKey =
    ClientConfigKey::optional("nkey_seed", ClientConfigValue::String).secret();
// A SUBJECT ingestor has no wait this limit ends, and a STREAM emitter's answers end at its
// statement's `ACK TIMEOUT`, so neither may use a client that sets it.
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.in_block(
    ClientConfigBlock::Global,
    ClientConfigReaders::Only(&[
        ClientConfigEntity::Ingestor(IngestorEntityKind::Nats(NatsIngestorEntity::Stream)),
        ClientConfigEntity::Emitter(EmitterEntityKind::Nats(NatsEmitterEntity::Subject)),
    ]),
);
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;
pub const TOKEN: ClientConfigKey =
    ClientConfigKey::optional("token", ClientConfigValue::String).secret();

/// The NATS client configuration schema, shared by validation, completion, inspection and the NATS
/// connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        CREDENTIALS_FILE,
        MAX_MESSAGE_SIZE,
        MAX_PULL_BYTES,
        NKEY_SEED,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
        TOKEN,
    ],
    &[],
    &[],
)
.with_mutually_exclusive(&[CREDENTIALS_FILE.name, NKEY_SEED.name, TOKEN.name]);

/// The unified name declaration of the NATS connector.
pub struct NatsDeclarations;

impl ConnectorDeclarations for NatsDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Nats,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Nats,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[],
    };
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[test]
    fn defined_names_expose_nats_client_schema_and_auth_exclusion_group() {
        let names = NatsDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Nats);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(
            names.clients[0].schema.mutually_exclusive_keys(),
            Some([CREDENTIALS_FILE.name, NKEY_SEED.name, TOKEN.name].as_slice())
        );
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
