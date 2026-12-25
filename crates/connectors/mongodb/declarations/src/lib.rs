//! Driver-free declaration of the names the MongoDB connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The MongoDB client `CONFIG` keys, types and confidentiality exposed through
//!   [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The MongoDB driver, BSON encoding, Models, registry decisions or runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free MongoDB connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the MongoDB connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::DriverAddress);
pub const DATABASE: ClientConfigKey =
    ClientConfigKey::optional("database", ClientConfigValue::String);
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

/// The MongoDB client configuration schema, shared by validation, completion, inspection and the
/// MongoDB connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema =
    ClientConfigSchema::new(&[ADDR, DATABASE, TLS_CA, TLS_CERT, TLS_KEY], &[], &[]);

/// The unified name declaration of the MongoDB connector.
pub struct MongoDbDeclarations;

impl ConnectorDeclarations for MongoDbDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::MongoDb,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::MongoDb,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[],
    };
}
