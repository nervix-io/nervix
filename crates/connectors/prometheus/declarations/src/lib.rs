//! Driver-free declaration of the names the Prometheus connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The Prometheus client `CONFIG` keys, types, defaults and confidentiality, and the
//!   closed `VALUES` contract of `PROMETHEUS EXPOSITION EMITTER`, exposed through
//!   [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The HTTP client library, PromQL responses, the `prometheus` registry
//!   crate, Models or registry decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Prometheus connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Prometheus connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ClosedValueField,
    ConnectorClientDeclaration, ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
    EmitterEntityKind, EmitterValuesDeclaration, MappedValueType, PrometheusEmitterEntity,
    ValueFieldPresence, ValueFieldRule, ValueShapeDeclaration,
};

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::Url(&["http", "https"]));
pub const HTTP2_CONNECTION_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_CONNECTION_WINDOW;
pub const HTTP2_STREAM_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_STREAM_WINDOW;
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.as_required();
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

/// The Prometheus client configuration schema, shared by validation, completion, inspection and
/// the Prometheus connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        HTTP2_CONNECTION_WINDOW,
        HTTP2_STREAM_WINDOW,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// The required closed `VALUES` field of `PROMETHEUS EXPOSITION EMITTER`.
pub const EXPOSITION_VALUE_FIELD: ClosedValueField = ClosedValueField {
    key: "value",
    presence: ValueFieldPresence::Required,
    rule: ValueFieldRule::IntegerOrF64,
};

/// Closed `VALUES` fields of `PROMETHEUS EXPOSITION EMITTER`.
pub const EXPOSITION_VALUE_FIELDS: &[ClosedValueField] = &[EXPOSITION_VALUE_FIELD];

/// Closed `VALUES` contract of `PROMETHEUS EXPOSITION EMITTER`.
pub const EXPOSITION_VALUES: EmitterValuesDeclaration = EmitterValuesDeclaration {
    entity: EmitterEntityKind::Prometheus(PrometheusEmitterEntity::Exposition),
    shapes: &[ValueShapeDeclaration {
        shape: "EXPOSITION",
        fields: EXPOSITION_VALUE_FIELDS,
    }],
    attributes_type: None,
    resource_type: None,
    labels_type: Some(MappedValueType::String),
    attributes_encoding: "",
    resource_encoding: "",
    unsupported: &[],
};

/// The unified name declaration of the Prometheus connector.
pub struct PrometheusDeclarations;

impl ConnectorDeclarations for PrometheusDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Prometheus,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Prometheus,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[EXPOSITION_VALUES],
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
    fn defined_names_expose_prometheus_client_schema_and_exposition_values() {
        let names = PrometheusDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Prometheus);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 7);
        assert!(names.properties.is_empty());
        assert_eq!(names.values, &[EXPOSITION_VALUES]);
        assert_eq!(
            names.values_for(EmitterEntityKind::Prometheus(
                PrometheusEmitterEntity::Exposition
            )),
            Some(&EXPOSITION_VALUES)
        );
    }
}
