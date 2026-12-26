//! The driver-free declaration contract shared by every connector, the vocabulary, the language
//! and the client tools.
//!
//! Layer: connector declarations.
//! - **Owns.** The connector and entity kind identities, the unified [`ConnectorDefinedNames`]
//!   declaration type and [`ConnectorDeclarations`] contract trait, client configuration schemas
//!   and pure value validators, emitter `PROPERTIES` and closed `VALUES` declarations, and the
//!   typed [`ClientConfigReader`] through which connectors read declared client settings.
//! - **Depends on.** Pure value parsers, error reports, and serialization derives; optionally
//!   Arrow schema types behind the `arrow` feature.
//! - **Must not know.** Connector drivers, async runtimes, networking, TLS files, Plexus Models,
//!   registry decisions, or runtime hosts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free connector declaration contract declared above"
    )
)]

mod config_schema;
mod deadline;
mod header_pairs;
mod host_port;
mod kinds;
mod properties;
mod reader;
mod values;

pub use config_schema::*;
pub use deadline::*;
pub use header_pairs::*;
pub use host_port::*;
pub use kinds::*;
pub use properties::*;
pub use reader::*;
pub use values::*;

/// One client kind a connector serves, its `CONFIG` key schema and driver pass-through rules,
/// and any connector-wide client constraints rendered in the reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectorClientDeclaration {
    pub connector: ConnectorKind,
    pub schema: ClientConfigSchema,
    pub constraints: &'static [&'static str],
}

impl ConnectorClientDeclaration {
    /// Compile-time structural equality used by composition-root identity assertions.
    pub const fn const_eq(&self, other: &Self) -> bool {
        self.connector.const_eq(other.connector)
            && self.schema.const_eq(&other.schema)
            && const_str_slice_eq(self.constraints, other.constraints)
    }
}

/// Every name a connector defines for Plexus statements:
/// - the client configuration keys and driver pass-through of each client kind the connector
///   serves (for example, Iceberg serves `S3`, `GCS`, `AZURE_BLOB` and `ICEBERG_REST`);
/// - the emitter `PROPERTIES` names per emitter entity;
/// - the emitter closed `VALUES` names per emitter entity.
///
/// Every kind a connector does not define is stated explicitly as an empty slice `&[]`, never
/// omitted, so readers need no per-connector switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectorDefinedNames {
    pub connector: ConnectorKind,
    pub clients: &'static [ConnectorClientDeclaration],
    pub properties: &'static [EmitterPropertiesDeclaration],
    pub values: &'static [EmitterValuesDeclaration],
}

impl ConnectorDefinedNames {
    /// A declaration for a connector that defines no client keys, no `PROPERTIES` names, and no
    /// closed `VALUES` names (such as the session-backed `CLIENT` connector).
    pub const fn empty(connector: ConnectorKind) -> Self {
        Self {
            connector,
            clients: &[],
            properties: &[],
            values: &[],
        }
    }

    /// The client declaration for `connector`, if this connector serves it.
    pub const fn client(&self, connector: ConnectorKind) -> Option<ConnectorClientDeclaration> {
        let mut index = 0;
        while index < self.clients.len() {
            if self.clients[index].connector.const_eq(connector) {
                return Some(self.clients[index]);
            }
            index += 1;
        }
        None
    }

    /// The client configuration schema for `connector`, if this connector serves it.
    pub const fn client_schema(&self, connector: ConnectorKind) -> Option<ClientConfigSchema> {
        match self.client(connector) {
            Some(client) => Some(client.schema),
            None => None,
        }
    }

    /// The connector-wide client constraints for `connector`, or empty when none are declared.
    pub const fn client_constraints(&self, connector: ConnectorKind) -> &'static [&'static str] {
        match self.client(connector) {
            Some(client) => client.constraints,
            None => &[],
        }
    }

    /// The closed `PROPERTIES` names declared for `entity`, or empty when it declares none.
    pub const fn properties_for(
        &self,
        entity: EmitterEntityKind,
    ) -> &'static [PropertyDeclaration] {
        let mut index = 0;
        while index < self.properties.len() {
            if self.properties[index].entity.const_eq(entity) {
                return self.properties[index].properties;
            }
            index += 1;
        }
        &[]
    }

    /// One declared `PROPERTIES` entry of `entity` by name.
    pub fn property(
        &self,
        entity: EmitterEntityKind,
        name: &str,
    ) -> Option<&'static PropertyDeclaration> {
        self.properties_for(entity)
            .iter()
            .find(|property| property.name == name)
    }

    /// The closed `VALUES` contract declared for `entity`, or `None` when it declares none.
    pub const fn values_for(
        &self,
        entity: EmitterEntityKind,
    ) -> Option<&'static EmitterValuesDeclaration> {
        let mut index = 0;
        while index < self.values.len() {
            if self.values[index].entity.const_eq(entity) {
                return Some(&self.values[index]);
            }
            index += 1;
        }
        None
    }

    /// Compile-time structural equality used by composition-root assertions to prove an
    /// implementation exposes the exact same declaration reached by `ConnectorKind`.
    pub const fn const_eq(&self, other: &Self) -> bool {
        if !self.connector.const_eq(other.connector)
            || self.clients.len() != other.clients.len()
            || self.properties.len() != other.properties.len()
            || self.values.len() != other.values.len()
        {
            return false;
        }
        let mut index = 0;
        while index < self.clients.len() {
            if !self.clients[index].const_eq(&other.clients[index]) {
                return false;
            }
            index += 1;
        }
        let mut index = 0;
        while index < self.properties.len() {
            if !self.properties[index].const_eq(&other.properties[index]) {
                return false;
            }
            index += 1;
        }
        let mut index = 0;
        while index < self.values.len() {
            if !self.values[index].const_eq(&other.values[index]) {
                return false;
            }
            index += 1;
        }
        true
    }
}

/// The one contract interface through which every connector declares the names it defines:
/// its client keys and driver pass-through, its emitter `PROPERTIES` names, and its emitter
/// closed `VALUES` names.
///
/// Every connector declaration crate implements this trait, and every connector implementation
/// trait (`IngestorConnector`, `EmitterConnector`, `PooledClient` and `PartitionInspector`)
/// requires it as a supertrait so no connector can omit its declaration or expose names through
/// a second interface.
///
/// Implementing a connector contract requires implementing `ConnectorDeclarations` with every
/// kind stated explicitly (empty slices for unused kinds):
///
/// ```
/// use nervix_connector_declarations::{
///     ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
///     ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
/// };
///
/// const ADDR: ClientConfigKey = ClientConfigKey::required("addr", ClientConfigValue::String);
/// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(&[ADDR], &[], &[]);
///
/// struct ExampleConnector;
///
/// impl ConnectorDeclarations for ExampleConnector {
///     const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
///         connector: ConnectorKind::ZeroMq,
///         clients: &[ConnectorClientDeclaration {
///             connector: ConnectorKind::ZeroMq,
///             schema: SCHEMA,
///             constraints: &[],
///         }],
///         properties: &[],
///         values: &[],
///     };
/// }
///
/// fn requires_declarations<C: ConnectorDeclarations>() -> ConnectorDefinedNames {
///     C::DEFINED_NAMES
/// }
///
/// assert_eq!(requires_declarations::<ExampleConnector>().clients.len(), 1);
/// assert!(requires_declarations::<ExampleConnector>().properties.is_empty());
/// assert!(requires_declarations::<ExampleConnector>().values.is_empty());
/// ```
///
/// A connector cannot satisfy a contract bound that requires `ConnectorDeclarations` without
/// implementing it:
///
/// ```compile_fail
/// use nervix_connector_declarations::{ConnectorDeclarations, ConnectorDefinedNames};
///
/// struct MissingDeclarations;
///
/// fn requires_declarations<C: ConnectorDeclarations>() -> ConnectorDefinedNames {
///     C::DEFINED_NAMES
/// }
///
/// let _ = requires_declarations::<MissingDeclarations>();
/// ```
pub trait ConnectorDeclarations {
    /// Every name this connector defines for Plexus statements.
    const DEFINED_NAMES: ConnectorDefinedNames;
}

/// Compile-time byte-for-byte string equality.
pub(crate) const fn const_str_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// Compile-time equality of two string slices.
pub(crate) const fn const_str_slice_eq(left: &[&str], right: &[&str]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if !const_str_eq(left[index], right[index]) {
            return false;
        }
        index += 1;
    }
    true
}

/// Compile-time equality of two optional strings.
pub(crate) const fn const_opt_str_eq(left: Option<&str>, right: Option<&str>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => const_str_eq(left, right),
        _ => false,
    }
}

/// Compile-time equality of two optional string slices.
pub(crate) const fn const_opt_str_slice_eq(left: Option<&[&str]>, right: Option<&[&str]>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => const_str_slice_eq(left, right),
        _ => false,
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    const ENDPOINT: ClientConfigKey =
        ClientConfigKey::required("endpoint", ClientConfigValue::Url(&["http", "https"]));
    const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(&[ENDPOINT], &[], &[]);
    const PROPERTY: PropertyDeclaration = PropertyDeclaration {
        name: "content_type",
        ty: PropertyType::String,
    };
    const VALUE_FIELD: ClosedValueField = ClosedValueField {
        key: "body",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::String,
    };
    const DEFINED: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Otel,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Otel,
            schema: SCHEMA,
            constraints: &["endpoint rule"],
        }],
        properties: &[EmitterPropertiesDeclaration {
            entity: EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic),
            properties: &[PROPERTY],
        }],
        values: &[EmitterValuesDeclaration {
            entity: EmitterEntityKind::Otel(OtelEmitterEntity::Logs),
            shapes: &[ValueShapeDeclaration {
                shape: "LOGS",
                fields: &[VALUE_FIELD],
            }],
            attributes_type: Some(MappedValueType::Attribute),
            resource_type: Some(MappedValueType::Literal),
            labels_type: None,
            attributes_encoding: "attrs",
            resource_encoding: "res",
            unsupported: &[UnsupportedValueFeature {
                feature: "f",
                reason: "r",
            }],
        }],
    };

    #[test]
    fn defined_names_expose_all_three_kinds_and_empty_kinds() {
        let empty = ConnectorDefinedNames::empty(ConnectorKind::Client);
        assert!(empty.clients.is_empty());
        assert!(empty.properties.is_empty());
        assert!(empty.values.is_empty());
        assert!(empty.client(ConnectorKind::Client).is_none());
        assert!(empty.client_schema(ConnectorKind::Client).is_none());
        assert!(empty.client_constraints(ConnectorKind::Client).is_empty());
        assert!(
            empty
                .properties_for(EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic))
                .is_empty()
        );
        assert!(
            empty
                .values_for(EmitterEntityKind::Otel(OtelEmitterEntity::Logs))
                .is_none()
        );

        assert!(DEFINED.const_eq(&DEFINED));
        assert!(!DEFINED.const_eq(&empty));
        assert_eq!(DEFINED.client_schema(ConnectorKind::Otel), Some(SCHEMA));
        assert_eq!(
            DEFINED.client_constraints(ConnectorKind::Otel),
            &["endpoint rule"]
        );
        assert_eq!(
            DEFINED.property(
                EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic),
                "content_type"
            ),
            Some(&PROPERTY)
        );
        let values = DEFINED
            .values_for(EmitterEntityKind::Otel(OtelEmitterEntity::Logs))
            .expect("OTEL logs values declared");
        let shape = values.shape("LOGS").expect("LOGS shape declared");
        assert_eq!(shape.field("body"), Some(&VALUE_FIELD));
    }
}
