//! What every configured client Model is made of, whichever connector it configures.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** A client's pass-through configuration entry, the one resource version it mounts,
//!   its declared connection-pool bounds, the declaration every connector module writes its
//!   client Model with, and what every client of a connector declares: whether it is pooled, who
//!   reads its configuration keys and the options its statement writes.
//! - **Depends on.** Resource names and the connector kinds.
//! - **Must not know.** What a configuration key means to a driver, how a mount is resolved to
//!   files, or how a pool is sized at run time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{collections::BTreeMap, fmt, num::NonZeroU32};

use error_stack::Report;
use meticulous::OptionExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    ClientConfig, ClientConfigSchema, ClientConfigSchemaError, ClientName, ConnectorKind, Model,
    OptionDeclaration, OptionForm, OptionPresence, OptionValue, ResourceName,
};

/// Changes the named client in the current domain.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct AlterClient {
    pub connector: ConnectorKind,
    pub client: ClientName,
    pub operation: AlterClientOperation,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum AlterClientOperation {
    SetConfig(ClientConfig),
    SetMaxRequests(NonZeroU32),
}

impl fmt::Debug for AlterClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("AlterClient");
        debug.field("connector", &self.connector);
        debug.field("client", &self.client);
        match &self.operation {
            AlterClientOperation::SetConfig(config) => {
                let settings: Vec<_> = config
                    .blocks()
                    .map(|(block, entries)| {
                        let names: Vec<_> = entries.iter().map(|entry| &entry.key).collect();
                        (block, names)
                    })
                    .collect();
                debug.field("settings", &settings);
            }
            AlterClientOperation::SetMaxRequests(maximum) => {
                debug.field("max_requests", maximum);
            }
        }
        debug.finish()
    }
}

#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "applying a client config patch can refuse its target, connector kind or \
                  duplicate keys"
    )
)]
pub enum AlterClientError {
    #[error("ALTER {connector} CLIENT '{client}' requires the configured client of that name")]
    WrongClient {
        client: ClientName,
        connector: ConnectorKind,
    },
    #[error(
        "ALTER {requested} CLIENT '{client}' cannot alter '{client}' because it is a {stored} \
         client"
    )]
    WrongConnector {
        client: ClientName,
        requested: ConnectorKind,
        stored: ConnectorKind,
    },
    #[error("ALTER {connector} CLIENT '{client}' requires at least one configuration entry")]
    EmptyPatch {
        client: ClientName,
        connector: ConnectorKind,
    },
    #[error("duplicate client config key '{key}' in ALTER {connector} CLIENT '{client}'")]
    DuplicateKey {
        client: ClientName,
        connector: ConnectorKind,
        key: String,
    },
    #[error("{connector} client '{client}' does not declare MAX REQUESTS")]
    RequestLimitUnsupported {
        client: ClientName,
        connector: ConnectorKind,
    },
}

impl<Version> Model<Version> {
    /// Applies the written operation. The registry validates the resulting client along with
    /// the final candidate graph before it can be installed.
    pub fn apply_client_alter(
        &mut self,
        alter: &AlterClient,
    ) -> error_stack::Result<(), AlterClientError> {
        let Some(client) = self.configured_client() else {
            return Err(Report::new(AlterClientError::WrongClient {
                client: alter.client.clone(),
                connector: alter.connector,
            }));
        };
        if client.name != &alter.client {
            return Err(Report::new(AlterClientError::WrongClient {
                client: alter.client.clone(),
                connector: alter.connector,
            }));
        }
        let connector = client.connector;
        if connector != alter.connector {
            return Err(Report::new(AlterClientError::WrongConnector {
                client: alter.client.clone(),
                requested: alter.connector,
                stored: connector,
            }));
        }
        match &alter.operation {
            AlterClientOperation::SetConfig(config) => {
                self.patch_client_config(&alter.client, alter.connector, config)
            }
            AlterClientOperation::SetMaxRequests(maximum) => {
                match self {
                    Self::ClientHttp(client) => client.max_requests = Some(*maximum),
                    Self::ClientClickHouse(client) => client.max_requests = Some(*maximum),
                    Self::ClientBigQuery(client) => client.max_requests = *maximum,
                    Self::ClientSnowflake(client) => client.max_requests = *maximum,
                    Self::ClientElasticsearch(client) => client.max_requests = *maximum,
                    _ => {
                        return Err(Report::new(AlterClientError::RequestLimitUnsupported {
                            client: alter.client.clone(),
                            connector,
                        }));
                    }
                }
                Ok(())
            }
        }
    }

    /// The maximum number of requests this configured client may run together on one node.
    pub fn client_max_requests(&self) -> Option<NonZeroU32> {
        match self {
            Self::ClientHttp(client) => client.max_requests,
            Self::ClientClickHouse(client) => client.max_requests,
            Self::ClientBigQuery(client) => Some(client.max_requests),
            Self::ClientSnowflake(client) => Some(client.max_requests),
            Self::ClientElasticsearch(client) => Some(client.max_requests),
            _ => None,
        }
    }

    fn patch_client_config(
        &mut self,
        client: &ClientName,
        connector: ConnectorKind,
        patch: &ClientConfig,
    ) -> error_stack::Result<(), AlterClientError> {
        let mut changes = Vec::new();
        for (block, entries) in patch.blocks().filter(|(_, entries)| !entries.is_empty()) {
            let mut remaining = BTreeMap::new();
            for entry in entries {
                if remaining.insert(entry.key.as_str(), &entry.value).is_some() {
                    return Err(Report::new(ClientConfigSchemaError::DuplicateKey {
                        key: entry.key.clone(),
                    })
                    .change_context(AlterClientError::DuplicateKey {
                        client: client.clone(),
                        connector,
                        key: entry.key.clone(),
                    }));
                }
            }
            changes.push((block, entries, remaining));
        }
        if changes.is_empty() {
            return Err(Report::new(AlterClientError::EmptyPatch {
                client: client.clone(),
                connector,
            }));
        }

        let config = self
            .client_config_mut()
            .verified("the model was checked to be a configured client");
        for (block, written, mut remaining) in changes {
            let entries = config.block_mut(block);
            for entry in &mut *entries {
                if let Some(value) = remaining.remove(entry.key.as_str()) {
                    entry.value.clone_from(value);
                }
            }
            // Preserve existing order and append new keys in the order written.
            for entry in written {
                if remaining.contains_key(entry.key.as_str()) {
                    entries.push(entry.clone());
                }
            }
        }
        Ok(())
    }
}

/// The one resource version mounted into a client's configuration namespace.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ClientResourceMount<Version = u64> {
    pub resource: ResourceName,
    pub version: Version,
}

/// Why a declared pair of connection-pool sizes is not a usable bound.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ClientPoolBoundsError {
    #[error("minimum pool size {minimum} must not exceed maximum pool size {maximum}")]
    MinimumExceedsMaximum { minimum: u32, maximum: NonZeroU32 },
}

/// The connection-pool bounds a database client declares.
///
/// The two counts only mean anything together: a minimum above its maximum asks for a maintained
/// size the ceiling forbids. [`ClientPoolBounds::new`] is the one place that ordering is decided,
/// so every holder of a pair already knows its minimum is reachable. The serde and archived forms
/// are decoded through it too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Archive, RkyvSerialize)]
pub struct ClientPoolBounds {
    minimum: u32,
    maximum: NonZeroU32,
}

impl<'de> Deserialize<'de> for ClientPoolBounds {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        /// The two counts as the serde form carries them, before they are paired.
        #[derive(Deserialize)]
        struct Counts {
            minimum: u32,
            maximum: NonZeroU32,
        }

        let Counts { minimum, maximum } = Counts::deserialize(deserializer)?;
        Self::new(minimum, maximum)
            .map_err(|report| <D::Error as serde::de::Error>::custom(report.current_context()))
    }
}

impl<D> RkyvDeserialize<ClientPoolBounds, D> for ArchivedClientPoolBounds
where
    D: rkyv::rancor::Fallible + ?Sized,
    D::Error: rkyv::rancor::Source,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<ClientPoolBounds, D::Error> {
        let minimum: u32 = self.minimum.deserialize(deserializer)?;
        let maximum: NonZeroU32 = self.maximum.deserialize(deserializer)?;
        ClientPoolBounds::new(minimum, maximum).map_err(|report| {
            <D::Error as rkyv::rancor::Source>::new(report.current_context().clone())
        })
    }
}

impl ClientPoolBounds {
    /// Pair a declared minimum with its maximum, rejecting a minimum the ceiling cannot reach.
    pub fn new(minimum: u32, maximum: NonZeroU32) -> Result<Self, Report<ClientPoolBoundsError>> {
        if minimum > maximum.get() {
            return Err(Report::new(ClientPoolBoundsError::MinimumExceedsMaximum {
                minimum,
                maximum,
            }));
        }
        Ok(Self { minimum, maximum })
    }

    /// The declared number of established, usable connections to keep available.
    pub const fn minimum(&self) -> u32 {
        self.minimum
    }

    /// The declared ceiling on managed connections, counting those being established or retired.
    pub const fn maximum(&self) -> NonZeroU32 {
        self.maximum
    }
}

/// Whether a client keeps a pool of connections, which its statement bounds with `POOL SIZE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientPooling {
    Pooled,
    Unpooled,
}

impl ClientPooling {
    /// Alternative configuration spellings that would compete with the declared POOL SIZE.
    pub const fn reserved_config_keys(self) -> &'static [&'static str] {
        match self {
            Self::Pooled => &[
                "maxpoolsize",
                "max_pool_size",
                "minpoolsize",
                "min_pool_size",
                "pool_max",
                "pool_min",
                "pool_size",
            ],
            Self::Unpooled => &[],
        }
    }

    /// Pool-capacity keys are reserved without regard to ASCII case, including URL parameters.
    pub fn reserves_config_key(self, key: &str) -> bool {
        // Seven fixed declaration entries bound this scan independently of configuration size.
        self.reserved_config_keys()
            .iter()
            .any(|reserved| reserved.eq_ignore_ascii_case(key))
    }
}

/// What every client of one connector declares, whatever its statement says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientDeclaration {
    pub pooling: ClientPooling,
    pub config: ClientConfigSchema,
    /// The options its statement writes after its kind, before its mount, in order.
    pub options: &'static [OptionDeclaration],
}

impl ClientDeclaration {
    /// What every client of `connector` declares. Application sessions reach the `CLIENT`
    /// connector without a client Model, and an Iceberg emitter writes through an object-store
    /// client and commits through a catalog client, so neither has a client of its own.
    pub const fn of(connector: ConnectorKind) -> Option<Self> {
        match connector {
            ConnectorKind::Client | ConnectorKind::Iceberg => None,
            ConnectorKind::Http => Some(<crate::CreateClientHttp>::DECLARATION),
            ConnectorKind::Websockets => Some(<crate::CreateClientWebsockets>::DECLARATION),
            ConnectorKind::Kafka => Some(<crate::CreateClientKafka>::DECLARATION),
            ConnectorKind::Pulsar => Some(<crate::CreateClientPulsar>::DECLARATION),
            ConnectorKind::RabbitMq => Some(<crate::CreateClientRabbitMq>::DECLARATION),
            ConnectorKind::Redis => Some(<crate::CreateClientRedis>::DECLARATION),
            ConnectorKind::Mqtt => Some(<crate::CreateClientMqtt>::DECLARATION),
            ConnectorKind::Nats => Some(<crate::CreateClientNats>::DECLARATION),
            ConnectorKind::ZeroMq => Some(<crate::CreateClientZeroMq>::DECLARATION),
            ConnectorKind::Sqs => Some(<crate::CreateClientSqs>::DECLARATION),
            ConnectorKind::Syslog => Some(<crate::CreateClientSyslog>::DECLARATION),
            ConnectorKind::Prometheus => Some(<crate::CreateClientPrometheus>::DECLARATION),
            ConnectorKind::Sentry => Some(<crate::CreateClientSentry>::DECLARATION),
            ConnectorKind::Otel => Some(<crate::CreateClientOtel>::DECLARATION),
            ConnectorKind::ClickHouse => Some(<crate::CreateClientClickHouse>::DECLARATION),
            ConnectorKind::BigQuery => Some(<crate::CreateClientBigQuery>::DECLARATION),
            ConnectorKind::Elasticsearch => Some(<crate::CreateClientElasticsearch>::DECLARATION),
            ConnectorKind::Postgres => Some(<crate::CreateClientPostgres>::DECLARATION),
            ConnectorKind::MySql => Some(<crate::CreateClientMySql>::DECLARATION),
            ConnectorKind::MongoDb => Some(<crate::CreateClientMongoDb>::DECLARATION),
            ConnectorKind::Snowflake => Some(<crate::CreateClientSnowflake>::DECLARATION),
            ConnectorKind::S3 => Some(<crate::CreateClientS3>::DECLARATION),
            ConnectorKind::Gcs => Some(<crate::CreateClientGcs>::DECLARATION),
            ConnectorKind::AzureBlob => Some(<crate::CreateClientAzureBlob>::DECLARATION),
            ConnectorKind::IcebergRest => Some(<crate::CreateClientIcebergRest>::DECLARATION),
        }
    }

    pub fn supports_request_limit(self) -> bool {
        self.request_limit().is_some()
    }

    /// Whether a client that offers `MAX REQUESTS` has to write it, or absence for one that does
    /// not offer it.
    ///
    /// A client declares at most a handful of options in one constant, which bounds the scan.
    pub fn request_limit(self) -> Option<OptionPresence> {
        self.options
            .iter()
            .find(|option| option.keywords == MAX_REQUESTS_OPTION.keywords)
            .map(|option| option.presence)
    }
}

pub(crate) const MAX_REQUESTS_OPTION: OptionDeclaration = OptionDeclaration {
    keywords: "MAX REQUESTS",
    presence: OptionPresence::Optional { default: None },
    form: OptionForm::Value {
        value: OptionValue::Count,
        example: "MAX REQUESTS 16",
    },
};

pub(crate) const REQUIRED_MAX_REQUESTS_OPTION: OptionDeclaration = OptionDeclaration {
    presence: OptionPresence::Required,
    ..MAX_REQUESTS_OPTION
};

/// A borrowed view of the client fields shared by every configured connector kind.
pub struct ConfiguredClientRef<'a, Version> {
    pub connector: ConnectorKind,
    pub name: &'a ClientName,
    pub mount: Option<&'a ClientResourceMount<Version>>,
    pub config: &'a ClientConfig,
}

impl<Version> ConfiguredClientRef<'_, Version> {
    pub fn schema(&self) -> ClientConfigSchema {
        ClientDeclaration::of(self.connector)
            .assured("a configured client has a connector declaration")
            .config
    }
}

/// Declares the client Model of one connector: its name, its mount and its configuration.
///
/// A pooled client carries its declared [`ClientPoolBounds`] as well, because connection capacity
/// belongs to the client itself rather than to the connector's string configuration. Every client
/// states the connector it configures as `CONNECTOR`, which is the one declaration the Model
/// union and canonical rendering read, and what it declares as `DECLARATION`: whether it is
/// pooled, which the Model's shape decides, and the `CONFIG` schema read through
/// [`crate::defined_names`].
///
/// A `request_limit` client may state with `MAX REQUESTS` how many requests it runs together on a
/// node, and a `required_request_limit` client always does.
macro_rules! configured_client {
    (
        $(#[$meta:meta])*
        $Connector:ident: unpooled, $Client:ident => $Config:ident
    ) => {
        $crate::connector::configured_client::configured_client!(
            @unpooled $(#[$meta])* $Connector, $Client => $Config,
            [], &[]
        );
    };
    (
        $(#[$meta:meta])*
        $Connector:ident: required_request_limit, $Client:ident => $Config:ident
    ) => {
        $crate::connector::configured_client::configured_client!(
            @unpooled $(#[$meta])* $Connector, $Client => $Config,
            [max_requests: ::std::num::NonZeroU32],
            &[$crate::connector::configured_client::REQUIRED_MAX_REQUESTS_OPTION]
        );
    };
    (
        $(#[$meta:meta])*
        $Connector:ident: request_limit, $Client:ident => $Config:ident
    ) => {
        $crate::connector::configured_client::configured_client!(
            @unpooled $(#[$meta])* $Connector, $Client => $Config,
            [max_requests: Option<::std::num::NonZeroU32>],
            &[$crate::connector::configured_client::MAX_REQUESTS_OPTION]
        );
    };
    (
        $(#[$meta:meta])*
        $Connector:ident: required_request_limit, $Client:ident => $Config:ident
    ) => {
        $crate::connector::configured_client::configured_client!(
            @unpooled $(#[$meta])* $Connector, $Client => $Config,
            [max_requests: ::std::num::NonZeroU32],
            &[$crate::connector::configured_client::REQUIRED_MAX_REQUESTS_OPTION]
        );
    };
    (
        @unpooled $(#[$meta:meta])* $Connector:ident, $Client:ident => $Config:ident,
        [$($extra:ident: $ty:ty),*], $options:expr
    ) => {
        $(#[$meta])*
        #[derive(
            Debug,
            Clone,
            PartialEq,
            Eq,
            ::serde::Serialize,
            ::serde::Deserialize,
            ::rkyv::Archive,
            ::rkyv::Serialize,
            ::rkyv::Deserialize,
        )]
        pub struct $Client<Version = u64> {
            pub labels: $crate::EntityLabels,
            pub name: $crate::ClientName,
            $(pub $extra: $ty,)*
            pub mount: Option<$crate::ClientResourceMount<Version>>,
            pub config: $crate::ClientConfig,
        }

        $crate::connector::configured_client::configured_client!(
            @connector $Connector: Unpooled, $Client => $Config, $options
        );
    };
    (
        $(#[$meta:meta])*
        $Connector:ident: pooled, $Client:ident => $Config:ident
    ) => {
        $(#[$meta])*
        #[derive(
            Debug,
            Clone,
            PartialEq,
            Eq,
            ::serde::Serialize,
            ::serde::Deserialize,
            ::rkyv::Archive,
            ::rkyv::Serialize,
            ::rkyv::Deserialize,
        )]
        pub struct $Client<Version = u64> {
            pub labels: $crate::EntityLabels,
            pub name: $crate::ClientName,
            pub pool: $crate::ClientPoolBounds,
            pub mount: Option<$crate::ClientResourceMount<Version>>,
            pub config: $crate::ClientConfig,
        }

        $crate::connector::configured_client::configured_client!(
            @connector $Connector: Pooled, $Client => $Config, &[]
        );
    };
    (@connector $Connector:ident: $Pooling:ident, $Client:ident => $Config:ident, $options:expr) => {
        pub type $Config = $crate::ClientConfigEntry;

        impl<Version> $Client<Version> {
            /// The connector this client configures.
            pub const CONNECTOR: $crate::ConnectorKind = $crate::ConnectorKind::$Connector;

            /// What every client of this connector declares.
            pub const DECLARATION: $crate::ClientDeclaration = $crate::ClientDeclaration {
                pooling: $crate::ClientPooling::$Pooling,
                config: match $crate::defined_names($crate::ConnectorKind::$Connector)
                    .client_schema($crate::ConnectorKind::$Connector)
                {
                    Some(schema) => schema,
                    None => panic!("configured client connector must declare a client schema"),
                },
                options: $options,
            };
        }
    };
}

pub(crate) use configured_client;

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nonzero_ext::nonzero;

    use super::{ClientPoolBounds, ClientPoolBoundsError};

    /// The archived layout of pool bounds, so a test can archive a pair the constructor refuses.
    #[derive(rkyv::Archive, rkyv::Serialize)]
    struct ArchivedPoolBounds {
        minimum: u32,
        maximum: std::num::NonZeroU32,
    }

    #[test]
    fn decoders_refuse_a_minimum_above_the_maximum() {
        let json = r#"{"minimum":5,"maximum":3}"#;
        assert!(serde_json::from_str::<ClientPoolBounds>(json).is_err());
        let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&ArchivedPoolBounds {
            minimum: 5,
            maximum: nonzero!(3_u32),
        })
        .assured("the fields archive");
        assert!(rkyv::from_bytes::<ClientPoolBounds, rkyv::rancor::Error>(&archived).is_err());
    }

    #[test]
    fn pool_bounds_accept_a_minimum_up_to_the_maximum_and_reject_one_above_it() {
        let bounds = ClientPoolBounds::new(0, nonzero!(1u32)).expect("zero is below one");
        assert_eq!(bounds.minimum(), 0);
        assert_eq!(bounds.maximum(), nonzero!(1u32));

        let bounds = ClientPoolBounds::new(3, nonzero!(3u32)).expect("equal bounds are allowed");
        assert_eq!(bounds.minimum(), 3);
        assert_eq!(bounds.maximum(), nonzero!(3u32));

        let error = ClientPoolBounds::new(4, nonzero!(3u32)).expect_err("four exceeds three");
        assert_eq!(
            error.current_context(),
            &ClientPoolBoundsError::MinimumExceedsMaximum {
                minimum: 4,
                maximum: nonzero!(3u32),
            }
        );
    }

    #[test]
    fn apply_client_alter_checks_connector_and_preserves_stored_model_on_mismatch() {
        use super::{AlterClient, AlterClientError, AlterClientOperation, ClientConfig};
        use crate::{
            ClientConfigEntry, ClientName, ConnectorKind, CreateClientHttp, CreateClientKafka,
            Model,
        };

        let name = ClientName::try_from("orders_api").assured("valid client name");
        let original: Model<u64> = Model::ClientHttp(CreateClientHttp {
            labels: Default::default(),
            name: name.clone(),
            max_requests: None,
            mount: None,
            config: ClientConfig::from(vec![ClientConfigEntry {
                key: "timeout_ms".to_owned(),
                value: "5000".to_owned(),
            }]),
        });
        let mut model = original.clone();
        let mismatch = AlterClient {
            connector: ConnectorKind::Kafka,
            client: name.clone(),
            operation: AlterClientOperation::SetConfig(ClientConfig::from(vec![
                ClientConfigEntry {
                    key: "client.id".to_owned(),
                    value: "wrong".to_owned(),
                },
            ])),
        };
        let error = model
            .apply_client_alter(&mismatch)
            .expect_err("mismatched connector must be refused");
        assert!(matches!(
            error.current_context(),
            AlterClientError::WrongConnector {
                requested: ConnectorKind::Kafka,
                stored: ConnectorKind::Http,
                ..
            }
        ));
        let rendered = format!("{error:#}");
        assert!(rendered.contains("orders_api"), "{rendered}");
        assert!(rendered.contains("KAFKA"), "{rendered}");
        assert!(rendered.contains("HTTP"), "{rendered}");
        assert_eq!(model, original);

        let mut kafka: Model<u64> = Model::ClientKafka(CreateClientKafka {
            labels: Default::default(),
            name: name.clone(),
            mount: None,
            config: ClientConfig::default(),
        });
        let unsupported_limit = AlterClient {
            connector: ConnectorKind::Kafka,
            client: name,
            operation: AlterClientOperation::SetMaxRequests(nonzero!(2u32)),
        };
        let limit_error = kafka
            .apply_client_alter(&unsupported_limit)
            .expect_err("direct Model construction with SetMaxRequests on Kafka must be refused");
        assert!(matches!(
            limit_error.current_context(),
            AlterClientError::RequestLimitUnsupported {
                connector: ConnectorKind::Kafka,
                ..
            }
        ));
        assert_eq!(
            limit_error.to_string(),
            "KAFKA client 'orders_api' does not declare MAX REQUESTS"
        );
    }

    #[test]
    fn a_request_limit_is_replaced_on_every_client_that_declares_one() {
        use strum::IntoEnumIterator as _;

        use super::{AlterClient, AlterClientOperation, ClientConfig, ClientDeclaration};
        use crate::{
            ClientName, ConnectorKind, CreateClientBigQuery, CreateClientClickHouse,
            CreateClientElasticsearch, CreateClientHttp, CreateClientSnowflake, Model,
        };

        let name = ClientName::try_from("limited").assured("valid client name");
        let models: [Model<u64>; 5] = [
            Model::ClientHttp(CreateClientHttp {
                labels: Default::default(),
                name: name.clone(),
                max_requests: None,
                mount: None,
                config: ClientConfig::default(),
            }),
            Model::ClientClickHouse(CreateClientClickHouse {
                labels: Default::default(),
                name: name.clone(),
                max_requests: Some(nonzero!(1u32)),
                mount: None,
                config: ClientConfig::default(),
            }),
            Model::ClientBigQuery(CreateClientBigQuery {
                labels: Default::default(),
                name: name.clone(),
                max_requests: nonzero!(4u32),
                mount: None,
                config: ClientConfig::default(),
            }),
            Model::ClientSnowflake(CreateClientSnowflake {
                labels: Default::default(),
                name: name.clone(),
                max_requests: nonzero!(4u32),
                mount: None,
                config: ClientConfig::default(),
            }),
            Model::ClientElasticsearch(CreateClientElasticsearch {
                labels: Default::default(),
                name: name.clone(),
                max_requests: nonzero!(4u32),
                mount: None,
                config: ClientConfig::default(),
            }),
        ];
        let mut limited = Vec::new();
        for mut model in models {
            let connector = model
                .connector_kind()
                .assured("every client Model configures a connector");
            model
                .apply_client_alter(&AlterClient {
                    connector,
                    client: name.clone(),
                    operation: AlterClientOperation::SetMaxRequests(nonzero!(7u32)),
                })
                .assured("the client states how many requests it runs together");
            assert_eq!(
                model.client_max_requests(),
                Some(nonzero!(7u32)),
                "{connector}"
            );
            limited.push(connector);
        }

        let mut declared = Vec::new();
        for connector in ConnectorKind::iter() {
            if let Some(client) = ClientDeclaration::of(connector)
                && client.supports_request_limit()
            {
                declared.push(connector);
            }
        }
        assert_eq!(limited, declared);
    }
}
