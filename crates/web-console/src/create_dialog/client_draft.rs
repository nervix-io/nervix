//! Browser draft and semantic conversion for every current client transport.
//!
//! Layer: edges.
//!
//! - **Owns.** Transport selection, conditional pool and signaling fields, connector CONFIG rows,
//!   an optional resource mount, and redacted command presentation.
//! - **Depends on.** Current client Models and typed resource and signaling references.
//! - **Must not know.** Connector initialization, external service provisioning, or graph planning.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::num::NonZeroU32;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClientConfig, ClientConfigBlock, ClientConfigEntry, ClientConfigSchema, ClientDeclaration,
    ClientName, ClientPoolBounds, ClientPoolBoundsError, ClientResourceMount, ConnectorKind,
    CreateClientAzureBlob, CreateClientBigQuery, CreateClientClickHouse, CreateClientElasticsearch,
    CreateClientGcs, CreateClientHttp, CreateClientIcebergRest, CreateClientKafka,
    CreateClientMongoDb, CreateClientMqtt, CreateClientMySql, CreateClientNats, CreateClientOtel,
    CreateClientPostgres, CreateClientPrometheus, CreateClientPulsar, CreateClientRabbitMq,
    CreateClientRedis, CreateClientS3, CreateClientSentry, CreateClientSnowflake, CreateClientSqs,
    CreateClientSyslog, CreateClientWebsockets, CreateClientZeroMq, Model, ModelKind, NodeRef,
    OptionPresence, RequestedResourceVersion, SignalingProtocolName, defined_names,
};
use strum::IntoEnumIterator as _;
use thiserror::Error;

use super::{
    SelectedReference,
    resource_pin_draft::{ResourcePinDraft, ResourcePinError},
};

macro_rules! declare_transports {
    (
        unpooled { $($variant:ident => $model:ident($ty:ident),)+ }
        pooled { $($pooled:ident => $pooled_model:ident($pooled_ty:ident),)+ }
        request_limit { $($limited:ident => $limited_model:ident($limited_ty:ident),)+ }
        required_request_limit { $($bounded:ident => $bounded_model:ident($bounded_ty:ident),)+ }
    ) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(super) enum ClientTransport {
            $($variant,)+
            $($pooled,)+
            $($limited,)+
            $($bounded,)+
            Websockets,
        }

        impl ClientTransport {
            /// Offered clients are exactly the connectors with a current client declaration.
            pub(super) fn all() -> impl Iterator<Item = Self> {
                ConnectorKind::iter().filter_map(|connector| {
                    ClientDeclaration::of(connector)?;
                    Some(match connector {
                        $(ConnectorKind::$variant => Self::$variant,)+
                        $(ConnectorKind::$pooled => Self::$pooled,)+
                        $(ConnectorKind::$limited => Self::$limited,)+
                        $(ConnectorKind::$bounded => Self::$bounded,)+
                        ConnectorKind::Websockets => Self::Websockets,
                        ConnectorKind::Client | ConnectorKind::Iceberg => return None,
                    })
                })
            }

            pub(super) fn key(self) -> String {
                self.label().to_ascii_lowercase().replace(' ', "-")
            }

            /// The connector a client of this transport configures.
            pub(super) fn connector(self) -> ConnectorKind {
                match self {
                    $(Self::$variant => ConnectorKind::$variant,)+
                    $(Self::$pooled => ConnectorKind::$pooled,)+
                    $(Self::$limited => ConnectorKind::$limited,)+
                    $(Self::$bounded => ConnectorKind::$bounded,)+
                    Self::Websockets => ConnectorKind::Websockets,
                }
            }

            /// The composed client head Plexus writes after CREATE.
            pub(super) fn label(self) -> String {
                format!("{} CLIENT", self.connector().keyword())
            }

            pub(super) fn pooled(self) -> bool {
                ClientDeclaration::of(self.connector())
                    .assured("a client transport has a declaration")
                    .pooling
                    == nervix_models::ClientPooling::Pooled
            }

            pub(super) fn websockets(self) -> bool {
                self == Self::Websockets
            }

            pub(super) fn supports_request_limit(self) -> bool {
                ClientDeclaration::of(self.connector())
                    .assured("a client transport has a declaration")
                    .supports_request_limit()
            }

            /// Whether the client always states how many requests it runs together on a node.
            pub(super) fn requires_request_limit(self) -> bool {
                ClientDeclaration::of(self.connector())
                    .assured("a client transport has a declaration")
                    .request_limit()
                    == Some(OptionPresence::Required)
            }

            /// Whether the client always mounts a resource, because a setting it has to write names
            /// a file that is taken only from there.
            pub(super) fn requires_mount(self) -> bool {
                ClientDeclaration::of(self.connector())
                    .assured("a client transport has a declaration")
                    .config
                    .requires_mount()
            }

            fn model(
                self,
                name: ClientName,
                pool: Option<ClientPoolBounds>,
                max_requests: Option<NonZeroU32>,
                mount: Option<ClientResourceMount<RequestedResourceVersion>>,
                signaling_protocol: Option<SignalingProtocolName>,
                config: ClientConfig,
            ) -> Model<RequestedResourceVersion> {
                match self {
                    $(Self::$variant => Model::$model($ty { labels: Default::default(), name, mount, config }),)+
                    $(Self::$pooled => Model::$pooled_model($pooled_ty { labels: Default::default(),
                        name,
                        pool: pool.verified("the pooled draft validated its required bounds"),
                        mount,
                        config,
                    }),)+
                    $(Self::$limited => Model::$limited_model($limited_ty { labels: Default::default(),
                        name, max_requests, mount, config,
                    }),)+
                    $(Self::$bounded => Model::$bounded_model($bounded_ty { labels: Default::default(),
                        name,
                        max_requests: max_requests
                            .verified("the draft validated its required request limit"),
                        mount,
                        config,
                    }),)+
                    Self::Websockets => Model::ClientWebsockets(CreateClientWebsockets { labels: Default::default(),
                        name, mount, signaling_protocol, config,
                    }),
                }
            }
        }
    };
}

declare_transports! {
    unpooled {
        Kafka => ClientKafka(CreateClientKafka),
        Pulsar => ClientPulsar(CreateClientPulsar),
        Sentry => ClientSentry(CreateClientSentry),
        Otel => ClientOtel(CreateClientOtel),
        Prometheus => ClientPrometheus(CreateClientPrometheus),
        Mqtt => ClientMqtt(CreateClientMqtt),
        Nats => ClientNats(CreateClientNats),
        RabbitMq => ClientRabbitMq(CreateClientRabbitMq),
        ZeroMq => ClientZeroMq(CreateClientZeroMq),
        Sqs => ClientSqs(CreateClientSqs),
        Syslog => ClientSyslog(CreateClientSyslog),
        S3 => ClientS3(CreateClientS3),
        Gcs => ClientGcs(CreateClientGcs),
        AzureBlob => ClientAzureBlob(CreateClientAzureBlob),
        IcebergRest => ClientIcebergRest(CreateClientIcebergRest),
    }
    pooled {
        Redis => ClientRedis(CreateClientRedis),
        Postgres => ClientPostgres(CreateClientPostgres),
        MySql => ClientMySql(CreateClientMySql),
        MongoDb => ClientMongoDb(CreateClientMongoDb),
    }
    request_limit {
        Http => ClientHttp(CreateClientHttp),
        ClickHouse => ClientClickHouse(CreateClientClickHouse),
    }
    required_request_limit {
        BigQuery => ClientBigQuery(CreateClientBigQuery),
        Snowflake => ClientSnowflake(CreateClientSnowflake),
        Elasticsearch => ClientElasticsearch(CreateClientElasticsearch),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ClientConfigDraft {
    pub(super) block: ClientConfigBlock,
    pub(super) key: String,
    pub(super) value: String,
    pub(super) secret: bool,
}

impl ClientConfigDraft {
    pub(super) fn is_secret(&self, schema: Option<ClientConfigSchema>) -> bool {
        if self.secret || schema.is_some_and(|schema| schema.is_secret(self.key.trim())) {
            return true;
        }
        let key = self.key.to_ascii_lowercase();
        if [
            "password",
            "secret",
            "token",
            "credential",
            "private_key",
            "dsn",
        ]
        .iter()
        .any(|part| key.contains(part))
        {
            return true;
        }
        if let Ok(address) = url::Url::parse(&self.value) {
            return address.password().is_some();
        }
        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ClientDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    pub(super) transport: Option<ClientTransport>,
    pub(super) minimum: String,
    pub(super) maximum: String,
    pub(super) max_requests: String,
    pub(super) mount_enabled: bool,
    pub(super) mount: ResourcePinDraft,
    pub(super) signaling_protocol: Option<SelectedReference<SignalingProtocolName>>,
    pub(super) config: Vec<ClientConfigDraft>,
}

pub(super) struct CompletedClient {
    pub(super) actual: Model<RequestedResourceVersion>,
    pub(super) presentation: Model<RequestedResourceVersion>,
}

impl ClientDraft {
    pub(super) fn config_schema(&self) -> Option<ClientConfigSchema> {
        let transport = self.transport?;
        let connector = transport.connector();
        defined_names(connector).client_schema(connector)
    }

    pub(super) fn config_block(&self, index: usize) -> ClientConfigBlock {
        match self.config.get(index) {
            Some(entry) => entry.block,
            None => ClientConfigBlock::Global,
        }
    }

    /// Names the setting of entry `index`. A declared setting decides its own block, and one whose
    /// file is taken only from the client's mount also turns the mount on.
    pub(super) fn set_config_key(&mut self, index: usize, key: String) {
        let declared = self.config_schema().and_then(|schema| schema.key(&key));
        let Some(entry) = self.config.get_mut(index) else {
            return;
        };
        entry.key = key;
        let Some(declared) = declared else {
            return;
        };
        entry.block = declared.block;
        if declared.mounted {
            self.mount_enabled = true;
        }
    }

    pub(super) fn set_transport(&mut self, transport: ClientTransport) {
        if self.transport == Some(transport) {
            return;
        }
        self.transport = Some(transport);
        if transport.requires_mount() {
            self.mount_enabled = true;
        }
        self.config.clear();
        self.signaling_protocol = None;
        self.minimum.clear();
        self.maximum.clear();
        self.max_requests.clear();
    }

    pub(super) fn select_signaling(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::SignalingProtocol {
            self.signaling_protocol = Some(SelectedReference::chosen(
                SignalingProtocolName::parse(node.identifier.as_str())
                    .verified("a signaling protocol NodeRef carries a validated model name"),
            ));
        }
    }

    pub(super) fn selects_signaling(&self, node: &NodeRef) -> bool {
        self.signaling_protocol
            .as_ref()
            .is_some_and(|selected| selected.selects(ModelKind::SignalingProtocol, node))
    }

    pub(super) fn invalidate_references(&mut self) {
        self.mount.invalidate();
        if let Some(signaling) = &mut self.signaling_protocol {
            signaling.invalidate();
        }
    }

    pub(super) fn current_resource(&self) -> Option<&nervix_models::ResourceName> {
        if self.mount_enabled {
            self.mount.current_resource()
        } else {
            None
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<CompletedClient, ClientDraftError> {
        let name = ClientName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ClientDraftError::Name))?;
        let transport = self
            .transport
            .ok_or_else(|| Report::new(ClientDraftError::Transport))?;
        let pool = if transport.pooled() {
            let minimum = self.minimum.trim().parse::<u32>().map_err(|cause| {
                Report::new(cause).change_context(ClientDraftError::PoolMinimum)
            })?;
            let maximum = self.maximum.trim().parse::<NonZeroU32>().map_err(|cause| {
                Report::new(cause).change_context(ClientDraftError::PoolMaximum)
            })?;
            Some({
                let mapping_input = ClientPoolBounds::new(minimum, maximum);
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(error) => Err({
                        let context = ClientDraftError::PoolBounds(error.current_context().clone());
                        error.change_context(context)
                    }),
                }
            }?)
        } else {
            None
        };
        let max_requests = self.max_requests.trim();
        let max_requests = if transport.requires_request_limit()
            || (transport.supports_request_limit() && !max_requests.is_empty())
        {
            let count = max_requests.parse::<NonZeroU32>().map_err(|cause| {
                Report::new(cause).change_context(ClientDraftError::MaxRequests)
            })?;
            Some(count)
        } else {
            None
        };
        let mount = if self.mount_enabled || transport.requires_mount() {
            let pin = {
                let mapping_input = self.mount.build();
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(error) => Err({
                        let context = ClientDraftError::Mount(error.current_context().clone());
                        error.change_context(context)
                    }),
                }
            }?;
            Some(ClientResourceMount {
                resource: pin.resource,
                version: pin.version,
            })
        } else {
            None
        };
        let signaling = if transport.websockets() {
            match &self.signaling_protocol {
                Some(selected) => Some(
                    selected
                        .current_name()
                        .ok_or_else(|| Report::new(ClientDraftError::SignalingChanged))?
                        .clone(),
                ),
                None => None,
            }
        } else {
            None
        };
        if self.config.is_empty() {
            return Err(Report::new(ClientDraftError::ConfigRequired));
        }
        let schema = self
            .config_schema()
            .assured("every client transport declares its configuration");
        let mut config = ClientConfig::default();
        let mut presented_config = ClientConfig::default();
        for (index, entry) in self.config.iter().enumerate() {
            let key = entry.key.trim();
            if key.is_empty() {
                return Err(Report::new(ClientDraftError::ConfigKey {
                    entry: index + 1,
                }));
            }
            config.block_mut(entry.block).push(ClientConfigEntry {
                key: key.to_string(),
                value: entry.value.clone(),
            });
            presented_config
                .block_mut(entry.block)
                .push(ClientConfigEntry {
                    key: key.to_string(),
                    value: if entry.is_secret(Some(schema)) {
                        "********".to_string()
                    } else {
                        entry.value.clone()
                    },
                });
        }
        for block in ClientConfigBlock::ALL {
            if let Some(entries) = presented_config.block(block) {
                let inspected = schema.inspection_entries(entries);
                *presented_config.block_mut(block) = inspected;
            }
        }
        let actual = transport.model(
            name.clone(),
            pool,
            max_requests,
            mount.clone(),
            signaling.clone(),
            config,
        );
        let presentation =
            transport.model(name, pool, max_requests, mount, signaling, presented_config);
        Ok(CompletedClient {
            actual,
            presentation,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum ClientDraftError {
    #[error("Client name is invalid")]
    Name,
    #[error("Choose a client connector")]
    Transport,
    #[error("Pool minimum must be a nonnegative whole number")]
    PoolMinimum,
    #[error("Pool maximum must be a positive whole number")]
    PoolMaximum,
    #[error("Maximum requests must be a positive whole number")]
    MaxRequests,
    #[error("{0}")]
    PoolBounds(#[from] ClientPoolBoundsError),
    #[error("{0}")]
    Mount(#[from] ResourcePinError),
    #[error("The signaling protocol belongs to a changed context; select it again")]
    SignalingChanged,
    #[error("Add at least one connector configuration entry")]
    ConfigRequired,
    #[error("Configuration entry {entry} needs a key")]
    ConfigKey { entry: usize },
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroU32;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{
        ClientConfigBlock, ClientDeclaration, ClientName, ConnectorKind, CreateStatement,
        ModelKind, ModelName, NodeRef, RequestedResourceVersion, ResourceName, Statement,
    };
    use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};
    use strum::IntoEnumIterator as _;

    use super::{ClientConfigDraft, ClientDraft, ClientDraftError, ClientTransport};

    fn ready(transport: ClientTransport) -> ClientDraft {
        let mut draft = ClientDraft {
            name: "visual_client".to_string(),
            ..ClientDraft::default()
        };
        draft.set_transport(transport);
        if transport.pooled() {
            draft.minimum = "1".to_string();
            draft.maximum = "4".to_string();
        }
        if transport.requires_request_limit() {
            draft.max_requests = "4".to_string();
        }
        if transport.requires_mount() {
            draft
                .mount
                .select_resource(ResourceName::parse("identity").assured("valid resource"));
            draft
                .mount
                .select_version(RequestedResourceVersion::Number(1));
        }
        let schema = draft
            .config_schema()
            .assured("every client transport declares its keys");
        let first_key = schema
            .keys()
            .iter()
            .find(|key| key.block == ClientConfigBlock::Global)
            .assured("every client declares at least one CONFIG key")
            .name;
        draft.config.push(ClientConfigDraft {
            block: ClientConfigBlock::Global,
            key: first_key.to_string(),
            value: "http://example.com".to_string(),
            secret: false,
        });
        draft
    }

    #[test]
    fn every_offered_client_transport_builds_its_model_and_round_trips() {
        assert_eq!(
            ClientTransport::all()
                .map(ClientTransport::connector)
                .collect::<Vec<_>>(),
            ConnectorKind::iter()
                .filter(|kind| ClientDeclaration::of(*kind).is_some())
                .collect::<Vec<_>>()
        );
        for transport in ClientTransport::all() {
            let draft = ready(transport);
            let completed = draft
                .build()
                .assured("the transport's required fields are set");
            assert_eq!(
                completed.actual.connector_kind(),
                Some(transport.connector())
            );
            let statement =
                Statement::Create(CreateStatement::new(Box::new(completed.actual), false));
            let source = statement.to_canonical_plexus().assured("client renders");
            assert!(source.starts_with(&format!("CREATE {} visual_client", transport.label())));
            assert_eq!(
                parse_client_statement(&source).assured("canonical client must parse"),
                ClientStatement::Server(statement),
            );
        }
    }

    #[test]
    fn bolero_client_drafts_preserve_complete_models_and_connector_heads() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Plexus);
                for transport in ClientTransport::all() {
                    let mut draft = ready(transport);
                    draft.name = arbitrary.name::<ClientName>().as_str().to_string();
                    if transport.pooled() {
                        let pool = arbitrary.pool_bounds();
                        draft.minimum = pool.minimum().to_string();
                        draft.maximum = pool.maximum().to_string();
                    }
                    if transport.supports_request_limit()
                        && let Some(count) = arbitrary.client_max_requests()
                    {
                        draft.max_requests = count.to_string();
                    }
                    let schema = draft
                        .config_schema()
                        .assured("the transport declares its keys");
                    draft.config.clear();
                    let global = arbitrary.client_config_entries(schema, ClientConfigBlock::Global);
                    for entry in global {
                        draft.config.push(ClientConfigDraft {
                            block: ClientConfigBlock::Global,
                            key: entry.key,
                            value: entry.value,
                            secret: arbitrary.entropy().flag(),
                        });
                    }
                    if draft.config.is_empty() {
                        let first_key = schema
                            .keys()
                            .iter()
                            .find(|key| key.block == ClientConfigBlock::Global)
                            .assured("every client declares at least one CONFIG key")
                            .name;
                        draft.config.push(ClientConfigDraft {
                            block: ClientConfigBlock::Global,
                            key: first_key.to_string(),
                            value: arbitrary.string(),
                            secret: arbitrary.entropy().flag(),
                        });
                    }
                    for block in [
                        ClientConfigBlock::Ingestor,
                        ClientConfigBlock::Emitter,
                        ClientConfigBlock::Query,
                    ] {
                        if !schema.supports_block(block) || !arbitrary.entropy().flag() {
                            continue;
                        }
                        for entry in arbitrary.client_config_entries(schema, block) {
                            draft.config.push(ClientConfigDraft {
                                block,
                                key: entry.key,
                                value: entry.value,
                                secret: arbitrary.entropy().flag(),
                            });
                        }
                    }
                    if arbitrary.entropy().flag() {
                        draft.mount_enabled = true;
                        draft
                            .mount
                            .select_resource(arbitrary.name::<ResourceName>());
                        draft.mount.select_version(arbitrary.requested_version());
                    }
                    if transport.websockets() && arbitrary.entropy().flag() {
                        draft.select_signaling(&NodeRef::new(
                            ModelKind::SignalingProtocol,
                            arbitrary.name::<ModelName>(),
                        ));
                    }
                    let completed = draft.build().assured(
                        "the draft has a valid name, declared bounds, selected references and \
                         nonempty configuration",
                    );
                    for model in [completed.actual, completed.presentation] {
                        let statement =
                            Statement::Create(CreateStatement::new(Box::new(model), false));
                        let text = statement
                            .to_canonical_plexus()
                            .assured("every client Model renders");
                        let head = format!("CREATE {} ", transport.label());
                        assert!(text.starts_with(&head), "{text}");
                        assert_eq!(
                            parse_client_statement(&text)
                                .assured("the canonical client head and clauses parse"),
                            ClientStatement::Server(statement),
                            "{text}",
                        );
                    }
                }
            });
    }

    #[test]
    fn a_required_request_limit_is_a_positive_whole_number() {
        let mut client = ready(ClientTransport::Snowflake);
        for unusable in ["", "0", "four"] {
            client.max_requests = unusable.to_string();
            let refused = client
                .build()
                .err()
                .assured("the client needs a limit it can run by");
            assert_eq!(*refused.current_context(), ClientDraftError::MaxRequests);
        }
        client.max_requests = " 7 ".to_string();
        let completed = client.build().assured("the limit is a positive number");
        assert_eq!(completed.actual.client_max_requests(), NonZeroU32::new(7));
        client.set_transport(ClientTransport::Http);
        assert!(client.max_requests.is_empty());
    }

    #[test]
    fn a_setting_whose_file_comes_from_the_mount_turns_the_mount_on() {
        let mut client = ready(ClientTransport::BigQuery);
        assert!(!client.mount_enabled);
        client.set_config_key(0, "workload_service_account".to_string());
        assert!(!client.mount_enabled);
        client.set_config_key(0, "timeout_ms".to_string());
        assert_eq!(client.config_block(0), ClientConfigBlock::Emitter);
        assert!(!client.mount_enabled);
        client.set_config_key(0, "token_file".to_string());
        assert_eq!(client.config_block(0), ClientConfigBlock::Global);
        assert!(client.mount_enabled);
        let refused = client
            .build()
            .err()
            .assured("the mount is on and names no resource");
        assert!(matches!(
            refused.current_context(),
            ClientDraftError::Mount(_)
        ));
    }

    #[test]
    fn pool_mount_signaling_and_secret_presentation_keep_their_exact_semantics() {
        let mut pooled = ready(ClientTransport::Redis);
        pooled.maximum.clear();
        assert_eq!(
            pooled
                .build()
                .err()
                .map(|error| error.current_context().clone()),
            Some(ClientDraftError::PoolMaximum),
        );
        pooled.maximum = "0".to_string();
        assert_eq!(
            pooled
                .build()
                .err()
                .map(|error| error.current_context().clone()),
            Some(ClientDraftError::PoolMaximum),
        );
        pooled.maximum = "4".to_string();
        pooled.minimum = "5".to_string();
        assert!(matches!(
            pooled
                .build()
                .err()
                .map(|error| error.current_context().clone()),
            Some(ClientDraftError::PoolBounds(_)),
        ));

        let mut draft = ready(ClientTransport::Websockets);
        draft.mount_enabled = true;
        let resource = ResourceName::parse("tls_bundle").assured("valid resource name");
        draft.mount.select_resource(resource.clone());
        draft
            .mount
            .select_version(RequestedResourceVersion::Number(3));
        draft.select_signaling(&NodeRef::new(
            ModelKind::SignalingProtocol,
            ModelName::parse("handshake").assured("valid protocol name"),
        ));
        draft.config[0].key = "password".to_string();
        draft.config[0].value = "private value".to_string();
        let completed = draft.build().assured("client has mount and configuration");
        let actual = Statement::Create(CreateStatement::new(Box::new(completed.actual), false))
            .to_canonical_plexus()
            .assured("actual client renders");
        let presented = Statement::Create(CreateStatement::new(
            Box::new(completed.presentation),
            false,
        ))
        .to_canonical_plexus()
        .assured("presented client renders");
        assert!(actual.contains("MOUNT tls_bundle VERSION 3"));
        assert!(actual.contains("WITH SIGNALING PROTOCOL handshake"));
        assert!(actual.contains("private value"));
        assert!(!presented.contains("private value"));
        assert!(presented.contains("********"));
        draft
            .mount
            .select_resource(ResourceName::parse("another_bundle").assured("valid name"));
        assert!(draft.build().is_err());
        draft.mount.select_version(RequestedResourceVersion::Latest);
        draft.invalidate_references();
        assert!(draft.build().is_err());

        draft.set_transport(ClientTransport::Http);
        assert!(draft.config.is_empty());
        assert!(draft.signaling_protocol.is_none());
        assert!(draft.minimum.is_empty());
        assert!(draft.maximum.is_empty());
    }
}
