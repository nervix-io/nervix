//! Pre-commit client validation at the server composition root.
//!
//! Layer: control plane.
//! - **Owns.** Bounded offline inspection, the check that a file its connector takes only from the
//!   client's mount lies there, and the confidential command-refusal projection.
//! - **Depends on.** Client declarations, resource rendering, the executor and connector parsers.
//! - **Must not know.** Connections, graph execution, delivery or connector task lifetimes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns pre-commit client inspection")
)]

use std::path::Path;

use ahash::HashSet;
use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector::{ClientResourceMounts, OfflineClientConfigError, ResolvedClientConfig};
use nervix_execution::MemoryClass;
use nervix_models::{
    ClientConfigBlock, ClientConfigEntry, ClientConfigOwner, ClientConfigSchemaError,
    ClientConfigValue, ClientName, ConfiguredClientRef, ConnectorKind, DomainName, IngestorEntity,
    IngestorEntityKind, IngestorInput, IngestorName, Model, ModelKind, MqttClientConfig,
    MqttClientConfigError, NodeRef, PrometheusApiRoot, PrometheusClientConfigError, SyslogIngestor,
    SyslogIngestorEntity, SyslogListenerClient, WebsocketsClientConfig,
    WebsocketsClientConfigError, validate_bigquery_client_config,
    validate_clickhouse_client_config, validate_snowflake_client_config,
    validate_syslog_client_config,
};

use super::{ModelBindingValidationError, SessionServiceImpl};
use crate::registry::{PlannedMutations, RegistryError};

#[derive(Debug, thiserror::Error)]
enum ClientValidationError {
    #[error("client configuration inspection size exceeds the addressable byte count")]
    SizeOverflow,
    #[error("client configuration inspection could not be admitted")]
    Admission,
    #[error("client configuration inspection was cancelled")]
    Cancelled,
    #[error("client configuration templates or mounts could not be resolved")]
    Resolve,
    #[error("rendered client configuration is invalid")]
    Schema,
    #[error("client config file key '{key}' is not a readable file")]
    File { key: &'static str },
    #[error(
        "client config file key '{key}' must name a file in the resource the client mounts with \
         MOUNT"
    )]
    FileOutsideMount { key: &'static str },
    #[error("client driver configuration is invalid")]
    Driver,
}

impl SessionServiceImpl {
    /// A written template can select a stream protocol. Check that binding after rendering,
    /// including when a changed client is already bound to a listener.
    pub(super) async fn validate_rendered_syslog_bindings(
        &self,
        domain: &DomainName,
        planned: &PlannedMutations,
        changed: &[&Model],
    ) -> error_stack::Result<(), ModelBindingValidationError> {
        let changed_clients: HashSet<_> = changed
            .iter()
            .filter_map(|model| templated_syslog_client(model))
            .map(|client| client.name)
            .collect();
        let changed_listeners: HashSet<_> = changed
            .iter()
            .filter_map(|model| syslog_listener_binding(model))
            .map(|(listener, _)| listener)
            .collect();
        if changed_clients.is_empty() && changed_listeners.is_empty() {
            return Ok(());
        }
        let candidates = if changed_clients.is_empty() {
            changed.to_vec()
        } else {
            planned.candidate_models_of_kind(ModelKind::Ingestor)
        };
        let mut inspected = HashSet::default();
        for model in candidates {
            let Some((listener, client)) = syslog_listener_binding(model) else {
                continue;
            };
            if !changed_listeners.contains(listener) && !changed_clients.contains(client) {
                continue;
            }
            if !inspected.insert(client) {
                continue;
            }
            let node = NodeRef::new(ModelKind::Client, client.clone());
            if let Some(client) = planned
                .candidate_model(&node)
                .and_then(templated_syslog_client)
            {
                self.validate_client_configuration(domain, client, Some(listener))
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn validate_client_configuration(
        &self,
        domain: &DomainName,
        client: ConfiguredClientRef<'_, u64>,
        listener: Option<&IngestorName>,
    ) -> error_stack::Result<(), ModelBindingValidationError> {
        let context = || ModelBindingValidationError::Client {
            domain: domain.clone(),
            node: client.name.clone(),
        };
        // The command bounds its entries. Admit its authored copy and the rendered projection.
        // A configuration with a written use also makes one joint slice for that use.
        let overflow = || Report::new(ClientValidationError::SizeOverflow);
        let entry_bytes: u64 = std::mem::size_of::<ClientConfigEntry>().arch_into();
        let mut bytes = 0_u64;
        for entry in client.config.blocks().flat_map(|(_, entries)| entries) {
            let key_bytes: u64 = entry.key.len().arch_into();
            let value_bytes: u64 = entry.value.len().arch_into();
            bytes = bytes
                .checked_add(entry_bytes)
                .ok_or_else(overflow)
                .change_context_lazy(context)?;
            bytes = bytes
                .checked_add(key_bytes)
                .ok_or_else(overflow)
                .change_context_lazy(context)?;
            bytes = bytes
                .checked_add(value_bytes)
                .ok_or_else(overflow)
                .change_context_lazy(context)?;
        }
        let copies = if client
            .config
            .blocks()
            .any(|(block, entries)| block != ClientConfigBlock::Global && !entries.is_empty())
        {
            3
        } else {
            2
        };
        let bytes = bytes
            .checked_mul(copies)
            .ok_or_else(overflow)
            .change_context_lazy(context)?;
        let runtime = self.inner.runtime.clone();
        let reservation = runtime
            .executor()
            .reserve(MemoryClass::Commands, bytes)
            .await
            .change_context(ClientValidationError::Admission)
            .change_context_lazy(context)?;
        let connector = client.connector;
        let worker_domain = domain.clone();
        let client_name = client.name.clone();
        let listener = listener.cloned();
        let mount = client.mount.cloned();
        let config = client.config.clone();
        let execution_runtime = runtime.clone();
        let inspection =
            runtime
                .executor()
                .run_blocking(reservation, move |_charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(ClientValidationError::Cancelled)?;
                    // A client whose templates name the instance that connects, MQTT's identity
                    // template, is validated as its first instance, which an emitter also connects
                    // as, using the same renderer; each ingestor instance renders its own on its host.
                    let declaration = nervix_models::ClientDeclaration::of(connector)
                        .assured("a configured client has a client declaration");
                    for block in ClientConfigBlock::ALL {
                        let inspect = if listener.is_some() {
                            block == ClientConfigBlock::Ingestor
                        } else {
                            block == ClientConfigBlock::Global
                                || config
                                    .block(block)
                                    .is_some_and(|entries| !entries.is_empty())
                        };
                        if !inspect {
                            continue;
                        }
                        cancellation
                            .check()
                            .change_context(ClientValidationError::Cancelled)?;
                        let entries = config.entries_for(block);
                        let resolved = execution_runtime
                            .resolve_connector_client_config(
                                &worker_domain,
                                connector,
                                mount.as_ref(),
                                &entries,
                                0,
                            )
                            .change_context(ClientValidationError::Resolve)?;
                        let validation = match connector {
                            ConnectorKind::ClickHouse => {
                                validate_clickhouse_client_config(&resolved.entries)
                            }
                            ConnectorKind::BigQuery => {
                                validate_bigquery_client_config(&resolved.entries)
                            }
                            ConnectorKind::Snowflake => {
                                validate_snowflake_client_config(&resolved.entries)
                            }
                            _ => declaration.config.validate_rendered(&resolved.entries),
                        };
                        validation.change_context(ClientValidationError::Schema)?;
                        Self::validate_rendered_client_values(connector, &resolved.entries)?;
                        if let Some(listener) = &listener {
                            SyslogListenerClient::read(&resolved.entries)
                                .change_context_lazy(|| RegistryError::IngestorClientConfig {
                                    domain: worker_domain.clone(),
                                    ingestor: listener.clone().into(),
                                    kind: IngestorEntityKind::Syslog(
                                        SyslogIngestorEntity::Listener,
                                    ),
                                    client: client_name.clone(),
                                })
                                .change_context(ClientValidationError::Schema)?;
                        }
                        for entry in &resolved.entries {
                            cancellation
                                .check()
                                .change_context(ClientValidationError::Cancelled)?;
                            if let Some(key) = declaration.config.key(&entry.key)
                                && key.owner == ClientConfigOwner::Nervix
                                && matches!(key.value, ClientConfigValue::File(_))
                            {
                                if key.mounted {
                                    Self::mounted_client_file(
                                        key.name,
                                        &entry.value,
                                        resolved.mounts.as_deref(),
                                    )?;
                                }
                                Self::readable_client_file(key.name, &entry.value)?;
                            }
                        }
                        validate_driver(connector, &resolved)
                            .change_context(ClientValidationError::Driver)?;
                    }
                    Ok::<(), Report<ClientValidationError>>(())
                });
        #[cfg(feature = "testing")]
        let inspection = runtime.observe_client_inspection_admission(domain, inspection);
        let result = inspection
            .await
            .change_context(ClientValidationError::Admission)
            .change_context_lazy(context)?;
        result.change_context_lazy(context)
    }

    /// Requires a file its connector takes only from the client's mount to lie there, so a client
    /// that writes a path of the node, or mounts nothing, is refused by the key it writes.
    fn mounted_client_file(
        key: &'static str,
        path: &str,
        mounts: Option<&ClientResourceMounts>,
    ) -> error_stack::Result<(), ClientValidationError> {
        let lies_in_a_mount = match mounts {
            Some(mounts) => mounts
                .contains_file(Path::new(path))
                .change_context(ClientValidationError::File { key })?,
            None => false,
        };
        if !lies_in_a_mount {
            return Err(Report::new(ClientValidationError::FileOutsideMount { key }));
        }
        Ok(())
    }

    fn readable_client_file(
        key: &'static str,
        path: &str,
    ) -> error_stack::Result<(), ClientValidationError> {
        let context = || ClientValidationError::File { key };
        let metadata = std::fs::metadata(path).change_context_lazy(context)?;
        if !metadata.is_file() {
            return Err(Report::new(context()));
        }
        let file = std::fs::File::open(path).change_context_lazy(context)?;
        if !file.metadata().change_context_lazy(context)?.is_file() {
            return Err(Report::new(context()));
        }
        Ok(())
    }

    fn validate_rendered_client_values(
        connector: ConnectorKind,
        config: &[ClientConfigEntry],
    ) -> error_stack::Result<(), ClientValidationError> {
        match connector {
            ConnectorKind::Websockets => WebsocketsClientConfig::parse(config)
                .map(|_| ())
                .change_context(ClientValidationError::Schema),
            ConnectorKind::Prometheus => PrometheusApiRoot::of_client_config(config)
                .map(|_| ())
                .change_context(ClientValidationError::Schema),
            ConnectorKind::Mqtt => MqttClientConfig::parse(config)
                .map(|_| ())
                .change_context(ClientValidationError::Schema),
            ConnectorKind::Syslog => {
                validate_syslog_client_config(config).change_context(ClientValidationError::Schema)
            }
            _ => Ok(()),
        }
    }
}

fn syslog_listener_binding(model: &Model) -> Option<(&IngestorName, &ClientName)> {
    let Model::Ingestor(ingestor) = model else {
        return None;
    };
    let IngestorInput::Transport(input) = &ingestor.input else {
        return None;
    };
    let IngestorEntity::Syslog(SyslogIngestor::Listener(listener)) = &input.source else {
        return None;
    };
    Some((&ingestor.name, &listener.client))
}

fn templated_syslog_client(model: &Model) -> Option<ConfiguredClientRef<'_, u64>> {
    let Model::ClientSyslog(client) = model else {
        return None;
    };
    let templated = client.config.blocks().any(|(block, entries)| {
        matches!(
            block,
            ClientConfigBlock::Global | ClientConfigBlock::Ingestor
        ) && entries.iter().any(|entry| entry.value.contains("{{"))
    });
    if templated {
        model.configured_client()
    } else {
        None
    }
}

fn validate_driver(
    connector: ConnectorKind,
    resolved: &ResolvedClientConfig,
) -> error_stack::Result<(), OfflineClientConfigError> {
    let config = resolved.entries.as_slice();
    match connector {
        ConnectorKind::S3 => nervix_connector_iceberg::validate_client_configuration(
            nervix_models::IcebergStorageBackend::S3,
            config,
        ),
        ConnectorKind::Gcs => nervix_connector_iceberg::validate_client_configuration(
            nervix_models::IcebergStorageBackend::Gcs,
            config,
        ),
        ConnectorKind::AzureBlob => nervix_connector_iceberg::validate_client_configuration(
            nervix_models::IcebergStorageBackend::AzureBlob,
            config,
        ),
        ConnectorKind::IcebergRest => {
            nervix_connector_iceberg::validate_catalog_configuration(config)
        }
        ConnectorKind::Kafka => nervix_connector_kafka::validate_client_configuration(config),
        ConnectorKind::Postgres => nervix_connector_postgres::validate_client_configuration(config),
        ConnectorKind::MySql => nervix_connector_mysql::validate_client_configuration(config),
        ConnectorKind::MongoDb => nervix_connector_mongodb::validate_client_configuration(config),
        ConnectorKind::Redis => nervix_connector_redis::validate_client_configuration(config),
        ConnectorKind::RabbitMq => nervix_connector_rabbitmq::validate_client_configuration(config),
        ConnectorKind::Nats => nervix_connector_nats::validate_client_configuration(config),
        ConnectorKind::Pulsar => nervix_connector_pulsar::validate_client_configuration(config),
        ConnectorKind::ZeroMq => nervix_connector_zeromq::validate_client_configuration(config),
        ConnectorKind::Sentry => nervix_connector_sentry::validate_client_configuration(config),
        ConnectorKind::Snowflake => {
            nervix_connector_snowflake::validate_client_configuration(config)
        }
        ConnectorKind::Elasticsearch => {
            nervix_connector_elasticsearch::validate_client_configuration(resolved)
        }
        ConnectorKind::Sqs => nervix_connector_sqs::validate_client_configuration(config),
        ConnectorKind::Websockets => {
            nervix_connector_websockets::validate_client_configuration(config)
        }
        ConnectorKind::BigQuery => nervix_connector_bigquery::validate_client_configuration(config),
        _ => Ok(()),
    }
}

/// The fixed command outcome carries only reviewed, value-free contexts. The complete typed
/// report remains available internally; driver diagnostics can contain a URL or secret value.
pub(in crate::application) fn client_validation_message<C: error_stack::Context>(
    error: &Report<C>,
) -> Option<String> {
    if let Some(schema) = error.downcast_ref::<ClientConfigSchemaError>()
        && let Some(client) = error.downcast_ref::<crate::registry::RegistryError>()
    {
        return Some(format!("{client}: {schema}"));
    }
    let client = error.downcast_ref::<ModelBindingValidationError>()?;
    if !matches!(client, ModelBindingValidationError::Client { .. }) {
        return None;
    }
    let reason = if let Some(driver) = error.downcast_ref::<OfflineClientConfigError>() {
        driver.to_string()
    } else if let Some(schema) = error.downcast_ref::<ClientConfigSchemaError>() {
        schema.to_string()
    } else if let Some(config) = error.downcast_ref::<WebsocketsClientConfigError>() {
        config.to_string()
    } else if let Some(config) = error.downcast_ref::<PrometheusClientConfigError>() {
        config.to_string()
    } else if let Some(config) = error.downcast_ref::<MqttClientConfigError>() {
        config.to_string()
    } else if let Some(validation) = error.downcast_ref::<ClientValidationError>() {
        match validation {
            ClientValidationError::Resolve => {
                match error.downcast_ref::<crate::runtime::RuntimeResourceError>() {
                    Some(resource) => resource.to_string(),
                    None => validation.to_string(),
                }
            }
            _ => validation.to_string(),
        }
    } else {
        client.to_string()
    };
    Some(format!("{client}: {reason}"))
}

#[cfg(all(test, feature = "testing"))]
mod admission_tests;

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn zeromq_driver_validation_refuses_an_endpoint_without_its_transport() {
        let config = ResolvedClientConfig {
            entries: vec![ClientConfigEntry {
                key: "addr".to_string(),
                value: "127.0.0.1:5555".to_string(),
            }],
            mounts: None,
        };
        let refusal = validate_driver(ConnectorKind::ZeroMq, &config)
            .expect_err("a ZeroMQ endpoint requires its transport scheme");
        assert!(matches!(
            refusal.current_context(),
            OfflineClientConfigError::InvalidKey { key } if key == "addr"
        ));
    }

    #[test]
    fn a_websocket_ca_file_without_a_certificate_is_refused_by_its_key() {
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let ca_file = directory.path().join("ca.pem");
        std::fs::write(&ca_file, "no certificate is written here\n")
            .assured("the fixture CA file can be written");
        let config = ResolvedClientConfig {
            entries: vec![
                ClientConfigEntry {
                    key: "endpoint".to_string(),
                    value: "wss://websocket.nervix.test/events".to_string(),
                },
                ClientConfigEntry {
                    key: "tls_ca_file".to_string(),
                    value: ca_file.display().to_string(),
                },
            ],
            mounts: None,
        };
        let report = validate_driver(ConnectorKind::Websockets, &config)
            .err()
            .assured("the file adds no trust root")
            .change_context(ModelBindingValidationError::Client {
                domain: DomainName::parse("sales").assured("sales is a valid domain name"),
                node: nervix_models::ClientName::parse("socket")
                    .assured("socket is a valid client name"),
            });
        assert_eq!(
            client_validation_message(&report).as_deref(),
            Some(
                "invalid client 'socket' in domain 'sales': client config key 'tls_ca_file' holds \
                 no certificate"
            )
        );
    }

    #[test]
    fn a_file_that_holds_no_access_token_is_refused_by_its_key_and_the_rule_it_breaks() {
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let token_file = directory.path().join("pat");
        std::fs::write(&token_file, "private-token\nand another line\n")
            .assured("the fixture token file can be written");
        let config = ResolvedClientConfig {
            entries: vec![ClientConfigEntry {
                key: "token_file".to_string(),
                value: token_file.display().to_string(),
            }],
            mounts: None,
        };
        let report = validate_driver(ConnectorKind::Snowflake, &config)
            .err()
            .assured("a token is one line")
            .change_context(ModelBindingValidationError::Client {
                domain: DomainName::parse("sales").assured("sales is a valid domain name"),
                node: nervix_models::ClientName::parse("warehouse")
                    .assured("warehouse is a valid client name"),
            });
        assert_eq!(
            client_validation_message(&report).as_deref(),
            Some(
                "invalid client 'warehouse' in domain 'sales': client config key 'token_file' \
                 names a file that does not hold one access token: a single line of visible ASCII \
                 characters, in at most 8192 bytes"
            )
        );
        assert!(!format!("{report:?}").contains("private-token"));
    }

    #[test]
    fn a_file_outside_the_clients_mount_is_refused_by_its_key() {
        let root = tempfile::tempdir().assured("a temporary directory can be created");
        let mount = root.path().join("writer_identity");
        std::fs::create_dir(&mount).assured("the fixture mount can be created");
        let mounted = mount.join("pat");
        let beside = root.path().join("pat");
        for file in [&mounted, &beside] {
            std::fs::write(file, "token").assured("the fixture token can be written");
        }
        let climbing = mount.join("../pat");
        let mounts = ClientResourceMounts::new(
            root,
            [("writer_identity".to_string(), mount)]
                .into_iter()
                .collect(),
        );

        let inside = SessionServiceImpl::mounted_client_file(
            "token_file",
            &mounted.display().to_string(),
            Some(&mounts),
        );
        assert!(inside.is_ok());

        for (path, mounts) in [
            (&beside, Some(&mounts)),
            (&climbing, Some(&mounts)),
            (&mounted, None),
        ] {
            let report = SessionServiceImpl::mounted_client_file(
                "token_file",
                &path.display().to_string(),
                mounts,
            )
            .err()
            .assured("the client mounts no such file")
            .change_context(ModelBindingValidationError::Client {
                domain: DomainName::parse("sales").assured("sales is a valid domain name"),
                node: nervix_models::ClientName::parse("warehouse")
                    .assured("warehouse is a valid client name"),
            });
            assert_eq!(
                client_validation_message(&report).as_deref(),
                Some(
                    "invalid client 'warehouse' in domain 'sales': client config file key \
                     'token_file' must name a file in the resource the client mounts with MOUNT"
                )
            );
        }
    }

    #[test]
    fn a_rendered_websocket_endpoint_with_user_information_hides_its_value() {
        let config = [ClientConfigEntry {
            key: "endpoint".to_string(),
            value: "wss://operator:private-password@websocket.nervix.test/events".to_string(),
        }];
        let report =
            SessionServiceImpl::validate_rendered_client_values(ConnectorKind::Websockets, &config)
                .err()
                .assured("the upgrade never sends user information")
                .change_context(ModelBindingValidationError::Client {
                    domain: DomainName::parse("sales").assured("sales is a valid domain name"),
                    node: nervix_models::ClientName::parse("socket")
                        .assured("socket is a valid client name"),
                });
        assert_eq!(
            report.downcast_ref::<WebsocketsClientConfigError>(),
            Some(&WebsocketsClientConfigError::EndpointUserInformation)
        );
        assert_eq!(
            client_validation_message(&report).as_deref(),
            Some(
                "invalid client 'socket' in domain 'sales': 'endpoint' must not carry user \
                 information"
            )
        );
        assert!(!format!("{report:#}").contains("private-password"));
    }

    #[test]
    fn rendered_api_root_refusal_retains_its_cause_and_hides_its_query() {
        let config = [
            ClientConfigEntry {
                key: "addr".to_string(),
                value: "http://prometheus.example.com/?query=private-api-value".to_string(),
            },
            ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: "100".to_string(),
            },
        ];
        let report =
            SessionServiceImpl::validate_rendered_client_values(ConnectorKind::Prometheus, &config)
                .expect_err("the API root cannot contain query options")
                .change_context(ModelBindingValidationError::Client {
                    domain: DomainName::parse("sales").expect("valid domain name"),
                    node: nervix_models::ClientName::parse("metrics").expect("valid client name"),
                });
        assert_eq!(
            report.downcast_ref::<nervix_models::PrometheusApiRootError>(),
            Some(&nervix_models::PrometheusApiRootError::Query)
        );
        assert_eq!(
            client_validation_message(&report).as_deref(),
            Some(
                "invalid client 'metrics' in domain 'sales': invalid PROMETHEUS client config key \
                 'addr'"
            )
        );
    }

    #[test]
    fn rendered_mqtt_refusal_retains_its_cause_and_names_its_key_without_a_value() {
        let entry = |key: &str, value: &str| ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        };
        let config = [
            entry("addr", "mqtt://broker.example.com:1883"),
            entry("keep_alive_ms", "1500"),
            entry("password", "private-mqtt-password"),
        ];
        let report =
            SessionServiceImpl::validate_rendered_client_values(ConnectorKind::Mqtt, &config)
                .expect_err("a keep-alive of a second and a half is not whole seconds")
                .change_context(ModelBindingValidationError::Client {
                    domain: DomainName::parse("sales").expect("valid domain name"),
                    node: nervix_models::ClientName::parse("sensors").expect("valid client name"),
                });
        assert_eq!(
            report.downcast_ref::<MqttClientConfigError>(),
            Some(&MqttClientConfigError::KeepAlive)
        );
        let message = client_validation_message(&report);
        assert_eq!(
            message.as_deref(),
            Some(
                "invalid client 'sensors' in domain 'sales': 'keep_alive_ms' must be whole \
                 seconds from 1 s through 65535 s"
            )
        );
        assert!(!format!("{report:?}").contains("private-mqtt-password"));
    }

    #[test]
    fn command_refusal_keeps_driver_values_private() {
        let report = Report::new(std::io::Error::other("credential-in-driver-diagnostic"))
            .change_context(OfflineClientConfigError::key("addr"))
            .change_context(ModelBindingValidationError::Client {
                domain: DomainName::parse("sales").expect("valid domain name"),
                node: nervix_models::ClientName::parse("database").expect("valid client name"),
            });
        assert_eq!(
            client_validation_message(&report).as_deref(),
            Some("invalid client 'database' in domain 'sales': invalid client config key 'addr'")
        );
        assert!(report.downcast_ref::<std::io::Error>().is_some());
    }
}
