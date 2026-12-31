//! Connector clients: their names, resource mounts, connection pools and configuration.

use std::num::{NonZeroU32, NonZeroUsize};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClientConfig, ClientConfigBlock, ClientConfigEntry, ClientConfigKeyWrittenForm,
    ClientConfigNamespace, ClientConfigSchema, ClientDeclaration, ClientName, ClientPoolBounds,
    ClientResourceMount, ConnectorKind, CreateClientWebsockets, ProtobufConfigKey,
    RequestedResourceVersion,
};

use crate::Arbitrary;

/// The most configuration entries a generated client declares.
const CONFIG_ENTRIES: usize = 4;

/// What every client declares, whatever system it connects to.
#[derive(Debug, Clone)]
pub struct ClientParts {
    pub name: ClientName,
    pub mount: Option<ClientResourceMount<RequestedResourceVersion>>,
    pub config: ClientConfig,
}

impl Arbitrary<'_> {
    /// The name, optional resource mount and schema-valid configuration of a `connector` client.
    pub fn client_parts_for(&mut self, connector: ConnectorKind) -> ClientParts {
        let name = self.name();
        let mount = if self.entropy.flag() {
            Some(ClientResourceMount {
                resource: self.name(),
                version: self.requested_version(),
            })
        } else {
            None
        };
        let schema = ClientDeclaration::of(connector)
            .assured("every client Model belongs to a declared client connector")
            .config;
        let global = self.client_config_entries(schema, ClientConfigBlock::Global);
        let ingestor = self.entropy.flag().then(|| {
            if schema.supports_block(ClientConfigBlock::Ingestor) {
                self.client_config_entries(schema, ClientConfigBlock::Ingestor)
            } else {
                Vec::new()
            }
        });
        let emitter = self.entropy.flag().then(|| {
            if schema.supports_block(ClientConfigBlock::Emitter) {
                self.client_config_entries(schema, ClientConfigBlock::Emitter)
            } else {
                Vec::new()
            }
        });
        let query = self
            .entropy
            .flag()
            .then(|| self.client_config_entries(schema, ClientConfigBlock::Query));
        let config = ClientConfig {
            global,
            ingestor,
            emitter,
            query,
        };
        ClientParts {
            name,
            mount,
            config,
        }
    }

    /// Configuration entries accepted by the Plexus grammar for `block` of `schema`: declared
    /// unquoted keys without duplicates in the block, declared quoted keys, delegated namespace
    /// keys, operator-named secret keys, and unsupported `QUERY` entries when testing `QUERY`.
    pub fn client_config_entries(
        &mut self,
        schema: ClientConfigSchema,
        block: ClientConfigBlock,
    ) -> Vec<ClientConfigEntry> {
        let count = self.entropy.count(CONFIG_ENTRIES);
        if block == ClientConfigBlock::Query && !schema.supports_block(block) {
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(ClientConfigEntry {
                    key: self.string(),
                    value: self.string(),
                });
            }
            return entries;
        }
        let mut declared: Vec<_> = schema
            .keys()
            .iter()
            .filter(|key| key.block == block)
            .collect();
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let Some(key) = self.next_client_config_key(schema, block, &mut declared) else {
                break;
            };
            entries.push(ClientConfigEntry {
                key,
                value: self.string(),
            });
        }
        entries
    }

    fn next_client_config_key(
        &mut self,
        schema: ClientConfigSchema,
        block: ClientConfigBlock,
        remaining_declared: &mut Vec<&'static nervix_models::ClientConfigKey>,
    ) -> Option<String> {
        let has_namespace = block != ClientConfigBlock::Query && !schema.namespaces().is_empty();
        let has_secret = block == ClientConfigBlock::Global && schema.secret_key_prefix().is_some();
        let mut kinds = Vec::new();
        if !remaining_declared.is_empty() {
            kinds.push(0u8);
        }
        if has_namespace {
            kinds.push(1u8);
        }
        if has_secret {
            kinds.push(2u8);
        }
        let kind_count = NonZeroUsize::new(kinds.len())?;
        match kinds[self.entropy.index(kind_count)] {
            0 => {
                let len = NonZeroUsize::new(remaining_declared.len())
                    .assured("declared key kind was chosen only when non-empty");
                let idx = self.entropy.index(len);
                let chosen = remaining_declared[idx];
                if chosen.written_form() == ClientConfigKeyWrittenForm::Keyword {
                    remaining_declared.swap_remove(idx);
                }
                Some(chosen.name.to_string())
            }
            1 => {
                let ns_len = NonZeroUsize::new(schema.namespaces().len())
                    .assured("namespace kind was chosen only when non-empty");
                let namespace = schema.namespaces()[self.entropy.index(ns_len)];
                let candidate = match namespace {
                    ClientConfigNamespace::All => {
                        let raw = self.string();
                        let trimmed = raw.trim();
                        if !trimmed.is_empty() && schema.accepts_quoted_key(block, trimmed) {
                            trimmed.to_string()
                        } else if trimmed.is_empty() {
                            "driver.opt".to_string()
                        } else {
                            format!("driver.{trimmed}")
                        }
                    }
                    ClientConfigNamespace::Prefix(prefix) => {
                        let raw = self.string();
                        let trimmed = raw.trim();
                        let key = format!("{prefix}{trimmed}");
                        if !trimmed.is_empty() && schema.accepts_quoted_key(block, &key) {
                            key
                        } else {
                            format!("{prefix}opt")
                        }
                    }
                };
                Some(candidate)
            }
            _ => {
                let prefix = schema
                    .secret_key_prefix()
                    .assured("secret kind was chosen only when a secret prefix is declared");
                let raw = self.string();
                let trimmed = raw.trim();
                let key = format!("{prefix}{trimmed}");
                let key = if !trimmed.is_empty() && schema.accepts_quoted_key(block, &key) {
                    key
                } else {
                    format!("{prefix}token")
                };
                Some(key)
            }
        }
    }

    /// Configuration entries, keyed and valued by any strings, in declaration order.
    pub fn config_entries(&mut self) -> Vec<ClientConfigEntry> {
        let count = self.entropy.count(CONFIG_ENTRIES);
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            entries.push(ClientConfigEntry {
                key: self.string(),
                value: self.string(),
            });
        }
        entries
    }

    /// Protobuf `CONFIG` entries whose keys come from the declared [`ProtobufConfigKey`] set.
    pub fn protobuf_config_entries(&mut self) -> Vec<ClientConfigEntry> {
        let count = self.entropy.count(CONFIG_ENTRIES);
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let key = self.entropy.pick(ProtobufConfigKey::ALL);
            entries.push(ClientConfigEntry {
                key: key.as_str().to_string(),
                value: self.string(),
            });
        }
        entries
    }

    /// Connection-pool bounds whose minimum is reachable under their maximum.
    pub fn pool_bounds(&mut self) -> ClientPoolBounds {
        let maximum = self.entropy.boundary_biased(1..=u64::from(u32::MAX));
        let maximum = u32::try_from(maximum).verified("the range above ends at u32::MAX");
        let minimum = self.entropy.boundary_biased(0..=u64::from(maximum));
        let minimum = u32::try_from(minimum).verified("the minimum is at most the u32 maximum");
        ClientPoolBounds::new(
            minimum,
            NonZeroU32::new(maximum).verified("the range above starts at one"),
        )
        .verified("the minimum was drawn from zero through the maximum")
    }

    /// A configured positive capacity, including the smallest and largest accepted counts.
    pub fn client_request_count(&mut self) -> NonZeroU32 {
        let count = self.entropy.boundary_biased(1..=u64::from(u32::MAX));
        let count = u32::try_from(count).verified("the range above ends at u32::MAX");
        NonZeroU32::new(count).verified("the range above starts at one")
    }

    pub fn client_max_requests(&mut self) -> Option<NonZeroU32> {
        if self.entropy.flag() {
            Some(self.client_request_count())
        } else {
            None
        }
    }

    /// A WebSockets client, which may name the signaling protocol it connects with.
    pub fn websockets_client(&mut self) -> CreateClientWebsockets<RequestedResourceVersion> {
        let parts = self.client_parts_for(ConnectorKind::Websockets);
        let signaling_protocol = if self.entropy.flag() {
            Some(self.name())
        } else {
            None
        };
        CreateClientWebsockets {
            labels: Default::default(),
            name: parts.name,
            mount: parts.mount,
            signaling_protocol,
            config: parts.config,
        }
    }
}
