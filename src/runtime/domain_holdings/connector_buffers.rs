//! Reads the bounds and owners of a connector's buffers from its installed plan and host.
//!
//! Layer: data plane.
//! - **Owns.** The projection of declared limits and observed owners into a memory reading.
//! - **Depends on.** The installed connector plans, shared clients and memory accounts.
//! - **Must not know.** How a connector admits or delivers work.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "reads the local owners of declared connector buffers"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "buffer reports read installed plans and existing observations"
    )
)]

use std::collections::BTreeMap;

use arch_into::ArchInto as _;
use nervix_models::{
    BufferBound, BufferCapacity, BufferCounting, BufferLimit, BufferLimitScope as Scope,
    BufferLimitUnit as Unit, BufferMemory, BufferName, BufferOwner, BufferOwners, BufferReading,
    ClientConfigKey, ClientConfigReader, ClientDeclaration, ClientName, ClientPoolBounds,
    ClusterParameterKey, ConnectorKind, DeclaredBuffer, DomainName, DomainNodeRef,
    DomainNodeUnitRef, EmitterBatchPolicy, EmitterEntityCapabilities, EmitterName, HttpBodyReading,
    IngestQuiesceMode, IngestorName, ModelKind, NodeUnitRef,
};

use super::super::{Runtime, shared_clients::ObservedClient};
use crate::registry::{
    ExecutionRevision, HttpIngestorStartPlan, IngestorConnectorPlan, IngestorInputPlan,
    PrometheusIngestorStartPlan,
};

/// Reads connector facts from one installed revision and the owners on this physical server.
pub(in crate::runtime) struct ConnectorReading<'a> {
    pub(in crate::runtime) runtime: &'a Runtime,
    pub(in crate::runtime) domain: &'a DomainName,
    pub(in crate::runtime) revision: &'a ExecutionRevision,
}

/// The facts a declared capacity may read from a running connector's installed plan.
#[derive(Default)]
struct Settings<'a> {
    client: Option<ClientConfigReader<'a>>,
    shared: Option<SharedByEmitters<'a>>,
    batch: Option<EmitterBatchPolicy>,
    response_body: Option<BufferLimit>,
    acknowledgements: Option<u64>,
    quiesce_bytes: Option<u64>,
    series: Option<u64>,
    instances: Option<u64>,
    partition_consumers: Option<u64>,
}

/// What the emitters of one named client share on this server: a pool of connections, or something
/// else its connector opens once for all of them.
#[derive(Clone, Copy)]
struct SharedByEmitters<'a> {
    client: &'a ClientName,
    /// The bounds of the open pool, or those the client declares while none is open.
    pool: Option<ClientPoolBounds>,
    open: bool,
}

impl Settings<'_> {
    fn pool(&self) -> Option<ClientPoolBounds> {
        self.shared?.pool
    }

    fn client_amount(
        &self,
        key: &ClientConfigKey,
        driver_default: Option<u64>,
        overhead: u64,
    ) -> Option<u64> {
        let reader = self.client?;
        let key = reader.declared_shared_key(key)?;
        let amount = match reader.optional(key) {
            Some(value) => value.parse::<u64>().ok()?,
            None => driver_default?,
        };
        if amount == 0 {
            return None;
        }
        amount.checked_add(overhead)
    }

    fn acknowledgement_amount(&self, additional: u64) -> Option<u64> {
        self.acknowledgements?.checked_add(additional)
    }
}

impl ConnectorReading<'_> {
    pub(in crate::runtime) fn buffers(
        &self,
        unit: &NodeUnitRef,
        shared: &mut BTreeMap<ClientName, Option<ObservedClient>>,
        counted: impl Fn(BufferName) -> u64,
    ) -> Vec<BufferMemory> {
        let read = |buffer: &DeclaredBuffer, settings: &Settings<'_>| {
            let bytes = if buffer.counting == BufferCounting::Measured {
                counted(buffer.name)
            } else {
                0
            };
            self.read_buffer(buffer, settings, bytes)
        };
        match unit.node.kind {
            ModelKind::Ingestor => {
                let name = IngestorName::from(&unit.node.identifier);
                let Some(plan) = self.revision.entrypoints.ingestor(&name, unit.unit) else {
                    return Vec::new();
                };
                if plan.suspended {
                    return Vec::new();
                }
                let kind = plan.ingestor.declared_input.entity_kind();
                let key = DomainNodeUnitRef::new(
                    DomainNodeRef::new(self.domain.clone(), unit.node.clone()),
                    unit.unit,
                );
                let mut settings = Settings {
                    instances: Some(u64::from(self.runtime.inner.ingestors.contains_key(&key))),
                    quiesce_bytes: match plan.ingestor.declared_input.quiesce_mode() {
                        IngestQuiesceMode::Buffer { max_size, .. }
                        | IngestQuiesceMode::EndpointBuffer { max_size, .. } => Some(
                            super::super::ingestor_quiesce::quiesce_max_size_bytes(max_size)
                                .arch_into(),
                        ),
                        _ => None,
                    },
                    ..Settings::default()
                };
                if let IngestorInputPlan::Transport(transport) = &plan.input {
                    let source = &transport.source;
                    let connector = kind.connector();
                    if let Some(client) = source.buffer_client()
                        && let Some(declaration) = ClientDeclaration::of(connector)
                    {
                        settings.client = Some(ClientConfigReader::new(
                            connector,
                            declaration.config,
                            &client.config,
                        ));
                    }
                    settings.response_body = response_body(source);
                    settings.acknowledgements = source.buffer_acknowledgements();
                    if connector == ConnectorKind::Pulsar {
                        settings.partition_consumers =
                            self.runtime.observed_topic_partition_consumers(&key);
                    }
                }
                BufferMemory::of_ingestor(kind, |buffer| read(buffer, &settings))
            }
            ModelKind::Emitter => {
                let name = EmitterName::from(&unit.node.identifier);
                let Some(plan) = self.revision.emitters.emitter(&name) else {
                    return Vec::new();
                };
                if plan.is_idle(unit.unit) {
                    return Vec::new();
                }
                let connector = &plan.connector.connector;
                let kind = connector.kind();
                let mut settings = Settings {
                    batch: connector.batch(),
                    response_body: connector.buffer_response_size().map(|amount| BufferLimit {
                        amount,
                        unit: Unit::Bytes,
                        scope: Scope::PerResponse,
                    }),
                    acknowledgements: connector.buffer_acknowledgements(),
                    series: connector.buffer_series(),
                    instances: Some(u64::from(self.runtime.emitter_unit_is_running(
                        self.domain,
                        &name,
                        unit.unit,
                    ))),
                    ..Settings::default()
                };
                if let Some(client) = connector.buffer_client() {
                    let connector_kind = kind.connector();
                    settings.client = ClientDeclaration::of(connector_kind).map(|declaration| {
                        ClientConfigReader::new(
                            connector_kind,
                            declaration.config,
                            &client.config.entries,
                        )
                    });
                    let buffers = EmitterEntityCapabilities::of(kind).bounds.buffers;
                    if buffers
                        .iter()
                        .any(|buffer| buffer.owner == BufferOwner::ClientPool)
                    {
                        let observed = *shared.entry(client.name.clone()).or_insert_with(|| {
                            self.runtime.observed_client(self.domain, &client.name)
                        });
                        settings.shared = Some(SharedByEmitters {
                            client: &client.name,
                            pool: match observed {
                                Some(observed) => observed.pool,
                                None => connector.buffer_pool(),
                            },
                            open: observed.is_some(),
                        });
                    }
                }
                BufferMemory::of_emitter(kind, |buffer| read(buffer, &settings))
            }
            _ => Vec::new(),
        }
    }

    fn read_buffer(
        &self,
        buffer: &DeclaredBuffer,
        settings: &Settings<'_>,
        bytes: u64,
    ) -> BufferReading {
        let mut limits = Vec::new();
        if let BufferBound::Bounded { capacity, .. } = buffer.bound {
            self.read_limits(capacity, settings, &mut limits);
        }
        let owner = buffer.owner;
        let owners = match (owner, settings.shared) {
            (BufferOwner::ClientPool, Some(shared)) => {
                // A MongoDB client owns a separate pool per database server. Its driver has no
                // stable count of those pools alongside this node's shared client handle.
                let per_database = limits
                    .iter()
                    .any(|limit| limit.scope == Scope::PerDatabaseServer);
                let pools = (!per_database).then_some(u64::from(shared.open));
                BufferOwners::SharedClient {
                    client: shared.client.clone(),
                    pools,
                }
            }
            _ => BufferOwners::Independent {
                kind: owner,
                count: match owner {
                    BufferOwner::Instance => settings.instances,
                    BufferOwner::TopicPartitionConsumer => settings.partition_consumers,
                    BufferOwner::Listener => Some(1),
                    _ => None,
                },
            },
        };
        BufferReading {
            bytes,
            owners,
            limits,
        }
    }

    fn read_limits(
        &self,
        capacity: BufferCapacity,
        settings: &Settings<'_>,
        limits: &mut Vec<BufferLimit>,
    ) {
        let limit = |amount, unit, scope| BufferLimit {
            amount,
            unit,
            scope,
        };
        let value = match capacity {
            BufferCapacity::Items { count, unit, .. } => Some(limit(count, unit, Scope::PerOwner)),
            BufferCapacity::Bytes(bytes) => Some(limit(bytes, Unit::Bytes, Scope::PerOwner)),
            BufferCapacity::DriverLimit { limit, .. } => Some(limit),
            BufferCapacity::ClientLimit {
                key,
                unit,
                scope,
                driver_default,
                overhead,
            } => settings
                .client_amount(key, driver_default, overhead)
                .map(|amount| limit(amount, unit, scope)),
            BufferCapacity::PoolConnections(scope) => settings
                .pool()
                .map(|pool| limit(u64::from(pool.maximum().get()), Unit::Connections, scope)),
            BufferCapacity::BatchBytes(scope) => settings
                .batch
                .map(|batch| limit(batch.max_size.bytes().get(), Unit::Bytes, scope)),
            BufferCapacity::CappedBatchBytes(cap) => settings.batch.map(|batch| {
                limit(
                    batch.max_size.bytes().get().min(cap),
                    Unit::Bytes,
                    Scope::PerRequest,
                )
            }),
            BufferCapacity::BatchMessages(scope) => settings.batch.map(|batch| {
                limit(
                    u64::from(batch.max_messages.get().get()),
                    Unit::Messages,
                    scope,
                )
            }),
            BufferCapacity::ResponseBody(_) => settings.response_body,
            BufferCapacity::ProducerBatches => Some(limit(
                u64::from(nervix_models::MAX_CLIENT_PRODUCER_BATCHES),
                Unit::Batches,
                Scope::PerProducerGrant,
            )),
            BufferCapacity::QuiesceBytes => settings
                .quiesce_bytes
                .map(|bytes| limit(bytes, Unit::Bytes, Scope::PerOwner)),
            BufferCapacity::Series => settings
                .series
                .map(|series| limit(series, Unit::Series, Scope::PerOwner)),
            BufferCapacity::Acknowledgements {
                unit,
                scope,
                additional,
                ..
            } => settings
                .acknowledgement_amount(additional)
                .map(|amount| limit(amount, unit, scope)),
            BufferCapacity::DeliveryMessages { no_ack, .. } => match settings.acknowledgements {
                Some(amount) => Some(limit(amount, Unit::Messages, Scope::PerOwner)),
                None => {
                    self.read_limits(*no_ack, settings, limits);
                    None
                }
            },
            BufferCapacity::ClusterParameter(parameter) => self.cluster_limit(parameter),
            BufferCapacity::NodeSetting("syslog-intake-queue-capacity") => Some(limit(
                self.runtime
                    .inner
                    .connector_host
                    .syslog
                    .queue_capacity()
                    .arch_into(),
                Unit::Frames,
                Scope::PerOwner,
            )),
            BufferCapacity::NodeSetting("execution-data-memory-bytes") => Some(limit(
                self.runtime.executor().data_limits().data.as_u64(),
                Unit::Bytes,
                Scope::PerServer,
            )),
            BufferCapacity::Within {
                capacity,
                enclosing,
            } => {
                self.read_limits(*capacity, settings, limits);
                self.read_limits(*enclosing, settings, limits);
                None
            }
            BufferCapacity::Scoped { capacity, scope } => {
                let start = limits.len();
                self.read_limits(*capacity, settings, limits);
                for limit in &mut limits[start..] {
                    limit.scope = scope;
                }
                None
            }
            BufferCapacity::Setting(_)
            | BufferCapacity::Driver(_)
            | BufferCapacity::NodeSetting(_) => None,
        };
        limits.extend(value);
    }

    fn cluster_limit(&self, key: ClusterParameterKey) -> Option<BufferLimit> {
        let parameters = self.runtime.cluster_parameters();
        let (amount, scope) = match key {
            ClusterParameterKey::ClientProducerSessionBytes => {
                (parameters.client_producer_session_bytes(), Scope::PerOwner)
            }
            ClusterParameterKey::ClientConsumerSessionBytes => {
                (parameters.client_consumer_session_bytes(), Scope::PerOwner)
            }
            ClusterParameterKey::EndpointWebsocketMaxFrameBytes => (
                parameters.endpoint_websocket_max_frame_bytes(),
                Scope::PerFrame,
            ),
            ClusterParameterKey::EndpointWebsocketMaxMessageBytes => (
                parameters.endpoint_websocket_max_message_bytes(),
                Scope::PerMessage,
            ),
            _ => return None,
        };
        Some(BufferLimit {
            amount,
            unit: Unit::Bytes,
            scope,
        })
    }
}

fn response_body(plan: &IngestorConnectorPlan) -> Option<BufferLimit> {
    let (size, scope) = match plan {
        IngestorConnectorPlan::Http(HttpIngestorStartPlan::Request(request)) => match request
            .response
        {
            HttpBodyReading::Whole { max_body_size } => (max_body_size, Scope::PerResponse),
            HttpBodyReading::ValueByValue { max_value_size } => (max_value_size, Scope::PerValue),
        },
        IngestorConnectorPlan::Prometheus(PrometheusIngestorStartPlan::Query(query)) => {
            (query.max_body_size, Scope::PerResponse)
        }
        _ => return None,
    };
    Some(BufferLimit {
        amount: size.bytes().get(),
        unit: Unit::Bytes,
        scope,
    })
}
