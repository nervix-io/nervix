//! The domain surfaces installed before node-local execution starts.
//!
//! Layer: decisions.
//! - **Owns.** Resolving schemas, wire formats, relay branch retention, VHOSTs, endpoints and
//!   signaling references into one typed domain activation decision, and deciding each signaling
//!   protocol's handshake with its time limit read.
//! - **Depends on.** Validated schedule Models, names and the pure schema compiler.
//! - **Must not know.** Runtime tasks, listeners, resource stores or cluster placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{
    CodecEncodingRule, CodecJaqFormat, CodecJaqTransformations, CodecName, CodecProtobufConfig,
    CreateSignalingProtocol, DomainName, EndpointName, Model, RelayName, ResolvedCodecWireFormat,
    ResolvedParametrization, ResourceId, ScheduledNodes, SchemaName, SignalingProtocolName,
    SignalingStep, SignalingWireFormat, VhostName, WireSchemaLookup, WireSchemaName,
    parse_duration_text,
};
use nervix_primitives::sync::Arc;
use thiserror::Error;

use crate::runtime_schema::{CompiledSchema, compile_schema};

#[derive(Debug, Error)]
pub(crate) enum DomainActivationPlanError {
    #[error("relay '{relay}' references missing schema '{schema}'")]
    MissingRelaySchema {
        relay: RelayName,
        schema: SchemaName,
    },
    #[error("relay '{relay}' has no resolved parametrization")]
    MissingRelayParametrization { relay: RelayName },
    #[error("relay '{relay}' references missing parametrizer '{parametrizer}'")]
    MissingRelayParametrizer {
        relay: RelayName,
        parametrizer: nervix_models::ParametrizerName,
    },
    #[error("relay '{relay}' has invalid TTL on parametrizer '{parametrizer}'")]
    InvalidRelayBranchTtl {
        relay: RelayName,
        parametrizer: nervix_models::ParametrizerName,
    },
    #[error("codec '{codec}' references missing schema '{schema}'")]
    MissingCodecSchema {
        codec: CodecName,
        schema: SchemaName,
    },
    #[error("codec '{codec}' references missing wire schema '{wire_schema}'")]
    MissingCodecWireSchema {
        codec: CodecName,
        wire_schema: WireSchemaName,
    },
    #[error("endpoint '{endpoint}' references missing VHOST '{vhost}'")]
    MissingEndpointVhost {
        endpoint: EndpointName,
        vhost: VhostName,
    },
    #[error("endpoint '{endpoint}' references missing signaling protocol '{protocol}'")]
    MissingEndpointSignalingProtocol {
        endpoint: EndpointName,
        protocol: SignalingProtocolName,
    },
    #[error("signaling protocol '{protocol}' declares invalid TIMEOUT '{timeout}'")]
    InvalidSignalingTimeout {
        protocol: SignalingProtocolName,
        timeout: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlannedRelayRetention {
    pub(crate) ttl: Duration,
    pub(crate) max_branches: NonZeroUsize,
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedRelay {
    pub(crate) name: RelayName,
    pub(crate) schema: Arc<CompiledSchema>,
    pub(crate) capacity: NonZeroUsize,
    pub(crate) parametrization: ResolvedParametrization,
    pub(crate) retention: Option<PlannedRelayRetention>,
    pub(crate) materialized: bool,
}

#[derive(Debug, Clone)]
pub(crate) enum PlannedCodecWireFormat {
    Json(nervix_models::WireSchemaDefinition<nervix_models::JsonType>),
    Cbor(nervix_models::WireSchemaDefinition<nervix_models::CborType>),
    Avro(nervix_models::WireSchemaDefinition<nervix_models::AvroType>),
    Syslog,
    JaqNative {
        format: CodecJaqFormat,
        transformations: CodecJaqTransformations,
    },
    Protobuf(CodecProtobufConfig),
}

impl PlannedCodecWireFormat {
    pub(crate) fn resolved(&self) -> ResolvedCodecWireFormat<'_> {
        match self {
            Self::Json(schema) => ResolvedCodecWireFormat::Json(schema.as_ref()),
            Self::Cbor(schema) => ResolvedCodecWireFormat::Cbor(schema.as_ref()),
            Self::Avro(schema) => ResolvedCodecWireFormat::Avro(schema.as_ref()),
            Self::Syslog => ResolvedCodecWireFormat::Syslog,
            Self::JaqNative {
                format,
                transformations,
            } => ResolvedCodecWireFormat::JaqNative {
                format: *format,
                transformations,
            },
            Self::Protobuf(config) => ResolvedCodecWireFormat::Protobuf(config),
        }
    }
}

impl From<ResolvedCodecWireFormat<'_>> for PlannedCodecWireFormat {
    fn from(format: ResolvedCodecWireFormat<'_>) -> Self {
        match format {
            ResolvedCodecWireFormat::Json(schema) => Self::Json(schema.to_owned()),
            ResolvedCodecWireFormat::Cbor(schema) => Self::Cbor(schema.to_owned()),
            ResolvedCodecWireFormat::Avro(schema) => Self::Avro(schema.to_owned()),
            ResolvedCodecWireFormat::Syslog => Self::Syslog,
            ResolvedCodecWireFormat::JaqNative {
                format,
                transformations,
            } => Self::JaqNative {
                format,
                transformations: transformations.clone(),
            },
            ResolvedCodecWireFormat::Protobuf(config) => Self::Protobuf(config.clone()),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedCodec {
    pub(crate) name: CodecName,
    pub(crate) schema: Arc<CompiledSchema>,
    pub(crate) wire_format: PlannedCodecWireFormat,
    pub(crate) encoding_rules: Vec<CodecEncodingRule>,
}

impl PlannedCodec {
    /// Whether the codec decodes an ingested payload value by value as it arrives, so a transport
    /// that hands it a payload as it arrives may do so.
    pub(crate) fn decodes_value_by_value(&self) -> bool {
        match &self.wire_format {
            PlannedCodecWireFormat::JaqNative {
                format,
                transformations,
            } => transformations.decode_value_by_value(*format),
            PlannedCodecWireFormat::Json(_)
            | PlannedCodecWireFormat::Cbor(_)
            | PlannedCodecWireFormat::Avro(_)
            | PlannedCodecWireFormat::Syslog
            | PlannedCodecWireFormat::Protobuf(_) => false,
        }
    }
}

/// One signaling protocol as its domain activates it: the handshake its statement declares, with
/// the time it may take already read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlannedSignalingProtocol {
    pub(crate) name: SignalingProtocolName,
    pub(crate) format: SignalingWireFormat,
    /// Whether received data is payload from the moment a connection opens.
    pub(crate) accept_data: bool,
    /// The handshake's steps, in the order they run.
    pub(crate) steps: Vec<SignalingStep>,
    /// The matchers that end the handshake during any step.
    pub(crate) fail_matchers: Vec<String>,
    /// How long the whole handshake may take.
    pub(crate) timeout: Duration,
}

impl PlannedSignalingProtocol {
    /// Decides the handshake `protocol` declares. Validation admitted only a `TIMEOUT` that reads
    /// as a duration, so one that does not read here is a model the registry did not validate.
    pub(crate) fn decide(
        protocol: &CreateSignalingProtocol,
    ) -> error_stack::Result<Self, DomainActivationPlanError> {
        let declared = &protocol.on_connect;
        let timeout = parse_duration_text(&declared.timeout).change_context_lazy(|| {
            DomainActivationPlanError::InvalidSignalingTimeout {
                protocol: protocol.name.clone(),
                timeout: declared.timeout.clone(),
            }
        })?;
        Ok(Self {
            name: protocol.name.clone(),
            format: protocol.format.clone(),
            accept_data: declared.accept_data,
            steps: declared.steps.clone(),
            fail_matchers: declared.fail_matchers.clone(),
            timeout,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedVhost {
    pub(crate) name: VhostName,
    pub(crate) hostnames: Vec<String>,
    pub(crate) tls: Option<ResourceId>,
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedEndpoint {
    pub(crate) name: EndpointName,
    pub(crate) path: String,
    pub(crate) hostnames: Vec<String>,
    pub(crate) kind: nervix_models::EndpointKind,
}

/// One pure decision for all surfaces a domain installs on a live node. The same plan is valid
/// for running and passive execution; the caller decides whether an endpoint admits traffic.
#[derive(Debug, Default)]
pub(crate) struct DomainActivationPlan {
    pub(crate) schemas: BTreeMap<SchemaName, Arc<CompiledSchema>>,
    pub(crate) codecs: BTreeMap<CodecName, PlannedCodec>,
    pub(crate) relays: BTreeMap<RelayName, PlannedRelay>,
    pub(crate) vhosts: BTreeMap<VhostName, PlannedVhost>,
    pub(crate) endpoints: BTreeMap<EndpointName, PlannedEndpoint>,
    /// Each protocol is shared with the start plan of every connection whose client names it.
    pub(crate) signaling_protocols: BTreeMap<SignalingProtocolName, Arc<PlannedSignalingProtocol>>,
}

impl DomainActivationPlan {
    pub(crate) fn from_scheduled_nodes(
        domain: &DomainName,
        nodes: &ScheduledNodes,
    ) -> error_stack::Result<Self, DomainActivationPlanError> {
        let mut plan = Self::default();
        let mut wire_schemas = WireSchemas::default();
        let mut parametrizers = BTreeMap::new();

        for node in nodes.values() {
            match node.config.as_ref() {
                Model::Schema(schema) => {
                    plan.schemas
                        .insert(schema.name.clone(), Arc::new(compile_schema(schema)));
                }
                Model::WireJsonSchema(schema) => {
                    wire_schemas.insert_json(schema.definition().to_owned())
                }
                Model::WireCborSchema(schema) => {
                    wire_schemas.insert_cbor(schema.definition().to_owned())
                }
                Model::WireAvroSchema(schema) => {
                    wire_schemas.insert_avro(schema.definition().to_owned())
                }
                Model::Parametrizer(parametrizer) => {
                    parametrizers.insert(parametrizer.name.clone(), parametrizer);
                }
                Model::Vhost(vhost) => {
                    let tls = vhost.tls.as_ref().map(|tls| {
                        ResourceId::new(domain.clone(), tls.resource.clone(), tls.version)
                    });
                    plan.vhosts.insert(
                        vhost.name.clone(),
                        PlannedVhost {
                            name: vhost.name.clone(),
                            hostnames: vhost.hostnames.clone(),
                            tls,
                        },
                    );
                }
                Model::SignalingProtocol(protocol) => {
                    let planned = PlannedSignalingProtocol::decide(protocol)?;
                    plan.signaling_protocols
                        .insert(protocol.name.clone(), Arc::new(planned));
                }
                _ => {}
            }
        }

        for node in nodes.values() {
            match node.config.as_ref() {
                Model::Relay(relay) => {
                    let schema = plan.schemas.get(&relay.schema).cloned().ok_or_else(|| {
                        Report::new(DomainActivationPlanError::MissingRelaySchema {
                            relay: relay.name.clone(),
                            schema: relay.schema.clone(),
                        })
                    })?;
                    let parametrization =
                        node.resolved_parametrization.clone().ok_or_else(|| {
                            Report::new(DomainActivationPlanError::MissingRelayParametrization {
                                relay: relay.name.clone(),
                            })
                        })?;
                    let retention = match parametrization.parametrizer() {
                        None => None,
                        Some(parametrizer_name) => {
                            let parametrizer =
                                parametrizers.get(parametrizer_name).ok_or_else(|| {
                                    Report::new(
                                        DomainActivationPlanError::MissingRelayParametrizer {
                                            relay: relay.name.clone(),
                                            parametrizer: parametrizer_name.clone(),
                                        },
                                    )
                                })?;
                            let branch_ttl = parse_duration_text(&parametrizer.ttl)
                                .change_context_lazy(|| {
                                    DomainActivationPlanError::InvalidRelayBranchTtl {
                                        relay: relay.name.clone(),
                                        parametrizer: parametrizer_name.clone(),
                                    }
                                })?;
                            let max_branches =
                                NonZeroUsize::new(parametrizer.max_branches.get().arch_into())
                                    .assured(
                                        "non-zero configured branch counts fit the supported \
                                         pointer width",
                                    );
                            Some(PlannedRelayRetention {
                                ttl: branch_ttl,
                                max_branches,
                            })
                        }
                    };
                    plan.relays.insert(
                        relay.name.clone(),
                        PlannedRelay {
                            name: relay.name.clone(),
                            schema,
                            capacity: relay.buffer,
                            parametrization,
                            retention,
                            materialized: relay.materialized_state.is_some(),
                        },
                    );
                }
                Model::Codec(codec) => {
                    let schema = plan.schemas.get(&codec.schema).cloned().ok_or_else(|| {
                        Report::new(DomainActivationPlanError::MissingCodecSchema {
                            codec: codec.name.clone(),
                            schema: codec.schema.clone(),
                        })
                    })?;
                    let wire_format = codec.wire_format.resolve(&wire_schemas).map_err(|name| {
                        Report::new(DomainActivationPlanError::MissingCodecWireSchema {
                            codec: codec.name.clone(),
                            wire_schema: name,
                        })
                    })?;
                    plan.codecs.insert(
                        codec.name.clone(),
                        PlannedCodec {
                            name: codec.name.clone(),
                            schema,
                            wire_format: wire_format.into(),
                            encoding_rules: codec.encoding_rules.clone(),
                        },
                    );
                }
                Model::Endpoint(endpoint) => {
                    let vhost = plan.vhosts.get(&endpoint.on_vhost).ok_or_else(|| {
                        Report::new(DomainActivationPlanError::MissingEndpointVhost {
                            endpoint: endpoint.name.clone(),
                            vhost: endpoint.on_vhost.clone(),
                        })
                    })?;
                    if let Some(protocol) = endpoint.kind.signaling_protocol()
                        && !plan.signaling_protocols.contains_key(protocol)
                    {
                        return Err(Report::new(
                            DomainActivationPlanError::MissingEndpointSignalingProtocol {
                                endpoint: endpoint.name.clone(),
                                protocol: protocol.clone(),
                            },
                        ));
                    }
                    plan.endpoints.insert(
                        endpoint.name.clone(),
                        PlannedEndpoint {
                            name: endpoint.name.clone(),
                            path: endpoint.path.clone(),
                            hostnames: vhost
                                .hostnames
                                .iter()
                                .map(|host| host.to_ascii_lowercase())
                                .collect(),
                            kind: endpoint.kind.clone(),
                        },
                    );
                }
                _ => {}
            }
        }
        Ok(plan)
    }
}

#[derive(Default)]
struct WireSchemas {
    json: BTreeMap<WireSchemaName, nervix_models::WireSchemaDefinition<nervix_models::JsonType>>,
    cbor: BTreeMap<WireSchemaName, nervix_models::WireSchemaDefinition<nervix_models::CborType>>,
    avro: BTreeMap<WireSchemaName, nervix_models::WireSchemaDefinition<nervix_models::AvroType>>,
}

impl WireSchemas {
    fn insert_json(
        &mut self,
        schema: nervix_models::WireSchemaDefinition<nervix_models::JsonType>,
    ) {
        self.json.insert(schema.name.clone(), schema);
    }

    fn insert_cbor(
        &mut self,
        schema: nervix_models::WireSchemaDefinition<nervix_models::CborType>,
    ) {
        self.cbor.insert(schema.name.clone(), schema);
    }

    fn insert_avro(
        &mut self,
        schema: nervix_models::WireSchemaDefinition<nervix_models::AvroType>,
    ) {
        self.avro.insert(schema.name.clone(), schema);
    }
}

impl WireSchemaLookup for WireSchemas {
    type Error = WireSchemaName;

    fn json_wire_schema(
        &self,
        name: &WireSchemaName,
    ) -> Result<nervix_models::WireSchemaRef<'_, nervix_models::JsonType>, Self::Error> {
        match self.json.get(name) {
            Some(schema) => Ok(schema.as_ref()),
            None => Err(name.clone()),
        }
    }

    fn cbor_wire_schema(
        &self,
        name: &WireSchemaName,
    ) -> Result<nervix_models::WireSchemaRef<'_, nervix_models::CborType>, Self::Error> {
        match self.cbor.get(name) {
            Some(schema) => Ok(schema.as_ref()),
            None => Err(name.clone()),
        }
    }

    fn avro_wire_schema(
        &self,
        name: &WireSchemaName,
    ) -> Result<nervix_models::WireSchemaRef<'_, nervix_models::AvroType>, Self::Error> {
        match self.avro.get(name) {
            Some(schema) => Ok(schema.as_ref()),
            None => Err(name.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        AvroType, CborType, CodecJaqFormat, CodecJaqTransformations, CodecProtobufConfig,
        CodecWireFormat, CreateCodec, CreateEndpoint, CreateParametrizer, CreateVhost,
        CreateWireSchema, FieldName, Model, ModelKind, ModelName, NodeRef, ParametrizerName,
        RelayParametrization, ResolvedParametrization, ScheduledNode, ScheduledNodes,
        SchemaFingerprint, SignalingWaitStep, SignalingWireFormat, VhostTlsResource,
        WireSchemaField,
    };
    use nonzero_ext::nonzero;

    use super::*;
    use crate::registry::test_fixtures::{
        TOO_LONG_DURATION_TEXT, named, relay, schema, signaling_protocol, wire_schema,
    };

    fn nodes(models: Vec<Model>) -> ScheduledNodes {
        models
            .into_iter()
            .map(|model| {
                let parametrization = if let Model::Relay(_) = &model {
                    Some(ResolvedParametrization::unparametrized())
                } else {
                    None
                };
                let node = ScheduledNode::new(model, SchemaFingerprint::from_digest([1; 32]))
                    .with_resolved_parametrization(parametrization);
                (node.identity(), node)
            })
            .collect()
    }

    fn codec(name: &str, wire_format: CodecWireFormat) -> Model {
        Model::Codec(CreateCodec {
            labels: Default::default(),
            name: named(name),
            wire_format,
            schema: named("payload"),
            encoding_rules: Vec::new(),
        })
    }

    #[test]
    fn plans_all_codec_formats_and_resolves_relay_and_endpoint_contracts() {
        let domain = named("orders");
        let parametrizer_name: ParametrizerName = named("by_tenant");
        let branch_schema = match schema("branch_schema") {
            Model::Schema(schema) => schema,
            _ => unreachable!("the schema fixture constructs a schema"),
        };
        let mut parametrized = match relay("parametrized", "payload") {
            Model::Relay(relay) => relay,
            _ => unreachable!("the relay fixture constructs a relay"),
        };
        parametrized.buffer = nonzero!(17usize);
        parametrized.parametrization =
            RelayParametrization::parametrized_by(parametrizer_name.clone());
        parametrized.materialized_state =
            Some(nervix_models::MaterializedRelayState::LastByTimestamp);
        let mut scheduled = nodes(vec![
            schema("payload"),
            Model::Schema(branch_schema.clone()),
            Model::Parametrizer(CreateParametrizer {
                labels: Default::default(),
                name: parametrizer_name.clone(),
                schema: branch_schema.name.clone(),
                ttl: "7m".to_string(),
                partitions: nervix_models::ParametrizerPartitions::ONE,
                max_branches: nonzero!(19u64),
            }),
            relay("plain", "payload"),
            Model::Relay(parametrized),
            wire_schema("json_wire"),
            Model::WireCborSchema(CreateWireSchema {
                labels: Default::default(),
                name: named("cbor_wire"),
                strictness: Default::default(),
                fields: vec![WireSchemaField {
                    name: named::<FieldName>("value"),
                    ty: CborType::Text,
                    optional: false,
                }],
            }),
            Model::WireAvroSchema(CreateWireSchema {
                labels: Default::default(),
                name: named("avro_wire"),
                strictness: Default::default(),
                fields: vec![WireSchemaField {
                    name: named::<FieldName>("value"),
                    ty: AvroType::String,
                    optional: false,
                }],
            }),
            codec(
                "json",
                CodecWireFormat::Json {
                    wire_schema: named("json_wire"),
                },
            ),
            codec(
                "cbor",
                CodecWireFormat::Cbor {
                    wire_schema: named("cbor_wire"),
                },
            ),
            codec(
                "avro",
                CodecWireFormat::Avro {
                    wire_schema: named("avro_wire"),
                },
            ),
            codec("syslog", CodecWireFormat::Syslog),
            codec(
                "jaq",
                CodecWireFormat::JaqNative {
                    format: CodecJaqFormat::Json,
                    transformations: CodecJaqTransformations {
                        on_ingestion: Some(".".to_string()),
                        ..Default::default()
                    },
                },
            ),
            codec(
                "protobuf",
                CodecWireFormat::Protobuf(CodecProtobufConfig {
                    resource: named("proto_bundle"),
                    resource_version: 3,
                    config: Vec::new(),
                    message: "example.Payload".to_string(),
                    batch_message: None,
                    transformations: CodecJaqTransformations {
                        on_ingestion: Some(".".to_string()),
                        ..Default::default()
                    },
                }),
            ),
            Model::Vhost(CreateVhost {
                labels: Default::default(),
                name: named("edge"),
                hostnames: vec!["API.EXAMPLE.COM".to_string()],
                tls: Some(VhostTlsResource {
                    resource: named("tls_bundle"),
                    version: 7,
                }),
            }),
            Model::SignalingProtocol(signaling_protocol(
                SignalingWireFormat::Json,
                &["{id: 1}"],
                &[".id == 1"],
                &[],
            )),
            Model::Endpoint(CreateEndpoint {
                labels: Default::default(),
                name: named("receive"),
                on_vhost: named("edge"),
                path: "/ingest".to_string(),
                kind: nervix_models::EndpointKind::Websockets {
                    signaling_protocol: Some(named("handshake")),
                },
            }),
        ]);
        let parametrized_node = scheduled
            .get_mut(&NodeRef::new(
                ModelKind::Relay,
                named::<ModelName>("parametrized"),
            ))
            .expect("the fixture has a parametrized relay");
        parametrized_node.resolved_parametrization = Some(ResolvedParametrization::parametrized(
            parametrizer_name,
            branch_schema,
            nervix_models::ResolvedParametrizerPartitions::ONE,
        ));

        let plan = DomainActivationPlan::from_scheduled_nodes(&domain, &scheduled)
            .expect("all domain references resolve");
        assert_eq!(plan.codecs.len(), 6);
        assert!(matches!(
            plan.codecs["json"].wire_format,
            PlannedCodecWireFormat::Json(_)
        ));
        assert!(matches!(
            plan.codecs["cbor"].wire_format,
            PlannedCodecWireFormat::Cbor(_)
        ));
        assert!(matches!(
            plan.codecs["avro"].wire_format,
            PlannedCodecWireFormat::Avro(_)
        ));
        assert!(matches!(
            plan.codecs["protobuf"].wire_format,
            PlannedCodecWireFormat::Protobuf(_)
        ));
        assert!(matches!(
            plan.codecs["syslog"].wire_format,
            PlannedCodecWireFormat::Syslog
        ));
        assert!(matches!(
            plan.codecs["jaq"].wire_format,
            PlannedCodecWireFormat::JaqNative { .. }
        ));
        assert_eq!(plan.relays["plain"].retention, None);
        let parametrized = &plan.relays["parametrized"];
        assert_eq!(parametrized.capacity, nonzero!(17usize));
        assert_eq!(
            parametrized.retention,
            Some(PlannedRelayRetention {
                ttl: Duration::from_secs(420),
                max_branches: nonzero!(19usize),
            })
        );
        assert!(parametrized.materialized);
        assert_eq!(
            plan.endpoints["receive"].hostnames,
            vec!["api.example.com".to_string()]
        );
        assert_eq!(
            plan.endpoints["receive"].kind,
            nervix_models::EndpointKind::Websockets {
                signaling_protocol: Some(named("handshake"))
            }
        );
        assert_eq!(
            *plan.signaling_protocols["handshake"],
            PlannedSignalingProtocol {
                name: named("handshake"),
                format: SignalingWireFormat::Json,
                accept_data: false,
                steps: vec![
                    SignalingStep::Send(vec!["{id: 1}".to_string()]),
                    SignalingStep::Wait(SignalingWaitStep::new(vec![".id == 1".to_string()])),
                ],
                fail_matchers: Vec::new(),
                timeout: Duration::from_secs(5),
            }
        );
        assert_eq!(
            plan.vhosts["edge"].tls,
            Some(ResourceId::new(domain, named("tls_bundle"), 7))
        );
    }

    #[test]
    fn missing_references_fail_at_the_plan_boundary() {
        let domain = named("orders");
        let relay_nodes = nodes(vec![relay("events", "missing")]);
        let error = DomainActivationPlan::from_scheduled_nodes(&domain, &relay_nodes)
            .expect_err("the relay schema is required");
        assert!(matches!(
            error.current_context(),
            DomainActivationPlanError::MissingRelaySchema { .. }
        ));

        let mut unresolved_relay = nodes(vec![schema("payload"), relay("events", "payload")]);
        unresolved_relay
            .get_mut(&NodeRef::new(
                ModelKind::Relay,
                named::<ModelName>("events"),
            ))
            .expect("the fixture has a relay")
            .resolved_parametrization = None;
        let error = DomainActivationPlan::from_scheduled_nodes(&domain, &unresolved_relay)
            .expect_err("the relay parametrization must be resolved");
        assert!(matches!(
            error.current_context(),
            DomainActivationPlanError::MissingRelayParametrization { .. }
        ));

        let parametrizer_name: ParametrizerName = named("by_tenant");
        let branch_schema = match schema("branch_schema") {
            Model::Schema(schema) => schema,
            _ => unreachable!("the schema fixture constructs a schema"),
        };
        let mut parametrized_relay = nodes(vec![schema("payload"), relay("events", "payload")]);
        parametrized_relay
            .get_mut(&NodeRef::new(
                ModelKind::Relay,
                named::<ModelName>("events"),
            ))
            .expect("the fixture has a relay")
            .resolved_parametrization = Some(ResolvedParametrization::parametrized(
            parametrizer_name.clone(),
            branch_schema.clone(),
            nervix_models::ResolvedParametrizerPartitions::ONE,
        ));
        let error = DomainActivationPlan::from_scheduled_nodes(&domain, &parametrized_relay)
            .expect_err("the named parametrizer must exist");
        assert!(matches!(
            error.current_context(),
            DomainActivationPlanError::MissingRelayParametrizer { .. }
        ));

        for (ttl, why) in [
            ("invalid", "expected number at 0"),
            (
                TOO_LONG_DURATION_TEXT,
                "it is longer than a duration can be",
            ),
        ] {
            parametrized_relay.extend(nodes(vec![Model::Parametrizer(CreateParametrizer {
                labels: Default::default(),
                name: parametrizer_name.clone(),
                schema: branch_schema.name.clone(),
                ttl: ttl.to_string(),
                partitions: nervix_models::ParametrizerPartitions::ONE,
                max_branches: nonzero_ext::nonzero!(1024u64),
            })]));
            let error = DomainActivationPlan::from_scheduled_nodes(&domain, &parametrized_relay)
                .expect_err("the branch TTL must be a duration");
            assert!(matches!(
                error.current_context(),
                DomainActivationPlanError::InvalidRelayBranchTtl { .. }
            ));
            assert_eq!(
                error
                    .downcast_ref::<nervix_models::DurationTextError>()
                    .map(ToString::to_string),
                Some(why.to_string())
            );
        }

        let codec_nodes = nodes(vec![codec("decode", CodecWireFormat::Syslog)]);
        let error = DomainActivationPlan::from_scheduled_nodes(&domain, &codec_nodes)
            .expect_err("the codec schema is required");
        assert!(matches!(
            error.current_context(),
            DomainActivationPlanError::MissingCodecSchema { .. }
        ));

        let codec_nodes = nodes(vec![
            schema("payload"),
            codec(
                "decode",
                CodecWireFormat::Json {
                    wire_schema: named("missing"),
                },
            ),
        ]);
        let error = DomainActivationPlan::from_scheduled_nodes(&domain, &codec_nodes)
            .expect_err("the wire schema is required");
        assert!(matches!(
            error.current_context(),
            DomainActivationPlanError::MissingCodecWireSchema { .. }
        ));

        let endpoint_nodes = nodes(vec![Model::Endpoint(CreateEndpoint {
            labels: Default::default(),
            name: named("receive"),
            on_vhost: named("missing"),
            path: "/ingest".to_string(),
            kind: nervix_models::EndpointKind::Http,
        })]);
        let error = DomainActivationPlan::from_scheduled_nodes(&domain, &endpoint_nodes)
            .expect_err("the endpoint VHOST is required");
        assert!(matches!(
            error.current_context(),
            DomainActivationPlanError::MissingEndpointVhost { .. }
        ));

        let endpoint_nodes = nodes(vec![
            Model::Vhost(CreateVhost {
                labels: Default::default(),
                name: named("edge"),
                hostnames: vec!["example.com".to_string()],
                tls: None,
            }),
            Model::Endpoint(CreateEndpoint {
                labels: Default::default(),
                name: named("receive"),
                on_vhost: named("edge"),
                path: "/ingest".to_string(),
                kind: nervix_models::EndpointKind::Websockets {
                    signaling_protocol: Some(named("missing")),
                },
            }),
        ]);
        let error = DomainActivationPlan::from_scheduled_nodes(&domain, &endpoint_nodes)
            .expect_err("the endpoint signaling protocol is required");
        assert!(matches!(
            error.current_context(),
            DomainActivationPlanError::MissingEndpointSignalingProtocol { .. }
        ));
    }

    #[test]
    fn a_signaling_timeout_is_read_at_the_plan_boundary() {
        let mut protocol = signaling_protocol(
            SignalingWireFormat::Cbor,
            &["{id: 1}"],
            &[".id == 1"],
            &[".error"],
        );
        protocol.on_connect.timeout = "1m 30s".to_string();
        let planned = PlannedSignalingProtocol::decide(&protocol)
            .expect("the declared handshake is a decision");
        assert_eq!(planned.timeout, Duration::from_secs(90));
        assert_eq!(planned.fail_matchers, vec![".error".to_string()]);

        // The same handshake spelled another way is the same plan.
        let mut respelled = protocol.clone();
        respelled.on_connect.timeout = "90s".to_string();
        assert_eq!(
            PlannedSignalingProtocol::decide(&respelled)
                .expect("the declared handshake is a decision"),
            planned
        );

        for (timeout, why) in [
            ("not-a-duration", "expected number at 0"),
            (
                TOO_LONG_DURATION_TEXT,
                "it is longer than a duration can be",
            ),
        ] {
            protocol.on_connect.timeout = timeout.to_string();
            let error = DomainActivationPlan::from_scheduled_nodes(
                &named("orders"),
                &nodes(vec![Model::SignalingProtocol(protocol.clone())]),
            )
            .expect_err("a handshake's TIMEOUT must be a duration");
            assert_eq!(
                format!("{error:#}"),
                format!(
                    "signaling protocol 'handshake' declares invalid TIMEOUT '{timeout}': {why}"
                )
            );
            assert!(matches!(
                error.current_context(),
                DomainActivationPlanError::InvalidSignalingTimeout { .. }
            ));
            assert!(error.contains::<nervix_models::DurationTextError>());
        }
    }
}
