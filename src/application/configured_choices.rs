//! Typed choices that name what one domain configures.
//!
//! Layer: edges.
//!
//! - **Owns.** Resolving a structured control's question about one domain's configuration — its
//!   schemas, parametrizers, relays, source references, codecs, and record fields — into ordered
//!   typed choices, their presentation, and the digest of the definitions a page cursor binds.
//!   Which codecs and relays a question accepts is the vocabulary's rule, which text completion
//!   applies too.
//! - **Depends on.** Vocabulary Models, names, and node references, and the session choice
//!   contract.
//! - **Must not know.** How the configuration snapshot was read or queued, sessions, transports,
//!   or paging.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    Choice, ChoiceLookupRequest, ChoicePresentation, ChoiceSelection, ChoiceStatus, ChoiceTarget,
    ChoiceValue,
};
use nervix_models::{
    CanonicalPlexusError, CodecDirection, CreateParametrizer, CreateRelay, CreateSchema,
    DomainName, IngestorEntityKind, Model, ModelIndex, ModelKind, NodeRef, ParametrizerName,
    RelayName, RelayParametrization, RelayQuestion, RequestedResourceVersion, ResourceName,
    ResourceVersionStatus, SchemaField, SchemaName,
};

use super::session_service::hash_choice_text;
use crate::registry::placement_members;

mod emitter;

/// A question a structured control asks about one domain's configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) enum ConfiguredQuestion {
    Schemas,
    Parametrizers,
    Relays,
    Codecs,
    Vhosts,
    SignalingProtocols,
    WireJsonSchemas,
    WireCborSchemas,
    WireAvroSchemas,
    Resources,
    CompletedResourceVersions(ResourceName),
    /// The fields of the records the named relay carries.
    RelayFields(NodeRef),
    /// Fields of the selected codec's output schema.
    CodecFields(NodeRef),
    IngestorEntity(IngestorEntityKind),
    /// Codecs that work in the direction a clause uses them in: decoding for an ingestor's or a
    /// hash map's `DECODE USING`, encoding for an emitter's `ENCODE USING`.
    DirectedCodecs(CodecDirection),
    /// The relays a position accepts beside the relays the question names, which text completion
    /// asks at the matching grammar position.
    CompatibleRelays(RelayQuestion),
    BranchFields(NodeRef),
    EmitterEntity(nervix_models::EmitterEntityKind),
    EmitterCatalog,
    SchemaFields(NodeRef),
    /// The runtime nodes a placement rule may name as a `FROM` or `TO` member.
    PlacementMembers,
}

/// The domain a lookup reads, and what it asks of that domain's configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct ConfiguredQuery<'a> {
    pub(in crate::application) domain: &'a DomainName,
    pub(in crate::application) question: ConfiguredQuestion,
}

impl<'a> ConfiguredQuery<'a> {
    /// The query `request` makes, when its target names configuration and its dependencies are
    /// exactly the ones that target needs: a domain, followed for field choices by their relay or
    /// codec.
    pub(in crate::application) fn of(request: &'a ChoiceLookupRequest) -> Option<Self> {
        if let Some(kind) = request.target().ingest_source_kind() {
            let [
                ChoiceSelection {
                    value: ChoiceValue::Domain(domain),
                },
            ] = request.dependencies()
            else {
                return None;
            };
            return Some(Self {
                domain,
                question: ConfiguredQuestion::IngestorEntity(kind),
            });
        }
        let question = match request.target() {
            ChoiceTarget::Schema => ConfiguredQuestion::Schemas,
            ChoiceTarget::Parametrizer => ConfiguredQuestion::Parametrizers,
            ChoiceTarget::Relay => ConfiguredQuestion::Relays,
            ChoiceTarget::Codec => ConfiguredQuestion::Codecs,
            ChoiceTarget::Vhost => ConfiguredQuestion::Vhosts,
            ChoiceTarget::SignalingProtocol => ConfiguredQuestion::SignalingProtocols,
            ChoiceTarget::WireJsonSchema => ConfiguredQuestion::WireJsonSchemas,
            ChoiceTarget::WireCborSchema => ConfiguredQuestion::WireCborSchemas,
            ChoiceTarget::WireAvroSchema => ConfiguredQuestion::WireAvroSchemas,
            ChoiceTarget::Resource => ConfiguredQuestion::Resources,
            ChoiceTarget::CompletedResourceVersion => {
                return Self::resource_versions(request.dependencies());
            }
            ChoiceTarget::RelayField => return Self::relay_fields(request.dependencies()),
            ChoiceTarget::CodecField => return Self::codec_fields(request.dependencies()),
            ChoiceTarget::IngestCodec => {
                ConfiguredQuestion::DirectedCodecs(CodecDirection::Decoding)
            }
            ChoiceTarget::IngestUnparametrizedRelay => {
                ConfiguredQuestion::CompatibleRelays(RelayQuestion::OnParametrization(None))
            }
            ChoiceTarget::IngestParametrizedRelay => {
                return Self::ingest_parametrized_relays(request.dependencies());
            }
            ChoiceTarget::BranchField => return Self::branch_fields(request.dependencies()),
            ChoiceTarget::ProcessorCompatibleInputRelay => {
                return Self::processor_relays(request.dependencies(), |first| {
                    RelayQuestion::ProcessorInput { first }
                });
            }
            ChoiceTarget::ProcessorInputParametrizationRelay => {
                return Self::processor_relays(request.dependencies(), |source| {
                    RelayQuestion::ProcessorParametrization { source }
                });
            }
            ChoiceTarget::ProcessorMaterializedRelay => {
                return Self::processor_relays(request.dependencies(), |first| {
                    RelayQuestion::ProcessorState { first }
                });
            }
            ChoiceTarget::GeneratorMaterializedRelay => {
                return Self::generator_materialized_relays(request.dependencies());
            }
            ChoiceTarget::EmitterHttpRequestReference
            | ChoiceTarget::EmitterKafkaTopicReference
            | ChoiceTarget::EmitterPulsarTopicReference
            | ChoiceTarget::EmitterRabbitMqQueueReference
            | ChoiceTarget::EmitterRabbitMqExchangeReference
            | ChoiceTarget::EmitterRedisPubSubReference
            | ChoiceTarget::EmitterMqttTopicReference
            | ChoiceTarget::EmitterNatsSubjectReference
            | ChoiceTarget::EmitterNatsStreamReference
            | ChoiceTarget::EmitterZeroMqPushReference
            | ChoiceTarget::EmitterSqsQueueReference
            | ChoiceTarget::EmitterSentryEventReference
            | ChoiceTarget::EmitterSyslogCollectorReference
            | ChoiceTarget::EmitterOtelLogsReference
            | ChoiceTarget::EmitterOtelTracesReference
            | ChoiceTarget::EmitterOtelMetricsReference
            | ChoiceTarget::EmitterClickHouseTableReference
            | ChoiceTarget::EmitterBigQueryTableReference
            | ChoiceTarget::EmitterElasticsearchIndexReference
            | ChoiceTarget::EmitterElasticsearchDataStreamReference
            | ChoiceTarget::EmitterPostgresTableReference
            | ChoiceTarget::EmitterMySqlTableReference
            | ChoiceTarget::EmitterMongoDbCollectionReference
            | ChoiceTarget::EmitterSnowflakeTableReference
            | ChoiceTarget::EmitterIcebergTableReference
            | ChoiceTarget::EmitterPrometheusExpositionReference
            | ChoiceTarget::EmitterIcebergCatalog
            | ChoiceTarget::EmitterCodec
            | ChoiceTarget::EmitterCompatibleInputRelay
            | ChoiceTarget::EmitterMaterializedRelay
            | ChoiceTarget::EmitterErrorRelay
            | ChoiceTarget::SchemaField => return Self::emitter(request),
            ChoiceTarget::PlacementMember => ConfiguredQuestion::PlacementMembers,
            ChoiceTarget::DomainPace | ChoiceTarget::PlacementPolicy => return None,
            ChoiceTarget::IngestHttpRequestSource
            | ChoiceTarget::IngestHttpEndpointSource
            | ChoiceTarget::IngestKafkaSource
            | ChoiceTarget::IngestPulsarSource
            | ChoiceTarget::IngestMqttSource
            | ChoiceTarget::IngestNatsSource
            | ChoiceTarget::IngestNatsStreamSource
            | ChoiceTarget::IngestRabbitMqSource
            | ChoiceTarget::IngestRedisPubSubSource
            | ChoiceTarget::IngestPrometheusSource
            | ChoiceTarget::IngestZeroMqSource
            | ChoiceTarget::IngestSqsSource
            | ChoiceTarget::IngestWebsocketsConnectionSource
            | ChoiceTarget::IngestWebsocketsEndpointSource
            | ChoiceTarget::IngestSyslogSource => return None,
        };
        let [
            ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            },
        ] = request.dependencies()
        else {
            return None;
        };
        Some(Self { domain, question })
    }

    fn resource_versions(dependencies: &'a [ChoiceSelection]) -> Option<Self> {
        let [
            ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            },
            ChoiceSelection {
                value: ChoiceValue::Resource(resource),
            },
        ] = dependencies
        else {
            return None;
        };
        Some(Self {
            domain,
            question: ConfiguredQuestion::CompletedResourceVersions(resource.clone()),
        })
    }

    fn relay_fields(dependencies: &'a [ChoiceSelection]) -> Option<Self> {
        let [
            ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            },
            ChoiceSelection {
                value: ChoiceValue::Model(relay),
            },
        ] = dependencies
        else {
            return None;
        };
        if relay.kind != ModelKind::Relay {
            return None;
        }
        Some(Self {
            domain,
            question: ConfiguredQuestion::RelayFields(relay.clone()),
        })
    }

    fn codec_fields(dependencies: &'a [ChoiceSelection]) -> Option<Self> {
        let [
            ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            },
            ChoiceSelection {
                value: ChoiceValue::Model(codec),
            },
        ] = dependencies
        else {
            return None;
        };
        if codec.kind != ModelKind::Codec {
            return None;
        }
        Some(Self {
            domain,
            question: ConfiguredQuestion::CodecFields(codec.clone()),
        })
    }

    fn ingest_parametrized_relays(dependencies: &'a [ChoiceSelection]) -> Option<Self> {
        let [
            ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            },
            ChoiceSelection {
                value: ChoiceValue::Model(branch),
            },
        ] = dependencies
        else {
            return None;
        };
        if branch.kind != ModelKind::Parametrizer {
            return None;
        }
        Some(Self {
            domain,
            question: ConfiguredQuestion::CompatibleRelays(RelayQuestion::OnParametrization(Some(
                ParametrizerName::from(&branch.identifier),
            ))),
        })
    }

    fn branch_fields(dependencies: &'a [ChoiceSelection]) -> Option<Self> {
        let [
            ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            },
            ChoiceSelection {
                value: ChoiceValue::Model(branch),
            },
        ] = dependencies
        else {
            return None;
        };
        if branch.kind != ModelKind::Parametrizer {
            return None;
        }
        Some(Self {
            domain,
            question: ConfiguredQuestion::BranchFields(branch.clone()),
        })
    }

    /// A generator's materialized relays: the domain alone asks for unparametrized ones, and the
    /// domain followed by a parametrizer for ones parametrized by exactly that parametrizer.
    fn generator_materialized_relays(dependencies: &'a [ChoiceSelection]) -> Option<Self> {
        match dependencies {
            [
                ChoiceSelection {
                    value: ChoiceValue::Domain(domain),
                },
            ] => Some(Self {
                domain,
                question: ConfiguredQuestion::CompatibleRelays(
                    RelayQuestion::MaterializedOnParametrization(None),
                ),
            }),
            [
                ChoiceSelection {
                    value: ChoiceValue::Domain(domain),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(branch),
                },
            ] if branch.kind == ModelKind::Parametrizer => Some(Self {
                domain,
                question: ConfiguredQuestion::CompatibleRelays(
                    RelayQuestion::MaterializedOnParametrization(Some(ParametrizerName::from(
                        &branch.identifier,
                    ))),
                ),
            }),
            _ => None,
        }
    }

    /// A processor's relay question about the relay its form chose first: the domain followed by
    /// that relay.
    fn processor_relays(
        dependencies: &'a [ChoiceSelection],
        question: impl FnOnce(RelayName) -> RelayQuestion,
    ) -> Option<Self> {
        let [
            ChoiceSelection {
                value: ChoiceValue::Domain(domain),
            },
            ChoiceSelection {
                value: ChoiceValue::Model(input),
            },
        ] = dependencies
        else {
            return None;
        };
        if input.kind != ModelKind::Relay {
            return None;
        }
        Some(Self {
            domain,
            question: ConfiguredQuestion::CompatibleRelays(question(RelayName::from(
                &input.identifier,
            ))),
        })
    }
}

/// The choices a question resolved to, and a digest of every definition that decided them.
#[derive(Debug)]
pub(in crate::application) struct ResolvedChoices {
    pub(in crate::application) choices: Vec<Choice>,
    /// Binds a page cursor to the definitions behind the choices, so a changed definition makes a
    /// continued page stale even when every label stays the same.
    pub(in crate::application) content_digest: String,
}

/// One domain's configuration as a structured control sees it: the stored Models with the
/// requesting session's attached transaction prefix applied.
pub(in crate::application) struct ConfiguredChoices {
    models: ModelIndex<RequestedResourceVersion>,
    resources: ResourceVersionStatus,
    queued_resources: BTreeSet<ResourceName>,
    domain: DomainName,
}

impl ConfiguredChoices {
    pub(in crate::application) fn new(
        domain: DomainName,
        models: Vec<Model<RequestedResourceVersion>>,
        resources: ResourceVersionStatus,
        queued_resources: Vec<String>,
    ) -> Self {
        Self {
            models: models.into_iter().collect(),
            resources,
            queued_resources: queued_resources
                .into_iter()
                .map(|name| {
                    ResourceName::parse(&name).assured(
                        "queued resource suggestions are rendered from typed ResourceName values",
                    )
                })
                .collect(),
            domain,
        }
    }

    /// Resolves `question`, keeping the candidates whose label contains `search` in any case.
    ///
    /// Models are ordered by name. Record fields keep the order their schema declares them in,
    /// because that order is part of the schema.
    pub(in crate::application) fn resolve(
        &self,
        question: &ConfiguredQuestion,
        search: &str,
    ) -> Result<ResolvedChoices, ChoiceStatus> {
        let search = search.to_lowercase();
        match question {
            ConfiguredQuestion::Schemas
            | ConfiguredQuestion::Parametrizers
            | ConfiguredQuestion::Relays
            | ConfiguredQuestion::Codecs
            | ConfiguredQuestion::Vhosts
            | ConfiguredQuestion::SignalingProtocols
            | ConfiguredQuestion::WireJsonSchemas
            | ConfiguredQuestion::WireCborSchemas
            | ConfiguredQuestion::WireAvroSchemas => self.models(question, &search),
            ConfiguredQuestion::IngestorEntity(_)
            | ConfiguredQuestion::DirectedCodecs(_)
            | ConfiguredQuestion::CompatibleRelays(_)
            | ConfiguredQuestion::EmitterEntity(_)
            | ConfiguredQuestion::EmitterCatalog => self.models(question, &search),
            ConfiguredQuestion::SchemaFields(schema) => self.codec_fields(schema, &search),
            ConfiguredQuestion::RelayFields(relay) => self.relay_fields(relay, &search),
            ConfiguredQuestion::CodecFields(codec) => self.codec_fields(codec, &search),
            ConfiguredQuestion::BranchFields(branch) => self.branch_fields(branch, &search),
            ConfiguredQuestion::Resources => self.resources(&search),
            ConfiguredQuestion::PlacementMembers => self.placement_members(&search),
            ConfiguredQuestion::CompletedResourceVersions(resource) => {
                self.completed_versions(resource, &search)
            }
        }
    }

    /// Non-security BLAKE3: checks configuration-page freshness; it does not authorize candidates.
    fn models(
        &self,
        question: &ConfiguredQuestion,
        search: &str,
    ) -> Result<ResolvedChoices, ChoiceStatus> {
        let rule = match question {
            ConfiguredQuestion::CompatibleRelays(relays) => {
                // A relay the question names that is no longer configured leaves it no context.
                let Some(rule) = relays.rule(|name| self.models.relay(name)) else {
                    return Err(ChoiceStatus::MissingContext);
                };
                Some(rule)
            }
            _ => None,
        };
        let mut candidates = Vec::new();
        // A listing of one kind reads every model of the domain; nothing is looked up by scanning.
        for model in self.models.models() {
            let candidate = match (question, model) {
                (ConfiguredQuestion::Schemas, Model::Schema(schema)) => {
                    ModelCandidate::schema(schema)?
                }
                (ConfiguredQuestion::Parametrizers, Model::Parametrizer(parametrizer)) => {
                    ModelCandidate::parametrizer(parametrizer)?
                }
                (ConfiguredQuestion::Relays, Model::Relay(relay)) => ModelCandidate::relay(relay)?,
                (ConfiguredQuestion::Codecs, Model::Codec(codec)) => ModelCandidate::new(
                    NodeRef::new(ModelKind::Codec, &codec.name),
                    format!("output schema {}", codec.schema),
                    "Codec",
                    Model::<RequestedResourceVersion>::Codec(codec.clone()).to_canonical_plexus(),
                )?,
                (ConfiguredQuestion::DirectedCodecs(direction), Model::Codec(codec))
                    if direction.admits(&codec.wire_format) =>
                {
                    ModelCandidate::directed_codec(*direction, model, &codec.schema)?
                }
                (ConfiguredQuestion::IngestorEntity(kind), Model::Endpoint(endpoint))
                    if nervix_models::IngestorEntityCapabilities::of(*kind)
                        .reference
                        .admits(model) =>
                {
                    ModelCandidate::new(
                        NodeRef::new(ModelKind::Endpoint, &endpoint.name),
                        endpoint.kind.to_string(),
                        "Endpoint source",
                        model.to_canonical_plexus(),
                    )?
                }
                (ConfiguredQuestion::IngestorEntity(kind), model)
                    if model.kind() == ModelKind::Client
                        && nervix_models::IngestorEntityCapabilities::of(*kind)
                            .reference
                            .admits(model) =>
                {
                    ModelCandidate::new(
                        model.node_ref(),
                        format!("{} CLIENT", kind.connector().keyword()),
                        "Client source",
                        model.to_public_plexus(),
                    )?
                }
                (ConfiguredQuestion::CompatibleRelays(_), Model::Relay(relay))
                    if rule.as_ref().is_some_and(|rule| rule.admits(relay)) =>
                {
                    ModelCandidate::relay(relay)?
                }
                (ConfiguredQuestion::Vhosts, Model::Vhost(vhost)) => ModelCandidate::new(
                    NodeRef::new(ModelKind::Vhost, &vhost.name),
                    format!("{} hostnames", vhost.hostnames.len()),
                    "VHOST",
                    Model::<RequestedResourceVersion>::Vhost(vhost.clone()).to_canonical_plexus(),
                )?,
                (ConfiguredQuestion::SignalingProtocols, Model::SignalingProtocol(protocol)) => {
                    ModelCandidate::new(
                        NodeRef::new(ModelKind::SignalingProtocol, &protocol.name),
                        "WebSocket handshake".to_string(),
                        "Signaling protocol",
                        Model::<RequestedResourceVersion>::SignalingProtocol(protocol.clone())
                            .to_canonical_plexus(),
                    )?
                }
                (ConfiguredQuestion::WireJsonSchemas, Model::WireJsonSchema(schema)) => {
                    ModelCandidate::new(
                        NodeRef::new(ModelKind::WireJsonSchema, &schema.name),
                        format!("{} fields", schema.fields.len()),
                        "Wire JSON schema",
                        Model::<RequestedResourceVersion>::WireJsonSchema(schema.clone())
                            .to_canonical_plexus(),
                    )?
                }
                (ConfiguredQuestion::WireCborSchemas, Model::WireCborSchema(schema)) => {
                    ModelCandidate::new(
                        NodeRef::new(ModelKind::WireCborSchema, &schema.name),
                        format!("{} fields", schema.fields.len()),
                        "Wire CBOR schema",
                        Model::<RequestedResourceVersion>::WireCborSchema(schema.clone())
                            .to_canonical_plexus(),
                    )?
                }
                (ConfiguredQuestion::WireAvroSchemas, Model::WireAvroSchema(schema)) => {
                    ModelCandidate::new(
                        NodeRef::new(ModelKind::WireAvroSchema, &schema.name),
                        format!("{} fields", schema.fields.len()),
                        "Wire AVRO schema",
                        Model::<RequestedResourceVersion>::WireAvroSchema(schema.clone())
                            .to_canonical_plexus(),
                    )?
                }
                (ConfiguredQuestion::EmitterEntity(_) | ConfiguredQuestion::EmitterCatalog, _) => {
                    match self.emitter_candidate(question, model)? {
                        Some(candidate) => candidate,
                        None => continue,
                    }
                }
                _ => continue,
            };
            if candidate.matches(search) {
                candidates.push(candidate);
            }
        }
        candidates.sort_by(|left, right| {
            left.choice
                .presentation
                .label
                .cmp(&right.choice.presentation.label)
        });
        let mut digest = blake3::Hasher::new();
        let named = match &rule {
            Some(rule) => rule.named(),
            None => Vec::new(),
        };
        // The relays a question compares candidates with decide the page as much as the candidates.
        for input in named {
            let definition = input
                .to_canonical_plexus()
                .inspect_err(|error| {
                    nervix_recovery::Reported::reported(
                        Err::<(), _>(error),
                        "resolve configured choices",
                    )
                })
                .map_err(|_| ChoiceStatus::LookupFailed)?;
            hash_choice_text(&mut digest, &definition);
        }
        let mut choices = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            hash_choice_text(&mut digest, &candidate.definition);
            choices.push(candidate.choice);
        }
        Ok(ResolvedChoices {
            choices,
            content_digest: digest.finalize().to_hex().to_string(),
        })
    }

    /// The runtime nodes a placement rule may name, exactly as the placement owner decides them,
    /// so a member the form offers is one the rule's validation accepts.
    ///
    /// Non-security BLAKE3: checks member-page freshness; it does not authorize candidates.
    fn placement_members(&self, search: &str) -> Result<ResolvedChoices, ChoiceStatus> {
        let mut digest = blake3::Hasher::new();
        let mut choices = Vec::new();
        // The owner lists each member once, ordered by name, which is the order of the labels.
        for member in placement_members(self.models.models()) {
            let model = self
                .models
                .get(&member)
                .verified("the placement owner listed this member from the same model index");
            let detail = member.kind.keyword_phrase().to_string();
            let candidate =
                ModelCandidate::new(member, detail, "Runtime node", model.to_canonical_plexus())?;
            if !candidate.matches(search) {
                continue;
            }
            hash_choice_text(&mut digest, &candidate.definition);
            choices.push(candidate.choice);
        }
        Ok(ResolvedChoices {
            choices,
            content_digest: digest.finalize().to_hex().to_string(),
        })
    }

    /// Non-security BLAKE3: checks catalog-page freshness; authentication is separate.
    fn resources(&self, search: &str) -> Result<ResolvedChoices, ChoiceStatus> {
        let mut names = BTreeSet::new();
        for counter in &self.resources.next_version_by_resource {
            if counter.domain == self.domain {
                names.insert(counter.identifier.clone());
            }
        }
        for queued in &self.queued_resources {
            names.insert(queued.clone());
        }
        let mut choices = Vec::new();
        let mut digest = blake3::Hasher::new();
        for name in names {
            if !name.as_str().to_lowercase().contains(search) {
                continue;
            }
            hash_choice_text(&mut digest, name.as_str());
            let completed_versions = self
                .resources
                .uploads
                .completed_versions_of(&self.domain, &name)
                .count();
            hash_choice_text(&mut digest, &completed_versions.to_string());
            choices.push(Choice {
                value: ChoiceValue::Resource(name.clone()),
                presentation: ChoicePresentation {
                    label: name.to_string(),
                    detail: Some(format!("{completed_versions} completed versions")),
                    group: Some("Resource".to_string()),
                },
            });
        }
        Ok(ResolvedChoices {
            choices,
            content_digest: digest.finalize().to_hex().to_string(),
        })
    }

    /// Non-security BLAKE3: checks version-page freshness inside the selected resource catalog.
    fn completed_versions(
        &self,
        resource: &ResourceName,
        search: &str,
    ) -> Result<ResolvedChoices, ChoiceStatus> {
        let in_catalog = self
            .resources
            .next_version_by_resource
            .binary_search_by(|counter| {
                counter
                    .domain
                    .cmp(&self.domain)
                    .then(counter.identifier.cmp(resource))
            })
            .is_ok();
        let staged = self.queued_resources.contains(resource);
        if !in_catalog && !staged {
            return Err(ChoiceStatus::MissingContext);
        }
        let versions = self
            .resources
            .uploads
            .completed_versions_of(&self.domain, resource)
            .map(|id| id.version)
            .collect::<Vec<_>>();
        let mut choices = Vec::new();
        if !versions.is_empty() && "latest".contains(search) {
            choices.push(Choice {
                value: ChoiceValue::ResourceVersion(RequestedResourceVersion::Latest),
                presentation: ChoicePresentation {
                    label: "LATEST".to_string(),
                    detail: Some(
                        "Highest completed version when the statement is applied".to_string(),
                    ),
                    group: Some("Resource version".to_string()),
                },
            });
        }
        for version in versions {
            if !version.to_string().contains(search) {
                continue;
            }
            choices.push(Choice {
                value: ChoiceValue::ResourceVersion(RequestedResourceVersion::Number(version)),
                presentation: ChoicePresentation {
                    label: version.to_string(),
                    detail: Some("Completed version".to_string()),
                    group: Some("Resource version".to_string()),
                },
            });
        }
        let mut digest = blake3::Hasher::new();
        hash_choice_text(&mut digest, resource.as_str());
        for choice in &choices {
            hash_choice_text(&mut digest, &choice.presentation.label);
        }
        Ok(ResolvedChoices {
            choices,
            content_digest: digest.finalize().to_hex().to_string(),
        })
    }

    /// Non-security BLAKE3: checks relay/schema-page freshness, not access permission.
    fn relay_fields(&self, relay: &NodeRef, search: &str) -> Result<ResolvedChoices, ChoiceStatus> {
        // A relay dropped since the form selected it no longer gives the question its context.
        let Some(Model::Relay(relay)) = self.models.get(relay) else {
            return Err(ChoiceStatus::MissingContext);
        };
        let schema = NodeRef::new(ModelKind::Schema, &relay.schema);
        // A relay staged in a transaction can name a schema its prefix does not declare, and then
        // there are no fields to read.
        let Some(Model::Schema(schema)) = self.models.get(&schema) else {
            return Err(ChoiceStatus::LookupFailed);
        };
        // Every configured Model renders; one that cannot is a lookup that failed.
        let relay_definition = relay
            .to_canonical_plexus()
            .inspect_err(|error| {
                nervix_recovery::Reported::reported(
                    Err::<(), _>(error),
                    "resolve configured choices",
                )
            })
            .map_err(|_| ChoiceStatus::LookupFailed)?;
        let schema_definition = schema
            .to_canonical_plexus()
            .inspect_err(|error| {
                nervix_recovery::Reported::reported(
                    Err::<(), _>(error),
                    "resolve configured choices",
                )
            })
            .map_err(|_| ChoiceStatus::LookupFailed)?;
        let mut digest = blake3::Hasher::new();
        hash_choice_text(&mut digest, &relay_definition);
        hash_choice_text(&mut digest, &schema_definition);
        let mut choices = Vec::new();
        for field in &schema.fields {
            let choice = Self::field_choice(field, "Relay field");
            if choice.presentation.label.to_lowercase().contains(search) {
                choices.push(choice);
            }
        }
        Ok(ResolvedChoices {
            choices,
            content_digest: digest.finalize().to_hex().to_string(),
        })
    }

    /// Non-security BLAKE3: checks codec/schema-page freshness, not access permission.
    fn codec_fields(&self, codec: &NodeRef, search: &str) -> Result<ResolvedChoices, ChoiceStatus> {
        let reference = self.models.get(codec).ok_or(ChoiceStatus::MissingContext)?;
        let (schema_name, label) = match reference {
            Model::Codec(codec) => (&codec.schema, "Codec field"),
            Model::Schema(schema) => (&schema.name, "Schema field"),
            _ => return Err(ChoiceStatus::MissingContext),
        };
        let schema_ref = NodeRef::new(ModelKind::Schema, schema_name);
        let Some(Model::Schema(schema)) = self.models.get(&schema_ref) else {
            return Err(ChoiceStatus::LookupFailed);
        };
        let codec_definition = reference
            .to_canonical_plexus()
            .inspect_err(|error| {
                nervix_recovery::Reported::reported(
                    Err::<(), _>(error),
                    "resolve configured choices",
                )
            })
            .map_err(|_| ChoiceStatus::LookupFailed)?;
        let schema_definition = schema
            .to_canonical_plexus()
            .inspect_err(|error| {
                nervix_recovery::Reported::reported(
                    Err::<(), _>(error),
                    "resolve configured choices",
                )
            })
            .map_err(|_| ChoiceStatus::LookupFailed)?;
        let mut digest = blake3::Hasher::new();
        hash_choice_text(&mut digest, &codec_definition);
        hash_choice_text(&mut digest, &schema_definition);
        let choices = schema
            .fields
            .iter()
            .map(|field| Self::field_choice(field, label))
            .filter(|choice| choice.presentation.label.to_lowercase().contains(search))
            .collect();
        Ok(ResolvedChoices {
            choices,
            content_digest: digest.finalize().to_hex().to_string(),
        })
    }

    /// Non-security BLAKE3: checks branch/schema-page freshness, not access permission.
    fn branch_fields(
        &self,
        parametrizer: &NodeRef,
        search: &str,
    ) -> Result<ResolvedChoices, ChoiceStatus> {
        let Some(Model::Parametrizer(parametrizer)) = self.models.get(parametrizer) else {
            return Err(ChoiceStatus::MissingContext);
        };
        let schema_ref = NodeRef::new(ModelKind::Schema, &parametrizer.schema);
        let Some(Model::Schema(schema)) = self.models.get(&schema_ref) else {
            return Err(ChoiceStatus::LookupFailed);
        };
        let mut digest = blake3::Hasher::new();
        hash_choice_text(
            &mut digest,
            &parametrizer
                .to_canonical_plexus()
                .inspect_err(|error| {
                    nervix_recovery::Reported::reported(
                        Err::<(), _>(error),
                        "resolve configured choices",
                    )
                })
                .map_err(|_| ChoiceStatus::LookupFailed)?,
        );
        hash_choice_text(
            &mut digest,
            &schema
                .to_canonical_plexus()
                .inspect_err(|error| {
                    nervix_recovery::Reported::reported(
                        Err::<(), _>(error),
                        "resolve configured choices",
                    )
                })
                .map_err(|_| ChoiceStatus::LookupFailed)?,
        );
        let choices = schema
            .fields
            .iter()
            .map(|field| Self::field_choice(field, "Branch field"))
            .filter(|choice| choice.presentation.label.to_lowercase().contains(search))
            .collect();
        Ok(ResolvedChoices {
            choices,
            content_digest: digest.finalize().to_hex().to_string(),
        })
    }

    /// A field offered by name, presented with its exact type and modifiers as its schema declares
    /// them.
    fn field_choice(field: &SchemaField, group: &str) -> Choice {
        let mut detail = field.ty.to_string();
        if field.optional {
            detail.push_str(" OPTIONAL");
        }
        if field.sensitive {
            detail.push_str(" SENSITIVE");
        }
        Choice {
            value: ChoiceValue::Field(field.name.clone()),
            presentation: ChoicePresentation {
                label: field.name.to_string(),
                detail: Some(detail),
                group: Some(group.to_string()),
            },
        }
    }
}

/// One offered model and the canonical definition behind it.
struct ModelCandidate {
    choice: Choice,
    definition: String,
}

impl ModelCandidate {
    /// A model offered by its name, with the definition that renders it. Every configured Model
    /// renders; one that cannot is a lookup that failed.
    fn new(
        node: NodeRef,
        detail: String,
        group: &str,
        definition: error_stack::Result<String, CanonicalPlexusError>,
    ) -> Result<Self, ChoiceStatus> {
        let definition = definition
            .inspect_err(|error| {
                nervix_recovery::Reported::reported(
                    Err::<(), _>(error),
                    "resolve configured choices",
                )
            })
            .map_err(|_| ChoiceStatus::LookupFailed)?;
        Ok(Self {
            choice: Choice {
                presentation: ChoicePresentation {
                    label: node.identifier.to_string(),
                    detail: Some(detail),
                    group: Some(group.to_string()),
                },
                value: ChoiceValue::Model(node),
            },
            definition,
        })
    }

    fn schema(schema: &CreateSchema) -> Result<Self, ChoiceStatus> {
        let detail = format!("{} fields", schema.fields.len());
        let node = NodeRef::new(ModelKind::Schema, &schema.name);
        Self::new(node, detail, "Schema", schema.to_canonical_plexus())
    }

    fn parametrizer(parametrizer: &CreateParametrizer) -> Result<Self, ChoiceStatus> {
        let detail = format!(
            "key schema {} · TTL {} · at most {} branches",
            parametrizer.schema, parametrizer.ttl, parametrizer.max_branches
        );
        let node = NodeRef::new(ModelKind::Parametrizer, &parametrizer.name);
        Self::new(
            node,
            detail,
            "Parametrizer",
            parametrizer.to_canonical_plexus(),
        )
    }

    /// A codec offered to a clause that uses it in `direction`, with the schema of the records it
    /// decodes into or encodes.
    fn directed_codec(
        direction: CodecDirection,
        codec: &Model<RequestedResourceVersion>,
        schema: &SchemaName,
    ) -> Result<Self, ChoiceStatus> {
        let (detail, group) = match direction {
            CodecDirection::Decoding => (format!("decodes into schema {schema}"), "Decoding codec"),
            CodecDirection::Encoding => (format!("encodes schema {schema}"), "Encoding codec"),
        };
        Self::new(codec.node_ref(), detail, group, codec.to_canonical_plexus())
    }

    fn relay(relay: &CreateRelay) -> Result<Self, ChoiceStatus> {
        let parametrization = match &relay.parametrization {
            RelayParametrization::Unparametrized => "unparametrized".to_string(),
            RelayParametrization::ParametrizedBy { parametrizer } => {
                format!("parametrized by {parametrizer}")
            }
        };
        let mut detail = format!("schema {} · {parametrization}", relay.schema);
        if relay.materialized_state.is_some() {
            detail.push_str(" · materialized");
        }
        let node = NodeRef::new(ModelKind::Relay, &relay.name);
        Self::new(node, detail, "Relay", relay.to_canonical_plexus())
    }

    fn matches(&self, search: &str) -> bool {
        self.choice
            .presentation
            .label
            .to_lowercase()
            .contains(search)
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_client_wire::{
        ChoiceLookupRequest, ChoiceSelection, ChoiceStatus, ChoiceTarget, ChoiceValue,
    };
    use nervix_models::{
        AvroType, CodecDirection, CodecName, CodecWireFormat, CreateCodec, CreateParametrizer,
        CreateRelay, CreateSchema, CreateSignalingProtocol, CreateVhost, CreateWireSchema,
        DomainName, FieldName, HttpIngestorEntity, JsonType, KafkaIngestorEntity,
        MaterializedRelayState, Model, ModelKind, ModelName, NodeRef, ParametrizerName,
        ParseAsType, RelayName, RelayParametrization, RelayQuestion, RequestedResourceVersion,
        ResourceName, ResourceUpload, ResourceUploadIdentity, ResourceUploadKey,
        ResourceUploadState, ResourceUploads, ResourceVersionCounter, ResourceVersionStatus,
        SchemaField, SchemaName, SignalingProtocolName, SignalingProtocolOnConnect, SignalingStep,
        SignalingWireFormat, UserName, VhostName, WebsocketsIngestorEntity, WireSchemaField,
        WireSchemaName, WireSchemaStrictness,
    };
    use sorted_vec::SortedVec;

    use super::{ConfiguredChoices, ConfiguredQuery, ConfiguredQuestion};

    fn field(name: &str, ty: ParseAsType, optional: bool, sensitive: bool) -> SchemaField {
        SchemaField {
            name: FieldName::parse(name).assured("the test field names are valid"),
            ty,
            optional,
            sensitive,
        }
    }

    fn schema(name: &str, fields: Vec<SchemaField>) -> Model<RequestedResourceVersion> {
        Model::Schema(CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse(name).assured("the test schema names are valid"),
            fields,
        })
    }

    fn relay(
        name: &str,
        schema: &str,
        parametrization: RelayParametrization,
        materialized_state: Option<MaterializedRelayState>,
    ) -> Model<RequestedResourceVersion> {
        Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: RelayName::parse(name).assured("the test relay names are valid"),
            schema: SchemaName::parse(schema).assured("the test schema names are valid"),
            buffer: NonZeroUsize::MIN,
            parametrization,
            materialized_state,
        })
    }

    fn parametrizer(name: &str, max_branches: NonZeroU64) -> Model<RequestedResourceVersion> {
        Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: ParametrizerName::parse(name).assured("the test parametrizer names are valid"),
            schema: SchemaName::parse("tenant_key").assured("the test schema name is valid"),
            ttl: "5m".to_string(),
            partitions: nervix_models::ParametrizerPartitions::ONE,
            max_branches,
        })
    }

    fn configuration() -> ConfiguredChoices {
        let tenant =
            ParametrizerName::parse("by_tenant").assured("the test parametrizer name is valid");
        ConfiguredChoices::new(
            domain(),
            vec![
                schema(
                    "tenant_key",
                    vec![field("tenant", ParseAsType::String, false, false)],
                ),
                schema(
                    "order_record",
                    vec![
                        field("tenant", ParseAsType::String, false, false),
                        field("amount", ParseAsType::I64, true, true),
                        field("placed_at", ParseAsType::Datetime, false, false),
                    ],
                ),
                parametrizer("by_tenant", nonzero_ext::nonzero!(1024u64)),
                parametrizer("bounded_tenants", nonzero_ext::nonzero!(3u64)),
                relay(
                    "orders",
                    "order_record",
                    RelayParametrization::parametrized_by(tenant),
                    Some(MaterializedRelayState::LastByTimestamp),
                ),
                relay(
                    "audit",
                    "order_record",
                    RelayParametrization::unparametrized(),
                    None,
                ),
                relay(
                    "dangling",
                    "missing_record",
                    RelayParametrization::unparametrized(),
                    None,
                ),
            ],
            ResourceVersionStatus::default(),
            Vec::new(),
        )
    }

    fn domain() -> DomainName {
        DomainName::parse("tenant").assured("the test domain name is valid")
    }

    fn relay_node(name: &str) -> NodeRef {
        NodeRef::new(
            ModelKind::Relay,
            ModelName::parse(name).assured("the test relay names are valid"),
        )
    }

    fn relay_name(name: &str) -> RelayName {
        RelayName::parse(name).assured("the test relay names are valid")
    }

    fn relay_names(names: &[&str]) -> Vec<RelayName> {
        let mut relays = Vec::with_capacity(names.len());
        for name in names {
            relays.push(relay_name(name));
        }
        relays
    }

    fn labels(question: &ConfiguredQuestion, search: &str) -> Vec<String> {
        configuration()
            .resolve(question, search)
            .assured("the test configuration answers every listed question")
            .choices
            .into_iter()
            .map(|choice| choice.presentation.label)
            .collect()
    }

    #[test]
    fn ingestor_questions_keep_source_kind_branch_and_field_dependencies_typed() {
        use nervix_models::IngestorEntityKind;

        let in_domain = vec![ChoiceSelection {
            value: ChoiceValue::Domain(domain()),
        }];
        for kind in IngestorEntityKind::modeled() {
            let request = ChoiceLookupRequest::new(
                ChoiceTarget::for_ingest_source(kind),
                in_domain.clone(),
                String::new(),
            );
            assert_eq!(
                ConfiguredQuery::of(&request).map(|query| query.question),
                Some(ConfiguredQuestion::IngestorEntity(kind)),
            );
        }
        assert_eq!(
            labels(
                &ConfiguredQuestion::CompatibleRelays(RelayQuestion::OnParametrization(None)),
                ""
            ),
            ["audit", "dangling"]
        );
        let parametrizer = ParametrizerName::parse("by_tenant").assured("valid branch");
        assert_eq!(
            labels(
                &ConfiguredQuestion::CompatibleRelays(RelayQuestion::OnParametrization(Some(
                    parametrizer.clone()
                ))),
                ""
            ),
            ["orders"]
        );
        let parametrizer_ref = NodeRef::new(ModelKind::Parametrizer, &parametrizer);
        assert_eq!(
            labels(
                &ConfiguredQuestion::BranchFields(parametrizer_ref.clone()),
                ""
            ),
            ["tenant"]
        );
        let parametrized = ChoiceLookupRequest::new(
            ChoiceTarget::IngestParametrizedRelay,
            vec![
                ChoiceSelection {
                    value: ChoiceValue::Domain(domain()),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(parametrizer_ref.clone()),
                },
            ],
            String::new(),
        );
        assert_eq!(
            ConfiguredQuery::of(&parametrized).map(|query| query.question),
            Some(ConfiguredQuestion::CompatibleRelays(
                RelayQuestion::OnParametrization(Some(parametrizer))
            )),
        );
        let key_fields = ChoiceLookupRequest::new(
            ChoiceTarget::BranchField,
            parametrized.dependencies().to_vec(),
            String::new(),
        );
        assert_eq!(
            ConfiguredQuery::of(&key_fields).map(|query| query.question),
            Some(ConfiguredQuestion::BranchFields(parametrizer_ref)),
        );
    }

    #[test]
    fn processor_questions_filter_exact_input_contracts_and_materialized_state() {
        let tenant = ParametrizerName::parse("by_tenant").assured("valid branch");
        let models = vec![
            schema(
                "order_record",
                vec![field("tenant", ParseAsType::String, false, false)],
            ),
            schema(
                "other_record",
                vec![field("tenant", ParseAsType::String, false, false)],
            ),
            parametrizer("by_tenant", nonzero_ext::nonzero!(1024u64)),
            relay(
                "input",
                "order_record",
                RelayParametrization::parametrized_by(tenant.clone()),
                None,
            ),
            relay(
                "same_contract",
                "order_record",
                RelayParametrization::parametrized_by(tenant.clone()),
                None,
            ),
            relay(
                "other_schema",
                "other_record",
                RelayParametrization::parametrized_by(tenant.clone()),
                None,
            ),
            relay(
                "other_branch",
                "order_record",
                RelayParametrization::unparametrized(),
                None,
            ),
            relay(
                "state",
                "other_record",
                RelayParametrization::parametrized_by(tenant.clone()),
                Some(MaterializedRelayState::LastByTimestamp),
            ),
            relay(
                "unparametrized_state",
                "other_record",
                RelayParametrization::unparametrized(),
                Some(MaterializedRelayState::LastByTimestamp),
            ),
        ];
        let configured = ConfiguredChoices::new(
            domain(),
            models,
            ResourceVersionStatus::default(),
            Vec::new(),
        );
        let input = relay_node("input");
        let cases = [
            (
                ChoiceTarget::ProcessorCompatibleInputRelay,
                ConfiguredQuestion::CompatibleRelays(RelayQuestion::ProcessorInput {
                    first: relay_name("input"),
                }),
                vec!["input", "same_contract"],
            ),
            (
                ChoiceTarget::ProcessorInputParametrizationRelay,
                ConfiguredQuestion::CompatibleRelays(RelayQuestion::ProcessorParametrization {
                    source: relay_name("input"),
                }),
                vec!["input", "other_schema", "same_contract", "state"],
            ),
            (
                ChoiceTarget::ProcessorMaterializedRelay,
                ConfiguredQuestion::CompatibleRelays(RelayQuestion::ProcessorState {
                    first: relay_name("input"),
                }),
                vec!["state"],
            ),
        ];
        for (target, question, expected) in cases {
            let request = ChoiceLookupRequest::new(
                target,
                vec![
                    ChoiceSelection {
                        value: ChoiceValue::Domain(domain()),
                    },
                    ChoiceSelection {
                        value: ChoiceValue::Model(input.clone()),
                    },
                ],
                String::new(),
            );
            assert_eq!(
                ConfiguredQuery::of(&request).map(|query| query.question),
                Some(question.clone())
            );
            let actual: Vec<_> = configured
                .resolve(&question, "")
                .assured("valid processor question")
                .choices
                .into_iter()
                .map(|choice| choice.presentation.label)
                .collect();
            assert_eq!(actual, expected);
        }
        let missing = configured.resolve(
            &ConfiguredQuestion::CompatibleRelays(RelayQuestion::ProcessorInput {
                first: relay_name("missing"),
            }),
            "",
        );
        assert!(matches!(missing, Err(ChoiceStatus::MissingContext)));
    }

    #[test]
    fn generator_questions_offer_materialized_relays_on_exactly_the_generator_branch() {
        let tenant = ParametrizerName::parse("by_tenant").assured("valid branch");
        let region = ParametrizerName::parse("by_region").assured("valid branch");
        let models = vec![
            schema(
                "notification",
                vec![field("tenant", ParseAsType::String, false, false)],
            ),
            parametrizer("by_tenant", nonzero_ext::nonzero!(1024u64)),
            parametrizer("by_region", nonzero_ext::nonzero!(1024u64)),
            relay(
                "tenant_state",
                "notification",
                RelayParametrization::parametrized_by(tenant.clone()),
                Some(MaterializedRelayState::LastByTimestamp),
            ),
            relay(
                "tenant_plain",
                "notification",
                RelayParametrization::parametrized_by(tenant.clone()),
                None,
            ),
            relay(
                "region_state",
                "notification",
                RelayParametrization::parametrized_by(region),
                Some(MaterializedRelayState::LastByTimestamp),
            ),
            relay(
                "flat_state",
                "notification",
                RelayParametrization::unparametrized(),
                Some(MaterializedRelayState::LastByTimestamp),
            ),
            relay(
                "flat_plain",
                "notification",
                RelayParametrization::unparametrized(),
                None,
            ),
        ];
        let configured = ConfiguredChoices::new(
            domain(),
            models,
            ResourceVersionStatus::default(),
            Vec::new(),
        );
        let parametrizer_ref = NodeRef::new(ModelKind::Parametrizer, &tenant);
        /// One generator lookup: the dependencies it sends, the question they ask, and the relays
        /// that question offers.
        struct Case {
            dependencies: Vec<ChoiceSelection>,
            question: ConfiguredQuestion,
            relays: Vec<&'static str>,
        }
        let cases = [
            Case {
                dependencies: vec![ChoiceSelection {
                    value: ChoiceValue::Domain(domain()),
                }],
                question: ConfiguredQuestion::CompatibleRelays(
                    RelayQuestion::MaterializedOnParametrization(None),
                ),
                relays: vec!["flat_state"],
            },
            Case {
                dependencies: vec![
                    ChoiceSelection {
                        value: ChoiceValue::Domain(domain()),
                    },
                    ChoiceSelection {
                        value: ChoiceValue::Model(parametrizer_ref.clone()),
                    },
                ],
                question: ConfiguredQuestion::CompatibleRelays(
                    RelayQuestion::MaterializedOnParametrization(Some(tenant.clone())),
                ),
                relays: vec!["tenant_state"],
            },
        ];
        for case in cases {
            let request = ChoiceLookupRequest::new(
                ChoiceTarget::GeneratorMaterializedRelay,
                case.dependencies,
                String::new(),
            );
            assert_eq!(
                ConfiguredQuery::of(&request).map(|query| query.question),
                Some(case.question.clone())
            );
            let actual: Vec<_> = configured
                .resolve(&case.question, "")
                .assured("valid generator question")
                .choices
                .into_iter()
                .map(|choice| choice.presentation.label)
                .collect();
            assert_eq!(actual, case.relays);
        }
        // A relay reference is no generator parametrization.
        let relay_dependency = ChoiceLookupRequest::new(
            ChoiceTarget::GeneratorMaterializedRelay,
            vec![
                ChoiceSelection {
                    value: ChoiceValue::Domain(domain()),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(relay_node("tenant_state")),
                },
            ],
            String::new(),
        );
        assert!(ConfiguredQuery::of(&relay_dependency).is_none());
    }

    #[test]
    fn ingestor_source_and_codec_choices_offer_only_matching_capabilities() {
        use nervix_models::{
            ClientName, CodecJaqFormat, CodecJaqTransformations, CreateClientHttp,
            CreateClientKafka, CreateEndpoint, EndpointName, IngestorEntityKind,
        };

        let models = vec![
            Model::ClientHttp(CreateClientHttp {
                labels: Default::default(),
                max_requests: None,
                name: ClientName::parse("http_input").assured("valid client"),
                mount: None,
                config: Default::default(),
            }),
            Model::ClientKafka(CreateClientKafka {
                labels: Default::default(),
                name: ClientName::parse("kafka_input").assured("valid client"),
                mount: None,
                config: Default::default(),
            }),
            Model::Endpoint(CreateEndpoint {
                labels: Default::default(),
                name: EndpointName::parse("listener").assured("valid endpoint"),
                on_vhost: VhostName::parse("host").assured("valid VHOST"),
                path: "/in".into(),
                kind: nervix_models::EndpointKind::Http,
            }),
            Model::Endpoint(CreateEndpoint {
                labels: Default::default(),
                name: EndpointName::parse("socket").assured("valid endpoint"),
                on_vhost: VhostName::parse("host").assured("valid VHOST"),
                path: "/ws".into(),
                kind: nervix_models::EndpointKind::Websockets {
                    signaling_protocol: None,
                },
            }),
            Model::Codec(CreateCodec {
                labels: Default::default(),
                name: CodecName::parse("decode").assured("valid codec"),
                wire_format: CodecWireFormat::JaqNative {
                    format: CodecJaqFormat::Json,
                    transformations: CodecJaqTransformations {
                        on_ingestion: Some(".".into()),
                        ..CodecJaqTransformations::default()
                    },
                },
                schema: SchemaName::parse("records").assured("valid schema"),
                encoding_rules: Vec::new(),
            }),
            Model::Codec(CreateCodec {
                labels: Default::default(),
                name: CodecName::parse("encode_only").assured("valid codec"),
                wire_format: CodecWireFormat::JaqNative {
                    format: CodecJaqFormat::Json,
                    transformations: CodecJaqTransformations {
                        on_emitting: Some(".".into()),
                        ..CodecJaqTransformations::default()
                    },
                },
                schema: SchemaName::parse("records").assured("valid schema"),
                encoding_rules: Vec::new(),
            }),
        ];
        let choices = ConfiguredChoices::new(
            domain(),
            models,
            ResourceVersionStatus::default(),
            Vec::new(),
        );
        let labels = |question| {
            choices
                .resolve(&question, "")
                .assured("configured choices resolve")
                .choices
                .into_iter()
                .map(|choice| choice.presentation.label)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            labels(ConfiguredQuestion::IngestorEntity(
                IngestorEntityKind::Http(HttpIngestorEntity::Request)
            )),
            ["http_input"]
        );
        assert_eq!(
            labels(ConfiguredQuestion::IngestorEntity(
                IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic)
            )),
            ["kafka_input"]
        );
        assert_eq!(
            labels(ConfiguredQuestion::IngestorEntity(
                IngestorEntityKind::Http(HttpIngestorEntity::Endpoint)
            )),
            ["listener"]
        );
        assert_eq!(
            labels(ConfiguredQuestion::IngestorEntity(
                IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Endpoint)
            )),
            ["socket"]
        );
        assert_eq!(
            labels(ConfiguredQuestion::DirectedCodecs(CodecDirection::Decoding)),
            ["decode"]
        );
    }

    #[test]
    fn a_configured_question_needs_exactly_the_typed_dependencies_of_its_target() {
        let in_domain = vec![ChoiceSelection {
            value: ChoiceValue::Domain(domain()),
        }];
        for (target, question) in [
            (ChoiceTarget::Schema, ConfiguredQuestion::Schemas),
            (
                ChoiceTarget::Parametrizer,
                ConfiguredQuestion::Parametrizers,
            ),
            (ChoiceTarget::Relay, ConfiguredQuestion::Relays),
            (
                ChoiceTarget::PlacementMember,
                ConfiguredQuestion::PlacementMembers,
            ),
        ] {
            let request = ChoiceLookupRequest::new(target, in_domain.clone(), String::new());
            let query = ConfiguredQuery::of(&request).assured("a domain is the only dependency");
            assert_eq!(query.domain, &domain());
            assert_eq!(query.question, question);
            let bare = ChoiceLookupRequest::new(target, Vec::new(), String::new());
            assert_eq!(ConfiguredQuery::of(&bare), None);
        }

        let with_relay = |node: NodeRef| {
            ChoiceLookupRequest::new(
                ChoiceTarget::RelayField,
                vec![
                    ChoiceSelection {
                        value: ChoiceValue::Domain(domain()),
                    },
                    ChoiceSelection {
                        value: ChoiceValue::Model(node),
                    },
                ],
                String::new(),
            )
        };
        let request = with_relay(relay_node("orders"));
        assert_eq!(
            ConfiguredQuery::of(&request)
                .assured("a domain and then a relay are the field dependencies")
                .question,
            ConfiguredQuestion::RelayFields(relay_node("orders"))
        );
        let schema_node = NodeRef::new(
            ModelKind::Schema,
            ModelName::parse("order_record").assured("valid model name"),
        );
        assert_eq!(ConfiguredQuery::of(&with_relay(schema_node)), None);
        let domain_only =
            ChoiceLookupRequest::new(ChoiceTarget::RelayField, in_domain.clone(), String::new());
        assert_eq!(ConfiguredQuery::of(&domain_only), None);
        let enumerated = ChoiceLookupRequest::new(ChoiceTarget::DomainPace, in_domain, "".into());
        assert_eq!(ConfiguredQuery::of(&enumerated), None);
    }

    #[test]
    fn placement_members_offer_the_eligible_runtime_nodes_with_their_kind() {
        assert_eq!(
            labels(&ConfiguredQuestion::PlacementMembers, ""),
            ["audit", "dangling", "orders"],
            "relays are runtime nodes, while schemas and parametrizers are not"
        );
        assert_eq!(
            labels(&ConfiguredQuestion::PlacementMembers, "ORD"),
            ["orders"]
        );
        let members = configuration()
            .resolve(&ConfiguredQuestion::PlacementMembers, "")
            .assured("placement members resolve");
        let orders = &members.choices[2];
        assert_eq!(orders.value, ChoiceValue::Model(relay_node("orders")));
        assert_eq!(orders.presentation.detail.as_deref(), Some("RELAY"));
        assert_eq!(orders.presentation.group.as_deref(), Some("Runtime node"));
        let searched = configuration()
            .resolve(&ConfiguredQuestion::PlacementMembers, "ord")
            .assured("placement members resolve");
        assert_ne!(
            members.content_digest, searched.content_digest,
            "a page binds the definitions of exactly the members it offers"
        );
    }

    #[test]
    fn models_of_each_kind_are_ordered_searched_and_described() {
        assert_eq!(
            labels(&ConfiguredQuestion::Schemas, ""),
            ["order_record", "tenant_key"]
        );
        assert_eq!(
            labels(&ConfiguredQuestion::Parametrizers, ""),
            ["bounded_tenants", "by_tenant"]
        );
        assert_eq!(
            labels(&ConfiguredQuestion::Relays, ""),
            ["audit", "dangling", "orders"]
        );
        assert_eq!(labels(&ConfiguredQuestion::Relays, "ORD"), ["orders"]);
        assert!(labels(&ConfiguredQuestion::Parametrizers, "nothing").is_empty());

        let relays = configuration()
            .resolve(&ConfiguredQuestion::Relays, "")
            .assured("relays resolve");
        let orders = &relays.choices[2];
        assert_eq!(orders.value, ChoiceValue::Model(relay_node("orders")));
        assert_eq!(
            orders.presentation.detail.as_deref(),
            Some("schema order_record · parametrized by by_tenant · materialized")
        );
        assert_eq!(
            relays.choices[0].presentation.detail.as_deref(),
            Some("schema order_record · unparametrized")
        );
        let parametrizers = configuration()
            .resolve(&ConfiguredQuestion::Parametrizers, "")
            .assured("parametrizers resolve");
        assert_eq!(
            parametrizers.choices[0].presentation.detail.as_deref(),
            Some("key schema tenant_key · TTL 5m · at most 3 branches")
        );
        let schemas = configuration()
            .resolve(&ConfiguredQuestion::Schemas, "")
            .assured("schemas resolve");
        assert_eq!(
            schemas.choices[0].presentation.detail.as_deref(),
            Some("3 fields")
        );
    }

    #[test]
    fn codec_and_its_output_fields_use_the_same_domain_snapshot() {
        let domain = domain();
        let schema = CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("lookup_entry").assured("valid schema"),
            fields: vec![
                SchemaField {
                    name: FieldName::parse("id").assured("valid field"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                },
                SchemaField {
                    name: FieldName::parse("value").assured("valid field"),
                    ty: ParseAsType::I64,
                    optional: true,
                    sensitive: true,
                },
            ],
        };
        let codec = CreateCodec::<RequestedResourceVersion> {
            labels: Default::default(),
            name: CodecName::parse("lookup_codec").assured("valid codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: WireSchemaName::parse("lookup_wire").assured("valid wire schema"),
            },
            schema: schema.name.clone(),
            encoding_rules: Vec::new(),
        };
        let codec_ref = NodeRef::new(ModelKind::Codec, &codec.name);
        let configured = ConfiguredChoices::new(
            domain.clone(),
            vec![Model::Schema(schema), Model::Codec(codec)],
            ResourceVersionStatus::default(),
            Vec::new(),
        );
        let codec_request = ChoiceLookupRequest::new(
            ChoiceTarget::Codec,
            vec![ChoiceSelection {
                value: ChoiceValue::Domain(domain.clone()),
            }],
            String::new(),
        );
        let codec_query = ConfiguredQuery::of(&codec_request).assured("codec asks in one domain");
        let codecs = configured
            .resolve(&codec_query.question, "LOOKUP")
            .assured("codec resolves");
        assert_eq!(codecs.choices.len(), 1);
        assert_eq!(
            codecs.choices[0].value,
            ChoiceValue::Model(codec_ref.clone())
        );
        let fields_request = ChoiceLookupRequest::new(
            ChoiceTarget::CodecField,
            vec![
                ChoiceSelection {
                    value: ChoiceValue::Domain(domain.clone()),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(codec_ref.clone()),
                },
            ],
            String::new(),
        );
        let fields_query = ConfiguredQuery::of(&fields_request)
            .assured("codec fields require domain and typed codec");
        let fields = configured
            .resolve(&fields_query.question, "")
            .assured("codec output schema resolves");
        assert_eq!(fields.choices[0].presentation.label, "id");
        assert_eq!(
            fields.choices[1].presentation.detail.as_deref(),
            Some("I64 OPTIONAL SENSITIVE")
        );
        assert_eq!(
            configured
                .resolve(
                    &ConfiguredQuestion::CodecFields(NodeRef::new(
                        ModelKind::Codec,
                        ModelName::parse("missing").assured("valid name"),
                    )),
                    ""
                )
                .err(),
            Some(ChoiceStatus::MissingContext)
        );
        let wrong_kind = ChoiceLookupRequest::new(
            ChoiceTarget::CodecField,
            vec![
                ChoiceSelection {
                    value: ChoiceValue::Domain(domain),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(NodeRef::new(
                        ModelKind::Relay,
                        ModelName::parse("lookup_codec").assured("valid name"),
                    )),
                },
            ],
            String::new(),
        );
        assert_eq!(ConfiguredQuery::of(&wrong_kind), None);
    }

    #[test]
    fn vhost_and_signaling_choices_use_typed_domain_references() {
        let domain = domain();
        let configured = ConfiguredChoices::new(
            domain.clone(),
            vec![
                Model::Vhost(CreateVhost::<RequestedResourceVersion> {
                    labels: Default::default(),
                    name: VhostName::parse("edge").assured("valid VHOST"),
                    hostnames: vec!["api.example.com".to_string()],
                    tls: None,
                }),
                Model::SignalingProtocol(CreateSignalingProtocol::<RequestedResourceVersion> {
                    labels: Default::default(),
                    name: SignalingProtocolName::parse("handshake").assured("valid protocol"),
                    format: SignalingWireFormat::Json,
                    on_connect: SignalingProtocolOnConnect {
                        accept_data: false,
                        steps: vec![SignalingStep::Send(vec!["{hello: true}".to_string()])],
                        fail_matchers: Vec::new(),
                        timeout: "5s".to_string(),
                    },
                }),
            ],
            ResourceVersionStatus::default(),
            Vec::new(),
        );
        for (target, question, kind, name) in [
            (
                ChoiceTarget::Vhost,
                ConfiguredQuestion::Vhosts,
                ModelKind::Vhost,
                "edge",
            ),
            (
                ChoiceTarget::SignalingProtocol,
                ConfiguredQuestion::SignalingProtocols,
                ModelKind::SignalingProtocol,
                "handshake",
            ),
        ] {
            let request = ChoiceLookupRequest::new(
                target,
                vec![ChoiceSelection {
                    value: ChoiceValue::Domain(domain.clone()),
                }],
                String::new(),
            );
            assert_eq!(
                ConfiguredQuery::of(&request)
                    .assured("domain dependency is typed")
                    .question,
                question
            );
            let choices = configured
                .resolve(&question, "")
                .assured("models resolve")
                .choices;
            assert_eq!(choices.len(), 1);
            assert_eq!(
                choices[0].value,
                ChoiceValue::Model(NodeRef::new(
                    kind,
                    ModelName::parse(name).assured("valid model name"),
                ))
            );
            assert_eq!(choices[0].presentation.label, name);
            assert_eq!(
                ConfiguredQuery::of(&ChoiceLookupRequest::new(target, Vec::new(), String::new())),
                None
            );
        }
    }

    #[test]
    fn relay_fields_keep_their_declared_order_types_and_modifiers() {
        let resolved = configuration()
            .resolve(&ConfiguredQuestion::RelayFields(relay_node("orders")), "")
            .assured("the relay and its schema exist");
        let fields = resolved
            .choices
            .iter()
            .map(|choice| {
                (
                    choice.presentation.label.as_str(),
                    choice.presentation.detail.as_deref(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            fields,
            [
                ("tenant", Some("STRING")),
                ("amount", Some("I64 OPTIONAL SENSITIVE")),
                ("placed_at", Some("DATETIME")),
            ]
        );
        assert_eq!(
            resolved.choices[1].value,
            ChoiceValue::Field(FieldName::parse("amount").assured("valid field name"))
        );
        let searched = configuration()
            .resolve(&ConfiguredQuestion::RelayFields(relay_node("orders")), "AM")
            .assured("the relay and its schema exist");
        assert_eq!(searched.choices.len(), 1);
    }

    #[test]
    fn a_missing_relay_or_schema_is_distinct_from_an_empty_answer() {
        let choices = configuration();
        assert_eq!(
            choices
                .resolve(&ConfiguredQuestion::RelayFields(relay_node("ghost")), "")
                .err(),
            Some(ChoiceStatus::MissingContext)
        );
        assert_eq!(
            choices
                .resolve(&ConfiguredQuestion::RelayFields(relay_node("dangling")), "")
                .err(),
            Some(ChoiceStatus::LookupFailed)
        );
        let empty = choices
            .resolve(
                &ConfiguredQuestion::RelayFields(relay_node("orders")),
                "zzz",
            )
            .assured("no match is an ordinary empty answer");
        assert!(empty.choices.is_empty());
    }

    #[test]
    fn the_content_digest_follows_the_definitions_behind_the_choices() {
        let digest = |models: Vec<Model<RequestedResourceVersion>>, question| {
            ConfiguredChoices::new(
                domain(),
                models,
                ResourceVersionStatus::default(),
                Vec::new(),
            )
            .resolve(&question, "")
            .assured("the test configuration resolves")
            .content_digest
        };
        let definitions = |ty| {
            vec![
                schema("order_record", vec![field("amount", ty, false, false)]),
                relay(
                    "orders",
                    "order_record",
                    RelayParametrization::unparametrized(),
                    None,
                ),
            ]
        };
        let fields = || ConfiguredQuestion::RelayFields(relay_node("orders"));
        assert_eq!(
            digest(definitions(ParseAsType::I64), fields()),
            digest(definitions(ParseAsType::I64), fields())
        );
        assert_ne!(
            digest(definitions(ParseAsType::I64), fields()),
            digest(definitions(ParseAsType::U64), fields())
        );
        assert_ne!(
            digest(definitions(ParseAsType::I64), ConfiguredQuestion::Schemas),
            digest(definitions(ParseAsType::U64), ConfiguredQuestion::Schemas)
        );
    }

    #[test]
    fn exact_wire_schema_queries_do_not_mix_same_named_formats() {
        let name = WireSchemaName::parse("payload_wire").assured("valid wire schema name");
        let models = vec![
            Model::WireJsonSchema(CreateWireSchema {
                labels: Default::default(),
                name: name.clone(),
                strictness: WireSchemaStrictness::Strict,
                fields: vec![WireSchemaField {
                    name: FieldName::parse("message").assured("valid field"),
                    ty: JsonType::String,
                    optional: false,
                }],
            }),
            Model::WireCborSchema(CreateWireSchema {
                labels: Default::default(),
                name: name.clone(),
                strictness: WireSchemaStrictness::Loose,
                fields: vec![WireSchemaField {
                    name: FieldName::parse("message").assured("valid field"),
                    ty: nervix_models::CborType::Text,
                    optional: false,
                }],
            }),
            Model::WireAvroSchema(CreateWireSchema {
                labels: Default::default(),
                name,
                strictness: WireSchemaStrictness::Strict,
                fields: vec![WireSchemaField {
                    name: FieldName::parse("message").assured("valid field"),
                    ty: AvroType::String,
                    optional: false,
                }],
            }),
        ];
        let resolver = ConfiguredChoices::new(
            domain(),
            models,
            ResourceVersionStatus::default(),
            Vec::new(),
        );
        for (target, question, kind) in [
            (
                ChoiceTarget::WireJsonSchema,
                ConfiguredQuestion::WireJsonSchemas,
                ModelKind::WireJsonSchema,
            ),
            (
                ChoiceTarget::WireCborSchema,
                ConfiguredQuestion::WireCborSchemas,
                ModelKind::WireCborSchema,
            ),
            (
                ChoiceTarget::WireAvroSchema,
                ConfiguredQuestion::WireAvroSchemas,
                ModelKind::WireAvroSchema,
            ),
        ] {
            let request = ChoiceLookupRequest::new(
                target,
                vec![ChoiceSelection {
                    value: ChoiceValue::Domain(domain()),
                }],
                String::new(),
            );
            assert_eq!(
                ConfiguredQuery::of(&request)
                    .assured("domain query")
                    .question,
                question
            );
            let choices = resolver
                .resolve(&question, "PAYLOAD")
                .assured("wire schema resolves")
                .choices;
            assert_eq!(choices.len(), 1);
            assert_eq!(
                choices[0].value,
                ChoiceValue::Model(NodeRef::new(
                    kind,
                    ModelName::parse("payload_wire").assured("valid model name")
                ))
            );
        }
    }

    #[test]
    fn resource_choices_include_staged_catalogs_but_only_completed_versions() {
        let resource = ResourceName::parse("proto_bundle").assured("valid resource");
        let key = |identity: &str| {
            ResourceUploadKey::new(
                UserName::parse("operator").assured("valid user"),
                domain(),
                resource.clone(),
                ResourceUploadIdentity::parse(identity).assured("valid upload identity"),
            )
        };
        let resources = ResourceVersionStatus {
            next_version_by_resource: SortedVec::from_unsorted(vec![ResourceVersionCounter {
                domain: domain(),
                identifier: resource.clone(),
                next_version: 4,
            }]),
            uploads: ResourceUploads::try_from_uploads([
                ResourceUpload {
                    key: key("completed"),
                    version: 1,
                    state: ResourceUploadState::Completed {
                        root_checksum: "one".to_string(),
                        outcome_revision: 1,
                    },
                },
                ResourceUpload {
                    key: key("applying"),
                    version: 2,
                    state: ResourceUploadState::Applying {
                        root_checksum: "two".to_string(),
                    },
                },
                ResourceUpload {
                    key: key("failed"),
                    version: 3,
                    state: ResourceUploadState::Failed {
                        root_checksum: "three".to_string(),
                        outcome_revision: 2,
                        reason: "failed".to_string(),
                    },
                },
            ])
            .assured("upload identities are unique"),
            ..ResourceVersionStatus::default()
        };
        let resolver = ConfiguredChoices::new(
            domain(),
            Vec::new(),
            resources,
            vec!["staged_bundle".to_string()],
        );
        let names = resolver
            .resolve(&ConfiguredQuestion::Resources, "bundle")
            .assured("resource query resolves")
            .choices
            .into_iter()
            .map(|choice| choice.presentation.label)
            .collect::<Vec<_>>();
        assert_eq!(names, ["proto_bundle", "staged_bundle"]);
        let versions = resolver
            .resolve(
                &ConfiguredQuestion::CompletedResourceVersions(resource.clone()),
                "",
            )
            .assured("completed version query resolves")
            .choices;
        assert_eq!(
            versions
                .iter()
                .map(|choice| &choice.value)
                .collect::<Vec<_>>(),
            [
                &ChoiceValue::ResourceVersion(RequestedResourceVersion::Latest),
                &ChoiceValue::ResourceVersion(RequestedResourceVersion::Number(1)),
            ]
        );
        assert_eq!(
            resolver
                .resolve(
                    &ConfiguredQuestion::CompletedResourceVersions(resource),
                    "2"
                )
                .assured("unfinished version is filtered")
                .choices
                .len(),
            0
        );
    }

    #[test]
    fn emitter_inputs_share_payload_schema_without_requiring_the_same_branch() {
        assert_eq!(
            labels(
                &ConfiguredQuestion::CompatibleRelays(RelayQuestion::EmitterInput {
                    first: relay_name("orders"),
                }),
                ""
            ),
            ["audit", "orders"]
        );
        assert_eq!(
            labels(
                &ConfiguredQuestion::CompatibleRelays(RelayQuestion::EmitterState {
                    inputs: relay_names(&["orders"]),
                }),
                ""
            ),
            ["orders"]
        );
        assert_eq!(
            labels(
                &ConfiguredQuestion::CompatibleRelays(RelayQuestion::EmitterError {
                    inputs: relay_names(&["orders"]),
                }),
                ""
            ),
            ["orders"]
        );
        for question in [
            ConfiguredQuestion::CompatibleRelays(RelayQuestion::EmitterState {
                inputs: relay_names(&["orders", "audit"]),
            }),
            ConfiguredQuestion::CompatibleRelays(RelayQuestion::EmitterError {
                inputs: relay_names(&["orders", "audit"]),
            }),
        ] {
            assert!(
                labels(&question, "").is_empty(),
                "a target must accept every input's parametrization"
            );
        }
        let missing = configuration().resolve(
            &ConfiguredQuestion::CompatibleRelays(RelayQuestion::EmitterInput {
                first: relay_name("missing"),
            }),
            "",
        );
        assert!(matches!(missing, Err(ChoiceStatus::MissingContext)));
    }

    #[test]
    fn emitter_questions_have_exact_typed_dependencies_and_current_reference_kinds() {
        use nervix_models::{ClientEmitterEntity, EmitterEntityKind};
        let in_domain = vec![ChoiceSelection {
            value: ChoiceValue::Domain(domain()),
        }];
        for kind in EmitterEntityKind::all() {
            let target = ChoiceTarget::for_emitter_reference(kind);
            let request = ChoiceLookupRequest::new(target, in_domain.clone(), String::new());
            let query = ConfiguredQuery::of(&request)
                .assured("an emitter reference requires its domain only");
            if kind == EmitterEntityKind::Client(ClientEmitterEntity::Consumer) {
                assert_eq!(query.question, ConfiguredQuestion::Schemas);
            } else {
                assert_eq!(query.question, ConfiguredQuestion::EmitterEntity(kind));
            }
            assert!(
                ConfiguredQuery::of(&ChoiceLookupRequest::new(target, Vec::new(), String::new()))
                    .is_none()
            );
        }
        for target in [
            ChoiceTarget::EmitterCompatibleInputRelay,
            ChoiceTarget::EmitterMaterializedRelay,
            ChoiceTarget::EmitterErrorRelay,
            ChoiceTarget::SchemaField,
        ] {
            assert!(
                ConfiguredQuery::of(&ChoiceLookupRequest::new(
                    target,
                    in_domain.clone(),
                    String::new()
                ))
                .is_none()
            );
            let mut wrong = in_domain.clone();
            wrong.push(ChoiceSelection {
                value: ChoiceValue::Model(NodeRef::new(
                    ModelKind::Codec,
                    ModelName::parse("codec").assured("valid name"),
                )),
            });
            assert!(
                ConfiguredQuery::of(&ChoiceLookupRequest::new(target, wrong, String::new()))
                    .is_none()
            );
        }
        let mut inputs = in_domain;
        inputs.push(ChoiceSelection {
            value: ChoiceValue::Model(relay_node("orders")),
        });
        inputs.push(ChoiceSelection {
            value: ChoiceValue::Model(relay_node("audit")),
        });
        let request = ChoiceLookupRequest::new(
            ChoiceTarget::EmitterMaterializedRelay,
            inputs,
            String::new(),
        );
        assert_eq!(
            ConfiguredQuery::of(&request)
                .assured("all inputs remain dependencies")
                .question,
            ConfiguredQuestion::CompatibleRelays(RelayQuestion::EmitterState {
                inputs: relay_names(&["orders", "audit"]),
            })
        );
    }

    #[test]
    fn encoding_choices_accept_a_different_output_schema_and_schema_fields_keep_sensitivity() {
        use nervix_models::{CodecJaqFormat, CodecJaqTransformations};
        let mut models = vec![
            schema("input", vec![]),
            schema(
                "output",
                vec![
                    field("secret", ParseAsType::String, false, true),
                    field("public", ParseAsType::I64, true, false),
                ],
            ),
        ];
        for (name, encoding) in [("decoding_only", false), ("output_encoder", true)] {
            let transformations = if encoding {
                CodecJaqTransformations {
                    on_emitting: Some(".".to_string()),
                    ..CodecJaqTransformations::default()
                }
            } else {
                CodecJaqTransformations {
                    on_ingestion: Some(".".to_string()),
                    ..CodecJaqTransformations::default()
                }
            };
            models.push(Model::Codec(CreateCodec {
                labels: Default::default(),
                name: CodecName::parse(name).assured("valid codec name"),
                schema: SchemaName::parse("output").assured("valid schema name"),
                wire_format: CodecWireFormat::JaqNative {
                    format: CodecJaqFormat::Json,
                    transformations,
                },
                encoding_rules: Vec::new(),
            }));
        }
        let choices = ConfiguredChoices::new(
            domain(),
            models,
            ResourceVersionStatus::default(),
            Vec::new(),
        );
        let encoders = choices
            .resolve(
                &ConfiguredQuestion::DirectedCodecs(CodecDirection::Encoding),
                "",
            )
            .assured("encoding choices resolve");
        assert_eq!(
            encoders
                .choices
                .iter()
                .map(|choice| choice.presentation.label.as_str())
                .collect::<Vec<_>>(),
            ["output_encoder"]
        );
        let fields = choices
            .resolve(
                &ConfiguredQuestion::SchemaFields(NodeRef::new(
                    ModelKind::Schema,
                    ModelName::parse("output").assured("valid schema"),
                )),
                "",
            )
            .assured("schema field choices resolve");
        assert_eq!(fields.choices.len(), 2);
        assert!(fields.choices.iter().any(|choice| {
            choice.presentation.label == "secret"
                && choice
                    .presentation
                    .detail
                    .as_ref()
                    .is_some_and(|detail| detail.contains("SENSITIVE"))
        }));
    }
}
