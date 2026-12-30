//! The entities one Model's configuration names.
//!
//! Layer: decisions.
//!
//! - **Owns.** Reading, from a Model alone, every entity its configuration depends on: the ones it
//!   names together with their kind, and the runtime nodes a placement names without one.
//! - **Depends on.** The vocabulary, whose `Model::relay_access` lists every relay a node reads or
//!   writes, and the registry's readers of a Model's parametrization and expressions.
//! - **Must not know.** Whether a named entity exists, or the graph. Building the graph resolves each
//!   reference and refuses a missing one; this list says who still names an entity that is gone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_models::{
    CreateEmitter, EmitterReference, Expression, IngestorInput, IngestorReference, Literal,
    LookupName, Model, ModelKind, ModelName, NodeRef, NodeRuleScope, PlacementRule, PlacementScope,
    ProcessorOutputs, RelayAccess, RouteParametrization,
};
use nervix_vm::program::FunctionName;

use crate::registry::validation::{
    expression::visit_model_expressions, parametrization::model_parametrization,
};

/// What one Model's configuration names.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(in crate::registry) struct ConfigurationReferences {
    /// The entities named together with their kind.
    nodes: BTreeSet<NodeRef>,
    /// The members a placement names without a kind. Each stands for the one placement-eligible
    /// runtime node of that name.
    placement_members: BTreeSet<ModelName>,
}

impl ConfigurationReferences {
    pub(in crate::registry) fn of(model: &Model) -> Self {
        let mut references = Self::default();
        if let Some(parametrization) = model_parametrization(model)
            && let Some(parametrizer) = parametrization.parametrizer_ref()
        {
            references.name(ModelKind::Parametrizer, parametrizer);
        }
        references.name_accessed_relays(model);
        references.name_called_entities(model);
        references.name_declared_entities(model);
        references
    }

    pub(in crate::registry) fn nodes(&self) -> impl Iterator<Item = &NodeRef> {
        self.nodes.iter()
    }

    pub(in crate::registry) fn placement_members(&self) -> impl Iterator<Item = &ModelName> {
        self.placement_members.iter()
    }

    fn name(&mut self, kind: ModelKind, identifier: impl Into<ModelName>) {
        self.nodes.insert(NodeRef::new(kind, identifier));
    }

    /// Every relay the node reads rows or state from, or writes rows into in any way.
    fn name_accessed_relays(&mut self, model: &Model) {
        let RelayAccess {
            record_inputs,
            acknowledgement: _,
            state_reads,
            writes,
        } = model.relay_access();
        for relay in record_inputs {
            self.name(ModelKind::Relay, relay);
        }
        for read in state_reads {
            self.name(ModelKind::Relay, read.relay);
        }
        for write in writes {
            self.name(ModelKind::Relay, write.relay);
        }
    }

    /// An ingestor and a reingestor name a parametrizer on each route that builds a branch.
    fn name_route_parametrizers(&mut self, routes: &ProcessorOutputs) {
        for route in routes.outputs() {
            if let Some(parametrization) = &route.parametrization
                && let Some(parametrizer) = RouteParametrization::parametrizer(parametrization)
            {
                self.name(ModelKind::Parametrizer, parametrizer);
            }
        }
    }

    /// The UDFs and hash maps the Model's expressions call by name.
    fn name_called_entities(&mut self, model: &Model) {
        visit_model_expressions(model, &mut |expression| {
            expression.visit_udf_calls(&mut |function, _| {
                self.name(ModelKind::Udf, function);
            });
            expression.visit_calls(&mut |function, arguments| {
                // A call whose first argument is no valid name is refused where it is compiled.
                if let FunctionName::LookupHashMap = FunctionName::parse(function.as_str())
                    && let Some(Expression::Literal(Literal::String(name))) = arguments.first()
                    && let Ok(lookup) = LookupName::parse(name)
                {
                    self.name(ModelKind::Lookup, lookup);
                }
            });
        });
    }

    /// An ingestor reads through a codec from a client or an endpoint, or consumes rows of a schema
    /// from a client session.
    fn name_ingestor_input(&mut self, input: &IngestorInput) {
        match input {
            IngestorInput::Transport(input) => {
                self.name(ModelKind::Codec, &input.codec);
                match input.source.reference() {
                    IngestorReference::Client(client) => {
                        self.name(ModelKind::Client, client);
                    }
                    IngestorReference::Endpoint(endpoint) => {
                        self.name(ModelKind::Endpoint, endpoint);
                    }
                }
            }
            IngestorInput::Client(client) => {
                self.name(ModelKind::Schema, &client.schema);
            }
        }
    }

    /// An emitter writes through its codec to a client, a storage client or a schema's consumers,
    /// and may register what it writes with a catalog client.
    fn name_emitter_destination(&mut self, emitter: &CreateEmitter) {
        if let Some(codec) = emitter.body.codec() {
            self.name(ModelKind::Codec, codec);
        }
        match emitter.connector.reference() {
            EmitterReference::Client(reference) => {
                self.name(ModelKind::Client, reference.client);
            }
            EmitterReference::StorageClient(client) => {
                self.name(ModelKind::Client, client);
            }
            EmitterReference::Endpoint(endpoint) => {
                self.name(ModelKind::Endpoint, endpoint);
            }
            EmitterReference::Schema(schema) => {
                self.name(ModelKind::Schema, schema);
            }
        }
        if let Some(catalog) = emitter.connector.catalog_client() {
            self.name(ModelKind::Client, catalog.client);
        }
    }

    /// A placement names its members, a domain-wide one none.
    fn name_placement_members(&mut self, rule: &PlacementRule) {
        match rule {
            PlacementRule::Colocation { scope, .. } => match scope {
                PlacementScope::Corridor { from, to } => {
                    self.placement_members.extend(from.iter().cloned());
                    self.placement_members.extend(to.iter().cloned());
                }
                PlacementScope::DomainWide => {}
            },
            PlacementRule::Nodes { scope, .. } => match scope {
                NodeRuleScope::Members(members) => {
                    self.placement_members.extend(members.iter().cloned());
                }
                NodeRuleScope::DomainWide => {}
            },
        }
    }

    /// The entities only this kind's own declaration names. Every kind is listed, so a new one
    /// states what it names before it compiles.
    fn name_declared_entities(&mut self, model: &Model) {
        match model {
            Model::Parametrizer(parametrizer) => {
                self.name(ModelKind::Schema, &parametrizer.schema);
            }
            Model::Relay(relay) => {
                self.name(ModelKind::Schema, &relay.schema);
                if let Some(parametrizer) = relay.parametrization.parametrizer() {
                    self.name(ModelKind::Parametrizer, parametrizer);
                }
            }
            Model::Codec(codec) => {
                self.name(ModelKind::Schema, &codec.schema);
                if let Some(wire_schema) = codec.wire_format.wire_schema_reference() {
                    self.nodes.insert(wire_schema);
                }
            }
            Model::Lookup(lookup) => {
                self.name(ModelKind::Codec, &lookup.decode_using_codec);
            }
            Model::Endpoint(endpoint) => {
                self.name(ModelKind::Vhost, &endpoint.on_vhost);
                if let Some(protocol) = endpoint.kind.signaling_protocol() {
                    self.name(ModelKind::SignalingProtocol, protocol);
                }
            }
            Model::ClientWebsockets(client) => {
                if let Some(protocol) = &client.signaling_protocol {
                    self.name(ModelKind::SignalingProtocol, protocol);
                }
            }
            Model::Ingestor(ingestor) => {
                self.name_route_parametrizers(&ingestor.output_routes);
                self.name_ingestor_input(&ingestor.input);
            }
            Model::Reingestor(reingestor) => {
                self.name_route_parametrizers(&reingestor.output_routes);
            }
            Model::Deduplicator(deduplicator) => {
                self.name(ModelKind::Schema, &deduplicator.deduplicate_on.schema);
            }
            Model::Correlator(correlator) => {
                self.name(ModelKind::Schema, &correlator.correlate_by.schema);
            }
            Model::Reorderer(reorderer) => {
                self.name(ModelKind::Schema, &reorderer.order_by.schema);
            }
            Model::Emitter(emitter) => self.name_emitter_destination(emitter),
            Model::Placement(placement) => self.name_placement_members(&placement.rule),
            Model::Generator(_)
            | Model::Inferencer(_)
            | Model::WasmProcessor(_)
            | Model::Junction(_)
            | Model::WindowProcessor(_)
            | Model::Schema(_)
            | Model::WireJsonSchema(_)
            | Model::WireCborSchema(_)
            | Model::WireAvroSchema(_)
            | Model::Vhost(_)
            | Model::SignalingProtocol(_)
            | Model::Udf(_)
            | Model::ClientKafka(_)
            | Model::ClientPulsar(_)
            | Model::ClientPrometheus(_)
            | Model::ClientHttp(_)
            | Model::ClientSentry(_)
            | Model::ClientOtel(_)
            | Model::ClientRabbitMq(_)
            | Model::ClientRedis(_)
            | Model::ClientMqtt(_)
            | Model::ClientNats(_)
            | Model::ClientZeroMq(_)
            | Model::ClientSqs(_)
            | Model::ClientClickHouse(_)
            | Model::ClientBigQuery(_)
            | Model::ClientElasticsearch(_)
            | Model::ClientPostgres(_)
            | Model::ClientMySql(_)
            | Model::ClientMongoDb(_)
            | Model::ClientSnowflake(_)
            | Model::ClientS3(_)
            | Model::ClientGcs(_)
            | Model::ClientAzureBlob(_)
            | Model::ClientIcebergRest(_)
            | Model::ClientSyslog(_) => {}
        }
    }
}

#[cfg(test)]
mod tests;
