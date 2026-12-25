//! The entities a Model names are exactly the dependencies the graph gives its node.
//!
//! Layer: test harness.
//!
//! - **Owns.** The comparison of each Model's named entities with its graph dependency edges.
//! - **Depends on.** The reference reader, the domain graph and the registry test fixtures.
//! - **Must not know.** Transactions, consensus or the runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use ahash::{HashSet, HashSetExt as _};
use meticulous::OptionExt as _;
use nervix_models::{DomainName, Model, ModelIndex, ModelKind, NodeRef};
use petgraph::{Direction, visit::EdgeRef as _};

use super::ConfigurationReferences;
use crate::registry::{
    domain_state::DomainState, graph::ActiveGraph, placement::placement_members,
    test_fixtures::example_graph_models,
};

/// A domain whose entities name one another in every way the runnable examples leave out.
const EVERY_REFERENCE: &str = "
    CREATE UNPACED DOMAIN references;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA tenant_key ( k STRING );
    CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE UDF supported WITH ROTO_0_13 ARGS (text STRING) RETURNS BOOL CODE $roto$
      fn supported(text: StringColumn) -> BoolColumn {
          let out = ColumnBuilder.bool(text.len());
          out.finish()
      }
    $roto$;
    CREATE UDF refused_by_udf WITH ROTO_0_13 ARGS (text STRING) RETURNS BOOL CODE $roto$
      fn refused_by_udf(text: StringColumn) -> BoolColumn {
          let out = ColumnBuilder.bool(text.len());
          out.finish()
      }
    $roto$;
    CREATE HASH MAP names KEY k FROM RESOURCE bundle VERSION 1 PATH 'names.jsonl'
      DECODE USING rec_codec;
    CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY reference SCHEMA rec UNPARAMETRIZED
      WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY checked SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY refused SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY refused_by_node SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY paired SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY expired SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY ticks SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY by_tenant SCHEMA rec PARAMETRIZED BY tenants;
    CREATE VHOST edge references.example.com;
    CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
    CREATE SIGNALING PROTOCOL handshake FORMAT JSON
      ON CONNECT SEND JAQ '{id: 1}' WAIT JAQ '.id == 1' TIMEOUT 5s;
    CREATE WEBSOCKETS ENDPOINT stream ON edge PATH '/stream' WITH SIGNALING PROTOCOL handshake;
    CREATE WEBSOCKETS CLIENT socket WITH SIGNALING PROTOCOL handshake
      CONFIG { 'endpoint' = 'ws://127.0.0.1:9/stream' };
    CREATE HTTP ENDPOINT INGESTOR from_endpoint FROM ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
      TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
    CREATE CLIENT PRODUCER INGESTOR from_sessions
      FROM SCHEMA rec MODE ACK SEQUENTIAL ACK TIMEOUT 1m
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
      TO by_tenant INHERIT ALL PARAMETRIZED BY tenants SET k = message.k FLUSH IMMEDIATE;
    CREATE JUNCTION check FROM incoming UNPARAMETRIZED
      USING MATERIALIZED STATE reference REQUIRED SKIP
      ON ANY ERROR WHERE udf::refused_by_udf(input.k)
        SEND TO refused_by_node SET k = input.k, v = input.v
      TO checked INHERIT ALL SET v = COALESCE(LOOKUP_HASH_MAP('names', input.k, 'v'), input.v)
        WHERE udf::supported(input.k) FLUSH IMMEDIATE
        ON ANY ERROR SEND TO refused SET k = input.k, v = input.v;
    CREATE CORRELATOR pair LEFT FROM incoming RIGHT FROM checked
      CORRELATE BY SCHEMA tenant_key LEFT INHERIT k RIGHT INHERIT k MATCH EARLIEST MAX TIME 30s
      ON CORRELATION TIMEOUT SEND TO expired, DROP
      UNPARAMETRIZED TO paired SET k = left.k, v = right.v FLUSH IMMEDIATE;
    CREATE REINGESTOR split FROM checked
      TO by_tenant INHERIT ALL PARAMETRIZED BY tenants SET k = input.k FLUSH IMMEDIATE;
    CREATE GENERATOR tick USING MATERIALIZED STATE reference EACH 1s UNPARAMETRIZED
      TO ticks SET k = relay_state.reference.k, v = relay_state.reference.v FLUSH IMMEDIATE;
    CREATE CLIENT CONSUMER EMITTER to_sessions FROM paired
      TO SCHEMA rec MODE ACK SEQUENTIAL ACK TIMEOUT 1m
        RETRY POLICY BACKOFF 100ms MAX 1s
      INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
    CREATE PLACEMENT together FROM check TO pair PREFER COLOCATION;
    CREATE PLACEMENT pinned FOR split PREFER NODES WHERE node.name = 'node-1';
    CREATE PLACEMENT everywhere DOMAIN WIDE PREFER COLOCATION;
    CREATE PLACEMENT anywhere DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
";

/// What the graph says the node of `model` depends on.
fn graph_dependencies(graph: &ActiveGraph, model: &Model) -> BTreeSet<NodeRef> {
    let index = *graph
        .indices
        .get(&model.node_ref())
        .assured("a built graph has a node for every Model");
    graph
        .graph
        .edges_directed(index, Direction::Incoming)
        .filter(|edge| edge.weight().is_configuration_dependency())
        .map(|edge| graph.graph[edge.source()].node_ref())
        .collect()
}

/// What `model` names, with a placement's members resolved as the domain resolves them. The graph
/// has no edge for a hash map an expression reads, so those references stay out of the comparison.
fn named_dependencies(models: &ModelIndex, model: &Model) -> BTreeSet<NodeRef> {
    let references = ConfigurationReferences::of(model);
    let mut named = references
        .nodes()
        .filter(|node| node.kind != ModelKind::Lookup)
        .cloned()
        .collect::<BTreeSet<_>>();
    let members = references.placement_members().collect::<BTreeSet<_>>();
    for node in placement_members(models.models()) {
        if members.contains(&node.identifier) {
            named.insert(node);
        }
    }
    named
}

/// Compares every Model of the domain, and returns which kind named which.
fn compare(name: &str, domain: &DomainName, models: Vec<Model>) -> HashSet<(ModelKind, ModelKind)> {
    let models = models.into_iter().collect::<ModelIndex>();
    let state = DomainState::build(domain, &models)
        .unwrap_or_else(|error| panic!("{name} should validate: {error:#}"));
    let mut compared = HashSet::new();
    for model in models.models() {
        let named = named_dependencies(&models, model);
        assert_eq!(
            named,
            graph_dependencies(&state.graph, model),
            "{name}: {:?} names exactly what its node depends on",
            model.node_ref()
        );
        for reference in named {
            compared.insert((model.kind(), reference.kind));
        }
    }
    compared
}

#[test]
fn a_model_names_exactly_what_the_graph_makes_it_depend_on() {
    let mut compared = HashSet::new();
    for (name, source) in [
        ("every reference", EVERY_REFERENCE),
        ("iot", include_str!("../../../examples/iot/iot.plexus")),
        (
            "nats_factory_windows",
            include_str!("../../../examples/nats-factory-windows/nats_factory_windows.plexus"),
        ),
        (
            "datalake",
            include_str!("../../../examples/datalake/datalake.plexus"),
        ),
        (
            "wasm_dual",
            include_str!("../../../examples/wasm-processors/wasm-dual.plexus"),
        ),
        (
            "binance_websocket",
            include_str!("../../../examples/binance-websocket/binance_websocket.plexus"),
        ),
        (
            "onnx_batched",
            include_str!("../../../examples/onnx-inference/batched.plexus"),
        ),
    ] {
        let (domain, models) = example_graph_models(name, source);
        compared.extend(compare(name, &domain, models));
    }
    for expected in [
        (ModelKind::Parametrizer, ModelKind::Schema),
        (ModelKind::Relay, ModelKind::Schema),
        (ModelKind::Relay, ModelKind::Parametrizer),
        (ModelKind::Codec, ModelKind::Schema),
        (ModelKind::Codec, ModelKind::WireJsonSchema),
        (ModelKind::Endpoint, ModelKind::Vhost),
        (ModelKind::Endpoint, ModelKind::SignalingProtocol),
        (ModelKind::Client, ModelKind::SignalingProtocol),
        (ModelKind::Ingestor, ModelKind::Codec),
        (ModelKind::Ingestor, ModelKind::Client),
        (ModelKind::Ingestor, ModelKind::Endpoint),
        (ModelKind::Ingestor, ModelKind::Schema),
        (ModelKind::Ingestor, ModelKind::Parametrizer),
        (ModelKind::Reingestor, ModelKind::Parametrizer),
        (ModelKind::Reingestor, ModelKind::Relay),
        (ModelKind::Junction, ModelKind::Relay),
        (ModelKind::Junction, ModelKind::Udf),
        (ModelKind::Deduplicator, ModelKind::Schema),
        (ModelKind::Lookup, ModelKind::Codec),
        (ModelKind::Correlator, ModelKind::Relay),
        (ModelKind::Correlator, ModelKind::Schema),
        (ModelKind::Generator, ModelKind::Relay),
        (ModelKind::WindowProcessor, ModelKind::Relay),
        (ModelKind::Inferencer, ModelKind::Relay),
        (ModelKind::WasmProcessor, ModelKind::Relay),
        (ModelKind::Emitter, ModelKind::Relay),
        (ModelKind::Emitter, ModelKind::Client),
        (ModelKind::Emitter, ModelKind::Schema),
        (ModelKind::Placement, ModelKind::Junction),
        (ModelKind::Placement, ModelKind::Correlator),
        (ModelKind::Placement, ModelKind::Reingestor),
    ] {
        assert!(
            compared.contains(&expected),
            "the compared domains cover {expected:?}, but only had {compared:?}"
        );
    }
}

#[test]
fn a_model_names_the_entities_its_expressions_call() {
    let (_, models) = example_graph_models("every reference", EVERY_REFERENCE);
    let check = models
        .iter()
        .find(|model| model.name().as_str() == "check")
        .assured("the domain declares the junction");
    let references = ConfigurationReferences::of(check);
    let called = references
        .nodes()
        .filter(|node| matches!(node.kind, ModelKind::Lookup | ModelKind::Udf))
        .map(|node| node.identifier.as_str())
        .collect::<Vec<_>>();
    assert_eq!(called, ["names", "refused_by_udf", "supported"]);
}
