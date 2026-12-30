use std::collections::BTreeMap;

use ahash::HashMap;
use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_arbitrary::Entropy;
use nervix_models::{
    CorrelationTimeoutAction, CreateGenerator, DomainName, MaterializedStateDependency,
    MaterializedStatePolicy, Model, ModelIndex, ModelKind, ModelName, NodeParametrization, NodeRef,
    NodeSchedule, ProcessorOutputs, ScheduledDomain, SchemaFingerprint,
};
use nervix_primitives::sync::Arc;
use petgraph::{algo::is_cyclic_directed, graph::DiGraph};
use strum::IntoEnumIterator as _;

use super::{DataHop, GraphLoop, LoopStep, find_graph_loop};
use crate::registry::{
    error::RegistryError,
    graph::{ActiveGraph, ActiveNode, EdgeKind},
    relay_edges::RelayEdgeSite,
    test_fixtures::{
        arms_sending_to, example_graph_models, junction, named, relay, unparametrized_correlator,
    },
};

/// Every shape below adds its nodes to these relays.
const RELAYS: &str = "
    CREATE UNPACED DOMAIN loops;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA rec_key ( k STRING );
    CREATE RELAY a SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY b SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY c SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY m SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY z SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY sa SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
";

fn validate(name: &str, shape: &str) -> Result<ActiveGraph, Report<RegistryError>> {
    let source = format!("{RELAYS}{shape}");
    let (domain, models) = example_graph_models(name, &source);
    let schedule = ScheduledDomain::new(
        domain,
        models
            .into_iter()
            .map(|model| NodeSchedule::new(model, SchemaFingerprint::from_digest([0; 32]))),
        Vec::new(),
    );
    ActiveGraph::from_scheduled_models(&schedule)
}

/// The loop validation refuses `shape` for, rendered as the refusal names it.
fn refused_loop(name: &str, shape: &str) -> GraphLoop {
    let error = match validate(name, shape) {
        Ok(_) => panic!("{name}: the graph was accepted, though it has a loop"),
        Err(error) => error,
    };
    match error.current_context() {
        RegistryError::GraphLoop { domain, graph_loop } => {
            assert_eq!(
                domain.as_str(),
                "loops",
                "{name}: the refusal names its domain"
            );
            graph_loop.clone()
        }
        other => panic!("{name}: expected a loop refusal, got {other:?}"),
    }
}

fn assert_refused(name: &str, shape: &str, expected: &str) {
    let graph_loop = refused_loop(name, shape);
    assert_eq!(graph_loop.to_string(), expected, "{name}");
}

fn step(kind: ModelKind, name: &str, hop: DataHop) -> LoopStep {
    LoopStep {
        node: NodeRef::new(
            kind,
            ModelName::try_from(name).assured("the tests name their nodes validly"),
        ),
        hop,
    }
}

#[test]
fn a_node_writing_into_the_relay_it_reads_is_a_loop() {
    assert_refused(
        "junction",
        "CREATE JUNCTION j FROM a UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'a' → JUNCTION 'j' → RELAY 'a'",
    );
    assert_refused(
        "reingestor",
        "CREATE REINGESTOR r FROM a TO a INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;",
        "RELAY 'a' → REINGESTOR 'r' → RELAY 'a'",
    );
}

#[test]
fn nodes_feeding_each_other_are_a_loop() {
    assert_refused(
        "two junctions",
        "CREATE JUNCTION j1 FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION j2 FROM b UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'a' → JUNCTION 'j1' → RELAY 'b' → JUNCTION 'j2' → RELAY 'a'",
    );
    assert_refused(
        "two reingestors",
        "CREATE REINGESTOR r1 FROM a TO b INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
         CREATE REINGESTOR r2 FROM b TO a INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;",
        "RELAY 'a' → REINGESTOR 'r1' → RELAY 'b' → REINGESTOR 'r2' → RELAY 'a'",
    );
    assert_refused(
        "a junction and a reingestor",
        "CREATE JUNCTION j FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE;
         CREATE REINGESTOR r FROM b TO a INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;",
        "RELAY 'a' → JUNCTION 'j' → RELAY 'b' → REINGESTOR 'r' → RELAY 'a'",
    );
    assert_refused(
        "a deduplicator and a junction",
        "CREATE SCHEMA loop_key (k STRING);
         CREATE DEDUPLICATOR d FROM a DEDUPLICATE ON SCHEMA loop_key INHERIT k MAX TIME 10m \
         UNPARAMETRIZED
           TO b INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION j FROM b UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'a' → DEDUPLICATOR 'd' → RELAY 'b' → JUNCTION 'j' → RELAY 'a'",
    );
}

#[test]
fn an_error_route_back_into_the_input_is_a_loop() {
    assert_refused(
        "error route",
        "CREATE JUNCTION j FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE
           ON ANY ERROR SEND TO a SET k = input.k, v = input.v;",
        "RELAY 'a' → JUNCTION 'j' →[error route] RELAY 'a'",
    );
}

#[test]
fn a_nodes_own_error_arm_back_into_data_it_reads_is_a_loop() {
    assert_refused(
        "own arm into the input",
        "CREATE JUNCTION j FROM a FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
           ON EVALUATION ERROR SEND TO a SET k = input.k, v = input.v
           TO b INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'a' → JUNCTION 'j' →[error route] RELAY 'a'",
    );
    assert_refused(
        "own arm into the state the node reads",
        "CREATE JUNCTION j FROM a FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
           USING MATERIALIZED STATE sa REQUIRED SKIP
           ON EVALUATION ERROR SEND TO sa SET k = input.k, v = input.v
           TO b INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'sa' →[state read] JUNCTION 'j' →[error route] RELAY 'sa'",
    );
    assert_refused(
        "own arm into a relay that leads back",
        "CREATE REINGESTOR r FROM a FILTER WHERE 10 / input.v > 0
           ON EVALUATION ERROR SEND TO b SET k = input.k, v = input.v
           TO c INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
         CREATE JUNCTION j FROM b UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'a' → REINGESTOR 'r' →[error route] RELAY 'b' → JUNCTION 'j' → RELAY 'a'",
    );
}

/// A graph in which one node writes into the relay it reads, and the loop its refusal names.
struct SelfLoop {
    shape: &'static str,
    expected: &'static str,
}

/// How a node of `kind` feeds itself, or `None` for a kind that reads no relay, through which data
/// therefore never comes back. The match names every kind, so a new one states here whether data
/// passes it before this test compiles.
fn self_loop_of(kind: ModelKind) -> Option<SelfLoop> {
    match kind {
        ModelKind::Junction => Some(SelfLoop {
            shape: "CREATE JUNCTION n FROM a UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;",
            expected: "RELAY 'a' → JUNCTION 'n' → RELAY 'a'",
        }),
        ModelKind::Reingestor => Some(SelfLoop {
            shape: "CREATE REINGESTOR n FROM a TO a INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;",
            expected: "RELAY 'a' → REINGESTOR 'n' → RELAY 'a'",
        }),
        ModelKind::Deduplicator => Some(SelfLoop {
            shape: "CREATE SCHEMA loop_key (k STRING);
                    CREATE DEDUPLICATOR n FROM a DEDUPLICATE ON SCHEMA loop_key INHERIT k MAX TIME \
                    10m
                      UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;",
            expected: "RELAY 'a' → DEDUPLICATOR 'n' → RELAY 'a'",
        }),
        ModelKind::Reorderer => Some(SelfLoop {
            shape: "CREATE SCHEMA loop_order (v I64);
                    CREATE REORDERER n FROM a BY SCHEMA loop_order INHERIT v MAX TIME 10s
                      UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;",
            expected: "RELAY 'a' → REORDERER 'n' → RELAY 'a'",
        }),
        ModelKind::Correlator => Some(SelfLoop {
            shape: "CREATE CORRELATOR n LEFT FROM b RIGHT FROM a
                      CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
                      MATCH EARLIEST MAX TIME 30s
                      ON CORRELATION TIMEOUT DROP, DROP
                      UNPARAMETRIZED
                      TO a SET k = left.k, v = right.v FLUSH IMMEDIATE;",
            expected: "RELAY 'a' → CORRELATOR 'n' → RELAY 'a'",
        }),
        ModelKind::WindowProcessor => Some(SelfLoop {
            shape: "CREATE WINDOW PROCESSOR n FROM a WIDTH 2 MESSAGES STEP 2 MESSAGES
                      UNPARAMETRIZED TO a SET k = FIRST(input.k), v = FIRST(input.v);",
            expected: "RELAY 'a' → WINDOW PROCESSOR 'n' → RELAY 'a'",
        }),
        ModelKind::WasmProcessor => Some(SelfLoop {
            shape: "CREATE WASM PROCESSOR n FROM a
                      USING RESOURCE guest VERSION 1 FILE 'processors/guest.wasm'
                      MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
                      UNPARAMETRIZED TO a SET k = k, v = v;",
            expected: "RELAY 'a' → WASM PROCESSOR 'n' → RELAY 'a'",
        }),
        ModelKind::Inferencer => Some(SelfLoop {
            shape: "CREATE SCHEMA tensors ( vector ARRAY<F32, 2> );
                    CREATE RELAY features SCHEMA tensors UNPARAMETRIZED;
                    CREATE INFERENCER n FROM features
                      USING RESOURCE model VERSION 1 FILE 'models/model.onnx'
                      WORKING MEMORY RELEASED
                      INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector }
                      OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[2] }
                      UNPARAMETRIZED TO features SET vector = score FLUSH IMMEDIATE;",
            expected: "RELAY 'features' → INFERENCER 'n' → RELAY 'features'",
        }),
        ModelKind::Generator => Some(SelfLoop {
            shape: "CREATE GENERATOR n USING MATERIALIZED STATE sa EACH 1s UNPARAMETRIZED
                      TO sa SET k = relay_state.sa.k, v = relay_state.sa.v FLUSH IMMEDIATE;",
            expected: "RELAY 'sa' →[state read] GENERATOR 'n' → RELAY 'sa'",
        }),
        // An emitter has no routes; only its error arms write into a relay.
        ModelKind::Emitter => Some(SelfLoop {
            shape: "CREATE CLIENT CONSUMER EMITTER n FROM a TO SCHEMA rec
                      MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                      INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
                      ON REJECTED ERROR SEND TO a SET k = input.k, v = input.v;",
            expected: "RELAY 'a' → EMITTER 'n' →[error route] RELAY 'a'",
        }),
        // An ingestor writes relays and reads none, and a relay is read and written only by nodes.
        ModelKind::Ingestor | ModelKind::Relay => None,
        // Configuration: no data passes these.
        ModelKind::Schema
        | ModelKind::WireJsonSchema
        | ModelKind::WireCborSchema
        | ModelKind::WireAvroSchema
        | ModelKind::Codec
        | ModelKind::Client
        | ModelKind::Vhost
        | ModelKind::Parametrizer
        | ModelKind::Endpoint
        | ModelKind::SignalingProtocol
        | ModelKind::Lookup
        | ModelKind::Placement
        | ModelKind::Udf => None,
    }
}

#[test]
fn every_kind_of_node_that_reads_a_relay_is_refused_writing_back_into_it() {
    for kind in ModelKind::iter() {
        let Some(SelfLoop { shape, expected }) = self_loop_of(kind) else {
            continue;
        };
        assert_refused(kind.as_str(), shape, expected);
    }
}

#[test]
fn a_correlation_timeout_back_into_an_input_is_a_loop() {
    assert_refused(
        "correlation timeout",
        "CREATE CORRELATOR co LEFT FROM a RIGHT FROM b
           CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
           MATCH EARLIEST MAX TIME 30s
           ON CORRELATION TIMEOUT SEND TO a, DROP
           UNPARAMETRIZED
           TO c SET k = left.k, v = right.v FLUSH IMMEDIATE;",
        "RELAY 'a' → CORRELATOR 'co' →[correlation timeout] RELAY 'a'",
    );
}

#[test]
fn writing_into_the_relay_whose_state_a_node_reads_is_a_loop() {
    assert_refused(
        "junction state",
        "CREATE JUNCTION j FROM a UNPARAMETRIZED USING MATERIALIZED STATE sa REQUIRED SKIP
           TO sa INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'sa' →[state read] JUNCTION 'j' → RELAY 'sa'",
    );
    assert_refused(
        "generator state",
        "CREATE GENERATOR g USING MATERIALIZED STATE sa EACH 1s UNPARAMETRIZED
           TO sa SET k = relay_state.sa.k, v = relay_state.sa.v FLUSH IMMEDIATE;",
        "RELAY 'sa' →[state read] GENERATOR 'g' → RELAY 'sa'",
    );
}

#[test]
fn a_loop_reads_from_its_first_relay_with_every_hop() {
    let graph_loop = refused_loop(
        "state across nodes",
        "CREATE GENERATOR g USING MATERIALIZED STATE sa EACH 1s UNPARAMETRIZED
           TO b SET k = relay_state.sa.k, v = relay_state.sa.v FLUSH IMMEDIATE;
         CREATE JUNCTION j FROM b UNPARAMETRIZED TO sa INHERIT ALL FLUSH IMMEDIATE;",
    );
    assert_eq!(
        graph_loop.steps(),
        [
            step(ModelKind::Relay, "b", DataHop::Route),
            step(ModelKind::Junction, "j", DataHop::Route),
            step(ModelKind::Relay, "sa", DataHop::StateRead),
            step(ModelKind::Generator, "g", DataHop::Route),
        ]
    );
    assert_eq!(
        graph_loop.to_string(),
        "RELAY 'b' → JUNCTION 'j' → RELAY 'sa' →[state read] GENERATOR 'g' → RELAY 'b'"
    );
}

#[test]
fn the_search_reports_a_loop_from_its_first_relay_wherever_it_entered_it() {
    // The search starts at the junctions, which come first in node order, and enters the loop at
    // relay z; the refusal still starts at relay m.
    assert_refused(
        "rotation",
        "CREATE JUNCTION j1 FROM z UNPARAMETRIZED TO m INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION j2 FROM m UNPARAMETRIZED TO z INHERIT ALL FLUSH IMMEDIATE;",
        "RELAY 'm' → JUNCTION 'j2' → RELAY 'z' → JUNCTION 'j1' → RELAY 'm'",
    );
}

#[test]
fn a_route_names_the_hop_when_an_error_route_joins_the_same_nodes() {
    assert_refused(
        "route and error route",
        "CREATE JUNCTION j FROM a UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE
           ON ANY ERROR SEND TO a SET k = input.k, v = input.v;",
        "RELAY 'a' → JUNCTION 'j' → RELAY 'a'",
    );
}

#[test]
fn data_that_fans_out_and_in_without_coming_back_is_no_loop() {
    validate(
        "fan out and in",
        "CREATE JUNCTION j1 FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION j2 FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE
           ON ANY ERROR SEND TO c SET k = input.k, v = input.v;
         CREATE JUNCTION j3 FROM b UNPARAMETRIZED USING MATERIALIZED STATE sa REQUIRED SKIP
           TO c INHERIT ALL FLUSH IMMEDIATE;
         CREATE REINGESTOR r FROM c TO m INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
         CREATE GENERATOR g USING MATERIALIZED STATE sa EACH 1s UNPARAMETRIZED
           TO z SET k = relay_state.sa.k, v = relay_state.sa.v FLUSH IMMEDIATE;",
    )
    .unwrap_or_else(|error| panic!("a graph without a loop validates: {error:?}"));
}

/// The relays a generated graph's nodes read and write.
const GENERATED_RELAYS: [&str; 5] = ["r0", "r1", "r2", "r3", "r4"];

/// One way data moves in a generated graph, as the generator chose it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct GeneratedHop {
    from: NodeRef,
    to: NodeRef,
    hop: DataHop,
}

/// A graph of relays and the nodes that read and write them, with every hop data takes through it
/// written down beside the Models that declare it.
struct GeneratedGraph {
    models: Vec<Model>,
    hops: Vec<GeneratedHop>,
}

impl GeneratedGraph {
    /// Up to six nodes, each a junction, a correlator or a generator, over five relays. Nothing
    /// keeps a generated node from reading a relay it writes, so loops of every length and hop
    /// come up beside graphs without one.
    fn draw(entropy: &mut Entropy<'_>) -> Self {
        let mut drawn = Self {
            models: GENERATED_RELAYS.map(|name| relay(name, "rec")).into(),
            hops: Vec::new(),
        };
        for index in 0..entropy.count(6) {
            let name = format!("n{index}");
            match entropy.byte() % 3 {
                0 => drawn.add_junction(entropy, &name),
                1 => drawn.add_correlator(entropy, &name),
                _ => drawn.add_generator(entropy, &name),
            }
        }
        drawn
    }

    fn pick(entropy: &mut Entropy<'_>) -> &'static str {
        entropy.pick(GENERATED_RELAYS)
    }

    fn reads(&mut self, relay: &str, node: &NodeRef, hop: DataHop) {
        self.hops.push(GeneratedHop {
            from: NodeRef::new(ModelKind::Relay, named::<ModelName>(relay)),
            to: node.clone(),
            hop,
        });
    }

    fn writes(&mut self, node: &NodeRef, relay: &str, hop: DataHop) {
        self.hops.push(GeneratedHop {
            from: node.clone(),
            to: NodeRef::new(ModelKind::Relay, named::<ModelName>(relay)),
            hop,
        });
    }

    /// A junction that reads one relay and may read another's state, with a route, and perhaps an
    /// error arm of the route and one of its own.
    fn add_junction(&mut self, entropy: &mut Entropy<'_>, name: &str) {
        let node = NodeRef::new(ModelKind::Junction, named::<ModelName>(name));
        let from = Self::pick(entropy);
        let into = Self::pick(entropy);
        let Model::Junction(mut model) = junction(name, &[from], into) else {
            unreachable!("the fixture builds a junction");
        };
        self.reads(from, &node, DataHop::Route);
        self.writes(&node, into, DataHop::Route);
        if entropy.flag() {
            let state = Self::pick(entropy);
            model.materialized_state.push(MaterializedStateDependency {
                relay: named(state),
                policy: MaterializedStatePolicy::RequiredSkip,
            });
            self.reads(state, &node, DataHop::StateRead);
        }
        if entropy.flag() {
            let failed = Self::pick(entropy);
            model.output_routes.routes[0].error_arms = arms_sending_to(failed);
            self.writes(&node, failed, DataHop::ErrorRoute);
        }
        if entropy.flag() {
            let failed = Self::pick(entropy);
            model.error_arms = arms_sending_to(failed);
            self.writes(&node, failed, DataHop::ErrorRoute);
        }
        self.models.push(Model::Junction(model));
    }

    /// A correlator that reads a relay on each side, with a route and perhaps a timeout action for
    /// either side.
    fn add_correlator(&mut self, entropy: &mut Entropy<'_>, name: &str) {
        let node = NodeRef::new(ModelKind::Correlator, named::<ModelName>(name));
        let left = Self::pick(entropy);
        let right = Self::pick(entropy);
        let into = Self::pick(entropy);
        let Model::Correlator(mut model) = unparametrized_correlator(name, left, right, into)
        else {
            unreachable!("the fixture builds a correlator");
        };
        self.reads(left, &node, DataHop::Route);
        self.reads(right, &node, DataHop::Route);
        self.writes(&node, into, DataHop::Route);
        for action in [
            &mut model.timeout_policy.left,
            &mut model.timeout_policy.right,
        ] {
            if entropy.flag() {
                let late = Self::pick(entropy);
                *action = CorrelationTimeoutAction::SendTo { relay: named(late) };
                self.writes(&node, late, DataHop::CorrelationTimeout);
            }
        }
        self.models.push(Model::Correlator(model));
    }

    /// A generator that samples one relay's state into a route.
    fn add_generator(&mut self, entropy: &mut Entropy<'_>, name: &str) {
        let node = NodeRef::new(ModelKind::Generator, named::<ModelName>(name));
        let source = Self::pick(entropy);
        let into = Self::pick(entropy);
        self.reads(source, &node, DataHop::StateRead);
        self.writes(&node, into, DataHop::Route);
        self.models.push(Model::Generator(CreateGenerator {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            materialized_relay: named(source),
            parametrized_by: NodeParametrization::unparametrized(),
            each: "1s".parse().assured("one second is a valid cadence"),
            output_routes: ProcessorOutputs::single(named(into)),
        }));
    }

    /// The registry graph of the Models, with the edges their one owner gives them.
    fn registry_graph(&self) -> DiGraph<ActiveNode, EdgeKind> {
        let models = self.models.iter().cloned().collect::<ModelIndex>();
        let mut graph = DiGraph::new();
        let mut indices = HashMap::default();
        for model in &self.models {
            let node = model.node_ref();
            let index = graph.add_node(ActiveNode {
                identifier: node.identifier.clone(),
                kind: node.kind,
                config: Arc::new(model.clone()),
                resolved_parametrization: None,
                ingestor_units: None,
                emitter_units: None,
                declared_units: crate::registry::unit_placement::DeclaredUnits::One,
            });
            indices.insert(node, index);
        }
        let domain = named::<DomainName>("generated");
        for model in &self.models {
            let node = model.node_ref();
            RelayEdgeSite {
                domain: &domain,
                identifier: &node.identifier,
                models: &models,
                indices: &indices,
                node: indices[&node],
            }
            .add_edges(&mut graph, model)
            .assured("a generated node names only the generated relays");
        }
        graph
    }

    /// Whether petgraph finds a cycle through the hops the generator wrote down.
    fn is_cyclic(&self) -> bool {
        let mut reference = DiGraph::<(), ()>::new();
        let mut indices = BTreeMap::new();
        for hop in &self.hops {
            let from = *indices
                .entry(hop.from.clone())
                .or_insert_with(|| reference.add_node(()));
            let to = *indices
                .entry(hop.to.clone())
                .or_insert_with(|| reference.add_node(()));
            reference.add_edge(from, to, ());
        }
        is_cyclic_directed(&reference)
    }
}

/// The search finds a loop exactly when the hops hold a cycle, and the loop it names is one data
/// would travel: each step leaves its node by a hop that leads to the next step's node, the last
/// one back to the first, and the first node is the loop's first relay in node order.
#[test]
fn bolero_the_search_finds_a_loop_exactly_when_the_hops_hold_a_cycle() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let generated = GeneratedGraph::draw(&mut Entropy::new(bytes));
            let found = find_graph_loop(&generated.registry_graph());

            assert_eq!(found.is_some(), generated.is_cyclic(), "{found:?}");
            let Some(found) = found else {
                return;
            };
            let steps = found.steps();
            let followers = steps.iter().skip(1).chain(steps.first());
            for (step, next) in steps.iter().zip(followers) {
                let travelled = GeneratedHop {
                    from: step.node.clone(),
                    to: next.node.clone(),
                    hop: step.hop,
                };
                assert!(
                    generated.hops.contains(&travelled),
                    "{found} takes {travelled:?}, which no node declares"
                );
            }
            let first_relay = steps
                .iter()
                .map(|step| &step.node)
                .filter(|node| node.kind == ModelKind::Relay)
                .min();
            assert_eq!(steps.first().map(|step| &step.node), first_relay, "{found}");
        });
}
