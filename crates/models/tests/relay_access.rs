//! The relays every kind of Model reads and writes, as its one owner answers them.
//!
//! Layer: test harness.
//! - **Owns.** One example of every Model kind whose clauses name relays, with the complete answer
//!   expected of it, and the proof that a relay and configuration read and write none.
//! - **Depends on.** The public vocabulary and the generators that fill every clause a relay's name
//!   does not appear in.
//! - **Must not know.** Which decision reads the answer, or how a graph is built from it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, ModelVariant};
use nervix_models::{
    AckMode, CorrelationTimeoutAction, ErrorArm, ErrorArmAction, ErrorArmBody, ErrorArms,
    ErrorClassSelector, FlushPolicy, MaterializedStateDependency, MaterializedStatePolicy, Model,
    ModelKind, ProcessorInputs, ProcessorOutput, ProcessorOutputs, RelayAccess, RelayName,
    RelayStateRead, RelayStateReadWay, RelayWrite, RelayWriteWay, RequestedResourceVersion,
    RowAcknowledgement,
};
use strum::IntoEnumIterator as _;

/// A Model whose clauses name relays, the relays it reads and writes, and what it does with the
/// acknowledgement of the rows it reads.
struct Example {
    model: Model<RequestedResourceVersion>,
    reads: &'static [&'static str],
    acknowledgement: RowAcknowledgement,
    state: &'static [StateRead],
    writes: Vec<Write>,
}

struct StateRead {
    relay: &'static str,
    way: RelayStateReadWay<'static>,
}

struct Write {
    relay: &'static str,
    way: RelayWriteWay,
    flush: Option<FlushPolicy>,
    carries: &'static [&'static str],
}

fn relay(name: &str) -> RelayName {
    RelayName::parse(name).assured("the test names its relays validly")
}

fn inputs(names: &[&str]) -> ProcessorInputs {
    ProcessorInputs::new(names.iter().map(|name| relay(name)).collect(), Vec::new())
}

fn send_to(name: &str) -> ErrorArm {
    ErrorArm {
        class: ErrorClassSelector::Any,
        where_clause: None,
        body: ErrorArmBody::new(
            vec![
                ErrorArmAction::Log,
                ErrorArmAction::SendTo {
                    relay: relay(name),
                    assignments: Vec::new(),
                },
            ],
            false,
        )
        .assured("the arm writes two actions"),
    }
}

/// An arm that sends and then rethrows, whose record reaches the relay all the same.
fn send_to_and_rethrow(name: &str) -> ErrorArm {
    ErrorArm {
        class: ErrorClassSelector::Any,
        where_clause: None,
        body: ErrorArmBody::new(
            vec![ErrorArmAction::SendTo {
                relay: relay(name),
                assignments: Vec::new(),
            }],
            true,
        )
        .assured("an arm that rethrows has a body"),
    }
}

fn flush_each_second() -> FlushPolicy {
    FlushPolicy::Each {
        interval: "1s".to_string(),
        max_batch_size: "1MiB".to_string(),
    }
}

/// Two routes. The first one flushes, and its arms send to two relays, one of them twice; the
/// second has neither a flush nor an arm.
fn routes() -> ProcessorOutputs {
    let mut first = ProcessorOutput::new(relay("first_out"));
    first.flush_policy = Some(flush_each_second());
    first.error_arms = ErrorArms::new(vec![
        send_to("route_failed"),
        send_to_and_rethrow("route_rethrown"),
        send_to("route_failed"),
    ]);
    ProcessorOutputs::new(vec![first, ProcessorOutput::new(relay("second_out"))])
}

fn own_arms() -> ErrorArms {
    ErrorArms::new(vec![send_to("own_failed")])
}

fn dependencies() -> Vec<MaterializedStateDependency> {
    ["first_state", "second_state"]
        .into_iter()
        .map(|name| MaterializedStateDependency {
            relay: relay(name),
            policy: MaterializedStatePolicy::RequiredSkip,
        })
        .collect()
}

const DEPENDENCY_READS: &[StateRead] = &[
    StateRead {
        relay: "first_state",
        way: RelayStateReadWay::Dependency(&MaterializedStatePolicy::RequiredSkip),
    },
    StateRead {
        relay: "second_state",
        way: RelayStateReadWay::Dependency(&MaterializedStatePolicy::RequiredSkip),
    },
];

/// The writes of [`routes`] by a node that carries the rows of `carries` into each.
fn route_writes(carries: &'static [&'static str]) -> Vec<Write> {
    let first_arms = RelayWriteWay::RouteErrorArm { position: 0 };
    let mut writes = Vec::new();
    for (relay, way) in [
        ("first_out", RelayWriteWay::Route { position: 0 }),
        ("route_failed", first_arms),
        ("route_rethrown", first_arms),
    ] {
        writes.push(Write {
            relay,
            way,
            flush: Some(flush_each_second()),
            carries,
        });
    }
    writes.push(Write {
        relay: "second_out",
        way: RelayWriteWay::Route { position: 1 },
        flush: None,
        carries,
    });
    writes
}

/// [`route_writes`], and the relay the node's own arms send to.
fn node_writes(carries: &'static [&'static str]) -> Vec<Write> {
    let mut writes = route_writes(carries);
    writes.push(Write {
        relay: "own_failed",
        way: RelayWriteWay::NodeErrorArm,
        flush: None,
        carries,
    });
    writes
}

const INPUTS: &[&str] = &["first_in", "second_in"];

/// Gives the clauses of a processor-shaped Model that name relays the relays every such example
/// uses, and leaves every other field but its `mode` as the generator filled it.
macro_rules! processor_example {
    ($arbitrary:ident, $Variant:ident, $create:ident, $mode:ident, $acknowledgement:expr) => {{
        let mut model = $arbitrary.$create();
        model.from = inputs(INPUTS);
        model.output_routes = routes();
        model.materialized_state = dependencies();
        model.error_arms = own_arms();
        model.mode = $mode;
        Example {
            model: Model::$Variant(model),
            reads: INPUTS,
            acknowledgement: $acknowledgement,
            state: DEPENDENCY_READS,
            writes: node_writes(INPUTS),
        }
    }};
}

/// The example of `kind` that reads its rows in `mode`, or `None` for a kind that reads and writes
/// no relay. The match names every kind, so a new one states here which of the two it is, and what
/// it does with the acknowledgement of a row it reads, before this test compiles.
fn example_of(kind: ModelKind, mode: AckMode) -> Option<Example> {
    let mut arbitrary = Arbitrary::new(&[], Domain::Vocabulary);
    let (passed_on, ends_here) = match mode {
        AckMode::Attached => (RowAcknowledgement::PassedOn, RowAcknowledgement::EndsHere),
        AckMode::Detached => (
            RowAcknowledgement::AnsweredByRelay,
            RowAcknowledgement::AnsweredByRelay,
        ),
    };
    match kind {
        ModelKind::Junction => Some(processor_example!(
            arbitrary,
            Junction,
            create_junction,
            mode,
            passed_on
        )),
        ModelKind::Deduplicator => Some(processor_example!(
            arbitrary,
            Deduplicator,
            create_deduplicator,
            mode,
            passed_on
        )),
        ModelKind::Reorderer => Some(processor_example!(
            arbitrary,
            Reorderer,
            create_reorderer,
            mode,
            passed_on
        )),
        ModelKind::WindowProcessor => Some(processor_example!(
            arbitrary,
            WindowProcessor,
            create_window_processor,
            mode,
            ends_here
        )),
        ModelKind::Inferencer => Some(processor_example!(
            arbitrary,
            Inferencer,
            create_inferencer,
            mode,
            passed_on
        )),
        ModelKind::WasmProcessor => Some(processor_example!(
            arbitrary,
            WasmProcessor,
            create_wasm_processor,
            mode,
            passed_on
        )),
        ModelKind::Reingestor => Some(processor_example!(
            arbitrary,
            Reingestor,
            create_reingestor,
            mode,
            passed_on
        )),
        ModelKind::Correlator => {
            let mut model = arbitrary.create_correlator();
            model.mode = mode;
            model.left = inputs(&["left_in"]);
            model.right = inputs(&["right_in"]);
            model.output_routes = routes();
            model.materialized_state = dependencies();
            model.error_arms = own_arms();
            model.timeout_policy.left = CorrelationTimeoutAction::SendTo {
                relay: relay("left_late"),
            };
            model.timeout_policy.right = CorrelationTimeoutAction::SendTo {
                relay: relay("right_late"),
            };
            let mut writes = route_writes(&["left_in", "right_in"]);
            writes.push(Write {
                relay: "left_late",
                way: RelayWriteWay::CorrelationTimeout,
                flush: None,
                carries: &["left_in"],
            });
            writes.push(Write {
                relay: "right_late",
                way: RelayWriteWay::CorrelationTimeout,
                flush: None,
                carries: &["right_in"],
            });
            writes.push(Write {
                relay: "own_failed",
                way: RelayWriteWay::NodeErrorArm,
                flush: None,
                carries: &["left_in", "right_in"],
            });
            Some(Example {
                model: Model::Correlator(model),
                reads: &["left_in", "right_in"],
                acknowledgement: passed_on,
                state: DEPENDENCY_READS,
                writes,
            })
        }
        ModelKind::Generator => {
            let mut model = arbitrary.create_generator();
            model.materialized_relay = relay("sampled");
            model.output_routes = routes();
            Some(Example {
                model: Model::Generator(model),
                reads: &[],
                acknowledgement: RowAcknowledgement::NoRows,
                state: &[StateRead {
                    relay: "sampled",
                    way: RelayStateReadWay::GeneratorSource,
                }],
                writes: route_writes(&[]),
            })
        }
        ModelKind::Ingestor => {
            let mut model = arbitrary.create_ingestor();
            model.output_routes = routes();
            model.error_arms = own_arms();
            Some(Example {
                model: Model::Ingestor(model),
                reads: &[],
                acknowledgement: RowAcknowledgement::NoRows,
                state: &[],
                writes: node_writes(&[]),
            })
        }
        ModelKind::Emitter => {
            let mut model = arbitrary.create_emitter();
            model.mode = mode;
            model.from = inputs(INPUTS);
            model.materialized_state = dependencies();
            model.flush_policy = flush_each_second();
            model.error_arms = own_arms();
            Some(Example {
                model: Model::Emitter(model),
                reads: INPUTS,
                acknowledgement: ends_here,
                state: DEPENDENCY_READS,
                writes: vec![Write {
                    relay: "own_failed",
                    way: RelayWriteWay::EmitterErrorArm,
                    flush: Some(flush_each_second()),
                    carries: INPUTS,
                }],
            })
        }
        // A relay is read and written only by other nodes.
        ModelKind::Relay => None,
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

/// Every kind in both acknowledgement modes.
fn kinds_and_modes() -> Vec<(ModelKind, AckMode)> {
    let mut cases = Vec::new();
    for kind in ModelKind::iter() {
        cases.push((kind, AckMode::Attached));
        cases.push((kind, AckMode::Detached));
    }
    cases
}

#[test]
fn every_kind_of_node_names_every_relay_it_reads_and_writes() {
    for (kind, mode) in kinds_and_modes() {
        let Some(example) = example_of(kind, mode) else {
            continue;
        };
        assert_eq!(example.model.kind(), kind, "the example is of its own kind");
        let reads = example.reads.iter().map(|name| relay(name));
        let reads = reads.collect::<Vec<_>>();
        let state = example.state.iter().map(|read| relay(read.relay));
        let state = state.collect::<Vec<_>>();
        let written = example.writes.iter().map(|write| relay(write.relay));
        let written = written.collect::<Vec<_>>();
        let mut carried = Vec::with_capacity(example.writes.len());
        for write in &example.writes {
            carried.push(
                write
                    .carries
                    .iter()
                    .map(|name| relay(name))
                    .collect::<Vec<_>>(),
            );
        }

        let mut expected = RelayAccess {
            record_inputs: reads.iter().collect(),
            acknowledgement: example.acknowledgement,
            ..RelayAccess::default()
        };
        for (relay, read) in state.iter().zip(example.state) {
            expected.state_reads.push(RelayStateRead {
                relay,
                way: read.way,
            });
        }
        for ((relay, write), carries) in written.iter().zip(&example.writes).zip(&carried) {
            expected.writes.push(RelayWrite {
                relay,
                way: write.way,
                flush_policy: write.flush.as_ref(),
                carries: carries.iter().collect(),
            });
        }

        assert_eq!(example.model.relay_access(), expected, "{kind:?} {mode:?}");
    }
}

#[test]
fn a_row_a_route_or_a_correlation_timeout_writes_carries_the_acknowledgement_on() {
    for (way, carries_on) in [
        (RelayWriteWay::Route { position: 0 }, true),
        (RelayWriteWay::CorrelationTimeout, true),
        (RelayWriteWay::RouteErrorArm { position: 0 }, false),
        (RelayWriteWay::NodeErrorArm, false),
        (RelayWriteWay::EmitterErrorArm, false),
    ] {
        assert_eq!(way.carries_acknowledgement_on(), carries_on, "{way:?}");
    }
}

#[test]
fn a_relay_and_configuration_read_and_write_no_relay() {
    for variant in ModelVariant::ALL {
        for seed in 0..=u8::MAX {
            let bytes = [seed; 64];
            let model = Arbitrary::new(&bytes, Domain::Vocabulary).model_of(variant);
            if example_of(model.kind(), AckMode::Attached).is_some() {
                continue;
            }
            assert_eq!(model.relay_access(), RelayAccess::default(), "{variant:?}");
        }
    }
}

#[test]
fn a_node_takes_its_work_from_the_rows_it_reads_and_a_generator_from_the_state_it_samples() {
    for (kind, intake) in [
        (ModelKind::Correlator, vec!["left_in", "right_in"]),
        (ModelKind::Generator, vec!["sampled"]),
        (ModelKind::Ingestor, Vec::new()),
    ] {
        let example = example_of(kind, AckMode::Attached).assured("the kind is one of a node");
        let expected = intake.into_iter().map(relay).collect::<Vec<_>>();

        assert_eq!(
            example.model.relay_access().intake().collect::<Vec<_>>(),
            expected.iter().collect::<Vec<_>>(),
            "{kind:?}: a declared dependency only accompanies the rows the node reads"
        );
    }
}
