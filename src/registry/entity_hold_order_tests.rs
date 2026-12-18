use std::{collections::BTreeSet, num::NonZeroUsize};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::Entropy;
use nervix_models::{
    CreateGenerator, DomainSchedule, EntityGateTargets, Model, ModelKind, ModelName,
    NodeParametrization, NodeRef, ProcessorOutputs, RelayName, ScheduledNode, SchemaFingerprint,
};
use nonzero_ext::nonzero;

use super::{EntityHoldOrder, EntityHoldPhase};
use crate::registry::{
    EntityGatePlan,
    test_fixtures::{arms_sending_to, example_graph_models, junction, named, relay},
};

/// Every shape below adds its nodes to these relays. `reader` reads `aside`, and every change
/// below affects it.
const BASE: &str = "
    CREATE UNPACED DOMAIN holds;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA rec_key ( k STRING );
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE VHOST edge holds.example.com;
    CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
    CREATE RELAY input SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY second_input SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY elsewhere SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY middle SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY sampled SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
";

/// A node no change below affects, which writes into the relay `reader` reads.
const KEPT: &str =
    "CREATE JUNCTION kept FROM elsewhere UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;";

const SOURCE: &str = "CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE \
                      BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec TO input \
                      INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;";

const SYNTH: &str = "CREATE GENERATOR synth USING MATERIALIZED STATE sampled EACH 1s \
                     UNPARAMETRIZED TO aside SET k = relay_state.sampled.k, v = \
                     relay_state.sampled.v FLUSH IMMEDIATE;";

fn scheduled(domain: nervix_models::DomainName, models: Vec<Model>) -> DomainSchedule {
    DomainSchedule::new(
        domain,
        models
            .into_iter()
            .map(|model| ScheduledNode::new(model, SchemaFingerprint::from_digest([0; 32]))),
        Vec::new(),
    )
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, named::<ModelName>(name))
}

/// What an alteration that affects `affected` and `reader` holds, and the order it closes it in,
/// in a domain that runs `nodes`.
struct Hold {
    relays: Vec<RelayName>,
    order: EntityHoldOrder,
}

fn hold(case: &str, nodes: &str, affected: &[NodeRef]) -> Hold {
    let (domain, models) = example_graph_models(case, &format!("{BASE}{nodes}"));
    let schedule = scheduled(domain, models);
    let mut affected = affected.to_vec();
    affected.push(node(ModelKind::Junction, "reader"));
    let plan = EntityGatePlan::for_model_change(Some(&schedule), affected.clone(), affected);
    Hold {
        relays: plan.relays().to_vec(),
        order: plan.hold_order(Some(&schedule)),
    }
}

fn relays(names: &[&str]) -> Vec<RelayName> {
    names.iter().map(|name| named(name)).collect()
}

fn phase(closes: &[&str], drains: &[NodeRef]) -> EntityHoldPhase {
    EntityHoldPhase {
        relays: relays(closes),
        targets: EntityGateTargets::Entities(drains.to_vec()),
    }
}

#[test]
fn a_hold_closes_everything_at_once_when_no_affected_node_delivers_into_it() {
    let changed = node(ModelKind::Junction, "changed");

    let hold = hold(
        "apart",
        "CREATE JUNCTION changed FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;",
        &[changed],
    );

    assert_eq!(hold.relays, relays(&["input"]));
    assert_eq!(hold.order, EntityHoldOrder::default());
}

#[test]
fn a_relay_another_node_writes_into_closes_once_the_changed_node_has_drained_however_it_writes() {
    struct Case {
        way: &'static str,
        kind: ModelKind,
        changed: &'static str,
        closes: &'static [&'static str],
    }

    for case in [
        Case {
            way: "a route",
            kind: ModelKind::Junction,
            changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                        TO aside INHERIT ALL FLUSH IMMEDIATE;",
            closes: &["input"],
        },
        Case {
            way: "a route's error arm",
            kind: ModelKind::Junction,
            changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                        TO other INHERIT ALL FLUSH IMMEDIATE
                        ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;",
            closes: &["input"],
        },
        Case {
            way: "the node's own error arm",
            kind: ModelKind::Junction,
            changed: "CREATE JUNCTION changed FROM input FILTER WHERE 10 / input.v > 0
                        UNPARAMETRIZED
                        ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                        TO other INHERIT ALL FLUSH IMMEDIATE;",
            closes: &["input"],
        },
        Case {
            way: "an emitter's error arm",
            kind: ModelKind::Emitter,
            changed: "CREATE CLIENT CONSUMER EMITTER changed FROM input TO SCHEMA rec
                        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
                        ON REJECTED ERROR SEND TO aside SET k = input.k, v = input.v;",
            closes: &["input"],
        },
        Case {
            way: "a correlation timeout",
            kind: ModelKind::Correlator,
            changed: "CREATE CORRELATOR changed LEFT FROM input RIGHT FROM second_input
                        CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
                        MATCH EARLIEST MAX TIME 30s
                        ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                        TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;",
            closes: &["input", "second_input"],
        },
    ] {
        let changed = node(case.kind, "changed");

        let hold = hold(
            case.way,
            &format!("{KEPT}{}", case.changed),
            std::slice::from_ref(&changed),
        );

        let mut held = vec!["aside"];
        held.extend(case.closes);
        assert_eq!(hold.relays, relays(&held), "{}", case.way);
        assert_eq!(
            hold.order.phases(),
            [phase(case.closes, &[changed])],
            "{}: what the changed node holds leaves it while `aside` is still open",
            case.way
        );
    }
}

#[test]
fn relays_close_upstream_first_whatever_the_nodes_between_them_are_called() {
    let first = node(ModelKind::Junction, "z_first");
    let second = node(ModelKind::Junction, "a_second");
    let beside = node(ModelKind::Junction, "beside");

    let hold = hold(
        "chain",
        &format!(
            "{KEPT}
             CREATE JUNCTION z_first FROM input UNPARAMETRIZED
               TO middle INHERIT ALL FLUSH IMMEDIATE;
             CREATE JUNCTION a_second FROM middle UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;
             CREATE JUNCTION beside FROM second_input UNPARAMETRIZED
               TO aside INHERIT ALL FLUSH IMMEDIATE;"
        ),
        &[first.clone(), second.clone(), beside.clone()],
    );

    assert_eq!(
        hold.relays,
        relays(&["aside", "input", "middle", "second_input"]),
        "the relay only `z_first` writes into closes too, so `a_second` can drain before `aside` \
         closes"
    );
    assert_eq!(
        hold.order.phases(),
        [
            phase(&["input", "second_input"], &[beside, first]),
            phase(&["middle"], &[second]),
        ]
    );
}

#[test]
fn rows_that_travel_through_a_node_the_change_leaves_alone_still_reach_the_hold() {
    let changed = node(ModelKind::Junction, "changed");

    let hold = hold(
        "through",
        "CREATE JUNCTION changed FROM input UNPARAMETRIZED TO middle INHERIT ALL FLUSH IMMEDIATE;
         CREATE JUNCTION between FROM middle UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;",
        std::slice::from_ref(&changed),
    );

    assert_eq!(hold.relays, relays(&["aside", "input"]));
    assert_eq!(hold.order.phases(), [phase(&["input"], &[changed])]);
}

#[test]
fn ingestors_drain_before_any_relay_closes() {
    let source = node(ModelKind::Ingestor, "source");
    let changed = node(ModelKind::Junction, "changed");
    let nodes = format!(
        "{KEPT}{SOURCE}
         CREATE JUNCTION changed FROM input UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;"
    );

    let both = hold("source", &nodes, &[source.clone(), changed.clone()]);
    assert_eq!(both.relays, relays(&["aside", "input"]));
    assert_eq!(
        both.order.phases(),
        [
            phase(&[], std::slice::from_ref(&source)),
            phase(&["input"], &[changed]),
        ]
    );

    let source_alone = hold("source alone", &nodes, std::slice::from_ref(&source));
    assert_eq!(source_alone.relays, relays(&["aside"]));
    assert_eq!(
        source_alone.order.phases(),
        [phase(&[], std::slice::from_ref(&source))]
    );

    let (domain, models) = example_graph_models("nothing held", &format!("{BASE}{SOURCE}"));
    let affected = [source];
    let schedule = scheduled(domain, models);
    let plan =
        EntityGatePlan::for_model_change(Some(&schedule), affected.clone(), affected.clone());
    assert!(plan.relays().is_empty());
    assert_eq!(
        plan.hold_order(Some(&schedule)),
        EntityHoldOrder::default(),
        "a hold that closes no relay suspends its ingestors at once"
    );
}

#[test]
fn without_the_schedule_the_domain_runs_a_hold_closes_everything_at_once() {
    let plan = EntityGatePlan::from_commit_plan(nervix_models::TransactionEntityGatePlan {
        targets: EntityGateTargets::Entities(vec![node(ModelKind::Junction, "changed")]),
        relays: relays(&["input"]),
    });

    assert_eq!(plan.hold_order(None), EntityHoldOrder::default());
}

#[test]
fn a_generator_drains_once_the_relay_it_samples_is_closed() {
    let synth = node(ModelKind::Generator, "synth");
    let feeder = node(ModelKind::Junction, "feeder");

    let alone = hold(
        "generator",
        &format!("{KEPT}{SYNTH}"),
        std::slice::from_ref(&synth),
    );
    assert_eq!(alone.relays, relays(&["aside", "sampled"]));
    assert_eq!(
        alone.order.phases(),
        [phase(&["sampled"], std::slice::from_ref(&synth))]
    );

    let fed = hold(
        "fed generator",
        &format!(
            "{KEPT}{SYNTH}
             CREATE JUNCTION feeder FROM input UNPARAMETRIZED
               TO sampled INHERIT ALL FLUSH IMMEDIATE;"
        ),
        &[synth.clone(), feeder.clone()],
    );
    assert_eq!(fed.relays, relays(&["aside", "input", "sampled"]));
    assert_eq!(
        fed.order.phases(),
        [phase(&["input"], &[feeder]), phase(&["sampled"], &[synth])]
    );
}

/// The relays a generated graph's nodes read and write. A node writes only into relays that come
/// after every one it takes its work from, so no generated graph has a loop, and which relays a
/// node reads has nothing to do with its name.
const GENERATED_RELAYS: [&str; 6] = ["r0", "r1", "r2", "r3", "r4", "r5"];

/// A running graph without a loop, and the nodes of it an alteration affects.
struct GeneratedAlteration {
    schedule: DomainSchedule,
    affected: Vec<NodeRef>,
}

impl GeneratedAlteration {
    /// Up to seven nodes, each a junction of one or two inputs with a route and perhaps an error
    /// arm of its own, or a generator. Any of them may be affected.
    fn draw(entropy: &mut Entropy<'_>) -> Self {
        let mut models = GENERATED_RELAYS.map(|name| relay(name, "rec")).to_vec();
        let mut affected = Vec::new();
        for index in 0..entropy.count(7) {
            let name = format!("n{index}");
            let [first, second] = [(); 2].map(|()| entropy.index(nonzero!(5_usize)));
            let later = GENERATED_RELAYS
                .iter()
                .copied()
                .skip(first.max(second))
                .skip(1)
                .collect::<Vec<_>>();
            let into = Self::pick(entropy, &later);
            let model = match entropy.byte() % 4 {
                0 => Self::generator(&name, GENERATED_RELAYS[first], into),
                shape => {
                    let inputs = if shape < 3 {
                        vec![GENERATED_RELAYS[first], GENERATED_RELAYS[second]]
                    } else {
                        vec![GENERATED_RELAYS[first]]
                    };
                    let Model::Junction(mut model) = junction(&name, &inputs, into) else {
                        unreachable!("the fixture builds a junction");
                    };
                    if entropy.flag() {
                        let failed = Self::pick(entropy, &later);
                        model.error_arms = arms_sending_to(failed);
                    }
                    Model::Junction(model)
                }
            };
            if entropy.flag() {
                affected.push(model.node_ref());
            }
            models.push(model);
        }
        Self {
            schedule: scheduled(named("generated"), models),
            affected,
        }
    }

    fn pick(entropy: &mut Entropy<'_>, relays: &[&'static str]) -> &'static str {
        let count = NonZeroUsize::new(relays.len());
        let count = count.assured("a generated node never takes its work from the last relay");
        relays[entropy.index(count)]
    }

    fn generator(name: &str, source: &str, into: &str) -> Model {
        Model::Generator(CreateGenerator {
            labels: Default::default(),
            name: named(name),
            materialized_relay: named(source),
            parametrized_by: NodeParametrization::unparametrized(),
            each: "1s".parse().assured("one second is a valid cadence"),
            output_routes: ProcessorOutputs::single(named(into)),
        })
    }

    fn intake(&self, node: &NodeRef) -> BTreeSet<RelayName> {
        let node = self.schedule.nodes.get(node);
        let node = node.assured("the test asks only for generated nodes");
        node.config.relay_access().intake().cloned().collect()
    }

    /// Every relay the rows leaving one of `relays` reach, through any number of nodes, and those
    /// relays themselves.
    fn reached_from(&self, relays: BTreeSet<RelayName>) -> BTreeSet<RelayName> {
        let mut reached = relays;
        loop {
            let before = reached.len();
            for node in self.schedule.nodes.values() {
                let access = node.config.relay_access();
                if access.intake().any(|relay| reached.contains(relay)) {
                    reached.extend(access.writes.iter().map(|write| write.relay.clone()));
                }
            }
            if reached.len() == before {
                return reached;
            }
        }
    }

    /// Every relay the rows leaving `node` reach.
    fn reached_by(&self, node: &NodeRef) -> BTreeSet<RelayName> {
        let node = self.schedule.nodes.get(node);
        let node = node.assured("the test asks only for generated nodes");
        let writes = node.config.relay_access().writes;
        self.reached_from(writes.iter().map(|write| write.relay.clone()).collect())
    }

    /// The relays the alteration has to hold: an affected node takes its work from each, and either
    /// a node the alteration leaves alone writes into it, nothing does, or its rows travel on into
    /// such a relay.
    fn relays_to_hold(&self) -> BTreeSet<RelayName> {
        let mut taken_from = BTreeSet::new();
        for node in &self.affected {
            taken_from.extend(self.intake(node));
        }
        let mut written_by_affected_alone = BTreeSet::new();
        for relay in &taken_from {
            let mut writers = Vec::new();
            for node in self.schedule.nodes.values() {
                let access = node.config.relay_access();
                if access.writes.iter().any(|write| write.relay == relay) {
                    writers.push(node.identity());
                }
            }
            if !writers.is_empty() && writers.iter().all(|writer| self.affected.contains(writer)) {
                written_by_affected_alone.insert(relay.clone());
            }
        }
        let held = taken_from
            .difference(&written_by_affected_alone)
            .cloned()
            .collect::<BTreeSet<_>>();
        taken_from
            .into_iter()
            .filter(|relay| !self.reached_from([relay.clone()].into()).is_disjoint(&held))
            .collect()
    }
}

/// A hold empties every affected node without one of them ever waiting at a relay the hold has
/// closed. Each phase drains nodes that can take nothing more in and whose rows reach no relay
/// closed so far, and once the phases are over no affected node is left whose rows reach a relay
/// the whole hold closes. No order needs fewer phases, since every later phase waits for a node of
/// the phase before it.
#[test]
fn bolero_every_affected_node_drains_before_its_rows_would_meet_a_closed_relay() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let alteration = GeneratedAlteration::draw(&mut Entropy::new(bytes));
            let affected = alteration.affected.clone();
            let plan = EntityGatePlan::for_model_change(
                Some(&alteration.schedule),
                affected.clone(),
                affected,
            );
            let held = plan.relays().iter().cloned().collect::<BTreeSet<_>>();
            assert_eq!(held, alteration.relays_to_hold());

            let order = plan.hold_order(Some(&alteration.schedule));
            let mut closed = BTreeSet::new();
            let mut drained = BTreeSet::new();
            let mut before = None::<BTreeSet<RelayName>>;
            for phase in order.phases() {
                assert!(!phase.relays().is_empty(), "{order:?} closes nothing once");
                for relay in phase.relays() {
                    assert!(held.contains(relay), "{order:?} closes {relay:?} unplanned");
                    assert!(closed.insert(relay.clone()), "{relay:?} closes twice");
                }
                let mut reached = BTreeSet::new();
                for node in phase.targets().entities() {
                    assert!(alteration.affected.contains(&node), "{node:?} stays as is");
                    let intake = alteration.intake(&node);
                    assert!(intake.is_subset(&closed), "{node:?} still takes rows in");
                    let delivers_into = alteration.reached_by(&node);
                    assert!(
                        delivers_into.is_disjoint(&closed),
                        "{node:?} waits at a relay {order:?} has closed"
                    );
                    if let Some(before) = &before {
                        assert!(
                            !intake.is_disjoint(before),
                            "{node:?} could have drained one phase earlier in {order:?}"
                        );
                    }
                    reached.extend(delivers_into);
                    assert!(drained.insert(node), "a node drains once in {order:?}");
                }
                before = Some(reached);
            }
            for node in &alteration.affected {
                assert!(
                    drained.contains(node) || alteration.reached_by(node).is_disjoint(&held),
                    "{node:?} would wait at a relay the whole hold closes after {order:?}"
                );
            }
        });
}
