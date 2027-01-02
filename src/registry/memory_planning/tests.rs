//! Tests of the memory plans the statements of a graph lead to.

use nervix_models::{
    InheritedPartitionLayout, ModelIndex, OwnershipStateComponent, PartitionTopology, PlannedMemory,
};
use nonzero_ext::nonzero;

use super::*;
use crate::registry::{
    domain_state::DomainState,
    memory_fixtures::{MIB, SHOP, ShopServers, node, shop, shop_graph},
    test_fixtures::{example_graph_models, named},
};

/// The plans of `graph` when the partitions `topology` names have been reported.
fn observed(
    graph: &ActiveGraph,
    topology: &PartitionTopology,
) -> error_stack::Result<GraphMemory, MemoryPlanningError> {
    let graph = graph
        .resolve_partition_topology(&shop(), topology, None, None)
        .expect("the reported partitions fit the graph");
    let partitions = graph.parametrizer_partitions(topology, None);
    GraphMemory::of_graph(&graph, &partitions, &PartitionEpochs::default())
}

fn memory(statements: &str) -> GraphMemory {
    observed(&shop_graph(statements), &PartitionTopology::default())
        .expect("every size can be read")
}

/// The report that the input of `parametrizer` has `partitions` partitions.
fn reported(parametrizer: &str, partitions: std::num::NonZeroU16) -> PartitionTopology {
    PartitionTopology {
        parametrizers: BTreeMap::from([(
            named(parametrizer),
            InheritedPartitionLayout::Identity(partitions),
        )]),
        ..PartitionTopology::default()
    }
}

fn plan<'a>(memory: &'a GraphMemory, kind: ModelKind, name: &str) -> &'a NodeMemoryPlan {
    memory
        .plan(&node(kind, name))
        .unwrap_or_else(|| panic!("{kind:?} {name} has a plan"))
}

fn held(kind: PlannedHoldingKind, per: HeldPer, limit: HoldingLimit) -> PlannedHolding {
    PlannedHolding { kind, per, limit }
}

fn per_branch_of(parametrizer: &str) -> HeldPer {
    HeldPer::Branch {
        parametrizer: named(parametrizer),
    }
}

fn mebibytes(count: u64) -> HoldingLimit {
    HoldingLimit::Bytes(count * MIB)
}

fn collected(relay: &str) -> PlannedHoldingKind {
    PlannedHoldingKind::CollectedInput {
        relay: named(relay),
    }
}

fn output(relay: &str) -> PlannedHoldingKind {
    output_in(relay, nonzero!(1u64))
}

fn output_in(relay: &str, buffers: NonZeroU64) -> PlannedHoldingKind {
    PlannedHoldingKind::RouteOutput {
        relay: named(relay),
        buffers,
    }
}

fn errors_for(relay: &str, buffers: NonZeroU64) -> PlannedHoldingKind {
    PlannedHoldingKind::ErrorOutput {
        relay: named(relay),
        buffers,
    }
}

fn runs(plan: &NodeMemoryPlan) -> &[PlannedUnitRun] {
    let PlannedUnits::Scheduled { runs } = plan.units() else {
        panic!(
            "the units of {:?} are known: {:?}",
            plan.node(),
            plan.units()
        );
    };
    runs
}

/// What a run counts of the only parametrizer it counts by.
fn only_count(run: &PlannedUnitRun, counts: &BTreeMap<ParametrizerName, u64>) -> u64 {
    let counts = counts.values().copied().collect::<Vec<_>>();
    let [count] = counts.as_slice() else {
        panic!("the plan names one parametrizer: {run:?}");
    };
    *count
}

/// The units of a plan with the branches each of its runs serves of its only parametrizer.
fn branches_by_range(plan: &NodeMemoryPlan) -> Vec<(PlannedUnitRange, u64)> {
    runs(plan)
        .iter()
        .map(|run| (run.range, only_count(run, &run.branches)))
        .collect()
}

/// The units of a plan with the partitions each of its runs reads of its only parametrizer.
fn partitions_by_range(plan: &NodeMemoryPlan) -> Vec<(PlannedUnitRange, u64)> {
    runs(plan)
        .iter()
        .map(|run| (run.range, only_count(run, &run.partitions)))
        .collect()
}

fn partitions(first: u32, last: u32) -> PlannedUnitRange {
    PlannedUnitRange::Partitions { first, last }
}

fn instances(first: u64, last: u64) -> PlannedUnitRange {
    PlannedUnitRange::Instances { first, last }
}

/// One graph with a node of every kind that runs, each with every clause that limits it.
const EVERY_KIND: &str = "
    CREATE SCHEMA features ( tenant STRING, vector ARRAY<F32, 2> );
    CREATE SCHEMA scores ( tenant STRING );
    CREATE SCHEMA running ( total ARRAY<F32, 2> );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1000
      EVICT LRU;
    CREATE PARAMETRIZER by_amount SCHEMA amount_key TTL 5m MAX BRANCHES 50 EVICT LRU;
    CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant CAPACITY 8
      WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY audit SCHEMA orders UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY joined SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE RELAY fresh SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE RELAY ordered SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE RELAY paired SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE RELAY totals SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE RELAY guests SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE RELAY sampled SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE RELAY vectors SCHEMA features PARAMETRIZED BY by_tenant;
    CREATE RELAY scored SCHEMA scores PARAMETRIZED BY by_tenant;
    CREATE RELAY amounts SCHEMA orders PARAMETRIZED BY by_amount;
    CREATE HASH MAP names KEY tenant FROM RESOURCE bundle VERSION 1 PATH 'names.jsonl'
      DECODE USING order_codec;
    CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING order_codec
      TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1s MAX BATCH SIZE 1MiB
      TO audit INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 5MiB;
    CREATE KAFKA TOPIC INGESTOR reader FROM broker TOPIC 'orders' OFFSET BY DOMAIN MODE NO ACK
      ON QUIESCE SUSPEND DECODE USING order_codec
      TO audit INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 2MiB;
    CREATE JUNCTION forward FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
      PARAMETRIZED BY by_tenant TO joined INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE JUNCTION unlimited FROM incoming COLLECT FOR 100ms
      PARAMETRIZED BY by_tenant TO joined INHERIT ALL FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR first_seen FROM incoming DEDUPLICATE ON SCHEMA order_key INHERIT id
      MAX TIME 10m PARAMETRIZED BY by_tenant
      TO fresh INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE REORDERER release FROM incoming BY SCHEMA order_key INHERIT id MAX TIME 10s
      PARAMETRIZED BY by_tenant TO ordered INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE CORRELATOR pairs LEFT FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
      RIGHT FROM fresh COLLECT FOR 100ms MAX BATCH SIZE 3MiB
      CORRELATE BY SCHEMA order_key LEFT INHERIT id RIGHT INHERIT id MATCH EARLIEST MAX TIME 1m
      ON CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY by_tenant
      TO paired SET tenant = left.tenant, id = left.id, amount = right.amount
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE WINDOW PROCESSOR summed FROM incoming WIDTH 3 MESSAGES STEP 3 MESSAGES
      MAX STATE SIZE 3MiB PARAMETRIZED BY by_tenant
      TO totals SET tenant = FIRST(input.tenant), id = FIRST(input.id),
        amount = FIRST(input.amount);
    CREATE WINDOW PROCESSOR open_ended FROM incoming WIDTH 3 MESSAGES STEP 3 MESSAGES
      PARAMETRIZED BY by_tenant
      TO totals SET tenant = FIRST(input.tenant), id = FIRST(input.id),
        amount = FIRST(input.amount);
    CREATE WASM PROCESSOR custom FROM incoming USING RESOURCE guest VERSION 1 FILE 'guest.wasm'
      MAX FUEL 1000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 PARAMETRIZED BY by_tenant
      TO guests SET tenant = tenant, id = id, amount = amount;
    CREATE WASM PROCESSOR without_tables FROM incoming USING RESOURCE guest VERSION 1
      FILE 'guest.wasm' MAX FUEL 1000000 MAX MEMORY 1MiB MAX TABLE ELEMENTS 0
      PARAMETRIZED BY by_tenant TO guests SET tenant = tenant, id = id, amount = amount;
    CREATE INFERENCER stateless FROM vectors USING RESOURCE model VERSION 1 FILE 'model.onnx'
      WORKING MEMORY RELEASED INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector }
      OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } PARAMETRIZED BY by_tenant
      TO scored SET tenant = branch.tenant FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE INFERENCER stateful FROM vectors USING RESOURCE model VERSION 1 FILE 'model.onnx'
      WORKING MEMORY RELEASED INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector,
        'state_in' DENSE TENSOR<F32>[2] = state.total }
      STATE SCHEMA running INITIALIZE { total = ZEROS }
        SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
      OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } PARAMETRIZED BY by_tenant
      TO scored SET tenant = branch.tenant FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE GENERATOR sampler USING MATERIALIZED STATE incoming EACH 1s PARAMETRIZED BY by_tenant
      TO sampled SET tenant = relay_state.incoming.tenant, id = relay_state.incoming.id,
        amount = relay_state.incoming.amount FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE REINGESTOR regroup FROM incoming COLLECT FOR 100ms MAX BATCH SIZE 2MiB
      TO amounts INHERIT ALL PARAMETRIZED BY by_amount SET amount = input.amount
        FLUSH EACH 1s MAX BATCH SIZE 1MiB
      TO audit INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE KAFKA TOPIC EMITTER sender FROM incoming, fresh COLLECT FOR 100ms MAX BATCH SIZE 2MiB
      TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
      ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 10MiB;
";

/// What one node of [`EVERY_KIND`] holds, and for whom its copies run.
struct Expected {
    node: NodeRef,
    holdings: Vec<PlannedHolding>,
    copies: RunningCopies,
}

fn expected(
    kind: ModelKind,
    name: &str,
    copies: RunningCopies,
    holdings: Vec<PlannedHolding>,
) -> Expected {
    Expected {
        node: node(kind, name),
        holdings,
        copies,
    }
}

#[test]
fn every_kind_counts_each_thing_its_statement_lets_it_hold() {
    let no_limit = || without_limit(UnlimitedHolding::NoLimitToDeclare);
    let per_tenant = || per_branch_of("by_tenant");
    let for_tenants = || copies_of(Some(&named("by_tenant")));
    let once = || copies_of(None);
    let saves = || PlannedHoldingKind::GuestSaves {
        saves: nonzero!(2u64),
    };
    let expectations = [
        expected(
            ModelKind::Relay,
            "incoming",
            for_tenants(),
            vec![
                held(
                    PlannedHoldingKind::RelayBatches {
                        capacity: nonzero!(8u64),
                    },
                    per_tenant(),
                    mebibytes(1),
                ),
                held(
                    PlannedHoldingKind::MaterializedRow,
                    per_tenant(),
                    no_limit(),
                ),
            ],
        ),
        expected(
            ModelKind::Relay,
            "audit",
            once(),
            vec![
                held(
                    PlannedHoldingKind::RelayBatches {
                        capacity: nonzero!(1u64),
                    },
                    HeldPer::Unit,
                    mebibytes(5),
                ),
                held(
                    PlannedHoldingKind::MaterializedRow,
                    HeldPer::Unit,
                    no_limit(),
                ),
            ],
        ),
        expected(
            ModelKind::Ingestor,
            "intake",
            RunningCopies {
                parametrizers: BTreeSet::from([named("by_tenant")]),
                outside_branches: true,
            },
            vec![
                held(PlannedHoldingKind::PausedInput, HeldPer::Unit, mebibytes(4)),
                held(output("incoming"), per_tenant(), mebibytes(1)),
                held(output("audit"), HeldPer::Unit, mebibytes(5)),
            ],
        ),
        expected(
            ModelKind::Ingestor,
            "reader",
            once(),
            vec![held(output("audit"), HeldPer::Unit, mebibytes(2))],
        ),
        expected(
            ModelKind::Junction,
            "forward",
            for_tenants(),
            vec![
                held(collected("incoming"), per_tenant(), mebibytes(2)),
                held(output("joined"), per_tenant(), mebibytes(1)),
            ],
        ),
        expected(
            ModelKind::Junction,
            "unlimited",
            for_tenants(),
            vec![
                held(
                    collected("incoming"),
                    per_tenant(),
                    without_limit(UnlimitedHolding::CollectWithoutMaxBatchSize),
                ),
                held(
                    output("joined"),
                    per_tenant(),
                    without_limit(UnlimitedHolding::FlushImmediate),
                ),
            ],
        ),
        expected(
            ModelKind::Deduplicator,
            "first_seen",
            for_tenants(),
            vec![
                held(PlannedHoldingKind::RememberedKeys, per_tenant(), no_limit()),
                held(output("fresh"), per_tenant(), mebibytes(1)),
            ],
        ),
        expected(
            ModelKind::Reorderer,
            "release",
            for_tenants(),
            vec![
                held(PlannedHoldingKind::OrderingKeys, per_tenant(), no_limit()),
                held(output("ordered"), per_tenant(), mebibytes(1)),
            ],
        ),
        expected(
            ModelKind::Correlator,
            "pairs",
            for_tenants(),
            vec![
                held(collected("incoming"), per_tenant(), mebibytes(2)),
                held(collected("fresh"), per_tenant(), mebibytes(3)),
                held(PlannedHoldingKind::WaitingRecords, per_tenant(), no_limit()),
                held(output("paired"), per_tenant(), mebibytes(1)),
            ],
        ),
        expected(
            ModelKind::WindowProcessor,
            "summed",
            for_tenants(),
            vec![held(
                PlannedHoldingKind::WindowState,
                per_tenant(),
                mebibytes(3),
            )],
        ),
        expected(
            ModelKind::WindowProcessor,
            "open_ended",
            for_tenants(),
            vec![held(
                PlannedHoldingKind::WindowState,
                per_tenant(),
                without_limit(UnlimitedHolding::WithoutMaxStateSize),
            )],
        ),
        expected(
            ModelKind::WasmProcessor,
            "custom",
            for_tenants(),
            vec![
                held(PlannedHoldingKind::UndecidedInput, per_tenant(), no_limit()),
                held(PlannedHoldingKind::GuestMemory, per_tenant(), mebibytes(64)),
                held(
                    PlannedHoldingKind::GuestTables { elements: 4_096 },
                    per_tenant(),
                    HoldingLimit::Bytes(8),
                ),
                held(saves(), per_tenant(), mebibytes(64)),
            ],
        ),
        expected(
            ModelKind::WasmProcessor,
            "without_tables",
            for_tenants(),
            vec![
                held(PlannedHoldingKind::UndecidedInput, per_tenant(), no_limit()),
                held(PlannedHoldingKind::GuestMemory, per_tenant(), mebibytes(1)),
                held(saves(), per_tenant(), mebibytes(1)),
            ],
        ),
        expected(
            ModelKind::Inferencer,
            "stateless",
            for_tenants(),
            vec![held(output("scored"), per_tenant(), mebibytes(1))],
        ),
        expected(
            ModelKind::Inferencer,
            "stateful",
            for_tenants(),
            vec![
                held(
                    PlannedHoldingKind::CarriedState,
                    per_tenant(),
                    HoldingLimit::Bytes(8),
                ),
                held(output("scored"), per_tenant(), mebibytes(1)),
            ],
        ),
        expected(
            ModelKind::Generator,
            "sampler",
            for_tenants(),
            vec![held(output("sampled"), per_tenant(), mebibytes(1))],
        ),
        expected(
            ModelKind::Reingestor,
            "regroup",
            RunningCopies {
                parametrizers: BTreeSet::from([named("by_amount")]),
                outside_branches: true,
            },
            vec![
                held(collected("incoming"), HeldPer::Unit, mebibytes(2)),
                held(
                    output_in("amounts", nonzero!(2u64)),
                    per_branch_of("by_amount"),
                    mebibytes(1),
                ),
                held(
                    output_in("audit", nonzero!(2u64)),
                    HeldPer::Unit,
                    mebibytes(1),
                ),
            ],
        ),
        expected(
            ModelKind::Emitter,
            "sender",
            once(),
            vec![
                held(collected("incoming"), HeldPer::Unit, mebibytes(2)),
                held(collected("fresh"), HeldPer::Unit, mebibytes(2)),
                held(PlannedHoldingKind::Emission, HeldPer::Unit, mebibytes(10)),
            ],
        ),
        expected(
            ModelKind::Lookup,
            "names",
            once(),
            vec![held(
                PlannedHoldingKind::HashMapRows,
                HeldPer::Unit,
                no_limit(),
            )],
        ),
    ];

    let memory = memory(EVERY_KIND);
    for Expected {
        node,
        holdings,
        copies,
    } in &expectations
    {
        let plan = memory
            .plan(node)
            .unwrap_or_else(|| panic!("{node:?} has a plan"));
        assert_eq!(plan.holdings(), holdings, "{node:?}");
        assert_eq!(plan.copies(), copies, "{node:?}");
        assert_eq!(plan.request(), None, "{node:?}");
    }
    let planned = memory.plans().map(|plan| plan.node().kind);
    let planned = planned.map(|kind| kind.as_str()).collect::<BTreeSet<_>>();
    let covered = expectations.iter().map(|expected| expected.node.kind);
    let covered = covered.map(|kind| kind.as_str()).collect::<BTreeSet<_>>();
    assert_eq!(planned, covered);
}

#[test]
fn every_kind_that_runs_has_a_plan_and_nothing_else_has() {
    let graph = shop_graph(EVERY_KIND);
    let memory = observed(&graph, &PartitionTopology::default()).expect("every size can be read");
    let mut kinds = BTreeSet::new();
    for node in graph.graph.node_weights() {
        let runs = node.kind.is_schedulable() && node.kind != ModelKind::Parametrizer;
        assert_eq!(memory.plan(&node.node_ref()).is_some(), runs, "{node:?}");
        if runs {
            kinds.insert(node.kind.as_str());
        }
    }
    let schedulable = <ModelKind as strum::IntoEnumIterator>::iter()
        .filter(|kind| kind.is_schedulable() && *kind != ModelKind::Parametrizer)
        .map(|kind| kind.as_str())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        kinds, schedulable,
        "the graph has a node of every kind that runs"
    );
}

/// [`EVERY_KIND`] where every node that can read materialized state reads that of `incoming` with
/// `policy`.
fn every_kind_reading_state(policy: &MaterializedStatePolicy) -> ActiveGraph {
    let (domain, models) = example_graph_models("memory planning", &format!("{SHOP}{EVERY_KIND}"));
    let mut index = ModelIndex::default();
    for mut model in models {
        let dependencies = match &mut model {
            Model::Junction(junction) => Some(&mut junction.materialized_state),
            Model::Deduplicator(deduplicator) => Some(&mut deduplicator.materialized_state),
            Model::Reorderer(reorderer) => Some(&mut reorderer.materialized_state),
            Model::Correlator(correlator) => Some(&mut correlator.materialized_state),
            Model::WindowProcessor(window) => Some(&mut window.materialized_state),
            Model::Inferencer(inferencer) => Some(&mut inferencer.materialized_state),
            Model::WasmProcessor(processor) => Some(&mut processor.materialized_state),
            Model::Reingestor(reingestor) => Some(&mut reingestor.materialized_state),
            Model::Emitter(emitter) => Some(&mut emitter.materialized_state),
            _ => None,
        };
        if let Some(dependencies) = dependencies {
            dependencies.push(MaterializedStateDependency {
                relay: named("incoming"),
                policy: policy.clone(),
            });
        }
        index.insert(model);
    }
    DomainState::build(&domain, &index)
        .expect("every node may read the state of a relay with its own parametrizer")
        .graph
}

#[test]
fn a_required_wait_holds_at_most_one_batch_from_the_largest_input() {
    let without = memory(EVERY_KIND);
    let expected_limit = |kind: ModelKind, name: &str| match (kind, name) {
        (ModelKind::Junction, "forward") => mebibytes(2),
        (ModelKind::Junction, "unlimited") => {
            without_limit(UnlimitedHolding::CollectWithoutMaxBatchSize)
        }
        (ModelKind::Correlator, "pairs") => mebibytes(3),
        (ModelKind::Inferencer, "stateless" | "stateful") => HoldingLimit::Bytes(0),
        (
            ModelKind::Deduplicator
            | ModelKind::Reorderer
            | ModelKind::WindowProcessor
            | ModelKind::WasmProcessor,
            _,
        ) => mebibytes(1),
        other => panic!("unexpected processor in EVERY_KIND: {other:?}"),
    };
    for (policy, waits) in [
        (MaterializedStatePolicy::RequiredWait, true),
        (MaterializedStatePolicy::RequiredSkip, false),
    ] {
        let memory = observed(
            &every_kind_reading_state(&policy),
            &PartitionTopology::default(),
        )
        .expect("every size can be read");
        let mut waiting = BTreeSet::new();
        for plan in memory.plans() {
            let mut holdings = plan.holdings().to_vec();
            let position = holdings
                .iter()
                .position(|holding| holding.kind == PlannedHoldingKind::WaitingInput);
            if let Some(position) = position {
                assert_eq!(
                    holdings.remove(position),
                    held(
                        PlannedHoldingKind::WaitingInput,
                        per_branch_of("by_tenant"),
                        expected_limit(plan.node().kind, plan.node().identifier.as_str()),
                    ),
                    "{:?}",
                    plan.node()
                );
                waiting.insert(plan.node().kind.as_str());
            }
            let before = without
                .plan(plan.node())
                .unwrap_or_else(|| panic!("{:?} has a plan", plan.node()));
            assert_eq!(holdings, before.holdings(), "{:?}", plan.node());
        }
        let mut processors = BTreeSet::new();
        if waits {
            for kind in [
                ModelKind::Junction,
                ModelKind::Deduplicator,
                ModelKind::Reorderer,
                ModelKind::Correlator,
                ModelKind::WindowProcessor,
                ModelKind::Inferencer,
                ModelKind::WasmProcessor,
            ] {
                processors.insert(kind.as_str());
            }
        }
        assert_eq!(
            waiting, processors,
            "a reingestor and an emitter take no more input while a batch waits: {policy:?}"
        );
    }
}

#[test]
fn a_required_wait_bounds_waiting_input_across_multiple_and_unbounded_inputs() {
    let memory = memory(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 10 EVICT LRU;
         CREATE RELAY small SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY large SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY unbounded SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY profiles SCHEMA orders PARAMETRIZED BY by_tenant
           WITH MATERIALIZED STATE LAST BY TIMESTAMP;
         CREATE RELAY out SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE HTTP ENDPOINT INGESTOR writer FROM ingress MODE NO ACK
           ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING order_codec
           TO small INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
             FLUSH EACH 1s MAX BATCH SIZE 1MiB
           TO large INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
             FLUSH EACH 1s MAX BATCH SIZE 4MiB
           TO unbounded INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
             FLUSH IMMEDIATE;
         CREATE JUNCTION multi_bounded FROM small, large PARAMETRIZED BY by_tenant
           USING MATERIALIZED STATE profiles REQUIRED WAIT
           TO out INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
         CREATE JUNCTION multi_unbounded FROM small, unbounded PARAMETRIZED BY by_tenant
           USING MATERIALIZED STATE profiles REQUIRED WAIT
           TO out INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
         CREATE JUNCTION collected_bounded FROM unbounded COLLECT FOR 100ms MAX BATCH SIZE 2MiB
           PARAMETRIZED BY by_tenant
           USING MATERIALIZED STATE profiles REQUIRED WAIT
           TO out INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
         CREATE CORRELATOR corr_mixed
           LEFT FROM small COLLECT FOR 100ms MAX BATCH SIZE 2MiB
           RIGHT FROM unbounded
           CORRELATE BY SCHEMA order_key LEFT INHERIT id RIGHT INHERIT id MATCH EARLIEST MAX TIME \
         1m
           ON CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY by_tenant
           USING MATERIALIZED STATE profiles REQUIRED WAIT
           TO out SET tenant = left.tenant, id = left.id, amount = right.amount
             FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
    );
    let waiting_limit = |kind: ModelKind, name: &str| {
        plan(&memory, kind, name)
            .holdings()
            .iter()
            .find(|holding| holding.kind == PlannedHoldingKind::WaitingInput)
            .unwrap_or_else(|| panic!("{kind:?} {name} has WaitingInput"))
            .limit
            .clone()
    };
    assert_eq!(
        waiting_limit(ModelKind::Junction, "multi_bounded"),
        mebibytes(4)
    );
    assert_eq!(
        waiting_limit(ModelKind::Junction, "multi_unbounded"),
        HoldingLimit::Unlimited {
            known_bytes: MIB,
            because: UnlimitedHolding::WrittenWithoutLimit {
                writer: node(ModelKind::Ingestor, "writer"),
            },
        }
    );
    assert_eq!(
        waiting_limit(ModelKind::Junction, "collected_bounded"),
        mebibytes(2)
    );
    assert_eq!(
        waiting_limit(ModelKind::Correlator, "corr_mixed"),
        HoldingLimit::Unlimited {
            known_bytes: 2 * MIB,
            because: UnlimitedHolding::WrittenWithoutLimit {
                writer: node(ModelKind::Ingestor, "writer"),
            },
        }
    );
}

/// Which holding of a node of `kind` counts `state`, or `None` for a state a plan leaves out. The
/// match names every state, so a new one does not compile until it says.
fn counted_by(
    kind: ModelKind,
    state: OwnershipStateComponent,
) -> Option<fn(&PlannedHoldingKind) -> bool> {
    use OwnershipStateComponent as State;
    use PlannedHoldingKind as Kind;
    match state {
        State::MaterializedRelay => Some(|holding| matches!(holding, Kind::MaterializedRow)),
        State::Deduplicator => Some(|holding| matches!(holding, Kind::RememberedKeys)),
        State::WasmProcessor => Some(|holding| matches!(holding, Kind::GuestSaves { saves: _ })),
        State::WindowProcessor => Some(|holding| matches!(holding, Kind::WindowState)),
        State::Inferencer => Some(|holding| matches!(holding, Kind::CarriedState)),
        // The rows wait in the buffers of the routes, which every other processor has too.
        State::ReordererRows => Some(|holding| matches!(holding, Kind::OrderingKeys)),
        State::CorrelatorRecords => Some(|holding| matches!(holding, Kind::WaitingRecords)),
        State::RequiredWaitMessages => match kind {
            // These take no more input while a batch waits, so it is the batch in work.
            ModelKind::Reingestor | ModelKind::Emitter => None,
            _ => Some(|holding| matches!(holding, Kind::WaitingInput)),
        },
        State::EmitterUncommittedRecords => Some(|holding| matches!(holding, Kind::Emission)),
        // Rows staged for a commit are on the disk.
        State::IcebergStagedRows => None,
        // A few numbers and names for a unit or a branch, and no part of a batch.
        State::BranchAggregated
        | State::BranchLifecycle
        | State::KafkaOffsets
        | State::RateLimitAllowances => None,
    }
}

#[test]
fn every_state_a_node_keeps_is_counted_exactly_where_it_is_kept() {
    let graph = every_kind_reading_state(&MaterializedStatePolicy::RequiredWait);
    let memory = observed(&graph, &PartitionTopology::default()).expect("every size can be read");
    let mut counted = BTreeSet::new();
    for node in graph.graph.node_weights() {
        let Some(plan) = memory.plan(&node.node_ref()) else {
            continue;
        };
        for state in node.kind.kept_states() {
            let Some(counts) = counted_by(node.kind, *state) else {
                continue;
            };
            assert_eq!(
                plan.holdings().iter().any(|holding| counts(&holding.kind)),
                state.is_kept_by(&node.config),
                "{state:?} of {node:?}"
            );
            counted.insert(state.as_ref());
        }
    }
    assert_eq!(counted.len(), 9, "{counted:?}");
}

#[test]
fn error_arms_gather_in_a_buffer_for_each_send_until_the_flush_of_their_route() {
    let row = "SET tenant = input.tenant, id = input.id, amount = input.amount";
    let memory = memory(&format!(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 10 EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY joined SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY copied SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY windows SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY failed SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY refused SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY unread SCHEMA orders UNPARAMETRIZED;
         CREATE KAFKA TOPIC INGESTOR reader FROM broker TOPIC 'orders' OFFSET BY DOMAIN
           MODE NO ACK ON QUIESCE SUSPEND DECODE USING order_codec
           TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
             FLUSH EACH 1s MAX BATCH SIZE 2MiB
             ON ANY ERROR SEND TO unread {row};
         CREATE JUNCTION forward FROM incoming PARAMETRIZED BY by_tenant
           ON ANY ERROR SEND TO refused {row}
           TO joined INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 3MiB
             ON LIMIT ERROR SEND TO failed {row}
             ON EVALUATION ERROR SEND TO refused {row} SEND TO failed {row}
             ON ANY ERROR DROP
           TO copied INHERIT ALL FLUSH IMMEDIATE ON ANY ERROR SEND TO failed {row};
         CREATE WINDOW PROCESSOR summed FROM incoming WIDTH 3 MESSAGES STEP 3 MESSAGES
           MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
           TO windows SET tenant = FIRST(input.tenant), id = FIRST(input.id),
             amount = FIRST(input.amount)
             ON ANY ERROR LOG;"
    ));
    let per_tenant = || per_branch_of("by_tenant");
    let immediate = || without_limit(UnlimitedHolding::FlushImmediate);
    assert_eq!(
        plan(&memory, ModelKind::Ingestor, "reader").holdings(),
        [
            held(output("incoming"), per_tenant(), mebibytes(2)),
            held(
                errors_for("unread", nonzero!(1u64)),
                HeldPer::Unit,
                mebibytes(2)
            ),
        ],
        "the relay of the errors decides how often they gather, not that of the route"
    );
    let forward = plan(&memory, ModelKind::Junction, "forward");
    assert_eq!(
        forward.holdings(),
        [
            held(output("joined"), per_tenant(), mebibytes(3)),
            held(
                errors_for("failed", nonzero!(2u64)),
                per_tenant(),
                mebibytes(3)
            ),
            held(
                errors_for("refused", nonzero!(1u64)),
                per_tenant(),
                mebibytes(3)
            ),
            held(output("copied"), per_tenant(), immediate()),
            held(
                errors_for("failed", nonzero!(1u64)),
                per_tenant(),
                immediate()
            ),
        ],
        "the arms of the junction itself send at once"
    );
    assert_eq!(
        forward.maximum(),
        PlannedMemory::AtLeast(120 * MIB),
        "ten branches with 3 MiB of output and three buffers of 3 MiB for errors"
    );
    assert_eq!(
        plan(&memory, ModelKind::WindowProcessor, "summed").holdings(),
        [held(
            PlannedHoldingKind::WindowState,
            per_tenant(),
            mebibytes(1)
        )],
        "a window has no flush to gather anything for"
    );
}

#[test]
fn a_route_of_a_reingestor_gathers_for_each_input_relay_and_on_its_way_into_its_relay() {
    let memory = memory(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 10 EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY fresh SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY audit SCHEMA orders UNPARAMETRIZED;
         CREATE RELAY failed SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE REINGESTOR regroup FROM incoming, fresh
           TO audit INHERIT ALL UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 2MiB
             ON ANY ERROR SEND TO failed SET tenant = input.tenant, id = input.id,
               amount = input.amount;",
    );
    let regroup = plan(&memory, ModelKind::Reingestor, "regroup");
    assert_eq!(
        regroup.holdings(),
        [
            held(
                output_in("audit", nonzero!(3u64)),
                HeldPer::Unit,
                mebibytes(2)
            ),
            held(
                errors_for("failed", nonzero!(1u64)),
                per_branch_of("by_tenant"),
                mebibytes(2)
            ),
        ],
        "its input relays share what its arms gather"
    );
    assert_eq!(regroup.maximum(), PlannedMemory::Exactly(26 * MIB));
}

#[test]
fn an_emitter_keeps_the_rows_its_arms_can_read_where_its_records_do_not_hold_them() {
    const RECORDS: &str = "KAFKA TOPIC EMITTER sender FROM incoming {state}
        TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 10MiB {arms};";
    const REQUESTS: &str = "HTTP REQUEST EMITTER sender FROM incoming {state}
        TO api METHOD 'POST' PATH '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY
        MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH EACH 1s MAX BATCH SIZE 10MiB {arms};";
    const STATE: &str = "USING MATERIALIZED STATE incoming REQUIRED SKIP";
    const LOG: &str = "ON ANY ERROR LOG";
    const SEND: &str = "ON ANY ERROR SEND TO unsent SET tenant = input.tenant, id = input.id,
        amount = input.amount";
    for (emitter, state, arms, keeps_rows) in [
        (RECORDS, "", LOG, false),
        (RECORDS, "", SEND, true),
        (REQUESTS, "", SEND, false),
        (REQUESTS, STATE, SEND, true),
        (REQUESTS, STATE, LOG, false),
    ] {
        let emitter = emitter.replace("{state}", state).replace("{arms}", arms);
        let memory = memory(&format!(
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 10 EVICT LRU;
             \
             CREATE HTTP CLIENT api CONFIG {{ endpoint = 'http://localhost:8080',
               timeout_ms = 5000 }};
             CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant
               WITH MATERIALIZED STATE LAST BY TIMESTAMP;
             CREATE RELAY unsent SCHEMA orders PARAMETRIZED BY by_tenant;
             CREATE {emitter}"
        ));
        let mut expected = vec![held(
            PlannedHoldingKind::Emission,
            HeldPer::Unit,
            mebibytes(10),
        )];
        if keeps_rows {
            expected.push(held(
                PlannedHoldingKind::EmittedRows,
                HeldPer::Unit,
                mebibytes(10),
            ));
        }
        if arms == SEND {
            expected.push(held(
                errors_for("unsent", nonzero!(1u64)),
                per_branch_of("by_tenant"),
                mebibytes(10),
            ));
        }
        assert_eq!(
            plan(&memory, ModelKind::Emitter, "sender").holdings(),
            expected,
            "{emitter}"
        );
    }
}

#[test]
fn a_relay_holds_the_largest_batch_of_its_writers_and_names_one_that_sets_no_limit() {
    let writers = "
        CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 10 EVICT LRU;
        CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
        CREATE RELAY limited SCHEMA orders PARAMETRIZED BY by_tenant CAPACITY 4;
        CREATE RELAY mixed SCHEMA orders PARAMETRIZED BY by_tenant CAPACITY 4;
        CREATE RELAY refused SCHEMA orders PARAMETRIZED BY by_tenant;
        CREATE RELAY unsent SCHEMA orders PARAMETRIZED BY by_tenant;
        CREATE RELAY alarms SCHEMA orders PARAMETRIZED BY by_tenant;
        CREATE RELAY windows SCHEMA orders PARAMETRIZED BY by_tenant;
        CREATE KAFKA TOPIC EMITTER sender FROM incoming
          TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 10MiB
          ON ANY ERROR SEND TO unsent
            SET tenant = input.tenant, id = input.id, amount = input.amount;
        CREATE JUNCTION large FROM incoming PARAMETRIZED BY by_tenant
          ON ANY ERROR SEND TO alarms
            SET tenant = input.tenant, id = input.id, amount = input.amount
          TO limited INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 3MiB
          TO mixed INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 2MiB;
        CREATE JUNCTION small FROM incoming PARAMETRIZED BY by_tenant
          TO limited INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB
          ON ANY ERROR SEND TO refused
            SET tenant = input.tenant, id = input.id, amount = input.amount;
        CREATE JUNCTION zealous FROM incoming PARAMETRIZED BY by_tenant
          TO mixed INHERIT ALL FLUSH IMMEDIATE;
        CREATE JUNCTION eager FROM incoming PARAMETRIZED BY by_tenant
          TO mixed INHERIT ALL FLUSH IMMEDIATE;
        CREATE WINDOW PROCESSOR summed FROM incoming WIDTH 3 MESSAGES STEP 3 MESSAGES
          PARAMETRIZED BY by_tenant TO windows SET tenant = FIRST(input.tenant),
            id = FIRST(input.id), amount = FIRST(input.amount);
    ";
    let memory = memory(writers);
    let limit = |relay: &str| {
        plan(&memory, ModelKind::Relay, relay).holdings()[0]
            .limit
            .clone()
    };
    let written_by = |known_bytes: u64, kind: ModelKind, writer: &str| HoldingLimit::Unlimited {
        known_bytes,
        because: UnlimitedHolding::WrittenWithoutLimit {
            writer: node(kind, writer),
        },
    };
    assert_eq!(limit("incoming"), mebibytes(0), "nothing writes it");
    assert_eq!(limit("limited"), mebibytes(3));
    assert_eq!(
        plan(&memory, ModelKind::Relay, "limited").maximum(),
        PlannedMemory::Exactly(120 * MIB),
        "ten branches of four batches of the largest size"
    );
    assert_eq!(
        limit("mixed"),
        written_by(2 * MIB, ModelKind::Junction, "eager"),
        "the first of its writers that sets no limit, whatever the order of the statements"
    );
    assert_eq!(
        limit("refused"),
        mebibytes(1),
        "the arms of a route send with its flush"
    );
    assert_eq!(
        limit("unsent"),
        mebibytes(10),
        "the arms of an emitter send with its flush"
    );
    assert_eq!(
        limit("alarms"),
        written_by(0, ModelKind::Junction, "large"),
        "the arms a node writes before its routes send what failed at once"
    );
    assert_eq!(
        limit("windows"),
        written_by(0, ModelKind::WindowProcessor, "summed"),
        "a window has no flush to limit what it writes"
    );
}

/// The route of a deduplicator that flushes at 1 MiB, with `{partitions}` and `{request}`.
fn first_seen(max_branches: &str, request: &str) -> String {
    format!(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m {max_branches} EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY fresh SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE DEDUPLICATOR first_seen FROM incoming DEDUPLICATE ON SCHEMA order_key INHERIT id
           MAX TIME 10m PARAMETRIZED BY by_tenant {request}
           TO fresh INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
    )
}

#[test]
fn a_request_for_one_branch_is_planned_for_the_share_of_each_partition() {
    for (partitions, units, share) in [
        (
            "PARTITIONS 1",
            vec![(PlannedUnitRange::Single, 2_000)],
            4_000,
        ),
        ("PARTITIONS 2", vec![(partitions(0, 1), 1_000)], 2_000),
        ("PARTITIONS 4", vec![(partitions(0, 3), 500)], 1_000),
    ] {
        let memory = memory(&first_seen(
            &format!("{partitions} MAX BRANCHES 2000"),
            "MEMORY REQUEST 2MiB",
        ));
        let plan = plan(&memory, ModelKind::Deduplicator, "first_seen");
        assert_eq!(branches_by_range(plan), units, "{partitions}");
        let unit = match partitions {
            "PARTITIONS 1" => Unit::SINGLE,
            _ => Unit::partition(1),
        };
        assert_eq!(
            plan.planned_for(unit),
            Some(PlannedMemory::Exactly(share * MIB)),
            "{partitions}"
        );
        assert_eq!(
            plan.planned(),
            PlannedMemory::Exactly(4_000 * MIB),
            "{partitions}"
        );
        assert_eq!(
            plan.maximum(),
            PlannedMemory::AtLeast(2_000 * MIB),
            "the maximum stays beside the request: {partitions}"
        );
    }
}

#[test]
fn work_outside_branches_is_requested_once_and_an_omitted_request_plans_the_maximum() {
    let outside = |request: &str| {
        memory(&format!(
            "CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
             CREATE RELAY fresh SCHEMA orders UNPARAMETRIZED;
             CREATE DEDUPLICATOR first_seen FROM incoming DEDUPLICATE ON SCHEMA order_key
               INHERIT id MAX TIME 10m UNPARAMETRIZED {request}
               TO fresh INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;"
        ))
    };
    let requested = outside("MEMORY REQUEST 2MiB");
    assert_eq!(
        plan(&requested, ModelKind::Deduplicator, "first_seen").planned(),
        PlannedMemory::Exactly(2 * MIB)
    );
    let calculated = outside("");
    assert_eq!(
        plan(&calculated, ModelKind::Deduplicator, "first_seen").planned(),
        PlannedMemory::AtLeast(MIB),
        "nothing limits the keys it remembers"
    );
}

/// An emitter that gathers what it reads of `from` in batches of 1 MiB, with this `INSTANCES`
/// clause and these error arms.
fn collecting_emitter(name: &str, from: &str, instances: &str, arms: &str) -> String {
    format!(
        "CREATE KAFKA TOPIC EMITTER {name} FROM {from} COLLECT FOR 1s MAX BATCH SIZE 1MiB
           {instances}
           TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
           ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB {arms};"
    )
}

#[test]
fn an_uneven_total_gives_the_first_partitions_one_branch_more_wherever_it_is_served() {
    // What an emitter gathers for the records it could not send is apart for each branch.
    let emitters = [
        ("alone", ""),
        ("by_partition", "INSTANCES PER PARTITION"),
        ("three", "INSTANCES 3"),
        ("six", "INSTANCES 6"),
    ]
    .map(|(name, instances)| {
        let arms = "ON ANY ERROR SEND TO unsent
            SET tenant = input.tenant, id = input.id, amount = input.amount";
        collecting_emitter(name, "joined", instances, arms)
    });
    let memory = memory(&format!(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 10
           EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY joined SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE RELAY unsent SCHEMA orders PARAMETRIZED BY by_tenant;
         CREATE JUNCTION forward FROM incoming PARAMETRIZED BY by_tenant
           TO joined INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
         CREATE KAFKA TOPIC INGESTOR reader FROM broker TOPIC 'orders' OFFSET BY CONSUMER GROUP
           'shop' START AT EARLIEST INSTANCES 2 MODE NO ACK ON QUIESCE SUSPEND
           DECODE USING order_codec TO incoming INHERIT ALL PARAMETRIZED BY by_tenant
             SET tenant = message.tenant FLUSH EACH 1s MAX BATCH SIZE 1MiB;
         {}",
        emitters.concat()
    ));
    let shares = vec![(partitions(0, 1), 3), (partitions(2, 3), 2)];
    for (kind, name) in [
        (ModelKind::Relay, "incoming"),
        (ModelKind::Relay, "joined"),
        (ModelKind::Junction, "forward"),
    ] {
        assert_eq!(
            branches_by_range(plan(&memory, kind, name)),
            shares,
            "{name}"
        );
    }
    let served = |kind, name| branches_by_range(plan(&memory, kind, name));
    assert_eq!(
        served(ModelKind::Ingestor, "reader"),
        [(instances(0, 1), 10)],
        "a record of any branch can reach any reader"
    );
    assert_eq!(
        served(ModelKind::Emitter, "alone"),
        [(PlannedUnitRange::Single, 10)]
    );
    assert_eq!(
        served(ModelKind::Emitter, "by_partition"),
        [(instances(0, 1), 3), (instances(2, 3), 2)]
    );
    assert_eq!(
        served(ModelKind::Emitter, "three"),
        [
            (instances(0, 0), 5),
            (instances(1, 1), 3),
            (instances(2, 2), 2)
        ],
        "instance 0 serves partitions 0 and 3"
    );
    assert_eq!(
        served(ModelKind::Emitter, "six"),
        [
            (instances(0, 1), 3),
            (instances(2, 3), 2),
            (instances(4, 5), 0)
        ],
        "no partition is left for the last two"
    );
    assert_eq!(
        plan(&memory, ModelKind::Emitter, "six").maximum(),
        PlannedMemory::Exactly(26 * MIB),
        "four partitions to collect, the records and the rows of each of six instances, and ten \
         branches whose errors are gathered"
    );
}

#[test]
fn an_emitter_gathers_a_relay_once_or_each_partition_its_instances_share_out_between_them() {
    let once = HeldPer::Unit;
    let per_partition = HeldPer::Partition {
        parametrizer: named("by_tenant"),
    };
    let exactly = |mebibytes: u64| PlannedMemory::Exactly(mebibytes * MIB);
    // Each of the ten thousand branches would count for 1 MiB if it was gathered for apart.
    for (from, instances, per, units, planned) in [
        ("incoming", "", &once, 1, exactly(2)),
        ("incoming", "INSTANCES PER PARTITION", &once, 5, exactly(10)),
        ("incoming", "INSTANCES 2", &per_partition, 2, exactly(7)),
        ("incoming", "INSTANCES 7", &per_partition, 7, exactly(12)),
        ("audit", "", &once, 1, exactly(2)),
        ("audit", "INSTANCES 2", &once, 2, exactly(4)),
    ] {
        let memory = memory(&format!(
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 5
               MAX BRANCHES 10000 EVICT LRU;
             CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
             CREATE RELAY audit SCHEMA orders UNPARAMETRIZED;
             {}",
            collecting_emitter("sender", from, instances, "")
        ));
        let sender = plan(&memory, ModelKind::Emitter, "sender");
        assert_eq!(
            sender.holdings(),
            [
                held(collected(from), per.clone(), mebibytes(1)),
                held(PlannedHoldingKind::Emission, HeldPer::Unit, mebibytes(1)),
            ],
            "{from} {instances}"
        );
        let mut running = 0;
        for run in runs(sender) {
            assert_eq!(run.branches, BTreeMap::new(), "{from} {instances}");
            running += run.planned_units();
        }
        assert_eq!(running, units, "{from} {instances}");
        assert_eq!(sender.planned(), planned, "{from} {instances}");
    }

    let memory = memory(&format!(
        "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 5 MAX BRANCHES 10000
           EVICT LRU;
         CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
         {}",
        collecting_emitter("sender", "incoming", "INSTANCES 3", "")
    ));
    let sender = plan(&memory, ModelKind::Emitter, "sender");
    assert_eq!(
        partitions_by_range(sender),
        [(instances(0, 1), 2), (instances(2, 2), 1)],
        "partitions 0 and 3 are dealt to the first instance, 1 and 4 to the second"
    );
}

/// A topic whose partitions its keys follow, with readers and emitters of every form of instances.
const FOLLOWED: &str = "
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 3000
      EVICT LRU;
    CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant MEMORY REQUEST 1MiB;
    CREATE RELAY unsent SCHEMA orders PARAMETRIZED BY by_tenant;
    CREATE KAFKA TOPIC INGESTOR reader FROM broker TOPIC 'orders' OFFSET BY DOMAIN
      INSTANCES PER TRANSPORT PARTITION MODE NO ACK ON QUIESCE SUSPEND DECODE USING order_codec
      MEMORY REQUEST 2MiB
      TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE KAFKA TOPIC EMITTER alone FROM incoming COLLECT FOR 1s MAX BATCH SIZE 1MiB
      TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
      ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB
      ON ANY ERROR SEND TO unsent SET tenant = input.tenant, id = input.id, amount = input.amount;
    CREATE KAFKA TOPIC EMITTER by_partition FROM incoming COLLECT FOR 1s MAX BATCH SIZE 1MiB
      INSTANCES PER PARTITION
      TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
      ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE KAFKA TOPIC EMITTER two FROM incoming COLLECT FOR 1s MAX BATCH SIZE 1MiB INSTANCES 2
      TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
      ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
    CREATE KAFKA TOPIC EMITTER direct FROM incoming INSTANCES 2
      TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
      ENCODE USING order_codec INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
";

#[test]
fn until_the_input_reports_its_partitions_only_the_total_is_planned() {
    let memory = memory(FOLLOWED);
    let all = || BTreeMap::from([(named::<ParametrizerName>("by_tenant"), 3_000)]);
    for (kind, name, units, branches, planned) in [
        (
            ModelKind::Ingestor,
            "reader",
            None,
            all(),
            PlannedMemory::Exactly(6_000 * MIB),
        ),
        (
            ModelKind::Relay,
            "incoming",
            None,
            all(),
            PlannedMemory::Exactly(3_000 * MIB),
        ),
        // Each partition has an instance with what it collects and the records it sends.
        (
            ModelKind::Emitter,
            "by_partition",
            None,
            BTreeMap::new(),
            PlannedMemory::AtLeast(2 * MIB),
        ),
        // Each of the two has the records it sends, and between them they collect each partition.
        (
            ModelKind::Emitter,
            "two",
            Some(nonzero!(2u64)),
            BTreeMap::new(),
            PlannedMemory::AtLeast(3 * MIB),
        ),
    ] {
        let plan = plan(&memory, kind, name);
        assert_eq!(
            plan.units(),
            &PlannedUnits::AwaitingPartitions { units, branches },
            "{name}"
        );
        assert_eq!(plan.planned(), planned, "{name}");
    }
    let alone = plan(&memory, ModelKind::Emitter, "alone");
    assert_eq!(
        branches_by_range(alone),
        [(PlannedUnitRange::Single, 3_000)],
        "one instance serves every partition, however many there are"
    );
    let direct = plan(&memory, ModelKind::Emitter, "direct");
    assert_eq!(
        direct.planned(),
        PlannedMemory::Exactly(2 * MIB),
        "an instance that collects nothing for a branch holds the same whatever it serves"
    );
}

#[test]
fn once_the_input_reports_three_partitions_each_has_its_share_of_the_same_total() {
    let memory = observed(
        &shop_graph(FOLLOWED),
        &reported("by_tenant", nonzero!(3u16)),
    )
    .expect("every size can be read");
    let reader = plan(&memory, ModelKind::Ingestor, "reader");
    assert_eq!(branches_by_range(reader), [(instances(0, 2), 1_000)]);
    for index in 0..3 {
        assert_eq!(
            reader.planned_for(Unit::try_instance(index).expect("the instance is addressable")),
            Some(PlannedMemory::Exactly(2_000 * MIB)),
            "instance {index} reads one partition"
        );
    }
    assert_eq!(reader.planned(), PlannedMemory::Exactly(6_000 * MIB));
    let served = |kind, name| branches_by_range(plan(&memory, kind, name));
    assert_eq!(
        served(ModelKind::Relay, "incoming"),
        [(partitions(0, 2), 1_000)]
    );
    let by_partition = plan(&memory, ModelKind::Emitter, "by_partition");
    assert_eq!(by_partition.planned(), PlannedMemory::Exactly(6 * MIB));
    let two = plan(&memory, ModelKind::Emitter, "two");
    assert_eq!(
        partitions_by_range(two),
        [(instances(0, 0), 2), (instances(1, 1), 1)]
    );
    assert_eq!(two.planned(), PlannedMemory::Exactly(5 * MIB));
    assert_eq!(memory.crowded().next(), None);
}

#[test]
fn more_reported_partitions_than_max_branches_hold_one_branch_each_and_are_named() {
    let graph = shop_graph(&FOLLOWED.replace("MAX BRANCHES 3000", "MAX BRANCHES 3"));
    let memory =
        observed(&graph, &reported("by_tenant", nonzero!(5u16))).expect("every size can be read");
    assert_eq!(
        branches_by_range(plan(&memory, ModelKind::Relay, "incoming")),
        [(partitions(0, 4), 1)]
    );
    assert_eq!(
        branches_by_range(plan(&memory, ModelKind::Emitter, "alone")),
        [(PlannedUnitRange::Single, 5)],
        "whoever serves every partition serves as many branches as there are partitions"
    );
    let crowded = CrowdedParametrizer {
        parametrizer: named("by_tenant"),
        partitions: nonzero!(5u16),
        max_branches: nonzero!(3u64),
    };
    assert_eq!(memory.crowded().collect::<Vec<_>>(), [&crowded]);
    assert_eq!(memory.crowding(&named("by_tenant")), Some(&crowded));
}

#[test]
fn a_reader_of_a_transport_partition_builds_keys_of_any_partition_unless_they_are_inherited() {
    let direct = FOLLOWED.replace("PARTITIONS INHERITED", "PARTITIONS 3");
    let memory = memory(&direct);
    assert_eq!(
        branches_by_range(plan(&memory, ModelKind::Ingestor, "reader")),
        [(instances(0, 2), 3_000)]
    );
    assert_eq!(
        branches_by_range(plan(&memory, ModelKind::Relay, "incoming")),
        [(partitions(0, 2), 1_000)]
    );
}

/// `graph` scheduled over two servers, replacing `existing`.
fn scheduled(graph: &ActiveGraph, existing: Option<&ScheduledDomain>) -> ScheduledDomain {
    ShopServers::with_room(&[None, None]).schedule(graph, 0, existing, None)
}

#[test]
fn a_schedule_leads_to_the_same_plans_as_the_graph_it_was_made_of() {
    for statements in [
        EVERY_KIND.to_string(),
        FOLLOWED.to_string(),
        first_seen("PARTITIONS 7 MAX BRANCHES 30", "MEMORY REQUEST 2MiB"),
    ] {
        let graph = shop_graph(&statements);
        let of_graph =
            observed(&graph, &PartitionTopology::default()).expect("every size can be read");
        let of_schedule =
            GraphMemory::of_schedule(&scheduled(&graph, None)).expect("every size can be read");
        assert_eq!(of_schedule, of_graph);
    }
}

#[test]
fn a_partition_that_is_going_away_keeps_the_share_it_had_until_its_keys_have_left() {
    let before = scheduled(
        &shop_graph(&first_seen("PARTITIONS 4 MAX BRANCHES 12", "")),
        None,
    );
    let after = shop_graph(&first_seen("PARTITIONS 2 MAX BRANCHES 12", ""));
    let changing = scheduled(&after, Some(&before));
    let memory = GraphMemory::of_schedule(&changing).expect("every size can be read");
    assert_eq!(
        branches_by_range(plan(&memory, ModelKind::Deduplicator, "first_seen")),
        [(partitions(0, 1), 6), (partitions(2, 3), 3)],
        "the deduplicator still remembers keys of the partitions it had"
    );
    assert_eq!(
        branches_by_range(plan(&memory, ModelKind::Relay, "fresh")),
        [(partitions(0, 1), 6)],
        "the relay keeps nothing for a key"
    );

    let declared = after.parametrizer_partitions(&PartitionTopology::default(), None);
    let epochs = PartitionEpochs::decide(
        Some(&before),
        &declared,
        &PartitionTopology::default(),
        &BTreeSet::new(),
        &after.parametrizers_with_keyed_state(),
    );
    let of_graph =
        GraphMemory::of_graph(&after, &declared, &epochs).expect("every size can be read");
    assert_eq!(of_graph, memory);
}

#[test]
fn a_sum_beyond_64_bits_is_planned_as_at_least_the_largest_number() {
    let planned = |request: &str| {
        let memory = memory(&first_seen("MAX BRANCHES 18446744073709551615", request));
        plan(&memory, ModelKind::Deduplicator, "first_seen").planned()
    };
    assert_eq!(
        planned("MEMORY REQUEST 1B"),
        PlannedMemory::Exactly(u64::MAX)
    );
    assert_eq!(
        planned("MEMORY REQUEST 2B"),
        PlannedMemory::AtLeast(u64::MAX)
    );

    // The first partition has the odd branch, which alone takes its sum over the limit.
    let divided = memory(&first_seen(
        "PARTITIONS 2 MAX BRANCHES 18446744073709551615",
        "MEMORY REQUEST 2B",
    ));
    let divided = plan(&divided, ModelKind::Deduplicator, "first_seen");
    assert_eq!(
        divided.planned_for(Unit::partition(0)),
        Some(PlannedMemory::AtLeast(u64::MAX))
    );
    assert_eq!(
        divided.planned_for(Unit::partition(1)),
        Some(PlannedMemory::Exactly(u64::MAX - 1))
    );
    assert_eq!(divided.planned(), PlannedMemory::AtLeast(u64::MAX));
}

#[test]
fn a_reference_the_schedule_does_not_hold_is_refused_by_name() {
    for (missing, refusal) in [
        (
            node(ModelKind::Relay, "fresh"),
            "DEDUPLICATOR 'first_seen' names RELAY 'fresh', which is not in its graph",
        ),
        (
            node(ModelKind::Parametrizer, "by_tenant"),
            "DEDUPLICATOR 'first_seen' names PARAMETRIZER 'by_tenant', which is not in its graph",
        ),
    ] {
        let mut incomplete = scheduled(&shop_graph(&first_seen("MAX BRANCHES 8", "")), None);
        incomplete
            .take_node(&missing)
            .unwrap_or_else(|| panic!("the schedule holds {missing:?}"));
        let refused = GraphMemory::of_schedule(&incomplete)
            .expect_err("a node of the schedule names what is gone");
        assert_eq!(refused.to_string(), refusal);
    }
}

#[test]
fn a_size_that_cannot_be_read_is_refused_by_name() {
    let (domain, models) = example_graph_models("memory planning", &format!("{SHOP}{FOLLOWED}"));
    let mut index = ModelIndex::default();
    for mut model in models {
        if let Model::Emitter(emitter) = &mut model
            && emitter.name.as_str() == "alone"
        {
            emitter.flush_policy = FlushPolicy::Each {
                interval: "1s".to_string(),
                max_batch_size: "plenty".to_string(),
            };
        }
        index.insert(model);
    }
    let graph = DomainState::build(&domain, &index)
        .expect("validation leaves an emitter's size to the grammar")
        .graph;
    let refusal = observed(&graph, &PartitionTopology::default())
        .expect_err("the size of the emitter's flush is no size");
    let MemoryPlanningError::UnreadableSize {
        node: refused,
        clause,
        text,
        refusal: _,
    } = refusal.current_context()
    else {
        panic!("expected an unreadable size: {refusal:?}");
    };
    assert_eq!(*refused, node(ModelKind::Emitter, "alone"));
    assert_eq!(*clause, SizeClause::Flush);
    assert_eq!(text, "plenty");
    assert!(
        refusal
            .to_string()
            .starts_with("FLUSH EACH of EMITTER 'alone' writes the size 'plenty', which cannot"),
        "{refusal}"
    );
}
