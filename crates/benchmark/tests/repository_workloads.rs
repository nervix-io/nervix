use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use arch_into::ArchInto as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_benchmark::{
    BenchmarkCatalog, Implementation, KafkaRenderInputs, LoadShape, LoadedBenchmark, RunSettings,
};
use nervix_client_core::split_query_statements;

const LANES: u32 = 16;

fn repository_catalog() -> BenchmarkCatalog {
    let repository_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("benchmark crate should be under the repository crates directory");
    BenchmarkCatalog::from_repository_root(repository_root)
}

fn load(slug: &str) -> LoadedBenchmark {
    repository_catalog()
        .load(slug)
        .expect("repository benchmark should load")
}

fn statements_starting_with(source: &str, prefix: &str) -> usize {
    split_query_statements(source)
        .unwrap_or_else(|error| panic!("rendered Nervix graph should parse: {error:#}"))
        .iter()
        .filter(|statement| statement.starts_with(prefix))
        .count()
}

/// Splits rendered Nervix statements as a run does before it submits them. A run stops without a
/// measurement when the statement grammar refuses them or they hold no statement.
fn assert_run_accepts(slug: &str, part: &str, source: &str) {
    let statements = split_query_statements(source).unwrap_or_else(|error| {
        panic!("{slug}: the rendered Nervix {part} should parse: {error:#}")
    });
    assert!(
        !statements.is_empty(),
        "{slug}: the rendered Nervix {part} holds no statement"
    );
}

#[test]
fn kafka_partition_workloads_cover_single_node_scaling_and_controlled_relay_hops() {
    let hashed = load("kafka-branch-hashed");
    let inherited = load("kafka-branch-inherited");
    assert_eq!(hashed.definition().load, inherited.definition().load);
    let layouts = [
        (&hashed, "nervix", 1, false),
        (&hashed, "three-nodes", 3, false),
        (&inherited, "nervix", 1, false),
        (&inherited, "three-nodes-local", 3, true),
        (&inherited, "three-nodes-remote", 3, true),
    ];
    for (benchmark, variant, nodes, has_placement) in layouts {
        let Implementation::Nervix(implementation) =
            &benchmark.definition().implementations[variant]
        else {
            panic!("partition benchmarks run Nervix");
        };
        assert_eq!(implementation.nodes, nodes, "{variant}");
        assert_eq!(
            implementation.after_start.is_some(),
            has_placement,
            "{variant}"
        );
        assert_eq!(
            implementation
                .wait_for_relay_partitions
                .as_ref()
                .map(|required| (required.relay.as_str(), required.count.get())),
            has_placement.then_some(("benchmark_records", 3)),
            "{variant}"
        );
        assert!(
            !implementation.require_consumer_group_membership,
            "{variant}"
        );
        assert_eq!(
            benchmark.definition().load.shape,
            LoadShape::PartitionedPassthrough
        );
    }
}

/// Vector refuses a configuration with a top-level table it does not define, and its container
/// then never becomes ready. These are Vector's own names, which no Nervix vocabulary change
/// renames.
fn is_vector_table(table: &str) -> bool {
    matches!(
        table,
        "api" | "acknowledgements" | "healthchecks" | "sources" | "transforms" | "sinks"
    )
}

fn vector_tables(rendered: &str) -> BTreeSet<&str> {
    let mut tables = BTreeSet::new();
    for line in rendered.lines() {
        if line.is_empty() || line.starts_with([' ', '#']) {
            continue;
        }
        let Some((table, _)) = line.split_once(':') else {
            continue;
        };
        tables.insert(table);
    }
    tables
}

#[test]
fn every_end_to_end_workload_renders_its_implementations() {
    let benchmarks = repository_catalog()
        .discover()
        .expect("repository benchmark catalog should load");
    assert_eq!(benchmarks.len(), 9);
    let dependency_endpoints = BTreeMap::new();
    let inputs = KafkaRenderInputs {
        kafka_bootstrap_servers: "kafka-benchmark:9093",
        input_topic: "benchmark_input",
        output_topic: "benchmark_output",
        consumer_group: "benchmark_consumer",
        lane_count: 4,
        dependency_endpoints: &dependency_endpoints,
    };

    for benchmark in benchmarks {
        let implementations = benchmark
            .definition()
            .implementations
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let variant_names: &[&str] = match benchmark.slug() {
            "kafka-branch-hashed" => &["nervix", "three-nodes"],
            "kafka-branch-inherited" => &["nervix", "three-nodes-local", "three-nodes-remote"],
            _ => &["flink", "nervix", "vector"],
        };
        assert_eq!(implementations, variant_names, "{}", benchmark.slug());
        let settings = RunSettings::resolve(benchmark.definition(), &[], Some(1))
            .expect("repository workload settings should resolve");
        for implementation in implementations {
            let rendered = benchmark
                .render_implementation_with_parameters(implementation, inputs, &settings.parameters)
                .expect("repository workload implementation should render");
            assert!(rendered.contains("kafka-benchmark:9093"));
            assert!(rendered.contains("benchmark_input"));
            assert!(rendered.contains("benchmark_output"));
            assert!(!rendered.contains("{{"));
            assert!(!rendered.contains("{%"));
            if implementation == "vector" {
                let slug = benchmark.slug();
                let tables = vector_tables(&rendered);
                for table in &tables {
                    assert!(
                        is_vector_table(table),
                        "{slug}: Vector defines no top-level `{table}` table"
                    );
                }
                assert!(
                    tables.contains("sources"),
                    "{slug}: Vector reads no sources"
                );
                assert!(tables.contains("sinks"), "{slug}: Vector writes no sinks");
            }
        }
    }
}

/// Every workload's Nervix graph, and the statements it submits after the start, pass the
/// statement grammar, not only those of the workloads a focused test names. A grammar change that
/// leaves a catalog graph behind then fails in the pull request that makes it, not in the next
/// benchmark run.
#[test]
fn every_workload_submits_nervix_statements_the_grammar_accepts() {
    let dependency_endpoints = BTreeMap::new();
    let inputs = KafkaRenderInputs {
        kafka_bootstrap_servers: "kafka-benchmark:9093",
        input_topic: "benchmark_input",
        output_topic: "benchmark_output",
        consumer_group: "benchmark_consumer",
        lane_count: LANES,
        dependency_endpoints: &dependency_endpoints,
    };
    let benchmarks = repository_catalog()
        .discover()
        .expect("repository benchmark catalog should load");
    for benchmark in benchmarks {
        let slug = benchmark.slug();
        let settings = RunSettings::resolve(benchmark.definition(), &[], Some(1))
            .expect("repository workload settings should resolve");
        for (name, implementation) in &benchmark.definition().implementations {
            if !matches!(implementation, Implementation::Nervix(_)) {
                continue;
            }
            let graph = benchmark
                .render_implementation_with_parameters(name, inputs, &settings.parameters)
                .expect("repository Nervix graph should render");
            assert_run_accepts(slug, "graph", &graph);
            let after_start = benchmark
                .render_after_start_with_parameters(name, inputs, &settings.parameters)
                .expect("repository Nervix post-start statements should render");
            if let Some(after_start) = after_start {
                assert_run_accepts(slug, "post-start statements", &after_start);
            }
        }
    }
}

#[test]
fn kafka_filter_map_implementations_render_from_one_workload() {
    let benchmark = load("kafka-filter-map");
    let settings = RunSettings::resolve(benchmark.definition(), &[], Some(1))
        .expect("benchmark settings should resolve");
    let dependency_endpoints = BTreeMap::from([(
        "kafka_docker_addr".to_string(),
        "kafka-benchmark:9093".to_string(),
    )]);
    let inputs = KafkaRenderInputs {
        kafka_bootstrap_servers: "kafka-benchmark:9093",
        input_topic: "benchmark_input",
        output_topic: "benchmark_output",
        consumer_group: "benchmark_consumer",
        lane_count: LANES,
        dependency_endpoints: &dependency_endpoints,
    };
    assert_eq!(
        benchmark.definition().load.shape,
        LoadShape::UniformFilterMap
    );
    assert_eq!(benchmark.definition().load.shape.messages_per_cycle(), 2);
    assert_eq!(
        benchmark.definition().load.shape.output_records_per_cycle(),
        1
    );

    let nervix = benchmark
        .render_implementation_with_parameters("nervix", inputs, &settings.parameters)
        .expect("Nervix implementation should render");
    assert_eq!(
        statements_starting_with(&nervix, "CREATE JUNCTION"),
        LANES.arch_into()
    );

    let vector = benchmark
        .render_implementation_with_parameters("vector", inputs, &settings.parameters)
        .expect("Vector implementation should render");
    assert!(vector.contains("bootstrap_servers: \"kafka-benchmark:9093\""));
    assert!(vector.contains("max_bytes: 8388608"));
    assert!(vector.contains("timeout_secs: 0.01"));
    assert!(!vector.contains("{%"));
    assert!(!vector.contains("{{"));

    let flink = benchmark
        .render_implementation_with_parameters("flink", inputs, &settings.parameters)
        .expect("Flink implementation should render");
    assert!(flink.contains("SET 'parallelism.default' = '16'"));
    assert!(flink.contains("SELECT `id`, UPPER(`value`)"));
}

#[test]
fn kafka_dedup_window_renders_a_stateful_graph_and_a_matching_competitor() {
    let benchmark = load("kafka-dedup-window");
    let settings = RunSettings::resolve(benchmark.definition(), &[], Some(1))
        .expect("benchmark settings should resolve");
    let dependency_endpoints = BTreeMap::from([(
        "kafka_docker_addr".to_string(),
        "kafka-benchmark:9093".to_string(),
    )]);
    let inputs = KafkaRenderInputs {
        kafka_bootstrap_servers: "kafka-benchmark:9093",
        input_topic: "benchmark_input",
        output_topic: "benchmark_output",
        consumer_group: "benchmark_consumer",
        lane_count: LANES,
        dependency_endpoints: &dependency_endpoints,
    };

    // Three of every eight input messages survive the filter and the deduplicator, and the driver
    // holds the harness to exactly that count.
    let shape = &benchmark.definition().load.shape;
    assert_eq!(shape.messages_per_cycle(), 1_536);
    assert_eq!(shape.output_records_per_cycle(), 576);
    assert_eq!(shape.expected_output_records(1_000), Some(576_000));

    let nervix = benchmark
        .render_implementation_with_parameters("nervix", inputs, &settings.parameters)
        .expect("Nervix implementation should render");
    assert_eq!(
        statements_starting_with(&nervix, "CREATE DEDUPLICATOR"),
        LANES.arch_into()
    );
    assert_eq!(
        statements_starting_with(&nervix, "CREATE WINDOW PROCESSOR"),
        LANES.arch_into()
    );
    assert!(nervix.contains("FILTER WHERE contains(input.value, \"x\")"));
    assert!(nervix.contains("MAX TIME 10s"));
    assert!(nervix.contains("WIDTH 500 MESSAGES 1s DURATION"));
    // The high-volume routes carry the byte cap that actually binds; the post-window emitter
    // cannot, because it sees one summary per closed window.
    assert_eq!(
        nervix
            .matches("FLUSH EACH 50ms MAX BATCH SIZE 64KiB")
            .count(),
        2 * LANES.arch_into()
    );

    let sketch_settings = RunSettings::resolve(
        benchmark.definition(),
        &[
            "sketch_enabled=true".to_owned(),
            "sketch_precision=10".to_owned(),
        ],
        Some(1),
    )
    .assured("the optional sketch uses a declared boolean and bounded precision");
    let sketch_graph = benchmark
        .render_implementation_with_parameters("nervix", inputs, &sketch_settings.parameters)
        .assured("the sketch-enabled window graph renders");
    assert_eq!(
        sketch_graph
            .matches("distinct_estimate = APPROX_COUNT_DISTINCT(input.key, 10)")
            .count(),
        LANES.arch_into()
    );
    assert_eq!(
        statements_starting_with(&sketch_graph, "CREATE WINDOW PROCESSOR"),
        LANES.arch_into()
    );

    let vector = benchmark
        .render_implementation_with_parameters("vector", inputs, &settings.parameters)
        .expect("Vector implementation should render");
    assert!(vector.contains("bootstrap_servers: \"kafka-benchmark:9093\""));
    assert!(vector.contains("type: dedupe"));
    assert!(vector.contains("end_every_period_ms: 1000"));
    assert!(vector.contains("record_count: sum"));
    assert!(!vector.contains("{%"));
    assert!(!vector.contains("{{"));

    let flink = benchmark
        .render_implementation_with_parameters("flink", inputs, &settings.parameters)
        .expect("Flink implementation should render");
    assert!(flink.contains("ROW_NUMBER() OVER (PARTITION BY `key` ORDER BY proc_time ASC)"));
    assert!(flink.contains("INTERVAL '1' SECOND"));
    assert!(flink.contains("SELECT COUNT(*) AS record_count"));
}

#[test]
fn hot_path_workloads_render_the_publisher_matrix_and_remote_placement() {
    let dependency_endpoints = BTreeMap::new();
    let inputs = KafkaRenderInputs {
        kafka_bootstrap_servers: "kafka-benchmark:9093",
        input_topic: "benchmark_input",
        output_topic: "benchmark_output",
        consumer_group: "benchmark_consumer",
        lane_count: LANES,
        dependency_endpoints: &dependency_endpoints,
    };

    for slug in [
        "hot-path-ingest",
        "hot-path-relay-fanout",
        "hot-path-remote-delivery",
        "hot-path-processor",
    ] {
        let benchmark = load(slug);
        let settings = RunSettings::resolve(benchmark.definition(), &[], Some(1))
            .assured("the repository hot-path benchmark has validated settings");
        let graph = benchmark
            .render_implementation_with_parameters("nervix", inputs, &settings.parameters)
            .assured("the repository hot-path Nervix template is valid");
        assert_eq!(
            statements_starting_with(&graph, "CREATE KAFKA TOPIC INGESTOR"),
            LANES.arch_into(),
            "{slug} must create one publisher per requested lane"
        );
    }

    let fanout = load("hot-path-relay-fanout");
    assert_eq!(
        fanout.definition().load.shape,
        LoadShape::UniformFanout {
            outputs_per_input: 4,
        }
    );
    let settings = RunSettings::resolve(fanout.definition(), &[], Some(1))
        .assured("the repository fan-out benchmark has validated settings");
    let fanout_graph = fanout
        .render_implementation_with_parameters("nervix", inputs, &settings.parameters)
        .assured("the repository fan-out template is valid");
    assert_eq!(
        statements_starting_with(&fanout_graph, "CREATE JUNCTION"),
        4
    );

    let remote = load("hot-path-remote-delivery");
    let remote_implementation = match &remote.definition().implementations["nervix"] {
        Implementation::Nervix(implementation) => Some(implementation),
        Implementation::Container(_) => None,
    }
    .verified("the repository remote-delivery workload declares a Nervix implementation");
    assert_eq!(remote_implementation.nodes, 2);
    let settings = RunSettings::resolve(remote.definition(), &[], Some(1))
        .assured("the repository remote-delivery benchmark has validated settings");
    let placement = remote
        .render_after_start_with_parameters("nervix", inputs, &settings.parameters)
        .assured("the repository remote-delivery placement template is valid")
        .verified("the repository remote-delivery workload declares post-start placement");
    assert_eq!(
        statements_starting_with(&placement, "RELOCATE INGESTOR"),
        LANES.arch_into()
    );
    assert_eq!(statements_starting_with(&placement, "RELOCATE RELAY"), 1);
    assert_eq!(statements_starting_with(&placement, "RELOCATE EMITTER"), 1);

    let processor = load("hot-path-processor");
    let expression = "CASE WHEN contains_any(input.value, vec(input.value)) THEN \
                      upper(input.value) ELSE input.value END";
    let settings = RunSettings::resolve(
        processor.definition(),
        &[format!("transform_expression={expression}")],
        Some(1),
    )
    .assured("the processor declares a STRING expression parameter");
    let graph = processor
        .render_implementation_with_parameters("nervix", inputs, &settings.parameters)
        .assured("the configured processor expression renders");
    assert_eq!(
        graph.matches(&format!("value = {expression}")).count(),
        LANES.arch_into()
    );
}
