//! Allocation bounds and held-memory accounting tests for idle parametrized branches.
//!
//! Layer: test harness.
//! - **Owns.** Verifying over production owners (`RuntimeMetrics`, `RelayUnit`/`RelayPart`,
//!   `PreparedProcessorBranch`/`ProcessorBranchTask`, `ParametrizerPartition`) that an idle
//!   parametrized branch stays small, counts on `HeldMemoryHolder::Branches` and the node total,
//!   and releases its held bytes once the branch or domain ends.
//! - **Depends on.** Production runtime owners and jemalloc statistics.
//! - **Must not know.** Private internals beyond crate-visible runtime owner APIs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "bounds live allocator bytes and held-memory accounting per idle branch over \
                  production runtime owners"
    )
)]

use std::{collections::VecDeque, mem::size_of, num::NonZeroUsize, time::Duration};

use nervix_execution::HeldMemory;
use nervix_interconnect::BranchPartitionSubject;
use nervix_models::{
    AckMode, CheckpointLineage, ClusterNodeName, DomainName, FieldName, HeldMemoryHolder,
    ModelKind, ModelName, NodeRef, NodeUnitRef, ParametrizerName, ParseAsType,
    PartitionEpochNumber, RelayName, SchemaField, Timestamp, Unit,
};
use nervix_primitives::{sync::Arc, time::Instant};

use super::{
    BranchKeyOrder, BranchesOwner, PreparedProcessorBranch, ProcessorBranchLifetime,
    ProcessorRuntimeContext, RelayBoundaryFanout, RelayBoundaryServices, RelayPartitioning,
    RemoteRuntimeConsumers, RetainedStateOpening, Runtime, RuntimeEnvironment, RuntimeSettings,
    TaskStopWait,
    branch_runtime::BranchHandOver,
    parametrizer_partition::ParametrizerPartition,
    processor_branch_activity::{BranchActivity, LifecycleRevision},
    processor_branch_benchmark::{
        FixtureExecution, FixtureProcessor, PlannedProcessor, event_batch,
    },
    processor_branch_task::{ProcessorBranchStopMode, UnitRelays, stop_processor_branch_task},
    string_branch_key,
    test_fixtures::{named, test_reader},
};
use crate::{
    memory_accounts::MemoryAccounts,
    metrics::{DeliveryObservation, NodeBatchMetricsSpec, RelayMetricsHandle, RuntimeMetrics},
    runtime_ack::{AckRootTracker, AckSet},
};

/// Upper bound on live allocated bytes per idle branch for the full `moved-rows` worker metric
/// set (29 series across ingestor routes, two relays, and junction input/output) after two
/// observations 75 seconds apart. Before compact rolling histograms and shared `Arc<MetricKey>`
/// keys, this cost ~750 KiB/branch.
const MAX_IDLE_BRANCH_METRICS_BYTES: u64 = 24 * 1024;

/// Upper bound on the incremental bytes allocated by the first observation on all worker-node
/// per-branch metric series. Before compact histogram buckets, this allocated ~598 KiB/branch.
const MAX_FIRST_OBSERVATION_METRICS_BYTES: u64 = 4 * 1024;

/// Upper bound on live allocated bytes per idle branch in one `RelayUnit`/`RelayPart` (including
/// its per-branch relay metric series). Before the fix, this cost ~118 KiB/branch.
const MAX_IDLE_RELAY_OWNER_BRANCH_BYTES: u64 = 8 * 1024;

/// Upper bound on live allocated bytes per idle branch in one junction `ProcessorBranchTask`
/// (including its output relay and per-branch metric series) in an unoptimized debug build.
/// Before the fix, this cost ~360 KiB/branch.
const MAX_IDLE_JUNCTION_BRANCH_TASK_BYTES: u64 = 32 * 1024;

/// Per-thread jemalloc allocation counters. Measuring the current OS thread's net live bytes
/// keeps the allocation bounds deterministic even when hundreds of sibling unit tests allocate on
/// other threads in the same process.
#[derive(Clone, Copy)]
struct ThreadAllocSnapshot {
    allocated: u64,
    deallocated: u64,
}

impl ThreadAllocSnapshot {
    fn now() -> Self {
        let allocated_counter = tikv_jemalloc_ctl::thread::allocatedp::read()
            .expect("jemalloc thread.allocatedp is available in server tests");
        let deallocated_counter = tikv_jemalloc_ctl::thread::deallocatedp::read()
            .expect("jemalloc thread.deallocatedp is available in server tests");
        // SAFETY: Both pointers belong to the calling thread's jemalloc thread-local counters
        // and are read synchronously on that same thread before it exits.
        let (allocated, deallocated) =
            unsafe { (allocated_counter.get(), deallocated_counter.get()) };
        Self {
            allocated,
            deallocated,
        }
    }

    fn live_growth_since(self, before: Self) -> u64 {
        let alloc_delta = self.allocated.saturating_sub(before.allocated);
        let dealloc_delta = self.deallocated.saturating_sub(before.deallocated);
        alloc_delta.saturating_sub(dealloc_delta)
    }
}

#[test]
fn boxed_branch_channel_messages_keep_tokio_mpsc_blocks_small() {
    // Tokio allocates a 32-slot block per channel regardless of capacity; boxing large message
    // payloads keeps each block at 256 bytes instead of 4.6 KiB.
    assert_eq!(size_of::<Box<BranchHandOver>>() * 32, 256);
}

#[test]
fn idle_branch_metrics_allocation_is_bounded_and_counted() {
    let warmup: usize = 50;
    let measured: usize = 400;
    let total = warmup + measured;
    let measured_u64 = u64::try_from(measured).expect("measured fits u64");
    let total_u64 = u64::try_from(total).expect("total fits u64");

    let held = HeldMemory::new();
    let metrics = RuntimeMetrics::counting_in(MemoryAccounts::of_node(&held));
    let domain = DomainName::parse("chaos_rows").expect("valid domain");
    let node = ClusterNodeName::parse("worker").expect("valid node");
    let ingestor = ModelName::parse("rows_in").expect("valid ingestor");
    let junction = ModelName::parse("rows_recall").expect("valid junction");
    let r_first = RelayName::parse("rows_first_orders").expect("valid relay");
    let r_orders = RelayName::parse("rows_orders").expect("valid relay");
    let r_recalled = RelayName::parse("rows_recalled").expect("valid relay");
    let ingestor_owner = NodeUnitRef::new(
        NodeRef::new(ModelKind::Ingestor, ingestor.clone()),
        Unit::SINGLE,
    );

    let mut handles = Vec::with_capacity(total);
    let mut alloc_after_warmup = ThreadAllocSnapshot::now();
    for i in 0..total {
        if i == warmup {
            alloc_after_warmup = ThreadAllocSnapshot::now();
        }
        let key =
            string_branch_key("branch_name", &format!("customer-{i:06}")).expect("branch key");
        let fp = key.fingerprint();
        let in_route_1 = metrics.resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain: &domain,
            kind: ModelKind::Ingestor,
            node: &ingestor,
            relay: &r_first,
            physical_node_id: Some(&node),
            direction: "sent",
            branch: Some(fp),
        });
        let in_route_2 = metrics.resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain: &domain,
            kind: ModelKind::Ingestor,
            node: &ingestor,
            relay: &r_orders,
            physical_node_id: Some(&node),
            direction: "sent",
            branch: Some(fp),
        });
        let in_input = metrics.resolve_unit_branch_message_metrics(
            &domain,
            &ingestor_owner,
            Some(&node),
            "received",
            fp,
        );
        let part = Unit::partition(u32::try_from(i % 4).expect("mod 4"));
        let relay_orders = metrics.resolve_relay_metrics(
            &domain,
            &r_orders,
            part,
            Some(&node),
            "concrete",
            Some(fp),
        );
        let relay_recalled = metrics.resolve_relay_metrics(
            &domain,
            &r_recalled,
            part,
            Some(&node),
            "concrete",
            Some(fp),
        );
        let j_in = metrics.resolve_unit_node_input_metrics(NodeBatchMetricsSpec {
            unit: part,
            domain: &domain,
            kind: ModelKind::Junction,
            node: &junction,
            relay: &r_orders,
            physical_node_id: Some(&node),
            direction: "received",
            branch: Some(fp),
        });
        let j_out = metrics.resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: part,
            domain: &domain,
            kind: ModelKind::Junction,
            node: &junction,
            relay: &r_recalled,
            physical_node_id: Some(&node),
            direction: "sent",
            branch: Some(fp),
        });
        handles.push((
            in_route_1,
            in_route_2,
            in_input,
            relay_orders,
            relay_recalled,
            j_in,
            j_out,
        ));
    }
    let alloc_created = ThreadAllocSnapshot::now();
    let per_branch_created = alloc_created.live_growth_since(alloc_after_warmup) / measured_u64;

    let ts1 = Timestamp::from_unix_nanos(1_700_000_001_000_000_000);
    let ing1 = [1_700_000_000_990_000_000_i64];
    let observe_all = |slice: &[(
        crate::metrics::BatchMetricsHandle,
        crate::metrics::BatchMetricsHandle,
        crate::metrics::MessageMetricsHandle,
        RelayMetricsHandle,
        RelayMetricsHandle,
        crate::metrics::NodeInputMetricsHandle,
        crate::metrics::BatchMetricsHandle,
    )],
                       ts: Timestamp,
                       ing: &[i64]| {
        for (in_r1, in_r2, in_in, r_ord, r_rec, j_in, j_out) in slice {
            in_r1.observe(1, 160, Some(ts));
            in_r2.observe(1, 160, Some(ts));
            in_in.observe(2, 320, Some(ts));
            r_ord.observe_batch(1, 160, Some(ts), Instant::now());
            r_ord.observe_buffer(1, 1);
            j_in.observe_delivery(&DeliveryObservation {
                messages: 1,
                bytes: 160,
                delivered_at: ts,
                ingested_at: ing,
            });
            j_out.observe(1, 160, Some(ts));
            r_rec.observe_batch(1, 160, Some(ts), Instant::now());
            r_rec.observe_buffer(1, 1);
        }
    };

    observe_all(&handles[..warmup], ts1, &ing1);
    let alloc_before_obs1 = ThreadAllocSnapshot::now();
    observe_all(&handles[warmup..], ts1, &ing1);
    let alloc_after_obs1 = ThreadAllocSnapshot::now();
    let per_branch_obs1 = alloc_after_obs1.live_growth_since(alloc_before_obs1) / measured_u64;

    let ts2 = Timestamp::from_unix_nanos(1_700_000_076_000_000_000);
    let ing2 = [1_700_000_075_990_000_000_i64];
    observe_all(&handles[..warmup], ts2, &ing2);
    let alloc_before_obs2 = ThreadAllocSnapshot::now();
    observe_all(&handles[warmup..], ts2, &ing2);
    let alloc_after_obs2 = ThreadAllocSnapshot::now();
    let per_branch_obs2 = alloc_after_obs2.live_growth_since(alloc_before_obs2) / measured_u64;

    let per_branch_total = per_branch_created + per_branch_obs1 + per_branch_obs2;
    assert!(
        per_branch_obs1 <= MAX_FIRST_OBSERVATION_METRICS_BYTES,
        "first observation per branch allocated {per_branch_obs1} B, exceeding \
         {MAX_FIRST_OBSERVATION_METRICS_BYTES} B"
    );
    assert!(
        per_branch_total <= MAX_IDLE_BRANCH_METRICS_BYTES,
        "idle branch metrics allocated {per_branch_total} B/branch (created={per_branch_created}, \
         obs1={per_branch_obs1}, obs2={per_branch_obs2}), exceeding \
         {MAX_IDLE_BRANCH_METRICS_BYTES} B/branch"
    );

    let report = held.report();
    let branches_bytes = report
        .bytes_of(HeldMemoryHolder::Branches)
        .expect("branches holder line is reported");
    assert_eq!(report.total_bytes, branches_bytes);
    assert!(
        branches_bytes >= total_u64 * 4 * 1024,
        "held branches memory ({branches_bytes} B) must reflect {total} branches' metric series"
    );
    assert!(
        branches_bytes <= total_u64 * MAX_IDLE_BRANCH_METRICS_BYTES,
        "held branches memory ({branches_bytes} B) exceeded bound for {total} branches"
    );

    drop(handles);
    metrics.remove_domain_branch_series(&domain);
    let after_removal = held.report();
    assert_eq!(after_removal.bytes_of(HeldMemoryHolder::Branches), Some(0));
    assert_eq!(after_removal.total_bytes, 0);
}

#[nervix_primitives::test]
async fn idle_relay_owner_branch_allocation_is_bounded_and_counted() {
    let warmup: usize = 50;
    let measured: usize = 400;
    let total = warmup + measured;
    let measured_u64 = u64::try_from(measured).expect("measured fits u64");
    let total_u64 = u64::try_from(total).expect("total fits u64");

    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(nervix_execution::Executor::default()),
        RuntimeSettings::default(),
    )
    .expect("runtime");
    let domain = super::processor_branch_benchmark::running_domain(&runtime);
    let relay = RelayName::parse("rows_orders").expect("relay");
    let parametrizer = ParametrizerName::parse("by_customer").expect("parametrizer");
    let schema = super::processor_branch_benchmark::event_schema();
    let keys: Vec<_> = (0..total)
        .map(|i| {
            string_branch_key("branch_name", &format!("customer-{i:06}"))
                .expect("customer branch key")
        })
        .collect();
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        keys.iter().cloned().map(|key| (key, 1)),
    );
    let fanout = RelayBoundaryFanout::parametrized(
        NonZeroUsize::new(1).expect("1"),
        runtime.executor().held_memory(),
        BranchesOwner::new(&runtime, &domain, &parametrizer, &relay),
    );
    let mut downstream = fanout.register_reader(&test_reader("consumer"), AckMode::Attached);
    let drain = nervix_primitives::task::spawn(async move {
        while let Some(batch) = downstream.recv().await {
            batch.ack_success();
        }
    });
    let services = Arc::new(RelayBoundaryServices::new(
        fanout,
        &RemoteRuntimeConsumers::default(),
        None,
        RelayPartitioning::Whole,
        Arc::new(AckRootTracker::default()),
    ));
    let owner = runtime
        .own_relay_unit(&domain, &relay, Unit::SINGLE, &services)
        .expect("relay unit owner");
    let mut alloc_before = ThreadAllocSnapshot::now();
    for (i, key) in keys.iter().enumerate() {
        if i == warmup {
            nervix_primitives::time::sleep(Duration::from_millis(50)).await;
            alloc_before = ThreadAllocSnapshot::now();
        }
        let mut batch = event_batch(
            &schema,
            i64::try_from(i).expect("i64"),
            vec![1_700_000_001_000_000_000],
            |v| v,
            AckSet::empty,
        );
        batch.key = Some(key.clone());
        runtime
            .ingest_stream_boundary_message(&domain, &relay, &services, &batch)
            .await
            .expect("deliver");
    }
    nervix_primitives::time::sleep(Duration::from_millis(200)).await;
    let alloc_after = ThreadAllocSnapshot::now();
    let per_branch = alloc_after.live_growth_since(alloc_before) / measured_u64;
    assert!(
        per_branch <= MAX_IDLE_RELAY_OWNER_BRANCH_BYTES,
        "idle relay owner branch allocated {per_branch} B/branch, exceeding \
         {MAX_IDLE_RELAY_OWNER_BRANCH_BYTES} B/branch"
    );

    let report = runtime.executor().held_memory().report();
    let branches_bytes = report
        .bytes_of(HeldMemoryHolder::Branches)
        .expect("branches holder line is reported");
    assert!(
        branches_bytes >= total_u64 * 512,
        "relay owner held branches memory ({branches_bytes} B) must count {total} branches"
    );

    drop(owner);
    drain.abort();
    let _ = drain.await;
    drop(services);
    runtime
        .metrics()
        .remove_relay_unit(&domain, &relay, Unit::SINGLE);
    let after_stop = runtime.executor().held_memory().report();
    assert_eq!(after_stop.bytes_of(HeldMemoryHolder::Branches), Some(0));
    assert_eq!(after_stop.total_bytes, 0);
}

#[nervix_primitives::test]
async fn idle_junction_branch_task_allocation_is_bounded_and_counted() {
    let warmup: usize = 50;
    let measured: usize = 400;
    let total = warmup + measured;
    let measured_u64 = u64::try_from(measured).expect("measured fits u64");
    let total_u64 = u64::try_from(total).expect("total fits u64");

    let planned =
        PlannedProcessor::plan(FixtureProcessor::Junction, FixtureExecution::default()).await;
    let parametrizer = ParametrizerName::parse("by_customer").expect("parametrizer");
    let keys: Vec<_> = (0..total)
        .map(|i| {
            string_branch_key("branch_name", &format!("customer-{i:06}"))
                .expect("customer branch key")
        })
        .collect();
    let _partition = planned.runtime.install_test_branch_partition(
        &planned.domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        keys.iter().cloned().map(|key| (key, 1)),
    );
    let input_fanout = RelayBoundaryFanout::parametrized(
        NonZeroUsize::MIN,
        planned.runtime.executor().held_memory(),
        BranchesOwner::new(
            &planned.runtime,
            &planned.domain,
            &parametrizer,
            &planned.inputs[0],
        ),
    );
    let readers =
        input_fanout.register_branch_readers(&planned.node, AckMode::Attached, Unit::SINGLE);
    let input_services = Arc::new(RelayBoundaryServices::new(
        input_fanout,
        &RemoteRuntimeConsumers::default(),
        None,
        RelayPartitioning::Whole,
        Arc::new(AckRootTracker::default()),
    ));
    let counters = planned
        .runtime
        .node_quiesce_counters(&planned.domain, planned.node.clone());
    let relays =
        UnitRelays::asking_nobody(vec![(planned.inputs[0].clone(), readers)], counters.clone());
    let mut tasks = Vec::with_capacity(total);
    let mut alloc_before = ThreadAllocSnapshot::now();
    for (i, branch_key) in keys.iter().enumerate() {
        if i == warmup {
            while counters.admitted_work() != 0 || input_services.shared().unread().read() != 0 {
                nervix_primitives::task::yield_now().await;
            }
            alloc_before = ThreadAllocSnapshot::now();
        }
        let key = Some(branch_key.clone());
        let task = PreparedProcessorBranch::prepare(
            ProcessorRuntimeContext::new(planned.runtime.clone(), planned.domain.clone()),
            &planned.template,
            key.clone(),
            ProcessorBranchLifetime::Appeared,
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("prepare")
        .start(VecDeque::new(), None);
        let activity = BranchActivity::begin(
            key.clone(),
            Timestamp::from_unix_nanos(1),
            &LifecycleRevision::begin(),
        );
        assert!(relays.begin_reading(&key, 1, activity, &task));
        let mut batch = event_batch(
            &planned.schema,
            i64::try_from(i).expect("i64"),
            vec![1_700_000_001_000_000_000],
            |v| v,
            AckSet::empty,
        );
        batch.key = key;
        planned
            .runtime
            .ingest_stream_boundary_message(
                &planned.domain,
                &planned.inputs[0],
                &input_services,
                &batch,
            )
            .await
            .expect("deliver");
        tasks.push(task);
    }
    while counters.admitted_work() != 0 || input_services.shared().unread().read() != 0 {
        nervix_primitives::task::yield_now().await;
    }
    nervix_primitives::time::sleep(Duration::from_millis(200)).await;
    let alloc_after = ThreadAllocSnapshot::now();
    let per_branch = alloc_after.live_growth_since(alloc_before) / measured_u64;
    assert!(
        per_branch <= MAX_IDLE_JUNCTION_BRANCH_TASK_BYTES,
        "idle junction branch task allocated {per_branch} B/branch, exceeding \
         {MAX_IDLE_JUNCTION_BRANCH_TASK_BYTES} B/branch"
    );

    let report = planned.runtime.executor().held_memory().report();
    let branches_bytes = report
        .bytes_of(HeldMemoryHolder::Branches)
        .expect("branches holder line is reported");
    assert!(
        branches_bytes >= total_u64 * 4 * 1024,
        "junction held branches memory ({branches_bytes} B) must count {total} branches"
    );

    for (i, task) in tasks.into_iter().enumerate() {
        let key = Some(keys[i].clone());
        stop_processor_branch_task(
            &planned.domain,
            planned.node.identifier.clone(),
            &key,
            &task,
            ProcessorBranchStopMode::Evict,
            TaskStopWait::Finish {
                report_after: Duration::from_secs(30),
            },
        )
        .await;
    }
    drop(relays);
    drop(input_services);
    let after_evict = planned.runtime.executor().held_memory().report();
    let after_evict_branches = after_evict
        .bytes_of(HeldMemoryHolder::Branches)
        .expect("branches holder line is reported");
    assert!(
        branches_bytes.saturating_sub(after_evict_branches) >= total_u64 * 4 * 1024,
        "evicting {total} junction branch tasks must release their held branches memory \
         (before={branches_bytes} B, after={after_evict_branches} B)"
    );
    planned.output.end().await;
    planned
        .runtime
        .metrics()
        .remove_domain_branch_series(&planned.domain);
    let after_stop = planned.runtime.executor().held_memory().report();
    assert_eq!(
        after_stop.bytes_of(HeldMemoryHolder::Branches),
        Some(0),
        "ending the output relay owner and domain branch series must release all remaining held \
         branches memory"
    );
    assert_eq!(after_stop.total_bytes, 0);
}

#[test]
fn parametrizer_partition_accounts_live_branches_and_releases_on_expiry() {
    let held = HeldMemory::new();
    let line = held.line(HeldMemoryHolder::Branches);
    let subject = BranchPartitionSubject {
        domain: DomainName::parse("chaos_rows").expect("valid domain"),
        parametrizer: ParametrizerName::parse("by_customer").expect("valid parametrizer"),
        unit: Unit::partition(0),
        epoch: PartitionEpochNumber::FIRST,
    };
    let mut partition = ParametrizerPartition::new(
        subject,
        Some(NonZeroUsize::new(1024).expect("nonzero")),
        Duration::from_secs(60),
        Vec::new(),
        BranchKeyOrder::of(&[SchemaField {
            name: FieldName::parse("branch_name").expect("valid field"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }]),
        CheckpointLineage::new(1).into(),
    );
    partition.attach_held_memory(&line);
    assert_eq!(held.report().bytes_of(HeldMemoryHolder::Branches), Some(0));

    let t0 = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
    for i in 0..200_u32 {
        let key =
            string_branch_key("branch_name", &format!("customer-{i:04}")).expect("branch key");
        let ordered = partition.table.ordered(key).expect("ordered key");
        partition.place(ordered, t0);
    }
    let active_bytes = held
        .report()
        .bytes_of(HeldMemoryHolder::Branches)
        .expect("branches line present");
    assert!(
        active_bytes >= 200 * 128,
        "200 live branches in a parametrizer partition must count on the branches line, got \
         {active_bytes} B"
    );
    assert_eq!(held.report().total_bytes, active_bytes);

    let after_ttl = Timestamp::from_unix_nanos(1_700_000_120_000_000_000);
    assert!(partition.expire(after_ttl).is_some());
    assert_eq!(held.report().bytes_of(HeldMemoryHolder::Branches), Some(0));
    assert_eq!(held.report().total_bytes, 0);
}
