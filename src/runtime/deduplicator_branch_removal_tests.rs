//! What the branch of a deduplicator leaves on its node when the partition removes it, and what a
//! branch that ends for any other reason keeps.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests and the Shuttle check of a removed deduplicator branch: its keys leave the
//!   node's memory and its state store, its sibling keeps its own, and the branch key's next
//!   lifetime starts without them.
//! - **Depends on.** The production unit steps, the relay the unit reads and its branch task, the
//!   node's state registry, routes and store, and the runtime's test fixtures.
//! - **Must not know.** Replica transport, schedules or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{ModelKind, ModelName, NodeRef, ParseAsType};
use nervix_primitives::{
    sync::oneshot,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    runtime::{
        deduplicator::{PublishedKeys, SavedKeys, decode_deduplicator_snapshot},
        processor_branch_task::stepped_unit::SteppedUnit,
        test_fixtures::processor_feed::ProcessorFeed,
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for something that happens soon, so a regression that leaves it waiting
/// fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(30);
/// How long the test deduplicator drops repeats, far longer than any test runs.
const MAX_TIME: Duration = Duration::from_secs(600);

pub(in crate::runtime) fn deduplicator() -> ModelName {
    named::<ModelName>("unique_users")
}

/// A deduplicator of `orders` by `input.user_id` without output routes, which asks nobody about its
/// keyed records.
pub(in crate::runtime) fn unique_users() -> BranchTemplate {
    let processor = deduplicator();
    let mut template = junction_branch_template(processor.as_str(), "orders");
    template.owner = NodeUnitRef::new(
        NodeRef::new(ModelKind::Deduplicator, processor.clone()),
        Unit::SINGLE,
    );
    let node = template
        .processors
        .get_mut(&processor)
        .assured("the fixture declares its one processor");
    let keys = test_inherited_key_plan("user_id", ParseAsType::I64);
    let program = compile_deduplicator_key_program(
        &processor,
        &keys,
        &user_schema(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .assured("the deduplicator key compiles");
    node.kind = ModelKind::Deduplicator;
    node.operation = RelayProcessorOperationTemplate::Deduplicator {
        output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
        deduplicate_on: keys,
        max_time: MAX_TIME,
        compiled_key_program: Some(program),
    };
    template
}

pub(in crate::runtime) fn user_schema() -> Arc<CompiledSchema> {
    test_schema(&[("user_id", ParseAsType::I64)])
}

/// The users `keys` remembers, oldest first.
pub(in crate::runtime) fn users(published: &PublishedKeys) -> Vec<i64> {
    let mut users = Vec::with_capacity(published.keys.len());
    for published in &published.keys {
        let [ReorderKeyPart::Int64(user)] = published.key.parts() else {
            panic!("the test deduplicator remembers one integer per record");
        };
        users.push(*user);
    }
    users
}

/// One record of `user` in the branch of `key`, and the completion of its acknowledgement.
pub(in crate::runtime) fn record(
    key: &Option<BranchKey>,
    user: i64,
) -> (RelayRecordBatch, AckCompletion) {
    let (acks, answer) = AckSet::root();
    let batch = RelayRecordBatch::single(
        user_schema(),
        key.clone(),
        test_runtime_row([("user_id".to_string(), RuntimeValue::I64(user))]),
        acks,
    )
    .assured("one test row forms a relay batch");
    (batch, answer)
}

/// One unit of the test deduplicator on this node, with the relay it reads and the state its
/// branches publish.
pub(in crate::runtime) struct DeduplicatorUnit {
    pub(in crate::runtime) stepped: SteppedUnit,
    pub(in crate::runtime) orders: ProcessorFeed,
}

impl DeduplicatorUnit {
    /// A unit that asks nobody about its records, so the test alone decides when a branch ends.
    pub(in crate::runtime) fn new(runtime: Runtime) -> Self {
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let template = Arc::new(unique_users());
        let parts = ProcessorParts::over_test_partition(&runtime, &domain, &template.owner);
        Self::over(
            ProcessorRuntimeContext::new(runtime, domain),
            template,
            parts,
        )
    }

    /// A unit of `template` that holds `parts`, in a domain that runs, over the partition of
    /// `by_tenant` that the test has installed.
    fn over(
        context: ProcessorRuntimeContext,
        template: Arc<BranchTemplate>,
        parts: ProcessorParts,
    ) -> Self {
        let ProcessorRuntimeContext {
            runtime_handle,
            domain,
            ..
        } = &context;
        publish_state_identity(
            runtime_handle,
            domain,
            ModelKind::Deduplicator,
            deduplicator(),
        );
        let orders = ProcessorFeed::of_tenants(runtime_handle, domain, &named("orders"), 1);
        let inputs = vec![orders.input(&template.owner)];
        Self {
            stepped: SteppedUnit::new(context, template, parts, inputs),
            orders,
        }
    }

    pub(in crate::runtime) fn runtime(&self) -> &Runtime {
        &self.stepped.context.runtime_handle
    }

    fn placement(&self, key: &Option<BranchKey>) -> RuntimeStatePlacement {
        self.runtime()
            .owner_state_placement_for_unit(
                &self.stepped.context.domain,
                RuntimeStateKind::Deduplicator,
                ModelKind::Deduplicator,
                deduplicator(),
                Unit::SINGLE,
                key.clone(),
            )
            .assured("the fixture publishes the deduplicator's state identity")
    }

    /// Has the branch of `key` take one record of `user`, and waits until the branch answered it.
    pub(in crate::runtime) async fn take(&mut self, key: &Option<BranchKey>, user: i64) {
        let (record, answer) = record(key, user);
        self.orders.publish(record).await;
        self.stepped.look_after_input().await;
        let outcome = timeout(WAIT, answer.wait())
            .await
            .assured("the branch answers the record it takes");
        assert_eq!(outcome, AckOutcome::Ack);
    }

    /// Has the branch of `key` publish what it remembers, as a backup's cut does.
    pub(in crate::runtime) async fn checkpoint(&self, key: &Option<BranchKey>) {
        let slot = self
            .stepped
            .parts
            .get(key)
            .assured("the checkpointed branch runs");
        let task = slot.live().assured("the checkpointed branch runs");
        let (response, published) = oneshot::channel();
        task.commands
            .send(ProcessorBranchCommand::Checkpoint {
                purpose: ProcessorCheckpointPurpose::BackupCut,
                response,
            })
            .await
            .assured("a running branch takes its commands");
        published
            .await
            .assured("a running branch answers its checkpoint")
            .assured("a deduplicator publishes its keys without failing");
    }

    /// Begins to remove the branch of `key`, as the unit does once its partition decided it.
    pub(in crate::runtime) fn begin_removal(&mut self, key: &Option<BranchKey>) {
        begin_owner_removals(
            &self.stepped.context,
            &self.stepped.template,
            [key.clone()],
            &mut self.stepped.parts,
            &mut self.stepped.steps,
        );
    }

    /// Waits until the branches being removed have ended, and applies their removal to the unit.
    pub(in crate::runtime) async fn finish_removal(&mut self) {
        let Some(StepDone::Stopped(stopped)) = self.stepped.steps.next_done().await else {
            panic!("a removal reports the branches it stopped");
        };
        finish_branch_stops(
            &self.stepped.context,
            &self.stepped.template,
            &mut self.stepped.parts,
            stopped,
        );
    }

    /// Ends the branch of `key` in `mode`, outside any removal.
    pub(in crate::runtime) async fn stop(
        &mut self,
        key: &Option<BranchKey>,
        mode: ProcessorBranchStopMode,
    ) {
        let slot = self.stepped.parts.remove(key).assured("the branch runs");
        let task = slot.live().assured("the branch runs");
        stop_processor_branch_task(
            &self.stepped.context.domain,
            deduplicator(),
            key,
            task,
            mode,
            self.runtime().graceful_task_stop(),
        )
        .await;
    }

    /// Starts the branch of `key` again in the lifetime `incarnation` and lets it read, as a unit
    /// that restores its branches does.
    async fn resume(&mut self, key: &Option<BranchKey>, incarnation: u64) {
        let prepared = PreparedProcessorBranch::prepare(
            self.stepped.context.clone(),
            &self.stepped.template,
            key.clone(),
            ProcessorBranchLifetime::Restored { claimed_copy: None },
            incarnation,
            BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the branch restores on the test domain");
        let resumed_at = self
            .stepped
            .clock
            .snapshot()
            .assured("the test domain runs")
            .now();
        self.stepped.parts.restored(
            key.clone(),
            resumed_at,
            incarnation,
            ProcessorBranchSlot::Live(Box::new(prepared.start(VecDeque::new(), None))),
        );
        self.stepped.relays.let_read(&self.stepped.parts, key);
    }

    /// The state this node holds in memory for the branch of `key`.
    pub(in crate::runtime) fn held(
        &self,
        key: &Option<BranchKey>,
    ) -> Option<Arc<ReplicatedDeduplicatorState>> {
        let state = self
            .runtime()
            .inner
            .replicated_deduplicator_states
            .get(&self.placement(key))?;
        Some(state.clone())
    }

    /// Whether this node answers for the state of the branch of `key` to its other nodes.
    fn is_routed(&self, key: &Option<BranchKey>) -> bool {
        self.runtime()
            .inner
            .state_replication_routing
            .resolve(&self.placement(key))
            .is_some()
    }

    /// The copy this node's store holds for the branch of `key`.
    fn stored(&self, key: &Option<BranchKey>) -> Option<StoredCopy> {
        let store = self
            .runtime()
            .inner
            .state_store
            .as_ref()
            .assured("the test runtime has a state store");
        let snapshot = store
            .latest_snapshot(&self.placement(key))
            .assured("the store reads its own copy")?;
        let keys = decode_deduplicator_snapshot(&snapshot.payload)
            .assured("the store holds the current keyspace shape");
        Some(StoredCopy {
            revision: snapshot.lsm,
            keys,
        })
    }

    /// Waits until this node's store holds one remembered key for the branch of `key`, and returns
    /// that copy.
    async fn stored_key(&self, key: &Option<BranchKey>) -> StoredCopy {
        timeout(WAIT, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if let Some(stored) = self.stored(key)
                    && stored.keys.recent_keys.len() == 1
                {
                    return stored;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .assured("the snapshot writer saves the branch's key within its interval")
    }
}

/// A saved keyspace and the revision it was saved at.
struct StoredCopy {
    revision: u64,
    keys: SavedKeys,
}

fn runtime_saving_every(directory: &tempfile::TempDir, interval: Duration) -> Runtime {
    let database = fjall::Database::builder(directory.path())
        .open()
        .assured("a new state directory opens");
    Runtime::with_persistence(Some(database), interval)
        .assured("a runtime opens an empty state store")
}

/// The partition removes acme while beta lives on. Acme's keys leave this node's memory, its route
/// and its state store with the branch, beta keeps its own, and acme's next branch remembers only
/// what it took itself.
#[nervix_primitives::test]
async fn a_removed_branch_takes_its_keys_with_it_and_its_sibling_keeps_its_own() {
    let directory = tempfile::tempdir().assured("the state directory opens");
    let mut unit =
        DeduplicatorUnit::new(runtime_saving_every(&directory, Duration::from_millis(10)));
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    unit.take(&acme, 10).await;
    unit.take(&beta, 10).await;
    let removed = unit
        .stepped
        .parts
        .incarnation_of(&acme)
        .assured("acme's first record began its branch");
    let saved = unit.stored_key(&acme).await;
    assert_eq!(saved.keys.incarnation, Some(removed));
    let sibling = unit.stored_key(&beta).await;

    unit.begin_removal(&acme);
    unit.finish_removal().await;

    assert!(
        unit.held(&acme).is_none(),
        "the node keeps a removed branch's keys in memory"
    );
    assert!(!unit.is_routed(&acme));
    let left = unit
        .stored(&acme)
        .assured("a removed branch leaves the copy that says it holds no key");
    assert_eq!(
        left.keys.recent_keys.len(),
        0,
        "the node keeps a removed branch's keys in its state store"
    );
    assert_eq!(left.keys.incarnation, None);
    assert!(
        left.revision > saved.revision,
        "a replica that holds the removed keys takes the empty copy for an older one"
    );
    assert!(unit.held(&beta).is_some());
    assert!(unit.is_routed(&beta));
    let kept = unit
        .stored(&beta)
        .assured("beta's copy stays in the state store");
    assert_eq!(kept.keys.incarnation, sibling.keys.incarnation);
    assert_eq!(kept.keys.recent_keys.len(), 1);

    let removed_at = unit
        .stepped
        .clock
        .snapshot()
        .assured("the test domain runs")
        .now();
    unit.take(&acme, 10).await;
    unit.checkpoint(&acme).await;
    let next = unit
        .stepped
        .parts
        .incarnation_of(&acme)
        .assured("acme's next record began its next branch");
    assert_ne!(next, removed);
    let state = unit.held(&acme).assured("acme's next branch holds state");
    let published = state.generations.load();
    assert_eq!(published.value.incarnation, Some(next));
    let [remembered] = published.value.keys.as_slice() else {
        panic!("acme's next branch remembers its one record");
    };
    assert!(
        remembered.seen_at >= removed_at,
        "acme's next branch dropped its record as a repeat of the removed branch's"
    );
    assert!(
        published.revision > left.revision,
        "acme's next branch publishes after the copy its predecessor left"
    );

    unit.stop(&acme, ProcessorBranchStopMode::Detach).await;
    unit.stop(&beta, ProcessorBranchStopMode::Detach).await;
}

/// How a branch ends without its partition having removed it.
#[derive(Debug, Clone, Copy)]
enum KeepingEnd {
    /// Its domain stops, or its node does.
    Detach,
    /// Its unit moves to another node.
    Handoff,
}

/// A branch that stops or moves stays the same branch, so it keeps its keys and continues from them.
#[rstest::rstest]
#[case::stop(KeepingEnd::Detach)]
#[case::move_to_another_node(KeepingEnd::Handoff)]
#[nervix_primitives::test]
async fn a_branch_that_stops_or_moves_keeps_its_keys(#[case] end: KeepingEnd) {
    let directory = tempfile::tempdir().assured("the state directory opens");
    let mut unit =
        DeduplicatorUnit::new(runtime_saving_every(&directory, Duration::from_secs(3_600)));
    let acme = string_branch_key("tenant", "acme");
    unit.take(&acme, 10).await;
    let lifetime = unit
        .stepped
        .parts
        .incarnation_of(&acme)
        .assured("acme's first record began its branch");

    match end {
        KeepingEnd::Detach => unit.stop(&acme, ProcessorBranchStopMode::Detach).await,
        KeepingEnd::Handoff => {
            let (response, handed_over) = oneshot::channel();
            unit.stop(&acme, ProcessorBranchStopMode::Handoff(response))
                .await;
            let handed_over = handed_over
                .await
                .assured("a branch that moves hands its lifetime over");
            assert_eq!(handed_over.incarnation, lifetime);
        }
    }
    let saved = unit
        .stored(&acme)
        .assured("a branch that ends saves what it remembers");
    assert_eq!(saved.keys.incarnation, Some(lifetime));
    assert_eq!(saved.keys.recent_keys.len(), 1);

    unit.resume(&acme, lifetime).await;
    unit.take(&acme, 10).await;
    unit.take(&acme, 11).await;
    unit.checkpoint(&acme).await;
    let state = unit.held(&acme).assured("the resumed branch holds state");
    let published = state.generations.load();
    assert_eq!(published.value.incarnation, Some(lifetime));
    assert_eq!(users(&published.value), [10, 11]);
    let first = published
        .value
        .keys
        .first()
        .assured("two keys were just compared");
    let (_, first_seen) = saved
        .keys
        .recent_keys
        .iter()
        .next()
        .assured("the saved copy holds one key");
    assert_eq!(
        first.seen_at, *first_seen,
        "the resumed branch took the repeat as a new record"
    );
    unit.stop(&acme, ProcessorBranchStopMode::Detach).await;
}

/// A key's claimant had acme released, so acme's branch has stopped here and only its state stays,
/// for the claimant. When the partition then removes acme, no task of it ends here, and its keys
/// leave this node all the same.
#[nervix_primitives::test]
async fn a_released_branch_its_partition_removes_leaves_no_keys() {
    let directory = tempfile::tempdir().assured("the state directory opens");
    let mut unit =
        DeduplicatorUnit::new(runtime_saving_every(&directory, Duration::from_secs(3_600)));
    let acme = string_branch_key("tenant", "acme");
    unit.take(&acme, 10).await;
    let (response, handed_over) = oneshot::channel();
    unit.stop(&acme, ProcessorBranchStopMode::Handoff(response))
        .await;
    let handed_over = handed_over
        .await
        .assured("a released branch hands its lifetime over");
    unit.stepped.parts.restored(
        acme.clone(),
        handed_over.restored_at,
        handed_over.incarnation,
        ProcessorBranchSlot::Released(ReleasedProcessorBranch {
            last_activity: handed_over.restored_at,
            incarnation: handed_over.incarnation,
            wasm_generation: None,
            checkpoints: Vec::new(),
            claimed_copy: None,
            start: holder_start(1),
        }),
    );
    assert!(
        unit.held(&acme).is_some(),
        "a released branch's state waits here for its claimant"
    );
    let released = unit
        .stored(&acme)
        .assured("a released branch saves what it remembers");
    assert_eq!(released.keys.recent_keys.len(), 1);

    unit.begin_removal(&acme);

    assert!(
        unit.held(&acme).is_none(),
        "the node keeps a removed branch's keys in memory"
    );
    assert!(!unit.is_routed(&acme));
    let left = timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(stored) = unit.stored(&acme)
                && stored.revision > released.revision
            {
                return stored;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the copy that says no key is left follows the removal");
    assert_eq!(left.keys.recent_keys.len(), 0);
}

/// A crash can leave a unit's branch list older than the keys its branches saved. The unit then
/// restores the lifetime that acme's present branch replaced, and its partition has it removed.
/// Neither costs the present branch its keys.
#[nervix_primitives::test]
async fn a_unit_restored_from_a_stale_branch_list_keeps_the_present_branchs_keys() {
    let directory = tempfile::tempdir().assured("the state directory opens");
    let mut unit =
        DeduplicatorUnit::new(runtime_saving_every(&directory, Duration::from_secs(3_600)));
    let acme = string_branch_key("tenant", "acme");
    const REPLACED: u64 = 4;
    const PRESENT: u64 = 5;
    unit.resume(&acme, PRESENT).await;
    unit.take(&acme, 10).await;
    unit.stop(&acme, ProcessorBranchStopMode::Detach).await;
    let saved = unit
        .stored(&acme)
        .assured("a branch that ends saves what it remembers");

    unit.resume(&acme, REPLACED).await;
    unit.begin_removal(&acme);
    unit.finish_removal().await;
    assert!(unit.held(&acme).is_none());
    let kept = unit
        .stored(&acme)
        .assured("the present branch's copy stays in the state store");
    assert_eq!(kept.revision, saved.revision);
    assert_eq!(kept.keys.incarnation, Some(PRESENT));

    unit.resume(&acme, PRESENT).await;
    unit.take(&acme, 10).await;
    unit.checkpoint(&acme).await;
    let state = unit.held(&acme).assured("the present branch holds state");
    assert_eq!(
        state.generations.load().revision,
        saved.revision,
        "the present branch took the repeat as a new record"
    );
    unit.stop(&acme, ProcessorBranchStopMode::Detach).await;
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_interconnect::BranchDecisionKind;
    use nervix_models::ParametrizerName;

    use super::*;
    use crate::runtime::parametrizer_partition::TestBranchPartition;

    const MODEL_TASK_JOINS: &str =
        "Shuttle fails the whole execution when a model task panics, so no join observes one";
    /// The lifetime of acme's branch that the partition removes, and the one that follows it.
    const REMOVED: u64 = 1;
    const NEXT: u64 = 2;
    /// The user only the removed branch takes.
    const REMOVED_USER: i64 = 10;
    /// The user only the key's next branch takes.
    const NEXT_USER: i64 = 11;
    /// How often the reader resolves the branch key's state while one lifetime follows the other.
    const READS: usize = 3;

    /// A unit whose questions about its records this node's table of `by_tenant` answers, as it does
    /// for a unit that was told to stop. The table holds `acme`'s branch and changes as the test has
    /// its owner decide.
    fn unit_that_reads_its_table(acme: &BranchKey) -> (DeduplicatorUnit, TestBranchPartition) {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let by_tenant = named::<ParametrizerName>("by_tenant");
        let partition = runtime.install_test_branch_partition(
            &domain,
            &by_tenant,
            Unit::SINGLE,
            named("node-1"),
            [(acme.clone(), REMOVED)],
        );
        let template = Arc::new(BranchTemplate {
            parametrizer: Some(by_tenant),
            ..unique_users()
        });
        let parts = ProcessorParts::new(&runtime, &domain, &template);
        let context = ProcessorRuntimeContext::new(runtime, domain);
        let unit = DeduplicatorUnit::over(context, template, parts);
        unit.stepped.stop.send_replace(true);
        (unit, partition)
    }

    /// The partition removes acme's branch while acme's next record arrives and a reader, as a
    /// replica's request and an inspection are, keeps resolving the state this node holds for acme.
    /// Whenever the record comes and the removed branch ends relative to each other and to the
    /// reader, the removed branch takes nothing of the record, the node holds nothing of that branch
    /// once the unit applied its removal, the branch built for the record remembers that record
    /// alone, and no publication shows one lifetime's keys as another's.
    #[test]
    fn shuttle_a_branch_keys_next_lifetime_never_sees_the_removed_branchs_keys() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                let acme = string_branch_key("tenant", "acme");
                let key = acme.clone().assured("the fixture key is present");
                let (mut unit, partition) = unit_that_reads_its_table(&key);
                unit.take(&acme, REMOVED_USER).await;
                unit.checkpoint(&acme).await;

                let reading = nervix_primitives::task::spawn({
                    let runtime = unit.runtime().clone();
                    let placement = unit.placement(&acme);
                    async move {
                        for _ in 0..READS {
                            nervix_primitives::task::yield_now().await;
                            let held = match runtime
                                .inner
                                .replicated_deduplicator_states
                                .get(&placement)
                            {
                                Some(state) => state.clone(),
                                None => continue,
                            };
                            let published = held.generations.load();
                            let remembered = users(&published.value);
                            match published.value.incarnation {
                                Some(REMOVED) => assert_eq!(remembered, [REMOVED_USER]),
                                Some(_) => assert_eq!(
                                    remembered,
                                    [NEXT_USER],
                                    "the next lifetime's publication shows the removed branch's \
                                     keys"
                                ),
                                None => assert!(remembered.is_empty()),
                            }
                        }
                    }
                });

                partition.publish(2, [(key.clone(), REMOVED, BranchDecisionKind::Remove)]);
                let (next, answer) = record(&acme, NEXT_USER);
                let producing = nervix_primitives::task::spawn({
                    let orders = unit.orders.clone();
                    async move { orders.publish(next).await }
                });
                unit.begin_removal(&acme);
                unit.finish_removal().await;
                assert!(
                    unit.held(&acme).is_none(),
                    "the node keeps a removed branch's keys in memory"
                );
                assert!(!unit.is_routed(&acme));

                partition.publish(3, [(key, NEXT, BranchDecisionKind::Create)]);
                producing.await.assured(MODEL_TASK_JOINS);
                unit.stepped.look_again().await;
                assert_eq!(answer.wait().await, AckOutcome::Ack);
                unit.stop(&acme, ProcessorBranchStopMode::Detach).await;
                let state = unit.held(&acme).assured("acme's next branch holds state");
                let published = state.generations.load();
                assert_eq!(published.value.incarnation, Some(NEXT));
                assert_eq!(
                    users(&published.value),
                    [NEXT_USER],
                    "acme's next branch remembers its own record alone"
                );
                assert!(unit.is_routed(&acme));
                reading.await.assured(MODEL_TASK_JOINS);
            });
        });
    }
}
