//! A processor unit settles a claim whose branch it installed once a stored lifecycle names the key.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the order an installed claim follows (the branch begins, a stored lifecycle
//!   names its key, the key's input runs, its holder is asked to forget it), of what the unit's
//!   stop, handoff and drop do with a claim that still waits, and of the forgets a restored unit
//!   still owes.
//! - **Depends on.** The window fixture of the processor restore tests, the production partition
//!   moves and supervisor loop, and the runtime's executor fixtures.
//! - **Must not know.** How a holder releases or forgets a key, or how state travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU16;

use error_stack::Report;
use futures_util::FutureExt as _;
use nervix_models::{
    PartitionEpochNumber, ResolvedParametrizerPartitions, StateInspectionBranchSelection,
    UnitPartitionCounts,
};
use nervix_primitives::time::sleep_until;

use super::*;
use crate::runtime::{
    NodeQuiesceWorkGuard,
    branch_lru_state::BranchLruSnapshotError,
    claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
    entity_drop::DiscardedWorkCounts,
    partition_claims::{CatalogedKey, ReadCatalog, UnitPartitionTransition},
    processor_branch_task::ProcessorBranchInput,
    processor_partition_moves::{ClaimProgressOutcome, ProcessorBranchSlot},
};

/// The unit whose claims the tests follow.
const CLAIMANT: Unit = Unit::partition(5);

/// The unit four partitions placed `beta` and `zeta` in, which the claimant takes them from.
const HOLDER: Unit = Unit::partition(1);

/// A lifecycle snapshot interval no test reaches, so only a claim's own save stores the lifecycle.
const SNAPSHOTS_LATER: Duration = Duration::from_secs(3_600);

/// The key of one tenant's branch.
fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).expect("the fixture's branches have keys")
}

/// The catalog a claimant reads when its holder still names each of `keys`.
fn catalog_of(keys: &[&BranchKey]) -> ReadCatalog {
    ReadCatalog::naming(keys.iter().map(|key| CatalogedKey {
        key: (*key).clone(),
        holder: HOLDER,
    }))
}

/// The report of a claim that brought the state of `key`, whose branch goes on as the lifetime
/// `incarnation`.
fn installed_claim(key: &BranchKey, incarnation: u64) -> ClaimProgress {
    ClaimProgress::Claimed {
        key: key.clone(),
        result: Ok(ClaimedKey::Installed {
            holder: HOLDER,
            incarnation,
            last_activity: Timestamp::from_unix_nanos(1_000),
        }),
    }
}

/// The names the store's lifecycle gives `keys`.
fn named_branches(keys: &[&BranchKey]) -> Option<BTreeSet<String>> {
    Some(keys.iter().map(|key| key.as_str().to_string()).collect())
}

/// The fixture's window processor as unit 5 of a parametrizer that grows from four partitions to
/// eight, on a node of its own. No unit of the previous count runs here, so every request its claims
/// send fails at once, and each test reports what a holder would have answered.
struct ClaimantUnit {
    fixture: OpenWindowFixture,
    transition: UnitPartitionTransition,
    executor: Executor,
    runtime: Runtime,
    domain: DomainName,
    _directory: tempfile::TempDir,
}

impl ClaimantUnit {
    /// The unit on a node that snapshots each lifecycle every `snapshot_interval`.
    fn new(snapshot_interval: Duration) -> Self {
        let mut fixture = OpenWindowFixture::new();
        let partitions = |count: u16| {
            ResolvedParametrizerPartitions::Direct(
                NonZeroU16::new(count).expect("the test counts are positive"),
            )
        };
        let transition = UnitPartitionTransition {
            parametrizer: named::<ParametrizerName>("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(8)),
            previous: RelayPartitioning::of_partitions(partitions(4)),
            unit: CLAIMANT,
        };
        fixture.template.owner = NodeUnitRef::new(fixture.template.owner.node.clone(), CLAIMANT);
        fixture.template.partition_transition = Some(transition.clone());

        let directory = tempfile::tempdir().expect("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let executor = single_worker_executor();
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(executor.clone())
        };
        let settings = RuntimeSettings::resolve(Some(snapshot_interval), None)
            .expect("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        let domain = domain("restarted");
        install_unpaced_test_domain(&runtime, &domain);
        runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    domain.clone(),
                    ModelKind::WindowProcessor,
                    fixture.processor.clone(),
                ),
                CLAIMANT,
            ),
            ScheduledStateAssignment {
                identity: ScheduledStateIdentity {
                    schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: None,
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
            },
        );
        Self {
            fixture,
            transition,
            executor,
            runtime,
            domain,
            _directory: directory,
        }
    }

    /// The transition counts the unit publishes, once it published any.
    fn counts(&self) -> Option<UnitPartitionCounts> {
        let holdings = self.runtime.partition_transition_holdings(
            &self.domain,
            &self.transition.parametrizer,
            self.transition.epoch,
        );
        holdings.first().map(|holdings| holdings.counts)
    }

    fn stored(&self) -> Option<BTreeSet<String>> {
        stored_branches(&self.fixture, &self.runtime, &self.domain)
    }

    /// Starts the unit's task over `input`, and waits until it began its moves.
    async fn start(&self, input: &RelayBroadcast<RelayRecordBatch>) -> RunningProcessor {
        let processor = self
            .fixture
            .start_in_transition(&self.runtime, &self.domain, input);
        timeout(WAIT, async {
            while self.counts().is_none() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the unit publishes its holdings once it restored its branches");
        processor
    }

    /// Hands the unit's task one row of `key` and returns how its acknowledgement will end.
    async fn send(
        &self,
        input: &RelayBroadcast<RelayRecordBatch>,
        key: &BranchKey,
        latency: i64,
    ) -> AckCompletion {
        let (acks, completion) = AckSet::root();
        input
            .broadcast(self.fixture.input_batch(&Some(key.clone()), latency, acks))
            .await
            .expect("the input queues");
        completion
    }

    /// Waits until the window of `key`, whose branch goes on as the claimed lifetime 4, holds rows
    /// of `latencies` in that order.
    async fn until_window_holds(&self, key: &BranchKey, latencies: &[i64]) {
        let expected = Some(latencies.to_vec());
        let branch = Some(key.clone());
        timeout(WAIT, async {
            loop {
                let published = self
                    .fixture
                    .published_latencies(&self.runtime, &self.domain, &branch, 4)
                    .await;
                if published == expected {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the claimed key's window holds its input in arrival order");
    }

    /// Brings the unit's task to the point where the claim of `key` installed its branch and waits
    /// for a stored lifecycle, whose save waits for room in the held bulk class. The unit parked
    /// the key's input before.
    async fn install_while_its_save_waits(
        &self,
        processor: &RunningProcessor,
        key: &BranchKey,
    ) -> HeldBulkMemory {
        // Nothing was stored for the key, so its branch installs without room in the bulk class.
        let held = HeldBulkMemory::hold(&self.executor);
        report(processor, installed_claim(key, 4)).await;
        timeout(WAIT, async {
            while !held.has_waiter() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the save of the lifecycle that names the claimed key waits for its room");
        assert_eq!(
            processor
                .inspected_branches(StateInspectionBranchSelection::All)
                .await
                .expect("a unit whose claim waits for a stored lifecycle names its branches"),
            vec![Some(key.clone())],
            "the claim installed its key's branch"
        );
        held
    }
}

/// Reports `progress` to the unit's task, as one of its claim tasks does.
async fn report(processor: &RunningProcessor, progress: ClaimProgress) {
    processor
        .commands
        .send(ProcessorNodeCommand::PartitionClaim(progress))
        .await
        .expect("the unit takes the report");
}

/// The claims of a unit whose loop the test runs itself, one step at a time.
struct DrivenClaims<'unit> {
    unit: &'unit ClaimantUnit,
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    instances: ProcessorBranches,
    moves: ProcessorPartitionMoves,
    save: ClaimedLifecycleSave,
    /// What the unit's claim tasks report.
    reports: mpsc::Receiver<ProcessorNodeCommand>,
}

impl<'unit> DrivenClaims<'unit> {
    /// Begins the moves of `unit` once its restore installed `instances`.
    fn begin(unit: &'unit ClaimantUnit, instances: ProcessorBranches) -> Self {
        let template = Arc::new(unit.fixture.template.clone());
        let (commands, reports) = mpsc::channel(8);
        let moves = ProcessorPartitionMoves::begin(
            &unit.runtime,
            &unit.domain,
            &template,
            unit.transition.clone(),
            &instances,
            commands,
            4,
        );
        Self {
            unit,
            context: ProcessorRuntimeContext::new(unit.runtime.clone(), unit.domain.clone()),
            template,
            instances,
            moves,
            save: ClaimedLifecycleSave::default(),
            reports,
        }
    }

    /// Hands the unit one row of `key`. Returns it when it runs now, and nothing when it waits.
    fn admit(&mut self, key: &BranchKey, latency: i64) -> Option<ProcessorBranchInput> {
        let counters = self
            .unit
            .runtime
            .unit_quiesce_counters(&self.unit.domain, self.template.owner.clone());
        let input = ProcessorBranchInput {
            relay: self.unit.fixture.input_relay.clone(),
            batch: self
                .unit
                .fixture
                .input_batch(&Some(key.clone()), latency, AckSet::empty()),
            work: NodeQuiesceWorkGuard::begin(counters),
        };
        self.moves.admit(
            &self.unit.runtime,
            &self.unit.domain,
            &self.template,
            &self.instances,
            input,
        )
    }

    fn progress(&mut self, progress: ClaimProgress) -> ClaimProgressOutcome {
        self.moves
            .progress(&self.context, &self.template, &mut self.instances, progress)
    }

    /// Parks a row of `key`, whose catalog names it, and installs the branch its claim brings.
    /// Nothing of the key runs with the install.
    async fn install(&mut self, key: &BranchKey, incarnation: u64) {
        let outcome = self.progress(installed_claim(key, incarnation));
        assert!(outcome.released.is_empty());
        let Some(install) = outcome.install else {
            panic!("a claim that brought its key's state asks for the key's branch");
        };
        let built = install.begin(&self.context, &self.template).outcome().await;
        let released = self.moves.finish_install(
            &self.context,
            &self.template,
            &mut self.instances,
            install,
            built,
        );
        assert!(
            released.is_empty(),
            "no input runs before a stored lifecycle names its key"
        );
        assert!(self.instances.contains_key(&Some(key.clone())));
    }

    /// Starts the save the installed claims wait for, as each pass of the unit's loop does.
    fn store_owed(&mut self) {
        self.moves.store_owed_lifecycle(
            &mut self.save,
            &self.context,
            &self.template,
            &self.instances,
        );
    }

    /// Takes the end of the running save.
    async fn saved(&mut self) {
        let saved = timeout(WAIT, self.save.until_ended())
            .await
            .expect("the save ends");
        assert!(
            matches!(saved, Some(LifecycleSaveEnd::Stored { .. })),
            "the save stores the lifecycle, found {saved:?}"
        );
        self.moves.lifecycle_saved(&self.unit.domain, saved);
    }

    /// The next report that a stored lifecycle names a key, or that a holder was asked to forget
    /// one. The catalog reads and claims of the test's node fail, and their reports are passed over.
    async fn next_settlement(&mut self) -> ClaimProgress {
        timeout(WAIT, async {
            loop {
                let Some(ProcessorNodeCommand::PartitionClaim(progress)) =
                    self.reports.recv().await
                else {
                    panic!("the unit's claim tasks report their progress");
                };
                if let ClaimProgress::Recorded { .. } | ClaimProgress::Forgotten { .. } = progress {
                    return progress;
                }
            }
        })
        .await
        .expect("the claim goes on")
    }

    /// Waits until a stored lifecycle names `expected`, and settles its claim. Returns the rows it
    /// parked, in the order they run.
    async fn settle(&mut self, expected: &BranchKey) -> Vec<i64> {
        let recorded = self.next_settlement().await;
        assert!(
            matches!(
                &recorded,
                ClaimProgress::Recorded { key, holder } if key == expected && *holder == HOLDER
            ),
            "the holder of a key is asked to forget it only once a stored lifecycle names the key"
        );
        let mut latencies = Vec::new();
        for input in self.progress(recorded).released {
            let latency = input
                .batch
                .batch
                .value(0, "latency")
                .expect("the input's row has its latency column");
            let Some(RuntimeValue::I64(latency)) = latency else {
                panic!("a latency is an I64, found {latency:?}");
            };
            latencies.push(latency);
        }
        latencies
    }

    /// Waits until the holder of `expected` was asked to forget it, which fails on a node without
    /// one.
    async fn asked_to_forget(&mut self, expected: &BranchKey) {
        let forgotten = self.next_settlement().await;
        assert!(
            matches!(
                &forgotten,
                ClaimProgress::Forgotten { key, holder, result: Err(_) }
                    if key == expected && *holder == HOLDER
            ),
            "the key's holder is asked to forget it"
        );
    }
}

/// A claim whose branch runs here still waits until a stored lifecycle names its key. Until then
/// every input of the key stays parked, one that arrives after the branch began included, and the
/// key's holder keeps its state.
#[nervix_primitives::test]
async fn an_installed_claim_settles_only_once_a_stored_lifecycle_names_its_key() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let beta = tenant("beta");
    assert!(claims.admit(&beta, 20).is_none());
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.install(&beta, 4).await;
    assert!(
        claims.admit(&beta, 30).is_none(),
        "an input that arrives after the branch began waits behind the parked one"
    );
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            held: 0,
            claiming: 1,
            waiting: 1,
            claimed: 0,
        })
    );
    assert_eq!(unit.stored(), None);

    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    assert_eq!(
        claims.settle(&beta).await,
        vec![20, 30],
        "the key's input runs in arrival order"
    );
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            held: 0,
            claiming: 0,
            waiting: 0,
            claimed: 1,
        })
    );
    claims.asked_to_forget(&beta).await;
    assert!(
        claims.admit(&beta, 40).is_some(),
        "the settled key's next input runs at once"
    );
    claims.store_owed();
    assert!(!claims.save.runs(), "no claim waits for another save");
}

/// The claims that installed before a save started share it. One that installs while it runs waits
/// for the next, which starts once the first has ended.
#[nervix_primitives::test]
async fn a_claim_that_installs_while_a_save_runs_waits_for_the_next_one() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    let upsilon = tenant("upsilon");
    for (key, latency) in [(&beta, 1), (&zeta, 2), (&upsilon, 3)] {
        assert!(claims.admit(key, latency).is_none());
    }
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[
        &beta, &zeta, &upsilon,
    ]))));
    claims.install(&beta, 4).await;
    claims.install(&zeta, 6).await;
    claims.store_owed();
    claims.install(&upsilon, 2).await;
    claims.store_owed();
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta, &zeta]));
    for _ in 0..2 {
        // The waits of the two claims report in any order.
        let recorded = claims.next_settlement().await;
        assert!(
            matches!(
                &recorded,
                ClaimProgress::Recorded { key, .. } if key == &beta || key == &zeta
            ),
            "only the claims the stored lifecycle names settle"
        );
    }

    claims.store_owed();
    assert!(claims.save.runs(), "the later claim asks for a save itself");
    claims.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&beta, &zeta, &upsilon]));
    assert_eq!(claims.settle(&upsilon).await, vec![3]);
}

/// A save that failed starts again after its backoff, and the claims it was for wait meanwhile.
#[nervix_primitives::test]
async fn a_failed_save_is_tried_again_while_its_claim_waits() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    let beta = tenant("beta");
    assert!(claims.admit(&beta, 20).is_none());
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    claims.install(&beta, 4).await;
    let before = claims.moves.next_retry();
    claims.moves.lifecycle_saved(
        &unit.domain,
        Some(LifecycleSaveEnd::Failed(Report::new(
            BranchLruSnapshotError::Persist { lsm: 1 },
        ))),
    );
    claims.store_owed();
    assert!(!claims.save.runs(), "the save waits for its next attempt");
    let retry_at = claims
        .moves
        .next_retry()
        .expect("the unit wakes for the next attempt");
    assert!(before.is_none_or(|earlier| retry_at <= earlier));

    timeout(WAIT, async {
        while !claims.save.runs() {
            let retry_at = claims
                .moves
                .next_retry()
                .expect("a retry is due while the claim waits");
            sleep_until(retry_at).await;
            claims
                .moves
                .retry_due(&unit.runtime, &unit.domain, &claims.template);
            claims.store_owed();
        }
    })
    .await
    .expect("the failed save starts again");
    claims.saved().await;
    assert_eq!(claims.settle(&beta).await, vec![20]);
}

/// A unit that ended after a stored lifecycle named a claimed key, and before the key's holder was
/// told to forget it, restores the key. It then reads its catalog without waiting for input and
/// tells every holder that still names one of its keys to forget it. A key it does not hold is
/// claimed as ever, when its first input asks for it.
#[nervix_primitives::test]
async fn a_restored_unit_tells_the_holders_that_still_name_its_keys_to_forget_them() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    let restored = unit
        .fixture
        .build_branch(
            &unit.runtime,
            &unit.domain,
            &Some(beta.clone()),
            ProcessorBranchLifetime::Restored,
            4,
        )
        .await;
    let mut instances = ProcessorBranches::new();
    instances.insert_restored(
        Some(beta.clone()),
        Timestamp::from_unix_nanos(1_000),
        4,
        ProcessorBranchSlot::Live(restored),
    );
    let mut claims = DrivenClaims::begin(&unit, instances);
    // No holder answers on this node, so the read the unit started itself reports its failure.
    let read = timeout(WAIT, claims.reports.recv())
        .await
        .expect("a unit that restored a claimed key reads its catalog at once");
    assert!(matches!(
        read,
        Some(ProcessorNodeCommand::PartitionClaim(
            ClaimProgress::CatalogRead(Err(_))
        ))
    ));

    let outcome = claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta, &zeta]))));
    assert!(outcome.released.is_empty());
    claims.asked_to_forget(&beta).await;
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts::default()),
        "a key without input is not claimed"
    );
    assert!(
        claims.admit(&beta, 20).is_some(),
        "the restored key's input runs at once"
    );
    assert!(claims.admit(&zeta, 30).is_none());
    assert_eq!(
        unit.counts(),
        Some(UnitPartitionCounts {
            held: 0,
            claiming: 1,
            waiting: 1,
            claimed: 0,
        })
    );
}

/// A unit that restored no key another unit may hold owes no forget, so it reads its catalog only
/// when an input asks for it.
#[nervix_primitives::test]
async fn a_unit_that_claimed_nothing_before_reads_no_catalog_at_its_start() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let mut claims = DrivenClaims::begin(&unit, ProcessorBranches::new());
    // A read the unit started would report its failure at once on this node.
    sleep(Duration::from_millis(50)).await;
    assert!(claims.reports.recv().now_or_never().is_none());

    assert!(claims.admit(&tenant("beta"), 20).is_none());
    let read = timeout(WAIT, claims.reports.recv())
        .await
        .expect("the first input of a key that may lie elsewhere starts the read");
    assert!(matches!(
        read,
        Some(ProcessorNodeCommand::PartitionClaim(
            ClaimProgress::CatalogRead(Err(_))
        ))
    ));
}

/// The unit's loop saves the lifecycle beside its other work. While the save waits for memory the
/// unit answers and the claimed key's input waits. Once the lifecycle is stored, the input runs.
#[nervix_primitives::test]
async fn a_unit_runs_a_claimed_keys_input_once_the_lifecycle_that_names_it_is_stored() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let mut first = unit.send(&input, &beta, 20).await;
    // A checkpoint first takes every queued input, so `beta`'s is parked once it answers.
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(
        &processor,
        ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))),
    )
    .await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;
    let second = unit.send(&input, &beta, 30).await;
    assert!(
        first.wait_for_progress().now_or_never().is_none(),
        "the key's input waits for the lifecycle that names it"
    );
    assert_eq!(unit.stored(), None);

    held.release();
    for completion in [first, second] {
        assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    }
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    unit.until_window_holds(&beta, &[20, 30]).await;
    processor.stop().await;
}

/// Any save of the unit's lifecycle settles the claims it names. The unit's periodic snapshot takes
/// no memory from the bulk class, so it settles a claim whose own save finds no room there.
#[nervix_primitives::test]
async fn a_units_own_snapshot_settles_a_claim_whose_save_finds_no_memory() {
    let unit = ClaimantUnit::new(Duration::from_millis(200));
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let completion = unit.send(&input, &beta, 20).await;
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(
        &processor,
        ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))),
    )
    .await;
    let held = HeldBulkMemory::hold(&unit.executor);
    report(&processor, installed_claim(&beta, 4)).await;
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    held.release();
    processor.stop().await;
}

/// A unit that stops while an installed claim waits for its lifecycle stores that lifecycle itself
/// and runs the key's input, which its node took in and holds the state for. Only the input of a
/// claim still in flight, whose state lies in its holder, is refused.
#[nervix_primitives::test]
async fn a_unit_that_stops_runs_the_input_of_a_claim_that_waits_for_its_lifecycle() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    let installed = unit.send(&input, &beta, 20).await;
    let in_flight = unit.send(&input, &zeta, 30).await;
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(
        &processor,
        ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta, &zeta]))),
    )
    .await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    processor.shutdown.send_replace(true);
    assert!(
        matches!(ack_outcome(in_flight).await, AckOutcome::NoAck(_)),
        "the state of a claim in flight lies in its holder, so its input goes back to its source"
    );
    held.release();
    assert_eq!(ack_outcome(installed).await, AckOutcome::Ack);
    timeout(WAIT, processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    unit.until_window_holds(&beta, &[20]).await;
}

/// A unit handed to another node while an installed claim waits for its lifecycle runs the key's
/// input before it hands the branch over, so its successor goes on with that input's effect.
#[nervix_primitives::test]
async fn a_unit_that_is_handed_over_runs_the_input_of_a_claim_that_waits_for_its_lifecycle() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let completion = unit.send(&input, &beta, 20).await;
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(
        &processor,
        ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))),
    )
    .await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    let (response, handoffs) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::Handoff { response })
        .await
        .expect("the processor takes its handoff");
    held.release();
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    let handoffs = timeout(WAIT, handoffs)
        .await
        .expect("the processor hands its branches over")
        .expect("the processor keeps its response");
    assert_eq!(handoffs.len(), 1, "the claimed key's branch is handed over");
    timeout(WAIT, processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
    assert_eq!(unit.stored(), named_branches(&[&beta]));

    // The successor of the unit goes on from what it was handed.
    let output = unit.fixture.start_output(&unit.runtime, &unit.domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let successor = unit.fixture.spawn(
        &unit.runtime,
        &unit.domain,
        &input,
        handoffs,
        true,
        Duration::from_secs(60),
    );
    let next = unit.send(&input, &beta, 30).await;
    assert_eq!(ack_outcome(next).await, AckOutcome::Ack);
    // The successor's window holds the row its predecessor ran as it ended.
    unit.until_window_holds(&beta, &[20, 30]).await;
    successor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// A dropped unit ends at once, whatever its claims wait for: the save that still waits for its
/// place is withdrawn, the parked input is released as done and nothing is stored.
#[nervix_primitives::test]
async fn a_dropped_unit_releases_the_input_of_a_claim_that_waits_for_its_lifecycle() {
    let unit = ClaimantUnit::new(SNAPSHOTS_LATER);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = unit.start(&input).await;
    let beta = tenant("beta");
    let completion = unit.send(&input, &beta, 20).await;
    processor
        .checkpoint()
        .await
        .expect("the processor checkpoints its branches");
    report(
        &processor,
        ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))),
    )
    .await;
    let held = unit.install_while_its_save_waits(&processor, &beta).await;

    let (response, released) = oneshot::channel::<DiscardedWorkCounts>();
    processor
        .commands
        .send(ProcessorNodeCommand::Discard { response })
        .await
        .expect("the processor takes its drop");
    timeout(WAIT, released)
        .await
        .expect("a drop waits for nothing its claims wait for")
        .expect("the processor keeps its response");
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    timeout(WAIT, processor.task)
        .await
        .expect("the processor task stops")
        .expect("the processor task joins");
    assert_eq!(unit.stored(), None, "a dropped unit stores nothing");
    held.release();
}
