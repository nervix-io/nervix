//! What a sync gets when it asks a processor unit to save what its branches keep.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a unit answers a sync once the store holds the list of its branches and
//!   what each of them holds now, that a sync waits while the unit still brings its branches back,
//!   that a window which closes because its time is over says so before its result leaves, and how
//!   a save ends that the store refuses, or whose branches or whose unit end first.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop with its branch tasks and their writers, and a state store whose writes a test can fail.
//! - **Must not know.** Which sync asks, how a replica copies a state, or why a unit ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_checkpoint_replication::SaveAnswer;
use nervix_models::{DataPlaneSettingOverrides, DataPlaneSettings};

use super::*;
use crate::runtime::window_state::layout::FramedHeader;

/// How often the unit saves its list, and each branch publishes and saves its state, on their own.
/// No test runs that long, so each save a test sees was asked for, belongs to the unit's end, or is
/// the first one of a branch: a window has it stored at once that it begins, without a row.
const ON_THEIR_OWN: Duration = Duration::from_secs(3_600);

/// Where a unit answers a sync that asked it to save what its branches keep.
type UnitAnswer = oneshot::Receiver<error_stack::Result<AskedUnitSave, BranchLruSnapshotError>>;

/// What the store holds of each branch's window: the latencies of the rows in it, in the order the
/// window took them, or nothing before the store took a copy.
#[derive(Debug, PartialEq, Eq)]
struct StoredWindows {
    alpha: Option<Vec<i64>>,
    beta: Option<Vec<i64>>,
}

impl StoredWindows {
    fn of(alpha: &[i64], beta: &[i64]) -> Self {
        Self {
            alpha: Some(alpha.to_vec()),
            beta: Some(beta.to_vec()),
        }
    }
}

/// A window processor on a server with a state store. Its unit runs a branch for each of two
/// tenants.
struct TwoWindows {
    fixture: OpenWindowFixture,
    runtime: Runtime,
    domain: DomainName,
    branches: TwoBranches,
    partition: crate::runtime::parametrizer_partition::TestBranchPartition,
    seeded: nervix_primitives::sync::atomic::AtomicBool,
    /// Fails a write of the server's store when a test asks for it.
    failures: StdArc<RecordedFailures>,
    input: ProcessorFeed,
    _directory: tempfile::TempDir,
}

/// The fixture's window, except that it closes by time, one second after its first row. The row
/// [`TwoBranches::store`] leaves in each window is far older than that, so a window is due as soon
/// as its branch is back. Its result takes a place on the executor's data path.
fn closing_by_time() -> OpenWindowFixture {
    let mut fixture = OpenWindowFixture::offloaded();
    let processor = fixture
        .template
        .processors
        .get_mut(&fixture.processor)
        .expect("the fixture's template runs its processor");
    let RelayProcessorOperationTemplate::WindowProcessor {
        width_messages,
        step_messages,
        width_duration,
        step_duration,
        ..
    } = &mut processor.operation
    else {
        panic!("the fixture's processor is a window");
    };
    *width_messages = None;
    *step_messages = None;
    *width_duration = Some(Duration::from_secs(1));
    *step_duration = Some(Duration::from_secs(1));
    fixture
}

impl TwoWindows {
    /// The processor on a server whose admitted work goes through `executor`.
    fn new(executor: Executor) -> Self {
        Self::of(OpenWindowFixture::new(), executor)
    }

    /// The processor of `fixture` on a server whose admitted work goes through `executor`.
    fn of(fixture: OpenWindowFixture, executor: Executor) -> Self {
        let directory = tempfile::tempdir().expect("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let failures = RecordedFailures::new();
        let environment = RuntimeEnvironment {
            db: Some(database),
            database_failures: failures.handle(LocalDatabase::Node),
            ..RuntimeEnvironment::transient(executor)
        };
        let mut settings = RuntimeSettings::resolve(Some(ON_THEIR_OWN), None)
            .expect("the runtime settings declare no validation");
        settings.data_plane = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
            state_publication_interval: Some(ON_THEIR_OWN),
            ..DataPlaneSettingOverrides::default()
        })
        .expect("an hour is a valid publication interval");
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        let domain = domain("restarted");
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::WindowProcessor,
            fixture.processor.clone(),
        );
        let branches = TwoBranches::new();
        let partition = runtime.install_test_branch_partition(
            &domain,
            &named("by_tenant"),
            fixture.template.owner.unit,
            named("node-1"),
            [],
        );
        let input = fixture.feed(&runtime, &domain);
        Self {
            fixture,
            runtime,
            domain,
            branches,
            partition,
            seeded: nervix_primitives::sync::atomic::AtomicBool::new(false),
            failures,
            input,
            _directory: directory,
        }
    }

    /// Leaves in the store what an earlier run of the unit left there: its list, numbered [`LIST`],
    /// and the window each branch has open.
    async fn leave_branches(&self) {
        self.seeded
            .store(true, nervix_primitives::sync::atomic::Ordering::Relaxed);
        self.partition.replace(
            1,
            [
                (
                    self.branches.alpha.clone().expect("alpha key is present"),
                    3,
                ),
                (self.branches.beta.clone().expect("beta key is present"), 4),
            ],
        );
        self.branches
            .store(&self.fixture, &self.runtime, &self.domain)
            .await;
    }

    /// Starts the unit, which first brings back the branches the store holds.
    fn start(&self) -> RunningProcessor {
        self.fixture
            .start(&self.runtime, &self.domain, &self.input, Vec::new())
    }

    /// Hands the unit one row for each branch, and waits until each window confirmed its row, which
    /// it does as it takes the row in.
    async fn take(&self, alpha: i64, beta: i64) {
        if !self
            .seeded
            .swap(true, nervix_primitives::sync::atomic::Ordering::Relaxed)
        {
            self.partition.replace(
                1,
                [
                    (
                        self.branches.alpha.clone().expect("alpha key is present"),
                        1,
                    ),
                    (self.branches.beta.clone().expect("beta key is present"), 1),
                ],
            );
        }
        let mut confirmations = Vec::with_capacity(2);
        for (branch, latency) in [(&self.branches.alpha, alpha), (&self.branches.beta, beta)] {
            let (acks, confirmed) = AckSet::root();
            self.input
                .publish(self.fixture.input_batch(branch, latency, acks))
                .await;
            confirmations.push(confirmed);
        }
        for confirmed in confirmations {
            assert_eq!(
                ack_outcome(confirmed).await,
                AckOutcome::Ack,
                "the window takes its row"
            );
        }
    }

    /// The latencies of the rows in the window that `copy` holds.
    async fn window_rows(&self, copy: &PersistedRuntimeStateEntry) -> Vec<i64> {
        let executor = self.runtime.executor();
        let lifetime = FramedHeader::read(&copy.payload, executor)
            .expect("the window's copy opens")
            .lifetime()
            .expect("the window's copy names the lifetime of its branch");
        let input = self.fixture.input_schema.arrow_schema();
        let arguments = WindowArgumentColumns::snapshot_schema(&self.fixture.plan);
        let window = decode_window_processor_snapshot(
            &copy.payload,
            executor,
            WindowSnapshotSchemas {
                input: &input,
                arguments: &arguments,
            },
            lifetime,
        )
        .await
        .expect("the window's copy decodes")
        .expect("the window belongs to the lifetime it names");
        let mut latencies = Vec::with_capacity(window.entries.len());
        for entry in &window.entries {
            let latency = row_value(&entry.record, "latency");
            let Some(RuntimeValue::I64(latency)) = latency else {
                panic!("a window's latency is an I64, found {latency:?}");
            };
            latencies.push(latency);
        }
        latencies
    }

    /// The latencies of the rows in the window `branch` published last.
    async fn published_window(&self, branch: &Option<BranchKey>) -> Vec<i64> {
        let placement = self
            .fixture
            .window_placement(&self.runtime, &self.domain, branch);
        let published = self
            .runtime
            .replicated_window_processor_state(placement)
            .expect("the window is placed")
            .latest_snapshot(self.runtime.executor())
            .await
            .expect("the published window encodes");
        self.window_rows(&published).await
    }

    /// Waits until each branch has published these rows. A branch does so once on its own, as it
    /// takes its first row, and again only after [`ON_THEIR_OWN`].
    async fn until_published(&self, alpha: &[i64], beta: &[i64]) {
        timeout(WAIT, async {
            while self.published_window(&self.branches.alpha).await != alpha
                || self.published_window(&self.branches.beta).await != beta
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("each branch publishes its first row");
    }

    /// Whether the window of `branch` says that it changed since it was last published.
    fn says_it_changed(&self, branch: &Option<BranchKey>) -> bool {
        let placement = self
            .fixture
            .window_placement(&self.runtime, &self.domain, branch);
        self.runtime
            .replicated_window_processor_state(placement)
            .expect("the window is placed")
            .generations
            .is_live_dirty()
    }

    /// The latencies of the rows in the window the store holds for `branch`.
    async fn stored_window(&self, branch: &Option<BranchKey>) -> Option<Vec<i64>> {
        let placement = self
            .fixture
            .window_placement(&self.runtime, &self.domain, branch);
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the store reads the window")?;
        Some(self.window_rows(&stored).await)
    }

    /// What the store holds of both windows.
    async fn stored_windows(&self) -> StoredWindows {
        StoredWindows {
            alpha: self.stored_window(&self.branches.alpha).await,
            beta: self.stored_window(&self.branches.beta).await,
        }
    }

    /// Where the unit's list is kept.
    fn list_placement(&self) -> RuntimeStatePlacement {
        branch_lru_placement(&self.runtime, &self.domain, &self.fixture.template)
            .expect("the unit's list is placed")
    }

    /// The list the store holds, or nothing before it took one.
    fn stored_list(&self) -> Option<PersistedRuntimeStateEntry> {
        self.runtime
            .stored_runtime_state_snapshot(&self.list_placement())
            .expect("the store reads the list")
    }

    /// The list the server sends its replicas, or nothing before it published one.
    fn published_list(&self) -> Option<PersistedRuntimeStateEntry> {
        let list = self
            .runtime
            .branch_lifecycle(&self.list_placement())?
            .latest()?;
        Some(list.snapshot().clone())
    }

    /// The branches the list the store holds names, or nothing before it took one.
    fn stored_names(&self) -> Option<BTreeSet<String>> {
        stored_branches(&self.fixture, &self.runtime, &self.domain)
    }

    /// Has the server's store report its next write as failed.
    fn fail_next_write(&self) {
        self.failures.fail_next(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Write,
        );
    }
}

/// Asks the unit `processor` runs, as a sync does, to save what its branches keep.
async fn ask(processor: &RunningProcessor) -> UnitAnswer {
    let (response, answer) = oneshot::channel();
    processor
        .commands
        .send(ProcessorNodeCommand::SaveBranches { response })
        .await
        .expect("the unit takes the request");
    answer
}

/// Returns once the unit `processor` runs has taken every request sent to it before, while it
/// still brings its branches back: it takes its commands in order, and refuses to checkpoint
/// branches it has yet to bring back.
async fn until_asked_during_its_restore(processor: &RunningProcessor) {
    let refused = processor
        .checkpoint()
        .await
        .expect_err("a unit whose restore waits for memory has no list to checkpoint");
    assert!(
        matches!(
            refused.current_context(),
            OwnershipHandoffError::BranchesUnrestored { .. }
        ),
        "only the pending restore refuses the checkpoint, found {refused:?}"
    );
}

/// What the unit answers a sync that asked it.
async fn unit_answer(
    answer: UnitAnswer,
) -> error_stack::Result<AskedUnitSave, BranchLruSnapshotError> {
    timeout(WAIT, answer)
        .await
        .expect("the unit answers a sync in time")
        .expect("the unit answers a sync while it runs")
}

/// Asks the unit `processor` runs for a save, and returns the save it asked of its branches once it
/// has saved its list.
async fn asked_of_branches(processor: &RunningProcessor) -> AskedUnitSave {
    unit_answer(ask(processor).await)
        .await
        .expect("the unit saves its list")
}

/// What a sync that waits for `asked` is told.
async fn answer_to(asked: &AskedUnitSave) -> SaveAnswer {
    timeout(WAIT, asked.answer())
        .await
        .expect("the branches answer a sync, or end its save")
}

/// A sync asks a unit for what its branches hold now. The unit has its list stored and published,
/// and each branch stores its state with the rows it took since it last published. A unit that left
/// its list to its next snapshot or asked only some of its branches, and branches that stored what
/// they had published before, would have the sync report rows as saved that a crash still loses.
#[nervix_primitives::test]
async fn a_unit_answers_a_sync_once_its_list_and_each_branch_are_stored() {
    let unit = TwoWindows::new(Executor::default());
    let processor = unit.start();
    unit.take(10, 100).await;
    unit.until_published(&[10], &[100]).await;
    unit.take(20, 200).await;
    assert_eq!(unit.stored_list(), None, "no save of the list was due yet");
    assert_eq!(
        unit.stored_windows().await,
        StoredWindows::of(&[], &[]),
        "no save of the rows was due yet"
    );

    let asked = asked_of_branches(&processor).await;
    assert_eq!(asked.writers(), 2, "a sync asks the writer of each branch");
    let stored = unit
        .stored_list()
        .expect("the store holds the list before the branches are asked");
    assert_eq!(
        unit.published_list(),
        Some(stored.clone()),
        "the replicas are offered the list that was stored"
    );
    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    assert_eq!(
        unit.stored_windows().await,
        StoredWindows::of(&[10, 20], &[100, 200]),
        "the store holds every row the windows confirmed"
    );

    // Nothing reached the unit since the sync asked, so what it names now is what it had to store.
    let held = processor
        .checkpoint()
        .await
        .expect("the unit checkpoints its list");
    processor.stop().await;
    assert_eq!(unit.stored_names(), Some(unit.branches.named()));
    assert_eq!(
        (stored.lsm, branch_lifetimes(&stored)),
        (held.lsm, branch_lifetimes(&held)),
        "the stored list has every change of the unit's branches"
    );
}

/// A unit that never had a branch has nothing to save. It answers a sync at once and stores no list:
/// one without a branch would tell a replica to give up the copies it holds. A unit that waited for
/// its first branch would hold up the sync for as long as no record arrives.
#[nervix_primitives::test]
async fn a_unit_without_a_branch_answers_a_sync_at_once() {
    let unit = TwoWindows::new(Executor::default());
    let processor = unit.start();

    let asked = asked_of_branches(&processor).await;

    assert_eq!(asked.writers(), 0, "there is no branch to ask");
    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    processor.stop().await;
    assert_eq!(unit.stored_list(), None, "the unit stored no list");
    assert_eq!(unit.published_list(), None, "the unit published no list");
}

/// While a unit still brings its branches back, it runs none of them, and the store holds the list
/// that names them. A sync that asks meanwhile waits, and the unit answers it once every branch is
/// back. A unit that answered at once would save a list without its branches over the stored one, or
/// have the sync report branches as saved that it never asked.
#[nervix_primitives::test]
async fn a_sync_waits_until_the_unit_has_brought_its_branches_back() {
    let executor = single_worker_executor();
    let unit = TwoWindows::new(executor.clone());
    unit.leave_branches().await;
    let left = unit.stored_list();
    let filled = HeldQuiesceMemory::hold(&executor);
    let processor = unit.start();

    let mut answer = ask(&processor).await;
    until_asked_during_its_restore(&processor).await;
    assert!(answer.try_recv().is_err(), "the sync still waits");
    assert_eq!(unit.stored_list(), left, "the stored list stands");

    filled.release();
    let asked = unit_answer(answer)
        .await
        .expect("the unit saves the list it brought back");
    assert_eq!(asked.writers(), 2, "a sync asks the writer of each branch");
    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    assert_eq!(
        unit.stored_windows().await,
        StoredWindows::of(&[10], &[100])
    );
    assert_eq!(unit.stored_names(), Some(unit.branches.named()));
    assert_eq!(
        unit.published_list(),
        unit.stored_list(),
        "the replicas are offered the list that is stored"
    );
    processor.stop().await;
}

/// A window whose time is over builds its result, sends it, and lets go of the rows it covers. It
/// says that it changed before the result leaves, so a sync that asks once somebody has seen the
/// result waits until the window has closed, and the store holds what is left of it. A window that
/// said so only after it had closed would let the sync end with the rows still stored, and a server
/// that restarts from them would send the same result again.
#[nervix_primitives::test]
async fn a_window_that_closes_by_time_says_so_before_its_result_leaves() {
    let executor = single_worker_executor();
    let mut unit = TwoWindows::of(closing_by_time(), executor.clone());
    let _output = unit.fixture.build_output(&unit.runtime, &unit.domain);
    unit.leave_branches().await;
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    let processor = unit.start();
    // One job of the fill waits already, and each window waits with its result.
    timeout(WAIT, async {
        while executor.snapshot().data_path.waiting < 3 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("each window comes to build its result");

    let asked = asked_of_branches(&processor).await;
    for branch in [&unit.branches.alpha, &unit.branches.beta] {
        assert!(
            unit.says_it_changed(branch),
            "the window says that it changed while its result still waits"
        );
    }
    filled.release().await;
    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    assert_eq!(
        unit.stored_windows().await,
        StoredWindows::of(&[], &[]),
        "the store holds each window without the rows whose result has left"
    );
    processor.stop().await;
}

/// A unit that ends before it has brought its branches back cannot answer for them. The sync hears
/// that the unit is gone and asks whoever runs it next, and the store keeps the list that names the
/// branches. A unit that answered as it ended would have the sync report branches as saved that
/// nobody had restored.
#[nervix_primitives::test]
async fn a_unit_that_ends_before_its_branches_are_back_leaves_a_sync_without_an_answer() {
    let executor = single_worker_executor();
    let unit = TwoWindows::new(executor.clone());
    unit.leave_branches().await;
    let left = unit.stored_list();
    let filled = HeldQuiesceMemory::hold(&executor);
    let processor = unit.start();

    let answer = ask(&processor).await;
    until_asked_during_its_restore(&processor).await;
    processor.stop().await;

    let answered = timeout(WAIT, answer)
        .await
        .expect("a sync hears of the unit's end in time");
    assert!(
        answered.is_err(),
        "the unit ended without an answer, found {answered:?}"
    );
    assert_eq!(unit.stored_list(), left, "the stored list stands");
    filled.release();
}

/// The branches of a unit that ends save their state once more, and a sync that waits for them is
/// answered by these last saves. Without that answer the sync would wait for branches that are gone,
/// or ask the next owner for rows that this server has saved.
#[nervix_primitives::test]
async fn branches_that_end_with_their_unit_answer_a_sync_with_their_last_saves() {
    let unit = TwoWindows::new(Executor::default());
    let processor = unit.start();
    unit.take(10, 100).await;
    unit.until_published(&[10], &[100]).await;
    unit.take(20, 200).await;
    // A branch hears of a save once the sync waits for the answer, which this one does only after
    // the unit has ended.
    let asked = asked_of_branches(&processor).await;

    processor.stop().await;

    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    assert_eq!(
        unit.stored_windows().await,
        StoredWindows::of(&[10, 20], &[100, 200]),
        "the store holds every row the windows confirmed"
    );
}

/// A unit whose list the store refuses tells the sync so. It asks no branch, whose state a replica
/// takes only under a list that names it, and offers the replicas nothing it did not store. The next
/// sync has it store the list again. A unit that went on to its branches would have the sync report
/// a unit as saved whose branches a restart cannot name.
#[nervix_primitives::test]
async fn a_unit_that_could_not_store_its_list_stores_it_for_the_next_sync() {
    let unit = TwoWindows::new(Executor::default());
    let processor = unit.start();
    unit.take(10, 100).await;
    unit.until_published(&[10], &[100]).await;
    // Once this sync is answered no branch writes any more, so the next write is the list's.
    assert_eq!(
        answer_to(&asked_of_branches(&processor).await).await,
        SaveAnswer::Saved
    );
    let published = unit.published_list();
    unit.take(20, 200).await;

    unit.fail_next_write();
    let refused = unit_answer(ask(&processor).await)
        .await
        .expect_err("the store refuses the list");
    assert!(
        matches!(
            refused.current_context(),
            BranchLruSnapshotError::Persist { .. }
        ),
        "the sync is told that the list was not stored, found {refused:?}"
    );
    assert_eq!(unit.failures.failures().len(), 1, "one write failed");
    assert_eq!(
        unit.published_list(),
        published,
        "the replicas are not offered a list the store refused"
    );

    let asked = asked_of_branches(&processor).await;
    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    let stored = unit.stored_list();
    assert_ne!(stored, published, "the rows changed the list");
    assert_eq!(
        unit.published_list(),
        stored,
        "the replicas are offered the list that was stored"
    );
    assert_eq!(
        unit.stored_windows().await,
        StoredWindows::of(&[10, 20], &[100, 200]),
        "the store holds every row the windows confirmed"
    );
    processor.stop().await;
}

/// A sync is told when the store refuses the state of one branch, also when it takes the other's.
/// The branches go on, and the next sync has both saved, although no row reached them since. A
/// branch that answered for the refused save, or took it for a done one, would have a sync report
/// rows as saved that the store does not hold.
#[nervix_primitives::test]
async fn a_branch_that_could_not_store_its_state_stores_it_for_the_next_sync() {
    let unit = TwoWindows::new(Executor::default());
    let processor = unit.start();
    unit.take(10, 100).await;
    unit.until_published(&[10], &[100]).await;
    assert_eq!(
        answer_to(&asked_of_branches(&processor).await).await,
        SaveAnswer::Saved
    );
    unit.take(20, 200).await;

    let asked = asked_of_branches(&processor).await;
    // The list is stored by now, and a branch writes only once the sync waits for the answer, so
    // the next write is a branch's.
    unit.fail_next_write();
    assert_eq!(answer_to(&asked).await, SaveAnswer::Failed);
    assert_eq!(unit.failures.failures().len(), 1, "one write failed");

    let asked = asked_of_branches(&processor).await;
    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    assert_eq!(
        unit.stored_windows().await,
        StoredWindows::of(&[10, 20], &[100, 200]),
        "the store holds every row the windows confirmed"
    );
    processor.stop().await;
}
