//! When the writes a runtime state store applied are on stable storage.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Synchronizing the store's database in ordinary blocking calls, sharing one
//!   synchronization among every writer waiting at the same time, and refusing every durability
//!   promise once a synchronization failed.
//! - **Depends on.** The store's database and executor.
//! - **Must not know.** What the writes it makes durable hold, who waits for them, or replicas.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::{Report, ResultExt as _};
use fjall::PersistMode;
use meticulous::OptionExt as _;
use nervix_models::LocalDatabaseOperation;
use nervix_primitives::sync::{
    Arc, Notify,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use super::{RuntimePersistenceError, RuntimeStateStore};
use crate::local_database::{LocalDatabaseResultExt as _, StoreFailures};

/// Makes the writes a store already applied durable, sharing one synchronization among every
/// writer that asks while it runs or before it starts.
///
/// A writer applies its write and then takes a ticket. A synchronization covers every ticket issued
/// before it starts, because each of those writes was applied before its ticket was taken. At most
/// one synchronization runs at a time; the writers that asked meanwhile wait for it, and one of
/// them starts the next synchronization when the finished one did not cover them. Every branch whose
/// copy a replica installs at the same time therefore shares a synchronization of the node's storage
/// instead of queuing one blocking call each.
///
/// A synchronization is a [`DurabilityRound`] that the job flushing the storage owns and that
/// records its own outcome. The writer that started it may stop waiting, but the flush runs on, so
/// the round, not that writer, holds the barrier until the flush has ended and its outcome is
/// recorded.
#[derive(Debug)]
pub(super) struct DurabilityBarrier {
    /// The last ticket issued.
    issued: AtomicU64,
    /// Every ticket at or below this is covered by a synchronization that succeeded.
    synchronized: AtomicU64,
    /// Set when a synchronization fails. The operating system may drop the writes it failed to
    /// flush, so a later synchronization cannot prove they reached storage, and the database
    /// refuses every later one anyway: from then on no write is reported durable.
    failed: AtomicBool,
    /// Whether one writer is running a synchronization.
    running: AtomicBool,
    /// How many synchronizations have run.
    rounds: AtomicU64,
    /// Signals the end of every synchronization.
    finished: Notify,
}

impl DurabilityBarrier {
    pub(super) fn new() -> Self {
        Self {
            issued: AtomicU64::new(0),
            synchronized: AtomicU64::new(0),
            failed: AtomicBool::new(false),
            running: AtomicBool::new(false),
            rounds: AtomicU64::new(0),
            finished: Notify::new(),
        }
    }

    /// How many synchronizations have run.
    #[cfg(test)]
    pub(super) fn rounds(&self) -> u64 {
        self.rounds.load(Ordering::SeqCst)
    }

    /// The ticket of a write the caller has just applied.
    fn issue(&self) -> u64 {
        self.issued
            .fetch_add(1, Ordering::SeqCst)
            .checked_add(1)
            .assured("a store cannot issue 2^64 synchronization tickets in the lifetime of a node")
    }

    /// Claim the one synchronization `barrier` runs at a time, or `None` while another one runs.
    fn claim(barrier: &Arc<Self>) -> Option<DurabilityRound> {
        if barrier
            .running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return None;
        }
        Some(DurabilityRound {
            barrier: Arc::clone(barrier),
            covered: None,
        })
    }
}

/// The one synchronization a barrier runs at a time, owned by the job that flushes the storage.
///
/// The job starts it just before the flush, then records whether the flush succeeded. Dropping it
/// frees the barrier and wakes the waiting writers. A round dropped before it started, because its
/// job was refused or never ran, records nothing. One dropped after it started without an outcome,
/// as a panic in the flush drops it, refuses every later durability promise, because the flush may
/// have failed.
struct DurabilityRound {
    barrier: Arc<DurabilityBarrier>,
    /// The last ticket this round covers, read when it started.
    covered: Option<u64>,
}

impl DurabilityRound {
    /// Starts the flush, and returns the last ticket it covers: the last one issued, which is read
    /// just before the flush so that it covers every write whose ticket was issued by then.
    fn start(&mut self) -> u64 {
        let covered = self.barrier.issued.load(Ordering::SeqCst);
        self.barrier.rounds.fetch_add(1, Ordering::SeqCst);
        self.covered = Some(covered);
        covered
    }

    /// Records that the flush succeeded: every ticket it covers is durable.
    fn succeeded(mut self) {
        if let Some(covered) = self.covered.take() {
            self.barrier
                .synchronized
                .fetch_max(covered, Ordering::SeqCst);
        }
    }

    /// Records that the flush failed, which refuses this and every later durability promise.
    fn failed(mut self) {
        self.covered = None;
        self.barrier.failed.store(true, Ordering::SeqCst);
    }

    /// Records the outcome of the flush this round ran. A flush the database failed is reported
    /// through `failures`, which stops the node, before the round refuses its writers: the job
    /// that owns the round reports it, also when no writer waits for the round any more, and no
    /// writer is ever told that the failed flush covered its write.
    fn finish(
        self,
        flushed: fjall::Result<()>,
        failures: &StoreFailures,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        match flushed.stop_on_failure(failures, LocalDatabaseOperation::Sync) {
            Ok(()) => {
                self.succeeded();
                Ok(())
            }
            Err(error) => {
                self.failed();
                Err(Report::new(RuntimePersistenceError::Synchronize)
                    .attach_printable(error.to_string()))
            }
        }
    }
}

impl Drop for DurabilityRound {
    fn drop(&mut self) {
        if self.covered.is_some() {
            self.barrier.failed.store(true, Ordering::SeqCst);
        }
        self.barrier.running.store(false, Ordering::SeqCst);
        self.barrier.finished.notify_waiters();
    }
}

impl DurabilityBarrier {
    /// Return once every write the caller applied before the call is covered by a synchronization
    /// that succeeded.
    ///
    /// `run` runs one synchronization of the storage, the round it receives, and that round
    /// records its own outcome. The barrier runs at most one round at a time and lets every caller
    /// waiting meanwhile share the next one. A round that failed refuses this and every later
    /// durability promise.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external storage driver owns the admitted durability action"
        )
    )]
    async fn synchronize<Run, Ran>(
        barrier: &Arc<Self>,
        run: Run,
    ) -> error_stack::Result<(), RuntimePersistenceError>
    where
        Run: Fn(DurabilityRound) -> Ran,
        Ran: Future<Output = error_stack::Result<(), RuntimePersistenceError>>,
    {
        let ticket = barrier.issue();
        loop {
            nervix_primitives::task::consume_budget().await;
            let finished = barrier.finished.notified();
            tokio::pin!(finished);
            finished.as_mut().enable();
            if barrier.synchronized.load(Ordering::SeqCst) >= ticket {
                return Ok(());
            }
            if barrier.failed.load(Ordering::SeqCst) {
                return Err(Report::new(RuntimePersistenceError::Synchronize));
            }
            let Some(round) = Self::claim(barrier) else {
                finished.await;
                continue;
            };
            run(round).await?;
        }
    }
}

impl RuntimeStateStore {
    /// Return once every write this store applied before the call is on stable storage.
    ///
    /// Callers waiting at the same time share synchronizations, and a synchronization runs as an
    /// ordinary blocking call, never on the async worker that awaits it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external storage driver owns the admitted durability action"
        )
    )]
    pub(in crate::runtime) async fn synchronize(
        &self,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        DurabilityBarrier::synchronize(&self.durability, |round| self.synchronize_storage(round))
            .await
    }

    /// How many synchronizations this store has run, for owner tests that count what an operation
    /// waits for.
    #[cfg(test)]
    pub(in crate::runtime) fn synchronizations(&self) -> u64 {
        self.durability.rounds()
    }

    /// Puts every write this store applied on stable storage within the calling blocking job,
    /// without sharing the synchronization: for a write its caller may not answer before it is
    /// durable. A failure is the runtime state's failed sync, which stops the node.
    pub(super) fn sync_now(&self) -> error_stack::Result<(), RuntimePersistenceError> {
        self.db
            .persist(PersistMode::SyncAll)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Sync)
            .change_context(RuntimePersistenceError::WriteValue)
    }

    /// Synchronize the database in an ordinary blocking call as `round`, which the storage job owns
    /// and records its outcome in, also when the caller stops waiting for it.
    async fn synchronize_storage(
        &self,
        round: DurabilityRound,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let db = self.db.clone();
        let failures = self.failures.clone();
        let reservation = self
            .executor
            .reserve_admission(nervix_execution::DataKind::Quiesce)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        self.executor
            .run_blocking(reservation, move |_charge, _cancellation| {
                let mut round = round;
                // Every ticket issued so far belongs to a write that was applied before it was
                // issued, so starting the round just before the flush is what lets it cover
                // them.
                round.start();
                round.finish(db.persist(PersistMode::SyncAll), &failures)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "durability_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    #[cfg(not(feature = "shuttle"))]
    use {
        super::super::tests::open_store_on,
        nervix_execution::{ADMISSION_TOKEN_BYTES, ExecutionError, Executor},
        nervix_primitives::{sync::oneshot, task::JoinHandle},
    };

    use super::{super::tests::open_store, *};

    /// How many writers ask for durability together.
    const WRITERS: u64 = 16;

    /// The test runtime's only blocking thread. A synchronization submitted while it is held has
    /// not started.
    #[cfg(not(feature = "shuttle"))]
    struct HeldBlockingThread {
        release: oneshot::Sender<()>,
        holding: JoinHandle<Result<(), Report<ExecutionError>>>,
    }

    #[cfg(not(feature = "shuttle"))]
    impl HeldBlockingThread {
        async fn hold(executor: &Executor) -> Self {
            let (started, has_started) = oneshot::channel();
            let (release, released) = oneshot::channel::<()>();
            let holder = executor.clone();
            let charge = executor
                .try_reserve(nervix_execution::DataKind::Quiesce, ADMISSION_TOKEN_BYTES)
                .expect("the holding job's charge fits the bulk budget");
            let holding = nervix_primitives::task::spawn(async move {
                holder
                    .run_blocking(charge, move |_, _| {
                        started.send(()).expect("the test awaits the held worker");
                        released
                            .blocking_recv()
                            .expect("the test releases the held worker");
                    })
                    .await
            });
            has_started
                .await
                .expect("the holding job takes the only blocking thread");
            Self { release, holding }
        }

        async fn release(self) {
            self.release
                .send(())
                .expect("the holding job waits for its release");
            self.holding
                .await
                .expect("the holding job's task is joined")
                .expect("the holding job ends");
        }
    }

    /// A synchronization covers every writer that asked for durability before it started.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn writers_that_ask_before_a_synchronization_starts_share_it() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("the fixture runtime opens");
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
            let executor = Executor::default();
            let store = open_store_on(&dir, executor.clone());
            let held = HeldBlockingThread::hold(&executor).await;
            let writers = futures_util::future::join_all((0..WRITERS).map(|_| store.synchronize()));
            tokio::pin!(writers);

            // Each writer takes its ticket when it is first polled. The first one claims the
            // synchronization, which waits for the held worker, and the others wait for it.
            assert!(futures_util::poll!(&mut writers).is_pending());
            assert_eq!(store.durability.issued.load(Ordering::SeqCst), WRITERS);
            assert_eq!(
                store.durability.rounds(),
                0,
                "a synchronization started while the only blocking thread was held"
            );
            held.release().await;

            for outcome in writers.await {
                outcome.expect("every writer should be synchronized");
            }
            assert_eq!(
                store.durability.rounds(),
                1,
                "writers that all asked before the synchronization started needed more than it"
            );
            assert_eq!(
                store.durability.synchronized.load(Ordering::SeqCst),
                WRITERS
            );
        });
    }

    /// Writers that ask while a synchronization runs are not covered by it, since it covers only
    /// the tickets issued before it started. They share the next one, which the first of them to
    /// wake starts once the running one has recorded its outcome.
    #[nervix_primitives::test]
    async fn writers_that_ask_while_a_synchronization_runs_share_the_next_one() {
        let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
        let store = open_store(&dir);
        let mut running = DurabilityBarrier::claim(&store.durability)
            .expect("nothing else runs a synchronization");
        running.start();
        let writers = futures_util::future::join_all((0..WRITERS).map(|_| store.synchronize()));
        tokio::pin!(writers);

        // Each writer takes its ticket when it is first polled, after the running synchronization
        // started, and waits for that synchronization to end.
        assert!(futures_util::poll!(&mut writers).is_pending());
        assert_eq!(store.durability.issued.load(Ordering::SeqCst), WRITERS);
        running.succeeded();

        for outcome in writers.await {
            outcome.expect("every writer should be synchronized");
        }
        assert_eq!(
            store.durability.rounds(),
            2,
            "writers that all asked while a synchronization ran needed more than the next one"
        );
        assert_eq!(
            store.durability.synchronized.load(Ordering::SeqCst),
            WRITERS
        );
    }

    /// Once armed, holds the storage job that flushes the database inside its owner's check, then
    /// fails the flush, so a test can stop waiting for the synchronization while its job still
    /// runs. Opening a store flushes too, so the test arms it only after the store has opened.
    #[cfg(not(feature = "shuttle"))]
    struct HeldFlushFailure {
        entered: nervix_primitives::sync::blocking::Mutex<Option<oneshot::Sender<()>>>,
        release: nervix_primitives::sync::blocking::Mutex<
            Option<nervix_primitives::sync::blocking::mpsc::Receiver<()>>,
        >,
        failures:
            nervix_primitives::sync::blocking::Mutex<Vec<nervix_models::LocalDatabaseFailure>>,
    }

    #[cfg(not(feature = "shuttle"))]
    impl nervix_models::LocalDatabaseFailureOwner for HeldFlushFailure {
        fn record(&self, failure: nervix_models::LocalDatabaseFailure) {
            self.failures.lock().push(failure);
        }

        fn hold(&self) {}

        fn injects(
            &self,
            _: nervix_models::LocalDatabase,
            _: nervix_models::LocalDatabaseStore,
            operation: LocalDatabaseOperation,
        ) -> bool {
            if operation != LocalDatabaseOperation::Sync {
                return false;
            }
            let Some(entered) = self.entered.lock().take() else {
                return false;
            };
            entered
                .send(())
                .expect("the test waits for the flush to finish");
            self.release
                .lock()
                .take()
                .expect("the test holds the flush once")
                .recv()
                .expect("the test releases the flush");
            true
        }
    }

    /// The storage job reports a failed flush itself, so the node stops for it even when the
    /// writer that asked for the synchronization stopped waiting before the flush completed.
    #[nervix_primitives::test]
    #[cfg(not(feature = "shuttle"))]
    async fn a_flush_that_fails_after_its_writer_stopped_waiting_is_still_reported() {
        let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
        let (entered, flushing) = oneshot::channel();
        let (release, released) = nervix_primitives::sync::blocking::mpsc::channel();
        let owner = nervix_primitives::sync::StdArc::new(HeldFlushFailure {
            entered: nervix_primitives::sync::blocking::Mutex::new(None),
            release: nervix_primitives::sync::blocking::Mutex::new(Some(released)),
            failures: nervix_primitives::sync::blocking::Mutex::new(Vec::new()),
        });
        let store = Arc::new(
            super::super::tests::open_reporting_store(
                &dir,
                Executor::default(),
                nervix_models::LocalDatabaseFailures::owned(
                    nervix_models::LocalDatabase::Node,
                    owner.clone(),
                ),
            )
            .expect("state store should open"),
        );
        *owner.entered.lock() = Some(entered);
        let writer = nervix_primitives::task::spawn({
            let store = store.clone();
            async move { store.synchronize().await }
        });
        flushing.await.expect("the flush reaches its owner's check");
        writer.abort();
        assert_eq!(
            writer.await.err(),
            Some(nervix_primitives::task::Cancelled),
            "the writer stopped waiting before its flush completed"
        );
        release
            .send(())
            .expect("the held flush waits for its release");

        // The next writer waits for the abandoned round, and is refused by its failure.
        let refused = store
            .synchronize()
            .await
            .expect_err("the failed flush refuses every later durability promise");
        assert!(matches!(
            refused.current_context(),
            RuntimePersistenceError::Synchronize
        ));
        let failures = owner.failures.lock().clone();
        let [failure] = failures[..] else {
            panic!("the abandoned flush reports one failure: {failures:?}");
        };
        assert_eq!(
            failure.store,
            nervix_models::LocalDatabaseStore::RuntimeState
        );
        assert_eq!(failure.operation, LocalDatabaseOperation::Sync);
    }

    /// A synchronization that fails leaves every write it covered, and every later one, without a
    /// durability promise: the database refuses later synchronizations, and none of them could
    /// prove that writes the failed one did not flush reached storage.
    #[nervix_primitives::test]
    async fn a_failed_synchronization_refuses_every_later_durability_promise() {
        let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
        let store = open_store(&dir);
        store
            .synchronize()
            .await
            .expect("the first synchronization should succeed");
        store.durability.failed.store(true, Ordering::SeqCst);

        let refused = store
            .synchronize()
            .await
            .expect_err("a write after a failed synchronization is never reported durable");
        assert!(matches!(
            refused.current_context(),
            RuntimePersistenceError::Synchronize
        ));
    }

    /// Cancelling the writer that runs a synchronization frees the barrier for the others: the next
    /// writer runs its own synchronization instead of waiting for one nobody will finish.
    #[nervix_primitives::test]
    async fn a_cancelled_synchronization_frees_the_barrier() {
        let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
        let store = open_store(&dir);
        let abandoned = DurabilityBarrier::claim(&store.durability)
            .expect("nothing else runs a synchronization");
        drop(abandoned);

        nervix_primitives::time::timeout(std::time::Duration::from_secs(5), store.synchronize())
            .await
            .expect("a freed barrier must not keep writers waiting")
            .expect("the synchronization should succeed");
    }
}
