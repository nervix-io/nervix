//! What a sync gets when it asks an entry point to save its list of branches.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a route which keeps its own list answers a sync once the store and the
//!   list offered to the replicas hold it, also while nothing changed since the route brought the
//!   list back and while its deliveries wait for room. That a route whose parametrizer keeps the
//!   list is never asked. How a save ends that the route cannot store, or whose route ends first.
//! - **Depends on.** The production route task, a relay with one consumer and a state store whose
//!   writes a test can fail.
//! - **Must not know.** Which sync asks, how a replica copies a list, connectors or schedules.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_checkpoint_replication::SaveAnswer;
use nervix_models::{LocalDatabase, LocalDatabaseOperation, LocalDatabaseStore};
use nervix_primitives::time::timeout;

use super::*;
use crate::local_database::testing::RecordedFailures;

/// How long a test waits for the route, the relay or its consumer before it fails.
const WAIT: Duration = Duration::from_secs(30);

/// How often the route saves its list on its own. No test runs that long, so each save a test sees
/// was asked for or belongs to the route's end.
const OWN_SAVES: Duration = Duration::from_secs(3_600);

/// The ingestor whose route the tests run.
const INGESTOR: &str = "notifications_ingestor";

/// The number of the list that an earlier run of the ingestor left in the store.
const LIST: u64 = 5;

/// A list of branches as whoever reads it finds it.
#[derive(Debug, PartialEq, Eq)]
struct ReadList {
    number: u64,
    branches: Vec<Option<BranchKey>>,
}

impl ReadList {
    fn of(list: &PersistedRuntimeStateEntry) -> Self {
        let entries = decode_branch_lru_snapshot(&list.payload).expect("the list decodes");
        let mut branches = Vec::with_capacity(entries.len());
        for entry in entries {
            branches.push(entry.key);
        }
        Self {
            number: list.lsm,
            branches,
        }
    }
}

/// An ingestor on a server with a state store. Its one route delivers into an unparametrized relay,
/// so the route keeps the list of its branches itself, and that list names the one branch without a
/// key.
struct EntryPoint {
    runtime: Runtime,
    domain: DomainName,
    template: BranchTemplate,
    /// Fails a write of the server's store when a test asks for it.
    failures: StdArc<RecordedFailures>,
    /// The relay's one consumer, which reads only when a test does.
    consumer: RelayRuntimeFanIn,
    relay_owner: RelayOwnerTask,
    _directory: tempfile::TempDir,
}

impl EntryPoint {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .expect("the state database opens");
        let failures = RecordedFailures::new();
        let environment = RuntimeEnvironment {
            db: Some(database),
            database_failures: failures.handle(LocalDatabase::Node),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let settings = RuntimeSettings::resolve(Some(OWN_SAVES), None)
            .expect("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .expect("the runtime opens its state store");
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Ingestor,
            named::<ModelName>(INGESTOR),
        );
        let relay = named::<RelayName>("notifications");
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1));
        let consumer =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            Arc::new(AckRootTracker::default()),
        ));
        let relay_owner = runtime
            .spawn_relay_owner_task(&domain, &relay, Unit::SINGLE, services.clone(), None)
            .expect("a whole relay schedules its single unit");
        let mut relays = HashMap::default();
        relays.insert(relay.clone(), RelayProcessorRelayTemplate { services });
        let template = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(ModelKind::Ingestor, named::<ModelName>(INGESTOR)),
                Unit::SINGLE,
            ),
            root_relay: relay,
            parametrizer: None,
            branch_ttl: None,
            branch_max_branches: None,
            relays,
            processors: HashMap::default(),
            wasm_state_reset: None,
            partition_transition: None,
        };
        Self {
            runtime,
            domain,
            template,
            failures,
            consumer,
            relay_owner,
            _directory: directory,
        }
    }

    /// Where the ingestor's list is kept.
    fn placement(&self) -> RuntimeStatePlacement {
        branch_lru_placement(&self.runtime, &self.domain, &self.template)
            .expect("the ingestor's list is placed")
    }

    /// Leaves in the store what an earlier run of the ingestor on this server left there: the list
    /// numbered [`LIST`], which names the route's one branch.
    fn leave_list(&self) {
        let list = branch_lifecycle_snapshot(LIST, &[None]);
        self.runtime
            .inner
            .state_store
            .as_ref()
            .expect("the server has a state store")
            .persist_latest_snapshot(&self.placement(), list.lsm, &list.payload)
            .expect("the store takes the list");
    }

    /// Starts the ingestor's route in `domain`, which first brings back the list the store holds.
    fn start_route_in(&self, domain: DomainName) -> Arc<BranchExecutionRuntime> {
        BranchExecutionRuntime::new(
            self.runtime.clone(),
            domain,
            named::<IngestorName>(INGESTOR),
            self.template.clone(),
            OWN_SAVES,
        )
    }

    /// Starts the ingestor's route.
    fn start_route(&self) -> Arc<BranchExecutionRuntime> {
        self.start_route_in(self.domain.clone())
    }

    /// Reads the rows of `users` from the relay as its consumer.
    async fn receive(&mut self, users: &[u32]) {
        let mut received = Vec::with_capacity(users.len());
        while received.len() < users.len() {
            let batch = timeout(WAIT, self.consumer.recv())
                .await
                .expect("the relay's consumer receives each row")
                .expect("the relay keeps its consumer");
            for index in 0..batch.record_batch().num_rows() {
                let row = batch.runtime_row(index).expect("the batch holds the row");
                received.push(row_value(&row, "user_id").expect("each row names its user"));
            }
            batch.ack_success();
        }
        let handed_over: Vec<RuntimeValue> = users.iter().copied().map(RuntimeValue::U32).collect();
        assert_eq!(received, handed_over, "each row arrives once, in order");
    }

    /// Hands `route` the row of `user` and waits until it reached the relay's consumer. The route
    /// counts a row in its list before it sends the row on, so the list has changed by then.
    async fn deliver(&mut self, route: &BranchExecutionRuntime, user: u32) {
        hand_over(route, user).await;
        self.receive(&[user]).await;
    }

    /// The list the server's store holds, or nothing before it took one.
    fn stored(&self) -> Option<ReadList> {
        let list = self
            .runtime
            .stored_runtime_state_snapshot(&self.placement())
            .expect("the store reads the list")?;
        Some(ReadList::of(&list))
    }

    /// The list the server sends its replicas, or nothing before it published one.
    fn published(&self) -> Option<ReadList> {
        let list = self
            .runtime
            .branch_lifecycle(&self.placement())?
            .offered()?;
        Some(ReadList::of(list.snapshot()))
    }

    /// Has the server's store report its next write as failed.
    fn fail_next_write(&self) {
        self.failures.fail_next(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Write,
        );
    }

    /// Ends the relay once nothing is left in it.
    async fn end(self) {
        self.relay_owner
            .stop(TaskStopWait::Finish { report_after: WAIT })
            .await
            .expect("the relay's owner stops");
    }
}

/// Hands `route` the row of `user`.
async fn hand_over(route: &BranchExecutionRuntime, user: u32) {
    let batch = RelayRecordBatch::single(
        test_schema(&[("user_id", ParseAsType::U32)]),
        None,
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(user))]),
        AckSet::empty(),
    )
    .expect("one row forms a batch");
    let input = route.sender();
    let taken = timeout(
        WAIT,
        input.send(Box::new(BranchHandOver::counted_apart(batch))),
    )
    .await
    .expect("the route takes a row in time");
    assert!(taken.is_ok(), "the route takes rows while it runs");
}

/// What a sync asks of `route`, which keeps its own list.
fn saves_of(route: &BranchExecutionRuntime) -> UnitSaves {
    route
        .list_saves
        .clone()
        .expect("a route without a parametrizer keeps its own list")
}

/// What a sync that waits for `asked` is told.
async fn answer_to(asked: &AskedUnitSave) -> SaveAnswer {
    timeout(WAIT, asked.answer())
        .await
        .expect("the route answers a sync, or ends its save")
}

/// A sync is told that the list is saved once the store holds every change of it and the replicas
/// are offered the same list, and each later sync gets the changes since. A route that answered
/// before it stored the list, or that stored it without publishing it, would have the sync wait for
/// a copy that no replica can take.
#[nervix_primitives::test]
async fn a_route_answers_a_sync_once_its_list_is_stored_and_published() {
    let mut entry_point = EntryPoint::new();
    let route = entry_point.start_route();
    let saves = saves_of(&route);
    let mut saved_before = 0;
    for user in 1..=2 {
        entry_point.deliver(&route, user).await;

        let asked = saves.ask();
        assert_eq!(asked.writers(), 1, "a sync asks the route that runs");
        assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);

        let stored = entry_point.stored().expect("the store holds the list");
        let number = stored.number;
        assert_eq!(stored.branches, vec![None], "it names the route's branch");
        assert!(number > saved_before, "it counts row {user}");
        assert_eq!(
            entry_point.published(),
            Some(stored),
            "the replicas are offered the list that was stored"
        );
        saved_before = number;
    }

    route.stop(RouteStop::Finish).await;
    entry_point.end().await;
}

/// A route that starts over brings back the list its server stored, and changes nothing until a row
/// arrives. A sync still has it publish that list, because a replica is only sent the list its
/// owner published. A route that answered at once, since the store already holds the list, would
/// have the sync count a replica as current that never got it.
#[nervix_primitives::test]
async fn a_route_publishes_the_list_it_brought_back_for_a_sync() {
    let entry_point = EntryPoint::new();
    entry_point.leave_list();
    let route = entry_point.start_route();

    assert_eq!(answer_to(&saves_of(&route).ask()).await, SaveAnswer::Saved);

    let brought_back = ReadList {
        number: LIST,
        branches: vec![None],
    };
    assert_eq!(
        entry_point.published(),
        Some(brought_back),
        "the replicas are offered the list as it was stored"
    );
    route.stop(RouteStop::Finish).await;
    entry_point.end().await;
}

/// Who sent the rows that wait. There are more of them than the relay holds, so the last ones wait
/// in the route while nobody reads.
const WAITING_USERS: [u32; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

/// A sync asks for what the list holds now, so a route answers it while its deliveries wait for a
/// consumer that does not read. An ownership handoff asks for more: its checkpoint waits until every
/// row the route took has left. A route that treated a sync like that would hold it up for as long
/// as the consumer stands still.
#[nervix_primitives::test(start_paused = true)]
async fn a_route_answers_a_sync_while_its_deliveries_wait_for_room() {
    let mut entry_point = EntryPoint::new();
    let route = entry_point.start_route();
    for user in WAITING_USERS {
        hand_over(&route, user).await;
    }
    let handoff = nervix_primitives::task::spawn({
        let route = route.clone();
        async move { route.checkpoint().await.is_ok() }
    });
    // Every task is idle before the paused clock advances, so the route has taken every row and the
    // handoff's request.
    sleep(Duration::from_secs(1)).await;

    let answer = answer_to(&saves_of(&route).ask()).await;

    assert!(
        !handoff.is_finished(),
        "the route still holds rows it took before it was asked"
    );
    assert_eq!(answer, SaveAnswer::Saved);
    let stored = entry_point.stored().expect("the store holds the list");
    assert_eq!(stored.branches, vec![None], "it names the route's branch");
    assert_eq!(
        entry_point.published(),
        Some(stored),
        "the replicas are offered the list that was stored"
    );
    entry_point.receive(&WAITING_USERS).await;
    let handed_off = timeout(WAIT, handoff)
        .await
        .expect("the handoff's checkpoint is taken once the rows have left")
        .expect("nobody cancels the request for it");
    assert!(handed_off, "the ingestor's list is checkpointed");
    route.stop(RouteStop::Finish).await;
    entry_point.end().await;
}

/// The list of a parametrizer's branches belongs to the partition of the parametrizer, and a sync
/// asks that partition for it. A route with a parametrizer runs some of these branches and is not
/// asked. It also stores and publishes no list as it ends, which would stand beside the partition's
/// as if the branches it happened to run were all there are.
#[nervix_primitives::test]
async fn a_route_whose_parametrizer_keeps_the_list_is_not_asked_for_it() {
    let mut entry_point = EntryPoint::new();
    entry_point.template.parametrizer = Some(named::<ParametrizerName>("by_tenant"));
    let route = entry_point.start_route();

    assert!(
        route.list_saves.is_none(),
        "a sync finds no list of its own at the route"
    );

    route.stop(RouteStop::Finish).await;
    assert_eq!(entry_point.stored(), None, "the route stored no list");
    assert_eq!(entry_point.published(), None, "the route published no list");
    entry_point.end().await;
}

/// A route that a change of the domain ends answers the sync that waits for it with the last list
/// it saves. A route that went without an answer would leave the sync waiting for good.
#[nervix_primitives::test]
async fn a_route_that_ends_answers_a_sync_with_its_last_save() {
    let mut entry_point = EntryPoint::new();
    let route = entry_point.start_route();
    entry_point.deliver(&route, 1).await;
    // A route hears of a save once the sync waits for the answer, which this one does only after
    // the route has ended.
    let asked = saves_of(&route).ask();

    route.stop(RouteStop::Finish).await;

    assert_eq!(answer_to(&asked).await, SaveAnswer::Saved);
    let stored = entry_point.stored().expect("the store holds the list");
    assert_eq!(stored.branches, vec![None], "it names the route's branch");
    assert_eq!(
        entry_point.published(),
        Some(stored),
        "the replicas are offered the list that was stored"
    );
    entry_point.end().await;
}

/// A route that starts over brings back the list its server stored. When it ends before a row
/// changes that list, its replicas were never offered it, so the route does not answer the sync
/// for it, although the store holds it. The save ends as interrupted, and the route that runs the
/// ingestor next offers the list. A route that answered for a list it never offered would have the
/// sync count a replica as current that never got it.
#[nervix_primitives::test]
async fn a_route_that_ends_leaves_a_list_it_never_offered_to_its_successor() {
    let entry_point = EntryPoint::new();
    entry_point.leave_list();
    let route = entry_point.start_route();
    let asked = saves_of(&route).ask();

    route.stop(RouteStop::Finish).await;

    assert_eq!(answer_to(&asked).await, SaveAnswer::Interrupted);
    assert_eq!(
        entry_point.published(),
        None,
        "the replicas were offered no list"
    );

    let successor = entry_point.start_route();
    assert_eq!(
        answer_to(&saves_of(&successor).ask()).await,
        SaveAnswer::Saved
    );
    let brought_back = ReadList {
        number: LIST,
        branches: vec![None],
    };
    assert_eq!(
        entry_point.published(),
        Some(brought_back),
        "the replicas are offered the list as it was stored"
    );
    successor.stop(RouteStop::Finish).await;
    entry_point.end().await;
}

/// A route whose last save failed does not answer for its list. The save ends as interrupted, so
/// the sync asks whoever runs the ingestor next. A route that answered all the same would have the
/// sync report a list as saved that the store refused.
#[nervix_primitives::test]
async fn a_route_that_ends_without_its_last_save_interrupts_a_sync() {
    let mut entry_point = EntryPoint::new();
    let route = entry_point.start_route();
    entry_point.deliver(&route, 1).await;
    let asked = saves_of(&route).ask();

    entry_point.fail_next_write();
    route.stop(RouteStop::Finish).await;

    assert_eq!(answer_to(&asked).await, SaveAnswer::Interrupted);
    assert_eq!(
        entry_point.failures.failures().len(),
        1,
        "the store refused the last save"
    );
    assert_eq!(
        entry_point.published(),
        None,
        "the replicas are not offered a list the store refused"
    );
    entry_point.end().await;
}

/// A sync can ask a route from the moment it finds it, which is before the route has begun to run.
/// When the server no longer has the route's domain by then, the route ends without a list, and the
/// save ends with it instead of staying open.
#[nervix_primitives::test]
async fn a_route_that_cannot_start_interrupts_a_sync() {
    let entry_point = EntryPoint::new();
    let route = entry_point.start_route_in(domain("departed"));

    let asked = saves_of(&route).ask();
    assert_eq!(asked.writers(), 1, "a sync asks the route that is starting");
    assert_eq!(answer_to(&asked).await, SaveAnswer::Interrupted);

    route.stop(RouteStop::Finish).await;
    entry_point.end().await;
}

/// A sync whose save the store refuses is told so, and the replicas are not offered a list the
/// store does not hold. The route goes on, and the next sync has it save the same list again,
/// although no row changed the list since. A route that took the refused save for a done one would
/// tell that sync the list is saved.
#[nervix_primitives::test]
async fn a_route_that_could_not_store_its_list_saves_it_for_the_next_sync() {
    let mut entry_point = EntryPoint::new();
    let route = entry_point.start_route();
    let saves = saves_of(&route);
    entry_point.deliver(&route, 1).await;

    entry_point.fail_next_write();
    assert_eq!(answer_to(&saves.ask()).await, SaveAnswer::Failed);
    assert_eq!(
        entry_point.failures.failures().len(),
        1,
        "the store refused the save"
    );
    assert_eq!(
        entry_point.published(),
        None,
        "the replicas are not offered a list the store refused"
    );

    assert_eq!(answer_to(&saves.ask()).await, SaveAnswer::Saved);
    let stored = entry_point.stored().expect("the store holds the list");
    assert_eq!(stored.branches, vec![None], "it names the route's branch");
    assert_eq!(
        entry_point.published(),
        Some(stored),
        "the replicas are offered the list that was stored"
    );
    route.stop(RouteStop::Finish).await;
    entry_point.end().await;
}
