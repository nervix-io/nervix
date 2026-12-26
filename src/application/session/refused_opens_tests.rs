//! Unit tests of a session's refused-open registrations and of what each cause waits for.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that registrations are bounded by the session's limits and released
//!   when their wait ends, that one subscription name holds one registration, that an
//!   announcement is queued once, only after its cause passed and never after the session ended,
//!   and that each cause ends its wait on exactly the inputs it names.
//! - **Depends on.** The production registration owner and cause waits.
//! - **Must not know.** Sessions, transports or the service that feeds the inputs in production.

use std::{num::NonZeroU64, time::Duration};

use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_client_wire::RefusedOpenKind;
use nervix_interconnect::ClientEndpointEntity;
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, DomainName, IngestorName};
use nervix_primitives::sync::{
    atomic::{AtomicBool, Ordering as AtomicOrdering},
    mpsc,
};

use super::*;

const WAIT: Duration = Duration::from_secs(10);

fn request_id(id: u64) -> RequestId {
    RequestId::new(NonZeroU64::new(id).assured("test request identities are non-zero"))
}

fn available(kind: RefusedOpenKind, id: u64) -> RefusedOpenAvailable {
    RefusedOpenAvailable {
        kind,
        request_id: request_id(id),
    }
}

fn name(raw: &str) -> SubscriptionName {
    SubscriptionName::parse(raw).assured("a literal subscription name is valid")
}

fn owner() -> ClusterNodeName {
    ClusterNodeName::parse("node-2").assured("a literal node name is valid")
}

fn endpoint() -> ClientEndpoint {
    ClientEndpoint {
        domain: DomainName::parse("orders").assured("a literal domain name is valid"),
        entity: ClientEndpointEntity::Ingestor(
            IngestorName::parse("intake").assured("a literal ingestor name is valid"),
        ),
    }
}

/// A session lane that records what it was handed, in order, and can be ended.
#[derive(Clone)]
struct RecordingLane {
    announced: mpsc::UnboundedSender<RefusedOpenAvailable>,
    ended: CancellationToken,
}

impl AnnouncementLane for RecordingLane {
    fn ended(&self) -> impl Future<Output = ()> + Send {
        let ended = self.ended.clone();
        async move { ended.cancelled().await }
    }

    fn announce(&self, available: RefusedOpenAvailable) -> impl Future<Output = ()> + Send {
        let announced = self.announced.clone();
        async move {
            if !self.ended.is_cancelled() {
                announced
                    .send(available)
                    .assured("the test holds the receiver");
            }
        }
    }
}

fn lane() -> (RecordingLane, mpsc::UnboundedReceiver<RefusedOpenAvailable>) {
    let (announced, received) = mpsc::unbounded_channel();
    let lane = RecordingLane {
        announced,
        ended: CancellationToken::new(),
    };
    (lane, received)
}

/// Sources a test sets: whether the node is ready, whether the owner executes the endpoint, and
/// whether it left.
#[derive(Clone)]
struct TestSources {
    ready: Arc<AtomicBool>,
    executing: watch::Sender<bool>,
    left: watch::Sender<bool>,
}

impl TestSources {
    fn new() -> Self {
        Self {
            ready: Arc::new(AtomicBool::new(false)),
            executing: watch::channel(false).0,
            left: watch::channel(false).0,
        }
    }
}

async fn until_true(mut flag: watch::Receiver<bool>) {
    if flag.wait_for(|value| *value).await.is_err() {
        std::future::pending::<()>().await;
    }
}

impl RefusalSources for TestSources {
    fn node_ready(&self) -> bool {
        self.ready.load(AtomicOrdering::Acquire)
    }

    fn endpoint_executing(
        &self,
        _owner: ClusterNodeName,
        _endpoint: ClientEndpoint,
    ) -> impl Future<Output = ()> + Send + 'static {
        until_true(self.executing.subscribe())
    }

    fn owner_left(&self, _owner: ClusterNodeName) -> impl Future<Output = ()> + Send + 'static {
        until_true(self.left.subscribe())
    }

    async fn runtime_revision_ready(&self, _revision: u64) {
        panic!("unexpected runtime readiness wait in the refusal unit test")
    }
}

/// The publications a test feeds the common inputs from.
struct Publications {
    schedule: watch::Sender<u64>,
    admitted: watch::Sender<bool>,
    initialized: watch::Sender<bool>,
    applied: watch::Sender<u64>,
    released: watch::Sender<()>,
    progress: watch::Sender<ApplicationProgress>,
}

impl Publications {
    fn new() -> Self {
        let identity = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").assured("a literal node name is valid"),
            ClusterNodeIncarnation::new(1),
        );
        Self {
            schedule: watch::channel(1).0,
            admitted: watch::channel(false).0,
            initialized: watch::channel(true).0,
            applied: watch::channel(1).0,
            released: watch::channel(()).0,
            progress: watch::channel(ApplicationProgress::new(identity)).0,
        }
    }

    fn common(&self) -> CommonRefusalInputs {
        CommonRefusalInputs {
            schedule: self.schedule.subscribe(),
            admitted: self.admitted.subscribe(),
            initialized: self.initialized.subscribe(),
            applied: self.applied.subscribe(),
        }
    }

    fn endpoint(&self) -> EndpointRefusalInputs {
        EndpointRefusalInputs {
            common: self.common(),
            released: self.released.subscribe(),
        }
    }

    fn subscription(&self) -> SubscriptionRefusalInputs {
        SubscriptionRefusalInputs {
            common: self.common(),
            local_progress: self.progress.subscribe(),
        }
    }
}

/// Whether `wait` has resolved after the runtime ran everything that was ready.
async fn resolved(wait: &mut BoxFuture<'static, ()>) -> bool {
    for _ in 0..16 {
        nervix_primitives::task::yield_now().await;
    }
    wait.as_mut().now_or_never().is_some()
}

#[nervix_primitives::test]
async fn producer_and_consumer_registrations_are_bounded_by_the_sessions_limits() {
    let opens = RefusedOpens::default();
    let mut producers = Vec::new();
    for id in 0..MAX_CLIENT_PRODUCERS_PER_SESSION {
        let id = u64::try_from(id).assured("the bound fits a request identity");
        let watch = opens.register(
            RegisteredOpen::Producer,
            available(
                RefusedOpenKind::Producer,
                id.checked_add(1).assured("a small count"),
            ),
            std::future::pending().boxed(),
        );
        producers.push(watch.assured("the session holds fewer than its bound"));
    }
    let beyond = opens.register(
        RegisteredOpen::Producer,
        available(RefusedOpenKind::Producer, 1_000),
        std::future::pending().boxed(),
    );
    assert!(
        beyond.is_none(),
        "a refusal beyond the bound is not registered"
    );
    assert_eq!(
        RefusalWatch::recovery(beyond.as_ref()),
        RefusalRecovery::Retry
    );
    let consumer = opens.register(
        RegisteredOpen::Consumer,
        available(RefusedOpenKind::Consumer, 2_000),
        std::future::pending().boxed(),
    );
    assert!(
        consumer.is_some(),
        "the producers' bound leaves the consumers' own bound"
    );
    drop(producers.pop());
    assert_eq!(
        opens.registered(RefusedOpenKind::Producer),
        MAX_CLIENT_PRODUCERS_PER_SESSION
            .checked_sub(1)
            .assured("the bound is positive")
    );
    let again = opens.register(
        RegisteredOpen::Producer,
        available(RefusedOpenKind::Producer, 3_000),
        std::future::pending().boxed(),
    );
    assert_eq!(
        RefusalWatch::recovery(again.as_ref()),
        RefusalRecovery::Announced,
        "a released place takes the next registration"
    );

    let mut consumers = Vec::new();
    for id in 1..MAX_CLIENT_CONSUMERS_PER_SESSION {
        let id = u64::try_from(id).assured("the bound fits a request identity");
        let watch = opens.register(
            RegisteredOpen::Consumer,
            available(
                RefusedOpenKind::Consumer,
                id.checked_add(4_000).assured("a small count"),
            ),
            std::future::pending().boxed(),
        );
        consumers.push(watch.assured("the session holds fewer consumers than its bound"));
    }
    assert!(
        opens
            .register(
                RegisteredOpen::Consumer,
                available(RefusedOpenKind::Consumer, 5_000),
                std::future::pending().boxed(),
            )
            .is_none()
    );
}

#[nervix_primitives::test]
async fn an_announcement_is_queued_once_after_its_cause_passed_and_releases_its_place() {
    let opens = RefusedOpens::default();
    let (lane, mut announced) = lane();
    let (pass, passed) = nervix_primitives::sync::oneshot::channel::<()>();
    let watch = opens
        .register(
            RegisteredOpen::Producer,
            available(RefusedOpenKind::Producer, 7),
            async move {
                passed.await.assured("the test passes the cause");
            }
            .boxed(),
        )
        .assured("an empty session registers");
    let announcing = nervix_primitives::task::spawn(watch.announce(lane.clone()));
    for _ in 0..16 {
        nervix_primitives::task::yield_now().await;
    }
    assert!(
        announced.try_recv().is_err(),
        "nothing is announced before the cause passed"
    );
    pass.send(()).assured("the wait holds the receiver");
    nervix_primitives::time::timeout(WAIT, announcing)
        .await
        .assured("the announcement ends once it is queued")
        .assured("the announcement does not panic");
    assert_eq!(
        announced.try_recv().assured("the announcement was queued"),
        available(RefusedOpenKind::Producer, 7)
    );
    assert!(announced.try_recv().is_err(), "it is queued once");
    assert_eq!(opens.registered(RefusedOpenKind::Producer), 0);
}

#[nervix_primitives::test]
async fn a_session_that_ended_announces_nothing_whatever_passes_after() {
    let opens = RefusedOpens::default();
    let (lane, mut announced) = lane();
    let (pass, passed) = nervix_primitives::sync::oneshot::channel::<()>();
    let watch = opens
        .register(
            RegisteredOpen::Consumer,
            available(RefusedOpenKind::Consumer, 3),
            async move {
                if passed.await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
            .boxed(),
        )
        .assured("an empty session registers");
    let announcing = nervix_primitives::task::spawn(watch.announce(lane.clone()));
    lane.ended.cancel();
    nervix_primitives::time::timeout(WAIT, announcing)
        .await
        .assured("the wait ends with its session")
        .assured("the wait does not panic");
    drop(pass);
    assert!(
        announced.try_recv().is_err(),
        "an ended session is told nothing"
    );
    assert_eq!(opens.registered(RefusedOpenKind::Consumer), 0);
}

#[nervix_primitives::test]
async fn a_later_refusal_of_a_subscription_name_replaces_the_earlier_and_an_opening_ends_it() {
    let opens = RefusedOpens::default();
    let (lane, mut announced) = lane();
    let first = opens
        .register(
            RegisteredOpen::Subscription(name("watch")),
            available(RefusedOpenKind::Subscription, 1),
            std::future::pending().boxed(),
        )
        .assured("a subscription name registers");
    let first = nervix_primitives::task::spawn(first.announce(lane.clone()));
    let (pass, passed) = nervix_primitives::sync::oneshot::channel::<()>();
    let second = opens
        .register(
            RegisteredOpen::Subscription(name("watch")),
            available(RefusedOpenKind::Subscription, 2),
            async move {
                passed.await.assured("the test passes the cause");
            }
            .boxed(),
        )
        .assured("a later refusal of the name registers in place of the earlier");
    nervix_primitives::time::timeout(WAIT, first)
        .await
        .assured("the replaced registration ends")
        .assured("the replaced registration does not panic");
    assert_eq!(opens.registered(RefusedOpenKind::Subscription), 1);
    let second = nervix_primitives::task::spawn(second.announce(lane.clone()));
    pass.send(()).assured("the wait holds the receiver");
    nervix_primitives::time::timeout(WAIT, second)
        .await
        .assured("the announcement ends once queued")
        .assured("the announcement does not panic");
    assert_eq!(
        announced
            .try_recv()
            .assured("the later refusal is announced"),
        available(RefusedOpenKind::Subscription, 2)
    );
    assert!(
        announced.try_recv().is_err(),
        "the replaced one is never announced"
    );
    assert_eq!(opens.registered(RefusedOpenKind::Subscription), 0);

    let third = opens
        .register(
            RegisteredOpen::Subscription(name("watch")),
            available(RefusedOpenKind::Subscription, 3),
            std::future::ready(()).boxed(),
        )
        .assured("the name registers again");
    opens.end_subscription(&name("watch"));
    nervix_primitives::time::timeout(WAIT, third.announce(lane.clone()))
        .await
        .assured("an ended registration's wait ends at once");
    assert!(
        announced.try_recv().is_err(),
        "a registration the opening of its name ended is never announced"
    );
}

#[nervix_primitives::test]
async fn node_readiness_ends_its_wait_once_ready_and_only_then() {
    let publications = Publications::new();
    let sources = TestSources::new();
    let mut wait = publications
        .endpoint()
        .passed(EndpointRefusalCause::NodeNotReady, sources.clone())
        .boxed();
    publications.applied.send_replace(2);
    assert!(
        !resolved(&mut wait).await,
        "an applied index that leaves the node unready ends no wait"
    );
    sources.ready.store(true, AtomicOrdering::Release);
    publications.admitted.send_replace(true);
    nervix_primitives::time::timeout(WAIT, wait)
        .await
        .assured("the admission ends the wait");
}

#[nervix_primitives::test]
async fn readiness_reached_while_the_open_was_judged_still_ends_the_wait() {
    let publications = Publications::new();
    let sources = TestSources::new();
    // Subscribed before the judgement, which found the node unready.
    let inputs = publications.endpoint();
    sources.ready.store(true, AtomicOrdering::Release);
    publications.admitted.send_replace(true);
    nervix_primitives::time::timeout(
        WAIT,
        inputs.passed(EndpointRefusalCause::NodeNotReady, sources),
    )
    .await
    .assured("a readiness reached before the wait began ends it");
}

#[nervix_primitives::test]
async fn a_schedule_refusal_waits_for_the_next_committed_schedule_change() {
    let publications = Publications::new();
    let mut wait = publications
        .endpoint()
        .passed(EndpointRefusalCause::Schedule, TestSources::new())
        .boxed();
    publications.released.send_replace(());
    assert!(
        !resolved(&mut wait).await,
        "a release is not a schedule change"
    );
    publications.schedule.send_replace(2);
    nervix_primitives::time::timeout(WAIT, wait)
        .await
        .assured("the schedule change ends the wait");
}

#[nervix_primitives::test]
async fn a_capacity_refusal_waits_for_the_session_to_release_room() {
    let publications = Publications::new();
    let mut wait = publications
        .endpoint()
        .passed(EndpointRefusalCause::SessionCapacity, TestSources::new())
        .boxed();
    publications.schedule.send_replace(2);
    assert!(
        !resolved(&mut wait).await,
        "a schedule change frees no room"
    );
    publications.released.send_replace(());
    nervix_primitives::time::timeout(WAIT, wait)
        .await
        .assured("the release ends the wait");
}

#[nervix_primitives::test]
async fn an_endpoint_refusal_ends_on_its_owner_executing_it_leaving_or_the_schedule_changing() {
    for ending in ["executing", "left", "schedule"] {
        let publications = Publications::new();
        let sources = TestSources::new();
        let mut wait = publications
            .endpoint()
            .passed(
                EndpointRefusalCause::EndpointNotExecuting {
                    owner: owner(),
                    endpoint: endpoint(),
                },
                sources.clone(),
            )
            .boxed();
        publications.released.send_replace(());
        assert!(
            !resolved(&mut wait).await,
            "{ending}: a release ends nothing"
        );
        match ending {
            "executing" => {
                sources.executing.send_replace(true);
            }
            "left" => {
                sources.left.send_replace(true);
            }
            _ => {
                publications.schedule.send_replace(2);
            }
        }
        nervix_primitives::time::timeout(WAIT, wait)
            .await
            .assured("each of the cause's inputs ends the wait");
    }
}

#[nervix_primitives::test]
async fn a_subscription_refusal_that_passed_is_announced_at_once_and_installation_waits_for_progress()
 {
    let publications = Publications::new();
    nervix_primitives::time::timeout(
        WAIT,
        publications
            .subscription()
            .passed(SubscriptionRefusalCause::Passed, TestSources::new()),
    )
    .await
    .assured("a cause that already passed ends its wait at once");

    let mut wait = publications
        .subscription()
        .passed(
            SubscriptionRefusalCause::LocalInstallation,
            TestSources::new(),
        )
        .boxed();
    publications.schedule.send_replace(2);
    assert!(
        !resolved(&mut wait).await,
        "a schedule change is not this node's own installation progress"
    );
    let advanced = publications.progress.send_if_modified(|progress| {
        progress.advance(
            nervix_interconnect::ApplicationProgressPhase::RuntimeReady,
            3,
        )
    });
    assert!(advanced, "a first revision advances the record");
    nervix_primitives::time::timeout(WAIT, wait)
        .await
        .assured("the node's progress ends the wait");
}
