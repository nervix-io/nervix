//! Interleavings of a session's refused-open registration against its cause passing, the session
//! ending and the session's bound.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that a refused open whose cause passes, even while it is judged or
//!   before it is registered, is announced exactly once and only after its refusal; that a
//!   session that ends first is told nothing and its wait ends; and that racing registrations at
//!   the bound take exactly the places the bound leaves.
//! - **Depends on.** The production registration owner, its cause waits and the selected watch,
//!   atomics, lock and tasks.
//! - **Must not know.** The service, transports or the client.

use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_client_wire::RefusedOpenKind;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::sync::{
    atomic::{AtomicBool, Ordering as AtomicOrdering},
    blocking::Mutex,
};

use super::*;

/// What the session's ordered control lane took, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Queued {
    Refusal(RequestId),
    Available(RefusedOpenAvailable),
}

/// A session lane: the frames it took, and whether the session ended, under one lock as the
/// session's outbound queue decides them.
#[derive(Clone)]
struct ModelLane {
    state: Arc<Mutex<LaneState>>,
    ended: CancellationToken,
}

#[derive(Default)]
struct LaneState {
    queued: Vec<Queued>,
    ended: bool,
}

impl ModelLane {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(LaneState::default())),
            ended: CancellationToken::new(),
        }
    }

    /// Queues the refusal of `request`, as the session does before it starts the wait.
    fn refuse(&self, request: RequestId) {
        let mut state = self.state.lock();
        assert!(
            !state.ended,
            "the refusal is queued while the session lives"
        );
        state.queued.push(Queued::Refusal(request));
    }

    fn end(&self) {
        self.state.lock().ended = true;
        self.ended.cancel();
    }

    fn queued(&self) -> Vec<Queued> {
        self.state.lock().queued.clone()
    }
}

impl AnnouncementLane for ModelLane {
    fn ended(&self) -> impl Future<Output = ()> + Send {
        let ended = self.ended.clone();
        async move { ended.cancelled().await }
    }

    fn announce(&self, available: RefusedOpenAvailable) -> impl Future<Output = ()> + Send {
        let state = self.state.clone();
        async move {
            let mut state = state.lock();
            // An ended session's outbound queue takes nothing more.
            if !state.ended {
                state.queued.push(Queued::Available(available));
            }
        }
    }
}

/// A node whose readiness a check sets.
#[derive(Clone)]
struct ModelSources {
    ready: Arc<AtomicBool>,
}

impl RefusalSources for ModelSources {
    fn node_ready(&self) -> bool {
        self.ready.load(AtomicOrdering::SeqCst)
    }

    fn endpoint_executing(
        &self,
        _owner: ClusterNodeName,
        _endpoint: ClientEndpoint,
    ) -> impl Future<Output = ()> + Send + 'static {
        std::future::pending()
    }

    fn owner_left(&self, _owner: ClusterNodeName) -> impl Future<Output = ()> + Send + 'static {
        std::future::pending()
    }
}

/// The node's publications, which the readiness of a check's node follows.
struct ModelNode {
    sources: ModelSources,
    schedule: watch::Sender<u64>,
    admitted: watch::Sender<bool>,
    initialized: watch::Sender<bool>,
    applied: watch::Sender<u64>,
    released: watch::Sender<()>,
}

impl ModelNode {
    fn unready() -> Self {
        Self {
            sources: ModelSources {
                ready: Arc::new(AtomicBool::new(false)),
            },
            schedule: watch::channel(1).0,
            admitted: watch::channel(false).0,
            initialized: watch::channel(true).0,
            applied: watch::channel(1).0,
            released: watch::channel(()).0,
        }
    }

    /// The inputs an open handler subscribes to before it judges the open.
    fn inputs(&self) -> EndpointRefusalInputs {
        EndpointRefusalInputs {
            common: CommonRefusalInputs {
                schedule: self.schedule.subscribe(),
                admitted: self.admitted.subscribe(),
                initialized: self.initialized.subscribe(),
                applied: self.applied.subscribe(),
            },
            released: self.released.subscribe(),
        }
    }

    /// Admits the node: its readiness turns, then its admission is published.
    fn admit(sources: &ModelSources, admitted: &watch::Sender<bool>) {
        sources.ready.store(true, AtomicOrdering::SeqCst);
        admitted.send_replace(true);
    }
}

fn request() -> RequestId {
    RequestId::new(std::num::NonZeroU64::MIN)
}

fn producer_available() -> RefusedOpenAvailable {
    RefusedOpenAvailable {
        kind: RefusedOpenKind::Producer,
        request_id: request(),
    }
}

/// An open judged while its node becomes ready is either opened, or refused and then announced
/// exactly once, after its refusal, whenever in the judgement, registration and wait the
/// readiness arrives.
#[test]
fn shuttle_a_refused_open_whose_cause_passes_while_it_is_judged_is_announced_once_after_its_refusal()
 {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let node = ModelNode::unready();
            let lane = ModelLane::new();
            let opens = RefusedOpens::default();
            let inputs = node.inputs();
            let admitting = {
                let sources = node.sources.clone();
                let admitted = node.admitted.clone();
                nervix_primitives::task::spawn(async move {
                    ModelNode::admit(&sources, &admitted);
                })
            };
            // The judgement reads the readiness the inputs were subscribed to before.
            let refused = !node.sources.node_ready();
            let announcing = if refused {
                let passed = inputs
                    .passed(EndpointRefusalCause::NodeNotReady, node.sources.clone())
                    .boxed();
                let watch = opens
                    .register(RegisteredOpen::Producer, producer_available(), passed)
                    .assured("an empty session registers");
                lane.refuse(request());
                Some(nervix_primitives::task::spawn(watch.announce(lane.clone())))
            } else {
                None
            };
            admitting.await.assured("the admission completes");
            if let Some(announcing) = announcing {
                announcing
                    .await
                    .assured("a registration whose cause passed is announced");
                assert_eq!(
                    lane.queued(),
                    vec![
                        Queued::Refusal(request()),
                        Queued::Available(producer_available())
                    ],
                    "the refusal is announced exactly once, after its refusal"
                );
            } else {
                assert!(
                    lane.queued().is_empty(),
                    "an opened open is never announced"
                );
            }
            assert_eq!(opens.registered(RefusedOpenKind::Producer), 0);
        });
    });
}

/// A session that ends while its refused open waits ends the wait, and the session is told about
/// the open at most once and never after its end, whichever of its end and the cause comes first.
#[test]
fn shuttle_a_session_that_ends_while_its_refused_open_waits_is_never_told_after_its_end() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let node = ModelNode::unready();
            let lane = ModelLane::new();
            let opens = RefusedOpens::default();
            let inputs = node.inputs();
            let passed = inputs
                .passed(EndpointRefusalCause::NodeNotReady, node.sources.clone())
                .boxed();
            let watch = opens
                .register(RegisteredOpen::Producer, producer_available(), passed)
                .assured("an empty session registers");
            lane.refuse(request());
            let announcing = nervix_primitives::task::spawn(watch.announce(lane.clone()));
            let admitting = {
                let sources = node.sources.clone();
                let admitted = node.admitted.clone();
                nervix_primitives::task::spawn(async move {
                    ModelNode::admit(&sources, &admitted);
                })
            };
            let ending = {
                let lane = lane.clone();
                nervix_primitives::task::spawn(async move { lane.end() })
            };
            announcing
                .await
                .assured("the wait ends with its cause or its session");
            admitting.await.assured("the admission completes");
            ending.await.assured("the session ends");
            let queued = lane.queued();
            assert_eq!(queued.first(), Some(&Queued::Refusal(request())));
            let announced = queued
                .iter()
                .filter(|queued| matches!(queued, Queued::Available(_)))
                .count();
            assert!(
                announced <= 1,
                "an open is announced at most once: {queued:?}"
            );
            assert_eq!(opens.registered(RefusedOpenKind::Producer), 0);
        });
    });
}

/// Registrations racing for the last place of the session's bound take exactly one, and a
/// registration that finds no place says nothing will announce it.
#[test]
fn shuttle_registrations_racing_for_the_last_place_of_the_bound_take_exactly_one() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let opens = RefusedOpens::default();
            let mut held = Vec::new();
            for _ in 1..MAX_CLIENT_CONSUMERS_PER_SESSION {
                let watch = opens.register(
                    RegisteredOpen::Consumer,
                    producer_available(),
                    std::future::pending().boxed(),
                );
                held.push(watch.assured("the session holds fewer than its bound"));
            }
            let racing = (0..2)
                .map(|_| {
                    let opens = opens.clone();
                    // Each racer hands its registration back, so the place it took stays taken
                    // until both have raced.
                    nervix_primitives::task::spawn(async move {
                        opens.register(
                            RegisteredOpen::Consumer,
                            producer_available(),
                            std::future::pending().boxed(),
                        )
                    })
                })
                .collect::<Vec<_>>();
            let mut winners = Vec::new();
            for race in racing {
                if let Some(watch) = race.await.assured("a registration completes") {
                    winners.push(watch);
                }
            }
            let registered = winners.len();
            assert_eq!(
                registered, 1,
                "the last place goes to exactly one registration"
            );
            assert_eq!(
                opens.registered(RefusedOpenKind::Consumer),
                MAX_CLIENT_CONSUMERS_PER_SESSION
            );
            drop(winners);
            drop(held);
        });
    });
}
