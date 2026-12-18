//! The refused opens one session announces once the cause of their refusal has passed.
//!
//! Layer: edges.
//!
//! - **Owns.** Which refused producer, consumer and subscription opens a session registered, the
//!   bound on them, what each waits for, and the one announcement each sends on the session's
//!   ordered control lane after the refusal it names.
//! - **Depends on.** The committed schedule, readiness and local progress publications, the
//!   session's own capacity releases, the client endpoints the executing nodes run, the links to
//!   those nodes, and the client wire contract.
//! - **Must not know.** How an open is judged, how a transport carries frames, or how a node runs
//!   an endpoint.
//!
//! An open handler subscribes to the inputs every cause of its kind reads before it judges the
//! open, so an input that changes while the open is judged, or between its judgement and its
//! registration, still ends the wait. A cause that names another node starts its own waits after
//! the judgement, and each reads the current state once subscribed. A refusal whose cause is one
//! of these is registered while the session holds fewer registrations of its kind than its bound:
//! as many as the producers or consumers a session may hold, and for subscriptions one for each
//! subscription name, since a later refusal of the same name replaces the earlier one and an
//! opened subscription of that name ends it. The refusal then says it will be announced, and its
//! announcement waits on a task of its own, which ends when the announcement is queued, when the
//! session ends, or when its registration is replaced. No timer is armed anywhere on this path.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::future::Future;

use ahash::RandomState;
use futures_util::future::BoxFuture;
use meticulous::OptionExt as _;
use nervix_client_wire::{RefusalRecovery, RefusedOpenAvailable, ReplyBody, RequestId};
use nervix_interconnect::{ApplicationProgress, ClientEndpoint};
use nervix_models::{
    ClusterNodeName, MAX_CLIENT_CONSUMERS_PER_SESSION, MAX_CLIENT_PRODUCERS_PER_SESSION,
    SubscriptionName,
};
use nervix_primitives::{
    collections::DashMap,
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        watch,
    },
};
use tracing::{debug, warn};

use super::{QueuedReply, SessionShared};
use crate::application::{
    client_endpoint_availability::LinkSince, session_service::SessionServiceImpl,
};

/// Why a refused producer or consumer open may open later, and so what its announcement waits for.
pub(in crate::application) enum EndpointRefusalCause {
    /// The serving node has not caught up with the committed state, applied the cluster parameters
    /// or completed its initialization: its readiness.
    NodeNotReady,
    /// The committed schedule places the endpoint on no node, or its target or contract could not
    /// be read from it: the next committed schedule change.
    Schedule,
    /// The session holds as many of these opens, or as many of their bytes, as it may: one of its
    /// own releasing its room.
    SessionCapacity,
    /// The node the schedule places the endpoint on does not execute it, or did not answer the open
    /// over a link that stayed: that node executing it, the next committed schedule change, or
    /// that node leaving.
    EndpointNotExecuting {
        owner: ClusterNodeName,
        endpoint: ClientEndpoint,
    },
    /// The link to the node the schedule places the endpoint on ended before that node answered:
    /// a new connection to that node, that node executing the endpoint, the next committed
    /// schedule change, or that node leaving.
    LinkFailed {
        owner: ClusterNodeName,
        endpoint: ClientEndpoint,
        link: LinkSince,
    },
}

/// Why a refused subscription may open later, and so what its announcement waits for.
pub(in crate::application) enum SubscriptionRefusalCause {
    /// The serving node has not caught up with the committed state: its readiness.
    NodeNotReady,
    /// The relay's target could not be read, or its rows described or framed, from the committed
    /// schedule: the next committed schedule change.
    Schedule,
    /// What refused it has already passed: the node that did not confirm the interest left, or the
    /// relay was redefined while it opened. It is announced at once.
    Passed,
    /// This node has not installed the relay yet: this node's local application progress.
    LocalInstallation,
    /// A live node was still applying the revision: readiness of that revision or a later one.
    RuntimeRevision { revision: u64 },
}

/// What a refused subscription names and why it may open later.
pub(in crate::application) struct SubscriptionRefusalPassing {
    pub(in crate::application) name: SubscriptionName,
    pub(in crate::application) cause: SubscriptionRefusalCause,
}

/// What a refused open's cause can read beyond the publications it subscribed to.
pub(in crate::application) trait RefusalSources:
    Send + Sync + 'static
{
    /// Whether this node has caught up with the committed state, applied the cluster parameters
    /// and completed its initialization.
    fn node_ready(&self) -> bool;

    /// Resolves once `owner` executes `endpoint`, at once when it does now.
    fn endpoint_executing(
        &self,
        owner: ClusterNodeName,
        endpoint: ClientEndpoint,
    ) -> impl Future<Output = ()> + Send + 'static;

    /// Resolves once membership no longer lists `owner` as live.
    fn owner_left(&self, owner: ClusterNodeName) -> impl Future<Output = ()> + Send + 'static;

    /// Resolves once every live node reports `revision` or a later revision ready.
    fn runtime_revision_ready(&self, revision: u64) -> impl Future<Output = ()> + Send;
}

/// Common publications for refusal causes, subscribed to before an open is judged.
pub(in crate::application) struct CommonRefusalInputs {
    /// The committed schedule's revision.
    pub(in crate::application) schedule: watch::Receiver<u64>,
    /// Whether this node passed its process-start catch-up.
    pub(in crate::application) admitted: watch::Receiver<bool>,
    /// Whether this node completed its initialization.
    pub(in crate::application) initialized: watch::Receiver<bool>,
    /// The index this node applied, which a cluster-parameter catch-up follows.
    pub(in crate::application) applied: watch::Receiver<u64>,
}

/// What a refused producer or consumer open's causes read, subscribed to before it is judged.
pub(in crate::application) struct EndpointRefusalInputs {
    pub(in crate::application) common: CommonRefusalInputs,
    /// Changes whenever the session releases the room one open of its kind held.
    pub(in crate::application) released: watch::Receiver<()>,
}

/// The subscriptions to changes that can clear a refusal after the open is judged.
pub(in crate::application) struct SubscriptionRefusalInputs {
    pub(in crate::application) common: CommonRefusalInputs,
    /// This node's local application progress.
    pub(in crate::application) local_progress: watch::Receiver<ApplicationProgress>,
}

/// Resolves at the first change of `publication` after it was subscribed to, or never when its
/// publisher is gone, which happens only with its node.
async fn changed<T>(publication: &mut watch::Receiver<T>) {
    if publication.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

impl CommonRefusalInputs {
    /// Resolves once `sources` says this node is ready, at once when it is now.
    async fn node_ready(mut self, sources: &impl RefusalSources) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if sources.node_ready() {
                return;
            }
            nervix_primitives::select! {
                () = changed(&mut self.admitted) => {}
                () = changed(&mut self.initialized) => {}
                () = changed(&mut self.applied) => {}
            }
        }
    }

    /// Resolves at the first committed schedule change since the open was judged.
    async fn schedule_changed(mut self) {
        changed(&mut self.schedule).await;
    }
}

impl EndpointRefusalInputs {
    /// Resolves once `cause` has passed.
    pub(in crate::application) async fn passed(
        mut self,
        cause: EndpointRefusalCause,
        sources: impl RefusalSources,
    ) {
        match cause {
            EndpointRefusalCause::NodeNotReady => self.common.node_ready(&sources).await,
            EndpointRefusalCause::Schedule => self.common.schedule_changed().await,
            EndpointRefusalCause::SessionCapacity => changed(&mut self.released).await,
            EndpointRefusalCause::EndpointNotExecuting { owner, endpoint } => {
                let executing = sources.endpoint_executing(owner.clone(), endpoint);
                let left = sources.owner_left(owner);
                nervix_primitives::select! {
                    () = self.common.schedule_changed() => {}
                    () = executing => {}
                    () = left => {}
                }
            }
            EndpointRefusalCause::LinkFailed {
                owner,
                endpoint,
                link,
            } => {
                let executing = sources.endpoint_executing(owner.clone(), endpoint);
                let left = sources.owner_left(owner);
                nervix_primitives::select! {
                    () = self.common.schedule_changed() => {}
                    () = link.reconnected() => {}
                    () = executing => {}
                    () = left => {}
                }
            }
        }
    }
}

impl SubscriptionRefusalInputs {
    /// Resolves once `cause` has passed.
    pub(in crate::application) async fn passed(
        mut self,
        cause: SubscriptionRefusalCause,
        sources: impl RefusalSources,
    ) {
        match cause {
            SubscriptionRefusalCause::NodeNotReady => self.common.node_ready(&sources).await,
            SubscriptionRefusalCause::Schedule => self.common.schedule_changed().await,
            SubscriptionRefusalCause::Passed => {}
            SubscriptionRefusalCause::LocalInstallation => {
                changed(&mut self.local_progress).await;
            }
            SubscriptionRefusalCause::RuntimeRevision { revision } => {
                sources.runtime_revision_ready(revision).await;
            }
        }
    }
}

/// Where a session's announcements go: its ordered control lane.
pub(in crate::application) trait AnnouncementLane:
    Send + Sync + 'static
{
    /// Resolves once the session has ended.
    fn ended(&self) -> impl Future<Output = ()> + Send;

    /// Queues `available` on the session's ordered control lane, behind everything queued before
    /// it. A session that ended takes nothing.
    fn announce(&self, available: RefusedOpenAvailable) -> impl Future<Output = ()> + Send;
}

/// Which registration a refused open takes.
pub(in crate::application) enum RegisteredOpen {
    Producer,
    Consumer,
    Subscription(SubscriptionName),
}

/// The refused opens one session registered. Cloning it shares them.
#[derive(Clone, Default)]
pub(in crate::application) struct RefusedOpens {
    inner: Arc<RefusedOpensInner>,
}

#[derive(Default)]
struct RefusedOpensInner {
    producers: AtomicUsize,
    consumers: AtomicUsize,
    /// The one registration of each subscription name.
    subscriptions: DashMap<SubscriptionName, NamedRegistration, RandomState>,
    next_registration: AtomicU64,
}

struct NamedRegistration {
    registration: u64,
    withdrawn: CancellationToken,
}

/// A registered refusal. Dropping it releases its place in its session's bound.
pub(in crate::application) struct Registration {
    opens: RefusedOpens,
    slot: RegistrationSlot,
    withdrawn: CancellationToken,
}

enum RegistrationSlot {
    Producer,
    Consumer,
    Subscription {
        name: SubscriptionName,
        registration: u64,
    },
}

/// Takes a place in `count` while it holds fewer than `bound`.
fn take_place(count: &AtomicUsize, bound: usize) -> bool {
    let mut held = count.load(Ordering::Acquire);
    loop {
        if held >= bound {
            return false;
        }
        let taken = held
            .checked_add(1)
            .verified("the count is below its bound, checked above");
        match count.compare_exchange_weak(held, taken, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(current) => held = current,
        }
    }
}

/// Returns the place a registration took in `count`.
fn release_place(count: &AtomicUsize) {
    let released = count.fetch_sub(1, Ordering::AcqRel);
    // The count only falls below one by a release no registration took.
    assert!(
        released > 0,
        "a registration releases the place it took, once"
    );
}

impl RefusedOpens {
    /// Registers a refused `open` that will be announced as `available` once `passed` resolves, or
    /// `None` when the session holds as many registrations of its kind as it may.
    pub(in crate::application) fn register(
        &self,
        open: RegisteredOpen,
        available: RefusedOpenAvailable,
        passed: BoxFuture<'static, ()>,
    ) -> Option<RefusalWatch> {
        let inner = &self.inner;
        let withdrawn = CancellationToken::new();
        let slot = match open {
            RegisteredOpen::Producer => {
                if !take_place(&inner.producers, MAX_CLIENT_PRODUCERS_PER_SESSION) {
                    return None;
                }
                RegistrationSlot::Producer
            }
            RegisteredOpen::Consumer => {
                if !take_place(&inner.consumers, MAX_CLIENT_CONSUMERS_PER_SESSION) {
                    return None;
                }
                RegistrationSlot::Consumer
            }
            RegisteredOpen::Subscription(name) => {
                let registration = inner.next_registration.fetch_add(1, Ordering::Relaxed);
                let replaced = inner.subscriptions.insert(
                    name.clone(),
                    NamedRegistration {
                        registration,
                        withdrawn: withdrawn.clone(),
                    },
                );
                if let Some(replaced) = replaced {
                    replaced.withdrawn.cancel();
                }
                RegistrationSlot::Subscription { name, registration }
            }
        };
        Some(RefusalWatch {
            registration: Registration {
                opens: self.clone(),
                slot,
                withdrawn,
            },
            available,
            passed,
        })
    }

    /// Ends the registration of subscription `name`, which the session has just opened.
    pub(in crate::application) fn end_subscription(&self, name: &SubscriptionName) {
        if let Some((_, registered)) = self.inner.subscriptions.remove(name) {
            registered.withdrawn.cancel();
        }
    }

    /// How many registrations of `kind` the session holds.
    #[cfg(test)]
    pub(in crate::application) fn registered(
        &self,
        kind: nervix_client_wire::RefusedOpenKind,
    ) -> usize {
        match kind {
            nervix_client_wire::RefusedOpenKind::Producer => {
                self.inner.producers.load(Ordering::Acquire)
            }
            nervix_client_wire::RefusedOpenKind::Consumer => {
                self.inner.consumers.load(Ordering::Acquire)
            }
            nervix_client_wire::RefusedOpenKind::Subscription => self.inner.subscriptions.len(),
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let inner = &self.opens.inner;
        match &self.slot {
            RegistrationSlot::Producer => release_place(&inner.producers),
            RegistrationSlot::Consumer => release_place(&inner.consumers),
            RegistrationSlot::Subscription { name, registration } => {
                inner
                    .subscriptions
                    .remove_if(name, |_, current| current.registration == *registration);
            }
        }
    }
}

/// A registered refusal and what its announcement waits for, until the refusal is queued.
pub(in crate::application) struct RefusalWatch {
    registration: Registration,
    available: RefusedOpenAvailable,
    passed: BoxFuture<'static, ()>,
}

impl RefusalWatch {
    /// What a refusal with `watch` says its client waits for.
    pub(in crate::application) fn recovery(watch: Option<&Self>) -> RefusalRecovery {
        match watch {
            Some(_) => RefusalRecovery::Announced,
            None => RefusalRecovery::Retry,
        }
    }

    /// Waits for the refusal's cause to pass, then queues its announcement on `lane` once. Run it
    /// only once the refusal it names is queued on the same lane. It ends without announcing when
    /// the session ends or its registration is replaced or ended first.
    pub(in crate::application) async fn announce(self, lane: impl AnnouncementLane) {
        let Self {
            registration,
            available,
            passed,
        } = self;
        let announce = nervix_primitives::select! {
            biased;
            () = lane.ended() => false,
            () = registration.withdrawn.cancelled() => false,
            () = passed => true,
        };
        if announce {
            lane.announce(available).await;
        }
        drop(registration);
    }
}

impl RefusalSources for SessionServiceImpl {
    fn node_ready(&self) -> bool {
        self.inner.runtime_admission.is_admitted() && self.available_cluster_parameters().is_ok()
    }

    fn endpoint_executing(
        &self,
        owner: ClusterNodeName,
        endpoint: ClientEndpoint,
    ) -> impl Future<Output = ()> + Send + 'static {
        let availability = self.inner.client_endpoint_availability.clone();
        async move { availability.executing(&owner, endpoint).await }
    }

    fn owner_left(&self, owner: ClusterNodeName) -> impl Future<Output = ()> + Send + 'static {
        let interconnect = self.inner.interconnect.clone();
        async move { interconnect.target_left(&owner).await }
    }

    fn runtime_revision_ready(&self, revision: u64) -> impl Future<Output = ()> + Send {
        self.barrier_node()
            .wait_until_runtime_revision_ready(revision)
    }
}

impl SessionServiceImpl {
    /// The publications every refusal cause reads, subscribed to now.
    fn common_refusal_inputs(&self) -> CommonRefusalInputs {
        CommonRefusalInputs {
            schedule: self.inner.consensus.subscribe_schedule(),
            admitted: self.inner.runtime_admission.subscribe_admitted(),
            initialized: self.inner.initialization.subscribe(),
            applied: self.inner.consensus.subscribe_applied(),
        }
    }
}

impl AnnouncementLane for Arc<SessionShared> {
    fn ended(&self) -> impl Future<Output = ()> + Send {
        SessionShared::ended(self)
    }

    async fn announce(&self, available: RefusedOpenAvailable) {
        let frame = match available.encode(self.limits()) {
            Ok(frame) => frame,
            Err(error) => {
                warn!(
                    error = %format_args!("{error:#}"),
                    "a refused open's announcement does not fit a session frame"
                );
                return;
            }
        };
        if self.send_frame(frame).await.is_err() {
            debug!(
                request_id = %available.request_id,
                "the session ended before a refused open's announcement was queued"
            );
        }
    }
}

impl SessionShared {
    /// The inputs a refused producer or consumer open's causes read, with `released` the
    /// session's releases of that kind's room, subscribed to now.
    pub(super) fn endpoint_refusal_inputs(
        &self,
        released: watch::Receiver<()>,
    ) -> EndpointRefusalInputs {
        EndpointRefusalInputs {
            common: self.service.common_refusal_inputs(),
            released,
        }
    }

    /// The inputs a refused subscription's causes read, subscribed to now.
    pub(super) fn subscription_refusal_inputs(&self) -> SubscriptionRefusalInputs {
        SubscriptionRefusalInputs {
            common: self.service.common_refusal_inputs(),
            local_progress: self.service.inner.application_progress.subscribe_local(),
        }
    }

    /// Answers a refused open with `body`, whose recovery says whether `watch` registered it, and
    /// starts the wait for its announcement once the refusal is queued.
    pub(super) async fn finish_refused(
        shared: &Arc<Self>,
        request_id: RequestId,
        body: ReplyBody,
        watch: Option<RefusalWatch>,
    ) -> QueuedReply {
        let queued = shared.finish_with(request_id, body).await;
        if let QueuedReply::Reply = queued
            && let Some(watch) = watch
        {
            shared
                .service
                .inner
                .service_tasks
                .spawn(watch.announce(shared.clone()));
        }
        queued
    }
}

#[cfg(test)]
#[path = "refused_opens_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the production refusal registrations against their causes and sessions"
    )
)]
#[path = "refused_opens_shuttle_tests.rs"]
mod shuttle_tests;
