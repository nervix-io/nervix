//! The exchanges one node keeps open for its completion barriers: one with the leader it observes
//! for that leader's view, and one with each node whose record its barriers follow.
//!
//! Layer: control plane.
//!
//! - **Owns.** Which exchanges are open, shared by every barrier of the node: at most one view
//!   exchange with the observed leader and one record exchange with each other node, whatever the
//!   number of waiting barriers. Each exchange names what its node holds, is answered once that
//!   changes, and is sent again after every answer. What the exchanges learned is one publication
//!   every barrier of the node reads.
//! - **Depends on.** The leadership this node observes, and the typed progress requests the
//!   transport sends again when the link to their member returns.
//! - **Must not know.** What a barrier waits for, which revision or phase completes it, or its
//!   deadline.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{LeaderTenure, Observer};
use nervix_interconnect::{
    ApplicationCompletionPeersRequest, ApplicationCompletionPeersResponse, ApplicationProgress,
    ApplicationRevisionRequest, InterconnectRequest, RequestError, RetryEnd, Transport,
};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::{
    sync::{Arc, CancellationToken, watch},
    task::AbortOnDropHandle,
};
use nervix_recovery::Discarded as _;
use tracing::error;

use super::observation::{LeadershipWatch as _, ObservedLeadership};

/// Why an exchange ended without an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum ExchangeEnd {
    /// The member left the cluster, or the run the exchange addressed ended: no later send reaches
    /// the incarnation it followed.
    MemberGone,
    /// This node's transport stopped.
    Stopped,
    /// A failure every later send meets the same way: a defect, which the exchange reported.
    Defect,
}

impl ExchangeEnd {
    /// What ends an exchange whose retries ended on `error`, reporting a defect where it happens.
    pub(in crate::application) fn after(
        error: &Report<RequestError>,
        exchange: &'static str,
    ) -> Self {
        match RetryEnd::of(error) {
            Some(RetryEnd::MemberLeft | RetryEnd::RunEnded) => Self::MemberGone,
            Some(RetryEnd::TransportStopped | RetryEnd::CallerStopped) => Self::Stopped,
            Some(RetryEnd::DeadlinePassed | RetryEnd::Unavoidable) | None => {
                error!(
                    exchange,
                    error = %format_args!("{error:#}"),
                    "a completion exchange met a failure no later send avoids"
                );
                Self::Defect
            }
        }
    }
}

/// How a node's completion exchanges reach other nodes, and the leadership they address.
pub(in crate::application) trait CompletionWire:
    Clone + Send + Sync + 'static
{
    /// The leadership this node observes.
    type Leadership: ObservedLeadership + 'static;

    /// The leadership this node observes.
    fn leadership(&self) -> &Self::Leadership;

    /// The incarnation this node runs.
    fn local_identity(&self) -> &ClusterNodeIdentity;

    /// Asks the leader of `tenure` for its view once that view differs from `held`, or for nothing
    /// once it observes that it does not lead that tenure. A request that fails on the way is sent
    /// again when the link to the leader returns.
    fn view(
        &self,
        tenure: &LeaderTenure,
        held: Option<ApplicationCompletionPeersResponse>,
    ) -> impl Future<Output = Result<Option<ApplicationCompletionPeersResponse>, ExchangeEnd>> + Send;

    /// Asks `node` for the record of the incarnation it runs once that record differs from
    /// `held`. A request that fails on the way is sent again when the link to `node` returns.
    fn record(
        &self,
        node: &ClusterNodeName,
        held: Option<ApplicationProgress>,
    ) -> impl Future<Output = Result<ApplicationProgress, ExchangeEnd>> + Send;
}

/// The completion exchanges of a node over its transport, addressed by the leadership its
/// consensus observes.
#[derive(Clone)]
pub(in crate::application) struct TransportWire {
    interconnect: Transport,
    consensus: Observer,
    identity: ClusterNodeIdentity,
}

impl TransportWire {
    pub(in crate::application) fn new(
        interconnect: Transport,
        consensus: Observer,
        identity: ClusterNodeIdentity,
    ) -> Self {
        Self {
            interconnect,
            consensus,
            identity,
        }
    }
}

impl CompletionWire for TransportWire {
    type Leadership = Observer;

    fn leadership(&self) -> &Observer {
        &self.consensus
    }

    fn local_identity(&self) -> &ClusterNodeIdentity {
        &self.identity
    }

    async fn view(
        &self,
        tenure: &LeaderTenure,
        held: Option<ApplicationCompletionPeersResponse>,
    ) -> Result<Option<ApplicationCompletionPeersResponse>, ExchangeEnd> {
        let leader = tenure.leader_id();
        request_completion_peer::<ApplicationCompletionPeersRequest, _, _, _>(
            &self.interconnect,
            leader,
            || {
                self.interconnect.request(
                    leader,
                    ApplicationCompletionPeersRequest {
                        term: tenure.term(),
                        held: held.clone(),
                    },
                )
            },
        )
        .await
        .map_err(|error| ExchangeEnd::after(&error, "leader view"))
    }

    async fn record(
        &self,
        node: &ClusterNodeName,
        held: Option<ApplicationProgress>,
    ) -> Result<ApplicationProgress, ExchangeEnd> {
        request_completion_peer::<ApplicationRevisionRequest, _, _, _>(
            &self.interconnect,
            node,
            || {
                self.interconnect
                    .request(node, ApplicationRevisionRequest { held: held.clone() })
            },
        )
        .await
        .map_err(|error| ExchangeEnd::after(&error, "incarnation record"))
    }
}

/// The transport can withdraw a peer before a still-current leader or followed incarnation
/// returns to its live set. The owner of the view, record or report cancels the wait when it stops
/// following that participant or tenure.
pub(super) async fn request_completion_peer<M, T, F, Fut>(
    interconnect: &Transport,
    node: &ClusterNodeName,
    mut attempt: F,
) -> Result<T, Report<RequestError>>
where
    M: InterconnectRequest,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Report<RequestError>>>,
{
    let mut link = interconnect.link(node);
    loop {
        nervix_primitives::task::consume_budget().await;
        let answer = interconnect
            .retry::<M>(node)
            .until_answered_on(&mut link, &mut attempt)
            .await;
        match answer {
            Err(error) if RetryEnd::of(&error) == Some(RetryEnd::MemberLeft) => {
                interconnect.target_returned(node).await;
            }
            answer => return answer,
        }
    }
}

/// What a node's barriers want followed. Barriers write it, the exchanges' owner reads it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Wanted {
    /// How many barriers follow the observed leader's view.
    view: usize,
    /// How many barriers follow each incarnation's record.
    records: BTreeMap<ClusterNodeIdentity, usize>,
}

impl Wanted {
    /// The incarnation followed on each node: the newest one any barrier follows there, since an
    /// earlier incarnation of a node that restarted answers nothing again.
    fn followed_per_node(&self) -> BTreeMap<ClusterNodeName, ClusterNodeIdentity> {
        let mut followed = BTreeMap::new();
        for identity in self.records.keys() {
            // Identities order by node, then incarnation, so the last one of a node is its newest.
            followed.insert(identity.node_id().clone(), identity.clone());
        }
        followed
    }

    /// Adds one follower to each of `identities`.
    fn follow(&mut self, identities: &[ClusterNodeIdentity]) {
        for identity in identities {
            let followers = self.records.entry(identity.clone()).or_default();
            *followers = followers
                .checked_add(1)
                .assured("each follower is one waiting barrier, far fewer than usize::MAX");
        }
    }

    /// Takes one follower away from each of `identities`, and forgets an incarnation none follows.
    fn release(&mut self, identities: &[ClusterNodeIdentity]) {
        for identity in identities {
            let Some(followers) = self.records.get_mut(identity) else {
                continue;
            };
            *followers = followers
                .checked_sub(1)
                .verified("a follow releases only the records it registered");
            if *followers == 0 {
                self.records.remove(identity);
            }
        }
    }
}

/// The leader's view a node's view exchange holds, with the tenure it addressed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct FollowedView {
    pub(in crate::application) tenure: LeaderTenure,
    pub(in crate::application) response: ApplicationCompletionPeersResponse,
}

/// What a node's exchanges learned for its barriers.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(in crate::application) struct Followed {
    /// The latest view the leader answered for the tenure the view exchange addressed, absent
    /// until it answers and once the tenure it answered for ends.
    pub(in crate::application) view: Option<FollowedView>,
    /// The newest record each followed incarnation answered.
    pub(in crate::application) records: BTreeMap<ClusterNodeIdentity, ApplicationProgress>,
}

impl Followed {
    /// The view held from the leader of `tenure`, absent when none is held from it.
    fn held_view(&self, tenure: &LeaderTenure) -> Option<ApplicationCompletionPeersResponse> {
        let view = self.view.as_ref()?;
        if &view.tenure != tenure {
            return None;
        }
        Some(view.response.clone())
    }

    /// Forgets the view, answering whether one was held.
    fn forget_view(&mut self) -> bool {
        self.view.take().is_some()
    }

    /// Holds `view`, answering whether it differs from the one held.
    fn hold_view(&mut self, view: FollowedView) -> bool {
        if self.view.as_ref() == Some(&view) {
            return false;
        }
        self.view = Some(view);
        true
    }

    /// Holds `record` for its incarnation, answering whether it differs from the one held.
    fn hold_record(&mut self, record: ApplicationProgress) -> bool {
        if self.records.get(&record.identity) == Some(&record) {
            return false;
        }
        self.records.insert(record.identity.clone(), record);
        true
    }
}

/// The exchanges one node keeps open for its completion barriers, and what they learned.
#[derive(Clone)]
pub(in crate::application) struct CompletionExchanges {
    inner: Arc<ExchangesInner>,
}

struct ExchangesInner {
    wanted: watch::Sender<Wanted>,
    followed: watch::Sender<Followed>,
}

impl CompletionExchanges {
    pub(in crate::application) fn new() -> Self {
        let (wanted, _) = watch::channel(Wanted::default());
        let (followed, _) = watch::channel(Followed::default());
        Self {
            inner: Arc::new(ExchangesInner { wanted, followed }),
        }
    }

    /// One barrier's following: it follows the observed leader's view for as long as it lives, and
    /// the records it names.
    pub(in crate::application) fn follow(&self) -> ExchangeFollow {
        // Subscribed before the barrier registers its interest, so the answer to an exchange that
        // interest opens is never missed.
        let followed = self.inner.followed.subscribe();
        self.inner.wanted.send_modify(|wanted| {
            wanted.view = wanted
                .view
                .checked_add(1)
                .assured("each follow is one waiting barrier, far fewer than usize::MAX");
        });
        ExchangeFollow {
            inner: Arc::clone(&self.inner),
            followed,
            records: BTreeSet::new(),
        }
    }

    /// Keeps open the exchanges this node's barriers want, over `wire`, until `shutdown`. Every
    /// exchange it ends has stopped before it reads what the barriers want again, and every exchange
    /// it opened has stopped before it returns.
    pub(in crate::application) async fn run<W: CompletionWire>(
        &self,
        wire: W,
        shutdown: CancellationToken,
    ) {
        let mut wanted = self.inner.wanted.subscribe();
        let mut open = OpenExchanges::default();
        loop {
            nervix_primitives::task::consume_budget().await;
            let current = wanted.borrow_and_update().clone();
            let ended = open.reconcile(&current, &wire, &self.inner.followed);
            OpenExchanges::stopped(ended).await;
            nervix_primitives::select! {
                _ = shutdown.cancelled() => break,
                changed = wanted.changed() => {
                    changed.assured("the exchanges' owner holds the sender of what barriers want");
                }
            }
        }
        open.end().await;
    }
}

/// The exchanges this node keeps open, each a task its handle ends.
#[derive(Default)]
struct OpenExchanges {
    view: Option<AbortOnDropHandle<()>>,
    /// The exchange with each node, and the incarnation it follows there.
    records: BTreeMap<ClusterNodeName, OpenRecord>,
}

struct OpenRecord {
    identity: ClusterNodeIdentity,
    task: AbortOnDropHandle<()>,
}

impl OpenExchanges {
    /// Opens the exchanges `wanted` names and ends the others, answering the ones it ended for the
    /// owner to await. Ending an exchange aborts its task, whose request is dropped with it, which
    /// resets its stream, so the node that held it unanswered stops waiting on it.
    fn reconcile<W: CompletionWire>(
        &mut self,
        wanted: &Wanted,
        wire: &W,
        followed: &watch::Sender<Followed>,
    ) -> Vec<AbortOnDropHandle<()>> {
        let mut ended = Vec::new();
        if wanted.view == 0 {
            if let Some(view) = self.view.take() {
                view.abort();
                ended.push(view);
                followed.send_if_modified(Followed::forget_view);
            }
        } else if self.view.is_none() {
            let exchange = ViewExchange {
                wire: wire.clone(),
                followed: followed.clone(),
            };
            self.view = Some(AbortOnDropHandle::new(nervix_primitives::task::spawn(
                exchange.run(),
            )));
        }

        let per_node = wanted.followed_per_node();
        let mut unwanted = Vec::new();
        for (node, open) in &self.records {
            if per_node.get(node) != Some(&open.identity) {
                unwanted.push(node.clone());
            }
        }
        for node in unwanted {
            let Some(OpenRecord { identity, task }) = self.records.remove(&node) else {
                continue;
            };
            task.abort();
            ended.push(task);
            followed.send_if_modified(|followed| followed.records.remove(&identity).is_some());
        }
        for (node, identity) in per_node {
            if self.records.contains_key(&node) {
                continue;
            }
            let exchange = RecordExchange {
                wire: wire.clone(),
                identity: identity.clone(),
                followed: followed.clone(),
            };
            let task = AbortOnDropHandle::new(nervix_primitives::task::spawn(exchange.run()));
            self.records.insert(node, OpenRecord { identity, task });
        }
        ended
    }

    /// Ends every exchange and waits until each has stopped, so no request of this node is left
    /// held on another.
    async fn end(self) {
        let Self { view, records } = self;
        let mut tasks = Vec::new();
        tasks.extend(view);
        for open in records.into_values() {
            tasks.push(open.task);
        }
        for task in &tasks {
            task.abort();
        }
        Self::stopped(tasks).await;
    }

    /// Waits until every one of `tasks`, each an exchange already aborted or returned, has stopped
    /// and dropped the request it held.
    async fn stopped(tasks: Vec<AbortOnDropHandle<()>>) {
        for task in tasks {
            nervix_primitives::task::consume_budget().await;
            task.await.discarded(
                "an exchange ended by its owner answers nothing the owner still reads, whether it \
                 stopped at its abort or had already returned",
            );
        }
    }
}

/// The exchange that follows the view of the leader this node observes, while this node does not
/// lead: one request at a time, each naming the view the last one answered, and a new one for each
/// new leader.
struct ViewExchange<W> {
    wire: W,
    followed: watch::Sender<Followed>,
}

impl<W: CompletionWire> ViewExchange<W> {
    async fn run(self) {
        let local = self.wire.local_identity().clone();
        let mut leadership = self.wire.leadership().watch();
        loop {
            nervix_primitives::task::consume_budget().await;
            let tenure = match leadership.tenure() {
                Some(tenure) if tenure.leader_id() != local.node_id() => tenure,
                // No leader is known, or this node leads and reads its own view.
                Some(_) | None => {
                    self.followed.send_if_modified(Followed::forget_view);
                    if !leadership.changed().await {
                        return;
                    }
                    continue;
                }
            };
            let held = self.followed.borrow().held_view(&tenure);
            let answer = nervix_primitives::select! {
                differs = leadership.tenure_differs_from(Some(&tenure)) => {
                    if !differs {
                        return;
                    }
                    // The tenure the request addressed ended: the next leader is asked instead.
                    continue;
                }
                answer = self.wire.view(&tenure, held) => answer,
            };
            match answer {
                Ok(Some(response))
                    if response.leader.node_id() == tenure.leader_id()
                        && response.term == tenure.term() =>
                {
                    self.followed.send_if_modified(|followed| {
                        followed.hold_view(FollowedView { tenure, response })
                    });
                }
                // The node addressed observes that it does not lead the term this node observes, it
                // left, or the exchange met a defect: nothing answers for this tenure until another
                // one is observed.
                Ok(_) | Err(ExchangeEnd::MemberGone | ExchangeEnd::Defect) => {
                    self.followed.send_if_modified(Followed::forget_view);
                    if !leadership.tenure_differs_from(Some(&tenure)).await {
                        return;
                    }
                }
                Err(ExchangeEnd::Stopped) => return,
            }
        }
    }
}

/// The exchange that follows one incarnation's record: one request at a time to its node, each
/// naming the record the last one answered. It ends once the node answers from another incarnation
/// or no later send reaches it, since the incarnation it follows answers nothing again.
struct RecordExchange<W> {
    wire: W,
    identity: ClusterNodeIdentity,
    followed: watch::Sender<Followed>,
}

impl<W: CompletionWire> RecordExchange<W> {
    async fn run(self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let held = self.followed.borrow().records.get(&self.identity).cloned();
            let record = match self.wire.record(self.identity.node_id(), held).await {
                Ok(record) => record,
                Err(ExchangeEnd::MemberGone | ExchangeEnd::Stopped | ExchangeEnd::Defect) => {
                    return;
                }
            };
            if record.identity != self.identity {
                return;
            }
            self.followed
                .send_if_modified(|followed| followed.hold_record(record));
        }
    }
}

/// One barrier's following of its node's exchanges. Dropping it ends the barrier's interest, and
/// an exchange no barrier follows any more ends.
pub(in crate::application) struct ExchangeFollow {
    inner: Arc<ExchangesInner>,
    followed: watch::Receiver<Followed>,
    /// The incarnations whose records this barrier follows.
    records: BTreeSet<ClusterNodeIdentity>,
}

impl ExchangeFollow {
    /// Marks what the exchanges learned seen, and returns it. What they learn after this wakes
    /// [`Self::changed`].
    pub(in crate::application) fn observe(&mut self) -> Followed {
        self.followed.borrow_and_update().clone()
    }

    /// Resolves once the exchanges learned something after the last observation.
    pub(in crate::application) async fn changed(&mut self) {
        self.followed
            .changed()
            .await
            .assured("the follow retains the exchanges, which own the sender");
    }

    /// Follows the records of exactly the incarnations of `pending` other than `local`, the one
    /// this node runs and reads in process.
    pub(in crate::application) fn follow_remote_records(
        &mut self,
        mut pending: BTreeSet<ClusterNodeIdentity>,
        local: &ClusterNodeIdentity,
    ) {
        pending.remove(local);
        self.follow_records(pending);
    }

    /// Follows the records of exactly `identities` for this barrier.
    fn follow_records(&mut self, identities: BTreeSet<ClusterNodeIdentity>) {
        if identities == self.records {
            return;
        }
        let mut added = Vec::new();
        for identity in &identities {
            if !self.records.contains(identity) {
                added.push(identity.clone());
            }
        }
        let mut removed = Vec::new();
        for identity in &self.records {
            if !identities.contains(identity) {
                removed.push(identity.clone());
            }
        }
        self.inner.wanted.send_modify(|wanted| {
            wanted.follow(&added);
            wanted.release(&removed);
        });
        self.records = identities;
    }
}

impl Drop for ExchangeFollow {
    fn drop(&mut self) {
        let mut records = Vec::new();
        records.extend(std::mem::take(&mut self.records));
        self.inner.wanted.send_modify(|wanted| {
            wanted.view = wanted
                .view
                .checked_sub(1)
                .verified("every follow registered its view interest when it was made");
            wanted.release(&records);
        });
    }
}
