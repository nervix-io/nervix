//! The session subscribers of one relay and the definition they were attached under.
//!
//! Layer: data plane.
//!
//! - **Owns.** The list of session subscribers one relay hands its batches to, the row definition
//!   they were attached under, and ending every subscriber before a batch of any other definition
//!   can reach it.
//! - **Depends on.** The inbox each session reads, compiled schemas, and the resolved parametrization
//!   the vocabulary describes.
//! - **Must not know.** Sessions, clients, the wire encoding of rows, or why a relay was redefined.
//!
//! A subscriber announces the rows it delivers once, when it opens, and reads every later batch
//! positionally against that announcement. The subscribers outlive rebuilds, so without a fence
//! a relay redeclared with other fields, another parametrization, or a field that became sensitive would
//! hand its new batches to subscribers that describe and redact them by the old definition.
//! Declaring a different definition, or withdrawing the relay, therefore closes every subscriber
//! first; each drains what it already received and then sees its receiver end.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::{publication::Guard, sync::atomic::fence};

use super::{relay_readers::SessionInbox, *};

/// What the rows a subscriber announces depend on: the relay's payload fields with their types,
/// nullability and sensitivity, and its parametrization with the fields of its branch key.
#[derive(Debug, Clone)]
pub(crate) struct RelaySubscriptionDefinition {
    payload: Arc<CompiledSchema>,
    parametrization: ResolvedParametrization,
}

impl RelaySubscriptionDefinition {
    pub(crate) fn new(
        payload: Arc<CompiledSchema>,
        parametrization: ResolvedParametrization,
    ) -> Self {
        Self {
            payload,
            parametrization,
        }
    }

    /// The parametrizer whose branches the relay carries, or `None` for an unparametrized relay.
    pub(in crate::runtime) fn parametrizer(&self) -> Option<&ParametrizerName> {
        self.parametrization.parametrizer()
    }
}

/// Subscribers read rows and their branch keys, which are the same under any partition count, so
/// a change of the count leaves the definition they attached to unchanged.
impl PartialEq for RelaySubscriptionDefinition {
    fn eq(&self, other: &Self) -> bool {
        *self.payload == *other.payload && self.parametrization.same_key_as(&other.parametrization)
    }
}

/// Why a subscriber could not attach to a relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RelaySubscriptionRefusal {
    /// This node does not declare the relay.
    NotDeclared,
    /// The relay is declared with a different definition than the subscriber describes, or it was
    /// redeclared while the subscriber attached.
    Redefined,
}

/// The session subscribers of one relay.
#[derive(Debug)]
pub(in crate::runtime) struct RelaySubscriptions {
    attached: Arc<AttachedSessions>,
    /// The definition every current subscriber was attached under. `None` while this node does
    /// not declare the relay, when no subscriber can attach.
    definition: ArcSwapOption<RelaySubscriptionDefinition>,
    /// Advances each time the definition changes, before the subscribers attached under the
    /// previous one are closed.
    ///
    /// An attachment reads it before it checks the definition and again after it registers. A
    /// change and an attachment each put a sequentially consistent fence between their own write
    /// and the read of the other's, so at least one of them observes the other: either the change
    /// closes the new receiver, or the attachment sees the epoch move and gives the receiver back.
    epoch: AtomicU64,
}

impl RelaySubscriptions {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            attached: Arc::new(AttachedSessions {
                list: ArcSwap::from_pointee(BTreeMap::new()),
            }),
            definition: ArcSwapOption::empty(),
            epoch: AtomicU64::new(0),
        }
    }

    /// Attaches a subscriber that describes the relay by `expected`.
    pub(in crate::runtime) fn attach(
        &self,
        expected: &RelaySubscriptionDefinition,
    ) -> Result<RelaySubscriptionReceiver, RelaySubscriptionRefusal> {
        let epoch = self.epoch.load(Ordering::SeqCst);
        let declared = self.definition.load();
        let Some(declared) = declared.as_deref() else {
            return Err(RelaySubscriptionRefusal::NotDeclared);
        };
        if declared != expected {
            return Err(RelaySubscriptionRefusal::Redefined);
        }
        let receiver = AttachedSessions::attach(&self.attached);
        fence(Ordering::SeqCst);
        if self.epoch.load(Ordering::SeqCst) != epoch {
            return Err(RelaySubscriptionRefusal::Redefined);
        }
        Ok(receiver)
    }

    /// Declares the definition the relay executes with on this node. A definition that differs
    /// from the one the current subscribers were attached under closes all of them.
    pub(in crate::runtime) fn declare(&self, definition: RelaySubscriptionDefinition) {
        let declared = self.definition.load();
        if declared.as_deref() == Some(&definition) {
            return;
        }
        self.definition.store(Some(StdArc::new(definition)));
        self.close_attached();
    }

    /// Records that this node no longer declares the relay, and closes every subscriber.
    pub(in crate::runtime) fn withdraw(&self) {
        if self.definition.load().is_none() {
            return;
        }
        self.definition.store(None);
        self.close_attached();
    }

    #[allow(deprecated)] // until try_update is stabilized
    fn close_attached(&self) {
        #[allow(deprecated)] // until try_update is stabilized
        self.epoch
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |epoch| {
                epoch.checked_add(1)
            })
            .assured("a relay is not redeclared 2^64 times on one node");
        fence(Ordering::SeqCst);
        for session in self.attached.list.swap(StdArc::default()).values() {
            session.end();
        }
    }

    /// The inboxes of the sessions attached now. Whoever stores a batch hands it to each of them. A
    /// session that ended meanwhile takes nothing more.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each stored batch goes to the sessions attached when it is stored"
        )
    )]
    pub(super) fn sessions(&self) -> Guard<StdArc<SessionList>> {
        self.attached.list.load()
    }

    /// Attaches a subscriber whatever this node declares, for tests of what a relay hands out.
    #[cfg(test)]
    pub(in crate::runtime) fn attach_undeclared(&self) -> RelaySubscriptionReceiver {
        AttachedSessions::attach(&self.attached)
    }
}

/// The inbox of each session attached to one relay, under the number it was attached with.
pub(super) type SessionList = BTreeMap<u64, Arc<SessionInbox>>;

/// The sessions attached to one relay. Attaching and leaving replace the list, so storing a batch
/// reads it without a lock.
#[derive(Debug)]
struct AttachedSessions {
    list: ArcSwap<SessionList>,
}

impl AttachedSessions {
    fn attach(attached: &Arc<Self>) -> RelaySubscriptionReceiver {
        let inbox = SessionInbox::new();
        let before = attached.list.rcu(|current| {
            let mut next = SessionList::clone(current);
            next.insert(Self::number_after(current), inbox.clone());
            next
        });
        RelaySubscriptionReceiver {
            attached: attached.clone(),
            number: Self::number_after(&before),
            inbox,
        }
    }

    /// The number of the session that attaches next to those of `list`.
    fn number_after(list: &SessionList) -> u64 {
        match list.last_key_value() {
            Some((last, _)) => last
                .checked_add(1)
                .assured("a relay does not get 2^64 subscribers on one node"),
            None => 0,
        }
    }

    /// Takes the session `number` out, unless the relay closed it before and `inbox` left the list
    /// with that. Another session may have the number since.
    fn detach(&self, number: u64, inbox: &Arc<SessionInbox>) {
        self.list.rcu(|current| {
            let mut next = SessionList::clone(current);
            if let Some(attached) = next.get(&number)
                && Arc::ptr_eq(attached, inbox)
            {
                next.remove(&number);
            }
            next
        });
    }
}

/// What a session's subscription reads from its relay.
#[derive(Debug)]
pub(crate) enum SubscribedBatch {
    /// A batch of a branch that goes on. The branch holds its next batch back until the session
    /// took this one.
    Due(RelayRecordBatch),
    /// A batch whose branch ended before the session took it. Nothing waits for it, so the session
    /// gets the rows it has room for now, and learns how many it did not get.
    Offered(RelayRecordBatch),
}

/// One session subscription's end of a relay. Dropping it detaches the subscription, and what it
/// has not read then holds nothing back.
#[derive(Debug)]
pub(crate) struct RelaySubscriptionReceiver {
    attached: Arc<AttachedSessions>,
    number: u64,
    inbox: Arc<SessionInbox>,
}

impl RelaySubscriptionReceiver {
    /// The next batch for the session, or nothing once the relay closed the subscription and
    /// everything handed to it before was read.
    pub(crate) async fn next(&mut self) -> Option<SubscribedBatch> {
        nervix_primitives::task::consume_budget().await;
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }

    /// The next batch whose branch ended before the session took it, for a session that waits for
    /// room meanwhile. Nothing comes any more once the relay closed the subscription.
    pub(crate) async fn next_offered(&mut self) -> Option<RelayRecordBatch> {
        nervix_primitives::task::consume_budget().await;
        std::future::poll_fn(|cx| self.inbox.poll_offered(cx)).await
    }

    fn poll_next(
        &mut self,
        cx: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<SubscribedBatch>> {
        use std::task::Poll;

        // What was offered came to the session before anything a later lifetime of the same branch
        // hands it.
        let offers_ended = match self.inbox.poll_offered(cx) {
            Poll::Ready(Some(batch)) => return Poll::Ready(Some(SubscribedBatch::Offered(batch))),
            Poll::Ready(None) => true,
            Poll::Pending => false,
        };
        match self.inbox.poll_unread(cx) {
            Poll::Ready(Some(batch)) => Poll::Ready(Some(SubscribedBatch::Due(batch))),
            Poll::Ready(None) if offers_ended => Poll::Ready(None),
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }

    /// The next batch, whichever way it comes.
    #[cfg(test)]
    pub(crate) async fn recv(&mut self) -> Option<RelayRecordBatch> {
        match self.next().await? {
            SubscribedBatch::Due(batch) | SubscribedBatch::Offered(batch) => Some(batch),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn try_recv(&mut self) -> RelayTryRecv<RelayRecordBatch> {
        let cx = std::task::Context::from_waker(std::task::Waker::noop());
        match self.poll_next(&cx) {
            std::task::Poll::Ready(Some(
                SubscribedBatch::Due(batch) | SubscribedBatch::Offered(batch),
            )) => RelayTryRecv::Batch(batch),
            std::task::Poll::Ready(None) => RelayTryRecv::Closed,
            std::task::Poll::Pending => RelayTryRecv::Empty,
        }
    }

    /// The batches of branches that go on which the session has not read.
    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.inbox.len()
    }
}

impl Drop for RelaySubscriptionReceiver {
    fn drop(&mut self) {
        self.attached.detach(self.number, &self.inbox);
        self.inbox.abandon();
    }
}

/// A relay that only sessions read, for tests of what a session does with the batches it gets.
#[cfg(test)]
pub(crate) struct SessionsOnlyRelay {
    subscriptions: RelaySubscriptions,
    places: nervix_relay_channel::Places,
}

#[cfg(test)]
impl SessionsOnlyRelay {
    /// A relay with one place, as one without a `CAPACITY` has it.
    pub(crate) fn new() -> Self {
        Self {
            subscriptions: RelaySubscriptions::new(),
            places: nervix_relay_channel::Places::new(NonZeroUsize::MIN),
        }
    }

    pub(crate) fn subscribe(&self) -> RelaySubscriptionReceiver {
        self.subscriptions.attach_undeclared()
    }

    /// Hands `batch` to every session once each took the one before it, and says whether there was
    /// a session.
    pub(crate) async fn publish(&self, batch: RelayRecordBatch) -> bool {
        let place = self
            .places
            .take()
            .await
            .assured("nothing closes the place of a relay a test holds")
            .occupy();
        let sessions = self.subscriptions.sessions();
        tests::hand_over(&sessions, batch, Some(place));
        !sessions.is_empty()
    }

    /// Offers `batch` to every session, as the relay does once the branch of the batch ended.
    pub(crate) fn offer(&self, batch: &RelayRecordBatch) {
        for session in self.subscriptions.sessions().values() {
            session.offer(batch.detached());
        }
    }

    /// How many offered batches some session has not looked at.
    pub(crate) fn unseen_offers(&self) -> usize {
        let mut unseen = 0_usize;
        for session in self.subscriptions.sessions().values() {
            unseen = unseen
                .checked_add(session.offered_len())
                .assured("a test offers a handful of batches");
        }
        unseen
    }

    /// How many senders wait for the place.
    pub(crate) fn waiting_senders(&self) -> usize {
        self.places.usage().waiting
    }

    pub(crate) fn sessions(&self) -> usize {
        self.subscriptions.sessions().len()
    }
}

#[cfg(test)]
impl Drop for SessionsOnlyRelay {
    fn drop(&mut self) {
        self.subscriptions.close_attached();
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{CreateSchema, SchemaField};
    use nervix_relay_channel::Place;

    use super::*;
    use crate::runtime::relay_readers::StoredBatch;

    /// Hands `batch` to every one of `sessions`, as the part that stores it does.
    pub(super) fn hand_over(sessions: &SessionList, batch: RelayRecordBatch, place: Option<Place>) {
        let stored = StoredBatch::new(batch, None);
        for session in sessions.values() {
            SessionInbox::hand_over(session, stored.clone(), place.clone());
        }
    }

    fn publish(subscriptions: &RelaySubscriptions, batch: RelayRecordBatch) {
        hand_over(&subscriptions.sessions(), batch, None);
    }

    pub(super) fn definition(sensitive: bool) -> RelaySubscriptionDefinition {
        let schema = CreateSchema {
            labels: Default::default(),
            name: named("event"),
            fields: vec![SchemaField {
                name: named("secret"),
                ty: ParseAsType::String,
                optional: false,
                sensitive,
            }],
        };
        RelaySubscriptionDefinition::new(
            Arc::new(compile_schema(&schema)),
            ResolvedParametrization::unparametrized(),
        )
    }

    fn batch(value: &str) -> RelayRecordBatch {
        let schema = test_schema(&[("secret", ParseAsType::String)]);
        RelayRecordBatch::single(
            schema,
            None,
            test_runtime_row([(
                "secret".to_string(),
                RuntimeValue::String(value.to_string()),
            )]),
            AckSet::empty(),
        )
        .assured("a one-field test row matches its one-field test schema")
    }

    #[nervix_primitives::test]
    async fn a_subscriber_attaches_only_under_the_declared_definition() {
        let subscriptions = RelaySubscriptions::new();
        assert_eq!(
            subscriptions.attach(&definition(false)).err(),
            Some(RelaySubscriptionRefusal::NotDeclared)
        );

        subscriptions.declare(definition(false));
        assert_eq!(
            subscriptions.attach(&definition(true)).err(),
            Some(RelaySubscriptionRefusal::Redefined),
            "a subscriber describing the field as public cannot attach once it is sensitive"
        );
        let mut attached = subscriptions
            .attach(&definition(false))
            .assured("the subscriber describes the declared definition");
        publish(&subscriptions, batch("first"));
        assert!(attached.recv().await.is_some());
    }

    #[nervix_primitives::test]
    async fn redeclaring_the_same_definition_keeps_subscribers_attached() {
        let subscriptions = RelaySubscriptions::new();
        subscriptions.declare(definition(false));
        let mut attached = subscriptions
            .attach(&definition(false))
            .assured("the subscriber describes the declared definition");

        subscriptions.declare(definition(false));
        publish(&subscriptions, batch("after a rebuild"));
        assert!(
            attached.recv().await.is_some(),
            "a rebuild that keeps the definition keeps its subscribers"
        );
    }

    #[nervix_primitives::test]
    async fn a_new_definition_closes_subscribers_before_its_first_batch() {
        let subscriptions = RelaySubscriptions::new();
        subscriptions.declare(definition(false));
        let mut attached = subscriptions
            .attach(&definition(false))
            .assured("the subscriber describes the declared definition");
        publish(&subscriptions, batch("public"));

        subscriptions.declare(definition(true));
        publish(&subscriptions, batch("secret"));
        assert!(
            attached.recv().await.is_some(),
            "a subscriber drains what it received under its own definition"
        );
        assert!(
            attached.recv().await.is_none(),
            "no batch of the new definition reaches a subscriber attached under the old one"
        );
        assert_eq!(
            subscriptions.attach(&definition(false)).err(),
            Some(RelaySubscriptionRefusal::Redefined)
        );
    }

    #[nervix_primitives::test]
    async fn withdrawing_the_relay_closes_its_subscribers() {
        let subscriptions = RelaySubscriptions::new();
        subscriptions.declare(definition(false));
        let mut attached = subscriptions
            .attach(&definition(false))
            .assured("the subscriber describes the declared definition");

        subscriptions.withdraw();
        assert!(attached.recv().await.is_none());
        assert_eq!(
            subscriptions.attach(&definition(false)).err(),
            Some(RelaySubscriptionRefusal::NotDeclared)
        );
        subscriptions.withdraw();
    }

    #[nervix_primitives::test]
    async fn a_batch_of_a_branch_that_ended_comes_ahead_and_holds_no_place() {
        let relay = SessionsOnlyRelay::new();
        let mut subscribed = relay.subscribe();
        assert!(relay.publish(batch("due")).await);
        relay.offer(&batch("offered"));

        assert!(
            matches!(subscribed.next().await, Some(SubscribedBatch::Offered(_))),
            "nothing waits for the batch of a branch that ended, so the session hears of it first"
        );
        assert_eq!(subscribed.pending_len(), 1);
        assert!(matches!(
            subscribed.next().await,
            Some(SubscribedBatch::Due(_))
        ));
        assert!(
            relay.publish(batch("next")).await,
            "the session freed the place"
        );
    }

    #[nervix_primitives::test]
    async fn a_session_that_leaves_frees_the_place_it_held() {
        let relay = SessionsOnlyRelay::new();
        let subscribed = relay.subscribe();
        assert!(relay.publish(batch("unread")).await);
        drop(subscribed);
        assert_eq!(relay.sessions(), 0);
        assert!(
            !relay.publish(batch("nobody")).await,
            "the place is free, and nobody is left to read"
        );
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests {
    use meticulous::ResultExt as _;
    use nervix_model_harness::shuttle::check_random_and_pct;
    use nervix_primitives::sync::Arc;

    use super::{RelaySubscriptions, RelayTryRecv, tests::definition};

    /// A subscriber attaches while the relay is redeclared with a field that became sensitive. The
    /// attachment is refused, or it attached under the definition the redeclaration replaced and
    /// the redeclaration closes its receiver: a subscriber that describes rows by the replaced
    /// definition never receives a batch of the new one.
    #[test]
    fn shuttle_an_attachment_racing_a_redefinition_is_refused_or_closed_by_it() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let subscriptions = Arc::new(RelaySubscriptions::new());
                subscriptions.declare(definition(false));
                let attaching_subscriptions = Arc::clone(&subscriptions);
                let attaching = nervix_primitives::task::spawn(async move {
                    attaching_subscriptions.attach(&definition(false))
                });
                subscriptions.declare(definition(true));
                let attached = attaching
                    .await
                    .assured("the attaching side only attaches one subscriber");
                if let Ok(mut receiver) = attached {
                    assert!(
                        matches!(receiver.try_recv(), RelayTryRecv::Closed),
                        "a subscriber attached under a replaced definition outlived its \
                         replacement"
                    );
                }
            });
        });
    }
}
