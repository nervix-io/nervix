//! How a partition owner's table reaches the nodes that follow it.
//!
//! Layer: data plane.
//!
//! - **Owns.** The owner's side, which brings its own node's view and its followers to its table,
//!   and the follower's side, which takes that news into the one view its node keeps.
//! - **Depends on.** The owner's record of its followers, the partition service and its view, the
//!   stored registry and typed interconnect requests.
//! - **Must not know.** Which branch to create or remove, Plexus text or message payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::future::Future;

use super::{
    followers::{FollowerNews, FollowerTellRefusal},
    *,
};

/// What became of a table that this node read from the partition's owner by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnReading {
    /// This node's view holds it, or a later one of the same owner.
    Followed,
    /// The owner asked this node about branches while it read the table, as one that does not follow
    /// the partition. The table can be older than what the owner said with that.
    Outdated,
    /// This node gave the view up meanwhile.
    GivenUp,
}
impl ParametrizerPartitionService {
    /// Whether this node's view shows the table of `owner`.
    fn shows_table_of(&self, owner: &ParametrizerPartition) -> bool {
        let view = self.view.load();
        view.owner.as_ref() == Some(&self.scheduled_owner) && view.version == owner.table.version
    }

    /// Whether this node's view, and every follower `news` reaches, hold the table of `owner`, so
    /// that an answer of the owner has nobody to wait for. A follower whose node ran no graph when
    /// it was told last needs no table, so none is missing there.
    pub(super) fn table_is_current(
        &self,
        owner: &ParametrizerPartition,
        news: &impl FollowerNews,
    ) -> bool {
        self.shows_table_of(owner) && owner.followers_are_current(news)
    }

    /// Whether the owner's own look at its partition has news to tell. An answer of the owner waits
    /// for no follower whose node ran no graph, so this look finds out whether it runs some by now.
    pub(super) fn owes_news(
        &self,
        owner: &ParametrizerPartition,
        news: &impl FollowerNews,
    ) -> bool {
        !self.table_is_current(owner, news) || owner.reaches_followers_without_graphs(news)
    }

    /// Bring every follower `news` reaches to the table of `owner`, if one may be behind. No
    /// decision calls for it: a follower can be back, or its node can run its first graphs, without
    /// anybody asking the owner for a branch. This node can have counted a branch that enters its
    /// view in one of the `former` views, which are looked up only when somebody is behind.
    ///
    /// The caller holds the owner's lock, as for [`Self::publish_table`].
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a follower that missed a branch-table revision gets the complete table when \
                      it is back, or with the partition's next maintenance tick"
        )
    )]
    pub(super) async fn tell_followers_behind(
        &self,
        owner: &mut ParametrizerPartition,
        former: impl FnOnce() -> FormerViews,
        news: &impl FollowerNews,
    ) -> Result<(), RemoteOperationFailure> {
        if !self.owes_news(owner, news) {
            return Ok(());
        }
        self.publish_table(owner, None, &former(), news).await
    }

    /// Whether every step of a claim that `owner` took is settled, so that the other partition may
    /// rely on it: it is stored, and this node's view and every follower `news` reaches know it.
    ///
    /// No view shows a step that is not stored, which [`Self::publish_table`] sees to, with one
    /// exception: an owner whose registry a later owner's keeps out of the store goes on telling its
    /// followers what it decides.
    pub(super) fn claim_steps_are_settled(
        &self,
        owner: &ParametrizerPartition,
        news: &impl FollowerNews,
    ) -> bool {
        owner.last_save != Some(RegistrySave::Superseded) && self.table_is_current(owner, news)
    }

    /// Whether the partition `holder` may forget the keys `owner` took over from it.
    ///
    /// A node hears from the two partitions in any order. If it heard first that `holder` lost a
    /// key, it would find the key in no table and delete the key's state, which can be the only
    /// one. So every node that may keep such state has to know first where the key is now, also a
    /// node that is out of reach or runs no graph. Neither a record nor a claim waits for that.
    ///
    /// A record would wait where Kafka or Pulsar places the keys. The former partition can still get
    /// older records of the key, and takes none of them before it has forgotten the key. So it waits
    /// only for the nodes within reach there.
    pub(super) fn former_partition_may_forget(
        &self,
        owner: &ParametrizerPartition,
        holder: Unit,
        news: &impl FollowerNews,
    ) -> bool {
        if !self.claim_steps_are_settled(owner, news) {
            return false;
        }
        if owner.former_partition_takes_records() {
            return true;
        }
        let Some(keeper) = owner.keeper_without_table(holder) else {
            return true;
        };
        tracing::debug!(
            subject = ?owner.subject,
            ?holder,
            ?keeper,
            "a former partition keeps the keys taken over from it until a node with state of them \
             knows their new partition"
        );
        false
    }

    /// Bring this node's view, and every follower `news` reaches, to the table of `owner`. `change`
    /// is the decision the caller just took, or nothing when it only repairs what somebody missed.
    /// This node can have counted a branch that enters its view in one of the `former` views.
    ///
    /// The caller holds the owner's lock, and may end at any await with the request it serves. What
    /// a follower did not confirm by then stays recorded with the owner, and the next caller
    /// repairs it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one changed branch-table revision, or one somebody missed, reaches this \
                      node's view and the partition's followers"
        )
    )]
    pub(super) async fn publish_table(
        &self,
        owner: &mut ParametrizerPartition,
        change: Option<&BranchTablePublication>,
        former: &FormerViews,
        news: &impl FollowerNews,
    ) -> Result<(), RemoteOperationFailure> {
        if let Some(change) = change {
            self.publish(change, former);
        }
        self.show_table_of(owner, former, news)?;
        owner.tell_followers(change, news).await
    }

    /// Bring this node's view to the table of `owner` if it missed a decision, one whose registry
    /// could not be stored at the time. Followers read the complete table from this view, so it
    /// comes before them. This node can have counted a branch that enters its view in one of the
    /// `former` views.
    fn show_table_of(
        &self,
        owner: &mut ParametrizerPartition,
        former: &FormerViews,
        news: &impl FollowerNews,
    ) -> Result<(), RemoteOperationFailure> {
        if self.shows_table_of(owner) {
            return Ok(());
        }
        if owner.needs_store_before_table() {
            news.store(owner)?;
        }
        self.replace_from_owner(owner, former);
        Ok(())
    }

    /// Answer `follower`, which holds `held` and asks whether that is still the table of `owner`,
    /// once it holds the present one.
    ///
    /// The caller holds the owner's lock, so no decision comes between the answer and the table it
    /// confirms.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a follower asks once for each time its node restored branches that this \
                      table decides about"
        )
    )]
    pub(super) async fn confirm_table(
        &self,
        owner: &mut ParametrizerPartition,
        follower: &ClusterNodeName,
        held: HeldBranchTable,
        former: &FormerViews,
        news: &impl FollowerNews,
    ) -> Result<(), RemoteOperationFailure> {
        self.show_table_of(owner, former, news)?;
        owner.confirm_follower(follower, held, news).await
    }

    /// Take `news` of the partition's owner, which `peer` sent, into this node's view. `fetch`
    /// reads the owner's complete table at the revision it is given, and `former` the views in which
    /// this node can have counted a branch before it enters this one.
    ///
    /// The answer names the table this node holds afterwards, whether or not the view could take
    /// the news. An owner that reads another revision than its own knows that this node missed
    /// something, and sends the complete table.
    pub(super) async fn take_news<Fetched>(
        &self,
        peer: &ClusterNodeName,
        news: &BranchPublicationRequest,
        former: impl Fn() -> FormerViews,
        fetch: impl Fn(u64) -> Fetched,
    ) -> Result<HeldBranchTable, RemoteOperationFailure>
    where
        Fetched: Future<Output = error_stack::Result<OwnersTable, BranchOwnershipError>>,
    {
        if &self.scheduled_owner != peer {
            return Err(RemoteOperationFailure::rejected(subject_failure(
                &self.subject,
            )));
        }
        match news {
            BranchPublicationRequest::Publish(change) => {
                self.publish(change, &former());
                Ok(self.held_table())
            }
            BranchPublicationRequest::ReplaceTable { version, .. } => {
                let installed = self.install_table(former, || fetch(*version)).await;
                installed.map_err(|error| {
                    RemoteOperationFailure::failed(
                        subject_failure(&self.subject),
                        format!("could not fetch the branch table: {error:#}"),
                    )
                })
            }
        }
    }

    /// The revision of the scheduled owner's table this node holds, if it holds one.
    pub(super) fn held_table(&self) -> HeldBranchTable {
        HeldBranchTable {
            version: self.followed_view().map(|view| view.version),
        }
    }

    /// Install the complete table the scheduled owner told this node to `fetch`, and return the
    /// table it holds then.
    ///
    /// That table supersedes whatever this node holds, a higher revision included: a promoted
    /// replica, or an owner that restarted, resumes from its stored registry, which can be behind
    /// what a follower last saw.
    ///
    /// So only the table this node held when the fetch began is replaced. An owner whose round was
    /// cut short no longer waits for the table it asked for, while this node may still be fetching
    /// it. By the time it arrives the owner may have brought this node further, and counts on that.
    /// The fetch starts over then, and fails if the owner has moved past the table it asked for.
    /// What this node counts in the view by itself meanwhile is carried over, and the table takes
    /// over any parts that joined or left a branch meanwhile. A view that this node gave up
    /// meanwhile keeps the table it has.
    ///
    /// The table answers every question asked before the fetch began, and nobody is told of the
    /// table before that.
    pub(super) async fn install_table<Fetched>(
        &self,
        former: impl Fn() -> FormerViews,
        fetch: impl Fn() -> Fetched,
    ) -> error_stack::Result<HeldBranchTable, BranchOwnershipError>
    where
        Fetched: Future<Output = error_stack::Result<OwnersTable, BranchOwnershipError>>,
    {
        loop {
            nervix_primitives::task::consume_budget().await;
            let heard = self.view.load().heard;
            let question = self.confirmation.begin_question();
            let followed = fetch().await?;
            if let Some(held) = self.follow_unless_heard(heard, question, &followed, &former()) {
                return Ok(held);
            }
        }
    }

    /// Replace this node's view by the owner's whole table `followed`, which answers `question`, and
    /// return the table the node holds then. `None` if the owner's news changed the view since it
    /// had `heard` that much.
    fn follow_unless_heard(
        &self,
        heard: u64,
        question: u64,
        followed: &OwnersTable,
        former: &FormerViews,
    ) -> Option<HeldBranchTable> {
        let step = {
            let Some(_updating) = self.view_updates.begin() else {
                return Some(self.held_table());
            };
            let current = self.view.load_full();
            if current.heard != heard {
                return None;
            }
            self.store_view(current.following(followed, &self.counts(former)))
        };
        step.tell_all_relay_parts();
        // Whoever the announcement wakes may go by the table at once.
        self.confirmation.owner_answered(question);
        self.repeat_finished_branches();
        self.announce_view();
        Some(HeldBranchTable {
            version: Some(followed.table.version),
        })
    }

    /// Have this node's view follow the owner's whole table `followed`, which this node read by
    /// itself since it had `heard` that much and after `question` was asked.
    pub(super) fn follow_own_reading(
        &self,
        heard: u64,
        question: u64,
        followed: OwnersTable,
        former: &FormerViews,
    ) -> OwnReading {
        let step = {
            let Some(_updating) = self.view_updates.begin() else {
                return OwnReading::GivenUp;
            };
            let current = self.view.load_full();
            if current.owner.is_none() && current.heard != heard {
                return OwnReading::Outdated;
            }
            self.follow_table(&current, followed, former)
        };
        if let Some(step) = step {
            step.tell_all_relay_parts();
            // Whoever the announcement wakes may go by the table at once.
            self.confirmation.table_read(question);
        }
        self.repeat_finished_branches();
        self.announce_view();
        OwnReading::Followed
    }
}

/// A partition owner's news leaves its node over the interconnect.
///
/// The transport decides whether a request to a node can be answered at all, so it also decides
/// which followers a round waits for.
impl FollowerNews for Runtime {
    fn reaches(&self, follower: &ClusterNodeName) -> bool {
        match &*self.inner.remote_dispatcher.load() {
            Some(dispatcher) => dispatcher.interconnect.target_is_live(follower),
            // Nothing rules a follower out before this node joined its cluster, so the round tries
            // to tell it, and fails.
            None => true,
        }
    }

    fn store(&self, owner: &mut ParametrizerPartition) -> Result<(), RemoteOperationFailure> {
        match self.persist_partition_registry(owner) {
            // The followers of an owner another node replaced still learn what it decides.
            Ok(RegistrySave::Stored | RegistrySave::Superseded) => Ok(()),
            Err(error) => Err(RemoteOperationFailure::failed(
                subject_failure(&owner.subject),
                format!("{error:#}"),
            )),
        }
    }

    /// Placements and activity reports wait for the owner's lock, which this news is sent under,
    /// while they hold shared command streams on every node. The news travels on streams of its
    /// own, so it never waits for them.
    async fn tell(
        &self,
        follower: &ClusterNodeName,
        news: BranchPublicationRequest,
    ) -> Result<HeldBranchTable, FollowerTellRefusal> {
        let subject = subject_failure(news.subject());
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return Err(FollowerTellRefusal::Operation(
                RemoteOperationFailure::not_ready(subject),
            ));
        };
        match dispatcher.request(follower, news).await {
            Ok(response) => response.result.map_err(FollowerTellRefusal::from),
            Err(error)
                if nervix_interconnect::RetryEnd::of(&error)
                    == Some(nervix_interconnect::RetryEnd::MemberLeft) =>
            {
                Err(FollowerTellRefusal::LeftCluster)
            }
            Err(error) => match error.current_context() {
                // A restarting peer opens its interconnect before initial parameter discovery and
                // handler registration, so it runs no graph yet and holds no stale branch view.
                // Treating it as without graphs keeps healthy owners' activity reports from
                // stalling during the restart while maintenance and the next change still bring it
                // the complete table once it runs graphs.
                nervix_interconnect::RequestError::RemoteRejected {
                    failure: nervix_interconnect::RemoteRequestFailure::HandlerNotRegistered,
                    ..
                } => Err(FollowerTellRefusal::RunsNoGraph),
                nervix_interconnect::RequestError::TargetLeft { .. }
                | nervix_interconnect::RequestError::ShuttingDown { .. } => Err(
                    FollowerTellRefusal::Operation(RemoteOperationFailure::unavailable(subject)),
                ),
                nervix_interconnect::RequestError::RemoteRejected { failure, .. }
                    if failure.later_send_may_avoid() =>
                {
                    Err(FollowerTellRefusal::Operation(
                        RemoteOperationFailure::not_ready(subject),
                    ))
                }
                _ => Err(FollowerTellRefusal::Operation(
                    RemoteOperationFailure::failed(subject, format!("{error:#}")),
                )),
            },
        }
    }
}

impl Runtime {
    /// Asks the owner of the partition `unit` for its branch table until this node has got it.
    ///
    /// An owner tells a node that begins to follow it nothing before its next decision, or its own
    /// next look at its followers. The branches of a quiet partition can take that long to become
    /// known here, so whoever waits for them asks.
    pub(in crate::runtime) async fn ask_for_partition_table(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let asked = self.refresh_unit_partition_view(domain, parametrizer, unit);
            let Err(error) = asked.await else {
                return;
            };
            tracing::debug!(
                domain = domain.as_str(),
                parametrizer = parametrizer.as_str(),
                ?unit,
                error = %format_args!("{error:#}"),
                "the partition's branch table is asked for again"
            );
            nervix_primitives::declare_timer!(
                retry,
                "Retry asking for the branch table a page of a state read needs after an owner or \
                 transport failure",
                setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                    self.branch_follow_retry_interval()
                )
            )
            .await;
        }
    }

    /// Take the news of a partition's owner, which `peer` sent, into this node's view of its table,
    /// as [`ParametrizerPartitionService::take_news`] does.
    pub(crate) async fn answer_branch_publication(
        &self,
        peer: &ClusterNodeName,
        request: BranchPublicationRequest,
    ) -> Result<HeldBranchTable, RemoteOperationFailure> {
        let subject = request.subject().clone();
        if self.inner.fault_injection.branch_news_is_refused() {
            let refused = subject_failure(&subject);
            return Err(RemoteOperationFailure::unavailable(refused));
        }
        let service = self
            .branch_partition_service(&subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(&subject)))?;
        // The owner waits for this answer while it holds its placement lock. The pages of its table
        // come from the view it published, without that lock.
        let held = service
            .take_news(
                peer,
                &request,
                || self.former_views(&service),
                |version| {
                    Box::pin(self.fetch_branch_partition_table(
                        &subject,
                        peer.clone(),
                        Some(version),
                    ))
                },
            )
            .await;
        if let BranchPublicationRequest::Publish(change) = &request {
            self.end_witnessed_departures(&service, change);
        }
        held
    }
}
