//! What this node's views of a parametrizer's partitions together say about a branch while the
//! partition count changes.
//!
//! A branch moves in three steps. Its next partition takes it over and tells the nodes that follow
//! it, then has the former partition forget the branch, and that one tells its own followers. A
//! node that is out of reach of the next partition's owner for a moment hears the last step alone.
//! None of its views names the branch then, although the branch goes on, and what this node holds of
//! it can be the only copy.
//!
//! So a view notes which branches left its partition, as part of what it knows from the partition's
//! owner. Whether such a branch still exists is unknown here, until another view names it or the
//! owners of all partitions confirmed their tables on this node after it left. A branch that none of
//! those tables names has ended.
//!
//! A unit can also begin with a branch that no view here ever named, because this node was out of
//! reach when the branch began. No view can note where that one went, so the unit has the owners
//! confirm their tables before it goes by the views at all. A running unit can take such a branch
//! over, too. Then nobody on the node lists the unit's branches before the node has looked for it
//! in every partition that it can be in.
//!
//! The notes end with the change. Every branch is in its own partition by then, but this node can
//! know of one from its note alone, or from the outdated view of the partition that it left. So
//! nobody lists branches by a view that was in the change before its owner confirmed it once more.
//!
//! Layer: data plane.
//!
//! - **Owns.** The look across the views of every partition of the present and the previous count,
//!   what a view notes of the branches that left its partition, when this node asks the owners
//!   where they went, how it looks for a branch that no view tells of, and which tables their owners
//!   have to confirm because a unit takes over a branch that its own partition's view does not name.
//! - **Depends on.** The partition services with their views, the change of the partition count that
//!   a plan carries, and the owners' confirmation of their tables.
//! - **Must not know.** What a unit keeps or ends, how one partition takes a key over from another,
//!   or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use equivalent::Comparable;
use meticulous::ResultExt as _;
use nervix_primitives::sync::{Notify, blocking::OnceLock};

use super::*;
use crate::runtime::{branch_key_order::BranchSortKey, partition_claims::KeyPartitionTarget};

/// What a view knows of the branches that left its partition while the partition count changes.
///
/// It is a part of the view, and follows from nothing but the tables and decisions of the
/// partition's owner. It names at most the branches that those named before.
#[derive(Clone)]
pub(super) struct Departures {
    /// The change, as the view's own partition takes part in it.
    transition: Arc<UnitPartitionTransition>,
    /// Of each key whose branch left and may go on in another partition, the last such branch. The
    /// view's table names none of them.
    departed: BranchTable,
}

impl Departures {
    /// What a view knows as it begins to follow its partition in `transition`. `order` is that of
    /// the view's own table.
    fn begin(transition: Arc<UnitPartitionTransition>, order: BranchKeyOrder) -> Self {
        Self {
            transition,
            departed: BranchTable::empty(order),
        }
    }

    /// Notes that the branch of `key`, which the table named in `incarnation` and names no more, may
    /// go on elsewhere.
    pub(super) fn note(&mut self, key: OrderedBranchKey, incarnation: u64) {
        self.departed.admit(key, incarnation, None);
    }

    /// Takes back what was noted of the branch of `key` in `incarnation`, if anything was. A note of
    /// another branch of the key stays.
    pub(super) fn take_back(&mut self, key: &BranchKey, incarnation: u64) {
        let same_branch = self
            .departed
            .entry(key)
            .is_some_and(|noted| noted.incarnation == incarnation);
        if same_branch {
            self.departed.remove(key);
        }
    }

    /// Whether a branch of `key` left the partition and may go on in another one.
    fn may_go_on(&self, key: &BranchKey) -> bool {
        self.departed.entry(key).is_some()
    }

    /// The first branch after `place` that left the partition and may go on in another one: what
    /// its key sorts by, and the key.
    pub(super) fn following(
        &self,
        place: &impl Comparable<BranchSortKey>,
    ) -> Option<(&BranchSortKey, &BranchKey)> {
        self.departed.branches.following(place)
    }

    /// Whether there is nothing to find out.
    fn is_empty(&self) -> bool {
        self.departed.branches.len() == 0
    }

    /// What remains once this node knows where everything in `found` went.
    fn without(&self, found: &Self) -> Self {
        let mut remaining = self.clone();
        for (key, left) in found.departed.branches.iter() {
            // A later branch of the same key can have left since.
            remaining.take_back(key, left.incarnation);
        }
        remaining
    }
}

impl BranchTableView {
    /// Whether the partition takes part in a change of the partition count here.
    pub(super) fn takes_part_in_change(&self) -> bool {
        self.departures.is_some()
    }

    /// The change of the partition count, as the partition takes part in it here.
    pub(super) fn change(&self) -> Option<&Arc<UnitPartitionTransition>> {
        let departures = self.departures.as_ref()?;
        Some(&departures.transition)
    }

    /// Whether the view tells of a branch of `key`: its table names one, or it notes that one left
    /// the partition and may go on in another.
    fn tells_of(&self, key: &BranchKey) -> bool {
        if self.entry(key).is_some() {
            return true;
        }
        match &self.departures {
            Some(departures) => departures.may_go_on(key),
            None => false,
        }
    }

    /// Whether the table names the branch of `key` in `incarnation`.
    fn names(&self, key: &BranchKey, incarnation: u64) -> bool {
        self.entry(key)
            .is_some_and(|entry| entry.incarnation == incarnation)
    }

    /// This complete table, in the place of `replaced`, with what the node knows of the branches
    /// that left the partition.
    ///
    /// The node missed how a branch left that only `replaced` names. It can have ended, and it can
    /// have moved. A branch that this table names has not left, whatever the node noted while it knew
    /// less. It can leave as soon as this table is in place, and is noted again then. So a note that
    /// an owner's answer ends is never one that was made after the owner was asked.
    pub(super) fn in_place_of(mut self, replaced: &Self) -> Self {
        self = self.adopting_parts(replaced);
        let Some(known) = &replaced.departures else {
            return self;
        };
        let mut departures = known.clone();
        for (key, left) in known.departed.branches.iter() {
            if self.names(key, left.incarnation) {
                departures.take_back(key, left.incarnation);
            }
        }
        for (key, held) in replaced.decided() {
            if self.names(key, held.incarnation)
                || !departures.transition.misplaces(&Some(key.clone()))
            {
                continue;
            }
            let key = departures
                .departed
                .ordered(key.clone())
                .assured("a view notes its branches in the order of its table");
            departures.note(key, held.incarnation);
        }
        self.departures = Some(departures);
        self
    }
}

/// Finds out where the branches went that left a partition, each time a look came upon one. It runs
/// for as long as the partition takes part in the change.
pub(super) struct DepartureSettling {
    /// Holds the wish of a look that came while the last one was served.
    wanted: Arc<Notify>,
    /// Set as the partition enters the change.
    task: OnceLock<AbortOnDropHandle<()>>,
}

impl DepartureSettling {
    /// Of a partition in no change.
    pub(super) fn idle() -> Self {
        Self {
            wanted: Arc::new(Notify::new()),
            task: OnceLock::new(),
        }
    }

    /// From now on `task` serves the looks.
    fn begin(&self, task: AbortOnDropHandle<()>) {
        self.task
            .set(task)
            .assured("a partition's service enters its change once, before it is installed");
    }

    fn request(&self) {
        self.wanted.notify_one();
    }

    pub(super) fn end(&self) {
        if let Some(task) = self.task.get() {
            task.abort();
        }
    }
}

impl ParametrizerPartitionService {
    /// From now on the view notes which branches leave the partition in `transition`. `former` is
    /// the service this node had of the partition before, if any. This one takes over what that
    /// one's view noted, and what this node has yet to look for.
    fn enter_transition(&self, transition: UnitPartitionTransition, former: Option<&Self>) {
        let Some(_updating) = self.view_updates.begin() else {
            return;
        };
        let view = self.view.load_full();
        let order = view.branches.order().clone();
        // A parametrizer that was declared anew with other fields had none of its keys here.
        let former = former.filter(|former| former.view.load().branches.order() == &order);
        self.confirmation
            .enter_change(former.map(|former| &former.confirmation));
        if former.is_some() && transition.needs_key_lookup() && transition.is_current_unit() {
            self.confirmation.need_given_branches_check();
        }
        let departures = Departures::begin(Arc::new(transition), order);
        let mut next = BranchTableView::clone(&view);
        next.departures = Some(departures);
        let next = match former {
            Some(former) => next.in_place_of(&former.view.load()),
            None => next,
        };
        self.view.store(StdArc::new(next));
    }

    /// The partition count changes no more for this partition. A unit that is still in the change
    /// learns nothing here about a branch the table does not name. The notes end here, so every
    /// partition's table [needs an answer](Self::need_answer) before the first one leaves.
    pub(super) fn leave_transition(&self) {
        self.settling.end();
        self.confirmation.given_branches_checked();
        let Some(_updating) = self.view_updates.begin() else {
            return;
        };
        let view = self.view.load_full();
        if view.departures.is_none() {
            return;
        }
        let mut next = BranchTableView::clone(&view);
        next.departures = None;
        self.view.store(StdArc::new(next));
    }

    /// Forgets what the view knew of the branches in `found`. This node knows where they went.
    fn end_departures(&self, found: &Departures) {
        if found.is_empty() {
            return;
        }
        let Some(_updating) = self.view_updates.begin() else {
            return;
        };
        let view = self.view.load_full();
        let Some(departures) = &view.departures else {
            return;
        };
        let mut next = BranchTableView::clone(&view);
        next.departures = Some(departures.without(found));
        self.view.store(StdArc::new(next));
        self.parametrizer_changes.announce_rescan();
    }
}

/// What one view had to find out as this node began to ask the owners.
struct NotedDepartures {
    subject: BranchPartitionSubject,
    generation: u64,
    departures: Departures,
}

impl Runtime {
    /// Whether a published view of `parametrizer` under `transition` holds a branch of `key` that
    /// `holds` accepts.
    ///
    /// While a key moves to another partition, its former unit retains the old table entry until
    /// the owner drains or removes it. Followers keep their state for the partition claim while
    /// that entry exists. A missing service is unknown, so it cannot authorize state removal.
    /// During a repartition, an old processor unit keeps a key until its new unit has claimed
    /// the state. Read the already published views to distinguish that move from an eviction.
    /// An unknown view is conservative: it cannot authorize dropping the old state.
    ///
    /// The views change while they are read one after another, so a branch can reach the first one
    /// just after it was read and leave the last one just before. A view loses a branch without a
    /// note of it only once the view of the branch's next partition names it. So a branch that the
    /// first reading missed that way is in a view by the time the second one begins.
    fn branch_partition_views_hold_where(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        holds: impl Fn(BranchTableEntry) -> bool,
    ) -> Option<bool> {
        match self.look_in_partition_views(domain, parametrizer, transition, key, &holds) {
            Some(false) => {
                self.look_in_partition_views(domain, parametrizer, transition, key, &holds)
            }
            decided => decided,
        }
    }

    /// Reads each view once. A branch that left its partition and may go on in another one is
    /// unknown, and this node begins to find out about it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the committed partition count bounds one scan of immutable owner views"
        )
    )]
    fn look_in_partition_views(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        holds: &impl Fn(BranchTableEntry) -> bool,
    ) -> Option<bool> {
        // A shrink keeps the previous count's extra units scheduled until their processor
        // state has moved. Their owner views still name live incarnations before a new
        // partition claims them; omitting those views would authorize an early removal.
        let units = transition.units();
        if units.is_empty() {
            return None;
        }
        let mut unknown = false;
        let mut departed_from = None;
        for unit in units {
            let subject = BranchPartitionSubject {
                domain: domain.clone(),
                parametrizer: parametrizer.clone(),
                unit,
                epoch: transition.epoch,
            };
            let Ok(service) = self.branch_partition_service(&subject) else {
                unknown = true;
                continue;
            };
            let view = service.view.load();
            if view.owner.as_ref() != Some(&service.scheduled_owner) {
                unknown = true;
                continue;
            }
            if view.entry(key).is_some_and(holds) {
                return Some(true);
            }
            match &view.departures {
                Some(departures) if departures.may_go_on(key) => departed_from = Some(service),
                Some(_) => {}
                // The partition left the change before the unit that looks here.
                None => unknown = true,
            }
        }
        if let Some(service) = departed_from {
            service.settling.request();
            unknown = true;
        }
        (!unknown).then_some(false)
    }

    /// Whether a published view of `parametrizer` under `transition` holds `key`'s branch in
    /// `incarnation`, read as [`Self::branch_partition_views_hold_where`] reads them.
    pub(in crate::runtime) fn branch_partition_views_hold_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<bool> {
        self.branch_partition_views_hold_where(domain, parametrizer, transition, key, |entry| {
            entry.incarnation == incarnation
        })
    }

    /// The current-count partitions of `parametrizer` other than `transition.unit` whose published
    /// view holds `key` in `incarnation`, or `None` if any view is not yet known. Used when an
    /// inherited partition's moved holding unit checks whether another partition claimed a
    /// restored branch.
    pub(in crate::runtime) fn branch_partition_views_claimants_for_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<Vec<Unit>> {
        let units = transition.current.units();
        if units.is_empty() {
            return None;
        }
        let mut claimants = Vec::new();
        for unit in units {
            if unit == transition.unit {
                continue;
            }
            let subject = BranchPartitionSubject {
                domain: domain.clone(),
                parametrizer: parametrizer.clone(),
                unit,
                epoch: transition.epoch,
            };
            let service = self.branch_partition_service(&subject).ok()?;
            let owner = self.branch_partition_owner(&subject).ok()?;
            let view = service.view.load();
            if view.owner.as_ref() != Some(&owner) {
                return None;
            }
            if view
                .entry(key)
                .is_some_and(|entry| entry.incarnation == incarnation)
            {
                claimants.push(unit);
            }
        }
        Some(claimants)
    }

    /// Whether a published view of `parametrizer` under `transition` holds `key`'s branch in any
    /// incarnation, read as [`Self::branch_partition_views_hold_incarnation`] reads them. A
    /// materialized relay unit that holds a moved key's row deletes it only once no view does.
    pub(in crate::runtime) fn branch_partition_views_hold_key(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> Option<bool> {
        self.branch_partition_views_hold_where(domain, parametrizer, transition, key, |_| true)
    }

    /// Whether a view of a partition in `transition` tells of a branch of `key`, read as
    /// [`Self::branch_partition_views_hold_where`] reads them.
    fn partition_views_tell_of(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> bool {
        let told = || {
            self.partitions_of_change(domain, transition, &transition.units())
                .iter()
                .any(|service| service.view.load().tells_of(key))
        };
        told() || told()
    }

    /// The unit of `transition` is about to take the branch of `key` over from another unit. Where
    /// the tables on this node do not tell of that branch, whoever goes by them waits from now on
    /// until their owners confirmed them.
    ///
    /// The partition that takes a branch over has it in its table and tells the nodes that follow
    /// it, before the unit hears of the branch. So the table of the unit's own partition names it,
    /// unless this node was out of reach meanwhile:
    ///
    /// - Another partition's table here can name the branch still, or note that it left. Whoever goes
    ///   by the tables of all partitions of the change finds it there. Under a count whose external
    ///   partitions decide where a key belongs, a statement that changes state goes by the table of
    ///   the unit's own partition alone. So it waits for that partition's owner.
    /// - Where no table tells of the branch, everybody would leave it out who lists the unit's
    ///   branches. So nobody on this node does before it has looked for the branch in every
    ///   partition that the branch can be in.
    pub(in crate::runtime) fn expect_taken_branch(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) {
        let own = transition.partition_of(domain, transition.unit);
        let Some(own) = self.installed_service_of_epoch(&own) else {
            // A later plan takes the unit's place, and the next task has its lists confirmed as it
            // begins.
            return;
        };
        if own.view.load().entry(key).is_some() {
            return;
        }
        if !self.partition_views_tell_of(domain, transition, key) {
            let services = self.partition_services_in_use(
                domain,
                &transition.parametrizer,
                transition.units_moving_here(),
            );
            for service in services {
                service.need_answer();
            }
            return;
        }
        if transition.needs_key_lookup() {
            own.need_answer_to_change();
        }
    }

    /// Has the view of `service` note which branches leave its partition in `transition`, and finds
    /// out about them once a look needs to know. `former` is the service this node had of the same
    /// partition before.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition's service enters its parametrizer's transition once, as it is \
                      installed"
        )
    )]
    pub(super) fn note_departures(
        &self,
        service: &ParametrizerPartitionService,
        transition: UnitPartitionTransition,
        former: Option<&ParametrizerPartitionService>,
    ) {
        service.enter_transition(transition.clone(), former);
        let runtime = self.clone();
        let domain = service.subject.domain.clone();
        let wanted = service.settling.wanted.clone();
        // It keeps no hold of the service, whose end is to end it.
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                wanted.notified().await;
                runtime.settle_departures(&domain, &transition).await;
            }
        });
        service.settling.begin(AbortOnDropHandle::new(task));
    }

    /// Finds out where the branches went that left the partitions of `transition` until now, and
    /// has every unit that follows one of them look again.
    ///
    /// The partition that takes a branch over has it in its table before the former one forgets it.
    /// So the owners' confirmation, asked for only now, brings each of these branches into this
    /// node's views, except the ones that ended.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a look asks for it once it comes upon a branch that left, and two questions \
                      to each partition's owner cover every branch that left before them"
        )
    )]
    pub(super) async fn settle_departures(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
    ) {
        let mut noted = Vec::new();
        let units = transition.units();
        for service in self.partitions_of_change(domain, transition, &units) {
            let view = service.view.load_full();
            // Until the owner's table arrives, the notes of an earlier owner's table are all that
            // tells of a branch that is still there.
            if view.owner.as_ref() != Some(&service.scheduled_owner) {
                continue;
            }
            if let Some(departures) = &view.departures
                && !departures.is_empty()
            {
                noted.push(NotedDepartures {
                    subject: service.subject.clone(),
                    generation: service.generation,
                    departures: departures.clone(),
                });
            }
        }
        if !noted.is_empty() {
            self.locate_branches(domain, transition).await;
        }
        for noted in noted {
            // A service that came since goes on with these notes, and has them settled itself.
            if let Ok(service) = self.branch_partition_service(&noted.subject)
                && service.generation == noted.generation
            {
                service.end_departures(&noted.departures);
            }
        }
        for service in self.partitions_of_change(domain, transition, &units) {
            service.announce_view();
        }
    }

    /// Returns once this node's views tell about every branch that a partition of `transition` had
    /// when the call began: a view names it or notes that it left, or it has ended. It also returns
    /// once the partitions here left the change, whose views together tell of no ended branch, and
    /// says so.
    pub(in crate::runtime) async fn locate_branches(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
    ) -> ChangeConfirmation {
        self.locate_branches_among(domain, transition, &transition.units())
            .await
    }

    /// [`Self::locate_branches`] of the partitions `among`. With each of them, these are all the
    /// partitions that its branches can come from.
    ///
    /// One answer of each owner does not suffice. A branch can move after the owner of its next
    /// partition answered and before the owner of its former one does, and then neither table names
    /// it. The next partition has it by then. So the second answers bring it here, even if it goes
    /// back to its former partition meanwhile. A branch that had yet to move at the first answers is
    /// in a view since then, which notes it when it leaves.
    ///
    /// Whoever waits to list the branches of these partitions goes on after that.
    pub(super) async fn locate_branches_among(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        among: &BTreeSet<Unit>,
    ) -> ChangeConfirmation {
        // Read before anybody is asked. A unit here that comes to need an answer later can have a
        // branch that this search misses.
        let mut searched = Vec::new();
        for service in self.partitions_of_change(domain, transition, among) {
            if let Some(doubts) = service.confirmation.doubts() {
                searched.push((doubts.clone(), doubts.raised()));
            }
        }
        let first = self
            .confirm_partition_tables(domain, transition, among)
            .await;
        let ended = match first {
            ChangeConfirmation::Confirmed => {
                self.confirm_partition_tables(domain, transition, among)
                    .await
            }
            ChangeConfirmation::Over => ChangeConfirmation::Over,
        };
        // Once the change is over there is nothing left to search. Each table needs an answer of its
        // own then, which it came to need before the first partition left.
        for (doubts, raised) in searched {
            doubts.settle(raised);
        }
        ended
    }

    /// Forgets the notes of the branches that `publication` took from the partition of `service`
    /// and that another partition already names here. This node followed the whole move of those, so
    /// it asks nobody about them.
    pub(super) fn end_witnessed_departures(
        &self,
        service: &ParametrizerPartitionService,
        publication: &BranchTablePublication,
    ) {
        let view = service.view.load_full();
        let Some(noted) = &view.departures else {
            return;
        };
        let order = noted.departed.branches.order().clone();
        let mut found = Departures::begin(noted.transition.clone(), order);
        for change in &publication.changes {
            if change.kind != BranchDecisionKind::Remove {
                continue;
            }
            let Ok(Some(key)) = BranchKey::from_remote_key(change.key.clone()) else {
                continue;
            };
            let Some(left) = noted.departed.entry(&key) else {
                continue;
            };
            if self.next_partition_names(&service.subject.domain, &noted.transition, &key, &left) {
                let key = found
                    .departed
                    .ordered(key)
                    .verified("the view noted an equal key, which its order describes");
                found.note(key, left.incarnation);
            }
        }
        service.end_departures(&found);
    }

    /// Whether this node's view of a partition that the branch `left` of `key` can have moved to
    /// names the branch.
    fn next_partition_names(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        left: &BranchTableEntry,
    ) -> bool {
        let units = match transition.target_of(&Some(key.clone())) {
            Some(KeyPartitionTarget::Known(unit)) => BTreeSet::from([unit]),
            Some(KeyPartitionTarget::Unknown | KeyPartitionTarget::Given(_)) => transition.units(),
            None => return false,
        };
        for unit in units {
            let subject = transition.partition_of(domain, unit);
            if let Ok(service) = self.branch_partition_service(&subject)
                && service.view.load().names(key, left.incarnation)
            {
                return true;
            }
        }
        false
    }

    /// This node's services of the partitions `among` in `transition`, the same ones that a look
    /// reads. While the node installs a later plan, some of them are set aside already, and the
    /// units that the plan has yet to replace still look there.
    fn partitions_of_change(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        among: &BTreeSet<Unit>,
    ) -> Vec<Arc<ParametrizerPartitionService>> {
        let mut services = Vec::new();
        for &unit in among {
            let subject = transition.partition_of(domain, unit);
            if let Ok(service) = self.branch_partition_service(&subject) {
                services.push(service);
            }
        }
        services
    }
}

#[cfg(test)]
#[path = "moving_branches_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "moving_branches_shuttle_tests.rs"]
pub(in crate::runtime) mod shuttle_tests;
