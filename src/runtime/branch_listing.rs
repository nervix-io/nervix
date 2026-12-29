//! Holding back what a restored branch continued with until its partition's list names the branch.
//!
//! A copy of what a branch holds can be older than its partition's list of branches. The list alone
//! says whether the partition still has the branch, and a node recovers the two apart. A branch the
//! partition removed since its copy was taken must end without passing on a row of that copy.
//!
//! The list this node knows can be older than the copy as well, because a node that was out of
//! reach misses what the partition decided meanwhile. So a list says nothing about the branches a
//! unit restored until the partition's owner confirmed it.
//!
//! Layer: data plane.
//! - **Owns.** Whether a branch may pass on what it holds back, the signal by which its unit tells
//!   it that the list names it, finding the branches of a unit that wait for that signal, whether
//!   the lists this node knows may decide about the branches a unit restored or took while no list
//!   named them, and what they say about one lifetime of a key.
//! - **Depends on.** The unit's branch registry, this node's views of a parametrizer's partitions
//!   and their owners' confirmation of them.
//! - **Must not know.** What a copy holds, when a processor releases it, how a partition decides
//!   which branches it has, or how its owner is asked.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

use super::{
    parametrizer_partition::{FollowedTables, UnitTables},
    partition_claims::UnitPartitionTransition,
    *,
};

/// Tells one branch, once, that its partition's list of branches names it. Its clones share the one
/// answer.
#[derive(Debug, Clone)]
pub(super) struct BranchListing(CancellationToken);

/// How a restored misplaced branch waits for its claimant's word before running its timers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BranchRestState {
    /// Resting; the unit still needs to ask the claimant whether it took the key over.
    Pending,
    /// Resting until the claimant's forget drops the branch; no further question is needed.
    Taken,
    /// The claimant confirmed it does not hold the key, so the branch's timers run here.
    Awake,
}

/// The unit's handle to a restored misplaced branch's rest.
#[derive(Debug)]
pub(super) struct BranchRestControl(watch::Sender<BranchRestState>);

/// The branch task's wait for its unit to lift its misplaced-key rest.
#[derive(Debug)]
pub(super) struct BranchRestWait(watch::Receiver<BranchRestState>);

/// Creates the paired control and wait handles for a restored misplaced branch that must not run
/// its timers until its claimant confirms it did not take the key over.
pub(super) fn branch_rest() -> (BranchRestControl, BranchRestWait) {
    let (sender, receiver) = watch::channel(BranchRestState::Pending);
    (BranchRestControl(sender), BranchRestWait(receiver))
}

impl BranchRestControl {
    /// Whether the unit still needs to ask the claimant about this branch.
    pub(super) fn needs_check(&self) -> bool {
        *self.0.borrow() == BranchRestState::Pending
    }

    /// Whether the branch is still resting (either awaiting a check or confirmed taken).
    pub(super) fn is_resting(&self) -> bool {
        *self.0.borrow() != BranchRestState::Awake
    }

    /// The claimant holds the key, so this branch stays quiet until forgotten without re-asking.
    pub(super) fn mark_taken(&self) {
        self.0.send_if_modified(|state| {
            if *state == BranchRestState::Pending {
                *state = BranchRestState::Taken;
                true
            } else {
                false
            }
        });
    }

    /// No claimant holds the key, so this branch may run its timers here.
    pub(super) fn wake(&self) {
        self.0.send_if_modified(|state| {
            if *state != BranchRestState::Awake {
                *state = BranchRestState::Awake;
                true
            } else {
                false
            }
        });
    }
}

impl BranchRestWait {
    /// Whether the branch is still resting waiting for its claimant check.
    pub(super) fn is_resting(&self) -> bool {
        *self.0.borrow() != BranchRestState::Awake
    }

    /// Resolves once the unit wakes this branch. Never resolves if the unit stops without waking
    /// it.
    pub(super) async fn woken(&mut self) {
        let awake = self
            .0
            .wait_for(|state| *state == BranchRestState::Awake)
            .await
            .is_ok();
        if !awake {
            std::future::pending::<()>().await;
        }
    }
}

impl BranchListing {
    /// The signal of a branch nobody has found in the list yet.
    fn awaited() -> Self {
        Self(CancellationToken::new())
    }

    /// The list names the branch.
    pub(super) fn confirm(&self) {
        self.0.cancel();
    }

    pub(super) fn is_confirmed(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Waits until the list names the branch.
    pub(super) async fn confirmed(&self) {
        self.0.cancelled().await;
    }
}

/// Whether a branch may pass on what it holds back.
#[derive(Debug, Default)]
pub(super) enum HeldRelease {
    /// Everything leaves when its processor releases it.
    #[default]
    WhenDue,
    /// Nothing leaves before the branch's unit has found the branch in its partition's list,
    /// because the branch continued with what a copy held.
    OnceListed(BranchListing),
}

impl HeldRelease {
    /// Hold everything back until the branch's partition is known to list the branch.
    pub(super) fn await_listing(&mut self) {
        *self = Self::OnceListed(BranchListing::awaited());
    }

    /// The partition lists the branch, so what the branch continued with is its own to pass on.
    pub(super) fn open(&mut self) {
        if let Self::OnceListed(listing) = self {
            listing.confirm();
        }
        *self = Self::WhenDue;
    }

    /// Whether what the branch holds back may leave: the list named the branch, whether or not
    /// the branch has taken up the signal.
    pub(super) fn is_open(&self) -> bool {
        match self {
            Self::WhenDue => true,
            Self::OnceListed(listing) => listing.is_confirmed(),
        }
    }

    /// The signal the branch waits for, while it holds everything back.
    pub(super) fn awaited_listing(&self) -> Option<BranchListing> {
        match self {
            Self::WhenDue => None,
            Self::OnceListed(listing) => Some(listing.clone()),
        }
    }
}

/// A copy a restore continued a branch from, with the signal that the partition's list of branches
/// names the branch. When the list does not name it, the rows of that copy are lost with it.
#[derive(Debug)]
pub(super) enum ContinuedCopy {
    /// A window's running copy, one the branch had published while it kept running. The window goes
    /// on without waiting for the signal.
    Window(BranchListing),
    /// The rows a reorderer held or the records a correlator kept waiting, which wait for the signal.
    HeldRows(BranchListing),
}

impl ContinuedCopy {
    /// The running copy of a window whose branch nobody has found in the list yet.
    pub(super) fn window() -> Self {
        Self::Window(BranchListing::awaited())
    }

    fn listing(&self) -> &BranchListing {
        match self {
            Self::Window(listing) | Self::HeldRows(listing) => listing,
        }
    }

    /// Whether no list is known to have named the branch since its restore.
    pub(super) fn is_unlisted(&self) -> bool {
        !self.listing().is_confirmed()
    }
}

/// Whether the lists this node knows may decide about the branches that a unit restored.
///
/// A list this node held before the restore can lack a branch that began while the node was out of
/// reach, and nothing on the node tells. So the unit has the owners of the lists confirm them once
/// it read which branches it restores. Whatever a list says later comes from its owner by then, and
/// so does the word that another branch began.
///
/// The list of the unit's own partition decides about every one of the unit's own keys that it names
/// whether or not another partition's owner answers. One it does not name can still be on its way
/// from the partition that has given it away, so the lists of the others decide about it too.
#[derive(Debug)]
pub(super) struct ListConfirmation {
    /// The list of the unit's own partition.
    own: ListQuestion,
    /// The lists of the other partitions, while the partition count changes.
    others: ListQuestion,
}

/// A unit's question to the owners of some of its lists. The asking ends with the unit.
#[derive(Debug)]
enum ListQuestion {
    /// The lists decide: their owners confirmed them, this node decides them itself, or the unit
    /// restored no branch.
    Settled,
    /// The lists decide, and the unit has yet to go by them, although there was nobody to ask.
    Answered,
    /// The owners are asked.
    Asked {
        lists: Arc<FollowedTables>,
        confirmed: CancellationToken,
        _asking: AbortOnDropHandle<()>,
    },
}

impl ListConfirmation {
    /// The confirmation of a unit that restored no branch, whose lists all decide.
    pub(super) fn without_restored_branches() -> Self {
        Self {
            own: ListQuestion::Settled,
            others: ListQuestion::Settled,
        }
    }

    /// Asks the owners of the lists that decide about the branches of `unit`, now that the unit
    /// read which branches it restores, whether the lists this node knows still are theirs. Nobody
    /// is asked about a list that this node decides itself.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit asks once, after it read which branches it restores"
        )
    )]
    pub(super) fn ask(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        transition: Option<&UnitPartitionTransition>,
    ) -> Self {
        let UnitTables { own, others } =
            runtime.followed_partition_tables(domain, parametrizer, unit, transition);
        Self {
            own: ListQuestion::ask(runtime, own),
            others: ListQuestion::ask(runtime, others),
        }
    }

    /// The same confirmation, for a unit that is to go by its own list now in any case. An owner's
    /// answer has it do so. Where there is nobody to ask, the question counts as answered at once.
    pub(super) fn or_answered_at_once(mut self) -> Self {
        if let ListQuestion::Settled = self.own {
            self.own = ListQuestion::Answered;
        }
        self
    }

    /// Whether the unit's question about every list is settled.
    pub(super) fn is_settled(&self) -> bool {
        self.own.is_settled() && self.others.is_settled()
    }

    /// Resolves each time the question about the unit's own list, or the one about the others, is
    /// answered, and never once both are settled.
    pub(super) async fn progressed(&mut self) {
        nervix_primitives::select! {
            biased;
            () = self.own.settled() => {}
            () = self.others.settled() => {}
        }
    }

    /// Whether the list of the unit's own partition may decide now.
    pub(super) fn own_list_decides(&self) -> bool {
        self.own.lists_decide()
    }

    /// Whether every list may decide now.
    pub(super) fn every_list_decides(&self) -> bool {
        self.own.lists_decide() && self.others.lists_decide()
    }
}

impl ListQuestion {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit asks once, after it read which branches it restores"
        )
    )]
    fn ask(runtime: &Runtime, lists: FollowedTables) -> Self {
        if lists.is_empty() {
            return Self::Settled;
        }
        let lists = Arc::new(lists);
        let confirmed = CancellationToken::new();
        let asking = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            let lists = lists.clone();
            let confirmed = confirmed.clone();
            async move {
                lists.confirm(&runtime).await;
                confirmed.cancel();
            }
        });
        Self::Asked {
            lists,
            confirmed,
            _asking: AbortOnDropHandle::new(asking),
        }
    }

    fn is_settled(&self) -> bool {
        match self {
            Self::Settled => true,
            Self::Answered | Self::Asked { .. } => false,
        }
    }

    /// Resolves once the question is answered, and never when it was settled before.
    async fn settled(&mut self) {
        match self {
            Self::Settled => std::future::pending::<()>().await,
            Self::Answered => {}
            Self::Asked { confirmed, .. } => confirmed.cancelled().await,
        }
        *self = Self::Settled;
    }

    /// Whether the lists on this node are the ones their owners had after the unit asked. A
    /// complete list that arrived since decides at once, before its owner has answered.
    fn lists_decide(&self) -> bool {
        match self {
            Self::Settled | Self::Answered => true,
            Self::Asked {
                lists, confirmed, ..
            } => confirmed.is_cancelled() || lists.are_current(),
        }
    }
}

/// One of the confirmations that a unit asks for one after another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ConfirmationTurn(u64);

impl ConfirmationTurn {
    fn next(self) -> Self {
        let next = self
            .0
            .checked_add(1)
            .assured("one unit asks for fewer than 2^64 confirmations");
        Self(next)
    }
}

/// The confirmations of a unit that also takes state of branches no list on this node names.
///
/// Such a branch can have begun while this node was out of its owner's reach, so the lists say as
/// little about it as about one the unit restored. What the unit took that way waits for a
/// confirmation the unit asks for afterwards. It asks for one at a time, and the next one covers
/// whatever it took until then.
#[derive(Debug)]
pub(super) struct ListConfirmations {
    /// The one the unit asked for last.
    current: ListConfirmation,
    turn: ConfirmationTurn,
    /// The turn that everything the unit holds waits for at least.
    opening: ConfirmationTurn,
    /// Whether something the unit took waits for the turn after the current one.
    next_awaited: bool,
}

impl ListConfirmations {
    /// Of a unit that holds nothing yet, whose lists all decide.
    pub(super) fn of_empty_unit() -> Self {
        let turn = ConfirmationTurn(0);
        Self {
            current: ListConfirmation::without_restored_branches(),
            turn,
            opening: turn,
            next_awaited: false,
        }
    }

    /// Everything the unit holds waits for `confirmation` from now on, which it just asked for.
    pub(super) fn open_with(&mut self, confirmation: ListConfirmation) {
        self.go_on_with(confirmation);
        self.opening = self.turn;
    }

    /// Takes the next turn, with `confirmation`, which the unit just asked for.
    pub(super) fn go_on_with(&mut self, confirmation: ListConfirmation) {
        self.turn = self.turn.next();
        self.current = confirmation;
        self.next_awaited = false;
    }

    /// The turn that covers what the unit takes now.
    pub(super) fn await_next(&mut self) -> ConfirmationTurn {
        self.next_awaited = true;
        self.turn.next()
    }

    /// Whether the unit is to ask for the next confirmation now.
    pub(super) fn next_is_due(&self) -> bool {
        self.next_awaited && self.current.is_settled()
    }

    /// Whether the question of the current turn is settled.
    pub(super) fn is_settled(&self) -> bool {
        self.current.is_settled()
    }

    /// Resolves as [`ListConfirmation::progressed`] does for the current turn.
    pub(super) async fn progressed(&mut self) {
        self.current.progressed().await;
    }

    /// What every list may decide about now. The unit asks before it reads a list. Whatever a list
    /// says afterwards is at least as new as the word of its owner that lets it decide, while one
    /// that was read before can lack a branch that this very word vouches for.
    pub(super) fn decided(&self) -> DecidedTurns {
        let first_open = if self.current.every_list_decides() {
            self.turn.next()
        } else {
            self.turn
        };
        let last_awaited = if self.next_awaited {
            self.turn.next()
        } else {
            self.turn
        };
        DecidedTurns {
            opening: self.opening,
            last_awaited,
            first_open,
        }
    }
}

/// Up to which of its confirmations the lists decided about what a unit holds, at the moment the
/// unit asked.
#[derive(Debug, Clone, Copy)]
pub(super) struct DecidedTurns {
    /// The turn that everything the unit holds waits for at least.
    opening: ConfirmationTurn,
    /// The last turn that anything the unit holds can wait for.
    last_awaited: ConfirmationTurn,
    /// The first turn that some owner had yet to answer.
    first_open: ConfirmationTurn,
}

impl DecidedTurns {
    /// Whether every list may decide about what waits for `awaited`, or for no turn of its own.
    pub(super) fn cover(self, awaited: Option<ConfirmationTurn>) -> bool {
        let awaited = match awaited {
            Some(awaited) => awaited.max(self.opening),
            None => self.opening,
        };
        awaited < self.first_open
    }

    /// Whether every list may decide about everything the unit holds.
    pub(super) fn cover_everything(self) -> bool {
        self.last_awaited < self.first_open
    }
}

/// What the lists this node knows say about one lifetime of a branch key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ListedLifetime {
    /// A list names it.
    Named,
    /// Its own list names another lifetime of the key, or no list that decides about the key names
    /// one.
    Unnamed,
    /// This node does not know one of those lists yet, or its owner has yet to confirm it.
    Unknown,
}

/// The parametrizer whose partitions list the branches of one unit, as this node knows them.
pub(super) struct UnitBranchLists<'a> {
    runtime: &'a Runtime,
    domain: &'a DomainName,
    parametrizer: &'a ParametrizerName,
    /// The change of partition count the unit takes part in, while one runs.
    transition: Option<&'a UnitPartitionTransition>,
    /// Whether the list of the unit's own partition may decide.
    own_list_decides: bool,
    /// Whether the lists of all partitions may decide.
    every_list_decides: bool,
}

impl<'a> UnitBranchLists<'a> {
    /// The lists as `confirmation` lets them decide now. Whatever they say afterwards is at least
    /// as new.
    pub(super) fn new(
        runtime: &'a Runtime,
        domain: &'a DomainName,
        parametrizer: &'a ParametrizerName,
        transition: Option<&'a UnitPartitionTransition>,
        confirmation: &ListConfirmation,
    ) -> Self {
        Self {
            runtime,
            domain,
            parametrizer,
            transition,
            own_list_decides: confirmation.own_list_decides(),
            every_list_decides: confirmation.every_list_decides(),
        }
    }

    /// Tell each branch of `instances` that continued from a copy whether its partition's list names
    /// it, and return whether one is still to be told: the list that decides about it is not known
    /// here yet, or no longer names it, in which case the unit ends the branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit compares its restored branches with their partition's list when the \
                      list changes, at its maintenance cadence and before it hands them over"
        )
    )]
    pub(super) fn confirm(&self, instances: &ProcessorBranches) -> bool {
        let mut waiting = false;
        for (key, slot) in instances.branches() {
            let Some(branch) = slot.live() else {
                continue;
            };
            let Some(copy) = &branch.continued_copy else {
                continue;
            };
            if !copy.is_unlisted() {
                continue;
            }
            let incarnation = instances
                .incarnation_of(key)
                .verified("the registry holds the key it just listed");
            match self.find(key, incarnation) {
                ListedLifetime::Named => copy.listing().confirm(),
                ListedLifetime::Unnamed | ListedLifetime::Unknown => waiting = true,
            }
        }
        waiting
    }

    /// What the lists say about the lifetime `incarnation` of `key`. Nothing lists the one branch
    /// of unparametrized work, and nothing removes it.
    ///
    /// The list of the unit's own partition decides about every key it names. While the partition
    /// count changes, a key that it does not name can still go on in another partition. The key's
    /// former partition keeps it until every replica of the new one has it. When the new
    /// partition's owner is lost before that, its successor's list lacks the key until it has taken
    /// the key over again. The unit that claimed the key's state, and whose holder may have
    /// forgotten it since, keeps it meanwhile. An eviction leaves the key in no list.
    pub(super) fn find(&self, key: &Option<BranchKey>, incarnation: u64) -> ListedLifetime {
        let Some(branch) = key else {
            return ListedLifetime::Named;
        };
        let own_key = match self.transition {
            Some(transition) => !transition.misplaces(key),
            None => true,
        };
        let decided = if own_key {
            self.own_list_decides
        } else {
            self.every_list_decides
        };
        if !decided {
            return ListedLifetime::Unknown;
        }
        // While an activation starts this unit, the node still routes by the previous revision. A
        // key of the unit's own partition is compared with the table of the epoch the unit runs in
        // all the same. A draining branch is still its partition's: it keeps its part here until
        // everything it has in motion is finished and the partition removes it.
        let listed = match self.transition {
            Some(transition) if own_key => {
                self.runtime
                    .transition_branch_incarnation(self.domain, transition, branch)
            }
            Some(_) | None => {
                self.runtime
                    .kept_branch_incarnation(self.domain, self.parametrizer, branch)
            }
        };
        let Ok(listed) = listed else {
            return ListedLifetime::Unknown;
        };
        if listed == Some(incarnation) {
            return ListedLifetime::Named;
        }
        // The owner can move the lifetime to another partition before that partition's processor
        // claims the state. The lifetime goes on while any published owner view still holds it,
        // that of the partition which gave it away included. An eviction has no such owner.
        let Some(transition) = self.transition else {
            return ListedLifetime::Unnamed;
        };
        if own_key && !transition.may_lie_elsewhere(key) {
            // Both counts place the key here, so no other partition has it.
            return ListedLifetime::Unnamed;
        }
        // Another lifetime of the key here settles it, unless records of the key can reach two
        // partitions: an older one begins the key anew in the partition that gave the lifetime
        // away, while the processor of the other one has yet to claim the state.
        if listed.is_some() && !transition.needs_key_lookup() {
            return ListedLifetime::Unnamed;
        }
        if !self.every_list_decides {
            return ListedLifetime::Unknown;
        }
        // A partition can take the lifetime over before its processor units claim their state, and
        // its owner can be lost right after them. The lifetime goes on while any published owner
        // view still holds it, including a draining old view. An eviction leaves it in none.
        let held = self.runtime.branch_partition_views_hold_incarnation(
            self.domain,
            self.parametrizer,
            transition,
            branch,
            incarnation,
        );
        match held {
            Some(true) => ListedLifetime::Named,
            Some(false) => ListedLifetime::Unnamed,
            None => ListedLifetime::Unknown,
        }
    }
}

#[cfg(test)]
#[path = "branch_listing_tests.rs"]
mod tests;
