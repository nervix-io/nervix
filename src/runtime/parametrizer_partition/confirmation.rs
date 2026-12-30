//! How a node that follows a partition learns that its table is still the owner's.
//!
//! A node that was out of reach, or whose process stood still, may have missed a change of a table
//! without noticing, so nothing on the node tells whether its table is outdated. Whoever is about
//! to end something because a table does not name it has the owner confirm that table first. So does
//! a statement that changes the state of all branches: it would pass over one that the table lacks
//! and report success.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which tables on this node an owner has to confirm for one unit, for one change of the
//!   partition count or for one statement, the question to the owner, which questions its answer or
//!   its complete table covers, which tables stay in doubt until a search across the change has
//!   ended, what a question that failed waits for before the next one, whether the owner was heard
//!   from since somebody looked last, when whoever lists a partition's branches may go by the table
//!   this node has and when whoever changes their state may, and whether the node is about to give a
//!   table up.
//! - **Depends on.** The partition services and their views, the plan revisions this node installs
//!   and typed interconnect requests.
//! - **Must not know.** What a caller ends or keeps, branch keys, or how the owner brings its
//!   followers to its table.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit needs its partitions' tables confirmed once for each time it restored \
                  branches and for each branch it kept a record of or takes over without the \
                  owner's word, a node once for the branches that left a partition it follows, a \
                  statement that changes state once for each unit, and one question covers \
                  everybody on the node who waits for one"
    )
)]

use std::future::Future;

use meticulous::ResultExt as _;
use nervix_interconnect::{HandoffRelease, RetryEnd};
use nervix_primitives::sync::{
    atomic::{AtomicBool, Ordering},
    blocking::OnceLock,
};

use super::*;
use crate::runtime::partition_claims::revision_changed;

/// What one question to a partition's owner about its table came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TableAnswer {
    /// The follower holds the table the owner had when it answered.
    Confirmed,
    /// The owner confirmed nothing, and the next question can fare better.
    Unconfirmed,
}

/// The questions a node asked about the table it follows, numbered from one in the order they were
/// asked.
///
/// An answer says how the table stood after its question was asked, and so does the owner's
/// complete table for a question that was asked before this node began to read it. Whoever needs an
/// answer therefore needs the one to a later question than the last it finds here.
pub(super) struct TableConfirmation {
    /// The last question that was asked.
    asked: watch::Sender<u64>,
    /// The first question whose answer is new enough for every unit that may have a branch this
    /// table lacks, or zero while none may. Such a unit restored branches, or it is a relay's and
    /// kept the record of a branch it could not ask the owner about, or it began to take a branch
    /// over that no table on this node tells of. As a change of the partition count ends, any unit
    /// here may have one that only another partition's view told of, which nobody looks at any more.
    needed: watch::Sender<u64>,
    /// What this node has yet to look for while the partition count changes. Set as the partition
    /// enters the change.
    doubts: OnceLock<Arc<BranchDoubts>>,
    /// The first question whose answer is new enough for whoever changes the state of all branches
    /// this table names, or zero while the table itself is. A unit here can have begun to take a
    /// branch over that only another table on this node tells of, and this table can have come back
    /// into use after another one was in its place.
    needed_to_change: watch::Sender<u64>,
    /// Whether this service replaced an earlier service of the same partition during an inherited
    /// partition transition and no statement has yet checked that every branch released to this
    /// partition has been taken over by the new owner. Whoever only lists branches does not wait.
    given_branches_pending: AtomicBool,
    /// The last question before a read of the owner's complete table that this node made by itself.
    /// The table it holds is no older than that question.
    read: watch::Sender<u64>,
    /// The last question the owner itself answered, by its word or with its complete table. By then
    /// it had made up for everything this node had missed.
    confirmed: watch::Sender<u64>,
    /// The turn to ask the owner. Whoever waits together shares one question.
    asking: Mutex<()>,
}

/// How many times a unit on this node came to have a branch that no table here may tell of, while
/// the partition count changes, and how many of these doubts are settled.
///
/// An answer about one table settles none of them. The branch can come to that table's partition
/// after it, and leave another one before that one's owner answers. Only a search does that begins
/// after the doubt and goes across all partitions the branch can be in.
///
/// The next owner of a partition tells no more of such a branch than the one before. So all services
/// of the partition that this node has during the change share its doubts.
#[derive(Debug)]
pub(super) struct BranchDoubts {
    raised: watch::Sender<u64>,
    settled: watch::Sender<u64>,
}

impl BranchDoubts {
    fn new() -> Self {
        Self {
            raised: watch::channel(0).0,
            settled: watch::channel(0).0,
        }
    }

    /// A unit came to have such a branch.
    fn raise(&self) {
        self.raised.send_modify(|raised| {
            *raised = raised
                .checked_add(1)
                .assured("the units of a node come to have fewer than 2^64 branches");
        });
    }

    /// How many doubts there were until now. A search that begins after this call settles them.
    pub(super) fn raised(&self) -> u64 {
        *self.raised.borrow()
    }

    /// A search has ended that began when `raised` doubts were there.
    pub(super) fn settle(&self, raised: u64) {
        TableConfirmation::raise(&self.settled, raised);
    }

    /// Whether a doubt came after the last search began that has ended.
    fn are_open(&self) -> bool {
        *self.raised.borrow() > *self.settled.borrow()
    }
}

impl TableConfirmation {
    pub(super) fn new() -> Self {
        Self {
            asked: watch::channel(0).0,
            needed: watch::channel(0).0,
            doubts: OnceLock::new(),
            needed_to_change: watch::channel(0).0,
            given_branches_pending: AtomicBool::new(false),
            read: watch::channel(0).0,
            confirmed: watch::channel(0).0,
            asking: Mutex::new(()),
        }
    }

    /// The first question that will be asked from now on.
    pub(super) fn next_question(&self) -> u64 {
        Self::after(*self.asked.borrow())
    }

    /// The first question that will be asked from now on, for a unit that may have a branch this
    /// table lacks. Nobody on this node lists branches by the table before the answer.
    fn need_answer(&self) -> u64 {
        let question = self.next_question();
        Self::raise(&self.needed, question);
        if let Some(doubts) = self.doubts() {
            doubts.raise();
        }
        question
    }

    /// The partition enters a change of the partition count. `former` is of the service that this
    /// node had of the partition in the same change before, if any.
    pub(super) fn enter_change(&self, former: Option<&Self>) {
        let doubts = match former.and_then(Self::doubts) {
            Some(doubts) => doubts.clone(),
            None => Arc::new(BranchDoubts::new()),
        };
        self.doubts
            .set(doubts)
            .assured("a partition's service enters its change once, before it is installed");
    }

    /// What this node has yet to look for, once the partition takes part in a change.
    pub(super) fn doubts(&self) -> Option<&Arc<BranchDoubts>> {
        self.doubts.get()
    }

    /// From now on nobody changes the state of the branches this table names before the owner
    /// answered a question that is asked after this call. Whoever only lists them does not wait.
    fn need_answer_to_change(&self) {
        Self::raise(&self.needed_to_change, self.next_question());
    }

    /// Whether the table is new enough for whoever changes the state of all branches it names.
    fn serves_changes(&self) -> bool {
        self.is_current(*self.needed_to_change.borrow())
    }

    /// Requires the next statement that changes state by this table to check whether another
    /// partition still holds a released branch given to this partition that the new owner lacks.
    pub(super) fn need_given_branches_check(&self) {
        self.given_branches_pending.store(true, Ordering::Release);
    }

    /// Whether a statement must check for branches released to this partition before going by this
    /// table.
    fn needs_given_branches_check(&self) -> bool {
        self.given_branches_pending.load(Ordering::Acquire)
    }

    /// Records that this service's table has been checked for branches released to this partition,
    /// or that the partition has left its transition.
    pub(super) fn given_branches_checked(&self) {
        self.given_branches_pending.store(false, Ordering::Release);
    }

    /// The question that a unit still needs an answer to, while the table may lack a branch the
    /// unit has.
    fn unanswered(&self) -> Option<u64> {
        let needed = *self.needed.borrow();
        (!self.is_current(needed)).then_some(needed)
    }

    fn after(question: u64) -> u64 {
        question
            .checked_add(1)
            .assured("a node asks fewer than 2^64 questions about one table")
    }

    /// Numbers a question that is asked now.
    pub(super) fn begin_question(&self) -> u64 {
        let mut question = 0;
        self.asked.send_modify(|asked| {
            *asked = Self::after(*asked);
            question = *asked;
        });
        question
    }

    /// This node holds a complete table of the owner that it began to read by itself after
    /// `question` was asked.
    pub(super) fn table_read(&self, question: u64) {
        Self::raise(&self.read, question);
    }

    /// The owner answered `question`, by its word or with its complete table.
    pub(super) fn owner_answered(&self, question: u64) {
        Self::raise(&self.confirmed, question);
    }

    fn raise(last: &watch::Sender<u64>, question: u64) {
        last.send_if_modified(|last| {
            if *last >= question {
                return false;
            }
            *last = question;
            true
        });
    }

    /// Whether the owner answered `question` or a later one.
    fn is_confirmed(&self, question: u64) -> bool {
        *self.confirmed.borrow() >= question
    }

    /// Whether the table on this node is one the owner had after `question` was asked.
    fn is_current(&self, question: u64) -> bool {
        self.is_confirmed(question) || *self.read.borrow() >= question
    }

    /// Resolves once the owner answered `question` or a later one, at once when it did already. It
    /// asks nothing itself.
    async fn until_confirmed(&self, question: u64) {
        let mut confirmed = self.confirmed.subscribe();
        confirmed
            .wait_for(|confirmed| *confirmed >= question)
            .await
            .verified("this confirmation keeps its sender for as long as it is borrowed");
    }

    /// Asks with `ask`, again and again, until the owner answered `needed` or a later question. Its
    /// complete table answers it as well, and can arrive whatever the asking waits for.
    pub(super) async fn confirm<Asked>(&self, needed: u64, ask: impl Fn() -> Asked)
    where
        Asked: Future<Output = TableAnswer>,
    {
        let asking = async {
            let _turn = self.asking.lock().await;
            while !self.is_confirmed(needed) {
                nervix_primitives::task::consume_budget().await;
                let question = self.begin_question();
                match ask().await {
                    TableAnswer::Confirmed => self.owner_answered(question),
                    TableAnswer::Unconfirmed => {}
                }
            }
        };
        nervix_primitives::select! {
            biased;
            () = self.until_confirmed(needed) => {}
            () = asking => {}
        }
    }
}

/// What this node last heard from the owner of a partition.
///
/// An owner that begins sends its complete table to every node that follows it, whatever they had of
/// the partition before. So as long as this stays the same, no other owner began, as far as this
/// node can know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OwnersWord {
    /// This node's service of the partition, which it installs anew for another owner and for each
    /// one that begins here.
    service: u64,
    /// The last question of that service that the owner answered.
    answered: u64,
}

/// A table that another node owns, and the first question whose answer is new enough for a unit
/// that goes by it.
struct FollowedTable {
    service: Arc<ParametrizerPartitionService>,
    question: u64,
}

impl FollowedTable {
    /// Whether the table is one its owner had after the unit asked for it.
    fn is_current(&self) -> bool {
        self.service.confirmation.is_current(self.question)
    }

    /// Whether the owner itself confirmed the table after the unit asked for it.
    fn is_confirmed(&self) -> bool {
        self.service.confirmation.is_confirmed(self.question)
    }

    /// Returns once the owner confirmed the table after the unit asked for it, or once this node
    /// goes by the table no longer.
    async fn confirm(&self, runtime: &Runtime) {
        let asking = self
            .service
            .confirmation
            .confirm(self.question, || runtime.ask_table_owner(&self.service));
        nervix_primitives::select! {
            biased;
            () = runtime.until_unfollowed(&self.service) => {}
            () = asking => {}
        }
    }
}

impl std::fmt::Debug for FollowedTable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FollowedTable")
            .field("subject", &self.service.subject)
            .field("question", &self.question)
            .finish()
    }
}

/// How the owners' confirmation of all tables between which a change of the partition count moves
/// branches ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ChangeConfirmation {
    /// Every owner confirmed the table this node has of its partition.
    Confirmed,
    /// The partitions here left the change before that. Every branch is in its own partition then,
    /// whose table alone tells of it.
    Over,
}

/// Tables on this node that decide about branches of one unit and that other nodes own.
#[derive(Debug)]
pub(in crate::runtime) struct FollowedTables {
    tables: Vec<FollowedTable>,
    /// The change of the partition count in which branches move from one of these tables to
    /// another, if they do.
    change: Option<PartitionCountChange>,
}

/// A change of a parametrizer's partition count, as one unit takes part in it.
#[derive(Debug)]
struct PartitionCountChange {
    domain: DomainName,
    transition: UnitPartitionTransition,
}

/// What this node has of the partitions between which a change of the partition count moves
/// branches.
enum TablesOfChange {
    /// The service of each partition. These are the tables that other nodes own.
    Followed(Vec<FollowedTable>),
    /// A plan took a partition's service out of its place. A plan that fails puts it back, and one
    /// that ends the change has the other partitions leave it next.
    Incomplete,
    /// The partitions here left the change, so nobody here takes a branch for ended by it any more.
    Over,
}

/// The tables on this node that decide about the branches of one unit and that other nodes own.
pub(in crate::runtime) struct UnitTables {
    /// The table of the unit's own partition. It alone decides about each key it names of those the
    /// unit has under the present partition count.
    pub(in crate::runtime) own: FollowedTables,
    /// The tables of the other partitions, while the count changes. A branch the unit still holds
    /// for another partition can be in any of them, and so can one of its own whose partition has
    /// yet to take it over.
    pub(in crate::runtime) others: FollowedTables,
}

impl FollowedTables {
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// Whether each table is one its owner had after the unit asked for these tables.
    ///
    /// Of tables between which branches move this says too little: a branch can have left one that
    /// arrived late for one that had arrived before. So those are current only once
    /// [`Self::confirm`] returned.
    pub(in crate::runtime) fn are_current(&self) -> bool {
        self.change.is_none() && self.tables.iter().all(FollowedTable::is_current)
    }

    /// Returns once each table is one its owner confirmed after the unit asked for these tables, or
    /// one this node goes by no longer.
    ///
    /// It waits for as long as an owner is away, or until a plan names the next one: nobody else
    /// can say what the table lacks. A table that takes the place of one of these reaches this node
    /// after the unit asked, and so does whatever a later owner sends.
    ///
    /// Where branches move between the tables, none of them moved unnoticed by then.
    pub(in crate::runtime) async fn confirm(&self, runtime: &Runtime) {
        // What the owners answer here counts for the questions below as well. Once the change is
        // over, no branch moves between these tables any more, and those questions suffice.
        if let Some(PartitionCountChange { domain, transition }) = &self.change {
            runtime.locate_branches(domain, transition).await;
        }
        for table in &self.tables {
            nervix_primitives::task::consume_budget().await;
            table.confirm(runtime).await;
        }
    }
}

impl ParametrizerPartitionService {
    /// What this node last heard from the partition's owner, once it has a table of it.
    pub(super) fn last_word(&self) -> Option<OwnersWord> {
        self.followed_view()?;
        Some(OwnersWord {
            service: self.generation,
            answered: *self.confirmation.confirmed.borrow(),
        })
    }

    /// The table by which this node lists the partition's branches, once it has the scheduled
    /// owner's and no unit here may run a branch that the table lacks.
    ///
    /// While the partition count changes, the tables of the partitions that a branch can move
    /// between tell of it together: one of them names it, or notes that it left. Whoever lists
    /// branches then goes by all of them.
    fn settled_view(&self) -> Option<StdArc<BranchTableView>> {
        // Judged before the view is read, which is then as new as the units need it.
        if self.change_to_search().is_some() || self.confirmation.unanswered().is_some() {
            return None;
        }
        self.followed_view()
    }

    /// The partition's part in a change of the partition count, while a unit here may have a branch
    /// that no table on this node tells of and that nobody has looked for since.
    fn change_to_search(&self) -> Option<Arc<UnitPartitionTransition>> {
        if !self.confirmation.doubts()?.are_open() {
            return None;
        }
        self.view.load().change().cloned()
    }

    /// From now on nobody on this node lists the partition's branches by the table it has, before
    /// the owner answered a question that is asked after this call. While the partition count
    /// changes, nobody does before a search that begins after this call has ended.
    pub(super) fn need_answer(&self) {
        if !self.decides_here {
            self.confirmation.need_answer();
        }
    }

    /// From now on no statement changes the state of the partition's branches by the table this
    /// node has, before the owner answered a question that is asked after this call.
    pub(super) fn need_answer_to_change(&self) {
        if !self.decides_here {
            self.confirmation.need_answer_to_change();
        }
    }

    /// The table by which a statement changes the state of the partition's branches:
    /// [`Self::settled_view`], once it is also new enough for whoever changes their state.
    fn view_to_change(&self) -> Option<StdArc<BranchTableView>> {
        // Judged before the view is read, as in `settled_view`.
        if !self.confirmation.serves_changes() || self.confirmation.needs_given_branches_check() {
            return None;
        }
        self.settled_view()
    }

    /// [`Self::settled_view`] once there is one. It asks for nothing that is missing.
    async fn until_settled(&self) -> StdArc<BranchTableView> {
        // Joined before the table is judged, so nothing that settles it meanwhile goes unnoticed.
        let mut changes = self.changes();
        let mut searches = self
            .confirmation
            .doubts()
            .map(|doubts| doubts.settled.subscribe());
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(table) = self.settled_view() {
                return table;
            }
            let searched = async {
                match &mut searches {
                    Some(searches) => searches.changed().await,
                    None => std::future::pending().await,
                }
            };
            let announced = nervix_primitives::select! {
                biased;
                changed = changes.changed() => changed,
                settled = searched => settled,
            };
            announced.verified("the service that announces its tables is borrowed here");
        }
    }
}

impl Runtime {
    /// The table by which this node lists the branches of the partition `unit`.
    ///
    /// A node that was out of reach keeps its table and does not know that it missed a change. A
    /// unit that restores branches there then runs one that the table lacks, and so does a relay's
    /// unit that keeps the record of a branch it could not ask the owner about. Whoever went by the
    /// table would leave that branch out. So the table is pending until it is as new as such a unit
    /// needs it, as it is while the owner's has not reached this node. While the partition count
    /// changes, the branch can be in another partition by then, so the table is pending until this
    /// node has looked for it there as well.
    pub(in crate::runtime) fn settled_branch_table(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> error_stack::Result<StdArc<BranchTableView>, BranchOwnershipError> {
        self.installed_partition_service(domain, parametrizer, unit)?
            .settled_view()
            .ok_or_else(|| Report::new(BranchOwnershipError::TablePending))
    }

    /// [`Self::settled_branch_table`] once the table is no longer pending. It fails when this node
    /// has not installed the partition, or drops it meanwhile.
    ///
    /// Whoever waits here has the owner asked for what is missing. An owner tells a node that
    /// begins to follow it nothing by itself while no branch comes or goes, and the unit that
    /// needed an answer can end before it got one.
    ///
    /// While the partition count changes, that is a search across the partitions whose branches can
    /// come to this one. No other partition's owner holds the wait up.
    pub(in crate::runtime) async fn until_branch_table_settles(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> error_stack::Result<StdArc<BranchTableView>, BranchOwnershipError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let service = self.installed_partition_service(domain, parametrizer, unit)?;
            let asking = async {
                if let Some(change) = service.change_to_search() {
                    let among = change.units_moving_here();
                    // Once the change is over, the owner's answer alone settles the table, and the
                    // next round asks for it.
                    self.locate_branches_among(domain, &change, &among).await;
                    return;
                }
                match service.confirmation.unanswered() {
                    Some(question) => {
                        service
                            .confirmation
                            .confirm(question, || self.ask_table_owner(&service))
                            .await;
                    }
                    None => {
                        self.ask_for_partition_table(domain, parametrizer, unit)
                            .await;
                    }
                }
            };
            nervix_primitives::select! {
                biased;
                // A change that settles nothing leaves the question on its way. Branches of a busy
                // partition come and go faster than its owner answers.
                table = service.until_settled() => return Ok(table),
                () = self.until_unfollowed(&service) => {}
                () = asking => {}
            }
        }
    }

    /// The table by which a statement goes that changes the state of the branches of the partition
    /// `unit`, or nothing while this node has none that is new enough for that. It is as new as the
    /// units on this node need it. Whether it is as new as the statement needs it, only
    /// [`Self::confirm_partition_table`] tells.
    pub(in crate::runtime) fn branch_table_to_change(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Option<StdArc<BranchTableView>> {
        self.installed_partition_service(domain, parametrizer, unit)
            .ok()?
            .view_to_change()
    }

    /// [`Self::branch_table_to_change`] of the partition `unit` in `transition`, for as long as that
    /// partition takes part in the change here. Only until then does the view note which branches
    /// left the partition. [`Self::locate_branches`] tells whether it is as new as the statement
    /// needs it.
    pub(in crate::runtime) fn moving_branch_table_to_change(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
    ) -> Option<StdArc<BranchTableView>> {
        let subject = transition.partition_of(domain, unit);
        let table = self
            .installed_service_of_epoch(&subject)?
            .view_to_change()?;
        table.takes_part_in_change().then_some(table)
    }

    /// Has the owner of the partition `unit` confirm the table this node has of it, after this call
    /// began. That takes for as long as the owner is away. It fails when this node has not installed
    /// the partition, or drops it meanwhile.
    ///
    /// Nobody else waits for this answer: whoever lists the partition's branches goes on by the
    /// table this node has.
    pub(in crate::runtime) async fn confirm_partition_table(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let service = self.installed_partition_service(domain, parametrizer, unit)?;
            if service.decides_here {
                return Ok(());
            }
            let question = service.confirmation.next_question();
            let table = FollowedTable { service, question };
            table.confirm(self).await;
            if table.is_confirmed() {
                return Ok(());
            }
            // A plan put another service in the place of this one, whose table is asked about next.
        }
    }

    /// This node's services of `partitions` that its units go by. While it installs a plan with
    /// another partition epoch, these are the services of the epoch before too, until that plan is
    /// in place.
    pub(super) fn partition_services_in_use(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        partitions: BTreeSet<Unit>,
    ) -> Vec<Arc<ParametrizerPartitionService>> {
        let mut services = Vec::new();
        for partition in partitions {
            let installed = self.installed_partition_service(domain, parametrizer, partition);
            let routed = self.routed_partition_service(domain, parametrizer, partition);
            match (installed, routed) {
                (Ok(installed), Some(routed)) => {
                    if installed.generation != routed.generation {
                        services.push(routed);
                    }
                    services.push(installed);
                }
                (Ok(service), None) | (Err(_), Some(service)) => services.push(service),
                (Err(_), None) => {}
            }
        }
        services
    }

    /// The tables of `parametrizer` that decide about the branches of `unit` and that this node
    /// follows. While the partition count changes, a branch may still belong to a partition of the
    /// previous count. Only an answer to a question that is asked after this call counts for them,
    /// and until it came, nobody on this node lists branches by such a table. In a change, nobody
    /// does before a search across its partitions has ended either.
    pub(in crate::runtime) fn followed_partition_tables(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        transition: Option<&UnitPartitionTransition>,
    ) -> UnitTables {
        let mut partitions = match transition {
            Some(transition) => transition.units(),
            None => BTreeSet::new(),
        };
        partitions.insert(unit);
        let services = self.partition_services_in_use(domain, parametrizer, partitions);
        let change = transition.map(|transition| PartitionCountChange {
            domain: domain.clone(),
            transition: transition.clone(),
        });
        let mut tables = UnitTables {
            own: FollowedTables {
                tables: Vec::new(),
                change: None,
            },
            others: FollowedTables {
                tables: Vec::new(),
                change,
            },
        };
        for service in services {
            if service.decides_here {
                continue;
            }
            // While the count changes, the unit first compares the keys of its own partition with
            // the table of the epoch it runs in.
            let decides_own_keys = match transition {
                Some(transition) => {
                    service.subject.unit == unit && service.subject.epoch == transition.epoch
                }
                None => true,
            };
            let deciding = if decides_own_keys {
                &mut tables.own
            } else {
                &mut tables.others
            };
            let question = service.confirmation.need_answer();
            deciding.tables.push(FollowedTable { service, question });
        }
        tables
    }

    /// Has the owners of the partitions `among` in `transition` confirm the tables this node has of
    /// them, after this call began. That takes for as long as one of them is away. It also ends once
    /// the partitions here left the change: no look across their views finds that a branch ended
    /// then.
    ///
    /// A plan can replace a service meanwhile, and one that fails puts an earlier service back. The
    /// table this node goes by then is asked about in turn.
    pub(super) async fn confirm_partition_tables(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        among: &BTreeSet<Unit>,
    ) -> ChangeConfirmation {
        // Subscribed before the services are read, so what is installed since ends the wait.
        let mut revisions = self.installed_revisions(domain);
        let mut services = self
            .inner
            .handoff_releases
            .subscribe(HandoffRelease::ServicesChanged);
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.tables_of_change(domain, transition, among) {
                TablesOfChange::Followed(tables) => {
                    for table in &tables {
                        nervix_primitives::task::consume_budget().await;
                        nervix_primitives::select! {
                            biased;
                            // Its owner can stay away for long, and says nothing more about the
                            // branches of another partition.
                            () = self.until_out_of_change(&table.service) => {}
                            () = table.confirm(self) => {}
                        }
                    }
                    if tables.iter().all(FollowedTable::is_confirmed) {
                        return ChangeConfirmation::Confirmed;
                    }
                }
                TablesOfChange::Incomplete => {
                    nervix_primitives::select! {
                        biased;
                        () = revision_changed(&mut revisions) => {}
                        _ = services.changed() => {}
                    }
                }
                TablesOfChange::Over => return ChangeConfirmation::Over,
            }
        }
    }

    /// What this node has of the partitions `among` in `transition`. Only an answer to a question
    /// that is asked after this call counts for the tables.
    fn tables_of_change(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        among: &BTreeSet<Unit>,
    ) -> TablesOfChange {
        let mut tables = Vec::new();
        let mut incomplete = false;
        for &unit in among {
            let subject = transition.partition_of(domain, unit);
            let Some(service) = self.installed_service_of_epoch(&subject) else {
                incomplete = true;
                continue;
            };
            if !service.view.load().takes_part_in_change() {
                return TablesOfChange::Over;
            }
            if service.decides_here {
                continue;
            }
            let question = service.confirmation.next_question();
            tables.push(FollowedTable { service, question });
        }
        if incomplete {
            return TablesOfChange::Incomplete;
        }
        TablesOfChange::Followed(tables)
    }

    /// The service of the partition `unit` in the epoch by which this node's plan routes branches
    /// to it, if the plan does.
    fn routed_partition_service(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Option<Arc<ParametrizerPartitionService>> {
        let epoch = {
            let execution = self.inner.executions.get(domain)?;
            let node = NodeRef::new(ModelKind::Parametrizer, ModelName::from(parametrizer));
            if !execution
                .revision
                .nodes
                .get(&node)?
                .units
                .contains_key(&unit)
            {
                return None;
            }
            execution.revision.partition_epoch_of(parametrizer)
        };
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch,
        };
        self.branch_partition_service(&subject).ok()
    }

    /// Whether this node still goes by the table of `service`: it installs the service, or keeps it
    /// from the epoch before while its plan routes by that epoch.
    fn follows_table_of(&self, service: &ParametrizerPartitionService) -> bool {
        let subject = &service.subject;
        if let Some(installed) = self.installed_service_of_epoch(subject)
            && installed.generation == service.generation
        {
            return true;
        }
        let routed =
            self.routed_partition_service(&subject.domain, &subject.parametrizer, subject.unit);
        match routed {
            Some(routed) => routed.generation == service.generation,
            None => false,
        }
    }

    /// Resolves once a plan this node installed replaced `service` or left its partition out.
    async fn until_unfollowed(&self, service: &ParametrizerPartitionService) {
        self.until_a_plan_ends(&service.subject.domain, || self.follows_table_of(service))
            .await;
    }

    /// Resolves once a plan this node installed ended the part of `service` in a change of the
    /// partition count.
    async fn until_out_of_change(&self, service: &ParametrizerPartitionService) {
        self.until_a_plan_ends(&service.subject.domain, || {
            service.view.load().takes_part_in_change()
        })
        .await;
    }

    /// Resolves once `lasts` holds no more, which only a plan for `domain` that this node installs
    /// can bring about.
    async fn until_a_plan_ends(&self, domain: &DomainName, lasts: impl Fn() -> bool) {
        // Subscribed before the plan and the services are read, so what is installed since ends the
        // wait.
        let mut revisions = self.installed_revisions(domain);
        let mut services = self
            .inner
            .handoff_releases
            .subscribe(HandoffRelease::ServicesChanged);
        while lasts() {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                () = revision_changed(&mut revisions) => {}
                _ = services.changed() => {}
            }
        }
    }

    /// Asks the owner of `service`'s partition one question about this node's table of it. When the
    /// owner confirms nothing, it returns once the next question can fare better.
    async fn ask_table_owner(&self, service: &ParametrizerPartitionService) -> TableAnswer {
        match self.request_table_confirmation(service).await {
            Ok(()) => TableAnswer::Confirmed,
            Err(error) => {
                self.until_table_owner_may_confirm(service, &error).await;
                TableAnswer::Unconfirmed
            }
        }
    }

    /// Asks the owner of `service`'s partition whether this node's table is still the owner's. An
    /// owner tells its followers of a branch in one round and answers no question during it, so its
    /// answer also says that the round which told this node of a branch is over.
    pub(super) async fn request_table_confirmation(
        &self,
        service: &ParametrizerPartitionService,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let dispatcher = self
            .inner
            .remote_dispatcher
            .load_full()
            .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
        let owner = &service.scheduled_owner;
        // The transport sends a question that failed on the way again, as soon as a connection to
        // the owner can carry it, until the owner answers or its run or its membership ends.
        let response = dispatcher
            .retry::<BranchOwnershipRequest>(owner)
            .until_answered(|| {
                let question = BranchOwnershipRequest::ConfirmTable {
                    subject: service.subject.clone(),
                    held: service.held_table(),
                };
                dispatcher.request(owner, question)
            })
            .await
            .change_context(BranchOwnershipError::Request)?;
        match response.result {
            Ok(BranchOwnershipAnswer::TableConfirmed) => Ok(()),
            Ok(_) => Err(Report::new(BranchOwnershipError::UnexpectedAnswer)),
            Err(refusal) => Err(Report::new(BranchOwnershipError::from(refusal))),
        }
    }

    /// Waits after a question about the table of `service` that failed with `error` until the next
    /// one can fare better. When none can, it waits for good, and only a plan that names another
    /// owner ends the question, which the caller waits for beside this.
    async fn until_table_owner_may_confirm(
        &self,
        service: &ParametrizerPartitionService,
        error: &Report<BranchOwnershipError>,
    ) {
        let owner = &service.scheduled_owner;
        if let BranchOwnershipError::Refused(_) | BranchOwnershipError::OwnerRunsNoGraph =
            error.current_context()
        {
            tracing::debug!(
                domain = service.subject.domain.as_str(),
                parametrizer = service.subject.parametrizer.as_str(),
                unit = ?service.subject.unit,
                %owner,
                error = %format_args!("{error:#}"),
                "the owner of a parametrizer partition did not confirm its branch table yet"
            );
            nervix_primitives::declare_timer!(
                retry,
                "Ask the partition's owner about its branch table again after it refused, as it \
                 does while its node still installs the partition or cannot store its registry",
                setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                    self.branch_follow_retry_interval()
                )
            )
            .await;
            return;
        }
        match RetryEnd::of(error) {
            // The owner's node restarted, and its next run can answer.
            Some(RetryEnd::RunEnded) => return,
            Some(RetryEnd::MemberLeft) => {
                if let Some(dispatcher) = self.inner.remote_dispatcher.load_full() {
                    dispatcher.target_returned(owner).await;
                    return;
                }
            }
            // This node stops, and the units that wait here end with it.
            Some(RetryEnd::TransportStopped | RetryEnd::CallerStopped) => {}
            Some(RetryEnd::Unavoidable | RetryEnd::DeadlinePassed) | None => {
                self.events().report_error(format!(
                    "node '{owner}', the owner of a partition of parametrizer '{}' in domain \
                     '{}', cannot be asked about its branch table: {error:#}",
                    service.subject.parametrizer.as_str(),
                    service.subject.domain.as_str(),
                ));
            }
        }
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
#[path = "confirmation_tests.rs"]
mod tests;
