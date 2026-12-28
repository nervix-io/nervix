//! The copy a reorderer branch keeps of the rows it holds, and the rows a branch continues with
//! from one.
//!
//! Layer: data plane.
//! - **Owns.** When a branch publishes what it holds and when it publishes that it holds nothing
//!   more, which published rows a branch of its key's lifetime continues with, and the
//!   acknowledgement roots those rows start.
//! - **Depends on.** The branch's route buffers and flush deadlines, published generations, the
//!   rule by which state follows the lifetimes of a branch key, the hold until the branch's
//!   partition lists it, the domain's clock and its root tracker.
//! - **Must not know.** How a copy is encoded, persisted or replicated, how a partition decides
//!   its branches, or what a route does with the rows it releases.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "carries a branch's published held rows")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(
        plans,
        reason = "carries rows of validated schemas and typed route plans"
    )
)]

use std::collections::{BTreeMap, VecDeque};

use nervix_branches::{BranchLifetime, PublishedLifetime, StateOpening, StateRemoval};
use nervix_execution::CooperativeUnits;

use super::*;
use crate::runtime::{
    branch_listing::{BranchListing, HeldRelease},
    branch_work::WorkOrigin,
    reorderer_state::{HeldRoute, HeldRowSchemas, ReordererGeneration, ReplicatedReordererState},
};

/// What a branch may still publish of the rows it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Publishing {
    /// What its routes hold.
    HeldRows,
    /// Nothing for now. A planned move carries the empty copy the branch published for it. The
    /// rows its routes still hold are cut once the move is committed, and are published again when
    /// it is abandoned.
    HandedOver,
    /// Nothing. The branch published that it holds no more, or left the last copy as it was: the
    /// one another lifetime of its key published, or its own when an enforced stop ended it. What
    /// its routes still hold ends with it.
    Ended,
}

/// The rows one reorderer branch published last, and whether the branch may publish and pass on
/// the rows it holds.
///
/// The rows themselves stay in the branch's route buffers, which the branch task alone changes.
/// The snapshot task, replicas and the next task for the branch read what is published here.
#[derive(Debug)]
pub(in crate::runtime) struct HeldRowsCopy {
    publication: Arc<ReplicatedReordererState>,
    schemas: Arc<HeldRowSchemas>,
    incarnation: u64,
    publishing: Publishing,
    release: HeldRelease,
}

/// Where a branch puts the rows it continues with, and what they start with there.
pub(in crate::runtime) struct ResumedRowTarget<'a> {
    pub(in crate::runtime) key: &'a Option<BranchKey>,
    pub(in crate::runtime) clock: &'a DomainClock,
    /// The domain's time as the branch continues.
    pub(in crate::runtime) snapshot: &'a DomainExecutionSnapshot,
    /// Where every row starts an acknowledgement root of its own and is counted in its branch. The
    /// share the row carried belonged to a source that was answered already, or that sends the row
    /// again.
    pub(in crate::runtime) roots: &'a NewRowRoots,
    pub(in crate::runtime) routes: &'a mut [RelayProcessorOutputNode],
    pub(in crate::runtime) buffers: &'a mut [ReordererOutputBuffer],
}

/// Why a branch could not continue with the rows its copy holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(in crate::runtime) enum HeldRowsResumeError {
    #[error("the copy lays its rows out for another input schema or order key")]
    Layout,
    #[error("the copy's routes name more held batches than it holds")]
    RouteBatches,
}

/// One route a branch continues with, and the first of the copy's batches it holds.
struct ResumedRoute {
    index: usize,
    first_batch: usize,
}

impl HeldRowsCopy {
    /// The copy of a branch of `incarnation` that opens its state, and the rows it continues with,
    /// as [`BranchLifetime::opening`] decides: those its own lifetime published, or none.
    ///
    /// Rows an earlier lifetime published are withdrawn, so a returning key never passes on a
    /// predecessor's rows. Rows a later lifetime published stay for the branch they belong to: a
    /// unit restored from a list of branches older than the key's present branch opens the
    /// lifetime that branch replaced.
    ///
    /// Rows the previous task for the branch took in and never published ended with that task, so
    /// the branch starts with nothing left to publish.
    pub(in crate::runtime) fn open(
        publication: Arc<ReplicatedReordererState>,
        schemas: Arc<HeldRowSchemas>,
        incarnation: u64,
    ) -> (Self, Option<ReordererGeneration>) {
        publication.generations.discard_live_changes();
        let lifetime = BranchLifetime::new(Some(incarnation));
        let published = publication.generations.load();
        let continued = match &published.value {
            Some(value) => match lifetime.opening(BranchLifetime::new(Some(value.incarnation))) {
                StateOpening::Continue => Some(value.clone()),
                StateOpening::Leave => None,
                StateOpening::Withdraw => {
                    publication.publish(None);
                    None
                }
            },
            None => None,
        };
        let copy = Self {
            publication,
            schemas,
            incarnation,
            publishing: Publishing::HeldRows,
            release: HeldRelease::default(),
        };
        (copy, continued)
    }

    /// Put the rows of `continued` back into the routes they were held by, each with the time it
    /// was received at and the flush deadline of its route, and return the arrival sequence the
    /// branch's next row takes.
    ///
    /// A route is the one that sends to the same relay. Rows held only by routes the reorderer no
    /// longer has end here, and a route the copy does not name starts empty.
    ///
    /// The domain can have started again at an earlier time than the copy was taken at. A row
    /// received later than now then counts as received now: the rows that arrive behind it leave
    /// with it, and would otherwise wait until the domain reached that time again.
    pub(in crate::runtime) async fn resume(
        &mut self,
        continued: ReordererGeneration,
        target: ResumedRowTarget<'_>,
    ) -> error_stack::Result<u64, HeldRowsResumeError> {
        if continued.schemas != self.schemas {
            return Err(Report::new(HeldRowsResumeError::Layout));
        }
        let batches = continued.batches.entries();
        let mut stored: BTreeMap<RelayName, VecDeque<HeldRoute>> = BTreeMap::new();
        for route in continued.routes {
            stored
                .entry(route.relay.clone())
                .or_default()
                .push_back(route);
        }
        let mut resumed = Vec::with_capacity(target.routes.len());
        for (index, route) in target.routes.iter_mut().enumerate() {
            let Some(held) = stored.get_mut(&route.relay).and_then(VecDeque::pop_front) else {
                continue;
            };
            if held.batches == 0 {
                continue;
            }
            let first_batch = batches
                .len()
                .checked_sub(held.batches)
                .ok_or_else(|| Report::new(HeldRowsResumeError::RouteBatches))?;
            if let Some(flush_at) = held.flush_at
                && let Some(policy) = route.flush_policy
            {
                route
                    .flush_timer
                    .resume(policy, target.clock, target.snapshot, flush_at);
            }
            resumed.push(ResumedRoute { index, first_batch });
        }
        let now = target.snapshot.now();
        let mut units = CooperativeUnits::new();
        for (position, held) in batches.into_iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let mut holders = Vec::with_capacity(resumed.len());
            for route in &resumed {
                if route.first_batch <= position {
                    holders.push(route.index);
                }
            }
            if holders.is_empty() {
                continue;
            }
            let rows = held.metadata.len();
            let mut acks = Vec::with_capacity(rows);
            for _ in 0..rows {
                units.item().await;
                // The copy does not say which rows the branch's own generator made. All of them count
                // as accepted, so the branch lives until the last one is through.
                acks.push(target.roots.start(WorkOrigin::Accepted));
            }
            let batch = RelayRecordBatch::from_runtime_batch(
                Arc::clone(self.schemas.input()),
                target.key.clone(),
                RuntimeRecordBatch::clone(&held.batch),
                held.metadata.clone(),
                acks,
            )
            .assured(
                "a held batch has the layout compared above and one pair of watermarks and one \
                 root for each of its rows",
            );
            let attached = batch.into_attached_fanout(holders.len());
            for (index, route_batch) in holders.into_iter().zip(attached) {
                target.buffers[index].push(
                    route_batch,
                    Arc::clone(&held.row_order),
                    held.received_at.min(now),
                );
            }
        }
        // Only a parametrized branch can have been removed since its copy was taken.
        let holds_rows = target.buffers.iter().any(|buffer| !buffer.is_empty());
        if holds_rows && target.key.is_some() {
            self.release.await_listing();
        }
        Ok(continued.next_arrival_sequence)
    }

    pub(in crate::runtime) fn publication(&self) -> &Arc<ReplicatedReordererState> {
        &self.publication
    }

    /// Whether the routes may release what they hold.
    pub(in crate::runtime) fn may_release(&self) -> bool {
        self.release.is_open()
    }

    /// The signal the routes wait for, while they may release nothing.
    pub(in crate::runtime) fn awaited_listing(&self) -> Option<BranchListing> {
        self.release.awaited_listing()
    }

    /// The branch's partition lists the branch, so the rows it continued with are its own to pass
    /// on.
    pub(in crate::runtime) fn listed(&mut self) {
        self.release.open();
    }

    /// What the branch holds changed since its last publication.
    pub(in crate::runtime) fn mark_changed(&self) {
        self.publication.generations.mark_live_dirty();
    }

    /// The lifetime of the branch key this branch belongs to.
    fn lifetime(&self) -> BranchLifetime {
        BranchLifetime::new(Some(self.incarnation))
    }

    /// The lifetime the rows published last belong to, or none when none are published.
    fn published_lifetime(&self) -> Option<BranchLifetime> {
        let published = self.publication.generations.load();
        let value = published.value.as_ref()?;
        Some(BranchLifetime::new(Some(value.incarnation)))
    }

    /// Begin the copy of a branch the unit has just created for its key, as
    /// [`BranchLifetime::beginning`] decides: rows another lifetime of the key published are
    /// withdrawn, a later one's included. The partition's list names a branch before a unit creates
    /// it, so the branch may pass on the rows its own lifetime published.
    pub(in crate::runtime) fn begin(&mut self) {
        self.listed();
        let Some(published) = self.published_lifetime() else {
            return;
        };
        if let StateOpening::Withdraw = self.lifetime().beginning(published) {
            self.publication.publish(None);
        }
    }

    /// Publish what the branch's routes hold at `taken_at`, the end of one of its events.
    ///
    /// Nothing is copied but a few pointers for each route. While neither the last publication nor
    /// the branch holds a row there is nothing to save, so a reorderer whose routes release every
    /// row at once writes and sends nothing. A branch that ended publishes nothing either, and one
    /// that handed over its rows stays changed until [`Self::take_back`].
    pub(in crate::runtime) fn publish(
        &self,
        next_arrival_sequence: u64,
        routes: &[RelayProcessorOutputNode],
        buffers: &mut [ReordererOutputBuffer],
        taken_at: Timestamp,
    ) {
        match self.publishing {
            Publishing::HeldRows => {}
            Publishing::HandedOver => return,
            Publishing::Ended => {
                self.publication.generations.discard_live_changes();
                return;
            }
        }
        let holds_nothing = buffers.iter().all(ReordererOutputBuffer::is_empty);
        if holds_nothing && !self.publishes_rows() {
            self.publication.generations.discard_live_changes();
            return;
        }
        let mut held = Vec::with_capacity(buffers.len());
        // Every batch the branch took reached every route, and a route releases everything it
        // holds at once, so each route holds the end of what the fullest route holds.
        let mut fullest = None;
        let mut most_batches = 0;
        for (index, (route, buffer)) in routes.iter().zip(buffers.iter()).enumerate() {
            let batches = buffer.held_batches();
            if batches > most_batches {
                most_batches = batches;
                fullest = Some(index);
            }
            held.push(HeldRoute {
                relay: route.relay.clone(),
                batches,
                rows: buffer.held_rows(),
                flush_at: RouteFlush::of(route).due_at(taken_at),
            });
        }
        let batches = match fullest {
            Some(index) => buffers[index].held_snapshot(),
            None => HeldRowsSnapshot::default(),
        };
        let generation = ReordererGeneration {
            incarnation: self.incarnation,
            next_arrival_sequence,
            batches,
            routes: held,
            schemas: Arc::clone(&self.schemas),
        };
        let owner_bytes = generation.owner_bytes();
        self.publication
            .publish_with_memory(Some(generation), None, owner_bytes);
    }

    /// Whether the last publication holds a row.
    fn publishes_rows(&self) -> bool {
        match &self.publication.generations.load().value {
            Some(generation) => generation.holds_rows(),
            None => false,
        }
    }

    /// Publish that the branch holds nothing more, before the rows it holds are cut: refused to
    /// their sources and reported, as every planned end of a branch does today. A copy that still
    /// held them would bring back a row its source also sends again.
    ///
    /// A branch whose last publication already holds nothing publishes nothing, and rows a later
    /// lifetime of the key published live on with it.
    pub(in crate::runtime) fn cut(&mut self) {
        self.publishing = Publishing::Ended;
        match self.published_lifetime() {
            Some(published) if self.lifetime().sees(published) != PublishedLifetime::Later => {
                self.publication.publish(None);
            }
            Some(_) | None => self.publication.generations.discard_live_changes(),
        }
    }

    /// Publish nothing more and leave the last publication as it is. An enforced stop ended the
    /// branch, and the next branch of its key continues with the rows that publication holds.
    pub(in crate::runtime) fn leave(&mut self) {
        self.publishing = Publishing::Ended;
        self.publication.generations.discard_live_changes();
    }

    /// Publish the copy a planned move carries: an empty one, because the branch cuts the rows it
    /// holds once the move is committed, as [`Self::cut`] says.
    ///
    /// The branch publishes nothing more while its unit is frozen for the move, so no later copy
    /// brings back a row the move cuts. It stays changed while it holds rows, for
    /// [`Self::take_back`]. Rows a later lifetime of the key published live on with it.
    pub(in crate::runtime) fn hand_over(&mut self, buffers: &[ReordererOutputBuffer]) {
        self.publishing = Publishing::HandedOver;
        if let Some(published) = self.published_lifetime()
            && self.lifetime().sees(published) == PublishedLifetime::Later
        {
            return;
        }
        self.publication.publish(None);
        if !buffers.iter().all(ReordererOutputBuffer::is_empty) {
            self.mark_changed();
        }
    }

    /// The branch's unit takes work again, so the planned move the branch handed its rows over for
    /// was abandoned: its next publication holds them again.
    pub(in crate::runtime) fn take_back(&mut self) {
        if self.publishing == Publishing::HandedOver {
            self.publishing = Publishing::HeldRows;
        }
    }

    /// Publish the empty copy a branch leaves when its partition removes it, as
    /// [`BranchLifetime::removal`] decides: rows a later lifetime of the key published live on with
    /// it.
    pub(in crate::runtime) fn evict(&mut self) {
        self.publishing = Publishing::Ended;
        let removal = match self.published_lifetime() {
            Some(published) => self.lifetime().removal(published),
            None => StateRemoval::Withdraw,
        };
        match removal {
            StateRemoval::Withdraw => self.publication.publish(None),
            StateRemoval::Leave => self.publication.generations.discard_live_changes(),
        }
    }
}

/// Report at `info` that a restore of `reorderer` in `domain` continued `branches` branches with the
/// rows of their last copies.
///
/// A copy lacks the rows its branch took in after it. A source that was not answered for them sends
/// them again, and those of any other source are lost.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one processor restore reports the branches it continued once"
    )
)]
pub(in crate::runtime) fn report_continued_branches(
    domain: &DomainName,
    reorderer: &ModelName,
    branches: usize,
) {
    if branches == 0 {
        return;
    }
    info!(
        domain = domain.as_str(),
        reorderer = reorderer.as_str(),
        branches,
        "reorderer branches continued with the rows of their last copies; a row a branch took in \
         after its copy is lost unless its source sends it again"
    );
}

/// Report at `info` the `branches` branches of `reorderer` in `domain` that ended although a restore
/// had brought them back with rows, because their parametrizer partition's list of branches does not
/// name them.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one processor restore compares its branches with their partition's list once"
    )
)]
pub(in crate::runtime) fn report_lost_branches(
    domain: &DomainName,
    reorderer: &ModelName,
    branches: usize,
) {
    if branches == 0 {
        return;
    }
    info!(
        domain = domain.as_str(),
        reorderer = reorderer.as_str(),
        branches,
        "reorderer branches ended because their parametrizer's list of branches does not name \
         them; every row their copies held is lost"
    );
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "held_copy_tests.rs"]
pub(in crate::runtime) mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "held_copy_shuttle_tests.rs"]
mod shuttle_tests;
