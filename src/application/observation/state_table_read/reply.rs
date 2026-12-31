//! One reply of a state table read while its rows come together.
//!
//! Layer: control plane.
//! - **Owns.** Which unit is asked for the next page and for how much of the reply, how far the
//!   reply has come, when it ends, and whether a refused page ends it or has it planned again.
//! - **Depends on.** The planned units of the table and who answers for each, the pages of those
//!   units, their Row frames and their merge, and the time of a reply and its rounds.
//! - **Must not know.** How a statement is planned, how a unit finds its rows, how a page travels,
//!   or how a continuation is sealed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::num::{NonZeroU64, NonZeroUsize};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::StateRowFrame;
use nervix_execution::{CpuForm, CpuSemaphore, MemoryClass};
use nervix_interconnect::{
    ExchangeDeadline, InterconnectStreamRequest as _, ReadStateTablePage, RequestError,
    StateTablePageRefusal,
};
use nervix_models::{
    ClusterNodeIdentity, StateInspectionRejection, StateTableBranchFailure,
    StateTableBranchPosition, StateTablePosition, StateTableReach,
};
use nervix_primitives::sync::Arc;

use super::{
    frames::{FrameLayout, PageBounds, PageWriteError, WrittenPage},
    lanes::{Lane, UnreadLanes},
    merge::{FramedPage, MergedRound, ReplyRoom, merged},
    owner::{PageAsk, TableSearch},
    plan::{ReplyStart, TableUnits, UnitOwner},
    time::ReplyTime,
};
use crate::{
    application::{
        observation::inspection_pages::inspection_refusal, session_service::SessionServiceImpl,
    },
    runtime::{
        state_inspection_exchange::receive_state_table_page,
        state_table_read::{RemoteStateTableReply, StateTablePage as UnitPage},
    },
    state_inspection_cursor::StateInspectionCursor,
};

/// One reply of a read while its rows come together.
pub(super) struct TableReply<'a> {
    service: &'a SessionServiceImpl,
    /// The units the reply asks, as its latest plan has them.
    units: TableUnits,
    frame: Arc<FrameLayout>,
    /// How this node looks for rows in the units it keeps itself, once the read comes to one.
    search: Option<TableSearch>,
    time: ReplyTime,
    /// Where the read goes on.
    cursor: StateInspectionCursor,
    /// Whether the read has come any further than to where its statement begins.
    moved: bool,
    frames: Vec<StateRowFrame>,
    branch_failures: Vec<StateTableBranchFailure>,
    room: ReplyRoom,
}

/// How far one reply came.
pub(super) enum ReplyEnd {
    /// To the end of the table.
    Finished,
    /// The reply is full or its time is up, and the read goes on from its cursor.
    GoesOn,
}

/// What asking the units of a lane once has come to.
enum Round {
    Read(MergedRound),
    /// A unit had no time or memory to look at anything, so its branches are still to be read.
    Unexamined,
    /// The next row takes more than the reply has left.
    TooLarge,
}

/// What a unit answered with, its rows written for the reply.
enum PageAnswer {
    Written(WrittenPage),
    Unexamined,
    TooLarge,
}

impl<'a> TableReply<'a> {
    /// A reply that holds nothing yet. It reads from `cursor` on, holds at most `room` and looks for
    /// rows within `time`.
    pub(super) fn new(
        service: &'a SessionServiceImpl,
        units: TableUnits,
        cursor: StateInspectionCursor,
        room: ReplyRoom,
        time: ReplyTime,
    ) -> Self {
        let limits = service.inner.session_limits;
        Self {
            service,
            frame: Arc::new(FrameLayout::of(&units.query, limits)),
            units,
            search: None,
            time,
            cursor,
            moved: false,
            frames: Vec::new(),
            branch_failures: Vec::new(),
            room,
        }
    }

    /// Goes on by a later plan, which has the table's units as `units` and reads from `cursor` on.
    pub(super) fn follow(&mut self, units: TableUnits, cursor: StateInspectionCursor) {
        let limits = self.service.inner.session_limits;
        self.frame = Arc::new(FrameLayout::of(&units.query, limits));
        self.units = units;
        self.search = None;
        self.cursor = cursor;
    }

    /// Where a later plan of this reply begins.
    pub(super) fn start(&self) -> ReplyStart<'_> {
        if self.moved {
            ReplyStart::Reached(&self.cursor)
        } else {
            ReplyStart::Statement
        }
    }

    /// Where the read goes on after this reply.
    pub(super) fn cursor(&self) -> &StateInspectionCursor {
        &self.cursor
    }

    pub(super) fn into_parts(self) -> (Vec<StateRowFrame>, Vec<StateTableBranchFailure>) {
        (self.frames, self.branch_failures)
    }

    /// Reads the lanes of `unread` until the reply is full, no lane is left, or the time is up and
    /// the read has come further. A refusal that a later committed state can explain has the reply
    /// planned again.
    pub(super) async fn read(
        &mut self,
        unread: UnreadLanes,
    ) -> Result<ReplyEnd, StateTablePageRefusal> {
        let UnreadLanes { lanes, mut after } = unread;
        for lane in &lanes {
            loop {
                nervix_primitives::task::consume_budget().await;
                let full = self.room.rows == 0 || self.room.bytes == 0;
                if full || self.moved && self.time.is_over() {
                    return Ok(ReplyEnd::GoesOn);
                }
                let round = match self.round(lane, after.as_ref()).await {
                    Ok(Round::Read(round)) => round,
                    Ok(Round::Unexamined) => return Ok(ReplyEnd::GoesOn),
                    // Another reply has all of its room for the row.
                    Ok(Round::TooLarge) if !self.frames.is_empty() => {
                        return Ok(ReplyEnd::GoesOn);
                    }
                    Ok(Round::TooLarge) => {
                        return Err(StateInspectionRejection::ReplyTooLarge.into());
                    }
                    Err(StateTablePageRefusal::Rejected(reason)) => {
                        let planned = self.units.revision;
                        return Err(self.service.page_refusal(reason, planned).await);
                    }
                    Err(refusal @ StateTablePageRefusal::Superseded { .. }) => {
                        return Err(refusal);
                    }
                };
                let MergedRound {
                    frames,
                    branch_failures,
                    room,
                    reached,
                } = round;
                self.frames.extend(frames);
                for failure in branch_failures {
                    if !self.branch_failures.contains(&failure) {
                        self.branch_failures.push(failure);
                    }
                }
                self.room = room;
                self.cursor.position = Some(StateTablePosition {
                    lane: lane.id,
                    reached: reached.clone(),
                });
                self.moved = true;
                after = match reached {
                    StateTableReach::End => None,
                    StateTableReach::Branch(position) => Some(position),
                };
                if after.is_none() {
                    break;
                }
            }
        }
        Ok(ReplyEnd::Finished)
    }

    /// Asks every unit that can hold branches of `lane` for a page from `after` on, and puts the
    /// pages together.
    async fn round(
        &mut self,
        lane: &Lane,
        after: Option<&StateTableBranchPosition>,
    ) -> Result<Round, StateTablePageRefusal> {
        let mut pages = Vec::with_capacity(lane.sources.len());
        let mut until = None;
        // What the units not asked yet may take of the reply, in equal parts.
        let mut bytes = self.room.bytes;
        let mut left = lane.sources.len();
        let time = if self.moved {
            self.time.later_round()
        } else {
            self.time.first_round(left)
        };
        for &source in &lane.sources {
            nervix_primitives::task::consume_budget().await;
            let ask = PageAsk {
                source,
                names_every_branch: lane.names_every_branch(),
                after: after.cloned(),
                until: until.clone(),
                rows: NonZeroUsize::new(self.room.rows).verified("a full reply asks for no page"),
                bytes: reply_bytes(bytes / left),
                time: time.page(left),
            };
            let mut answer = self.written_page(&ask).await?;
            if lane.names_every_branch() && matches!(answer, PageAnswer::TooLarge) {
                // The unit's first row takes more than its part. It may take the whole reply when
                // the others have no copy of its branch that counts.
                let whole = PageAsk {
                    rows: NonZeroUsize::MIN,
                    bytes: reply_bytes(self.room.bytes),
                    time: time.page(left),
                    ..ask
                };
                answer = self.written_page(&whole).await?;
            }
            let written = match answer {
                PageAnswer::Written(written) => written,
                PageAnswer::Unexamined => return Ok(Round::Unexamined),
                PageAnswer::TooLarge => return Ok(Round::TooLarge),
            };
            bytes = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "one row may take what was meant for the units that are left, down to nothing",
                bytes.saturating_sub(written.bytes)
            );
            if let StateTableReach::Branch(position) = &written.page.reached {
                until = position.branch.clone();
            }
            pages.push(written.page);
            left = left
                .checked_sub(1)
                .verified("the loop counts the sources of the lane down");
        }
        let round = self.merged_round(pages).await?;
        Ok(round)
    }

    /// Puts the pages of a lane together, on this worker as long as they name few branches.
    async fn merged_round(
        &self,
        pages: Vec<FramedPage>,
    ) -> Result<Round, StateInspectionRejection> {
        let mut branches = 0_usize;
        for page in &pages {
            branches = branches
                .checked_add(page.branches.len())
                .assured("the branches of pages in memory are counted by their allocations");
        }
        let form = CpuForm::for_items(branches, CpuSemaphore::Control);
        let room = self.room;
        let executor = self.service.inner.runtime.inspection_executor();
        let round = executor
            .run(
                form,
                executor.charge_nothing(MemoryClass::Commands),
                move |_charge, cancellation| merged(pages, room, cancellation),
            )
            .await
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        match round {
            Ok(Some(round)) => Ok(Round::Read(round)),
            Ok(None) => Ok(Round::TooLarge),
            Err(error) => Err(inspection_refusal(
                error,
                StateInspectionRejection::NotReady,
            )),
        }
    }

    /// The page `ask` describes, its rows written as Row frames.
    async fn written_page(&mut self, ask: &PageAsk) -> Result<PageAnswer, StateTablePageRefusal> {
        let page = match self.unit_page(ask).await {
            Ok(Some(page)) => page,
            Ok(None) => return Ok(PageAnswer::Unexamined),
            Err(StateTablePageRefusal::Rejected(StateInspectionRejection::ReplyTooLarge)) => {
                return Ok(PageAnswer::TooLarge);
            }
            Err(refusal) => return Err(refusal),
        };
        let frame = self.frame.clone();
        let source = ask.source;
        let bounds = PageBounds {
            after: ask.after.clone(),
            until: ask.until.clone(),
            bytes: usize::try_from(ask.bytes).assured("a part of the session's limit fits usize"),
        };
        let executor = self.service.inner.runtime.inspection_executor();
        // The rows hold their own charge until they are written, and the job holds the rows.
        let written = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                executor.charge_nothing(MemoryClass::Commands),
                move |_charge, cancellation| frame.written(page, source, &bounds, cancellation),
            )
            .await
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?;
        let error = match written {
            Ok(written) => return Ok(PageAnswer::Written(written)),
            Err(error) => error,
        };
        let reason = match error.current_context() {
            PageWriteError::TooLarge | PageWriteError::Row => {
                StateInspectionRejection::ReplyTooLarge
            }
            PageWriteError::Cancelled => StateInspectionRejection::Deadline,
            PageWriteError::Order | PageWriteError::Key | PageWriteError::Columns => {
                StateInspectionRejection::NotReady
            }
        };
        match inspection_refusal(error, reason) {
            StateInspectionRejection::ReplyTooLarge => Ok(PageAnswer::TooLarge),
            reason => Err(reason.into()),
        }
    }

    /// The page `ask` describes, read here when this node keeps the unit and asked of its owner
    /// otherwise. Nothing when the page has waited for others as long as it may and has examined
    /// nothing yet.
    async fn unit_page(
        &mut self,
        ask: &PageAsk,
    ) -> Result<Option<UnitPage>, StateTablePageRefusal> {
        #[cfg(feature = "testing")]
        self.service
            .inner
            .runtime
            .fault_injection()
            .pause_state_table_page_if_armed(
                nervix_models::DomainNodeRef::new(
                    self.units.query.domain.clone(),
                    self.units.query.columns.table.entity(),
                ),
                ask.source.unit,
            )
            .await;
        let owner = self
            .units
            .owners
            .get(&ask.source.unit)
            .ok_or(StateInspectionRejection::OwnerUnavailable)?;
        if let UnitOwner::Remote(owner) = owner {
            return self.remote_page(owner, ask).await;
        }
        let page = self
            .service
            .local_table_page(&self.units.query, &mut self.search, ask)
            .await?;
        Ok(page)
    }

    /// The page `ask` describes, asked of `owner`, which keeps the unit. Nothing as in
    /// [`Self::unit_page`].
    async fn remote_page(
        &self,
        owner: &ClusterNodeIdentity,
        ask: &PageAsk,
    ) -> Result<Option<UnitPage>, StateTablePageRefusal> {
        let TableUnits {
            revision, query, ..
        } = &self.units;
        let interconnect = &self.service.inner.interconnect;
        let executor = self.service.inner.runtime.inspection_executor();
        let request = ReadStateTablePage {
            domain: query.domain.clone(),
            table: query.columns.table.clone(),
            unit: ask.source.unit,
            control_revision: *revision,
            schema: query.schema,
            partitioning: query.partitions.partitioning(),
            copies: ask.source.copies,
            names_every_branch: ask.names_every_branch,
            where_clause: query.condition.clone(),
            after: ask.after.clone(),
            until: ask.until.clone(),
            max_rows: NonZeroU64::try_from(ask.rows).assured("a row limit in memory fits u64"),
            max_bytes: ask.bytes,
            preferred_body_bytes: RemoteStateTableReply::preferred_body_bytes(executor),
            examines_for: ask.time.examines_for(),
            target: owner.clone(),
        };
        // Until the owner has examined something, the page may only be waiting: for a stream or for
        // memory on this node, or for whatever the owner waits for, which learns from the request
        // how much of the time is left. After that the owner answers with what it has once it may
        // examine no more, and only its end leaves the request unanswered.
        let waits_until = ExchangeDeadline::Caller(ask.time.begins_by);
        let opened = interconnect
            .request_stream_waiting_until(owner.node_id(), waits_until, || ReadStateTablePage {
                examines_for: ask.time.examines_for(),
                ..request.clone()
            })
            .await;
        let stream = match opened {
            Ok(stream) => stream,
            Err(error) => return self.unopened_page(owner, error),
        };
        let received = receive_state_table_page(
            executor,
            stream,
            &request,
            &query.layout,
            self.time.waits_for_memory(),
        )
        .await
        .map_err(|error| inspection_refusal(error, StateInspectionRejection::OwnerUnavailable))?;
        match received {
            Ok(page) => Ok(Some(page)),
            // The page found no memory on this node in time, so nothing of it has been read.
            Err(StateTablePageRefusal::Rejected(StateInspectionRejection::Deadline)) => Ok(None),
            Err(refusal) => Err(refusal),
        }
    }

    /// What it means to the reply that `error` left the request for a page of `owner` unanswered.
    ///
    /// While this node is connected to the owner, the page may have waited as long as it may for a
    /// stream, for memory on either node or for whatever its owner waits for. The unit has examined
    /// nothing then, and the next reply asks it again. A node without a connection is one the read
    /// cannot reach.
    fn unopened_page(
        &self,
        owner: &ClusterNodeIdentity,
        error: Report<RequestError>,
    ) -> Result<Option<UnitPage>, StateTablePageRefusal> {
        if let RequestError::DeadlinePassed { .. } = error.current_context() {
            let mut link = self.service.inner.interconnect.link(owner.node_id());
            if link.current().is_usable(ReadStateTablePage::CLASS) {
                return Ok(None);
            }
        }
        let reason = inspection_refusal(error, StateInspectionRejection::OwnerUnavailable);
        Err(reason.into())
    }
}

/// `bytes` of a reply as a page is asked for them.
fn reply_bytes(bytes: usize) -> u32 {
    u32::try_from(bytes).assured("the session's transfer limit fits u32")
}
