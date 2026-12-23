//! Reading a state table in the order of its partitions, branch keys and rows.
//!
//! Layer: control plane.
//! - **Owns.** The `SHOW` commands of materialized relays and stateful processors, which unit is
//!   asked for the next page and for how much of the reply, when a reply ends, and the
//!   continuation it ends with.
//! - **Depends on.** The plan of a read, the pages of the units that keep the table, their Row
//!   frames and their merge, and the client's typed inspection envelope.
//! - **Must not know.** How a unit finds its rows, how a page travels, how a continuation is
//!   sealed, or how the keys of a parametrizer move between units.
//!
//! A reply takes one lane after another and one page at a time, and ends when it is full or when
//! its time is up. It then says how far the read has come, by the values the last examined branch
//! and row stand at. Nothing of the read is kept between two replies: the next one looks up each
//! branch when its turn comes, and finds what the branch holds then.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

mod frames;
mod lanes;
mod merge;
mod owner;
mod plan;

use std::{collections::BTreeMap, num::NonZeroU64};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    StateInspection, StateInspectionRefusal, StateInspectionResult, StateRowFrame, StateTablePage,
};
use nervix_execution::{CpuForm, CpuSemaphore, MemoryClass};
use nervix_interconnect::ReadStateTablePage;
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName, DomainNodeRef,
    InspectionFormat, ModelKind, NodeRef, ShowProcessorState, ShowRelayMaterializedState,
    StateInspectedProcessor, StateInspectionRejection, StateTableBranchPosition,
    StateTablePosition, StateTableReach, Unit,
};
use nervix_primitives::{
    sync::Arc,
    time::{Instant, timeout_at},
};

use self::{
    frames::{FrameLayout, PageBounds, PageWriteError, WrittenPage},
    lanes::{Lane, UnreadLanes},
    merge::{FramedPage, MergedRound, ReplyRoom, merged},
    owner::{PageAsk, PageTime, TableSearch},
    plan::{ContinuationPlan, TablePlan, TableQuery, TableStatement},
};
use super::inspection_pages::{inspection_refusal, rendered_inspection};
use crate::{
    application::{command_result::CommandResult, session_service::SessionServiceImpl},
    runtime::{
        state_inspection_exchange::receive_state_table_page,
        state_table_read::{RemoteStateTableReply, StateTablePage as UnitPage},
    },
    state_inspection_cursor::StateInspectionCursor,
};

impl SessionServiceImpl {
    /// Answers `SHOW <processor kind> ... STATE`.
    pub(in crate::application) async fn show_processor_state(
        &self,
        domain: &DomainName,
        show: ShowProcessorState,
    ) -> CommandResult {
        let statement = TableStatement {
            domain,
            entity: &inspected_node(&show.processor),
            table: &show.table,
            condition: show.where_clause.as_ref(),
            page: show.page.as_ref(),
        };
        self.show_state_table(statement, show.format).await
    }

    /// Answers `SHOW RELAY ... MATERIALIZED STATE`.
    pub(in crate::application) async fn show_stream_materialized_state(
        &self,
        domain: &DomainName,
        show: ShowRelayMaterializedState,
    ) -> CommandResult {
        let statement = TableStatement {
            domain,
            entity: &NodeRef::new(ModelKind::Relay, show.relay.clone()),
            table: &show.table,
            condition: show.where_clause.as_ref(),
            page: show.page.as_ref(),
        };
        self.show_state_table(statement, show.format).await
    }

    async fn show_state_table(
        &self,
        statement: TableStatement<'_>,
        format: InspectionFormat,
    ) -> CommandResult {
        let settings = self.inner.runtime.state_inspection_settings();
        let deadline = Instant::now()
            .checked_add(*settings.read_timeout.value())
            .assured("the inspection read deadline is a bounded setting");
        let result = match self.state_table_reply(statement, deadline).await {
            Ok(table) => StateInspectionResult::Table(table),
            Err(refusal) => StateInspectionResult::Rejected(refusal),
        };
        let NodeRef { kind, identifier } = statement.entity.clone();
        let entity = DomainNodeRef::node_in(statement.domain.clone(), kind, identifier);
        rendered_inspection(
            StateInspection {
                entity: entity.into(),
                result,
            },
            format,
            &self.inner.session_limits,
        )
    }

    /// One reply of `statement`: the rows found until `deadline`, or as many as a reply holds.
    async fn state_table_reply(
        &self,
        statement: TableStatement<'_>,
        deadline: Instant,
    ) -> Result<StateTablePage, StateInspectionRefusal> {
        // Only a read that could not even be planned in time has nothing to answer with. Every
        // step after it ends in time with what it has.
        let planned = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(deadline, self.table_plan(statement))
        )
        .await;
        let TablePlan {
            query,
            columns,
            unread,
            owners,
            rows,
            limits,
            continuation,
        } = match planned {
            Ok(plan) => plan?,
            Err(_) => return Err(StateInspectionRejection::Deadline.into()),
        };
        let ContinuationPlan {
            secret,
            scope,
            cursor,
        } = continuation;
        let mut reply = TableReply {
            service: self,
            incarnations: self.live_node_incarnations().await,
            frame: Arc::new(FrameLayout::of(&query, limits)),
            query,
            owners,
            search: None,
            deadline,
            frames: Vec::new(),
            room: ReplyRoom {
                rows,
                bytes: limits.transfer_bytes(),
            },
        };
        let continuation = match reply.read(unread, cursor).await? {
            Some(cursor) => {
                let limit = limits.string_bytes();
                let token = self
                    .seal_continuation(secret.as_ref(), &scope, &cursor, limit)
                    .await?;
                Some(token)
            }
            None => None,
        };
        let frames = reply.frames;
        Ok(StateTablePage {
            table: statement.table.clone(),
            columns,
            rows: u64::try_from(frames.len()).assured("a count of rows in memory fits u64"),
            frames,
            continuation,
        })
    }
}

/// The node a `SHOW <kind> <name> STATE` names.
fn inspected_node(processor: &StateInspectedProcessor) -> NodeRef {
    match processor {
        StateInspectedProcessor::Inferencer(name) => {
            NodeRef::new(ModelKind::Inferencer, name.clone())
        }
        StateInspectedProcessor::Reorderer(name) => {
            NodeRef::new(ModelKind::Reorderer, name.clone())
        }
        StateInspectedProcessor::Correlator(name) => {
            NodeRef::new(ModelKind::Correlator, name.clone())
        }
        StateInspectedProcessor::Deduplicator(name) => {
            NodeRef::new(ModelKind::Deduplicator, name.clone())
        }
        StateInspectedProcessor::WindowProcessor(name) => {
            NodeRef::new(ModelKind::WindowProcessor, name.clone())
        }
    }
}

/// One reply of a read while its rows come together.
struct TableReply<'a> {
    service: &'a SessionServiceImpl,
    query: TableQuery,
    /// The node each unit of the table runs on.
    owners: BTreeMap<Unit, ClusterNodeName>,
    /// The runs gossip listed live when the reply began, which its pages are asked of.
    incarnations: BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    frame: Arc<FrameLayout>,
    /// How this node looks for rows in the units it keeps itself, once the read comes to one.
    search: Option<TableSearch>,
    /// The instant the reply stops looking for rows.
    deadline: Instant,
    frames: Vec<StateRowFrame>,
    room: ReplyRoom,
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

impl TableReply<'_> {
    /// Reads the lanes of `unread` until the reply is full, its time is up or no lane is left. A
    /// read that has not come to the table's end answers with the cursor that goes on from there.
    async fn read(
        &mut self,
        unread: UnreadLanes,
        mut cursor: StateInspectionCursor,
    ) -> Result<Option<StateInspectionCursor>, StateInspectionRejection> {
        let UnreadLanes { lanes, mut after } = unread;
        // Every reply asks for a page, however little time planning has left it.
        let mut asked = false;
        for lane in &lanes {
            loop {
                nervix_primitives::task::consume_budget().await;
                let full = self.room.rows == 0 || self.room.bytes == 0;
                if full || asked && Instant::now() >= self.deadline {
                    return Ok(Some(cursor));
                }
                asked = true;
                let round = match self.round(lane, after.as_ref()).await? {
                    Round::Read(round) => round,
                    Round::Unexamined => return Ok(Some(cursor)),
                    // Another reply has all of its room for the row.
                    Round::TooLarge if !self.frames.is_empty() => return Ok(Some(cursor)),
                    Round::TooLarge => return Err(StateInspectionRejection::ReplyTooLarge),
                };
                let MergedRound {
                    frames,
                    room,
                    reached,
                } = round;
                self.frames.extend(frames);
                self.room = room;
                cursor.position = Some(StateTablePosition {
                    lane: lane.id,
                    reached: reached.clone(),
                });
                after = match reached {
                    StateTableReach::End => None,
                    StateTableReach::Branch(position) => Some(position),
                };
                if after.is_none() {
                    break;
                }
            }
        }
        Ok(None)
    }

    /// Asks every unit that can hold branches of `lane` for a page from `after` on, and puts the
    /// pages together.
    async fn round(
        &mut self,
        lane: &Lane,
        after: Option<&StateTableBranchPosition>,
    ) -> Result<Round, StateInspectionRejection> {
        let mut pages = Vec::with_capacity(lane.sources.len());
        let mut until = None;
        // What the units not asked yet may take of the reply, in equal parts.
        let mut bytes = self.room.bytes;
        let mut left = lane.sources.len();
        for &source in &lane.sources {
            nervix_primitives::task::consume_budget().await;
            let ask = PageAsk {
                source,
                names_every_branch: lane.names_every_branch(),
                after: after.cloned(),
                until: until.clone(),
                rows: self.room.rows,
                bytes: reply_bytes(bytes / left),
                time: self.part_of_time(left),
            };
            let mut answer = self.written_page(&ask).await?;
            if lane.names_every_branch() && matches!(answer, PageAnswer::TooLarge) {
                // The unit's first row takes more than its part. It may take the whole reply when
                // the others have no copy of its branch that counts.
                let whole = PageAsk {
                    rows: 1,
                    bytes: reply_bytes(self.room.bytes),
                    time: self.part_of_time(left),
                    ..ask
                };
                answer = self.written_page(&whole).await?;
            }
            let written = match answer {
                PageAnswer::Written(written) => written,
                PageAnswer::Unexamined => return Ok(Round::Unexamined),
                PageAnswer::TooLarge => return Ok(Round::TooLarge),
            };
            bytes = match bytes.checked_sub(written.bytes) {
                Some(bytes) => bytes,
                // One row took more than what was meant for the units that are left.
                None => 0,
            };
            if let StateTableReach::Branch(position) = &written.page.reached {
                until = position.branch.clone();
            }
            pages.push(written.page);
            left = left
                .checked_sub(1)
                .verified("the loop counts the sources of the lane down");
        }
        self.merged_round(pages).await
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
                executor.charge_nothing(MemoryClass::Bulk),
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

    /// The time of the next of `left` units. Each looks for rows for an equal part of the time that
    /// is left, so that the first ones cannot use up the time of every reply. One that has to wait
    /// to begin does so for as long as the reply has time.
    fn part_of_time(&self, left: usize) -> PageTime {
        let now = Instant::now();
        let left = u32::try_from(left).assured("a table has fewer units than u32 counts");
        let part = self.deadline.saturating_duration_since(now) / left;
        PageTime {
            deadline: now
                .checked_add(part)
                .verified("a part of the time until the deadline ends before the deadline"),
            begins_by: self.deadline,
        }
    }

    /// The page `ask` describes, its rows written as Row frames.
    async fn written_page(
        &mut self,
        ask: &PageAsk,
    ) -> Result<PageAnswer, StateInspectionRejection> {
        let mut page = match self.unit_page(ask).await {
            Ok(page) => page,
            Err(StateInspectionRejection::ReplyTooLarge) => return Ok(PageAnswer::TooLarge),
            Err(reason) => return Err(reason),
        };
        let Some(reached) = page.reached.take() else {
            return Ok(PageAnswer::Unexamined);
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
                executor.charge_nothing(MemoryClass::Bulk),
                move |_charge, cancellation| {
                    frame.written(page, reached, source, &bounds, cancellation)
                },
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
            reason => Err(reason),
        }
    }

    /// The page `ask` describes, read here when this node keeps the unit and asked of its owner
    /// otherwise.
    async fn unit_page(&mut self, ask: &PageAsk) -> Result<UnitPage, StateInspectionRejection> {
        let owner = self
            .owners
            .get(&ask.source.unit)
            .ok_or(StateInspectionRejection::OwnerUnavailable)?;
        let service = self.service;
        if owner == service.inner.consensus.local_node_id() {
            let search = match self.search.take() {
                Some(search) => search,
                None => service.table_search(&self.query)?,
            };
            let search = self.search.insert(search);
            return service.local_table_page(&self.query, search, ask).await;
        }
        let incarnation = self
            .incarnations
            .get(owner)
            .copied()
            .ok_or(StateInspectionRejection::OwnerUnavailable)?;
        let executor = service.inner.runtime.inspection_executor();
        let rows = u64::try_from(ask.rows).assured("a row limit in memory fits u64");
        let now = Instant::now();
        let request = ReadStateTablePage {
            domain: self.query.domain.clone(),
            table: self.query.columns.table.clone(),
            unit: ask.source.unit,
            schema: self.query.schema,
            epoch: self.query.partitions.epoch,
            copies: ask.source.copies,
            names_every_branch: ask.names_every_branch,
            where_clause: self.query.condition.clone(),
            after: ask.after.clone(),
            until: ask.until.clone(),
            max_rows: NonZeroU64::new(rows).verified("a full reply asks for no page"),
            max_bytes: ask.bytes,
            preferred_body_bytes: RemoteStateTableReply::preferred_body_bytes(executor),
            examines_for: ask.time.deadline.saturating_duration_since(now),
            begins_within: ask.time.begins_by.saturating_duration_since(now),
            target: ClusterNodeIdentity::new(owner.clone(), incarnation),
        };
        // The owner answers with what it has once its time is up, so only its end leaves the
        // request unanswered.
        let stream = service
            .inner
            .interconnect
            .request_stream(owner, request.clone())
            .await
            .map_err(|error| {
                inspection_refusal(error, StateInspectionRejection::OwnerUnavailable)
            })?;
        let received = receive_state_table_page(
            executor,
            stream,
            &request,
            &self.query.layout,
            self.deadline,
        )
        .await
        .map_err(|error| inspection_refusal(error, StateInspectionRejection::OwnerUnavailable))?;
        match received {
            // The page found no memory on this node in time, so nothing of it has been read.
            Err(StateInspectionRejection::Deadline) => Ok(UnitPage::unexamined()),
            received => received,
        }
    }
}

/// `bytes` of a reply as a page is asked for them.
fn reply_bytes(bytes: usize) -> u32 {
    u32::try_from(bytes).assured("the session's transfer limit fits u32")
}
