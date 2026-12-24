//! What a node answers to a read of a state table whose units it keeps.
//!
//! Layer: control plane.
//! - **Owns.** How this node looks for the rows a read selects, when it runs a unit as the
//!   committed state has it, the memory and the time a page may take, answering the pages other
//!   nodes ask for, and telling a read whose plan a later committed state has outdated.
//! - **Depends on.** The table's committed layout and the state this node has applied, the data
//!   plane's page read, the condition compiler, the key seek and the page exchange.
//! - **Must not know.** What other units answer, how pages become a reply, Row frames or
//!   continuations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::pin::pin;

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_consensus::{AppliedUnit, CommittedUnit};
use nervix_execution::{Executor, MemoryClass};
use nervix_interconnect::{
    ReadStateTablePage, StatePageTime, StateTablePageRefusal, StreamHandlerError, StreamingResponse,
};
use nervix_models::{
    BranchKeyPosition, DomainName, NodeUnitRef, ScheduledUnit, StateInspectionRejection,
    StateTableBranchPosition, StateTableRef, Unit,
};
use nervix_primitives::time::{Instant, timeout_at};

use super::{lanes::LaneSource, plan::TableQuery, refusal::judged_refusal};
use crate::{
    application::{
        AppError,
        observation::{
            inspection_pages::{inspection_refusal, owner_page_refusal, within_owner_page_shares},
            state_table_plan::partition_number_of_unit,
            state_table_seek::BranchSeek,
        },
        session_service::SessionServiceImpl,
    },
    runtime::{
        ProcessorStateTableFilter,
        state_inspection_exchange::stream_state_table_page,
        state_table_filter::CompiledStateTableFilter,
        state_table_read::{
            ReadProgress, ReadUnit, RemoteStateTableReply, StateTablePage, StateTablePageBounds,
            StateTableRead, StateTableReply, StateTableSeek,
        },
    },
};

/// How this node looks for the rows a read of a table selects.
pub(super) struct TableSearch {
    condition: Option<CompiledStateTableFilter>,
    seek: BranchSeek,
}

/// One page of a table, asked of the unit that keeps it.
#[derive(Debug, Clone)]
pub(super) struct PageAsk {
    pub(super) source: LaneSource,
    /// Whether the page names every branch it finds, also those none of whose rows it holds.
    pub(super) names_every_branch: bool,
    pub(super) after: Option<StateTableBranchPosition>,
    /// The last branch the page may read.
    pub(super) until: Option<BranchKeyPosition>,
    pub(super) rows: usize,
    pub(super) bytes: u32,
    pub(super) time: PageTime,
}

/// How long a unit may take for one page.
#[derive(Debug, Clone, Copy)]
pub(super) struct PageTime {
    /// The instant the unit stops examining rows and answers with what it has.
    pub(super) deadline: Instant,
    /// The instant a page that has examined nothing stops waiting for what it needs to begin.
    pub(super) begins_by: Instant,
}

/// A page of a unit this node keeps, and how the node looks for its rows.
struct KeptPage<'a> {
    query: &'a TableQuery,
    search: &'a TableSearch,
    ask: &'a PageAsk,
    /// How the committed state places the unit on this node.
    placed: &'a ScheduledUnit,
}

impl SessionServiceImpl {
    /// How this node looks for the rows `query` selects.
    pub(super) fn table_search(
        &self,
        query: &TableQuery,
    ) -> Result<TableSearch, StateInspectionRejection> {
        let condition = match &query.condition {
            Some(condition) => {
                let functions = self.inner.runtime.udf_executor(&query.domain);
                let filter = CompiledStateTableFilter::compile(
                    condition,
                    query.scopes(),
                    functions.as_ref(),
                )
                .map_err(|error| {
                    inspection_refusal(error, StateInspectionRejection::InvalidCondition)
                })?;
                Some(filter)
            }
            None => None,
        };
        Ok(TableSearch {
            condition,
            seek: BranchSeek::of(query.condition.as_ref(), query.branch_fields()),
        })
    }

    /// The page `ask` describes, for a reply this node puts together itself.
    pub(super) async fn local_table_page(
        &self,
        query: &TableQuery,
        search: &TableSearch,
        ask: &PageAsk,
    ) -> Result<StateTablePage, StateInspectionRejection> {
        let executor = self.inner.runtime.inspection_executor();
        let reply = StateTableReply::Local;
        let rows = u64::try_from(ask.rows).assured("a row limit in memory fits u64");
        let share = reply.initial_share(executor, rows, u64::from(ask.bytes));
        let progress = &ReadProgress::default();
        let read = ReadUnit {
            domain: &query.domain,
            table: &query.columns.table,
            unit: ask.source.unit,
            schema: query.schema,
            epoch: query.partitions.epoch,
            copies: ask.source.copies,
        };
        let page = async {
            let placed = match self.settled_unit(read).await {
                Ok(placed) => placed,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let page = &KeptPage {
                query,
                search,
                ask,
                placed: &placed,
            };
            within_owner_page_shares(executor, share, |page_executor| async move {
                progress.begin();
                self.unit_page(&page_executor, page, reply, progress).await
            })
            .await
        };
        let page = begun_in_time(ask.time, progress, page).await;
        self.note_examined(
            &query.domain,
            &query.columns.table,
            ask.source.unit,
            progress,
        );
        match page {
            Some(Ok(answer)) => answer,
            Some(Err(refusal)) => Err(owner_page_refusal(refusal)),
            None => Ok(StateTablePage::unexamined()),
        }
    }

    /// How the committed state places the unit of `read` on this node, once the node runs the unit
    /// so and shows the branch tables that a page of it walks.
    ///
    /// A node applies a committed state before it has installed all of it. Until then it may still
    /// keep an old copy of a unit that has just moved to it, or none. A later state can also take
    /// the unit away while a page waits, so the wait looks at the committed state again whenever
    /// that changes. It holds nothing, and its caller bounds it.
    async fn settled_unit(
        &self,
        read: ReadUnit<'_>,
    ) -> Result<ScheduledUnit, StateInspectionRejection> {
        let consensus = &self.inner.consensus;
        let unit = NodeUnitRef::new(read.table.entity(), read.unit);
        loop {
            nervix_primitives::task::consume_budget().await;
            let AppliedUnit {
                revision,
                unit: committed,
            } = consensus.applied_unit(read.domain, &unit).await;
            let Some(CommittedUnit {
                schema,
                epoch,
                placement,
            }) = committed
            else {
                return Err(StateInspectionRejection::OwnerUnavailable);
            };
            if !placement.is_primary_on(consensus.local_node_id()) {
                return Err(StateInspectionRejection::OwnerUnavailable);
            }
            if schema != read.schema || epoch != read.epoch {
                return Err(StateInspectionRejection::NotReady);
            }
            nervix_primitives::select! {
                biased;
                () = self.inner.runtime.follow_read_unit(read, &placement) => {
                    return Ok(placement);
                }
                later = consensus.wait_for_runtime_revision_after(revision) => {
                    if later.is_none() {
                        return Err(StateInspectionRejection::OwnerUnavailable);
                    }
                }
            }
        }
    }

    /// What `reason`, for which a page is refused, means to a read planned by the committed state
    /// at `planned`: it stands, or a state this node has applied since outdates the plan.
    pub(super) async fn page_refusal(
        &self,
        reason: StateInspectionRejection,
        planned: u64,
    ) -> StateTablePageRefusal {
        let applied = self.inner.consensus.current_runtime_revision().await;
        judged_refusal(reason, planned, applied)
    }

    /// Notes how many branches of `unit` a page came to. That tells a condition that goes straight
    /// to its branches from one that walks all of them.
    fn note_examined(
        &self,
        domain: &DomainName,
        table: &StateTableRef,
        unit: Unit,
        progress: &ReadProgress,
    ) {
        let branches = progress.branches();
        tracing::debug!(
            domain = domain.as_str(),
            ?table,
            ?unit,
            branches,
            "answered a page of a state table"
        );
        #[cfg(feature = "testing")]
        self.inner.runtime.fault_injection().record_examined_page(
            &nervix_models::DomainNodeRef::new(domain.clone(), table.entity()),
            branches,
        );
    }

    /// Reads `page` within the allowances of `executor`.
    async fn unit_page(
        &self,
        executor: &Executor,
        page: &KeptPage<'_>,
        reply: StateTableReply,
        progress: &ReadProgress,
    ) -> Result<StateTablePage, StateInspectionRejection> {
        let KeptPage {
            query,
            search,
            ask,
            placed,
        } = page;
        let runtime = &self.inner.runtime;
        let condition = match &search.condition {
            Some(filter) => Some(ProcessorStateTableFilter {
                filter: filter.clone(),
                partition: partition_number_of_unit(ask.source.unit),
                now: runtime
                    .state_inspection_domain_time(&query.domain)
                    .map_err(|error| {
                        inspection_refusal(error, StateInspectionRejection::NotReady)
                    })?,
            }),
            None => None,
        };
        let BranchSeek {
            fixed,
            lower,
            upper,
        } = search.seek.clone();
        let read = StateTableRead {
            domain: &query.domain,
            table: &query.columns.table,
            unit: ask.source.unit,
            placed,
            schema: query.schema,
            layout: query.layout.clone(),
            epoch: query.partitions.epoch,
            copies: ask.source.copies,
            names_every_branch: ask.names_every_branch,
            seek: StateTableSeek {
                fixed,
                lower,
                upper,
            },
            after: ask.after.clone(),
            until: ask.until.clone(),
            condition,
            bounds: StateTablePageBounds {
                rows: ask.rows,
                bytes: u64::from(ask.bytes),
                reply,
            },
            deadline: ask.time.deadline,
            begins_by: ask.time.begins_by,
        };
        match runtime
            .read_state_table_page(executor, &read, progress)
            .await
        {
            Ok(page) => Ok(page),
            Err(error) => {
                let reason = StateInspectionRejection::from(error.current_context());
                Err(inspection_refusal(error, reason))
            }
        }
    }

    /// Answers the state table pages other nodes ask this one for.
    pub(in crate::application) fn register_state_table_interconnect_handler(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_stream_handler::<ReadStateTablePage, _, _>(move |_context, request| {
                let service = service.clone();
                async move { service.stream_table_page(request).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }

    /// The page another node's read asks for.
    ///
    /// The page and its stream are one attempt within the page's allowances, because the stream
    /// encodes the rows while the page still holds them.
    async fn stream_table_page(
        &self,
        request: ReadStateTablePage,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let executor = self.inner.runtime.inspection_executor();
        let max_bytes = u64::from(request.max_bytes);
        if request.target != self.local_run() {
            let reason = StateInspectionRejection::OwnerUnavailable;
            let refusal = self.page_refusal(reason, request.control_revision).await;
            return stream_state_table_page(executor, Err(refusal), max_bytes).await;
        }
        let Some(time) = PageTime::of(request.time) else {
            let refusal = StateInspectionRejection::InvalidLimit.into();
            return stream_state_table_page(executor, Err(refusal), max_bytes).await;
        };
        let Some(reply) =
            RemoteStateTableReply::new(executor, request.preferred_body_bytes, request.max_bytes)
        else {
            let refusal = StateInspectionRejection::ReplyTooLarge.into();
            return stream_state_table_page(executor, Err(refusal), max_bytes).await;
        };
        let reply = StateTableReply::Remote(reply);
        let share = reply.initial_share(executor, request.max_rows.get(), max_bytes);
        let request = &request;
        let progress = &ReadProgress::default();
        let page = async {
            // The reader may have applied the state its plan is of before this node has. The page
            // waits for that state, and then until this node runs the unit so, while it holds
            // nothing.
            if !self.has_applied(request.control_revision).await {
                let refusal = StateInspectionRejection::OwnerUnavailable.into();
                return Ok(stream_state_table_page(executor, Err(refusal), max_bytes).await);
            }
            let read = ReadUnit {
                domain: &request.domain,
                table: &request.table,
                unit: request.unit,
                schema: request.schema,
                epoch: request.epoch,
                copies: request.copies,
            };
            let placed = match self.settled_unit(read).await {
                Ok(placed) => placed,
                Err(reason) => {
                    let refusal = self.page_refusal(reason, request.control_revision).await;
                    return Ok(stream_state_table_page(executor, Err(refusal), max_bytes).await);
                }
            };
            let placed = &placed;
            within_owner_page_shares(executor, share, |page_executor| async move {
                progress.begin();
                let answer = self
                    .requested_page(&page_executor, request, placed, time, reply, progress)
                    .await;
                let answer = match answer {
                    Ok(page) => Ok(page),
                    Err(reason) => Err(self.page_refusal(reason, request.control_revision).await),
                };
                stream_state_table_page(&page_executor, answer, max_bytes).await
            })
            .await
        };
        let page = begun_in_time(time, progress, page).await;
        self.note_examined(&request.domain, &request.table, request.unit, progress);
        let answer = match page {
            Some(Ok(streamed)) => return streamed,
            Some(Err(refusal)) => Err(owner_page_refusal(refusal).into()),
            None => Ok(StateTablePage::unexamined()),
        };
        stream_state_table_page(executor, answer, max_bytes).await
    }

    /// Reads the page `request` asks for, when this node is the one that keeps the unit in the
    /// state it has applied.
    async fn requested_page(
        &self,
        executor: &Executor,
        request: &ReadStateTablePage,
        placed: &ScheduledUnit,
        time: PageTime,
        reply: StateTableReply,
        progress: &ReadProgress,
    ) -> Result<StateTablePage, StateInspectionRejection> {
        let state = self.inner.consensus.current_runtime_state().await;
        let entity = request.table.entity();
        let tables = self
            .entity_tables(executor, MemoryClass::Bulk, state, &request.domain, &entity)
            .await?;
        let columns = tables
            .referred(&request.table)
            .ok_or(StateInspectionRejection::UnknownTable)?;
        let query = tables.query(&request.domain, columns, request.where_clause.clone());
        if query.schema != request.schema || query.partitions.epoch != request.epoch {
            return Err(StateInspectionRejection::NotReady);
        }
        if !tables
            .scheduled
            .placed()
            .unit_executes_on(request.unit, self.inner.consensus.local_node_id())
        {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let search = self.table_search(&query)?;
        let settings = self.inner.runtime.state_inspection_settings();
        let rows = usize::try_from(request.max_rows.get())
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::InvalidLimit))?
            .min(settings.max_rows.value().get());
        let ask = PageAsk {
            source: LaneSource {
                unit: request.unit,
                copies: request.copies,
            },
            names_every_branch: request.names_every_branch,
            after: request.after.clone(),
            until: request.until.clone(),
            rows,
            bytes: request.max_bytes,
            time,
        };
        let page = KeptPage {
            query: &query,
            search: &search,
            ask: &ask,
            placed,
        };
        self.unit_page(executor, &page, reply, progress).await
    }
}

impl PageTime {
    /// The time of a page another node asks for as of now, or nothing when it is longer than this
    /// node's clock can tell.
    fn of(time: StatePageTime) -> Option<Self> {
        let now = Instant::now();
        Some(Self {
            deadline: now.checked_add(time.examines_for)?,
            begins_by: now.checked_add(time.begins_within)?,
        })
    }

    /// What is left of the time as of now, for the owner of the unit on another node.
    pub(super) fn left(self) -> StatePageTime {
        let now = Instant::now();
        StatePageTime {
            examines_for: self.deadline.saturating_duration_since(now),
            begins_within: self.begins_by.saturating_duration_since(now),
        }
    }
}

/// Waits for `page`, or answers nothing when it has examined nothing by the time it had to begin:
/// it still waits for the committed state of its plan, for this node to run its unit so, for a
/// branch table or for memory, and holds nothing. A page that has examined something stops looking
/// for rows by itself, and is waited for while it puts together what it found.
async fn begun_in_time<T>(
    time: PageTime,
    progress: &ReadProgress,
    page: impl Future<Output = T>,
) -> Option<T> {
    let mut page = pin!(page);
    let answered = nervix_primitives::declare_timer!(
        deadline,
        "Bounds how long a page that has examined nothing waits to begin",
        timeout_at(time.begins_by, page.as_mut())
    )
    .await;
    match answered {
        Ok(answer) => Some(answer),
        Err(_) if progress.has_examined() => Some(page.await),
        Err(_) => None,
    }
}
