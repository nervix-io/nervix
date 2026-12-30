//! What a node answers to a read of a state table whose units it keeps.
//!
//! Layer: control plane.
//! - **Owns.** How this node looks for the rows a read selects, when it runs a unit as the
//!   committed state has it, the memory a page may take, answering the pages other nodes ask for,
//!   and telling a read whose plan a later committed state has outdated.
//! - **Depends on.** The table's committed layout and the state this node has applied, the time a
//!   page has, the data plane's page read, the condition compiler, the key seek and the page
//!   exchange.
//! - **Must not know.** What other units answer, how pages become a reply, Row frames or
//!   continuations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::num::NonZeroUsize;

use error_stack::{Report, ResultExt as _};
use nervix_consensus::{AppliedUnit, CommittedUnit};
use nervix_execution::{Executor, MemoryClass};
use nervix_interconnect::{
    ReadStateTablePage, StateTablePageRefusal, StreamHandlerError, StreamRequestWait,
    StreamingResponse,
};
use nervix_models::{
    BranchKeyPosition, DomainName, NodeUnitRef, ScheduledUnit, StateInspectionRejection,
    StateTableBranchPosition, StateTableRef, Unit,
};

use super::{lanes::LaneSource, plan::TableQuery, refusal::judged_refusal, time::PageTime};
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
        ProcessorStatePageError, ProcessorStateTableFilter,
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
    pub(super) rows: NonZeroUsize,
    pub(super) bytes: u32,
    pub(super) time: PageTime,
}

/// Why an attempt at a page of a unit this node keeps has brought no page.
enum NoPage {
    /// A move has put another partition in the place of one whose branches the page was about to
    /// walk, and the table of that one has yet to arrive. The page goes back to its wait.
    Unsettled,
    Refused(StateInspectionRejection),
}

impl From<StateInspectionRejection> for NoPage {
    fn from(reason: StateInspectionRejection) -> Self {
        Self::Refused(reason)
    }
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
    /// How this node looks for the rows `query` selects. A condition can call the functions of the
    /// domain, which a node has once it runs the domain. So a page waits for its unit first.
    fn table_search(&self, query: &TableQuery) -> Result<TableSearch, StateInspectionRejection> {
        let condition = match &query.condition {
            Some(condition) => {
                let functions = self
                    .inner
                    .runtime
                    .udf_executor(&query.domain)
                    .ok_or(StateInspectionRejection::OwnerUnavailable)?;
                let filter =
                    CompiledStateTableFilter::compile(condition, query.scopes(), Some(&functions))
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

    /// The page `ask` describes, for a reply this node puts together itself, or nothing when the
    /// page has waited for others as long as it may and has examined nothing yet. The reply keeps
    /// `search` for its later pages.
    pub(super) async fn local_table_page(
        &self,
        query: &TableQuery,
        search: &mut Option<TableSearch>,
        ask: &PageAsk,
    ) -> Result<Option<StateTablePage>, StateInspectionRejection> {
        let executor = self.inner.runtime.inspection_executor();
        let reply = StateTableReply::Local;
        let share = reply.initial_share(executor, ask.rows, u64::from(ask.bytes));
        let progress = &ReadProgress::default();
        let read = ReadUnit {
            domain: &query.domain,
            table: &query.columns.table,
            unit: ask.source.unit,
            schema: query.schema,
            partitioning: query.partitions.partitioning(),
            copies: ask.source.copies,
        };
        let page = async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let placed = match self.settled_unit(read).await {
                    Ok(placed) => placed,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                let compiled = match search.take() {
                    Some(compiled) => compiled,
                    None => match self.table_search(query) {
                        Ok(compiled) => compiled,
                        Err(refusal) => return Ok(Err(refusal)),
                    },
                };
                let page = &KeptPage {
                    query,
                    search: search.insert(compiled),
                    ask,
                    placed: &placed,
                };
                let attempted =
                    within_owner_page_shares(executor, share, |page_executor| async move {
                        let attempt = progress.begin(&page_executor);
                        self.unit_page(attempt.executor(), page, reply, progress)
                            .await
                    })
                    .await?;
                match attempted {
                    Ok(page) => return Ok(Ok(page)),
                    Err(NoPage::Refused(refusal)) => return Ok(Err(refusal)),
                    Err(NoPage::Unsettled) => {}
                }
            }
        };
        let page = progress.answer_of(page, ask.time.begins_by).await;
        self.note_examined(
            &query.domain,
            &query.columns.table,
            ask.source.unit,
            progress,
        );
        match page {
            Some(Ok(answer)) => answer.map(Some),
            Some(Err(refusal)) => Err(owner_page_refusal(refusal)),
            None => Ok(None),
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
                partitioning,
                placement,
            }) = committed
            else {
                return Err(StateInspectionRejection::OwnerUnavailable);
            };
            if !placement.is_primary_on(consensus.local_node_id()) {
                return Err(StateInspectionRejection::OwnerUnavailable);
            }
            if schema != read.schema || partitioning != read.partitioning {
                return Err(StateInspectionRejection::NotReady);
            }
            nervix_primitives::select! {
                biased;
                () = self.inner.runtime.follow_read_unit(read, &placement, revision) => {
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
    ) -> Result<StateTablePage, NoPage> {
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
            partitioning: query.partitions.partitioning(),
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
        };
        match runtime
            .read_state_table_page(executor, &read, progress)
            .await
        {
            Ok(page) => Ok(page),
            Err(error) => {
                if let ProcessorStatePageError::Unlisted = error.current_context() {
                    tracing::debug!(
                        error = %format_args!("{error:#}"),
                        "a page waits for a branch table again"
                    );
                    return Err(NoPage::Unsettled);
                }
                let reason = StateInspectionRejection::from(error.current_context());
                Err(inspection_refusal(error, reason).into())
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
            .register_stream_handler::<ReadStateTablePage, _, _>(move |context, request| {
                let service = service.clone();
                async move { service.stream_table_page(context.wait(), request).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        Ok(())
    }

    /// Answers the page another node's read asks for.
    ///
    /// Whatever can keep the answer waiting is bounded together by the time the request names, the
    /// memory a refusal takes included. Once that is over and the page has examined nothing, the
    /// transport tells the reader so without any memory, and the reader asks again later.
    async fn stream_table_page(
        &self,
        wait: Option<StreamRequestWait>,
        request: ReadStateTablePage,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let Some(wait) = wait else {
            let refusal = StateInspectionRejection::InvalidLimit.into();
            return self.stream_table_refusal(&request, refusal).await;
        };
        let progress = &ReadProgress::default();
        let answer = async {
            match self.requested_page_stream(&request, wait, progress).await {
                Ok(streamed) => streamed,
                Err(refusal) => self.stream_table_refusal(&request, refusal).await,
            }
        };
        let answer = progress.answer_of(answer, wait.ends_at()).await;
        self.note_examined(&request.domain, &request.table, request.unit, progress);
        match answer {
            Some(answer) => answer,
            None => Err(Report::new(StreamHandlerError::WaitOver)),
        }
    }

    /// The stream that tells the reader of `request` why it gets no page.
    async fn stream_table_refusal(
        &self,
        request: &ReadStateTablePage,
        refusal: StateTablePageRefusal,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let executor = self.inner.runtime.inspection_executor();
        stream_state_table_page(executor, Err(refusal), u64::from(request.max_bytes)).await
    }

    /// The stream of the page `request` asks for.
    ///
    /// The page and its stream are one attempt within the page's allowances, because the stream
    /// encodes the rows while the page still holds them.
    async fn requested_page_stream(
        &self,
        request: &ReadStateTablePage,
        wait: StreamRequestWait,
        progress: &ReadProgress,
    ) -> Result<Result<StreamingResponse, Report<StreamHandlerError>>, StateTablePageRefusal> {
        let planned = request.control_revision;
        if request.target != self.local_run() {
            let reason = StateInspectionRejection::OwnerUnavailable;
            return Err(self.page_refusal(reason, planned).await);
        }
        let time = PageTime::of(wait, request.examines_for)
            .ok_or(StateInspectionRejection::InvalidLimit)?;
        // The reader may have applied the state its plan is of before this node has. The page waits
        // for that state, and then until this node runs the unit so, while it holds nothing.
        if !self.has_applied(planned).await {
            return Err(StateInspectionRejection::OwnerUnavailable.into());
        }
        let read = ReadUnit {
            domain: &request.domain,
            table: &request.table,
            unit: request.unit,
            schema: request.schema,
            partitioning: request.partitioning,
            copies: request.copies,
        };
        let executor = self.inner.runtime.inspection_executor();
        let max_bytes = u64::from(request.max_bytes);
        let reply = RemoteStateTableReply::new(request.preferred_body_bytes, request.max_bytes);
        let reply = StateTableReply::Remote(reply);
        let share = reply.initial_share(executor, self.requested_rows(request), max_bytes);
        loop {
            nervix_primitives::task::consume_budget().await;
            let placed = match self.settled_unit(read).await {
                Ok(placed) => placed,
                Err(reason) => return Err(self.page_refusal(reason, planned).await),
            };
            let placed = &placed;
            let streamed = within_owner_page_shares(executor, share, |page_executor| async move {
                let attempt = progress.begin(&page_executor);
                let page = self
                    .requested_page(attempt.executor(), request, placed, time, reply, progress)
                    .await;
                match page {
                    Ok(page) => {
                        Ok(stream_state_table_page(attempt.executor(), Ok(page), max_bytes).await)
                    }
                    Err(missing) => Err(missing),
                }
            })
            .await;
            match streamed {
                Ok(Ok(streamed)) => return Ok(streamed),
                Ok(Err(NoPage::Refused(reason))) => {
                    return Err(self.page_refusal(reason, planned).await);
                }
                Ok(Err(NoPage::Unsettled)) => {}
                Err(refusal) => return Err(owner_page_refusal(refusal).into()),
            }
        }
    }

    /// The most rows of a page for `request`: as many as its reader takes, but no more than a reply
    /// of this node holds.
    fn requested_rows(&self, request: &ReadStateTablePage) -> NonZeroUsize {
        let settings = self.inner.runtime.state_inspection_settings();
        let most = *settings.max_rows.value();
        match NonZeroUsize::try_from(request.max_rows) {
            Ok(rows) => rows.min(most),
            // The reader takes more than this node can address, and so more than its own limit.
            Err(_) => most,
        }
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
    ) -> Result<StateTablePage, NoPage> {
        let state = self.inner.consensus.current_runtime_state().await;
        let entity = request.table.entity();
        let tables = self
            .entity_tables(
                executor,
                MemoryClass::Commands,
                state,
                &request.domain,
                &entity,
            )
            .await?;
        let columns = tables
            .referred(&request.table)
            .ok_or(StateInspectionRejection::UnknownTable)?;
        let query = tables.query(&request.domain, columns, request.where_clause.clone());
        if query.schema != request.schema || query.partitions.partitioning() != request.partitioning
        {
            return Err(StateInspectionRejection::NotReady.into());
        }
        if !tables
            .scheduled
            .placed()
            .unit_executes_on(request.unit, self.inner.consensus.local_node_id())
        {
            return Err(StateInspectionRejection::OwnerUnavailable.into());
        }
        let search = self.table_search(&query)?;
        let ask = PageAsk {
            source: LaneSource {
                unit: request.unit,
                copies: request.copies,
            },
            names_every_branch: request.names_every_branch,
            after: request.after.clone(),
            until: request.until.clone(),
            rows: self.requested_rows(request),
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
