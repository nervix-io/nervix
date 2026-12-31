//! Reading a state table in the order of its partitions, branch keys and rows.
//!
//! Layer: control plane.
//! - **Owns.** The `SHOW` commands of materialized relays and stateful processors, planning a reply
//!   again when the committed state it was planned by no longer holds, and the continuation a reply
//!   ends with.
//! - **Depends on.** The plan of a reply, the reply its units fill, and the client's typed
//!   inspection envelope.
//! - **Must not know.** Which unit is asked for a page, how a unit finds its rows, how a page
//!   travels, how a continuation is sealed, or how the keys of a parametrizer move between units.
//!
//! A reply takes one lane after another and one page at a time, and ends when it is full, or when
//! its time is up and it has brought the read further. It then says how far the read has come, by
//! the values the last examined branch and row stand at. Nothing of the read is kept between two
//! replies: the next one looks up each branch when its turn comes, and finds what the branch holds
//! then.
//!
//! The units of a table can move while a reply is on its way through them. The reply then learns
//! that its plan is outdated, and goes on by a new one from where it has come to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

mod frames;
mod lanes;
mod merge;
#[cfg(test)]
mod moving_keys_tests;
mod owner;
mod plan;
mod refusal;
mod reply;
mod time;

use meticulous::ResultExt as _;
use nervix_client_wire::{
    StateInspection, StateInspectionRefusal, StateInspectionResult, StateTablePage,
};
use nervix_interconnect::StateTablePageRefusal;
use nervix_models::{
    DomainName, DomainNodeRef, InspectionFormat, ModelKind, NodeRef, ShowProcessorState,
    ShowRelayMaterializedState, StateInspectedProcessor, StateInspectionRejection,
};
use nervix_primitives::time::{Instant, timeout_at};

use self::{
    merge::ReplyRoom,
    plan::{ContinuationPlan, ReplyStart, TablePlan, TableStatement},
    reply::{ReplyEnd, TableReply},
    time::ReplyTime,
};
use super::inspection_pages::rendered_inspection;
use crate::application::{command_result::CommandResult, session_service::SessionServiceImpl};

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
        let time = ReplyTime::beginning(*settings.read_timeout.value());
        let result = match self.state_table_reply(statement, time).await {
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

    /// One reply of `statement`: the rows found within `time`, or as many as a reply holds.
    async fn state_table_reply(
        &self,
        statement: TableStatement<'_>,
        time: ReplyTime,
    ) -> Result<StateTablePage, StateInspectionRefusal> {
        let deadline = time.deadline();
        // Only a read that could not even be planned in time has nothing to answer with. Every
        // step after it ends with what it has.
        let first = self.table_plan(statement, ReplyStart::Statement);
        let Some(plan) = planned_by(deadline, first).await else {
            return Err(StateInspectionRejection::Deadline.into());
        };
        let TablePlan {
            units,
            mut columns,
            mut unread,
            rows,
            limits,
            continuation,
        } = plan?;
        let ContinuationPlan {
            mut secret,
            scope,
            cursor,
        } = continuation;
        let room = ReplyRoom {
            rows,
            bytes: limits.transfer_bytes(),
        };
        let mut reply = TableReply::new(self, units, cursor, room, time);
        let end = loop {
            nervix_primitives::task::consume_budget().await;
            let revision = match reply.read(unread).await {
                Ok(end) => break end,
                Err(StateTablePageRefusal::Rejected(reason)) => return Err(reason.into()),
                Err(StateTablePageRefusal::Superseded { .. }) if time.is_over() => {
                    break ReplyEnd::GoesOn;
                }
                Err(StateTablePageRefusal::Superseded { revision }) => revision,
            };
            let later = self.later_table_plan(revision, statement, reply.start());
            let Some(plan) = planned_by(deadline, later).await else {
                break ReplyEnd::GoesOn;
            };
            let plan = plan?;
            columns = plan.columns;
            unread = plan.unread;
            secret = plan.continuation.secret;
            reply.follow(plan.units, plan.continuation.cursor);
        };
        let continuation = match end {
            ReplyEnd::Finished => None,
            ReplyEnd::GoesOn => {
                let limit = limits.string_bytes();
                let token = self
                    .seal_continuation(secret.as_ref(), &scope, reply.cursor(), limit)
                    .await?;
                Some(token)
            }
        };
        let (frames, branch_failures) = reply.into_parts();
        Ok(StateTablePage {
            table: statement.table.clone(),
            columns,
            rows: u64::try_from(frames.len()).assured("a count of rows in memory fits u64"),
            frames,
            continuation,
            branch_failures,
        })
    }
}

/// What `planning` comes to, or nothing when it takes longer than until `deadline`.
async fn planned_by<T>(deadline: Instant, planning: impl Future<Output = T>) -> Option<T> {
    nervix_primitives::declare_timer!(
        deadline,
        "Bounds the wait by the operation's deadline",
        timeout_at(deadline, planning)
    )
    .await
    .ok()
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
        StateInspectedProcessor::WasmProcessor(name) => {
            NodeRef::new(ModelKind::WasmProcessor, name.clone())
        }
    }
}
