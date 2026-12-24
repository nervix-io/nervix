//! Page coordination every state inspection shares, whichever kind of state it reads.
//!
//! Layer: control plane.
//! - **Owns.** Projecting an observed failure to its fixed refusal, growing an inspection's charge
//!   without waiting while it holds part of its class, the memory an owner page and a whole read
//!   hold and the order they take it in, the node runs a read is bound to, the unit owner an
//!   inspection asks, the resume position of a continuation within one unit, complete count
//!   accumulation, the distinct names of the columns a section appends to its payload, and the
//!   command result that carries a read's envelope beside its requested projection.
//! - **Depends on.** Committed schedules, gossip's live runs, typed inspection identities and
//!   bounded execution.
//! - **Must not know.** How any kind of state is held, captured, carried or encoded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::{collections::BTreeMap, future::Future};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    BoundedRendering, SessionLimits, StateInspection, StateInspectionRefusal, StateInspectionResult,
};
use nervix_execution::{AdmissionError, Executor, MemoryClass, Reservation};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIncarnation, ClusterNodeName, DomainSchedule, Expression,
    FieldName, InspectionFormat, NodeSchedule, ParseAsType, SchemaField, StateInspectionCounts,
    StateInspectionPosition, StateInspectionRejection, Unit, processor_key_metadata_field,
};

use super::state_table_plan::{state_table_columns, unknown_column_detail};
use crate::{
    application::{
        command_result::{CommandResult, RenderedStateInspection},
        model_mutation::{command_error, command_ok},
        session_service::SessionServiceImpl,
    },
    runtime::state_table_filter::{
        CompiledStateTableFilter, StateTableScopes, StateTableWhereError,
    },
    state_inspection_cursor::StateInspectionCursor,
};

impl SessionServiceImpl {
    /// The runs gossip lists live, which a read of runtime state is bound to.
    pub(super) async fn live_node_incarnations(
        &self,
    ) -> BTreeMap<ClusterNodeName, ClusterNodeIncarnation> {
        self.inner
            .cluster
            .gossip_state()
            .await
            .latest_nodes_by_id()
            .into_iter()
            .map(|(node_id, node)| (node_id, node.incarnation))
            .collect()
    }
}

/// The command result of one state read: its requested projection as the message, a refusal as
/// a failed command, and the typed envelope beside either.
///
/// The projection is a control-plane buffer bounded by the session's string limit, the bound the
/// reply's encoding applies to its message. It is written within that limit and never built past
/// it: a read whose projection does not fit answers the typed refusal `reply_too_large`, as its
/// encoding would, and that refusal's projection is a few short lines.
pub(in crate::application) fn rendered_inspection(
    state: StateInspection,
    format: InspectionFormat,
    limits: &SessionLimits,
) -> CommandResult {
    let limit = limits.string_bytes();
    let rendering = match format {
        InspectionFormat::Json => state.to_json_within(limit),
        InspectionFormat::Text => match state.display_text_within(limit) {
            Ok(rendering) => rendering,
            Err(error) => return command_error(format!("{error:#}")),
        },
    };
    let message = match rendering {
        BoundedRendering::Within(message) => message,
        BoundedRendering::Exceeds { limit } => {
            tracing::debug!(
                limit,
                ?format,
                "a state read's message exceeds the session limit"
            );
            let refused = StateInspection {
                entity: state.entity,
                result: StateInspectionResult::Rejected(
                    StateInspectionRejection::ReplyTooLarge.into(),
                ),
            };
            return refused_inspection(refused, format);
        }
    };
    let result = if matches!(state.result, StateInspectionResult::Rejected(_)) {
        command_error(message)
    } else {
        command_ok(message)
    };
    with_envelope(result, state, format)
}

/// The failed command of a read refused as `reply_too_large` because its projection does not fit
/// the session limit. The refusal's own projection is a few short lines, written whole.
fn refused_inspection(refused: StateInspection, format: InspectionFormat) -> CommandResult {
    let message = match format {
        InspectionFormat::Json => refused.to_json(),
        InspectionFormat::Text => refused
            .display_text()
            .assured("a refusal holds no Row frames, so its text decodes nothing"),
    };
    with_envelope(command_error(message), refused, format)
}

/// `result` with the read's typed envelope and requested projection beside its message.
fn with_envelope(
    mut result: CommandResult,
    inspection: StateInspection,
    format: InspectionFormat,
) -> CommandResult {
    result.state = Some(Box::new(RenderedStateInspection { inspection, format }));
    result
}

/// How growing an inspection's charge went: it grew, or its class had no room for it now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InspectionGrowth {
    Grown,
    /// The inspection gives back everything it holds and runs again under a charge of `needed`
    /// bytes once its class has room for them, so it never waits while holding part of the class.
    Short {
        needed: u64,
    },
}

/// Grow an inspection's charge by `bytes`. A class without room now is backpressure, never a
/// refusal: the inspection reports the charge it needs. Only a charge larger than the whole class
/// refuses, since no wait could grant it.
pub(super) fn grow_inspection(
    memory: &mut nervix_execution::GrowingCharge,
    bytes: u64,
) -> Result<InspectionGrowth, StateInspectionRejection> {
    let Err(refusal) = memory.grow_by(bytes) else {
        return Ok(InspectionGrowth::Grown);
    };
    if let Some(needed) = nervix_execution::Shortfall::of(&refusal) {
        return Ok(InspectionGrowth::Short { needed });
    }
    Err(inspection_refusal(
        refusal,
        StateInspectionRejection::NotReady,
    ))
}

/// Runs one owner page `read` within allowances of the state-read, restore metadata and bulk
/// classes, passing it the bulk allowance's executor, through which the page and its reply take
/// every charge. The bulk share starts at `bulk` bytes. A read whose share has no room for a
/// charge it requires gives everything back and runs again within the share it needed, which it
/// waits for while it holds nothing, so a full class holds the read back and never refuses it. A
/// row after a page's first joins only while the share has room for it now, so it never makes the
/// read run again. It returns the read's own outcome, or the refusal of a share larger than the
/// whole class.
pub(super) async fn within_owner_page_shares<T, F, Fut>(
    executor: &Executor,
    bulk: u64,
    read: F,
) -> Result<T, Report<AdmissionError>>
where
    F: Fn(Executor) -> Fut,
    Fut: Future<Output = T>,
{
    let read = &read;
    executor
        .within_allowance(MemoryClass::StateRead, 0, |state_read| async move {
            state_read
                .within_allowance(MemoryClass::RestoreMetadata, 0, |metadata| async move {
                    metadata
                        .within_allowance(MemoryClass::Bulk, bulk, |share| async move {
                            Ok::<_, Report<AdmissionError>>(read(share).await)
                        })
                        .await?
                })
                .await?
        })
        .await?
}

/// The refusal of a page or a read whose share could not be had: a share larger than the whole
/// class is one this node could never hold, and any other refusal means the node admits no more
/// work, or that the page ran short of the share of a read that runs again.
pub(super) fn owner_page_refusal(refusal: Report<AdmissionError>) -> StateInspectionRejection {
    let reason = match refusal.current_context() {
        AdmissionError::ExceedsBudget { .. } => StateInspectionRejection::ReplyTooLarge,
        _ => StateInspectionRejection::NotReady,
    };
    inspection_refusal(refusal, reason)
}

/// The memory one attempt at a whole read runs within.
pub(super) struct ReadMemory {
    /// What the read takes the charges it keeps from one unit's page to the next through, and the
    /// pages this node serves itself take theirs. Of a read that keeps a census, their state-read
    /// charges are drawn from the read's share of that class.
    pub(super) pages: Executor,
    /// What the census grows from, once the read was admitted one.
    pub(super) census: Option<Reservation>,
}

impl ReadMemory {
    /// Whether a charge of this read ran short of its share, so that the whole read runs again and
    /// what it answered so far is not its answer.
    pub(super) fn ran_short(pages: &Executor) -> bool {
        pages.allowance_shortfall(MemoryClass::StateRead).is_some()
    }
}

/// How one attempt at a whole read ended.
pub(super) enum ReadAttempt<T> {
    Finished(T),
    /// The read keeps a census it was not admitted, or one its class has no room for now. It gives
    /// back everything it holds and runs again with `needed` bytes admitted for its census.
    CensusShort {
        needed: u64,
    },
}

/// Runs one whole read of an entity's state within the memory it keeps from one unit's page to the
/// next.
///
/// An operation that holds several classes takes state-read first, then restore metadata, then
/// bulk. What a read keeps while its pages wait for memory is charged to the state-read class: an
/// inferencer's layout, and the census of an entity whose partitions move. So it may keep them while
/// its pages wait for the other two classes, and it keeps nothing of those.
///
/// A page this node serves may need state-read memory of its own, which it must not wait for while
/// the read holds part of that class. So a read that keeps a census admits it together with one
/// share of the class, which its layout and those pages draw from, while it holds nothing. The share
/// starts empty and grows into the room the class has beside the census, which grows without
/// waiting. A charge that outgrows the share, or a census the class has no room for now, ends the
/// attempt: the read gives everything back, and runs again once it was granted what the attempt
/// needed. Any other read keeps nothing its pages could wait behind, and runs once, each page within
/// shares of its own.
pub(super) async fn within_read_memory<T, F, Fut>(
    executor: &Executor,
    read: F,
) -> Result<T, StateInspectionRejection>
where
    F: Fn(ReadMemory) -> Fut,
    Fut: Future<Output = Result<ReadAttempt<T>, StateInspectionRejection>>,
{
    let mut admitted = None::<ReadShares>;
    loop {
        nervix_primitives::task::consume_budget().await;
        let memory = match admitted {
            None => ReadMemory {
                pages: executor.clone(),
                census: None,
            },
            Some(shares) => shares.admit(executor).await?,
        };
        let pages = memory.pages.clone();
        let attempt = read(memory).await;
        // A charge that ran short ends the attempt however the read reported it: what it answered is
        // not its answer.
        if let Some(shares) = &mut admitted
            && let Some(needed) = pages.allowance_shortfall(MemoryClass::StateRead)
        {
            shares.grow_pages(executor, needed);
            continue;
        }
        match attempt? {
            ReadAttempt::Finished(answer) => return Ok(answer),
            ReadAttempt::CensusShort { needed } => {
                let mut shares = match admitted {
                    Some(shares) => shares,
                    None => ReadShares::EMPTY,
                };
                shares.grow_census(executor, needed);
                admitted = Some(shares);
            }
        }
    }
}

/// The state-read memory a read that keeps a census is admitted as one charge, while it holds
/// nothing.
#[derive(Debug, Clone, Copy)]
struct ReadShares {
    /// What the census grows from.
    census: u64,
    /// The share the read's layout and the pages this node serves draw from.
    pages: u64,
}

impl ReadShares {
    const EMPTY: Self = Self {
        census: 0,
        pages: 0,
    };

    /// The memory of one attempt, once the class has room for all of it.
    async fn admit(self, executor: &Executor) -> Result<ReadMemory, StateInspectionRejection> {
        let needed = self
            .census
            .checked_add(self.pages)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        let held = executor
            .reserve(MemoryClass::StateRead, needed)
            .await
            .map_err(owner_page_refusal)?;
        let (census, pages) = held
            .split(self.census)
            .verified("the charge holds the census beside the pages' share");
        Ok(ReadMemory {
            pages: executor.allowance_of(pages),
            census: Some(census),
        })
    }

    /// What the class holds beside a census of `census` bytes.
    fn beside_census(executor: &Executor, census: u64) -> u64 {
        executor
            .memory(MemoryClass::StateRead)
            .capacity_bytes
            .checked_sub(census)
            .assured("a census its class could never hold is refused, and never runs short")
    }

    /// Admit the census the `needed` bytes it was found to need, and leave the pages' share no more
    /// than the class holds beside it.
    fn grow_census(&mut self, executor: &Executor, needed: u64) {
        self.census = needed;
        self.pages = self.pages.min(Self::beside_census(executor, needed));
    }

    /// Admit the pages the `needed` bytes one of them was found to need. Their share grows as every
    /// share does, by at least as much as it had, into no more than the class holds beside the
    /// census.
    fn grow_pages(&mut self, executor: &Executor, needed: u64) {
        let grown = executor.next_share(MemoryClass::StateRead, self.pages, needed);
        let beside = Self::beside_census(executor, self.census);
        self.pages = grown.min(beside).max(needed);
    }
}

/// Project an observed internal failure to the fixed inspection protocol refusal.
/// The diagnostic records the complete report before its wire projection leaves this boundary.
pub(super) fn inspection_refusal(
    error: impl std::fmt::Display,
    reason: StateInspectionRejection,
) -> StateInspectionRejection {
    tracing::debug!(error = %format_args!("{error:#}"), ?reason, "state inspection refused");
    reason
}

/// The node that answers an inspection of `unit`: its execution node, or this node when the unit
/// executes on every node, this one included.
pub(super) fn inspection_owner(
    node: &NodeSchedule,
    unit: Unit,
    local: &ClusterNodeName,
) -> Result<ClusterNodeName, StateInspectionRejection> {
    let placed = node.placed();
    if let Some(owner) = placed.unit_execution_node(unit) {
        return Ok(owner.clone());
    }
    if placed.unit_executes_on(unit, local) {
        return Ok(local.clone());
    }
    Err(StateInspectionRejection::OwnerUnavailable)
}

/// Whether a continuation already read all of `unit`, and the position it resumes inside it.
pub(super) fn resume_position(
    cursor: Option<&StateInspectionCursor>,
    unit: Unit,
) -> (bool, Option<(Option<BranchKeyFingerprint>, u64)>) {
    match cursor.map(|cursor| &cursor.position) {
        Some(StateInspectionPosition::AfterUnit(previous)) => (unit <= *previous, None),
        Some(StateInspectionPosition::Rows {
            unit: previous,
            branch,
            offset,
        }) => (
            unit < *previous,
            (unit == *previous).then_some((*branch, *offset)),
        ),
        None => (false, None),
    }
}

pub(super) fn add_counts(
    total: &mut StateInspectionCounts,
    unit: StateInspectionCounts,
) -> Result<(), StateInspectionRejection> {
    total.branches = total
        .branches
        .checked_add(unit.branches)
        .ok_or(StateInspectionRejection::ReplyTooLarge)?;
    total.rows = total
        .rows
        .checked_add(unit.rows)
        .ok_or(StateInspectionRejection::ReplyTooLarge)?;
    total.bytes = total
        .bytes
        .checked_add(unit.bytes)
        .ok_or(StateInspectionRejection::ReplyTooLarge)?;
    if let Some(memory) = unit.resident_memory {
        total.resident_memory = Some(
            total
                .resident_memory
                .unwrap_or_default()
                .checked_add(memory)
                .ok_or(StateInspectionRejection::ReplyTooLarge)?,
        );
    }
    Ok(())
}

pub(super) fn append_resident_memory(
    lines: &mut Vec<String>,
    prefix: &str,
    memory: Option<nervix_models::ResidentStateMemory>,
) {
    if let Some(memory) = memory {
        lines.push(format!(
            "{prefix}private state bytes: {}",
            memory.private_bytes
        ));
        lines.push(format!(
            "{prefix}shared memory held by node: {}",
            memory.shared_input_bytes
        ));
    }
}

/// A column a section appends after its payload, named `base` unless a field already holds that
/// name, and otherwise `base_<n>` for the first `n` no field holds.
pub(super) fn distinct_field(
    fields: &[SchemaField],
    base: &str,
    ty: ParseAsType,
    optional: bool,
    sensitive: bool,
    cancellation: &nervix_execution::Cancellation,
) -> Result<SchemaField, StateInspectionRejection> {
    // n field names cannot occupy n+1 distinct candidates. Numeric suffixes keep every candidate
    // addressable even when the fields occupy all underscore suffixes to the name limit. Each scan
    // is bounded by the session's schema collection bound.
    for suffix in 0..=fields.len() {
        cancellation
            .check()
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
        let name = if suffix == 0 {
            base.to_string()
        } else {
            format!("{base}_{suffix}")
        };
        if fields.iter().any(|field| field.name.as_str() == name) {
            continue;
        }
        return Ok(SchemaField {
            name: FieldName::parse(&name)
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?,
            ty,
            optional,
            sensitive,
        });
    }
    unreachable!("n schema fields cannot occupy n+1 distinct column names")
}

/// Collects every UDF signature declared in `schedule` for compile-once `WHERE` validation.
pub(in crate::application) fn domain_udf_signatures(
    schedule: &DomainSchedule,
) -> nervix_vm::UdfSignatures {
    let mut programs = Vec::new();
    for (_, node) in schedule.nodes.iter() {
        if let nervix_models::Model::Udf(udf) = node.config.as_ref() {
            programs.push(crate::registry::udf_program(udf));
        }
    }
    nervix_roto::signatures_for(programs.iter())
}

/// Builds the exact column schema of a materialized relay's `record` table: payload fields
/// followed by the disambiguated low and high ingestion watermarks.
pub(in crate::application) fn materialized_record_fields(
    payload: &[SchemaField],
    cancellation: &nervix_execution::Cancellation,
) -> Result<Vec<SchemaField>, StateInspectionRejection> {
    let mut fields = payload.to_vec();
    let low = distinct_field(
        &fields,
        "ingested_at_low_watermark",
        ParseAsType::Datetime,
        false,
        false,
        cancellation,
    )?;
    fields.push(low);
    let high = distinct_field(
        &fields,
        "ingested_at_high_watermark",
        ParseAsType::Datetime,
        false,
        false,
        cancellation,
    )?;
    fields.push(high);
    Ok(fields)
}

/// The columns of a deduplicator's `keys` table: the fields of its key followed by when the key was
/// last seen, under a name no field of the key has.
pub(in crate::application) fn deduplicator_key_columns(key: &[SchemaField]) -> Vec<SchemaField> {
    let mut fields = key.to_vec();
    fields.push(processor_key_metadata_field(
        key,
        nervix_backup::DEDUPLICATOR_SEEN_AT_COLUMN,
        ParseAsType::Datetime,
    ));
    fields
}

/// Validates a state-table `WHERE` expression once before planning or contacting any owner.
pub(in crate::application) fn validate_state_table_where(
    where_clause: &Expression,
    scopes: StateTableScopes<'_>,
    udf_signatures: nervix_vm::UdfSignatures,
) -> Result<(), StateInspectionRefusal> {
    CompiledStateTableFilter::validate(where_clause, scopes, udf_signatures).map_err(|error| {
        match error {
            StateTableWhereError::UnknownColumn { scope, column } => {
                let offered = state_table_columns(
                    scopes.parametrized,
                    scopes.branch,
                    scopes.state,
                    scopes.ordering_key,
                );
                StateInspectionRefusal::with_detail(
                    StateInspectionRejection::UnknownColumn,
                    unknown_column_detail(scope, &column, &offered),
                )
            }
            StateTableWhereError::InvalidCondition { detail } => {
                StateInspectionRefusal::with_detail(
                    StateInspectionRejection::InvalidCondition,
                    detail,
                )
            }
        }
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "inspection_pages_tests.rs"]
mod tests;
