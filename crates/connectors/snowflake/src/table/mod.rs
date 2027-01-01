//! Snowflake table emitter.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The plan a Snowflake table emitter opens from and the emitter's life: the client it
//!   opens once, the checked definition of its table, the request ID and the outcome of every
//!   write, the one write whose outcome is unknown, and what the host is told about each row.
//! - **Depends on.** The connector contract's row writes, host handle, request places, limits and
//!   typed rejections; the node's executor and memory; the statements and the SQL API of this
//!   crate; vocabulary values; and `async-trait`, `error-stack` and `tracing`.
//! - **Must not know.** SQL text, HTTP, how a name is looked up, when the host offers rows or tries
//!   again, runtime batches, relays, branches, schedules, registry state, or another connector
//!   implementation.
//!
//! # A write whose answer is lost
//!
//! The host names every write by a key, which is the request ID of its insert. The emitter notes
//! the key, the insert's plan and the statement's handle before and while it asks about a write,
//! so an attempt that is cut short at any point leaves behind what the next one needs: it asks for
//! the statement by its handle, or sends the same statement again under the same ID.
//!
//! # Places and memory
//!
//! A request place comes first, then memory, then the request, and all of them are given back
//! together. Neither wait counts against the client's deadlines. The memory is the node's
//! `Emitting` memory, answers included: rows that wait for this emitter may hold everything else.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the Snowflake table emitter")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        executor,
        metrics,
        pool,
        tls_policy,
        reason = "the Snowflake table emitter dials through its node's resolver under the node's \
                  outward TLS policy, writes its requests on the node's executor and records \
                  them, and takes the places of its client"
    )
)]

mod division;
mod encode;
mod outcome;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod outcome_properties;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod request_properties;
mod rows;
mod target;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_table;
mod values;

use std::num::NonZeroU64;

use arch_into::ArchInto as _;
use arrow_schema::SchemaRef;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector::{
    ClientConfigError, ClientPlaces, ConnectorDeclarations, ConnectorDefinedNames, EmitterFinish,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError,
    EmitterPayloadMeasurement, EmitterRecordPosition, EmitterRowWrite, EmitterRowWriteKey,
    EmitterStartResult, EmitterWriteError, EmitterWriteResult, EntityVerification,
    EntityVerificationError, MappedEmitterMember, MappedEmitterRows, PooledClientLease,
    PreparedRowWrite, RejectedEmitterMember, RowRequestLimits, RowWriteAnswer, RowWriteEmitter,
    RowWriteOutcome, RowWritePreparation,
};
use nervix_connector_snowflake_declarations::SnowflakeDeclarations;
use nervix_connector_snowflake_writes::MAX_CONSTANTS;
use nervix_execution::{DataKind, Executor, INLINE_JOB_BYTES};
use nervix_models::{
    ClientConfigEntry, ConnectorOutcome, EmitterBatchPolicy, EmitterEntityKind,
    EmitterPayloadFormat, FieldPath, SnowflakeEmitterEntity, SnowflakeTableName, Timestamp,
};
use nervix_primitives::{
    sync::{Arc, OwnedSemaphorePermit},
    time::Instant,
};
use tracing::{debug, trace};

use self::{
    division::{DividedRows, Division, RefusedRow, RowRefusal},
    encode::{EncodeError, StatementSource, encode},
    outcome::{AppendedRows, AttemptedWrite, Refusal, StatementFailure},
    rows::{OwnedRows, RefusedCell},
    target::TargetLookup,
};
use crate::{
    client::{ClientError, SNOWFLAKE, SnowflakeClient},
    sql_api::{AnswerRoom, RequestError, StatementHandle, StatementQuestion, Submission},
    statement::{InsertPlan, TableReference},
};

/// The memory the first lookup of a table starts with, which is enough for about seventy columns. A
/// lookup that needs more runs again with more, and the next one starts with what the last one took.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "only decides how often the first lookup of a wide table runs, never what it may \
                  take"
    )
)]
const FIRST_LOOKUP_SHARE: u64 = 4 * 1024 * 1024;

/// What one Snowflake table emitter writes through, from its typed emitter plan.
///
/// The node's resolver, outward TLS policy and executor reach the emitter through its host handle.
pub struct SnowflakeTableEmitterConfig {
    /// The settings of the client, with the paths of its mounted files.
    pub config: Vec<ClientConfigEntry>,
    pub table: SnowflakeTableName,
    /// The Arrow types of the mapped values, under the names of the columns they are written to.
    pub mapped: SchemaRef,
    /// The emitter's `BATCH` limits, which bound the rows and the body bytes of every request.
    pub batch: EmitterBatchPolicy,
}

/// The Snowflake table emitter, which appends each write with one guarded insert.
pub struct SnowflakeTableEmitter {
    host: EmitterHost,
    executor: Executor,
    places: Option<PooledClientLease<ClientPlaces>>,
    client: SnowflakeClient,
    table: TableReference,
    mapped: SchemaRef,
    limits: RowRequestLimits,
    max_size: NonZeroU64,
    /// The memory the last lookup of the table took.
    lookup_share: u64,
    /// The insert into the table as it was last checked, until something shows that the table may
    /// have changed.
    plan: Option<Arc<InsertPlan>>,
    unsettled: Option<UnsettledWrite>,
}

/// The write that is being made, or whose outcome the last attempt did not learn.
struct UnsettledWrite {
    key: EmitterRowWriteKey,
    /// The insert its statement is written from. A request under the same ID must hold the same
    /// statement, whatever the table is by now.
    plan: Arc<InsertPlan>,
    /// Whether a request with its statement was begun.
    is_sent: bool,
    /// The statement, once Snowflake has named it and for as long as Snowflake knows it.
    handle: Option<StatementHandle>,
}

/// What the host is told about a write after an attempt at it.
enum Settlement {
    Answer(RowWriteAnswer),
    /// Its rows are not in the table, for a reason that is not theirs.
    NotWritten(Report<EmitterWriteError>),
    /// Its rows may be in the table.
    Unanswered(Report<EmitterWriteError>),
}

impl SnowflakeTableEmitter {
    pub const KIND: EmitterEntityKind = EmitterEntityKind::Snowflake(SnowflakeEmitterEntity::Table);

    /// One of the client's places for requests, once it is this emitter's turn.
    async fn place(&self) -> Option<OwnedSemaphorePermit> {
        let lease = self.places.as_ref()?;
        Some(lease.checkout(lease.client().acquire()).await)
    }

    /// Reads the definition of the table and keeps the insert into it, once the table is found to
    /// take the mapped values.
    async fn read_plan(&mut self) -> error_stack::Result<Arc<InsertPlan>, EntityVerificationError> {
        self.plan = None;
        let _place = self.place().await;
        let mut share = self.lookup_share;
        let client = &self.client;
        let table = &self.table;
        let mapped = &self.mapped;
        let read = self
            .executor
            .within_allowance(DataKind::Emitting, share, |allowance| {
                share = allowance.budget_capacity(DataKind::Emitting);
                let lookup = TargetLookup {
                    client,
                    table,
                    allowance,
                };
                async move { lookup.check(mapped).await }
            })
            .await;
        self.lookup_share = share;
        let plan = match read {
            Ok(plan) => Arc::new(plan?),
            Err(refused) => return Err(refused.change_context(target::unavailable(table))),
        };
        self.plan = Some(Arc::clone(&plan));
        Ok(plan)
    }

    /// Divides `rows` into writes that `plan` makes.
    async fn divide(
        &self,
        rows: &MappedEmitterRows<'_>,
        plan: &Arc<InsertPlan>,
    ) -> EmitterWriteResult<DividedRows> {
        let division = Division {
            rows: OwnedRows::of(rows),
            plan: Arc::clone(plan),
            context: Arc::clone(&self.client.context),
            limits: self.limits,
            max_size: self.max_size.get(),
        };
        division.run(&self.executor).await.map_err(not_sent)
    }

    /// Why `plan` does not write the row at `position`, in the terms of the host.
    fn rejected(
        plan: &InsertPlan,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
        refusal: RowRefusal,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        let kind = Self::KIND;
        match refusal {
            RowRefusal::Value(RefusedCell { column, value }) => {
                let column = &plan.columns()[column].name;
                let message = format!("{kind} VALUES column '{column}': {value}");
                let field = mapped_field(column);
                RejectedEmitterMember::invalid(position, occurred_at, message, [field])
            }
            RowRefusal::Elements(elements) => {
                let message = format!(
                    "{kind} row holds a list of {elements} elements, above the {MAX_CONSTANTS} \
                     that one statement takes"
                );
                RejectedEmitterMember::over_destination_limit(position, occurred_at, message, None)
            }
            RowRefusal::Memory(bytes) => {
                let message = format!(
                    "{kind} row takes {bytes} bytes of memory to write, above what the node may \
                     use for it"
                );
                RejectedEmitterMember::limit(position, occurred_at, message)
            }
            RowRefusal::Size(oversize) => {
                let request = EmitterPayloadFormat::SnowflakeStatement;
                oversize.rejected(position, occurred_at, format_args!("{kind} {request}"))
            }
        }
    }

    /// The writes and refused rows of `divided`, which `rows` were divided into for `plan`, by the
    /// places the host gave the rows.
    fn prepared(
        rows: &MappedEmitterRows<'_>,
        plan: &InsertPlan,
        divided: DividedRows,
    ) -> RowWritePreparation {
        let members = rows.members();
        let mut preparation = RowWritePreparation::default();
        for write in divided.writes {
            let mut positions = Vec::with_capacity(write.len());
            for row in write {
                positions.push(rows.position(members[row]));
            }
            preparation
                .writes
                .push(PreparedRowWrite { members: positions });
        }
        for RefusedRow { row, refusal } in divided.refused {
            let member: MappedEmitterMember = members[row];
            let position = rows.position(member);
            let rejected = Self::rejected(plan, position, rows.occurred_at(member), refusal);
            preparation.rejected.push(rejected);
        }
        preparation
    }

    /// Makes `write`, or finds out what became of it, and settles it where its outcome is known.
    async fn append(&mut self, write: &EmitterRowWrite<'_>) -> Settlement {
        let _place = self.place().await;
        let noted = match self.unsettled.take() {
            Some(unsettled) if unsettled.key == write.key => unsettled,
            // The host gave up the write noted before, if there was one, and will not offer it
            // again.
            _ => {
                let Some(plan) = &self.plan else {
                    let connector = SNOWFLAKE.keyword();
                    let failure = Report::new(EmitterWriteError::NotInitialized { connector });
                    return Settlement::NotWritten(failure);
                };
                UnsettledWrite {
                    key: write.key,
                    plan: Arc::clone(plan),
                    is_sent: false,
                    handle: None,
                }
            }
        };
        let unsettled = self.unsettled.insert(noted);
        let rows: u64 = write.rows.member_count().arch_into();
        // The memory the answers are read in. A long one says nothing about the next, so every
        // attempt begins with the same.
        let mut answer_room = INLINE_JOB_BYTES;
        let (end, was_sent) = loop {
            nervix_primitives::task::consume_budget().await;
            let was_sent = unsettled.is_sent;
            let (question, mut room) = match unsettled.handle.clone() {
                Some(handle) => {
                    let reserved = self.executor.reserve(DataKind::Emitting, answer_room).await;
                    let room = match reserved {
                        Ok(room) => room,
                        Err(refused) => {
                            let error = refused.change_context(EncodeError::Memory);
                            return Settlement::Unanswered(not_asked(error));
                        }
                    };
                    (StatementQuestion::Status(handle), AnswerRoom::new(room))
                }
                None => {
                    let source = StatementSource::Insert {
                        rows: OwnedRows::of(&write.rows),
                        plan: Arc::clone(&unsettled.plan),
                    };
                    let context = &self.client.context;
                    let encoded = encode(&self.executor, source, context, answer_room).await;
                    let request = match encoded {
                        Ok(request) => request,
                        Err(error) if was_sent => return Settlement::Unanswered(not_asked(error)),
                        Err(error) => {
                            self.unsettled = None;
                            return self.unwritable(write, error);
                        }
                    };
                    self.host
                        .record_prepared_payload(EmitterPayloadMeasurement::sized(
                            rows,
                            request.size,
                        ));
                    unsettled.is_sent = true;
                    let question = StatementQuestion::Submission {
                        id: unsettled.key.into(),
                        submission: match was_sent {
                            true => Submission::Again,
                            false => Submission::First,
                        },
                        body: request.body,
                    };
                    (question, request.room)
                }
            };
            let end = self
                .client
                .statements
                .run::<AppendedRows>(question, &mut unsettled.handle, &mut room)
                .await;
            if let Err(error) = &end
                && let RequestError::NoRoom { needed } = error.current_context()
                && let Some(more) = more_room(&self.executor, answer_room, *needed)
            {
                // The answer is there and asks for more memory than the emitter kept for it, so
                // the same question is asked again with more.
                answer_room = more;
                continue;
            }
            break (end, was_sent);
        };
        let may_have = was_sent || unsettled.handle.is_some();
        let sent = NonZeroU64::new(rows).assured("the host hands over no write without a row");
        match AttemptedWrite::after(end, sent, may_have) {
            AttemptedWrite::Written => {
                self.unsettled = None;
                Settlement::Answer(RowWriteAnswer::Delivered)
            }
            AttemptedWrite::NotWritten(failure) => {
                self.unsettled = None;
                self.not_written(write, failure)
            }
            AttemptedWrite::Open(failure) => Settlement::Unanswered(write_failure(failure)),
        }
    }

    /// What to tell the host about a write that Snowflake was never asked for, because its request
    /// could not be written.
    fn unwritable(
        &mut self,
        write: &EmitterRowWrite<'_>,
        error: Report<EncodeError>,
    ) -> Settlement {
        if EncodeError::is_too_large(&error) {
            // Fewer rows may fit, and a single one that does not never will.
            let kind = Self::KIND;
            let message = format!(
                "{kind} request takes more memory to write than the node may use for it: {error:#}"
            );
            let refused = RejectedEmitterMember::limit(write.id, first_occurred_at(write), message);
            return Settlement::Answer(RowWriteAnswer::Refused(refused.error));
        }
        if let EncodeError::Value = error.current_context() {
            // The rows were divided for another definition of the table, so they are divided again
            // for the one it has now.
            self.plan = None;
        }
        Settlement::NotWritten(not_sent(error))
    }

    /// What to tell the host about a write that Snowflake is known not to have made.
    fn not_written(
        &mut self,
        write: &EmitterRowWrite<'_>,
        failure: Report<StatementFailure>,
    ) -> Settlement {
        if let StatementFailure::TableChanged = failure.current_context() {
            self.plan = None;
        }
        if let Some(refusal) = Refusal::beneath(&failure) {
            match refusal.outcome() {
                ConnectorOutcome::RecordRejection => {
                    let code = refusal.external_code();
                    let message = match &code {
                        Some(code) => format!("{SNOWFLAKE} rejected record with {}", code.as_str()),
                        None => format!("{SNOWFLAKE} rejected record: {failure:#}"),
                    };
                    if !refusal.is_too_large() {
                        return Settlement::Answer(write.refused(message, code));
                    }
                    let refused = RejectedEmitterMember::over_destination_limit(
                        write.id,
                        first_occurred_at(write),
                        message,
                        code,
                    );
                    return Settlement::Answer(RowWriteAnswer::Refused(refused.error));
                }
                // The table may be gone, or changed, or closed to the role by now.
                ConnectorOutcome::Misconfiguration => self.plan = None,
                ConnectorOutcome::Transient => {}
            }
        }
        Settlement::NotWritten(write_failure(failure))
    }
}

/// The field of the message that is written to `column`, as an error names it.
fn mapped_field(column: &str) -> FieldPath {
    let connector = SNOWFLAKE.keyword();
    let mut path = format!("{connector}.{column}");
    path.get_mut(..connector.len())
        .assured("the path starts with the connector keyword as written above")
        .make_ascii_lowercase();
    FieldPath::new(path)
}

fn first_occurred_at(write: &EmitterRowWrite<'_>) -> Timestamp {
    write
        .rows
        .carriers
        .first()
        .assured("the host hands over no write without a row")
        .occurred_at
}

/// The memory to read an answer in that did not fit `current` bytes and needs `needed`, or nothing
/// when the node never has as much.
fn more_room(executor: &Executor, current: u64, needed: u64) -> Option<u64> {
    let capacity = executor.budget_capacity(DataKind::Emitting);
    if needed > capacity {
        return None;
    }
    // A share that cannot grow any further is given back as more than the node has.
    let next = executor.next_share(DataKind::Emitting, current, needed);
    (next <= capacity).then_some(next)
}

/// The failure of an insert whose request was not sent.
fn not_sent(error: Report<EncodeError>) -> Report<EmitterWriteError> {
    let reason = format!("{SNOWFLAKE} insert was not sent: {error:#}");
    unpublished(error, reason)
}

/// The failure to ask again about an insert that was sent before.
fn not_asked(error: Report<EncodeError>) -> Report<EmitterWriteError> {
    let reason =
        format!("{SNOWFLAKE} insert has no answer yet, and asking again failed: {error:#}");
    unpublished(error, reason)
}

fn unpublished(error: Report<EncodeError>, reason: String) -> Report<EmitterWriteError> {
    let connector = SNOWFLAKE.keyword();
    error
        .change_context(EmitterWriteError::Publish { connector })
        .attach_printable(reason)
}

/// The failure of an insert that is not known to have been made.
fn write_failure(failure: Report<StatementFailure>) -> Report<EmitterWriteError> {
    let connector = SNOWFLAKE.keyword();
    let mut error = EmitterWriteError::Publish { connector };
    let mut code = None;
    if let Some(refusal) = Refusal::beneath(&failure) {
        code = refusal.external_code();
        if refusal.outcome() == ConnectorOutcome::Misconfiguration {
            error = EmitterWriteError::Misconfigured { connector };
        }
    }
    let reason = format!("{SNOWFLAKE} insert failed: {failure:#}");
    let failure = failure.change_context(error).attach_printable(reason);
    match code {
        Some(code) => failure.attach(code),
        None => failure,
    }
}

/// The failure of a write whose table could not be checked.
fn lookup_failure(error: Report<EntityVerificationError>) -> Report<EmitterWriteError> {
    let connector = SNOWFLAKE.keyword();
    let failure = match error.current_context().outcome() {
        ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured { connector },
        ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
            EmitterWriteError::Publish { connector }
        }
    };
    error.change_context(failure)
}

/// The failure to open an emitter whose client cannot be used as it is written.
fn invalid_configuration(cause: Report<ClientError>) -> Report<EmitterOpenError> {
    let description = match ClientConfigError::unusable_tls_file(&cause) {
        Some(unusable) => unusable,
        None => format!("{cause:#}"),
    };
    let connector = SNOWFLAKE.keyword();
    cause
        .change_context(EmitterOpenError::InvalidConfiguration { connector })
        .attach_printable(description)
}

impl ConnectorDeclarations for SnowflakeTableEmitter {
    const DEFINED_NAMES: ConnectorDefinedNames = SnowflakeDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for SnowflakeTableEmitter {
    const KIND: EmitterEntityKind = Self::KIND;
    type Plan = SnowflakeTableEmitterConfig;

    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        let connector = SNOWFLAKE.keyword();
        let failed = || EmitterOpenError::Initialize { connector };
        let SnowflakeTableEmitterConfig {
            config,
            table,
            mapped,
            batch,
        } = plan;
        let dns = host.dns().change_context_lazy(failed)?;
        let tls_policy = host.tls_policy();
        let executor = host.executor();
        let charge = executor
            .reserve(DataKind::Emitting, INLINE_JOB_BYTES)
            .await
            .change_context_lazy(failed)?;
        // Opening the client reads its mounted files.
        let requests = executor.clone();
        let client = executor
            .run_blocking(charge, move |_charge, _cancellation| {
                SnowflakeClient::open(&config, &dns, &tls_policy, requests)
            })
            .await
            .change_context_lazy(failed)?
            .map_err(invalid_configuration)?;
        let table = TableReference {
            database: client.context.database.clone(),
            schema: client.context.schema.clone(),
            table: table.as_str().to_owned(),
        };
        Ok(Self {
            places: host.client_places(),
            host,
            executor,
            client,
            table,
            mapped,
            limits: RowRequestLimits::from(batch),
            max_size: batch.max_size.bytes(),
            lookup_share: FIRST_LOOKUP_SHARE,
            plan: None,
            unsettled: None,
        })
    }
}

#[async_trait::async_trait]
impl EmitterLifecycle for SnowflakeTableEmitter {
    fn kind(&self) -> EmitterEntityKind {
        Self::KIND
    }

    fn needs_resume(&mut self) -> bool {
        self.plan.is_none()
    }

    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        if self.plan.is_some() {
            return None;
        }
        Some(Box::pin(async move {
            self.read_plan().await?;
            Ok(())
        }))
    }

    fn has_unsettled_delivery(&self) -> bool {
        self.unsettled.is_some()
    }

    /// Every write is settled or unanswered when its publish ends, and the host holds the rows of
    /// an unanswered one.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait::async_trait]
impl RowWriteEmitter for SnowflakeTableEmitter {
    async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowWritePreparation> {
        let is_remembered = self.plan.is_some();
        let mut plan = match &self.plan {
            Some(plan) => Arc::clone(plan),
            None => self.read_plan().await.map_err(lookup_failure)?,
        };
        let mut divided = self.divide(&rows, &plan).await?;
        if is_remembered && divided.refuses_values() {
            // A refused row is lost for good, so it is not refused by a definition that was read
            // before and may have changed since.
            let current = self.read_plan().await.map_err(lookup_failure)?;
            if current != plan {
                plan = current;
                divided = self.divide(&rows, &plan).await?;
            }
        }
        if divided.subdivisions > 0 {
            debug!(
                emitter = %Self::KIND,
                subdivisions = divided.subdivisions,
                "divided rows whose requests were above MAX SIZE"
            );
            self.host.record_payload_subdivisions(divided.subdivisions);
        }
        Ok(Self::prepared(&rows, &plan, divided))
    }

    async fn publish(&mut self, writes: Vec<EmitterRowWrite<'_>>) -> RowWriteOutcome {
        let mut outcome = RowWriteOutcome::with_capacity(writes.len());
        for write in writes {
            nervix_primitives::task::consume_budget().await;
            match self.append(&write).await {
                Settlement::Answer(answer) => {
                    trace!(
                        emitter = %Self::KIND,
                        rows = write.rows.member_count(),
                        "settled a write"
                    );
                    outcome.answer(write.id, answer);
                }
                Settlement::NotWritten(failure) => {
                    outcome.answer(write.id, RowWriteAnswer::NotWritten);
                    outcome.fail(failure);
                    break;
                }
                Settlement::Unanswered(failure) => {
                    outcome.fail(failure);
                    break;
                }
            }
        }
        outcome
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "tests.rs"]
mod tests;
