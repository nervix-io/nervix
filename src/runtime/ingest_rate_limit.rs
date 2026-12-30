//! The allowance of one ingestor execution unit, and what its payloads pay.
//!
//! Layer: data plane.
//!
//! - **Owns.** The compiled form of an ingestor's rate-limit plan; one execution unit's allowance;
//!   the read budget an on-demand source is asked for; what each payload costs in each clause,
//!   measured once per read before its codec decodes it; admission; and the rejection of a payload
//!   whose cost exceeds its burst or current allowance, or whose measure fails. The rejection is
//!   counted and offered to the ingestor's own error arms.
//! - **Depends on.** The typed rate-limit plan, the allowance engine, compiled measure programs,
//!   the ingest metadata projection, and the node's executor, metrics and runtime events.
//! - **Must not know.** A connector driver, the codec, how a payload's position is settled, or how
//!   a caller schedules the next source read.
//!
//! An allowance belongs to one execution unit and is owned by the one task that admits the unit's
//! payloads, so admitting takes no lock: the engine's exclusive borrow is the whole transaction.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    fmt,
    num::{NonZeroU32, NonZeroUsize},
};

use arrow_array::RecordBatchOptions;
use error_stack::ResultExt as _;
use nervix_connector::{IngestMetadataRow, IngestorReadBudget};
use nervix_models::{DurationValue, IngestorPayloadField, RateLimitBehavior};
use nervix_primitives::time::uuid_v7;
use nervix_rate_limit::{
    Admission, Charge, Clause, Limiter, Quota, ReadMessageVerdict, SplitRead, UnitCapacity,
    split_read,
};
use uuid::Uuid;

use super::{
    filter_map::{FilterMapBatchInputs, execute_filter_map_program_on_batch},
    message_error_decode::{
        RefusalContext, TransportPosition, offer_refused_payload,
        offer_refused_payload_with_batch_rows, refused_payload_bytes,
    },
    *,
};
use crate::{metrics::IngestorRateLimitCounters, registry::RateLimitCharge};

/// The compiled form of an ingestor's `RATE LIMIT` clauses, which every execution unit of the
/// ingestor on this node shares.
#[derive(Debug)]
pub(crate) struct BoundRateLimit {
    clauses: Vec<BoundClause>,
    /// The positions of the `PAUSE` clauses, which alone take part in sizing and pausing reads
    /// before taking messages from the source.
    pause_clauses: Vec<usize>,
    /// What the clauses' measure programs read of each payload. Absent where no clause runs one.
    measured: Option<Arc<IngestMetadataProjection>>,
}

#[derive(Debug)]
struct BoundClause {
    quota: Quota,
    charge: BoundCharge,
    behavior: RateLimitBehavior,
}

#[derive(Debug)]
enum BoundCharge {
    /// Every payload costs one unit.
    Payload,
    /// A payload costs one of its payload facts, read without a program.
    PayloadFact(IngestorPayloadField),
    /// A payload costs what this program computes from it.
    Measure(CompiledProgramWithMaterializedInterest),
}

impl BoundRateLimit {
    /// Binds the planned clauses, compiling each measure through `compile`. `measured` is the
    /// projection the measures read, built where any clause runs one.
    pub(super) fn bind<E>(
        clauses: &[crate::registry::RateLimitClausePlan],
        measured: Option<Arc<IngestMetadataProjection>>,
        mut compile: impl FnMut(
            &crate::registry::LoweredMeasure,
        ) -> Result<CompiledProgramWithMaterializedInterest, E>,
    ) -> Result<Self, E> {
        let mut bound = Vec::with_capacity(clauses.len());
        let mut pause_clauses = Vec::new();
        for (position, clause) in clauses.iter().enumerate() {
            if clause.behavior == RateLimitBehavior::Pause {
                pause_clauses.push(position);
            }
            let charge = match &clause.charge {
                RateLimitCharge::Payload => BoundCharge::Payload,
                RateLimitCharge::PayloadFact(fact) => BoundCharge::PayloadFact(*fact),
                RateLimitCharge::Measure(measure) => BoundCharge::Measure(compile(measure)?),
            };
            bound.push(BoundClause {
                quota: clause.quota,
                charge,
                behavior: clause.behavior,
            });
        }
        Ok(Self {
            clauses: bound,
            pause_clauses,
            measured,
        })
    }
}

/// Where a unit reports and counts what its allowance holds back and rejects.
pub(super) struct RateLimitReporting {
    pub(super) runtime: Runtime,
    /// The ingestor's executor, which its arms' programs run through.
    pub(super) executor: Executor,
    pub(super) domain: DomainName,
    pub(super) ingestor: IngestorName,
    /// The routing publication of the domain execution the ingestor belongs to, whose ingestor's
    /// own error arms handle and count each rejection.
    pub(super) routing: SharedDomainRouting,
    /// The metadata the ingestor's programs and arms read of each payload.
    pub(super) metadata: Arc<IngestMetadataProjection>,
    pub(super) counters: IngestorRateLimitCounters,
}

/// One execution unit's allowance, owned by the one task that admits the unit's payloads.
pub(super) struct UnitAllowance {
    bound: Arc<BoundRateLimit>,
    limiter: Limiter,
    reporting: RateLimitReporting,
}

/// What admitting one payload decided.
pub(super) enum AllowanceDecision {
    Admitted,
    Rejected {
        clause: usize,
        cause: RateLimitRejectionCause,
    },
    Pause {
        until: Instant,
    },
}

/// What admitting one row of a client producer batch decided: admitted into the graph, consumed as
/// a `SKIP` / `LIMIT` / `EVALUATION` error, or stopped by a `PAUSE` clause at `until`.
pub(super) enum RowAllowanceDecision {
    Admitted,
    Rejected {
        clause: usize,
        cause: RateLimitRejectionCause,
    },
    Paused {
        until: Instant,
    },
}

/// What one payload costs, clause by clause, or why no allowance can take it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PayloadCost {
    Charges(Vec<Charge>),
    Rejected {
        clause: usize,
        cause: RateLimitRejectionCause,
    },
}

/// Why an allowance could not decide on a payload, which ends its admission without judging it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(super) enum AllowanceError {
    #[error("failed to project the metadata a RATE LIMIT measure reads")]
    ProjectMetadata,
    #[error("failed to run a RATE LIMIT measure")]
    RunMeasure,
    #[error("a RATE LIMIT measure returned {produced} values for {payloads} payloads")]
    MeasureRows { produced: usize, payloads: usize },
    #[error("the allowance refused its own charges")]
    Admission,
}

impl UnitAllowance {
    /// The allowance of one execution unit that starts now, full.
    pub(super) fn start(bound: Arc<BoundRateLimit>, reporting: RateLimitReporting) -> Self {
        let mut clauses = Vec::with_capacity(bound.clauses.len());
        for clause in &bound.clauses {
            clauses.push(Clause::direct(clause.quota));
        }
        Self {
            limiter: Limiter::new(clauses, Instant::now()),
            bound,
            reporting,
        }
    }

    /// How many messages the next read may take: the `window` its delivery mode leaves room for,
    /// lowered to how many payloads the `PAUSE` clauses admit now. `SKIP` clauses never size or
    /// delay a read; they judge each payload after it is read.
    pub(super) fn read_budget(&self, window: NonZeroUsize) -> IngestorReadBudget {
        if self.bound.pause_clauses.is_empty() {
            return IngestorReadBudget::Take(window);
        }
        let now = Instant::now();
        match self
            .limiter
            .unit_capacity_at(&self.bound.pause_clauses, now)
        {
            Ok(UnitCapacity::Available(units)) => {
                let units: usize = units.get().arch_into();
                let units = NonZeroUsize::new(units)
                    .verified("an available capacity admits at least one payload");
                IngestorReadBudget::Take(window.min(units))
            }
            Ok(UnitCapacity::ExhaustedUntil(until)) => IngestorReadBudget::WaitUntil(until),
            Err(error) => self.unsized_read(window, &error),
        }
    }

    /// The budget of a read the allowance could not size. Every clause is direct and read at the
    /// node's monotonic clock, so this is a defect of the allowance; the read takes its window and
    /// admission, which charges every payload it took, reports the same failure as the intake's.
    fn unsized_read(
        &self,
        window: NonZeroUsize,
        error: &Report<nervix_rate_limit::AdmissionError>,
    ) -> IngestorReadBudget {
        debug!(
            domain = self.reporting.domain.as_str(),
            ingestor = self.reporting.ingestor.as_str(),
            error = %format_args!("{error:#}"),
            "a RATE LIMIT allowance could not size a read; the read takes its window"
        );
        IngestorReadBudget::Take(window)
    }

    /// What each payload costs in each clause, in the order given: `payloads` names each payload's
    /// metadata, and `batch_rows` the row count of a client producer's batch. Every clause with a
    /// measure runs its program once over all of them; `run` is the executor and the instant the
    /// caller took the payloads in, which a deterministic measure never reads.
    pub(super) async fn costs(
        &self,
        run: ProgramRun<'_>,
        payloads: &[IngestMetadataRow<'_>],
        batch_rows: Option<usize>,
    ) -> Result<Vec<PayloadCost>, Report<AllowanceError>> {
        let measured = self.measure(run, payloads, batch_rows).await?;
        let mut costs = Vec::with_capacity(payloads.len());
        for (index, payload) in payloads.iter().enumerate() {
            let mut charges = Vec::with_capacity(self.bound.clauses.len());
            let mut rejected = None;
            for (position, clause) in self.bound.clauses.iter().enumerate() {
                let clause_number = position
                    .checked_add(1)
                    .verified("a body's clauses are far fewer than usize::MAX");
                let units = match &clause.charge {
                    BoundCharge::Payload => 1,
                    BoundCharge::PayloadFact(IngestorPayloadField::Bytes) => {
                        payload.fields.payload_bytes().arch_into()
                    }
                    BoundCharge::PayloadFact(IngestorPayloadField::Rows) => {
                        let rows = batch_rows.verified(
                            "only a client producer declares payload.rows, and its admission \
                             passes the row count its batch's framing declares",
                        );
                        rows.arch_into()
                    }
                    BoundCharge::Measure(_) => {
                        let values = measured
                            .get(position)
                            .verified("the measurement has one entry for every clause");
                        let values = values
                            .as_ref()
                            .verified("a value was measured for every measured clause");
                        let value = values
                            .get(index)
                            .verified("a measured clause has one value for each payload it costs");
                        match value {
                            Ok(units) => *units,
                            Err(cause) => {
                                rejected = Some(PayloadCost::Rejected {
                                    clause: clause_number,
                                    cause: cause.clone(),
                                });
                                break;
                            }
                        }
                    }
                };
                match Self::charge(units) {
                    Ok(charge) => charges.push(charge),
                    Err(cost) => {
                        rejected = Some(PayloadCost::Rejected {
                            clause: clause_number,
                            cause: RateLimitRejectionCause::AboveBurst {
                                cost,
                                burst: clause.quota.burst(),
                            },
                        });
                        break;
                    }
                }
            }
            let cost = match rejected {
                Some(rejected) => rejected,
                None => PayloadCost::Charges(charges),
            };
            costs.push(cost);
        }
        Ok(costs)
    }

    /// The charge of `units` in one clause: none for a payload that costs nothing, and a cost no
    /// burst holds, beyond `u32`, refused as the cost it is.
    fn charge(units: u64) -> Result<Charge, u64> {
        let Ok(cost) = u32::try_from(units) else {
            return Err(units);
        };
        match NonZeroU32::new(cost) {
            Some(cost) => Ok(Charge::Direct(cost)),
            None => Ok(Charge::Free),
        }
    }

    /// The value each measured clause computes for each payload, by clause position; a clause
    /// without a measure has none.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the VM selected-row iterator is the bounded row selection of this read's \
                      payloads"
        )
    )]
    async fn measure(
        &self,
        run: ProgramRun<'_>,
        payloads: &[IngestMetadataRow<'_>],
        batch_rows: Option<usize>,
    ) -> Result<Vec<Option<Vec<Result<u64, RateLimitRejectionCause>>>>, Report<AllowanceError>>
    {
        let mut measured = Vec::with_capacity(self.bound.clauses.len());
        let Some(projection) = &self.bound.measured else {
            measured.resize_with(self.bound.clauses.len(), || None);
            return Ok(measured);
        };
        let rows = payloads.len();
        let mut builders = IngestMetadataBuilders::new(projection.clone(), rows);
        for payload in payloads {
            builders
                .append(payload, batch_rows)
                .change_context(AllowanceError::ProjectMetadata)?;
        }
        let metadata = builders
            .finish()
            .change_context(AllowanceError::ProjectMetadata)?;
        // A measure reads no decoded field, so its carrier holds one empty row per payload.
        let empty = StdArc::new(arrow_schema::Schema::empty());
        let carrier = RecordBatch::try_new_with_options(
            empty.clone(),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .change_context(AllowanceError::RunMeasure)?;
        let carrier = RuntimeRecordBatch::from_record_batch(empty, carrier)
            .change_context(AllowanceError::RunMeasure)?;
        let keys = vec![None; rows];
        let side_inputs = HashMap::default();
        for clause in &self.bound.clauses {
            let BoundCharge::Measure(program) = &clause.charge else {
                measured.push(None);
                continue;
            };
            let executed = execute_filter_map_program_on_batch(
                ProgramRun {
                    executor: run.executor,
                    now: run.now,
                    ack_timing: run.ack_timing,
                },
                program,
                FilterMapBatchInputs {
                    carrier: &carrier,
                    namespace_batches: &[],
                    keys: &keys,
                    side_inputs: &side_inputs,
                    ingest_metadata: Some(&metadata),
                },
                &[],
                None,
            )
            .await
            .change_context(AllowanceError::RunMeasure)?;
            if executed.selected_rows.len() != rows || executed.batch.row_count() != rows {
                return Err(Report::new(AllowanceError::MeasureRows {
                    produced: executed.batch.row_count(),
                    payloads: rows,
                }));
            }
            let Some(values) = executed.batch.column(0).as_uint64() else {
                return Err(Report::new(AllowanceError::RunMeasure));
            };
            // A measure has no FILTER, so the run keeps every payload, in order.
            let mut clause_values = Vec::with_capacity(rows);
            for (output_row, input_row) in executed.selected_rows.iter().enumerate() {
                if input_row != output_row {
                    return Err(Report::new(AllowanceError::MeasureRows {
                        produced: executed.batch.row_count(),
                        payloads: rows,
                    }));
                }
                if let Some(refusal) = metadata.refusal(input_row) {
                    clause_values.push(Err(RateLimitRejectionCause::MeasureFailed {
                        reason: refusal.message(),
                    }));
                    continue;
                }
                if let Some(side_error) = executed.batch.errors().row(output_row).first() {
                    clause_values.push(Err(RateLimitRejectionCause::MeasureFailed {
                        reason: format!("{}: {}", side_error.code().as_str(), side_error.reason),
                    }));
                    continue;
                }
                if values.is_null(output_row) {
                    clause_values.push(Err(RateLimitRejectionCause::MeasureFailed {
                        reason: "the measure computed no value".to_owned(),
                    }));
                    continue;
                }
                clause_values.push(Ok(values.value(output_row)));
            }
            measured.push(Some(clause_values));
        }
        Ok(measured)
    }

    /// Decides immediately whether a payload can be admitted through its measured `cost`.
    /// The intake attaches the payload's position and the time of any refusal.
    pub(super) fn admit(
        &mut self,
        cost: PayloadCost,
    ) -> Result<AllowanceDecision, Report<AllowanceError>> {
        let charges = match cost {
            PayloadCost::Charges(charges) => charges,
            PayloadCost::Rejected { clause, cause } => {
                return Ok(AllowanceDecision::Rejected { clause, cause });
            }
        };
        let now = Instant::now();
        let (clause, cause) = match self
            .limiter
            .admit_in_order_at(&charges, now)
            .change_context(AllowanceError::Admission)?
        {
            Admission::Admitted => return Ok(AllowanceDecision::Admitted),
            Admission::WaitUntil { clause, until } => {
                let refusing = self
                    .bound
                    .clauses
                    .get(clause)
                    .verified("the refusing clause index is within the bound clauses");
                if refusing.behavior == RateLimitBehavior::Pause {
                    return Ok(AllowanceDecision::Pause { until });
                }
                let retry_after = until.checked_duration_since(now).verified(
                    "an exhausted allowance returns an instant after this admission attempt",
                );
                let nanoseconds = i64::try_from(retry_after.as_nanos()).verified(
                    "a quota bounds the complete burst horizon below 2^63 nanoseconds, and the \
                     remaining wait is no longer than that horizon",
                );
                (
                    clause,
                    RateLimitRejectionCause::Throttled {
                        retry_after: DurationValue::from_nanoseconds(nanoseconds),
                    },
                )
            }
            Admission::NeverAdmissible {
                clause,
                cost,
                burst,
            } => (
                clause,
                RateLimitRejectionCause::AboveBurst {
                    cost: cost.get().into(),
                    burst,
                },
            ),
            // No clause of this allowance is keyed, so no key budget can run out.
            Admission::KeyBudgetExhausted { .. } => {
                return Err(Report::new(AllowanceError::Admission));
            }
        };
        let clause = clause
            .checked_add(1)
            .verified("a body's clauses are far fewer than usize::MAX");
        Ok(AllowanceDecision::Rejected { clause, cause })
    }

    /// Whether any clause runs a measure or reads a payload fact rather than charging one unit per
    /// message.
    pub(super) fn has_measures(&self) -> bool {
        self.bound
            .clauses
            .iter()
            .any(|clause| !matches!(clause.charge, BoundCharge::Payload))
    }

    /// How many `RATE LIMIT` clauses this allowance checks.
    pub(super) fn clause_count(&self) -> usize {
        self.bound.clauses.len()
    }

    /// The counters of this execution unit's allowance, cloned so the endpoint can record pause
    /// starts and durations when admission suspends and reopens.
    pub(super) fn counters(&self) -> IngestorRateLimitCounters {
        self.reporting.counters.clone()
    }

    /// Judges one row of a client producer batch against every clause in written order.
    ///
    /// Unlike [`Self::admit`], which assumes `PAUSE` clauses were pre-budgeted before reading,
    /// this judges both `PAUSE` and `SKIP` clauses per row: a `PAUSE` refusal returns
    /// [`RowAllowanceDecision::Paused`] with the instant the limiter gives for this row, without
    /// charging any clause; a `SKIP` refusal returns [`RowAllowanceDecision::Rejected`] with
    /// [`RateLimitRejectionCause::Throttled`].
    pub(super) fn admit_row(
        &mut self,
        charges: &[Charge],
    ) -> Result<RowAllowanceDecision, Report<AllowanceError>> {
        let now = Instant::now();
        match self
            .limiter
            .admit_in_order_at(charges, now)
            .change_context(AllowanceError::Admission)?
        {
            Admission::Admitted => Ok(RowAllowanceDecision::Admitted),
            Admission::WaitUntil { clause, until } => {
                let refusing = self
                    .bound
                    .clauses
                    .get(clause)
                    .verified("the refusing clause index is within the bound clauses");
                if refusing.behavior == RateLimitBehavior::Pause {
                    return Ok(RowAllowanceDecision::Paused { until });
                }
                let retry_after = until.checked_duration_since(now).unwrap_or(Duration::ZERO);
                let nanoseconds = i64::try_from(retry_after.as_nanos()).verified(
                    "a quota bounds the complete burst horizon below 2^63 nanoseconds, and the \
                     remaining wait is no longer than that horizon",
                );
                let clause = clause
                    .checked_add(1)
                    .verified("a body's clauses are far fewer than usize::MAX");
                Ok(RowAllowanceDecision::Rejected {
                    clause,
                    cause: RateLimitRejectionCause::Throttled {
                        retry_after: DurationValue::from_nanoseconds(nanoseconds),
                    },
                })
            }
            Admission::NeverAdmissible {
                clause,
                cost,
                burst,
            } => {
                let clause = clause
                    .checked_add(1)
                    .verified("a body's clauses are far fewer than usize::MAX");
                Ok(RowAllowanceDecision::Rejected {
                    clause,
                    cause: RateLimitRejectionCause::AboveBurst {
                        cost: cost.get().into(),
                        burst,
                    },
                })
            }
            Admission::KeyBudgetExhausted { .. } => Err(Report::new(AllowanceError::Admission)),
        }
    }

    /// Judges the messages of one read in order through [`split_read`], stopping at the first
    /// `PAUSE` refusal so that message and every message after it return unconsumed.
    pub(super) fn split_batch(
        &mut self,
        costs: Vec<PayloadCost>,
        metadata: &[IngestMetadataRow<'_>],
        occurred_at: Timestamp,
    ) -> Result<SplitRead<RateLimitRejection, Instant>, Report<AllowanceError>> {
        let mut costs = costs.into_iter();
        split_read(metadata.len(), |index| {
            let cost = costs
                .next()
                .verified("costs holds one entry for each payload of the read");
            let row = metadata
                .get(index)
                .verified("split_read visits only indices within the read");
            match self.admit(cost)? {
                AllowanceDecision::Admitted => Ok(ReadMessageVerdict::Accepted),
                AllowanceDecision::Rejected { clause, cause } => {
                    let rejection = RateLimitRejection::new(clause, cause, row, occurred_at);
                    if matches!(rejection.cause, RateLimitRejectionCause::Throttled { .. }) {
                        Ok(ReadMessageVerdict::Skipped(rejection))
                    } else {
                        Ok(ReadMessageVerdict::NeverAdmissible(rejection))
                    }
                }
                AllowanceDecision::Pause { until } => Ok(ReadMessageVerdict::Paused(until)),
            }
        })
    }

    /// Counts `returned` messages that a `PAUSE` clause returned unconsumed to the transport or
    /// answered not taken.
    pub(super) fn record_returned(&self, returned: usize) {
        self.reporting
            .counters
            .returned
            .inc_by(returned.arch_into());
    }

    /// Counts one pause of the unit's source for a `PAUSE` allowance as it starts, so a long
    /// pause is visible while it lasts.
    pub(super) fn record_pause_started(&self) {
        self.reporting.counters.paused.inc();
    }

    /// Adds the time one pause of the unit's source lasted, once it ended.
    pub(super) fn record_pause_ended(&self, paused: Duration) {
        self.reporting
            .counters
            .pause_seconds
            .inc_by(paused.as_secs_f64());
    }

    /// Whether a payload this unit rejects keeps its bytes for its ingestor's own arms.
    pub(super) fn refused_bytes(&self) -> RefusedPayloadBytes {
        refused_payload_bytes(
            &self.reporting.routing,
            &NodeRef::new(ModelKind::Ingestor, self.reporting.ingestor.clone()),
        )
    }

    /// Consumes the payload `rejection` stands for: counts it and offers its error to the
    /// ingestor's own arms. The ingestor consumes the payload and resolves `refused.acks` once
    /// the graph accepts what the arms send.
    pub(super) async fn reject(&self, rejection: &RateLimitRejection, refused: RefusedPayload<'_>) {
        self.reject_with_batch_rows(rejection, refused, None).await;
    }

    /// Like [`Self::reject`], passing `batch_rows` for a client producer row so ingest metadata
    /// projections that include `payload.rows` populate every declared column.
    pub(super) async fn reject_with_batch_rows(
        &self,
        rejection: &RateLimitRejection,
        refused: RefusedPayload<'_>,
        batch_rows: Option<usize>,
    ) {
        match rejection.cause {
            RateLimitRejectionCause::AboveBurst { .. } => self.reporting.counters.rejected.inc(),
            RateLimitRejectionCause::MeasureFailed { .. } => {
                self.reporting.counters.program_rejections.inc();
            }
            RateLimitRejectionCause::Throttled { .. } => {
                self.reporting.counters.throttled.inc();
            }
        }
        let RateLimitReporting {
            runtime,
            executor,
            domain,
            ingestor,
            routing,
            metadata,
            ..
        } = &self.reporting;
        let node = NodeRef::new(ModelKind::Ingestor, ingestor.clone());
        match batch_rows {
            Some(rows) => {
                offer_refused_payload_with_batch_rows(
                    runtime,
                    RefusalContext {
                        executor,
                        routing,
                        domain,
                        node: &node,
                        metadata,
                    },
                    refused,
                    Some(rows),
                    rejection.raised(),
                )
                .await;
            }
            None => {
                offer_refused_payload(
                    runtime,
                    RefusalContext {
                        executor,
                        routing,
                        domain,
                        node: &node,
                        metadata,
                    },
                    refused,
                    rejection.raised(),
                )
                .await;
            }
        }
    }
}

/// Why an ingestor's `RATE LIMIT` consumed a payload at intake.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a payload its allowance cannot admit, or whose measure fails, is an outcome the \
                  ingestor consumes"
    )
)]
pub(crate) enum RateLimitRejectionCause {
    /// The payload costs more than the clause's burst, which is the most it ever holds.
    #[error("a payload costing {cost} exceeds the burst {burst}")]
    AboveBurst { cost: u64, burst: NonZeroU32 },
    /// The clause's measure failed on the payload; `reason` names the failure and no value.
    #[error("the measure failed: {reason}")]
    MeasureFailed { reason: String },
    /// No clause could admit this payload now; the engine computed when all can admit it.
    #[error("the allowance has no room for this payload for {retry_after}")]
    Throttled { retry_after: DurationValue },
}

/// A payload its ingestor's `RATE LIMIT` rejected, as the message error that remains of it once
/// the ingestor consumed it. It never holds the payload or a value read from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RateLimitRejection {
    /// The rejection's stable reference, a UUIDv7.
    pub(crate) reference: Uuid,
    /// The position of the clause that rejected the payload, from 1.
    pub(crate) clause: usize,
    pub(crate) cause: RateLimitRejectionCause,
    /// Where the ingestor read the payload, when its metadata names a position.
    pub(crate) position: Option<TransportPosition>,
    pub(crate) occurred_at: Timestamp,
}

impl RateLimitRejection {
    pub(crate) const OPERATION: MessageErrorOperation = MessageErrorOperation::RateLimit;

    /// The class of the rejection: a payload costing more than a clause's `BURST` is larger than
    /// a declared limit, and a measure that failed on it is an expression that could not be
    /// computed.
    pub(crate) fn class(&self) -> MessageErrorClass {
        match self.cause {
            RateLimitRejectionCause::AboveBurst { .. } => MessageErrorClass::LIMIT,
            RateLimitRejectionCause::MeasureFailed { .. } => MessageErrorClass::EVALUATION,
            RateLimitRejectionCause::Throttled { .. } => MessageErrorClass::THROTTLED,
        }
    }

    /// The message error the rejection raises on its ingestor.
    pub(super) fn raised(&self) -> RaisedMessageError {
        let retry_after = match self.cause {
            RateLimitRejectionCause::Throttled { retry_after } => Some(retry_after),
            RateLimitRejectionCause::AboveBurst { .. }
            | RateLimitRejectionCause::MeasureFailed { .. } => None,
        };
        let operation_index = match self.cause {
            RateLimitRejectionCause::Throttled { .. } => u32::try_from(self.clause).ok(),
            RateLimitRejectionCause::AboveBurst { .. }
            | RateLimitRejectionCause::MeasureFailed { .. } => None,
        };
        let message = match (&self.cause, operation_index) {
            (RateLimitRejectionCause::Throttled { .. }, Some(_)) => {
                "rate limit rejection: allowance has no room".to_owned()
            }
            _ => format!("rate limit rejection {self}"),
        };
        RaisedMessageError {
            reference: self.reference,
            class: self.class(),
            message,
            operation: Self::OPERATION,
            operation_index,
            fields: SortedSet::new(),
            occurred_at: self.occurred_at,
            external_code: None,
            retry_after: retry_after.map(Box::new),
        }
    }

    /// The rejection of the payload `metadata` names, by the clause at `clause`, from 1, which the
    /// host rejected at `occurred_at`.
    pub(super) fn new(
        clause: usize,
        cause: RateLimitRejectionCause,
        metadata: &IngestMetadataRow<'_>,
        occurred_at: Timestamp,
    ) -> Self {
        Self {
            reference: uuid_v7(),
            clause,
            cause,
            position: metadata.position.map(TransportPosition::retain),
            occurred_at,
        }
    }
}

impl fmt::Display for RateLimitRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} at {}: ",
            self.reference,
            self.occurred_at.to_rfc3339()
        )?;
        match &self.cause {
            RateLimitRejectionCause::AboveBurst { cost, burst } => write!(
                formatter,
                "a payload costing {cost} exceeds the burst {burst} of RATE LIMIT clause {}",
                self.clause
            )?,
            RateLimitRejectionCause::MeasureFailed { .. } => write!(
                formatter,
                "the measure of RATE LIMIT clause {} failed for the payload",
                self.clause
            )?,
            RateLimitRejectionCause::Throttled { retry_after } => write!(
                formatter,
                "RATE LIMIT clause {} has no room for this payload for {retry_after}",
                self.clause
            )?,
        }
        if let Some(position) = &self.position {
            write!(formatter, " from {position}")?;
        }
        if let RateLimitRejectionCause::MeasureFailed { reason } = &self.cause {
            write!(formatter, ": {reason}")?;
        }
        Ok(())
    }
}
