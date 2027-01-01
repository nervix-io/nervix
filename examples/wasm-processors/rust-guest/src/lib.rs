//! Even-row filter reference guest built on the `nervix-wasm-sdk` crate.
//!
//! Rows are filtered by their global row ordinal: even ordinals are
//! preserved with their complete input row sidecars, odd ordinals are dropped
//! into the `acked` sidecar. Batches accumulate until every second batch or a
//! guest-requested one-second domain-clock timeout flushes the pending batch.
//!
//! The processed row count is the guest's durable computation state: a
//! recreated instance numbers the rows that follow from it, and a state
//! inspection sees it described as the one-row `progress` section. When the
//! input carries a `DURATION` field named `wait`, the guest also sums the wait
//! of every row it accepts, saves the total after the row ordinal, returns it
//! for each preserved row in a required `DURATION` destination field named
//! `total_wait`, and describes it as the one-row `waits` section. The batch the
//! guest still buffers belongs to the live instance together with its ACK
//! tokens, so a quiesce flush releases it and it is never saved or described.
//!
//! Sentinel first values exercise the error paths: `-100` routes a message
//! error, `-200` reports a global error, `-300` latches guest error state,
//! `-400` is filtered like any other value but leaves the guest unable to
//! serialize its state, and `-500` asks the host for a new state lifetime.
//!
//! Two more sentinels show a guest that keeps input undecided: a batch led by
//! `-600` is held, past every timeout and `nervix_flush`, with its ACK tokens,
//! until a batch led by `-601` releases every held row unchanged and confirms
//! itself. A held row therefore belongs to the live instance alone, and its
//! input is answered as not processed when the branch ends.
//!
//! When the input carries an `I64` field named `amount`, the guest summarizes
//! instead of filtering: it confirms every row as it accepts it, adds the row's
//! amount to a running total it saves after the row ordinal, and reports the
//! total at its next timeout or `nervix_flush` in a new row that carries no
//! input, to destinations whose one field is a required `I64` named `total`.
//! When that field is named `period_total` instead, the total covers a period
//! of six seconds in the domain's time (or the positive `I64` `period_secs`
//! input field when present), which begins with the first amount: the guest
//! keeps it through every `nervix_flush`, reports it only at the timeout that
//! ends the period, unless it is zero, and starts the next period from zero.
//! The host saves requested timeouts with the branch's state and restores them
//! with their original deadline, so a restored guest keeps its open period and
//! does not request a new timeout on subsequent input.

use std::{sync::Arc, time::Duration};

use arrow_array::{
    Array, ArrayRef, DurationNanosecondArray, Int32Array, Int64Array, RecordBatch, StringArray,
    UInt64Array,
};
use arrow_schema::ArrowError;
use error_stack::{Report, Result};
use nervix_wasm_sdk::{
    AckSidecar, AckTokenSet, BranchContext, GuestContext, GuestError, InputBatch, MessageErrorSet,
    NackSet, OutputColumnRef, OutputEnvelope, OutputRow, Processor, ProcessorField,
    ProcessorSchema, ProcessorType, StateChangeOutcome, StateResetRequestAnswer, StateScanBatch,
    StateTableSpec, TimeoutHandle,
};

const FLUSH_TIMEOUT: Duration = Duration::from_secs(1);
const FLUSH_EVERY_BATCHES: u64 = 2;
const UNSERIALIZABLE_STATE_VALUE: i32 = -400;
const REQUEST_STATE_RESET_VALUE: i32 = -500;
/// The first value of a batch the guest keeps undecided until a release.
const HOLD_VALUE: i32 = -600;
/// The first value of a batch that releases every held row.
const RELEASE_HELD_VALUE: i32 = -601;
/// The first value of a batch that marks this branch to trap when its `entries` table is scanned.
const TRAP_ON_SCAN_VALUE: i32 = -700;
/// The first value of a batch that marks this branch to dirty memory and trap during a state
/// table change (`DELETE` or `UPDATE`), proving the host drops the live instance and restores from
/// the newest save.
const TRAP_ON_CHANGE_VALUE: i32 = -701;
/// The first value of a batch that marks this branch to refuse a state table change (`DELETE` or
/// `UPDATE`), leaving branch state unchanged without latching error state.
const REFUSE_ON_CHANGE_VALUE: i32 = -702;
/// Optional destination field reporting how many rows the `entries` state table currently holds.
const ENTRIES_COUNT_FIELD: &str = "entries_count";
/// Optional destination field reporting the sum of `value` across rows in `entries`.
const ENTRIES_SUM_FIELD: &str = "entries_sum";
/// The input field whose lengths of time the guest totals.
const WAIT_FIELD: &str = "wait";
/// The destination field that receives the running total of the waits.
const TOTAL_WAIT_FIELD: &str = "total_wait";
/// The input field whose amounts a summarizing guest totals.
const AMOUNT_FIELD: &str = "amount";
/// Optional input field overriding the period length in seconds for period summaries.
const PERIOD_SECS_FIELD: &str = "period_secs";
/// The optional input field carrying a sensitive tag stored in the `entries` state table.
const SECRET_TAG_FIELD: &str = "secret_tag";
/// The destination field of the summary row that reports a summarizing guest's total.
const TOTAL_FIELD: &str = "total";
/// The destination field of the summary row that reports the total of one period.
const PERIOD_TOTAL_FIELD: &str = "period_total";
/// How long a period is.
const PERIOD: Duration = Duration::from_secs(6);
const EXTENDED_STATE_MAGIC: &[u8; 4] = b"NVE1";
const SAVED_STATE_REJECTION: &str = "saved state must be an 8-byte row ordinal, optionally \
                                     followed by an 8-byte total wait or total amount";

struct StateEntry {
    entry_id: u64,
    value: i32,
    secret_tag: Option<String>,
}

struct EvenRowFilter {
    /// Rows this branch has accepted. Saved and restored, it numbers the rows that follow.
    processed_rows: u64,
    /// The sum of the `wait` of every row this branch has accepted, in nanoseconds, when the
    /// branch's input carries a `DURATION` field named `wait`. Saved and restored after the row
    /// ordinal.
    total_wait: Option<i64>,
    /// Per-row entries recorded when the input carries a `secret_tag` field, exposed as the
    /// `entries` state table to exercise multi-row scanning and sensitive column redaction.
    entries: Vec<StateEntry>,
    /// Set by sentinel `-700` so a scratch-instance scan of `entries` traps while live processing
    /// continues unaffected.
    trap_on_scan: bool,
    /// Set by sentinel `-701` so a state-table change traps after dirtying in-memory `entries`.
    trap_on_change: bool,
    /// Set by sentinel `-702` so a state-table change returns a typed refusal.
    refuse_on_change: bool,
    /// Batches this instance has received, which drives the every-second-batch flush.
    processed_batches: u64,
    /// The accepted batch whose keep or drop decisions are not emitted yet.
    pending: Option<PendingBatch>,
    /// Batches led by the hold sentinel, kept undecided until a release.
    held: Vec<InputBatch>,
    /// The running total a branch whose input carries an `amount` field summarizes.
    summary: Option<Summary>,
    /// The sentinel value that left this instance unable to serialize its state.
    unserializable_by: Option<i32>,
}

/// An accepted batch the guest still buffers, and the ordinal and total wait of the row before
/// its first row.
struct PendingBatch {
    input: InputBatch,
    start_row: u64,
    start_total_wait: Option<i64>,
}

/// What a summarizing branch keeps: the total of the amounts it accepted, which it saves, whether
/// this instance accepted any since its last summary row, and when it reports.
struct Summary {
    total: i64,
    unreported: bool,
    reports: SummaryReports,
}

/// When a summarizing branch reports its total.
#[derive(Clone, Copy)]
enum SummaryReports {
    /// At its next timeout or `nervix_flush`. The total runs on.
    WhileRunning,
    /// Only at the timeout that ends a period, and only a total that isn't zero. The next period
    /// starts from zero.
    AtPeriodEnd,
}

/// The rows an envelope emits: each one's `value`, the total wait after it when the branch totals
/// its waits, the total a summary row reports, and optional `entries` table aggregates.
struct SelectedRows {
    values: Vec<i32>,
    total_waits: Option<Vec<i64>>,
    totals: Vec<i64>,
    entries_count: u64,
    entries_sum: i64,
}

impl SelectedRows {
    /// No rows, as a message-error envelope and a confirmation route: every generated column is
    /// empty.
    fn none() -> Self {
        Self {
            values: Vec::new(),
            total_waits: Some(Vec::new()),
            totals: Vec::new(),
            entries_count: 0,
            entries_sum: 0,
        }
    }
}

/// What the first route of an envelope decides besides the rows it carries.
#[derive(Default)]
struct Decisions {
    acked: Vec<AckTokenSet>,
    nacked: Vec<NackSet>,
    message_errors: Vec<MessageErrorSet>,
}

impl EvenRowFilter {
    fn flush_pending(&mut self, ctx: &mut GuestContext<'_>) -> Result<(), GuestError> {
        let Some(pending) = self.pending.take() else {
            return Ok(());
        };
        let output = filter_even_rows(
            ctx.branch().input_schema(),
            ctx.branch().output_schemas(),
            &pending,
            &self.entries,
        )?;
        ctx.emit(output)
    }

    /// Confirm every row of `input` as the guest accepts it and add its amount to the total, which
    /// the next timeout or flush reports.
    fn summarize(
        &mut self,
        ctx: &mut GuestContext<'_>,
        input: InputBatch,
    ) -> Result<(), GuestError> {
        let amount_column = amount_column_index(ctx.branch().input_schema())
            .ok_or_else(|| Report::new(GuestError::NotInitialized))?;
        let summary = self
            .summary
            .as_mut()
            .ok_or_else(|| Report::new(GuestError::NotInitialized))?;
        summary.total = add_amounts(summary.total, &input, amount_column)?;
        let period = period_duration(&input, ctx.branch().input_schema())?;
        let timeout = match summary.reports {
            SummaryReports::WhileRunning => Some(FLUSH_TIMEOUT),
            SummaryReports::AtPeriodEnd if summary.unreported => None,
            SummaryReports::AtPeriodEnd => Some(period),
        };
        summary.unreported = true;
        self.processed_rows = self
            .processed_rows
            .checked_add(input.row_count())
            .expect("a guest cannot process 2^64 rows in the lifetime of an instance");
        let decisions = Decisions {
            acked: input
                .acks()
                .rows
                .iter()
                .map(|row| AckTokenSet {
                    tokens: row.tokens.clone(),
                })
                .collect(),
            ..Decisions::default()
        };
        let output = routed_output(
            ctx.branch().input_schema(),
            ctx.branch().output_schemas(),
            &SelectedRows::none(),
            Vec::new(),
            decisions,
        )?;
        ctx.emit(output)?;
        if let Some(timeout) = timeout {
            ctx.request_timeout(timeout)?;
        }
        Ok(())
    }

    /// Report the total in one new row that carries no input, when the branch accepted an amount
    /// since its last report.
    fn report_summary(&mut self, ctx: &mut GuestContext<'_>) -> Result<(), GuestError> {
        let Some(summary) = self.summary.as_mut() else {
            return Ok(());
        };
        if !summary.unreported {
            return Ok(());
        }
        summary.unreported = false;
        let total = summary.total;
        if let SummaryReports::AtPeriodEnd = summary.reports {
            if total == 0 {
                return Ok(());
            }
            summary.total = 0;
        }
        let selected = SelectedRows {
            values: Vec::new(),
            total_waits: None,
            totals: vec![total],
            entries_count: 0,
            entries_sum: 0,
        };
        let output = routed_output(
            ctx.branch().input_schema(),
            ctx.branch().output_schemas(),
            &selected,
            vec![OutputRow::default()],
            Decisions::default(),
        )?;
        ctx.emit(output)
    }

    /// Emit every row of the batches the guest held, each carrying its own input, and confirm the
    /// rows of the batch that released them.
    fn release_held(
        &mut self,
        ctx: &mut GuestContext<'_>,
        release: &InputBatch,
    ) -> Result<(), GuestError> {
        let held = std::mem::take(&mut self.held);
        let mut selected = SelectedRows {
            values: Vec::new(),
            total_waits: None,
            totals: Vec::new(),
            entries_count: 0,
            entries_sum: 0,
        };
        let mut rows = Vec::new();
        for input in &held {
            let mut input_row = 0_usize;
            for batch in input.batches() {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(int32_input_error)?;
                for row in 0..values.len() {
                    selected.values.push(values.value(row));
                    rows.push(
                        input
                            .acks()
                            .rows
                            .get(input_row)
                            .cloned()
                            .unwrap_or_default(),
                    );
                    input_row += 1;
                }
            }
        }
        let decisions = Decisions {
            acked: release
                .acks()
                .rows
                .iter()
                .map(|row| AckTokenSet {
                    tokens: row.tokens.clone(),
                })
                .collect(),
            ..Decisions::default()
        };
        let output = routed_output(
            ctx.branch().input_schema(),
            ctx.branch().output_schemas(),
            &selected,
            rows,
            decisions,
        )?;
        ctx.emit(output)
    }
}

impl Processor for EvenRowFilter {
    fn create(branch: &BranchContext) -> Result<Self, GuestError> {
        let summary = summary_for(branch, 0);
        let total_wait = if summary.is_none() && wait_column_index(branch.input_schema()).is_some()
        {
            Some(0)
        } else {
            None
        };
        Ok(Self {
            processed_rows: 0,
            total_wait,
            entries: Vec::new(),
            trap_on_scan: false,
            trap_on_change: false,
            refuse_on_change: false,
            processed_batches: 0,
            pending: None,
            held: Vec::new(),
            summary,
            unserializable_by: None,
        })
    }

    fn process_batch(
        &mut self,
        ctx: &mut GuestContext<'_>,
        input: InputBatch,
    ) -> Result<(), GuestError> {
        self.processed_batches = self
            .processed_batches
            .checked_add(1)
            .expect("a guest cannot process 2^64 batches in the lifetime of an instance");
        if self.summary.is_some() {
            return self.summarize(ctx, input);
        }
        match first_i32_value(&input)? {
            Some(HOLD_VALUE) => {
                // No output carries the batch and no timeout or flush releases it, so its rows
                // stay undecided for as long as this instance lives or until a release.
                self.flush_pending(ctx)?;
                self.held.push(input);
                return Ok(());
            }
            Some(RELEASE_HELD_VALUE) => {
                self.flush_pending(ctx)?;
                return self.release_held(ctx, &input);
            }
            Some(-300) => return Err(GuestError::failed("guest error state for value -300")),
            Some(-200) => {
                ctx.report_global_error("guest global error for value -200");
                return Ok(());
            }
            Some(-100) => {
                let output_schema = ctx
                    .branch()
                    .output_schemas()
                    .first()
                    .ok_or_else(|| Report::new(GuestError::NotInitialized))?;
                let output = message_error_envelope(
                    ctx.branch().input_schema(),
                    output_schema,
                    input.acks(),
                    "guest message error for value -100".to_string(),
                )?;
                ctx.emit(output)?;
                return Ok(());
            }
            Some(REQUEST_STATE_RESET_VALUE) => {
                // The row ordinal this guest counts is unusable, so it asks for the whole state
                // lifetime rather than clearing the field. The host replaces it after this
                // callback returns: the batch still buffered here and the one that asked are both
                // left to their sources, and the instance that asked runs nothing more.
                let answer = ctx.request_state_reset();
                if answer == StateResetRequestAnswer::Refused {
                    return Err(GuestError::failed(
                        "host refused a state reset request from process_batch",
                    ));
                }
                return Ok(());
            }
            Some(UNSERIALIZABLE_STATE_VALUE) => {
                self.unserializable_by = Some(UNSERIALIZABLE_STATE_VALUE);
            }
            Some(TRAP_ON_SCAN_VALUE) => {
                self.trap_on_scan = true;
            }
            Some(TRAP_ON_CHANGE_VALUE) => {
                self.trap_on_change = true;
            }
            Some(REFUSE_ON_CHANGE_VALUE) => {
                self.refuse_on_change = true;
            }
            _ => {}
        }
        self.flush_pending(ctx)?;
        let start_row = self.processed_rows;
        self.processed_rows = self
            .processed_rows
            .checked_add(input.row_count())
            .expect("a guest cannot process 2^64 rows in the lifetime of an instance");
        let start_total_wait = self.total_wait;
        if let Some(total) = self.total_wait {
            let wait_column = wait_column_index(ctx.branch().input_schema())
                .ok_or_else(|| Report::new(GuestError::NotInitialized))?;
            self.total_wait = Some(add_waits(total, &input, wait_column)?);
        }
        if let Some(secret_column) = secret_tag_column_index(ctx.branch().input_schema()) {
            record_entries(&mut self.entries, start_row, &input, secret_column)?;
        }
        self.pending = Some(PendingBatch {
            input,
            start_row,
            start_total_wait,
        });
        if self.unserializable_by.is_some()
            || self.trap_on_scan
            || self.trap_on_change
            || self.refuse_on_change
            || self.processed_batches.is_multiple_of(FLUSH_EVERY_BATCHES)
        {
            return self.flush_pending(ctx);
        }
        ctx.request_timeout(FLUSH_TIMEOUT)?;
        Ok(())
    }

    fn on_timeout(
        &mut self,
        ctx: &mut GuestContext<'_>,
        _handle: TimeoutHandle,
    ) -> Result<(), GuestError> {
        self.report_summary(ctx)?;
        self.flush_pending(ctx)
    }

    /// Releases what the guest buffers, but never the rows it holds undecided or the total of an
    /// open period.
    fn flush(&mut self, ctx: &mut GuestContext<'_>) -> Result<(), GuestError> {
        if let Some(Summary {
            reports: SummaryReports::WhileRunning,
            ..
        }) = &self.summary
        {
            self.report_summary(ctx)?;
        }
        self.flush_pending(ctx)
    }

    fn save_state(&self) -> Result<Vec<u8>, GuestError> {
        if let Some(value) = self.unserializable_by {
            return Err(GuestError::failed(format!(
                "guest cannot serialize its state for value {value}"
            )));
        }
        let mut state = self.processed_rows.to_le_bytes().to_vec();
        let second_slot = if let Some(summary) = &self.summary {
            Some(summary.total)
        } else {
            self.total_wait
        };
        if self.entries.is_empty()
            && !self.trap_on_scan
            && !self.trap_on_change
            && !self.refuse_on_change
        {
            if let Some(total) = second_slot {
                state.extend_from_slice(&total.to_le_bytes());
            }
            return Ok(state);
        }
        state.extend_from_slice(&second_slot.unwrap_or(0).to_le_bytes());
        state.extend_from_slice(EXTENDED_STATE_MAGIC);
        let mut flags = 0_u8;
        if second_slot.is_some() {
            flags |= 1;
        }
        if self.trap_on_scan {
            flags |= 2;
        }
        if self.trap_on_change {
            flags |= 4;
        }
        if self.refuse_on_change {
            flags |= 8;
        }
        state.push(flags);
        let count = u32::try_from(self.entries.len())
            .map_err(|_| GuestError::failed("too many state entries to save"))?;
        state.extend_from_slice(&count.to_le_bytes());
        for entry in &self.entries {
            state.extend_from_slice(&entry.entry_id.to_le_bytes());
            state.extend_from_slice(&entry.value.to_le_bytes());
            match &entry.secret_tag {
                None => state.extend_from_slice(&u32::MAX.to_le_bytes()),
                Some(secret) => {
                    let len = u32::try_from(secret.len())
                        .map_err(|_| GuestError::failed("secret tag too large to save"))?;
                    state.extend_from_slice(&len.to_le_bytes());
                    state.extend_from_slice(secret.as_bytes());
                }
            }
        }
        Ok(state)
    }

    fn restore(branch: &BranchContext, state: &[u8]) -> Result<Self, GuestError> {
        let (ordinal, saved_total_wait, entries, trap_on_scan, trap_on_change, refuse_on_change) =
            match state.len() {
                8 => (state, None, Vec::new(), false, false, false),
                16 => {
                    let (ordinal, total) = state.split_at(8);
                    let total = <[u8; 8]>::try_from(total)
                        .expect("the second half of sixteen bytes is eight bytes");
                    (
                        ordinal,
                        Some(i64::from_le_bytes(total)),
                        Vec::new(),
                        false,
                        false,
                        false,
                    )
                }
                len if len >= 25 && &state[16..20] == EXTENDED_STATE_MAGIC => {
                    let ordinal = &state[0..8];
                    let second = <[u8; 8]>::try_from(&state[8..16])
                        .expect("bytes 8..16 are eight bytes");
                    let flags = state[20];
                    let saved_total = if flags & 1 != 0 {
                        Some(i64::from_le_bytes(second))
                    } else {
                        None
                    };
                    let trap_on_scan = flags & 2 != 0;
                    let trap_on_change = flags & 4 != 0;
                    let refuse_on_change = flags & 8 != 0;
                    let count = u32::from_le_bytes(
                        <[u8; 4]>::try_from(&state[21..25]).expect("bytes 21..25 are four bytes"),
                    ) as usize;
                    let mut cursor = &state[25..];
                    let mut entries = Vec::with_capacity(count.min(1024));
                    for _ in 0..count {
                        if cursor.len() < 16 {
                            return Err(GuestError::failed(SAVED_STATE_REJECTION));
                        }
                        let entry_id = u64::from_le_bytes(
                            <[u8; 8]>::try_from(&cursor[0..8]).expect("8 bytes for entry_id"),
                        );
                        let value = i32::from_le_bytes(
                            <[u8; 4]>::try_from(&cursor[8..12]).expect("4 bytes for value"),
                        );
                        let secret_len = u32::from_le_bytes(
                            <[u8; 4]>::try_from(&cursor[12..16]).expect("4 bytes for secret_len"),
                        );
                        cursor = &cursor[16..];
                        let secret_tag = if secret_len == u32::MAX {
                            None
                        } else {
                            let len = secret_len as usize;
                            if cursor.len() < len {
                                return Err(GuestError::failed(SAVED_STATE_REJECTION));
                            }
                            let secret = std::str::from_utf8(&cursor[..len])
                                .map_err(|_| GuestError::failed(SAVED_STATE_REJECTION))?
                                .to_string();
                            cursor = &cursor[len..];
                            Some(secret)
                        };
                        entries.push(StateEntry {
                            entry_id,
                            value,
                            secret_tag,
                        });
                    }
                    if !cursor.is_empty() {
                        return Err(GuestError::failed(SAVED_STATE_REJECTION));
                    }
                    (
                        ordinal,
                        saved_total,
                        entries,
                        trap_on_scan,
                        trap_on_change,
                        refuse_on_change,
                    )
                }
                _ => return Err(GuestError::failed(SAVED_STATE_REJECTION)),
            };
        let processed_rows = <[u8; 8]>::try_from(ordinal)
            .expect("the row ordinal is the first eight bytes of the saved state");
        // The second eight bytes are a summarizing branch's total amount, and otherwise the total
        // wait. A branch whose input has no wait field keeps no total; one whose input gained it
        // starts from no time at all.
        let summary = summary_for(branch, saved_total_wait.unwrap_or(0));
        let total_wait = if summary.is_none() && wait_column_index(branch.input_schema()).is_some()
        {
            Some(saved_total_wait.unwrap_or(0))
        } else {
            None
        };
        Ok(Self {
            processed_rows: u64::from_le_bytes(processed_rows),
            total_wait,
            entries,
            trap_on_scan,
            trap_on_change,
            refuse_on_change,
            processed_batches: 0,
            pending: None,
            held: Vec::new(),
            summary,
            unserializable_by: None,
        })
    }

    fn state_tables() -> Vec<StateTableSpec> {
        vec![
            StateTableSpec::read_only("progress", progress_table_fields()),
            StateTableSpec::read_only("waits", waits_table_fields()),
            StateTableSpec::read_only("entries", entries_table_fields())
                .allow_delete()
                .allow_update(),
        ]
    }

    fn scan_state_table(
        &self,
        table: &str,
        position: Option<&[u8]>,
        max_rows: usize,
    ) -> Result<StateScanBatch, GuestError> {
        if self.trap_on_scan {
            #[cfg(target_arch = "wasm32")]
            {
                core::arch::wasm32::unreachable();
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                return Err(GuestError::failed("guest trapped during state table scan"));
            }
        }
        match table {
            "progress" => {
                let fields = progress_table_fields();
                if position.is_some() || max_rows == 0 {
                    return StateScanBatch::empty("progress", &fields);
                }
                StateScanBatch::from_columns(
                    "progress",
                    &fields,
                    vec![Arc::new(UInt64Array::from(vec![self.processed_rows]))],
                    None,
                )
            }
            "waits" => {
                let fields = waits_table_fields();
                let Some(total) = self.total_wait else {
                    return StateScanBatch::empty("waits", &fields);
                };
                if position.is_some() || max_rows == 0 {
                    return StateScanBatch::empty("waits", &fields);
                }
                StateScanBatch::from_columns(
                    "waits",
                    &fields,
                    vec![Arc::new(DurationNanosecondArray::from(vec![total]))],
                    None,
                )
            }
            "entries" => {
                let fields = entries_table_fields();
                let start = match position {
                    None => 0_usize,
                    Some(bytes) => {
                        let raw = <[u8; 8]>::try_from(bytes)
                            .map_err(|_| Report::new(GuestError::Protocol))?;
                        usize::try_from(u64::from_le_bytes(raw))
                            .map_err(|_| Report::new(GuestError::Protocol))?
                    }
                };
                if start >= self.entries.len() || max_rows == 0 {
                    return StateScanBatch::empty("entries", &fields);
                }
                let end = start.saturating_add(max_rows).min(self.entries.len());
                let slice = &self.entries[start..end];
                let entry_ids = slice.iter().map(|entry| entry.entry_id).collect::<Vec<_>>();
                let values = slice.iter().map(|entry| entry.value).collect::<Vec<_>>();
                let secret_tags = slice
                    .iter()
                    .map(|entry| entry.secret_tag.as_deref())
                    .collect::<Vec<_>>();
                let next_position = (end < self.entries.len()).then(|| {
                    u64::try_from(end)
                        .expect("entry index fits u64")
                        .to_le_bytes()
                        .to_vec()
                });
                StateScanBatch::from_columns(
                    "entries",
                    &fields,
                    vec![
                        Arc::new(UInt64Array::from(entry_ids)),
                        Arc::new(Int32Array::from(values)),
                        Arc::new(StringArray::from(secret_tags)),
                    ],
                    next_position,
                )
            }
            _ => Err(Report::new(GuestError::UnknownStateTable {
                table: table.to_string(),
            })),
        }
    }

    fn delete_state_rows(
        &mut self,
        table: &str,
        rows: &[RecordBatch],
    ) -> Result<StateChangeOutcome, GuestError> {
        if table != "entries" {
            return Ok(StateChangeOutcome::Refused(format!(
                "state table '{table}' does not accept DELETE"
            )));
        }
        if self.refuse_on_change {
            return Ok(StateChangeOutcome::Refused(
                "branch refused DELETE on entries".to_string(),
            ));
        }
        if self.trap_on_change {
            // Dirty in-memory state right before trapping so tests verify the host drops the
            // trapped live instance and restores the branch from its newest save.
            self.entries.clear();
            #[cfg(target_arch = "wasm32")]
            {
                core::arch::wasm32::unreachable();
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                return Err(GuestError::failed(
                    "guest trapped during state table delete",
                ));
            }
        }
        let mut to_remove = Vec::new();
        for batch in rows {
            let entry_ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(
                        "entries column 0 is not a U64 entry_id column".to_string(),
                    )))
                })?;
            for row in 0..entry_ids.len() {
                if entry_ids.is_valid(row) {
                    to_remove.push(entry_ids.value(row));
                }
            }
        }
        let before = self.entries.len();
        self.entries
            .retain(|entry| !to_remove.contains(&entry.entry_id));
        let deleted = u64::try_from(before.saturating_sub(self.entries.len()))
            .expect("deleted entry count fits u64");
        Ok(StateChangeOutcome::Changed(deleted))
    }

    fn update_state_rows(
        &mut self,
        table: &str,
        current_rows: &[RecordBatch],
        new_rows: &[RecordBatch],
    ) -> Result<StateChangeOutcome, GuestError> {
        if table != "entries" {
            return Ok(StateChangeOutcome::Refused(format!(
                "state table '{table}' does not accept UPDATE"
            )));
        }
        if self.refuse_on_change {
            return Ok(StateChangeOutcome::Refused(
                "branch refused UPDATE on entries".to_string(),
            ));
        }
        if self.trap_on_change {
            self.entries.clear();
            #[cfg(target_arch = "wasm32")]
            {
                core::arch::wasm32::unreachable();
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                return Err(GuestError::failed(
                    "guest trapped during state table update",
                ));
            }
        }
        let mut updated = 0_u64;
        for (current_batch, new_batch) in current_rows.iter().zip(new_rows.iter()) {
            let current_ids = current_batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(
                        "current entries column 0 is not a U64 entry_id column".to_string(),
                    )))
                })?;
            let new_ids = new_batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(
                        "new entries column 0 is not a U64 entry_id column".to_string(),
                    )))
                })?;
            let new_values = new_batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(
                        "new entries column 1 is not an I32 value column".to_string(),
                    )))
                })?;
            let new_tags = new_batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(
                        "new entries column 2 is not a STRING secret_tag column".to_string(),
                    )))
                })?;
            for row in 0..current_batch.num_rows().min(new_batch.num_rows()) {
                let target_id = current_ids.value(row);
                if let Some(entry) = self
                    .entries
                    .iter_mut()
                    .find(|entry| entry.entry_id == target_id)
                {
                    entry.entry_id = new_ids.value(row);
                    entry.value = new_values.value(row);
                    entry.secret_tag = new_tags
                        .is_valid(row)
                        .then(|| new_tags.value(row).to_string());
                    updated = updated.saturating_add(1);
                }
            }
        }
        Ok(StateChangeOutcome::Changed(updated))
    }
}

nervix_wasm_sdk::export_processor!(EvenRowFilter);

fn progress_table_fields() -> Vec<ProcessorField> {
    vec![ProcessorField {
        name: "processed_rows".to_string(),
        ty: ProcessorType::U64,
        optional: false,
        sensitive: false,
    }]
}

fn waits_table_fields() -> Vec<ProcessorField> {
    vec![ProcessorField {
        name: TOTAL_WAIT_FIELD.to_string(),
        ty: ProcessorType::Duration,
        optional: false,
        sensitive: false,
    }]
}

fn entries_table_fields() -> Vec<ProcessorField> {
    vec![
        ProcessorField {
            name: "entry_id".to_string(),
            ty: ProcessorType::U64,
            optional: false,
            sensitive: false,
        },
        ProcessorField {
            name: "value".to_string(),
            ty: ProcessorType::I32,
            optional: false,
            sensitive: false,
        },
        ProcessorField {
            name: SECRET_TAG_FIELD.to_string(),
            ty: ProcessorType::String,
            optional: true,
            sensitive: true,
        },
    ]
}

fn secret_tag_column_index(input_schema: &ProcessorSchema) -> Option<usize> {
    input_schema
        .fields
        .iter()
        .position(|field| field.name == SECRET_TAG_FIELD && field.ty == ProcessorType::String)
}

fn record_entries(
    entries: &mut Vec<StateEntry>,
    start_row: u64,
    input: &InputBatch,
    secret_column: usize,
) -> Result<(), GuestError> {
    let mut entry_id = start_row;
    for batch in input.batches() {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(int32_input_error)?;
        let secrets = batch
            .column(secret_column)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(format!(
                    "input field '{SECRET_TAG_FIELD}' is not a STRING column"
                ))))
            })?;
        for row in 0..batch.num_rows() {
            entry_id = entry_id
                .checked_add(1)
                .expect("a guest cannot process 2^64 rows");
            let value = if values.is_valid(row) {
                values.value(row)
            } else {
                0
            };
            let secret_tag = secrets.is_valid(row).then(|| secrets.value(row).to_string());
            entries.push(StateEntry {
                entry_id,
                value,
                secret_tag,
            });
        }
    }
    Ok(())
}

fn int32_input_error() -> Report<GuestError> {
    Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(
        "input column 0 is not a non-null I32 column".to_string(),
    )))
}

/// The position of the input's `DURATION` field named `wait`, when it has one.
fn wait_column_index(input_schema: &ProcessorSchema) -> Option<usize> {
    input_schema
        .fields
        .iter()
        .position(|field| field.name == WAIT_FIELD && field.ty == ProcessorType::Duration)
}

/// The position of the input's `I64` field named `amount`, when it has one.
fn amount_column_index(input_schema: &ProcessorSchema) -> Option<usize> {
    input_schema
        .fields
        .iter()
        .position(|field| field.name == AMOUNT_FIELD && field.ty == ProcessorType::I64)
}

/// The summary of a branch whose input carries an `amount` field, starting from `total`.
fn summary_for(branch: &BranchContext, total: i64) -> Option<Summary> {
    amount_column_index(branch.input_schema())?;
    let reports_periods = branch
        .output_schemas()
        .iter()
        .flat_map(|schema| &schema.fields)
        .any(|field| field.name == PERIOD_TOTAL_FIELD);
    Some(Summary {
        total,
        unreported: reports_periods && total != 0,
        reports: if reports_periods {
            SummaryReports::AtPeriodEnd
        } else {
            SummaryReports::WhileRunning
        },
    })
}

/// The period duration for an `AtPeriodEnd` summary, overridden by an optional positive
/// `period_secs` (`I64`) input column when present, otherwise [`PERIOD`].
fn period_duration(
    input: &InputBatch,
    input_schema: &ProcessorSchema,
) -> Result<Duration, GuestError> {
    let Some(column) = input_schema
        .fields
        .iter()
        .position(|field| field.name == PERIOD_SECS_FIELD && field.ty == ProcessorType::I64)
    else {
        return Ok(PERIOD);
    };
    for batch in input.batches() {
        let secs = batch
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(format!(
                    "input field '{PERIOD_SECS_FIELD}' is not an I64 column"
                ))))
            })?;
        for value in secs.iter().flatten() {
            if let Ok(positive) = u64::try_from(value)
                && positive > 0
            {
                return Ok(Duration::from_secs(positive));
            }
        }
    }
    Ok(PERIOD)
}

/// `total` plus the amount of every row of `input`; a row without an amount adds nothing.
fn add_amounts(total: i64, input: &InputBatch, amount_column: usize) -> Result<i64, GuestError> {
    let mut total = total;
    for batch in input.batches() {
        let amounts = batch
            .column(amount_column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(format!(
                    "input field '{AMOUNT_FIELD}' is not an I64 column"
                ))))
            })?;
        for amount in amounts.iter().flatten() {
            total = total
                .checked_add(amount)
                .ok_or_else(|| GuestError::failed("the total amount overflows 64 bits"))?;
        }
    }
    Ok(total)
}

fn wait_input_error() -> Report<GuestError> {
    Report::new(GuestError::ArrowIpc(ArrowError::SchemaError(format!(
        "input field '{WAIT_FIELD}' is not a DURATION column"
    ))))
}

fn total_wait_overflow() -> Report<GuestError> {
    GuestError::failed("the total wait overflows 64 bits of nanoseconds")
}

/// The waits of one row's column, which the input's schema declares a `DURATION`.
fn wait_values(
    batch: &arrow_array::RecordBatch,
    wait_column: usize,
) -> Result<&DurationNanosecondArray, GuestError> {
    batch
        .column(wait_column)
        .as_any()
        .downcast_ref::<DurationNanosecondArray>()
        .ok_or_else(wait_input_error)
}

/// `total` plus the wait of every row of `input`; a row without a wait adds nothing.
fn add_waits(total: i64, input: &InputBatch, wait_column: usize) -> Result<i64, GuestError> {
    let mut total = total;
    for batch in input.batches() {
        let waits = wait_values(batch, wait_column)?;
        for wait in waits.iter().flatten() {
            total = total.checked_add(wait).ok_or_else(total_wait_overflow)?;
        }
    }
    Ok(total)
}

fn first_i32_value(input: &InputBatch) -> Result<Option<i32>, GuestError> {
    for batch in input.batches() {
        if batch.num_rows() == 0 {
            continue;
        }
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(int32_input_error)?;
        if values.is_valid(0) {
            return Ok(Some(values.value(0)));
        }
    }
    Ok(None)
}

fn filter_even_rows(
    input_schema: &ProcessorSchema,
    output_schemas: &[ProcessorSchema],
    pending: &PendingBatch,
    entries: &[StateEntry],
) -> Result<OutputEnvelope, GuestError> {
    if output_schemas.is_empty() {
        return Err(Report::new(GuestError::NotInitialized));
    }
    let acks = pending.input.acks();
    let wait_column = wait_column_index(input_schema);
    let entries_count = u64::try_from(entries.len()).expect("entry count fits u64");
    let entries_sum = entries
        .iter()
        .fold(0_i64, |acc, entry| acc.saturating_add(i64::from(entry.value)));
    let mut selected = SelectedRows {
        values: Vec::new(),
        total_waits: pending.start_total_wait.map(|_| Vec::new()),
        totals: Vec::new(),
        entries_count,
        entries_sum,
    };
    let mut running_total_wait = pending.start_total_wait;
    let mut selected_rows = Vec::new();
    let mut acked = acks.acked.clone();
    let mut next_row = pending.start_row;
    let mut input_row = 0_usize;
    for batch in pending.input.batches() {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(int32_input_error)?;
        let waits = match (running_total_wait, wait_column) {
            (Some(_), Some(wait_column)) => Some(wait_values(batch, wait_column)?),
            _ => None,
        };
        for row in 0..values.len() {
            next_row = next_row
                .checked_add(1)
                .expect("the rows counted here belong to one batch held in memory");
            if let (Some(total), Some(waits)) = (running_total_wait, waits)
                && waits.is_valid(row)
            {
                running_total_wait = Some(
                    total
                        .checked_add(waits.value(row))
                        .ok_or_else(total_wait_overflow)?,
                );
            }
            if next_row.is_multiple_of(2) && values.is_valid(row) {
                selected.values.push(values.value(row));
                if let (Some(totals), Some(total)) =
                    (selected.total_waits.as_mut(), running_total_wait)
                {
                    totals.push(total);
                }
                selected_rows.push(acks.rows.get(input_row).cloned().unwrap_or_default());
            } else if let Some(ack) = acks.rows.get(input_row) {
                acked.push(AckTokenSet {
                    tokens: ack.tokens.clone(),
                });
            }
            input_row += 1;
        }
    }

    routed_output(
        input_schema,
        output_schemas,
        &selected,
        selected_rows,
        Decisions {
            acked,
            nacked: acks.nacked.clone(),
            message_errors: acks.message_errors.clone(),
        },
    )
}

/// One envelope that sends `rows` to every output route, with the generated columns `selected`
/// supplies, and makes the `decisions` on the first route only.
fn routed_output(
    input_schema: &ProcessorSchema,
    output_schemas: &[ProcessorSchema],
    selected: &SelectedRows,
    rows: Vec<OutputRow>,
    decisions: Decisions,
) -> Result<OutputEnvelope, GuestError> {
    if output_schemas.is_empty() {
        return Err(Report::new(GuestError::NotInitialized));
    }
    let generated_fields = generated_fields(input_schema, output_schemas);
    let mut output = OutputEnvelope::new();
    for field in &generated_fields {
        output.add_generated_column(generated_column(field, selected)?, field.optional);
    }
    let mut decisions = Some(decisions);
    for output_schema in output_schemas {
        let columns = output_columns(input_schema, output_schema, &generated_fields)?;
        let route_decisions = decisions.take().unwrap_or_default();
        output.add_route(
            output_schema.name.clone(),
            columns,
            AckSidecar {
                rows: rows.clone(),
                acked: route_decisions.acked,
                nacked: route_decisions.nacked,
                message_errors: route_decisions.message_errors,
            },
        );
    }
    Ok(output)
}

fn message_error_envelope(
    input_schema: &ProcessorSchema,
    output_schema: &ProcessorSchema,
    acks: &AckSidecar,
    reason: String,
) -> Result<OutputEnvelope, GuestError> {
    let tokens = acks
        .rows
        .first()
        .map(|row| row.tokens.clone())
        .unwrap_or_default();
    let generated_fields = generated_fields(input_schema, std::slice::from_ref(output_schema));
    let mut output = OutputEnvelope::new();
    for field in &generated_fields {
        output.add_generated_column(
            generated_column(field, &SelectedRows::none())?,
            field.optional,
        );
    }
    let columns = output_columns(input_schema, output_schema, &generated_fields)?;
    output.add_route(
        output_schema.name.clone(),
        columns,
        AckSidecar {
            rows: Vec::new(),
            acked: acks.acked.clone(),
            nacked: acks.nacked.clone(),
            message_errors: vec![MessageErrorSet { tokens, reason }],
        },
    );
    Ok(output)
}

/// Required destination fields with no identical input field, deduplicated by
/// type and nullability so identically typed destinations share one generated
/// column. Optional destinations stay uninitialized instead.
fn generated_fields(
    input_schema: &ProcessorSchema,
    output_schemas: &[ProcessorSchema],
) -> Vec<ProcessorField> {
    let mut generated = Vec::<ProcessorField>::new();
    for destination in output_schemas.iter().flat_map(|schema| &schema.fields) {
        let is_input = input_schema.fields.iter().any(|source| {
            source.name == destination.name
                && source.ty == destination.ty
                && source.optional == destination.optional
        });
        if !is_input
            && !destination.optional
            && !generated
                .iter()
                .any(|field| field.ty == destination.ty && field.optional == destination.optional)
        {
            generated.push(destination.clone());
        }
    }
    generated
}

fn output_columns(
    input_schema: &ProcessorSchema,
    output_schema: &ProcessorSchema,
    generated_fields: &[ProcessorField],
) -> Result<Vec<OutputColumnRef>, GuestError> {
    output_schema
        .fields
        .iter()
        .map(|destination| {
            if let Some(column_index) = input_schema.fields.iter().position(|source| {
                source.name == destination.name
                    && source.ty == destination.ty
                    && source.optional == destination.optional
            }) {
                return Ok(OutputColumnRef::Input {
                    column_index: u32::try_from(column_index)
                        .map_err(|_| Report::new(GuestError::InvalidSize))?,
                });
            }
            if destination.optional {
                return Ok(OutputColumnRef::Uninitialized);
            }
            let column_index = generated_fields
                .iter()
                .position(|field| {
                    field.ty == destination.ty && field.optional == destination.optional
                })
                .ok_or_else(|| {
                    GuestError::failed(format!(
                        "no generated column source for required destination field '{}'",
                        destination.name
                    ))
                })?;
            Ok(OutputColumnRef::Generated {
                column_index: u32::try_from(column_index)
                    .map_err(|_| Report::new(GuestError::InvalidSize))?,
            })
        })
        .collect()
}

fn generated_column(
    field: &ProcessorField,
    selected: &SelectedRows,
) -> Result<ArrayRef, GuestError> {
    match (&field.ty, &selected.total_waits) {
        (ProcessorType::I32, _) if field.name == "value" => {
            Ok(Arc::new(Int32Array::from(selected.values.clone())))
        }
        (ProcessorType::String, _) => {
            let values = selected.values.iter().map(|_| "EVEN").collect::<Vec<_>>();
            Ok(Arc::new(StringArray::from(values)))
        }
        (ProcessorType::Duration, Some(total_waits)) if field.name == TOTAL_WAIT_FIELD => {
            Ok(Arc::new(DurationNanosecondArray::from(total_waits.clone())))
        }
        (ProcessorType::I64, _)
            if field.name == TOTAL_FIELD || field.name == PERIOD_TOTAL_FIELD =>
        {
            Ok(Arc::new(Int64Array::from(selected.totals.clone())))
        }
        (ProcessorType::U64, _) if field.name == ENTRIES_COUNT_FIELD => {
            let counts = vec![selected.entries_count; selected.values.len()];
            Ok(Arc::new(UInt64Array::from(counts)))
        }
        (ProcessorType::I64, _) if field.name == ENTRIES_SUM_FIELD => {
            let sums = vec![selected.entries_sum; selected.values.len()];
            Ok(Arc::new(Int64Array::from(sums)))
        }
        _ => Err(GuestError::failed(format!(
            "no generated value source for required field '{}'",
            field.name
        ))),
    }
}
