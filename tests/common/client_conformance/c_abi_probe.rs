//! The probe of the shared Rust binding's C ABI, run inside the harness's own process.
//!
//! It calls the exported functions exactly as a C host would, through raw pointers and
//! out-parameters, and prints the same report as every other probe. It runs on a blocking thread,
//! because every call of the binding blocks its caller.

use std::{io, ptr, slice, time::Duration};

use nervix_client_ffi::{
    Cancel, CellState, ClockEvent, ClockEventKind, ClockState, ConnectionOptions, DomainClock,
    EndReason, EntityLabelsInspection, Event, EventKind, Execution, FailureKind, FieldType,
    Outcome, Part, RestorationCause, RestorationWaitKind, Schema, Session, nx_cancel_free,
    nx_cancel_new, nx_cancel_trigger, nx_cancel_with_deadline, nx_clock_event_domain,
    nx_clock_event_generation, nx_clock_event_kind_of, nx_clock_event_paced,
    nx_clock_event_release, nx_clock_event_retain, nx_clock_event_state, nx_clock_event_tick,
    nx_connect_options_add_seed, nx_connect_options_basic_auth, nx_connect_options_ca_certificate,
    nx_connect_options_free, nx_connect_options_new, nx_connect_options_timeout,
    nx_connect_options_tls_requirement, nx_domain_clock_admission_window, nx_domain_clock_admits,
    nx_domain_clock_generation, nx_domain_clock_logical_time_at, nx_domain_clock_paced,
    nx_domain_clock_release, nx_domain_clock_retain, nx_domain_clock_state, nx_domain_clock_tick,
    nx_domain_clock_wall_duration_until, nx_entity_labels_count, nx_entity_labels_entry,
    nx_entity_labels_free, nx_entity_labels_revision, nx_error_execution_reference, nx_error_free,
    nx_error_kind_of, nx_error_message, nx_event_cell_varlen, nx_event_column_fixed,
    nx_event_column_states, nx_event_column_varlen, nx_event_end_reason, nx_event_frame,
    nx_event_kind_of, nx_event_release, nx_event_restoration_cause, nx_event_restoration_message,
    nx_event_restoration_retry_after, nx_event_restoration_wait, nx_event_retain,
    nx_event_row_count, nx_event_schema, nx_event_subscription, nx_execution_free,
    nx_execution_reference, nx_outcome_diagnostic, nx_outcome_diagnostic_count,
    nx_outcome_disposition, nx_outcome_entity_labels, nx_outcome_execution_reference,
    nx_outcome_free, nx_outcome_message, nx_outcome_schema, nx_outcome_subscription,
    nx_schema_field, nx_schema_field_count, nx_schema_field_level_decimal, nx_schema_free,
    nx_schema_parametrizer, nx_session_connect, nx_session_domain_clock, nx_session_execute,
    nx_session_free, nx_session_next_clock_event, nx_session_next_event, nx_session_prepare,
};
use nervix_primitives::thread;

use super::{ProbeExercise, ProbeTarget};

/// How long the probe waits for the rows it expects.
const ROWS_DEADLINE_MILLIS: u64 = 120_000;

/// How long the probe waits for the clock events each step of the scenario produces.
const CLOCK_DEADLINE_MILLIS: u64 = 120_000;

/// A reporting emitter: one call per report line.
pub(super) type Emit<'a> = dyn FnMut(&str) -> io::Result<()> + 'a;

/// Turns a returned failure into an error, releasing it.
pub(super) fn check(failure: *mut nervix_client_ffi::Failure) -> io::Result<()> {
    if failure.is_null() {
        return Ok(());
    }
    // SAFETY: a non-null failure is a live error the binding just returned, released once here.
    let (kind, message) = unsafe {
        let kind = nx_error_kind_of(failure);
        let mut message = ptr::null();
        let mut message_len = 0;
        nx_error_message(failure, &mut message, &mut message_len);
        let text =
            String::from_utf8_lossy(slice::from_raw_parts(message, message_len)).into_owned();
        nx_error_free(failure);
        (kind, text)
    };
    Err(io::Error::other(format!("{kind:?}: {message}")))
}

/// Reads a failure's kind and reference, releasing it, or reports that the call succeeded.
pub(super) fn expect_failure(failure: *mut nervix_client_ffi::Failure) -> io::Result<FailureKind> {
    if failure.is_null() {
        return Err(io::Error::other("the call succeeded where it had to fail"));
    }
    // SAFETY: a non-null failure is a live error the binding just returned, released once here.
    unsafe {
        let kind = nx_error_kind_of(failure);
        nx_error_free(failure);
        Ok(kind)
    }
}

/// Copies a borrowed byte string the binding wrote.
///
/// # Safety
///
/// `data` addresses `len` readable bytes.
pub(super) unsafe fn copied(data: *const u8, len: usize) -> Vec<u8> {
    if len == 0 {
        return Vec::new();
    }
    // SAFETY: the caller guarantees `len` readable bytes.
    unsafe { slice::from_raw_parts(data, len) }.to_vec()
}

pub(super) fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push_str(&format!("{byte:02x}"));
    }
    text
}

/// An open session, freed when dropped.
pub(super) struct OpenSession(pub(super) *mut Session);

struct OwnedOptions(*mut ConnectionOptions);

impl Drop for OwnedOptions {
    fn drop(&mut self) {
        // SAFETY: the handle is live and no connection call still reads it.
        unsafe { nx_connect_options_free(self.0) };
    }
}

impl Drop for OpenSession {
    fn drop(&mut self) {
        // SAFETY: the session is live and released exactly once, here.
        unsafe { nx_session_free(self.0) };
    }
}

/// A command outcome, freed when dropped.
struct OwnedOutcome(*mut Outcome);

impl Drop for OwnedOutcome {
    fn drop(&mut self) {
        // SAFETY: the outcome is live and released exactly once, here.
        unsafe { nx_outcome_free(self.0) };
    }
}

/// A schema, freed when dropped.
struct OwnedSchema(*mut Schema);

impl Drop for OwnedSchema {
    fn drop(&mut self) {
        // SAFETY: the schema is live and released exactly once, here.
        unsafe { nx_schema_free(self.0) };
    }
}

/// One reference to an event, released when dropped.
struct EventReference(*mut Event);

// SAFETY: an event is immutable and its references are counted atomically, so a reference may be
// released on any thread.
unsafe impl Send for EventReference {}

impl Drop for EventReference {
    fn drop(&mut self) {
        // SAFETY: this reference is live and released exactly once, here.
        unsafe { nx_event_release(self.0) };
    }
}

impl EventReference {
    fn retain(&self) -> Self {
        // SAFETY: this reference is live, and the binding returns a new one.
        Self(unsafe { nx_event_retain(self.0) })
    }
}

/// A cancellation token, freed when dropped.
pub(super) struct Token(pub(super) *mut Cancel);

// SAFETY: a token may be triggered from any thread, which is what the binding promises.
unsafe impl Send for Token {}
// SAFETY: as above; triggering takes a shared reference.
unsafe impl Sync for Token {}

impl Token {
    pub(super) fn new() -> Self {
        Self(nx_cancel_new())
    }

    pub(super) fn with_deadline(millis: u64) -> io::Result<Self> {
        let mut token = ptr::null_mut();
        // SAFETY: `token` is writable.
        check(unsafe { nx_cancel_with_deadline(millis, &mut token) })?;
        Ok(Self(token))
    }
}

impl Drop for Token {
    fn drop(&mut self) {
        // SAFETY: the token is live, no call waits on it any more, and it is released once, here.
        unsafe { nx_cancel_free(self.0) };
    }
}

impl OpenSession {
    fn connect(target: &ProbeTarget) -> io::Result<Self> {
        let mut session = ptr::null_mut();
        let options = OwnedOptions(nx_connect_options_new());
        // SAFETY: the options handle is live, and the credential buffers outlive the setter.
        check(unsafe {
            nx_connect_options_basic_auth(
                options.0,
                target.username.as_ptr(),
                target.username.len(),
                target.password.as_ptr(),
                target.password.len(),
            )
        })?;
        if let Some(pem) = &target.ca_pem {
            // SAFETY: the options handle is live, and the certificate bytes outlive the setter.
            check(unsafe {
                nx_connect_options_ca_certificate(options.0, pem.as_ptr(), pem.len())
            })?;
        }
        if let Some(seed) = &target.seed_uri {
            // SAFETY: the options handle is live; the seed bytes outlive this setter.
            check(unsafe { nx_connect_options_tls_requirement(options.0, 2) })?;
            let unavailable_seed = b"https://127.0.0.1:2";
            check(unsafe {
                nx_connect_options_add_seed(
                    options.0,
                    unavailable_seed.as_ptr(),
                    unavailable_seed.len(),
                )
            })?;
            check(unsafe { nx_connect_options_add_seed(options.0, seed.as_ptr(), seed.len()) })?;
            for (kind, millis) in [(1, 250), (2, 30_000), (3, 30_000)] {
                check(unsafe { nx_connect_options_timeout(options.0, kind, millis) })?;
            }
        }
        // SAFETY: every text argument addresses its length in readable bytes, and `session` is
        // writable.
        let connected = check(unsafe {
            nx_session_connect(
                target.grpc_uri.as_ptr(),
                target.grpc_uri.len(),
                target.domain.as_ptr(),
                target.domain.len(),
                options.0,
                ptr::null(),
                &mut session,
            )
        });
        connected?;
        Ok(Self(session))
    }

    /// Prepares and runs one command, returning its outcome.
    fn execute(&self, query: &str) -> io::Result<OwnedOutcome> {
        let mut execution: *mut Execution = ptr::null_mut();
        // SAFETY: the session is live, the query addresses its length, and `execution` is
        // writable.
        check(unsafe {
            nx_session_prepare(
                self.0,
                query.as_ptr(),
                query.len(),
                ptr::null(),
                &mut execution,
            )
        })?;
        let mut outcome = ptr::null_mut();
        // SAFETY: the session and execution are live and `outcome` is writable; the execution
        // is released once, after the call that reads it.
        let result = unsafe {
            let mut reference = ptr::null();
            let mut reference_len = 0;
            nx_execution_reference(execution, &mut reference, &mut reference_len);
            let prepared_reference = copied(reference, reference_len);
            let result = check(nx_session_execute(
                self.0,
                execution,
                ptr::null(),
                &mut outcome,
            ));
            nx_execution_free(execution);
            result.map(|()| prepared_reference)
        };
        let prepared_reference = result?;
        let outcome = OwnedOutcome(outcome);
        if let Some(reference) = outcome.execution_reference()
            && reference != prepared_reference
        {
            return Err(io::Error::other(
                "the outcome names another execution than the one prepared",
            ));
        }
        Ok(outcome)
    }

    fn next_event(&self, token: &Token) -> io::Result<EventReference> {
        let mut event = ptr::null_mut();
        // SAFETY: the session and token are live and `event` is writable.
        check(unsafe { nx_session_next_event(self.0, token.0, &mut event) })?;
        Ok(EventReference(event))
    }

    /// The clock the session holds for `domain`, or `None` when it follows none.
    fn domain_clock(&self, domain: &str) -> io::Result<Option<DomainClockReference>> {
        let mut clock = ptr::null_mut();
        // SAFETY: the session is live, the name addresses its length, and `clock` is writable.
        check(unsafe {
            nx_session_domain_clock(self.0, domain.as_ptr(), domain.len(), &mut clock)
        })?;
        if clock.is_null() {
            return Ok(None);
        }
        Ok(Some(DomainClockReference(clock)))
    }

    /// The next clock event, which must concern `domain`.
    fn next_clock_event(&self, token: &Token, domain: &str) -> io::Result<ClockEventReference> {
        let mut event = ptr::null_mut();
        // SAFETY: the session and token are live and `event` is writable.
        check(unsafe { nx_session_next_clock_event(self.0, token.0, &mut event) })?;
        let event = ClockEventReference(event);
        if event.domain() != domain {
            return Err(io::Error::other("a clock event arrived for another domain"));
        }
        Ok(event)
    }
}

/// One reference to a domain clock event, released when dropped.
struct ClockEventReference(*mut ClockEvent);

// SAFETY: a clock event is immutable and its references are counted atomically, so a reference may
// be released on any thread.
unsafe impl Send for ClockEventReference {}

impl Drop for ClockEventReference {
    fn drop(&mut self) {
        // SAFETY: this reference is live and released exactly once, here.
        unsafe { nx_clock_event_release(self.0) };
    }
}

/// One reference to the clock the session held for a followed domain when the probe read it,
/// released when dropped.
struct DomainClockReference(*mut DomainClock);

// SAFETY: a read of a domain clock never changes and its references are counted atomically, so a
// reference may be released on any thread.
unsafe impl Send for DomainClockReference {}

impl Drop for DomainClockReference {
    fn drop(&mut self) {
        // SAFETY: this reference is live and released exactly once, here.
        unsafe { nx_domain_clock_release(self.0) };
    }
}

/// The committed clock of a paced generation.
#[derive(Debug, PartialEq)]
struct PacedClock {
    generation: u64,
    period_nanos: u64,
    skew_nanos: u64,
    logical_origin: i64,
    utc_anchor: i64,
    time_rate: f64,
}

/// The progress a tick event reports.
struct Tick {
    generation: u64,
    tick_id: u64,
    logical_boundary: i64,
    serving_logical: i64,
}

/// The tick centers an admission window reports.
struct Window {
    earliest_center: i64,
    latest_center: i64,
}

/// How the report names an admission.
fn admission(admitted: bool) -> &'static str {
    if admitted {
        return "admitted";
    }
    "refused"
}

impl PacedClock {
    /// The report line of the clock, with `prefix` naming where it was read. The UTC anchor
    /// depends on when the scenario's START committed, so it is read but not reported.
    fn line(&self, prefix: &str, domain: &str) -> String {
        format!(
            "{prefix} domain={domain} generation={} state=paced period={} skew={} origin={} \
             rate=f64:{:016x}",
            self.generation,
            self.period_nanos,
            self.skew_nanos,
            self.logical_origin,
            self.time_rate.to_bits()
        )
    }

    /// An instant as the report names it: `origin` for the logical origin, and the instant
    /// otherwise.
    fn relative(&self, instant: i64) -> String {
        if instant == self.logical_origin {
            return "origin".to_string();
        }
        instant.to_string()
    }

    /// The report line of the projections of `read`, which holds this clock, at its own UTC
    /// anchor: the logical time there, the wait for the next tick center, the admission window,
    /// and whether an event at the skew's edge and one nanosecond past it are admitted.
    fn projection_line(&self, read: &DomainClockReference, domain: &str) -> io::Result<String> {
        let out_of_range = || io::Error::other("the clock's fields leave the logical time range");
        let period = i64::try_from(self.period_nanos).map_err(|_| out_of_range())?;
        let skew = i64::try_from(self.skew_nanos).map_err(|_| out_of_range())?;
        let next_center = self
            .logical_origin
            .checked_add(period)
            .ok_or_else(out_of_range)?;
        let edge = self
            .logical_origin
            .checked_add(skew)
            .ok_or_else(out_of_range)?;
        let beyond = edge.checked_add(1).ok_or_else(out_of_range)?;
        let at_anchor = read.logical_time_at(self.utc_anchor)?;
        let wait = read.wall_duration_until(self.utc_anchor, next_center)?;
        let Some(window) = read.admission_window(self.utc_anchor)? else {
            return Err(io::Error::other(
                "a paced clock reports no admission window",
            ));
        };
        let at_edge = admission(read.admits(self.utc_anchor, edge)?);
        let past_edge = admission(read.admits(self.utc_anchor, beyond)?);
        Ok(format!(
            "PROJECTION domain={domain} generation={} anchor={} wait={wait} window={}..{} \
             skew={at_edge} beyond={past_edge}",
            self.generation,
            self.relative(at_anchor),
            self.relative(window.earliest_center),
            self.relative(window.latest_center),
        ))
    }

    /// Holds a tick to this clock: the same generation, a boundary of the logical origin plus one
    /// period for every id before it, and a serving node's reading that never precedes the origin.
    fn check_tick(&self, tick: &Tick) -> io::Result<()> {
        if tick.generation != self.generation {
            return Err(io::Error::other(format!(
                "a tick of generation {} followed the state of generation {}",
                tick.generation, self.generation
            )));
        }
        let out_of_range = || io::Error::other("a tick id leaves the logical time range");
        let Some(periods) = tick.tick_id.checked_sub(1) else {
            return Err(io::Error::other("a tick id is zero"));
        };
        let Some(offset) = periods.checked_mul(self.period_nanos) else {
            return Err(out_of_range());
        };
        let Ok(offset) = i64::try_from(offset) else {
            return Err(out_of_range());
        };
        let Some(boundary) = self.logical_origin.checked_add(offset) else {
            return Err(out_of_range());
        };
        if boundary != tick.logical_boundary {
            return Err(io::Error::other(
                "a tick's boundary is not the origin plus one period for every id before it",
            ));
        }
        if tick.serving_logical < self.logical_origin {
            return Err(io::Error::other(
                "the serving node's logical reading precedes the logical origin",
            ));
        }
        Ok(())
    }

    /// The report line of a tick this clock holds.
    fn tick_line(&self, tick: &Tick, domain: &str) -> io::Result<String> {
        self.check_tick(tick)?;
        Ok(format!(
            "TICK domain={domain} generation={} boundary=origin+(id-1)*period",
            tick.generation
        ))
    }
}

impl ClockEventReference {
    fn retain(&self) -> Self {
        // SAFETY: this reference is live, and the binding returns a new one.
        Self(unsafe { nx_clock_event_retain(self.0) })
    }

    fn kind(&self) -> ClockEventKind {
        // SAFETY: the event is live.
        unsafe { nx_clock_event_kind_of(self.0) }
    }

    fn domain(&self) -> String {
        let mut domain = ptr::null();
        let mut domain_len = 0;
        // SAFETY: the event is live, the out-parameters are writable, and the name is copied while
        // the event is held.
        unsafe {
            nx_clock_event_domain(self.0, &mut domain, &mut domain_len);
            String::from_utf8_lossy(&copied(domain, domain_len)).into_owned()
        }
    }

    fn generation(&self) -> io::Result<u64> {
        let mut generation = 0;
        // SAFETY: the event is live and `generation` is writable.
        check(unsafe { nx_clock_event_generation(self.0, &mut generation) })?;
        Ok(generation)
    }

    fn state(&self) -> io::Result<ClockState> {
        let mut state = ClockState::Stopped;
        // SAFETY: the event is live and `state` is writable.
        check(unsafe { nx_clock_event_state(self.0, &mut state) })?;
        Ok(state)
    }

    fn paced(&self) -> io::Result<PacedClock> {
        let mut paced = PacedClock {
            generation: self.generation()?,
            period_nanos: 0,
            skew_nanos: 0,
            logical_origin: 0,
            utc_anchor: 0,
            time_rate: 0.0,
        };
        // SAFETY: the event is live and every out-parameter is writable.
        check(unsafe {
            nx_clock_event_paced(
                self.0,
                &mut paced.period_nanos,
                &mut paced.skew_nanos,
                &mut paced.logical_origin,
                &mut paced.utc_anchor,
                &mut paced.time_rate,
            )
        })?;
        Ok(paced)
    }

    fn tick(&self) -> io::Result<Tick> {
        let mut tick = Tick {
            generation: self.generation()?,
            tick_id: 0,
            logical_boundary: 0,
            serving_logical: 0,
        };
        // SAFETY: the event is live and every non-null out-parameter is writable; the probe reads
        // no authority UTC observation, which depends on when the tick was accepted.
        check(unsafe {
            nx_clock_event_tick(
                self.0,
                &mut tick.tick_id,
                &mut tick.logical_boundary,
                ptr::null_mut(),
                &mut tick.serving_logical,
            )
        })?;
        Ok(tick)
    }
}

impl DomainClockReference {
    fn retain(&self) -> Self {
        // SAFETY: this reference is live, and the binding returns a new one.
        Self(unsafe { nx_domain_clock_retain(self.0) })
    }

    fn generation(&self) -> u64 {
        // SAFETY: the read is live.
        unsafe { nx_domain_clock_generation(self.0) }
    }

    fn state(&self) -> ClockState {
        // SAFETY: the read is live.
        unsafe { nx_domain_clock_state(self.0) }
    }

    fn paced(&self) -> io::Result<PacedClock> {
        let mut paced = PacedClock {
            generation: self.generation(),
            period_nanos: 0,
            skew_nanos: 0,
            logical_origin: 0,
            utc_anchor: 0,
            time_rate: 0.0,
        };
        // SAFETY: the read is live and every out-parameter is writable.
        check(unsafe {
            nx_domain_clock_paced(
                self.0,
                &mut paced.period_nanos,
                &mut paced.skew_nanos,
                &mut paced.logical_origin,
                &mut paced.utc_anchor,
                &mut paced.time_rate,
            )
        })?;
        Ok(paced)
    }

    /// The id of the newest tick the read holds, when it holds one.
    fn tick_id(&self) -> Option<u64> {
        let mut tick_id = 0;
        // SAFETY: the read is live, `tick_id` is writable, and the binding allows the other
        // out-parameters to be null.
        let held = unsafe {
            nx_domain_clock_tick(
                self.0,
                &mut tick_id,
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        if !held {
            return None;
        }
        Some(tick_id)
    }

    fn logical_time_at(&self, utc: i64) -> io::Result<i64> {
        let mut logical = 0;
        // SAFETY: the read is live and `logical` is writable.
        check(unsafe { nx_domain_clock_logical_time_at(self.0, utc, &mut logical) })?;
        Ok(logical)
    }

    fn wall_duration_until(&self, utc: i64, target: i64) -> io::Result<u64> {
        let mut wait = 0;
        // SAFETY: the read is live and `wait` is writable.
        check(unsafe { nx_domain_clock_wall_duration_until(self.0, utc, target, &mut wait) })?;
        Ok(wait)
    }

    fn admission_window(&self, utc: i64) -> io::Result<Option<Window>> {
        let mut has_window = false;
        let mut window = Window {
            earliest_center: 0,
            latest_center: 0,
        };
        // SAFETY: the read is live and every out-parameter is writable.
        check(unsafe {
            nx_domain_clock_admission_window(
                self.0,
                utc,
                &mut has_window,
                &mut window.earliest_center,
                &mut window.latest_center,
            )
        })?;
        if !has_window {
            return Ok(None);
        }
        Ok(Some(window))
    }

    fn admits(&self, utc: i64, event: i64) -> io::Result<bool> {
        let mut admitted = false;
        // SAFETY: the read is live and `admitted` is writable.
        check(unsafe { nx_domain_clock_admits(self.0, utc, event, &mut admitted) })?;
        Ok(admitted)
    }
}

struct OwnedLabels(*mut EntityLabelsInspection);
impl Drop for OwnedLabels {
    fn drop(&mut self) {
        // SAFETY: this guard owns the live handle returned by the binding.
        unsafe { nx_entity_labels_free(self.0) };
    }
}

fn check_labels(session: &OpenSession, relay: &str) -> io::Result<()> {
    let outcome = session.execute(&format!("SHOW LABELS ON RELAY {relay} FORMAT TEXT;"))?;
    let mut labels = ptr::null_mut();
    // SAFETY: the outcome is live and the pointer output is writable.
    check(unsafe { nx_outcome_entity_labels(outcome.0, &mut labels) })?;
    if labels.is_null() {
        return Err(io::Error::other("typed labels are absent"));
    }
    let labels = OwnedLabels(labels);
    drop(outcome);
    let mut revision = 0;
    // SAFETY: the independently retained handle is live and revision is writable.
    if !unsafe { nx_entity_labels_revision(labels.0, &mut revision) } {
        return Err(io::Error::other("typed labels lack a committed revision"));
    }
    let mut found = false;
    // SAFETY: the independently retained handle is live.
    for index in 0..unsafe { nx_entity_labels_count(labels.0) } {
        let (mut key, mut value) = (ptr::null(), ptr::null());
        let (mut key_len, mut value_len) = (0, 0);
        // SAFETY: the handle is live, the index is bounded, and all outputs are writable.
        unsafe {
            check(nx_entity_labels_entry(
                labels.0,
                index,
                &mut key,
                &mut key_len,
                &mut value,
                &mut value_len,
            ))?;
            if copied(key, key_len) == b"probe" {
                found = copied(value, value_len) == " retained Δ ".as_bytes();
            }
        }
    }
    if !found {
        return Err(io::Error::other("typed labels lost exact metadata"));
    }
    Ok(())
}

impl OwnedOutcome {
    fn disposition(&self) -> String {
        // SAFETY: the outcome is live.
        let disposition = unsafe { nx_outcome_disposition(self.0) };
        let name = format!("{disposition:?}");
        let mut snake = String::new();
        for (index, character) in name.chars().enumerate() {
            if character.is_uppercase() && index > 0 {
                snake.push('_');
            }
            snake.push(character.to_ascii_lowercase());
        }
        snake
    }

    fn message(&self) -> String {
        let mut message = ptr::null();
        let mut message_len = 0;
        // SAFETY: the outcome is live and the out-parameters are writable.
        unsafe {
            nx_outcome_message(self.0, &mut message, &mut message_len);
            String::from_utf8_lossy(&copied(message, message_len)).into_owned()
        }
    }

    fn execution_reference(&self) -> Option<Vec<u8>> {
        let mut reference = ptr::null();
        let mut reference_len = 0;
        // SAFETY: the outcome is live and the out-parameters are writable.
        unsafe {
            if !nx_outcome_execution_reference(self.0, &mut reference, &mut reference_len) {
                return None;
            }
            Some(copied(reference, reference_len))
        }
    }

    /// The report line of a failed command: its disposition, diagnostic count and first span.
    fn error_line(&self) -> io::Result<String> {
        // SAFETY: the outcome is live.
        let count = unsafe { nx_outcome_diagnostic_count(self.0) };
        let mut span = "none".to_string();
        if count > 0 {
            let mut message = ptr::null();
            let mut message_len = 0;
            let mut has_span = false;
            let mut start = 0;
            let mut end = 0;
            // SAFETY: the outcome is live and every out-parameter is writable.
            check(unsafe {
                nx_outcome_diagnostic(
                    self.0,
                    0,
                    &mut message,
                    &mut message_len,
                    &mut has_span,
                    &mut start,
                    &mut end,
                )
            })?;
            if has_span {
                span = format!("{start}..{end}");
            }
        }
        Ok(format!(
            "ERROR {} diagnostics={count} span={span}",
            self.disposition()
        ))
    }

    fn schema(&self) -> io::Result<OwnedSchema> {
        let mut name = ptr::null();
        let mut name_len = 0;
        let mut generation = 0;
        // SAFETY: the outcome is live and the out-parameters are writable.
        let opened =
            unsafe { nx_outcome_subscription(self.0, &mut name, &mut name_len, &mut generation) };
        if !opened || generation == 0 {
            return Err(io::Error::other(
                "the subscribe command opened no subscription",
            ));
        }
        let mut schema = ptr::null_mut();
        // SAFETY: the outcome is live and `schema` is writable.
        check(unsafe { nx_outcome_schema(self.0, &mut schema) })?;
        Ok(OwnedSchema(schema))
    }
}

/// The digits of a `DECIMAL` level: `precision` in all, `scale` of them after the point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Digits {
    pub(super) precision: u8,
    pub(super) scale: u8,
}

impl Digits {
    /// The bytes of one unscaled value: 16 for a precision up to 38, 32 above it.
    pub(super) fn width(self) -> usize {
        if self.precision <= 38 { 16 } else { 32 }
    }

    /// The report's spelling of a decimal of these digits.
    pub(super) fn type_name(self) -> String {
        format!("DECIMAL<{},{}>", self.precision, self.scale)
    }
}

/// The report's spelling of a decimal's unscaled words, which the binding copies in native byte
/// order: their bytes from the least significant, as hex.
pub(super) fn decimal_text(words: &[u8]) -> String {
    let mut little_endian = words.to_vec();
    if cfg!(target_endian = "big") {
        little_endian.reverse();
    }
    format!("decimal:{}", hex(&little_endian))
}

/// One field of a schema, as the report names it.
#[derive(Debug, Clone)]
struct Field {
    name: String,
    field_type: FieldType,
    /// The digits of a `DECIMAL` field, which every other field lacks.
    digits: Option<Digits>,
    nullable: bool,
    sensitive: bool,
}

impl Field {
    fn type_name(&self) -> String {
        if let Some(digits) = self.digits {
            return digits.type_name();
        }
        let name = match self.field_type {
            FieldType::U8 => "U8",
            FieldType::I8 => "I8",
            FieldType::U16 => "U16",
            FieldType::I16 => "I16",
            FieldType::U32 => "U32",
            FieldType::I32 => "I32",
            FieldType::U64 => "U64",
            FieldType::I64 => "I64",
            FieldType::F32 => "F32",
            FieldType::F64 => "F64",
            FieldType::Bool => "BOOL",
            FieldType::String => "STRING",
            FieldType::Bytes => "BYTES",
            FieldType::Datetime => "DATETIME",
            FieldType::FixedList => "FIXED_LIST",
            FieldType::List => "LIST",
            FieldType::Duration => "DURATION",
            FieldType::Decimal => "DECIMAL",
        };
        name.to_string()
    }

    fn line(&self, prefix: &str) -> String {
        let nullable = if self.nullable {
            "nullable"
        } else {
            "required"
        };
        let sensitive = if self.sensitive {
            "sensitive"
        } else {
            "public"
        };
        format!(
            "{prefix} {} {} {nullable} {sensitive}",
            self.name,
            self.type_name()
        )
    }
}

impl OwnedSchema {
    fn fields(&self, part: Part) -> io::Result<Vec<Field>> {
        let part = part_code(part);
        let mut count = 0;
        // SAFETY: the schema is live and `count` is writable.
        check(unsafe { nx_schema_field_count(self.0, part, &mut count) })?;
        let mut fields = Vec::with_capacity(count);
        for index in 0..count {
            let mut name = ptr::null();
            let mut name_len = 0;
            let mut field_type = FieldType::U8;
            let mut nullable = false;
            let mut sensitive = false;
            // SAFETY: the schema is live and every out-parameter is writable.
            check(unsafe {
                nx_schema_field(
                    self.0,
                    part,
                    index,
                    &mut name,
                    &mut name_len,
                    &mut field_type,
                    &mut nullable,
                    &mut sensitive,
                )
            })?;
            // SAFETY: the binding wrote a borrowed name of `name_len` bytes.
            let name = String::from_utf8_lossy(&unsafe { copied(name, name_len) }).into_owned();
            let digits = if field_type == FieldType::Decimal {
                let mut precision = 0;
                let mut scale = 0;
                // SAFETY: the schema is live and both out-parameters are writable.
                check(unsafe {
                    nx_schema_field_level_decimal(
                        self.0,
                        part,
                        index,
                        0,
                        &mut precision,
                        &mut scale,
                    )
                })?;
                Some(Digits { precision, scale })
            } else {
                None
            };
            fields.push(Field {
                name,
                field_type,
                digits,
                nullable,
                sensitive,
            });
        }
        Ok(fields)
    }

    fn parametrizer(&self) -> Option<String> {
        let mut name = ptr::null();
        let mut name_len = 0;
        // SAFETY: the schema is live and the out-parameters are writable.
        unsafe {
            if !nx_schema_parametrizer(self.0, &mut name, &mut name_len) {
                return None;
            }
            Some(String::from_utf8_lossy(&copied(name, name_len)).into_owned())
        }
    }
}

fn part_code(part: Part) -> i32 {
    match part {
        Part::Rows => 1,
        Part::BranchKey => 2,
    }
}

/// A column copied out of a batch in one call per buffer.
enum Column {
    Fixed { width: usize, values: Vec<u8> },
    Varlen { offsets: Vec<u64>, data: Vec<u8> },
}

impl EventReference {
    fn kind(&self) -> EventKind {
        // SAFETY: the event is live.
        unsafe { nx_event_kind_of(self.0) }
    }

    fn row_count(&self) -> usize {
        // SAFETY: the event is live.
        let count = unsafe { nx_event_row_count(self.0) };
        usize::try_from(count).expect("a batch's row count fits in memory")
    }

    fn frame(&self) -> io::Result<&[u8]> {
        let mut frame = ptr::null();
        let mut frame_len = 0;
        // SAFETY: the event is live and the out-parameters are writable.
        check(unsafe { nx_event_frame(self.0, &mut frame, &mut frame_len) })?;
        // SAFETY: the frame is borrowed from the event, which outlives the returned slice.
        Ok(unsafe { slice::from_raw_parts(frame, frame_len) })
    }

    fn states(&self, part: Part, column: usize, cells: usize) -> io::Result<Vec<CellState>> {
        let mut states = vec![0_u8; cells];
        // SAFETY: the event is live and `states` holds `cells` writable bytes.
        check(unsafe {
            nx_event_column_states(self.0, part_code(part), column, states.as_mut_ptr(), cells)
        })?;
        states
            .into_iter()
            .map(|state| match state {
                1 => Ok(CellState::Value),
                2 => Ok(CellState::Null),
                3 => Ok(CellState::Redacted),
                other => Err(io::Error::other(format!("unknown cell state {other}"))),
            })
            .collect()
    }

    fn column(&self, part: Part, column: usize, field: &Field, cells: usize) -> io::Result<Column> {
        let width = match field.field_type {
            FieldType::U8 | FieldType::I8 | FieldType::Bool => Some(1),
            FieldType::U16 | FieldType::I16 => Some(2),
            FieldType::U32 | FieldType::I32 | FieldType::F32 => Some(4),
            FieldType::U64
            | FieldType::I64
            | FieldType::F64
            | FieldType::Datetime
            | FieldType::Duration => Some(8),
            FieldType::Decimal => match field.digits {
                Some(digits) => Some(digits.width()),
                None => return Err(io::Error::other("a DECIMAL field names no digits")),
            },
            FieldType::String | FieldType::Bytes => None,
            FieldType::FixedList | FieldType::List => {
                return Err(io::Error::other("list columns are read from the frame"));
            }
        };
        let part = part_code(part);
        if let Some(width) = width {
            let mut values = vec![0_u8; cells * width];
            // SAFETY: the event is live and `values` holds its length in writable bytes.
            check(unsafe {
                nx_event_column_fixed(
                    self.0,
                    part,
                    column,
                    values.as_mut_ptr().cast(),
                    values.len(),
                )
            })?;
            return Ok(Column::Fixed { width, values });
        }
        let mut data_len = 0;
        // SAFETY: the event is live; a null `data` asks only for the length.
        check(unsafe {
            nx_event_column_varlen(
                self.0,
                part,
                column,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                0,
                &mut data_len,
            )
        })?;
        let mut offsets = vec![0_u64; cells + 1];
        // A non-null pointer even for an empty column, which a null pointer would only size.
        let mut data = vec![0_u8; data_len.max(1)];
        // SAFETY: the event is live and both buffers hold their lengths in writable entries.
        check(unsafe {
            nx_event_column_varlen(
                self.0,
                part,
                column,
                offsets.as_mut_ptr(),
                offsets.len(),
                data.as_mut_ptr(),
                data.len(),
                &mut data_len,
            )
        })?;
        data.truncate(data_len);
        Ok(Column::Varlen { offsets, data })
    }

    /// Borrows one string or bytes value without copying it.
    fn borrowed(&self, part: Part, row: usize, column: usize) -> io::Result<&[u8]> {
        let mut value = ptr::null();
        let mut value_len = 0;
        // SAFETY: the event is live and the out-parameters are writable.
        check(unsafe {
            nx_event_cell_varlen(
                self.0,
                part_code(part),
                row,
                column,
                &mut value,
                &mut value_len,
            )
        })?;
        if value_len == 0 {
            return Ok(&[]);
        }
        // SAFETY: the value is borrowed from the event's frame, which outlives the slice.
        Ok(unsafe { slice::from_raw_parts(value, value_len) })
    }

    /// Renders every cell of `part`, one list of `name=value` strings per row.
    fn render(&self, part: Part, fields: &[Field], cells: usize) -> io::Result<Vec<Vec<String>>> {
        let mut rows = vec![Vec::with_capacity(fields.len()); cells];
        for (column, field) in fields.iter().enumerate() {
            let states = self.states(part, column, cells)?;
            let values = self.column(part, column, field, cells)?;
            for (row, state) in states.iter().enumerate() {
                let rendered = match state {
                    CellState::Null => "null".to_string(),
                    CellState::Redacted => "redacted".to_string(),
                    CellState::Value => render_value(field, &values, row, self, part, column)?,
                };
                rows[row].push(format!("{}={rendered}", field.name));
            }
        }
        Ok(rows)
    }

    /// The report lines of a rows event.
    fn row_lines(&self, fields: &[Field], key_fields: &[Field]) -> io::Result<Vec<String>> {
        let count = self.row_count();
        let key = if key_fields.is_empty() {
            Vec::new()
        } else {
            self.render(Part::BranchKey, key_fields, 1)?
                .into_iter()
                .next()
                .expect("a branch key renders as one row")
        };
        let rows = self.render(Part::Rows, fields, count)?;
        Ok(rows
            .into_iter()
            .map(|cells| format!("ROW [{}] {}", key.join(" "), cells.join(" ")))
            .collect())
    }
}

fn render_value(
    field: &Field,
    column: &Column,
    row: usize,
    event: &EventReference,
    part: Part,
    index: usize,
) -> io::Result<String> {
    match column {
        Column::Fixed { width, values } => {
            let bytes = &values[row * width..(row + 1) * width];
            let rendered = match field.field_type {
                FieldType::U8 => format!("u8:{}", bytes[0]),
                FieldType::I8 => format!("i8:{}", i8::from_ne_bytes([bytes[0]])),
                FieldType::U16 => format!("u16:{}", u16::from_ne_bytes([bytes[0], bytes[1]])),
                FieldType::I16 => format!("i16:{}", i16::from_ne_bytes([bytes[0], bytes[1]])),
                FieldType::U32 => format!("u32:{}", u32::from_ne_bytes(four(bytes))),
                FieldType::I32 => format!("i32:{}", i32::from_ne_bytes(four(bytes))),
                FieldType::U64 => format!("u64:{}", u64::from_ne_bytes(eight(bytes))),
                FieldType::I64 => format!("i64:{}", i64::from_ne_bytes(eight(bytes))),
                FieldType::F32 => format!("f32:{:08x}", u32::from_ne_bytes(four(bytes))),
                FieldType::F64 => format!("f64:{:016x}", u64::from_ne_bytes(eight(bytes))),
                FieldType::Bool => format!("bool:{}", bytes[0] != 0),
                FieldType::Datetime => format!("datetime:{}", i64::from_ne_bytes(eight(bytes))),
                FieldType::Duration => format!("duration:{}", i64::from_ne_bytes(eight(bytes))),
                FieldType::Decimal => decimal_text(bytes),
                other => return Err(io::Error::other(format!("{other:?} is not fixed-width"))),
            };
            Ok(rendered)
        }
        Column::Varlen { offsets, data } => {
            let start = usize::try_from(offsets[row]).expect("an offset fits in memory");
            let end = usize::try_from(offsets[row + 1]).expect("an offset fits in memory");
            let copied = &data[start..end];
            let borrowed = event.borrowed(part, row, index)?;
            if copied != borrowed {
                return Err(io::Error::other(
                    "a copied value differs from the same value borrowed from the frame",
                ));
            }
            let prefix = match field.field_type {
                FieldType::String => "str",
                _ => "bytes",
            };
            Ok(format!("{prefix}:{}", hex(copied)))
        }
    }
}

fn four(bytes: &[u8]) -> [u8; 4] {
    bytes.try_into().expect("a four-byte column value")
}

fn eight(bytes: &[u8]) -> [u8; 8] {
    bytes.try_into().expect("an eight-byte column value")
}

/// Runs the probe's exercise against `target`, reporting through `emit`.
pub(super) fn run(target: &ProbeTarget, emit: &mut Emit<'_>) -> io::Result<()> {
    let session = OpenSession::connect(target)?;
    match &target.exercise {
        ProbeExercise::StateInspection => Err(io::Error::other(
            "the native inspection exercise runs through Python, Ruby or the JVM",
        )),
        ProbeExercise::Subscription {
            relay,
            subscription,
            rows,
        } => run_subscription(&session, relay, subscription, *rows, emit),
        ProbeExercise::DomainClock => run_domain_clock(&session, &target.domain, emit),
        ProbeExercise::Connection => run_connection(&session, emit),
        ProbeExercise::Restoration {
            relay,
            subscription,
        } => run_restoration(&session, relay, subscription, emit),
        ProbeExercise::Endpoints { ingestor, emitter } => {
            super::c_abi_endpoints::run(&session, &target.domain, ingestor, emitter, emit)
        }
        ProbeExercise::ResourceUpload { query, payload } => {
            super::c_abi_upload::run(&session, query, payload, emit)
        }
    }
}

fn run_connection(session: &OpenSession, emit: &mut Emit<'_>) -> io::Result<()> {
    emit("CONNECTED seed")?;
    let deadline = Token::with_deadline(20)?;
    let mut event = ptr::null_mut();
    // SAFETY: the session and deadline are live; the event output is writable.
    let failure = unsafe { nx_session_next_event(session.0, deadline.0, &mut event) };
    if expect_failure(failure)? != FailureKind::Deadline {
        return Err(io::Error::other(
            "an empty event stream did not wait until its deadline",
        ));
    }
    emit("EVENT wait=deadline")?;
    for (label, query) in [
        ("ATTACH", "ATTACH DOMAIN CLOCK;"),
        ("SUBSCRIBE", "CREATE SUBSCRIPTION probe TO events;"),
        ("DELETE", "DELETE SUBSCRIPTION probe;"),
    ] {
        let mut execution = ptr::null_mut();
        // SAFETY: the session is live, the query bytes and outputs are valid.
        check(unsafe {
            nx_session_prepare(
                session.0,
                query.as_ptr(),
                query.len(),
                ptr::null(),
                &mut execution,
            )
        })?;
        let mut first = ptr::null_mut();
        let mut again = ptr::null_mut();
        // SAFETY: the session and execution are live; outputs are writable. Every handle is freed.
        let report = unsafe {
            let first_result = check(nx_session_execute(
                session.0,
                execution,
                ptr::null(),
                &mut first,
            ));
            let again_result = first_result.and_then(|()| {
                check(nx_session_execute(
                    session.0,
                    execution,
                    ptr::null(),
                    &mut again,
                ))
            });
            nx_execution_free(execution);
            again_result
        };
        report?;
        let first = OwnedOutcome(first);
        let again = OwnedOutcome(again);
        emit(&format!(
            "{label} first={} replay={}",
            first.disposition(),
            again.disposition()
        ))?;
    }
    emit("CHECKS ok")?;
    emit("PASS")
}

/// The name a probe report gives `cause`.
fn restoration_cause_name(cause: RestorationCause) -> &'static str {
    match cause {
        RestorationCause::InTransaction => "in_transaction",
        RestorationCause::InvalidStatement => "invalid_statement",
        RestorationCause::NameInUse => "name_in_use",
        RestorationCause::InvalidFilter => "invalid_filter",
        RestorationCause::Unavailable => "unavailable",
        RestorationCause::Rejected => "rejected",
        RestorationCause::Failed => "failed",
    }
}

/// The name a probe report gives `wait`.
fn restoration_wait_name(wait: RestorationWaitKind) -> &'static str {
    match wait {
        RestorationWaitKind::Announcement => "announcement",
        RestorationWaitKind::TransactionEnd => "transaction_end",
        RestorationWaitKind::RequestAnswered => "request_answered",
        RestorationWaitKind::Retry => "retry",
    }
}

/// The name a probe report gives `reason`.
fn end_reason_name(reason: EndReason) -> &'static str {
    match reason {
        EndReason::RelayRemoved => "relay_removed",
        EndReason::RelayChanged => "relay_changed",
    }
}

/// Opens a subscription, then reports how the session that replaces the lost one answers its
/// reopening: a refusal for now with its cause, message and wait, or the end of the subscription
/// with its reason.
fn run_restoration(
    session: &OpenSession,
    relay: &str,
    subscription: &str,
    emit: &mut Emit<'_>,
) -> io::Result<()> {
    let opened = session.execute(&format!("CREATE SUBSCRIPTION {subscription} TO {relay};"))?;
    if opened.disposition() != "completed" {
        return Err(io::Error::other("the subscription was not opened"));
    }
    emit("SUBSCRIBED")?;
    let deadline = Token::with_deadline(120_000)?;
    let interrupted = session.next_event(&deadline)?;
    if interrupted.kind() != EventKind::Interrupted {
        return Err(io::Error::other(
            "the lost session did not interrupt its subscription",
        ));
    }
    emit("INTERRUPTED")?;
    let answer = session.next_event(&deadline)?;
    match answer.kind() {
        EventKind::Ended => {
            let mut reason = EndReason::RelayRemoved;
            // SAFETY: the event is live and the output is writable.
            unsafe { check(nx_event_end_reason(answer.0, &mut reason)) }?;
            emit(&format!("ENDED reason={}", end_reason_name(reason)))?;
        }
        EventKind::RestorationFailed => {
            let mut cause = RestorationCause::Failed;
            let mut wait = RestorationWaitKind::Announcement;
            let mut message = ptr::null();
            let mut len = 0;
            // SAFETY: the event is live and the outputs are writable; the returned text is copied
            // before this reference is released.
            let text = unsafe {
                check(nx_event_restoration_cause(answer.0, &mut cause))?;
                check(nx_event_restoration_message(
                    answer.0,
                    &mut message,
                    &mut len,
                ))?;
                check(nx_event_restoration_wait(answer.0, &mut wait))?;
                String::from_utf8(copied(message, len)).map_err(io::Error::other)?
            };
            let after = match wait {
                RestorationWaitKind::Retry => {
                    let mut nanos = 0;
                    // SAFETY: the event is live and the output is writable.
                    unsafe { check(nx_event_restoration_retry_after(answer.0, &mut nanos)) }?;
                    if nanos == 0 {
                        return Err(io::Error::other("the restoration retry wait was zero"));
                    }
                    " after=positive"
                }
                RestorationWaitKind::Announcement
                | RestorationWaitKind::TransactionEnd
                | RestorationWaitKind::RequestAnswered => "",
            };
            emit(&format!(
                "RESTORATION cause={} message={text} wait={}{after}",
                restoration_cause_name(cause),
                restoration_wait_name(wait)
            ))?;
        }
        EventKind::Rows
        | EventKind::DeliveryLost
        | EventKind::RowsSkipped
        | EventKind::Interrupted
        | EventKind::ConsumerOverflow => {
            return Err(io::Error::other(
                "the reopening was neither refused nor ended",
            ));
        }
    }
    emit("CHECKS ok")?;
    emit("PASS")
}

/// Reads rows through a subscription, with an operation and a failing command before it.
fn run_subscription(
    session: &OpenSession,
    relay: &str,
    subscription: &str,
    expected_rows: usize,
    emit: &mut Emit<'_>,
) -> io::Result<()> {
    let operation = session.execute(&format!("SHOW CREATE RELAY {relay};"))?;
    emit(&format!("OPERATION {}", operation.disposition()))?;
    if operation.message().is_empty() {
        return Err(io::Error::other(
            "a completed SHOW CREATE RELAY returned no text",
        ));
    }

    let failed = session.execute("CREATE RELAY;")?;
    emit(&failed.error_line()?)?;

    let opened = session.execute(&format!("CREATE SUBSCRIPTION {subscription} TO {relay};"))?;
    let schema = opened.schema()?;
    let fields = schema.fields(Part::Rows)?;
    for field in &fields {
        emit(&field.line("FIELD"))?;
    }
    let key_fields = schema.fields(Part::BranchKey)?;
    if let Some(parametrizer) = schema.parametrizer() {
        emit(&format!("PARAMETRIZER {parametrizer}"))?;
    }
    for field in &key_fields {
        emit(&field.line("KEY"))?;
    }
    emit(super::SUBSCRIBED_LINE)?;

    let rows_deadline = Token::with_deadline(ROWS_DEADLINE_MILLIS)?;
    let mut rows_seen = 0;
    let mut retained = Vec::new();
    let mut reported = Vec::new();
    while rows_seen < expected_rows {
        let event = session.next_event(&rows_deadline)?;
        if event.kind() != EventKind::Rows {
            return Err(io::Error::other(format!(
                "the subscription reported {:?} before its rows arrived",
                event.kind()
            )));
        }
        let mut name = ptr::null();
        let mut name_len = 0;
        let mut generation = 0;
        // SAFETY: the event is live and the out-parameters are writable.
        let subscription_name = unsafe {
            nx_event_subscription(event.0, &mut name, &mut name_len, &mut generation);
            copied(name, name_len)
        };
        if subscription_name != subscription.as_bytes() {
            return Err(io::Error::other("rows arrived for another subscription"));
        }
        let mut event_schema = ptr::null_mut();
        // SAFETY: the event is live and `event_schema` is writable.
        check(unsafe { nx_event_schema(event.0, &mut event_schema) })?;
        let event_schema = OwnedSchema(event_schema);
        if event_schema.fields(Part::Rows)?.len() != fields.len() {
            return Err(io::Error::other(
                "an event's schema differs from the opened schema",
            ));
        }
        let lines = event.row_lines(&fields, &key_fields)?;
        rows_seen += lines.len();
        for line in &lines {
            emit(line)?;
        }
        reported.push(lines);
        // Keep a second reference and let the first go, so the rows must survive on it alone.
        retained.push(event.retain());
        drop(event);
    }

    check_labels(session, relay)?;
    check_retention(&retained, &reported, &fields, &key_fields)?;
    check_cancellation(session)?;
    emit("CHECKS ok")?;

    let closed = session.execute(&format!("DELETE SUBSCRIPTION {subscription};"))?;
    emit(&format!("CLOSED {}", closed.disposition()))?;
    emit("PASS")?;
    Ok(())
}

/// Attaches to the domain's running clock and reads the clock the attach reported before its
/// first tick, then follows the generation the scenario's STOP and START begin and the attachment
/// restored after the scenario ends the session, and detaches.
fn run_domain_clock(session: &OpenSession, domain: &str, emit: &mut Emit<'_>) -> io::Result<()> {
    check_clock_cancellation(session)?;
    let attached = session.execute("ATTACH DOMAIN CLOCK;")?;
    emit(&format!("ATTACHED {}", attached.disposition()))?;

    // The clock the attach reported, read before any event about the attachment.
    let Some(read) = session.domain_clock(domain)? else {
        return Err(io::Error::other(
            "the session follows no clock after its attach completed",
        ));
    };
    let state = read.state();
    if state != ClockState::Paced {
        return Err(io::Error::other(format!(
            "the attach reported a {state:?} clock rather than the running paced one"
        )));
    }
    let clock = read.paced()?;
    let clock_line = clock.line("CLOCK", domain);
    emit(&clock_line)?;
    emit(&clock.projection_line(&read, domain)?)?;

    let mut followed = FollowedClock::attached(session, domain, clock);
    let deadline = Token::with_deadline(CLOCK_DEADLINE_MILLIS)?;
    let first_tick = followed.first_tick(&deadline)?;
    let tick_line = followed.clock()?.tick_line(&first_tick.tick()?, domain)?;
    emit(&tick_line)?;
    let reported = ReportedClock {
        domain,
        clock_line,
        tick_line,
    };
    reported.check_retention(read, first_tick)?;

    // The scenario stops the domain and starts it again at another origin and rate.
    let deadline = Token::with_deadline(CLOCK_DEADLINE_MILLIS)?;
    let started = followed.next_generation(&deadline)?;
    emit(&started.paced()?.line("STATE", domain))?;
    let tick = followed.first_tick(&deadline)?;
    emit(&followed.clock()?.tick_line(&tick.tick()?, domain)?)?;

    // The scenario ends the session, and the binding attaches the clock again on the next one.
    let deadline = Token::with_deadline(CLOCK_DEADLINE_MILLIS)?;
    followed.interruption(&deadline)?;
    emit(&format!("INTERRUPTED domain={domain}"))?;
    let restored = followed.restored(&deadline)?;
    emit(&restored.paced()?.line("STATE", domain))?;
    let tick = followed.first_tick(&deadline)?;
    emit(&followed.clock()?.tick_line(&tick.tick()?, domain)?)?;

    let detached = session.execute("DETACH DOMAIN CLOCK;")?;
    emit(&format!("DETACHED {}", detached.disposition()))?;
    emit("CHECKS ok")?;
    emit("PASS")?;
    Ok(())
}

/// What the probe has read about the domain's clock: the generation of the newest state, its
/// mapping while it is paced, and whether the session holding the attachment ended since.
///
/// Every event is held to what was read before it, and a read of the clock taken right after it is
/// held to be no older: a tick of one generation never follows the state of another, no tick
/// arrives while the clock is not paced or between an interruption and the restored state, and a
/// state never goes back to an earlier generation.
struct FollowedClock<'a> {
    session: &'a OpenSession,
    domain: &'a str,
    generation: u64,
    paced: Option<PacedClock>,
    interrupted: bool,
}

impl<'a> FollowedClock<'a> {
    /// Follows the clock the attach reported.
    fn attached(session: &'a OpenSession, domain: &'a str, clock: PacedClock) -> Self {
        Self {
            session,
            domain,
            generation: clock.generation,
            paced: Some(clock),
            interrupted: false,
        }
    }

    /// The paced clock ticks are held to.
    fn clock(&self) -> io::Result<&PacedClock> {
        match &self.paced {
            Some(clock) => Ok(clock),
            None => Err(io::Error::other("the followed clock is not paced")),
        }
    }

    /// The next event about the domain, held to what the probe read before it.
    fn next(&mut self, deadline: &Token) -> io::Result<ClockEventReference> {
        let event = self.session.next_clock_event(deadline, self.domain)?;
        match event.kind() {
            ClockEventKind::State => self.observe(&event)?,
            ClockEventKind::Tick => self.check_tick(&event)?,
            ClockEventKind::Interrupted => self.interrupted = true,
            ClockEventKind::RestorationFailed => {}
            ClockEventKind::Ended => {
                return Err(io::Error::other("the server ended the attachment"));
            }
        }
        Ok(event)
    }

    fn observe(&mut self, event: &ClockEventReference) -> io::Result<()> {
        let generation = event.generation()?;
        if generation < self.generation {
            return Err(io::Error::other(format!(
                "a state of generation {generation} followed one of generation {}",
                self.generation
            )));
        }
        let state = event.state()?;
        let paced = match state {
            ClockState::Paced => Some(event.paced()?),
            ClockState::Stopped | ClockState::Uninstalled | ClockState::Unpaced => None,
        };
        let read = self.read()?;
        if read.generation() < generation {
            return Err(io::Error::other(
                "a read of the clock is older than the state the probe took",
            ));
        }
        if read.generation() == generation {
            if read.state() != state {
                return Err(io::Error::other(
                    "a read of the clock differs from the state of its generation",
                ));
            }
            if let Some(mapping) = &paced
                && read.paced()? != *mapping
            {
                return Err(io::Error::other(
                    "a read of the clock differs from the mapping of its generation",
                ));
            }
        }
        self.generation = generation;
        self.paced = paced;
        self.interrupted = false;
        Ok(())
    }

    fn check_tick(&self, event: &ClockEventReference) -> io::Result<()> {
        if self.interrupted {
            return Err(io::Error::other(
                "a tick arrived before the restored attachment reported its clock",
            ));
        }
        let tick = event.tick()?;
        self.clock()?.check_tick(&tick)?;
        let read = self.read()?;
        if read.generation() < tick.generation {
            return Err(io::Error::other(
                "a read of the clock is older than the tick the probe took",
            ));
        }
        if read.generation() == tick.generation
            && let Some(held) = read.tick_id()
            && held < tick.tick_id
        {
            return Err(io::Error::other(
                "a read of the clock holds an older tick than the probe took",
            ));
        }
        Ok(())
    }

    fn read(&self) -> io::Result<DomainClockReference> {
        match self.session.domain_clock(self.domain)? {
            Some(read) => Ok(read),
            None => Err(io::Error::other(
                "the session follows no clock of the domain after an event about it",
            )),
        }
    }

    /// The first tick of the followed generation. A state reporting that generation again is
    /// taken on the way; one of another generation fails the probe.
    fn first_tick(&mut self, deadline: &Token) -> io::Result<ClockEventReference> {
        let generation = self.generation;
        loop {
            let event = self.next(deadline)?;
            let kind = event.kind();
            if kind == ClockEventKind::Tick {
                return Ok(event);
            }
            if kind != ClockEventKind::State || self.generation != generation {
                return Err(io::Error::other(format!(
                    "the clock reported {kind:?} of generation {} before the first tick of \
                     generation {generation}",
                    self.generation
                )));
            }
        }
    }

    /// The paced state of a generation after the followed one. The followed generation's ticks
    /// and the states before the new paced one are taken on the way.
    fn next_generation(&mut self, deadline: &Token) -> io::Result<ClockEventReference> {
        let previous = self.generation;
        loop {
            let event = self.next(deadline)?;
            let kind = event.kind();
            if kind == ClockEventKind::State && self.generation > previous && self.paced.is_some() {
                return Ok(event);
            }
            if kind != ClockEventKind::Tick && kind != ClockEventKind::State {
                return Err(io::Error::other(format!(
                    "the clock reported {kind:?} before a generation after {previous}"
                )));
            }
        }
    }

    /// The interruption of the attachment. The followed generation's ticks and states are taken
    /// on the way.
    fn interruption(&mut self, deadline: &Token) -> io::Result<ClockEventReference> {
        let generation = self.generation;
        loop {
            let event = self.next(deadline)?;
            let kind = event.kind();
            if kind == ClockEventKind::Interrupted {
                return Ok(event);
            }
            if kind != ClockEventKind::Tick
                && (kind != ClockEventKind::State || self.generation != generation)
            {
                return Err(io::Error::other(format!(
                    "the clock reported {kind:?} of generation {} before the interruption",
                    self.generation
                )));
            }
        }
    }

    /// The paced state the restored attachment reports. A refused restoration, which the session
    /// repeats, and a clock reported uninstalled are taken on the way.
    fn restored(&mut self, deadline: &Token) -> io::Result<ClockEventReference> {
        loop {
            let event = self.next(deadline)?;
            let kind = event.kind();
            if kind == ClockEventKind::State && self.paced.is_some() {
                return Ok(event);
            }
            if kind == ClockEventKind::Tick {
                return Err(io::Error::other(
                    "a tick arrived while the restored clock was not paced",
                ));
            }
        }
    }
}

/// The lines a probe reported for the clock the attach reported and its first tick.
struct ReportedClock<'a> {
    domain: &'a str,
    clock_line: String,
    tick_line: String,
}

impl ReportedClock<'_> {
    /// Rereads the clock the attach reported and the first tick through retained references after
    /// their first references were released on another thread.
    fn check_retention(
        &self,
        read: DomainClockReference,
        tick: ClockEventReference,
    ) -> io::Result<()> {
        let retained_read = read.retain();
        let retained_tick = tick.retain();
        let releaser = thread::spawn(move || {
            drop(read);
            drop(tick);
        });
        releaser.join().map_err(|_| {
            io::Error::other("releasing clock references on another thread panicked")
        })?;
        let clock = retained_read.paced()?;
        let clock_again = clock.line("CLOCK", self.domain);
        let tick_again = clock.tick_line(&retained_tick.tick()?, self.domain)?;
        if clock_again != self.clock_line || tick_again != self.tick_line {
            return Err(io::Error::other(
                "a retained clock or tick reads differently than it did",
            ));
        }
        Ok(())
    }
}

/// Cancels a clock wait from another thread, then lets a deadline end another. The session
/// follows no clock yet, so nothing but its token ends either wait.
fn check_clock_cancellation(session: &OpenSession) -> io::Result<()> {
    let token = Token::new();
    let session_pointer = SessionPointer(session.0);
    let result = thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let session = &session_pointer;
            let token = &token;
            let mut event = ptr::null_mut();
            // SAFETY: the session outlives this scope and the token is live.
            FailurePointer(unsafe { nx_session_next_clock_event(session.0, token.0, &mut event) })
        });
        thread::sleep(Duration::from_millis(100));
        // SAFETY: the token is live.
        unsafe { nx_cancel_trigger(token.0) };
        waiter.join()
    });
    let failure = result.map_err(|_| io::Error::other("the cancelled clock waiter panicked"))?;
    let kind = expect_failure(failure.0)?;
    if kind != FailureKind::Cancelled {
        return Err(io::Error::other(format!(
            "a cancelled clock wait failed with {kind:?}"
        )));
    }

    let deadline = Token::with_deadline(50)?;
    let mut event = ptr::null_mut();
    // SAFETY: the session and token are live and `event` is writable.
    let kind =
        expect_failure(unsafe { nx_session_next_clock_event(session.0, deadline.0, &mut event) })?;
    if kind != FailureKind::Deadline {
        return Err(io::Error::other(format!(
            "an expired clock wait failed with {kind:?}"
        )));
    }
    Ok(())
}

/// Rereads every retained event after its first reference is gone and its frames have been
/// shared across threads, and releases the references from another thread.
fn check_retention(
    retained: &[EventReference],
    reported: &[Vec<String>],
    fields: &[Field],
    key_fields: &[Field],
) -> io::Result<()> {
    let frames: Vec<Vec<u8>> = retained
        .iter()
        .map(|event| event.frame().map(<[u8]>::to_vec))
        .collect::<io::Result<_>>()?;
    let churn: Vec<Vec<u8>> = (0..1024).map(|size| vec![0xA5; size * 64]).collect();
    drop(churn);
    for ((event, lines), frame) in retained.iter().zip(reported).zip(&frames) {
        if event.frame()? != frame.as_slice() {
            return Err(io::Error::other(
                "a retained frame changed while it was retained",
            ));
        }
        if &event.row_lines(fields, key_fields)? != lines {
            return Err(io::Error::other(
                "a retained event reads differently than it did",
            ));
        }
    }
    let second: Vec<EventReference> = retained.iter().map(EventReference::retain).collect();
    let releaser = thread::spawn(move || drop(second));
    releaser
        .join()
        .map_err(|_| io::Error::other("releasing events on another thread panicked"))?;
    Ok(())
}

/// Cancels a wait from another thread, then lets a deadline end another, and checks the
/// session still serves requests after both.
fn check_cancellation(session: &OpenSession) -> io::Result<()> {
    let token = Token::new();
    let session_pointer = SessionPointer(session.0);
    let result = thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let session = &session_pointer;
            let token = &token;
            let mut event = ptr::null_mut();
            // SAFETY: the session outlives this scope and the token is live.
            FailurePointer(unsafe { nx_session_next_event(session.0, token.0, &mut event) })
        });
        thread::sleep(Duration::from_millis(100));
        // SAFETY: the token is live.
        unsafe { nx_cancel_trigger(token.0) };
        waiter.join()
    });
    let failure = result.map_err(|_| io::Error::other("the cancelled waiter panicked"))?;
    let kind = expect_failure(failure.0)?;
    if kind != FailureKind::Cancelled {
        return Err(io::Error::other(format!(
            "a cancelled wait failed with {kind:?}"
        )));
    }

    let deadline = Token::with_deadline(50)?;
    let mut event = ptr::null_mut();
    // SAFETY: the session and token are live and `event` is writable.
    let kind = expect_failure(unsafe { nx_session_next_event(session.0, deadline.0, &mut event) })?;
    if kind != FailureKind::Deadline {
        return Err(io::Error::other(format!(
            "an expired wait failed with {kind:?}"
        )));
    }

    let cancelled = Token::new();
    // SAFETY: the token is live.
    unsafe { nx_cancel_trigger(cancelled.0) };
    let query = "SHOW DOMAINS;";
    let mut execution = ptr::null_mut();
    // SAFETY: the session is live, the query addresses its length, and `execution` is writable.
    check(unsafe {
        nx_session_prepare(
            session.0,
            query.as_ptr(),
            query.len(),
            ptr::null(),
            &mut execution,
        )
    })?;
    let mut outcome = ptr::null_mut();
    // SAFETY: the session, execution and token are live and `outcome` is writable; the failure
    // is read before it is released, and the execution is released once.
    let named_reference = unsafe {
        let failure = nx_session_execute(session.0, execution, cancelled.0, &mut outcome);
        let mut reference = ptr::null();
        let mut reference_len = 0;
        let named = !failure.is_null()
            && nx_error_kind_of(failure) == FailureKind::Cancelled
            && nx_error_execution_reference(failure, &mut reference, &mut reference_len)
            && reference_len > 0;
        nx_error_free(failure);
        nx_execution_free(execution);
        named
    };
    if !named_reference {
        return Err(io::Error::other(
            "a cancelled command did not report Cancelled with its execution reference",
        ));
    }
    Ok(())
}

/// A session pointer shared with a scoped thread that uses it concurrently, as the binding
/// allows.
struct SessionPointer(*mut Session);

// SAFETY: the binding allows a session to be used from several threads at once.
unsafe impl Sync for SessionPointer {}

/// A failure returned on another thread.
struct FailurePointer(*mut nervix_client_ffi::Failure);

// SAFETY: a failure is plain owned data, released by whichever thread holds it.
unsafe impl Send for FailurePointer {}
