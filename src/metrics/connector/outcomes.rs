//! Layer: engines and infrastructure.
//! - **Owns.** Retained emitter outcome, retry, acquisition, wait and finish metric children.
//! - **Depends on.** Bounded observation enums, Prometheus and the current task's failure source.
//! - **Must not know.** Drivers, record values, ACK decisions or runtime retry policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns bounded connector observation families")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(recurring, reason = "records through retained metric children")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{LostInFlightAction, RejectedErrorClass, Timestamp};
use nervix_primitives::{
    publication::ArcSwapOption,
    sync::{Arc, StdArc},
};
use prometheus::{Counter, CounterVec, IntCounter, IntCounterVec, Opts, Registry};
use strum::AsRefStr;

use super::{
    EMITTER_LABELS, EmitterInteractionMetrics,
    status::{self, FailureProjection, TaskFailureBinding},
};

const REJECTED: &str = "nervix_emitter_records_rejected_total";
const FAILED: &str = "nervix_emitter_records_failed_total";
const RETRIED: &str = "nervix_emitter_records_retried_total";
const UNANSWERED: &str = "nervix_emitter_records_unanswered_total";
const RETRIES: &str = "nervix_emitter_retries_total";
const RETRY_WAIT: &str = "nervix_emitter_retry_wait_seconds_total";
const GIVE_UPS: &str = "nervix_emitter_give_ups_total";
const OPENS: &str = "nervix_emitter_opens_total";
const POOL_WAITS: &str = "nervix_emitter_pool_waits_total";
const POOL_SECONDS: &str = "nervix_emitter_pool_wait_seconds_total";
const CONFIRMATION_TIMEOUTS: &str = "nervix_emitter_confirmation_timeouts_total";
const FINISHES: &str = "nervix_emitter_finishes_total";
const UNSENT: &str = "nervix_emitter_unsent_records_total";
const LOST_IN_FLIGHT: &str = "nervix_emitter_records_lost_in_flight_total";
/// The `DESCRIBE` line beside the lost-in-flight counts that shows the latest occurrence.
const LOST_IN_FLIGHT_LAST: &str = "lost_in_flight_last";

#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "lowercase")]
pub(crate) enum EmitterRetryCause {
    Publish,
    Connect,
    Commit,
}

impl EmitterRetryCause {
    const ALL: [Self; 3] = [Self::Publish, Self::Connect, Self::Commit];
    const fn index(self) -> usize {
        match self {
            Self::Publish => 0,
            Self::Connect => 1,
            Self::Commit => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "lowercase")]
pub(crate) enum EmitterOpenOutcome {
    Succeeded,
    Failed,
    Misconfigured,
}

impl EmitterOpenOutcome {
    const ALL: [Self; 3] = [Self::Succeeded, Self::Failed, Self::Misconfigured];
    const fn index(self) -> usize {
        match self {
            Self::Succeeded => 0,
            Self::Failed => 1,
            Self::Misconfigured => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum EmitterFinishOutcome {
    NothingHeld,
    Flushed,
    Unsent,
    Failed,
}

impl EmitterFinishOutcome {
    const ALL: [Self; 4] = [Self::NothingHeld, Self::Flushed, Self::Unsent, Self::Failed];
    const fn index(self) -> usize {
        match self {
            Self::NothingHeld => 0,
            Self::Flushed => 1,
            Self::Unsent => 2,
            Self::Failed => 3,
        }
    }
}

#[derive(Debug)]
pub(super) struct OutcomeFamilies {
    registry: Registry,
    rejected: IntCounterVec,
    failed: IntCounterVec,
    retried: IntCounterVec,
    unanswered: IntCounterVec,
    retries: IntCounterVec,
    retry_wait: CounterVec,
    give_ups: IntCounterVec,
    opens: IntCounterVec,
    pool_waits: IntCounterVec,
    pool_seconds: CounterVec,
    confirmation_timeouts: IntCounterVec,
    finishes: IntCounterVec,
    unsent: IntCounterVec,
    lost_in_flight: IntCounterVec,
}

impl OutcomeFamilies {
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "registers each fixed outcome family once")
    )]
    pub(super) fn register(registry: &Registry) -> Self {
        Self {
            registry: registry.clone(),
            rejected: Self::counter(
                registry,
                REJECTED,
                "Definitively rejected source records by typed refusal class.",
                Some("code"),
            ),
            failed: Self::counter(
                registry,
                FAILED,
                "Source records offered to error arms after a terminal publish failure.",
                None,
            ),
            retried: Self::counter(
                registry,
                RETRIED,
                "Unresolved source records selected by retried host publish attempts.",
                None,
            ),
            unanswered: Self::counter(
                registry,
                UNANSWERED,
                "Source records of writes the emitter repeats unchanged, counted at every attempt \
                 that ended without an answer for them.",
                None,
            ),
            retries: Self::counter(
                registry,
                RETRIES,
                "Scheduled host retries by the operation being retried.",
                Some("cause"),
            ),
            retry_wait: Self::seconds(
                registry,
                RETRY_WAIT,
                "Wall seconds of retry delay actually scheduled.",
            ),
            give_ups: Self::counter(
                registry,
                GIVE_UPS,
                "Units of work the host stopped retrying because the emitter's GIVE UP AFTER \
                 passed since their first failed attempt.",
                None,
            ),
            opens: Self::counter(
                registry,
                OPENS,
                "Initial transport acquisitions and retained transport reacquisitions.",
                Some("outcome"),
            ),
            pool_waits: Self::counter(
                registry,
                POOL_WAITS,
                "Completed, failed or cancelled pending pool borrows.",
                None,
            ),
            pool_seconds: Self::seconds(
                registry,
                POOL_SECONDS,
                "Elapsed wall seconds of pending pool borrows.",
            ),
            confirmation_timeouts: Self::counter(
                registry,
                CONFIRMATION_TIMEOUTS,
                "Host attempts whose typed confirmation window timed out.",
                None,
            ),
            finishes: Self::counter(
                registry,
                FINISHES,
                "Transport finishes by their typed outcome, including cancelled finishes.",
                Some("outcome"),
            ),
            unsent: Self::counter(
                registry,
                UNSENT,
                "Records a transport finish reported still unsent at its deadline.",
                None,
            ),
            lost_in_flight: Self::counter(
                registry,
                LOST_IN_FLIGHT,
                "Source records a transfer that broke had at least partly written, by the ON LOST \
                 IN FLIGHT action the host settled them with.",
                Some("action"),
            ),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "registers a bounded counter family")
    )]
    fn counter(registry: &Registry, name: &str, help: &str, extra: Option<&str>) -> IntCounterVec {
        let mut labels = EMITTER_LABELS.to_vec();
        if let Some(extra) = extra {
            labels.push(extra);
        }
        let counter = IntCounterVec::new(Opts::new(name, help), &labels)
            .assured("the fixed counter and label identifiers are valid");
        registry
            .register(Box::new(counter.clone()))
            .assured("each outcome family is distinct");
        counter
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "registers fractional elapsed or scheduled seconds"
        )
    )]
    fn seconds(registry: &Registry, name: &str, help: &str) -> CounterVec {
        let counter = CounterVec::new(Opts::new(name, help), &EMITTER_LABELS)
            .assured("the fixed duration counter and label identifiers are valid");
        registry
            .register(Box::new(counter.clone()))
            .assured("each duration family is distinct");
        counter
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "resolves every child before an emitter starts")
    )]
    pub(super) fn emitter(&self, values: &[&str; 6]) -> OutcomeMetrics {
        OutcomeMetrics {
            rejected: RejectedErrorClass::ALL
                .map(|class| Self::child(&self.rejected, values, class.as_ref())),
            failed: self.failed.with_label_values(values),
            retried: self.retried.with_label_values(values),
            unanswered: self.unanswered.with_label_values(values),
            retries: EmitterRetryCause::ALL
                .map(|cause| Self::child(&self.retries, values, cause.as_ref())),
            retry_wait: self.retry_wait.with_label_values(values),
            give_ups: self.give_ups.with_label_values(values),
            opens: EmitterOpenOutcome::ALL
                .map(|outcome| Self::child(&self.opens, values, outcome.as_ref())),
            pool_waits: self.pool_waits.with_label_values(values),
            pool_seconds: self.pool_seconds.with_label_values(values),
            confirmation_timeouts: self.confirmation_timeouts.with_label_values(values),
            finishes: EmitterFinishOutcome::ALL
                .map(|outcome| Self::child(&self.finishes, values, outcome.as_ref())),
            unsent: self.unsent.with_label_values(values),
            lost_in_flight: LostInFlightAction::ALL
                .map(|action| Self::child(&self.lost_in_flight, values, action.label())),
            lost_in_flight_last: ArcSwapOption::empty(),
            failure: FailureProjection::register(&self.registry, &status::EMITTER_FAILURE, values),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "resolves one bounded enum child")
    )]
    fn child(family: &IntCounterVec, values: &[&str; 6], extra: &str) -> IntCounter {
        let mut labels = values.to_vec();
        labels.push(extra);
        family.with_label_values(&labels)
    }
}

#[derive(Debug)]
pub(super) struct OutcomeMetrics {
    /// One rejection counter for every class of the `REJECTED` group, the `code` label's values.
    rejected: [IntCounter; RejectedErrorClass::ALL.len()],
    failed: IntCounter,
    retried: IntCounter,
    unanswered: IntCounter,
    retries: [IntCounter; 3],
    retry_wait: Counter,
    give_ups: IntCounter,
    opens: [IntCounter; 3],
    pool_waits: IntCounter,
    pool_seconds: Counter,
    confirmation_timeouts: IntCounter,
    finishes: [IntCounter; 4],
    unsent: IntCounter,
    /// One counter for every `ON LOST IN FLIGHT` action, the `action` label's values.
    lost_in_flight: [IntCounter; LostInFlightAction::ALL.len()],
    /// The latest transfer that broke after part of it was written, which the emitter task
    /// publishes and `DESCRIBE` reads beside the counts.
    lost_in_flight_last: ArcSwapOption<LostInFlightOccurrence>,
    // The registered collector retains this projection after emitter handles end.
    failure: Arc<FailureProjection>,
}

/// One transfer that broke after part of it was written: when, the action the host settled its
/// written records with, and how many source records they carried.
#[derive(Debug)]
struct LostInFlightOccurrence {
    at: Timestamp,
    action: LostInFlightAction,
    messages: u64,
}

impl OutcomeMetrics {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "renders retained event counts and the current failure observation"
        )
    )]
    pub(super) fn describe_lines(&self, selector: &str, lines: &mut Vec<String>) {
        for class in RejectedErrorClass::ALL {
            lines.push(format!(
                "{REJECTED}{{{selector},code=\"{}\"}} total={}",
                class.as_ref(),
                self.rejected[class.index()].get()
            ));
        }
        for cause in EmitterRetryCause::ALL {
            lines.push(format!(
                "{RETRIES}{{{selector},cause=\"{}\"}} total={}",
                cause.as_ref(),
                self.retries[cause.index()].get()
            ));
        }
        for outcome in EmitterOpenOutcome::ALL {
            lines.push(format!(
                "{OPENS}{{{selector},outcome=\"{}\"}} total={}",
                outcome.as_ref(),
                self.opens[outcome.index()].get()
            ));
        }
        for outcome in EmitterFinishOutcome::ALL {
            lines.push(format!(
                "{FINISHES}{{{selector},outcome=\"{}\"}} total={}",
                outcome.as_ref(),
                self.finishes[outcome.index()].get()
            ));
        }
        for action in LostInFlightAction::ALL {
            lines.push(format!(
                "{LOST_IN_FLIGHT}{{{selector},action=\"{}\"}} total={}",
                action.label(),
                self.lost_in_flight[action.index()].get()
            ));
        }
        match self.lost_in_flight_last.load_full() {
            Some(last) => lines.push(format!(
                "{LOST_IN_FLIGHT_LAST}{{{selector}}} action={} messages={} at={}",
                last.action.label(),
                last.messages,
                last.at.to_rfc3339()
            )),
            None => lines.push(format!("{LOST_IN_FLIGHT_LAST}{{{selector}}} -")),
        }
        for (name, counter) in [
            (FAILED, &self.failed),
            (RETRIED, &self.retried),
            (UNANSWERED, &self.unanswered),
            (GIVE_UPS, &self.give_ups),
            (POOL_WAITS, &self.pool_waits),
            (CONFIRMATION_TIMEOUTS, &self.confirmation_timeouts),
            (UNSENT, &self.unsent),
        ] {
            lines.push(format!("{name}{{{selector}}} total={}", counter.get()));
        }
        for (name, counter) in [
            (RETRY_WAIT, &self.retry_wait),
            (POOL_SECONDS, &self.pool_seconds),
        ] {
            lines.push(format!("{name}{{{selector}}} total={}", counter.get()));
        }
        lines.push(format!(
            "{}{{{selector}}} value={}",
            status::EMITTER_FAILURE.name(),
            self.failure.value()
        ));
    }
}

impl EmitterInteractionMetrics {
    pub(crate) fn record_retry(&self, cause: EmitterRetryCause, delay: Duration) {
        self.series.outcomes.retries[cause.index()].inc();
        self.series.outcomes.retry_wait.inc_by(delay.as_secs_f64());
    }

    /// Counts `units` of work the host gave up retrying at once: buffered batches, and a staged
    /// commit.
    pub(crate) fn record_give_ups(&self, units: u64) {
        if units != 0 {
            self.series.outcomes.give_ups.inc_by(units);
        }
    }

    pub(crate) fn record_retried(&self, records: u64) {
        if records != 0 {
            self.series.outcomes.retried.inc_by(records);
        }
    }

    /// Starts an attempt to make writes that carry `records` source records, each of which the
    /// emitter repeats unchanged for as long as nobody knows whether its destination took it.
    pub(crate) fn owe_answers(&self, records: u64) -> EmitterOwedAnswers<'_> {
        EmitterOwedAnswers {
            metrics: &self.series.outcomes,
            records,
        }
    }

    pub(crate) fn record_pool_wait(&self, elapsed: Duration) {
        self.series.outcomes.pool_waits.inc();
        self.series
            .outcomes
            .pool_seconds
            .inc_by(elapsed.as_secs_f64());
    }

    pub(crate) fn record_confirmation_timeout(&self) {
        self.series.outcomes.confirmation_timeouts.inc();
    }

    /// Counts the `messages` source records a transfer that broke at `at` had at least partly
    /// written, under the action the host settled them with, and publishes the occurrence as the
    /// latest.
    pub(crate) fn record_lost_in_flight(
        &self,
        action: LostInFlightAction,
        messages: u64,
        at: Timestamp,
    ) {
        let outcomes = &self.series.outcomes;
        outcomes.lost_in_flight[action.index()].inc_by(messages);
        outcomes
            .lost_in_flight_last
            .store(Some(StdArc::new(LostInFlightOccurrence {
                at,
                action,
                messages,
            })));
    }

    pub(crate) fn record_outcomes(&self) -> EmitterRecordOutcomes<'_> {
        EmitterRecordOutcomes {
            metrics: &self.series.outcomes,
            rejected: [0; RejectedErrorClass::ALL.len()],
            failed: 0,
        }
    }

    pub(crate) fn begin_open(&self) -> EmitterOpenAttempt<'_> {
        EmitterOpenAttempt {
            metrics: &self.series.outcomes,
            outcome: Some(EmitterOpenOutcome::Failed),
        }
    }

    pub(crate) fn begin_finish(&self) -> EmitterFinishing<'_> {
        EmitterFinishing {
            metrics: &self.series.outcomes,
            outcome: EmitterFinishOutcome::Failed,
            unsent: 0,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the task controls the publication lifetime of its failure observation"
        )
    )]
    pub(crate) fn bind_failure_source(
        &self,
        failed: impl Fn() -> bool + Send + Sync + 'static,
    ) -> TaskFailureBinding {
        FailureProjection::bind(&self.series.outcomes.failure, failed)
    }
}

/// Accumulates locally, including partially completed routing, then increments once per class.
#[must_use]
pub(crate) struct EmitterRecordOutcomes<'a> {
    metrics: &'a OutcomeMetrics,
    rejected: [u64; RejectedErrorClass::ALL.len()],
    failed: u64,
}

impl EmitterRecordOutcomes<'_> {
    /// Counts one rejected source row under the class of its message error.
    pub(crate) fn reject(&mut self, class: RejectedErrorClass) {
        self.rejected[class.index()] += 1;
    }
    pub(crate) fn fail(&mut self) {
        self.failed += 1;
    }
}

impl Drop for EmitterRecordOutcomes<'_> {
    fn drop(&mut self) {
        for (counter, count) in self.metrics.rejected.iter().zip(self.rejected) {
            if count != 0 {
                counter.inc_by(count);
            }
        }
        if self.failed != 0 {
            self.metrics.failed.inc_by(self.failed);
        }
    }
}

/// The source records of one attempt that have no answer yet. They count as unanswered when the
/// attempt ends, a stop deadline that cuts it included.
#[must_use]
pub(crate) struct EmitterOwedAnswers<'a> {
    metrics: &'a OutcomeMetrics,
    records: u64,
}

impl EmitterOwedAnswers<'_> {
    /// The destination answered for `records` of them, whatever it answered.
    pub(crate) fn answered(&mut self, records: u64) {
        self.records = self
            .records
            .checked_sub(records)
            .verified("an attempt's checked answers cover only the records it carried");
    }
}

impl Drop for EmitterOwedAnswers<'_> {
    fn drop(&mut self) {
        if self.records != 0 {
            self.metrics.unanswered.inc_by(self.records);
        }
    }
}

#[must_use]
pub(crate) struct EmitterOpenAttempt<'a> {
    metrics: &'a OutcomeMetrics,
    outcome: Option<EmitterOpenOutcome>,
}

impl EmitterOpenAttempt<'_> {
    pub(crate) fn finish(mut self, outcome: EmitterOpenOutcome) {
        self.outcome = Some(outcome);
    }
    /// Local preparation succeeded; the resume attempt owns the acquisition outcome.
    pub(crate) fn prepared(mut self) {
        self.outcome = None;
    }
}

impl Drop for EmitterOpenAttempt<'_> {
    fn drop(&mut self) {
        if let Some(outcome) = self.outcome {
            self.metrics.opens[outcome.index()].inc();
        }
    }
}

#[must_use]
pub(crate) struct EmitterFinishing<'a> {
    metrics: &'a OutcomeMetrics,
    outcome: EmitterFinishOutcome,
    unsent: u64,
}

impl EmitterFinishing<'_> {
    pub(crate) fn finish(mut self, outcome: EmitterFinishOutcome, unsent: u64) {
        self.outcome = outcome;
        self.unsent = unsent;
    }
}

impl Drop for EmitterFinishing<'_> {
    fn drop(&mut self) {
        self.metrics.finishes[self.outcome.index()].inc();
        if self.unsent != 0 {
            self.metrics.unsent.inc_by(self.unsent);
        }
    }
}

#[cfg(test)]
mod tests;
