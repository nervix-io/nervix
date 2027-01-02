//! The requests an emitter's client signs in with, for a client whose credential the node obtains
//! itself.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The sign-in families, one emitter's retained children and their inspection lines.
//! - **Depends on.** The vocabulary's sign-in steps and outcomes, the retained interaction handle and
//!   Prometheus.
//! - **Must not know.** Identity providers, accounts, credentials, connector drivers or retry policy.
//!
//! An emitter whose client signs in gets its children at zero when it starts. Every other emitter
//! has none, so the exposition and `DESCRIBE EMITTER` name a sign-in only where one can happen.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns sign-in metric infrastructure")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{SignInOutcome, SignInStep};
use nervix_primitives::sync::blocking::OnceLock;
use nervix_recovery::Discarded as _;
use prometheus::{
    Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, Opts, Registry,
};
use strum::IntoEnumIterator as _;

use super::{DURATION_BUCKETS, EMITTER_LABELS, EmitterInteractionMetrics, format_number};

const ATTEMPTS: &str = "nervix_emitter_sign_in_attempts_total";
const DURATION: &str = "nervix_emitter_sign_in_duration_seconds";

#[derive(Debug, Clone)]
pub(super) struct SignInFamilies {
    attempts: IntCounterVec,
    durations: HistogramVec,
}

impl SignInFamilies {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "registers the two sign-in families once at node startup"
        )
    )]
    pub(super) fn register(registry: &Registry) -> Self {
        let mut labels = EMITTER_LABELS.to_vec();
        labels.push("step");
        let durations = HistogramVec::new(
            HistogramOpts::new(
                DURATION,
                "Elapsed wall seconds per request an emitter's client signed in with.",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
            &labels,
        )
        .assured("the fixed sign-in family, labels and increasing finite buckets are valid");
        registry
            .register(Box::new(durations.clone()))
            .assured("the node registers this distinct sign-in family exactly once");
        labels.push("outcome");
        let attempts = IntCounterVec::new(
            Opts::new(
                ATTEMPTS,
                "Requests an emitter's client signed in with, by step and typed outcome.",
            ),
            &labels,
        )
        .assured("the fixed sign-in family and label names satisfy Prometheus naming rules");
        registry
            .register(Box::new(attempts.clone()))
            .assured("the node registers this distinct sign-in family exactly once");
        Self {
            attempts,
            durations,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "retains one starting emitter's identity labels without creating a child"
        )
    )]
    pub(super) fn emitter(&self, values: &[&str; 6]) -> SignInMetrics {
        SignInMetrics {
            families: self.clone(),
            values: values.map(str::to_owned),
            steps: OnceLock::new(),
        }
    }
}

/// One emitter's sign-in observations, which exist from the start of an emitter whose client signs
/// in.
#[derive(Debug)]
pub(super) struct SignInMetrics {
    families: SignInFamilies,
    values: [String; 6],
    steps: OnceLock<SignInSteps>,
}

impl SignInMetrics {
    /// Creates the children of every step and outcome at zero. Another start of the emitter finds
    /// the ones it has.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a starting emitter whose client signs in resolves its children"
        )
    )]
    fn create(&self) {
        if self.steps.get().is_some() {
            return;
        }
        let steps = SignInSteps {
            machine_identity: self.step(SignInStep::MachineIdentity),
            service_account: self.step(SignInStep::ServiceAccount),
        };
        self.steps
            .set(steps)
            .discarded("a concurrent start kept its handles to the same children first");
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(recurring, reason = "selects one of the retained steps")
    )]
    fn of(&self, step: SignInStep) -> &StepMetrics {
        self.steps
            .get()
            .assured("the host creates the children before it leases the client that signs in")
            .of(step)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "resolves the closed child set of one step")
    )]
    fn step(&self, step: SignInStep) -> StepMetrics {
        let mut labels = self.values.each_ref().map(String::as_str).to_vec();
        labels.push(step.as_ref());
        let duration = self.families.durations.with_label_values(&labels);
        let counter = |outcome: SignInOutcome| {
            let mut labels = labels.clone();
            labels.push(outcome.as_ref());
            self.families.attempts.with_label_values(&labels)
        };
        StepMetrics {
            succeeded: counter(SignInOutcome::Succeeded),
            transient: counter(SignInOutcome::Transient),
            misconfigured: counter(SignInOutcome::Misconfigured),
            duration,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "renders retained counters and histogram samples for DESCRIBE"
        )
    )]
    pub(super) fn describe_lines(&self, selector: &str, lines: &mut Vec<String>) {
        let Some(steps) = self.steps.get() else {
            return;
        };
        for step in SignInStep::iter() {
            let metrics = steps.of(step);
            for outcome in SignInOutcome::iter() {
                lines.push(format!(
                    "{ATTEMPTS}{{{selector},step=\"{}\",outcome=\"{}\"}} total={}",
                    step.as_ref(),
                    outcome.as_ref(),
                    metrics.counter(outcome).get(),
                ));
            }
            lines.push(format!(
                "{DURATION}{{{selector},step=\"{}\"}} count={} sum_seconds={}",
                step.as_ref(),
                metrics.duration.get_sample_count(),
                format_number(metrics.duration.get_sample_sum()),
            ));
        }
    }
}

#[derive(Debug)]
struct SignInSteps {
    machine_identity: StepMetrics,
    service_account: StepMetrics,
}

impl SignInSteps {
    #[cfg_attr(
        nervix_lint,
        nervix::context(recurring, reason = "selects one of two retained steps")
    )]
    fn of(&self, step: SignInStep) -> &StepMetrics {
        match step {
            SignInStep::MachineIdentity => &self.machine_identity,
            SignInStep::ServiceAccount => &self.service_account,
        }
    }
}

#[derive(Debug)]
struct StepMetrics {
    succeeded: IntCounter,
    transient: IntCounter,
    misconfigured: IntCounter,
    duration: Histogram,
}

impl StepMetrics {
    #[cfg_attr(
        nervix_lint,
        nervix::context(recurring, reason = "selects one retained outcome counter")
    )]
    fn counter(&self, outcome: SignInOutcome) -> &IntCounter {
        match outcome {
            SignInOutcome::Succeeded => &self.succeeded,
            SignInOutcome::Transient => &self.transient,
            SignInOutcome::Misconfigured => &self.misconfigured,
        }
    }
}

impl EmitterInteractionMetrics {
    /// Creates the sign-in children at zero for a starting emitter whose client signs in.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the host composes an emitter whose client obtains its own credential"
        )
    )]
    pub(crate) fn register_sign_in(&self) {
        self.series.sign_ins.create();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "records one request through the emitter's retained children"
        )
    )]
    pub(crate) fn record_sign_in(
        &self,
        step: SignInStep,
        outcome: SignInOutcome,
        elapsed: Duration,
    ) {
        let metrics = self.series.sign_ins.of(step);
        metrics.counter(outcome).inc();
        metrics.duration.observe(elapsed.as_secs_f64());
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the production sign-in metric owner")
)]
mod tests {
    use nervix_models::{
        BigQueryEmitterEntity, ClusterNodeName, DomainName, EmitterEntityKind, EmitterName, Unit,
    };

    use super::*;
    use crate::metrics::RuntimeMetrics;

    fn registered(metrics: &RuntimeMetrics, emitter: &str) -> EmitterInteractionMetrics {
        metrics.register_emitter_interactions(
            &DomainName::parse("lab").assured("the fixture domain is a valid literal"),
            &EmitterName::parse(emitter).assured("the fixture emitter is a valid literal"),
            Unit::SINGLE,
            Some(&ClusterNodeName::parse("node-1").assured("the fixture node is a valid name")),
            EmitterEntityKind::BigQuery(BigQueryEmitterEntity::Table),
        )
    }

    fn sign_in_lines(handle: &EmitterInteractionMetrics) -> Vec<String> {
        handle
            .describe_lines()
            .into_iter()
            .filter(|line| line.contains("_sign_in_"))
            .collect()
    }

    fn exposed(metrics: &RuntimeMetrics, name: &str) -> Vec<prometheus::proto::Metric> {
        metrics
            .series
            .prometheus
            .registry
            .gather()
            .into_iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric().to_vec())
            .collect()
    }

    #[test]
    fn only_an_emitter_whose_client_signs_in_has_the_children_and_they_start_at_zero() {
        let metrics = RuntimeMetrics::default();
        let token_file = registered(&metrics, "from_a_file");
        let signs_in = registered(&metrics, "as_an_account");
        signs_in.register_sign_in();

        assert!(sign_in_lines(&token_file).is_empty());
        let lines = sign_in_lines(&signs_in);
        assert_eq!(lines.len(), 8, "{lines:#?}");
        for step in ["machine_identity", "service_account"] {
            for outcome in ["succeeded", "transient", "misconfigured"] {
                let suffix = format!("step=\"{step}\",outcome=\"{outcome}\"}} total=0");
                assert!(
                    lines
                        .iter()
                        .any(|line| line.starts_with(ATTEMPTS) && line.ends_with(&suffix)),
                    "{lines:#?}"
                );
            }
            let suffix = format!("step=\"{step}\"}} count=0 sum_seconds=0");
            assert!(
                lines
                    .iter()
                    .any(|line| line.starts_with(DURATION) && line.ends_with(&suffix)),
                "{lines:#?}"
            );
        }

        let attempts = exposed(&metrics, ATTEMPTS);
        assert_eq!(attempts.len(), 6);
        assert_eq!(exposed(&metrics, DURATION).len(), 2);
        for sample in attempts {
            let emitter = sample
                .get_label()
                .iter()
                .find(|label| label.name() == "emitter")
                .map(|label| label.value().to_owned());
            assert_eq!(emitter.as_deref(), Some("as_an_account"));
        }
    }

    #[test]
    fn each_request_counts_once_under_its_step_and_outcome_with_its_duration() {
        let metrics = RuntimeMetrics::default();
        let handle = registered(&metrics, "as_an_account");
        handle.register_sign_in();
        handle.record_sign_in(
            SignInStep::MachineIdentity,
            SignInOutcome::Succeeded,
            Duration::from_millis(250),
        );
        handle.record_sign_in(
            SignInStep::ServiceAccount,
            SignInOutcome::Misconfigured,
            Duration::from_secs(2),
        );

        let machine_identity = handle.series.sign_ins.of(SignInStep::MachineIdentity);
        assert_eq!(machine_identity.succeeded.get(), 1);
        assert_eq!(machine_identity.transient.get(), 0);
        assert_eq!(machine_identity.duration.get_sample_sum(), 0.25);
        // A later start of the emitter goes on with what it counted so far.
        handle.register_sign_in();
        let service_account = handle.series.sign_ins.of(SignInStep::ServiceAccount);
        assert_eq!(service_account.misconfigured.get(), 1);
        assert_eq!(service_account.succeeded.get(), 0);
        assert_eq!(service_account.duration.get_sample_count(), 1);
        assert_eq!(service_account.duration.get_sample_sum(), 2.0);
    }
}
