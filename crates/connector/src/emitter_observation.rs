//! Payload preparation quantities and sign-in requests reported through an emitter's opaque host.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Count-only preparation measurements, the one record of each request a client signs in
//!   with, and the services a connector reports both through.
//! - **Depends on.** Integer quantities, the vocabulary's sign-in steps and outcomes, the monotonic
//!   clock and the host-service contract.
//! - **Must not know.** Payload values, credentials, identity providers, metric implementations,
//!   schedules or delivery state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the connector observation boundary declared above"
    )
)]

use std::time::Duration;

use nervix_models::{SignInOutcome, SignInStep};
use nervix_primitives::time::Instant;

/// One newly prepared logical payload at its documented size boundary.
///
/// This is a preparation observation, independent of the destination's answer. A retained retry
/// does not prepare another payload. Driver framing and compression are outside these quantities.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmitterPayloadMeasurement {
    pub source_messages: u64,
    /// Exact bytes at the boundary to which the emitter's MAX SIZE applies.
    pub encoded_bytes: u64,
    /// Content after connector preparation, which may add an envelope around codec bytes.
    pub prepared_bytes: u64,
}

impl EmitterPayloadMeasurement {
    /// A native request or data file whose completed size is also its encoded size bound.
    pub const fn sized(source_messages: u64, bytes: u64) -> Self {
        Self {
            source_messages,
            encoded_bytes: bytes,
            prepared_bytes: bytes,
        }
    }
}

/// Native encoders report quantities they already measured; the host owns their metric children.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "reports prepared quantities without graph or label access"
    )
)]
pub trait EmitterPayloadObserver: Send + Sync + 'static {
    fn record_prepared_payload(&self, measurement: EmitterPayloadMeasurement);
    fn record_payload_subdivisions(&self, subdivisions: u64);

    /// Reports the current live series count against `MAX SERIES` for an exposition emitter.
    fn record_exposition_series(&self, _active: u64, _max_series: std::num::NonZeroU64) {}
}

/// Connectors whose client obtains its own credential report each request of a sign-in; the host
/// owns the metric children of both steps.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "reports one judged request without graph or label access"
    )
)]
pub trait EmitterSignInObserver: Send + Sync + 'static {
    fn record_sign_in(&self, step: SignInStep, outcome: SignInOutcome, elapsed: Duration);
}

/// One request a client signs in with, recorded exactly once: under the outcome the connector
/// judged its answer to have, or as transient when its caller stops waiting for the answer.
#[must_use]
pub struct SignInAttempt<'host> {
    observer: &'host dyn EmitterSignInObserver,
    step: SignInStep,
    started_at: Instant,
    outcome: SignInOutcome,
}

impl<'host> SignInAttempt<'host> {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a sign-in borrows the emitter's host for one request"
        )
    )]
    pub(crate) fn begin(observer: &'host dyn EmitterSignInObserver, step: SignInStep) -> Self {
        Self {
            observer,
            step,
            started_at: Instant::now(),
            outcome: SignInOutcome::Transient,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "settles one request without resolving metric labels"
        )
    )]
    pub fn finish(mut self, outcome: SignInOutcome) {
        self.outcome = outcome;
    }
}

impl Drop for SignInAttempt<'_> {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "finishing or cancelling one request reports it once through the host"
        )
    )]
    fn drop(&mut self) {
        self.observer
            .record_sign_in(self.step, self.outcome, self.started_at.elapsed());
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the production sign-in observation owner")
)]
mod tests {
    use nervix_primitives::sync::blocking::Mutex;

    use super::*;

    #[derive(Default)]
    struct Recorded(Mutex<Vec<(SignInStep, SignInOutcome, Duration)>>);

    impl EmitterSignInObserver for Recorded {
        fn record_sign_in(&self, step: SignInStep, outcome: SignInOutcome, elapsed: Duration) {
            self.0.lock().push((step, outcome, elapsed));
        }
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_sign_in_request_is_recorded_once_with_its_outcome_and_duration() {
        let host = Recorded::default();
        let answered = SignInAttempt::begin(&host, SignInStep::MachineIdentity);
        nervix_primitives::time::advance(Duration::from_millis(250)).await;
        answered.finish(SignInOutcome::Succeeded);

        let refused = SignInAttempt::begin(&host, SignInStep::ServiceAccount);
        refused.finish(SignInOutcome::Misconfigured);

        assert_eq!(
            *host.0.lock(),
            [
                (
                    SignInStep::MachineIdentity,
                    SignInOutcome::Succeeded,
                    Duration::from_millis(250)
                ),
                (
                    SignInStep::ServiceAccount,
                    SignInOutcome::Misconfigured,
                    Duration::ZERO
                ),
            ]
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_sign_in_request_nobody_waits_for_any_more_counts_as_transient() {
        let host = Recorded::default();
        let abandoned = SignInAttempt::begin(&host, SignInStep::ServiceAccount);
        nervix_primitives::time::advance(Duration::from_secs(2)).await;
        drop(abandoned);

        assert_eq!(
            *host.0.lock(),
            [(
                SignInStep::ServiceAccount,
                SignInOutcome::Transient,
                Duration::from_secs(2)
            )]
        );
    }
}
