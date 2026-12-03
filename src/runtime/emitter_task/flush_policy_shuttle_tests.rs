//! The emitter's flush policy publication and its buffer boundary under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that an emitter observes a policy published during a send and wakes
//!   for the next policy when it has no work.
//! - **Depends on.** The emitter's production policy publisher and readers and the Shuttle runner.
//! - **Must not know.** Connector implementations or how their sends are driven.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_interleavings;

use super::*;

fn a_flush_policy_is_observed_after_an_active_send_and_during_an_idle_wait() {
    shuttle::future::block_on(async {
        let timed = FlushPolicy::Each {
            interval: "10s".into(),
            max_batch_size: "1MiB".into(),
        };
        let (target, mut updates) = watch::channel(timed.clone());
        let (sending, send_started) = oneshot::channel();
        let (release, send_released) = oneshot::channel();
        let (idle, next_wait) = oneshot::channel();
        let expected_idle_policy = timed.clone();
        let emitter = nervix_primitives::task::spawn(async move {
            sending
                .send(())
                .assured("the schedule waits for an active send");
            send_released
                .await
                .assured("the schedule releases the send after the change");
            assert_eq!(
                pending_emitter_flush_policy(&mut updates),
                Some(FlushPolicy::Immediate)
            );

            idle.send(())
                .assured("the schedule waits for the first policy to take effect");
            assert_eq!(
                wait_for_emitter_flush_policy(&mut updates).await,
                expected_idle_policy
            );
            assert_eq!(pending_emitter_flush_policy(&mut updates), None);
        });

        send_started
            .await
            .assured("the emitter has started its send");
        ScheduledEmitterTask::publish_flush_policy(&target, FlushPolicy::Immediate)
            .expect("the schedule can apply a policy during the send");
        release
            .send(())
            .assured("the send receives permission to finish");
        next_wait
            .await
            .assured("the emitter is about to wait for its next policy");
        ScheduledEmitterTask::publish_flush_policy(&target, timed)
            .expect("the schedule can change an idle emitter's policy");
        drop(target);
        emitter
            .await
            .assured("Shuttle fails the execution directly if its task panics");
    });
}

#[test]
fn shuttle_a_flush_policy_is_observed_after_an_active_send_and_during_an_idle_wait() {
    check_interleavings(a_flush_policy_is_observed_after_an_active_send_and_during_an_idle_wait);
}
