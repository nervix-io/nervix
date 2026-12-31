//! What is left of the time one attempt may wait for Snowflake.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The part of a client's `timeout_ms` an attempt has not used yet, which only a wait
//!   that Snowflake or its network ends uses up.
//! - **Depends on.** The connector contract's deadline and the primitives boundary's clock.
//! - **Must not know.** What is waited for.
//!
//! A wait of the node's own, for a request place, for memory or for a CPU permit, never passes
//! through here, so a busy node takes nothing from the time Snowflake has to answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the time one attempt waits for Snowflake")
)]

use std::time::Duration;

use nervix_connector::{ConfiguredDeadline, DeadlineElapsed};
use nervix_primitives::time::Instant;

#[derive(Debug)]
pub(crate) struct AttemptTime {
    deadline: ConfiguredDeadline,
    left: Duration,
}

impl AttemptTime {
    /// The whole of `deadline`, of which nothing is used yet.
    pub(crate) fn start(deadline: ConfiguredDeadline) -> Self {
        Self {
            deadline,
            left: deadline.bound(),
        }
    }

    /// Waits for `wait`, which Snowflake or its network ends, for as long as is left. `operation`
    /// names what did not finish where the time runs out.
    pub(crate) async fn spend<T>(
        &mut self,
        operation: &'static str,
        wait: impl Future<Output = T>,
    ) -> error_stack::Result<T, DeadlineElapsed> {
        let started = Instant::now();
        let ended = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by what is left of the attempt",
            nervix_primitives::time::timeout(self.left, wait)
        )
        .await;
        // A wait that ends a little after its bound leaves nothing.
        self.left = match self.left.checked_sub(started.elapsed()) {
            Some(left) => left,
            None => Duration::ZERO,
        };
        ended.map_err(|_elapsed| error_stack::Report::new(self.deadline.elapsed(operation)))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::ClientConfigReader;
    use nervix_connector_snowflake_declarations::SnowflakeDeclarations;
    use nervix_models::ClientConfigEntry;

    use super::*;

    const STEP: Duration = Duration::from_millis(400);

    fn attempt() -> AttemptTime {
        let entries = [ClientConfigEntry {
            key: "timeout_ms".to_owned(),
            value: "1000".to_owned(),
        }];
        let reader = ClientConfigReader::for_connector::<SnowflakeDeclarations>(&entries);
        let deadline = ConfiguredDeadline::timeout(reader)
            .expect("the entry is a deadline")
            .expect("the entry is written");
        AttemptTime::start(deadline)
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn only_the_waits_it_is_given_use_it_up() {
        let mut time = attempt();
        for _ in 0..2 {
            time.spend("a step", nervix_primitives::time::sleep(STEP))
                .await
                .expect("the step ends in time");
            // The node's own work in between costs nothing.
            nervix_primitives::time::sleep(Duration::from_secs(60)).await;
        }
        let started = Instant::now();
        let elapsed = time
            .spend("the last step", nervix_primitives::time::sleep(STEP))
            .await
            .expect_err("the third step needs more than is left");
        assert_eq!(started.elapsed(), Duration::from_millis(200));
        assert_eq!(
            elapsed.current_context().to_string(),
            "the last step did not finish within timeout_ms 1s"
        );
        let started = Instant::now();
        let ended = time
            .spend("one more", nervix_primitives::time::sleep(STEP))
            .await;
        assert!(ended.is_err(), "nothing is left");
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn an_answer_that_is_there_needs_no_time() {
        let mut time = attempt();
        let ended = time
            .spend(
                "a step",
                nervix_primitives::time::sleep(Duration::from_secs(2)),
            )
            .await;
        assert!(
            ended.is_err(),
            "the step takes more than all the time there is"
        );
        let read = time.spend("what has arrived", std::future::ready(7)).await;
        assert_eq!(read.expect("the answer is there"), 7);
    }
}
