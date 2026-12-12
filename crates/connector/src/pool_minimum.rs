//! The declared minimum of a shared connection pool, counted in established connections.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The timed work that restores a pool to its declared minimum, counting connections
//!   held by writers alongside idle ones.
//! - **Depends on.** Connector identity, typed reports, the primitives boundary's timer and
//!   task budget, and the connector's implementation of [`KeptPool`].
//! - **Must not know.** Where the host keeps its pools or how a driver creates a connection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(
        plans,
        reason = "receives the pool it keeps and the minimum the client's plan declares"
    )
)]

use std::{future::Future, num::NonZeroUsize, time::Duration};

use error_stack::Report;
use nervix_models::ConnectorKind;
use nervix_primitives::{task::consume_budget, time::sleep};
use nervix_recovery::Reported as _;
use thiserror::Error;

/// Why the keeper could not bring its pool back to the declared minimum.
#[derive(Debug, Error)]
#[error("restoring the {connector} pool to its minimum of {minimum} connections failed")]
struct PoolMinimumError {
    connector: ConnectorKind,
    minimum: NonZeroUsize,
}

/// The operations needed to replenish a pool whose driver opens connections on demand.
pub trait KeptPool: Send + Sync + 'static {
    const CONNECTOR: ConnectorKind;

    /// A connection checked out of the pool, which returns to it when dropped.
    type Checkout: Send;
    /// The connector's typed checkout failure.
    type CheckoutError: error_stack::Context;

    /// The connections the pool has established now, idle and checked out together.
    fn established(&self) -> usize;

    /// Check one connection out: one the pool holds idle when it has one, otherwise a new one.
    fn check_out(
        &self,
    ) -> impl Future<Output = Result<Self::Checkout, Report<Self::CheckoutError>>> + Send;
}

/// Minimum-connection maintenance that the shared pool service runs for the lifetime of a pool.
pub struct PoolMinimum<P> {
    pool: P,
    minimum: NonZeroUsize,
    interval: Duration,
}

impl<P: KeptPool> PoolMinimum<P> {
    /// Prepare maintenance with the pool's declared positive interval. No task starts here.
    pub fn new(pool: P, minimum: NonZeroUsize, interval: Duration) -> Self {
        Self {
            pool,
            minimum,
            interval,
        }
    }

    /// Restore the declared minimum after one interval and again an interval after each pass.
    ///
    /// Returning the checkouts at the end of a pass makes them available to the pool's users.
    /// A failed pass reports its typed cause and retries on the next pass.
    pub async fn run(self) {
        loop {
            consume_budget().await;
            nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-reads the driver pool's connection count on a timer and tops it up to POOL SIZE MIN. https://app.clickup.com/t/86bd9gmn5", sleep(self.interval)).await;
            self.restore()
                .await
                .reported("maintain shared connection pool");
        }
    }

    /// Hold each checkout until the pass ends so the driver cannot hand over the same idle
    /// connection twice. Recount before each checkout to include connections the writers took
    /// or returned. A pass holds at most the declared minimum, however that count moves.
    async fn restore(&self) -> Result<Vec<P::Checkout>, Report<PoolMinimumError>> {
        let mut held = Vec::new();
        while held.len() < self.minimum.get() && self.pool.established() < self.minimum.get() {
            consume_budget().await;
            match self.pool.check_out().await {
                Ok(checkout) => held.push(checkout),
                Err(report) => {
                    return Err(report.change_context(PoolMinimumError {
                        connector: P::CONNECTOR,
                        minimum: self.minimum,
                    }));
                }
            }
        }
        Ok(held)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
