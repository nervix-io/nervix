//! The terminal error from a client whose peer sends, or announces it may send, more than the
//! client can receive.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The client failure a connector reports across its host boundary.
//! - **Depends on.** Wire sizes and error rendering.
//! - **Must not know.** Drivers, record handling, or the runtime's teardown.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the failure at the connector client boundary")
)]

/// A peer exceeded what Nervix configured its client to receive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ClientReceiveLimitExceeded {
    /// An incoming frame needs more bytes than the client receives.
    #[error(
        "client receive limit exceeded: incoming frame requires {required} bytes, configured \
         maximum is {maximum} bytes"
    )]
    Frame {
        /// Bytes required by the incoming frame, or its lower bound while reading its line.
        required: u128,
        maximum: usize,
    },
    /// The peer announced a larger maximum message size than the client's own, when a connection
    /// opened or later on an open connection, so the client refused it before reading another
    /// message.
    #[error(
        "client receive limit exceeded: the peer announced a maximum message size of {announced} \
         bytes, configured maximum is {maximum} bytes"
    )]
    Announced { announced: u64, maximum: usize },
}

/// The first terminal receive-limit failure of one connector instance.
///
/// A transport callback can retain this handle without owning its host. The host observes the
/// report and ends the instance through its normal teardown.
#[derive(Clone, Debug)]
pub struct ClientReceiveStop {
    failure: nervix_primitives::sync::watch::Sender<Option<ClientReceiveLimitExceeded>>,
}

impl Default for ClientReceiveStop {
    fn default() -> Self {
        let (failure, _) = nervix_primitives::sync::watch::channel(None);
        Self { failure }
    }
}

impl ClientReceiveStop {
    /// Stores the first failure and wakes the task that owns the client.
    pub fn stop(&self, failure: ClientReceiveLimitExceeded) {
        self.failure.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(failure);
            true
        });
    }

    /// The failure remains visible until the instance is replaced.
    pub fn failure(&self) -> Option<ClientReceiveLimitExceeded> {
        *self.failure.borrow()
    }

    /// Resolves when the driver reports a receive-limit failure.
    pub async fn wait(&self) -> ClientReceiveLimitExceeded {
        use meticulous::{OptionExt as _, ResultExt as _};

        let mut failures = self.failure.subscribe();
        let failure = failures
            .wait_for(Option::is_some)
            .await
            .assured("this stop handle keeps the watch sender alive while its observer waits");
        failure.assured("the observer waits until the failure is present")
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use nervix_model_harness::shuttle::check_interleavings;

    use super::{ClientReceiveLimitExceeded, ClientReceiveStop};

    /// A late observer sees the first fault even when another driver callback reports at once.
    #[test]
    fn shuttle_client_receive_failure_wakes_its_observer_and_keeps_the_first_fault() {
        check_interleavings(|| {
            let stop = ClientReceiveStop::default();
            let first = stop.clone();
            let second = stop.clone();
            let first_fault = ClientReceiveLimitExceeded::Frame {
                required: 2048,
                maximum: 1024,
            };
            let second_fault = ClientReceiveLimitExceeded::Announced {
                announced: 4096,
                maximum: 1024,
            };
            shuttle::future::block_on(async {
                let first_reporter =
                    nervix_primitives::task::spawn(async move { first.stop(first_fault) });
                let second_reporter =
                    nervix_primitives::task::spawn(async move { second.stop(second_fault) });
                let observed = stop.wait().await;
                first_reporter
                    .await
                    .expect("the first driver callback finishes");
                second_reporter
                    .await
                    .expect("the second driver callback finishes");
                assert!(observed == first_fault || observed == second_fault);
                assert_eq!(stop.failure(), Some(observed));
            });
        });
    }
}
