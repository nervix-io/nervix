//! Consensus-connectivity fault control for the server test harness.
//!
//! Layer: engines and infrastructure; mutation is exposed only to test harnesses.
//! - **Owns.** Process-local controls for Raft connectivity and follower heartbeat answers.
//! - **Depends on.** Atomic synchronization and the test clock.
//! - **Must not know.** Runtime ownership, scheduling, or application listener behavior.

use std::io;

#[cfg(not(feature = "testing"))]
#[derive(Clone, Default)]
pub(crate) struct ConnectivityFault(());

#[cfg(not(feature = "testing"))]
impl ConnectivityFault {
    pub(crate) fn check(&self) -> io::Result<()> {
        Ok(())
    }

    pub(crate) async fn wait_until_restored(&self) {}
}

#[cfg(feature = "testing")]
pub use enabled::ConnectivityFault;

#[cfg(feature = "testing")]
mod enabled {
    use std::time::Duration;

    use meticulous::ResultExt as _;
    use nervix_models::ClusterNodeName;
    use nervix_primitives::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        watch,
    };

    use super::*;

    #[derive(Clone, Debug)]
    pub struct ConnectivityFault {
        blocked: watch::Sender<bool>,
        heartbeat_response_delay: Arc<HeartbeatResponseDelay>,
        admission_reply: Arc<AdmissionReplyPause>,
    }

    #[derive(Debug)]
    struct AdmissionReplyPause {
        peer: watch::Sender<Option<ClusterNodeName>>,
        reached: watch::Sender<bool>,
    }

    #[derive(Debug, Default)]
    struct HeartbeatResponseDelay {
        milliseconds: AtomicU64,
        received: AtomicU64,
    }

    impl Default for ConnectivityFault {
        fn default() -> Self {
            Self {
                blocked: watch::channel(false).0,
                heartbeat_response_delay: Arc::default(),
                admission_reply: Arc::new(AdmissionReplyPause {
                    peer: watch::channel(None).0,
                    reached: watch::channel(false).0,
                }),
            }
        }
    }

    impl ConnectivityFault {
        pub fn block(&self) {
            self.blocked.send_replace(true);
        }

        pub fn restore(&self) {
            self.blocked.send_replace(false);
        }

        pub(crate) fn check(&self) -> io::Result<()> {
            if *self.blocked.borrow() {
                Err(io::Error::other("injected consensus connectivity failure"))
            } else {
                Ok(())
            }
        }

        pub(crate) async fn wait_until_restored(&self) {
            let mut blocked = self.blocked.subscribe();
            loop {
                nervix_primitives::task::consume_budget().await;
                if !*blocked.borrow_and_update() {
                    return;
                }
                blocked
                    .changed()
                    .await
                    .assured("this fault retains the sender during its wait");
            }
        }

        pub(crate) fn hold_admission_reply_to(&self, peer: ClusterNodeName) {
            self.admission_reply.reached.send_replace(false);
            self.admission_reply.peer.send_replace(Some(peer));
        }

        pub(crate) async fn wait_for_held_admission_reply(&self) {
            self.admission_reply
                .reached
                .subscribe()
                .wait_for(|reached| *reached)
                .await
                .assured("the fixture keeps the admission response pause while waiting");
        }

        pub(crate) fn release_admission_reply(&self) {
            self.admission_reply.peer.send_replace(None);
        }

        pub(crate) async fn pause_admission_reply(&self, peer: &ClusterNodeName) {
            let mut held = self.admission_reply.peer.subscribe();
            if held.borrow().as_ref() == Some(peer) {
                self.admission_reply.reached.send_replace(true);
                held.wait_for(|held| held.as_ref() != Some(peer))
                    .await
                    .assured("the serving probe keeps its pause until the exchange ends");
            }
        }

        pub(crate) fn set_heartbeat_response_delay(&self, delay: Duration) {
            let milliseconds = u64::try_from(delay.as_millis())
                .verified("the fixture's heartbeat answer delay fits milliseconds");
            self.heartbeat_response_delay
                .milliseconds
                .store(milliseconds, Ordering::Relaxed);
        }

        pub(crate) fn delayed_heartbeat_requests(&self) -> u64 {
            self.heartbeat_response_delay
                .received
                .load(Ordering::Relaxed)
        }

        pub(crate) async fn after_heartbeat_append(&self) {
            let milliseconds = self
                .heartbeat_response_delay
                .milliseconds
                .load(Ordering::Relaxed);
            if milliseconds == 0 {
                return;
            }
            self.heartbeat_response_delay
                .received
                .fetch_add(1, Ordering::Relaxed);
            nervix_primitives::declare_timer!(
                pacing,
                "Makes the injected delay last for the duration supplied by the test",
                nervix_primitives::time::sleep(Duration::from_millis(milliseconds))
            )
            .await;
        }
    }
}
