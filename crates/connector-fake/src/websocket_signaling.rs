//! A recording host for WebSocket signaling tests.
//!
//! Layer: test harness.
//! - **Owns.** The fake signaling host and the frames it received through its handle.
//! - **Depends on.** The shared connector contract and test recording storage.
//! - **Must not know.** Sockets, real drivers or graph intake.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "records what reaches the signaling host in tests")
)]

use nervix_connector::{WebsocketDataFrame, WebsocketSignalingDelivery, WebsocketSignalingHost};
use nervix_primitives::sync::blocking::Mutex;

/// A host that records the accepted data without replying on the socket.
#[derive(Default)]
pub struct FakeWebsocketSignalingHost {
    frames: Mutex<Vec<WebsocketDataFrame>>,
}

impl FakeWebsocketSignalingHost {
    /// The session handle the signaling engine delivers through.
    pub fn host(&self) -> WebsocketSignalingHost<'_, Self> {
        WebsocketSignalingHost::new(self)
    }

    /// The complete text and binary frames in delivery order.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "the test reads its recorded signaling frames")
    )]
    pub fn accepted_frames(&self) -> Vec<WebsocketDataFrame> {
        self.frames.lock().clone()
    }
}

impl<Socket: Send, Failure> WebsocketSignalingDelivery<Socket, Failure>
    for FakeWebsocketSignalingHost
{
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one fake signaling session",
            bound = "one frame append with no guard held across an await",
            reason = "the harness records each accepted frame for its assertions"
        )
    )]
    async fn deliver_data(
        &self,
        frame: WebsocketDataFrame,
        _socket: &mut Socket,
    ) -> error_stack::Result<(), Failure> {
        self.frames.lock().push(frame);
        Ok(())
    }
}
