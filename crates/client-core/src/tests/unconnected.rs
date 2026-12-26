//! The transport channel of an exchange that a test serves by hand.
//!
//! Layer: test harness.
//! - **Owns.** A channel that opens no connection.
//! - **Depends on.** The transport's channel and the executor the channel hands its connection to.
//! - **Must not know.** Exchanges, sessions, or what a test serves on them.

use tonic::transport::Channel;

/// Runs nothing: a channel built with it reaches no server and needs no runtime, which the models
/// of a Shuttle build do not have.
struct NoConnection;

impl<F> hyper::rt::Executor<F> for NoConnection {
    fn execute(&self, connection: F) {
        drop(connection);
    }
}

/// A channel on which no request leaves the client.
pub(super) fn channel() -> Channel {
    Channel::from_static("http://127.0.0.1:9")
        .executor(NoConnection)
        .connect_lazy()
}
