//! Layer: data plane.
//! Owns: sending a replica's request to its state's owner again until the owner answers it.
//! May depend on: the interconnect dispatcher's retry of one request kind to one member.
//! Must not know: what the request asks for, how a checkpoint is fetched or installed, or the
//! readiness protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::future::Future;

use super::*;

impl Runtime {
    /// Send `attempt`, this replica's request to `owner`, until the owner
    /// answers it. A request that fails on the way is sent again at once when a new connection to
    /// the owner exists, with no timer while none does, and after the interconnect's shared back-off
    /// while the connection that carried the failure stays. The owner leaving or its run ending,
    /// and a failure no later send avoids, such as a damaged transfer, end the retries.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "runs the caller's one request to the state owner, which the interconnect \
                      sends again until the owner answers; each caller's request body is analysed \
                      where it is written"
        )
    )]
    pub(in crate::runtime) async fn until_owner_answers<M, T, C, F, Fut>(
        &self,
        owner: &ClusterNodeName,
        mut attempt: F,
    ) -> error_stack::Result<T, C>
    where
        M: nervix_interconnect::InterconnectRequest,
        C: error_stack::Context,
        F: FnMut() -> Fut,
        Fut: Future<Output = error_stack::Result<T, C>>,
    {
        // Without a dispatcher the attempt fails at once with its own failure, and nothing can
        // send it again.
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return attempt().await;
        };
        dispatcher.retry::<M>(owner).until_answered(attempt).await
    }
}
