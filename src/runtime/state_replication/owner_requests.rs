//! Layer: data plane.
//! Owns: sending a replica's request to its state's owner again until the owner answers it, over
//! the time the owner is away from the cluster, or until the replica's task is told to stop.
//! May depend on: the interconnect dispatcher's retry of one request kind to one member, and its
//! wait for that member's return.
//! Must not know: what the request asks for, how a checkpoint is fetched or installed, or the
//! readiness protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::future::Future;

use nervix_interconnect::RetryEnd;

use super::*;

impl Runtime {
    /// Send `attempt`, a request this node's replica task makes to `owner`, until the owner answers
    /// it. A request that fails on the way is sent again at once when a new connection to the owner
    /// exists, with no timer while none does, and after the interconnect's shared back-off while the
    /// connection that carried the failure stays. An attempt that also fetches what the owner
    /// described is made again as a whole when the connection under the fetch is lost.
    ///
    /// Membership can drop the owner for a moment and list it again while it stays the owner, and an
    /// owner that offered nothing meanwhile has no reason to offer its state again. So a request
    /// whose owner left is sent again once the owner is back. `stop` tells the task to stop, and
    /// ends that wait with the request's failure; an assignment that names another owner cancels
    /// the task. A failure no later send avoids, such as a damaged transfer, is returned at once.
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
        stop: &watch::Receiver<bool>,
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
        // The task waits on its own receiver for the stop it has not seen yet, so this wait reads
        // a copy and leaves that stop for the task to see.
        let mut stop = stop.clone();
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = dispatcher
                .retry::<M>(owner)
                .until_answered(&mut attempt)
                .await;
            let error = match answer {
                Ok(answer) => return Ok(answer),
                Err(error) => error,
            };
            if RetryEnd::of(&error) != Some(RetryEnd::MemberLeft) {
                return Err(error);
            }
            nervix_primitives::select! {
                biased;
                // A task whose stop can no longer be announced has no owner left, so it stops too.
                _ = stop.wait_for(|stopping| *stopping) => return Err(error),
                () = dispatcher.target_returned(owner) => {}
            }
        }
    }
}
