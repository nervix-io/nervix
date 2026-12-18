//! Learning when a client endpoint executes on the node a committed schedule places it on.
//!
//! Layer: edges.
//!
//! - **Owns.** Answering another node's `client_endpoints_awaited` request once this node executes
//!   one of the client ingestors or client emitters it names; on the serving side, the one such
//!   request this node keeps outstanding to each executing node for every endpoint its sessions'
//!   refused opens wait for there; and the wait for a link to an executing node to carry a new
//!   connection since a forwarded open failed on it.
//! - **Depends on.** The runtime's client endpoint registries and their start publication, the
//!   interconnect's typed requests, retries and member links.
//! - **Must not know.** Sessions, refusals, the session wire, or why an open waits.
//!
//! A serving node asks each executing node with one request naming every endpoint it waits for
//! there. The request goes again when an endpoint joins or leaves that set, and after an answer for
//! the endpoints the answer did not name. An answered endpoint leaves the set at once, so an
//! endpoint that executes is never asked for again until a new open waits for it. A request that
//! no later send can carry answers every endpoint it named, so a waiting open asks again rather than
//! wait for nothing, and the request is not sent again until the set changes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::collections::BTreeSet;

use ahash::{HashMap, RandomState};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{
    ClientEndpoint, ClientEndpointEntity, ClientEndpointsAwaitedRequest,
    ClientEndpointsAwaitedResponse, HandlerRegistrationError, LinkState, MemberLink, PoolClass,
    Transport,
};
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    collections::DashMap,
    sync::{Arc, watch},
};
use tracing::debug;

use crate::runtime::Runtime;

/// Whether `runtime` executes `endpoint` now.
fn executes(runtime: &Runtime, endpoint: &ClientEndpoint) -> bool {
    match &endpoint.entity {
        ClientEndpointEntity::Ingestor(ingestor) => {
            runtime.executes_client_ingestor(&endpoint.domain, ingestor)
        }
        ClientEndpointEntity::Emitter(emitter) => {
            runtime.executes_client_emitter(&endpoint.domain, emitter)
        }
    }
}

/// The endpoints of `endpoints` that `runtime` executes, once it executes one of them, at once
/// when it does now. Waits for as long as none starts.
async fn executing_among(runtime: &Runtime, endpoints: &[ClientEndpoint]) -> Vec<ClientEndpoint> {
    let mut starts = runtime.subscribe_client_endpoint_starts();
    loop {
        nervix_primitives::task::consume_budget().await;
        starts.borrow_and_update();
        let executing = endpoints
            .iter()
            .filter(|endpoint| executes(runtime, endpoint))
            .cloned()
            .collect::<Vec<_>>();
        if !executing.is_empty() {
            return executing;
        }
        if starts.changed().await.is_err() {
            // The runtime is gone with its node, whose stop ends the request that waits here.
            std::future::pending::<()>().await;
        }
    }
}

/// When this node waits for the client endpoints other nodes execute, and answers other nodes that
/// wait for its own. Cloning it shares the waits.
#[derive(Clone)]
pub(in crate::application) struct ClientEndpointAvailability {
    inner: Arc<AvailabilityInner>,
}

struct AvailabilityInner {
    runtime: Runtime,
    interconnect: Transport,
    local_node: ClusterNodeName,
    /// The endpoints this node waits for on each other node. An entry lives while one of its
    /// endpoints is awaited, and its task keeps the one request outstanding to that node.
    owners: DashMap<ClusterNodeName, Arc<OwnerAwaits>, RandomState>,
}

/// The endpoints this node waits for on one executing node. The publication changes whenever an
/// endpoint joins or leaves the set, so the owner's task asks again.
struct OwnerAwaits {
    state: watch::Sender<OwnerAwaitState>,
}

#[derive(Default)]
struct OwnerAwaitState {
    endpoints: HashMap<ClientEndpoint, AwaitedEndpoint>,
    /// The identity the next awaited endpoint entry takes, so a wait never releases an entry that
    /// replaced the one it joined.
    next_entry: u64,
}

struct AwaitedEndpoint {
    entry: u64,
    waiters: usize,
    /// Changes once, when the owning node answered that it executes the endpoint.
    executing: watch::Sender<()>,
}

/// What a wait took when it joined its endpoint's entry.
struct JoinedEntry {
    entry: u64,
    executing: watch::Receiver<()>,
}

/// One wait for an endpoint another node executes. Dropping it withdraws the wait.
pub(in crate::application) struct RemoteEndpointWait {
    owner: Arc<OwnerAwaits>,
    endpoint: ClientEndpoint,
    entry: u64,
    executing: watch::Receiver<()>,
}

impl RemoteEndpointWait {
    /// Resolves once the owning node answered that it executes the endpoint, or that no later
    /// request can ask it.
    async fn answered(&mut self) {
        if self.executing.changed().await.is_err() {
            // The entry is dropped only once it was answered, and an answer marks it changed
            // before it is dropped, so a closed publication without a change never ends a wait.
            std::future::pending::<()>().await;
        }
    }
}

impl Drop for RemoteEndpointWait {
    fn drop(&mut self) {
        self.owner.state.send_if_modified(|state| {
            let Some(awaited) = state.endpoints.get_mut(&self.endpoint) else {
                return false;
            };
            if awaited.entry != self.entry {
                return false;
            }
            awaited.waiters = awaited
                .waiters
                .checked_sub(1)
                .verified("every wait counted itself when it joined its entry");
            if awaited.waiters > 0 {
                return false;
            }
            state.endpoints.remove(&self.endpoint);
            true
        });
    }
}

/// The link to an executing node as it stood when a forwarded open was sent over it.
pub(in crate::application) struct LinkSince {
    link: LinkState,
    sent: MemberLink,
    class: PoolClass,
}

impl LinkSince {
    /// Subscribes to the link to `owner`, to send an open of `class` over it.
    pub(in crate::application) fn subscribe(
        interconnect: &Transport,
        owner: &ClusterNodeName,
        class: PoolClass,
    ) -> Self {
        let mut link = interconnect.link(owner);
        let sent = link.current();
        Self { link, sent, class }
    }

    /// Resolves once a connection of its class to the node was established after the open was
    /// sent, at once when one was already.
    pub(in crate::application) async fn reconnected(mut self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self
                .link
                .current()
                .established_since(&self.sent, self.class)
            {
                return;
            }
            if !self.link.changed().await {
                // The transport stopped with its node, which ends the session that waits here.
                std::future::pending::<()>().await;
            }
        }
    }
}

impl ClientEndpointAvailability {
    pub(in crate::application) fn new(
        runtime: Runtime,
        interconnect: Transport,
        local_node: ClusterNodeName,
    ) -> Self {
        Self {
            inner: Arc::new(AvailabilityInner {
                runtime,
                interconnect,
                local_node,
                owners: DashMap::with_hasher(RandomState::default()),
            }),
        }
    }

    /// Serves the requests other nodes send this one to learn when it executes their awaited
    /// endpoints.
    pub(in crate::application) fn serve(
        &self,
        interconnect: &Transport,
    ) -> error_stack::Result<(), HandlerRegistrationError> {
        let runtime = self.inner.runtime.clone();
        interconnect.register_handler::<ClientEndpointsAwaitedRequest, _, _>(
            move |_context, request| {
                let runtime = runtime.clone();
                async move {
                    let executing = executing_among(&runtime, &request.endpoints).await;
                    ClientEndpointsAwaitedResponse { executing }
                }
            },
        )
    }

    /// Resolves once `owner` executes `endpoint`, at once when it does now. This node's own
    /// endpoints are read from its runtime; another node is asked. Waits for as long as the
    /// endpoint does not execute: its caller races it with what else ends the wait.
    pub(in crate::application) async fn executing(
        &self,
        owner: &ClusterNodeName,
        endpoint: ClientEndpoint,
    ) {
        if *owner == self.inner.local_node {
            executing_among(&self.inner.runtime, std::slice::from_ref(&endpoint)).await;
            return;
        }
        let mut wait = self.join(owner, endpoint);
        wait.answered().await;
    }

    /// Joins the wait for `endpoint` on `owner`, starting the task that asks `owner` when this node
    /// waits for nothing there yet.
    fn join(&self, owner: &ClusterNodeName, endpoint: ClientEndpoint) -> RemoteEndpointWait {
        let mut started = None;
        // The entry is held while the wait joins, so the owner's task, which leaves the map only
        // under the same entry once its set is empty, never leaves a joined wait without a task.
        let awaits = self.inner.owners.entry(owner.clone()).or_insert_with(|| {
            let awaits = Arc::new(OwnerAwaits::new());
            started = Some(awaits.clone());
            awaits
        });
        let wait = OwnerAwaits::join(&awaits, endpoint);
        drop(awaits);
        if let Some(awaits) = started {
            nervix_primitives::task::spawn(self.clone().ask(owner.clone(), awaits));
        }
        wait
    }

    /// Keeps one request outstanding to `owner` naming every endpoint awaited there, until none is.
    async fn ask(self, owner: ClusterNodeName, awaits: Arc<OwnerAwaits>) {
        let interconnect = &self.inner.interconnect;
        let mut changed = awaits.state.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let endpoints = changed
                .borrow_and_update()
                .endpoints
                .keys()
                .cloned()
                .collect::<BTreeSet<_>>();
            if endpoints.is_empty() {
                let left = self.inner.owners.remove_if(&owner, |_, current| {
                    Arc::ptr_eq(current, &awaits) && current.state.borrow().endpoints.is_empty()
                });
                if left.is_some() {
                    return;
                }
                // A wait joined since the set was read: ask for it.
                continue;
            }
            let request = ClientEndpointsAwaitedRequest {
                endpoints: endpoints.into_iter().collect(),
            };
            let asking = interconnect
                .retry::<ClientEndpointsAwaitedRequest>(&owner)
                .until_answered(|| interconnect.request(&owner, request.clone()));
            let answer = nervix_primitives::select! {
                biased;
                changed = changed.changed() => {
                    changed.verified("the owner's waits are held by this task");
                    continue;
                }
                answer = asking => answer,
            };
            match answer {
                Ok(answer) => awaits.answer(&answer.executing),
                Err(error) => {
                    debug!(
                        %owner,
                        error = %format_args!("{error:#}"),
                        "the node that executes awaited client endpoints can no longer be asked"
                    );
                    awaits.answer(&request.endpoints);
                }
            }
        }
    }
}

impl OwnerAwaits {
    fn new() -> Self {
        Self {
            state: watch::channel(OwnerAwaitState::default()).0,
        }
    }

    /// Joins `owner`'s wait for `endpoint`, which changes its set when `endpoint` was not awaited
    /// there yet.
    fn join(owner: &Arc<Self>, endpoint: ClientEndpoint) -> RemoteEndpointWait {
        let mut joined = None;
        owner.state.send_if_modified(|state| {
            let next_entry = state.next_entry;
            let awaited =
                state
                    .endpoints
                    .entry(endpoint.clone())
                    .or_insert_with(|| AwaitedEndpoint {
                        entry: next_entry,
                        waiters: 0,
                        executing: watch::channel(()).0,
                    });
            awaited.waiters = awaited
                .waiters
                .checked_add(1)
                .assured("the waits of one endpoint are bounded by the sessions' registrations");
            let entry = awaited.entry;
            let executing = awaited.executing.subscribe();
            if entry == next_entry {
                state.next_entry = next_entry
                    .checked_add(1)
                    .assured("a node creates fewer than 2^64 awaited endpoint entries");
            }
            joined = Some(JoinedEntry { entry, executing });
            // Only an endpoint not awaited before changes what the owner is asked for.
            entry == next_entry
        });
        let JoinedEntry { entry, executing } =
            joined.verified("the publication's modification ran above");
        RemoteEndpointWait {
            owner: owner.clone(),
            endpoint,
            entry,
            executing,
        }
    }

    /// The endpoints awaited on the owner, each once.
    #[cfg(test)]
    fn awaited(&self) -> BTreeSet<ClientEndpoint> {
        self.state.borrow().endpoints.keys().cloned().collect()
    }

    /// Ends the waits of every endpoint of `answered` still awaited, which leaves the set.
    fn answer(&self, answered: &[ClientEndpoint]) {
        // The answered endpoints leave the set without waking the owner's task, which reads the
        // set again after every answer.
        self.state.send_if_modified(|state| {
            for endpoint in answered {
                if let Some(awaited) = state.endpoints.remove(endpoint) {
                    awaited.executing.send_replace(());
                }
            }
            false
        });
    }
}

#[cfg(test)]
#[path = "client_endpoint_availability_tests.rs"]
mod tests;
