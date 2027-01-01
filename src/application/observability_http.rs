//! The unauthenticated liveness, readiness and metrics listener.
//!
//! Layer: edges.
//!
//! - **Owns.** The observability HTTP listener, the three probe paths it answers, and when a node is
//!   ready.
//! - **Depends on.** The handles it reads a node's start, its Raft leader, its metrics, its memory
//!   with what each graph holds of it, and the memory planned for it from.
//! - **Must not know.** Session commands, transactions or cluster coordination.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::convert::Infallible;

use http_body_util::Full;
use hyper::{
    Method, Request as HyperRequest, Response as HyperResponse, StatusCode,
    body::{Bytes, Incoming as HyperIncoming},
};
use hyper_util::rt::TokioIo;
use nervix_consensus::Observer;
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    task::JoinSet,
};
use tracing::warn;

use super::{
    domain_memory::ServerMemoryPlans, http_endpoint::text_response, listener_io::http_service_fn,
    node_initialization::NodeInitialization, node_memory::NodeMemoryReader,
    public_listener::PublicListener, runtime_admission::RuntimeAdmission,
};
use crate::{
    metrics::{MeasuredMemorySeries, PhysicalMemorySeries},
    runtime::SampledDomains,
};

const OBSERVABILITY_LIVEZ_PATH: &str = "/livez";

const OBSERVABILITY_READYZ_PATH: &str = "/readyz";

const OBSERVABILITY_METRICS_PATH: &str = "/metrics";

/// What the probes of a node are answered from.
#[derive(Clone)]
pub(in crate::application) struct ObservedNode {
    pub(in crate::application) consensus: Observer,
    pub(in crate::application) initialization: Arc<NodeInitialization>,
    pub(in crate::application) runtime_admission: Arc<RuntimeAdmission>,
    pub(in crate::application) runtime: crate::runtime::Runtime,
    pub(in crate::application) node_memory: NodeMemoryReader,
}

impl ObservedNode {
    /// What a scrape shows: the series this node keeps, its memory and what each graph holds of it
    /// as one reading for the scrape finds them, and the memory planned for the units it runs.
    async fn exposition(&self) -> String {
        let node = self.node_memory.node();
        let plans = ServerMemoryPlans::read(&self.consensus, node).await;
        let sample = self.node_memory.sample(SampledDomains::All).await;
        let physical = PhysicalMemorySeries {
            node,
            physical_memory: self.node_memory.physical_memory(),
            reading: &sample.reading,
        };
        let measured = MeasuredMemorySeries {
            node,
            held: &sample.reading.held,
            states: &sample.states,
            domains: &sample.domains,
        };
        self.runtime
            .metrics()
            .prometheus_text_with_memory(&physical, &measured, &plans.series())
    }

    async fn readiness(&self) -> Readiness {
        StartProgress {
            initialized: self.initialization.is_ready(),
            leader_known: self.consensus.current_leader().await.is_some(),
            graphs_loaded: self.runtime_admission.is_admitted()
                && self.runtime_admission.has_loaded_graphs(),
        }
        .readiness()
    }
}

/// How far a node's start has come when a readiness probe arrives.
#[derive(Debug, Clone, Copy)]
struct StartProgress {
    /// The node installed the cluster's committed parameters.
    initialized: bool,
    /// The node knows a Raft leader now.
    leader_known: bool,
    /// The node loaded the committed graphs of one revision since it started.
    graphs_loaded: bool,
}

/// Whether a node is ready, and what it still waits for when it is not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Readiness {
    Ready,
    AwaitingParameters,
    AwaitingLeader,
    AwaitingGraphs,
}

impl StartProgress {
    /// A node is ready once it can run its share of the committed graphs. A rolling update goes on
    /// to the next node when this one is ready, so a node that has loaded no graph, because it has
    /// not caught up with the cluster yet or because a committed graph does not build on it, holds
    /// the update where it is. A node that loaded its graphs stays ready when it cannot load a newer
    /// revision: it keeps running the ones it has.
    fn readiness(self) -> Readiness {
        if !self.initialized {
            return Readiness::AwaitingParameters;
        }
        if !self.leader_known {
            return Readiness::AwaitingLeader;
        }
        if !self.graphs_loaded {
            return Readiness::AwaitingGraphs;
        }
        Readiness::Ready
    }
}

impl Readiness {
    fn status(self) -> StatusCode {
        match self {
            Self::Ready => StatusCode::OK,
            Self::AwaitingParameters | Self::AwaitingLeader | Self::AwaitingGraphs => {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
    }

    /// The probe's body. The listener takes no credentials, so it names no domain: the node's
    /// cluster status does.
    fn body(self) -> &'static str {
        match self {
            Self::Ready => "ready\n",
            Self::AwaitingParameters => "waiting for live cluster parameters\n",
            Self::AwaitingLeader => "leader unknown\n",
            Self::AwaitingGraphs => "no graph loaded; SHOW CLUSTER STATUS on this node says why\n",
        }
    }
}

async fn handle_observability_request(
    node: ObservedNode,
    request: HyperRequest<HyperIncoming>,
) -> Result<HyperResponse<Full<Bytes>>, Infallible> {
    let response = match (request.method(), request.uri().path()) {
        (&Method::GET, OBSERVABILITY_LIVEZ_PATH) => text_response(StatusCode::OK, "live\n"),
        (&Method::GET, OBSERVABILITY_READYZ_PATH) => {
            let readiness = node.readiness().await;
            text_response(readiness.status(), readiness.body())
        }
        (&Method::GET, OBSERVABILITY_METRICS_PATH) => {
            text_response(StatusCode::OK, node.exposition().await)
        }
        (&Method::GET, _) => text_response(StatusCode::NOT_FOUND, "not found"),
        _ => text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    };

    Ok(response)
}

pub(in crate::application) async fn serve_observability_http(
    node: ObservedNode,
    mut listener: PublicListener,
    shutdown: CancellationToken,
) {
    let settings = listener.settings();
    let mut connection_tasks = JoinSet::new();

    loop {
        nervix_primitives::task::consume_budget().await;
        let (stream, _) = nervix_primitives::select! {
            _ = shutdown.cancelled() => {
                break;
            }
            _ = connection_tasks.join_next(), if !connection_tasks.is_empty() => continue,
            accepted = listener.accept() => accepted,
        };
        let node = node.clone();
        connection_tasks.spawn(async move {
            let io = TokioIo::new(stream);
            if let Err(error) = super::listener_io::http_builder(settings)
                .serve_connection(
                    io,
                    http_service_fn(move |request| {
                        handle_observability_request(node.clone(), request)
                    }),
                )
                .await
            {
                warn!(error = %error, "observability connection failed");
            }
        });
    }
    connection_tasks.abort_all();
    while connection_tasks.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    /// A node is ready only once its start has come all the way, and a probe names the first step
    /// it still waits for.
    #[rstest]
    #[case(false, false, false, Readiness::AwaitingParameters)]
    #[case(false, true, true, Readiness::AwaitingParameters)]
    #[case(true, false, false, Readiness::AwaitingLeader)]
    #[case(true, false, true, Readiness::AwaitingLeader)]
    #[case(true, true, false, Readiness::AwaitingGraphs)]
    #[case(true, true, true, Readiness::Ready)]
    fn a_node_is_ready_once_it_loaded_the_committed_graphs(
        #[case] initialized: bool,
        #[case] leader_known: bool,
        #[case] graphs_loaded: bool,
        #[case] expected: Readiness,
    ) {
        let start = StartProgress {
            initialized,
            leader_known,
            graphs_loaded,
        };
        assert_eq!(start.readiness(), expected);
    }

    #[test]
    fn only_a_ready_node_answers_the_probe_with_success() {
        assert_eq!(Readiness::Ready.status(), StatusCode::OK);
        for waiting in [
            Readiness::AwaitingParameters,
            Readiness::AwaitingLeader,
            Readiness::AwaitingGraphs,
        ] {
            assert_eq!(waiting.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        assert!(
            Readiness::AwaitingGraphs
                .body()
                .contains("SHOW CLUSTER STATUS"),
            "the probe of a node without graphs does not say where the reason is"
        );
    }
}
