//! The owner history an entry point stores its branch record in, as that history goes on.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the branch record an unparametrized entry point saves and hands over once
//!   its node learned that another node owns it, also where that was before its task had run, and
//!   of the record of a listener of every node whose first node became another one.
//! - **Depends on.** The relay and entry point fixtures of the ingest grouping tests, and the
//!   production owner histories, entry point task and state store.
//! - **Must not know.** How a replica compares branch records, or how state travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_models::{
    CheckpointLineage, ClusterSchedule, CreateEndpoint, CreateIngestor, CreateVhost,
    EndpointIngestMode, EndpointKind, EndpointPauseResponse, ErrorArms, FlushPolicy,
    HttpEndpointIngestor, HttpIngestor, IngestQuiesceMode, IngestorEntity, IngestorInput, Model,
    ProcessorOutputs, RouteParametrization, TransportIngestorInput,
};

use super::*;
use crate::registry::PlannedClusterRevision;

/// The owner history the entry point's run begins in.
const FIRST_HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// The owner history that follows [`FIRST_HISTORY`], in which another node is the entry point's
/// owner, or its first listener.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// The node the entry point runs on.
const LOCAL: &str = "node-1";

/// Another node of the cluster.
const OTHER: &str = "node-2";

/// The unparametrized entry point of `notifications_ingestor` on [`LOCAL`], which owns it since
/// [`FIRST_HISTORY`].
struct OwnedEntrypoint {
    runtime: Runtime,
    domain: DomainName,
    fan_in: RelayRuntimeFanIn,
    owner_task: RelayOwnerTask,
    route: Arc<BranchExecutionRuntime>,
}

impl OwnedEntrypoint {
    fn start() -> Self {
        let UnreadRelay {
            runtime,
            domain,
            fan_in,
            owner_task,
            template,
        } = UnreadRelay::start();
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Ingestor,
            named::<ModelName>("notifications_ingestor"),
        );
        runtime
            .inner
            .checkpoint_lineages
            .insert(Self::unit(&domain), FIRST_HISTORY.into());
        let route = BranchExecutionRuntime::new(
            runtime.clone(),
            domain.clone(),
            named("notifications_ingestor"),
            template,
            Duration::from_secs(30),
        );
        Self {
            runtime,
            domain,
            fan_in,
            owner_task,
            route,
        }
    }

    fn unit(domain: &DomainName) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Ingestor,
                named::<ModelName>("notifications_ingestor"),
            ),
            Unit::SINGLE,
        )
    }

    /// Makes this node learn that another node owns the entry point since [`LATER_HISTORY`], as a
    /// node does first when it applies a schedule. The entry point still runs here then.
    fn learn_another_owner(&self) {
        self.learn(&ClusterSchedule::default());
    }

    /// Makes this node learn that the entry point, a listener of every node, has [`OTHER`] as its
    /// first one since [`LATER_HISTORY`]. This node goes on listening beside that one.
    fn learn_another_first_listener(&self) {
        let ingestor = named::<ModelName>("notifications_ingestor");
        let mut scheduled = EntrypointTestDomain {
            relays: &["notifications"],
            fields: &[("user_id", ParseAsType::U32)],
            branch_fields: &[],
        }
        .plans(
            &self.domain,
            vec![
                Model::Vhost(CreateVhost {
                    labels: Default::default(),
                    name: named("edge"),
                    hostnames: vec!["events.example.com".to_string()],
                    tls: None,
                }),
                Model::Endpoint(CreateEndpoint {
                    labels: Default::default(),
                    name: named("receive"),
                    on_vhost: named("edge"),
                    path: "/notifications".to_string(),
                    kind: EndpointKind::Http,
                }),
                Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named(ingestor.as_str()),
                    output_routes: with_inherit_all(ProcessorOutputs::single(named(
                        "notifications",
                    )))
                    .with_flush_policy(FlushPolicy::Immediate)
                    .with_parametrization(RouteParametrization::Unparametrized),
                    input: IngestorInput::Transport(TransportIngestorInput {
                        source: IngestorEntity::Http(HttpIngestor::Endpoint(
                            HttpEndpointIngestor {
                                endpoint: named("receive"),
                                mode: EndpointIngestMode::NoAck,
                                quiesce: IngestQuiesceMode::EndpointBuffer {
                                    max_size: "1MiB".to_string(),
                                    response: EndpointPauseResponse::Immediate,
                                },
                            },
                        )),
                        codec: named("payload_codec"),
                    }),
                    timestamp_source: None,
                    error_arms: ErrorArms::NONE,
                    filter_where: None,
                }),
            ],
        )
        .scheduled;
        scheduled
            .placement
            .of_mut(&NodeRef::new(ModelKind::Ingestor, ingestor))
            .expect("the domain schedules the listener")
            .place_every_unit(Some(named(OTHER)), vec![named(OTHER), named(LOCAL)]);
        self.learn(&ClusterSchedule::from_iter([scheduled]));
    }

    fn learn(&self, schedule: &ClusterSchedule) {
        let schedule = PlannedClusterRevision::of(schedule)
            .expect("the schedule of the entry point is complete");
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(Self::unit(&self.domain), LATER_HISTORY)]),
            &schedule,
            &named(LOCAL),
        );
    }

    /// Hands the entry point one row, and takes it from the relay it delivers into.
    async fn deliver(&mut self, user_id: u32) {
        let completion = send_keyed_row(&self.route.sender(), &None, user_id).await;
        let delivered = timeout(Duration::from_secs(60), self.fan_in.recv())
            .await
            .expect("the row arrives within a minute")
            .expect("the relay delivers while its owner runs");
        delivered.ack_success();
        let outcome = timeout(Duration::from_secs(60), completion.wait())
            .await
            .expect("the row's acknowledgement resolves");
        assert_eq!(outcome, AckOutcome::Ack);
    }

    /// The owner history of the branch record the node holds for the entry point.
    fn held_history(&self) -> Option<CheckpointLineage> {
        let placement = self
            .runtime
            .owner_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Ingestor,
                named::<ModelName>("notifications_ingestor"),
                Unit::SINGLE,
                None,
            )
            .expect("the published schedule places the entry point's branch record");
        let held = self.runtime.branch_lifecycle(&placement)?.latest()?;
        Some(held.snapshot().lineage)
    }

    async fn end(self) {
        self.owner_task
            .stop(TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }
}

/// A node learns that another node owns an entry point while the entry point still runs here. The
/// branch record it leaves belongs to its own time as owner: marked as the new owner's, it would
/// win against the new owner's own record once this node keeps that one's copy.
#[nervix_primitives::test]
async fn an_entry_point_another_node_took_over_stores_its_last_branch_record_in_its_own_history() {
    let mut entrypoint = OwnedEntrypoint::start();
    entrypoint.deliver(1).await;
    entrypoint.learn_another_owner();
    entrypoint.deliver(2).await;
    entrypoint.route.stop(RouteStop::Finish).await;
    assert_eq!(entrypoint.held_history(), Some(FIRST_HISTORY));
    entrypoint.end().await;
}

/// The checkpoint an entry point hands over is formed in its own time as owner as well.
#[nervix_primitives::test]
async fn an_entry_point_another_node_took_over_checkpoints_in_its_own_history() {
    let mut entrypoint = OwnedEntrypoint::start();
    entrypoint.deliver(1).await;
    entrypoint.learn_another_owner();
    let checkpoint = entrypoint
        .route
        .checkpoint()
        .await
        .expect("a running entry point answers its checkpoint");
    assert_eq!(checkpoint.lineage, FIRST_HISTORY);
    assert_eq!(entrypoint.held_history(), Some(FIRST_HISTORY));
    entrypoint.route.stop(RouteStop::Finish).await;
    entrypoint.end().await;
}

/// A node can learn of another owner before the entry point's task has run at all. What the task
/// does from then on still belongs to the ownership that started it.
#[nervix_primitives::test]
async fn an_entry_point_replaced_before_its_task_ran_keeps_the_history_it_was_started_in() {
    let mut entrypoint = OwnedEntrypoint::start();
    entrypoint.learn_another_owner();
    entrypoint.deliver(1).await;
    entrypoint.route.stop(RouteStop::Finish).await;
    assert_eq!(entrypoint.held_history(), Some(FIRST_HISTORY));
    entrypoint.end().await;
}

/// Every node runs a listener's entry point, and the schedule names the first of them as its owner.
/// A node that goes on listening while another node becomes the first follows the history that
/// began with it.
#[nervix_primitives::test]
async fn an_entry_point_of_every_node_goes_on_in_the_history_of_its_later_first_node() {
    let mut entrypoint = OwnedEntrypoint::start();
    entrypoint.deliver(1).await;
    entrypoint.learn_another_first_listener();
    entrypoint.deliver(2).await;
    entrypoint.route.stop(RouteStop::Finish).await;
    assert_eq!(entrypoint.held_history(), Some(LATER_HISTORY));
    entrypoint.end().await;
}
