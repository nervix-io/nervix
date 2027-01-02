use super::{partition_holdings::ClaimStepTurn, state_change::ChangeTurn, *};

#[derive(Debug, Error, PartialEq, Eq)]
pub(super) enum ScheduledNodeHandoffError {
    #[error("scheduled node task is unavailable for handoff")]
    CommandUnavailable,
    #[error("scheduled node task dropped its handoff response")]
    ResponseDropped,
    /// The task was cancelled before it ended. Its panic ends the process.
    #[error("scheduled node task was cancelled while stopping for handoff")]
    TaskJoin,
}

/// The node-local surfaces of one domain execution that the programs of its tasks bind against.
#[derive(Clone, Copy)]
pub(super) struct ExecutionBuildDeps<'a> {
    pub(super) vm_settings: nervix_vm::VmSettings,
    pub(super) domain: &'a DomainName,
    pub(super) relay_schemas: &'a HashMap<RelayName, Arc<CompiledSchema>>,
    pub(super) relay_parametrizations: &'a HashMap<RelayName, ResolvedParametrization>,
    pub(super) materialized_relay_specs: &'a HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    pub(super) lookups: &'a HashMap<LookupName, Arc<LookupRuntime>>,
    pub(super) udfs: Option<&'a UdfExecutor>,
}

impl<'a> ExecutionBuildDeps<'a> {
    /// The surfaces an installed domain routing snapshot publishes.
    pub(super) fn from_routing(
        domain: &'a DomainName,
        routing: &'a DomainRoutingSnapshot,
        vm_settings: nervix_vm::VmSettings,
    ) -> Self {
        Self {
            vm_settings,
            domain,
            relay_schemas: &routing.relay_schemas,
            relay_parametrizations: &routing.relay_parametrizations,
            materialized_relay_specs: &routing.materialized_stream_specs,
            lookups: &routing.lookups,
            udfs: Some(&routing.udfs),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct EmitterTaskDeps {
    pub(super) input_schema: Arc<CompiledSchema>,
    pub(super) input_parametrization: ResolvedParametrization,
    pub(super) materialized_relay_specs: HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    pub(super) lookups: HashMap<LookupName, Arc<LookupRuntime>>,
}

#[derive(Debug, Clone)]
pub(super) struct EmitterTaskBuildDeps<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) shutdown_tx: &'a watch::Sender<bool>,
    pub(super) codecs: &'a HashMap<CodecName, Arc<CompiledCodec>>,
    pub(super) endpoint_routes: &'a HashMap<EndpointName, EndpointRoute>,
    pub(super) deps: EmitterTaskDeps,
}

/// The node-owned state a scheduled node's placement replicates, as the domain's plans decided it.
#[derive(Debug, Clone)]
pub(super) enum PlacedNodeState {
    /// A materialized relay's rows, which its snapshots encode with this schema.
    MaterializedRelay(StdArc<arrow_schema::Schema>),
    /// A Kafka ingestor's domain offsets.
    KafkaDomainOffsets,
}

impl PlacedNodeState {
    /// The state the placement of `node` replicates, as the state it declares says. A materialized
    /// relay's snapshots take their schema from the domain's activation plan.
    pub(super) fn of(node: &ExecutionNode, revision: &ExecutionRevision) -> Option<Self> {
        if node.keeps(OwnershipStateComponent::MaterializedRelay) {
            let relay = revision
                .activation
                .relays
                .get(&RelayName::from(&node.identifier))
                .assured("the activation plan holds every relay of the schedule it came from");
            return Some(Self::MaterializedRelay(relay.schema.arrow_schema()));
        }
        if node.keeps(OwnershipStateComponent::KafkaOffsets) {
            return Some(Self::KafkaDomainOffsets);
        }
        None
    }
}

/// Everything a scheduled node's assignment gives it on one cluster node: the replicated states it
/// owns or replicates and the background tasks that maintain them. Reassignment replaces this set
/// for the moved node without touching the rest of the domain.
#[derive(Default)]
pub(super) struct ScheduledNodePlacement {
    pub(super) tasks: BTreeMap<Unit, PlacementTasks>,
    /// The originator of the materialized state of each unit of a materialized relay this node
    /// owns, handed to that unit's state task.
    pub(super) materialized_states: BTreeMap<Unit, MaterializedRelayStateOriginator>,
}

/// The background tasks a scheduled node's assignment runs on one cluster node.
#[derive(Default)]
pub(super) struct PlacementTasks {
    /// The tasks that replicate the node's state or poll its owner for it. A domain's stop waits
    /// for each of them to end, or ends them at once when it is enforced.
    pub(super) replication: Vec<JoinHandle<()>>,
    /// The task that keeps this node's copies of the unit's list of branches and of its branches'
    /// states current, where the node only keeps those copies. It follows the identity the unit had
    /// when it started, so a swap that gives the unit another one in place replaces it. A domain's
    /// stop ends it as it ends `replication`.
    pub(super) branch_copies: Option<JoinHandle<()>>,
    /// The writers of the checkpoints of the node's state. The runtime owns them, so a domain's
    /// stop tells each to make its last write once every task that changes that state has ended,
    /// and waits for it with no limit of its own.
    pub(super) checkpoints: Vec<CheckpointWriter>,
    /// Where the tasks that poll the unit's owner tell a sync that they finished a round.
    pub(super) copies: UnitCopies,
}

impl PlacementTasks {
    /// Ends every task without a last write, as a reassignment that replaces the placement's
    /// runtime does.
    pub(super) async fn abort(self) {
        let Self {
            replication,
            branch_copies,
            checkpoints,
            copies: _,
        } = self;
        for task in replication.into_iter().chain(branch_copies) {
            nervix_primitives::task::consume_budget().await;
            task.abort();
            task.join_after_shutdown("placement").await;
        }
        for writer in checkpoints {
            nervix_primitives::task::consume_budget().await;
            writer.abort().await;
        }
    }
}

pub(super) struct ScheduledNodeTask {
    pub(super) commands: mpsc::Sender<ProcessorNodeCommand>,
    /// The unit's reads, answered beside its lifecycle commands and its data work.
    pub(super) reads: mpsc::Sender<ProcessorUnitRead>,
    /// Whether the unit runs every branch it restores. The channel closes as the task ends.
    pub(super) restore: watch::Receiver<UnitRestore>,
    /// Where the statements that change the unit's state take turns.
    pub(super) change_turn: ChangeTurn,
    /// Where the units that move keys with this one take turns for a place among its commands.
    pub(super) claim_turn: ClaimStepTurn,
    /// What becomes of the unit, for its branches to read.
    pub(super) course: watch::Sender<UnitCourse>,
    /// What the unit knows of its own end and of its state, which it reads where it cannot take a
    /// command.
    pub(super) tenure: watch::Sender<UnitTenure>,
    pub(super) task: JoinHandle<()>,
}

impl ScheduledNodeTask {
    /// Tells the unit's branches what becomes of the unit, before whatever makes it so: they stop,
    /// or their node reads the work they hold, only afterwards.
    pub(super) fn put_on_course(&self, course: UnitCourse) {
        course.publish(&self.course);
    }

    /// Tells the unit that it ends, beside the command that ends it: the command reaches the unit
    /// only after the input it holds, and that input may wait for the move of its partition, whose
    /// next owner this node can install only once the unit has ended. A stop needs no such signal,
    /// because the domain's shutdown reaches the wait of that input itself.
    fn tell_to_end(&self) {
        UnitTenure::leave(&self.tenure);
    }

    /// The course the unit is on.
    pub(super) fn current_course(&self) -> UnitCourse {
        *self.course.borrow()
    }

    /// Whether every branch the unit continues is back, so that the rows it held count on this node.
    pub(super) fn has_its_branches_back(&self) -> bool {
        match *self.restore.borrow() {
            UnitRestore::Pending => false,
            UnitRestore::Finished => true,
        }
    }

    pub(super) async fn abort_and_join(&mut self) {
        self.task.abort();
        (&mut self.task).join_after_shutdown("scheduled node").await;
    }

    /// Asks the task to destroy the unit, as the drop that removes the processor does, and waits
    /// until it has: the task takes no further input, every branch releases what it holds as
    /// done, and the task answers what was released and ends. Only a task that can no longer
    /// answer fails it, and it is aborted then.
    ///
    /// The unit's course says so first. The task answers a drop only once its running steps have
    /// ended, and one of them can wait for a relay to take what a removed branch still sends.
    pub(super) async fn discard(
        mut self,
    ) -> error_stack::Result<entity_drop::DiscardedWorkCounts, ScheduledNodeHandoffError> {
        self.put_on_course(UnitCourse::Dropped);
        self.tell_to_end();
        let (response, receiver) = oneshot::channel();
        if self
            .commands
            .send(ProcessorNodeCommand::Discard { response })
            .await
            .is_err()
        {
            self.abort_and_join().await;
            return Err(Report::new(ScheduledNodeHandoffError::CommandUnavailable));
        }
        let Ok(released) = receiver.await else {
            self.abort_and_join().await;
            return Err(Report::new(ScheduledNodeHandoffError::ResponseDropped));
        };
        match (&mut self.task).await {
            Ok(()) => Ok(released),
            Err(error) => {
                Err(Report::new(ScheduledNodeHandoffError::TaskJoin).attach_printable(error))
            }
        }
    }

    /// Asks the task to hand its branches over and waits until it has: the task stops every branch
    /// it holds, waiting for each until it has handed over, answers with what they hand over, and
    /// ends. A handover is waited for however many branches it takes, because a limit belongs to
    /// one operation, never to a batch of them. Only a task that can no longer answer fails it,
    /// and it is aborted then.
    ///
    /// The unit takes the command only after the batch in its hands, whose partition may be
    /// changing hands together with the unit. So the unit first learns that it leaves.
    pub(super) async fn handoff(
        mut self,
    ) -> error_stack::Result<Vec<ProcessorBranchHandoff>, ScheduledNodeHandoffError> {
        self.tell_to_end();
        let (response, receiver) = oneshot::channel();
        if self
            .commands
            .send(ProcessorNodeCommand::Handoff { response })
            .await
            .is_err()
        {
            self.abort_and_join().await;
            return Err(Report::new(ScheduledNodeHandoffError::CommandUnavailable));
        }
        let Ok(handoffs) = receiver.await else {
            self.abort_and_join().await;
            return Err(Report::new(ScheduledNodeHandoffError::ResponseDropped));
        };
        match (&mut self.task).await {
            Ok(()) => Ok(handoffs),
            Err(error) => {
                Err(Report::new(ScheduledNodeHandoffError::TaskJoin).attach_printable(error))
            }
        }
    }

    pub(super) async fn checkpoint_via(
        commands: &mpsc::Sender<ProcessorNodeCommand>,
        purpose: UnitCheckpointPurpose,
    ) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        let (response, receiver) = oneshot::channel();
        commands
            .send(ProcessorNodeCommand::Checkpoint { purpose, response })
            .await
            .map_err(|_| {
                OwnershipHandoffError::checkpoint(
                    "scheduled node task is unavailable for checkpoint",
                )
            })?;
        receiver.await.map_err(|_| {
            OwnershipHandoffError::checkpoint("scheduled node task dropped its checkpoint response")
        })?
    }

    /// A paused cut that needs only the unit's installed branch list reads it beside the
    /// commands that can be waiting for a move.
    pub(super) async fn backup_lifecycle_via(
        reads: &mpsc::Sender<ProcessorUnitRead>,
    ) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        let (response, receiver) = oneshot::channel();
        reads
            .send(ProcessorUnitRead::BackupLifecycle { response })
            .await
            .map_err(|_| {
                OwnershipHandoffError::checkpoint(
                    "scheduled node task is unavailable for a paused backup",
                )
            })?;
        receiver.await.map_err(|_| {
            OwnershipHandoffError::checkpoint("scheduled node task dropped its lifecycle response")
        })?
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{
        CreateClientKafka, CreateIngestor, FlushPolicy, IngestQuiesceMode, IngestorEntity,
        KafkaConsumerGroupName, KafkaIngestMode, KafkaIngestor, KafkaOffsetMode,
        KafkaTopicIngestor, Model, ParseAsType, ProcessorOutputs, RouteParametrization,
    };
    use nonzero_ext::nonzero;

    use super::*;

    fn kafka_ingestor(name: &str, offset_mode: KafkaOffsetMode) -> Model {
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("events")))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source: IngestorEntity::Kafka(KafkaIngestor::Topic(KafkaTopicIngestor {
                    client: named("kafka"),
                    topic: named("events"),
                    offset_mode,
                    instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                    mode: KafkaIngestMode::NoAck,
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Suspend,
                })),
                codec: named("payload_codec"),
            }),
            timestamp_source: None,
            error_arms: nervix_models::ErrorArms::NONE,
            filter_where: None,
        })
    }

    /// A unit answers a drop only once its running steps have ended, and one of them can wait for a
    /// relay to take what a removed branch still sends. The unit's course ends that wait, so it says
    /// that the unit is dropped by the time the command reaches the unit.
    #[nervix_primitives::test]
    async fn a_drop_puts_its_unit_on_its_course_before_it_commands_the_unit() {
        let (commands, mut commanded) = mpsc::channel(1);
        let (reads, _unread) = mpsc::channel(1);
        let (_restoring, restore) = watch::channel(UnitRestore::Finished);
        let (course, observed) = watch::channel(UnitCourse::RunsOn);
        let task = nervix_primitives::task::spawn(async move {
            let Some(ProcessorNodeCommand::Discard { response }) = commanded.recv().await else {
                panic!("a drop has its unit discard what it holds");
            };
            assert_eq!(UnitCourse::current(&observed), UnitCourse::Dropped);
            response
                .send(entity_drop::DiscardedWorkCounts::default())
                .assured("the drop waits for its unit's answer");
        });
        let unit = ScheduledNodeTask {
            commands,
            reads,
            restore,
            change_turn: ChangeTurn::of_new_task(),
            claim_turn: ClaimStepTurn::default(),
            course,
            tenure: watch::channel(UnitTenure::Stays).0,
            task,
        };
        let released = unit
            .discard()
            .await
            .assured("the unit answers the drop and ends");
        assert_eq!(released, entity_drop::DiscardedWorkCounts::default());
    }

    #[test]
    fn a_placement_replicates_the_state_its_node_plan_keeps() {
        let domain = domain("default");
        let fixture = EntrypointTestDomain {
            relays: &["events", "state"],
            fields: &[("value", ParseAsType::I64)],
            branch_fields: &[],
        };
        let kafka_client = || {
            Model::ClientKafka(CreateClientKafka {
                labels: Default::default(),
                name: named("kafka"),
                mount: None,
                config: Default::default(),
            })
        };
        let mut plans = fixture.plans(
            &domain,
            vec![
                kafka_client(),
                kafka_ingestor("domain_offsets", KafkaOffsetMode::Domain),
                kafka_ingestor(
                    "group_offsets",
                    KafkaOffsetMode::ConsumerGroup {
                        group: named::<KafkaConsumerGroupName>("group"),
                        start_at: nervix_models::IngestStartPosition::Earliest,
                    },
                ),
            ],
        );
        let state_relay = plans
            .scheduled
            .schedule
            .nodes
            .get_mut(&NodeRef::new(ModelKind::Relay, named::<ModelName>("state")))
            .assured("the fixture schedules its state relay");
        let Model::Relay(state_relay) = state_relay.config.as_mut() else {
            panic!("the fixture state node is a relay");
        };
        state_relay.materialized_state =
            Some(nervix_models::MaterializedRelayState::LastByTimestamp);
        let revision = ExecutionRevision::from_scheduled(&plans.scheduled)
            .assured("the fixture schedule produces a complete typed revision");
        let placed = |kind, name: &str| {
            revision
                .nodes
                .get(&NodeRef::new(kind, named::<ModelName>(name)))
                .assured("the fixture schedules each node under test")
        };

        assert!(matches!(
            PlacedNodeState::of(placed(ModelKind::Ingestor, "domain_offsets"), &revision),
            Some(PlacedNodeState::KafkaDomainOffsets)
        ));
        assert!(
            PlacedNodeState::of(placed(ModelKind::Ingestor, "group_offsets"), &revision).is_none()
        );
        assert!(matches!(
            PlacedNodeState::of(placed(ModelKind::Relay, "state"), &revision),
            Some(PlacedNodeState::MaterializedRelay(schema))
                if schema == fixture.relay_schema().arrow_schema()
        ));
        assert!(PlacedNodeState::of(placed(ModelKind::Relay, "events"), &revision).is_none());
        assert!(PlacedNodeState::of(placed(ModelKind::Client, "kafka"), &revision).is_none());
    }
}
