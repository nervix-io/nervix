//! The handle every task on this node carries, and the state it holds.
//!
//! Layer: data plane.
//!
//! - **Owns.** The `Runtime` handle, the single `Arc` of node state behind it, and the weak handle
//!   an owner inside that state keeps instead of a `Runtime`.
//! - **Depends on.** Every subsystem whose state the node holds.
//! - **Must not know.** How any of that state is used; the subsystems own their own behaviour.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::sync::StdWeak;

use super::*;

pub const DEFAULT_TEMP_DIR: &str = "/tmp";

/// Type-erased handle to [`RuntimeInner`].
///
/// Erasing the pointee behind `dyn Any + Send + Sync` proves `RuntimeInner: Send + Sync` once at
/// construction instead of re-traversing its full field graph at every `#[async_trait]` and
/// auto-trait check across the crate.
#[derive(Clone)]
pub(in crate::runtime) struct RuntimeInnerHandle(StdArc<dyn std::any::Any + Send + Sync>);

impl RuntimeInnerHandle {
    pub(in crate::runtime) fn new(inner: RuntimeInner) -> Self {
        let arc = StdArc::new(inner);
        Self(arc)
    }
}

impl std::ops::Deref for RuntimeInnerHandle {
    type Target = RuntimeInner;

    #[inline]
    fn deref(&self) -> &RuntimeInner {
        self.0
            .downcast_ref::<RuntimeInner>()
            .assured("RuntimeInnerHandle always holds RuntimeInner")
    }
}

/// The handle every task, ingestor, emitter, and connector carries. It is one `Arc` over the
/// node's state, so passing the runtime into a spawned task costs a single refcount rather than
/// one per piece of state the node owns. It is the standard `Arc` because an owner the node's state
/// itself holds refers back to it weakly, through a [`WeakRuntime`].
#[derive(Clone)]
pub struct Runtime {
    pub(in crate::runtime) inner: RuntimeInnerHandle,
}

impl Runtime {
    /// A handle to this runtime that does not keep the node's state alive.
    pub(in crate::runtime) fn downgrade(&self) -> WeakRuntime {
        WeakRuntime {
            inner: StdArc::downgrade(&self.inner.0),
        }
    }
}

/// A runtime handle that does not keep the node's state alive. An owner the node's state holds, such
/// as the holdings publication of a partition owner in transition, keeps one instead of a `Runtime`:
/// a strong handle there would be a cycle, and the node's state, its database included, would
/// outlive the node.
pub(in crate::runtime) struct WeakRuntime {
    inner: StdWeak<dyn std::any::Any + Send + Sync>,
}

impl WeakRuntime {
    /// The runtime, unless the node's state has ended.
    pub(in crate::runtime) fn upgrade(&self) -> Option<Runtime> {
        self.inner.upgrade().map(|inner| Runtime {
            inner: RuntimeInnerHandle(inner),
        })
    }
}

/// Everything one Nervix node owns for as long as it runs. These fields are reached only through
/// a `Runtime` handle and therefore hold their values directly. The few that keep an `Arc` of
/// their own have a second owner that outlives the handle's borrow, and each names that owner.
pub(in crate::runtime) struct RuntimeInner {
    pub(in crate::runtime) data_plane: nervix_models::DataPlaneSettings,
    /// How many materialized states this run constructed. Each takes the next number as its
    /// instance.
    pub(in crate::runtime) materialized_state_instances: AtomicU64,
    pub(in crate::runtime) inspection_settings: StateInspectionSettings,
    pub(in crate::runtime) state_memory: state_memory::StateMemoryObservations,
    /// Which account each part of the graphs on this node counts what it holds in.
    pub(in crate::runtime) memory_accounts: MemoryAccounts,
    /// Installed at node startup and shared by each connector that opens an HTTP connection.
    /// Unit-only runtimes without external connectors have no resolver.
    pub(in crate::runtime) dns: Option<DnsResolver>,
    /// Also held by the entity gate's deadline task, which releases an expired lease long after
    /// the call that engaged it returned.
    pub(in crate::runtime) ingestors: Arc<DashMap<DomainNodeUnitRef, IngestorRuntime, RandomState>>,
    /// Also held by the entity gate's deadline task, alongside `ingestors`.
    pub(in crate::runtime) ingestor_quiescence:
        Arc<DashMap<DomainNodeUnitRef, Arc<IngestorQuiesceControl>, RandomState>>,
    pub(in crate::runtime) memory_pressure: MemoryPressurePause,
    /// The retirements the cluster committed the MQTT ingestor instances of each domain owe their
    /// broker sessions, what this node retired or paid of them, and where an instance records its
    /// payment. Schedule application replaces the committed part with each runtime state it
    /// applies, and an instance reads its own once as it starts.
    pub(in crate::runtime) mqtt_session_retirements: super::ingestors::mqtt::MqttSessionRetirements,
    pub(in crate::runtime) ingestor_statuses:
        DashMap<DomainNodeUnitRef, Arc<IngestorStatus>, RandomState>,
    pub(in crate::runtime) ingestor_readiness:
        DashMap<DomainNodeUnitRef, IngestorInstanceReadiness, RandomState>,
    pub(in crate::runtime) emitter_statuses:
        DashMap<DomainNodeUnitRef, Arc<task_status::TaskStatus<EmitterRetryStatus>>, RandomState>,
    pub(in crate::runtime) emitter_readiness:
        DashMap<DomainNodeUnitRef, Arc<AtomicBool>, RandomState>,
    pub(in crate::runtime) emitter_confirmation_waits:
        DashMap<DomainNodeUnitRef, Arc<crate::runtime_drain_count::DrainCount>, RandomState>,
    /// Announces that an emitter task registered or retired its status and confirmation counts, so
    /// a drain registered with a domain's emitters registers with the replacement's.
    pub(in crate::runtime) emitter_registrations: Notify,
    /// One connector instance per named client generation on this node, keyed by the client and
    /// its mounted resource version (or request-place identity) and held open by the emitters and
    /// ingestors leasing it.
    pub(in crate::runtime) shared_clients:
        DashMap<shared_clients::SharedClientKey, shared_clients::SharedClientSlot, RandomState>,
    /// The graph nodes that have asked a shared client for a connection and not yet been given
    /// one, keyed by the waiting node rather than the client it waits on.
    pub(in crate::runtime) pool_waits:
        DashMap<DomainNodeUnitRef, Arc<shared_clients::PoolWaitSlot>, RandomState>,
    pub(in crate::runtime) executions: DashMap<DomainName, DomainExecution, RandomState>,
    /// One table view for each scheduled parametrizer partition on this node, with the registry
    /// present only for a partition this node owns.
    pub(in crate::runtime) parametrizer_partitions:
        parametrizer_partition::InstalledPartitions<DomainNodeUnitRef>,
    /// One parametrizer-wide branch-removal and partition-replacement signal per parametrizer on
    /// this node, shared across every partition service of that parametrizer and every entry-point
    /// route that follows it.
    pub(in crate::runtime) parametrizer_branch_changes: DashMap<
        (DomainName, ParametrizerName),
        Arc<parametrizer_partition::ParametrizerBranchChanges>,
        RandomState,
    >,
    /// A prepared revision keeps the previous epoch's service available until the cluster
    /// activates the revision. Old source tasks can still route records during that interval.
    pub(in crate::runtime) previous_parametrizer_partitions:
        parametrizer_partition::InstalledPartitions<(
            DomainNodeUnitRef,
            nervix_models::PartitionEpochNumber,
        )>,
    /// Unplaced or unacknowledged route input carried across an in-place swap of an ingestor or
    /// reingestor unit, keyed by the route itself rather than by branch.
    pub(in crate::runtime) carried_route_items: DashMap<
        branch_runtime::CarriedRouteKey,
        std::collections::VecDeque<branch_runtime::CarriedRouteItem>,
        RandomState,
    >,
    /// Distinguishes place requests from this node if its entry point is cancelled while waiting.
    pub(in crate::runtime) branch_place_sequence: AtomicU64,
    /// Stable per-domain publication handles retained across execution rebuilds. Data-plane tasks
    /// resolve one handle when they start and keep its cache instead of revisiting `executions`.
    pub(in crate::runtime) domain_routings: domain_execution::DomainRoutings,
    pub(in crate::runtime) message_error_routes:
        DashMap<MessageErrorRouteKey, Arc<MessageErrorRouteRuntime>, RandomState>,
    pub(in crate::runtime) compiled_domain_udfs:
        DashMap<DomainName, CompiledDomainUdfs, RandomState>,
    /// The WASM modules this node compiled for the processors the schedule assigns to it, kept
    /// so that restoring a processor's guests never waits for a compilation.
    pub(in crate::runtime) compiled_wasm_modules:
        DashMap<WasmModuleFile, WasmCompiledBranchProcessor, RandomState>,
    /// Serializes schedule application on this node, and holds which revision it installed and
    /// whether hostnames of that revision still wait for their next owners. Ingestor starts, the end
    /// of an ingestor that ran on for such a hostname and persisted ownership-handoff activation take
    /// the same lock so they observe a schedule that is not half applied.
    pub(in crate::runtime) schedule_application: Mutex<RevisionInstallation>,
    /// The committed schedule each domain's execution runs, as the test-only application paths
    /// record it in place of the control plane.
    #[cfg(test)]
    pub(in crate::runtime) test_installed_schedule: Mutex<crate::registry::InstalledSchedule>,
    pub(in crate::runtime) domain_instantiation_errors: DashMap<DomainName, String, RandomState>,
    pub(in crate::runtime) domains: DashMap<DomainName, RuntimeDomainState, RandomState>,
    /// Lock-free publication of each installed domain's committed lifecycle status, kept in sync
    /// with `domains` by `sync_committed_domains` so recurring data-plane reads observe domain
    /// stops without locking `domains`.
    pub(in crate::runtime) domain_statuses: domain_execution::DomainStatuses,
    /// How many times this node has installed the committed domain states since it started. An
    /// installation advances it only once every domain it inserts, updates or removes is in place,
    /// so a reader woken by the count finds those domains.
    pub(in crate::runtime) domain_status_changed: watch::Sender<u64>,
    /// Advances whenever this node announces an installed execution revision for any domain, so
    /// recurring data-plane reads subscribe to routing changes without locking `domains`.
    pub(in crate::runtime) installed_routing_revisions: watch::Sender<u64>,
    /// Whether this node still admits new work. A terminating node closes it once, and ingestors
    /// and generators observe the change.
    pub(in crate::runtime) local_intake: watch::Sender<LocalIntake>,
    /// Every unit held by the node's local drain, which closes its intake for good.
    pub(in crate::runtime) local_drain_quiesce:
        nervix_primitives::sync::blocking::OnceLock<Vec<nervix_execution::QuiesceEngagement>>,
    /// Whether this node still serves, or saves what it holds to stop, and then which domains go on
    /// elsewhere. Once a stopping node marks it, every domain clock the node holds, or creates
    /// afterwards, reads as stopping.
    pub(in crate::runtime) node_save: watch::Sender<NodeSave>,
    pub(in crate::runtime) in_flight_by_domain:
        DashMap<DomainName, Arc<AckRootTracker>, RandomState>,
    pub(in crate::runtime) in_flight_by_ingestor:
        DashMap<DomainNodeUnitRef, Arc<AckRootTracker>, RandomState>,
    pub(in crate::runtime) generator_activity_by_domain:
        DashMap<DomainName, Arc<crate::runtime_drain_count::DrainCount>, RandomState>,
    /// What this node's teardown of each stopped domain cut, kept until the stop's owner collects
    /// it or the domain starts again.
    pub(in crate::runtime) stop_ledgers:
        DashMap<DomainName, domain_stop::StopLedgerEntry, RandomState>,
    /// Announces every change of `stop_ledgers`, so a node that owes its stop's owner a report
    /// answers as soon as its teardown ended.
    pub(in crate::runtime) stop_ledgers_changed: Notify,
    /// What this node discarded for each domain when it destroyed the entities a revision
    /// dropped, kept until the change's coordinator collects it or the domain's execution ends.
    pub(in crate::runtime) drop_ledgers:
        DashMap<DomainName, entity_drop::DomainDropLedger, RandomState>,
    /// The runtime revisions this run of the node applied, which tell a drop report that is not
    /// applied yet, or that an earlier run applied, from one this run can answer.
    pub(in crate::runtime) applied_runtime_revisions:
        watch::Sender<entity_drop::AppliedRuntimeRevisions>,
    /// The domains in which this node waits for the end of something that has work in hand. No
    /// relay route is installed here before such an end, so a batch that waits for one lets go.
    pub(in crate::runtime) busy_ends: watch::Sender<installation_wait::BusyEnds>,
    /// The signal by which a drop asks every task of one reingestor to destroy itself, created
    /// when its first task starts and taken by the drop.
    pub(in crate::runtime) reingestor_discards: DashMap<
        DomainNodeRef,
        watch::Sender<Option<reingestor::ReingestorDiscardAnswer>>,
        RandomState,
    >,
    pub(in crate::runtime) emitter_buffers:
        DashMap<DomainNodeUnitRef, Arc<EmitterHeldMessages>, RandomState>,
    pub(in crate::runtime) force_flush_by_domain:
        DashMap<DomainName, Arc<DomainForceFlush>, RandomState>,
    pub(in crate::runtime) node_quiesce_counters:
        DashMap<DomainNodeUnitRef, Arc<NodeQuiesceCounters>, RandomState>,
    /// Also held by the entity gate's deadline task, alongside `ingestors`.
    pub(in crate::runtime) entity_gate_holds:
        Arc<DashMap<GateOperation, Arc<EntityGateOperation>, RandomState>>,
    /// Also held by the entity gate deadline task so a failed handoff resumes state timers when
    /// its lease expires.
    pub(in crate::runtime) frozen_ownership_handoff_entities:
        Arc<DashMap<DomainNodeUnitRef, Arc<OwnershipHandoffFreezeState>, RandomState>>,
    /// What this node did that can end a wait for a planned move, counted for whoever waits, here
    /// or on another node: it released a hold of one, or changed `parametrizer_partitions`. Also
    /// held by the entity gate's deadline task, alongside the freezes a release lifts.
    pub(in crate::runtime) handoff_releases: Arc<handoff_releases::HandoffReleases>,
    /// Owns the tasks that finish entity-gate engagements and releases and end each lease, so
    /// teardown can end every lease this node holds once its domains have stopped and wait for
    /// them, rather than leave one to a deadline past the node's stop.
    pub(in crate::runtime) entity_gate_tasks: EntityGateTasks,
    /// Also held by every outstanding `DomainAlterGuard`, which clears its entry on drop.
    pub(in crate::runtime) active_domain_alters: entity_gate::DomainAlterations,
    pub(in crate::runtime) state_identities:
        DashMap<DomainNodeUnitRef, SharedStateAssignment, RandomState>,
    /// Checkpoint histories projected from one admitted Raft state before schedule installation:
    /// for each scheduled unit, that of its committed owner and that of this node's own run of it.
    pub(in crate::runtime) checkpoint_lineages:
        DashMap<DomainNodeUnitRef, state_replication::UnitLineages, RandomState>,
    /// Immutable routes retain the state installed for each replication relationship. Frames and
    /// announcers share those handles with the executing tasks until cold teardown retires them.
    pub(in crate::runtime) state_replication_routing:
        state_replication::routing::StateReplicationRouting,
    /// The endpoint task of every client ingestor this node executes, kept while the ingestor
    /// restarts so its producers stay attached.
    pub(in crate::runtime) client_ingestors:
        DashMap<DomainNodeRef, client_ingestor::ClientIngestorEndpoint, RandomState>,
    /// Volatile consumers and assignments for each client emitter executing on this node.
    pub(in crate::runtime) client_emitters:
        DashMap<DomainNodeRef, Arc<client_emitter::ClientEmitterEndpoint>, RandomState>,
    /// Changes each time a client ingestor or a client emitter starts executing on this node, so
    /// that an open refused because this node did not execute its endpoint learns when it might.
    /// It carries no value: a waiter subscribes, then reads the registries above.
    pub(in crate::runtime) client_endpoint_starts: watch::Sender<()>,
    /// Changes each time an ingestor's unit starts on this node, which it does only after the
    /// revision that plans it was installed. It carries no value: a waiter subscribes, then reads
    /// the registry of ingestors.
    pub(in crate::runtime) ingestor_starts: watch::Sender<()>,
    /// Endpoint definitions and bound source lifetimes share one immutable publication.
    pub(in crate::runtime) endpoint_intake_routes: EndpointIntakeRoutes<EndpointIngestBinding>,
    pub(in crate::runtime) relay_boundary_fanouts: RelayBoundaryFanoutMap,
    pub(in crate::runtime) events: RuntimeEvents,
    /// The test harness keeps another handle to the same injected state and arms it while this
    /// node runs. Normal builds store a zero-sized marker here.
    pub(in crate::runtime) fault_injection: ConfiguredFaultInjection,
    /// Published once during startup. The session service holds the same store.
    pub(in crate::runtime) resource_store: ArcSwapOption<ResourceStore>,
    /// The one copy of each model this node's inference sessions run.
    pub(in crate::runtime) loaded_models: inferencer::LoadedModels,
    /// What the live guests of each WASM processor unit this node runs hold, kept while one of
    /// them lives.
    pub(in crate::runtime) wasm_guests: shared_loads::SharedLoads<
        wasm_processor::WasmGuestUnit,
        StdArc<nervix_wasm::GuestMemoryTally>,
    >,
    /// Published once, when this node has joined its cluster, and never replaced. It carries the
    /// node's identity and incarnation, and every relay boundary built afterwards holds it too.
    pub(in crate::runtime) remote_dispatcher: ArcSwapOption<RemoteDispatcher>,
    /// Also held by the attached `RemoteDispatcher`, which must allocate correlation ids from the
    /// same registry the runtime resolves incoming acknowledgements against.
    pub(in crate::runtime) remote_dispatch: Arc<RemoteDispatchRegistry>,
    /// Where the stop of what this runtime runs stands, published as each step begins. Only a
    /// terminal teardown that outlives its node's shutdown timeout reads it.
    pub(in crate::runtime) stop_step: watch::Sender<RuntimeStopStep>,
    /// Cancels remote acknowledgement watchers once this runtime has drained its domain tasks.
    pub(in crate::runtime) remote_ack_watcher_shutdown: CancellationToken,
    /// Owns acknowledgement progress tasks so none can retain an interconnect after shutdown.
    pub(in crate::runtime) remote_ack_watcher_tasks: TaskTracker,
    /// Owns checkpoint announcement work that outlives the event that scheduled it. Closing it
    /// after domain drain cancels each announcer, including a pending dispatch or retry wait.
    pub(in crate::runtime) state_replication_tasks: state_replication::CheckpointAnnouncementTasks,
    /// Owns the snapshot task of every deduplicator and window branch, which writes what its
    /// branch published last after that branch's task is gone. Closing it after domain drain has
    /// each task write that state, and waiting for it keeps this runtime's storage from being
    /// released under one of them.
    pub(in crate::runtime) state_snapshot_tasks: state_replication::StateSnapshotTasks,
    /// The copy of each branch checkpoint this node installed as a replica, taken when it is
    /// promoted and dropped when its branch lifecycle stops naming the branch.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) passive_runtime_state_snapshots:
        DashMap<RuntimeStatePlacement, CheckpointMetadata, RandomState>,
    /// The slices an ingestor layout handoff projected from this node's units, held in its store
    /// until a newer projection of the same selection replaces them or the unit's state goes.
    pub(in crate::runtime) projected_ingestor_unit_copies:
        DashMap<state_replication::ProjectedIngestorUnitSlice, HeldCopy, RandomState>,
    /// Immutable registry of per-domain publication handles shared by branch tasks and backup.
    pub(in crate::runtime) backup_capture_fences:
        ArcSwap<HashMap<DomainName, Arc<backup_capture_fence::BackupCaptureFence>>>,
    /// The branch lifecycle this node holds for each branch-keyed entity, as its owner or as a
    /// replica, with the catalog of the branch checkpoints it owns for the entity and the owner's
    /// announcements a replica has not acted on yet. The replica task that keeps an entity current
    /// retains its handle, and each owned branch state retains its catalog entry.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) replicated_branch_lifecycles:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedBranchLifecycle>, RandomState>,
    pub(in crate::runtime) prepared_runtime_state_handoffs:
        DashMap<DomainNodeUnitRef, PreparedRuntimeStateHandoff, RandomState>,
    pub(in crate::runtime) activated_runtime_state_handoffs:
        DashMap<DomainNodeUnitRef, ActivatedRuntimeStateHandoff, RandomState>,
    /// The moves the committed state this node applies last records, which decide what each
    /// prepared copy, activation and unit switched here becomes.
    pub(in crate::runtime) recorded_moves: ArcSwap<RecordedMoves>,
    pub(in crate::runtime) prepared_forced_runtime_state_recoveries:
        DashMap<DomainNodeUnitRef, PreparedForcedRuntimeStateRecovery, RandomState>,
    /// Per-unit synchronization between replica confirmations and the copy selection that a
    /// forced takeover will install. Every state of a unit shares its gate.
    pub(in crate::runtime) replica_acknowledgement_gates: ReplicaAcknowledgementGates,
    /// The newest rejected round by leader term and coordinator sequence. The automatic scheduler
    /// prepares one round at a time. A later rejection fences delayed preparations from earlier
    /// rounds, while deletion always compares the exact preparation for a unit.
    pub(in crate::runtime) rejected_forced_recovery_round: watch::Sender<(u64, u64)>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) prepared_runtime_state_snapshots:
        DashMap<RuntimeStatePlacement, PreparedRuntimeStateSnapshot, RandomState>,
    /// The holdings every unit of a branch-keyed entity this node owns publishes while its
    /// parametrizer's partition count changes. Each unit's owner registers its publication when it
    /// starts and withdraws it when it ends; claimants and observers read it. No record path
    /// reaches it.
    pub(in crate::runtime) partition_holdings: super::partition_holdings::PartitionHoldingsRegistry,
    /// The units that a swap running now ends because the cluster took them from this node. The swap
    /// names them, and input reads it that waits in such a unit until its key has moved.
    pub(in crate::runtime) units_taken_away: super::units_taken_away::UnitsTakenAway,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) replicated_deduplicator_states:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedDeduplicatorState>, RandomState>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) replicated_kafka_offset_states:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedKafkaOffsetState>, RandomState>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) replicated_materialized_stream_states:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedMaterializedRelayState>, RandomState>,
    /// The states built from the sealed materialized snapshots of placements that are about to be
    /// built, each published by the placement that takes it. Opening a snapshot is bulk work, so it
    /// happens on a path that can wait, and the synchronous construction of the placement consumes
    /// the result. A state kept here holds its rows and none of the memory they were opened in.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"
        )
    )]
    pub(in crate::runtime) restored_materialized_stream_states:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedMaterializedRelayState>, RandomState>,
    pub(in crate::runtime) relay_state_epochs: DashMap<DomainName, Arc<AtomicU64>, RandomState>,
    /// The units of materialized relays other nodes own that this node's parked `REQUIRED WAIT`
    /// reads wait on, each owner asked once for all of them.
    pub(in crate::runtime) materialized_unit_watches: super::remote_unit_watch::RemoteUnitWatches<
        super::materialized_unit_watch::MaterializedUnitQuestion,
    >,
    /// The holding units of partition transitions other nodes own that this node's claim steps
    /// wait on, each owner asked once for all of them.
    pub(in crate::runtime) partition_holdings_watches: super::remote_unit_watch::RemoteUnitWatches<
        super::partition_holdings::PartitionHoldingsQuestion,
    >,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) replicated_window_processor_states:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedWindowProcessorState>, RandomState>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) replicated_wasm_processor_states:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedWasmProcessorState>, RandomState>,
    /// Published once, when the node's control plane starts draining refused WASM guest-state
    /// lifetimes. Branch tasks read it on the path a refused restore takes.
    pub(in crate::runtime) wasm_state_recovery_requests:
        ArcSwapOption<mpsc::Sender<WasmStateRecoveryRequest>>,
    /// The refused guest-state lifetimes this node has raised and not yet seen answered.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(in crate::runtime) replicated_branch_aggregated_states:
        DashMap<RuntimeStatePlacement, Arc<ReplicatedBranchAggregatedState>, RandomState>,
    pub(in crate::runtime) wasm_runtime: WasmRuntime,
    pub(in crate::runtime) connector_host: super::ConnectorHostSettings,
    /// The pause a listener of this node takes after an accept failed for a reason of its own,
    /// which a connector's listening socket takes too.
    pub(in crate::runtime) listener_accept_retry_delay:
        nervix_models::Setting<nervix_interconnect::AcceptRetryDelay>,
    pub(in crate::runtime) vm_settings: nervix_vm::VmSettings,
    /// The UDF settings every domain's compiled UDFs keep on this node.
    pub(in crate::runtime) udf_settings: nervix_roto::UdfSettings,
    /// The guest-requested branch state resets this node's branch tasks are waiting for. A branch
    /// fences itself and leaves its request here; the control-plane coordinator drains them.
    pub(in crate::runtime) guest_wasm_state_resets: PendingGuestWasmStateResets,
    pub(in crate::runtime) branch_expiration_scan_interval: Duration,
    pub(in crate::runtime) state_store: Option<Arc<RuntimeStateStore>>,
    /// The bounded disk incoming sealed snapshots land on before they are verified and opened.
    pub(in crate::runtime) snapshot_staging: SnapshotStaging,
    pub(in crate::runtime) construction_parameters:
        nervix_primitives::sync::blocking::OnceLock<nervix_models::ClusterParameterRecord>,
    pub(in crate::runtime) outward_tls: nervix_tls::OutwardTlsPolicy,
    pub(in crate::runtime) cluster_parameters: ArcSwap<nervix_models::ClusterParameterValues>,
    /// Announces every installation of the cluster parameters to the tasks whose timing follows
    /// them, such as the checkpoint writers' snapshot interval. Each install raises the count.
    pub(in crate::runtime) cluster_parameter_installs: watch::Sender<u64>,
    /// Announces every change of the state assignment this node published for any unit: a
    /// replaced replica, a new owner or an identity it dropped. Each change raises the count.
    pub(in crate::runtime) state_assignment_publications: watch::Sender<u64>,
    /// Announces every branch lifecycle that becomes readable on this node: one its owner
    /// publishes, a replica installs, a transfer leaves or a replacement's copy stores. A restore
    /// of handed-over branches whose lifecycle had not arrived waits for it.
    pub(in crate::runtime) branch_lifecycle_installs: watch::Sender<u64>,
    /// How often a changed runtime state's newest version reaches its replicas.
    pub(in crate::runtime) state_publication_interval:
        nervix_models::Setting<nervix_models::RuntimeStatePublicationInterval>,
    /// The owners this node told, as a replica, that it cannot take their offers yet.
    pub(in crate::runtime) replica_readiness: super::state_replication::ReplicaReadinessLedger,
    /// How long a graceful stop waits for a task before it reports, once, that the task is still
    /// finishing the work in its hands. It never ends the stop.
    pub(in crate::runtime) stop_report_after:
        nervix_models::Setting<nervix_models::RuntimeStopReportAfter>,
    pub(in crate::runtime) temp_dir: PathBuf,
    /// The node's bounded execution and transient-memory admission. Every variable-size encode,
    /// decode, validation and hash the runtime performs is submitted through it, so none of them
    /// occupies an async worker and none of them allocates before it is charged.
    pub(in crate::runtime) executor: Executor,
    pub(in crate::runtime) metrics: RuntimeMetrics,
}

impl Default for Runtime {
    fn default() -> Self {
        Self::new()
    }
}
