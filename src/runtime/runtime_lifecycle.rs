#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "runtime construction, binding and teardown install or withdraw node-owned \
                  services"
    )
)]

use error_stack::ResultExt as _;
use futures_util::future::join_all;
use nervix_models::StopCuts;

use super::*;

/// One task of a stopping domain, with the entity it runs for.
struct StoppingTask {
    owner: IngestorName,
    task: JoinHandle<()>,
}

/// How a stop of every domain execution on this node ends their parametrized routes and their tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ExecutionsStop {
    /// The save of what the node holds: each domain's routes and tasks end as that domain's stop
    /// asks, so a planned stop finishes the delivery of every branch and the work of every task.
    Save,
    /// Terminal teardown of the executions no save stopped: every parametrized route ends at once,
    /// as an enforced stop ends it. The save already let the work in motion finish, and what a peer
    /// still holds back here is what terminal teardown cuts, so the node never waits for a peer
    /// that is itself stopping. Every task still finishes the work in its hands, as a graceful stop
    /// lets it, until `limit`, the limit of the node's termination, passes: the teardown ends a task
    /// still running then at once. Without a limit, it waits for each task until it has ended.
    TerminalTeardown {
        limit: Option<nervix_primitives::time::Instant>,
    },
}

impl ExecutionsStop {
    /// Whether each emitter of `domain` answers what it still held at its end. The save of the node
    /// reports what it cuts, and so does the teardown of a completed stop. An enforced stop listed
    /// what its emitters held as its teardown began, since it ends them wherever they are.
    fn asks_emitters(self, runtime: &Runtime, domain: &DomainName) -> bool {
        match runtime.stop_teardown(domain) {
            Some(teardown) => !teardown.enforced,
            None => match self {
                Self::Save => true,
                Self::TerminalTeardown { .. } => false,
            },
        }
    }

    fn route_stop(self, runtime: &Runtime, domain: &DomainName) -> RouteStop {
        match self {
            Self::Save => runtime.domain_route_stop(domain),
            Self::TerminalTeardown { .. } => RouteStop::Now,
        }
    }

    /// How the stop waits for each task of `domain`'s execution: as the domain's own stop asks,
    /// within the limit of the node's termination for terminal teardown.
    fn task_stop(self, runtime: &Runtime, domain: &DomainName) -> TaskStopWait {
        self.within_limit(runtime.domain_task_stop(domain))
    }

    /// How the stop waits for a task that holds an outside system's client, an emitter or an
    /// ingestor's source: gracefully, as every stop does, even when the domain's own stop is
    /// enforced, since that stop already told the task to end at once, and within the limit of the
    /// node's termination for terminal teardown.
    fn client_stop(self, runtime: &Runtime) -> TaskStopWait {
        self.within_limit(runtime.graceful_task_stop())
    }

    /// `wait`, bounded by the limit of the node's termination when terminal teardown has one.
    fn within_limit(self, wait: TaskStopWait) -> TaskStopWait {
        let Self::TerminalTeardown { limit: Some(limit) } = self else {
            return wait;
        };
        match wait {
            TaskStopWait::Finish { report_after } => TaskStopWait::FinishWithin {
                report_after,
                limit,
            },
            TaskStopWait::FinishWithin { .. } | TaskStopWait::Now => wait,
        }
    }
}

/// A domain's execution this node took out of service and told to stop, until each of its tasks has
/// ended.
pub(in crate::runtime) struct EndingExecution {
    domain: DomainName,
    execution: DomainExecution,
    ending: ExecutionEnding,
    /// What the domain's graph held as a save told it to stop, without its emitters, which answer
    /// for themselves at their end. Nothing for any other stop.
    cuts: StopCuts,
}

/// What the stop of a domain's execution does with the domain's endpoint routes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ExecutionRoutes {
    /// Withdraws them and ends every lifetime still bound to them.
    Withdraw,
    /// Ends every lifetime still bound to them and leaves them published, for the revision that ends
    /// the domain to take away beside everything else it changes.
    LeaveToRevision,
    /// Keeps them published with the stand-ins on them, for the revision that installs the domain's
    /// next execution to replace: the stop of a rebuild.
    KeepForReplacement,
}

/// How the stop of a domain's execution ends the domain's routes and its emitters.
#[derive(Debug, Clone, Copy)]
struct ExecutionEnding {
    /// The domain's endpoint routes.
    endpoints: ExecutionRoutes,
    /// Every parametrized route of a reingestor.
    parametrized: RouteStop,
    /// Whether each emitter lets an attempt on the wire run to its outcome and answers what it
    /// still held then, because the stop reports what it cuts. Any other stop ends an emitter
    /// wherever it is.
    asks_emitters: bool,
}

impl Runtime {
    pub(crate) fn data_plane_settings(&self) -> nervix_models::DataPlaneSettings {
        self.inner.data_plane
    }

    pub(crate) fn new() -> Self {
        Self::with_persistence(None, nervix_models::StateSnapshotInterval::DEFAULT)
            .verified("the None persistence path has no fallible step")
    }

    /// A runtime without persistence whose admitted work goes through `executor`.
    #[cfg(test)]
    pub(crate) fn with_executor(executor: Executor) -> Self {
        Self::with_environment(
            RuntimeEnvironment::transient(executor),
            RuntimeSettings::default(),
        )
        .verified("the None persistence path has no fallible step")
    }

    /// A runtime without persistence that consults `fault_injection`, so a test can arm the
    /// failures and waits its runtime seams take.
    #[cfg(all(test, feature = "testing"))]
    pub(crate) fn with_fault_injection(fault_injection: ConfiguredFaultInjection) -> Self {
        let environment = RuntimeEnvironment {
            fault_injection,
            ..RuntimeEnvironment::transient(Executor::default())
        };
        Self::with_environment(environment, RuntimeSettings::default())
            .verified("the None persistence path has no fallible step")
    }

    /// A runtime that stages at most `mebibytes` at once and keeps its state in `db`, so a test can
    /// fill the area every staged file shares.
    #[cfg(test)]
    pub(crate) fn with_staging_area(mebibytes: u64, db: Option<Database>) -> Self {
        let mut settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
            .assured("an hour is a valid snapshot interval");
        settings.data_plane =
            nervix_models::DataPlaneSettings::resolve(nervix_models::DataPlaneSettingOverrides {
                snapshot_staging_bytes: Some(
                    mebibytes
                        .checked_mul(1024 * 1024)
                        .assured("a test names a small staging area"),
                ),
                ..Default::default()
            })
            .assured("any positive staging area resolves");
        let environment = RuntimeEnvironment {
            db,
            ..RuntimeEnvironment::transient(Executor::default())
        };
        Self::with_environment(environment, settings).assured("a fresh test database opens")
    }

    pub(in crate::runtime) fn with_persistence(
        db: Option<Database>,
        state_snapshot_interval: Duration,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let environment = RuntimeEnvironment {
            db,
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let settings = RuntimeSettings::resolve(Some(state_snapshot_interval), None)
            .change_context(RuntimePersistenceError::InvalidRuntimeSettings)?;
        Self::with_environment(environment, settings)
    }

    /// A runtime constructed in `environment` with `settings`.
    pub(crate) fn with_environment(
        environment: RuntimeEnvironment,
        settings: RuntimeSettings,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let RuntimeEnvironment {
            executor,
            outward_tls,
            dns,
            db,
            database_failures,
            restore_staging_max_bytes,
            fault_injection,
            temp_dir,
            node_files,
            listener_accept_retry_delay,
        } = environment;
        let state_snapshot_interval = settings.state_snapshot_interval();
        let restore_staging_max_bytes = restore_staging_max_bytes.as_u64();
        let events = RuntimeEvents::new(settings.data_plane.event_capacity().arch_into());
        let (domain_status_changed, _) = watch::channel(0);
        let (installed_routing_revisions, _) = watch::channel(0);
        let state_store = db
            .map(|db| {
                RuntimeStateStore::from_database(
                    db,
                    executor.clone(),
                    restore_staging_max_bytes,
                    database_failures,
                )
            })
            .transpose()?
            .map(Arc::new);
        let replica_acknowledgement_gates = ReplicaAcknowledgementGates::default();
        if let Some(store) = state_store.as_ref() {
            for (request, source_lineage) in store.forced_recovery_acknowledgement_holds()? {
                replica_acknowledgement_gates
                    .restore_acknowledgement_hold(&request, source_lineage);
            }
        }
        let prepared_runtime_state_handoffs = DashMap::default();
        if let Some(store) = state_store.as_ref() {
            let persisted_handoffs = store.handoff_preparations()?;
            for persisted in persisted_handoffs {
                // The preparation keeps references to copies its store holds; this run holds them
                // too while it keeps the preparation.
                let checkpoints = store.hold_prepared_copies(&persisted)?;
                prepared_runtime_state_handoffs.insert(
                    DomainNodeUnitRef::new(
                        DomainNodeRef::node_in(
                            persisted.domain,
                            persisted.kind,
                            persisted.identifier,
                        ),
                        persisted.unit,
                    ),
                    PreparedRuntimeStateHandoff {
                        move_id: persisted.move_id,
                        source: persisted.source,
                        destination: persisted.destination,
                        source_incarnation: persisted.source_incarnation,
                        destination_incarnation: persisted.destination_incarnation,
                        unit: persisted.unit,
                        activation: watch::channel(
                            super::state_replication::OwnershipHandoffActivation::Prepared,
                        )
                        .0,
                        checkpoints,
                    },
                );
            }
        }
        // A copy this node activated before it stopped is still answered for while its move is
        // recorded, and forgotten once the move ends, as one activated by this run is.
        let activated_runtime_state_handoffs = DashMap::default();
        if let Some(store) = state_store.as_ref() {
            for activated in store.handoff_activations()? {
                activated_runtime_state_handoffs.insert(
                    DomainNodeUnitRef::new(
                        DomainNodeRef::node_in(
                            activated.domain,
                            activated.kind,
                            activated.identifier,
                        ),
                        activated.unit,
                    ),
                    super::state_replication::ActivatedRuntimeStateHandoff {
                        move_id: activated.move_id,
                        source: activated.source,
                        destination: activated.destination,
                        source_incarnation: activated.source_incarnation,
                        destination_incarnation: activated.destination_incarnation,
                        unit: activated.unit,
                    },
                );
            }
        }
        let branch_expiration_scan_interval = settings.data_plane.branch_expiration_scan();
        let domain_drain_timeout = nervix_models::DomainDrainTimeout::DEFAULT;
        let entity_gate_deadline =
            <nervix_models::EntityGateDeadline as nervix_models::SettingDefinition>::default_value(
                &(),
            );
        let memory_accounts = MemoryAccounts::of_node(executor.held_memory());
        Ok(Self {
            inner: RuntimeInnerHandle::new(RuntimeInner {
                data_plane: settings.data_plane,
                connector_host: settings.connector_host,
                listener_accept_retry_delay,
                vm_settings: settings.vm,
                udf_settings: settings.udf,
                materialized_state_instances: AtomicU64::new(0),
                inspection_settings: settings.inspection,
                state_memory: super::state_memory::StateMemoryObservations::default(),
                dns,
                ingestors: Arc::new(DashMap::default()),
                ingestor_quiescence: Arc::new(DashMap::default()),
                mqtt_session_retirements: Default::default(),
                memory_pressure: MemoryPressurePause::default(),
                ingestor_statuses: DashMap::default(),
                ingestor_readiness: DashMap::default(),
                emitter_statuses: DashMap::default(),
                emitter_readiness: DashMap::default(),
                shared_clients: DashMap::default(),
                pool_waits: DashMap::default(),
                emitter_confirmation_waits: DashMap::default(),
                emitter_registrations: Notify::new(),
                executions: DashMap::default(),
                parametrizer_partitions: parametrizer_partition::InstalledPartitions::default(),
                parametrizer_branch_changes: DashMap::default(),
                previous_parametrizer_partitions:
                    parametrizer_partition::InstalledPartitions::default(),
                carried_route_items: DashMap::default(),
                branch_place_sequence: AtomicU64::new(1),
                domain_routings: domain_execution::DomainRoutings::default(),
                message_error_routes: DashMap::default(),
                compiled_domain_udfs: DashMap::default(),
                compiled_wasm_modules: DashMap::default(),
                schedule_application: Mutex::new(RevisionInstallation::default()),
                #[cfg(test)]
                test_installed_schedule: Mutex::new(crate::registry::InstalledSchedule::default()),
                domain_instantiation_errors: DashMap::default(),
                domains: DashMap::default(),
                domain_statuses: domain_execution::DomainStatuses::default(),
                domain_status_changed,
                installed_routing_revisions,
                local_intake: watch::channel(LocalIntake::Open).0,
                local_drain_quiesce: nervix_primitives::sync::blocking::OnceLock::new(),
                node_save: watch::channel(NodeSave::Serving).0,
                in_flight_by_domain: DashMap::default(),
                in_flight_by_ingestor: DashMap::default(),
                generator_activity_by_domain: DashMap::default(),
                stop_ledgers: DashMap::default(),
                stop_ledgers_changed: Notify::new(),
                drop_ledgers: DashMap::default(),
                reingestor_discards: DashMap::default(),
                busy_ends: watch::channel(installation_wait::BusyEnds::default()).0,
                applied_runtime_revisions: watch::channel(
                    entity_drop::AppliedRuntimeRevisions::default(),
                )
                .0,
                emitter_buffers: DashMap::default(),
                force_flush_by_domain: DashMap::default(),
                node_quiesce_counters: DashMap::default(),
                entity_gate_holds: Arc::new(DashMap::default()),
                frozen_ownership_handoff_entities: Arc::new(DashMap::default()),
                handoff_releases: Arc::default(),
                entity_gate_tasks: EntityGateTasks::default(),
                active_domain_alters: Default::default(),
                state_identities: DashMap::default(),
                checkpoint_lineages: DashMap::default(),
                state_replication_routing: Default::default(),
                client_ingestors: DashMap::default(),
                client_emitters: DashMap::default(),
                client_endpoint_starts: watch::channel(()).0,
                ingestor_starts: watch::channel(()).0,
                endpoint_intake_routes: EndpointIntakeRoutes::default(),
                relay_boundary_fanouts: DashMap::default(),
                events,
                fault_injection,
                resource_store: ArcSwapOption::empty(),
                loaded_models: inferencer::LoadedModels::new(executor.held_memory()),
                wasm_guests: shared_loads::SharedLoads::default(),
                remote_dispatcher: ArcSwapOption::empty(),
                remote_dispatch: Arc::new(RemoteDispatchRegistry::new(
                    settings.data_plane.delivery_capacity().arch_into(),
                )),
                stop_step: watch::channel(RuntimeStopStep::NotStopping).0,
                remote_ack_watcher_shutdown: CancellationToken::new(),
                remote_ack_watcher_tasks: TaskTracker::new(),
                state_replication_tasks: Default::default(),
                state_snapshot_tasks: Default::default(),
                passive_runtime_state_snapshots: DashMap::default(),
                backup_capture_fences: ArcSwap::from_pointee(HashMap::default()),
                replicated_branch_lifecycles: DashMap::default(),
                prepared_runtime_state_handoffs,
                activated_runtime_state_handoffs,
                recorded_moves: ArcSwap::from_pointee(RecordedMoves::default()),
                prepared_forced_runtime_state_recoveries: DashMap::default(),
                replica_acknowledgement_gates,
                rejected_forced_recovery_round: watch::channel((0, 0)).0,
                prepared_runtime_state_snapshots: DashMap::default(),
                projected_ingestor_unit_copies: DashMap::default(),
                partition_holdings: Default::default(),
                units_taken_away: Default::default(),
                replicated_deduplicator_states: DashMap::default(),
                replicated_kafka_offset_states: DashMap::default(),
                replicated_materialized_stream_states: DashMap::default(),
                restored_materialized_stream_states: DashMap::default(),
                relay_state_epochs: DashMap::default(),
                materialized_unit_watches: Default::default(),
                partition_holdings_watches: Default::default(),
                replicated_window_processor_states: DashMap::default(),
                replicated_wasm_processor_states: DashMap::default(),
                wasm_state_recovery_requests: ArcSwapOption::empty(),
                replicated_branch_aggregated_states: DashMap::default(),
                wasm_runtime: WasmRuntime::new(WasmRuntimeConfig {
                    engine: settings.wasm_engine,
                    optimize: settings.data_plane.wasm_optimize(),
                    epoch_tick_interval: settings.data_plane.wasm_epoch_tick_interval(),
                    epoch_deadline_ticks: settings.data_plane.wasm_epoch_deadline_ticks(),
                    max_guest_buffer_bytes: settings
                        .data_plane
                        .wasm_guest_buffer_bytes()
                        .arch_into(),
                })
                .change_context(RuntimePersistenceError::ConfigureWasmEngine)?,
                guest_wasm_state_resets: PendingGuestWasmStateResets::default(),
                branch_expiration_scan_interval,
                state_store,
                snapshot_staging: SnapshotStaging::new_for_node(
                    temp_dir.join("snapshot-staging"),
                    executor.clone(),
                    SnapshotStagingLimits {
                        staging_bytes: settings.data_plane.snapshot_staging_bytes(),
                    },
                    node_files,
                ),
                construction_parameters: nervix_primitives::sync::blocking::OnceLock::new(),
                outward_tls,
                cluster_parameters: nervix_primitives::publication::ArcSwap::from_pointee(
                    nervix_models::ClusterParameterValues::resolve(
                        nervix_models::ClusterParameterSeedValues {
                            state_snapshot_interval: Some(state_snapshot_interval),
                            domain_drain_timeout: Some(domain_drain_timeout),
                            entity_gate_deadline: Some(entity_gate_deadline),
                            ..Default::default()
                        },
                    )
                    .assured("runtime bootstrap inputs have positive durations"),
                ),
                cluster_parameter_installs: watch::Sender::new(0),
                state_assignment_publications: watch::Sender::new(0),
                branch_lifecycle_installs: watch::Sender::new(0),
                state_publication_interval: settings.data_plane.state_publication_interval,
                replica_readiness: Default::default(),
                stop_report_after: settings.data_plane.stop_report_after,
                temp_dir,
                metrics: RuntimeMetrics::counting_in(memory_accounts.clone()),
                memory_accounts,
                executor,
            }),
        })
    }

    pub(crate) fn metrics(&self) -> RuntimeMetrics {
        self.inner.metrics.clone()
    }

    /// The node's bounded execution and transient-memory admission.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running tasks borrow retained node services or await their selected \
                      acknowledgement root"
        )
    )]
    pub(crate) fn executor(&self) -> &Executor {
        &self.inner.executor
    }

    /// The node's staging area, whose room every file the node assembles or receives shares.
    pub(crate) fn snapshot_staging(&self) -> &SnapshotStaging {
        &self.inner.snapshot_staging
    }

    pub(crate) fn dns(&self) -> Option<&DnsResolver> {
        self.inner.dns.as_ref()
    }

    /// The directory connectors stage local files in before they publish them.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running tasks borrow retained node services or await their selected \
                      acknowledgement root"
        )
    )]
    pub(in crate::runtime) fn temp_dir(&self) -> &Path {
        self.inner.temp_dir.as_path()
    }

    /// The node's runtime event bus. Connectors report transient failures here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running tasks borrow retained node services or await their selected \
                      acknowledgement root"
        )
    )]
    pub(in crate::runtime) fn events(&self) -> &RuntimeEvents {
        &self.inner.events
    }

    pub(crate) fn domain_drain_timeout(&self) -> Duration {
        self.cluster_parameters().domain_drain_timeout()
    }

    /// How a graceful stop waits for a task it stops: until the task has finished the work in its
    /// hands and ended, reporting a stop still under way after the node's stop report threshold.
    pub(super) fn graceful_task_stop(&self) -> super::entity_gate::TaskStopWait {
        super::entity_gate::TaskStopWait::Finish {
            report_after: *self.inner.stop_report_after.value(),
        }
    }

    /// How the teardown of `domain`'s execution waits for each task it stops: at once when an
    /// enforced stop tears the domain down, and gracefully for every other teardown.
    pub(super) fn domain_task_stop(&self, domain: &DomainName) -> super::entity_gate::TaskStopWait {
        match self.stop_teardown(domain) {
            Some(teardown) if teardown.enforced => super::entity_gate::TaskStopWait::Now,
            Some(_) | None => self.graceful_task_stop(),
        }
    }

    /// When the emitters of a domain execution that stops now finish their emitters: the domain drain
    /// timeout from now, the same bound a stop command gives an emitter.
    pub(in crate::runtime) fn emitter_finish_deadline(&self) -> Instant {
        Instant::now()
            .checked_add(self.domain_drain_timeout())
            .assured(
                "the domain drain timeout is the sixty-second default or a scenario's own short \
                 drain, which end within the monotonic clock's range",
            )
    }

    pub(crate) fn set_construction_parameters(
        &self,
        record: nervix_models::ClusterParameterRecord,
    ) {
        self.inner
            .construction_parameters
            .set(record)
            .assured("construction parameters are assigned once before runtime admission");
    }

    pub(crate) fn construction_parameters(&self) -> Option<&nervix_models::ClusterParameterRecord> {
        self.inner.construction_parameters.get()
    }

    pub(crate) fn outward_tls(&self) -> &nervix_tls::OutwardTlsPolicy {
        &self.inner.outward_tls
    }

    pub(crate) fn cluster_parameters(&self) -> nervix_models::ClusterParameterValues {
        **self.inner.cluster_parameters.load()
    }

    pub(crate) fn install_cluster_parameters(&self, values: nervix_models::ClusterParameterValues) {
        self.inner
            .remote_dispatch
            .install_timing(nervix_models::RemoteAckTiming::from_parameters(&values));
        if let Some(store) = self.inner.resource_store.load_full() {
            store.install_limits(crate::resource::ResourceStoreLimits {
                max_archive_bytes: values.resource_max_archive_bytes(),
                max_extracted_bytes: values.resource_max_extracted_bytes(),
                max_file_count: values.resource_max_file_count(),
            });
        }
        self.inner
            .outward_tls
            .install(values.tls_cipher_suites(), values.tls_key_exchange_groups());
        self.inner.cluster_parameters.store(StdArc::new(values));
        self.inner
            .cluster_parameter_installs
            .send_modify(|installs| {
                *installs = installs
                    .checked_add(1)
                    .assured("a node installs fewer than 2^64 cluster parameter records");
            });
    }

    /// The announcements of every installation of the cluster parameters. A waiter subscribes
    /// before it reads what the parameters hold for it.
    pub(in crate::runtime) fn cluster_parameter_installs(&self) -> watch::Receiver<u64> {
        self.inner.cluster_parameter_installs.subscribe()
    }

    pub(crate) fn entity_gate_deadline(&self) -> Duration {
        self.cluster_parameters().entity_gate_deadline()
    }

    /// The fault controls a coordinator consults with control-plane identities this runtime does
    /// not know, such as the durable execution that owns a domain's mutation.
    pub(crate) fn fault_injection(&self) -> &ConfiguredFaultInjection {
        &self.inner.fault_injection
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_failed_entity_gate_engagement(&self, domain: &DomainName) -> bool {
        self.inner
            .fault_injection
            .take_failed_entity_gate_engagement(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_handoff_engagement_transport_failure(&self, domain: &DomainName) -> bool {
        self.inner
            .fault_injection
            .take_handoff_engagement_transport_failure(domain)
    }

    pub(crate) fn take_wasm_reset_publication_authority_loss(&self, domain: &DomainName) -> bool {
        self.inner
            .fault_injection
            .take_wasm_reset_publication_authority_loss(domain)
    }

    pub(crate) fn wasm_reset_publication_failure_is_enabled(&self, domain: &DomainName) -> bool {
        self.inner
            .fault_injection
            .wasm_reset_publication_failure_is_enabled(domain)
    }

    pub(crate) fn deliver_wasm_reset_publication_failure(&self, domain: &DomainName) {
        self.inner
            .fault_injection
            .deliver_wasm_reset_publication_failure(domain);
    }

    #[cfg(feature = "testing")]
    pub(crate) fn loses_handoff_gate_engagement(
        &self,
        coordinator: &ClusterNodeName,
        participant: &ClusterNodeName,
    ) -> bool {
        self.inner
            .fault_injection
            .loses_handoff_gate_engagement(coordinator, participant)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_armed_schedule_publication_fault(&self, domain: &DomainName) -> bool {
        self.inner
            .fault_injection
            .take_armed_schedule_publication_fault(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_wasm_reset_readiness_publication_failure(
        &self,
        domain: &DomainName,
    ) -> bool {
        self.inner
            .fault_injection
            .take_wasm_reset_readiness_publication_failure(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_armed_transaction_binding_drop(&self, node_id: &ClusterNodeName) -> bool {
        self.inner
            .fault_injection
            .take_armed_transaction_binding_drop(node_id)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_shutdown_cordon_release_delay(
        &self,
        stopping_node: &ClusterNodeName,
    ) -> Option<Duration> {
        self.inner
            .fault_injection
            .take_shutdown_cordon_release_delay(stopping_node)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_transaction_cleanup_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
    ) {
        self.inner
            .fault_injection
            .pause_transaction_cleanup_if_armed(node, domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_standalone_transaction_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        boundary: crate::fault_injection::StandaloneTransactionBoundary,
    ) {
        self.inner
            .fault_injection
            .pause_standalone_transaction_if_armed(node, domain, boundary)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_start_placement_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        boundary: crate::fault_injection::StartPlacementBoundary,
    ) {
        self.inner
            .fault_injection
            .pause_start_placement_if_armed(node, domain, boundary)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_domain_resume_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        boundary: crate::fault_injection::DomainResumeBoundary,
    ) {
        self.inner
            .fault_injection
            .pause_domain_resume_if_armed(node, domain, boundary)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_transaction_commit_after_progress_if_armed(
        &self,
        node_id: &ClusterNodeName,
        domain: &DomainName,
        completed_statements: usize,
    ) {
        self.inner
            .fault_injection
            .pause_transaction_commit_after_progress_if_armed(node_id, domain, completed_statements)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_explicit_commit_failure_if_armed(
        &self,
        node: &ClusterNodeName,
        transaction_id: &str,
    ) {
        self.inner
            .fault_injection
            .pause_explicit_commit_failure_if_armed(node, transaction_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_command_admission_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_command_admission_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn observe_client_inspection_admission<F: Future>(
        &self,
        domain: &DomainName,
        future: F,
    ) -> F::Output {
        self.inner
            .fault_injection
            .observe_client_inspection_admission(domain, future)
            .await
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_restore_step_if_armed(
        &self,
        node_id: &ClusterNodeName,
        step: &nervix_models::RestoreStep,
    ) {
        self.inner
            .fault_injection
            .pause_restore_step_if_armed(node_id, step)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_backup_download_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_backup_download_if_armed(node_id)
            .await;
    }

    /// After how many entries a test interrupts the next stream of a branch lifecycle or Kafka
    /// offset section of `entity` that a backup of `domain` writes, once. A product build never
    /// interrupts one.
    pub(crate) fn native_metadata_capture_interruption(
        &self,
        domain: &DomainName,
        entity: &ModelName,
    ) -> Option<u64> {
        self.inner
            .fault_injection
            .native_metadata_capture_interruption(domain, entity)
    }

    /// A stream of `entity`'s section fired its interruption or wrote the whole section, which
    /// spends the interruption; see [`Self::native_metadata_capture_interruption`].
    pub(crate) fn native_metadata_capture_streamed(&self, domain: &DomainName, entity: &ModelName) {
        self.inner
            .fault_injection
            .native_metadata_capture_streamed(domain, entity);
    }

    /// After how many chunks a test interrupts the next guest save of `entity` in `domain`.
    pub(crate) fn guest_save_capture_interruption(
        &self,
        domain: &DomainName,
        entity: &ModelName,
    ) -> Option<u64> {
        self.inner
            .fault_injection
            .guest_save_capture_interruption(domain, entity)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_backup_cut_if_armed(
        &self,
        domain: &DomainName,
        boundary: crate::fault_injection::BackupCutBoundary,
    ) {
        self.inner
            .fault_injection
            .pause_backup_cut_if_armed(domain, boundary)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_backup_copy_if_armed(
        &self,
        domain: &DomainName,
        owner: &ClusterNodeName,
        boundary: crate::fault_injection::BackupCopyBoundary,
    ) {
        self.inner
            .fault_injection
            .pause_backup_copy_if_armed(domain, owner, boundary)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_backup_cut_application_if_armed(
        &self,
        domains: &std::collections::BTreeMap<DomainName, nervix_models::DomainState>,
    ) {
        self.inner
            .fault_injection
            .pause_backup_cut_application_if_armed(domains)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_restore_branch_state_conversion_if_armed(&self, domain: &DomainName) {
        self.inner
            .fault_injection
            .pause_restore_branch_state_conversion_if_armed(domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_restore_state_publication_if_armed(
        &self,
        domain: &DomainName,
        coordinator: &ClusterNodeName,
    ) {
        self.inner
            .fault_injection
            .pause_restore_state_publication_if_armed(domain, coordinator)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) fn mark_restore_state_publication_refused(
        &self,
        domain: &DomainName,
        coordinator: &ClusterNodeName,
    ) {
        self.inner
            .fault_injection
            .mark_restore_state_publication_refused(domain, coordinator);
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_runtime_installation_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_runtime_installation_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_runtime_installation_refusal(&self, node_id: &ClusterNodeName) -> bool {
        self.inner
            .fault_injection
            .take_runtime_installation_refusal(node_id)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_runtime_preparation_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_runtime_preparation_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_runtime_activation_if_armed(
        &self,
        node_id: &ClusterNodeName,
        domains: &std::collections::BTreeMap<DomainName, nervix_models::DomainState>,
    ) {
        self.inner
            .fault_injection
            .pause_runtime_activation_if_armed(node_id, domains)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_runtime_readiness_if_armed(
        &self,
        node_id: &ClusterNodeName,
        domains: &std::collections::BTreeMap<DomainName, nervix_models::DomainState>,
    ) {
        self.inner
            .fault_injection
            .pause_runtime_readiness_if_armed(node_id, domains)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_command_reference_lookup_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_command_reference_lookup_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_armed_resource_installation_failure(
        &self,
        node_id: &ClusterNodeName,
    ) -> bool {
        self.inner
            .fault_injection
            .take_armed_resource_installation_failure(node_id)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_command_response_delivery_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_command_response_delivery_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_command_after_durable_admission_if_armed(
        &self,
        node_id: &ClusterNodeName,
    ) {
        self.inner
            .fault_injection
            .pause_command_after_durable_admission_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_command_finalization_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_command_finalization_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_relocation_publication_if_armed(&self, domain: &DomainName) {
        self.inner
            .fault_injection
            .pause_relocation_publication_if_armed(domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_relocation_commit_refusal(
        &self,
        domain: &DomainName,
    ) -> Option<crate::fault_injection::relocation_commit::RelocationCommitFailure> {
        self.inner
            .fault_injection
            .take_relocation_commit_refusal(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_move_end_refusal(&self, domain: &DomainName) -> bool {
        self.inner.fault_injection.take_move_end_refusal(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_model_publication_refusal(
        &self,
        domain: &DomainName,
    ) -> Option<crate::fault_injection::ModelPublicationRefusalKind> {
        self.inner
            .fault_injection
            .take_model_publication_refusal(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_model_pause_release_refusal(
        &self,
        domain: &DomainName,
    ) -> Option<crate::fault_injection::ModelPublicationRefusalKind> {
        self.inner
            .fault_injection
            .take_model_pause_release_refusal(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_resource_installation_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_resource_installation_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) fn resource_source_discovery_is_deferred(&self, node: &ClusterNodeName) -> bool {
        self.inner
            .fault_injection
            .resource_source_discovery_is_deferred(node)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_ownership_handoff_after_preparation_if_armed(
        &self,
        domain: &DomainName,
    ) {
        self.inner
            .fault_injection
            .pause_ownership_handoff_after_preparation_if_armed(domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_ownership_handoff_prepare_response_if_armed(
        &self,
        domain: &DomainName,
    ) {
        self.inner
            .fault_injection
            .pause_ownership_handoff_prepare_response_if_armed(domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_ownership_handoff_commit_if_armed(&self, domain: &DomainName) {
        self.inner
            .fault_injection
            .pause_ownership_handoff_commit_if_armed(domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_ownership_handoff_activation_if_armed(&self, domain: &DomainName) {
        self.inner
            .fault_injection
            .pause_ownership_handoff_activation_if_armed(domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_graceful_drain_if_armed(&self, node_id: &ClusterNodeName) {
        self.inner
            .fault_injection
            .pause_graceful_drain_if_armed(node_id)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) fn scheduler_mode(&self) -> crate::registry::SchedulerMode {
        self.inner.fault_injection.scheduler_mode()
    }

    #[cfg(feature = "testing")]
    pub(crate) fn subscribe_leadership_transfers(
        &self,
    ) -> broadcast::Receiver<crate::fault_injection::LeadershipTransferRequest> {
        self.inner.fault_injection.subscribe_leadership_transfers()
    }

    pub(crate) fn subscribe_events(&self) -> broadcast::Receiver<RuntimeEvent> {
        self.inner.events.subscribe()
    }

    pub(crate) fn report_error(&self, message: impl Into<String>) {
        self.inner.events.report_error(message);
    }

    /// Stops `execution` and waits for its tasks. Every emitter task the stop ends finishes its
    /// emitter by `emitter_finish_deadline`, which it learns before the shutdown is signalled, and
    /// every parametrized route of a reingestor ends as the domain's stop asks.
    pub(in crate::runtime) async fn stop_domain_execution(
        &self,
        domain: &DomainName,
        execution: DomainExecution,
        emitter_finish_deadline: Instant,
    ) {
        self.stop_domain_execution_with_routes(
            domain,
            execution,
            emitter_finish_deadline,
            ExecutionRoutes::Withdraw,
        )
        .await;
    }

    /// Stops `execution` as [`Self::stop_domain_execution`] does, doing with the domain's endpoint
    /// routes as `routes` says.
    pub(in crate::runtime) async fn stop_domain_execution_with_routes(
        &self,
        domain: &DomainName,
        execution: DomainExecution,
        emitter_finish_deadline: Instant,
        routes: ExecutionRoutes,
    ) {
        // No later route of the domain comes here before its tasks ended, so a batch that waits for
        // one lets go of its rows.
        let _waiting = self.wait_for_busy_end(domain);
        let route_stop = self.domain_route_stop(domain);
        let wait = self.domain_task_stop(domain);
        let completed_stop = self
            .stop_teardown(domain)
            .is_some_and(|teardown| !teardown.enforced);
        let ending = ExecutionEnding {
            endpoints: routes,
            parametrized: route_stop,
            asks_emitters: completed_stop,
        };
        self.tell_execution_to_stop(domain, &execution, emitter_finish_deadline, ending);
        // The ledger of the stop that ended the domain, if any, takes what the emitters answer.
        self.finish_stopping_execution(domain, execution, ending, wait, self.graceful_task_stop())
            .await;
    }

    /// Tells every task of `execution` to stop, its emitters by `emitter_finish_deadline` and as
    /// `ending` asks. The domain's relays take nothing more on this node from then on. It waits for
    /// nothing: [`Self::finish_stopping_execution`] does.
    fn tell_execution_to_stop(
        &self,
        domain: &DomainName,
        execution: &DomainExecution,
        emitter_finish_deadline: Instant,
        ending: ExecutionEnding,
    ) {
        // An enforced stop gives its emitters no time to finish, and leaves the last snapshot of
        // every branch state as it was.
        let enforced = self
            .stop_teardown(domain)
            .is_some_and(|teardown| teardown.enforced);
        let emitter_finish_deadline = if enforced {
            Instant::now()
        } else {
            emitter_finish_deadline
        };
        if enforced {
            self.inner.state_snapshot_tasks.abandon_last_writes(domain);
        }
        match ending.endpoints {
            ExecutionRoutes::Withdraw => {
                self.inner.endpoint_intake_routes.withdraw_domain(domain);
            }
            ExecutionRoutes::LeaveToRevision => {
                self.inner.endpoint_intake_routes.end_domain(domain);
            }
            ExecutionRoutes::KeepForReplacement => {}
        }
        if ending.asks_emitters {
            // Before any of them learns its deadline: an attempt the deadline ends fails no record.
            execution.keep_emitter_failures();
            execution.freeze_reingestor_required_waits();
        }
        for emitter_task in execution.emitter_tasks.values() {
            emitter_task.finish_by(emitter_finish_deadline);
            if ending.asks_emitters {
                emitter_task.cut_report.ask();
            }
        }
        // The domain's relays take nothing more on this node before any reader learns of the stop.
        // Each reader takes what it was handed before it ends, so a row that a relay took reaches
        // every reader here, the task that keeps the relay's materialized state among them. What a
        // task still makes as it ends is refused, unless its relay's owner runs elsewhere.
        for services in execution.routing.relay_services.values() {
            services.stop_taking();
        }
        execution.shutdown.send_replace(true);
        // The domain's plan has left this node, so no route can ask the owner of a branch's
        // partition any more. A route that waits for one holds up the tasks that feed it, so a
        // reingestor's routes learn of their stop before any task is waited for.
        for route in execution.parametrized_entrypoints.values().flatten() {
            route.begin_stop(ending.parametrized);
        }
    }

    /// Waits until every task of `execution`, which was told to stop, has ended, and writes its last
    /// snapshots. Its routes and emitters end as `ending` asks, every emitter is waited for as
    /// `client_wait` asks and every other task as `wait` asks: the operation that tears the domain
    /// down decides them all. An enforced stop ends the internal tasks at once; every other teardown
    /// waits for each task to finish the work in its hands, with no limit of its own, within the
    /// limit of the whole operation when it has one.
    ///
    /// Answers what the domain's emitters still held at their end, when `ending` asked them, which
    /// the ledger of the stop that ended the domain takes too.
    async fn finish_stopping_execution(
        &self,
        domain: &DomainName,
        execution: DomainExecution,
        ending: ExecutionEnding,
        wait: TaskStopWait,
        client_wait: TaskStopWait,
    ) -> StopCuts {
        let relays = &execution.routing.relay_services;
        for (owned, task) in execution.relay_state_tasks {
            nervix_primitives::task::consume_budget().await;
            if let Err(reason) = task.stop(wait).await {
                warn!(
                    domain = domain.as_str(),
                    relay = owned.relay.as_str(),
                    unit = ?owned.unit,
                    reason = %format_args!("{reason:#}"),
                    "relay state task did not stop cleanly"
                );
            }
        }
        for (entity, node_task) in execution.node_tasks {
            Self::await_shutdown_task(
                node_task.task,
                wait,
                domain,
                Some(&IngestorName::from(&entity.node.identifier)),
                "scheduled node",
            )
            .await;
        }
        // An emitter holds its outside system's client. An enforced stop already told it to end at
        // once, its finish deadline passed and its publish on the wire cut, so the task ends
        // promptly on its own and closes its client: it is waited for, never ended before that,
        // unless the limit of the whole operation, such as the node's termination, passes first.
        // The units of one emitter answer for themselves, and the emitter has one count of each
        // kind.
        let mut held_by_emitters = StopCuts::default();
        for (entity, emitter_task) in execution.emitter_tasks {
            Self::await_shutdown_task(
                emitter_task.task,
                client_wait,
                domain,
                Some(&IngestorName::from(&entity.node.identifier)),
                "scheduled emitter",
            )
            .await;
            if let Some(cut) = emitter_task.cut_report.answered() {
                cut.list(&entity.node, &mut held_by_emitters);
            }
        }
        // A generator reads its source relay from the node that owns it, and generators and
        // reingestors publish to the node that owns their output relay, so a peer that stops with
        // this node holds all of them up at the same moment. Neither kind owns state the node
        // persists or replicates, so the waits of one kind run together, and the kind costs the
        // domain its slowest task once however many of its tasks wait on such a peer. The kinds
        // around them persist or replicate state they own, or drain an emitter, as they stop, and
        // are waited for in turn.
        let mut generators = Vec::with_capacity(execution.generator_tasks.len());
        for (entity, task) in execution.generator_tasks {
            generators.push(StoppingTask {
                owner: IngestorName::from(&entity.node.identifier),
                task: task.into_task(),
            });
        }
        Self::await_shutdown_tasks_together(generators, wait, domain, "generator").await;
        let mut reingestors = Vec::new();
        for (entity, tasks) in execution.reingestor_tasks {
            for task in tasks {
                reingestors.push(StoppingTask {
                    owner: IngestorName::from(&entity.identifier),
                    task: task.into_task(),
                });
            }
        }
        Self::await_shutdown_tasks_together(reingestors, wait, domain, "reingestor").await;
        // The routes of a reingestor end after the tasks that feed them, and before the partitions
        // whose tables tell them which branches live. They have no limit of their own: each
        // finishes the delivery of every branch, or ends them at once when the stop is enforced.
        for (identifier, runtimes) in execution.parametrized_entrypoints {
            for runtime in runtimes {
                nervix_primitives::task::consume_budget().await;
                runtime.stop(ending.parametrized).await;
                info!(
                    domain = domain.as_str(),
                    entrypoint = identifier.as_str(),
                    "stopped parametrized entrypoint runtime"
                );
            }
        }
        let carried_reason = if ending.parametrized == RouteStop::Now {
            branch_runtime::ENFORCED_ROUTE_STOP
        } else {
            branch_runtime::UNNAMED_BRANCH_AT_ROUTE_STOP
        };
        self.clear_carried_route_items_for_domain(domain, carried_reason);
        let mut checkpoint_writers = Vec::new();
        for (entity, tasks) in execution.placement_tasks {
            let PlacementTasks {
                replication,
                branch_copies,
                checkpoints,
                copies: _,
            } = tasks;
            for task in replication.into_iter().chain(branch_copies) {
                Self::await_shutdown_task(
                    task,
                    wait,
                    domain,
                    Some(&IngestorName::from(&entity.node.identifier)),
                    "scheduled node placement",
                )
                .await;
            }
            checkpoint_writers.extend(checkpoints);
        }
        for task in execution.tasks {
            Self::await_shutdown_task(task, wait, domain, None, "domain execution").await;
        }
        let cut_in_error_routes = self.stop_message_error_routes_for_domain(domain).await;
        if ending.asks_emitters {
            held_by_emitters.extend(cut_in_error_routes.list());
        }
        // What the domain's relays took goes to its readers on other nodes too, before the relays
        // end.
        Self::finish_relay_deliveries(domain, relays, wait).await;
        // The partition's maintenance task retains the runtime for periodic expiry and
        // replication. End it with this execution, then write its last activity order before
        // the domain waits for final checkpoint writes. Otherwise it can keep a stopped node's
        // database open after every scheduled task has returned.
        self.stop_parametrizer_partition_services(domain).await;
        // Every task of the execution has ended, having finished its work or at once as an
        // enforced stop ends it, so nothing changes the state of its placements any more: each
        // placement's checkpoint writer is told to write what that state holds now, which is what
        // it held last. The snapshot task of each deduplicator and window branch is already making
        // its last write, which a branch an enforced stop ended did not wait for. The domain waits
        // for all of these writes here: a stopped domain's checkpoints are what a stopped backup
        // cut, a restart and the next start read, and they are on disk once its stop completes.
        for writer in checkpoint_writers {
            writer.write_last();
        }
        self.inner
            .state_snapshot_tasks
            .wait_for_domain(domain)
            .await;
        self.inner.state_snapshot_tasks.keep_last_writes(domain);
        let quiesce_keys = self
            .inner
            .node_quiesce_counters
            .iter()
            .filter(|entry| &entry.key().entity.domain == domain)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in quiesce_keys {
            self.inner.node_quiesce_counters.remove(&key);
        }
        self.inner.memory_accounts.end_unused();
        // What the relays still hold here has no reader left, and is answered now. A delivery that
        // was still on its way to another node is withdrawn, and ends once that node said whether
        // it had taken the batch.
        for services in relays.values() {
            services.fanout.end_execution(RelayEnd::Stopped);
            services.retire_channels();
        }
        Self::finish_relay_deliveries(domain, relays, wait).await;
        self.inner.metrics.remove_domain_branch_series(domain);
        // The teardown of a stopped domain ended: every task ended, each emitter finished what its
        // client held and the final snapshot is written. Only now does this node report what the
        // stop cut, so the stop answers after every node's teardown.
        if let Some(teardown) = self.stop_teardown(domain) {
            self.release_stopped_graph_state(domain);
            self.complete_stop_ledger(domain, teardown, &held_by_emitters);
        }
        if !self.inner.domains.contains_key(domain) {
            self.clear_runtime_state_for_domain(domain);
        }
        held_by_emitters
    }

    /// Waits, as `wait` asks, until no relay of `relays` has a batch on its way to a reader on
    /// another node.
    async fn finish_relay_deliveries(
        domain: &DomainName,
        relays: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
        wait: TaskStopWait,
    ) {
        let mut relays = relays.iter().collect::<Vec<_>>();
        relays.sort_by(|(left, _), (right, _)| left.cmp(right));
        for (relay, services) in relays {
            nervix_primitives::task::consume_budget().await;
            let finished = wait
                .wait(services.fanout.settle_forwards(), |waited| {
                    warn!(
                        domain = domain.as_str(),
                        relay = relay.as_str(),
                        waited = %humantime::format_duration(waited),
                        "a stopping relay still delivers batches to readers on other nodes; \
                         waiting for them"
                    );
                })
                .await;
            if let TaskStopOutcome::LimitPassed = finished {
                warn!(
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    "a stopping relay still delivered batches to readers on other nodes when the \
                     limit of its stop passed"
                );
            }
        }
    }

    pub(super) async fn abort_domain_execution_start(&self, domain: &DomainName) {
        let route_stop = self.domain_route_stop(domain);
        self.stop_domain_ingestors(domain, route_stop, self.graceful_task_stop())
            .await;
        if let Some(execution) = self.withdraw_domain_execution(domain, None, None) {
            self.stop_domain_execution(domain, execution, self.emitter_finish_deadline())
                .await;
        }
    }

    /// Stops every unit of `domain`'s ingestors on this node, each unit's parametrized routes as
    /// `route_stop` asks and its sources as `source_wait` asks.
    pub(in crate::runtime) async fn stop_domain_ingestors(
        &self,
        domain: &DomainName,
        route_stop: RouteStop,
        source_wait: TaskStopWait,
    ) {
        self.stop_domain_ingestors_for(domain, route_stop, source_wait, IngestorUnitStop::Retained)
            .await;
    }

    /// Stops every unit of `domain`'s ingestors on this node with an explicit [`IngestorUnitStop`]
    /// disposition for domain-offset replica waits.
    pub(in crate::runtime) async fn stop_domain_ingestors_for(
        &self,
        domain: &DomainName,
        route_stop: RouteStop,
        source_wait: TaskStopWait,
        unit_stop: IngestorUnitStop,
    ) {
        let ingestors = self
            .inner
            .ingestors
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|key| &key.entity.domain == domain)
            .collect::<Vec<_>>();

        // The units stop together: each waits for its sources to close, with no limit of its own,
        // and a source held up by its outside system, such as a broker that does not answer the
        // close, then costs the domain that wait once rather than once for each unit.
        let stops = ingestors.into_iter().map(|key| async move {
            let ingestor = IngestorName::from(key.entity.identifier());
            if let Err(error) = self
                .stop_ingestor_unit_waiting(
                    domain,
                    &ingestor,
                    key.unit,
                    route_stop,
                    source_wait,
                    unit_stop,
                )
                .await
            {
                warn!(
                    domain = domain.as_str(),
                    ingestor = ingestor.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to stop domain ingestor during schedule rebuild"
                );
            }
        });
        join_all(stops).await;
    }

    /// Stops every domain execution this node still runs: it closes their sources, tells all of
    /// them to stop, with their emitters to finish by `emitter_finish_deadline`, and waits until
    /// each has ended. Their parametrized routes end as `stop` says.
    async fn stop_domain_executions(&self, emitter_finish_deadline: Instant, stop: ExecutionsStop) {
        self.close_execution_sources(stop).await;
        let ending = self.tell_executions_to_stop(emitter_finish_deadline, stop);
        self.finish_stopping_executions(ending, stop).await;
    }

    /// Closes what brings records into this node from outside the cluster: it ends the client
    /// ingestor endpoints, and stops the ingestors of every domain the node runs, whose
    /// parametrized routes end as `stop` says.
    pub(in crate::runtime) async fn close_execution_sources(&self, stop: ExecutionsStop) {
        self.publish_stop_step(RuntimeStopStep::ClientIngestorEndpoints);
        self.end_client_ingestor_endpoints(ClientProducerEndReason::ShuttingDown)
            .await;
        let domains = self
            .inner
            .executions
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for domain in &domains {
            self.publish_stop_step(RuntimeStopStep::Ingestors {
                domain: domain.clone(),
            });
            self.stop_domain_ingestors(
                domain,
                stop.route_stop(self, domain),
                stop.client_stop(self),
            )
            .await;
        }
    }

    /// Takes every domain's execution out of service and tells each of its tasks to stop, with its
    /// emitters to finish by `emitter_finish_deadline` and its parametrized routes to end as `stop`
    /// says. A save lists in the same step what each domain's graph still holds.
    ///
    /// It waits for nothing, so no domain runs on, and takes in what other nodes send it, while
    /// another one ends.
    pub(in crate::runtime) fn tell_executions_to_stop(
        &self,
        emitter_finish_deadline: Instant,
        stop: ExecutionsStop,
    ) -> Vec<EndingExecution> {
        let domains = self
            .inner
            .executions
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        let mut endings = Vec::with_capacity(domains.len());
        for domain in domains {
            let Some(mut execution) = self.take_domain_execution(&domain, None, None) else {
                continue;
            };
            let ending = ExecutionEnding {
                endpoints: ExecutionRoutes::Withdraw,
                parametrized: stop.route_stop(self, &domain),
                asks_emitters: stop.asks_emitters(self, &domain),
            };
            // The list leaves the emitters out, so each keeps what fails before it is read. Nothing
            // waits between the list and the signal, so what a processor releases later is not
            // listed a second time by the emitter it reaches.
            if ending.asks_emitters {
                execution.keep_emitter_failures();
                execution.freeze_reingestor_required_waits();
            }
            let cuts = match stop {
                ExecutionsStop::Save => self.cut_by_save(&domain),
                ExecutionsStop::TerminalTeardown { .. } => StopCuts::default(),
            };
            execution.routing.deactivate();
            self.tell_execution_to_stop(&domain, &execution, emitter_finish_deadline, ending);
            endings.push(EndingExecution {
                domain,
                execution,
                ending,
                cuts,
            });
        }
        endings
    }

    /// Waits until each execution of `endings` has ended, and its placements have written their
    /// final checkpoints.
    ///
    /// Answers what the end of each domain cut, where it cut anything: what the emitters still held
    /// at their end, where `stop` asks them, and for a save also what the rest of the graph held as
    /// its execution was told to stop.
    pub(in crate::runtime) async fn finish_stopping_executions(
        &self,
        endings: Vec<EndingExecution>,
        stop: ExecutionsStop,
    ) -> BTreeMap<DomainName, StopCuts> {
        // No later route of these domains comes here before their tasks ended, so a batch that waits
        // for one lets go of its rows, whichever domain is waited for first.
        let waiting = endings
            .iter()
            .map(|ending| self.wait_for_busy_end(&ending.domain))
            .collect::<Vec<_>>();
        let mut cuts_by_domain = BTreeMap::new();
        for ended in endings {
            nervix_primitives::task::consume_budget().await;
            let EndingExecution {
                domain,
                execution,
                ending,
                mut cuts,
            } = ended;
            self.publish_stop_step(RuntimeStopStep::Execution {
                domain: domain.clone(),
            });
            // A test build can hold the teardown here, where it can hold a rebuild's too: the
            // domain's execution is out of the node, and its tasks have not ended.
            #[cfg(feature = "testing")]
            if let Some(dispatcher) = self.inner.remote_dispatcher.load_full() {
                self.inner
                    .fault_injection
                    .pause_domain_teardown_if_armed(dispatcher.local_node_id(), &domain)
                    .await;
            }
            let held = self
                .finish_stopping_execution(
                    &domain,
                    execution,
                    ending,
                    stop.task_stop(self, &domain),
                    stop.client_stop(self),
                )
                .await;
            self.clear_domain_ingestor_quiescence(&domain).await;
            cuts.extend(held.list());
            if !cuts.is_empty() {
                cuts_by_domain.insert(domain, cuts);
            }
        }
        drop(waiting);
        cuts_by_domain
    }

    /// Stops every domain's execution and the runtime services behind them, waiting for each task
    /// until it has ended. The node's intake closes first, if no save closed it already. A node
    /// that saved what it holds already stopped its executions; any other execution stops here as
    /// a completed stop's teardown stops it, with its emitters finishing within the domain drain
    /// timeout.
    pub(crate) async fn shutdown(&self) {
        self.stop_executions_and_services(ExecutionsStop::TerminalTeardown { limit: None })
            .await;
    }

    /// Stops the runtime as [`Self::shutdown`] does, within `limit`, the limit of the node's
    /// termination: a task of an execution no save stopped is waited for until it has finished
    /// the work in its hands or `limit` passes, when the teardown ends it at once.
    pub(crate) async fn shutdown_within(&self, limit: Instant) {
        self.stop_executions_and_services(ExecutionsStop::TerminalTeardown { limit: Some(limit) })
            .await;
    }

    async fn stop_executions_and_services(&self, executions: ExecutionsStop) {
        // The node's termination admits no new work, as its save does when it has one. Closing
        // the intake first also ends every relay delivery still waiting for the replacement of an
        // owner that left the cluster, which it waits for only while this node runs on, so no task
        // the teardown waits for goes on waiting for a peer that has stopped: what such a delivery
        // holds is what terminal teardown cuts.
        self.close_local_intake();
        Box::pin(self.stop_domain_executions(self.emitter_finish_deadline(), executions)).await;
        self.publish_stop_step(RuntimeStopStep::SnapshotWrites);
        // Every branch task has ended, having finished its work or at once as an enforced stop or
        // the limit of the node's termination ends it, and the snapshot task of each branch that
        // publishes its state is writing what the branch published last. Those tasks hold this
        // runtime and its storage, so the runtime waits for each of them here, while the
        // replication routes their checkpoints are offered through are still installed.
        self.inner.state_snapshot_tasks.close();
        self.inner.state_snapshot_tasks.wait().await;
        // Nothing dispatches through a gate, admits through a quiesced ingestor or publishes past
        // a freeze any more, so every entity gate this node holds ends here with its runtime. A
        // lease that a handoff left held until a deadline past this node's stop would otherwise
        // keep its hold, and the ingestor controls and metrics that hold retains, after the node
        // stopped.
        self.publish_stop_step(RuntimeStopStep::EntityGates);
        self.inner.entity_gate_tasks.close();
        self.inner.entity_gate_tasks.wait().await;
        self.inner.domain_routings.clear();
        self.inner.endpoint_intake_routes.clear();
        self.inner.compiled_domain_udfs.clear();
        self.inner.compiled_wasm_modules.clear();
        for readiness in self.inner.ingestor_readiness.iter() {
            readiness.retire();
        }
        self.inner.ingestor_readiness.clear();
        self.publish_stop_step(RuntimeStopStep::RemoteAcknowledgementWatchers);
        self.inner.remote_ack_watcher_shutdown.cancel();
        self.inner.remote_ack_watcher_tasks.close();
        self.inner.remote_ack_watcher_tasks.wait().await;
        self.inner.remote_dispatch.shutdown();
        self.publish_stop_step(RuntimeStopStep::CheckpointAnnouncements);
        self.inner.state_replication_tasks.close();
        self.inner.state_replication_tasks.wait().await;
        self.inner.state_replication_routing.clear();
        self.inner.replicated_deduplicator_states.clear();
        self.inner.replicated_kafka_offset_states.clear();
        self.inner.replicated_materialized_stream_states.clear();
        self.inner.restored_materialized_stream_states.clear();
        self.inner.replicated_window_processor_states.clear();
        self.inner.replicated_branch_aggregated_states.clear();
        self.inner.replicated_wasm_processor_states.clear();
        self.publish_stop_step(RuntimeStopStep::BlockingCleanups);
        self.inner.executor.wait_for_blocking_cleanups().await;
        self.publish_stop_step(RuntimeStopStep::Stopped);
    }

    /// Where the stop of what this runtime runs stands, as each step begins.
    pub(crate) fn stop_steps(&self) -> watch::Receiver<RuntimeStopStep> {
        self.inner.stop_step.subscribe()
    }

    fn publish_stop_step(&self, step: RuntimeStopStep) {
        self.inner.stop_step.send_replace(step);
    }

    /// Waits for `task`, to which its stop was already published, as `wait` asks: until it has
    /// finished the work in its hands and ended, for a graceful stop, which reports a task still
    /// stopping after the node's stop report threshold, or not at all, for an enforced stop, which
    /// ends the task at once. A graceful stop within a limit ends a task still finishing its work
    /// when the limit passes, and reports the task it ended.
    pub(in crate::runtime) async fn await_shutdown_task(
        mut task: JoinHandle<()>,
        wait: TaskStopWait,
        domain: &DomainName,
        ingestor: Option<&IngestorName>,
        task_kind: &str,
    ) {
        let finished = wait
            .wait(&mut task, |waited| {
                warn!(
                    domain = domain.as_str(),
                    ingestor = ingestor.map(|name| name.as_str()),
                    task_kind,
                    waited = %humantime::format_duration(waited),
                    "stopping task is still finishing the work it holds; waiting for it"
                );
            })
            .await;
        if let TaskStopOutcome::LimitPassed = &finished {
            warn!(
                domain = domain.as_str(),
                ingestor = ingestor.map(|name| name.as_str()),
                task_kind,
                "stopping task was still finishing the work it holds when the limit of its stop \
                 passed; ending it"
            );
        }
        let joined = match finished {
            TaskStopOutcome::Finished(joined) => joined,
            // An enforced stop ends the task at once, as it asked, and reports what it cut; the
            // limit of a graceful stop ends it at once too, as reported above.
            TaskStopOutcome::Enforced | TaskStopOutcome::LimitPassed => {
                task.abort();
                match task.await {
                    Err(nervix_primitives::task::Cancelled) => return,
                    joined => joined,
                }
            }
        };
        // A task's panic ends the process; its join only ever ends in a cancellation.
        let Err(nervix_primitives::task::Cancelled) = joined else {
            return;
        };
        warn!(
            domain = domain.as_str(),
            ingestor = ingestor.map(|name| name.as_str()),
            task_kind,
            "shutdown task was cancelled"
        );
    }

    /// Waits for tasks of one kind, to which their domain's stop has already been published, all
    /// together, as `wait` asks.
    ///
    /// The waits run together, so tasks held up at the same moment, such as every task calling a
    /// peer that stops with this node, cost their domain that wait once. Waited for in turn, each
    /// of them would add a wait of its own.
    async fn await_shutdown_tasks_together(
        tasks: Vec<StoppingTask>,
        wait: TaskStopWait,
        domain: &DomainName,
        task_kind: &str,
    ) {
        let stops = tasks.into_iter().map(|stopping| async move {
            Self::await_shutdown_task(
                stopping.task,
                wait,
                domain,
                Some(&stopping.owner),
                task_kind,
            )
            .await;
        });
        join_all(stops).await;
    }
}

#[cfg(test)]
#[path = "runtime_lifecycle_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "relay_teardown_tests.rs"]
mod relay_teardown_tests;
