//! Runtime-state observation projections.
//!
//! Layer: data plane.
//! - **Owns.** Read-only descriptions and metrics derived from installed runtime state.
//! - **Depends on.** Execution plans, branch-local state and runtime metric collectors.
//! - **Must not know.** Plexus parsing, persistence mutations or external telemetry transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "runtime inspection reads published state and lifecycle membership for operator \
                  reports"
    )
)]

use super::*;

#[derive(Debug, thiserror::Error)]
pub(crate) enum RuntimeObservationError {
    #[error("inferencer execution unit {target:?} is not current on this node")]
    InferencerUnitNotCurrent { target: DomainNodeUnitRef },
    #[error("failed to admit or execute an inferencer state summary")]
    InferencerExecution,
    #[error("inferencer state summary counts exceed their representation")]
    InferencerCounts,
    #[error("{reason}")]
    DomainInstantiation { domain: DomainName, reason: String },
    #[error("domain '{}' is not instantiated", .domain.as_str())]
    DomainNotInstantiated { domain: DomainName },
    #[error(
        "lookup '{}' is not instantiated in domain '{}'",
        .lookup.as_str(),
        .domain.as_str()
    )]
    LookupNotInstantiated {
        domain: DomainName,
        lookup: LookupName,
    },
    #[error(
        "failed to read lookup '{}' in domain '{}': {error}",
        .lookup.as_str(),
        .domain.as_str()
    )]
    LookupRecord {
        domain: DomainName,
        lookup: LookupName,
        error: error_stack::Report<crate::runtime_schema::RuntimeSchemaError>,
    },
}

pub(super) fn kafka_domain_offset_describe_from_topology(
    topic: &str,
    instances: NonZeroU64,
    observation: &nervix_models::SourcePartitionObservation,
) -> KafkaDomainOffsetDescribe {
    let count = match observation.partitions {
        Some(set) => set.count().get(),
        None => 0,
    };
    let observed_partitions = (0..count)
        .map(|index| {
            i32::try_from(index)
                .verified("Kafka observations contain coordinates representable by the driver")
        })
        .collect::<Vec<_>>();
    let mut instance_assignments = vec![Vec::new(); instances.get().arch_into()];
    for partition in &observed_partitions {
        let index = u64::try_from(*partition).verified("Kafka partition indices are nonnegative")
            % instances;
        instance_assignments
            [usize::try_from(index).verified("the planned instance count is addressable")]
        .push(*partition);
    }
    KafkaDomainOffsetDescribe {
        topic: topic.to_string(),
        instances: instances.get(),
        observed_partitions,
        rebalance_epoch: observation.epoch,
        instance_assignments,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KafkaDomainOffsetDescribe {
    pub(crate) topic: String,
    pub(crate) instances: u64,
    pub(crate) observed_partitions: Vec<i32>,
    pub(crate) rebalance_epoch: u64,
    pub(crate) instance_assignments: Vec<Vec<i32>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IngestorDescribe {
    pub(crate) source_metrics: Vec<String>,
    pub(crate) running: bool,
    pub(crate) ready: bool,
    pub(crate) quiesce_state: Option<String>,
    pub(crate) quiesce_counters: IngestorQuiesceCounters,
    /// Pending acknowledgements and rejections this node's ingestor hosts discarded after a
    /// reconnect, because the broker redelivers them.
    pub(crate) transport_redeliveries_total: u64,
    /// Payloads this node's intake of the ingestor consumed because its codec refused them.
    pub(crate) decode_rejections_total: u64,
    /// The latest of those payloads' decode rejections on this node.
    pub(crate) last_decode_rejection: Option<DecodeRejection>,
    /// Payloads this node's ingestor hosts of the ingestor dropped because they exceed their
    /// client's message size bound.
    pub(crate) oversized_payloads_total: u64,
    pub(crate) memory_backpressure_paused: bool,
    pub(crate) connection_error: Option<String>,
    pub(crate) misconfigured: bool,
    pub(crate) reconnect_backoff: Option<String>,
    pub(crate) reconnect_wait_millis: Option<u64>,
    /// The outside system's back-off hint the unit honours for its transient error: the field it
    /// was stated in and the wait it asked for.
    pub(crate) server_backoff: Option<String>,
    pub(crate) kafka_domain_offsets: Option<KafkaDomainOffsetDescribe>,
    /// The producers attached to a client ingestor this node runs an endpoint for.
    pub(crate) client_producers: Option<ClientIngestorGauges>,
    /// What the unit's `RATE LIMIT` allowance held back and rejected on this node, for an ingestor
    /// whose running plan writes one.
    pub(crate) rate_limit: Option<IngestorRateLimitTotals>,
}

/// The rate-limit counters of one ingestor unit on the node that executes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IngestorRateLimitTotals {
    /// How many times the unit paused its source.
    pub(crate) paused_total: u64,
    /// Messages returned unconsumed to their transport or answered not taken by a `PAUSE` clause.
    pub(crate) returned_total: u64,
    /// Payloads consumed because a `SKIP` allowance had no room at arrival.
    pub(crate) throttled_total: u64,
    /// How long it paused its source, in milliseconds of the physical clock.
    pub(crate) pause_millis_total: u64,
    /// Payloads consumed because they cost more than a clause's burst.
    pub(crate) rejected_total: u64,
    /// Payloads consumed because a clause's measure failed on them.
    pub(crate) program_rejections_total: u64,
}

impl Runtime {
    /// The rate-limit counters of the unit `unit` of `ingestor`, when the plan this node runs it
    /// under writes a `RATE LIMIT`. They are read only then, because reading creates the series,
    /// which exist only for a unit an allowance counts in.
    fn ingestor_rate_limit_totals(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        kind: nervix_models::IngestorEntityKind,
    ) -> Option<IngestorRateLimitTotals> {
        let rate_limited = {
            let execution = self.inner.executions.get(domain)?;
            let plan = execution.revision.entrypoints.ingestor(ingestor, unit)?;
            !plan.ingestor.rate_limit.is_empty()
        };
        if !rate_limited {
            return None;
        }
        let dispatcher = self.inner.remote_dispatcher.load();
        let counters = self.inner.metrics.ingestor_rate_limit_counters(
            domain,
            ingestor,
            unit,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            kind,
        );
        let pause_millis = counters.pause_seconds.get() * 1000.0;
        let pause_millis_total = pause_millis.checked_approx_into::<u64>().assured(
            "the counter sums the nonnegative, finite seconds of every pause, far below u64 \
             milliseconds",
        );
        Some(IngestorRateLimitTotals {
            paused_total: counters.paused.get(),
            returned_total: counters.returned.get(),
            throttled_total: counters.throttled.get(),
            pause_millis_total,
            rejected_total: counters.rejected.get(),
            program_rejections_total: counters.program_rejections.get(),
        })
    }
}

impl Runtime {
    pub(super) fn register_branch_lifecycle_metrics(
        &self,
        domain: &DomainName,
        parametrizer: Option<&ParametrizerName>,
    ) {
        if let Some(parametrizer) = parametrizer {
            let dispatcher = self.inner.remote_dispatcher.load();
            self.inner.metrics.register_parametrizer(
                domain,
                parametrizer,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            );
        }
    }

    /// Count a restore of `window` in which branches continued from running copies.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one processor restore or partition claim reports its window recoveries once"
        )
    )]
    pub(super) fn observe_window_state_recovery(&self, domain: &DomainName, window: &ModelName) {
        let dispatcher = self.inner.remote_dispatcher.load();
        self.inner.metrics.record_window_state_recovery(
            domain,
            window,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
        );
    }

    /// Count `branches` branches of the graph node `node` that its partition lost, with what the
    /// graph node kept of them here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit reports the branches it lost once for each list that came back older"
        )
    )]
    pub(super) fn observe_lost_branches(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        branches: usize,
    ) {
        let dispatcher = self.inner.remote_dispatcher.load();
        self.inner.metrics.record_lost_branches(
            domain,
            node,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            branches,
        );
    }

    /// Count `rows` rows that rested in `window` when the parametrizer partition removed their
    /// branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a removed branch reports the rows of its window once"
        )
    )]
    pub(super) fn observe_dropped_window_rows(
        &self,
        domain: &DomainName,
        window: &ModelName,
        rows: usize,
    ) {
        let dispatcher = self.inner.remote_dispatcher.load();
        self.inner.metrics.record_dropped_window_rows(
            domain,
            window,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            rows,
        );
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one branch lifetime registers its metric identity"
        )
    )]
    pub(super) fn observe_branch_created(
        &self,
        _domain: &DomainName,
        _parametrizer: Option<&ParametrizerName>,
        _key: &Option<BranchKey>,
    ) {
        // Branch parts keep their handles, but the parametrizer partition alone owns the count.
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one branch lifetime withdraws or detaches its metric identity"
        )
    )]
    pub(super) fn observe_branch_removed(
        &self,
        _domain: &DomainName,
        _parametrizer: Option<&ParametrizerName>,
        _key: &Option<BranchKey>,
        _reason: Option<BranchEvictionReason>,
    ) {
        // The partition's decision records the one removal, never a follower's local teardown.
    }

    pub(super) fn local_physical_node_id(&self) -> Option<ClusterNodeName> {
        let dispatcher = self.inner.remote_dispatcher.load();
        dispatcher
            .as_deref()
            .map(|dispatcher| dispatcher.local_node_id().clone())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "entry-point route startup installs one retained gauge handle for its \
                      lifetime"
        )
    )]
    pub(super) fn install_entrypoint_branches(
        &self,
        key: crate::metrics::EntrypointBranchMetricKey,
        physical_node_id: Option<ClusterNodeName>,
    ) -> crate::metrics::EntrypointBranchMetricHandle {
        self.inner
            .metrics
            .install_entrypoint_branches(key, physical_node_id)
    }

    /// Records a branch that the partition `unit` of `parametrizer` created or restored here.
    pub(super) fn observe_owned_branch_created(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        key: &BranchKey,
    ) {
        let dispatcher = self.inner.remote_dispatcher.load();
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the partition owner records one creation when a new branch enters its table",
            self.inner.metrics.observe_branch_created(
                domain,
                parametrizer,
                unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                Some(key.fingerprint()),
            ),
        );
    }

    pub(super) fn observe_owned_branch_removed(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        reason: Option<BranchEvictionReason>,
    ) {
        let dispatcher = self.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let fingerprint = Some(key.fingerprint());
        if let Some(reason) = reason {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the partition owner records one eviction when a branch leaves its table",
                self.inner.metrics.observe_branch_removed(
                    domain,
                    parametrizer,
                    physical_node_id,
                    fingerprint,
                    reason,
                ),
            );
        } else {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a stopped partition owner detaches one branch metric during service teardown",
                self.inner.metrics.observe_branch_detached(
                    domain,
                    parametrizer,
                    physical_node_id,
                    fingerprint,
                ),
            );
        }
    }
}

/// One instantiated lookup as this node sees it: the pinned plan it was built from and how many
/// entries that resource version produced.
pub(crate) struct LocalLookupDescription {
    pub(crate) plan: LookupResourcePlan,
    pub(crate) entry_count: usize,
}

/// A connector's reconnect state, reported alongside its dataflow node status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DataflowNodeTransientState {
    pub(crate) error: Option<String>,
    /// Whether the published failure is a destination refusing writes as it is configured, which
    /// the node retries until an operator repairs it, rather than a transient error.
    pub(crate) misconfigured: bool,
    pub(crate) reconnect_backoff: Option<String>,
    pub(crate) reconnect_wait_millis: Option<u64>,
    /// How long until the emitter gives up the oldest unit it retries, absent while no unit's
    /// `GIVE UP AFTER` clock runs.
    pub(crate) give_up_wait_millis: Option<u64>,
    /// The outside system's back-off hint the node honours for the published failure: the field
    /// it was stated in and the wait it asked for, such as `Retry-After 1m`.
    pub(crate) server_backoff: Option<String>,
}

/// What inspection reads of a published retry.
struct TransientRetry<'a> {
    reconnect: &'a RuntimeReconnectStatus,
    misconfigured: bool,
    give_up_at: Option<nervix_connector::physical_time::PhysicalDeadline>,
}

/// Milliseconds of `duration` as inspection reports them, at most `u64::MAX`.
fn reported_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// A back-off hint as inspection reports it: the field it was stated in and the wait it asked
/// for, such as `Retry-After 1m`.
fn reported_backoff_hint(hint: nervix_connector::BackoffHint) -> String {
    format!(
        "{} {}",
        hint.source(),
        humantime::format_duration(hint.delay())
    )
}

/// One placement's dirty mark, retained beside the task's metric children.
#[derive(Clone, Default)]
pub(super) struct BranchMetricsMark(Option<Arc<ReplicatedBranchAggregatedState>>);

impl BranchMetricsMark {
    pub(super) fn mark(&self) {
        if let Some(state) = &self.0 {
            state.mark_metrics_updated();
        }
    }
}

impl DataflowNodeTransientState {
    fn from_failures<R>(
        failures: Option<nervix_primitives::sync::StdArc<task_status::TaskFailures<R>>>,
        retry_of: for<'a> fn(&'a R) -> TransientRetry<'a>,
    ) -> Self {
        let Some(failures) = failures else {
            return Self::default();
        };
        let error = match failures.as_ref() {
            task_status::TaskFailures::Task(failure)
            | task_status::TaskFailures::Connector(failure) => failure.error.clone(),
            task_status::TaskFailures::Both { task, connector } => {
                format!("task: {}; connector: {}", task.error, connector.error)
            }
        };
        let failure = failures.selected();
        let mut state = Self {
            error: Some(error),
            server_backoff: failure.backoff_hint.map(reported_backoff_hint),
            ..Self::default()
        };
        if let Some(retry) = failure.retry.as_ref() {
            let retry = retry_of(retry);
            state.misconfigured = retry.misconfigured;
            state.reconnect_backoff =
                Some(humantime::format_duration(retry.reconnect.backoff).to_string());
            state.reconnect_wait_millis = Some(reported_millis(
                retry
                    .reconnect
                    .retry_at
                    .saturating_duration_since(Instant::now()),
            ));
            if let Some(give_up_at) = retry.give_up_at {
                state.give_up_wait_millis = Some(reported_millis(give_up_at.remaining()));
            }
        }
        state
    }
}

impl Runtime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the typed model-name conversion during \
                                   handle installation")
    )]
    pub(super) fn branch_metrics_mark(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        identifier: impl Into<ModelName>,
    ) -> BranchMetricsMark {
        self.unit_branch_metrics_mark(
            domain,
            &NodeUnitRef::new(NodeRef::new(kind, identifier), Unit::SINGLE),
        )
    }

    pub(super) fn unit_branch_metrics_mark(
        &self,
        domain: &DomainName,
        member: &NodeUnitRef,
    ) -> BranchMetricsMark {
        let kind = member.node.kind;
        let identifier = member.node.identifier.clone();
        if kind == ModelKind::Relay {
            return BranchMetricsMark::default();
        }
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind,
            identifier,
            unit: member.unit,
            branch_key: None,
        };
        BranchMetricsMark(
            self.inner
                .replicated_branch_aggregated_states
                .get(&placement)
                .map(|state| state.value().clone()),
        )
    }

    pub(crate) fn describe_local_stream_exists(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        key: &Option<BranchKey>,
    ) -> error_stack::Result<bool, RuntimeError> {
        let Some(execution) = self.inner.executions.get(domain) else {
            return Err(Report::new(RuntimeError::relay_not_instantiated(
                domain, relay,
            )));
        };
        if !execution.relay_services.contains_key(relay) {
            return Err(Report::new(RuntimeError::relay_not_instantiated(
                domain, relay,
            )));
        }
        let parametrizer = execution
            .relay_parametrizations
            .get(relay)
            .and_then(|parametrization| parametrization.parametrizer().cloned());
        drop(execution);
        Ok(self.relay_holds_branch(domain, parametrizer.as_ref(), key))
    }

    pub(crate) fn describe_metrics_for(
        &self,
        domain: &DomainName,
        kind: &str,
        identifier: impl Into<ModelName>,
    ) -> Vec<String> {
        let identifier = identifier.into();
        if let Err(error) =
            self.refresh_branch_aggregated_metrics_for_target(domain, kind, identifier.clone())
        {
            warn!(
                domain = domain.as_str(),
                kind,
                identifier = identifier.as_str(),
                error = format!("{error:#}"),
                "failed to refresh branch-aggregated metrics before describe"
            );
        }
        let local_units = match self.inner.executions.get(domain) {
            Some(execution) => match kind.to_ascii_lowercase().parse::<ModelKind>() {
                Ok(model_kind) => match execution
                    .revision
                    .nodes
                    .get(&NodeRef::new(model_kind, identifier.clone()))
                {
                    // Partition units, and the instances of an emitter, each describe only the
                    // units this node executes.
                    Some(node)
                        if node.units.keys().any(|unit| match unit.kind() {
                            nervix_models::UnitKind::Partition(_) => true,
                            nervix_models::UnitKind::Instance(_) => {
                                model_kind == ModelKind::Emitter
                            }
                            nervix_models::UnitKind::Single => false,
                        }) =>
                    {
                        let dispatcher = self.inner.remote_dispatcher.load_full();
                        let local = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
                        Some(
                            node.units
                                .keys()
                                .copied()
                                .filter(|unit| {
                                    Self::scheduled_unit_executes_locally(node, *unit, local)
                                })
                                .collect::<BTreeSet<_>>(),
                        )
                    }
                    _ => None,
                },
                Err(_) => None,
            },
            None => None,
        };
        let mut lines = match local_units {
            Some(units) => {
                self.inner
                    .metrics
                    .describe_global_units(domain, kind, &identifier, &units)
            }
            None => self
                .inner
                .metrics
                .describe_global_target(domain, kind, identifier.clone()),
        };
        if let Ok(kind) = kind.to_ascii_lowercase().parse::<ModelKind>() {
            let node = NodeRef::new(kind, identifier.clone());
            lines.extend(self.describe_state_changes(domain, &node));
            if matches!(kind, ModelKind::Ingestor | ModelKind::Emitter) {
                lines.extend(self.describe_connector_buffers(domain, &node, None));
            }
        }
        if kind.eq_ignore_ascii_case(ModelKind::Emitter.as_str()) {
            let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, identifier);
            let mut destination = self.inner.metrics.describe_emitter_interactions(&key);
            destination.append(&mut lines);
            lines = destination;
            if let Some(endpoint) = self.inner.client_emitters.get(&key) {
                lines.extend(endpoint.metric_lines());
            }
        }
        lines
    }

    pub(crate) fn describe_ingestor_unit_metrics(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) -> Vec<String> {
        let identifier = ModelName::from(ingestor);
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: identifier.clone(),
            unit,
            branch_key: None,
        };
        let units = match self.refresh_branch_aggregated_metrics_for_unit(&placement) {
            Ok(units) => units,
            Err(error) => {
                warn!(domain = domain.as_str(), ingestor = ingestor.as_str(), ?unit, error = %format_args!("{error:#}"),
                    "failed to refresh ingestor unit metrics before describe");
                BTreeSet::from([unit])
            }
        };
        let mut lines =
            self.inner
                .metrics
                .describe_global_units(domain, "INGESTOR", &identifier, &units);
        let node = NodeRef::new(ModelKind::Ingestor, identifier);
        lines.extend(self.describe_connector_buffers(domain, &node, Some(unit)));
        lines
    }

    /// What the live guests of each unit of `processor` this node executes hold now.
    pub(crate) fn wasm_unit_guests_for(
        &self,
        domain: &DomainName,
        processor: &ModelName,
    ) -> std::collections::BTreeMap<Unit, nervix_models::WasmUnitGuests> {
        let mut figures = std::collections::BTreeMap::new();
        let Some(execution) = self.inner.executions.get(domain) else {
            return figures;
        };
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let Some(scheduled) = execution.revision.nodes.get(&entity) else {
            return figures;
        };
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        for unit in scheduled.units.keys().copied() {
            if !Self::scheduled_unit_executes_locally(scheduled, unit, local) {
                continue;
            }
            let key = super::wasm_processor::WasmGuestUnit {
                domain: domain.clone(),
                processor: processor.clone(),
                unit,
            };
            let guests = self.live_wasm_guests(&key);
            figures.insert(
                unit,
                nervix_models::WasmUnitGuests {
                    guests: guests.guests,
                    bytes: guests.bytes(),
                },
            );
        }
        figures
    }

    /// What the live guests of `unit` hold now, nothing while none of them lives.
    pub(super) fn live_wasm_guests(
        &self,
        unit: &super::wasm_processor::WasmGuestUnit,
    ) -> nervix_wasm::GuestFigures {
        match self.inner.wasm_guests.loaded(unit) {
            Some(tally) => tally.value().figures(),
            None => nervix_wasm::GuestFigures::default(),
        }
    }

    /// The checkpoints of the current lifetimes of `processor`'s branches on this node, by the unit
    /// that holds each. It takes no ownership and starts no copy, and a lifetime still held during
    /// a reset or a handoff is left out.
    pub(crate) fn wasm_checkpoints_by_unit(
        &self,
        domain: &DomainName,
        processor: &ModelName,
    ) -> std::collections::BTreeMap<Unit, Vec<WasmCheckpointInspection>> {
        let mut units = std::collections::BTreeMap::<Unit, Vec<WasmCheckpointInspection>>::new();
        self.visit_wasm_processor_checkpoints(domain, processor, |placement, observed| {
            units
                .entry(placement.unit)
                .or_default()
                .push(observed.checkpoint);
        });
        units
    }

    /// Visits every current-lifetime checkpoint of `processor`'s branches whose unit executes on
    /// this node, with its placement. A branch that left its unit has no checkpoint to visit: its
    /// newest save is on the disk alone.
    pub(super) fn visit_wasm_processor_checkpoints(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        mut visit: impl FnMut(&RuntimeStatePlacement, ObservedGuestState),
    ) {
        let Some(execution) = self.inner.executions.get(domain) else {
            return;
        };
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let Some(scheduled) = execution.revision.nodes.get(&entity) else {
            return;
        };
        /// One branch's guest state on this node, with the scheduled unit that holds it.
        struct VisitedBranchState<'a> {
            state: Arc<ReplicatedWasmProcessorState>,
            unit: &'a crate::runtime::ExecutionUnit,
        }
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let mut current = Vec::<VisitedBranchState<'_>>::new();
        for state in self.inner.replicated_wasm_processor_states.iter() {
            let placement = state.placement();
            if &placement.domain != domain
                || placement.kind != ModelKind::WasmProcessor
                || &placement.identifier != processor
                || (placement.unit != Unit::SINGLE
                    && !Self::scheduled_unit_executes_locally(scheduled, placement.unit, local))
            {
                continue;
            }
            let Some(unit) = scheduled.units.get(&placement.unit) else {
                continue;
            };
            let Some(generations) = unit.wasm_state_generations.as_ref() else {
                continue;
            };
            if !generations.admits(state.generation()) {
                continue;
            }
            current.push(VisitedBranchState {
                state: state.value().clone(),
                unit,
            });
        }
        // A reset of one branch holds the generation it replaces until its own commit ends it.
        // Generations only move forward, so the newest one of each branch is the one it runs.
        current.sort_by(|left, right| {
            let (left_placement, right_placement) =
                (left.state.placement(), right.state.placement());
            left_placement
                .unit
                .cmp(&right_placement.unit)
                .then_with(|| {
                    BranchKey::canonical_order(
                        &left_placement.branch_key,
                        &right_placement.branch_key,
                    )
                })
                .then_with(|| right.state.generation().cmp(&left.state.generation()))
        });
        current.dedup_by(|later, kept| {
            let (later, kept) = (later.state.placement(), kept.state.placement());
            later.unit == kept.unit && later.branch_key == kept.branch_key
        });
        for visited in &current {
            let Some(observed) = visited.state.observe(&visited.unit.replica_nodes()) else {
                continue;
            };
            visit(visited.state.placement(), observed);
        }
    }

    /// One current-lifetime checkpoint of `processor`'s `branch` in `unit` on this node, or `None`
    /// when memory holds no active checkpoint for it.
    pub(super) fn observe_unit_wasm_checkpoint(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        unit: Unit,
        branch: Option<&BranchKey>,
    ) -> Option<ObservedGuestState> {
        let execution = self.inner.executions.get(domain)?;
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let scheduled = execution.revision.nodes.get(&entity)?;
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        if unit != Unit::SINGLE && !Self::scheduled_unit_executes_locally(scheduled, unit, local) {
            return None;
        }
        let scheduled_unit = scheduled.units.get(&unit)?;
        let generations = scheduled_unit.wasm_state_generations.as_ref()?;
        let mut newest: Option<Arc<ReplicatedWasmProcessorState>> = None;
        for state in self.inner.replicated_wasm_processor_states.iter() {
            let placement = state.placement();
            if &placement.domain != domain
                || placement.kind != ModelKind::WasmProcessor
                || &placement.identifier != processor
                || placement.unit != unit
                || placement.branch_key.as_ref() != branch
                || !generations.admits(state.generation())
            {
                continue;
            }
            let replace = match newest.as_ref() {
                Some(current) => state.generation() > current.generation(),
                None => true,
            };
            if replace {
                newest = Some(state.value().clone());
            }
        }
        newest?.observe(&scheduled_unit.replica_nodes())
    }

    pub(crate) fn describe_domain_statistics(&self, domain: &DomainName) -> Vec<String> {
        self.inner.metrics.describe_domain_statistics(domain)
    }

    pub(crate) fn dataflow_domain_statistics(
        &self,
        domain: &DomainName,
    ) -> nervix_dataflow_graph::DataflowStatistics {
        self.inner.metrics.dataflow_domain_statistics(domain)
    }

    pub(crate) fn dataflow_edge_statistics(
        &self,
        domain: &DomainName,
        metric: &nervix_dataflow_graph::DataflowMetricRef,
    ) -> nervix_dataflow_graph::DataflowStatistics {
        self.inner.metrics.dataflow_edge_statistics(domain, metric)
    }

    /// What this node knows of how full `relay` is and how its senders wait.
    pub(crate) fn dataflow_relay_statistics(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> nervix_dataflow_graph::DataflowStatistics {
        let waits = self.describe_relay_waits(domain, relay);
        self.inner
            .metrics
            .dataflow_relay_statistics(domain, relay, &waits)
    }

    pub(crate) fn dataflow_edge_branch_statistics(
        &self,
        domain: &DomainName,
        metric: &nervix_dataflow_graph::DataflowMetricRef,
    ) -> Vec<nervix_dataflow_graph::DataflowBranchStatistics> {
        self.inner
            .metrics
            .dataflow_edge_branch_statistics(domain, metric)
    }

    /// The branches of `relay` whose units this node owns, as the parametrizer partition's
    /// table on this node holds them, in fingerprint order. A branch is named by the fingerprint of
    /// its key: these statistics reach sessions, and a branch's key fields may be `SENSITIVE`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "the console's graph lists the branches of the published branch tables"
        )
    )]
    pub(crate) fn dataflow_relay_branch_statistics(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> Vec<nervix_dataflow_graph::DataflowBranchStatistics> {
        let (services, parametrizer) = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Vec::new();
            };
            let Some(services) = execution.relay_services.get(relay).cloned() else {
                return Vec::new();
            };
            let parametrizer = execution
                .relay_parametrizations
                .get(relay)
                .and_then(|parametrization| parametrization.parametrizer().cloned());
            (services, parametrizer)
        };
        let Some(parametrizer) = parametrizer else {
            return Vec::new();
        };
        let mut branches = Vec::new();
        for unit in services.partitioning.units() {
            if !self.owns_relay_unit(&services, unit) {
                continue;
            }
            let Ok(view) = self.branch_partition_view_for_unit(domain, &parametrizer, unit) else {
                continue;
            };
            branches.extend(view.keys().map(|key| {
                nervix_dataflow_graph::DataflowBranchStatistics {
                    branch: key.fingerprint().to_string(),
                    statistics: Default::default(),
                }
            }));
        }
        // A fingerprint's text is fixed-width hexadecimal, so its order is the fingerprint's.
        branches.sort_by(|left, right| left.branch.cmp(&right.branch));
        branches
    }

    pub(crate) fn dataflow_node_status(
        &self,
        domain: &DomainName,
        kind: &str,
        identifier: impl Into<ModelName>,
    ) -> nervix_dataflow_graph::DataflowNodeHealth {
        let identifier = identifier.into();
        let transient = self.dataflow_node_transient_state(domain, kind, &identifier);
        let reconnect_wait_millis = transient.reconnect_wait_millis;
        let detail = if kind.eq_ignore_ascii_case("INGESTOR") {
            if let Some(error) = transient.error {
                if let Some(backoff) = transient.reconnect_backoff {
                    Some(format!("{error}; reconnect backoff: {backoff}"))
                } else {
                    Some(error)
                }
            } else if self
                .inner
                .fault_injection
                .ingestor_is_failed(&IngestorName::from(&identifier))
            {
                Some("ingestor fault injector failed intake".to_string())
            } else {
                None
            }
        } else if kind.eq_ignore_ascii_case("EMITTER") {
            if let Some(error) = transient.error {
                if let Some(backoff) = transient.reconnect_backoff {
                    Some(format!("{error}; reconnect backoff: {backoff}"))
                } else {
                    Some(error)
                }
            } else if self
                .inner
                .fault_injection
                .emitter_should_fail(&EmitterName::from(&identifier))
                || self
                    .inner
                    .fault_injection
                    .emitter_should_stall(&EmitterName::from(&identifier))
            {
                Some("emitter fault injector failed publish".to_string())
            } else {
                None
            }
        } else {
            None
        };
        if let Some(detail) = detail {
            return nervix_dataflow_graph::DataflowNodeHealth {
                status: nervix_dataflow_graph::DataflowNodeStatus::Error,
                detail: Some(detail),
                reconnect_wait_millis,
            };
        }
        // A full pool is a waiting state rather than a failure, so the node stays healthy and says
        // what it is waiting for. Without this it would read as idle while holding no connection.
        let Ok(model_kind) = kind.to_ascii_lowercase().parse::<ModelKind>() else {
            return nervix_dataflow_graph::DataflowNodeHealth::default();
        };
        let entity = DomainNodeRef::node_in(domain.clone(), model_kind, identifier);
        let unit_keys = self.local_unit_keys(&entity);
        if model_kind == ModelKind::Emitter {
            for key in &unit_keys {
                let Some(ready) = self.inner.emitter_readiness.get(key) else {
                    continue;
                };
                if !ready.load(Ordering::Relaxed) {
                    return nervix_dataflow_graph::DataflowNodeHealth {
                        status: nervix_dataflow_graph::DataflowNodeStatus::Waiting,
                        detail: Some("waiting for emitter transport readiness".to_string()),
                        reconnect_wait_millis,
                    };
                }
            }
        }
        for key in &unit_keys {
            if let Some(wait) = self.pool_wait(key) {
                return nervix_dataflow_graph::DataflowNodeHealth {
                    status: nervix_dataflow_graph::DataflowNodeStatus::Waiting,
                    detail: Some(wait.describe()),
                    reconnect_wait_millis,
                };
            }
        }
        nervix_dataflow_graph::DataflowNodeHealth::default()
    }

    /// The registry keys of the units of `entity` this node executes. The published revision
    /// names the local instances of an emitter it runs as several; every other entity runs here
    /// as its single unit, the key its registrations use whether or not a revision is published.
    fn local_unit_keys(&self, entity: &DomainNodeRef) -> Vec<DomainNodeUnitRef> {
        let single = vec![DomainNodeUnitRef::single(entity.clone())];
        if entity.node.kind != ModelKind::Emitter {
            return single;
        }
        let Some(execution) = self.inner.executions.get(&entity.domain) else {
            return single;
        };
        let Some(node) = execution.revision.nodes.get(&entity.node) else {
            return single;
        };
        let mut instanced = false;
        for unit in node.units.keys() {
            if let nervix_models::UnitKind::Instance(_) = unit.kind() {
                instanced = true;
                break;
            }
        }
        if !instanced {
            return single;
        }
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let mut keys = Vec::new();
        for unit in node.units.keys() {
            if Self::scheduled_unit_executes_locally(node, *unit, local) {
                keys.push(DomainNodeUnitRef::new(entity.clone(), *unit));
            }
        }
        keys
    }

    /// Whether the task of `unit` of `emitter` runs on this node: its registration lasts exactly
    /// as long as the task.
    pub(crate) fn emitter_unit_is_running(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
        unit: Unit,
    ) -> bool {
        self.inner
            .emitter_statuses
            .contains_key(&DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, emitter.clone()),
                unit,
            ))
    }

    /// A connector's reconnect state: the transient error it last hit, the backoff it is waiting
    /// out, and how much of that wait is left. A node that is neither an ingestor nor an emitter
    /// has none of the three.
    pub(crate) fn dataflow_node_transient_state(
        &self,
        domain: &DomainName,
        kind: &str,
        identifier: impl Into<ModelName>,
    ) -> DataflowNodeTransientState {
        let identifier = identifier.into();
        if kind.eq_ignore_ascii_case("INGESTOR") {
            let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, identifier);
            let failures = self
                .inner
                .ingestor_statuses
                .iter()
                .filter(|entry| entry.key().entity == entity)
                .find_map(|entry| entry.connection.failures());
            DataflowNodeTransientState::from_failures(failures, |retry| TransientRetry {
                reconnect: &retry.reconnect,
                misconfigured: retry.outcome == nervix_models::ConnectorOutcome::Misconfiguration,
                give_up_at: None,
            })
        } else if kind.eq_ignore_ascii_case("EMITTER") {
            let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, identifier);
            let mut failures = None;
            for key in self.local_unit_keys(&entity) {
                let Some(status) = self.inner.emitter_statuses.get(&key) else {
                    continue;
                };
                failures = status.failures();
                if failures.is_some() {
                    break;
                }
            }
            DataflowNodeTransientState::from_failures(failures, |retry| TransientRetry {
                reconnect: &retry.reconnect,
                misconfigured: retry.kind == EmitterRetryKind::Misconfigured,
                give_up_at: retry.give_up_at,
            })
        } else {
            DataflowNodeTransientState::default()
        }
    }

    pub(in crate::runtime) fn refresh_branch_aggregated_metrics_for_target(
        &self,
        domain: &DomainName,
        kind: &str,
        identifier: impl Into<ModelName>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let identifier = identifier.into();
        let Ok(kind) = kind.to_ascii_lowercase().parse::<ModelKind>() else {
            return Ok(());
        };
        if kind == ModelKind::Relay {
            return Ok(());
        }
        let Some(store) = &self.inner.state_store else {
            return Ok(());
        };
        for unit in store.stored_units(
            domain,
            RuntimeStateKind::BranchAggregated,
            kind,
            &identifier,
        )? {
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                state: RuntimeState::BranchAggregated,
                kind,
                identifier: identifier.clone(),
                unit,
                branch_key: None,
            };
            self.refresh_branch_aggregated_metrics_for_unit(&placement)?;
        }
        Ok(())
    }

    fn refresh_branch_aggregated_metrics_for_unit(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<BTreeSet<Unit>, RuntimePersistenceError> {
        let state = self
            .inner
            .replicated_branch_aggregated_states
            .get(placement)
            .map(|state| state.value().clone());
        let mut units = match &state {
            Some(state) => state.metric_units(),
            None => BTreeSet::from([placement.unit]),
        };
        let Some(store) = &self.inner.state_store else {
            return Ok(units);
        };
        let Some(snapshot) = store.latest_snapshot(placement)? else {
            return Ok(units);
        };
        if let Some(state) = state {
            state.restore_persisted_snapshot(&self.inner.metrics, snapshot)?;
            units.extend(state.metric_units());
        } else {
            let decoded = decode_branch_aggregated_snapshot(&snapshot.payload)?;
            units.extend(decoded.metrics.units());
            if !self.inner.metrics.has_global_unit_measurements(
                &placement.domain,
                placement.kind,
                &placement.identifier,
                placement.unit,
            ) {
                self.inner.metrics.apply_global_unit_snapshot(
                    &placement.domain,
                    placement.kind,
                    &placement.identifier,
                    placement.unit,
                    decoded.metrics,
                );
            }
        }
        Ok(units)
    }

    /// The latest decode rejection the ingestor `key` names published on this node.
    fn last_decode_rejection(&self, key: &DomainNodeUnitRef) -> Option<DecodeRejection> {
        let status = self.inner.ingestor_statuses.get(key)?;
        let rejection = status.last_decode_rejection()?;
        Some(DecodeRejection::clone(&rejection))
    }

    pub(crate) fn describe_local_ingestor(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        kind: nervix_models::IngestorEntityKind,
    ) -> error_stack::Result<IngestorDescribe, RuntimeObservationError> {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor),
            unit,
        );
        let source_metrics = self.inner.metrics.describe_ingestor_interactions(&key);
        let transient = DataflowNodeTransientState::from_failures(
            self.inner
                .ingestor_statuses
                .get(&key)
                .and_then(|status| status.connection.failures()),
            |retry| TransientRetry {
                reconnect: &retry.reconnect,
                misconfigured: retry.outcome == nervix_models::ConnectorOutcome::Misconfiguration,
                give_up_at: None,
            },
        );
        let memory_backpressure_paused = self.ingestors_paused_for_memory_pressure();
        let quiesce_control = self.ingestor_quiesce_control(domain, ingestor, unit);
        let quiesce_state = match quiesce_control.as_ref() {
            Some(control) => control.cause().map(|cause| cause.as_str().to_string()),
            None => None,
        };
        let quiesce_counters = match quiesce_control.as_ref() {
            Some(control) => control.counters(),
            None => IngestorQuiesceCounters::default(),
        };
        let dispatcher = self.inner.remote_dispatcher.load();
        let transport_redeliveries_total = self
            .inner
            .metrics
            .ingestor_transport_redeliveries(
                domain,
                ingestor,
                unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                kind,
            )
            .get();
        let decode_rejections_total = self
            .inner
            .metrics
            .ingestor_decode_rejections(
                domain,
                ingestor,
                unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                kind,
            )
            .get();
        let oversized_payloads_total = self
            .inner
            .metrics
            .ingestor_oversized_payloads(
                domain,
                ingestor,
                unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                kind,
            )
            .get();
        let last_decode_rejection = self.last_decode_rejection(&key);
        let rate_limit = self.ingestor_rate_limit_totals(domain, ingestor, unit, kind);
        if !self.inner.executions.contains_key(domain) || !self.inner.ingestors.contains_key(&key) {
            // An ingestor that did not start describes its own start report. One that recorded no
            // failure of its own is not running because its domain's execution failed to build,
            // and describes that build's failure.
            let connection_error = if let Some(error) = transient.error.clone() {
                Some(error)
            } else {
                self.inner
                    .domain_instantiation_errors
                    .get(domain)
                    .map(|error| error.value().clone())
            };
            return Ok(IngestorDescribe {
                source_metrics,
                running: false,
                ready: false,
                quiesce_state: quiesce_state.clone(),
                quiesce_counters,
                transport_redeliveries_total,
                decode_rejections_total,
                last_decode_rejection: last_decode_rejection.clone(),
                oversized_payloads_total,
                memory_backpressure_paused,
                connection_error,
                misconfigured: transient.misconfigured,
                reconnect_backoff: transient.reconnect_backoff.clone(),
                reconnect_wait_millis: transient.reconnect_wait_millis,
                server_backoff: transient.server_backoff.clone(),
                kafka_domain_offsets: None,
                client_producers: self.client_ingestor_gauges(domain, ingestor),
                rate_limit,
            });
        }
        let Some(execution) = self.inner.executions.get(domain) else {
            return Ok(IngestorDescribe {
                source_metrics,
                running: true,
                ready: self.ingestor_ready(domain, ingestor, unit),
                quiesce_state: quiesce_state.clone(),
                quiesce_counters,
                transport_redeliveries_total,
                decode_rejections_total,
                last_decode_rejection: last_decode_rejection.clone(),
                oversized_payloads_total,
                memory_backpressure_paused,
                connection_error: transient.error.clone(),
                misconfigured: transient.misconfigured,
                reconnect_backoff: transient.reconnect_backoff.clone(),
                reconnect_wait_millis: transient.reconnect_wait_millis,
                server_backoff: transient.server_backoff.clone(),
                kafka_domain_offsets: None,
                client_producers: self.client_ingestor_gauges(domain, ingestor),
                rate_limit,
            });
        };
        let kafka_domain_offsets = if let Some(plan) =
            execution.revision.entrypoints.ingestor(ingestor, unit)
            && let IngestorInputPlan::Transport(TransportInputPlan {
                source:
                    IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(
                        KafkaTopicIngestorStartPlan {
                            topic,
                            offsets: KafkaOffsetPlan::Domain(_),
                            instances,
                            ..
                        },
                    )),
                ..
            }) = &plan.input
            && let Some(observation) = execution.revision.partition_topology.sources.get(ingestor)
        {
            Some(kafka_domain_offset_describe_from_topology(
                topic.as_str(),
                *instances,
                observation,
            ))
        } else {
            None
        };
        Ok(IngestorDescribe {
            source_metrics,
            running: true,
            ready: self.ingestor_ready(domain, ingestor, unit),
            quiesce_state,
            quiesce_counters,
            transport_redeliveries_total,
            decode_rejections_total,
            last_decode_rejection,
            oversized_payloads_total,
            memory_backpressure_paused,
            connection_error: transient.error.clone(),
            misconfigured: transient.misconfigured,
            reconnect_backoff: transient.reconnect_backoff.clone(),
            reconnect_wait_millis: transient.reconnect_wait_millis,
            server_backoff: transient.server_backoff.clone(),
            kafka_domain_offsets,
            client_producers: self.client_ingestor_gauges(domain, ingestor),
            rate_limit,
        })
    }

    pub(crate) fn describe_local_lookup(
        &self,
        domain: &DomainName,
        name: &LookupName,
    ) -> error_stack::Result<LocalLookupDescription, RuntimeObservationError> {
        let Some(execution) = self.inner.executions.get(domain) else {
            if let Some(error) = self.inner.domain_instantiation_errors.get(domain) {
                return Err(error_stack::Report::new(
                    RuntimeObservationError::DomainInstantiation {
                        domain: domain.clone(),
                        reason: error.value().clone(),
                    },
                ));
            }
            return Err(error_stack::Report::new(
                RuntimeObservationError::DomainNotInstantiated {
                    domain: domain.clone(),
                },
            ));
        };
        let Some(lookup) = execution.lookups.get(name) else {
            return Err(error_stack::Report::new(
                RuntimeObservationError::LookupNotInstantiated {
                    domain: domain.clone(),
                    lookup: name.clone(),
                },
            ));
        };
        Ok(LocalLookupDescription {
            plan: lookup.plan.clone(),
            entry_count: lookup.entries.len(),
        })
    }

    pub(crate) fn query_local_lookup(
        &self,
        domain: &DomainName,
        name: &LookupName,
        key: &str,
    ) -> error_stack::Result<Option<RuntimeRecordBatch>, RuntimeObservationError> {
        let Some(execution) = self.inner.executions.get(domain) else {
            if let Some(error) = self.inner.domain_instantiation_errors.get(domain) {
                return Err(error_stack::Report::new(
                    RuntimeObservationError::DomainInstantiation {
                        domain: domain.clone(),
                        reason: error.value().clone(),
                    },
                ));
            }
            return Err(error_stack::Report::new(
                RuntimeObservationError::DomainNotInstantiated {
                    domain: domain.clone(),
                },
            ));
        };
        let Some(lookup) = execution.lookups.get(name) else {
            return Err(error_stack::Report::new(
                RuntimeObservationError::LookupNotInstantiated {
                    domain: domain.clone(),
                    lookup: name.clone(),
                },
            ));
        };
        lookup.metrics.observe(1, key.len().arch_into(), None);
        self.branch_metrics_mark(domain, ModelKind::Lookup, name)
            .mark();
        lookup
            .entries
            .get(key)
            .map(|row| lookup.batch.slice(*row, 1))
            .transpose()
            .map_err(|error| {
                error_stack::Report::new(RuntimeObservationError::LookupRecord {
                    domain: domain.clone(),
                    lookup: name.clone(),
                    error,
                })
            })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use ahash::HashMap;
    use fjall::Database;
    use futures_util::FutureExt as _;
    use nervix_models::{
        ClusterNodeName, IngestorName, ModelKind, ModelName, ParseAsType, RelayName,
        SettingDefinition as _,
    };
    use nervix_primitives::sync::Arc;
    use tempfile::tempdir;

    use super::*;
    use crate::{
        metrics::RuntimeMetrics,
        runtime::{RestoreStagingMaxBytes, events::RuntimeErrorEvent},
    };

    #[nervix_primitives::test]
    async fn a_reported_runtime_error_reaches_every_attached_observer() {
        let events = RuntimeEvents::new(
            nervix_models::DataPlaneSettings::default()
                .event_capacity()
                .arch_into(),
        );
        let mut first = events.subscribe();
        let mut second = events.subscribe();

        events.report_error("ingestor 'orders' failed to decode a message");

        for observer in [&mut first, &mut second] {
            nervix_primitives::task::consume_budget().await;
            let RuntimeEvent::Error(message) = observer
                .recv()
                .await
                .expect("an attached observer must receive the report");
            assert_eq!(
                message,
                RuntimeErrorEvent {
                    message: "ingestor 'orders' failed to decode a message".to_string(),
                    error: None,
                }
            );
        }
    }

    #[test]
    fn reporting_a_runtime_error_with_no_observer_attached_still_returns() {
        // The node reports failures before its fan-out task subscribes and after shutdown drops
        // it. Neither window may take the reporting path down with it.
        let events = RuntimeEvents::new(
            nervix_models::DataPlaneSettings::default()
                .event_capacity()
                .arch_into(),
        );

        events.report_error("emitter 'ledger' failed to publish");
    }

    #[nervix_primitives::test]
    async fn an_observer_that_attaches_later_sees_only_what_follows_it() {
        let events = RuntimeEvents::new(
            nervix_models::DataPlaneSettings::default()
                .event_capacity()
                .arch_into(),
        );
        events.report_error("reported before anyone was listening");

        let mut observer = events.subscribe();
        events.report_error("reported after the observer attached");

        let RuntimeEvent::Error(message) = observer
            .recv()
            .await
            .expect("the observer must receive the later report");
        assert_eq!(message.message, "reported after the observer attached");
        assert!(
            observer.recv().now_or_never().is_none(),
            "the bus must not replay reports that predate the observer"
        );
    }
    #[test]
    fn describe_restores_branch_aggregated_metrics_from_store_without_materialized_state() {
        let dir = tempdir().expect("temp dir should open");
        let domain = domain("default");
        let ingestor = named::<IngestorName>("redis_notifications");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: ModelName::from(&ingestor.clone()),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        {
            let db = Database::builder(dir.path())
                .open()
                .expect("db should open");
            let store = RuntimeStateStore::from_database(
                db,
                Executor::default(),
                RestoreStagingMaxBytes::default_value(&()).as_u64(),
                nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
            )
            .expect("state store should open");
            let metrics = RuntimeMetrics::default();
            metrics
                .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                    unit: Unit::SINGLE,
                    domain: &domain,
                    kind: ModelKind::Ingestor,
                    node: &ModelName::from(&ingestor),
                    relay: &named("notifications"),
                    physical_node_id: Some(&ClusterNodeName::parse("node-3").expect("valid name")),
                    direction: "sent",
                    branch: None,
                })
                .observe(19, 1900, None);
            let snapshot = BranchAggregatedRuntimeStateSnapshot {
                metrics: metrics.snapshot_global_unit(
                    &domain,
                    ModelKind::Ingestor,
                    &ModelName::from(&ingestor),
                    Unit::SINGLE,
                ),
            };
            let payload = encode_branch_aggregated_snapshot(&snapshot)
                .expect("branch-aggregated snapshot should encode");
            store
                .persist_latest_snapshot(&placement, 7, &payload)
                .expect("snapshot should persist");
        }

        let db = Database::builder(dir.path())
            .open()
            .expect("db should reopen");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_millis(100))
            .expect("runtime should open persisted state");
        runtime.inner.metrics.register_global_node(
            &domain,
            ModelKind::Ingestor,
            &ModelName::from(&ingestor),
            Some(&ClusterNodeName::parse("node-3").expect("valid name")),
        );

        let rendered = runtime.describe_metrics_for(&domain, "INGESTOR", &ingestor);
        assert!(
            rendered.iter().any(|line| line
                .contains("messages_total sent relay=notifications physical_node=node-3")
                && line.contains("total=19")),
            "expected persisted branch-aggregated metrics before START retry in {rendered:?}"
        );
    }

    #[test]
    fn describe_restores_branch_aggregated_metrics_when_state_lsm_is_current_but_metrics_missing() {
        let dir = tempdir().expect("temp dir should open");
        let domain = domain("default");
        let ingestor = named::<IngestorName>("redis_notifications");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: ModelName::from(&ingestor.clone()),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let db = Database::builder(dir.path())
            .open()
            .expect("db should open");
        let store = RuntimeStateStore::from_database(
            db.clone(),
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .expect("state store should open");
        let persisted_metrics = RuntimeMetrics::default();
        persisted_metrics
            .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                unit: Unit::SINGLE,
                domain: &domain,
                kind: ModelKind::Ingestor,
                node: &ModelName::from(&ingestor),
                relay: &named("notifications"),
                physical_node_id: Some(&ClusterNodeName::parse("node-3").expect("valid name")),
                direction: "sent",
                branch: None,
            })
            .observe(19, 1900, None);
        let snapshot = BranchAggregatedRuntimeStateSnapshot {
            metrics: persisted_metrics.snapshot_global_unit(
                &domain,
                ModelKind::Ingestor,
                &ModelName::from(&ingestor),
                Unit::SINGLE,
            ),
        };
        let payload = encode_branch_aggregated_snapshot(&snapshot)
            .expect("branch-aggregated snapshot should encode");
        store
            .persist_latest_snapshot(&placement, 7, &payload)
            .expect("snapshot should persist");

        let runtime = Runtime::with_persistence(Some(db), Duration::from_millis(100))
            .expect("runtime should open persisted state");
        let stale_state = Arc::new(
            ReplicatedBranchAggregatedState::new(
                placement.clone(),
                Some(ClusterNodeName::parse("node-3").expect("valid name")),
                &RuntimeMetrics::default(),
                store
                    .latest_snapshot(&placement)
                    .expect("snapshot should load"),
            )
            .expect("stale state should initialize"),
        );
        stale_state.mark_metrics_updated();
        runtime
            .inner
            .replicated_branch_aggregated_states
            .insert(placement, stale_state);
        runtime.inner.metrics.register_global_node(
            &domain,
            ModelKind::Ingestor,
            &ModelName::from(&ingestor),
            Some(&ClusterNodeName::parse("node-3").expect("valid name")),
        );

        let rendered = runtime.describe_metrics_for(&domain, "INGESTOR", &ingestor);
        assert!(
            rendered.iter().any(|line| line
                .contains("messages_total sent relay=notifications physical_node=node-3")
                && line.contains("total=19")),
            "expected persisted branch-aggregated metrics despite current stale LSM in \
             {rendered:?}"
        );
    }

    #[rstest::rstest]
    #[case::empty_checkpoint(false)]
    #[case::zero_series(true)]
    fn describing_a_new_ingestor_instance_keeps_its_send_recorders(#[case] has_zero_series: bool) {
        let dir = tempdir().assured("the test can create a state directory");
        let db = Database::builder(dir.path())
            .open()
            .assured("the fixture database opens");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_millis(100))
            .assured("the runtime opens the fixture state store");
        let domain = domain("default");
        let ingestor = named::<IngestorName>("inherited_reader");
        let identifier = ModelName::from(&ingestor);
        let unit = Unit::try_instance(13).assured("partition 13 fits the instance range");
        let owner = ClusterNodeName::parse("node-2").assured("the fixture names a valid owner");
        let relay = named("events");
        let resolve_route = |metrics: &RuntimeMetrics| {
            metrics.resolve_node_batch_metrics(NodeBatchMetricsSpec {
                unit,
                domain: &domain,
                kind: ModelKind::Ingestor,
                node: &identifier,
                relay: &relay,
                physical_node_id: Some(&owner),
                direction: "sent",
                branch: None,
            })
        };
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: identifier.clone(),
            unit,
            branch_key: None,
        };
        let prepared_metrics = RuntimeMetrics::default();
        if has_zero_series {
            resolve_route(&prepared_metrics);
        }
        // Both prepared checkpoints precede the new instance's first measurement.
        let checkpoint = BranchAggregatedRuntimeStateSnapshot {
            metrics: prepared_metrics.snapshot_global_unit(
                &domain,
                ModelKind::Ingestor,
                &identifier,
                unit,
            ),
        };
        let payload = encode_branch_aggregated_snapshot(&checkpoint)
            .assured("the prepared checkpoint encodes");
        runtime
            .inner
            .state_store
            .as_ref()
            .assured("the fixture runtime has a state store")
            .persist_latest_snapshot(&placement, 7, &payload)
            .assured("the prepared checkpoint is written before activation");
        let state = runtime
            .replicated_branch_aggregated_state(placement, Some(owner.clone()), true)
            .assured("the new instance installs the prepared checkpoint");
        let route = resolve_route(&runtime.inner.metrics);

        runtime.describe_ingestor_unit_metrics(&domain, &ingestor, unit);
        route.observe(3, 57, None);
        state.mark_metrics_updated();

        let report = runtime.describe_ingestor_unit_metrics(&domain, &ingestor, unit);
        assert!(
            report.iter().any(|line| line.trim_start().starts_with(
                "messages_total sent relay=events instance=13 physical_node=node-2 total=3 "
            )),
            "expected all three sends on the new instance after inspecting it: {report:?}"
        );
    }

    #[test]
    fn describe_does_not_reapply_equal_lsm_snapshot_over_active_metrics() {
        let dir = tempdir().expect("temp dir should open");
        let domain = domain("default");
        let ingestor = named::<IngestorName>("redis_notifications");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: ModelName::from(&ingestor.clone()),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let db = Database::builder(dir.path())
            .open()
            .expect("db should open");
        let store = RuntimeStateStore::from_database(
            db.clone(),
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .expect("state store should open");
        let persisted_metrics = RuntimeMetrics::default();
        persisted_metrics
            .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                unit: Unit::SINGLE,
                domain: &domain,
                kind: ModelKind::Ingestor,
                node: &ModelName::from(&ingestor),
                relay: &named("notifications"),
                physical_node_id: Some(&ClusterNodeName::parse("node-3").expect("valid name")),
                direction: "sent",
                branch: None,
            })
            .observe(19, 1900, None);
        let snapshot = BranchAggregatedRuntimeStateSnapshot {
            metrics: persisted_metrics.snapshot_global_unit(
                &domain,
                ModelKind::Ingestor,
                &ModelName::from(&ingestor),
                Unit::SINGLE,
            ),
        };
        let payload = encode_branch_aggregated_snapshot(&snapshot)
            .expect("branch-aggregated snapshot should encode");
        store
            .persist_latest_snapshot(&placement, 7, &payload)
            .expect("snapshot should persist");

        let runtime = Runtime::with_persistence(Some(db), Duration::from_millis(100))
            .expect("runtime should open persisted state");
        let state = Arc::new(
            ReplicatedBranchAggregatedState::new(
                placement.clone(),
                Some(ClusterNodeName::parse("node-3").expect("valid name")),
                &RuntimeMetrics::default(),
                store
                    .latest_snapshot(&placement)
                    .expect("snapshot should load"),
            )
            .expect("state should initialize"),
        );
        runtime
            .inner
            .replicated_branch_aggregated_states
            .insert(placement, state);
        runtime
            .inner
            .metrics
            .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                unit: Unit::SINGLE,
                domain: &domain,
                kind: ModelKind::Ingestor,
                node: &ModelName::from(&ingestor),
                relay: &named("notifications"),
                physical_node_id: Some(&ClusterNodeName::parse("node-3").expect("valid name")),
                direction: "sent",
                branch: None,
            })
            .observe(1, 100, None);

        let rendered = runtime.describe_metrics_for(&domain, "INGESTOR", &ingestor);
        assert!(
            rendered.iter().any(|line| line
                .contains("messages_total sent relay=notifications physical_node=node-3")
                && line.contains(" total=1 ")),
            "expected active metrics to remain authoritative for equal LSM in {rendered:?}"
        );
    }

    #[test]
    fn lookup_queries_surface_recorded_domain_instantiation_errors() {
        let runtime = Runtime::new();
        runtime.inner.domain_instantiation_errors.insert(
            domain("default"),
            "failed to build domain execution for 'default': lookup load failed".to_string(),
        );

        let error = runtime
            .query_local_lookup(&domain("default"), &named("zip_codes"), "99926")
            .expect_err("lookup should surface stored instantiation errors");
        let error = error.to_string();

        assert!(error.contains("failed to build domain execution for 'default'"));
        assert!(error.contains("lookup load failed"));
    }

    #[test]
    fn lookup_descriptions_classify_missing_runtime_state() {
        let runtime = Runtime::new();
        let domain = domain("default");
        let lookup = named("zip_codes");
        runtime.inner.domain_instantiation_errors.insert(
            domain.clone(),
            "lookup resource could not be decoded".to_string(),
        );

        let Err(error) = runtime.describe_local_lookup(&domain, &lookup) else {
            panic!("a recorded domain build failure must be preserved");
        };
        assert!(matches!(
            error.current_context(),
            RuntimeObservationError::DomainInstantiation { domain: failed, reason }
                if failed == &domain && reason == "lookup resource could not be decoded"
        ));

        runtime.inner.domain_instantiation_errors.remove(&domain);
        let Err(error) = runtime.describe_local_lookup(&domain, &lookup) else {
            panic!("an absent domain execution must be distinct");
        };
        assert!(matches!(
            error.current_context(),
            RuntimeObservationError::DomainNotInstantiated { domain: failed }
                if failed == &domain
        ));

        install_test_domain_execution(
            &runtime,
            &domain,
            Vec::new(),
            DomainRoutingSnapshot::default(),
        );
        let Err(error) = runtime.describe_local_lookup(&domain, &lookup) else {
            panic!("an absent lookup runtime must be distinct");
        };
        assert!(matches!(
            error.current_context(),
            RuntimeObservationError::LookupNotInstantiated {
                domain: failed_domain,
                lookup: failed_lookup,
            } if failed_domain == &domain && failed_lookup == &lookup
        ));
    }

    #[test]
    fn lookup_queries_classify_missing_runtime_state_and_invalid_rows() {
        let runtime = Runtime::new();
        let domain = domain("default");
        let lookup = named::<LookupName>("zip_codes");

        let error = runtime
            .query_local_lookup(&domain, &lookup, "99926")
            .expect_err("an absent domain execution must fail");
        assert!(matches!(
            error.current_context(),
            RuntimeObservationError::DomainNotInstantiated { domain: failed }
                if failed == &domain
        ));

        install_test_domain_execution(
            &runtime,
            &domain,
            Vec::new(),
            DomainRoutingSnapshot::default(),
        );
        let error = runtime
            .query_local_lookup(&domain, &lookup, "99926")
            .expect_err("an absent lookup runtime must fail");
        assert!(matches!(
            error.current_context(),
            RuntimeObservationError::LookupNotInstantiated {
                domain: failed_domain,
                lookup: failed_lookup,
            } if failed_domain == &domain && failed_lookup == &lookup
        ));

        let schema = test_schema(&[("postal_code", ParseAsType::String)]);
        let batch = schema
            .batch_from_test_rows([[(
                "postal_code".to_string(),
                RuntimeValue::String("99926".to_string()),
            )]])
            .expect("lookup test batch should build");
        let plan = LookupResourcePlan {
            name: lookup.clone(),
            key_field: named("postal_code"),
            resource: ResourceId::new(domain.clone(), named("postal_codes"), 7),
            path: "postal_codes.jsonl".to_string(),
            codec: named("postal_code_codec"),
        };
        let metrics = RuntimeMetrics::default().resolve_global_node_message_metrics(
            &domain,
            ModelKind::Lookup,
            &ModelName::from(&lookup),
            None,
            "received",
        );
        let lookup_runtime = Arc::new(LookupRuntime::new(
            runtime.executor(),
            plan,
            schema,
            batch,
            HashMap::from_iter([("99926".to_string(), 1)]),
            metrics,
        ));
        let mut routing = DomainRoutingSnapshot::default();
        routing.lookups.insert(lookup.clone(), lookup_runtime);
        install_test_domain_execution(&runtime, &domain, Vec::new(), routing);

        let error = runtime
            .query_local_lookup(&domain, &lookup, "99926")
            .expect_err("a lookup index outside the Arrow batch must fail");
        assert!(matches!(
            error.current_context(),
            RuntimeObservationError::LookupRecord {
                domain: failed_domain,
                lookup: failed_lookup,
                ..
            } if failed_domain == &domain && failed_lookup == &lookup
        ));
    }

    #[nervix_primitives::test]
    async fn describe_ingestor_uses_the_current_failure_when_runtime_is_missing() {
        let runtime = Runtime::new();
        let domain = domain("default");
        let ingestor = named("mqtt_notifications");
        let unit = Unit::FIRST_INSTANCE;
        let domain_error = "failed to build domain execution for 'default': lookup load failed";
        let connector_error = "the MQTT broker could not be reached";
        runtime
            .inner
            .domain_instantiation_errors
            .insert(domain.clone(), domain_error.to_string());
        install_test_domain_execution(
            &runtime,
            &domain,
            Vec::new(),
            DomainRoutingSnapshot::default(),
        );

        let describe = || {
            runtime
                .describe_local_ingestor(
                    &domain,
                    &ingestor,
                    unit,
                    nervix_models::IngestorEntityKind::Mqtt(
                        nervix_models::MqttIngestorEntity::Topic,
                    ),
                )
                .expect("describe should succeed")
        };

        let initial = describe();
        assert!(!initial.running);
        assert!(!initial.ready);
        assert_eq!(initial.connection_error.as_deref(), Some(domain_error));

        runtime.record_ingestor_transient_error(&domain, &ingestor, unit, connector_error);
        assert_eq!(
            describe().connection_error.as_deref(),
            Some(connector_error)
        );

        runtime.clear_ingestor_transient_error(&domain, &ingestor, unit);
        assert_eq!(describe().connection_error.as_deref(), Some(domain_error));
    }

    #[nervix_primitives::test]
    async fn a_local_stream_is_described_only_for_a_relay_this_node_instantiates() {
        let runtime = Runtime::new();
        let domain = domain("default");
        let relay = named::<RelayName>("events");
        let not_instantiated = "relay 'events' in domain 'default' is not instantiated";

        let unbuilt = runtime
            .describe_local_stream_exists(&domain, &relay, &None)
            .expect_err("a domain without an execution instantiates no relay");
        assert_eq!(format!("{unbuilt:#}"), not_instantiated);

        install_test_domain_execution(
            &runtime,
            &domain,
            Vec::new(),
            DomainRoutingSnapshot::default(),
        );
        let undeclared = runtime
            .describe_local_stream_exists(&domain, &relay, &None)
            .expect_err("an execution without the relay has no stream for it");
        assert_eq!(format!("{undeclared:#}"), not_instantiated);
    }
}
