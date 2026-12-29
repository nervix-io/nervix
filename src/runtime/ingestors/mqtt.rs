//! MQTT topic ingestor composition from its typed start plan, and the retirement of its input.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided MQTT topic plan to its connector's plan, with one rendered
//!   client configuration per instance that this node's units of the ingestor share, retiring
//!   inputs through their connector plans, in a swap only once it can no longer be undone and in a
//!   rebuild best-effort, and this node's view of the retirements the cluster committed its
//!   instances owe the broker sessions a preceding input left: what this node retired or paid of
//!   them, and the queue through which an instance records its payment.
//! - **Depends on.** The composition path, the MQTT connector, the decided start plan, and
//!   pre-resolved runtime execution handles.
//! - **Must not know.** The MQTT driver, session protocol, Plexus parsing, registry validation, or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{
    ClientResourceMounts, IngestorAckPolicy, IngestorConnector as _, IngestorHost,
    SessionRetirement, SessionRetirementRecordError, SessionRetirementServices,
};
use nervix_connector_mqtt::{
    MqttDefaultClientId, MqttTopicIngestor, MqttTopicIngestorError, MqttTopicIngestorPlan,
    MqttTopicIngestorSessions, MqttTopicIngestorSettings,
};
use nervix_models::{OwedSessionRetirements, RecordGeneration};
use nervix_primitives::sync::{Notify, oneshot};

use super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError, RetiringIngestorInput,
    composition::{BrokerLoop, ComposedUnit, IngestorClient, IngestorComposition, UnitServices},
    connector_host::{IngestorConnectorHost, IngestorEntityServices},
};
use crate::registry::BrokerAcknowledgement;

/// The resolved connector plan of an input this node retires, the resource mounts kept alive while
/// it is used, and the handle through which its connector reaches this node.
struct ResolvedMqttIngestor {
    connector: MqttTopicIngestorPlan,
    /// Keeps the files the connector's configuration names readable.
    _client_mounts: Arc<[Option<Arc<ClientResourceMounts>>]>,
    /// The handle a retirement dials its cleanup connections through.
    host: IngestorConnectorHost,
}

/// Immutable per-instance client material rendered once for a logical ingestor on this node.
pub(super) struct RenderedMqttClient {
    connector: MqttTopicIngestorPlan,
    mounts: Arc<[Option<Arc<ClientResourceMounts>>]>,
}

pub(in crate::runtime) struct PreparedMqttIngestorClient {
    declaration: MqttTopicIngestorStartPlan,
    rendered: Arc<RenderedMqttClient>,
}

impl PreparedMqttIngestorClient {
    pub(in crate::runtime) fn agrees_with(
        &self,
        name: &IngestorName,
        revision: &ExecutionRevision,
    ) -> bool {
        revision.entrypoints.ingestor(name, Unit::FIRST_INSTANCE).is_some_and(|plan|
            matches!(&plan.input, IngestorInputPlan::Transport(input)
                if matches!(&input.source, IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(entity)) if entity == &self.declaration)))
    }
}

const _: () = assert!(matches!(
    MqttTopicIngestor::KIND,
    nervix_models::IngestorEntityKind::Mqtt(nervix_models::MqttIngestorEntity::Topic)
));

/// What retiring some of an input's instances achieved.
struct InstanceRetirements {
    /// The instances whose broker session is gone.
    retired: BTreeSet<u64>,
    /// Why each of the other instances kept its session.
    failures: Vec<Report<MqttTopicIngestorError>>,
}

impl ResolvedMqttIngestor {
    /// Runs at most the declared instance count of cleanup connections concurrently. The resource
    /// mounts remain borrowed until every attempt finishes; every typed failure is returned beside
    /// the instances it did not stop.
    async fn retire_instances(
        &self,
        instances: impl IntoIterator<Item = u64>,
    ) -> InstanceRetirements {
        let mut cleanups = FuturesUnordered::new();
        for instance in instances {
            cleanups.push(async move {
                (
                    instance,
                    self.connector.retire(self.host.handle(), instance).await,
                )
            });
        }
        let mut retirements = InstanceRetirements {
            retired: BTreeSet::new(),
            failures: Vec::new(),
        };
        while let Some((instance, result)) = cleanups.next().await {
            nervix_primitives::task::consume_budget().await;
            match result {
                Ok(()) => {
                    retirements.retired.insert(instance);
                }
                Err(error) => retirements.failures.push(error),
            }
        }
        retirements
    }
}

impl IngestorComposition for MqttTopicIngestorStartPlan {
    type Connector = MqttTopicIngestor;
    type Loop = BrokerLoop;
    type Client = Arc<RenderedMqttClient>;

    fn instances(&self) -> NonZeroU64 {
        self.instances
    }

    fn acknowledgement(&self) -> IngestorAckPolicy {
        match self.acknowledgement {
            Some(policy) => policy.host_policy(),
            None => IngestorAckPolicy::None,
        }
    }

    /// The retirement the unit's instance owes its broker session, as the cluster committed it,
    /// which its connector takes through its handle when it opens.
    async fn services(
        &self,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<UnitServices, IngestorStartError> {
        let session_retirement = unit.runtime.outstanding_mqtt_session_retirement(
            &unit.ingestor.domain,
            &unit.ingestor.name,
            unit.ingestor.instance_index(),
        );
        Ok(UnitServices {
            session_retirement,
            ..UnitServices::default()
        })
    }

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        client: Arc<RenderedMqttClient>,
        _host: &IngestorHost,
    ) -> error_stack::Result<MqttTopicIngestorPlan, IngestorStartError> {
        // The unit's connector takes its read-ahead overflow record, the node's resolver and the
        // retirement it owes its session from its handle, so the rendered plan the units share
        // carries none of them.
        Ok(client.connector.clone())
    }
}

/// An MQTT client's configuration names the instance that connects, and its connector compares the
/// sessions of every instance, so each unit takes the one rendering of them all its node keeps.
impl IngestorClient<MqttTopicIngestorStartPlan> for Arc<RenderedMqttClient> {
    async fn render(
        plan: &MqttTopicIngestorStartPlan,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<Self, IngestorStartError> {
        plan.rendered(runtime, ingestor)
            .await
            .change_context_lazy(|| ingestor.initialize_failure())
    }

    fn mounts(&self, ingestor: &IngestorSpec) -> Option<Arc<ClientResourceMounts>> {
        let instance =
            usize::try_from(ingestor.instance_index()).assured("an ingestor unit index fits usize");
        self.mounts
            .get(instance)
            .assured("rendering retains one mount slot per global instance")
            .clone()
    }
}

impl MqttTopicIngestorStartPlan {
    /// This input's client, rendered once for every instance and kept with the domain's execution
    /// for as long as the execution declares this input.
    async fn rendered(
        &self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<Arc<RenderedMqttClient>, IngestorConnectorStartError> {
        let cached = match runtime.inner.executions.get(&ingestor.domain) {
            Some(execution) => match execution.mqtt_ingestor_clients.get(&ingestor.name) {
                Some(prepared) if prepared.declaration == *self => Some(prepared.rendered.clone()),
                _ => None,
            },
            None => None,
        };
        if let Some(rendered) = cached {
            return Ok(rendered);
        }
        let mut entries = Vec::with_capacity(self.instances.get().arch_into());
        let mut mounts = Vec::with_capacity(self.instances.get().arch_into());
        for index in 0..self.instances.get() {
            nervix_primitives::task::consume_budget().await;
            let resolved = runtime
                .resolve_connector_client_config(
                    &ingestor.domain,
                    MqttTopicIngestor::KIND.connector(),
                    self.client.mount.as_ref(),
                    &self.client.config,
                    index,
                )
                .change_context(IngestorConnectorStartError::ClientConfiguration)?;
            entries.push(resolved.entries);
            mounts.push(resolved.mounts);
        }
        let default_client_id = MqttDefaultClientId::for_ingestor(&ingestor.domain, &ingestor.name);
        let acknowledgement_window = match self.acknowledgement {
            None => None,
            Some(BrokerAcknowledgement::Sequential { .. }) => Some(NonZeroU64::MIN),
            Some(BrokerAcknowledgement::Parallel { max, .. }) => Some(max),
        };
        let connector = MqttTopicIngestorPlan::new(MqttTopicIngestorSettings {
            instances: entries.into(),
            share_group: default_client_id.as_str().to_owned(),
            default_client_id,
            topic: self.topic.as_str().to_string(),
            session: self.session,
            qos: self.qos,
            acknowledgement_window,
        });
        let rendered = Arc::new(RenderedMqttClient {
            connector,
            mounts: mounts.into(),
        });
        if let Some(mut execution) = runtime.inner.executions.get_mut(&ingestor.domain) {
            execution.mqtt_ingestor_clients.insert(
                ingestor.name.clone(),
                PreparedMqttIngestorClient {
                    declaration: self.clone(),
                    rendered: rendered.clone(),
                },
            );
        }
        Ok(rendered)
    }

    /// Resolves this input for a retirement, which connects to its broker sessions itself.
    async fn resolve(
        &self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<ResolvedMqttIngestor, IngestorConnectorStartError> {
        // A cleanup connection takes the resolver from its handle; a node without one refuses the
        // input here, before anything of the connector runs.
        if runtime.dns().is_none() {
            return Err(Report::new(IngestorConnectorStartError::NodeDnsUnavailable));
        }
        let rendered = self.rendered(runtime, ingestor).await?;
        Ok(ResolvedMqttIngestor {
            connector: rendered.connector.clone(),
            _client_mounts: rendered.mounts.clone(),
            host: runtime.ingestor_connector_host(ingestor, IngestorEntityServices::default()),
        })
    }

    /// Retires, best-effort and through the instances of `units` that end here, the broker sessions
    /// this input leaves behind once nothing puts it back, and reports every failure: those
    /// `replacement` does not keep with the same subscription, or all of them when the change
    /// removes the input.
    pub(super) async fn retire_obsolete(
        &self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
        units: &[Unit],
        replacement: Option<&Self>,
    ) {
        let ending = MqttInputTransition::instances_of(units);
        match MqttInputTransition::resolve(runtime, ingestor, ending, self, replacement).await {
            Ok(transition) => {
                transition.retire_ended(runtime).await;
            }
            Err(error) => runtime.events().report_error(format!("{error:#}")),
        }
    }

    /// Prepares the replacement of this input while the swap that replaces it can still be undone.
    /// It cleans only the replacement's changed sessions at a broker session this input never
    /// connects, so everything this input keeps at its broker stays for a restored previous
    /// ingestor. The first failure fails the swap. A configuration of this input that no longer
    /// resolves leaves every changed session to clean; the retirement that follows the swap
    /// reports it.
    pub(super) async fn prepare_replacement(
        &self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
        units: &[Unit],
        replacement: Option<&Self>,
    ) -> error_stack::Result<(), RuntimeError> {
        let ending = MqttInputTransition::instances_of(units);
        let transition =
            MqttInputTransition::resolve(runtime, ingestor, ending, self, replacement).await?;
        transition.prepare_replacement(runtime).await
    }

    /// Retires this replaced input's broker sessions once the swap that replaced it can no longer
    /// be undone, before the replacement starts, and reports every failure. Returns the
    /// replacement's instances whose broker session now holds no subscription the replacement does
    /// not declare.
    pub(super) async fn retire_after_swap(
        &self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
        units: &[Unit],
        replacement: Option<&Self>,
    ) -> BTreeSet<u64> {
        let ending = MqttInputTransition::instances_of(units);
        let resolved =
            MqttInputTransition::resolve(runtime, ingestor, ending, self, replacement).await;
        let transition = match resolved {
            Ok(transition) => transition,
            Err(error) => {
                runtime.events().report_error(format!("{error:#}"));
                return BTreeSet::new();
            }
        };
        let retired = transition.retire_ended(runtime).await;
        transition.clean_replacement_instances(&retired)
    }

    /// The MQTT topic input `revision` declares for the ingestor `name`, if it reads one.
    fn declared_in<'revision>(
        revision: &'revision ExecutionRevision,
        name: &IngestorName,
    ) -> Option<&'revision Self> {
        let plan = revision.entrypoints.ingestor(name, Unit::FIRST_INSTANCE)?;
        let IngestorInputPlan::Transport(input) = &plan.input else {
            return None;
        };
        let IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(declaration)) = &input.source
        else {
            return None;
        };
        Some(declaration)
    }
}

/// One MQTT input's replacement on this node: both inputs resolved, and the replaced input's
/// instances the transition concerns here.
struct MqttInputTransition {
    domain: DomainName,
    ingestor: IngestorName,
    /// The replaced input with validated sessions, or why its configuration no longer serves.
    previous: error_stack::Result<ResolvedMqttIngestor, RuntimeError>,
    /// The replacement with validated sessions, absent when the input is removed.
    replacement: Option<ResolvedMqttIngestor>,
    ending: BTreeSet<u64>,
}

impl MqttInputTransition {
    /// The instance indices of an MQTT input's `units`.
    fn instances_of(units: &[Unit]) -> BTreeSet<u64> {
        let mut instances = BTreeSet::new();
        for unit in units {
            let index = match unit.kind() {
                nervix_models::UnitKind::Instance(index) => index,
                _ => unreachable!("MQTT plans declare instance units"),
            };
            instances.insert(index);
        }
        instances
    }

    /// Resolves both inputs and validates their sessions, for the replaced input's `ending`
    /// instances. The replacement must resolve; the replaced input's failure is kept for the step
    /// that reports it.
    async fn resolve(
        runtime: &Runtime,
        ingestor: &IngestorSpec,
        ending: BTreeSet<u64>,
        previous: &MqttTopicIngestorStartPlan,
        replacement: Option<&MqttTopicIngestorStartPlan>,
    ) -> error_stack::Result<Self, RuntimeError> {
        let context = || RuntimeError::RetireIngestorEntity {
            domain: ingestor.domain.clone(),
            ingestor: ingestor.name.clone(),
        };
        let replacement = match replacement {
            Some(replacement) => {
                let resolved = replacement
                    .resolve(runtime, ingestor)
                    .await
                    .change_context_lazy(context)?;
                resolved.connector.sessions().change_context_lazy(context)?;
                Some(resolved)
            }
            None => None,
        };
        // An invalid or unavailable previous configuration remains a reported cleanup failure.
        // The explicitly supplied replacement is prepared independently at its own endpoint.
        let previous = match previous.resolve(runtime, ingestor).await {
            Ok(resolved) => {
                let validation = resolved.connector.sessions().map(|_sessions| ());
                match validation {
                    Ok(()) => Ok(resolved),
                    Err(error) => Err(error.change_context(context())),
                }
            }
            Err(error) => Err(error.change_context(context())),
        };
        Ok(Self {
            domain: ingestor.domain.clone(),
            ingestor: ingestor.name.clone(),
            previous,
            replacement,
            ending,
        })
    }

    fn context(&self) -> RuntimeError {
        RuntimeError::RetireIngestorEntity {
            domain: self.domain.clone(),
            ingestor: self.ingestor.clone(),
        }
    }

    /// Reports why the replaced input's configuration no longer serves, when it does not.
    fn report_previous_failure(&self, runtime: &Runtime) {
        if let Err(error) = &self.previous {
            runtime.events().report_error(format!("{error:#}"));
        }
    }

    /// The replaced input's sessions, absent when its configuration no longer serves.
    fn previous_sessions(&self) -> Option<MqttTopicIngestorSessions<'_>> {
        let Ok(previous) = &self.previous else {
            return None;
        };
        let sessions = previous
            .connector
            .sessions()
            .verified("resolving the transition validated the replaced input's sessions");
        Some(sessions)
    }

    /// The replacement's sessions, absent when the input is removed.
    fn replacement_sessions(&self) -> Option<MqttTopicIngestorSessions<'_>> {
        let replacement = self.replacement.as_ref()?;
        let sessions = replacement
            .connector
            .sessions()
            .verified("resolving the transition validated the replacement's sessions");
        Some(sessions)
    }

    /// Reports why the replaced input's configuration no longer serves, when it does not, and
    /// retires its ending instances' sessions as [`Self::retire_previous`] does.
    async fn retire_ended(&self, runtime: &Runtime) -> BTreeSet<u64> {
        self.report_previous_failure(runtime);
        self.retire_previous(runtime).await
    }

    /// Retires every session of the replaced input's ending instances that the replacement does
    /// not keep with the same subscription, best-effort, and reports every failure. Returns the
    /// instances whose session is gone.
    async fn retire_previous(&self, runtime: &Runtime) -> BTreeSet<u64> {
        let Ok(previous) = &self.previous else {
            return BTreeSet::new();
        };
        let Some(sessions) = self.previous_sessions() else {
            return BTreeSet::new();
        };
        let replacement_sessions = self.replacement_sessions();
        let mut instances = BTreeSet::new();
        for instance in sessions.retiring_instances(replacement_sessions.as_ref()) {
            if !self.ending.contains(&instance) {
                continue;
            }
            // A unit whose live listener is parked for an overlap handover unsubscribes and closes
            // its own clean session once the replacement completes SUBACK; connecting a cleanup
            // client with the same client_id here would kick the parked listener off the broker
            // and create a zero-subscriber gap.
            if let Ok(unit) = Unit::try_instance(instance)
                && runtime
                    .ingestor_quiesce_control(&self.domain, &self.ingestor, unit)
                    .is_some_and(|control| control.listener_replacement.retains_listener())
            {
                continue;
            }
            instances.insert(instance);
        }
        let retirements = previous.retire_instances(instances).await;
        for error in retirements.failures {
            nervix_primitives::task::consume_budget().await;
            let error = error.change_context(self.context());
            runtime.events().report_error(format!("{error:#}"));
        }
        retirements.retired
    }

    /// The replacement's changed sessions of the ending instances at a broker session the previous
    /// input never connects. Without the replaced input's sessions every changed session counts as
    /// unshared.
    fn unshared_replacement_instances(&self) -> BTreeSet<u64> {
        let Some(sessions) = self.replacement_sessions() else {
            return BTreeSet::new();
        };
        let previous_sessions = self.previous_sessions();
        let unshared = sessions.unshared_instances(previous_sessions.as_ref());
        let mut instances = BTreeSet::new();
        for instance in sessions.retiring_instances(previous_sessions.as_ref()) {
            if self.ending.contains(&instance) && unshared.contains(&instance) {
                instances.insert(instance);
            }
        }
        instances
    }

    /// Cleans the replacement's changed sessions at a broker session the previous input never
    /// connects, so the replacement starts from a clean session at its endpoint even when cleanup
    /// at the preceding endpoint failed. Sessions unchanged by the transition stay. The first
    /// failure is returned and the others are reported.
    async fn prepare_replacement(
        &self,
        runtime: &Runtime,
    ) -> error_stack::Result<(), RuntimeError> {
        let Some(replacement) = self.replacement.as_ref() else {
            return Ok(());
        };
        let instances = self.unshared_replacement_instances();
        let retirements = replacement.retire_instances(instances).await;
        self.fail_on_first(runtime, retirements.failures).await
    }

    /// Fails with the first of `failures`, reporting the others.
    async fn fail_on_first(
        &self,
        runtime: &Runtime,
        failures: Vec<Report<MqttTopicIngestorError>>,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut first_failure = None;
        for error in failures {
            nervix_primitives::task::consume_budget().await;
            let error = error.change_context(self.context());
            if first_failure.is_none() {
                first_failure = Some(error);
            } else {
                runtime.events().report_error(format!("{error:#}"));
            }
        }
        match first_failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// The replacement's instances whose broker session holds no subscription the replacement does
    /// not declare, once the swap prepared the replacement and `retired` the replaced input's
    /// sessions: the unshared sessions its preparation cleaned, and the sessions it shares with a
    /// retired instance. Without the replaced input's sessions it claims none.
    fn clean_replacement_instances(&self, retired: &BTreeSet<u64>) -> BTreeSet<u64> {
        let Some(sessions) = self.replacement_sessions() else {
            return BTreeSet::new();
        };
        let Some(previous_sessions) = self.previous_sessions() else {
            return BTreeSet::new();
        };
        let mut clean = sessions.instances_sharing(&previous_sessions, retired);
        clean.extend(self.unshared_replacement_instances());
        clean
    }
}

impl Runtime {
    /// The unit of the MQTT ingestor `name`'s instance `instance`, absent for an index no unit
    /// can have.
    fn mqtt_instance_unit(name: &IngestorName, instance: u64) -> Option<NodeUnitRef> {
        let unit = Unit::try_instance(instance).ok()?;
        let node = NodeRef::new(ModelKind::Ingestor, ModelName::from(name));
        Some(NodeUnitRef::new(node, unit))
    }

    /// Takes, for every domain, the retirements the cluster committed its MQTT ingestor instances
    /// owe, before any instance of this application starts. A debt this node already settled under
    /// the same generation stays settled; a settlement whose debt the cluster no longer owes goes.
    pub(in crate::runtime) fn sync_mqtt_session_retirements(
        &self,
        committed: &BTreeMap<DomainName, OwedSessionRetirements>,
    ) {
        self.inner.mqtt_session_retirements.sync(committed);
    }

    /// The retirement the instance `instance` of the MQTT ingestor `ingestor` still owes its broker
    /// session here before it subscribes, if it owes one.
    pub(super) fn outstanding_mqtt_session_retirement(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        instance: u64,
    ) -> Option<SessionRetirement> {
        let unit = Self::mqtt_instance_unit(ingestor, instance)?;
        let owed = self.inner.mqtt_session_retirements.owed(domain, &unit)?;
        let record = NodeSessionRetirementRecord {
            runtime: self.clone(),
            domain: domain.clone(),
            unit,
            generation: owed.generation,
        };
        match owed.settlement {
            OwedSettlement::Unretired => Some(SessionRetirement::owed(record)),
            OwedSettlement::RetiredHere => Some(SessionRetirement::retired_by_host(record)),
        }
    }

    /// How far this node settled what the instance `instance` of the MQTT ingestor `ingestor` owes
    /// its broker session, absent when it owes nothing here.
    #[cfg(test)]
    pub(in crate::runtime) fn mqtt_session_settlement(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        instance: u64,
    ) -> Option<OwedSettlement> {
        let unit = Self::mqtt_instance_unit(ingestor, instance)?;
        let owed = self.inner.mqtt_session_retirements.owed(domain, &unit)?;
        Some(owed.settlement)
    }

    /// Records that this node retired the broker sessions of the instances `instances` of the MQTT
    /// ingestor `name`, so an instance of them that starts here and owes its session a retirement
    /// only records it.
    pub(super) fn record_retired_mqtt_sessions(
        &self,
        domain: &DomainName,
        name: &IngestorName,
        instances: &BTreeSet<u64>,
    ) {
        for instance in instances {
            let Some(unit) = Self::mqtt_instance_unit(name, *instance) else {
                continue;
            };
            self.inner
                .mqtt_session_retirements
                .retired_here(domain, &unit);
        }
    }

    /// Takes every payment this node's MQTT ingestor instances are waiting to have recorded.
    pub(crate) fn take_mqtt_session_retirement_payments(
        &self,
    ) -> Vec<MqttSessionRetirementPayment> {
        self.inner.mqtt_session_retirements.take_payments()
    }

    /// Waits until an instance of this node asks for a payment to be recorded.
    pub(crate) async fn mqtt_session_retirement_payment_requested(&self) {
        self.inner
            .mqtt_session_retirements
            .payment_requested
            .notified()
            .await;
    }

    /// Retires, best-effort, the obsolete broker sessions of the MQTT topic ingestors a domain
    /// rebuild replaces on this node, through the instances that end here, and records which of
    /// their replacements' sessions this node retired. Nothing puts the previous execution back,
    /// so none of this fails the rebuild: a broker that does not answer leaves the session owed to
    /// the instance that starts next, as the cluster committed.
    ///
    /// The ingestors retire at once, so the rebuild waits for brokers that do not answer no longer
    /// than the budget of one connection, however many ingestors it replaces. It opens at most one
    /// connection for each instance that ended here.
    pub(in crate::runtime) async fn retire_rebuilt_mqtt_inputs(
        &self,
        desired: Option<&ExecutionRevision>,
        retiring: BTreeMap<IngestorName, RetiringIngestorInput>,
    ) {
        let mut retirements = FuturesUnordered::new();
        for (name, retirement) in retiring {
            let Some(preceding) = retirement.mqtt_previous().cloned() else {
                continue;
            };
            let replacement = desired
                .and_then(|desired| MqttTopicIngestorStartPlan::declared_in(desired, &name))
                .cloned();
            retirements.push(Box::pin(self.retire_rebuilt_mqtt_ingestor(
                preceding,
                replacement,
                retirement,
            )));
        }
        while retirements.next().await.is_some() {
            nervix_primitives::task::consume_budget().await;
        }
    }

    /// Retires and records what [`Self::retire_rebuilt_mqtt_inputs`] does for one ingestor.
    async fn retire_rebuilt_mqtt_ingestor(
        &self,
        preceding: MqttTopicIngestorStartPlan,
        replacement: Option<MqttTopicIngestorStartPlan>,
        retirement: RetiringIngestorInput,
    ) {
        let ingestor = &retirement.previous.ingestor;
        let ending = MqttInputTransition::instances_of(&retirement.units);
        let resolved =
            MqttInputTransition::resolve(self, ingestor, ending, &preceding, replacement.as_ref())
                .await;
        let transition = match resolved {
            Ok(transition) => transition,
            Err(error) => {
                self.events().report_error(format!("{error:#}"));
                return;
            }
        };
        let retired = transition.retire_ended(self).await;
        let clean = transition.clean_replacement_instances(&retired);
        self.record_retired_mqtt_sessions(&ingestor.domain, &ingestor.name, &clean);
    }
}

/// How far this node settled a retirement the cluster committed an instance owes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum OwedSettlement {
    /// Nothing here retired the session.
    Unretired,
    /// This node retired the session, and no instance has recorded that yet.
    RetiredHere,
}

/// One retirement an instance owes, as this node reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct OwedRetirement {
    /// The generation of the Models write the debt arose at.
    generation: RecordGeneration,
    settlement: OwedSettlement,
}

/// What this node settled of one committed debt. A settlement under another generation than the
/// committed debt's belongs to an earlier debt and settles nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalSettlement {
    /// This node retired the session; the debt is still to be recorded.
    Retired { generation: RecordGeneration },
    /// The cluster committed the payment, which this node may not have applied yet.
    Paid { generation: RecordGeneration },
}

/// The retirements the MQTT ingestor instances of each domain owe their broker sessions, as the
/// cluster committed them and as this node settled them, and where an instance records its payment.
///
/// Schedule application replaces the committed debts with each runtime state it applies, before
/// any instance of that application starts, and an instance reads its own once as it starts. A
/// payment this node made stays settled until the cluster no longer owes the debt, so an instance
/// that starts again before this node applied the payment does not retire the session it may
/// already have subscribed in.
pub(in crate::runtime) struct MqttSessionRetirements {
    committed: DashMap<DomainName, OwedSessionRetirements, RandomState>,
    settled: DashMap<DomainNodeUnitRef, LocalSettlement, RandomState>,
    /// The payments instances wait to have recorded, one per instance unit: an instance asks for
    /// one at a time, so this holds no more than the node runs MQTT instances.
    payments: DashMap<DomainNodeUnitRef, MqttSessionRetirementPayment, RandomState>,
    /// Wakes the owner that takes `payments`.
    payment_requested: Notify,
}

impl Default for MqttSessionRetirements {
    fn default() -> Self {
        Self {
            committed: DashMap::default(),
            settled: DashMap::default(),
            payments: DashMap::default(),
            payment_requested: Notify::new(),
        }
    }
}

impl MqttSessionRetirements {
    fn key(domain: &DomainName, unit: &NodeUnitRef) -> DomainNodeUnitRef {
        let entity =
            DomainNodeRef::node_in(domain.clone(), unit.node.kind, unit.node.identifier.clone());
        DomainNodeUnitRef::new(entity, unit.unit)
    }

    fn sync(&self, committed: &BTreeMap<DomainName, OwedSessionRetirements>) {
        self.committed
            .retain(|domain, _| committed.contains_key(domain));
        for (domain, owed) in committed {
            self.committed.insert(domain.clone(), owed.clone());
        }
        self.settled.retain(|key, settlement| {
            let generation = match settlement {
                LocalSettlement::Retired { generation } | LocalSettlement::Paid { generation } => {
                    *generation
                }
            };
            let unit = NodeUnitRef::new(key.entity.node.clone(), key.unit);
            match committed.get(&key.entity.domain) {
                Some(owed) => owed.owed(&unit) == Some(generation),
                None => false,
            }
        });
    }

    /// The retirement `unit` of `domain` owes, unless the cluster owes none or this node paid it.
    fn owed(&self, domain: &DomainName, unit: &NodeUnitRef) -> Option<OwedRetirement> {
        let generation = self.committed.get(domain)?.owed(unit)?;
        let settled = self
            .settled
            .get(&Self::key(domain, unit))
            .map(|settlement| *settlement);
        let settlement = match settled {
            Some(LocalSettlement::Paid { generation: paid }) if paid == generation => return None,
            Some(LocalSettlement::Retired {
                generation: retired,
            }) if retired == generation => OwedSettlement::RetiredHere,
            Some(LocalSettlement::Paid { .. } | LocalSettlement::Retired { .. }) | None => {
                OwedSettlement::Unretired
            }
        };
        Some(OwedRetirement {
            generation,
            settlement,
        })
    }

    /// Records that this node retired the session of `unit`, if the unit owes it a retirement.
    fn retired_here(&self, domain: &DomainName, unit: &NodeUnitRef) {
        let Some(generation) = self.committed.get(domain).and_then(|owed| owed.owed(unit)) else {
            return;
        };
        self.settled.insert(
            Self::key(domain, unit),
            LocalSettlement::Retired { generation },
        );
    }

    /// Records that the cluster committed the payment of `unit`'s debt of `generation`.
    fn paid(&self, domain: &DomainName, unit: &NodeUnitRef, generation: RecordGeneration) {
        self.settled.insert(
            Self::key(domain, unit),
            LocalSettlement::Paid { generation },
        );
    }

    /// Leaves `payment` for the owner that commits payments. A payment the same unit asked for
    /// earlier, whose instance has stopped waiting, is answered as stopped.
    fn request_payment(&self, payment: MqttSessionRetirementPayment) {
        let key = Self::key(&payment.domain, &payment.unit);
        if let Some(earlier) = self.payments.insert(key, payment) {
            earlier.answer(Err(Report::new(MqttSessionRetirementPaymentError::Stopped)));
        }
        self.payment_requested.notify_one();
    }

    fn take_payments(&self) -> Vec<MqttSessionRetirementPayment> {
        let units = self
            .payments
            .iter()
            .map(|payment| payment.key().clone())
            .collect::<Vec<_>>();
        let mut taken = Vec::with_capacity(units.len());
        for unit in units {
            if let Some((_, payment)) = self.payments.remove(&unit) {
                taken.push(payment);
            }
        }
        taken
    }
}

/// Why the cluster did not record a payment. Its cause is beneath.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum MqttSessionRetirementPaymentError {
    #[error("the cluster did not record the payment")]
    NotRecorded,
    #[error("the payment was dropped before it was answered")]
    Stopped,
}

/// A request to record, through the cluster, that an MQTT ingestor instance retired the broker
/// session it owed a retirement since the Models write of `generation`. Its owner answers once the
/// record is committed, or with why it is not.
pub(crate) struct MqttSessionRetirementPayment {
    pub(crate) domain: DomainName,
    pub(crate) unit: NodeUnitRef,
    pub(crate) generation: RecordGeneration,
    answer: oneshot::Sender<Result<(), Report<MqttSessionRetirementPaymentError>>>,
}

impl MqttSessionRetirementPayment {
    /// Answers the instance that waits on this payment. An instance that stopped waiting needs no
    /// answer.
    pub(crate) fn answer(self, outcome: Result<(), Report<MqttSessionRetirementPaymentError>>) {
        nervix_recovery::NoReceiver::means_peer_left(
            self.answer.send(outcome),
            "MQTT session retirement payment waiter",
        );
    }
}

/// How an instance of this node records that it retired the broker session it owed a retirement.
struct NodeSessionRetirementRecord {
    runtime: Runtime,
    domain: DomainName,
    unit: NodeUnitRef,
    generation: RecordGeneration,
}

impl std::fmt::Debug for NodeSessionRetirementRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NodeSessionRetirementRecord")
            .field("domain", &self.domain)
            .field("unit", &self.unit)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl SessionRetirementServices for NodeSessionRetirementRecord {
    async fn record_retired(&self) -> Result<(), Report<SessionRetirementRecordError>> {
        let (answer, answered) = oneshot::channel();
        let payment = MqttSessionRetirementPayment {
            domain: self.domain.clone(),
            unit: self.unit.clone(),
            generation: self.generation,
            answer,
        };
        let retirements = &self.runtime.inner.mqtt_session_retirements;
        retirements.request_payment(payment);
        let outcome = match answered.await {
            Ok(outcome) => outcome,
            Err(_) => Err(Report::new(MqttSessionRetirementPaymentError::Stopped)),
        };
        outcome.change_context(SessionRetirementRecordError)?;
        retirements.paid(&self.domain, &self.unit, self.generation);
        Ok(())
    }
}

#[cfg(test)]
#[path = "mqtt_tests.rs"]
mod tests;
