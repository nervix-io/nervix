//! The registry's view of the committed graph definitions, and the planning of changes to them.
//!
//! Layer: decisions.
//!
//! - **Owns.** The one immutable view of every domain's Models and active graph that this node
//!   built from one admitted Raft revision and its committed cluster parameters, the staged build
//!   that rebuilds one domain at a time and keeps each domain whose Models did not change, the
//!   publication that never lets a view of an older revision replace a newer one, the reads every
//!   view serves, and the planning of a mutation batch against captured Models.
//! - **Depends on.** The domain state for validation, the committed schedule of the vocabulary and
//!   the atomic publication of the execution primitives.
//! - **Must not know.** How the revision was admitted, how a caller waits for a view, or how a
//!   runtime change is applied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "the registry view belongs to the control-plane decision boundary"
    )
)]

use std::{cell::OnceCell, collections::BTreeMap, num::NonZeroU64};

use ahash::{HashMap, HashSet};
use error_stack::{Report, ResultExt};
use meticulous::OptionExt;
#[cfg(test)]
use nervix_models::{AlterRelay, DropModel};
use nervix_models::{
    ClusterParameterValues, ClusterSchedule, CreateCodec, CreateEmitter, CreateRelay, CreateSchema,
    CreateWindowProcessor, DomainName, EmitterPayloadPresentation, FieldName, HostnameOwners,
    Model, ModelIndex, ModelKind, ModelName, NodeRef, RelayName, RequestedResourceVersion,
    SchemaField, TransactionModelTransition, UniquelyKindedModel,
};
use nervix_primitives::{
    publication::ArcSwapOption,
    sync::{Arc, StdArc},
};
use nervix_vm::{
    AssignmentTypes, FrontendError, FrontendErrorKind, FrontendResult,
    program::Span,
    window::{WindowAggregateProgram, lower_window_assignments},
};
use tracing::{info, warn};

use crate::registry::{
    domain_state::{DomainState, in_node_order},
    error::RegistryError,
    graph::ActiveGraph,
    model_run::AppliedModelRun,
    mutation::{
        PlannedMutations, RegistryMutation, RegistryPersistMutation, TransactionMutationPreflight,
        classify_quiesce,
    },
    placement::PlacementPlan,
    validation::connector::validate_vhost_hostname_claims,
};

/// Why applying one alteration of a batch discards its outcome.
/// See [`RegistryMutation::apply_alteration`].
pub(in crate::registry) const ALTERATIONS_ARE_VALIDATED_ON_THE_FINAL_MODELS: &str =
    "an alteration the batch later repairs is applied against the final models, where a rejection \
     can name the statement that caused it";

/// The view this node published last, and none before it installed its first admitted revision.
///
/// The registry keeps no copy of its own: every view comes from one revision the cluster
/// confirmed, so a node that has not caught up with a majority since it started has no view to
/// read, and a view never mixes the Models of two revisions.
pub(crate) struct Registry {
    published: ArcSwapOption<RegistryView>,
}

/// Which admitted state a view describes.
///
/// Both parts only grow along one cluster's applied log, so a view of a later read of the log
/// replaces a view of an earlier one, and a view never replaces one of the same state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RegistryRevision {
    /// The applied log index of the newest schedule or domain change the state holds.
    runtime: u64,
    /// The revision of the state's committed cluster parameters, which change without a schedule
    /// or domain change.
    parameters: NonZeroU64,
}

impl RegistryRevision {
    pub(crate) fn new(runtime: u64, parameters: NonZeroU64) -> Self {
        Self {
            runtime,
            parameters,
        }
    }

    /// The runtime revision: the applied log index of the newest schedule or domain change.
    pub(crate) fn runtime(self) -> u64 {
        self.runtime
    }

    /// The revision of the committed cluster parameters the view was built with.
    pub(crate) fn parameters(self) -> NonZeroU64 {
        self.parameters
    }

    /// Whether a view of this revision replaces a view of `published`: it is newer in one part and
    /// older in neither. An installer that read an older state never replaces a newer view, and two
    /// views of one state never replace each other.
    pub(crate) fn supersedes(self, published: Self) -> bool {
        let neither_older =
            self.runtime >= published.runtime && self.parameters >= published.parameters;
        neither_older && self != published
    }
}

/// Every domain's Models and active graph as one admitted revision holds them, with the
/// revision's committed cluster parameters. A domain without Models has no entry.
#[derive(Debug)]
pub(crate) struct RegistryView {
    revision: RegistryRevision,
    parameters: ClusterParameterValues,
    domains: BTreeMap<DomainName, Arc<DomainState>>,
}

/// What publishing a view did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ViewPublication {
    /// The view replaced the one published before it, or is the first.
    Published,
    /// A view of the same or a newer revision was published already, and stays.
    Superseded { published: RegistryRevision },
}

/// The view of one admitted revision while it is built, one domain at a time.
pub(crate) struct ViewStage {
    revision: RegistryRevision,
    parameters: ClusterParameterValues,
    /// The view published when the stage began. A domain it holds with the same Models keeps its
    /// built state.
    base: Option<StdArc<RegistryView>>,
    /// The domains still to build, in name order, each with the Models the revision gives it.
    pending: std::collections::btree_map::IntoIter<DomainName, ModelIndex>,
    built: BTreeMap<DomainName, Arc<DomainState>>,
    /// The domains whose graph this stage built from their Models.
    rebuilt: Vec<DomainName>,
    /// How many domains kept the state of the base view.
    reused: usize,
}

/// A domain of a committed revision whose Models do not build into a graph on this node.
///
/// The revision was committed, so the Models passed validation before it, on this version or on
/// another one. The build reads only the revision's Models and cluster parameters, so building the
/// same revision again refuses it again.
#[derive(Debug)]
pub(crate) struct RefusedDomain {
    pub(crate) domain: DomainName,
    /// The validation failure, which names the entities it is about.
    pub(crate) cause: Report<RegistryError>,
}

/// A finished stage: the view and what building it took.
pub(crate) struct StagedView {
    pub(crate) view: RegistryView,
    /// The domains whose graph the stage built from their Models, in name order.
    pub(crate) rebuilt: Vec<DomainName>,
    /// How many domains kept the state of the view published when the stage began.
    pub(crate) reused: usize,
}

pub(crate) struct WindowConfiguration {
    pub(crate) processor: CreateWindowProcessor,
    pub(crate) aggregate: WindowAggregateProgram,
}

/// The execution graph one registry state gives a domain. It is `None` when the domain has nothing
/// left to run, and for a planned batch that changes no Model.
#[derive(Debug, Clone)]
pub(crate) struct RuntimeChanges {
    pub(crate) graph: Option<ActiveGraph>,
}

impl Registry {
    /// A registry that has published no view: this node has installed no admitted revision yet.
    pub(crate) fn new() -> Self {
        Self {
            published: ArcSwapOption::empty(),
        }
    }

    /// The view this node published last, or none before it installed its first admitted
    /// revision.
    pub(crate) fn view(&self) -> Option<StdArc<RegistryView>> {
        self.published.load_full()
    }

    /// Starts building the view of the admitted state `schedule` belongs to. The stage keeps the
    /// built state of every domain the view published now holds with the same Models.
    pub(crate) fn stage(
        &self,
        revision: RegistryRevision,
        parameters: &ClusterParameterValues,
        schedule: &ClusterSchedule,
    ) -> ViewStage {
        let mut domains = BTreeMap::new();
        for (domain, scheduled) in &schedule.domains {
            let models = scheduled
                .schedule
                .nodes
                .values()
                .map(|node| node.config.as_ref().clone())
                .collect::<ModelIndex>();
            if models.is_empty() {
                continue;
            }
            domains.insert(domain.clone(), models);
        }
        ViewStage {
            revision,
            parameters: *parameters,
            base: self.view(),
            pending: domains.into_iter(),
            built: BTreeMap::new(),
            rebuilt: Vec::new(),
            reused: 0,
        }
    }

    /// Publishes `view` unless a view of the same or a newer revision is published already.
    pub(crate) fn publish(&self, view: RegistryView) -> ViewPublication {
        let candidate = StdArc::new(view);
        let mut outcome = ViewPublication::Published;
        self.published.rcu(|current| match current {
            Some(published) if !candidate.revision.supersedes(published.revision) => {
                outcome = ViewPublication::Superseded {
                    published: published.revision,
                };
                current.clone()
            }
            Some(_) | None => {
                outcome = ViewPublication::Published;
                Some(StdArc::clone(&candidate))
            }
        });
        outcome
    }

    /// Plans one direct model batch from its caller's captured Models and parameters.
    ///
    /// The snapshot owns both inputs, so runtime policy installation and the published view cannot
    /// select a different model set or policy between validation and schedule publication.
    pub(crate) fn plan_snapshot_mutations_with_parameters(
        domain: &DomainName,
        base_models: ModelIndex,
        parameters: &ClusterParameterValues,
        owners: &HostnameOwners,
        mutations: &[RegistryMutation],
    ) -> Result<PlannedMutations, Report<RegistryError>> {
        Ok(Self::plan_mutations_against(
            domain,
            mutations,
            "mixed mutation batch",
            parameters,
            owners,
            false,
            base_models,
        )?
        .planned
        .verified(
            "this call disallows an incomplete candidate, and only that path returns no plan",
        ))
    }

    /// Plans one transaction model run against the exact Models captured by its caller.
    ///
    /// The owned base keeps the decision independent of the published view. Transaction planning
    /// can therefore advance several commit steps in written order without reading a newer view
    /// between them.
    pub(crate) fn preflight_transaction_mutations_against(
        domain: &DomainName,
        base_models: ModelIndex,
        parameters: &ClusterParameterValues,
        owners: &HostnameOwners,
        mutations: &[RegistryMutation],
        allow_incomplete_candidate: bool,
    ) -> Result<TransactionMutationPreflight, Report<RegistryError>> {
        Self::plan_mutations_against(
            domain,
            mutations,
            "ordered transaction planning",
            parameters,
            owners,
            allow_incomplete_candidate,
            base_models,
        )
    }

    /// Plans `mutations` of `domain` against `current_models`. A vhost the batch gives the domain may
    /// not claim a hostname that `owners`, read with those Models, gives to a vhost of another
    /// domain; that holds for a candidate that does not build yet too, since no later step of a
    /// transaction changes another domain.
    fn plan_mutations_against(
        domain: &DomainName,
        mutations: &[RegistryMutation],
        operation_name: &str,
        parameters: &ClusterParameterValues,
        owners: &HostnameOwners,
        allow_incomplete_candidate: bool,
        current_models: ModelIndex,
    ) -> Result<TransactionMutationPreflight, Report<RegistryError>> {
        let batch_size = mutations.len();
        info!(
            domain = domain.as_str(),
            batch_size,
            operation = operation_name,
            "planning mutation batch"
        );

        let current_state = DomainState::build(domain, &current_models)?;
        let run = AppliedModelRun::apply(domain, current_models, mutations)?;
        validate_vhost_hostname_claims(domain, run.base(), run.result(), owners)?;
        let ordered = in_node_order(run.result());
        super::validate_model_parameters(
            domain,
            ordered.iter().map(|(_, model)| *model),
            parameters,
        )?;
        let domain_state = match Self::build_run_result(domain, &run) {
            Ok(state) => state,
            // A caller that allows an incomplete candidate is queuing a step of a transaction that
            // later steps complete, so a candidate that does not yet build has no plan to offer
            // and no failure to report. The batch is validated once, on its final models, where a
            // rejection can name the statement that caused it.
            Err(error) if allow_incomplete_candidate => {
                return Ok(TransactionMutationPreflight {
                    planned: None,
                    candidate_models: run.into_result(),
                    incomplete_reason: Some(error.to_string()),
                });
            }
            Err(err) => {
                warn!(
                    domain = domain.as_str(),
                    batch_size,
                    operation = operation_name,
                    result = "err",
                    error = %format_args!("{err:#}"),
                    "failed to apply mutation batch\n{}",
                    current_state.graph.describe()
                );
                return Err(err);
            }
        };
        let candidate_models = domain_state.models.clone();
        Ok(TransactionMutationPreflight {
            planned: Some(Self::planned_run(run, current_state, domain_state)),
            candidate_models,
            incomplete_reason: None,
        })
    }

    /// Builds the one graph a model run is judged by, from the Models the whole run leaves. A run
    /// that drops an entity its result still uses is refused first, naming every user, since the
    /// build would stop at the first reference it cannot resolve.
    fn build_run_result(
        domain: &DomainName,
        run: &AppliedModelRun,
    ) -> Result<DomainState, Report<RegistryError>> {
        run.ensure_dropped_entities_are_unused(domain)?;
        DomainState::build(domain, run.result())
    }

    /// The plan that takes the domain from the Models `run` started from to the ones it leaves.
    fn planned_run(
        run: AppliedModelRun,
        current_state: DomainState,
        domain_state: DomainState,
    ) -> PlannedMutations {
        let current_models = run.base();
        let candidate = run.result();
        let drops_in_batch = current_models
            .nodes()
            .filter(|key| !candidate.contains(key))
            .cloned()
            .collect::<HashSet<_>>();
        let models_to_persist = candidate
            .iter()
            .filter_map(|(key, model)| match current_models.get(key) {
                None => Some((key.clone(), RegistryPersistMutation::Create(model.clone()))),
                Some(current) if current != model => {
                    Some((key.clone(), RegistryPersistMutation::Replace(model.clone())))
                }
                Some(_) => None,
            })
            .collect::<HashMap<_, _>>();
        let quiesce = classify_quiesce(
            current_models,
            candidate,
            &current_state.graph,
            &domain_state.graph,
        );
        let is_noop = models_to_persist.is_empty() && drops_in_batch.is_empty();
        let graph = if is_noop || domain_state.graph.node_count() == 0 {
            None
        } else {
            Some(domain_state.graph.clone())
        };
        PlannedMutations {
            base_models: run.into_base(),
            base_graph: current_state.graph,
            domain_state,
            models_to_persist,
            drops_in_batch,
            runtime_changes: RuntimeChanges { graph },
            quiesce,
        }
    }

    /// Restores the exact Model decision stored at commit admission against its captured base.
    pub(crate) fn restore_transaction_model_plan(
        domain: &DomainName,
        current_models: ModelIndex,
        transitions: &[TransactionModelTransition],
    ) -> Result<PlannedMutations, Report<RegistryError>> {
        let current_state = DomainState::build(domain, &current_models)?;
        let run = AppliedModelRun::restore(domain, current_models, transitions)?;
        let domain_state = DomainState::build(domain, run.result())?;
        Ok(Self::planned_run(run, current_state, domain_state))
    }
}

impl ViewStage {
    /// Builds the next domain in name order, and returns whether there was one. A domain the base
    /// view holds with the same Models keeps its built state; a change of the cluster parameters
    /// validates its Models against the new ones again.
    ///
    /// The revision was committed, so the Models of every domain passed validation before it.
    /// A domain that fails here is a committed revision this node cannot use, which is reported
    /// with the domain, never a local cache that is merely incomplete.
    pub(crate) fn build_next(&mut self) -> Result<bool, RefusedDomain> {
        let Some((domain, models)) = self.pending.next() else {
            return Ok(false);
        };
        let (reusable, parameters_changed) = match &self.base {
            Some(base) => {
                let reusable = match base.domains.get(&domain) {
                    Some(state) if state.models == models => Some(Arc::clone(state)),
                    Some(_) | None => None,
                };
                (reusable, base.parameters != self.parameters)
            }
            None => (None, true),
        };
        let state = match reusable {
            Some(state) => {
                if parameters_changed
                    && let Err(cause) =
                        super::validate_model_parameters(&domain, models.models(), &self.parameters)
                {
                    return Err(RefusedDomain { domain, cause });
                }
                self.reused = self
                    .reused
                    .checked_add(1)
                    .assured("one stage counts at most one reuse per committed domain");
                state
            }
            None => match Self::build_domain(&domain, &models, &self.parameters) {
                Ok(state) => {
                    self.rebuilt.push(domain.clone());
                    Arc::new(state)
                }
                Err(cause) => return Err(RefusedDomain { domain, cause }),
            },
        };
        self.built.insert(domain, state);
        Ok(true)
    }

    /// Validates the committed `models` of `domain` against the revision's cluster parameters and
    /// builds their graph.
    fn build_domain(
        domain: &DomainName,
        models: &ModelIndex,
        parameters: &ClusterParameterValues,
    ) -> Result<DomainState, Report<RegistryError>> {
        super::validate_model_parameters(domain, models.models(), parameters)?;
        DomainState::build(domain, models)
    }

    /// The finished view, once [`Self::build_next`] built every domain.
    pub(crate) fn finish(mut self) -> StagedView {
        assert!(
            self.pending.next().is_none(),
            "a stage finishes only after it built every domain of its revision"
        );
        StagedView {
            view: RegistryView {
                revision: self.revision,
                parameters: self.parameters,
                domains: self.built,
            },
            rebuilt: self.rebuilt,
            reused: self.reused,
        }
    }
}

impl RegistryView {
    pub(crate) fn revision(&self) -> RegistryRevision {
        self.revision
    }

    /// How many domains hold Models in the view.
    pub(crate) fn domain_count(&self) -> usize {
        self.domains.len()
    }

    /// The graph `domain`'s Models validate into, with its node and edge counts, for a log line.
    pub(crate) fn describe_domain(&self, domain: &DomainName) -> Option<DomainDescription> {
        let state = self.domains.get(domain)?;
        Some(DomainDescription {
            node_count: state.graph.node_count(),
            edge_count: state.graph.edge_count(),
            graph: state.graph.describe(),
        })
    }

    /// The `M` named `identifier` in `domain`, when the domain configures one.
    pub(crate) fn get<M: UniquelyKindedModel + Clone>(
        &self,
        domain: &DomainName,
        identifier: impl Into<ModelName>,
    ) -> Option<M> {
        let state = self.domains.get(domain)?;
        state.models.configured::<M>(identifier).cloned()
    }

    /// The model named `identifier` in `domain` under a kind the caller learns at runtime.
    ///
    /// `SHOW CREATE` takes the kind from the statement it is rendering, so it reads the union and
    /// renders whatever the domain holds. Every read that names its kind in its own source uses
    /// [`Self::get`] instead.
    pub(crate) fn get_of_kind(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        identifier: impl Into<ModelName>,
    ) -> Option<Model> {
        let state = self.domains.get(domain)?;
        state.models.get(&NodeRef::new(kind, identifier)).cloned()
    }

    /// The names of `domain`'s models of `kind` that start with `prefix`, in name order.
    pub(crate) fn list_identifiers(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        prefix: &str,
    ) -> Vec<ModelName> {
        let Some(state) = self.domains.get(domain) else {
            return Vec::new();
        };
        let prefix = prefix.to_ascii_lowercase();
        let mut identifiers = Vec::new();
        for node in state.models.nodes() {
            if node.kind == kind && node.identifier.as_str().starts_with(&prefix) {
                identifiers.push(node.identifier.clone());
            }
        }
        identifiers.sort_by(|left, right| left.as_str().cmp(right.as_str()));
        identifiers
    }

    /// The models of `domain` as `queued` leaves them, applied in written order and without
    /// validating the result. An alteration whose target is gone is skipped, because this describes
    /// configuration a client is still writing rather than a plan that will be committed. Queued
    /// statements keep the resource versions they wrote, so the view's models are written the same
    /// way.
    pub(crate) fn resulting_models(
        &self,
        domain: &DomainName,
        queued: &[nervix_models::Statement],
    ) -> Vec<Model<RequestedResourceVersion>> {
        let mut models = match self.domains.get(domain) {
            Some(state) => state
                .models
                .models()
                .map(|model| Model::<RequestedResourceVersion>::from(model.clone()))
                .collect::<ModelIndex<RequestedResourceVersion>>(),
            None => ModelIndex::new(),
        };
        for statement in queued {
            RegistryMutation::fold_statement(statement, &mut models);
        }
        models.into_iter().map(|(_, model)| model).collect()
    }

    pub(crate) fn active_graph(&self, domain: &DomainName) -> Option<ActiveGraph> {
        let state = self.domains.get(domain)?;
        Some(state.graph.clone())
    }

    /// The owner of each hostname the vhosts of every domain but `domain` serve in this view, which
    /// the test registry plans a change against as consensus captures them for a session.
    #[cfg(test)]
    fn hostname_owners_beside(&self, domain: &DomainName) -> HostnameOwners {
        let mut owners = HostnameOwners::default();
        for (other, state) in &self.domains {
            if other != domain {
                owners.record(other, nervix_models::vhosts_among(state.models.models()));
            }
        }
        owners
    }

    /// The complete Models of `domain`, empty for a domain without any.
    pub(crate) fn domain_models(&self, domain: &DomainName) -> ModelIndex {
        match self.domains.get(domain) {
            Some(state) => state.models.clone(),
            None => ModelIndex::default(),
        }
    }

    /// Reads the configured window and any types its aggregate description needs from the view.
    pub(crate) fn window_configuration(
        &self,
        domain: &DomainName,
        identifier: &ModelName,
    ) -> Result<Option<WindowConfiguration>, Report<RegistryError>> {
        let Some(state) = self.domains.get(domain) else {
            return Ok(None);
        };
        let Some(processor) = state
            .models
            .configured::<CreateWindowProcessor>(identifier)
            .cloned()
        else {
            return Ok(None);
        };
        let mut routes = Vec::with_capacity(processor.output_routes.routes.len());
        for output in processor.output_routes.outputs() {
            let types = WindowRouteTypes {
                models: &state.models,
                domain,
                processor: identifier,
                relay: &output.relay,
                schema: OnceCell::new(),
            };
            let route = lower_window_assignments(&output.construction, &types)
                .change_context_lazy(|| RegistryError::WindowRouteLower {
                    domain: domain.clone(),
                    processor: identifier.clone(),
                    route: output.relay.clone(),
                })?;
            routes.push(route.inner);
        }
        Ok(Some(WindowConfiguration {
            processor,
            aggregate: WindowAggregateProgram::combine_route_programs(&routes),
        }))
    }

    /// Reads an emitter and its effective payload from the view.
    pub(crate) fn emitter_configuration(
        &self,
        domain: &DomainName,
        identifier: impl Into<ModelName>,
    ) -> Result<Option<(CreateEmitter, EmitterPayloadPresentation)>, Report<RegistryError>> {
        let identifier = identifier.into();
        let Some(state) = self.domains.get(domain) else {
            return Ok(None);
        };
        let Some(emitter) = state
            .models
            .configured::<CreateEmitter>(identifier.clone())
            .cloned()
        else {
            return Ok(None);
        };
        let codec = match emitter.body.codec() {
            Some(name) => Some(
                state
                    .models
                    .configured::<CreateCodec>(name)
                    .cloned()
                    .ok_or_else(|| {
                        Report::new(RegistryError::MissingReference {
                            domain: domain.as_str().to_owned(),
                            identifier: identifier.as_str().to_owned(),
                            expected_kind: ModelKind::Codec.as_str(),
                            reference: name.as_str().to_owned(),
                        })
                    })?,
            ),
            None => None,
        };
        let payload = emitter
            .payload_presentation(|_| codec.as_ref())
            .assured("the read above resolved the codec the emitter names");
        Ok(Some((emitter, payload)))
    }

    pub(crate) fn placement_plan(&self, domain: &DomainName) -> Option<PlacementPlan> {
        let state = self.domains.get(domain)?;
        Some(state.graph.placement_plan())
    }

    /// Every domain's active graph, in domain name order.
    pub(crate) fn active_graphs(&self) -> Vec<(DomainName, ActiveGraph)> {
        self.domains
            .iter()
            .map(|(domain, state)| (domain.clone(), state.graph.clone()))
            .collect()
    }

    pub(crate) fn active_domain_entities(&self, domain: &DomainName) -> Vec<NodeRef> {
        let Some(state) = self.domains.get(domain) else {
            return Vec::new();
        };
        let mut entities = state
            .graph
            .nodes()
            .into_iter()
            .filter(|node| !node.is_dataflow_node())
            .map(|node| node.node_ref())
            .collect::<Vec<_>>();
        entities.sort();
        entities
    }
}

/// One domain's graph, described for a log line.
pub(crate) struct DomainDescription {
    pub(crate) node_count: usize,
    pub(crate) edge_count: usize,
    pub(crate) graph: String,
}

/// The output schema of a window route is read only when an omitted type needs it.
struct WindowRouteTypes<'a> {
    models: &'a ModelIndex,
    domain: &'a DomainName,
    processor: &'a ModelName,
    relay: &'a RelayName,
    schema: OnceCell<arrow_schema::Schema>,
}

impl WindowRouteTypes<'_> {
    fn read_schema(&self) -> error_stack::Result<arrow_schema::Schema, RegistryError> {
        let missing = |kind: ModelKind, reference: &str| RegistryError::MissingReference {
            domain: self.domain.as_str().to_owned(),
            identifier: self.processor.as_str().to_owned(),
            expected_kind: kind.as_str(),
            reference: reference.to_owned(),
        };
        let relay = self
            .models
            .configured::<CreateRelay>(self.relay)
            .ok_or_else(|| Report::new(missing(ModelKind::Relay, self.relay.as_str())))?;
        let schema = self
            .models
            .configured::<CreateSchema>(&relay.schema)
            .ok_or_else(|| Report::new(missing(ModelKind::Schema, relay.schema.as_str())))?;
        Ok(SchemaField::arrow_schema(&schema.fields))
    }
}

impl AssignmentTypes for WindowRouteTypes<'_> {
    fn field_type(&self, field: &FieldName, span: Span) -> FrontendResult<arrow_schema::DataType> {
        let schema = match self.schema.get() {
            Some(schema) => schema,
            None => {
                let schema = self.read_schema().change_context_lazy(|| FrontendError {
                    span,
                    kind: FrontendErrorKind::DeclaredTypeUnavailable {
                        field: field.clone(),
                    },
                })?;
                self.schema.get_or_init(|| schema)
            }
        };
        schema.field_type(field, span)
    }
}

/// Test conveniences: a test changes a domain the way a committed change and its installation
/// would, and reads the view that installation published, which is empty before the first.
#[cfg(test)]
impl Registry {
    pub(in crate::registry) fn apply_batch(
        &self,
        domain: &DomainName,
        models: Vec<Model>,
    ) -> Result<RuntimeChanges, Report<RegistryError>> {
        self.apply_mutation_batch(
            domain,
            models
                .into_iter()
                .map(|model| RegistryMutation::Create(Box::new(model)))
                .collect(),
        )
    }

    pub(in crate::registry) fn drop_batch(
        &self,
        domain: &DomainName,
        drops: Vec<DropModel>,
    ) -> Result<RuntimeChanges, Report<RegistryError>> {
        self.apply_mutations(
            domain,
            drops.into_iter().map(RegistryMutation::Drop).collect(),
            "drop batch",
        )
    }

    pub(in crate::registry) fn alter_relay(
        &self,
        domain: &DomainName,
        alter: AlterRelay,
    ) -> Result<RuntimeChanges, Report<RegistryError>> {
        self.apply_mutations(
            domain,
            vec![RegistryMutation::AlterRelay(alter)],
            "relay alter",
        )
    }

    pub(in crate::registry) fn apply_mutation_batch(
        &self,
        domain: &DomainName,
        mutations: Vec<RegistryMutation>,
    ) -> Result<RuntimeChanges, Report<RegistryError>> {
        self.apply_mutations(domain, mutations, "mixed mutation batch")
    }

    pub(crate) fn plan_mutations(
        &self,
        domain: &DomainName,
        mutations: &[RegistryMutation],
    ) -> Result<PlannedMutations, Report<RegistryError>> {
        self.plan_mutations_named(domain, mutations, "mixed mutation batch")
    }

    /// Publishes the view a committed `planned` change of `domain` gives once installed: the
    /// published view with that domain replaced, under the next runtime revision.
    pub(crate) fn publish_planned(&self, domain: &DomainName, planned: &PlannedMutations) {
        let (revision, parameters, mut domains) = match self.view() {
            Some(view) => (
                RegistryRevision::new(
                    view.revision
                        .runtime
                        .checked_add(1)
                        .assured("a test publishes far fewer views than the revision space holds"),
                    view.revision.parameters,
                ),
                view.parameters,
                view.domains.clone(),
            ),
            None => (
                RegistryRevision::new(1, NonZeroU64::MIN),
                ClusterParameterValues::default(),
                BTreeMap::new(),
            ),
        };
        if planned.domain_state.models.is_empty() {
            domains.remove(domain);
        } else {
            domains.insert(domain.clone(), Arc::new(planned.domain_state.clone()));
        }
        let published = self.publish(RegistryView {
            revision,
            parameters,
            domains,
        });
        assert_eq!(published, ViewPublication::Published);
    }

    fn apply_mutations(
        &self,
        domain: &DomainName,
        mutations: Vec<RegistryMutation>,
        operation_name: &str,
    ) -> Result<RuntimeChanges, Report<RegistryError>> {
        let planned = self.plan_mutations_named(domain, &mutations, operation_name)?;
        self.publish_planned(domain, &planned);
        Ok(planned.runtime_changes)
    }

    fn plan_mutations_named(
        &self,
        domain: &DomainName,
        mutations: &[RegistryMutation],
        operation_name: &str,
    ) -> Result<PlannedMutations, Report<RegistryError>> {
        Ok(self
            .plan_mutations_named_with_incomplete_candidate(
                domain,
                mutations,
                operation_name,
                false,
            )?
            .planned
            .verified(
                "this call disallows an incomplete candidate, and only that path returns no plan",
            ))
    }

    fn plan_mutations_named_with_incomplete_candidate(
        &self,
        domain: &DomainName,
        mutations: &[RegistryMutation],
        operation_name: &str,
        allow_incomplete_candidate: bool,
    ) -> Result<TransactionMutationPreflight, Report<RegistryError>> {
        let (current_models, parameters, owners) = match self.view() {
            Some(view) => (
                view.domain_models(domain),
                view.parameters,
                view.hostname_owners_beside(domain),
            ),
            None => (
                ModelIndex::new(),
                ClusterParameterValues::default(),
                HostnameOwners::default(),
            ),
        };
        Self::plan_mutations_against(
            domain,
            mutations,
            operation_name,
            &parameters,
            &owners,
            allow_incomplete_candidate,
            current_models,
        )
    }

    pub(crate) fn get<M: UniquelyKindedModel + Clone>(
        &self,
        domain: &DomainName,
        identifier: impl Into<ModelName>,
    ) -> Option<M> {
        self.view()?.get(domain, identifier)
    }

    pub(in crate::registry) fn get_of_kind(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        identifier: impl Into<ModelName>,
    ) -> Option<Model> {
        self.view()?.get_of_kind(domain, kind, identifier)
    }

    pub(in crate::registry) fn list_identifiers(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        prefix: &str,
    ) -> Vec<ModelName> {
        match self.view() {
            Some(view) => view.list_identifiers(domain, kind, prefix),
            None => Vec::new(),
        }
    }

    pub(in crate::registry) fn active_graph(&self, domain: &DomainName) -> Option<ActiveGraph> {
        self.view()?.active_graph(domain)
    }

    pub(in crate::registry) fn emitter_configuration(
        &self,
        domain: &DomainName,
        identifier: impl Into<ModelName>,
    ) -> Result<Option<(CreateEmitter, EmitterPayloadPresentation)>, Report<RegistryError>> {
        match self.view() {
            Some(view) => view.emitter_configuration(domain, identifier),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
