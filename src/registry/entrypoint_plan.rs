//! The ingestor and reingestor decisions of one scheduled domain revision.
//!
//! Layer: decisions.
//!
//! - **Owns.** Resolving every ingestor's source and every reingestor's inputs, validating each
//!   node's source, codec and route identities together, deciding how each route branches and
//!   where its ACK ends, and lowering its filters, route constructions and parametrizations
//!   into expression VM programs.
//! - **Depends on.** Validated schedule Models, the relays of the domain activation plan and the
//!   VM frontend.
//! - **Must not know.** Runtime tasks, node-local lookups, UDF executors, materialized-state
//!   bindings, connectors, or how the scheduler places a node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU64, time::Duration};

use arrow_schema::Schema;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, Assignment, CodecName, CreateIngestor, CreateReingestor, Expression, FlushPolicy,
    GeneralErrorPolicy, IngestorEntityModel, IngestorName, MessageErrorOperation, Model, ModelKind,
    ModelName, NodeRef, NodeUnitRef, ParametrizerName, ProcessorOutput, ReingestorName, RelayName,
    ResolvedParametrization, ResolvedParametrizerPartitions, RouteConstruction,
    RouteParametrization, ScheduledNodes, SchemaName, SignalingProtocolName, Unit,
    WebsocketsEndpointIngestor,
};
use nervix_primitives::sync::Arc;
use nervix_vm::{
    FrontendResult, SemanticScopePolicy, lower_parametrization, lower_route_construction,
    lower_transforming_route,
    program::{Program, SpannedNode},
};
use thiserror::Error;

use super::{
    DomainActivationPlan, domain_activation_plan::PlannedRelay, ingestor_plan::IngestorStartPlan,
    reingestor_plan::ReingestorPlan,
};
use crate::runtime_schema::compile_schema;

/// Why the ingestors and reingestors of a schedule cannot be planned.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum EntrypointPlanError {
    #[error(
        "ingestor '{ingestor}' has an invalid execution unit declaration; recreate its schedule"
    )]
    InvalidUnitDeclaration { ingestor: IngestorName },
    #[error("ingestor '{ingestor}' has invalid upgrade headers")]
    InvalidWebsocketsUpgradeHeaders { ingestor: IngestorName },
    #[error("ingestor '{ingestor}' has a RATE LIMIT clause that declares no allowance")]
    InvalidRateLimit { ingestor: IngestorName },
    #[error("scheduled {kind:?} '{node}' is configured as another node")]
    NodeIdentityMismatch { kind: ModelKind, node: ModelName },
    #[error("ingestor '{ingestor}' reads missing {kind:?} '{reference}'")]
    MissingReference {
        ingestor: IngestorName,
        kind: ModelKind,
        reference: ModelName,
    },
    #[error("ingestor '{ingestor}' reads through a {resolved:?} of another kind")]
    InputKindMismatch {
        ingestor: IngestorName,
        resolved: ModelKind,
    },
    #[error("ingestor '{ingestor}' reads '{expected}', but its input resolved to '{resolved}'")]
    InputIdentityMismatch {
        ingestor: IngestorName,
        expected: ModelName,
        resolved: ModelName,
    },
    #[error("ingestor '{ingestor}' decodes with missing codec '{codec}'")]
    MissingCodec {
        ingestor: IngestorName,
        codec: CodecName,
    },
    #[error("ingestor '{ingestor}' reads client batches of missing schema '{schema}'")]
    MissingClientSchema {
        ingestor: IngestorName,
        schema: SchemaName,
    },
    #[error("ingestor '{ingestor}' opens with missing signaling protocol '{protocol}'")]
    MissingSignalingProtocol {
        ingestor: IngestorName,
        protocol: SignalingProtocolName,
    },
    #[error("ingestor '{ingestor}' declares {clause} '{value}', which is not a positive duration")]
    InvalidClientDuration {
        ingestor: IngestorName,
        clause: &'static str,
        value: String,
    },
    #[error("ingestor '{ingestor}' declares an invalid transport delivery policy")]
    InvalidTransportDelivery { ingestor: IngestorName },
    #[error("endpoint ingestor '{ingestor}' declares invalid {clause} '{value}'")]
    InvalidEndpointDuration {
        ingestor: IngestorName,
        clause: &'static str,
        value: String,
    },
    #[error(
        "endpoint ingestor '{ingestor}' in MODE ACK requires ON QUIESCE REJECT, found {quiesce:?}"
    )]
    UnsupportedEndpointAckQuiesce {
        ingestor: IngestorName,
        quiesce: nervix_models::IngestQuiesceKind,
    },
    #[error(
        "{kind} ingestor '{ingestor}' in MODE ACK requires a signaling protocol on endpoint \
         '{endpoint}'",
        kind = WebsocketsEndpointIngestor::KIND
    )]
    MissingEndpointAckProtocol {
        ingestor: IngestorName,
        endpoint: nervix_models::EndpointName,
    },
    #[error("ingestor '{ingestor}' has an endpoint contract canonical Plexus cannot render")]
    UnrenderableClientContract { ingestor: IngestorName },
    #[error("{kind:?} '{node}' declares no input relay")]
    MissingInput { kind: ModelKind, node: ModelName },
    #[error("{kind:?} '{node}' declares no output route")]
    MissingOutputRoute { kind: ModelKind, node: ModelName },
    #[error("{kind:?} '{node}' routes to missing relay '{relay}'")]
    MissingRouteRelay {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' reads missing relay '{relay}'")]
    MissingInputRelay {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' reads relay '{relay}', whose schema differs from its first input")]
    InputSchemaMismatch {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' has an invalid {operation:?} predicate")]
    InvalidFilter {
        kind: ModelKind,
        node: ModelName,
        operation: MessageErrorOperation,
    },
    #[error("{kind:?} '{node}' route to '{relay}' has an invalid construction")]
    InvalidRouteConstruction {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error(
        "{kind:?} '{node}' route to '{relay}' declares a parametrizer its relay is not \
         parametrized by"
    )]
    RouteParametrizationMismatch {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' route to '{relay}' has an invalid parametrization")]
    InvalidParametrization {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error(
        "ingestor '{ingestor}' has no external partition position for inherited relay '{relay}'"
    )]
    MissingExternalPosition {
        ingestor: nervix_models::IngestorName,
        relay: RelayName,
    },
}

/// A predicate that reads one input message, lowered into a VM program: an ingestor's
/// `FILTER WHERE`, or a reingestor's `FROM ... WHERE` or `FILTER WHERE`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LoweredFilter {
    program: SpannedNode<Program>,
}

impl LoweredFilter {
    /// Lowers a predicate over the `input` scope of the message it filters.
    pub(crate) fn input(filter: &Expression) -> FrontendResult<Self> {
        let construction = RouteConstruction {
            where_clause: Some(filter.clone()),
            ..RouteConstruction::default()
        };
        let program =
            lower_route_construction(&construction, SemanticScopePolicy::read_only("input"))?;
        Ok(Self { program })
    }

    /// Lowers the predicate `owner` applies to each input message as `operation`.
    pub(in crate::registry) fn planned(
        owner: &EntrypointOwner<'_>,
        filter: &Expression,
        operation: MessageErrorOperation,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        Self::input(filter).change_context(EntrypointPlanError::InvalidFilter {
            kind: owner.kind(),
            node: owner.identifier().clone(),
            operation,
        })
    }

    pub(crate) fn program(&self) -> &SpannedNode<Program> {
        &self.program
    }
}

/// A transforming route construction lowered into a VM program, with inheritance already expanded
/// into the leading SET steps of that program.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LoweredConstruction {
    program: SpannedNode<Program>,
    inherited: usize,
}

impl LoweredConstruction {
    /// Lowers a route that reads `input` rows and writes `output` rows.
    pub(crate) fn transforming(
        construction: &RouteConstruction,
        input: &Schema,
        output: &Schema,
    ) -> FrontendResult<Self> {
        let program = lower_transforming_route(construction, input, output)?;
        let inherited = program
            .inner
            .set
            .len()
            .checked_sub(construction.assignments.len())
            .assured(
                "a lowered transforming route lists one SET per inherited field before its \
                 assignments",
            );
        Ok(Self { program, inherited })
    }

    pub(crate) fn program(&self) -> &SpannedNode<Program> {
        &self.program
    }

    /// The operation each SET step of the program reports its failures as: the inherited fields
    /// first, then the route's own assignments.
    pub(crate) fn set_operations(&self) -> Vec<MessageErrorOperation> {
        let mut operations = Vec::with_capacity(self.program.inner.set.len());
        for index in 0..self.program.inner.set.len() {
            if index < self.inherited {
                operations.push(MessageErrorOperation::Inherit);
            } else {
                operations.push(MessageErrorOperation::Set);
            }
        }
        operations
    }
}

/// The ordered branch-key assignments of one route, lowered into a VM program that writes the
/// route's outgoing branch key.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LoweredParametrization {
    program: SpannedNode<Program>,
}

impl LoweredParametrization {
    pub(crate) fn new(
        assignments: &[Assignment],
        branch: &Schema,
        output: &Schema,
        input: &Schema,
    ) -> FrontendResult<Self> {
        let program = lower_parametrization(assignments, branch, output, input)?;
        Ok(Self { program })
    }

    pub(crate) fn program(&self) -> &SpannedNode<Program> {
        &self.program
    }
}

/// Where the ACK of a record an entrypoint route writes ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BranchAckBoundary {
    /// The record keeps the ACK of the source message an ingestor received.
    Preserve,
    /// The record ends the ACK of the relay message a reingestor read, as its attachment declares.
    Reingestor(AckMode),
}

/// The ingestor or reingestor an entrypoint route belongs to, and the contracts all of its routes
/// share.
pub(in crate::registry) struct EntrypointOwner<'a> {
    kind: ModelKind,
    identifier: &'a ModelName,
    ack_boundary: BranchAckBoundary,
    general_error_policy: GeneralErrorPolicy,
}

impl<'a> EntrypointOwner<'a> {
    pub(in crate::registry) fn kind(&self) -> ModelKind {
        self.kind
    }

    pub(in crate::registry) fn identifier(&self) -> &ModelName {
        self.identifier
    }

    /// An ingestor's routes keep the ACK of the source message and report general failures through
    /// the ingestor's own policy.
    pub(in crate::registry) fn ingestor(
        identifier: &'a ModelName,
        ingestor: &CreateIngestor,
    ) -> Self {
        Self {
            kind: ModelKind::Ingestor,
            identifier,
            ack_boundary: BranchAckBoundary::Preserve,
            general_error_policy: ingestor.general_error_policy.clone(),
        }
    }

    /// A reingestor's routes end at the ACK boundary its attachment declares, and it has no general
    /// error policy of its own.
    pub(in crate::registry) fn reingestor(
        identifier: &'a ModelName,
        reingestor: &CreateReingestor,
    ) -> Self {
        Self {
            kind: ModelKind::Reingestor,
            identifier,
            ack_boundary: BranchAckBoundary::Reingestor(reingestor.mode),
            general_error_policy: GeneralErrorPolicy::Log,
        }
    }
}

/// The branch the records of one route belong to on the relay they are written to, and how that
/// relay retains its branches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RouteBranchRetention {
    pub(crate) parametrizer: ParametrizerName,
    /// How long a branch stays without traffic before it expires.
    pub(crate) ttl: Duration,
    /// The parametrizer's `MAX BRANCHES`, its total across its partitions: each partition keeps
    /// its share of it before it evicts one of its branches.
    pub(crate) max_branches: NonZeroU64,
    /// The layout the relay's partitions follow, which places each key the route constructs in
    /// its partition; none while an inherited topology is awaited.
    pub(crate) partitions: Option<ResolvedParametrizerPartitions>,
}

impl RouteBranchRetention {
    /// How `relay`, which is parametrized by `parametrizer`, retains the branches of that
    /// declaration.
    fn of(relay: &PlannedRelay, parametrizer: &ParametrizerName) -> Self {
        let retention = relay
            .retention
            .assured("the activation plan supplies retention for every parametrized relay");
        Self {
            parametrizer: parametrizer.clone(),
            ttl: retention.ttl,
            max_branches: retention.max_branches,
            partitions: relay.parametrization.partitions(),
        }
    }
}

/// How the records of one route receive their outgoing branch key.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PlannedRouteParametrization {
    /// The records leave unparametrized for an unparametrized relay.
    Unparametrized,
    /// The records receive the branch key this program constructs.
    Constructed {
        retention: RouteBranchRetention,
        program: LoweredParametrization,
    },
    Inherited(Box<PlannedInheritedParametrization>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InheritedBranchProjection {
    pub(crate) field: nervix_models::IngestorMetadataField,
    pub(crate) epoch: nervix_models::PartitionEpochNumber,
    pub(crate) partitions: Option<nervix_models::InheritedPartitionLayout>,
    pub(crate) source: Option<nervix_models::ExternalPartitionSet>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PlannedInheritedParametrization {
    pub(crate) retention: RouteBranchRetention,
    pub(crate) program: LoweredParametrization,
    pub(crate) projection: InheritedBranchProjection,
}

impl PlannedRouteParametrization {
    /// The branch the route's records belong to and how their relay retains it, unless they leave
    /// unparametrized.
    pub(crate) fn retention(&self) -> Option<&RouteBranchRetention> {
        match self {
            Self::Unparametrized => None,
            Self::Constructed { retention, .. } => Some(retention),
            Self::Inherited(branch) => Some(&branch.retention),
        }
    }
}

/// One output route of an ingestor or reingestor, lowered for the host to bind.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PlannedEntryRoute {
    pub(crate) relay: RelayName,
    pub(crate) construction: LoweredConstruction,
    pub(crate) parametrization: PlannedRouteParametrization,
    pub(crate) ack_boundary: BranchAckBoundary,
    pub(crate) flush_policy: FlushPolicy,
    pub(crate) general_error_policy: GeneralErrorPolicy,
}

/// The relays the routes of one domain revision lower against.
pub(in crate::registry) struct EntrypointRouteContext<'a> {
    activation: &'a DomainActivationPlan,
}

impl EntrypointRouteContext<'_> {
    pub(in crate::registry) fn activation(&self) -> &DomainActivationPlan {
        self.activation
    }

    /// Plans every route of `owner`, whose input rows have the `input` schema.
    pub(in crate::registry) fn plan_routes<'b>(
        &self,
        owner: &EntrypointOwner<'_>,
        outputs: impl Iterator<Item = &'b ProcessorOutput>,
        input: &Schema,
    ) -> Result<Vec<PlannedEntryRoute>, Report<EntrypointPlanError>> {
        let mut routes = Vec::new();
        for output in outputs {
            routes.push(self.plan_route(owner, output, input)?);
        }
        if routes.is_empty() {
            return Err(Report::new(EntrypointPlanError::MissingOutputRoute {
                kind: owner.kind(),
                node: owner.identifier().clone(),
            }));
        }
        Ok(routes)
    }

    fn plan_route(
        &self,
        owner: &EntrypointOwner<'_>,
        output: &ProcessorOutput,
        input: &Schema,
    ) -> Result<PlannedEntryRoute, Report<EntrypointPlanError>> {
        let Some(relay) = self.activation.relays.get(&output.relay) else {
            return Err(Report::new(EntrypointPlanError::MissingRouteRelay {
                kind: owner.kind(),
                node: owner.identifier().clone(),
                relay: output.relay.clone(),
            }));
        };
        let output_schema = relay.schema.arrow_schema();
        let construction =
            LoweredConstruction::transforming(&output.construction, input, output_schema.as_ref())
                .change_context(EntrypointPlanError::InvalidRouteConstruction {
                    kind: owner.kind(),
                    node: owner.identifier().clone(),
                    relay: output.relay.clone(),
                })?;
        let declared_parametrization = output.parametrization.as_ref().assured(
            "the registry requires every route of these nodes to declare its parametrization",
        );
        let parametrization = match (declared_parametrization, &relay.parametrization) {
            (RouteParametrization::Unparametrized, ResolvedParametrization::Unparametrized) => {
                PlannedRouteParametrization::Unparametrized
            }
            (
                RouteParametrization::ParametrizedBy {
                    parametrizer,
                    assignments,
                },
                ResolvedParametrization::Parametrized {
                    parametrizer: relay_branch,
                    schema: branch_schema,
                    ..
                }
                | ResolvedParametrization::AwaitingTopology {
                    parametrizer: relay_branch,
                    schema: branch_schema,
                },
            ) if parametrizer == relay_branch => {
                let retention = RouteBranchRetention::of(relay, parametrizer);
                let branch_schema = compile_schema(branch_schema).arrow_schema();
                let program = LoweredParametrization::new(
                    assignments,
                    branch_schema.as_ref(),
                    output_schema.as_ref(),
                    input,
                )
                .change_context(EntrypointPlanError::InvalidParametrization {
                    kind: owner.kind(),
                    node: owner.identifier().clone(),
                    relay: output.relay.clone(),
                })?;
                PlannedRouteParametrization::Constructed { retention, program }
            }
            _ => {
                return Err(Report::new(
                    EntrypointPlanError::RouteParametrizationMismatch {
                        kind: owner.kind(),
                        node: owner.identifier().clone(),
                        relay: output.relay.clone(),
                    },
                ));
            }
        };
        let flush_policy = output
            .flush_policy
            .clone()
            .assured("the registry requires a flush policy on every ingestor and reingestor route");
        Ok(PlannedEntryRoute {
            relay: output.relay.clone(),
            construction,
            parametrization,
            ack_boundary: owner.ack_boundary,
            flush_policy,
            general_error_policy: owner.general_error_policy.clone(),
        })
    }
}

/// The ingestor and reingestor decisions of one scheduled domain revision.
///
/// Every node of the revision is planned, wherever it executes, so the same decision serves the
/// node that starts an ingestor, the nodes that replicate its offsets, and the relays whose
/// consumers a reingestor subscribes. Plans are in memory only and are never persisted.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct EntrypointPlans {
    ingestors: BTreeMap<NodeUnitRef, Arc<IngestorStartPlan>>,
    reingestors: BTreeMap<ReingestorName, Arc<ReingestorPlan>>,
}

impl EntrypointPlans {
    pub(crate) fn from_scheduled_nodes(
        domain: &nervix_models::DomainName,
        nodes: &ScheduledNodes,
        placement: &nervix_models::DomainPlacement,
        activation: &DomainActivationPlan,
        topology: &nervix_models::PartitionTopology,
        epochs: &BTreeMap<ParametrizerName, nervix_models::ParametrizerPartitionEpoch>,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        let routes = EntrypointRouteContext { activation };
        let mut plans = Self::default();
        for (identity, node) in nodes {
            match node.config.as_ref() {
                Model::Ingestor(ingestor) => {
                    if node.identifier != ModelName::from(&ingestor.name) {
                        return Err(Report::new(EntrypointPlanError::NodeIdentityMismatch {
                            kind: ModelKind::Ingestor,
                            node: node.identifier.clone(),
                        }));
                    }
                    let entity_kind = ingestor.input.source_model_kind();
                    let source_ref = ingestor.input.source_ref();
                    let Some(source) = nodes.get(&NodeRef::new(entity_kind, source_ref.clone()))
                    else {
                        return Err(Report::new(EntrypointPlanError::MissingReference {
                            ingestor: ingestor.name.clone(),
                            kind: entity_kind,
                            reference: source_ref,
                        }));
                    };
                    let placed = placement.of(identity);
                    let Some(first_unit) = placed.units.keys().next().copied() else {
                        // An inherited declaration has no intake lifetime before topology exists.
                        continue;
                    };
                    let mut plan = IngestorStartPlan::decide(
                        domain,
                        placed,
                        first_unit,
                        ingestor,
                        source.config.as_ref(),
                        &routes,
                    )?;
                    plan.suspended = topology.suspended.contains(&ingestor.name);
                    let mut resolved_routes = Vec::with_capacity(plan.ingestor.routes.len());
                    for mut route in plan.ingestor.routes {
                        let relay = activation
                            .relays
                            .get(&route.relay)
                            .verified("route planning resolved the relay");
                        if relay.parametrization.is_awaiting_topology()
                            || relay
                                .parametrization
                                .partitions()
                                .is_some_and(|layout| layout.is_inherited())
                        {
                            route.parametrization = match route.parametrization {
                                PlannedRouteParametrization::Constructed { retention, program } => {
                                    let nervix_models::IngestorExternalPartitions::Enumerated(
                                        field,
                                    ) = ingestor
                                        .input
                                        .entity_kind()
                                        .capabilities()
                                        .external_partitions
                                    else {
                                        return Err(Report::new(
                                            EntrypointPlanError::MissingExternalPosition {
                                                ingestor: ingestor.name.clone(),
                                                relay: route.relay,
                                            },
                                        ));
                                    };
                                    let epoch = match epochs.get(&retention.parametrizer) {
                                        Some(epoch) => epoch.number,
                                        None => nervix_models::PartitionEpochNumber::FIRST,
                                    };
                                    let partitions = topology
                                        .parametrizers
                                        .get(&retention.parametrizer)
                                        .copied();
                                    PlannedRouteParametrization::Inherited(Box::new(
                                        PlannedInheritedParametrization {
                                            retention,
                                            program,
                                            projection: InheritedBranchProjection {
                                                field,
                                                epoch,
                                                partitions,
                                                source: topology
                                                    .sources
                                                    .get(&ingestor.name)
                                                    .and_then(|source| source.partitions),
                                            },
                                        },
                                    ))
                                }
                                branch => branch,
                            };
                        }
                        resolved_routes.push(route);
                    }
                    plan.ingestor.routes = resolved_routes;
                    for unit in placed.units.keys() {
                        let mut plan = plan.for_unit(*unit, placed);
                        if let super::ingestor_plan::IngestorInputPlan::Transport(transport) =
                            &mut plan.input
                            && let Some(observation) = topology.sources.get(&ingestor.name)
                            && let Some(partitions) = observation.partitions
                        {
                            match &mut transport.source {
                                super::ingestor_plan::IngestorConnectorPlan::Kafka(
                                    super::ingestor_plan::KafkaIngestorStartPlan::Topic(source),
                                ) => source.committed_partitions = Some(partitions),
                                super::ingestor_plan::IngestorConnectorPlan::Pulsar(
                                    super::ingestor_plan::PulsarIngestorStartPlan::Topic(source),
                                ) => {
                                    source.assignment = Some(
                                        if ingestor.input.instances()
                                            == Some(nervix_models::IngestorInstances::PerTransportPartition)
                                        {
                                            nervix_models::ExternalPartitionRead::Assigned(
                                                nervix_models::ExternalPartitionAssignment {
                                                    partitions,
                                                    readers: std::num::NonZeroU64::new(
                                                        u64::try_from(placed.units.len())
                                                            .verified("a unit count fits u64"),
                                                    )
                                                    .verified("this loop has at least one unit"),
                                                    epoch: observation.epoch,
                                                },
                                            )
                                        } else {
                                            nervix_models::ExternalPartitionRead::All(partitions)
                                        },
                                    );
                                }
                                _ => {}
                            }
                        }
                        plans
                            .ingestors
                            .insert(NodeUnitRef::new(identity.clone(), *unit), Arc::new(plan));
                    }
                }
                Model::Reingestor(reingestor) => {
                    if node.identifier != ModelName::from(&reingestor.name) {
                        return Err(Report::new(EntrypointPlanError::NodeIdentityMismatch {
                            kind: ModelKind::Reingestor,
                            node: node.identifier.clone(),
                        }));
                    }
                    let plan = ReingestorPlan::decide(reingestor, &routes)?;
                    plans
                        .reingestors
                        .insert(reingestor.name.clone(), Arc::new(plan));
                }
                _ => {}
            }
        }
        Ok(plans)
    }

    pub(crate) fn ingestor(
        &self,
        name: &IngestorName,
        unit: Unit,
    ) -> Option<&Arc<IngestorStartPlan>> {
        self.ingestors.get(&NodeUnitRef::new(
            NodeRef::new(ModelKind::Ingestor, name),
            unit,
        ))
    }

    pub(crate) fn ingestors(&self) -> impl Iterator<Item = &Arc<IngestorStartPlan>> {
        self.ingestors.values()
    }

    pub(crate) fn reingestor(&self, name: &ReingestorName) -> Option<&Arc<ReingestorPlan>> {
        self.reingestors.get(name)
    }

    pub(crate) fn reingestors(&self) -> impl Iterator<Item = &Arc<ReingestorPlan>> {
        self.reingestors.values()
    }

    /// Every route of every planned ingestor and reingestor.
    pub(crate) fn routes(&self) -> impl Iterator<Item = &PlannedEntryRoute> {
        let ingestor_routes = self
            .ingestors()
            .flat_map(|plan| plan.ingestor.routes.iter());
        let reingestor_routes = self.reingestors().flat_map(|plan| plan.routes.iter());
        ingestor_routes.chain(reingestor_routes)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use nervix_models::{
        AssignmentTarget, AssignmentTargetScope, CreateParametrizer, FieldReference, FieldScope,
        ProcessorInputs, ProcessorOutputs, ScheduledDomain,
    };

    use super::*;
    use crate::registry::test_fixtures::{
        branch_schema, client_model, codec, ingestor, ingestor_statement, ingestor_with_params,
        named, parametrizer_for_relay, parametrizer_name_for_relay, planned_entrypoints,
        reingestor, relay, relay_parametrized_by_relay_parametrizer, schema, unplaced_schedule,
        wire_schema, with_inherit_all,
    };

    #[test]
    fn connector_diagnostics_name_the_websocket_endpoint_entity() {
        let error = EntrypointPlanError::MissingEndpointAckProtocol {
            ingestor: named("incoming"),
            endpoint: named("intake"),
        };
        assert_eq!(
            error.to_string(),
            "WEBSOCKETS ENDPOINT ingestor 'incoming' in MODE ACK requires a signaling protocol on \
             endpoint 'intake'"
        );
    }

    /// A payload relay the ingestor fills and a relay parametrized by its `value` field.
    fn domain_models() -> Vec<Model> {
        vec![
            schema("payload"),
            wire_schema("event_wire"),
            codec("json", "payload"),
            client_model("broker"),
            relay("events", "payload"),
            branch_schema("value_key", &["value"]),
            parametrizer_for_relay("by_value", "value_key"),
            relay_parametrized_by_relay_parametrizer("by_value", "payload"),
        ]
    }

    fn only_route(routes: &[PlannedEntryRoute]) -> &PlannedEntryRoute {
        assert_eq!(
            routes.len(),
            1,
            "the fixture node declares exactly one route"
        );
        &routes[0]
    }

    fn by_value_retention() -> RouteBranchRetention {
        RouteBranchRetention {
            parametrizer: parametrizer_name_for_relay("by_value"),
            ttl: Duration::from_secs(300),
            max_branches: nonzero_ext::nonzero!(1024u64),
            partitions: Some(nervix_models::ResolvedParametrizerPartitions::ONE),
        }
    }

    fn assign_value_to(field: &str) -> Assignment {
        Assignment {
            target: AssignmentTarget {
                scope: AssignmentTargetScope::Output,
                field: named(field),
            },
            value: Expression::Field(FieldReference::scoped(FieldScope::Input, named("value"))),
        }
    }

    #[test]
    fn lowers_inherited_routes_and_decides_how_each_route_parametrizes() {
        let mut models = domain_models();
        models.push(ingestor(
            "unparametrized_source",
            "events",
            "json",
            "broker",
        ));
        models.push(ingestor_with_params(
            "parametrization_source",
            "by_value",
            "json",
            "broker",
            &["value"],
        ));
        models.push(reingestor(
            "reparametrize",
            "events",
            "by_value",
            &["value"],
        ));
        let plans = planned_entrypoints(models).assured("the fixture schedule plans");

        assert_eq!(plans.routes().count(), 3);
        let unparametrized = plans
            .ingestor(&named("unparametrized_source"), Unit::FIRST_INSTANCE)
            .assured("the unparametrized ingestor is planned");
        let route = only_route(&unparametrized.ingestor.routes);
        assert_eq!(route.relay, named("events"));
        assert_eq!(
            route.parametrization,
            PlannedRouteParametrization::Unparametrized
        );
        assert_eq!(route.ack_boundary, BranchAckBoundary::Preserve);
        assert_eq!(
            route.construction.set_operations(),
            vec![MessageErrorOperation::Inherit]
        );

        let parametrization = plans
            .ingestor(&named("parametrization_source"), Unit::FIRST_INSTANCE)
            .assured("the parametrization ingestor is planned");
        let route = only_route(&parametrization.ingestor.routes);
        assert!(matches!(
            route.parametrization,
            PlannedRouteParametrization::Constructed { .. }
        ));
        if let PlannedRouteParametrization::Constructed { program, .. } = &route.parametrization {
            assert_eq!(program.program().inner.set.len(), 1);
        }
        assert_eq!(
            route.parametrization.retention(),
            Some(&by_value_retention())
        );

        let reparametrize = plans
            .reingestor(&named("reparametrize"))
            .assured("the reparametrization reingestor is planned");
        let route = only_route(&reparametrize.routes);
        assert!(matches!(
            route.parametrization,
            PlannedRouteParametrization::Constructed { .. }
        ));
        assert_eq!(
            route.ack_boundary,
            BranchAckBoundary::Reingestor(nervix_models::AckMode::Attached)
        );
    }

    #[test]
    fn a_parametrized_route_keeps_the_eviction_bound_of_its_relay_branch() {
        let mut models = domain_models();
        models.retain(|model| !matches!(model, Model::Parametrizer(_)));
        models.push(Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: parametrizer_name_for_relay("by_value"),
            schema: named("value_key"),
            ttl: "90s".to_string(),
            partitions: nervix_models::ParametrizerPartitions::ONE,
            max_branches: NonZeroU64::new(8)
                .assured("the fixture's branch capacity is a nonzero literal"),
        }));
        models.push(ingestor_with_params(
            "source",
            "by_value",
            "json",
            "broker",
            &["value"],
        ));

        let plans = planned_entrypoints(models).assured("the fixture schedule plans");
        let route = only_route(
            &plans
                .ingestor(&named("source"), Unit::FIRST_INSTANCE)
                .assured("the ingestor is planned")
                .ingestor
                .routes,
        );

        assert_eq!(
            route.parametrization.retention(),
            Some(&RouteBranchRetention {
                parametrizer: parametrizer_name_for_relay("by_value"),
                ttl: Duration::from_secs(90),
                max_branches: nonzero_ext::nonzero!(8u64),
                partitions: Some(nervix_models::ResolvedParametrizerPartitions::ONE),
            })
        );
    }

    #[test]
    fn a_route_with_assignments_reports_them_after_its_inherited_fields() {
        let mut models = domain_models();
        let mut source = ingestor_statement("source", "events", "json", "broker", &[]);
        source.output_routes.routes[0]
            .construction
            .assignments
            .push(assign_value_to("value"));
        models.push(Model::Ingestor(source));

        let plans = planned_entrypoints(models).assured("the fixture schedule plans");
        let route = only_route(
            &plans
                .ingestor(&named("source"), Unit::FIRST_INSTANCE)
                .assured("the ingestor is planned")
                .ingestor
                .routes,
        );

        assert_eq!(
            route.construction.set_operations(),
            vec![MessageErrorOperation::Inherit, MessageErrorOperation::Set]
        );
    }

    #[test]
    fn rejects_a_route_to_a_relay_that_is_not_scheduled() {
        let mut models = domain_models();
        models.push(ingestor("source", "missing", "json", "broker"));

        let error = planned_entrypoints(models).expect_err("the route relay is required");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::MissingRouteRelay {
                kind: ModelKind::Ingestor,
                node: named("source"),
                relay: named("missing"),
            }
        );
    }

    #[test]
    fn rejects_a_route_that_sets_a_field_its_relay_does_not_have() {
        let mut models = domain_models();
        let mut source = ingestor_statement("source", "events", "json", "broker", &[]);
        source.output_routes.routes[0]
            .construction
            .assignments
            .push(assign_value_to("unknown"));
        models.push(Model::Ingestor(source));

        let error = planned_entrypoints(models).expect_err("the SET target is unknown");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::InvalidRouteConstruction {
                kind: ModelKind::Ingestor,
                node: named("source"),
                relay: named("events"),
            }
        );
    }

    #[test]
    fn rejects_parametrization_toward_an_unparametrized_relay() {
        let mut models = domain_models();
        let mut source = ingestor_statement("source", "by_value", "json", "broker", &["value"]);
        source.output_routes.routes[0].relay = named("events");
        models.push(Model::Ingestor(source));

        let error = planned_entrypoints(models).expect_err("the relay has no branch key");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::RouteParametrizationMismatch {
                kind: ModelKind::Ingestor,
                node: named("source"),
                relay: named("events"),
            }
        );
    }

    #[test]
    fn rejects_an_unparametrized_route_toward_a_parametrized_relay() {
        let mut models = domain_models();
        models.push(reingestor("flatten", "events", "by_value", &[]));

        let error = planned_entrypoints(models).expect_err("the relay is parametrized");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::RouteParametrizationMismatch {
                kind: ModelKind::Reingestor,
                node: named("flatten"),
                relay: named("by_value"),
            }
        );
    }

    #[test]
    fn rejects_a_node_without_output_routes() {
        let mut models = domain_models();
        models.push(Model::Reingestor(CreateReingestor {
            labels: Default::default(),
            name: named("silent"),
            from: ProcessorInputs::single(named("events")),
            output_routes: with_inherit_all(ProcessorOutputs::new(Vec::new()))
                .with_flush_policy(FlushPolicy::Immediate),
            mode: nervix_models::AckMode::Attached,
            materialized_state: Vec::new(),
            filter_where: None,
        }));

        let error = planned_entrypoints(models).expect_err("a route is required");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::MissingOutputRoute {
                kind: ModelKind::Reingestor,
                node: named("silent"),
            }
        );
    }

    #[rstest::rstest]
    #[case::ingestor(
        ingestor("source", "events", "json", "broker"),
        ModelKind::Ingestor,
        "source"
    )]
    #[case::reingestor(
        reingestor("repartition", "events", "events", &[]),
        ModelKind::Reingestor,
        "repartition"
    )]
    fn rejects_a_scheduled_node_configured_as_another_node(
        #[case] entrypoint: Model,
        #[case] kind: ModelKind,
        #[case] name: &str,
    ) {
        let mut models = domain_models();
        models.push(entrypoint);
        let ScheduledDomain {
            mut schedule,
            placement,
        } = unplaced_schedule(models);
        let mut node = schedule
            .nodes
            .shift_remove(&NodeRef::new(kind, named::<ModelName>(name)))
            .assured("the fixture schedules the node under its own name");
        node.identifier = named("renamed");
        schedule.nodes.insert(node.identity(), node);
        let activation =
            DomainActivationPlan::from_scheduled_nodes(&schedule.domain, &schedule.nodes)
                .assured("the fixture surfaces resolve");

        let error = EntrypointPlans::from_scheduled_nodes(
            &schedule.domain,
            &schedule.nodes,
            &placement,
            &activation,
            &nervix_models::PartitionTopology::default(),
            &BTreeMap::new(),
        )
        .expect_err("the node is configured under another name");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::NodeIdentityMismatch {
                kind,
                node: named("renamed"),
            }
        );
    }
}
