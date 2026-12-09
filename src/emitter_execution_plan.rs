//! The typed execution decision for every emitter in one scheduled domain.
//!
//! Layer: decisions.
//!
//! - **Owns.** Resolving emitter clients and source relays, preserving their delivery modes, and
//!   lowering emitter route, source, HTTP request, ordering and envelope expressions before runtime
//!   binding.
//! - **Depends on.** Validated schedule Models, the activation plan's schemas, the emitter start
//!   decision, and the expression VM frontend.
//! - **Must not know.** Tokio, locks, connector I/O, node-local resources, or task spawning.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU64};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::RecordEnvelope;
use nervix_models::{
    AckMode, Assignment, AssignmentTarget, CodecName, ConnectorKind, CreateEmitter,
    DomainPlacement, EmitterEntityModel, EmitterInstances, EmitterName, EnvelopeClauseForm,
    EnvelopeClauseKind, EnvelopeValueType, Expression, FieldName, FlushPolicy, GeneralErrorPolicy,
    HeaderValues, HttpRequestEmitter, InputCollectPolicy, MaterializedStateDependency, Model,
    ModelKind, ModelName, NodePlacement, NodeRef, PropertyDeclaration, RelayName,
    ResolvedParametrization, ResolvedParametrizerPartitions, RouteConstruction, ScheduledNodes,
    SchemaDefinition, SchemaField, SchemaName, Unit, UnitKind, parse_duration_text,
};
use nervix_primitives::sync::{Arc, StdArc};
use nervix_vm::{
    SemanticScopePolicy, lower_route_construction, lower_transforming_route,
    program::{FunctionName, Program, SpannedNode},
};
use thiserror::Error;

use crate::{
    emitter_start_plan::{DeclaredClientConfig, EmitterClientModels, EmitterStartPlan},
    registry::{DomainActivationPlan, LoweredFilter, PlannedRelayRetention},
    runtime_schema::CompiledSchema,
};

const HTTP_REQUEST_NAMESPACE: &str = "http_request";
/// The internal namespace an envelope program writes its values into. No field reference a user
/// writes names it: the program assigns it only through the bare targets this plan synthesizes.
pub(crate) const ENVELOPE_NAMESPACE: &str = "envelope";

#[derive(Debug, Error)]
pub(crate) enum EmitterExecutionPlanError {
    #[error("scheduled emitter '{emitter}' is configured as another node")]
    Identity { emitter: EmitterName },
    #[error(
        "scheduled emitter '{emitter}' has units that do not match its INSTANCES declaration; \
         recreate its schedule"
    )]
    UnitDeclaration { emitter: EmitterName },
    #[error("emitter '{emitter}' has no input relay")]
    MissingInput { emitter: EmitterName },
    #[error("emitter '{emitter}' reads missing relay '{relay}'")]
    MissingRelay {
        emitter: EmitterName,
        relay: RelayName,
    },
    #[error("emitter '{emitter}' encodes with missing codec '{codec}'")]
    MissingCodec {
        emitter: EmitterName,
        codec: CodecName,
    },
    #[error(
        "emitter '{emitter}' exports a missing {connector} output schema '{schema}'",
        connector = ConnectorKind::Client
    )]
    MissingClientSchema {
        emitter: EmitterName,
        schema: nervix_models::SchemaName,
    },
    #[error("emitter '{emitter}' cannot plan its emitter")]
    Connector { emitter: EmitterName },
    #[error("emitter '{emitter}' has an invalid source predicate for '{relay}'")]
    SourceFilter {
        emitter: EmitterName,
        relay: RelayName,
    },
    #[error("emitter '{emitter}' has an invalid route construction")]
    Route { emitter: EmitterName },
    #[error("direct emitter '{emitter}' supports VALUES and WHERE only")]
    DirectConstruction { emitter: EmitterName },
    #[error("{connector} emitter '{emitter}' does not support FILTER-MAP headers")]
    Headers {
        emitter: EmitterName,
        connector: &'static str,
    },
    #[error(
        "{kind} emitter '{emitter}' has invalid request fields",
        kind = HttpRequestEmitter::KIND
    )]
    HttpRequest { emitter: EmitterName },
    #[error("emitter '{emitter}' has an invalid ordering group expression")]
    OrderingGroup { emitter: EmitterName },
    #[error("emitter '{emitter}' has an invalid envelope")]
    Envelope { emitter: EmitterName },
}

/// One source edge, in declared input order, with its lowered predicate and branch limits.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EmitterInputPlan {
    pub(crate) relay: RelayName,
    pub(crate) from_where: Option<LoweredFilter>,
    pub(crate) retention: Option<PlannedRelayRetention>,
    pub(crate) partitions: Option<ResolvedParametrizerPartitions>,
}

/// The route's frontend program and the boundary between inherited and declared SET operations.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EmitterRoutePlan {
    pub(crate) program: SpannedNode<Program>,
    pub(crate) inherited_count: usize,
    pub(crate) codec_route: bool,
    /// The values the route's `write_header` calls write, as the emitter's entity declares them,
    /// or `None` for an entity whose messages carry no transport headers, whose route writes none.
    pub(crate) header_writes: Option<HeaderValues>,
}

/// The source-row group that the host evaluates before handing an SQS record to its emitter.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum EmitterOrderingGroupPlan {
    Expression {
        program: SpannedNode<Program>,
        sources: BTreeMap<RelayName, ResolvedParametrization>,
    },
}

impl EmitterOrderingGroupPlan {
    /// The one column a group expression writes each row's group into, wherever it is compiled:
    /// when the registry checks the expression, when this plan lowers it and when the host
    /// evaluates it.
    pub(crate) const FIELD: &'static str = "ordering_group";
}

/// What the value one field of an envelope program computes sets on a record: the routing key its
/// destination computes, a clause, or a property.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EnvelopeTarget {
    RoutingKey,
    Clause(EnvelopeClauseKind),
    Property(PropertyDeclaration),
}

/// The values an emitter's envelope computes from each record, and the program that computes them.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ComputedEnvelopePlan {
    /// What the value of each field the program writes sets, in the order it writes them.
    pub(crate) targets: Vec<EnvelopeTarget>,
    /// Whether the program reads, as `output`, the record the emitter's route constructs. Where the
    /// emitter publishes its source records, `message` is the source record and nothing is
    /// `output`.
    pub(crate) reads_output: bool,
    /// The fields the program writes, one for each target: a non-null value of its exact type.
    pub(crate) schema: EnvelopeSchemaPlan,
    pub(crate) program: SpannedNode<Program>,
}

/// Exact declarations keep their schema; only KEY requires inference of a STRING/BYTES field.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum EnvelopeSchemaPlan {
    Exact(SchemaDefinition),
    Inferred(Vec<(FieldName, EnvelopeValueType)>),
}

/// What the host evaluates for the envelope of every record an emitter publishes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EmitterEnvelopePlan {
    /// What every record carries whatever it holds: the flag and duration clauses.
    pub(crate) fixed: RecordEnvelope,
    /// The values each record computes, absent where the envelope computes none.
    pub(crate) computed: Option<ComputedEnvelopePlan>,
    pub(crate) sources: BTreeMap<RelayName, ResolvedParametrization>,
    pub(crate) partition_from_branch: bool,
}

/// The units an emitter runs as, and so which units of an input relay each of them reads.
/// An absent count awaits topology; one is the single unit, and a larger count names instances.
/// The nonzero niche keeps resolved and waiting plans the size of one `u64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EmitterUnitPlan {
    count: Option<NonZeroU64>,
}

impl EmitterUnitPlan {
    const AWAITING_TOPOLOGY: Self = Self { count: None };
    const SINGLE: Self = Self {
        count: Some(NonZeroU64::MIN),
    };

    const fn instances(count: NonZeroU64) -> Self {
        Self { count: Some(count) }
    }

    /// Every unit the emitter runs as, in unit order, or `None` when its count reaches beyond
    /// the execution-unit range.
    pub(crate) fn units(self) -> Option<Vec<Unit>> {
        match self.count {
            None => Some(Vec::new()),
            Some(count) if count.get() == 1 => Some(vec![Unit::SINGLE]),
            Some(count) => {
                let mut units = Vec::new();
                for index in 0..count.get() {
                    let Ok(unit) = Unit::try_instance(index) else {
                        return None;
                    };
                    units.push(unit);
                }
                Some(units)
            }
        }
    }

    /// The units of an input relay divided into `partitions` that the emitter's `unit` reads.
    pub(crate) fn input_units(
        self,
        unit: Unit,
        partitions: Option<ResolvedParametrizerPartitions>,
    ) -> EmitterInputUnits {
        let count = match self.count {
            None => return EmitterInputUnits::Units(Vec::new()),
            Some(count) if count.get() == 1 => return EmitterInputUnits::WholeRelay,
            Some(count) => count,
        };
        let UnitKind::Instance(instance) = unit.kind() else {
            return EmitterInputUnits::Units(Vec::new());
        };
        let partitions = partitions.unwrap_or(ResolvedParametrizerPartitions::ONE);
        EmitterInputUnits::Units(partitions.units_served_by(instance, count))
    }

    /// Whether `unit` serves no unit of any of `inputs`, so it runs nothing.
    pub(crate) fn is_idle(self, unit: Unit, inputs: &[EmitterInputPlan]) -> bool {
        for input in inputs {
            match self.input_units(unit, input.partitions) {
                EmitterInputUnits::WholeRelay => return false,
                EmitterInputUnits::Units(units) => {
                    if !units.is_empty() {
                        return false;
                    }
                }
            }
        }
        true
    }
}

/// The planned inputs of an emitter and the Arrow schema they share.
struct DecidedInputs<'a> {
    inputs: Vec<EmitterInputPlan>,
    schema: StdArc<arrow_schema::Schema>,
    parametrization: &'a ResolvedParametrization,
}

/// The units of one input relay that one unit of an emitter reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EmitterInputUnits {
    /// The whole relay, through one consumer of every unit, as a single-unit emitter reads it.
    WholeRelay,
    /// Exactly these relay units, each through that unit's own consumer; none for an instance
    /// that serves no partition of the relay.
    Units(Vec<Unit>),
}

/// One emitter's complete in-memory decision. The host binds resource mounts and VM programs
/// against local resources, then executes these typed edges and policies.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EmitterExecutionPlan {
    pub(crate) name: EmitterName,
    pub(crate) mode: AckMode,
    pub(crate) units: EmitterUnitPlan,
    pub(crate) inputs: Vec<EmitterInputPlan>,
    pub(crate) collect_policy: Option<InputCollectPolicy>,
    pub(crate) codec: Option<CodecName>,
    /// The validated schema of the rows handed to this emitter's emitter.
    pub(crate) output_schema: Arc<CompiledSchema>,
    pub(crate) connector: EmitterStartPlan<DeclaredClientConfig>,
    pub(crate) route: Option<EmitterRoutePlan>,
    pub(crate) http_request: Option<SpannedNode<Program>>,
    pub(crate) ordering_group: Option<EmitterOrderingGroupPlan>,
    /// The envelope every record carries, absent where the emitter writes none.
    pub(crate) envelope: Option<EmitterEnvelopePlan>,
    pub(crate) flush_policy: FlushPolicy,
    /// Whether handling an error with the emitter's arms can read the row it names.
    pub(crate) error_arms_read_rows: bool,
    pub(crate) general_error_policy: GeneralErrorPolicy,
    pub(crate) materialized_state: Vec<MaterializedStateDependency>,
}

impl EmitterExecutionPlan {
    /// The units of `input` that this emitter's `unit` reads.
    pub(crate) fn input_units(&self, unit: Unit, input: &EmitterInputPlan) -> EmitterInputUnits {
        self.units.input_units(unit, input.partitions)
    }

    /// Whether `unit` serves no unit of any input relay, so it runs nothing.
    pub(crate) fn is_idle(&self, unit: Unit) -> bool {
        self.units.is_idle(unit, &self.inputs)
    }

    /// The planned inputs of `emitter` in written order, with their source filters, and the
    /// schema they share.
    fn decide_inputs<'a>(
        emitter: &CreateEmitter,
        activation: &'a DomainActivationPlan,
    ) -> error_stack::Result<DecidedInputs<'a>, EmitterExecutionPlanError> {
        let mut source_filters = BTreeMap::new();
        for source_filter in emitter.from.where_clauses() {
            source_filters.insert(&source_filter.relay, &source_filter.where_clause);
        }
        let mut inputs = Vec::with_capacity(emitter.from.relays().len());
        let mut first_input = None;
        for relay in emitter.from.relays() {
            let planned = activation.relays.get(relay).ok_or_else(|| {
                Report::new(EmitterExecutionPlanError::MissingRelay {
                    emitter: emitter.name.clone(),
                    relay: relay.clone(),
                })
            })?;
            if first_input.is_none() {
                first_input = Some(planned);
            }
            let from_where = match source_filters.get(relay) {
                Some(expression) => Some(LoweredFilter::input(expression).change_context(
                    EmitterExecutionPlanError::SourceFilter {
                        emitter: emitter.name.clone(),
                        relay: relay.clone(),
                    },
                )?),
                None => None,
            };
            inputs.push(EmitterInputPlan {
                relay: relay.clone(),
                from_where,
                retention: planned.retention,
                partitions: planned.parametrization.partitions(),
            });
        }
        let first_input = first_input.ok_or_else(|| {
            Report::new(EmitterExecutionPlanError::MissingInput {
                emitter: emitter.name.clone(),
            })
        })?;
        Ok(DecidedInputs {
            inputs,
            schema: first_input.schema.arrow_schema(),
            parametrization: &first_input.parametrization,
        })
    }

    /// The unit plan the scheduled `units` of `emitter` form, refused unless they are exactly the
    /// units its declaration and its inputs' shared parametrizer give it.
    fn decide_units<'a>(
        emitter: &CreateEmitter,
        units: impl Iterator<Item = &'a Unit>,
        parametrization: &ResolvedParametrization,
    ) -> error_stack::Result<EmitterUnitPlan, EmitterExecutionPlanError> {
        let plan = if emitter.instances == EmitterInstances::PerPartition
            && parametrization.is_awaiting_topology()
        {
            EmitterUnitPlan::AWAITING_TOPOLOGY
        } else {
            let declared = match emitter.instances {
                EmitterInstances::Count(count) => count,
                EmitterInstances::PerPartition => {
                    let partitions = parametrization.partitions().ok_or_else(|| {
                        Report::new(EmitterExecutionPlanError::UnitDeclaration {
                            emitter: emitter.name.clone(),
                        })
                    })?;
                    NonZeroU64::from(partitions.count())
                }
            };
            if declared.get() == 1 {
                EmitterUnitPlan::SINGLE
            } else {
                EmitterUnitPlan::instances(declared)
            }
        };
        let mut scheduled = Vec::new();
        for unit in units {
            scheduled.push(*unit);
        }
        let Some(expected) = plan.units() else {
            return Err(Report::new(EmitterExecutionPlanError::UnitDeclaration {
                emitter: emitter.name.clone(),
            }));
        };
        if scheduled != expected {
            return Err(Report::new(EmitterExecutionPlanError::UnitDeclaration {
                emitter: emitter.name.clone(),
            }));
        }
        Ok(plan)
    }

    fn decide(
        emitter: &CreateEmitter,
        nodes: &ScheduledNodes,
        placement: &NodePlacement,
        activation: &DomainActivationPlan,
    ) -> error_stack::Result<Self, EmitterExecutionPlanError> {
        let client = match emitter.connector.client() {
            Some(name) => nodes
                .get(&NodeRef::new(ModelKind::Client, name))
                .map(|node| node.config.as_ref()),
            None => None,
        };
        let catalog_client = match emitter.connector.catalog_client() {
            Some(catalog) => nodes
                .get(&NodeRef::new(ModelKind::Client, catalog.client))
                .map(|node| node.config.as_ref()),
            None => None,
        };
        let connector = EmitterStartPlan::decide(
            emitter,
            EmitterClientModels {
                client,
                catalog_client,
            },
        )
        .change_context(EmitterExecutionPlanError::Connector {
            emitter: emitter.name.clone(),
        })?;

        let DecidedInputs {
            inputs,
            schema: input_schema,
            parametrization,
        } = Self::decide_inputs(emitter, activation)?;
        let units = Self::decide_units(emitter, placement.units.keys(), parametrization)?;
        let codec = emitter.body.codec().cloned();
        let output_schema = match emitter.connector.as_ref() {
            nervix_models::EmitterEntity::Client(nervix_models::ClientEmitter::Consumer(
                nervix_models::ClientConsumerEmitter { schema, .. },
            )) => activation
                .schemas
                .get(schema)
                .ok_or_else(|| {
                    Report::new(EmitterExecutionPlanError::MissingClientSchema {
                        emitter: emitter.name.clone(),
                        schema: schema.clone(),
                    })
                })?
                .clone(),
            _ => match &codec {
                Some(codec) => {
                    let planned = activation.codecs.get(codec).ok_or_else(|| {
                        Report::new(EmitterExecutionPlanError::MissingCodec {
                            emitter: emitter.name.clone(),
                            codec: codec.clone(),
                        })
                    })?;
                    planned.schema.clone()
                }
                None => activation
                    .relays
                    .get(
                        emitter
                            .from
                            .relays()
                            .first()
                            .verified("an emitter has an input relay"),
                    )
                    .verified("the input relay was resolved above")
                    .schema
                    .clone(),
            },
        };
        let route = Self::route(emitter, &input_schema, &output_schema.arrow_schema())?;
        let http_request = Self::http_request(emitter)?;
        let mut ordering_group = Self::ordering_group(emitter, &input_schema)?;
        if let Some(EmitterOrderingGroupPlan::Expression { sources, .. }) = &mut ordering_group
            && let nervix_models::EmitterEntity::Sqs(nervix_models::SqsEmitter::Queue(entity)) =
                emitter.connector.as_ref()
            && entity
                .fifo_group
                .as_ref()
                .is_some_and(Expression::reads_branch_fields)
        {
            *sources = Self::sources(emitter, activation);
        }
        let mut envelope = EmitterEnvelopePlan::decide(emitter, Self::constructs_output(emitter))?;
        if let Some(plan) = &mut envelope
            && (emitter.envelope.partition_from_branch || emitter.envelope.key.is_some())
        {
            plan.sources = Self::sources(emitter, activation);
        }
        Ok(Self {
            name: emitter.name.clone(),
            mode: emitter.mode,
            units,
            inputs,
            collect_policy: emitter.from.collect_policy.clone(),
            codec,
            output_schema,
            connector,
            route,
            http_request,
            ordering_group,
            envelope,
            flush_policy: emitter.flush_policy.clone(),
            error_arms_read_rows: emitter.error_arms.read_rows(),
            general_error_policy: emitter.general_error_policy.clone(),
            materialized_state: emitter.materialized_state.clone(),
        })
    }

    /// Whether the emitter's route constructs the record it publishes from each source record: a
    /// codec or native body, built by the construction the emitter writes or, for an HTTP emitter,
    /// by the request route it always runs. Otherwise the emitter publishes its source records.
    pub(crate) fn constructs_output(emitter: &CreateEmitter) -> bool {
        let output_body = match emitter.body {
            nervix_models::EmitterBody::Codec { .. } | nervix_models::EmitterBody::Client => true,
            nervix_models::EmitterBody::WithoutBody | nervix_models::EmitterBody::Values => false,
        };
        let runs_route = !emitter.construction.is_empty()
            || matches!(
                emitter.connector.as_ref(),
                nervix_models::EmitterEntity::Http(_)
            );
        output_body && runs_route
    }

    fn sources(
        emitter: &CreateEmitter,
        activation: &DomainActivationPlan,
    ) -> BTreeMap<RelayName, ResolvedParametrization> {
        let mut sources = BTreeMap::new();
        for relay in emitter.from.relays() {
            let planned = activation
                .relays
                .get(relay)
                .verified("all emitter sources were resolved");
            sources.insert(relay.clone(), planned.parametrization.clone());
        }
        sources
    }

    pub(crate) fn route(
        emitter: &CreateEmitter,
        input: &arrow_schema::Schema,
        output: &arrow_schema::Schema,
    ) -> error_stack::Result<Option<EmitterRoutePlan>, EmitterExecutionPlanError> {
        let codec_route = emitter.body.codec().is_some()
            || matches!(emitter.body, nervix_models::EmitterBody::Client);
        if emitter.construction.is_empty()
            && !matches!(
                emitter.connector.as_ref(),
                nervix_models::EmitterEntity::Http(_)
            )
        {
            return Ok(None);
        }
        let construction = match emitter.connector.as_ref() {
            nervix_models::EmitterEntity::Http(_) => RouteConstruction {
                invocations: Vec::new(),
                ..emitter.construction.clone()
            },
            _ => emitter.construction.clone(),
        };
        if construction.is_empty() && !codec_route {
            return Ok(None);
        }
        if !codec_route
            && (construction.inherit.is_some()
                || !construction.assignments.is_empty()
                || !construction.invocations.is_empty())
        {
            return Err(Report::new(EmitterExecutionPlanError::DirectConstruction {
                emitter: emitter.name.clone(),
            }));
        }
        let program = if codec_route {
            lower_transforming_route(&construction, input, output)
        } else {
            lower_route_construction(&construction, SemanticScopePolicy::read_only("input"))
        }
        .change_context(EmitterExecutionPlanError::Route {
            emitter: emitter.name.clone(),
        })?;
        if program
            .inner
            .invoke
            .iter()
            .any(|invocation| invocation.inner.function == FunctionName::WriteHeader)
            && !emitter.connector.capabilities().writes_headers()
        {
            return Err(Report::new(EmitterExecutionPlanError::Headers {
                emitter: emitter.name.clone(),
                connector: emitter.connector.transport_label(),
            }));
        }
        let inherited_count = if codec_route {
            program
                .inner
                .set
                .len()
                .checked_sub(construction.assignments.len())
                .assured("the lowered route lists inherited SET steps before declared assignments")
        } else {
            0
        };
        let header_writes = emitter
            .connector
            .capabilities()
            .headers
            .map(|model| model.values);
        Ok(Some(EmitterRoutePlan {
            program,
            inherited_count,
            codec_route,
            header_writes,
        }))
    }

    fn http_request(
        emitter: &CreateEmitter,
    ) -> error_stack::Result<Option<SpannedNode<Program>>, EmitterExecutionPlanError> {
        let nervix_models::EmitterEntity::Http(nervix_models::HttpEmitter::Request(
            nervix_models::HttpRequestEmitter { method, path, .. },
        )) = emitter.connector.as_ref()
        else {
            return Ok(None);
        };
        let method_field = FieldName::parse("method").assured("method is a valid field literal");
        let path_field = FieldName::parse("path").assured("path is a valid field literal");
        let construction = RouteConstruction {
            assignments: vec![
                Assignment {
                    target: AssignmentTarget::bare(method_field),
                    value: method.clone(),
                },
                Assignment {
                    target: AssignmentTarget::bare(path_field),
                    value: path.clone(),
                },
            ],
            invocations: emitter.construction.invocations.clone(),
            ..RouteConstruction::default()
        };
        let program = lower_route_construction(
            &construction,
            SemanticScopePolicy::read_write("message", HTTP_REQUEST_NAMESPACE),
        )
        .change_context(EmitterExecutionPlanError::HttpRequest {
            emitter: emitter.name.clone(),
        })?;
        Ok(Some(program))
    }

    fn ordering_group(
        emitter: &CreateEmitter,
        input: &arrow_schema::Schema,
    ) -> error_stack::Result<Option<EmitterOrderingGroupPlan>, EmitterExecutionPlanError> {
        let nervix_models::EmitterEntity::Sqs(nervix_models::SqsEmitter::Queue(
            nervix_models::SqsQueueEmitter {
                fifo_group: Some(group),
                ..
            },
        )) = emitter.connector.as_ref()
        else {
            return Ok(None);
        };
        let expression = group;
        let plan = EmitterOrderingGroupPlan::expression(&emitter.name, expression, input)?;
        Ok(Some(plan))
    }
}

impl EmitterOrderingGroupPlan {
    pub(crate) fn expression(
        emitter: &EmitterName,
        expression: &Expression,
        input: &arrow_schema::Schema,
    ) -> error_stack::Result<Self, EmitterExecutionPlanError> {
        let field = FieldName::parse(EmitterOrderingGroupPlan::FIELD)
            .assured("ordering_group is a valid field literal");
        let output = StdArc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            field.as_str(),
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let construction = RouteConstruction {
            assignments: vec![Assignment {
                target: AssignmentTarget::bare(field),
                value: expression.clone(),
            }],
            ..RouteConstruction::default()
        };
        let program = lower_transforming_route(&construction, input, output.as_ref())
            .change_context(EmitterExecutionPlanError::OrderingGroup {
                emitter: emitter.clone(),
            })?;
        Ok(Self::Expression {
            program,
            sources: BTreeMap::new(),
        })
    }
}

/// One value an envelope computes for every record: what it sets, the exact type it has and the
/// expression that computes it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EnvelopeValue {
    pub(crate) target: EnvelopeTarget,
    pub(crate) ty: EnvelopeValueType,
    pub(crate) expression: Expression,
}

impl EmitterEnvelopePlan {
    /// The envelope plan of `emitter`, absent where it writes no envelope clause, sets no property
    /// and its destination computes no routing key.
    ///
    /// The registry has checked every clause and property against the emitter's entity and every
    /// duration and expression type, so a failure here is a Model that skipped that validation.
    fn decide(
        emitter: &CreateEmitter,
        reads_output: bool,
    ) -> error_stack::Result<Option<Self>, EmitterExecutionPlanError> {
        let envelope = &emitter.envelope;
        let routing_key = emitter.connector.routing_key();
        if envelope.is_empty() && routing_key.is_none() {
            return Ok(None);
        }
        let invalid = || EmitterExecutionPlanError::Envelope {
            emitter: emitter.name.clone(),
        };
        let deliver_after = match &envelope.deliver_after {
            Some(text) => Some(parse_duration_text(text).change_context_lazy(invalid)?),
            None => None,
        };
        let delay = match &envelope.delay {
            Some(text) => Some(parse_duration_text(text).change_context_lazy(invalid)?),
            None => None,
        };
        let fixed = RecordEnvelope {
            persistent: envelope.persistent,
            mandatory: envelope.mandatory,
            retain: envelope.retain,
            deliver_after,
            delay,
            ..RecordEnvelope::default()
        };

        let declared = emitter.connector.capabilities();
        let mut values = Vec::new();
        // The destination comes before the envelope in a statement, so the routing key is the first
        // value a record's evaluation can fail at.
        if let Some(expression) = routing_key {
            values.push(EnvelopeValue {
                target: EnvelopeTarget::RoutingKey,
                ty: nervix_models::PropertyType::String.into(),
                expression: expression.clone(),
            });
        }
        for clause in envelope.clauses() {
            let EnvelopeClauseForm::Expression(ty) = clause.kind().form() else {
                continue;
            };
            let expression = clause
                .expression()
                .assured("a clause whose form is an expression holds the expression it evaluates");
            values.push(EnvelopeValue {
                target: EnvelopeTarget::Clause(clause.kind()),
                ty,
                expression: expression.clone(),
            });
        }
        for property in &envelope.properties {
            let Some(declaration) = declared.property(&property.name) else {
                return Err(Report::new(invalid()).attach_printable(format!(
                    "{} emitters declare no PROPERTIES key '{}'",
                    emitter.connector.kind(),
                    property.name
                )));
            };
            values.push(EnvelopeValue {
                target: EnvelopeTarget::Property(*declaration),
                ty: declaration.ty.into(),
                expression: property.expression.clone(),
            });
        }
        let mut plan = Self::computing(fixed, values, reads_output).change_context_lazy(invalid)?;
        plan.partition_from_branch = envelope.partition_from_branch;
        Ok(Some(plan))
    }

    /// The plan of an envelope whose every record carries `fixed` and computes `values`, in order:
    /// one program writing each value into a non-null field of its exact type, named by its
    /// position.
    pub(crate) fn computing(
        fixed: RecordEnvelope,
        values: Vec<EnvelopeValue>,
        reads_output: bool,
    ) -> nervix_vm::FrontendResult<Self> {
        if values.is_empty() {
            return Ok(Self {
                fixed,
                computed: None,
                sources: BTreeMap::new(),
                partition_from_branch: false,
            });
        }
        let mut targets = Vec::with_capacity(values.len());
        let mut schema = if values
            .iter()
            .any(|value| value.ty == EnvelopeValueType::Key)
        {
            EnvelopeSchemaPlan::Inferred(Vec::with_capacity(values.len()))
        } else {
            EnvelopeSchemaPlan::Exact(SchemaDefinition {
                name: SchemaName::parse(ENVELOPE_NAMESPACE)
                    .assured("the envelope namespace is a schema name"),
                fields: Vec::with_capacity(values.len()),
            })
        };
        let mut assignments = Vec::with_capacity(values.len());
        for (index, value) in values.into_iter().enumerate() {
            let name = FieldName::parse(&format!("value_{index}"))
                .assured("value_ followed by a position is a valid field literal");
            match &mut schema {
                EnvelopeSchemaPlan::Exact(schema) => {
                    let EnvelopeValueType::Exact(ty) = value.ty else {
                        unreachable!("only exact declarations choose the exact schema")
                    };
                    schema.fields.push(SchemaField {
                        name: name.clone(),
                        ty: ty.into(),
                        optional: false,
                        sensitive: false,
                    });
                }
                EnvelopeSchemaPlan::Inferred(fields) => fields.push((name.clone(), value.ty)),
            }
            assignments.push(Assignment {
                target: AssignmentTarget::bare(name),
                value: value.expression,
            });
            targets.push(value.target);
        }
        let program = lower_route_construction(
            &RouteConstruction {
                assignments,
                ..RouteConstruction::default()
            },
            SemanticScopePolicy::read_write("message", ENVELOPE_NAMESPACE),
        )?;
        Ok(Self {
            fixed,
            computed: Some(ComputedEnvelopePlan {
                targets,
                reads_output,
                schema,
                program,
            }),
            sources: BTreeMap::new(),
            partition_from_branch: false,
        })
    }
}

/// All emitters of a schedule, including ones placed on other nodes, planned from the same
/// revision as the relay and codec surfaces they bind to.
#[derive(Debug, Clone, Default)]
pub(crate) struct EmitterExecutionPlans {
    emitters: BTreeMap<EmitterName, Arc<EmitterExecutionPlan>>,
}

impl EmitterExecutionPlans {
    pub(crate) fn from_scheduled_nodes(
        nodes: &ScheduledNodes,
        placement: &DomainPlacement,
        activation: &DomainActivationPlan,
    ) -> error_stack::Result<Self, EmitterExecutionPlanError> {
        let mut plans = Self::default();
        for (identity, node) in nodes {
            let Model::Emitter(emitter) = node.config.as_ref() else {
                continue;
            };
            if node.identifier != ModelName::from(&emitter.name) {
                return Err(Report::new(EmitterExecutionPlanError::Identity {
                    emitter: emitter.name.clone(),
                }));
            }
            let units = placement.of(identity);
            let plan = EmitterExecutionPlan::decide(emitter, nodes, units, activation)?;
            plans.emitters.insert(emitter.name.clone(), Arc::new(plan));
        }
        Ok(plans)
    }

    pub(crate) fn emitter(&self, name: &EmitterName) -> Option<&Arc<EmitterExecutionPlan>> {
        self.emitters.get(name)
    }

    pub(crate) fn emitters(&self) -> impl Iterator<Item = &Arc<EmitterExecutionPlan>> {
        self.emitters.values()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{
        AckMode, ClientName, EmitterBody, EmitterEntity, FlushPolicy, GeneralErrorPolicy,
        HttpEmitter, HttpRequestEmitter, ProcessorInputs, RetryPolicy, SqsEmitter, SqsQueueEmitter,
        ZeroMqEmitter, ZeroMqPushEmitter,
    };
    use nonzero_ext::nonzero;

    use super::*;

    fn named<N>(raw: &str) -> N
    where
        N: for<'a> TryFrom<&'a str>,
        for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
    {
        N::try_from(raw).expect("the fixture uses valid names")
    }

    #[test]
    fn connector_diagnostics_name_the_http_entity_and_client_output() {
        assert_eq!(
            EmitterExecutionPlanError::HttpRequest {
                emitter: named("output"),
            }
            .to_string(),
            "HTTP REQUEST emitter 'output' has invalid request fields"
        );
        assert_eq!(
            EmitterExecutionPlanError::MissingClientSchema {
                emitter: named("output"),
                schema: named("events"),
            }
            .to_string(),
            "emitter 'output' exports a missing CLIENT output schema 'events'"
        );
    }

    fn expression(raw: &str) -> Expression {
        nervix_plexus::parse_expression(raw).expect("the fixture uses valid expressions")
    }

    fn emitter(connector: EmitterEntity, body: EmitterBody) -> CreateEmitter {
        CreateEmitter {
            labels: Default::default(),
            instances: nervix_models::EmitterInstances::ONE,
            name: named("output"),
            from: ProcessorInputs::single(named("input_relay")),
            body,
            envelope: Box::new(nervix_models::EmitterEnvelope::default()),
            connector: Box::new(connector),
            batch: None,
            flush_policy: FlushPolicy::Immediate,
            error_arms: nervix_models::ErrorArms::NONE,
            general_error_policy: GeneralErrorPolicy::Log,
            mode: AckMode::Attached,
            construction: RouteConstruction::default(),
            materialized_state: Vec::new(),
        }
    }

    fn retry_policy() -> RetryPolicy {
        RetryPolicy {
            backoff: "100ms".to_string(),
            max_backoff: "1s".to_string(),
        }
    }

    fn instance(index: u64) -> Unit {
        Unit::try_instance(index).assured("the fixture index fits the execution-unit range")
    }

    fn partition(index: u32) -> Unit {
        Unit::partition(index)
    }

    fn partitions(count: u16) -> ResolvedParametrizerPartitions {
        ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).assured("the fixture counts are nonzero"),
        )
    }

    fn key_schema() -> SchemaDefinition {
        SchemaDefinition {
            name: named("tenant_key"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: nervix_models::ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        }
    }

    fn parametrization(partitions: ResolvedParametrizerPartitions) -> ResolvedParametrization {
        ResolvedParametrization::parametrized(named("by_tenant"), key_schema(), partitions)
    }

    fn input(relay: &str, partitions: Option<ResolvedParametrizerPartitions>) -> EmitterInputPlan {
        EmitterInputPlan {
            relay: named(relay),
            from_where: None,
            partitions,
            retention: partitions.map(|_| PlannedRelayRetention {
                ttl: std::time::Duration::from_secs(300),
                max_branches: nonzero!(1024usize),
            }),
        }
    }

    fn instanced(instances: EmitterInstances) -> CreateEmitter {
        let mut emitter = emitter(
            EmitterEntity::ZeroMq(ZeroMqEmitter::Push(ZeroMqPushEmitter {
                mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: retry_policy(),
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("emitter"),
            })),
            EmitterBody::Codec {
                codec: named("codec"),
            },
        );
        emitter.instances = instances;
        emitter
    }

    #[test]
    fn scheduled_units_must_be_exactly_the_declared_instances() {
        let four = parametrization(partitions(4));
        let single = EmitterExecutionPlan::decide_units(
            &instanced(EmitterInstances::ONE),
            [Unit::SINGLE].iter(),
            &four,
        )
        .expect("a default emitter runs as its single unit");
        assert_eq!(single, EmitterUnitPlan::SINGLE);

        let counted = [instance(0), instance(1), instance(2)];
        assert_eq!(
            EmitterExecutionPlan::decide_units(
                &instanced(EmitterInstances::Count(nonzero!(3u64))),
                counted.iter(),
                &four,
            )
            .expect("three scheduled instances match INSTANCES 3"),
            EmitterUnitPlan::instances(nonzero!(3u64))
        );
        let per_partition = [instance(0), instance(1), instance(2), instance(3)];
        assert_eq!(
            EmitterExecutionPlan::decide_units(
                &instanced(EmitterInstances::PerPartition),
                per_partition.iter(),
                &four,
            )
            .expect("one instance per partition of the shared parametrizer"),
            EmitterUnitPlan::instances(nonzero!(4u64))
        );
        assert_eq!(
            EmitterExecutionPlan::decide_units(
                &instanced(EmitterInstances::PerPartition),
                [Unit::SINGLE].iter(),
                &parametrization(ResolvedParametrizerPartitions::ONE),
            )
            .expect("one partition runs as the single unit"),
            EmitterUnitPlan::SINGLE
        );

        for scheduled in [
            vec![Unit::SINGLE],
            vec![instance(0), instance(1)],
            vec![instance(0), instance(1), instance(3)],
            vec![instance(0), instance(1), instance(2), instance(3)],
        ] {
            let error = EmitterExecutionPlan::decide_units(
                &instanced(EmitterInstances::Count(nonzero!(3u64))),
                scheduled.iter(),
                &four,
            )
            .expect_err("a schedule that differs from the declaration is refused");
            assert!(matches!(
                error.current_context(),
                EmitterExecutionPlanError::UnitDeclaration { emitter } if emitter.as_str() == "output"
            ));
        }
    }

    #[test]
    fn an_emitter_awaiting_inherited_topology_has_no_running_units() {
        let parametrization =
            ResolvedParametrization::awaiting_topology(named("by_tenant"), key_schema());
        let emitter = instanced(EmitterInstances::PerPartition);
        let plan = EmitterExecutionPlan::decide_units(&emitter, [].iter(), &parametrization)
            .expect("an unresolved inherited parametrization has no execution units");
        assert_eq!(plan, EmitterUnitPlan::AWAITING_TOPOLOGY);
        assert_eq!(
            std::mem::size_of::<EmitterUnitPlan>(),
            std::mem::size_of::<u64>()
        );
        assert_eq!(plan.units(), Some(Vec::new()));
        assert_eq!(
            plan.input_units(Unit::SINGLE, None),
            EmitterInputUnits::Units(Vec::new())
        );
        for units in [vec![Unit::SINGLE], vec![instance(0)]] {
            let error =
                EmitterExecutionPlan::decide_units(&emitter, units.iter(), &parametrization)
                    .expect_err("an unresolved branch cannot invent an execution unit");
            assert!(matches!(
                error.current_context(),
                EmitterExecutionPlanError::UnitDeclaration { .. }
            ));
        }
    }

    #[test]
    fn each_instance_reads_the_partitions_congruent_to_its_index_and_a_single_unit_reads_all() {
        let plan = EmitterUnitPlan::instances(nonzero!(3u64));
        let inputs = [
            input("events", Some(partitions(4))),
            input("more_events", Some(partitions(4))),
        ];
        let served = [
            vec![partition(0), partition(3)],
            vec![partition(1)],
            vec![partition(2)],
        ];
        for (index, units) in (0_u64..).zip(served) {
            for input in &inputs {
                assert_eq!(
                    plan.input_units(instance(index), input.partitions),
                    EmitterInputUnits::Units(units.clone())
                );
            }
            assert!(!plan.is_idle(instance(index), &inputs));
        }
        assert_eq!(
            plan.units(),
            Some(vec![instance(0), instance(1), instance(2)])
        );
        assert_eq!(
            EmitterUnitPlan::SINGLE.input_units(Unit::SINGLE, Some(partitions(4))),
            EmitterInputUnits::WholeRelay
        );
        assert!(!EmitterUnitPlan::SINGLE.is_idle(Unit::SINGLE, &inputs));
        assert_eq!(EmitterUnitPlan::SINGLE.units(), Some(vec![Unit::SINGLE]));
    }

    #[test]
    fn instances_beyond_the_partitions_they_could_serve_are_idle() {
        let plan = EmitterUnitPlan::instances(nonzero!(6u64));
        let partitioned = [input("events", Some(partitions(4)))];
        for index in 0..4 {
            assert!(!plan.is_idle(instance(index), &partitioned));
        }
        for index in 4..6 {
            assert_eq!(
                plan.input_units(instance(index), Some(partitions(4))),
                EmitterInputUnits::Units(Vec::new())
            );
            assert!(plan.is_idle(instance(index), &partitioned));
        }
        let unpartitioned = [input("events", None)];
        assert_eq!(
            plan.input_units(instance(0), None),
            EmitterInputUnits::Units(vec![Unit::SINGLE])
        );
        assert!(!plan.is_idle(instance(0), &unpartitioned));
        assert!(plan.is_idle(instance(1), &unpartitioned));
    }

    fn input_schema() -> arrow_schema::Schema {
        arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "seq",
            arrow_schema::DataType::Int64,
            false,
        )])
    }

    #[test]
    fn direct_emitter_lowers_only_its_filter_and_codec_emitter_preserves_empty_route() {
        let mut direct = emitter(
            EmitterEntity::Http(HttpEmitter::Request(HttpRequestEmitter {
                mode: nervix_models::HttpRequestPublishingMode::Ack {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: retry_policy(),
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named::<ClientName>("api"),
                method: expression("'POST'"),
                path: expression("'/events'"),
            })),
            EmitterBody::WithoutBody,
        );
        direct.construction.where_clause = Some(expression("input.seq > 0"));
        let route = EmitterExecutionPlan::route(&direct, &input_schema(), &input_schema())
            .expect("the direct predicate should lower")
            .expect("the predicate produces a route program");
        assert!(!route.codec_route);
        assert!(route.program.inner.filter.is_some());
        assert_eq!(route.inherited_count, 0);

        *direct.connector = EmitterEntity::ZeroMq(ZeroMqEmitter::Push(ZeroMqPushEmitter {
            mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                retry_policy: nervix_models::EmitterRetryPolicy {
                    pacing: retry_policy(),
                    give_up_after: None,
                    lost_in_flight: None,
                },
            },
            client: named("emitter"),
        }));
        direct.body = EmitterBody::Codec {
            codec: named("codec"),
        };
        direct.construction = RouteConstruction::default();
        assert!(
            EmitterExecutionPlan::route(&direct, &input_schema(), &input_schema())
                .expect("an empty codec route is valid")
                .is_none()
        );
    }

    #[test]
    fn http_request_fields_are_lowered_beside_the_route() {
        let http = emitter(
            EmitterEntity::Http(HttpEmitter::Request(HttpRequestEmitter {
                mode: nervix_models::HttpRequestPublishingMode::Ack {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: retry_policy(),
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("api"),
                method: expression("'POST'"),
                path: expression("'/events'"),
            })),
            EmitterBody::WithoutBody,
        );
        let request = EmitterExecutionPlan::http_request(&http)
            .expect("HTTP fields should lower")
            .expect("HTTP has request fields");
        assert_eq!(request.inner.set.len(), 2);
        assert_eq!(request.inner.set[0].0.field, "method");
        assert_eq!(request.inner.set[1].0.field, "path");
        assert!(
            EmitterExecutionPlan::route(&http, &input_schema(), &input_schema())
                .expect("HTTP has a valid empty route")
                .is_none()
        );
    }

    #[test]
    fn sqs_ordering_group_is_lowered() {
        let sqs = emitter(
            EmitterEntity::Sqs(SqsEmitter::Queue(SqsQueueEmitter {
                mode: nervix_models::SqsQueuePublishingMode::Ack {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: retry_policy(),
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("queue_client"),
                queue: named("events.fifo"),
                fifo_group: Some(expression("'group'")),
                send: nervix_models::SqsSend::Single,
            })),
            EmitterBody::Codec {
                codec: named("codec"),
            },
        );
        let group = EmitterExecutionPlan::ordering_group(&sqs, &input_schema())
            .expect("the group expression should lower")
            .expect("SQS has a group");
        let EmitterOrderingGroupPlan::Expression { program, .. } = group;
        assert_eq!(
            program.inner.set[0].0.field,
            EmitterOrderingGroupPlan::FIELD
        );
    }

    fn zero_mq(body: EmitterBody) -> CreateEmitter {
        emitter(
            EmitterEntity::ZeroMq(ZeroMqEmitter::Push(ZeroMqPushEmitter {
                mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: retry_policy(),
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("emitter"),
            })),
            body,
        )
    }

    fn codec_body() -> EmitterBody {
        EmitterBody::Codec {
            codec: named("codec"),
        }
    }

    #[test]
    fn an_envelope_plans_its_fixed_clauses_and_one_program_computing_its_values_in_order() {
        let mut enveloped = zero_mq(codec_body());
        *enveloped.envelope = nervix_models::EmitterEnvelope {
            persistent: true,
            deliver_after: Some("5s".to_string()),
            timestamp: Some(expression("now()")),
            message_id: Some(expression("'event-1'")),
            ..nervix_models::EmitterEnvelope::default()
        };

        let plan = EmitterEnvelopePlan::decide(&enveloped, false)
            .expect("the envelope plans")
            .expect("the emitter writes an envelope");

        assert_eq!(
            plan.fixed,
            RecordEnvelope {
                persistent: true,
                deliver_after: Some(std::time::Duration::from_secs(5)),
                ..RecordEnvelope::default()
            }
        );
        let computed = plan.computed.expect("the envelope computes two values");
        assert_eq!(
            computed.targets,
            vec![
                EnvelopeTarget::Clause(EnvelopeClauseKind::Timestamp),
                EnvelopeTarget::Clause(EnvelopeClauseKind::MessageId),
            ]
        );
        let EnvelopeSchemaPlan::Exact(schema) = &computed.schema else {
            panic!("these clauses have exact declared types")
        };
        let fields = schema
            .fields
            .iter()
            .map(|field| (field.name.as_str(), field.ty.clone(), field.optional))
            .collect::<Vec<_>>();
        assert_eq!(
            fields,
            vec![
                ("value_0", nervix_models::ParseAsType::Datetime, false),
                ("value_1", nervix_models::ParseAsType::String, false),
            ]
        );
        assert_eq!(computed.program.inner.set.len(), 2);
        assert!(!computed.reads_output);
    }

    /// A RabbitMQ exchange emitter's routing key is computed by the envelope program, first, so a
    /// record carries it with its envelope even where its statement writes no envelope clause.
    #[test]
    fn a_routing_key_is_the_first_value_the_envelope_program_computes() {
        let exchange = |envelope: nervix_models::EmitterEnvelope| {
            let mut emitter = emitter(
                EmitterEntity::RabbitMq(nervix_models::RabbitMqEmitter::Exchange(
                    nervix_models::RabbitMqExchangeEmitter {
                        mode: nervix_models::RabbitMqExchangePublishingMode::NoAck {
                            retry_policy: nervix_models::EmitterRetryPolicy {
                                pacing: retry_policy(),
                                give_up_after: None,
                                lost_in_flight: Some(nervix_models::LostInFlightAction::Resend),
                            },
                        },
                        client: named("emitter"),
                        exchange: nervix_models::RabbitMqExchangeName::parse("events")
                            .expect("events is an exchange name"),
                        routing_key: expression("input.category"),
                    },
                )),
                codec_body(),
            );
            *emitter.envelope = envelope;
            emitter
        };

        let routed = EmitterEnvelopePlan::decide(
            &exchange(nervix_models::EmitterEnvelope::default()),
            false,
        )
        .expect("the routing key plans")
        .expect("the emitter computes a routing key for every record");
        assert_eq!(routed.fixed, RecordEnvelope::default());
        let computed = routed
            .computed
            .expect("the routing key is a computed value");
        assert_eq!(computed.targets, vec![EnvelopeTarget::RoutingKey]);
        let EnvelopeSchemaPlan::Exact(schema) = &computed.schema else {
            panic!("routing keys are STRING")
        };
        assert_eq!(schema.fields[0].ty, nervix_models::ParseAsType::String);

        let mandatory = EmitterEnvelopePlan::decide(
            &exchange(nervix_models::EmitterEnvelope {
                mandatory: true,
                ..nervix_models::EmitterEnvelope::default()
            }),
            true,
        )
        .expect("the routing key and MANDATORY plan")
        .expect("the emitter writes an envelope");
        assert!(mandatory.fixed.mandatory);
        let computed = mandatory
            .computed
            .expect("the routing key is a computed value");
        assert_eq!(computed.targets, vec![EnvelopeTarget::RoutingKey]);
        assert!(computed.reads_output);
    }

    #[test]
    fn an_emitter_without_an_envelope_plans_none_and_one_that_only_flags_computes_nothing() {
        let plain = zero_mq(codec_body());
        assert_eq!(
            EmitterEnvelopePlan::decide(&plain, false).expect("an empty envelope plans"),
            None
        );

        let mut flagged = zero_mq(codec_body());
        flagged.envelope.retain = true;
        let plan = EmitterEnvelopePlan::decide(&flagged, true)
            .expect("a flag plans")
            .expect("the emitter writes an envelope");
        assert!(plan.fixed.retain);
        assert_eq!(plan.computed, None);
    }

    #[test]
    fn a_property_its_entity_does_not_declare_is_not_planned() {
        let mut enveloped = zero_mq(codec_body());
        enveloped
            .envelope
            .properties
            .push(nervix_models::EnvelopeProperty {
                name: "priority".to_string(),
                expression: expression("1"),
            });

        let refused = EmitterEnvelopePlan::decide(&enveloped, false)
            .expect_err("ZEROMQ PUSH declares no property");

        assert!(matches!(
            refused.current_context(),
            EmitterExecutionPlanError::Envelope { .. }
        ));
    }

    #[test]
    fn an_envelope_reads_output_exactly_where_the_route_constructs_the_published_record() {
        let seq = FieldName::parse("seq").expect("seq is a valid field name");
        let constructed = RouteConstruction {
            assignments: vec![Assignment {
                target: AssignmentTarget::bare(seq),
                value: expression("input.seq"),
            }],
            ..RouteConstruction::default()
        };
        let http = |body| {
            emitter(
                EmitterEntity::Http(HttpEmitter::Request(HttpRequestEmitter {
                    mode: nervix_models::HttpRequestPublishingMode::Ack {
                        retry_policy: nervix_models::EmitterRetryPolicy {
                            pacing: retry_policy(),
                            give_up_after: None,
                            lost_in_flight: None,
                        },
                    },
                    client: named::<ClientName>("api"),
                    method: expression("'POST'"),
                    path: expression("'/events'"),
                })),
                body,
            )
        };
        let mut built = zero_mq(codec_body());
        built.construction = constructed;
        let mut filtered = http(EmitterBody::WithoutBody);
        filtered.construction.where_clause = Some(expression("input.seq > 0"));
        let cases = [
            (
                "a codec emitter without a construction",
                zero_mq(codec_body()),
                false,
            ),
            ("a codec emitter that constructs its output", built, true),
            (
                "an HTTP emitter without a body",
                http(EmitterBody::WithoutBody),
                false,
            ),
            (
                "an HTTP emitter that encodes its body",
                http(codec_body()),
                true,
            ),
            ("an HTTP emitter that only filters", filtered, false),
        ];
        // The record an HTTP emitter's empty construction builds leaves its optional field unset.
        let output = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "seq",
            arrow_schema::DataType::Int64,
            true,
        )]);
        for (case, emitter, constructs) in cases {
            let route = EmitterExecutionPlan::route(&emitter, &input_schema(), &output)
                .unwrap_or_else(|error| panic!("{case} plans its route: {error:?}"));
            let route_constructs = match route {
                Some(route) => route.codec_route,
                None => false,
            };
            assert_eq!(route_constructs, constructs, "{case}");
            assert_eq!(
                EmitterExecutionPlan::constructs_output(&emitter),
                constructs,
                "{case}"
            );
        }
    }
}
