//! Ingestor and reingestor programs bound to this node's runtime.
//!
//! Layer: data plane.
//!
//! - **Owns.** Binding the planned filters, route constructions and parametrizations of
//!   ingestors and reingestors to this node's relay schemas, lookups, materialized state and UDFs,
//!   and preparing the parametrized entrypoints their routes feed, before a task runs them, and how a
//!   bound route gives its records their branch key.
//! - **Depends on.** Decision-layer entrypoint plans, the installed domain surfaces, the VM
//!   bindings and the runtime planner that parses route cadences.
//! - **Must not know.** Plexus text, the schedule, registry validation, or placement. Flush and
//!   input-collection cadences and materialized-state dependencies still arrive as their declared
//!   Model values, which the decisions layer does not yet type.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;

use super::*;

/// The program of an ingestor or reingestor that one binding failure concerns.
#[derive(Debug, Clone, PartialEq, Eq, strum::Display)]
pub(crate) enum EntrypointProgram {
    #[strum(to_string = "FILTER WHERE")]
    FilterWhere,
    #[strum(to_string = "measure of RATE LIMIT clause {clause}")]
    RateLimitMeasure { clause: usize },
    #[strum(to_string = "FROM WHERE of input relay '{relay}'")]
    SourceWhere { relay: RelayName },
    #[strum(to_string = "route to '{relay}'")]
    Route { relay: RelayName },
    #[strum(to_string = "parametrization of the route to '{relay}'")]
    Parametrization { relay: RelayName },
}

/// Why an ingestor or reingestor could not be bound to this node's runtime.
#[derive(Debug, Error)]
pub(crate) enum EntrypointBindingError {
    #[error("{kind:?} '{node}' uses relay '{relay}', which this node has not instantiated")]
    MissingRelay {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error(
        "reingestor '{node}' reads relay '{relay}', whose parametrization this node has not \
         resolved"
    )]
    MissingInputParametrization { node: ModelName, relay: RelayName },
    #[error(
        "{kind:?} '{node}' constructs a branch key for relay '{relay}', which is unparametrized \
         on this node"
    )]
    MissingBranchSchema {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' {program} could not be compiled")]
    CompileProgram {
        kind: ModelKind,
        node: ModelName,
        program: EntrypointProgram,
    },
    #[error("{kind:?} '{node}' route to '{relay}' could not be prepared on this node")]
    PrepareRoute {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("reingestor '{node}' input relay '{relay}' could not be prepared on this node")]
    PrepareInput { node: ModelName, relay: RelayName },
    #[error("ingestor '{node}' could not project the metadata its programs read")]
    ProjectMetadata { node: ModelName },
}

/// The ingestor or reingestor one binding compiles programs for.
#[derive(Clone, Copy)]
struct EntrypointTarget<'a> {
    kind: ModelKind,
    node: &'a ModelName,
}

impl EntrypointTarget<'_> {
    fn compile_failure(self, program: EntrypointProgram) -> EntrypointBindingError {
        EntrypointBindingError::CompileProgram {
            kind: self.kind,
            node: self.node.clone(),
            program,
        }
    }
}

/// How the records of one bound route receive their outgoing branch key.
#[derive(Debug, Clone)]
pub(super) enum BoundRouteParametrization {
    /// The records leave unparametrized.
    Unparametrized,
    /// The records receive the branch key this program constructs.
    Constructed(CompiledParametrizationProgram),
    Inherited(Box<BoundInheritedParametrization>),
}

#[derive(Debug, Clone)]
pub(super) struct BoundInheritedParametrization {
    pub(super) program: CompiledParametrizationProgram,
    pub(super) projection: crate::registry::InheritedBranchProjection,
}

impl BoundRouteParametrization {
    pub(super) fn construction(
        &self,
    ) -> Option<(
        &CompiledParametrizationProgram,
        Option<crate::registry::InheritedBranchProjection>,
    )> {
        match self {
            Self::Constructed(program) => Some((program, None)),
            Self::Inherited(branch) => Some((&branch.program, Some(branch.projection))),
            Self::Unparametrized => None,
        }
    }
}

/// One ingestor or reingestor output route, compiled for this node.
#[derive(Debug, Clone)]
pub(super) struct BoundEntryRoute {
    pub(super) relay: RelayName,
    pub(super) program: CompiledProgramWithMaterializedInterest,
    pub(super) parametrization: BoundRouteParametrization,
}

/// The output routes of one running ingestor, compiled once when it starts and shared by every
/// ingestor instance, request and ingest group that dispatches through them.
#[derive(Debug)]
pub(super) struct BoundIngestorRoutes {
    /// Every route in declared order, which is never empty.
    pub(super) routes: Vec<BoundEntryRoute>,
    /// The declared metadata fields the arrival filter, routes and `TIMESTAMP AT` read, whose
    /// columns, and no others, every ingest group of the ingestor builds.
    pub(super) metadata: Arc<IngestMetadataProjection>,
}

/// An ingestor's node filter and routes, compiled for this node.
pub(super) struct BoundIngestorPrograms {
    pub(super) filter_where: Option<CompiledProgramWithMaterializedInterest>,
    pub(super) routes: Arc<BoundIngestorRoutes>,
    /// Its `RATE LIMIT` clauses compiled for this node, absent for an ingestor that writes none.
    pub(super) rate_limit: Option<Arc<BoundRateLimit>>,
}

/// One reingestor output route, compiled for this node, with the cadence its task buffers it on.
#[derive(Debug, Clone)]
pub(super) struct BoundReingestorRoute {
    pub(super) route: BoundEntryRoute,
    pub(super) flush_policy: RuntimeFlushPolicy,
}

/// One relay a reingestor reads on this node, with everything its task runs compiled.
pub(super) struct BoundReingestorInput {
    pub(super) reingestor: ReingestorName,
    pub(super) mode: AckMode,
    pub(super) relay: RelayName,
    pub(super) collect_policy: Option<RuntimeInputCollectPolicy>,
    pub(super) from_where: Option<CompiledProgramWithMaterializedInterest>,
    pub(super) filter_where: Option<CompiledProgramWithMaterializedInterest>,
    pub(super) materialized_state: Vec<nervix_models::MaterializedStateDependency>,
    /// Every route in declared order, which is never empty.
    pub(super) routes: Vec<BoundReingestorRoute>,
}

impl ExecutionBuildDeps<'_> {
    fn compile_context<'b>(
        &'b self,
        current_parametrization: &'b ResolvedParametrization,
    ) -> RuntimeVmCompileContext<'b> {
        RuntimeVmCompileContext {
            settings: self.vm_settings,
            available_materialized_streams: self.materialized_relay_specs,
            available_lookups: self.lookups,
            current_parametrization,
            udfs: self.udfs,
        }
    }

    fn relay_schema(
        &self,
        target: EntrypointTarget<'_>,
        relay: &RelayName,
    ) -> error_stack::Result<Arc<CompiledSchema>, EntrypointBindingError> {
        let Some(schema) = self.relay_schemas.get(relay) else {
            return Err(Report::new(EntrypointBindingError::MissingRelay {
                kind: target.kind,
                node: target.node.clone(),
                relay: relay.clone(),
            }));
        };
        Ok(schema.clone())
    }

    /// Compiles the parametrization of one route whose records leave for `relay`.
    fn bind_route_parametrization(
        &self,
        target: EntrypointTarget<'_>,
        parametrization: &PlannedRouteParametrization,
        schemas: RouteBranchSchemas,
        context: RuntimeVmCompileContext<'_>,
    ) -> error_stack::Result<BoundRouteParametrization, EntrypointBindingError> {
        let RouteBranchSchemas {
            relay,
            input,
            output,
        } = schemas;
        let lowered = match parametrization {
            PlannedRouteParametrization::Unparametrized => {
                return Ok(BoundRouteParametrization::Unparametrized);
            }
            PlannedRouteParametrization::Constructed { program, .. } => program,
            PlannedRouteParametrization::Inherited(branch) => &branch.program,
        };
        let Some(branch_schema) = self
            .relay_parametrizations
            .get(&relay)
            .and_then(RuntimeVmSchema::from_parametrization)
        else {
            return Err(Report::new(EntrypointBindingError::MissingBranchSchema {
                kind: target.kind,
                node: target.node.clone(),
                relay,
            }));
        };
        let program = bind_parametrization_program(
            target.node,
            lowered.program(),
            input,
            output,
            branch_schema,
            context,
        )
        .map_err(|error| {
            error.change_context(target.compile_failure(EntrypointProgram::Parametrization {
                relay: relay.clone(),
            }))
        })?;
        match parametrization {
            PlannedRouteParametrization::Inherited(branch) => Ok(
                BoundRouteParametrization::Inherited(Box::new(BoundInheritedParametrization {
                    program,
                    projection: branch.projection,
                })),
            ),
            _ => Ok(BoundRouteParametrization::Constructed(program)),
        }
    }

    /// Compiles an ingestor's node filter and routes against its input schema: what its codec
    /// decodes a transport's payloads into, or the schema a client ingestor's batches carry.
    pub(super) fn bind_ingestor(
        &self,
        ingestor: &IngestorSpec,
        input_schema: &CompiledSchema,
    ) -> error_stack::Result<BoundIngestorPrograms, EntrypointBindingError> {
        let identifier = ModelName::from(&ingestor.name);
        let target = EntrypointTarget {
            kind: ModelKind::Ingestor,
            node: &identifier,
        };
        let input = RuntimeVmSchema {
            schema: input_schema.arrow_schema(),
            sensitivity: input_schema.vm_sensitivity(),
        };
        let unparametrized = ResolvedParametrization::unparametrized();
        let filter_where = match ingestor.filter_where.as_ref() {
            Some(filter) => Some(
                bind_scoped_filter_program(
                    &identifier,
                    filter.program(),
                    input.clone(),
                    MessageErrorOperation::FilterWhere,
                    self.compile_context(&unparametrized),
                    RuntimeFilterScope::Ingestor {
                        allow_header_reads: ingestor.reads_headers(),
                        metadata: ingestor.metadata_declaration(),
                        payload: ingestor.payload_declaration(),
                    },
                )
                .map_err(|error| {
                    error.change_context(target.compile_failure(EntrypointProgram::FilterWhere))
                })?,
            ),
            None => None,
        };
        let mut routes = Vec::with_capacity(ingestor.routes.len());
        for route in &ingestor.routes {
            let relay = &route.relay;
            let output_schema = self.relay_schema(target, relay)?;
            let output = RuntimeVmSchema {
                schema: output_schema.arrow_schema(),
                sensitivity: output_schema.vm_sensitivity(),
            };
            let program = bind_ingestor_filter_map_program(
                &identifier,
                ingestor.metadata_declaration(),
                ingestor.payload_declaration(),
                ingestor.reads_headers(),
                &route.construction,
                RuntimeVmSchemaPair {
                    input: input.schema.clone(),
                    input_sensitivity: input.sensitivity.clone(),
                    output: output.schema.clone(),
                    output_sensitivity: output.sensitivity.clone(),
                },
                self.compile_context(&unparametrized),
            )
            .map_err(|error| {
                error.change_context(target.compile_failure(EntrypointProgram::Route {
                    relay: relay.clone(),
                }))
            })?;
            let parametrization = self.bind_route_parametrization(
                target,
                &route.parametrization,
                RouteBranchSchemas {
                    relay: relay.clone(),
                    input: input.clone(),
                    output,
                },
                self.compile_context(&unparametrized),
            )?;
            routes.push(BoundEntryRoute {
                relay: relay.clone(),
                program,
                parametrization,
            });
        }
        let metadata = Self::metadata_projection(ingestor, &routes).map_err(|error| {
            error.change_context(EntrypointBindingError::ProjectMetadata {
                node: identifier.clone(),
            })
        })?;
        let rate_limit = self.bind_ingestor_rate_limit(ingestor, target)?;
        Ok(BoundIngestorPrograms {
            filter_where,
            routes: Arc::new(BoundIngestorRoutes { routes, metadata }),
            rate_limit,
        })
    }

    /// Compiles an ingestor's `RATE LIMIT` clauses: each measure against what a payload carries
    /// before it is decoded, and one projection of the metadata and payload facts they read.
    fn bind_ingestor_rate_limit(
        &self,
        ingestor: &IngestorSpec,
        target: EntrypointTarget<'_>,
    ) -> error_stack::Result<Option<Arc<BoundRateLimit>>, EntrypointBindingError> {
        if ingestor.rate_limit.is_empty() {
            return Ok(None);
        }
        let mut read = Vec::new();
        let mut payload_read = Vec::new();
        let mut measured = false;
        for clause in ingestor.rate_limit.clauses() {
            let crate::registry::RateLimitCharge::Measure(measure) = &clause.charge else {
                continue;
            };
            measured = true;
            for (namespace, field) in collect_program_field_refs(&measure.program().inner) {
                if namespace == INGEST_METADATA_NAMESPACE {
                    read.push(field);
                } else if namespace == INGEST_PAYLOAD_NAMESPACE {
                    payload_read.push(field);
                }
            }
        }
        let projection = if measured {
            let projection = IngestMetadataProjection::reading_input(
                ingestor.metadata_declaration(),
                read.iter().map(String::as_str),
                ingestor.payload_declaration(),
                payload_read.iter().map(String::as_str),
            )
            .map_err(|error| {
                error.change_context(EntrypointBindingError::ProjectMetadata {
                    node: target.node.clone(),
                })
            })?;
            Some(projection)
        } else {
            None
        };
        let unparametrized = ResolvedParametrization::unparametrized();
        let mut clause = 0_usize;
        let handling = ingestor
            .rate_limit
            .handling()
            .verified("a planned nonempty RATE LIMIT has a declared handling mode");
        let bound = BoundRateLimit::bind(
            ingestor.rate_limit.clauses(),
            handling,
            projection,
            |measure| {
                clause = clause
                    .checked_add(1)
                    .verified("a body's clauses are far fewer than usize::MAX");
                bind_ingestor_measure_program(
                    target.node,
                    measure,
                    ingestor.metadata_declaration(),
                    ingestor.payload_declaration(),
                    ingestor.reads_headers(),
                    self.compile_context(&unparametrized),
                )
                .map_err(|error| {
                    error.change_context(
                        target.compile_failure(EntrypointProgram::RateLimitMeasure { clause }),
                    )
                })
            },
        )?;
        Ok(Some(Arc::new(bound)))
    }

    /// The metadata fields the arrival filter, routes, `TIMESTAMP AT` and error arms read, plus
    /// their payload facts. An ingestor reading neither builds no metadata column.
    fn metadata_projection(
        ingestor: &IngestorSpec,
        routes: &[BoundEntryRoute],
    ) -> Result<Arc<IngestMetadataProjection>, Report<IngestMetadataError>> {
        let mut read = Vec::new();
        let mut payload_read = Vec::new();
        for route in routes {
            if let BoundRouteParametrization::Inherited(branch) = &route.parametrization {
                read.push(branch.projection.field.name().to_string());
            }
        }
        for route in &ingestor.routes {
            for (namespace, field) in
                collect_program_field_refs(&route.construction.program().inner)
            {
                if namespace == INGEST_METADATA_NAMESPACE {
                    read.push(field);
                } else if namespace == INGEST_PAYLOAD_NAMESPACE {
                    payload_read.push(field);
                }
            }
        }
        if let Some(filter) = &ingestor.filter_where {
            for (namespace, field) in collect_program_field_refs(&filter.program().inner) {
                if namespace == INGEST_METADATA_NAMESPACE {
                    read.push(field);
                } else if namespace == INGEST_PAYLOAD_NAMESPACE {
                    payload_read.push(field);
                }
            }
        }
        if let Some(IngestTimestampSource::AtMetadata(field)) = &ingestor.timestamp_source {
            read.push(field.as_str().to_string());
        }
        for field in &ingestor.error_arm_metadata_reads {
            read.push(field.as_str().to_string());
        }
        IngestMetadataProjection::reading_input(
            ingestor.metadata_declaration(),
            read.iter().map(String::as_str),
            ingestor.payload_declaration(),
            payload_read.iter().map(String::as_str),
        )
    }

    /// Compiles everything one reingestor runs for the messages of one input relay.
    pub(super) fn bind_reingestor_input(
        &self,
        reingestor: &ReingestorPlan,
        input: &ReingestorInputPlan,
        immediate_minimum: Duration,
    ) -> error_stack::Result<BoundReingestorInput, EntrypointBindingError> {
        let identifier = ModelName::from(&reingestor.name);
        let target = EntrypointTarget {
            kind: ModelKind::Reingestor,
            node: &identifier,
        };
        let input_schema = self.relay_schema(target, &input.relay)?;
        let input_vm = RuntimeVmSchema {
            schema: input_schema.arrow_schema(),
            sensitivity: input_schema.vm_sensitivity(),
        };
        let Some(current_parametrization) = self.relay_parametrizations.get(&input.relay) else {
            return Err(Report::new(
                EntrypointBindingError::MissingInputParametrization {
                    node: identifier.clone(),
                    relay: input.relay.clone(),
                },
            ));
        };
        let source_scope = RuntimeFilterScope::Source {
            namespace: "input",
            allow_header_reads: false,
            allow_metadata: false,
        };
        let from_where = match input.from_where.as_ref() {
            Some(filter) => Some(
                bind_scoped_filter_program(
                    &identifier,
                    filter.program(),
                    input_vm.clone(),
                    MessageErrorOperation::SourceWhere,
                    self.compile_context(current_parametrization),
                    source_scope,
                )
                .map_err(|error| {
                    error.change_context(target.compile_failure(EntrypointProgram::SourceWhere {
                        relay: input.relay.clone(),
                    }))
                })?,
            ),
            None => None,
        };
        let filter_where = match reingestor.filter_where.as_ref() {
            Some(filter) => Some(
                bind_scoped_filter_program(
                    &identifier,
                    filter.program(),
                    input_vm.clone(),
                    MessageErrorOperation::FilterWhere,
                    self.compile_context(current_parametrization),
                    source_scope,
                )
                .map_err(|error| {
                    error.change_context(target.compile_failure(EntrypointProgram::FilterWhere))
                })?,
            ),
            None => None,
        };
        let mut routes = Vec::with_capacity(reingestor.routes.len());
        for route in &reingestor.routes {
            let relay = &route.relay;
            let output_schema = self.relay_schema(target, relay)?;
            let output = RuntimeVmSchema {
                schema: output_schema.arrow_schema(),
                sensitivity: output_schema.vm_sensitivity(),
            };
            let set_operations = route.construction.set_operations();
            let program = bind_processor_output_filter_map_program(
                &identifier,
                std::slice::from_ref(&input.relay),
                relay,
                RouteProgram {
                    program: route.construction.program(),
                    set_operations: &set_operations,
                },
                RuntimeVmSchemaPair {
                    input: input_vm.schema.clone(),
                    input_sensitivity: input_vm.sensitivity.clone(),
                    output: output.schema.clone(),
                    output_sensitivity: output.sensitivity.clone(),
                },
                None,
                self.compile_context(current_parametrization),
            )
            .map_err(|error| {
                error.change_context(target.compile_failure(EntrypointProgram::Route {
                    relay: relay.clone(),
                }))
            })?;
            let parametrization = self.bind_route_parametrization(
                target,
                &route.parametrization,
                RouteBranchSchemas {
                    relay: relay.clone(),
                    input: input_vm.clone(),
                    output,
                },
                self.compile_context(current_parametrization),
            )?;
            let flush_policy = parse_branch_flush_policy(
                ModelKind::Reingestor,
                &identifier,
                relay,
                &route.flush_policy,
                immediate_minimum,
            )
            .change_context(EntrypointBindingError::PrepareRoute {
                kind: ModelKind::Reingestor,
                node: identifier.clone(),
                relay: relay.clone(),
            })?;
            routes.push(BoundReingestorRoute {
                route: BoundEntryRoute {
                    relay: relay.clone(),
                    program,
                    parametrization,
                },
                flush_policy,
            });
        }
        let collect_policy = match reingestor.collect_policy.as_ref() {
            Some(policy) => Some(
                parse_input_collect_policy(
                    ModelKind::Reingestor,
                    &identifier,
                    &input.relay,
                    policy,
                )
                .change_context(EntrypointBindingError::PrepareInput {
                    node: identifier.clone(),
                    relay: input.relay.clone(),
                })?,
            ),
            None => None,
        };
        Ok(BoundReingestorInput {
            reingestor: reingestor.name.clone(),
            mode: reingestor.mode,
            relay: input.relay.clone(),
            collect_policy,
            from_where,
            filter_where,
            materialized_state: reingestor.materialized_state.clone(),
            routes,
        })
    }
}

/// The relay services of one domain execution, through which parametrized entrypoints publish.
#[derive(Clone, Copy)]
pub(super) struct RelayRuntimeHandles<'a> {
    pub(super) services: &'a HashMap<RelayName, Arc<RelayBoundaryServices>>,
}

impl RelayRuntimeHandles<'_> {
    /// The templates of the parametrized entrypoints the planned `routes` of the ingestor or
    /// reingestor `kind` `identifier` feed, keyed by the relay each route writes.
    pub(super) fn route_templates(
        &self,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
        routes: &[PlannedEntryRoute],
        immediate_minimum: Duration,
    ) -> error_stack::Result<HashMap<RelayName, IngestorRouteTemplate>, EntrypointBindingError>
    {
        let mut templates = HashMap::default();
        for route in routes {
            let template = materialize_ingestor_route_template(
                kind,
                identifier,
                unit,
                route,
                self.services,
                immediate_minimum,
            )
            .change_context(EntrypointBindingError::PrepareRoute {
                kind,
                node: identifier.clone(),
                relay: route.relay.clone(),
            })?;
            templates.insert(route.relay.clone(), template);
        }
        Ok(templates)
    }
}

/// The schemas one route's parametrization reads and the relay whose branch it writes.
struct RouteBranchSchemas {
    relay: RelayName,
    input: RuntimeVmSchema,
    output: RuntimeVmSchema,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{
        AckMode, CreateClientZeroMq, CreateIngestor, CreateReingestor, FlushPolicy,
        IngestQuiesceMode, IngestorEntity, Model, ParseAsType, ProcessorInputWhere,
        ProcessorInputs, ProcessorOutputs, RouteParametrization, ZeroMqIngestMode, ZeroMqIngestor,
        ZeroMqPullIngestor,
    };

    use super::*;
    use crate::runtime::planning::PlanningError;

    const FIELDS: &[(&str, ParseAsType)] =
        &[("tenant", ParseAsType::String), ("value", ParseAsType::I64)];

    /// The node-local surfaces one binding test installs: every relay's schema and parametrization.
    struct NodeSurfaces {
        relay_schemas: HashMap<RelayName, Arc<CompiledSchema>>,
        relay_parametrizations: HashMap<RelayName, ResolvedParametrization>,
        materialized: HashMap<RelayName, RuntimeMaterializedRelaySpec>,
        lookups: HashMap<LookupName, Arc<LookupRuntime>>,
    }

    impl NodeSurfaces {
        fn of(domain: &EntrypointTestDomain<'_>) -> Self {
            let mut relay_schemas = HashMap::default();
            let mut relay_parametrizations = HashMap::default();
            for relay in domain.relays {
                relay_schemas.insert(named(relay), domain.relay_schema());
                relay_parametrizations.insert(named(relay), domain.parametrization(relay));
            }
            Self {
                relay_schemas,
                relay_parametrizations,
                materialized: HashMap::default(),
                lookups: HashMap::default(),
            }
        }

        fn deps<'a>(&'a self, domain: &'a DomainName) -> ExecutionBuildDeps<'a> {
            ExecutionBuildDeps {
                vm_settings: nervix_vm::VmSettings::default(),
                domain,
                relay_schemas: &self.relay_schemas,
                relay_parametrizations: &self.relay_parametrizations,
                materialized_relay_specs: &self.materialized,
                lookups: &self.lookups,
                udfs: None,
            }
        }
    }

    fn keyed_domain() -> EntrypointTestDomain<'static> {
        EntrypointTestDomain {
            relays: &["keyed"],
            fields: FIELDS,
            branch_fields: &[("tenant", ParseAsType::String)],
        }
    }

    fn filtering_ingestor() -> Vec<Model> {
        vec![
            Model::ClientZeroMq(CreateClientZeroMq {
                labels: Default::default(),
                name: named("zmq"),
                mount: None,
                config: Default::default(),
            }),
            Model::Ingestor(CreateIngestor {
                labels: Default::default(),
                name: named("source"),
                output_routes: with_inherit_all(ProcessorOutputs::single(named("keyed")))
                    .with_flush_policy(FlushPolicy::Immediate)
                    .with_parametrization(parametrized_by("keyed", &["tenant"])),
                input: nervix_models::IngestorInput::Transport(
                    nervix_models::TransportIngestorInput {
                        source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(ZeroMqPullIngestor {
                            client: named("zmq"),
                            mode: ZeroMqIngestMode::NoAck,
                            rate_limits: nervix_models::RateLimits::NONE,
                            quiesce: IngestQuiesceMode::Suspend,
                        })),
                        codec: named("payload_codec"),
                    },
                ),
                timestamp_source: None,
                error_arms: nervix_models::ErrorArms::NONE,
                filter_where: Some(expression("input.value > 1")),
            }),
        ]
    }

    fn planned_ingestor(fixture: &EntrypointTestDomain<'_>) -> Arc<IngestorStartPlan> {
        fixture
            .plan(&domain("default"), filtering_ingestor())
            .ingestor(&named("source"), Unit::SINGLE)
            .cloned()
            .assured("the fixture schedules the ingestor")
    }

    #[test]
    fn binds_an_ingestor_filter_and_the_branch_key_its_route_constructs() {
        let fixture = keyed_domain();
        let plan = planned_ingestor(&fixture);
        let surfaces = NodeSurfaces::of(&fixture);
        let domain = domain("default");

        let bound = surfaces
            .deps(&domain)
            .bind_ingestor(&plan.ingestor, &fixture.codec().schema())
            .assured("the planned ingestor binds");

        assert!(bound.filter_where.is_some());
        assert_eq!(bound.routes.routes.len(), 1);
        let route = &bound.routes.routes[0];
        assert_eq!(route.relay, named("keyed"));
        assert!(matches!(
            route.parametrization,
            BoundRouteParametrization::Constructed(_)
        ));
    }

    #[test]
    fn client_user_metadata_is_projected_when_only_the_arrival_filter_reads_it() {
        let fixture = EntrypointTestDomain {
            relays: &["events"],
            fields: FIELDS,
            branch_fields: &[],
        };
        let domain = domain("default");
        let plans = fixture.plan(
            &domain,
            vec![Model::Ingestor(CreateIngestor {
                labels: Default::default(),
                name: named("source"),
                output_routes: with_inherit_all(ProcessorOutputs::single(named("events")))
                    .with_flush_policy(FlushPolicy::Immediate)
                    .with_parametrization(RouteParametrization::Unparametrized),
                input: nervix_models::IngestorInput::Client(
                    nervix_models::ClientProducerIngestor {
                        schema: named("entrypoint_payload"),
                        mode: nervix_models::ClientIngestMode {
                            window: nervix_models::AckWindow::Sequential,
                            ack_timeout: "30s".to_string(),
                            retry_policy: nervix_models::RetryPolicy {
                                backoff: "100ms".to_string(),
                                max_backoff: "1s".to_string(),
                            },
                        },
                        rate_limits: nervix_models::RateLimits::NONE,
                    },
                ),
                timestamp_source: None,
                error_arms: nervix_models::ErrorArms::NONE,
                filter_where: Some(expression("metadata.user = 'alice'")),
            })],
        );
        let plan = plans
            .ingestor(&named("source"), Unit::SINGLE)
            .assured("the fixture schedules the client ingestor");
        let surfaces = NodeSurfaces::of(&fixture);
        let bound = surfaces
            .deps(&domain)
            .bind_ingestor(&plan.ingestor, &fixture.codec().schema())
            .assured("the arrival filter binds the client's declared metadata");
        assert!(bound.filter_where.is_some());
        assert!(bound.routes.metadata.reads_any());
    }

    #[test]
    fn ingestor_binding_names_a_relay_this_node_has_not_instantiated() {
        let fixture = keyed_domain();
        let plan = planned_ingestor(&fixture);
        let mut surfaces = NodeSurfaces::of(&fixture);
        surfaces.relay_schemas.clear();
        let domain = domain("default");

        let error = surfaces
            .deps(&domain)
            .bind_ingestor(&plan.ingestor, &fixture.codec().schema())
            .err()
            .assured("a route relay the node lacks must not bind");

        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::MissingRelay { kind: ModelKind::Ingestor, node, relay }
                if node == &named::<ModelName>("source") && relay == &named::<RelayName>("keyed")
        ));
    }

    #[test]
    fn ingestor_binding_names_a_branch_key_the_relay_does_not_have_here() {
        let fixture = keyed_domain();
        let plan = planned_ingestor(&fixture);
        let mut surfaces = NodeSurfaces::of(&fixture);
        surfaces
            .relay_parametrizations
            .insert(named("keyed"), ResolvedParametrization::unparametrized());
        let domain = domain("default");

        let error = surfaces
            .deps(&domain)
            .bind_ingestor(&plan.ingestor, &fixture.codec().schema())
            .err()
            .assured("a branch key the relay lacks must not bind");

        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::MissingBranchSchema { relay, .. }
                if relay == &named::<RelayName>("keyed")
        ));
    }

    #[test]
    fn a_route_that_does_not_compile_on_this_node_names_its_program() {
        let fixture = keyed_domain();
        let plan = planned_ingestor(&fixture);
        let mut surfaces = NodeSurfaces::of(&fixture);
        // The node's relay no longer carries the field the planned route inherits into it.
        surfaces.relay_schemas.insert(
            named("keyed"),
            test_schema(&[("tenant", ParseAsType::String)]),
        );
        let domain = domain("default");

        let error = surfaces
            .deps(&domain)
            .bind_ingestor(&plan.ingestor, &fixture.codec().schema())
            .err()
            .assured("a route that does not compile must not bind");

        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::CompileProgram {
                program: EntrypointProgram::Route { relay },
                ..
            } if relay == &named::<RelayName>("keyed")
        ));
        assert!(
            matches!(
                error.downcast_ref::<RuntimeVmCompileError>(),
                Some(RuntimeVmCompileError::CompileFilterMap { node }) if node.as_str() == "source"
            ),
            "the runtime binding must name the route's FILTER-MAP beneath the program: {error:#}"
        );
        assert!(
            error.contains::<nervix_vm::CompileError>(),
            "the VM's own compile failure must stay beneath the binding: {error:#}"
        );
    }

    fn repartitioning_domain() -> EntrypointTestDomain<'static> {
        EntrypointTestDomain {
            relays: &["incoming", "outgoing"],
            fields: FIELDS,
            branch_fields: &[],
        }
    }

    fn filtering_reingestor(flush_interval: &str, collect_for: &str) -> CreateReingestor {
        CreateReingestor {
            labels: Default::default(),
            name: named("repartition"),
            from: ProcessorInputs::new(
                vec![named("incoming")],
                vec![ProcessorInputWhere {
                    relay: named("incoming"),
                    where_clause: expression("input.tenant != 'ignored'"),
                }],
            )
            .with_collect_policy(collect_for.to_string(), Some("1MiB".to_string())),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("outgoing")))
                .with_flush_policy(FlushPolicy::Each {
                    interval: flush_interval.to_string(),
                    max_batch_size: "1MiB".to_string(),
                })
                .with_parametrization(RouteParametrization::Unparametrized),
            mode: AckMode::Detached,
            materialized_state: Vec::new(),
            filter_where: Some(expression("input.value > 10")),
            error_arms: nervix_models::ErrorArms::NONE,
        }
    }

    #[test]
    fn binds_a_reingestor_input_with_its_source_and_node_filters() {
        let fixture = repartitioning_domain();
        let domain = domain("default");
        let plan = fixture.plan_reingestor(&domain, filtering_reingestor("100ms", "25ms"));
        let surfaces = NodeSurfaces::of(&fixture);

        let bound = surfaces
            .deps(&domain)
            .bind_reingestor_input(
                &plan,
                &plan.inputs[0],
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            )
            .assured("the planned reingestor input binds");

        assert_eq!(bound.reingestor, named("repartition"));
        assert_eq!(bound.mode, AckMode::Detached);
        assert_eq!(bound.relay, named("incoming"));
        assert!(bound.from_where.is_some());
        assert!(bound.filter_where.is_some());
        assert!(bound.collect_policy.is_some());
        assert_eq!(bound.routes.len(), 1);
        let route = &bound.routes[0];
        assert_eq!(route.route.relay, named("outgoing"));
        assert!(matches!(
            route.route.parametrization,
            BoundRouteParametrization::Unparametrized
        ));
        assert!(matches!(
            route.flush_policy,
            RuntimeFlushPolicy::Each { .. }
        ));
    }

    #[test]
    fn reingestor_binding_requires_the_parametrization_of_its_input() {
        let fixture = repartitioning_domain();
        let domain = domain("default");
        let plan = fixture.plan_reingestor(&domain, filtering_reingestor("100ms", "25ms"));
        let mut surfaces = NodeSurfaces::of(&fixture);
        surfaces.relay_parametrizations.clear();

        let error = surfaces
            .deps(&domain)
            .bind_reingestor_input(
                &plan,
                &plan.inputs[0],
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            )
            .err()
            .assured("an input without resolved parametrization must not bind");

        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::MissingInputParametrization { relay, .. }
                if relay == &named::<RelayName>("incoming")
        ));
    }

    #[test]
    fn reingestor_binding_names_the_route_or_input_whose_cadence_it_cannot_run() {
        let fixture = repartitioning_domain();
        let domain = domain("default");
        let surfaces = NodeSurfaces::of(&fixture);

        let flush = fixture.plan_reingestor(&domain, filtering_reingestor("soon", "25ms"));
        let error = surfaces
            .deps(&domain)
            .bind_reingestor_input(
                &flush,
                &flush.inputs[0],
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            )
            .err()
            .assured("an unparseable flush interval must not bind");
        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::PrepareRoute { kind: ModelKind::Reingestor, relay, .. }
                if relay == &named::<RelayName>("outgoing")
        ));
        assert!(matches!(
            error.downcast_ref::<PlanningError>(),
            Some(PlanningError::InvalidFlushInterval { .. })
        ));

        let collect = fixture.plan_reingestor(&domain, filtering_reingestor("100ms", "later"));
        let error = surfaces
            .deps(&domain)
            .bind_reingestor_input(
                &collect,
                &collect.inputs[0],
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            )
            .err()
            .assured("an unparseable collection interval must not bind");
        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::PrepareInput { node, relay }
                if node == &named::<ModelName>("repartition")
                    && relay == &named::<RelayName>("incoming")
        ));
        assert!(matches!(
            error.downcast_ref::<PlanningError>(),
            Some(PlanningError::InvalidCollectInterval { .. })
        ));
    }

    /// The relay services of the repartitioning domain's relays.
    struct RepartitioningRelays {
        services: HashMap<RelayName, Arc<RelayBoundaryServices>>,
    }

    impl RepartitioningRelays {
        fn new() -> Self {
            let mut services = HashMap::default();
            for relay in ["incoming", "outgoing"] {
                services.insert(named::<RelayName>(relay), test_relay_boundary_services());
            }
            Self { services }
        }

        fn handles(&self) -> RelayRuntimeHandles<'_> {
            RelayRuntimeHandles {
                services: &self.services,
            }
        }

        fn deferred_input(&self, plan: &Arc<ReingestorPlan>) -> PlannedReingestorInput {
            PlannedReingestorInput {
                plan: plan.clone(),
                input: plan.inputs[0].clone(),
                consumer: ReingestorInputConsumer::Deferred(
                    self.services[&named::<RelayName>("incoming")].clone(),
                ),
            }
        }

        fn incoming_consumers(&self) -> usize {
            self.services[&named::<RelayName>("incoming")]
                .detached_runtime_consumer_count
                .load(Ordering::Acquire)
        }
    }

    #[nervix_primitives::test]
    async fn reingestor_runtimes_start_one_entrypoint_set_per_reingestor() {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let fixture = repartitioning_domain();
        let plan = fixture.plan_reingestor(&domain, filtering_reingestor("100ms", "25ms"));
        let surfaces = NodeSurfaces::of(&fixture);
        let relays = RepartitioningRelays::new();
        let (shutdown_tx, _) = watch::channel(false);

        let runtimes = runtime
            .start_reingestor_runtimes(
                surfaces.deps(&domain),
                &shutdown_tx,
                relays.handles(),
                vec![relays.deferred_input(&plan)],
            )
            .assured("the planned reingestor starts");

        assert_eq!(relays.incoming_consumers(), 1);
        assert_eq!(
            runtimes.parametrized_entrypoints[&named::<ModelName>("repartition")].len(),
            1
        );
        assert_eq!(
            runtimes.tasks[&NodeRef::new(ModelKind::Reingestor, named::<ModelName>("repartition"))]
                .len(),
            1
        );
        for runtimes in runtimes.parametrized_entrypoints.into_values() {
            for runtime in runtimes {
                runtime.stop(RouteStop::Finish).await;
            }
        }
        for task in runtimes.tasks.into_values().flatten() {
            task.into_task().abort();
        }
    }

    #[nervix_primitives::test]
    async fn a_reingestor_start_that_fails_registers_no_consumer_and_starts_nothing() {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let fixture = repartitioning_domain();
        let surfaces = NodeSurfaces::of(&fixture);
        let (shutdown_tx, _) = watch::channel(false);

        let mut relays = RepartitioningRelays::new();
        relays.services.remove(&named::<RelayName>("outgoing"));
        let plan = fixture.plan_reingestor(&domain, filtering_reingestor("100ms", "25ms"));
        let error = runtime
            .start_reingestor_runtimes(
                surfaces.deps(&domain),
                &shutdown_tx,
                relays.handles(),
                vec![relays.deferred_input(&plan)],
            )
            .err()
            .assured("an entrypoint without its relay services must not start");
        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::PrepareRoute { relay, .. }
                if relay == &named::<RelayName>("outgoing")
        ));
        assert!(matches!(
            error.downcast_ref::<PlanningError>(),
            Some(PlanningError::MissingRelayServices { .. })
        ));
        assert_eq!(relays.incoming_consumers(), 0);

        let relays = RepartitioningRelays::new();
        let unbindable = fixture.plan_reingestor(&domain, filtering_reingestor("100ms", "later"));
        let error = runtime
            .start_reingestor_runtimes(
                surfaces.deps(&domain),
                &shutdown_tx,
                relays.handles(),
                vec![relays.deferred_input(&unbindable)],
            )
            .err()
            .assured("an input that does not bind must not start");
        assert!(matches!(
            error.current_context(),
            EntrypointBindingError::PrepareInput { .. }
        ));
        assert_eq!(relays.incoming_consumers(), 0);
        assert_eq!(shutdown_tx.receiver_count(), 0);
    }

    #[test]
    fn a_reingestor_program_that_does_not_compile_on_this_node_names_the_program() {
        let fixture = repartitioning_domain();
        let domain = domain("default");
        let plan = fixture.plan_reingestor(&domain, filtering_reingestor("100ms", "25ms"));
        // Each node surface no longer carries a field one of the planned programs reads.
        let cases = [
            (
                "incoming",
                test_schema(&[("value", ParseAsType::I64)]),
                EntrypointProgram::SourceWhere {
                    relay: named("incoming"),
                },
            ),
            (
                "incoming",
                test_schema(&[("tenant", ParseAsType::String)]),
                EntrypointProgram::FilterWhere,
            ),
            (
                "outgoing",
                test_schema(&[("tenant", ParseAsType::String)]),
                EntrypointProgram::Route {
                    relay: named("outgoing"),
                },
            ),
        ];
        for (relay, schema, expected) in cases {
            let mut surfaces = NodeSurfaces::of(&fixture);
            surfaces.relay_schemas.insert(named(relay), schema);
            let error = surfaces
                .deps(&domain)
                .bind_reingestor_input(
                    &plan,
                    &plan.inputs[0],
                    nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                )
                .err()
                .assured("a program that does not compile must not bind");
            let EntrypointBindingError::CompileProgram { program, .. } = error.current_context()
            else {
                panic!("the binding must name the program that did not compile: {error:#}");
            };
            assert_eq!(program, &expected);
            assert!(
                error.contains::<nervix_vm::CompileError>(),
                "the VM's own compile failure must stay beneath the binding: {error:#}"
            );
        }
    }
}
