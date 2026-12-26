//! Error arm decisions for one installed domain revision.
//!
//! Layer: decisions.
//! - **Owns.** The arms of every route and node in the order an error is offered to them, the
//!   scopes their programs read, the destination, branch and flush contracts of what they send, and
//!   the lowering of their `WHERE` conditions and ordered `SET` assignments from validated
//!   scheduled Models.
//! - **Depends on.** Vocabulary Models, the domain activation plan and the VM frontend.
//! - **Must not know.** Runtime delivery tasks, node-local VM bindings or relay services.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{
    Assignment, CodecName, DomainName, ErrorArm, ErrorArmAction, ErrorArmPosition, ErrorArms,
    ErrorClassSelector, Expression, FieldScope, FlushPolicy, IngestorInput,
    IngestorMetadataDeclaration, Model, NodeRef, ProcessorOutputs, RelayName,
    ResolvedParametrization, RouteConstruction, ScheduledNodes, SchemaName, message_error_scope,
};
use nervix_primitives::sync::Arc;
use nervix_vm::{
    FrontendResult, SemanticScopePolicy, lower_declared_route_construction,
    lower_route_construction,
    program::{Program, SpannedNode},
};
use thiserror::Error;

use super::DomainActivationPlan;
use crate::runtime_schema::CompiledSchema;

/// The list of error arms an error is offered to. The two lists of a node are independent: an
/// error one list does not finish is never offered to the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ErrorArmsSite {
    /// The arms of one of the node's routes, by its index among those the node declares, which
    /// handle the errors of its rows inside that route.
    Route(usize),
    /// The arms the node writes for itself, which handle the errors that happen before a row
    /// reaches a route. An emitter, which has no routes, writes only these.
    Node,
}

/// One `SEND TO` an error arm writes: the list the arm stands in, its position there, and where
/// the action stands among the arm's, counted from zero.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct MessageErrorRouteKey {
    pub(crate) domain: DomainName,
    pub(crate) node: NodeRef,
    pub(crate) site: ErrorArmsSite,
    pub(crate) arm: ErrorArmPosition,
    pub(crate) action: usize,
    pub(crate) error_relay: RelayName,
}

#[derive(Debug, Clone)]
pub(crate) struct MessageErrorCompileSchemas {
    pub(crate) input: Option<Arc<CompiledSchema>>,
    pub(crate) left: Option<Arc<CompiledSchema>>,
    pub(crate) right: Option<Arc<CompiledSchema>>,
    pub(crate) partial_output: Option<Arc<CompiledSchema>>,
    pub(crate) current_parametrization: ResolvedParametrization,
    pub(crate) allow_header_reads: bool,
    /// Whether `left` and `right` are read with every field optional, as a correlator's own arms
    /// read them: the failed record arrived on one side, and the other side holds nothing.
    pub(crate) sides_optional: bool,
    /// The metadata an ingestor's transport declares, which the ingestor's arms read as
    /// `metadata`, or none where the arms belong to another kind of node.
    pub(crate) ingest_metadata: Option<IngestorMetadataDeclaration>,
}

impl Default for MessageErrorCompileSchemas {
    fn default() -> Self {
        Self {
            input: None,
            left: None,
            right: None,
            partial_output: None,
            current_parametrization: ResolvedParametrization::unparametrized(),
            allow_header_reads: false,
            sides_optional: false,
            ingest_metadata: None,
        }
    }
}

/// What one `SEND TO` constructs and where it delivers it.
#[derive(Debug, Clone)]
pub(crate) struct MessageErrorRouteSpec {
    pub(crate) key: MessageErrorRouteKey,
    pub(crate) program: SpannedNode<Program>,
    pub(crate) output_schema: Arc<CompiledSchema>,
    pub(crate) target_parametrization: ResolvedParametrization,
    pub(crate) flush_policy: Option<FlushPolicy>,
}

#[derive(Debug, Clone)]
pub(crate) enum ErrorArmActionSpec {
    /// Boxed because the route's compiled program would otherwise size every action like one.
    SendTo(Box<MessageErrorRouteSpec>),
    Log,
    Drop,
}

#[derive(Debug, Clone)]
pub(crate) struct ErrorArmSpec {
    pub(crate) class: ErrorClassSelector,
    pub(crate) condition: Option<SpannedNode<Program>>,
    /// What the arm does, in the order it does it.
    pub(crate) actions: Vec<ErrorArmActionSpec>,
    /// Whether the row counts as failed after the arm ran.
    pub(crate) rethrows: bool,
    /// Whether the arm's condition or a record it sends reads `input`. An arm that reads none
    /// compiles without the scope, so it also handles an error that arrives without a row, such as
    /// a payload refused before it became rows.
    pub(crate) reads_input: bool,
}

/// The arms of one route or node, in the order an error is offered to them.
#[derive(Debug, Clone)]
pub(crate) struct ErrorArmsSpec {
    pub(crate) node: NodeRef,
    pub(crate) site: ErrorArmsSite,
    /// The scopes every program of the list reads.
    pub(crate) scopes: MessageErrorCompileSchemas,
    /// Whether an arm of the list reads `error.payload`, so the bytes of a payload that failed
    /// before it became rows are kept until the list has handled its error.
    pub(crate) reads_payload: bool,
    pub(crate) arms: Vec<ErrorArmSpec>,
}

/// Every list of a domain revision that holds an arm.
#[derive(Debug, Clone, Default)]
pub(crate) struct ErrorArmsSpecs {
    pub(crate) lists: Vec<ErrorArmsSpec>,
}

#[derive(Debug, Error)]
pub(crate) enum MessageErrorPlanError {
    #[error("{node:?} error arms read missing relay '{relay}'")]
    RelayNotFound { node: NodeRef, relay: RelayName },
    #[error("{node:?} error arms read missing codec '{codec}'")]
    CodecNotFound { node: NodeRef, codec: CodecName },
    #[error("{node:?} error arms read missing client input schema '{schema}'")]
    ClientSchemaNotFound { node: NodeRef, schema: SchemaName },
    #[error("{node:?} error arms have no {scope} input relay")]
    InputNotDeclared { node: NodeRef, scope: &'static str },
    #[error("the SET of {node:?} error arm {arm} to relay '{relay}' is invalid")]
    InvalidSet {
        node: NodeRef,
        arm: ErrorArmPosition,
        relay: RelayName,
    },
    #[error("the WHERE of {node:?} error arm {arm} is invalid")]
    InvalidWhere {
        node: NodeRef,
        arm: ErrorArmPosition,
    },
}

struct MessageErrorPlanContext<'a> {
    domain: &'a DomainName,
    activation: &'a DomainActivationPlan,
    lists: Vec<ErrorArmsSpec>,
}

/// One list of arms of a node, and the flush contract its sends inherit.
#[derive(Clone, Copy)]
struct PlannedArms<'a> {
    node: &'a NodeRef,
    site: ErrorArmsSite,
    flush_policy: Option<&'a FlushPolicy>,
}

impl MessageErrorPlanContext<'_> {
    fn relay(
        &self,
        node: &NodeRef,
        relay: &RelayName,
    ) -> Result<&super::domain_activation_plan::PlannedRelay, Report<MessageErrorPlanError>> {
        self.activation.relays.get(relay).ok_or_else(|| {
            Report::new(MessageErrorPlanError::RelayNotFound {
                node: node.clone(),
                relay: relay.clone(),
            })
        })
    }

    fn codec_schema(
        &self,
        node: &NodeRef,
        codec: &CodecName,
    ) -> Result<Arc<CompiledSchema>, Report<MessageErrorPlanError>> {
        let Some(codec_plan) = self.activation.codecs.get(codec) else {
            return Err(Report::new(MessageErrorPlanError::CodecNotFound {
                node: node.clone(),
                codec: codec.clone(),
            }));
        };
        Ok(codec_plan.schema.clone())
    }

    /// The schema an emitter's error arms read as `partial_output`: the record its route builds,
    /// which is its codec's for a codec body and its output schema for a client consumer emitter.
    /// An emitter whose route builds no record offers none.
    fn emitter_partial_output_schema(
        &self,
        node: &NodeRef,
        emitter: &nervix_models::CreateEmitter,
    ) -> Result<Option<Arc<CompiledSchema>>, Report<MessageErrorPlanError>> {
        if let Some(codec) = emitter.body.codec() {
            return self.codec_schema(node, codec).map(Some);
        }
        let nervix_models::EmitterEntity::Client(nervix_models::ClientEmitter::Consumer(consumer)) =
            emitter.connector.as_ref()
        else {
            return Ok(None);
        };
        let schema = self.activation.schemas.get(&consumer.schema).verified(
            "the registry refused a client consumer emitter whose TO SCHEMA is not a schema of \
             its domain, and the activation plan compiles every schema of the domain",
        );
        Ok(Some(schema.clone()))
    }

    /// The schema an ingestor's rows carry before route construction: the one its transport's
    /// codec decodes into, or the input schema a client ingestor's batches carry.
    fn ingestor_input_schema(
        &self,
        node: &NodeRef,
        input: &IngestorInput,
    ) -> Result<Arc<CompiledSchema>, Report<MessageErrorPlanError>> {
        match input {
            IngestorInput::Transport(transport) => self.codec_schema(node, &transport.codec),
            IngestorInput::Client(client) => {
                let Some(schema) = self.activation.schemas.get(&client.schema) else {
                    return Err(Report::new(MessageErrorPlanError::ClientSchemaNotFound {
                        node: node.clone(),
                        schema: client.schema.clone(),
                    }));
                };
                Ok(schema.clone())
            }
        }
    }

    fn input(
        &self,
        node: &NodeRef,
        relay: Option<&RelayName>,
        scope: &'static str,
    ) -> Result<Arc<CompiledSchema>, Report<MessageErrorPlanError>> {
        let relay = relay.ok_or_else(|| {
            Report::new(MessageErrorPlanError::InputNotDeclared {
                node: node.clone(),
                scope,
            })
        })?;
        Ok(self.relay(node, relay)?.schema.clone())
    }

    fn parametrization_from(
        &self,
        node: &NodeRef,
        relay: Option<&RelayName>,
    ) -> Result<ResolvedParametrization, Report<MessageErrorPlanError>> {
        match relay {
            Some(relay) => Ok(self.relay(node, relay)?.parametrization.clone()),
            None => Ok(ResolvedParametrization::unparametrized()),
        }
    }

    /// What one `SEND TO` of the arm at `position` constructs, as its action `action`.
    fn send_to(
        &self,
        list: PlannedArms<'_>,
        position: ErrorArmPosition,
        action: usize,
        relay: &RelayName,
        assignments: &[Assignment],
    ) -> Result<MessageErrorRouteSpec, Report<MessageErrorPlanError>> {
        let PlannedArms {
            node,
            site,
            flush_policy,
        } = list;
        let target = self.relay(node, relay)?;
        let program = lower_declared_route_construction(
            &RouteConstruction {
                assignments: assignments.to_vec(),
                ..RouteConstruction::default()
            },
            SemanticScopePolicy::read_write("error_output", "error_output"),
            &target.schema.arrow_schema(),
        )
        .change_context_lazy(|| MessageErrorPlanError::InvalidSet {
            node: node.clone(),
            arm: position,
            relay: relay.clone(),
        })?;
        Ok(MessageErrorRouteSpec {
            key: MessageErrorRouteKey {
                domain: self.domain.clone(),
                node: node.clone(),
                site,
                arm: position,
                action,
                error_relay: relay.clone(),
            },
            program,
            output_schema: target.schema.clone(),
            target_parametrization: target.parametrization.clone(),
            flush_policy: flush_policy.cloned(),
        })
    }

    fn arm(
        &self,
        list: PlannedArms<'_>,
        position: ErrorArmPosition,
        arm: &ErrorArm,
    ) -> Result<ErrorArmSpec, Report<MessageErrorPlanError>> {
        let condition = match &arm.where_clause {
            Some(condition) => {
                Some(lower_error_condition(condition).change_context_lazy(|| {
                    MessageErrorPlanError::InvalidWhere {
                        node: list.node.clone(),
                        arm: position,
                    }
                })?)
            }
            None => None,
        };
        let mut actions = Vec::new();
        for (index, action) in arm.actions().enumerate() {
            actions.push(match action {
                ErrorArmAction::SendTo { relay, assignments } => {
                    let route = self.send_to(list, position, index, relay, assignments)?;
                    ErrorArmActionSpec::SendTo(Box::new(route))
                }
                ErrorArmAction::Log => ErrorArmActionSpec::Log,
                ErrorArmAction::Drop => ErrorArmActionSpec::Drop,
            });
        }
        let mut reads_input = false;
        arm.visit_fields(&mut |reference| {
            reads_input |= reference.scope == FieldScope::Input;
        });
        Ok(ErrorArmSpec {
            class: arm.class,
            condition,
            actions,
            rethrows: arm.body.rethrows(),
            reads_input,
        })
    }

    fn add_arms(
        &mut self,
        list: PlannedArms<'_>,
        arms: &ErrorArms,
        scopes: MessageErrorCompileSchemas,
    ) -> Result<(), Report<MessageErrorPlanError>> {
        if arms.is_empty() {
            return Ok(());
        }
        let mut planned = Vec::with_capacity(arms.len());
        for (position, arm) in arms.numbered() {
            planned.push(self.arm(list, position, arm)?);
        }
        self.lists.push(ErrorArmsSpec {
            node: list.node.clone(),
            site: list.site,
            scopes,
            reads_payload: arms.reads_error_field(message_error_scope::PAYLOAD),
            arms: planned,
        });
        Ok(())
    }

    fn add_outputs(
        &mut self,
        node: &NodeRef,
        outputs: &ProcessorOutputs,
        schemas: MessageErrorCompileSchemas,
    ) -> Result<(), Report<MessageErrorPlanError>> {
        for (index, output) in outputs.outputs().enumerate() {
            let mut route_schemas = schemas.clone();
            route_schemas.partial_output = Some(self.relay(node, &output.relay)?.schema.clone());
            self.add_arms(
                PlannedArms {
                    node,
                    site: ErrorArmsSite::Route(index),
                    flush_policy: output.flush_policy.as_ref(),
                },
                &output.error_arms,
                route_schemas,
            )?;
        }
        Ok(())
    }
}

impl MessageErrorPlanContext<'_> {
    /// Plans the arms `node` writes for itself, which read `schemas` and send what they send at
    /// once: a node's own list belongs to no route and so to no route's flush.
    fn add_node_arms(
        &mut self,
        node: &NodeRef,
        arms: &ErrorArms,
        schemas: MessageErrorCompileSchemas,
    ) -> Result<(), Report<MessageErrorPlanError>> {
        self.add_arms(
            PlannedArms {
                node,
                site: ErrorArmsSite::Node,
                flush_policy: None,
            },
            arms,
            schemas,
        )
    }
}

/// Lowers the `WHERE` of an error arm, which names every scope it reads: no field is readable
/// without its scope, because an error has no default one.
pub(in crate::registry) fn lower_error_condition(
    condition: &Expression,
) -> FrontendResult<SpannedNode<Program>> {
    lower_route_construction(
        &RouteConstruction {
            where_clause: Some(condition.clone()),
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::unavailable(),
    )
}

impl ErrorArmsSpecs {
    pub(crate) fn from_scheduled_nodes(
        domain: &DomainName,
        nodes: &ScheduledNodes,
        activation: &DomainActivationPlan,
    ) -> Result<Self, Report<MessageErrorPlanError>> {
        let mut context = MessageErrorPlanContext {
            domain,
            activation,
            lists: Vec::new(),
        };
        for (node, scheduled) in nodes {
            let mut schemas = MessageErrorCompileSchemas::default();
            match scheduled.config.as_ref() {
                Model::Ingestor(model) => {
                    schemas.input = Some(context.ingestor_input_schema(node, &model.input)?);
                    schemas.allow_header_reads = model.input.reads_headers();
                    schemas.ingest_metadata = Some(
                        nervix_models::IngestorEntityCapabilities::of(model.input.entity_kind())
                            .metadata,
                    );
                    context.add_node_arms(node, &model.error_arms, schemas.clone())?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Reingestor(model) => {
                    schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    context.add_node_arms(node, &model.error_arms, schemas.clone())?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Junction(model) => {
                    schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    context.add_node_arms(node, &model.error_arms, schemas.clone())?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Deduplicator(model) => {
                    schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    context.add_node_arms(node, &model.error_arms, schemas.clone())?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Reorderer(model) => {
                    schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    context.add_node_arms(node, &model.error_arms, schemas.clone())?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::WindowProcessor(model) => {
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    // A window's result is built from the rows it holds, so its routes read no
                    // input; a row the window refused before admitting it is its own arms' input.
                    let mut node_schemas = schemas.clone();
                    node_schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    context.add_node_arms(node, &model.error_arms, node_schemas)?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Generator(model) => {
                    schemas.current_parametrization =
                        context.parametrization_from(node, Some(&model.materialized_relay))?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Inferencer(model) => {
                    schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    context.add_node_arms(node, &model.error_arms, schemas.clone())?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::WasmProcessor(model) => {
                    schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    context.add_node_arms(node, &model.error_arms, schemas.clone())?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Correlator(model) => {
                    schemas.left = Some(context.input(node, model.left.first(), "left")?);
                    schemas.right = Some(context.input(node, model.right.first(), "right")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.left.first())?;
                    // A record fails before it is paired, on the one side it arrived on.
                    let mut node_schemas = schemas.clone();
                    node_schemas.sides_optional = true;
                    context.add_node_arms(node, &model.error_arms, node_schemas)?;
                    context.add_outputs(node, &model.output_routes, schemas)?;
                }
                Model::Emitter(model) => {
                    schemas.input = Some(context.input(node, model.from.first(), "input")?);
                    schemas.current_parametrization =
                        context.parametrization_from(node, model.from.first())?;
                    schemas.partial_output = context.emitter_partial_output_schema(node, model)?;
                    context.add_arms(
                        PlannedArms {
                            node,
                            site: ErrorArmsSite::Node,
                            flush_policy: Some(&model.flush_policy),
                        },
                        &model.error_arms,
                        schemas,
                    )?;
                }
                _ => {}
            }
        }
        Ok(Self {
            lists: context.lists,
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{DomainName, ModelKind, ModelName, ParseAsType, SchemaField, Statement};

    use super::*;
    use crate::registry::test_fixtures::{
        codec, deduplicator, emitter, error_arms, ingestor, junction, reingestor, relay, schema,
        unparametrized_correlator, unplaced_schedule, wasm_processor, window_processor,
        wire_schema,
    };

    fn named<N>(raw: &str) -> N
    where
        N: TryFrom<String>,
        <N as TryFrom<String>>::Error: std::fmt::Debug,
    {
        N::try_from(raw.to_string()).expect("valid name")
    }

    fn parsed_model(source: &str) -> Model {
        let statement = nervix_plexus::server_statement::parse_server_statement(source)
            .expect("test model should parse");
        let Statement::Create(create) = statement else {
            panic!("test source should create a model");
        };
        create
            .body
            .try_map_resource_versions(|resource, requested| match requested {
                nervix_models::RequestedResourceVersion::Number(version) => Ok(version),
                nervix_models::RequestedResourceVersion::Latest => Err(resource.clone()),
            })
            .expect("test sources name explicit resource versions")
    }

    /// Two arms: one that logs the limits its condition holds for and rethrows, and one that sends
    /// every other error to `errors`.
    fn with_error_arms(mut model: Model) -> Model {
        let arms = error_arms(
            "ON LIMIT ERROR WHERE error.node = 'other' LOG RETHROW ON ANY ERROR DROP SEND TO \
             errors SET value = error.class, operation = error.operation",
        );
        let outputs = match &mut model {
            Model::Ingestor(node) => &mut node.output_routes,
            Model::Reingestor(node) => &mut node.output_routes,
            Model::Junction(node) => &mut node.output_routes,
            Model::Deduplicator(node) => &mut node.output_routes,
            Model::Reorderer(node) => &mut node.output_routes,
            Model::WindowProcessor(node) => &mut node.output_routes,
            Model::Generator(node) => &mut node.output_routes,
            Model::Inferencer(node) => &mut node.output_routes,
            Model::WasmProcessor(node) => &mut node.output_routes,
            Model::Correlator(node) => &mut node.output_routes,
            Model::Emitter(node) => {
                node.error_arms = arms;
                return model;
            }
            _ => panic!("test model must write error arms"),
        };
        outputs.routes[0].error_arms = arms;
        model
    }

    fn fixture() -> (DomainName, ScheduledNodes, DomainActivationPlan) {
        let domain = named("sales");
        let mut error_schema = schema("error_payload");
        let Model::Schema(error_schema_fields) = &mut error_schema else {
            panic!("the fixture builds a schema");
        };
        error_schema_fields.fields.push(SchemaField {
            name: named("operation"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        });
        let models = vec![
            schema("payload"),
            error_schema,
            wire_schema("event_wire"),
            codec("json", "payload"),
            relay("events", "payload"),
            relay("out", "payload"),
            relay("errors", "error_payload"),
            with_error_arms(ingestor("source", "out", "json", "broker")),
            with_error_arms(reingestor("repeat", "events", "out", &[])),
            with_error_arms(junction("join", &["events"], "out")),
            with_error_arms(deduplicator("dedup", "events", "out", "input.value", "10m")),
            with_error_arms(window_processor(
                "window",
                "events",
                "out",
                "SET value = FIRST(input.value)",
            )),
            with_error_arms(wasm_processor("wasm", "events", "out")),
            with_error_arms(unparametrized_correlator(
                "correlate",
                "events",
                "events",
                "out",
            )),
            with_error_arms(emitter("emitter", "events", "json", "broker")),
            with_error_arms(parsed_model(
                "CREATE CLIENT CONSUMER EMITTER app_output FROM events TO SCHEMA payload MODE ACK \
                 SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s INHERIT ALL BATCH \
                 MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;",
            )),
            with_error_arms(parsed_model(
                "CREATE REORDERER order_events FROM events BY SCHEMA payload INHERIT value MAX \
                 TIME 10s UNPARAMETRIZED TO out INHERIT ALL FLUSH IMMEDIATE;",
            )),
            with_error_arms(parsed_model(
                "CREATE GENERATOR generate USING MATERIALIZED STATE events EACH 100ms \
                 UNPARAMETRIZED TO out SET value = relay_state.events.value FLUSH IMMEDIATE;",
            )),
            with_error_arms(parsed_model(
                "CREATE INFERENCER infer FROM events USING RESOURCE model VERSION 1 FILE \
                 'model.onnx' WORKING MEMORY RELEASED INPUTS { \"features\" DENSE TENSOR<F32>[1] \
                 = input.value } OUTPUT SCHEMA { \"score\" DENSE TENSOR<F32>[1] } UNPARAMETRIZED \
                 TO out SET value = score FLUSH IMMEDIATE;",
            )),
        ];
        // The planner only needs the arms, route declarations and activation surfaces of these
        // current Models; external clients and processor resources are bound by their own owners.
        let nodes = unplaced_schedule(models).schedule.nodes;
        let activation = DomainActivationPlan::from_scheduled_nodes(&domain, &nodes)
            .expect("the fixture surfaces resolve");
        (domain, nodes, activation)
    }

    /// The one record the second arm of the fixture's lists sends.
    fn sent(list: &ErrorArmsSpec) -> &MessageErrorRouteSpec {
        assert_eq!(list.arms.len(), 2);
        let [ErrorArmActionSpec::Drop, ErrorArmActionSpec::SendTo(route)] =
            list.arms[1].actions.as_slice()
        else {
            panic!("the second arm drops and then sends");
        };
        route
    }

    /// A list binds the scopes its node reads, and each arm records whether it reads `input`, so
    /// an arm that reads none compiles without the scope and handles an error that has no row.
    #[test]
    fn each_arm_records_whether_it_reads_input() {
        let domain = named("sales");
        let mut handling = junction("join", &["events"], "out");
        let Model::Junction(node) = &mut handling else {
            panic!("the fixture builds a junction");
        };
        node.error_arms = error_arms(
            "ON EVALUATION ERROR SEND TO errors SET value = input.value ON ANY ERROR LOG",
        );
        let models = vec![
            schema("payload"),
            relay("events", "payload"),
            relay("out", "payload"),
            relay("errors", "payload"),
            handling,
        ];
        let nodes = unplaced_schedule(models).schedule.nodes;
        let activation = DomainActivationPlan::from_scheduled_nodes(&domain, &nodes)
            .expect("the fixture surfaces resolve");
        let plans = ErrorArmsSpecs::from_scheduled_nodes(&domain, &nodes, &activation)
            .expect("the junction's own arms should be planned");
        let [list] = plans.lists.as_slice() else {
            panic!("the junction writes one list, its own");
        };
        assert_eq!(list.site, ErrorArmsSite::Node);
        assert!(list.scopes.input.is_some());
        let [reads, logs] = list.arms.as_slice() else {
            panic!("both arms should be planned");
        };
        assert!(reads.reads_input);
        assert!(!logs.reads_input);
    }

    #[test]
    fn plans_the_arms_of_every_owner_in_order_with_their_scopes() {
        let (domain, nodes, activation) = fixture();
        let plans = ErrorArmsSpecs::from_scheduled_nodes(&domain, &nodes, &activation)
            .expect("every owner's arms should be planned");
        assert_eq!(plans.lists.len(), 12);
        for list in &plans.lists {
            assert!(list.scopes.partial_output.is_some());
            let [limits, _] = list.arms.as_slice() else {
                panic!("both arms should be planned");
            };
            assert_eq!(
                limits.class,
                ErrorClassSelector::Class(nervix_models::MessageErrorClass::LIMIT)
            );
            let condition = limits
                .condition
                .as_ref()
                .expect("the first arm has a condition");
            assert!(condition.inner.filter.is_some());
            assert!(condition.inner.set.is_empty());
            assert!(matches!(
                limits.actions.as_slice(),
                [ErrorArmActionSpec::Log]
            ));
            assert!(limits.rethrows);

            assert_eq!(list.arms[1].class, ErrorClassSelector::Any);
            assert!(list.arms[1].condition.is_none());
            assert!(!list.arms[1].rethrows);
            let route = sent(list);
            assert_eq!(route.program.inner.set.len(), 2);
            assert_eq!(route.key.node, list.node);
            assert_eq!(route.key.site, list.site);
            assert_eq!(route.key.arm, ErrorArmPosition::of_index(1));
            assert_eq!(route.key.action, 1);
            assert_eq!(route.key.error_relay, named::<RelayName>("errors"));
            match list.node.kind {
                ModelKind::Ingestor => {
                    assert!(list.scopes.input.is_some());
                    assert_eq!(list.site, ErrorArmsSite::Route(0));
                }
                ModelKind::Correlator => {
                    assert!(list.scopes.left.is_some());
                    assert!(list.scopes.right.is_some());
                    assert!(list.scopes.input.is_none());
                }
                ModelKind::Emitter => {
                    assert!(list.scopes.input.is_some());
                    assert_eq!(list.site, ErrorArmsSite::Node);
                }
                ModelKind::WindowProcessor | ModelKind::Generator => {
                    assert!(list.scopes.input.is_none());
                }
                _ => assert!(list.scopes.input.is_some()),
            }
        }
        let source = plans
            .lists
            .iter()
            .find(|list| list.node.identifier == named::<ModelName>("source"))
            .expect("the ingestor's arms are planned");
        let targets = sent(source)
            .program
            .inner
            .set
            .iter()
            .map(|(target, _)| target.field.as_str())
            .collect::<Vec<_>>();
        assert_eq!(targets, ["value", "operation"]);
        // A client consumer emitter's route builds its output schema's record, which its error
        // arms read as partial_output, as a codec emitter's read its codec's record.
        let consumer = plans
            .lists
            .iter()
            .find(|list| list.node.identifier == named::<ModelName>("app_output"))
            .expect("the client consumer emitter's arms are planned");
        let partial_output = consumer
            .scopes
            .partial_output
            .as_ref()
            .expect("a client consumer emitter offers its output record");
        assert_eq!(
            partial_output.arrow_schema(),
            activation
                .schemas
                .get(&named::<SchemaName>("payload"))
                .expect("the output schema is active")
                .arrow_schema()
        );
    }

    #[test]
    fn two_routes_to_one_relay_keep_their_own_arms() {
        let (domain, mut nodes, activation) = fixture();
        let node = nodes
            .get_mut(&NodeRef::new(
                ModelKind::Junction,
                named::<ModelName>("join"),
            ))
            .expect("the junction is scheduled");
        let Model::Junction(junction) = node.config.as_mut() else {
            panic!("the scheduled node is a junction");
        };
        let repeated = junction.output_routes.routes[0].clone();
        junction.output_routes.routes.push(repeated);
        let mut unhandled = junction.output_routes.routes[0].clone();
        unhandled.error_arms = ErrorArms::NONE;
        junction.output_routes.routes.insert(1, unhandled);
        let plans = ErrorArmsSpecs::from_scheduled_nodes(&domain, &nodes, &activation)
            .expect("every owner's arms should be planned");
        let mut sites = Vec::new();
        let mut keys = Vec::new();
        for list in &plans.lists {
            if list.node.identifier == named::<ModelName>("join") {
                sites.push(list.site);
                keys.push(sent(list).key.clone());
            }
        }
        assert_eq!(sites, [ErrorArmsSite::Route(0), ErrorArmsSite::Route(2)]);
        assert_ne!(keys[0], keys[1]);
    }

    #[test]
    fn a_condition_reads_no_field_without_its_scope() {
        let condition =
            |text: &str| nervix_plexus::parse_expression(text).expect("the test condition parses");
        assert!(lower_error_condition(&condition("error.class = 'limit'")).is_ok());
        assert!(lower_error_condition(&condition("input.value = 'a'")).is_ok());
        assert!(lower_error_condition(&condition("value = 'a'")).is_err());
    }

    #[test]
    fn classifies_missing_input_and_codec_at_plan_creation() {
        let (domain, nodes, activation) = fixture();
        let mut missing_input = nodes.clone();
        let node = missing_input
            .get_mut(&NodeRef::new(
                ModelKind::Junction,
                named::<ModelName>("join"),
            ))
            .expect("the junction is scheduled");
        let Model::Junction(junction) = node.config.as_mut() else {
            panic!("the scheduled node is a junction");
        };
        junction.from.from.clear();
        let error = ErrorArmsSpecs::from_scheduled_nodes(&domain, &missing_input, &activation)
            .expect_err("a missing input must fail planning");
        assert!(matches!(
            error.current_context(),
            MessageErrorPlanError::InputNotDeclared { .. }
        ));

        let mut missing_codec = nodes;
        let node = missing_codec
            .get_mut(&NodeRef::new(
                ModelKind::Ingestor,
                named::<ModelName>("source"),
            ))
            .expect("the ingestor is scheduled");
        let Model::Ingestor(ingestor) = node.config.as_mut() else {
            panic!("the scheduled node is an ingestor");
        };
        let IngestorInput::Transport(transport) = &mut ingestor.input else {
            panic!("the fixture ingestor reads a transport");
        };
        transport.codec = named("unknown_codec");
        let error = ErrorArmsSpecs::from_scheduled_nodes(&domain, &missing_codec, &activation)
            .expect_err("a missing codec must fail planning");
        assert!(matches!(
            error.current_context(),
            MessageErrorPlanError::CodecNotFound { .. }
        ));
    }
}
