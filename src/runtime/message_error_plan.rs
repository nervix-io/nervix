//! Bound error arms for a domain routing revision.
//!
//! Layer: data plane.
//! - **Owns.** Binding the registry's typed error arm decisions to node-local relay services,
//!   lookup maps, UDFs and compiled VM programs before a revision is published, and keeping each
//!   node's error counters beside its arms.
//! - **Depends on.** Typed arm specs, the VM, resolved error counters and installed runtime
//!   capabilities.
//! - **Must not know.** Scheduled Models or how an error arm was declared in Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;

use super::{message_error::MessageErrorHandlingError, vm_compile::RuntimeVmCompileContext, *};

/// Every list of error arms of a domain revision, bound to what this node runs, with the error
/// counters of each node of the revision beside its lists.
#[derive(Clone, Default)]
pub(super) struct BoundErrorArms {
    nodes: HashMap<NodeRef, NodeErrors>,
    routes: HashMap<MessageErrorRouteKey, Arc<BoundMessageErrorRoute>>,
}

/// What the error of one node's row meets: the counters it is counted by, and the lists of arms it
/// can be offered to.
#[derive(Clone, Default)]
pub(super) struct NodeErrors {
    /// The node's counters, which every node the installed revision declares has.
    counters: Option<NodeMessageErrors>,
    /// The arms of each route that writes one, by the route's index.
    routes: BTreeMap<usize, Vec<BoundErrorArm>>,
    /// The arms the node writes for itself.
    node: Vec<BoundErrorArm>,
    /// Whether an arm of the node's own list reads `error.payload`.
    node_reads_payload: bool,
}

impl NodeErrors {
    /// Counts one error of `class` that `operation` raised on the node.
    pub(super) fn count(&self, class: MessageErrorClass, operation: MessageErrorOperation) {
        if let Some(counters) = &self.counters {
            counters.count(class, operation);
        }
    }

    /// The arms of one list, in the order an error is offered to them, which are none for a list
    /// that writes no arm.
    pub(super) fn list(&self, site: ErrorArmsSite) -> &[BoundErrorArm] {
        match site {
            ErrorArmsSite::Route(route) => match self.routes.get(&route) {
                Some(arms) => arms,
                None => &[],
            },
            ErrorArmsSite::Node => &self.node,
        }
    }

    /// Whether the node's own arms read the bytes of a payload that failed before it became rows,
    /// so whoever holds those bytes keeps them for the arms.
    pub(super) fn node_reads_payload(&self) -> bool {
        self.node_reads_payload
    }
}

/// One arm, with the programs that decide whether it handles an error and what it sends.
#[derive(Clone)]
pub(super) struct BoundErrorArm {
    pub(super) class: ErrorClassSelector,
    /// Where the arm stands in its list, as a report of its failure names it.
    pub(super) position: ErrorArmPosition,
    pub(super) condition: Option<CompiledProgramWithMaterializedInterest>,
    /// What the arm does, in the order it does it.
    pub(super) actions: Vec<BoundErrorArmAction>,
    /// How many of the actions send a record.
    pub(super) sends: usize,
    /// Whether the row counts as failed after the arm ran.
    pub(super) rethrows: bool,
}

#[derive(Clone)]
pub(super) enum BoundErrorArmAction {
    SendTo(Arc<BoundMessageErrorRoute>),
    Log,
    Drop,
}

/// One `SEND TO` of an arm: the program that constructs its record, and where it delivers it.
pub(super) struct BoundMessageErrorRoute {
    pub(super) key: MessageErrorRouteKey,
    pub(super) schema: Arc<CompiledSchema>,
    pub(super) target: MessageErrorRouteTarget,
    pub(super) parametrization: ResolvedParametrization,
    pub(super) program: CompiledProgramWithMaterializedInterest,
    pub(super) flush_policy: Option<RuntimeFlushPolicy>,
    pub(super) delivery: Option<Arc<MessageErrorRouteRuntime>>,
}

pub(super) struct MessageErrorRouteBindingContext<'a> {
    pub(super) immediate_minimum: Duration,
    pub(super) vm_settings: nervix_vm::VmSettings,
    /// The error counters of every node of the installed revision.
    pub(super) counters: &'a MessageErrorCounters,
    pub(super) relay_services: &'a HashMap<RelayName, Arc<RelayBoundaryServices>>,
    pub(super) materialized_stream_specs: &'a HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    pub(super) lookups: &'a HashMap<LookupName, Arc<LookupRuntime>>,
    pub(super) udfs: &'a UdfExecutor,
}

impl MessageErrorRouteBindingContext<'_> {
    /// What the programs of an arm compile against, in the parametrization `current` of the rows
    /// they read.
    fn compile<'a>(&'a self, current: &'a ResolvedParametrization) -> RuntimeVmCompileContext<'a> {
        RuntimeVmCompileContext {
            settings: self.vm_settings,
            available_materialized_streams: self.materialized_stream_specs,
            available_lookups: self.lookups,
            current_parametrization: current,
            udfs: Some(self.udfs),
        }
    }

    /// Binds one `SEND TO` whose `SET` reads `scopes`.
    fn route(
        &self,
        spec: MessageErrorRouteSpec,
        scopes: &MessageErrorCompileSchemas,
    ) -> error_stack::Result<BoundMessageErrorRoute, MessageErrorHandlingError> {
        let key = spec.key;
        let relay = &key.error_relay;
        let services = self.relay_services.get(relay).cloned().ok_or_else(|| {
            Report::new(MessageErrorHandlingError::ErrorRelayNotInstantiated {
                domain: key.domain.clone(),
                relay: relay.clone(),
            })
        })?;
        let flush_policy = match spec.flush_policy.as_ref() {
            Some(policy) => Some(
                Runtime::parse_runtime_node_flush_policy(policy, self.immediate_minimum)
                    .change_context_lazy(|| MessageErrorHandlingError::FlushPolicy {
                        route: key.clone(),
                    })?,
            ),
            None => None,
        };
        let program = compile_message_error_set_program(
            &key.node.identifier,
            &spec.program,
            spec.output_schema.clone(),
            scopes.clone(),
            self.compile(&spec.target_parametrization),
        )
        .map_err(|error| {
            Report::new(MessageErrorHandlingError::ProgramCompilation {
                domain: key.domain.clone(),
                node: key.node.clone(),
                error_relay: relay.clone(),
                error,
            })
        })?;
        Ok(BoundMessageErrorRoute {
            key,
            schema: spec.output_schema,
            target: MessageErrorRouteTarget { services },
            parametrization: spec.target_parametrization,
            program,
            flush_policy,
            delivery: flush_policy.map(|_| MessageErrorRouteRuntime::prepare()),
        })
    }
}

impl BoundErrorArms {
    pub(super) fn bind(
        specs: ErrorArmsSpecs,
        context: MessageErrorRouteBindingContext<'_>,
    ) -> error_stack::Result<Self, MessageErrorHandlingError> {
        let mut bound = Self::default();
        for (node, counters) in context.counters.nodes() {
            bound.nodes.insert(
                node.clone(),
                NodeErrors {
                    counters: Some(counters.clone()),
                    ..NodeErrors::default()
                },
            );
        }
        for list in specs.lists {
            let ErrorArmsSpec {
                node,
                site,
                scopes,
                reads_payload,
                arms,
            } = list;
            let mut bound_arms = Vec::with_capacity(arms.len());
            for (index, arm) in arms.into_iter().enumerate() {
                let position = ErrorArmPosition::of_index(index);
                bound_arms.push(bound.bind_arm(&node, position, arm, &scopes, &context)?);
            }
            let errors = bound.nodes.entry(node).or_default();
            match site {
                ErrorArmsSite::Route(route) => {
                    errors.routes.insert(route, bound_arms);
                }
                ErrorArmsSite::Node => {
                    errors.node = bound_arms;
                    errors.node_reads_payload = reads_payload;
                }
            }
        }
        Ok(bound)
    }

    fn bind_arm(
        &mut self,
        node: &NodeRef,
        position: ErrorArmPosition,
        arm: ErrorArmSpec,
        scopes: &MessageErrorCompileSchemas,
        context: &MessageErrorRouteBindingContext<'_>,
    ) -> error_stack::Result<BoundErrorArm, MessageErrorHandlingError> {
        let ErrorArmSpec {
            class,
            condition,
            actions,
            rethrows,
            reads_input,
        } = arm;
        // An arm that reads no `input` compiles without the scope: an error that arrives without a
        // row has none to project, and the arm does not need it.
        let mut arm_scopes = scopes.clone();
        if !reads_input {
            arm_scopes.input = None;
        }
        let scopes = &arm_scopes;
        let condition = match condition {
            Some(condition) => Some(
                compile_message_error_condition(
                    &node.identifier,
                    &condition,
                    scopes.clone(),
                    context.compile(&scopes.current_parametrization),
                )
                .map_err(|error| {
                    Report::new(MessageErrorHandlingError::ConditionCompilation {
                        node: node.clone(),
                        arm: position,
                        error,
                    })
                })?,
            ),
            None => None,
        };
        let mut bound_actions = Vec::with_capacity(actions.len());
        for action in actions {
            bound_actions.push(match action {
                ErrorArmActionSpec::SendTo(spec) => {
                    let route = Arc::new(context.route(*spec, scopes)?);
                    let key = route.key.clone();
                    if self.routes.insert(key.clone(), route.clone()).is_some() {
                        return Err(Report::new(
                            MessageErrorHandlingError::DuplicatePreparedRoute { route: key },
                        ));
                    }
                    BoundErrorArmAction::SendTo(route)
                }
                ErrorArmActionSpec::Log => BoundErrorArmAction::Log,
                ErrorArmActionSpec::Drop => BoundErrorArmAction::Drop,
            });
        }
        let sends = bound_actions
            .iter()
            .filter(|action| matches!(action, BoundErrorArmAction::SendTo(_)))
            .count();
        Ok(BoundErrorArm {
            class,
            position,
            condition,
            actions: bound_actions,
            sends,
            rethrows,
        })
    }

    /// Only the successful running revision installs delivery workers. Binding is fallible and
    /// must not retire a worker belonging to the preceding published revision.
    pub(super) fn activate(&self, runtime: &Runtime, domain: &DomainName) {
        runtime.retire_unselected_message_error_routes(domain, &self.routes);
        for route in self.routes.values() {
            if route.flush_policy.is_some() {
                runtime.install_message_error_route(route);
            }
        }
    }

    /// What the errors of `node` meet, unless the installed revision neither declares the node
    /// nor writes an arm for it.
    pub(super) fn node(&self, node: &NodeRef) -> Option<&NodeErrors> {
        self.nodes.get(node)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroUsize;

    use nervix_models::{CreateSchema, FlushPolicy, ModelKind, ModelName, SchemaName};

    use super::*;

    fn lowered_set(
        assignments: Vec<nervix_models::Assignment>,
    ) -> nervix_vm::program::SpannedNode<nervix_vm::program::Program> {
        lower_route_construction(
            &RouteConstruction {
                assignments,
                ..RouteConstruction::default()
            },
            SemanticScopePolicy::read_write("error_output", "error_output"),
        )
        .expect("the test assignments lower")
    }

    fn lowered_where(source: &str) -> nervix_vm::program::SpannedNode<nervix_vm::program::Program> {
        lower_route_construction(
            &RouteConstruction {
                where_clause: Some(expression(source)),
                ..RouteConstruction::default()
            },
            SemanticScopePolicy::unavailable(),
        )
        .expect("the test condition lowers")
    }

    fn node() -> NodeRef {
        NodeRef::new(ModelKind::Junction, named::<ModelName>("compute"))
    }

    fn route(flush_policy: Option<FlushPolicy>) -> MessageErrorRouteSpec {
        MessageErrorRouteSpec {
            key: MessageErrorRouteKey {
                domain: named("sales"),
                node: node(),
                site: ErrorArmsSite::Route(0),
                arm: ErrorArmPosition::of_index(0),
                action: 0,
                error_relay: named("errors"),
            },
            program: lowered_set(Vec::new()),
            output_schema: Arc::new(compile_schema(&CreateSchema {
                labels: Default::default(),
                name: named::<SchemaName>("error_record"),
                fields: Vec::new(),
            })),
            target_parametrization: ResolvedParametrization::unparametrized(),
            flush_policy,
        }
    }

    fn arm(actions: Vec<ErrorArmActionSpec>) -> ErrorArmSpec {
        ErrorArmSpec {
            class: ErrorClassSelector::Any,
            condition: None,
            actions,
            rethrows: false,
            reads_input: false,
        }
    }

    fn list(site: ErrorArmsSite, arms: Vec<ErrorArmSpec>) -> ErrorArmsSpecs {
        ErrorArmsSpecs {
            lists: vec![ErrorArmsSpec {
                node: node(),
                site,
                scopes: MessageErrorCompileSchemas::default(),
                arms,
                reads_payload: false,
            }],
        }
    }

    /// One arm of one route that sends what `route` constructs.
    fn sending(route: MessageErrorRouteSpec) -> ErrorArmsSpecs {
        list(
            ErrorArmsSite::Route(0),
            vec![arm(vec![ErrorArmActionSpec::SendTo(Box::new(route))])],
        )
    }

    fn services() -> Arc<RelayBoundaryServices> {
        Arc::new(RelayBoundaryServices::new(
            RelayBoundaryFanout::direct_with_capacity(
                NonZeroUsize::new(1).expect("nonzero test capacity"),
            ),
            0,
            0,
            Vec::new(),
            None,
            RelayBranchPresences::single(Arc::new(BranchPresence::new())),
            nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
        ))
    }

    fn bind(
        specs: ErrorArmsSpecs,
        relay_services: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
    ) -> error_stack::Result<BoundErrorArms, MessageErrorHandlingError> {
        bind_counting(specs, &MessageErrorCounters::default(), relay_services)
    }

    fn bind_counting(
        specs: ErrorArmsSpecs,
        counters: &MessageErrorCounters,
        relay_services: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
    ) -> error_stack::Result<BoundErrorArms, MessageErrorHandlingError> {
        BoundErrorArms::bind(
            specs,
            MessageErrorRouteBindingContext {
                immediate_minimum: nervix_models::DataPlaneSettings::default()
                    .immediate_flush_minimum(),
                vm_settings: nervix_vm::VmSettings::default(),
                counters,
                relay_services,
                materialized_stream_specs: &HashMap::default(),
                lookups: &HashMap::default(),
                udfs: &UdfExecutor::default(),
            },
        )
    }

    fn installed_relays() -> HashMap<RelayName, Arc<RelayBoundaryServices>> {
        HashMap::from_iter([(named("errors"), services())])
    }

    #[test]
    fn binding_classifies_missing_relay_services_and_invalid_route_contracts() {
        let Err(error) = bind(sending(route(None)), &HashMap::default()) else {
            panic!("a relay without boundary services must fail binding");
        };
        assert!(matches!(
            error.current_context(),
            MessageErrorHandlingError::ErrorRelayNotInstantiated { .. }
        ));

        let relay_services = installed_relays();
        let invalid_flush = FlushPolicy::Each {
            interval: "not-a-duration".to_string(),
            max_batch_size: "1MiB".to_string(),
        };
        let Err(error) = bind(sending(route(Some(invalid_flush))), &relay_services) else {
            panic!("invalid flush policy must fail binding");
        };
        assert!(matches!(
            error.current_context(),
            MessageErrorHandlingError::FlushPolicy { .. }
        ));
        assert!(
            format!("{error:#}").starts_with(
                "the message-error route for junction 'compute' to relay 'errors' has an invalid \
                 flush policy: invalid flush_each 'not-a-duration': "
            ),
            "{error:#}"
        );

        let mut invalid_set = route(Some(FlushPolicy::Immediate));
        invalid_set.program = lowered_set(
            nervix_plexus::parse_route_construction("SET missing = input.value")
                .expect("the test assignment parses")
                .assignments,
        );
        let Err(error) = bind(sending(invalid_set), &relay_services) else {
            panic!("an invalid SET must fail VM compilation at binding");
        };
        assert!(matches!(
            error.current_context(),
            MessageErrorHandlingError::ProgramCompilation { .. }
        ));

        let mut invalid_where = arm(vec![ErrorArmActionSpec::Drop]);
        invalid_where.condition = Some(lowered_where("input.value = 1"));
        let Err(error) = bind(
            list(
                ErrorArmsSite::Route(0),
                vec![arm(vec![ErrorArmActionSpec::Log]), invalid_where],
            ),
            &relay_services,
        ) else {
            panic!("an invalid WHERE must fail VM compilation at binding");
        };
        let MessageErrorHandlingError::ConditionCompilation {
            node: failed, arm, ..
        } = error.current_context()
        else {
            panic!("a WHERE has its own typed failure: {error:#}");
        };
        assert_eq!(failed, &node());
        assert_eq!(*arm, ErrorArmPosition::of_index(1));

        let duplicated = arm_sending_twice(route(None));
        let Err(error) = bind(duplicated, &relay_services) else {
            panic!("duplicate route identities must fail binding");
        };
        assert!(matches!(
            error.current_context(),
            MessageErrorHandlingError::DuplicatePreparedRoute { .. }
        ));
    }

    /// One arm whose two actions share one identity, which planning never produces.
    fn arm_sending_twice(route: MessageErrorRouteSpec) -> ErrorArmsSpecs {
        list(
            ErrorArmsSite::Route(0),
            vec![arm(vec![
                ErrorArmActionSpec::SendTo(Box::new(route.clone())),
                ErrorArmActionSpec::SendTo(Box::new(route)),
            ])],
        )
    }

    /// Every list is found by its node and its place there, with its arms in their written order,
    /// and a place that writes no arm has none. Only a `SEND TO` that flushes on a cadence prepares
    /// a worker.
    #[test]
    fn bound_lists_are_found_by_node_and_place_in_written_order() {
        let mut conditional = arm(vec![ErrorArmActionSpec::Log]);
        conditional.class = ErrorClassSelector::Class(nervix_models::MessageErrorClass::EVALUATION);
        conditional.condition = Some(lowered_where("error.operation = 'set'"));
        conditional.rethrows = true;
        let mut specs = list(
            ErrorArmsSite::Route(1),
            vec![
                conditional,
                arm(vec![
                    ErrorArmActionSpec::Drop,
                    ErrorArmActionSpec::SendTo(Box::new(route(Some(FlushPolicy::Immediate)))),
                    ErrorArmActionSpec::Log,
                ]),
            ],
        );
        let emitter = NodeRef::new(ModelKind::Emitter, named::<ModelName>("publish"));
        specs.lists.push(ErrorArmsSpec {
            node: emitter.clone(),
            site: ErrorArmsSite::Node,
            scopes: MessageErrorCompileSchemas::default(),
            arms: vec![arm(vec![ErrorArmActionSpec::Drop])],
            reads_payload: false,
        });

        let bound = bind(specs, &installed_relays()).expect("the lists are valid");

        let errors = bound.node(&node()).expect("the node writes arms");
        let [limits, rest] = errors.list(ErrorArmsSite::Route(1)) else {
            panic!("both arms of the route are bound");
        };
        assert_eq!(limits.position, ErrorArmPosition::of_index(0));
        assert!(limits.condition.is_some());
        assert!(limits.rethrows);
        assert_eq!(limits.sends, 0);
        assert!(matches!(
            limits.actions.as_slice(),
            [BoundErrorArmAction::Log]
        ));
        assert_eq!(rest.position, ErrorArmPosition::of_index(1));
        assert!(rest.condition.is_none());
        assert!(!rest.rethrows);
        assert_eq!(rest.sends, 1);
        let [
            BoundErrorArmAction::Drop,
            BoundErrorArmAction::SendTo(sent),
            BoundErrorArmAction::Log,
        ] = rest.actions.as_slice()
        else {
            panic!("the arm keeps the order of its actions");
        };
        assert!(sent.delivery.is_some());
        let published = bound.node(&emitter).expect("the emitter writes an arm");
        assert_eq!(published.list(ErrorArmsSite::Node).len(), 1);

        assert!(errors.list(ErrorArmsSite::Route(0)).is_empty());
        assert!(errors.list(ErrorArmsSite::Node).is_empty());
        let other = NodeRef::new(ModelKind::Junction, named::<ModelName>("other"));
        assert!(bound.node(&other).is_none());

        let immediate = bind(sending(route(None)), &installed_relays())
            .expect("a route without a cadence is valid");
        let sending = immediate.node(&node()).expect("the node writes an arm");
        let [arm] = sending.list(ErrorArmsSite::Route(0)) else {
            panic!("the one arm is bound");
        };
        let [BoundErrorArmAction::SendTo(sent)] = arm.actions.as_slice() else {
            panic!("the arm sends one record");
        };
        assert!(sent.delivery.is_none());
    }

    #[test]
    fn a_node_is_counted_where_its_arms_are_found_whether_it_writes_one_or_none() {
        let runtime = Runtime::default();
        let domain = domain("orders");
        let silent = NodeRef::new(ModelKind::Junction, named::<ModelName>("silent"));
        let counters_of = |node: &NodeRef| runtime.inner.metrics.node_message_errors(&domain, node);
        let declared: MessageErrorCounters = [node(), silent.clone()]
            .map(|node| {
                let counters = counters_of(&node);
                (node, counters)
            })
            .into_iter()
            .collect();

        let bound = bind_counting(
            list(
                ErrorArmsSite::Route(0),
                vec![arm(vec![ErrorArmActionSpec::Drop])],
            ),
            &declared,
            &HashMap::default(),
        )
        .expect("the list is valid");

        let (class, operation) = (MessageErrorClass::EVALUATION, MessageErrorOperation::Set);
        let writing = bound.node(&node()).expect("the revision declares the node");
        writing.count(class, operation);
        assert_eq!(writing.list(ErrorArmsSite::Route(0)).len(), 1);
        assert_eq!(counters_of(&node()).total(class, operation), 1);

        let without = bound.node(&silent).expect("the revision declares the node");
        without.count(class, operation);
        without.count(class, operation);
        assert!(without.list(ErrorArmsSite::Route(0)).is_empty());
        assert_eq!(counters_of(&silent).total(class, operation), 2);
    }
}
