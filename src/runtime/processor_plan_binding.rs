//! Node-local binding of scheduled processor plans.
//!
//! Layer: data plane.
//! - **Owns.** Preparing the complete processor-plan map for one installed domain revision.
//! - **Depends on.** Decision-layer processor specifications and installed runtime capabilities.
//! - **Must not know.** Plexus text, parser state or control-plane transaction mechanics.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "processor plans are prepared and published once per installed domain revision"
    )
)]

use error_stack::{Report, ResultExt as _};

use super::*;

impl Runtime {
    pub(in crate::runtime) async fn bind_installed_processor_plans(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
    ) -> error_stack::Result<HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>, RuntimeError>
    {
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let specs = revision
            .processors
            .processors
            .iter()
            .filter(|spec| {
                revision
                    .nodes
                    .get(&NodeRef::new(spec.spec.kind, spec.spec.processor.clone()))
                    .is_some_and(|node| Self::scheduled_node_executes_locally(node, local_node_id))
            })
            .cloned()
            .collect::<Vec<_>>();
        let build = || RuntimeError::build_domain_execution(domain);
        let routing = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                    step: ExecutionStep::ProcessorPlanBinding,
                })
                .change_context(build()));
            };
            (*execution.routing).clone()
        };
        bind_published_processor_plans(
            &specs,
            ProcessorPlanBindingContext {
                runtime: self,
                domain,
                local_node_id,
                relay_schemas: &routing.relay_schemas,
                relay_services: &routing.relay_services,
                relay_parametrizations: &routing.relay_parametrizations,
                materialized_stream_specs: &routing.materialized_stream_specs,
                lookups: &routing.lookups,
                udfs: Some(&routing.udfs),
                nodes: &revision.nodes,
                unit: None,
                previous: &routing.processor_plans,
            },
        )
        .await
        .change_context(ExecutionBuildError::BindProcessorPlans)
        .change_context_lazy(build)
    }

    pub(in crate::runtime) async fn bind_installed_processor_plan(
        &self,
        domain: &DomainName,
        spec: &Arc<ParametrizedProcessorNodeSpec>,
        revision: &ExecutionRevision,
        unit: Unit,
    ) -> error_stack::Result<StdArc<PublishedProcessorPlan>, RuntimeError> {
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let build = || RuntimeError::build_domain_execution(domain);
        let routing = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                    step: ExecutionStep::ProcessorPlanBinding,
                })
                .change_context(build()));
            };
            (*execution.routing).clone()
        };
        let mut plans = bind_published_processor_plans(
            std::slice::from_ref(spec),
            ProcessorPlanBindingContext {
                runtime: self,
                domain,
                local_node_id,
                relay_schemas: &routing.relay_schemas,
                relay_services: &routing.relay_services,
                relay_parametrizations: &routing.relay_parametrizations,
                materialized_stream_specs: &routing.materialized_stream_specs,
                lookups: &routing.lookups,
                udfs: Some(&routing.udfs),
                nodes: &revision.nodes,
                unit: Some(unit),
                previous: &routing.processor_plans,
            },
        )
        .await
        .change_context(ExecutionBuildError::BindProcessorPlans)
        .change_context_lazy(build)?;
        let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
        let owner = NodeUnitRef::new(identity.clone(), unit);
        let Some(plan) = plans.remove(&owner) else {
            return Err(
                Report::new(ExecutionBuildError::UnboundProcessorPlan { node: identity })
                    .change_context(build()),
            );
        };
        Ok(plan)
    }
}
