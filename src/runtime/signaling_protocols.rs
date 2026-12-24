//! The signaling protocols a domain's WebSocket connections open with.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting a planned signaling protocol to the plan the WebSockets connector
//!   compiles, binding the protobuf message types it pins, and the protocols a domain's execution
//!   compiled when it was built, each beside the plan it was compiled from.
//! - **Depends on.** Planned signaling protocols, the protobuf descriptors of installed resources
//!   and the WebSockets connector's signaling engine.
//! - **Must not know.** Configuration Models, Plexus, endpoint routing, how an ingestor's connector
//!   takes its protocol, or how a handshake runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a signaling protocol is compiled while its domain is built or takes a revision, \
                  or an ingestor that opens with it is composed"
    )
)]

use error_stack::ResultExt as _;
use nervix_connector_websockets::{
    CompiledSignalingProtocol, SignalingPlan, SignalingPlanStep, SignalingPlanWait,
    SignalingProtobufDescriptors, SignalingProtocolCompileError, SignalingWire,
};
use nervix_jaq::JaqNativeFormat;
use nervix_models::{SignalingProtobufConfig, SignalingStep, SignalingWaitStep};

use super::*;

/// The signaling protocols a domain's execution compiled when it was built, and those that endpoints
/// declared since open with.
#[derive(Clone, Default)]
pub(super) struct DomainSignalingProtocols {
    installed: HashMap<SignalingProtocolName, InstalledSignalingProtocol>,
}

/// One protocol a domain's execution compiled, beside the plan it was compiled from.
///
/// Two are equal when their plans are. Every execution compiles its protocols anew, so a protocol no
/// statement changed is still the one an open connection signaled with.
#[derive(Debug, Clone)]
pub(super) struct InstalledSignalingProtocol {
    /// Shared with the revision that planned it and the start plans that carry it.
    planned: Arc<PlannedSignalingProtocol>,
    /// Shared with the endpoints and ingestors that open with it.
    compiled: Arc<CompiledSignalingProtocol>,
}

impl PartialEq for InstalledSignalingProtocol {
    fn eq(&self, other: &Self) -> bool {
        self.planned == other.planned
    }
}

impl Eq for InstalledSignalingProtocol {}

impl InstalledSignalingProtocol {
    pub(super) fn new(
        planned: Arc<PlannedSignalingProtocol>,
        compiled: Arc<CompiledSignalingProtocol>,
    ) -> Self {
        Self { planned, compiled }
    }

    pub(super) fn compiled(&self) -> &Arc<CompiledSignalingProtocol> {
        &self.compiled
    }
}

impl DomainSignalingProtocols {
    /// Adds what `planned` compiled to.
    pub(super) fn install(
        &mut self,
        planned: Arc<PlannedSignalingProtocol>,
        compiled: Arc<CompiledSignalingProtocol>,
    ) {
        self.installed.insert(
            planned.name.clone(),
            InstalledSignalingProtocol::new(planned, compiled),
        );
    }

    /// The protocol the execution compiled under `name`.
    pub(super) fn installed(
        &self,
        name: &SignalingProtocolName,
    ) -> Option<&InstalledSignalingProtocol> {
        self.installed.get(name)
    }

    /// The protocol the execution compiled from exactly this plan. A protocol declared again under
    /// the same name since the execution was built is another plan.
    fn compiled_from(
        &self,
        planned: &PlannedSignalingProtocol,
    ) -> Option<&Arc<CompiledSignalingProtocol>> {
        let installed = self.installed.get(&planned.name)?;
        if *installed.planned != *planned {
            return None;
        }
        Some(&installed.compiled)
    }
}

/// What the wire of a planned protocol is bound from.
enum SignalingWireSource<'planned> {
    /// The format itself, which reads and writes its messages without describing them.
    Format(JaqNativeFormat),
    /// The message types one resource version describes.
    Descriptors(&'planned SignalingProtobufConfig),
}

impl PlannedSignalingProtocol {
    /// What the wire of this protocol is bound from, which its format decides.
    fn wire_source(&self) -> SignalingWireSource<'_> {
        let format = match &self.format {
            SignalingWireFormat::Json => JaqNativeFormat::Json,
            SignalingWireFormat::Yaml => JaqNativeFormat::Yaml,
            SignalingWireFormat::Toml => JaqNativeFormat::Toml,
            SignalingWireFormat::Xml => JaqNativeFormat::Xml,
            SignalingWireFormat::Cbor => JaqNativeFormat::Cbor,
            SignalingWireFormat::Raw => JaqNativeFormat::Raw,
            SignalingWireFormat::Protobuf(config) => {
                return SignalingWireSource::Descriptors(config);
            }
        };
        SignalingWireSource::Format(format)
    }

    /// The plan the WebSockets connector compiles this protocol from, over the `wire` its format
    /// was bound to.
    fn connector_plan(&self, wire: SignalingWire) -> SignalingPlan {
        let mut steps = Vec::with_capacity(self.steps.len());
        for step in &self.steps {
            let planned = match step {
                SignalingStep::Send(programs) => SignalingPlanStep::Send(programs.clone()),
                SignalingStep::Wait(SignalingWaitStep {
                    matchers,
                    capture,
                    fail_matchers,
                    accept_data,
                }) => SignalingPlanStep::Wait(SignalingPlanWait {
                    matchers: matchers.clone(),
                    capture: capture.clone(),
                    fail_matchers: fail_matchers.clone(),
                    accept_data: *accept_data,
                }),
            };
            steps.push(planned);
        }
        SignalingPlan {
            protocol: self.name.clone(),
            wire,
            accept_data: self.accept_data,
            steps,
            fail_matchers: self.fail_matchers.clone(),
            timeout: self.timeout,
        }
    }

    /// Compiles this protocol over the `wire` its format was bound to.
    pub(super) fn compile(
        &self,
        wire: SignalingWire,
    ) -> error_stack::Result<Arc<CompiledSignalingProtocol>, SignalingProtocolCompileError> {
        let compiled = CompiledSignalingProtocol::compile(self.connector_plan(wire))?;
        Ok(Arc::new(compiled))
    }
}

impl Runtime {
    /// Compiles `planned` for the execution of `domain` that is being built.
    pub(super) async fn compile_signaling_protocol(
        &self,
        domain: &DomainName,
        planned: &PlannedSignalingProtocol,
    ) -> error_stack::Result<Arc<CompiledSignalingProtocol>, RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let wire = self
            .bind_signaling_wire(domain, planned)
            .await
            .change_context_lazy(build)?;
        planned.compile(wire).change_context_lazy(build)
    }

    /// The protocol the execution of `domain` compiled from exactly the plan `planned`, while it
    /// holds one.
    ///
    /// Declaring a protocol alone changes nothing a running domain executes, so the execution holds
    /// one declared since it was built only once an endpoint names it.
    pub(super) fn installed_signaling_protocol(
        &self,
        domain: &DomainName,
        planned: &PlannedSignalingProtocol,
    ) -> Option<Arc<CompiledSignalingProtocol>> {
        let routing = self.domain_routing(domain)?;
        let routing = routing.load();
        routing.signaling_protocols.compiled_from(planned).cloned()
    }

    /// Proves that the format of `planned`, a protocol `domain` has not committed yet, binds on this
    /// node. The resource version a protobuf format pins never changes, so what binds here binds on
    /// every node that compiles the protocol once it is committed.
    pub(crate) async fn prove_signaling_protocol(
        &self,
        domain: &DomainName,
        planned: &PlannedSignalingProtocol,
    ) -> error_stack::Result<(), ExecutionBuildError> {
        self.bind_signaling_wire(domain, planned).await?;
        Ok(())
    }

    /// Binds the format of `planned` to what reads and writes its messages: the protobuf message
    /// types of the resource version it pins, or the format itself.
    pub(super) async fn bind_signaling_wire(
        &self,
        domain: &DomainName,
        planned: &PlannedSignalingProtocol,
    ) -> error_stack::Result<SignalingWire, ExecutionBuildError> {
        let wire = match planned.wire_source() {
            SignalingWireSource::Format(format) => SignalingWire::Native(format),
            SignalingWireSource::Descriptors(config) => {
                let descriptors = self
                    .signaling_protobuf_descriptors(domain, &planned.name, config)
                    .await?;
                SignalingWire::Protobuf(descriptors)
            }
        };
        Ok(wire)
    }

    /// Loads the message types `protocol` names from the one resource version `config` pins.
    async fn signaling_protobuf_descriptors(
        &self,
        domain: &DomainName,
        protocol: &SignalingProtocolName,
        config: &SignalingProtobufConfig,
    ) -> error_stack::Result<SignalingProtobufDescriptors, ExecutionBuildError> {
        let failed = || ExecutionBuildError::SignalingDescriptors {
            protocol: protocol.clone(),
        };
        let resource = ResourceId::new(
            domain.clone(),
            config.resource.clone(),
            config.resource_version,
        );
        let pool = self
            .compile_protobuf_descriptor_pool(resource, &config.config)
            .await
            .change_context_lazy(failed)?;
        let send = pool
            .message(&config.send_message)
            .change_context_lazy(failed)?;
        let wait = pool
            .message(&config.wait_message)
            .change_context_lazy(failed)?;
        Ok(SignalingProtobufDescriptors { send, wait })
    }
}

#[cfg(test)]
#[path = "signaling_protocols_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
