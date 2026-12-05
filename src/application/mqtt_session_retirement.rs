//! Recording, through the cluster, that an MQTT ingestor instance paid the session retirement it
//! owed.
//!
//! Layer: control plane.
//!
//! - **Owns.** The task that takes this node's payment requests and commits each, on the leader
//!   itself or forwarded to it, and the internode request that forwards one.
//! - **Depends on.** The runtime's payment queue, the consensus proposer and the authenticated
//!   interconnect.
//! - **Must not know.** The MQTT driver, how a session is retired, or which node runs an instance.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{InterconnectRequest, PoolClass};
use nervix_models::{DomainName, NodeUnitRef, RecordGeneration};
use rkyv::{Archive, Deserialize, Serialize};
use thiserror::Error;

use super::{AppError, session_service::SessionServiceImpl};
use crate::runtime::{MqttSessionRetirementPayment, MqttSessionRetirementPaymentError};

/// Asks the leader to record that the MQTT ingestor instance `unit` of `domain` retired the broker
/// session it owed a retirement since the Models write of `generation`. The node that asks is the
/// one that runs the instance and pays.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct PayMqttSessionRetirementRequest {
    domain: DomainName,
    unit: NodeUnitRef,
    generation: RecordGeneration,
}

impl InterconnectRequest for PayMqttSessionRetirementRequest {
    type Response = Result<(), MqttSessionRetirementRefusal>;

    const NAME: &'static str = "pay_mqtt_session_retirement";
    const CLASS: PoolClass = PoolClass::Commands;
}

/// Why the node asked did not record a payment.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the fixed internode response carries whether the leader committed the payment"
    )
)]
pub(crate) enum MqttSessionRetirementRefusal {
    #[error("the node asked does not lead the cluster")]
    NotLeader,
    #[error("the cluster did not commit the payment")]
    NotCommitted,
}

/// Why a payment this node asked for was not recorded.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
enum PaymentFailure {
    #[error("no node leads the cluster")]
    UnknownLeader,
    #[error("the payment was not committed on this node, the leader")]
    Consensus,
    #[error("the payment did not reach the leader '{}'", .leader.as_str())]
    Request {
        leader: nervix_models::ClusterNodeName,
    },
    #[error("the leader '{}' refused the payment", .leader.as_str())]
    Refused {
        leader: nervix_models::ClusterNodeName,
    },
}

impl SessionServiceImpl {
    /// Registers the handler through which other nodes forward their payments to this node while
    /// it leads, and starts the task that commits this node's own.
    pub(super) fn register_mqtt_session_retirement_service(
        &self,
        shutdown: nervix_primitives::sync::CancellationToken,
    ) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<PayMqttSessionRetirementRequest, _, _>(move |context, request| {
                let service = service.clone();
                // The node that asks pays: only the node that runs the instance may.
                let payer = context.peer_node_id().clone();
                async move { service.commit_mqtt_session_retirement(request, payer).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let runtime = &service.inner.runtime;
                // A payment asked for after these are taken leaves a permit that ends the wait.
                let requested = runtime.mqtt_session_retirement_payment_requested();
                for payment in runtime.take_mqtt_session_retirement_payments() {
                    service.record_mqtt_session_retirement(payment).await;
                }
                nervix_primitives::select! {
                    _ = shutdown.cancelled() => break,
                    () = requested => {}
                }
            }
        });
        Ok(())
    }

    /// Commits `payment` through the leader and answers the instance that waits on it. A failure
    /// leaves the debt owed: the instance retires the session again, with nothing subscribed, and
    /// asks again.
    async fn record_mqtt_session_retirement(&self, payment: MqttSessionRetirementPayment) {
        let request = PayMqttSessionRetirementRequest {
            domain: payment.domain.clone(),
            unit: payment.unit.clone(),
            generation: payment.generation,
        };
        let outcome = match self.pay_through_leader(request).await {
            Ok(()) => Ok(()),
            Err(failure) => {
                Err(failure.change_context(MqttSessionRetirementPaymentError::NotRecorded))
            }
        };
        payment.answer(outcome);
    }

    async fn pay_through_leader(
        &self,
        request: PayMqttSessionRetirementRequest,
    ) -> error_stack::Result<(), PaymentFailure> {
        let Some(leader) = self.inner.consensus.current_leader().await else {
            return Err(Report::new(PaymentFailure::UnknownLeader));
        };
        let local = self.inner.consensus.local_node_id().clone();
        if leader == local {
            return self
                .inner
                .consensus
                .pay_mqtt_session_retirement(
                    request.domain,
                    request.unit,
                    request.generation,
                    local,
                )
                .await
                .change_context(PaymentFailure::Consensus);
        }
        let answer = self
            .inner
            .interconnect
            .request(&leader, request)
            .await
            .change_context_lazy(|| PaymentFailure::Request {
                leader: leader.clone(),
            })?;
        answer.map_err(|refusal| {
            Report::new(refusal).change_context(PaymentFailure::Refused { leader })
        })
    }

    /// Commits a payment `payer` forwarded, when this node leads.
    async fn commit_mqtt_session_retirement(
        &self,
        request: PayMqttSessionRetirementRequest,
        payer: nervix_models::ClusterNodeName,
    ) -> Result<(), MqttSessionRetirementRefusal> {
        let leads = self.inner.consensus.current_leader().await.as_ref()
            == Some(self.inner.consensus.local_node_id());
        if !leads {
            return Err(MqttSessionRetirementRefusal::NotLeader);
        }
        let committed = self
            .inner
            .consensus
            .pay_mqtt_session_retirement(request.domain, request.unit, request.generation, payer)
            .await;
        match committed {
            Ok(()) => Ok(()),
            Err(error) => {
                tracing::debug!(
                    error = %format_args!("{error:#}"),
                    "a forwarded MQTT session retirement payment was not committed"
                );
                Err(MqttSessionRetirementRefusal::NotCommitted)
            }
        }
    }
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "loom", feature = "deloxide"))
))]
#[path = "mqtt_session_retirement_properties.rs"]
mod properties;
