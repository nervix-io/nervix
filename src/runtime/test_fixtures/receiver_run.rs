//! One run of a node that takes in the relay batches another node sends it.
//!
//! Layer: test harness.
//! - **Owns.** Receiving a relay batch, admitting it and returning the outcome as the receiving
//!   node's application does. Which nodes the receiving node lists as live members. Handing the
//!   sending node's runtime the outcomes that come back, as that node's application does.
//! - **Depends on.** The interconnect's transport and the runtime's acknowledgement registry.
//! - **Must not know.** What a test sends, or what it expects of a batch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{Envelope, IncomingEnvelopes, RelayAdmissionDecision, RelayPayload};
use nervix_models::{NodeEndpoint, RemoteAckOutcome, RemoteAckRegistration};
use nervix_primitives::time::timeout;

use super::{super::Runtime, *};
use crate::application::test_fixtures::test_teardown_ceiling;

/// Scheduler-independent hang guard for event-driven observations.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// One run of the receiving node: its transport, and what it receives for its application.
pub(in crate::runtime) struct ReceiverRun {
    pub(in crate::runtime) transport: Transport,
    pub(in crate::runtime) received: IncomingEnvelopes,
}

impl ReceiverRun {
    /// Waits for the next relay batch this run receives, admits it and returns the outcome to its
    /// sender, as the node's application does.
    pub(in crate::runtime) async fn admit_next_batch(&mut self) -> RelayPayload {
        let received = timeout(HANG_GUARD, self.received.recv())
            .await
            .expect("the run receives a batch")
            .expect("the transport keeps its application queue");
        let Envelope::RelayPayload(mut payload) = received.envelope else {
            panic!("only relay batches reach the run's application");
        };
        let admission = received
            .relay_admission
            .expect("a relay batch arrives with its admission");
        assert_eq!(admission.admit(), RelayAdmissionDecision::Admitted);
        let registration = payload
            .admission
            .take()
            .expect("a relay batch carries its admission registration");
        self.transport
            .send(
                &received.peer_node_id,
                Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack)),
            )
            .await
            .expect("the admission outcome reaches the sender");
        payload
    }

    /// Has the receiving node take every other node for gone, as it does with one that was frozen
    /// or cut off for a while. It still accepts that node's connections, and lists the node again
    /// only once [`Self::hear_from`] says so.
    pub(in crate::runtime) fn lose_every_other_node(&self) {
        let transport = &self.transport;
        transport.replace_live_nodes(&BTreeSet::from([transport.node_id().clone()]));
    }

    /// Has the receiving node hear from the node of `sending` again.
    pub(in crate::runtime) fn hear_from(&self, sending: &Transport) {
        let transport = &self.transport;
        transport.replace_live_nodes(&BTreeSet::from([
            transport.node_id().clone(),
            sending.node_id().clone(),
        ]));
        transport.register_outbound_target(
            sending.node_id().clone(),
            NodeEndpoint::from(sending.local_addr()),
        );
    }

    /// Sends `outcome` for what `registration` names to the node that registered it, as the node's
    /// application does.
    pub(in crate::runtime) async fn answer(
        &self,
        registration: &RemoteAckRegistration,
        outcome: RemoteAckOutcome,
    ) {
        self.transport
            .send(
                registration.registrar.node_id(),
                Envelope::Ack(registration.resolution(outcome)),
            )
            .await
            .expect("the outcome reaches the sender");
    }

    /// Takes what this run was sent, up to the first outcome that decides a row, which it returns.
    pub(in crate::runtime) async fn next_answer(&mut self) -> RemoteAckOutcome {
        loop {
            nervix_primitives::task::consume_budget().await;
            let received = timeout(HANG_GUARD, self.received.recv())
                .await
                .expect("the run receives the answer")
                .expect("the transport keeps its application queue");
            if let Envelope::Ack(resolution) = received.envelope
                && !resolution.outcome.is_progress()
            {
                return resolution.outcome;
            }
        }
    }

    pub(in crate::runtime) async fn stop(self) {
        self.transport.shutdown(test_teardown_ceiling()).await;
    }
}

/// Hands `runtime` the outcomes its transport receives, as its node's application does, for as long
/// as that transport takes in `received`.
pub(in crate::runtime) fn resolve_outcomes(runtime: &Runtime, mut received: IncomingEnvelopes) {
    let runtime = runtime.clone();
    nervix_primitives::task::spawn(async move {
        while let Some(received) = received.recv().await {
            nervix_primitives::task::consume_budget().await;
            if let Envelope::Ack(resolution) = received.envelope {
                runtime.handle_remote_ack_resolution(resolution);
            }
        }
    });
}
