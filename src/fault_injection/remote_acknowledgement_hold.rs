//! Holds the record acknowledgements one node returns to another at a step of their way back.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The holds a scenario arms on the record acknowledgements of one pair of nodes,
//!   before they are sent and before they are applied, and their observation and release.
//! - **Depends on.** Vocabulary identities and the shared pause barriers.
//! - **Must not know.** What resolves a record, how an acknowledgement travels or what applies it.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test holds of record acknowledgements and their observations"
    )
)]

use std::collections::BTreeSet;

use meticulous::OptionExt as _;
use nervix_models::{ClusterNodeName, RemoteAckRegistration};
use nervix_primitives::sync::{Arc, watch};

use super::{FaultInjection, pause::TestPause};

/// The step of a record acknowledgement's way back that a scenario holds it before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::EnumString, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum RemoteAcknowledgementStep {
    /// The node that resolved the record sends its outcome to the node that registered it.
    Sent,
    /// The node that registered the record, which took the outcome in, applies it.
    Applied,
}

/// One step of the way back from the node that resolves a record to the node that registered it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct RemoteAcknowledgementHop {
    resolver: ClusterNodeName,
    registrar: ClusterNodeName,
    before: RemoteAcknowledgementStep,
}

/// A hold of every record acknowledgement that takes one step.
#[derive(Debug, Default)]
pub(super) struct RemoteAcknowledgementHold {
    pause: TestPause,
    /// The records whose acknowledgement set out since the scenario armed the hold. The answer that
    /// admits a delivery travels in the same envelope, so a hold before the envelope is applied
    /// tells a record's acknowledgement by its name here.
    set_out: watch::Sender<BTreeSet<RemoteAckRegistration>>,
}

impl FaultInjection {
    /// Holds every acknowledgement of a record that `resolver` returns to `registrar` from now on
    /// before the step `before`, until the scenario releases them.
    pub fn hold_remote_acknowledgements(
        &self,
        resolver: ClusterNodeName,
        registrar: ClusterNodeName,
        before: RemoteAcknowledgementStep,
    ) {
        let hop = RemoteAcknowledgementHop {
            resolver,
            registrar,
            before,
        };
        self.inner
            .remote_acknowledgement_holds
            .insert(hop, Arc::new(RemoteAcknowledgementHold::default()));
    }

    /// Waits until a hold from `resolver` to `registrar` before the step `before` holds an
    /// acknowledgement.
    pub async fn wait_for_held_remote_acknowledgement(
        &self,
        resolver: &ClusterNodeName,
        registrar: &ClusterNodeName,
        before: RemoteAcknowledgementStep,
    ) {
        let hold = self
            .remote_acknowledgement_hold(resolver, registrar, before)
            .assured("a scenario waits only for a hold it armed");
        hold.pause.wait_until_reached().await;
    }

    /// Lets every acknowledgement held from `resolver` to `registrar` before the step `before` go
    /// on, and every later one pass.
    pub fn release_remote_acknowledgements(
        &self,
        resolver: &ClusterNodeName,
        registrar: &ClusterNodeName,
        before: RemoteAcknowledgementStep,
    ) {
        let hold = self
            .remote_acknowledgement_hold(resolver, registrar, before)
            .assured("a scenario releases only a hold it armed");
        hold.pause.release();
    }

    /// Waits while a scenario holds the acknowledgements `resolver` returns to the node that
    /// registered `record` before it sends the one of `record`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario holds the acknowledgements of an armed link until it releases \
                      them",
            key = "one test resolver and registrar link",
            bound = "two keyed reads; each guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn hold_unsent_remote_acknowledgement_if_armed(
        &self,
        resolver: &ClusterNodeName,
        record: &RemoteAckRegistration,
    ) {
        let registrar = record.registrar.node_id();
        let applied = self.remote_acknowledgement_hold(
            resolver,
            registrar,
            RemoteAcknowledgementStep::Applied,
        );
        if let Some(hold) = applied {
            hold.set_out.send_modify(|set_out| {
                set_out.insert(record.clone());
            });
        }
        let sent =
            self.remote_acknowledgement_hold(resolver, registrar, RemoteAcknowledgementStep::Sent);
        if let Some(hold) = sent {
            hold.pause.reach();
            hold.pause.wait_until_released().await;
        }
    }

    /// Waits while a scenario holds the acknowledgements `resolver` returned to the node that
    /// registered `resolved` before that node applies the one of `resolved`, when that is a record.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario holds the acknowledgements of an armed link until it releases \
                      them",
            key = "one test resolver and registrar link",
            bound = "one keyed read; the guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn hold_unapplied_remote_acknowledgement_if_armed(
        &self,
        resolver: &ClusterNodeName,
        resolved: &RemoteAckRegistration,
    ) {
        let applied = self.remote_acknowledgement_hold(
            resolver,
            resolved.registrar.node_id(),
            RemoteAcknowledgementStep::Applied,
        );
        let Some(hold) = applied else {
            return;
        };
        let names_a_record = hold.set_out.borrow().contains(resolved);
        if !names_a_record {
            return;
        }
        hold.pause.reach();
        hold.pause.wait_until_released().await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned hold of an armed link is read",
            key = "one test resolver and registrar link",
            bound = "one keyed read; the guard ends before the caller continues"
        )
    )]
    fn remote_acknowledgement_hold(
        &self,
        resolver: &ClusterNodeName,
        registrar: &ClusterNodeName,
        before: RemoteAcknowledgementStep,
    ) -> Option<Arc<RemoteAcknowledgementHold>> {
        let hop = RemoteAcknowledgementHop {
            resolver: resolver.clone(),
            registrar: registrar.clone(),
            before,
        };
        let held = self.inner.remote_acknowledgement_holds.get(&hop)?;
        Some(held.value().clone())
    }
}
