//! Where an installation of this node waits for work in hand.
//!
//! Layer: data plane.
//!
//! - **Owns.** In which domains this node ends a part of the graph that still has work in hand, for as
//!   long as it waits for that part, and the look that tells whether a unit has any.
//! - **Depends on.** What a unit counts of the batches it has not read and of the work and messages
//!   it holds, and whether a coordinator's hold keeps the unit.
//! - **Must not know.** Which delivery holds a part up, placement policy, transactions or wire
//!   encoding.
//!
//! A node installs one graph at a time, and an installation ends the parts it replaces before it
//! installs the graph's relay routes. A part ends once the work it has in hand went on. That work can
//! be a batch that waits for this node's next route, because the owner it was sent to runs a newer
//! graph and gave it back, or it can stand behind such a batch. The part and the route would then wait
//! for each other. So a batch waits for this node's next route only while no installation in its domain
//! waits for work in hand.
//!
//! Such a wait begins only where nobody emptied the part before: on a node that installs a change it
//! had missed, or for an entity a statement drops while it works. A coordinated change commits once
//! the parts it ends hold nothing. Its installation ends them at once, and the batches that wait for
//! its routes get them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "tells deliveries of this node where its installation waits for work in hand"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one installation at a time ends the parts of a graph, and a delivery asks only \
                  after its owner gave it back"
    )
)]

use super::*;

/// How many ends of something that has work in hand this node waits for in each domain. A domain
/// where it waits for none is absent.
#[derive(Debug, Default)]
pub(in crate::runtime) struct BusyEnds {
    by_domain: BTreeMap<DomainName, usize>,
}

impl BusyEnds {
    fn begin(&mut self, domain: &DomainName) {
        let ends = self.by_domain.entry(domain.clone()).or_insert(0);
        *ends = ends
            .checked_add(1)
            .assured("each end this node waits for has a task of its own in memory");
    }

    fn end(&mut self, domain: &DomainName) {
        let ends = self
            .by_domain
            .get_mut(domain)
            .verified("the wait that ends here was counted when it began");
        *ends = ends
            .checked_sub(1)
            .verified("the wait that ends here was counted when it began");
        if *ends == 0 {
            self.by_domain.remove(domain);
        }
    }
}

/// This node waits, for as long as this lives, for the end of something in a domain that has work in
/// hand.
#[must_use = "the wait lasts as long as this value"]
pub(in crate::runtime) struct BusyEnd<'a> {
    ends: &'a watch::Sender<BusyEnds>,
    domain: DomainName,
}

impl Drop for BusyEnd<'_> {
    fn drop(&mut self) {
        self.ends.send_modify(|ends| ends.end(&self.domain));
    }
}

impl Runtime {
    /// Says that this node waits for the end of something in `domain` that has work in hand, until
    /// the answer is dropped.
    pub(in crate::runtime) fn wait_for_busy_end(&self, domain: &DomainName) -> BusyEnd<'_> {
        let ends = &self.inner.busy_ends;
        ends.send_modify(|ends| ends.begin(domain));
        BusyEnd {
            ends,
            domain: domain.clone(),
        }
    }

    /// Says that this node waits for the end of `unit` when that end can wait for work in hand.
    /// Answers `None` when nothing holds the end up.
    pub(in crate::runtime) fn wait_for_unit_end(
        &self,
        unit: &DomainNodeUnitRef,
    ) -> Option<BusyEnd<'_>> {
        let keeps_uncounted_work = match unit.entity.node.kind {
            // An intake goes on until its source ended, and no count shows the rows a WASM guest
            // keeps for its next flush. A coordinator's hold has stopped the one and flushed the
            // other.
            ModelKind::Ingestor | ModelKind::WasmProcessor => !self.is_held_by_an_operation(unit),
            _ => false,
        };
        if keeps_uncounted_work {
            return Some(self.wait_for_busy_end(&unit.entity.domain));
        }
        self.wait_for_counted_work(unit)
    }

    /// Says that this node waits for the work `unit` counts as its own, or answers `None` when the
    /// unit counts none.
    ///
    /// A message parked on `REQUIRED WAIT` is no such work: a unit that ends hands it over.
    pub(in crate::runtime) fn wait_for_counted_work(
        &self,
        unit: &DomainNodeUnitRef,
    ) -> Option<BusyEnd<'_>> {
        let counts_work = match self.inner.node_quiesce_counters.get(unit) {
            // The unit counts a batch among its work before the batch leaves the unread ones, so
            // reading them in this order misses none.
            Some(counters) => counters.has_unread_batches() || counters.admitted_work() > 0,
            None => false,
        };
        let holds_messages = match self.inner.emitter_buffers.get(unit) {
            Some(messages) => messages.held() > 0,
            None => false,
        };
        if !counts_work && !holds_messages {
            return None;
        }
        Some(self.wait_for_busy_end(&unit.entity.domain))
    }

    /// Resolves once this node waits for the end of something in `domain` that has work in hand.
    pub(in crate::runtime) async fn installation_waits_for_work(&self, domain: &DomainName) {
        let mut ends = self.inner.busy_ends.subscribe();
        let waits = ends
            .wait_for(|ends| ends.by_domain.contains_key(domain))
            .await;
        drop(waits.assured("the runtime that owns the sender outlives this borrow of it"));
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "installation_wait_shuttle_tests.rs"]
mod shuttle_tests;
#[cfg(test)]
#[path = "installation_wait_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
