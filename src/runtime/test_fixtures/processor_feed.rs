//! A relay that a processor unit under test reads, with a producer on the unit's node.
//!
//! Layer: test harness.
//!
//! - **Owns.** The relay of one input, the registration of the unit that reads it, and the way a
//!   producer on the same node puts a batch into it.
//! - **Depends on.** Production relays and their readers, the branch partition a test installed, and
//!   the runtime's other fixtures.
//! - **Must not know.** What the unit or its branches do with a batch, which their own tests assert.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::runtime::relay_branch_readers::RelayBranchReaders;

/// One input relay of a processor unit.
#[derive(Clone)]
pub(in crate::runtime) struct ProcessorFeed {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    services: Arc<RelayBoundaryServices>,
}

impl ProcessorFeed {
    /// An unparametrized relay with `places` places.
    pub(in crate::runtime) fn unparametrized(
        runtime: &Runtime,
        domain: &DomainName,
        relay: &RelayName,
        places: usize,
    ) -> Self {
        let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(places));
        Self::over(runtime, domain, relay, test_services_of(fanout))
    }

    /// A relay with `places` places for every branch of `by_tenant`, whose one partition the test
    /// has installed in `runtime`.
    pub(in crate::runtime) fn of_tenants(
        runtime: &Runtime,
        domain: &DomainName,
        relay: &RelayName,
        places: usize,
    ) -> Self {
        Self::divided(runtime, domain, relay, places, RelayPartitioning::Whole)
    }

    /// The same for a `by_tenant` that `partitioning` divides, when the test has installed the
    /// partitions its keys lie in.
    pub(in crate::runtime) fn divided(
        runtime: &Runtime,
        domain: &DomainName,
        relay: &RelayName,
        places: usize,
        partitioning: RelayPartitioning,
    ) -> Self {
        let parametrizer = named::<ParametrizerName>("by_tenant");
        Self::parametrized(runtime, domain, &parametrizer, relay, places, partitioning)
    }

    /// A relay with `places` places for every branch of `parametrizer`, which `partitioning`
    /// divides.
    pub(in crate::runtime) fn parametrized(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        relay: &RelayName,
        places: usize,
        partitioning: RelayPartitioning,
    ) -> Self {
        let fanout = RelayBoundaryFanout::parametrized_with_capacity(
            runtime,
            domain,
            parametrizer,
            relay,
            nonzero_capacity(places),
        );
        Self::over(
            runtime,
            domain,
            relay,
            test_partitioned_services_of(fanout, partitioning),
        )
    }

    fn over(
        runtime: &Runtime,
        domain: &DomainName,
        relay: &RelayName,
        services: Arc<RelayBoundaryServices>,
    ) -> Self {
        Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            relay: relay.clone(),
            services,
        }
    }

    /// Has the node run the relay, so a hold or a drain on the node finds it by its name.
    pub(in crate::runtime) fn run_on_node(&self) {
        self.runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(self.domain.clone(), ModelKind::Relay, self.relay.clone()),
            self.services.fanout.clone(),
        );
    }

    /// Registers the unit `owner` as an attached reader of the relay whose branches read for
    /// themselves, and returns the input to start the unit with.
    pub(in crate::runtime) fn input(&self, owner: &NodeUnitRef) -> (RelayName, RelayBranchReaders) {
        let readers = self.services.fanout.register_branch_readers(
            &owner.node,
            AckMode::Attached,
            owner.unit,
        );
        (self.relay.clone(), readers)
    }

    /// Puts `batch` into the relay, waiting while its branch has no place left there. The producer
    /// is done with the batch then, so its source hears from whoever reads it.
    pub(in crate::runtime) async fn publish(&self, batch: RelayRecordBatch) {
        self.runtime
            .ingest_stream_boundary_message(&self.domain, &self.relay, &self.services, &batch)
            .await
            .assured("the unit under test reads the relay");
        batch.ack_success();
    }

    /// The batches in the relay that nobody has taken.
    pub(in crate::runtime) fn unread(&self) -> usize {
        self.services.shared().unread().read()
    }

    /// Waits until somebody has taken every batch in the relay.
    pub(in crate::runtime) async fn until_taken(&self) {
        let observer = self.services.shared().unread().observe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = observer.signal().notified();
            observer.synchronize();
            if self.unread() == 0 {
                return;
            }
            changed.await;
        }
    }
}
