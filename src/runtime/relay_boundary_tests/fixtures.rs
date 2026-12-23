//! One relay a test sends into, and what it sends.
//!
//! Layer: test harness.
//! - **Owns.** A relay on a runtime of its own, and the ways a producer's batch and a routed batch
//!   enter it.
//! - **Depends on.** The relay boundary harness and its production owners.
//! - **Must not know.** Production control-plane orchestration or external connectors.

use std::num::NonZeroU16;

use nervix_interconnect::RoutedReader;
use nervix_models::ResolvedParametrizerPartitions;
use nervix_relay_channel::PlacesUsage;

use super::*;
use crate::runtime::{
    relay_readers::KeptReaders,
    relay_sending::{NotEntered, Reached},
};

/// A relay on a runtime of its own, which no other node reads.
pub(in crate::runtime::relay_boundary) struct RelayUnderTest {
    pub(in crate::runtime::relay_boundary) runtime: Runtime,
    pub(in crate::runtime::relay_boundary) domain: DomainName,
    pub(in crate::runtime::relay_boundary) relay: RelayName,
    pub(in crate::runtime::relay_boundary) services: Arc<RelayBoundaryServices>,
}

impl RelayUnderTest {
    /// An unparametrized relay.
    pub(in crate::runtime::relay_boundary) fn with_places(places: NonZeroUsize) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        Self {
            runtime,
            domain,
            relay: named("orders"),
            services: test_services_of(RelayBoundaryFanout::unparametrized_with_capacity(places)),
        }
    }

    /// A relay parametrized by tenant and divided into `partitions`, with one place for the branch
    /// of each of `tenants`.
    pub(in crate::runtime::relay_boundary) fn of_tenants(
        partitions: NonZeroU16,
        tenants: &[&str],
    ) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let parametrizer = named("by_tenant");
        let relay = named("orders");
        let partitioning =
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(partitions));
        for unit in partitioning.units() {
            let mut branches = Vec::new();
            for tenant in tenants {
                let key = string_branch_key("tenant", tenant);
                let holder = partitioning
                    .unit_of(&key)
                    .expect("a resolved partitioning places every key");
                if holder == unit {
                    branches.push((key.expect("one string field forms a key"), 1));
                }
            }
            runtime.install_test_branch_partition(
                &domain,
                &parametrizer,
                unit,
                named("node-1"),
                branches,
            );
        }
        let fanout = RelayBoundaryFanout::parametrized_with_capacity(
            &runtime,
            &domain,
            &parametrizer,
            &relay,
            NonZeroUsize::MIN,
        );
        Self {
            runtime,
            domain,
            relay,
            services: test_partitioned_services_of(fanout, partitioning),
        }
    }

    /// Registers the graph node `name` as a reader of the relay.
    pub(in crate::runtime::relay_boundary) fn reader(
        &self,
        name: &str,
        mode: AckMode,
    ) -> RelayRuntimeFanIn {
        self.services
            .fanout
            .register_reader(&test_reader(name), mode)
    }

    /// Registers the graph node `name` as a reader of one partition of the relay.
    pub(in crate::runtime::relay_boundary) fn unit_reader(
        &self,
        name: &str,
        mode: AckMode,
        unit: Unit,
    ) -> RelayRuntimeFanIn {
        self.services
            .fanout
            .register_unit_reader(&test_reader(name), mode, unit)
    }

    /// Holds the registration of every reader the relay has now, as a swap does from before it stops
    /// the first of them until their successors read.
    pub(in crate::runtime::relay_boundary) fn kept_readers(&self) -> KeptReaders {
        let mut kept = KeptReaders::default();
        self.services.fanout.keep_readers(&mut kept);
        kept
    }

    /// Sends `batch` as a producer on this node does. The batch's own share stays the caller's.
    pub(in crate::runtime::relay_boundary) async fn send(
        &self,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        self.runtime
            .ingest_stream_boundary_message(&self.domain, &self.relay, &self.services, batch)
            .await
    }

    /// Hands `batch` to `readers`, as a batch that the relay's owner on another node routed to them
    /// here.
    pub(in crate::runtime::relay_boundary) async fn route(
        &self,
        batch: &RelayRecordBatch,
        readers: &[RoutedReader],
    ) -> Result<Reached, NotEntered> {
        RoutedTestBatch {
            runtime: &self.runtime,
            domain: &self.domain,
            relay: &self.relay,
            services: &self.services,
            batch,
            readers,
        }
        .enter()
        .await
    }

    /// Closes the relay's gates as `hold` does, once every sender that passed them is through.
    pub(in crate::runtime::relay_boundary) async fn held(
        &self,
        hold: RelayHold,
    ) -> Vec<RelayDispatchGateLease> {
        self.held_in(None, hold).await
    }

    /// As [`Self::held`], for one partition of the relay, or for all of it without one.
    pub(in crate::runtime::relay_boundary) async fn held_in(
        &self,
        unit: Option<Unit>,
        hold: RelayHold,
    ) -> Vec<RelayDispatchGateLease> {
        let mut leases = self.services.fanout.engage_hold(
            unit,
            hold,
            Instant::now() + Duration::from_secs(60),
            "a change holds the relay",
        );
        for lease in &mut leases {
            assert!(lease.wait_quiescent().await);
        }
        leases
    }

    /// How the places of an unparametrized relay's one part are used now.
    pub(in crate::runtime::relay_boundary) fn places(&self) -> PlacesUsage {
        self.services
            .bind_part(&None, None)
            .expect("an unparametrized relay has one part for every batch")
            .part()
            .usage()
    }
}

/// The reader `name`, as a routed batch names it.
pub(in crate::runtime::relay_boundary) fn routed_to(name: &str, mode: AckMode) -> RoutedReader {
    RoutedReader {
        node: test_reader(name),
        mode,
    }
}
