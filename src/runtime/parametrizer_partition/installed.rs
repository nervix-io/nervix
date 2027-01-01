//! The partition services installed on this node, published for whoever looks for a partition.
//!
//! Layer: data plane.
//!
//! - **Owns.** The immutable table of the installed services, replaced whole when an installation, a
//!   rollback or a teardown changes it.
//! - **Depends on.** The services' handles and the keys they are installed under.
//! - **Must not know.** Branches, what a service decides, or when a schedule installs one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "publishes the installed partitions to the data plane"
    )
)]

use std::hash::Hash;

use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};

use super::*;

type Services<K> =
    GenericHashMap<K, Arc<ParametrizerPartitionService>, ahash::RandomState, DefaultSharedPtr>;

/// The partition services installed on this node under one kind of key.
///
/// An entry point looks for its key's partition with every batch, and so does a batch that arrives
/// from another node. They load the published table and wait for nobody. Only an installation, a
/// rollback or a teardown changes the table.
pub(in crate::runtime) struct InstalledPartitions<K> {
    published: ArcSwap<Services<K>>,
}

impl<K: Clone + Eq + Hash> Default for InstalledPartitions<K> {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(Self::empty_services()),
        }
    }
}

impl<K: Clone + Eq + Hash> InstalledPartitions<K> {
    /// An empty services map. Under `shuttle` and `turmoil`, uses a fixed hash seed so every replay
    /// of a schedule visits and drops installed partition services in the exact same order.
    fn empty_services() -> Services<K> {
        #[cfg(any(feature = "shuttle", feature = "turmoil"))]
        {
            Services::with_hasher(ahash::RandomState::with_seeds(0, 0, 0, 0))
        }
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        {
            Services::default()
        }
    }
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "entry points and received batches read an immutable table of installed \
                      partitions"
        )
    )]
    pub(in crate::runtime) fn get(&self, key: &K) -> Option<Arc<ParametrizerPartitionService>> {
        self.published.load().get(key).cloned()
    }

    /// Every service that is installed now.
    pub(super) fn all(&self) -> StdArc<Services<K>> {
        self.published.load_full()
    }

    pub(super) fn insert(
        &self,
        key: K,
        service: Arc<ParametrizerPartitionService>,
    ) -> Option<Arc<ParametrizerPartitionService>> {
        let preceding = self.published.rcu(|current| {
            let mut next = (**current).clone();
            next.insert(key.clone(), service.clone());
            next
        });
        preceding.get(&key).cloned()
    }

    /// Withdraws the service installed under `key` and returns it, for the caller to end.
    pub(super) fn remove(&self, key: &K) -> Option<Arc<ParametrizerPartitionService>> {
        let preceding = self.published.rcu(|current| {
            let mut next = (**current).clone();
            next.remove(key);
            next
        });
        preceding.get(key).cloned()
    }
}
