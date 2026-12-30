//! Compiler fixture outside the product layer order.
//! Owns: paired examples distinguished by their resolved APIs.
//! Depends on: ordinary collections, I/O and the selected primitive boundary.
//! Must not know: the implementation of the detector or its policy classifications.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "compiler calibration remains outside product execution"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "compiler API calibration invokes these examples during installation"
    )
)]

use std::{
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
    ops::Deref,
};

/// The derive whose generated discriminant constants the hidden-tunable rule leaves to it.
pub use bytecheck;
pub use error_stack;
pub use futures_core;
/// A future's panic adapter, which the panic boundary rule refuses outside a declared boundary.
pub use futures_util;
use indexmap::IndexMap;
pub use meticulous;
/// The policy APIs whose numeric arguments the hidden-tunable rule recognizes.
pub use nervix_primitives::sync::{Semaphore, mpsc, watch};
pub use nervix_primitives::{
    declare_timer, expect_lint, select,
    sync::{
        Arc as SharedValue, TryAcquireError as PermitRefusal,
        atomic::{AtomicU64 as Counter, Ordering as MemoryOrdering},
        blocking::RwLock as StateLock,
        mpsc::error::SendError as UnsentValue,
    },
    time,
};
pub use nervix_recovery;
use nervix_recovery::Discarded as _;
pub use thiserror;
/// A task's join error, whose panic accessors the panic boundary rule refuses outside the join.
pub use tokio;
pub use tracing;
pub use web_sys;

#[derive(Debug, thiserror::Error)]
#[error("the fixture operation failed")]
pub struct FixtureFailure;

#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BranchKey(pub u32);
pub struct BranchTask(pub u32);
pub struct BranchIncarnation(pub u64);
/// A branch key as the bytes a partition's table sorts it by.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
pub struct BranchSortKey(pub Vec<u8>);
pub struct BranchSnapshot {
    pub incarnation: u64,
}
pub struct PayloadRow(pub Vec<u8>);
/// A reference to a payload a store holds, as a record carries it in place of the payload.
pub struct StoredPayload(pub u64);

use nervix_primitives::{
    collections::DashMap,
    sync::{
        Arc,
        blocking::{Mutex, MutexGuard, RwLock},
    },
};

pub fn owned_collections(
    hash: &mut HashMap<u32, u32>,
    tree: &mut BTreeMap<u32, u32>,
    index: &mut IndexMap<u32, u32>,
    json: &mut serde_json::Map<String, serde_json::Value>,
) {
    hash.entry(1).or_insert(2);
    tree.entry(1).or_insert(2);
    index.entry(1).or_insert(2);
    json.entry("key").or_insert(serde_json::Value::Null);
}

pub fn io_operations(reader: &mut impl Read, writer: &mut impl Write) -> std::io::Result<()> {
    let mut bytes = [0; 4];
    reader.read(&mut bytes)?;
    writer.write(&bytes)?;
    Ok(())
}

/// Ordinary methods are selected using their real receiver type.
///
/// ```
/// let mut collection = nervix_lint_fixtures::CustomCollection;
/// collection.entry(1);
/// ```
///
/// ```compile_fail
/// let mut collection = 1_u32;
/// collection.entry(1);
/// ```
pub struct CustomCollection;

impl CustomCollection {
    pub fn entry(&mut self, _key: u32) {}
    pub fn read(&self) {}
    pub fn write(&mut self) {}
    pub fn lock(&self) {}
}

pub fn custom_methods(collection: &mut CustomCollection) {
    collection.entry(1);
    collection.read();
    collection.write();
    collection.lock();
}

pub fn locked_collection(shared: &Mutex<HashMap<u32, u32>>) {
    let mut guard = shared.lock();
    guard.entry(1).or_insert(2);
}

pub type MapAlias = DashMap<u32, u32>;

pub struct MapWrapper(pub MapAlias);

impl Deref for MapWrapper {
    type Target = MapAlias;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub fn shared_map_operations(map: &MapAlias) {
    drop(map.get(&1));
    drop(map.get_mut(&1));
    map.contains_key(&1);
    drop(map.entry(1));
    map.insert(1, 2);
    map.remove(&1);
    drop(map.iter());
    drop(map.iter_mut());
    drop(map.try_get(&1));
    drop(map.try_get_mut(&1));
    drop(map.try_entry(1));
}

pub fn borrowed_iteration(map: &MapAlias) {
    drop(map.into_iter());
}

#[cfg(not(feature = "shuttle"))]
pub fn owned_iteration(map: MapAlias) {
    drop(map.into_iter());
}

#[cfg(not(feature = "shuttle"))]
pub fn reserve_shared_map(map: &mut MapAlias) {
    map.try_reserve(1).discarded(
        "the compiler fixture observes the reservation API without deciding its runtime outcome",
    );
}

include!(concat!(env!("OUT_DIR"), "/acquisition.rs"));

pub fn aliases_ufcs_and_deref(map: &Arc<MapWrapper>) {
    #[cfg(not(feature = "shuttle"))]
    drop(MapAlias::get(map, &1));
    // Shuttle's primitive adapter exposes borrowed operations through Deref; associated
    // functions on that adapter do not inherit the backend's methods.
    #[cfg(feature = "shuttle")]
    drop((**map).get(&1));
    drop(map.get(&1));
}

pub struct LockWrapper(Mutex<u32>);

impl LockWrapper {
    pub fn access(&self) -> MutexGuard<'_, u32> {
        self.0.lock()
    }
}

pub fn locking_helper(wrapper: &LockWrapper) {
    drop(wrapper.access());
}

pub fn callbacks_and_expansion(map: &MapAlias) {
    let callback = || drop(map.get(&1));
    callback();
    nervix_lint_fixture_macros::pass_authored_tokens! { drop(map.get(&2)); }
}

pub fn read_write_lock(lock: &RwLock<u32>) {
    drop(RwLock::read(lock));
    drop(lock.write());
    drop(lock.try_read());
    drop(lock.try_write());
}

pub async fn asynchronous_lock(lock: &nervix_primitives::sync::Mutex<u32>) {
    drop(lock.lock().await);
    lock.try_lock().discarded(
        "the compiler fixture observes the try-lock API without deciding its runtime outcome",
    );
}
pub mod branch_ownership {
    use std::collections::BTreeMap;

    use crate::{BranchKey, BranchSortKey, BranchTask};

    pub struct ParametrizerPartition {
        pub registry: BTreeMap<BranchKey, BranchTask>,
    }

    /// One table's branches, found by their keys and kept in the order of them.
    pub struct LinkedBranches {
        pub entries: BTreeMap<BranchKey, u32>,
        pub sorted: BTreeMap<BranchSortKey, BranchKey>,
    }

    pub struct BranchTable {
        pub branches: LinkedBranches,
    }

    pub struct BranchTableView {
        pub branches: LinkedBranches,
    }

    #[derive(Eq, Ord, PartialEq, PartialOrd)]
    pub struct GraphNode(pub u32);
    /// One graph node's part of a branch.
    pub struct NodePart(pub u32);

    /// The parts of one branch, which only its graph nodes key.
    pub struct HeldParts {
        pub by_node: BTreeMap<GraphNode, NodePart>,
    }
}

/// The shape of the vocabulary's setting declarations: a definition owns its one default, and a
/// group of settings takes its defaults from them.
pub mod settings {
    pub trait SettingDefinition {
        type Value;
        fn default_value() -> Self::Value;
    }

    pub struct Setting<D: SettingDefinition> {
        pub value: D::Value,
    }

    impl<D: SettingDefinition> Setting<D> {
        pub fn new(value: D::Value) -> Self {
            Self { value }
        }

        pub fn resolve() -> Self {
            Self {
                value: D::default_value(),
            }
        }
    }
}
