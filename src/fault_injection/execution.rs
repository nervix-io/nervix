//! The executor each node registers with the fault harness, and the permits and memory a scenario
//! takes from it.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Each node's registered executor, the CPU semaphore permits a scenario holds and the
//!   memory it holds.
//! - **Depends on.** The bounded executor's admission and snapshot API, typed node names, and the
//!   primitive boundary's tasks, atomics and blocking channels.
//! - **Must not know.** Which product work runs on the executor, how a node sizes its permits, or
//!   connector and runtime behavior.

use ahash::HashMap;
use meticulous::ResultExt as _;
use nervix_execution::{Charge, CpuSemaphore, Executor, MemoryClass, Reservation};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    blocking::Mutex,
};
use nervix_recovery::Discarded as _;

use super::FaultInjection;

/// One permit a scenario holds. Its job runs until the sender is dropped, which is how
/// the scenario releases it; nothing is ever sent.
#[derive(Debug)]
struct HeldWorker {
    semaphore: CpuSemaphore,
    _release: nervix_primitives::sync::blocking::mpsc::Sender<()>,
}

#[derive(Debug)]
pub(super) struct NodeExecution {
    executor: Executor,
    /// Occupying jobs outlive the map guard while they run, so their release senders are shared.
    holders: Arc<Mutex<Vec<HeldWorker>>>,
    /// The memory a scenario holds on the node, keyed by its kind of reservation.
    held_memory: HashMap<Charge, Reservation>,
}

impl FaultInjection {
    /// The registered node executor, for a scenario that holds its real admission capacity.
    pub fn executor_on(&self, node_id: &ClusterNodeName) -> Executor {
        let Some(node) = self.inner.executions.get(node_id) else {
            panic!("node '{node_id}' has not registered its executor");
        };
        node.executor.clone()
    }

    /// Record the executor whose permits and memory a scenario may hold.
    pub(crate) fn register_executor(&self, node_id: ClusterNodeName, executor: Executor) {
        self.inner.executions.insert(
            node_id,
            NodeExecution {
                executor,
                holders: Arc::default(),
                held_memory: HashMap::default(),
            },
        );
    }

    /// Release the handles a test keeps outside a simulated host when it discards that host.
    #[cfg(feature = "turmoil")]
    pub fn unregister_simulated_host(&self, node_id: &ClusterNodeName) {
        self.unregister_consensus(node_id);
        drop(self.inner.executions.remove(node_id));
    }

    /// Hold every permit of `semaphore` on `node_id` and return once every occupying job is
    /// running.
    pub async fn occupy_semaphore(&self, node_id: &ClusterNodeName, semaphore: CpuSemaphore) {
        let node = match self.inner.executions.get(node_id) {
            Some(node) => node,
            None => panic!("node '{node_id}' has not registered its executor"),
        };
        let executor = node.executor.clone();
        let holders = node.holders.clone();
        drop(node);
        let snapshot = executor.snapshot();
        let places = snapshot.semaphore(semaphore).permits;
        let started = Arc::new(AtomicUsize::new(0));
        for _ in 0..places {
            let reservation = executor
                .try_reserve(MemoryClass::Commands, 0)
                .unwrap_or_else(|error| panic!("the executor must accept a zero charge: {error}"));
            let (holder, held) = nervix_primitives::sync::blocking::mpsc::channel();
            holders.lock().push(HeldWorker {
                semaphore,
                _release: holder,
            });
            let executor = executor.clone();
            let started = started.clone();
            nervix_primitives::task::spawn(async move {
                let job =
                    move |_charge: Reservation, _cancellation: &nervix_execution::Cancellation| {
                        started.fetch_add(1, Ordering::AcqRel);
                        // Park until the scenario drops the holder so occupancy consumes no CPU.
                        // Nothing is ever sent, so the disconnect is the wake-up rather than a
                        // failure.
                        held.recv().discarded(
                            "dropping the holder is how the scenario releases this place",
                        );
                    };
                let ran = executor.run_behind(semaphore, reservation, job).await;
                ran.discarded(
                    "this job exists to hold a place until the scenario releases it; its outcome \
                     is not what the scenario reads",
                );
            });
        }
        while started.load(Ordering::Acquire) < places {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    }

    /// Release every permit a scenario held on `node_id`, of every semaphore. The jobs waiting for them then take the freed places in the order they asked.
    pub fn release_execution(&self, node_id: &ClusterNodeName) {
        let node = match self.inner.executions.get(node_id) {
            Some(node) => node,
            None => panic!("node '{node_id}' has not registered its executor"),
        };
        node.holders.lock().clear();
    }

    /// Release the permits of `semaphore` a scenario occupied on `node_id`, keeping its other
    /// holds. The jobs waiting for them then take the freed permits in the order they asked.
    pub fn release_semaphore(&self, node_id: &ClusterNodeName, semaphore: CpuSemaphore) {
        let node = match self.inner.executions.get(node_id) {
            Some(node) => node,
            None => panic!("node '{node_id}' has not registered its executor"),
        };
        node.holders
            .lock()
            .retain(|held| held.semaphore != semaphore);
    }

    /// Release every permit a scenario held on any node, of every semaphore, and all the memory it
    /// held there. Scenario cleanup calls this before it stops
    /// nodes, so a step that failed while a place was held never leaves a node's work parked behind
    /// its shutdown.
    pub fn release_all_execution(&self) {
        for mut node in self.inner.executions.iter_mut() {
            node.holders.lock().clear();
            node.held_memory.clear();
        }
    }

    /// Hold every byte of `node_id`'s memory of `class` but `room`, so that a charge needing more
    /// room than that waits until the scenario releases the hold. A node that already holds memory
    /// of the class for the scenario adds what is free beyond `room` to its hold.
    pub fn hold_memory_leaving_room_on(
        &self,
        node_id: &ClusterNodeName,
        charge: impl Into<Charge>,
        room: u64,
    ) {
        let Some(mut node) = self.inner.executions.get_mut(node_id) else {
            panic!("node '{node_id}' has not registered its executor");
        };
        let executor = node.executor.clone();
        let charge = charge.into();
        for _ in 0..1024 {
            let free = match charge {
                Charge::Class(class) => executor.memory(class).available_bytes(),
                Charge::Data(kind) => executor.data_memory().available_bytes(kind),
            };
            let Some(excess) = free.checked_sub(room) else {
                panic!(
                    "{} memory on '{node_id}' has {free} bytes free, fewer than the {room} the \
                     scenario leaves",
                    charge.as_str()
                );
            };
            if excess == 0 {
                return;
            }
            // Other work of the class can take memory between the read and the charge, so a charge
            // the class refuses reads what is free again.
            let Ok(taken) = executor.try_reserve(charge, excess) else {
                continue;
            };
            let held = match node.held_memory.remove(&charge) {
                Some(held) => held
                    .merge(taken)
                    .assured("both charges come from the same class of the same node"),
                None => taken,
            };
            node.held_memory.insert(charge, held);
        }
        panic!("the workload kept changing the room available for {charge:?} on '{node_id}'");
    }

    /// Return all the memory of `class` a scenario held on `node_id`.
    pub fn release_memory_on(&self, node_id: &ClusterNodeName, charge: impl Into<Charge>) {
        let Some(mut node) = self.inner.executions.get_mut(node_id) else {
            panic!("node '{node_id}' has not registered its executor");
        };
        node.held_memory.remove(&charge.into());
    }

    /// How many bytes of `node_id`'s memory of `class` the scenario holds.
    pub fn held_memory_on(&self, node_id: &ClusterNodeName, charge: impl Into<Charge>) -> u64 {
        let Some(node) = self.inner.executions.get(node_id) else {
            panic!("node '{node_id}' has not registered its executor");
        };
        match node.held_memory.get(&charge.into()) {
            Some(held) => held.bytes(),
            None => 0,
        }
    }
}
