//! The real-process control that holds a server's first registry view build between two domains,
//! so a recovery scenario can kill the process there.
//!
//! Layer: edges.
//! - **Owns.** Reading the process's private hold trigger once at startup, arming the fault
//!   harness's registry view build hold with it, and the task that reports in the process log that
//!   the build reached the hold.
//! - **Depends on.** The testing process's environment, the fault harness and the node's shutdown
//!   signal.
//! - **Must not know.** How a registry view is built or published, or what the scenario does with
//!   the held process.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "controls real test processes")
)]

use std::path::PathBuf;

use meticulous::ResultExt as _;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    sync::CancellationToken,
    task::{self, JoinHandle},
};

use crate::fault_injection::FaultInjection;

/// Names the process's private trigger file. A scenario that writes the file before the process
/// starts holds that start's first registry view build.
const TRIGGER: &str = "NERVIX_TEST_REGISTRY_VIEW_BUILD_HOLD";

/// Arms the hold when the scenario asked for one, and returns the task that reports in the process
/// log once the build reaches it, or ends when the node shuts down first.
pub(super) fn spawn_if_asked(
    faults: &FaultInjection,
    node: &ClusterNodeName,
    shutdown: &CancellationToken,
) -> Option<JoinHandle<()>> {
    let hold = RegistryViewHold::arm_if_asked(faults, node)?;
    let shutdown = shutdown.clone();
    Some(task::spawn(async move {
        nervix_primitives::select! {
            biased;
            () = shutdown.cancelled() => {},
            () = hold.report_when_reached() => {},
        }
    }))
}

/// The hold this process armed because its scenario asked for one.
struct RegistryViewHold {
    faults: FaultInjection,
    node: ClusterNodeName,
}

impl RegistryViewHold {
    /// Arms the hold when the trigger file exists, and uses the file up, so the next start of the
    /// same node builds its view unheld.
    fn arm_if_asked(faults: &FaultInjection, node: &ClusterNodeName) -> Option<Self> {
        let location = std::env::var_os(TRIGGER)?;
        let trigger = PathBuf::from(location);
        if !trigger.is_file() {
            return None;
        }
        std::fs::remove_file(trigger).assured("the test's registry view build hold is used once");
        faults.pause_registry_view_build_on(node.clone());
        Some(Self {
            faults: faults.clone(),
            node: node.clone(),
        })
    }

    /// Reports in the process log once the build reaches the hold, which is where the scenario
    /// kills the process.
    async fn report_when_reached(self) {
        self.faults
            .wait_for_registry_view_build_pause(&self.node)
            .await;
        tracing::info!(
            node = %self.node,
            "the test holds the registry view build of this node between two domains"
        );
    }
}
