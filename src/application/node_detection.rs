//! What a node detects about itself at startup, as its composition root chooses: this host's own
//! facts, or properties the root supplies in their place.
//!
//! Layer: edges.
//!
//! - **Owns.** The detection input of the composition root, and running the host's probes as
//!   plain blocking calls within the node detection timeout, recording every probe that fails or does not
//!   answer in time as undetected with its reason. Detection never refuses the start.
//! - **Depends on.** The capacity module's hardware probes, the inferencer's ONNX Runtime probe,
//!   the bounded executor and the vocabulary's property types.
//! - **Must not know.** Consensus, how the record is published, or what placement does with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::time::Duration;

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_execution::{Executor, MemoryClass};
use nervix_models::{
    Detected, GpuInventory, NodeProperties, OnnxRuntimeDetection, PropertyText, UndetectedReason,
};
use thiserror::Error;
use tracing::info;

use super::startup::STORAGE_JOB_RESERVATION_BYTES;

/// Where a node's properties come from.
#[derive(Debug, Clone, Default)]
pub enum NodeDetection {
    /// Detect every property from this host and this process.
    #[default]
    Host,
    /// These properties, which the composition root supplies in place of detection, as a test
    /// harness supplies a double.
    Supplied(NodeProperties),
}

/// Why a host probe answered nothing.
#[derive(Debug, Error)]
enum ProbeError {
    #[error("the node's bounded execution did not run the {probe} probe")]
    Execution { probe: &'static str },
}

impl NodeDetection {
    /// The node's properties: the supplied ones, or what this host's probes report within
    /// `timeout`.
    pub(in crate::application) async fn detect(
        &self,
        executor: &Executor,
        timeout: Duration,
    ) -> NodeProperties {
        match self {
            Self::Supplied(properties) => properties.clone(),
            Self::Host => HostDetection::run(executor, timeout).await,
        }
    }
}

/// The host's probes, run side by side so a slow one delays none of the others.
struct HostDetection;

impl HostDetection {
    async fn run(executor: &Executor, timeout: Duration) -> NodeProperties {
        let cpu_model = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                timeout,
                Self::probe(executor, "CPU model", crate::capacity::detect_cpu_model),
            )
        );
        let gpus = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                timeout,
                Self::probe(executor, "GPU", crate::capacity::detect_gpus),
            )
        );
        let onnx = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(timeout, crate::runtime::probe_onnx_runtime(executor))
        );
        let (cpu_model, gpus, onnx) = futures_util::future::join3(cpu_model, gpus, onnx).await;
        let cpu_model = match cpu_model {
            Ok(Ok(cpu_model)) => cpu_model,
            Ok(Err(error)) => {
                info!(error = %format_args!("{error:#}"), "the CPU model was not detected");
                Detected::Undetected(UndetectedReason::DetectionFailed)
            }
            Err(_) => Detected::Undetected(UndetectedReason::DeadlineExpired),
        };
        let gpus = match gpus {
            Ok(Ok(gpus)) => gpus,
            Ok(Err(error)) => {
                info!(error = %format_args!("{error:#}"), "the GPUs were not detected");
                GpuInventory::Undetected(UndetectedReason::DetectionFailed)
            }
            Err(_) => GpuInventory::Undetected(UndetectedReason::DeadlineExpired),
        };
        let onnx = match onnx {
            Ok(Ok(onnx)) => onnx,
            Ok(Err(error)) => {
                info!(error = %format_args!("{error:#}"), "the ONNX Runtime was not detected");
                OnnxRuntimeDetection::Undetected(UndetectedReason::DetectionFailed)
            }
            Err(_) => OnnxRuntimeDetection::Undetected(UndetectedReason::DeadlineExpired),
        };
        NodeProperties {
            architecture: PropertyText::new(std::env::consts::ARCH)
                .assured("a target architecture's name is short printable text"),
            cpu_model,
            gpus,
            onnx,
        }
    }

    /// Runs one synchronous probe as a plain blocking call: it uses little CPU and may never
    /// return, so it holds no permit other work needs. Its libraries allocate what they need
    /// themselves, so the charge only admits the probe, as a small startup job's does.
    async fn probe<T: Send + 'static>(
        executor: &Executor,
        probe: &'static str,
        detect: fn() -> T,
    ) -> Result<T, Report<ProbeError>> {
        let reservation = executor
            .reserve(MemoryClass::Bulk, STORAGE_JOB_RESERVATION_BYTES)
            .await
            .change_context(ProbeError::Execution { probe })?;
        executor
            .run_blocking(reservation, move |_, _| detect())
            .await
            .change_context(ProbeError::Execution { probe })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::{Future as _, poll_fn},
        task::Poll,
    };

    use super::*;
    use crate::runtime::single_worker_executor;

    fn supplied() -> NodeProperties {
        NodeProperties {
            architecture: PropertyText::new("aarch64").assured("short printable text"),
            cpu_model: Detected::Undetected(UndetectedReason::NotReported),
            gpus: GpuInventory::Undetected(UndetectedReason::DriverUnavailable),
            onnx: OnnxRuntimeDetection::Undetected(UndetectedReason::LibraryUnavailable),
        }
    }

    /// Every byte of `executor`'s bulk memory, held until the returned charge drops, so every
    /// probe waits for the room its admission takes.
    fn held_bulk_memory(executor: &Executor) -> nervix_execution::Reservation {
        let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
        executor
            .try_reserve(MemoryClass::Bulk, capacity)
            .expect("an idle class admits its whole capacity")
    }

    #[nervix_primitives::test]
    async fn supplied_properties_are_the_node_s_without_probing_the_host() {
        let executor = single_worker_executor();
        let properties = NodeDetection::Supplied(supplied())
            .detect(&executor, Duration::from_millis(1))
            .await;
        assert_eq!(properties, supplied());
        assert_eq!(executor.snapshot().bulk_memory.granted, 0);
    }

    #[nervix_primitives::test]
    async fn probes_that_do_not_answer_in_time_are_undetected_and_the_start_goes_on() {
        let executor = Executor::default();
        let held = held_bulk_memory(&executor);
        let properties = NodeDetection::Host
            .detect(&executor, Duration::from_millis(50))
            .await;
        assert_eq!(
            properties.cpu_model,
            Detected::Undetected(UndetectedReason::DeadlineExpired)
        );
        assert_eq!(
            properties.gpus,
            GpuInventory::Undetected(UndetectedReason::DeadlineExpired)
        );
        assert_eq!(
            properties.onnx,
            OnnxRuntimeDetection::Undetected(UndetectedReason::DeadlineExpired)
        );
        assert_eq!(properties.architecture.as_str(), std::env::consts::ARCH);
        assert!(!properties.cuda_available());
        // A probe whose caller stopped waiting stops waiting for its admission without running.
        drop(held);
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
    }

    /// A probe is a planned step of the node's start, so a full bulk class holds it back rather
    /// than refusing it, and it runs once the room frees, within the detection timeout.
    #[nervix_primitives::test]
    async fn probes_the_bulk_class_cannot_admit_now_wait_for_room_and_run() {
        let executor = Executor::default();
        let held = held_bulk_memory(&executor);
        let mut detection =
            Box::pin(NodeDetection::Host.detect(&executor, Duration::from_secs(60)));
        let first_poll = poll_fn(|context| Poll::Ready(detection.as_mut().poll(context))).await;
        assert!(
            first_poll.is_pending(),
            "a full bulk class holds the probes back"
        );
        drop(held);
        let properties = detection.await;
        for (probe, failed, expired) in [
            (
                "CPU model",
                properties.cpu_model == Detected::Undetected(UndetectedReason::DetectionFailed),
                properties.cpu_model == Detected::Undetected(UndetectedReason::DeadlineExpired),
            ),
            (
                "GPU",
                properties.gpus == GpuInventory::Undetected(UndetectedReason::DetectionFailed),
                properties.gpus == GpuInventory::Undetected(UndetectedReason::DeadlineExpired),
            ),
            (
                "ONNX Runtime",
                properties.onnx
                    == OnnxRuntimeDetection::Undetected(UndetectedReason::DetectionFailed),
                properties.onnx
                    == OnnxRuntimeDetection::Undetected(UndetectedReason::DeadlineExpired),
            ),
        ] {
            assert!(
                !failed && !expired,
                "the {probe} probe runs once the room frees: {properties:?}"
            );
        }
    }
}
