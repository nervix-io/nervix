//! What a node detects about itself at startup, as its composition root chooses: this host's own
//! facts, or properties the root supplies in their place.
//!
//! Layer: edges.
//!
//! - **Owns.** The detection input of the composition root, and running the host's probes as
//!   plain blocking calls within the node detection timeout: a probe that fails is recorded as
//!   undetected with its reason, and the probes that have not answered by the timeout are reported
//!   instead of properties. A probe that never returns can hold a lock the whole process needs,
//!   such as the dynamic loader's while it opens a library, so its caller stops the node.
//! - **Depends on.** The capacity module's hardware probes, the inferencer's ONNX Runtime probe,
//!   the bounded executor and the vocabulary's property types.
//! - **Must not know.** Consensus, how the record is published, or what placement does with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{fmt, time::Duration};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Executor, MemoryClass};
use nervix_models::{
    Detected, GpuInventory, NodeProperties, OnnxRuntimeDetection, PropertyText, UndetectedReason,
};
use thiserror::Error;
use tracing::info;

use super::startup::STORAGE_JOB_RESERVATION_BYTES;
use crate::runtime::OnnxRuntimeProbeError;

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

/// One of the host's probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(in crate::application) enum HostProbe {
    #[strum(to_string = "CPU model")]
    CpuModel,
    #[strum(to_string = "GPU")]
    Gpu,
    #[strum(to_string = "ONNX Runtime")]
    OnnxRuntime,
}

/// The probes that had not answered when the node detection timeout passed, in probe order: at
/// least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct UnfinishedProbes {
    first: HostProbe,
    later: Vec<HostProbe>,
}

impl UnfinishedProbes {
    /// `unanswered`, or nothing when it names no probe.
    fn of(unanswered: impl IntoIterator<Item = HostProbe>) -> Option<Self> {
        let mut unanswered = unanswered.into_iter();
        let first = unanswered.next()?;
        Some(Self {
            first,
            later: unanswered.collect(),
        })
    }
}

impl fmt::Display for UnfinishedProbes {
    /// `the GPU probe`, `the GPU and ONNX Runtime probes` or `the CPU model, GPU and ONNX Runtime
    /// probes`.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "the {}", self.first)?;
        let mut later = self.later.iter().peekable();
        while let Some(probe) = later.next() {
            match later.peek() {
                Some(_) => write!(formatter, ", {probe}")?,
                None => write!(formatter, " and {probe}")?,
            }
        }
        if self.later.is_empty() {
            formatter.write_str(" probe")
        } else {
            formatter.write_str(" probes")
        }
    }
}

/// Why the host's probes gave the node no properties.
#[derive(Debug, Error)]
pub(in crate::application) enum NodeDetectionError {
    /// The probes still running when the node detection timeout passed. One that never returns
    /// may hold a lock the rest of the process needs, so the node cannot go on starting.
    #[error("{probes} did not answer")]
    Unfinished { probes: UnfinishedProbes },
}

/// Why a host probe answered nothing.
#[derive(Debug, Error)]
enum ProbeError {
    #[error("the node's bounded execution did not run the {probe} probe")]
    Execution { probe: HostProbe },
}

impl NodeDetection {
    /// The node's properties: the supplied ones, or what this host's probes report within
    /// `timeout`. A probe that fails leaves its property undetected with the reason; a probe still
    /// running when `timeout` passes leaves the node without properties.
    pub(in crate::application) async fn detect(
        &self,
        executor: &Executor,
        timeout: Duration,
    ) -> Result<NodeProperties, Report<NodeDetectionError>> {
        match self {
            Self::Supplied(properties) => Ok(properties.clone()),
            Self::Host => HostDetection::run(executor, timeout).await,
        }
    }
}

/// The host's probes, run side by side so a slow one delays none of the others.
struct HostDetection;

impl HostDetection {
    async fn run(
        executor: &Executor,
        timeout: Duration,
    ) -> Result<NodeProperties, Report<NodeDetectionError>> {
        let cpu_model = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                timeout,
                Self::probe(
                    executor,
                    HostProbe::CpuModel,
                    crate::capacity::detect_cpu_model
                ),
            )
        );
        let gpus = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                timeout,
                Self::probe(executor, HostProbe::Gpu, crate::capacity::detect_gpus),
            )
        );
        let onnx = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(timeout, crate::runtime::probe_onnx_runtime(executor))
        );
        let (cpu_model, gpus, onnx) = futures_util::future::join3(cpu_model, gpus, onnx).await;
        let answers = ProbeAnswers {
            cpu_model: cpu_model.ok(),
            gpus: gpus.ok(),
            onnx: onnx.ok(),
        };
        answers.into_properties()
    }

    /// Runs one synchronous probe as a plain blocking call: it uses little CPU and may never
    /// return, so it holds no permit other work needs. Its libraries allocate what they need
    /// themselves, so the charge only admits the probe, as a small startup job's does.
    async fn probe<T: Send + 'static>(
        executor: &Executor,
        probe: HostProbe,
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

/// What each probe had answered when the node detection timeout passed: its property or its
/// failure, or nothing while it still ran.
struct ProbeAnswers {
    cpu_model: Option<Result<Detected<PropertyText>, Report<ProbeError>>>,
    gpus: Option<Result<GpuInventory, Report<ProbeError>>>,
    onnx: Option<Result<OnnxRuntimeDetection, Report<OnnxRuntimeProbeError>>>,
}

impl ProbeAnswers {
    /// The node's properties when every probe answered, with a failed probe's property undetected,
    /// or the probes that did not answer. Nothing is logged while a probe may still run: it can hold
    /// the dynamic loader's lock, which a thread's first log line waits for.
    fn into_properties(self) -> Result<NodeProperties, Report<NodeDetectionError>> {
        match self {
            Self {
                cpu_model: Some(cpu_model),
                gpus: Some(gpus),
                onnx: Some(onnx),
            } => Ok(Self::answered(cpu_model, gpus, onnx)),
            unfinished => {
                let probes = UnfinishedProbes::of(unfinished.unanswered())
                    .verified("the arm above took the answers in which every probe answered");
                Err(Report::new(NodeDetectionError::Unfinished { probes }))
            }
        }
    }

    /// The properties of probes that all answered, logging each one that failed.
    fn answered(
        cpu_model: Result<Detected<PropertyText>, Report<ProbeError>>,
        gpus: Result<GpuInventory, Report<ProbeError>>,
        onnx: Result<OnnxRuntimeDetection, Report<OnnxRuntimeProbeError>>,
    ) -> NodeProperties {
        let cpu_model = match cpu_model {
            Ok(cpu_model) => cpu_model,
            Err(error) => {
                info!(error = %format_args!("{error:#}"), "the CPU model was not detected");
                Detected::Undetected(UndetectedReason::DetectionFailed)
            }
        };
        let gpus = match gpus {
            Ok(gpus) => gpus,
            Err(error) => {
                info!(error = %format_args!("{error:#}"), "the GPUs were not detected");
                GpuInventory::Undetected(UndetectedReason::DetectionFailed)
            }
        };
        let onnx = match onnx {
            Ok(onnx) => onnx,
            Err(error) => {
                info!(error = %format_args!("{error:#}"), "the ONNX Runtime was not detected");
                OnnxRuntimeDetection::Undetected(UndetectedReason::DetectionFailed)
            }
        };
        NodeProperties {
            architecture: PropertyText::new(std::env::consts::ARCH)
                .assured("a target architecture's name is short printable text"),
            cpu_model,
            gpus,
            onnx,
        }
    }

    /// The probes without an answer, in probe order.
    fn unanswered(&self) -> Vec<HostProbe> {
        let mut unanswered = Vec::new();
        if self.cpu_model.is_none() {
            unanswered.push(HostProbe::CpuModel);
        }
        if self.gpus.is_none() {
            unanswered.push(HostProbe::Gpu);
        }
        if self.onnx.is_none() {
            unanswered.push(HostProbe::OnnxRuntime);
        }
        unanswered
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
            .await
            .expect("supplied properties need no probe");
        assert_eq!(properties, supplied());
        assert_eq!(executor.snapshot().bulk_memory.granted, 0);
    }

    /// A probe still running when the timeout passes may hold a lock the whole process needs, so
    /// detection gives the node no properties and names every probe that had not answered.
    #[nervix_primitives::test]
    async fn probes_that_do_not_answer_in_time_are_named_and_the_node_gets_no_properties() {
        let executor = Executor::default();
        let held = held_bulk_memory(&executor);
        let refusal = NodeDetection::Host
            .detect(&executor, Duration::from_millis(50))
            .await
            .expect_err("no probe is admitted while the bulk class is full");
        let NodeDetectionError::Unfinished { probes } = refusal.current_context();
        assert_eq!(
            Some(probes.clone()),
            UnfinishedProbes::of([HostProbe::CpuModel, HostProbe::Gpu, HostProbe::OnnxRuntime])
        );
        assert_eq!(
            format!("{refusal:#}"),
            "the CPU model, GPU and ONNX Runtime probes did not answer"
        );
        // A probe whose caller stopped waiting stops waiting for its admission without running.
        drop(held);
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
    }

    /// A refusal names the probes that had not answered, in probe order, as one sentence.
    #[test]
    fn unfinished_probes_are_named_in_probe_order() {
        for (unanswered, named) in [
            (vec![HostProbe::OnnxRuntime], "the ONNX Runtime probe"),
            (vec![HostProbe::CpuModel], "the CPU model probe"),
            (
                vec![HostProbe::Gpu, HostProbe::OnnxRuntime],
                "the GPU and ONNX Runtime probes",
            ),
            (
                vec![HostProbe::CpuModel, HostProbe::Gpu, HostProbe::OnnxRuntime],
                "the CPU model, GPU and ONNX Runtime probes",
            ),
        ] {
            let probes = UnfinishedProbes::of(unanswered).expect("at least one probe is named");
            assert_eq!(probes.to_string(), named);
        }
        assert_eq!(UnfinishedProbes::of([]), None);
    }

    /// Every probe answers within the timeout: detection gives the node properties.
    #[test]
    fn answers_from_every_probe_are_the_node_s_properties() {
        let answers = ProbeAnswers {
            cpu_model: Some(Ok(Detected::Undetected(UndetectedReason::NotReported))),
            gpus: Some(Ok(GpuInventory::Undetected(
                UndetectedReason::LibraryUnavailable,
            ))),
            onnx: Some(Err(Report::new(OnnxRuntimeProbeError::Execution))),
        };
        let properties = answers
            .into_properties()
            .expect("every probe answered");
        assert_eq!(properties.architecture.as_str(), std::env::consts::ARCH);
        assert_eq!(
            properties.gpus,
            GpuInventory::Undetected(UndetectedReason::LibraryUnavailable)
        );
        assert_eq!(
            properties.onnx,
            OnnxRuntimeDetection::Undetected(UndetectedReason::DetectionFailed)
        );
    }

    /// One probe without an answer is enough to give the node no properties, and only it is named.
    #[test]
    fn one_unanswered_probe_is_named_alone() {
        let answers = ProbeAnswers {
            cpu_model: Some(Ok(Detected::Undetected(UndetectedReason::NotReported))),
            gpus: None,
            onnx: Some(Ok(OnnxRuntimeDetection::Undetected(
                UndetectedReason::LibraryUnavailable,
            ))),
        };
        let refusal = answers
            .into_properties()
            .expect_err("the GPU probe had not answered");
        assert_eq!(format!("{refusal:#}"), "the GPU probe did not answer");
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
        let properties = detection
            .await
            .expect("every probe answers once the room frees");
        for (probe, failed) in [
            (
                "CPU model",
                properties.cpu_model == Detected::Undetected(UndetectedReason::DetectionFailed),
            ),
            (
                "GPU",
                properties.gpus == GpuInventory::Undetected(UndetectedReason::DetectionFailed),
            ),
            (
                "ONNX Runtime",
                properties.onnx
                    == OnnxRuntimeDetection::Undetected(UndetectedReason::DetectionFailed),
            ),
        ] {
            assert!(
                !failed,
                "the {probe} probe runs once the room frees: {properties:?}"
            );
        }
    }
}
