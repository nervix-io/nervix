//! What a node detects about itself at startup, as its composition root chooses: this host's own
//! facts, or properties the root supplies in their place.
//!
//! Layer: edges.
//!
//! - **Owns.** The detection input of the composition root, and running the host's probes as
//!   plain blocking calls within the node detection timeout: a probe that fails is recorded as
//!   undetected with its reason, and the probes that have not answered by the timeout are reported
//!   instead of properties. A probe that never returns can hold a lock the whole process needs,
//!   such as the dynamic loader's while it opens a library, so its caller stops the node, and no
//!   probe begins before every probe runs on a thread of its own.
//! - **Depends on.** The capacity module's hardware probes, the inferencer's ONNX Runtime probe,
//!   the bounded executor and the vocabulary's property types.
//! - **Must not know.** Consensus, how the record is published, or what placement does with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{fmt, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    ADMISSION_TOKEN_BYTES, AdmissionError, Cancellation, Cancelled, Executor, MemoryClass,
    Reservation,
};
use nervix_models::{
    Detected, GpuInventory, NodeProperties, OnnxRuntimeDetection, PropertyText, UndetectedReason,
};
use nervix_primitives::{
    sync::{Arc, blocking::mpsc, watch},
    time::Instant,
};
use nervix_recovery::Discarded as _;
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
    #[error("the caller of the {probe} probe stopped waiting before the probe finished")]
    Cancelled { probe: HostProbe },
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
            Self::Host => HostDetection::run(executor, timeout, HostProbes::of_this_host()).await,
        }
    }
}

/// The host's three probes, each a plain blocking call that may never return.
struct HostProbes<C, G, O> {
    cpu_model: C,
    gpus: G,
    onnx: O,
}

/// The probes a node runs on its own host.
type ThisHostProbes = HostProbes<
    fn() -> Detected<PropertyText>,
    fn() -> GpuInventory,
    fn(&Cancellation) -> Result<OnnxRuntimeDetection, Cancelled>,
>;

impl ThisHostProbes {
    /// The capacity module's CPU model and GPU probes and the inferencer's ONNX Runtime probe.
    fn of_this_host() -> Self {
        HostProbes {
            cpu_model: crate::capacity::detect_cpu_model,
            gpus: crate::capacity::detect_gpus,
            onnx: crate::runtime::probe_onnx_runtime,
        }
    }
}

/// What each probe is charged, taken from the bulk class in one admission.
///
/// A probe's libraries allocate what they need themselves, so its charge only admits it: the CPU
/// model and GPU probes as a small startup job is admitted, and the ONNX Runtime probe with the
/// admission token alone, since ONNX Runtime allocates what the probe loads itself, which no
/// transient budget can stand for. A probe keeps its charge until it ends, and no probe begins
/// before every probe runs ([`ProbeStart`]), so the three are admitted together: probes holding
/// their charges while the last one waits for room could otherwise wait for that room for good.
struct ProbeCharges {
    cpu_model: Reservation,
    gpus: Reservation,
    onnx: Reservation,
}

impl ProbeCharges {
    /// The charge of the CPU model probe, and that of the GPU probe.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a library probe is admitted as a small startup job is: its libraries own \
                      their memory, so the charge only admits it"
        )
    )]
    const LIBRARY_PROBE_BYTES: u64 = STORAGE_JOB_RESERVATION_BYTES;
    /// The charges of all three probes.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the probes are admitted together: the CPU model and GPU probes' charges \
                      beside the ONNX Runtime probe's admission token"
        )
    )]
    const BYTES: u64 =
        Self::LIBRARY_PROBE_BYTES + Self::LIBRARY_PROBE_BYTES + ADMISSION_TOKEN_BYTES;

    /// Admits every probe in one charge, waiting for room while the bulk class has none.
    async fn admit(executor: &Executor) -> Result<Self, Report<AdmissionError>> {
        let charge = executor.reserve(MemoryClass::Bulk, Self::BYTES).await?;
        let (cpu_model, others) = charge
            .split(Self::LIBRARY_PROBE_BYTES)
            .assured("the probes' charge holds the CPU model probe's");
        let (gpus, onnx) = others
            .split(Self::LIBRARY_PROBE_BYTES)
            .assured("the rest of the probes' charge holds the GPU probe's");
        Ok(Self {
            cpu_model,
            gpus,
            onnx,
        })
    }
}

/// Holds the host's probes back until every one of them runs on a thread of its own.
///
/// Detection hands each probe to the runtime's blocking threads, which can start a thread, and it
/// does so on the thread that stops the node when a probe does not answer. A probe stuck inside the
/// dynamic loader holds the loader's locks, and no thread can start while they are held. Had such a
/// probe begun before the last probe had its thread, handing that last probe over would wait for
/// the loader for good, and the node would never stop. So each probe, once on its own thread,
/// counts itself and waits, and the probes begin only when all of them run. A probe waits by
/// blocking its thread, as only a native blocking thread may: a simulated node supplies its
/// properties instead of probing.
struct ProbeStart {
    running: Arc<watch::Sender<usize>>,
    begin: Vec<mpsc::Sender<()>>,
}

/// One probe's place in a [`ProbeStart`], which the probe takes onto its thread.
struct ProbeTicket {
    running: Arc<watch::Sender<usize>>,
    begin: mpsc::Receiver<()>,
}

impl ProbeStart {
    fn new() -> Self {
        Self {
            running: Arc::new(watch::Sender::new(0)),
            begin: Vec::new(),
        }
    }

    /// The place of one more probe, which then begins together with every other probe.
    fn ticket(&mut self) -> ProbeTicket {
        let (begin, waiting) = mpsc::channel();
        self.begin.push(begin);
        ProbeTicket {
            running: Arc::clone(&self.running),
            begin: waiting,
        }
    }

    /// Lets every probe begin once each of them runs on its own thread. A start dropped before
    /// then, as detection drops it when its timeout passes, ends each waiting probe without
    /// probing.
    async fn once_every_probe_runs(self) {
        let probes = self.begin.len();
        let mut running = self.running.subscribe();
        let every_probe_runs = running
            .wait_for(|count| *count == probes)
            .await
            .assured("the start holds the count's sender for as long as it waits on it");
        drop(every_probe_runs);
        for begin in self.begin {
            begin
                .send(())
                .discarded("a probe withdrawn before its job ran has nothing to begin");
        }
    }
}

impl ProbeTicket {
    /// On the probe's own thread: counts the probe as running, then waits until every probe of
    /// its start runs. False when the start ended first, and the probe must not begin.
    fn wait_for_every_probe(self) -> bool {
        self.running.send_modify(|running| {
            *running = running
                .checked_add(1)
                .assured("each probe of a start counts itself once, and a start has three");
        });
        self.begin.recv().is_ok()
    }
}

/// The host's probes, run side by side so a slow one delays none of the others.
struct HostDetection;

impl HostDetection {
    /// The node's properties as `probes` report them within `timeout`.
    async fn run<C, G, O>(
        executor: &Executor,
        timeout: Duration,
        probes: HostProbes<C, G, O>,
    ) -> Result<NodeProperties, Report<NodeDetectionError>>
    where
        C: FnOnce() -> Detected<PropertyText> + Send + 'static,
        G: FnOnce() -> GpuInventory + Send + 'static,
        O: FnOnce(&Cancellation) -> Result<OnnxRuntimeDetection, Cancelled> + Send + 'static,
    {
        let started = Instant::now();
        let admitted = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(timeout, ProbeCharges::admit(executor))
        )
        .await;
        let charges = match admitted {
            Ok(Ok(charges)) => charges,
            Ok(Err(refusal)) => return Ok(ProbeAnswers::unadmitted(&refusal)),
            // The probes were not admitted in time, so none of them answered.
            Err(_) => return ProbeAnswers::unanswered().into_properties(),
        };
        let remaining = timeout
            .checked_sub(started.elapsed())
            .unwrap_or(Duration::ZERO);
        let mut start = ProbeStart::new();
        let HostProbes {
            cpu_model,
            gpus,
            onnx,
        } = probes;
        let cpu_model = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                remaining,
                Self::probe(
                    executor,
                    HostProbe::CpuModel,
                    charges.cpu_model,
                    start.ticket(),
                    move |_| Ok(cpu_model()),
                ),
            )
        );
        let gpus = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                remaining,
                Self::probe(
                    executor,
                    HostProbe::Gpu,
                    charges.gpus,
                    start.ticket(),
                    move |_| Ok(gpus()),
                ),
            )
        );
        let onnx = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                remaining,
                Self::probe(
                    executor,
                    HostProbe::OnnxRuntime,
                    charges.onnx,
                    start.ticket(),
                    onnx,
                ),
            )
        );
        let begin = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(remaining, start.once_every_probe_runs())
        );
        let (cpu_model, gpus, onnx, began) =
            futures_util::future::join4(cpu_model, gpus, onnx, begin).await;
        began.discarded("a probe still waiting to begin when the timeout passes stays unanswered");
        // A probe the timeout passed answered nothing, as one that never began.
        let answers = ProbeAnswers {
            cpu_model: cpu_model.unwrap_or_default(),
            gpus: gpus.unwrap_or_default(),
            onnx: onnx.unwrap_or_default(),
        };
        answers.into_properties()
    }

    /// Runs one probe as a plain blocking call that holds `charge` and begins once every probe of
    /// `ticket`'s start runs on its own thread: it uses little CPU and may never return, so it holds
    /// no permit other work needs. Nothing when the start ended first, and the probe never began.
    async fn probe<T: Send + 'static>(
        executor: &Executor,
        probe: HostProbe,
        charge: Reservation,
        ticket: ProbeTicket,
        run: impl FnOnce(&Cancellation) -> Result<T, Cancelled> + Send + 'static,
    ) -> Option<Result<T, Report<ProbeError>>> {
        let ran = executor
            .run_blocking(charge, move |_charge, cancellation| {
                if !ticket.wait_for_every_probe() {
                    return None;
                }
                Some(run(cancellation))
            })
            .await;
        match ran {
            Ok(Some(Ok(answer))) => Some(Ok(answer)),
            Ok(Some(Err(cancelled))) => Some(Err(
                Report::new(cancelled).change_context(ProbeError::Cancelled { probe })
            )),
            Ok(None) => None,
            Err(failure) => Some(Err(failure.change_context(ProbeError::Execution { probe }))),
        }
    }
}

/// What each probe had answered when the node detection timeout passed: its property or its
/// failure, or nothing while it still ran.
struct ProbeAnswers {
    cpu_model: Option<Result<Detected<PropertyText>, Report<ProbeError>>>,
    gpus: Option<Result<GpuInventory, Report<ProbeError>>>,
    onnx: Option<Result<OnnxRuntimeDetection, Report<ProbeError>>>,
}

impl ProbeAnswers {
    /// No probe answered: none was admitted before the timeout passed.
    fn unanswered() -> Self {
        Self {
            cpu_model: None,
            gpus: None,
            onnx: None,
        }
    }

    /// The properties of a node whose probes the bulk class refused outright, as it refuses only a
    /// charge larger than the whole class or one asked of a closed executor: no probe ran, so each
    /// property is undetected, as a failed probe's is. Nothing runs yet, so logging is safe.
    fn unadmitted(refusal: &Report<AdmissionError>) -> NodeProperties {
        info!(
            error = %format_args!("{refusal:#}"),
            "the host's probes were not admitted, so no property was detected"
        );
        NodeProperties {
            architecture: Self::architecture(),
            cpu_model: Detected::Undetected(UndetectedReason::DetectionFailed),
            gpus: GpuInventory::Undetected(UndetectedReason::DetectionFailed),
            onnx: OnnxRuntimeDetection::Undetected(UndetectedReason::DetectionFailed),
        }
    }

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
                let probes = UnfinishedProbes::of(unfinished.unanswered_probes())
                    .verified("the arm above took the answers in which every probe answered");
                Err(Report::new(NodeDetectionError::Unfinished { probes }))
            }
        }
    }

    /// The properties of probes that all answered, logging each one that failed.
    fn answered(
        cpu_model: Result<Detected<PropertyText>, Report<ProbeError>>,
        gpus: Result<GpuInventory, Report<ProbeError>>,
        onnx: Result<OnnxRuntimeDetection, Report<ProbeError>>,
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
            architecture: Self::architecture(),
            cpu_model,
            gpus,
            onnx,
        }
    }

    /// The architecture this binary was built for.
    fn architecture() -> PropertyText {
        PropertyText::new(std::env::consts::ARCH)
            .assured("a target architecture's name is short printable text")
    }

    /// The probes without an answer, in probe order.
    fn unanswered_probes(&self) -> Vec<HostProbe> {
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
            onnx: Some(Err(Report::new(ProbeError::Execution {
                probe: HostProbe::OnnxRuntime,
            }))),
        };
        let properties = answers.into_properties().expect("every probe answered");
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

    /// A probe waits on its thread until every probe of its start runs there, and a probe whose
    /// start ended first never begins.
    #[nervix_primitives::test]
    async fn a_probe_begins_once_every_probe_runs_and_never_after_its_start_ended() {
        let executor = Executor::default();
        let mut start = ProbeStart::new();
        let first = start.ticket();
        let second = start.ticket();
        let first = executor.run_blocking(admission(&executor).await, move |_, _| {
            first.wait_for_every_probe()
        });
        let second = executor.run_blocking(admission(&executor).await, move |_, _| {
            second.wait_for_every_probe()
        });
        let (first, second, ()) =
            futures_util::future::join3(first, second, start.once_every_probe_runs()).await;
        assert!(first.expect("the first probe's job ran"));
        assert!(second.expect("the second probe's job ran"));

        let mut ended = ProbeStart::new();
        let waiting = ended.ticket();
        let never_running = ended.ticket();
        let waiting = executor.run_blocking(admission(&executor).await, move |_, _| {
            waiting.wait_for_every_probe()
        });
        drop(ended);
        assert!(
            !waiting.await.expect("the waiting probe's job ran"),
            "a probe whose start ended must not begin"
        );
        drop(never_running);
    }

    /// A probe whose own call reports a cancellation, or whose job fails, answers with that
    /// failure, and a probe whose start ended before every probe ran answers nothing.
    #[nervix_primitives::test]
    async fn a_probe_answers_its_failure_and_nothing_once_its_start_ended() {
        let executor = Executor::default();

        let mut start = ProbeStart::new();
        let cancelled = HostDetection::probe(
            &executor,
            HostProbe::OnnxRuntime,
            admission(&executor).await,
            start.ticket(),
            |_| Err::<(), _>(Cancelled),
        );
        let (cancelled, ()) =
            futures_util::future::join(cancelled, start.once_every_probe_runs()).await;
        let failure = cancelled
            .expect("the probe began")
            .expect_err("the probe's call was cancelled");
        assert!(
            matches!(
                failure.current_context(),
                ProbeError::Cancelled {
                    probe: HostProbe::OnnxRuntime
                }
            ),
            "{failure:#}"
        );

        let mut start = ProbeStart::new();
        let panicked = HostDetection::probe(
            &executor,
            HostProbe::Gpu,
            admission(&executor).await,
            start.ticket(),
            |_| -> Result<(), Cancelled> { panic!("the probe's library aborted its call") },
        );
        let (panicked, ()) =
            futures_util::future::join(panicked, start.once_every_probe_runs()).await;
        let failure = panicked
            .expect("the probe began")
            .expect_err("the probe's job panicked");
        assert!(
            matches!(
                failure.current_context(),
                ProbeError::Execution {
                    probe: HostProbe::Gpu
                }
            ),
            "{failure:#}"
        );

        let mut ended = ProbeStart::new();
        let alone = HostDetection::probe(
            &executor,
            HostProbe::CpuModel,
            admission(&executor).await,
            ended.ticket(),
            |_| Ok(()),
        );
        let never_running = ended.ticket();
        drop(ended);
        assert!(
            alone.await.is_none(),
            "a probe whose start ended must not begin"
        );
        drop(never_running);
    }

    /// A bulk class too small for the probes' one charge refuses it outright: no probe runs, and
    /// every property is undetected, as a probe the executor does not run leaves its own.
    #[nervix_primitives::test]
    async fn probes_the_bulk_class_refuses_outright_leave_every_property_undetected() {
        let defaults = nervix_execution::ExecutionConfig::default();
        let small = ubyte::ByteUnit::Kibibyte(1);
        let config = nervix_execution::ExecutionConfig {
            budgets: nervix_execution::MemoryBudgets {
                bulk: ubyte::ByteUnit::Byte(ProbeCharges::BYTES - 1),
                ..defaults.budgets
            },
            limits: nervix_execution::OperationLimits {
                bulk_chunk_bytes: small,
                snapshot_header_bytes: small,
                snapshot_section_bytes: small,
                snapshot_record_bytes: small,
                ..defaults.limits
            },
            ..defaults
        };
        let executor = Executor::new(config).expect("the bulk class holds its small operations");
        let properties = NodeDetection::Host
            .detect(&executor, Duration::from_secs(60))
            .await
            .expect("a refused charge leaves the properties undetected");
        assert_eq!(
            properties.cpu_model,
            Detected::Undetected(UndetectedReason::DetectionFailed)
        );
        assert_eq!(
            properties.gpus,
            GpuInventory::Undetected(UndetectedReason::DetectionFailed)
        );
        assert_eq!(
            properties.onnx,
            OnnxRuntimeDetection::Undetected(UndetectedReason::DetectionFailed)
        );
        assert_eq!(executor.snapshot().bulk_memory.refused, 1);
    }

    /// The admission token a test job runs under.
    async fn admission(executor: &Executor) -> nervix_execution::Reservation {
        executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .expect("an idle bulk class admits a token")
    }

    /// The variable that makes this test process the child that runs
    /// [`stuck_loader::check`] alone.
    #[cfg(all(
        target_os = "linux",
        not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
    ))]
    const STUCK_LOADER_CHILD: &str = "NERVIX_TEST_NODE_DETECTION_STUCK_LOADER";

    /// How long the test waits for that child: the check's detection timeout and the start of a
    /// test process on a loaded host. A child still running then waits on the dynamic loader.
    #[cfg(all(
        target_os = "linux",
        not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
    ))]
    const STUCK_LOADER_CHILD_BOUND: Duration = Duration::from_secs(60);

    /// A probe stuck inside the dynamic loader holds the loader's locks, and no thread can start
    /// while it does. Here the CPU model probe stays busy, the GPU probe sticks while it opens its
    /// library, and the ONNX Runtime probe's charge is admitted last: when detection lets probes
    /// begin one by one, only once the GPU probe is inside the loader, so that handing the ONNX
    /// Runtime probe to a thread needs a new one. Detection must still end at its timeout and name
    /// the stuck probe, since in a node the thread that hands the probes over is the one that stops
    /// the node when a probe does not answer.
    ///
    /// The check really holds the dynamic loader, which would stall every other test of this
    /// process, so it runs alone in a child process.
    #[cfg(all(
        target_os = "linux",
        not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
    ))]
    #[nervix_primitives::test]
    async fn a_probe_stuck_in_the_dynamic_loader_never_holds_detection_past_its_timeout() {
        if std::env::var_os(STUCK_LOADER_CHILD).is_some() {
            stuck_loader::check().await;
            return;
        }
        let executable = std::env::current_exe().expect("the running test has an executable");
        let mut child = tokio::process::Command::new(executable);
        child
            .args([
                "--exact",
                "application::node_detection::tests::\
                 a_probe_stuck_in_the_dynamic_loader_never_holds_detection_past_its_timeout",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(STUCK_LOADER_CHILD, "1")
            .kill_on_drop(true);
        let Ok(output) =
            nervix_primitives::time::timeout(STUCK_LOADER_CHILD_BOUND, child.output()).await
        else {
            panic!(
                "detection did not end within {STUCK_LOADER_CHILD_BOUND:?}: handing a probe to a \
                 new thread waited for the dynamic loader a stuck probe held"
            );
        };
        let output = output.expect("the child process starts");
        let reported = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && reported.contains("1 passed"),
            "{reported}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// The child process's check, which holds the dynamic loader for real.
    #[cfg(all(
        target_os = "linux",
        not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
    ))]
    mod stuck_loader {
        use std::{
            ffi::CString,
            fs::File,
            os::unix::{ffi::OsStrExt as _, fs::OpenOptionsExt as _},
            path::{Path, PathBuf},
        };

        use nervix_execution::CapacityWaits;
        use nervix_primitives::{
            sync::blocking::mpsc,
            time::{Instant, sleep},
        };

        use super::*;

        /// How long the check's detection waits for its probes: long enough for the stuck probe to
        /// enter the loader well inside it on a loaded host.
        const DETECTION_TIMEOUT: Duration = Duration::from_secs(5);

        /// How often the check looks whether the stuck probe has opened its library.
        const OPEN_POLL: Duration = Duration::from_millis(10);

        /// A library whose opening never ends until the check releases it: a FIFO nothing writes to
        /// yet. The dynamic loader holds its locks while it opens and reads the file.
        struct StuckLibrary {
            _directory: tempfile::TempDir,
            path: PathBuf,
            writer: Option<File>,
        }

        impl StuckLibrary {
            fn create() -> Self {
                let directory = tempfile::Builder::new()
                    .prefix("nervix-stuck-library-")
                    .tempdir()
                    .expect("the check owns its library directory");
                let path = directory.path().join("libstuck.so");
                nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU)
                    .expect("the check creates its stuck library");
                Self {
                    _directory: directory,
                    path,
                    writer: None,
                }
            }

            /// Whether a probe has the library open inside the dynamic loader. A FIFO opens for
            /// writing without waiting only while it has a reader; once it is open, the loader
            /// reads the file and waits there, still inside the loader, until the check releases
            /// it.
            fn opened(&mut self) -> bool {
                if self.writer.is_some() {
                    return true;
                }
                let opened = File::options()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&self.path);
                match opened {
                    Ok(writer) => {
                        self.writer = Some(writer);
                        true
                    }
                    Err(error) if error.raw_os_error() == Some(libc::ENXIO) => false,
                    Err(error) => panic!("the stuck library cannot be checked: {error}"),
                }
            }

            /// Returns once a probe has the library open inside the dynamic loader.
            async fn wait_until_opened(&mut self) {
                while !self.opened() {
                    nervix_primitives::task::consume_budget().await;
                    sleep(OPEN_POLL).await;
                }
            }

            /// Ends the library the loader reads, which it then refuses, releasing its locks.
            fn release(&mut self) {
                drop(self.writer.take());
            }

            /// Opens the library at `path` as a probe opens its own, which waits until the check
            /// releases it and then fails.
            fn load(path: &Path) {
                let path = CString::new(path.as_os_str().as_bytes())
                    .expect("a temporary path holds no NUL byte");
                // SAFETY: dlopen only reads the NUL-terminated path, which outlives the call.
                let library = unsafe { libc::dlopen(path.as_ptr(), libc::RTLD_NOW) };
                assert!(library.is_null(), "a FIFO's contents are never a library");
            }
        }

        pub(super) async fn check() {
            let mut library = StuckLibrary::create();
            let executor = Executor::default();
            let waits = CapacityWaits::new();
            let observed = executor.reporting_waits_to(&waits);
            // Room for the CPU model and GPU probes' charges, and not for the ONNX Runtime probe's
            // beside them.
            let room = ProbeCharges::LIBRARY_PROBE_BYTES
                .checked_mul(2)
                .expect("two small charges have a size");
            let held_bytes = executor
                .memory(MemoryClass::Bulk)
                .capacity_bytes
                .checked_sub(room)
                .expect("the bulk class holds two small charges");
            let held = executor
                .try_reserve(MemoryClass::Bulk, held_bytes)
                .expect("an idle bulk class admits all but two small charges");
            let granted_with_hold = executor.snapshot().bulk_memory.granted;
            let (let_go, busy) = mpsc::channel::<()>();
            let path = library.path.clone();
            let probes = HostProbes {
                cpu_model: move || {
                    busy.recv()
                        .discarded("the check lets the busy probe go once detection has ended");
                    Detected::Undetected(UndetectedReason::NotReported)
                },
                gpus: move || {
                    StuckLibrary::load(&path);
                    GpuInventory::Undetected(UndetectedReason::LibraryUnavailable)
                },
                onnx: |_: &Cancellation| -> Result<OnnxRuntimeDetection, Cancelled> {
                    Ok(OnnxRuntimeDetection::Undetected(
                        UndetectedReason::LibraryUnavailable,
                    ))
                },
            };
            let detection = async {
                let detected = HostDetection::run(&observed, DETECTION_TIMEOUT, probes).await;
                (detected, Instant::now())
            };
            let admission = async {
                waits.began().await;
                // Probes admitted one by one may begin before the last of them is admitted: the
                // stuck one enters the loader first. A waiting charge already takes the bytes that
                // are free, so only a granted one tells that a probe was admitted.
                if executor.snapshot().bulk_memory.granted > granted_with_hold {
                    library.wait_until_opened().await;
                }
                drop(held);
                library.wait_until_opened().await;
                Instant::now()
            };
            let ((detected, ended), entered) =
                futures_util::future::join(detection, admission).await;
            let_go
                .send(())
                .discarded("the busy probe may have ended with its job");
            library.release();

            assert!(
                entered < ended,
                "the stuck probe had not entered the loader when detection ended"
            );
            let refusal = detected.expect_err("the busy and the stuck probe do not answer");
            let NodeDetectionError::Unfinished { probes } = refusal.current_context();
            let named = |probe| probes.first == probe || probes.later.contains(&probe);
            assert!(named(HostProbe::Gpu), "{refusal:#}");
            assert!(named(HostProbe::CpuModel), "{refusal:#}");
        }
    }
}
