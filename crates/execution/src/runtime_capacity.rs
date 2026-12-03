//! The native process runtime's capacity, resolved before its worker threads start.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Runtime worker, blocking-thread and stack setting declarations and validation.
//! - **Depends on.** Resolved CPU capacity, executor worker counts, CPU semaphore permits and the
//!   primitive runtime.
//! - **Must not know.** Graphs, sessions, detection or execution jobs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns caller-driven native runtime capacity and construction"
    )
)]

use std::num::{NonZeroU64, NonZeroUsize};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{NodeCapabilities, Setting, SettingDefinition};
use thiserror::Error;
use ubyte::ByteUnit;

use crate::{BlockingCapacity, BlockingRuntime, CpuPermitCounts, WorkerCounts};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeThreadOverrides {
    pub worker_threads: Option<NonZeroUsize>,
    pub thread_stack_size: Option<ByteUnit>,
}

impl RuntimeThreadOverrides {
    /// Validate explicit scalar bounds without observing the host or constructing a runtime.
    pub fn validate(&self) -> Result<(), Report<RuntimeThreadError>> {
        let context = RuntimeThreadContext {
            cpu_count: NonZeroUsize::MIN,
            memory: None,
        };
        let stack = self
            .thread_stack_size
            .unwrap_or_else(RuntimeThreadStackSize::default_bytes);
        RuntimeThreadStackSize::validate(&stack, &context)?;
        RuntimeThreadSettings::validate_totals(
            self.worker_threads.unwrap_or(NonZeroUsize::MIN),
            NonZeroUsize::MIN,
            stack,
        )
    }
}

#[derive(Debug, Error)]
pub enum RuntimeThreadError {
    #[error("the native runtime could not start")]
    StartRuntime,
    #[error("the node CPU capacity cannot be represented on this host")]
    CpuCount,
    #[error("runtime-worker-threads ({threads}) exceeds the node CPU claim ({cpus})")]
    WorkerCapacity { threads: usize, cpus: usize },
    #[error("the runtime thread capacities do not add up to an addressable total")]
    ThreadTotal,
    #[error("the runtime threads and their stack sizes have no addressable total")]
    StackTotal,
    #[error("the native runtime cannot represent its derived blocking capacity")]
    BlockingCapacity,
    #[error("runtime-thread-stack-size ({bytes}) must be positive and addressable")]
    StackSize { bytes: ByteUnit },
    #[error("runtime-thread-stack-size ({bytes}) exceeds node memory ({memory})")]
    StackAboveMemory { bytes: ByteUnit, memory: ByteUnit },
}

pub struct RuntimeThreadContext {
    cpu_count: NonZeroUsize,
    memory: Option<NonZeroU64>,
}

impl RuntimeThreadContext {
    fn new(
        cpus: Option<NonZeroU64>,
        memory: Option<NonZeroU64>,
    ) -> Result<Self, Report<RuntimeThreadError>> {
        let cpu_count = match cpus {
            Some(cpus) => NonZeroUsize::new(
                usize::try_from(cpus.get())
                    .map_err(|_| Report::new(RuntimeThreadError::CpuCount))?,
            )
            .verified("a positive count stays positive"),
            None => NonZeroUsize::MIN,
        };
        Ok(Self { cpu_count, memory })
    }
}

pub struct RuntimeWorkerThreads;
impl SettingDefinition for RuntimeWorkerThreads {
    type Class = NodeCapabilities;
    type Value = NonZeroUsize;
    type Context = RuntimeThreadContext;
    type Error = RuntimeThreadError;
    const NAME: &'static str = "runtime-worker-threads";
    const DERIVATION: Option<&'static str> =
        Some("the resolved node CPU count, or one when it is unknown");
    fn default_value(context: &Self::Context) -> Self::Value {
        context.cpu_count
    }
    fn validate(value: &Self::Value, context: &Self::Context) -> Result<(), Report<Self::Error>> {
        if value.get() > context.cpu_count.get() {
            return Err(Report::new(RuntimeThreadError::WorkerCapacity {
                threads: value.get(),
                cpus: context.cpu_count.get(),
            }));
        }
        Ok(())
    }
}

pub struct RuntimeThreadStackSize;
impl RuntimeThreadStackSize {
    pub fn default_bytes() -> ByteUnit {
        <Self as SettingDefinition>::default_value(&RuntimeThreadContext {
            cpu_count: NonZeroUsize::MIN,
            memory: None,
        })
    }
}
impl SettingDefinition for RuntimeThreadStackSize {
    type Class = NodeCapabilities;
    type Value = ByteUnit;
    type Context = RuntimeThreadContext;
    type Error = RuntimeThreadError;
    const NAME: &'static str = "runtime-thread-stack-size";
    const DERIVATION: Option<&'static str> = None;
    fn default_value(_: &Self::Context) -> Self::Value {
        ByteUnit::Mebibyte(8)
    }
    fn validate(bytes: &Self::Value, context: &Self::Context) -> Result<(), Report<Self::Error>> {
        if bytes.as_u64() == 0 || usize::try_from(bytes.as_u64()).is_err() {
            return Err(Report::new(RuntimeThreadError::StackSize { bytes: *bytes }));
        }
        if let Some(memory) = context.memory
            && bytes.as_u64() > memory.get()
        {
            return Err(Report::new(RuntimeThreadError::StackAboveMemory {
                bytes: *bytes,
                memory: ByteUnit::Byte(memory.get()),
            }));
        }
        Ok(())
    }
}

/// A complete runtime profile whose values have been validated together.
///
/// ```
/// use nervix_execution::{ExecutionConfig, RuntimeThreadOverrides, RuntimeThreadSettings};
/// let config = ExecutionConfig::default();
/// let settings = RuntimeThreadSettings::resolve(
///     RuntimeThreadOverrides::default(), None, config.workers, config.permits, None, None,
/// ).expect("the declared defaults fit");
/// assert_eq!(settings.worker_threads().get(), 1);
/// ```
///
/// A profile cannot be changed by replacing an individually validated field. Resolve the complete
/// overrides again so the CPU, executor, stack and thread-total relationships are checked.
///
/// ```compile_fail
/// use nervix_execution::{ExecutionConfig, RuntimeThreadOverrides, RuntimeThreadSettings};
/// let config = ExecutionConfig::default();
/// let mut settings = RuntimeThreadSettings::resolve(
///     RuntimeThreadOverrides::default(), None, config.workers, config.permits, None, None,
/// ).expect("the declared defaults fit");
/// settings.worker_threads = settings.worker_threads;
/// ```
#[derive(Debug, Clone, Copy)]
pub struct RuntimeThreadSettings {
    worker_threads: Setting<RuntimeWorkerThreads>,
    blocking: BlockingCapacity,
    thread_stack_size: Setting<RuntimeThreadStackSize>,
}

impl RuntimeThreadSettings {
    pub fn worker_threads(&self) -> NonZeroUsize {
        *self.worker_threads.value()
    }
    pub fn blocking_capacity(&self) -> BlockingCapacity {
        self.blocking
    }
    pub fn thread_stack_size(&self) -> ByteUnit {
        *self.thread_stack_size.value()
    }

    pub fn start_protected_blocking(&self) -> Result<BlockingRuntime, Report<RuntimeThreadError>> {
        BlockingRuntime::new(self.blocking, self.stack_bytes(), false)
            .change_context(RuntimeThreadError::StartRuntime)
    }

    /// A node hosted on a caller-owned async runtime supplies both blocking pools itself.
    pub fn start_embedded_blocking(&self) -> Result<BlockingRuntime, Report<RuntimeThreadError>> {
        BlockingRuntime::new(self.blocking, self.stack_bytes(), true)
            .change_context(RuntimeThreadError::StartRuntime)
    }

    fn stack_bytes(&self) -> usize {
        usize::try_from(self.thread_stack_size.value().as_u64())
            .verified("the setting validated addressability")
    }

    pub fn resolve(
        overrides: RuntimeThreadOverrides,
        cpus: Option<NonZeroU64>,
        workers: WorkerCounts,
        permits: CpuPermitCounts,
        connector_blocking_permits: Option<NonZeroUsize>,
        memory: Option<NonZeroU64>,
    ) -> Result<Self, Report<RuntimeThreadError>> {
        overrides.validate()?;
        let context = RuntimeThreadContext::new(cpus, memory)?;
        let blocking = BlockingCapacity::resolve(workers, permits, connector_blocking_permits)
            .change_context(RuntimeThreadError::BlockingCapacity)?;
        let settings = Self {
            worker_threads: Setting::resolve(overrides.worker_threads, &context)?,
            blocking,
            thread_stack_size: Setting::resolve(overrides.thread_stack_size, &context)?,
        };
        Self::validate_totals(
            *settings.worker_threads.value(),
            settings.blocking.threads(),
            *settings.thread_stack_size.value(),
        )?;
        Ok(settings)
    }

    fn validate_totals(
        workers: NonZeroUsize,
        blocking: NonZeroUsize,
        stack: ByteUnit,
    ) -> Result<(), Report<RuntimeThreadError>> {
        let total = workers
            .get()
            .checked_add(blocking.get())
            .ok_or_else(|| Report::new(RuntimeThreadError::ThreadTotal))?;
        let stack = usize::try_from(stack.as_u64())
            .map_err(|_| Report::new(RuntimeThreadError::StackSize { bytes: stack }))?;
        total
            .checked_mul(stack)
            .ok_or_else(|| Report::new(RuntimeThreadError::StackTotal))?;
        Ok(())
    }

    #[cfg(not(feature = "shuttle"))]
    pub fn build(
        &self,
    ) -> error_stack::Result<nervix_primitives::runtime::Runtime, RuntimeThreadError> {
        nervix_primitives::runtime::Builder::new_multi_thread()
            .worker_threads(self.worker_threads.value().get())
            .max_blocking_threads(self.blocking.shared_threads().get())
            .thread_stack_size(self.stack_bytes())
            .enable_all()
            .build()
            .map_err(|error| Report::new(error).change_context(RuntimeThreadError::StartRuntime))
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests {
    use super::*;

    fn workers() -> WorkerCounts {
        crate::WorkerSettings::resolve(&crate::ExecutionOverrides::default(), NonZeroU64::new(8))
            .expect("eight CPUs have a valid allocation")
            .counts()
    }

    fn permits() -> CpuPermitCounts {
        crate::PermitSettings::resolve(&crate::ExecutionOverrides::default(), NonZeroU64::new(8))
            .expect("eight CPUs have a valid allocation")
            .counts()
    }

    #[test]
    fn the_native_runtime_uses_its_resolved_worker_count() {
        let settings = RuntimeThreadSettings::resolve(
            RuntimeThreadOverrides {
                worker_threads: NonZeroUsize::new(3),
                ..Default::default()
            },
            NonZeroU64::new(8),
            workers(),
            permits(),
            None,
            NonZeroU64::new(ByteUnit::Gibibyte(1).as_u64()),
        )
        .expect("the runtime settings fit the node");
        assert_eq!(settings.blocking_capacity().threads().get(), 512);
        assert_eq!(*settings.thread_stack_size.value(), ByteUnit::Mebibyte(8));
        let runtime = settings.build().expect("the bounded test runtime starts");
        assert_eq!(runtime.metrics().num_workers(), 3);
    }

    #[test]
    fn raw_stack_size_is_validated_before_host_detection() {
        let error = RuntimeThreadOverrides {
            thread_stack_size: Some(ByteUnit::Byte(0)),
            ..Default::default()
        }
        .validate()
        .expect_err("a zero stack is an invalid scalar");
        assert!(matches!(
            error.current_context(),
            RuntimeThreadError::StackSize { .. }
        ));
    }

    #[test]
    fn runtime_workers_cannot_exceed_the_cpu_claim() {
        let error = RuntimeThreadSettings::resolve(
            RuntimeThreadOverrides {
                worker_threads: NonZeroUsize::new(9),
                ..Default::default()
            },
            NonZeroU64::new(8),
            workers(),
            permits(),
            None,
            None,
        )
        .expect_err("an explicit worker count must fit the CPU claim");
        assert!(matches!(
            error.current_context(),
            RuntimeThreadError::WorkerCapacity {
                threads: 9,
                cpus: 8
            }
        ));
    }

    #[test]
    fn stack_capacity_fits_node_memory_and_the_addressable_thread_total() {
        let error = RuntimeThreadSettings::resolve(
            RuntimeThreadOverrides {
                thread_stack_size: Some(ByteUnit::Gibibyte(2)),
                ..Default::default()
            },
            NonZeroU64::new(8),
            workers(),
            permits(),
            None,
            NonZeroU64::new(ByteUnit::Gibibyte(1).as_u64()),
        )
        .expect_err("an individual stack cannot exceed node memory");
        assert!(matches!(
            error.current_context(),
            RuntimeThreadError::StackAboveMemory { .. }
        ));
        let error = RuntimeThreadSettings::resolve(
            RuntimeThreadOverrides {
                thread_stack_size: Some(ByteUnit::Byte(
                    u64::try_from(usize::MAX / 2).expect("supported address spaces fit u64"),
                )),
                ..Default::default()
            },
            NonZeroU64::new(8),
            workers(),
            permits(),
            None,
            None,
        )
        .expect_err("all potential stacks must have an addressable total");
        assert!(matches!(
            error.current_context(),
            RuntimeThreadError::StackTotal
        ));
    }
}
