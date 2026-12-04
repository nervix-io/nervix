//! The thread capacity a node derives from admitted CPU and connector concurrency.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The connector capability and the checked split of the node's blocking threads.
//! - **Depends on.** Resolved CPU admission, the CPU semaphores' permits and the primitive's permit
//!   representation.
//! - **Must not know.** Runtime jobs, storage records, connectors or their deadlines.

use std::num::NonZeroUsize;

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{NodeCapabilities, Setting, SettingDefinition};
use nervix_primitives::sync::Semaphore;

use crate::{CpuPermitCounts, ExecutionConfigError, WorkerCounts};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "retains the native runtime's declared minimum blocking-thread ceiling"
    )
)]
const MINIMUM_BLOCKING_THREADS: usize = 512;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a state write and a file read can run together when other admission is full"
    )
)]
const ORDINARY_IO_SLOTS: usize = 2;

/// Node-wide limit for synchronous connector calls.
pub struct ConnectorBlockingPermits;

impl SettingDefinition for ConnectorBlockingPermits {
    type Class = NodeCapabilities;
    type Value = NonZeroUsize;
    type Context = NonZeroUsize;
    type Error = ExecutionConfigError;

    const NAME: &'static str = "execution-connector-blocking-permits";
    const DERIVATION: Option<&'static str> =
        Some("half of the resolved native blocking-thread ceiling");

    fn default_value(half: &NonZeroUsize) -> NonZeroUsize {
        *half
    }

    fn validate(permits: &NonZeroUsize, _: &NonZeroUsize) -> Result<(), Report<Self::Error>> {
        if permits.get() > Semaphore::MAX_PERMITS {
            return Err(Report::new(
                ExecutionConfigError::ConnectorPermitsTooLarge {
                    permits: permits.get(),
                    maximum: Semaphore::MAX_PERMITS,
                },
            ));
        }
        Ok(())
    }
}

/// One derived ceiling, split into protected CPU and consensus capacity and shared I/O capacity.
/// The protected capacity holds every worker class's workers, every CPU semaphore's permits and the
/// consensus lane, so a job a class or a semaphore admitted always finds a thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockingCapacity {
    threads: NonZeroUsize,
    protected: NonZeroUsize,
    shared: NonZeroUsize,
    connector: Setting<ConnectorBlockingPermits>,
}

impl BlockingCapacity {
    pub(crate) fn resolve(
        workers: WorkerCounts,
        permits: CpuPermitCounts,
        connector: Option<NonZeroUsize>,
    ) -> Result<Self, Report<ExecutionConfigError>> {
        let overflow = || Report::new(ExecutionConfigError::UnaddressableBlockingThreads);
        let classes = workers.cpu_total().ok_or_else(overflow)?;
        let semaphores = permits.total().ok_or_else(overflow)?;
        let cpu = classes.checked_add(semaphores).ok_or_else(overflow)?;
        let protected = cpu.checked_add(1).ok_or_else(overflow)?;
        let other = protected
            .checked_add(ORDINARY_IO_SLOTS)
            .ok_or_else(overflow)?;
        let half = NonZeroUsize::new((MINIMUM_BLOCKING_THREADS / 2).max(other))
            .verified("the blocking-thread floor is positive");
        let connector = Setting::<ConnectorBlockingPermits>::resolve(connector, &half)?;
        let half = half.max(*connector.value());
        let threads = half.get().checked_mul(2).ok_or_else(overflow)?;
        Ok(Self {
            threads: NonZeroUsize::new(threads).verified("doubling a positive half stays positive"),
            protected: NonZeroUsize::new(protected).verified("the consensus lane has one slot"),
            shared: NonZeroUsize::new(
                threads
                    .checked_sub(protected)
                    .verified("one half holds the protected threads with I/O capacity beside them"),
            )
            .verified("ordinary I/O always has capacity"),
            connector,
        })
    }

    pub fn threads(self) -> NonZeroUsize {
        self.threads
    }

    pub fn connector_permits(self) -> Setting<ConnectorBlockingPermits> {
        self.connector
    }

    #[cfg(any(
        all(test, not(feature = "loom")),
        not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
    ))]
    pub(crate) fn protected_threads(self) -> NonZeroUsize {
        self.protected
    }

    #[cfg(any(test, not(feature = "shuttle")))]
    pub(crate) fn shared_threads(self) -> NonZeroUsize {
        self.shared
    }
}
