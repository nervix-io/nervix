//! Admission and deadlines for the Kafka ingestor's synchronous driver control calls.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The executor admission and native request budget of an ingestor or partition inspector,
//!   and submission of a consumer-group commit whose answer may outlive its caller.
//! - **Depends on.** The connector's typed operations, the bounded executor and librdkafka.
//! - **Must not know.** Graphs, placement, registry state or host-owned domain offsets.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns admitted Kafka driver control I/O")
)]

use std::{
    future::{Future as _, poll_fn},
    pin::pin,
    task::Poll,
    time::Duration,
};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, Executor, MemoryClass, Reservation};
use nervix_primitives::{
    sync::{Semaphore, StdArc},
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};
use rdkafka::{
    config::ClientConfig, consumer::Consumer as _, error::KafkaResult, message::BorrowedMessage,
};

use super::{
    GroupCommitRequest, KafkaConsumer, KafkaTopicIngestorError, retirement::KafkaConsumerHandle,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the per-consumer ordering invariant admits one control operation, so a \
                  cancelled native mutation cannot be overtaken"
    )
)]
const CONSUMER_CONTROL_TURNS: usize = 1;

/// One commit's exact job and eventual coordinator answer, retained by its ingestor instance.
pub(super) type CommitTask = JoinHandle<Result<KafkaResult<()>, Report<KafkaTopicIngestorError>>>;

pub(super) struct KafkaControl {
    executor: Executor,
    timeout: Duration,
    /// A cancelled caller cannot let a later assignment or seek overtake its native mutation.
    turn: StdArc<Semaphore>,
    /// The read took a rebalance from the driver. Even if that read ends, the next operation must
    /// wait for the native answer before reading or settling anything else.
    rebalance_pending: bool,
}

impl KafkaControl {
    pub(super) fn new(
        config: &ClientConfig,
        executor: Executor,
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let native = config
            .create_native_config()
            .change_context(KafkaTopicIngestorError::Initialize)?;
        let value = native
            .get("socket.timeout.ms")
            .change_context(KafkaTopicIngestorError::Initialize)?;
        let milliseconds = value.parse::<u32>().assured(
            "librdkafka validates socket.timeout.ms as an integer from 10 to 300000 and renders \
             decimal digits",
        );
        Ok(Self {
            executor,
            timeout: Duration::from_millis(u64::from(milliseconds)),
            turn: StdArc::new(Semaphore::new(CONSUMER_CONTROL_TURNS)),
            rebalance_pending: false,
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted job invokes its caller's synchronous Kafka operation"
        )
    )]
    pub(super) async fn run<T, F>(
        &self,
        consumer: &KafkaConsumerHandle,
        operation: F,
    ) -> Result<T, Report<KafkaTopicIngestorError>>
    where
        T: Send + 'static,
        F: FnOnce(&KafkaConsumer, &ControlBudget<'_>) -> Result<T, Report<KafkaTopicIngestorError>>
            + Send
            + 'static,
    {
        let deadline = Instant::now().checked_add(self.timeout).assured(
            "librdkafka limits the control-call budget to five minutes, which fits the monotonic \
             clock",
        );
        let consumer = consumer.clone();
        let bound = self.timeout;
        let turn = StdArc::clone(&self.turn);
        let charge_bytes = std::mem::size_of::<F>().arch_into();
        let running = async move {
            // Charge the job envelope. librdkafka owns its native request and response buffers;
            // their limits remain driver bounds, separate from Nervix's transient byte budgets. A
            // full commands class holds the job back, within the same client deadline.
            let charge = self
                .executor
                .reserve(MemoryClass::Commands, charge_bytes)
                .await
                .change_context(KafkaTopicIngestorError::ControlAdmission)?;
            let turn = turn.acquire_owned().await.assured(
                "the control owner never closes its semaphore and this waiter owns a handle",
            );
            self.executor
                .connector_blocking_permit()
                .await
                .run(charge, move |_charge, cancellation| {
                    let _turn = turn;
                    let budget = ControlBudget {
                        deadline,
                        bound,
                        cancellation,
                    };
                    budget.remaining()?;
                    operation(&consumer, &budget)
                })
                .await
                .change_context(KafkaTopicIngestorError::ControlExecution)?
        };
        nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(deadline, running)
        )
        .await
        .map_err(|_| Report::new(KafkaTopicIngestorError::ControlTimeout { timeout: bound }))?
    }

    /// Wait for an admitted control operation that could outlive its caller, without admitting
    /// another worker job. The ingestor has exclusive access when it uses this fence.
    pub(super) async fn wait_for_turn(&self) -> Result<(), Report<KafkaTopicIngestorError>> {
        let _turn = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.timeout, self.turn.acquire())
        )
        .await
        .map_err(|_| KafkaTopicIngestorError::ControlTimeout {
            timeout: self.timeout,
        })?
        .assured("the control owner never closes its semaphore");
        Ok(())
    }

    /// Poll records on the caller. rust-rdkafka yields on the poll that delivers a rebalance.
    /// Catch that yield before another poll can take a record from a changing assignment.
    pub(super) async fn receive<'a>(
        &mut self,
        consumer: &'a KafkaConsumerHandle,
    ) -> Result<KafkaResult<BorrowedMessage<'a>>, Report<KafkaTopicIngestorError>> {
        let mut receive = pin!(consumer.recv());
        loop {
            if self.rebalance_pending {
                nervix_primitives::task::consume_budget().await;
                self.finish_rebalance(consumer).await?;
            }
            let message = poll_fn(|context| match receive.as_mut().poll(context) {
                Poll::Ready(message) => Poll::Ready(Some(message)),
                Poll::Pending if consumer.context().has_pending_rebalance() => {
                    self.rebalance_pending = true;
                    Poll::Ready(None)
                }
                Poll::Pending => Poll::Pending,
            })
            .await;
            if let Some(message) = message {
                return Ok(message);
            }
        }
    }

    /// The driver has no timer for a rebalance it already handed us. If a caller stops waiting
    /// before the worker starts, the event stays in the consumer. If it stops while the worker
    /// applies the event, the same control turn stays with the worker until the native call ends.
    pub(super) async fn finish_rebalance(
        &mut self,
        consumer: &KafkaConsumerHandle,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        self.finish_rebalance_with(
            consumer,
            |consumer| consumer.context().has_pending_rebalance(),
            |consumer| consumer.finish_rebalance(),
        )
        .await
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "checks for a retained rebalance and applies it on the worker")
    )]
    async fn finish_rebalance_with<D: Clone + Send + 'static>(
        &mut self,
        consumer: &D,
        pending: impl FnOnce(&D) -> bool,
        finish: impl FnOnce(&D) + Send + 'static,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        if !self.rebalance_pending {
            return Ok(());
        }
        let turn = StdArc::clone(&self.turn)
            .acquire_owned()
            .await
            .assured("the control owner never closes its semaphore");
        if pending(consumer) {
            let consumer = consumer.clone();
            let operation = move |_: Reservation, _: &Cancellation| {
                let _turn = turn;
                finish(&consumer);
            };
            let charge = self
                .executor
                .reserve(
                    MemoryClass::Commands,
                    std::mem::size_of_val(&operation).arch_into(),
                )
                .await
                .change_context(KafkaTopicIngestorError::ControlAdmission)?;
            self.executor
                .connector_blocking_permit()
                .await
                .run(charge, operation)
                .await
                .change_context(KafkaTopicIngestorError::ControlExecution)?;
        }
        self.rebalance_pending = false;
        Ok(())
    }

    /// The supervisor owns admission and the answer until the synchronous commit actually ends.
    /// Dropping its JoinHandle does not cancel it or release its worker prematurely. A full
    /// commands class holds the commit back inside the supervisor, whose caller's deadline bounds
    /// the wait.
    pub(super) fn start_commit(
        &self,
        consumer: &KafkaConsumerHandle,
        request: GroupCommitRequest,
    ) -> CommitTask {
        let consumer = consumer.clone();
        let executor = self.executor.clone();
        nervix_primitives::task::spawn(async move {
            let charge = executor
                .reserve(
                    MemoryClass::Commands,
                    std::mem::size_of::<GroupCommitRequest>().arch_into(),
                )
                .await
                .change_context(KafkaTopicIngestorError::ControlAdmission)?;
            executor
                .connector_blocking_permit()
                .await
                .run(charge, move |_charge, _| request.commit(&consumer))
                .await
                .change_context(KafkaTopicIngestorError::ControlExecution)
        })
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "ingestor_control_shuttle_tests.rs"]
mod shuttle_tests;

pub(super) struct ControlBudget<'a> {
    deadline: Instant,
    bound: Duration,
    cancellation: &'a Cancellation,
}

impl ControlBudget<'_> {
    /// Check between partitions, and give each native wait only what remains of the operation.
    pub(super) fn remaining(&self) -> Result<Duration, Report<KafkaTopicIngestorError>> {
        self.cancellation
            .check()
            .change_context(KafkaTopicIngestorError::ControlCancelled)?;
        if let Some(remaining) = self.deadline.checked_duration_since(Instant::now())
            && !remaining.is_zero()
        {
            return Ok(remaining);
        }
        Err(Report::new(KafkaTopicIngestorError::ControlTimeout {
            timeout: self.bound,
        }))
    }
}
