//! Creation and destruction of the Kafka crate's native clients off the async workers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** A librdkafka client its creator shares with the jobs it admits, the commands charge
//!   of the job that will destroy it, taken before the client exists, and the retirement that
//!   destroys it on the connector permits once the last holder lets it go.
//! - **Depends on.** The bounded executor, the primitive boundary, `error-stack` and the recovery
//!   vocabulary.
//! - **Must not know.** Which client it holds or what destroying it waits for, graphs, placement,
//!   registry state, or the host that drives the ingestor or emitter.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the native destruction of Kafka clients")
)]

use std::{marker::PhantomData, ops::Deref};

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::{AdmissionError, ExecutionError, Executor, MemoryClass, Reservation};
use nervix_models::ConnectorKind;
use nervix_primitives::sync::Arc;
use nervix_recovery::Reported as _;
use rdkafka::error::KafkaResult;

/// A librdkafka client whose destruction is native work that waits, so it is never destroyed on
/// the thread that lets it go.
pub(crate) trait NativeClient: Send + Sync + 'static {
    /// Whether a report identifies this client as a producer or a consumer.
    const ROLE: &'static str;
}

/// The commands charge of the job that will destroy a `C`, taken before the client exists, so
/// retiring the client asks the node for nothing it could refuse.
pub(crate) struct RetirementCharge<C> {
    executor: Executor,
    charge: Reservation,
    client: PhantomData<fn() -> C>,
}

impl<C: NativeClient> RetirementCharge<C> {
    /// Takes the charge of the job that will destroy a `C` on `executor`, waiting for room in a
    /// full commands class. That job carries the client and nothing else.
    pub(crate) async fn reserve(executor: Executor) -> Result<Self, Report<AdmissionError>> {
        let charge = executor
            .reserve(MemoryClass::Commands, std::mem::size_of::<C>().arch_into())
            .await?;
        Ok(Self {
            executor,
            charge,
            client: PhantomData,
        })
    }

    /// The same charge covers creation and eventual destruction. Wrap the client on the worker:
    /// if its caller has stopped waiting, even the abandoned result retires on a connector permit.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted job invokes its native Kafka client constructor")
    )]
    pub(crate) async fn create(
        self,
        construct: impl FnOnce() -> KafkaResult<C> + Send + 'static,
    ) -> Result<KafkaResult<Retiring<C>>, Report<ExecutionError>> {
        let Self {
            executor,
            charge,
            client,
        } = self;
        let permit = executor.connector_blocking_permit().await;
        permit
            .run(charge, move |charge, _| {
                let driver = construct()?;
                Ok(Self {
                    executor,
                    charge,
                    client,
                }
                .hold(driver))
            })
            .await
    }

    fn hold(self, client: C) -> Retiring<C> {
        let Self {
            executor, charge, ..
        } = self;
        Retiring {
            shared: Arc::new(SharedClient {
                owned: Some(OwnedClient {
                    client,
                    executor,
                    charge,
                }),
            }),
        }
    }
}

/// A handle to a librdkafka client, which the ingestor, partition inspector or emitter that created it
/// shares with the jobs it admits.
///
/// Whoever lets the last handle go hands the client to its retirement rather than destroying it on
/// its own thread.
pub(crate) struct Retiring<C: NativeClient> {
    shared: Arc<SharedClient<C>>,
}

impl<C: NativeClient> Clone for Retiring<C> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<C: NativeClient> Deref for Retiring<C> {
    type Target = C;

    fn deref(&self) -> &C {
        let owned = self
            .shared
            .owned
            .as_ref()
            .assured("a client is retired only once no handle to it is left");
        &owned.client
    }
}

/// The client every handle shares. Dropping it, which only the last handle's drop does, retires the
/// client.
struct SharedClient<C: NativeClient> {
    /// Present for as long as a handle exists; the drop that retires the client takes it.
    owned: Option<OwnedClient<C>>,
}

/// A client and what its retirement runs under.
struct OwnedClient<C> {
    client: C,
    executor: Executor,
    /// The commands charge of the job that destroys the client, taken before the client existed.
    charge: Reservation,
}

impl<C: NativeClient> Drop for SharedClient<C> {
    fn drop(&mut self) {
        let owned = self
            .owned
            .take()
            .assured("the shared client is dropped once, and only that drop takes the client");
        owned.retire();
    }
}

impl<C: NativeClient> OwnedClient<C> {
    /// Hands the client to a supervisor that waits for a place among the connector permits
    /// and destroys it there.
    ///
    /// Spawning does not wait, so the holder that let the last handle go, an async worker
    /// included, carries on at once. The supervisor owns the client until it is destroyed: no
    /// caller waits for it and nothing cancels it, because the destruction cannot stop part way.
    /// A full queue holds the job until a place frees rather than refusing it, since nothing could
    /// present the client again, and the charge the job runs under was taken before the client
    /// existed. Once a stopping runtime drops the supervisor, a client still waiting for a worker
    /// is destroyed by that stop.
    fn retire(self) {
        let Self {
            client,
            executor,
            charge,
        } = self;
        nervix_primitives::task::spawn(async move {
            let destroyed = executor
                .connector_blocking_permit()
                .await
                .run(
                    charge,
                    // Destruction cannot stop part way, so the job never checks its cancellation.
                    move |_charge, _cancellation| drop(client),
                )
                .await;
            if destroyed.is_err() {
                let operation =
                    format!("destroying a retired {} {}", ConnectorKind::Kafka, C::ROLE);
                destroyed.reported(&operation);
            }
        });
    }
}
