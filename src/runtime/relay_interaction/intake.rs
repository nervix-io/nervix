//! How one wait of a relay interaction takes input, and the wait of a consumer that cannot read its
//! domain clock.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether a wait dequeues relay input and releases or times collected input.
//! - **Depends on.** The relay interaction's own wait and its consumer's command drain policy.
//! - **Must not know.** Why a consumer cannot read its clock, or what it does with its work.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::{
    RelayCommandDrain, RelayInteraction, RelayInteractionCommand, RelayInteractionFailure,
    RelayInteractionWork, RuntimeWake,
};

/// How one wait of a relay interaction takes input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayIntake {
    /// Takes new input and releases collected input when its collection is due.
    Receive,
    /// Takes no new input; collected input is still released when its collection is due.
    Pause,
    /// Takes no new input and neither releases collected input nor waits for its collection,
    /// while the consumer cannot read the domain clock its collections are timed by.
    Hold,
}

impl RelayIntake {
    pub(super) const fn of(receive_input: bool) -> Self {
        if receive_input {
            Self::Receive
        } else {
            Self::Pause
        }
    }

    pub(super) const fn receives(self) -> bool {
        matches!(self, Self::Receive)
    }

    pub(super) const fn releases_collections(self) -> bool {
        !matches!(self, Self::Hold)
    }
}

impl<C: RelayInteractionCommand> RelayInteraction<C> {
    /// Returns the next control or wake event while the consumer cannot read its domain clock: no
    /// relay input is dequeued, and collected input is neither released nor timed, because its
    /// collections read the same clock. Commands, stops, shutdown and force flushes still reach the
    /// consumer, and so does `wake`, which then holds only physical deadlines.
    pub(in crate::runtime) async fn next_holding_input(
        &mut self,
        wake: RuntimeWake,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        self.next_with_intake(wake, RelayIntake::Hold, |command| {
            if command.drain_inputs_before_handling() {
                RelayCommandDrain::Ready
            } else {
                RelayCommandDrain::Skip
            }
        })
        .await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use meticulous::ResultExt as _;
    use nervix_connector::physical_time::PhysicalDeadlineCapability;
    use nervix_models::{
        CreateSchema, FieldName, ModelName, ParseAsType, RelayName, SchemaName, Timestamp,
    };

    use super::{
        super::{NoRelayInteractionCommand, RelayInteractionEvent, RelayInteractionInput},
        RelayInteraction, RuntimeWake,
    };
    use crate::{
        runtime::{
            DomainClockLifecycle, RelayBroadcast, RelayRecordBatch, RelayRuntimeFanIn,
            RuntimeInputCollectPolicy, domain, test_domain_clock_authority, unpaced_domain_state,
        },
        runtime_ack::AckSet,
        runtime_schema::{RuntimeValue, compile_schema, test_runtime_row},
    };

    /// The generation the unpaced fixture installs.
    const UNPACED_GENERATION: u64 = 0;

    /// A wake with only a physical deadline, the only kind a holding wait is given.
    fn wake_in(timeout: Duration) -> RuntimeWake {
        RuntimeWake::never().with_physical(
            PhysicalDeadlineCapability::operational()
                .after(timeout)
                .assured("a fixture timeout fits the monotonic clock range"),
        )
    }

    fn batch() -> RelayRecordBatch {
        let schema = nervix_primitives::sync::Arc::new(compile_schema(&CreateSchema {
            labels: Default::default(),
            name: SchemaName::from(
                &ModelName::parse("relay_intake_test").assured("the fixture schema name is valid"),
            ),
            fields: vec![nervix_models::SchemaField {
                name: FieldName::parse("value").assured("the fixture field name is valid"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            }],
        }));
        RelayRecordBatch::single(
            schema,
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))])
                .with_ingested_at_watermarks(Timestamp::from_unix_nanos(1)),
            AckSet::empty(),
        )
        .assured("the fixture batch builds")
    }

    /// A holding wait dequeues no relay input: with a batch ready it answers its physical wake, and
    /// the batch is still the next ordinary wait's input.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_holding_wait_leaves_ready_input_queued_until_its_wake() {
        let relay = RelayName::parse("events").assured("the fixture relay name is valid");
        let broadcast = RelayBroadcast::with_capacity(NonZeroUsize::MIN);
        let input = RelayInteractionInput::immediate(
            relay,
            RelayRuntimeFanIn::new(broadcast.new_receiver()),
        );
        broadcast
            .broadcast(batch())
            .await
            .assured("the fixture batch queues");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::<NoRelayInteractionCommand>::new(
            vec![input],
            shutdown_rx,
            None,
            None,
        )
        .assured("the fixture interaction builds");

        let (event, _work) = interaction
            .next_holding_input(wake_in(Duration::from_secs(60)))
            .await
            .assured("a holding wait answers its physical wake")
            .into_parts();
        assert!(
            matches!(event, RelayInteractionEvent::Wake),
            "a holding wait answers its wake, not the ready batch"
        );

        let (event, _work) = interaction
            .next(RuntimeWake::never())
            .await
            .assured("an ordinary wait takes the batch the holding wait left queued")
            .into_parts();
        assert!(matches!(event, RelayInteractionEvent::Batch { .. }));
    }

    /// A holding wait neither releases nor times collected input, whose collection reads the
    /// domain clock: with that clock stopped it answers its physical wake, where an ordinary wait
    /// fails reading the clock.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_holding_wait_does_not_time_collected_input_its_clock_cannot_read() {
        let domain = domain("relay_intake");
        let lifecycle = DomainClockLifecycle::new(domain.clone());
        lifecycle.synchronize(
            &unpaced_domain_state(domain.as_str()),
            &test_domain_clock_authority(),
        );
        let relay = RelayName::parse("events").assured("the fixture relay name is valid");
        let broadcast = RelayBroadcast::with_capacity(NonZeroUsize::MIN);
        let input = RelayInteractionInput::collecting(
            relay,
            RelayRuntimeFanIn::new(broadcast.new_receiver()),
            RuntimeInputCollectPolicy {
                interval: Duration::from_secs(60),
                max_batch_size: None,
            },
            lifecycle
                .bind()
                .assured("the fixture installs an unpaced domain clock"),
            nervix_execution::HeldMemory::new().line(nervix_models::HeldMemoryHolder::Buffers),
        );
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::<NoRelayInteractionCommand>::new(
            vec![input],
            shutdown_rx,
            None,
            None,
        )
        .assured("the fixture interaction builds");
        lifecycle.stop(UNPACED_GENERATION);

        let (event, _work) = interaction
            .next_holding_input(wake_in(Duration::from_secs(60)))
            .await
            .assured("a holding wait reads no collection clock")
            .into_parts();
        assert!(matches!(event, RelayInteractionEvent::Wake));
    }
}
