//! One relay a test sends into, and what it sends.
//!
//! Layer: test harness.
//! - **Owns.** A relay on a runtime of its own, the ways a producer's batch and a routed batch enter
//!   it, and one-row batches that their values tell apart.
//! - **Depends on.** The relay boundary harness and its production owners.
//! - **Must not know.** Production control-plane orchestration or external connectors.

use nervix_interconnect::{RoutedReader, RoutedSessions};
use nervix_relay_channel::PlacesUsage;

use super::*;
use crate::runtime::relay_sending::{Entering, Entrance, NotEntered, Reached, Sender};

/// An unparametrized relay on a runtime of its own, which no other node reads.
pub(super) struct RelayUnderTest {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) relay: RelayName,
    pub(super) services: Arc<RelayBoundaryServices>,
}

impl RelayUnderTest {
    pub(super) fn with_places(places: NonZeroUsize) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        Self {
            runtime,
            domain,
            relay: named("orders"),
            services: test_services_of(RelayBoundaryFanout::unparametrized_with_capacity(places)),
        }
    }

    /// Registers the graph node `name` as a reader of the relay.
    pub(super) fn reader(&self, name: &str, mode: AckMode) -> RelayRuntimeFanIn {
        self.services
            .fanout
            .register_reader(&test_reader(name), mode)
    }

    /// Sends `batch` as a producer on this node does. The batch's own share stays the caller's.
    pub(super) async fn send(&self, batch: &RelayRecordBatch) -> RelayDispatchResult {
        self.runtime
            .ingest_stream_boundary_message(&self.domain, &self.relay, &self.services, batch)
            .await
    }

    /// Hands `batch` to `readers`, as a batch that the relay's owner on another node routed to them
    /// here.
    pub(super) async fn route(
        &self,
        batch: &RelayRecordBatch,
        readers: &[RoutedReader],
    ) -> Result<Reached, NotEntered> {
        let part = self
            .services
            .bind_part(&batch.key, None)
            .expect("an unparametrized relay has one part for every batch");
        let span = RelayMessagePosition::new([1; 16], 0)
            .span(batch.message_count())
            .expect("a test batch's rows fit behind the first position");
        Entrance {
            runtime: &self.runtime,
            domain: &self.domain,
            relay: &self.relay,
            part: part.part(),
            batch,
            entering: Entering::Readers {
                span,
                readers,
                sessions: RoutedSessions::Served,
            },
            sender: Sender::Producer(None),
        }
        .pass(&self.services)
        .await
    }

    /// How the places of the relay's one part are used now.
    pub(super) fn places(&self) -> PlacesUsage {
        self.services
            .bind_part(&None, None)
            .expect("an unparametrized relay has one part for every batch")
            .part()
            .usage()
    }
}

/// The reader `name`, as a routed batch names it.
pub(super) fn routed_to(name: &str, mode: AckMode) -> RoutedReader {
    RoutedReader {
        node: test_reader(name),
        mode,
    }
}

/// A batch of one row that carries `value` and is acknowledged through `acks`.
pub(super) fn valued_batch(value: i64, acks: AckSet) -> RelayRecordBatch {
    RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
        acks,
    )
    .expect("a one-row relay batch builds")
}

/// The value of the row that [`valued_batch`] put into `batch`.
pub(super) fn value_of(batch: &RelayRecordBatch) -> i64 {
    let row = batch
        .runtime_row(0)
        .expect("the batch carries the row its test built it with");
    match row_value(&row, "value") {
        Some(RuntimeValue::I64(value)) => value,
        other => panic!("the batch carries an I64 value, not {other:?}"),
    }
}

/// What the source of a batch learns within five seconds.
pub(super) async fn answer(completion: AckCompletion) -> AckOutcome {
    timeout(Duration::from_secs(5), completion.wait())
        .await
        .expect("every share of the batch is answered")
}
