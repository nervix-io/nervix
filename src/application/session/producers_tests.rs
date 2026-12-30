//! Owner tests of what a producer's credits hold on the node that serves the producer.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that a credit's memory counts in the serving node's `ingest` line and its
//!   total from the moment it is held, while the producer keeps it granted and while a batch uses
//!   it, and leaves both once the batch's outcome or the producer's end gives it back.
//! - **Depends on.** The production credit ledger and reservation task, and the executor's intake
//!   pool and held memory.
//! - **Must not know.** The session's frames, the pump's replies or the endpoint behind them.

use std::num::{NonZeroU32, NonZeroU64};

use meticulous::ResultExt as _;
use nervix_execution::HeldMemory;

use super::*;

/// The bytes of each credit the tests ask for.
const CREDIT_BYTES: u64 = 4_096;

fn grant() -> ClientProducerGrant {
    ClientProducerGrant {
        batches: NonZeroU32::new(2).assured("a literal non-zero count"),
        bytes: NonZeroU64::new(2 * CREDIT_BYTES).assured("a literal non-zero size"),
        max_batch_bytes: NonZeroU64::new(CREDIT_BYTES).assured("a literal non-zero size"),
        max_batch_rows: NonZeroU32::new(16).assured("a literal non-zero count"),
    }
}

/// What the node's `ingest` line holds now.
fn ingest(memory: &HeldMemory) -> u64 {
    memory
        .report()
        .bytes_of(HeldMemoryHolder::Ingest)
        .assured("a report lists every kind of holder")
}

/// Reserves one credit of `producer` for `request` on a node with room, as the session does for a
/// producer it serves itself, and returns the charge the producer's pump receives.
async fn held_credit(
    executor: &Executor,
    producer: &Arc<ProducerCredit>,
    request: RequestId,
) -> Reservation {
    assert!(producer.take(CREDIT_BYTES), "the credit fits the window");
    let (commands, mut pump) = mpsc::unbounded_channel();
    let reserving = ReservingCredit {
        route: CreditRoute::Local,
        executor: executor.clone(),
        ingest: executor.held_memory().line(HeldMemoryHolder::Ingest),
        commands,
        released: producer.released.clone(),
    };
    let node = ClusterNodeName::parse("node-1").assured("a literal node name is valid");
    let bytes = NonZeroU64::new(CREDIT_BYTES).assured("a literal non-zero size");
    reserving.hold(node, request, bytes).await;
    match pump.recv().await {
        Some(PumpCommand::CreditHeld { charge, .. }) => charge,
        _ => panic!("an intake pool with room holds the credit at once"),
    }
}

/// A credit's memory shows in the serving node's `ingest` line and total from the moment it is
/// held, while the producer keeps it granted and while a batch uses it. The batch's outcome gives
/// back the memory of the credit it used, and the producer's end that of a credit no batch used.
#[nervix_primitives::test]
async fn a_credit_shows_in_the_ingest_line_until_its_batch_has_an_outcome_or_it_is_given_back() {
    let executor = Executor::default();
    let memory = executor.held_memory().clone();
    let producer = Arc::new(ProducerCredit::new(grant()));
    let used = RequestId::new(NonZeroU64::MIN);
    let unused = RequestId::new(NonZeroU64::new(2).assured("a literal non-zero identity"));
    for request in [used, unused] {
        let charge = held_credit(&executor, &producer, request).await;
        producer.grant(
            ProducerCreditId::requested_by(request),
            GrantedCredit {
                share: CREDIT_BYTES,
                _charge: charge,
            },
        );
    }
    assert_eq!(
        ingest(&memory),
        2 * CREDIT_BYTES,
        "a granted credit keeps its memory until a batch uses it"
    );
    assert_eq!(memory.report().total_bytes, 2 * CREDIT_BYTES);

    // A batch takes the credit it names and keeps it until its outcome, as the pump does.
    let batch = producer
        .take_granted(ProducerCreditId::requested_by(used))
        .assured("the credit was granted above");
    assert_eq!(
        ingest(&memory),
        2 * CREDIT_BYTES,
        "a batch keeps its credit's memory until its outcome"
    );
    producer.release(batch.share);
    drop(batch);
    assert_eq!(
        ingest(&memory),
        CREDIT_BYTES,
        "the batch's outcome gives back its credit's memory"
    );
    assert_eq!(memory.report().total_bytes, CREDIT_BYTES);

    producer.release_unused();
    assert_eq!(
        ingest(&memory),
        0,
        "the producer's end gives back a credit no batch used"
    );
    assert_eq!(memory.report().total_bytes, 0);
    assert_eq!(executor.data_memory().total_bytes, 0);
}
