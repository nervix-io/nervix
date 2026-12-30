//! Interleavings of a producer's credit waiting for room in Data against its producer's release
//! and its pump's stop.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a credit waiting for room hands its pump at most one outcome, the
//!   memory it holds being exactly the credit's bytes, and that the node's total gets every byte
//!   back exactly once, whichever of room freeing, the producer's release and the pump's stop
//!   comes first.
//! - **Depends on.** The production credit ledger, its release guard and its reservation task,
//!   the executor's Data admission and the selected channels.
//! - **Must not know.** The session's frames, the pump's replies or the endpoint behind them.

use std::num::{NonZeroU32, NonZeroU64};

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;

use super::*;

/// The bytes of the credit each check asks for.
const CREDIT_BYTES: u64 = 4_096;

fn grant() -> ClientProducerGrant {
    ClientProducerGrant {
        batches: NonZeroU32::new(2).assured("a literal non-zero count"),
        bytes: NonZeroU64::new(2 * CREDIT_BYTES).assured("a literal non-zero size"),
        max_batch_bytes: NonZeroU64::new(CREDIT_BYTES).assured("a literal non-zero size"),
        max_batch_rows: NonZeroU32::new(16).assured("a literal non-zero count"),
    }
}

/// What a check starts from: Data that another holder fills, so the credit, new work from a source,
/// has to wait for room, a producer whose window counted the credit, and the credit's reservation
/// task, which waits until room frees or the producer is released.
struct WaitingCredit {
    executor: Executor,
    filling: Reservation,
    credit: Arc<ProducerCredit>,
    pump: mpsc::UnboundedReceiver<PumpCommand>,
    holding: nervix_primitives::task::JoinHandle<()>,
}

async fn waiting_credit() -> WaitingCredit {
    let executor = Executor::default();
    let data = executor.data_limits().data.as_u64();
    let filling = executor
        .reserve(DataKind::Source, data)
        .await
        .assured("an idle node's total grants a source all of Data at once");
    let credit = Arc::new(ProducerCredit::new(grant()));
    assert!(credit.take(CREDIT_BYTES), "one credit fits an empty window");
    let (commands, pump) = mpsc::unbounded_channel();
    let reserving = ReservingCredit {
        route: CreditRoute::Local,
        executor: executor.clone(),
        ingest: executor.held_memory().line(HeldMemoryHolder::Ingest),
        commands,
        released: credit.released.clone(),
    };
    let node = ClusterNodeName::parse("node-1").assured("a literal node name is valid");
    let bytes = NonZeroU64::new(CREDIT_BYTES).assured("a literal non-zero size");
    let holding = nervix_primitives::task::spawn(reserving.hold(
        node,
        RequestId::new(NonZeroU64::MIN),
        bytes,
    ));
    WaitingCredit {
        executor,
        filling,
        credit,
        pump,
        holding,
    }
}

/// A credit waiting for room while its producer is released hands its pump exactly one outcome:
/// held, with exactly the credit's bytes, when room freed first, or not held, holding nothing. The
/// node's total gets every byte back once the pump drops what it received.
#[test]
fn shuttle_a_credit_waiting_for_room_racing_its_producers_release_hands_its_pump_one_outcome() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let WaitingCredit {
                executor,
                filling,
                credit,
                mut pump,
                holding,
            } = waiting_credit().await;
            let freeing = nervix_primitives::task::spawn(async move { drop(filling) });
            let release = CreditRelease(credit);
            let releasing = nervix_primitives::task::spawn(async move { drop(release) });
            let outcome = pump
                .recv()
                .await
                .assured("the reservation task answers while its pump listens");
            match outcome {
                PumpCommand::CreditHeld { request, charge } => {
                    assert_eq!(request, RequestId::new(NonZeroU64::MIN));
                    assert_eq!(charge.bytes(), CREDIT_BYTES);
                    drop(charge);
                }
                PumpCommand::CreditNotHeld { request } => {
                    assert_eq!(request, RequestId::new(NonZeroU64::MIN));
                }
                _ => panic!("a reservation task hands its pump only the credit's outcome"),
            }
            holding.await.assured("the reservation task completes");
            freeing.await.assured("the filling holder completes");
            releasing.await.assured("the release completes");
            assert!(
                pump.try_recv().is_err(),
                "a credit's reservation hands its pump one outcome"
            );
            assert_eq!(
                executor.data_memory().total_bytes,
                0,
                "the node's total gets every byte back"
            );
        });
    });
}

/// A pump that stops while its credit waits for room, or while the credit's outcome is on its way,
/// leaves no memory held: a reservation that finds the pump gone, or an outcome dropped with the
/// pump's queue, returns its bytes.
#[test]
fn shuttle_a_credit_whose_pump_stops_returns_its_memory_whichever_comes_first() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let WaitingCredit {
                executor,
                filling,
                credit,
                pump,
                holding,
            } = waiting_credit().await;
            let freeing = nervix_primitives::task::spawn(async move { drop(filling) });
            let release = CreditRelease(credit);
            let stopping = nervix_primitives::task::spawn(async move {
                // The pump stops listening, then its release ends a credit still waiting, as a
                // stopping pump does.
                drop(pump);
                drop(release);
            });
            holding.await.assured("the reservation task completes");
            freeing.await.assured("the filling holder completes");
            stopping.await.assured("the pump stops");
            assert_eq!(
                executor.data_memory().total_bytes,
                0,
                "the node's total gets every byte back"
            );
        });
    });
}
