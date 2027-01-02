//! Races of what ends a sender's wait for a relay, and of a late sender with the relay's end.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a sender leaves the count of waiting senders exactly once, whichever of its turn,
//!   its own end and the relay's end comes first, and that a relay that ended keeps no wait series.
//! - **Depends on.** The production relay with its line, readers and wait series, and the Shuttle
//!   runner.
//! - **Must not know.** Plexus, placement policy or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the test harness creates and ends independent production owners"
    )
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::task::spawn;

use super::{tests::fixtures::RelayUnderTest, *};
use crate::metrics::CountedSends;

const JOINS: &str = "Shuttle fails an execution when a model task panics";

/// What ends a sender's wait, apart from its turn.
#[derive(Clone, Copy)]
enum Ending {
    /// The task that sends is aborted.
    TheSenderEnds,
    /// The relay takes nothing more, as at its domain's teardown.
    TheRelayEnds,
}

/// A sender waits in line behind the one batch the relay holds. The reader takes that batch, which
/// gives the sender its turn, while something else ends the sender's wait. A count that fell twice
/// would leave zero behind and wrap around.
#[test]
fn shuttle_a_sender_stops_waiting_exactly_once_whatever_ends_its_wait() {
    for ending in [Ending::TheSenderEnds, Ending::TheRelayEnds] {
        check_interleavings(move || {
            shuttle::future::block_on(async move {
                let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
                let mut reader = relay.reader("reader", AckMode::Detached);
                relay
                    .send(&valued_batch(None, 1, AckSet::empty()))
                    .await
                    .assured("the relay has a free place");
                let sender = relay.clone();
                let mut sending = Box::pin(async move {
                    let batch = valued_batch(None, 2, AckSet::empty());
                    sender.send(&batch).await.is_ok()
                });
                while relay.counted().waiting == 0 {
                    nervix_primitives::task::consume_budget().await;
                    assert!(futures_util::poll!(sending.as_mut()).is_pending());
                }
                let sending = spawn(sending);

                let reading = spawn(async move {
                    drop(reader.recv().await);
                    reader
                });
                if let Ending::TheSenderEnds = ending {
                    sending.abort();
                } else {
                    relay.services.stop_taking();
                }
                // An aborted task that had its turn first has sent its batch.
                let _sent = sending.await;
                let _reader = reading.await.assured(JOINS);

                let CountedSends {
                    waiting, waited, ..
                } = relay.counted();
                assert_eq!(waiting, 0, "the sender waits no longer");
                assert_eq!(waited, 1, "its wait ended once");
            });
        });
    }
}

/// A graph change ends the relay here while a sender looks its unit's series up and counts in them.
/// Whichever comes first, nothing keeps the series of the relay that ended.
#[test]
fn shuttle_a_late_sender_gives_no_series_back_to_a_relay_that_ended() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let unit = relay
                .services
                .unit(Unit::SINGLE)
                .assured("an unparametrized relay is one unit")
                .clone();
            let [free, waiting] = [false, true].map(|waits| {
                let relay = relay.clone();
                let unit = unit.clone();
                spawn(async move {
                    let RelayUnderTest {
                        runtime,
                        domain,
                        relay,
                        ..
                    } = &*relay;
                    if waits {
                        drop(runtime.begin_relay_wait(domain, relay, &unit));
                    } else {
                        runtime.count_free_relay_send(domain, relay, &unit, Instant::now());
                    }
                })
            });
            unit.waits().end();
            free.await.assured(JOINS);
            waiting.await.assured(JOINS);

            let metrics = &relay.runtime.inner.metrics;
            let left = metrics.relay_unit_waits(&relay.domain, &relay.relay);
            assert!(left.is_empty(), "the relay ended and keeps {left:?}");
        });
    });
}
