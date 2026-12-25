//! The pause a pool slot waits out before it dials again, on a paused clock.
//!
//! Layer: test harness.
//!
//! - **Owns.** The back-off of a slot's pause, its early end when a member is reported live again,
//!   and the first delay as the least spacing between two dials.
//! - **Depends on.** The production slot pause of a bound transport and the shared back-off.
//! - **Must not know.** Dialing, sockets or what a connection carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_models::{ClusterNodeName, NodeEndpoint};
use nervix_primitives::time::{Instant, timeout};

use super::{OutboundDial, OutboundTarget, RetryBackoff};
use crate::{PoolClass, TransportOptions};

fn options() -> TransportOptions {
    TransportOptions {
        reconnect_backoff: Duration::from_millis(200),
        max_reconnect_backoff: Duration::from_secs(5),
        ..TransportOptions::default()
    }
}

/// A target of a peer that nothing dials, whose slots only pause.
fn undialled_target() -> OutboundTarget {
    OutboundTarget::new(
        &ClusterNodeName::parse("node-c").assured("the test's node name is valid"),
        NodeEndpoint::new("localhost", 1),
        OutboundDial::Advertised,
    )
}

/// A back-off whose next pause is its five-second ceiling, as after a run of failed dials.
fn grown_backoff(options: &TransportOptions) -> RetryBackoff {
    let mut backoff = RetryBackoff::new(options);
    for _ in 0..5 {
        backoff.next_pause(options);
    }
    backoff
}

#[nervix_primitives::test(start_paused = true)]
async fn a_pause_nothing_ends_early_runs_its_whole_length() {
    let options = options();
    let fixture = crate::tests::bound_transports_with_options(options.clone()).await;
    let target = undialled_target();
    let slot = &target.slots(PoolClass::Management)[0];
    let mut backoff = grown_backoff(&options);

    let started = Instant::now();
    assert!(
        fixture
            .transport_a
            .inner
            .pause_before_redial(slot, &slot.redial, &mut backoff)
            .await
    );
    assert_eq!(started.elapsed(), Duration::from_secs(5));
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn a_member_reported_live_again_is_dialled_at_once_after_the_first_delay() {
    let options = options();
    let fixture = crate::tests::bound_transports_with_options(options.clone()).await;
    let target = undialled_target();
    let slot = &target.slots(PoolClass::Management)[0];
    let mut backoff = grown_backoff(&options);

    let started = Instant::now();
    let pause = fixture
        .transport_a
        .inner
        .pause_before_redial(slot, &slot.redial, &mut backoff);
    let mut pause = std::pin::pin!(pause);
    assert!(
        timeout(Duration::from_secs(1), &mut pause).await.is_err(),
        "the five-second pause is still running"
    );
    target.redial();
    assert!(pause.await);
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(1),
        "a report after the first delay ends the pause at once"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn a_member_reported_live_again_is_dialled_at_its_endpoint_and_its_announced_address() {
    let options = options();
    let fixture = crate::tests::bound_transports_with_options(options.clone()).await;
    let state = &fixture.transport_a.inner;
    let target = undialled_target();
    let slot = &target.slots(PoolClass::Management)[0];
    let mut endpoint_backoff = grown_backoff(&options);
    let mut announced_backoff = grown_backoff(&options);

    let started = Instant::now();
    let endpoint = state.pause_before_redial(slot, &slot.redial, &mut endpoint_backoff);
    let mut endpoint = std::pin::pin!(endpoint);
    let announced = state.pause_before_redial(slot, &slot.redial_announced, &mut announced_backoff);
    let mut announced = std::pin::pin!(announced);
    assert!(
        timeout(Duration::from_secs(1), async {
            nervix_primitives::select! {
                _ = &mut endpoint => {}
                _ = &mut announced => {}
            }
        })
        .await
        .is_err(),
        "both five-second pauses are still running"
    );
    target.redial();
    assert!(endpoint.await);
    assert!(announced.await);
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(1),
        "one report ends both pauses"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn a_report_within_the_first_delay_waits_for_the_least_spacing() {
    let options = options();
    let fixture = crate::tests::bound_transports_with_options(options.clone()).await;
    let target = undialled_target();
    let slot = &target.slots(PoolClass::Management)[0];
    let mut backoff = grown_backoff(&options);

    let started = Instant::now();
    let pause = fixture
        .transport_a
        .inner
        .pause_before_redial(slot, &slot.redial, &mut backoff);
    let mut pause = std::pin::pin!(pause);
    assert!(
        timeout(Duration::from_millis(50), &mut pause)
            .await
            .is_err()
    );
    target.redial();
    target.redial();
    assert!(pause.await);
    assert_eq!(
        started.elapsed(),
        Duration::from_millis(200),
        "reports within the first delay never dial sooner than it"
    );
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[nervix_primitives::test(start_paused = true)]
async fn a_retired_slot_ends_its_pause_without_dialing() {
    let options = options();
    let fixture = crate::tests::bound_transports_with_options(options.clone()).await;
    let target = undialled_target();
    let slot = &target.slots(PoolClass::Management)[0];
    let mut backoff = grown_backoff(&options);

    let pause = fixture
        .transport_a
        .inner
        .pause_before_redial(slot, &slot.redial, &mut backoff);
    let mut pause = std::pin::pin!(pause);
    assert!(timeout(Duration::from_secs(1), &mut pause).await.is_err());
    slot.cancel.cancel();
    assert!(!pause.await, "a retired slot does not dial again");
    fixture
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    fixture
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}
