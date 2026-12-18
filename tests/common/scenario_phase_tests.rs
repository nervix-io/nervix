//! Regressions for the slot time a run's utilization is measured against.
//!
//! Layer: test harness.
//! - **Owns.** The slot time a run had while its pool kept one size and after it grew, and how
//!   the suite summary names a grown run's slots.
//! - **Depends on.** The run-slot time the suite measurement keeps and the paused test clock.
//! - **Must not know.** How the pool grows or what its scenarios do. The suite measurement itself
//!   is process-wide and belongs to the one run of a scenario process, so these tests never begin
//!   one.

use std::time::Duration;

use nervix_primitives::time::Instant;

use crate::scenario_phase::RunSlotTime;

#[nervix_primitives::test(start_paused = true)]
async fn a_run_that_never_grows_had_its_slots_for_its_whole_length() {
    let slots = RunSlotTime::began(24, Instant::now());
    nervix_primitives::time::advance(Duration::from_secs(10)).await;

    assert_eq!(slots.until(Instant::now()), Duration::from_secs(240));
    assert_eq!(slots.to_string(), "24");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_grown_run_had_the_slot_time_of_each_size_for_as_long_as_it_held_it() {
    let mut slots = RunSlotTime::began(4, Instant::now());
    nervix_primitives::time::advance(Duration::from_secs(10)).await;
    slots.grew_to(8, Instant::now());
    nervix_primitives::time::advance(Duration::from_secs(10)).await;

    // Ten seconds on four slots, then ten on eight.
    assert_eq!(slots.until(Instant::now()), Duration::from_secs(120));
    assert_eq!(slots.to_string(), "8, grown from 4");
    slots.grew_to(12, Instant::now());
    nervix_primitives::time::advance(Duration::from_secs(5)).await;
    assert_eq!(slots.until(Instant::now()), Duration::from_secs(180));
    assert_eq!(slots.to_string(), "12, grown from 4");
}
