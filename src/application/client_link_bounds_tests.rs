//! Tests of what a node's client link frames carry within its relay bounds.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the smallest relay bound that carries a forwarded batch and a delivery
//!   chunk on both sides of a link, of the refusal of a bound one byte below it, naming the
//!   setting it judged, and of what the frames carry within the declared default bounds.
//! - **Depends on.** The client link bounds, the two frames' owners and the two settings.
//! - **Must not know.** How the links use these sizes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::{NonZeroU32, NonZeroU64};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{OperationLimits, RelayEncodedBytes};
use nervix_interconnect::RelayBatchBytes;
use nervix_models::SettingDefinition as _;
use ubyte::ByteUnit;

use super::{ClientLinkBounds, ClientLinkBoundsError};
use crate::application::{client_consumers, client_producers};

/// The most bytes one delivery chunk carries, however large the bound.
const MOST_CHUNK_BYTES: u32 = 1024 * 1024;

/// The bound one byte below `bound`.
fn one_byte_below(bound: ByteUnit) -> ByteUnit {
    let bytes = bound
        .as_u64()
        .checked_sub(1)
        .assured("the smallest bound holds an envelope and a byte beside it");
    ByteUnit::Byte(bytes)
}

/// The smallest bound carries one forwarded batch and one delivery chunk whichever side of a link
/// it bounds, and the larger of the two envelopes leaves exactly one byte beside it.
#[test]
fn the_smallest_bound_carries_a_batch_and_a_chunk_on_both_sides() {
    let smallest = ClientLinkBounds::smallest_bound();

    let bounds = ClientLinkBounds::new(smallest, smallest)
        .assured("the smallest bound carries a frame of each kind");

    assert_eq!(bounds.largest_sent_batch(), bounds.largest_received_batch());
    assert_eq!(bounds.largest_sent_chunk(), bounds.largest_received_chunk());
    let batch_is_one_byte = bounds.largest_sent_batch() == NonZeroU64::MIN;
    let chunk_is_one_byte = bounds.largest_sent_chunk() == NonZeroU32::MIN;
    assert!(
        batch_is_one_byte || chunk_is_one_byte,
        "the smallest bound leaves one byte beside the larger envelope, not {} and {}",
        bounds.largest_sent_batch(),
        bounds.largest_sent_chunk()
    );
}

/// One byte below the smallest bound, a frame of at least one kind carries nothing.
#[test]
fn one_byte_below_the_smallest_bound_a_frame_carries_nothing() {
    let below = one_byte_below(ClientLinkBounds::smallest_bound()).as_u64();

    let batch = client_producers::largest_forwarded_batch_within(below);
    let chunk = client_consumers::largest_delivery_chunk_within(below);

    assert!(
        batch.is_none() || chunk.is_none(),
        "a bound of {below} bytes carries a batch of {batch:?} and a chunk of {chunk:?}"
    );
}

/// A committed relay batch bound one byte below the smallest is refused, naming its setting, its
/// value and the smallest value that works.
#[test]
fn a_relay_batch_bound_one_byte_below_the_smallest_is_refused_naming_it() {
    let smallest = ClientLinkBounds::smallest_bound();
    let below = one_byte_below(smallest);

    let Err(refused) = ClientLinkBounds::new(OperationLimits::default().relay_encoded_bytes, below)
    else {
        panic!("a relay batch bound of {below} carries no client link frame");
    };

    assert_eq!(
        *refused.current_context(),
        ClientLinkBoundsError::BelowSmallestFrame {
            setting: RelayBatchBytes::NAME,
            bound: below,
            smallest,
        }
    );
    assert_eq!(
        refused.current_context().to_string(),
        format!(
            "interconnect-relay-batch-bytes ({below}) cannot carry one client link frame; the \
             smallest value that does is {smallest}"
        )
    );
}

/// A relay encoded limit one byte below the smallest is refused naming that limit, judged before
/// the relay batch bound that defaults to it and never exceeds it.
#[test]
fn a_relay_encoded_limit_one_byte_below_the_smallest_is_refused_naming_it() {
    let smallest = ClientLinkBounds::smallest_bound();
    let below = one_byte_below(smallest);

    let Err(refused) = ClientLinkBounds::new(below, below) else {
        panic!("a relay encoded limit of {below} carries no client link frame");
    };

    assert_eq!(
        *refused.current_context(),
        ClientLinkBoundsError::BelowSmallestFrame {
            setting: RelayEncodedBytes::NAME,
            bound: below,
            smallest,
        }
    );
}

/// Within the declared default bounds a frame carries a batch of all but its envelope and a chunk
/// of the one MiB a stream sends at most.
#[test]
fn the_default_bounds_carry_a_frame_less_its_envelope_and_chunks_of_one_mebibyte() {
    let limit = OperationLimits::default().relay_encoded_bytes;

    let bounds = ClientLinkBounds::new(limit, limit)
        .assured("the declared default bounds carry client link frames");

    assert_eq!(
        Some(bounds.largest_received_batch()),
        client_producers::largest_forwarded_batch_within(limit.as_u64())
    );
    assert_eq!(bounds.largest_sent_batch(), bounds.largest_received_batch());
    assert_eq!(bounds.largest_received_chunk().get(), MOST_CHUNK_BYTES);
    assert_eq!(bounds.largest_sent_chunk().get(), MOST_CHUNK_BYTES);
}

/// The smallest bound is the value the node settings chapter and the client link frame scenarios
/// name. A change to either frame's layout moves it, and them with it.
#[test]
fn the_smallest_bound_is_the_value_the_chapter_and_scenarios_name() {
    assert_eq!(
        ClientLinkBounds::smallest_bound(),
        ByteUnit::Byte(144),
        "update docs/src/node-settings.md and \
         tests/features/cluster/client_link_frame_bounds.feature with the new smallest bound"
    );
}
