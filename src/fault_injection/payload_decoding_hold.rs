//! Holds the payload decoding through a codec before the value at a position.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The one-shot hold a scenario arms on the next payload decoding through one codec,
//!   the position of the value it holds before, and its observation and release.
//! - **Depends on.** Vocabulary identities and the shared pause barriers.
//! - **Must not know.** Codecs, how a payload is read or decoded, ingest groups or
//!   acknowledgements.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test payload decoding holds and their observations"
    )
)]

use meticulous::OptionExt as _;
use nervix_models::ModelName;
use nervix_primitives::sync::{Arc, atomic::Ordering};

use super::{FaultInjection, pause::TestPause};

/// A hold of the payload decoding through one codec before the value at a position.
#[derive(Debug)]
pub(super) struct PayloadDecodingHold {
    before_value: usize,
    pause: TestPause,
}

impl FaultInjection {
    /// Holds the next payload decoding through `codec` before the value at `before_value`, once.
    pub fn hold_payload_decoding(&self, codec: ModelName, before_value: usize) {
        self.inner.payload_decoding_holds.insert(
            codec,
            Arc::new(PayloadDecodingHold {
                before_value,
                pause: TestPause::default(),
            }),
        );
    }

    pub async fn wait_for_payload_decoding_hold(&self, codec: &ModelName) {
        let hold = self
            .inner
            .payload_decoding_holds
            .get(codec)
            .assured("the scenario arms this codec's decoding hold before waiting")
            .value()
            .clone();
        hold.pause.wait_until_reached().await;
    }

    pub fn release_payload_decoding_hold(&self, codec: &ModelName) {
        let hold = self
            .inner
            .payload_decoding_holds
            .get(codec)
            .assured("the scenario arms this codec's decoding hold before releasing it")
            .value()
            .clone();
        hold.pause.release();
    }

    /// The position of the value before which the next payload decoding through `codec` holds,
    /// while a hold is armed for it that no decoding has reached yet.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned decoding hold is read once per decoded set",
            key = "one test codec",
            bound = "one keyed read; the guard ends before the caller continues"
        )
    )]
    pub(crate) fn payload_decoding_hold(&self, codec: &ModelName) -> Option<usize> {
        let hold = self
            .inner
            .payload_decoding_holds
            .get(codec)
            .map(|hold| hold.value().clone())?;
        if hold.pause.claimed.load(Ordering::SeqCst) {
            return None;
        }
        Some(hold.before_value)
    }

    /// Holds the payload decoding through `codec` until the test releases it, once: a decoding
    /// that read every value before the armed position reaches the hold here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned decoding hold is claimed once",
            key = "one test codec",
            bound = "one keyed read and removal; guards end before the test-controlled wait"
        )
    )]
    pub(crate) async fn hold_payload_decoding_if_armed(&self, codec: &ModelName) {
        let Some(hold) = self
            .inner
            .payload_decoding_holds
            .get(codec)
            .map(|hold| hold.value().clone())
        else {
            return;
        };
        if hold.pause.claimed.swap(true, Ordering::SeqCst) {
            return;
        }
        hold.pause.reach();
        hold.pause.wait_until_released().await;
        self.inner.payload_decoding_holds.remove(codec);
    }
}
