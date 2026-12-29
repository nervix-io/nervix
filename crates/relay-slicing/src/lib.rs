//! How many rows of a batch travel next: the position of contiguous relay pieces under changing
//! receiver bounds, and the rows whose records a room holds.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Judging a selected part by its size, shrinking an unadmitted range, advancing a
//!   confirmed prefix exactly once, and counting the rows whose records fit in a room.
//! - **Depends on.** Typed receive bounds, byte sizes and integer row counts.
//! - **Must not know.** Arrow, how a record is stored, graph policy or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the relay re-slice cursor")
)]

use std::num::NonZeroU64;

use meticulous::OptionExt as _;
use nervix_models::PeerReceiveBounds;

mod record_sizes;

pub use record_sizes::RecordSizes;

/// What the cursor made of the size of the part it selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayPartFit {
    /// The part is within the bounds its receiver named, or the receiver named none.
    Fits,
    /// The part was too large. The cursor selects a shorter one from the same row on.
    Cut,
    /// The part is one row, which is too large by itself.
    RowTooLarge,
}

/// The rows of one batch its receiver admitted, and the part to send next.
///
/// Three sizes decide how many rows one part may carry: what the part decodes into, what its
/// encoded body takes, and what describing its rows takes. The receiver names its bounds for the
/// first two, so [`Self::fit_decoded`] and [`Self::fit_body`] judge a part before it is sent. A
/// refused description names no bound a part could be judged by, so it shortens the part at once.
///
/// A refusal never advances the cursor. Only confirmed admission advances its prefix.
pub struct RelaySliceCursor {
    rows: usize,
    admitted: usize,
    length: usize,
    bounds: Option<PeerReceiveBounds>,
}

impl RelaySliceCursor {
    pub fn new(rows: usize) -> Self {
        Self {
            rows,
            admitted: 0,
            length: rows,
            bounds: None,
        }
    }
    pub fn admitted_rows(&self) -> usize {
        self.admitted
    }
    pub fn total_rows(&self) -> usize {
        self.rows
    }
    pub fn part_rows(&self) -> usize {
        self.length
    }
    pub fn refuse(&mut self, bounds: PeerReceiveBounds) {
        self.bounds = Some(match self.bounds {
            Some(current) => current.intersection(bounds),
            None => bounds,
        });
    }
    /// Judge the selected part, which decodes into `bytes`.
    pub fn fit_decoded(&mut self, bytes: u64) -> RelayPartFit {
        match self.bounds {
            Some(bounds) => self.fit(bytes, bounds.relay_decoded_bytes),
            None => RelayPartFit::Fits,
        }
    }
    /// Judge the selected part, whose encoded body takes `bytes`.
    pub fn fit_body(&mut self, bytes: u64) -> RelayPartFit {
        match self.bounds {
            Some(bounds) => self.fit(bytes, bounds.relay_batch_bytes),
            None => RelayPartFit::Fits,
        }
    }
    fn fit(&mut self, bytes: u64, bound: NonZeroU64) -> RelayPartFit {
        if bytes <= bound.get() {
            return RelayPartFit::Fits;
        }
        if self.shrink() {
            RelayPartFit::Cut
        } else {
            RelayPartFit::RowTooLarge
        }
    }
    /// Select the first half of the part, or return `false` when it is a single row.
    pub fn shrink(&mut self) -> bool {
        if self.length <= 1 {
            return false;
        }
        self.length /= 2;
        true
    }
    pub fn admit(&mut self) {
        self.admitted = self
            .admitted
            .checked_add(self.length)
            .assured("the selected range is within this batch");
        self.length = self.length.min(
            self.rows
                .checked_sub(self.admitted)
                .assured("admitted rows never exceed the batch"),
        );
    }
}

#[cfg(kani)]
mod kani_proofs;
#[cfg(test)]
mod properties;
