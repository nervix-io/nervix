//! What an attempt at a write proves about its rows.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Judging whether the rows of a write are in the table, from what its latest attempt
//!   showed and from whether an earlier one may have reached Snowflake.
//! - **Depends on.** Nothing.
//! - **Must not know.** How an answer is read, why a statement failed, or when a write is made
//!   again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the judgment about the rows of a write")
)]

use std::num::NonZeroU64;

/// What the latest attempt at a write shows about its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    /// The insert finished and states this many appended rows.
    Appended(u64),
    /// The insert failed or was cancelled, so it appended nothing.
    Failed,
    /// Snowflake did not take the request of this attempt.
    NotTaken,
    /// Nothing certain.
    Unclear,
}

/// What is known of a write after an attempt at it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteState {
    /// All of its rows are in the table.
    Written,
    /// None of its rows is in the table.
    NotWritten,
    /// Its rows may be in the table, so only the same write under the same key may be made.
    Open,
}

impl WriteState {
    /// What is known of a write of `rows` rows once its latest attempt gave `evidence`. `may_have`
    /// says whether Snowflake may have taken the write in an earlier attempt.
    pub fn after(evidence: Evidence, rows: NonZeroU64, may_have: bool) -> Self {
        match evidence {
            Evidence::Appended(stated) if stated == rows.get() => Self::Written,
            // The guard does not look at the rows, so it lets all of them through or none.
            Evidence::Appended(0) => Self::NotWritten,
            // No insert of these rows can append another number of them.
            Evidence::Appended(_) => Self::Open,
            // A repeated insert is not made again after it has succeeded, so one that was made and
            // failed has never succeeded.
            Evidence::Failed => Self::NotWritten,
            // The refusal of this request says nothing about an earlier one.
            Evidence::NotTaken if may_have => Self::Open,
            Evidence::NotTaken => Self::NotWritten,
            Evidence::Unclear => Self::Open,
        }
    }
}

#[cfg(kani)]
mod kani_proofs;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroU64;

    use super::{Evidence, WriteState};

    #[test]
    fn a_write_stays_open_until_an_answer_settles_it() {
        let rows = NonZeroU64::new(2).expect("two rows are some");
        let mut may_have = false;
        for (evidence, state) in [
            // The first answer was lost.
            (Evidence::Unclear, WriteState::Open),
            // The next request was refused, which says nothing about the first one.
            (Evidence::NotTaken, WriteState::Open),
            // Another number of rows than the write has proves nothing.
            (Evidence::Appended(1), WriteState::Open),
            (Evidence::Appended(3), WriteState::Open),
            (Evidence::Appended(2), WriteState::Written),
        ] {
            assert_eq!(
                WriteState::after(evidence, rows, may_have),
                state,
                "{evidence:?}"
            );
            may_have = true;
        }
    }

    #[test]
    fn a_write_that_was_not_made_is_known_to_be_missing() {
        for may_have in [false, true] {
            for evidence in [Evidence::Failed, Evidence::Appended(0)] {
                assert_eq!(
                    WriteState::after(evidence, NonZeroU64::MIN, may_have),
                    WriteState::NotWritten,
                    "{evidence:?}"
                );
            }
        }
        assert_eq!(
            WriteState::after(Evidence::NotTaken, NonZeroU64::MIN, false),
            WriteState::NotWritten
        );
    }
}
