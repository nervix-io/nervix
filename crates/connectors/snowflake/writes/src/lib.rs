//! Which rows the Snowflake emitter writes with one statement, and what an attempt at such a write
//! proves about its rows.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Cutting rows into runs that one statement each can carry, and judging after an
//!   attempt at a write whether its rows are in the table.
//! - **Depends on.** Nothing.
//! - **Must not know.** SQL, Arrow, how a row is measured, how an answer is read, or when a write is
//!   made again.
//!
//! A wrong answer here would lose rows or write them twice. The two decisions stand apart from the
//! connector, so that the verifier can check them for every input without compiling its drivers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the decisions about the writes of the connector"
    )
)]

mod runs;
mod settlement;

pub use runs::{MAX_CONSTANTS, Placed, RowNeeds, Runs};
pub use settlement::{Evidence, WriteState};
