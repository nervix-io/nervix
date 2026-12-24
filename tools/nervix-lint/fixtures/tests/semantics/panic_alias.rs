//! A renamed import keeps the resolved catch it names.
use std::panic::{AssertUnwindSafe, catch_unwind as contain};

pub fn run(job: impl FnOnce()) -> bool {
    contain(AssertUnwindSafe(job)).is_ok()
}
