//! A fully qualified path resolves to the same catch.
pub fn run(job: impl FnOnce()) -> bool {
    ::std::panic::catch_unwind(::std::panic::AssertUnwindSafe(job)).is_ok()
}
