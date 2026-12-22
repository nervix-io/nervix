//! A catch below the process's top level contains a panic its code may have left state behind.
pub fn run(job: impl FnOnce()) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)).is_ok()
}
