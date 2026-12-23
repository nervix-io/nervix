//! Each declared panic boundary uses the panic operations its kind allows, from its own body or a
//! closure it writes.
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind, set_hook};

#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        process,
        reason = "the executable's endpoint reports a panic and ends the process"
    )
)]
pub fn install() {
    set_hook(Box::new(|_| std::process::abort()));
}

#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        client,
        reason = "a binding's entry turns a panic into the host's fatal client error"
    )
)]
pub fn enter(work: impl FnOnce() -> u32) -> Option<u32> {
    let contain = |work| catch_unwind(AssertUnwindSafe(work));
    contain(work).ok()
}

#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        guest,
        reason = "the guest's entry turns its own panic into its documented trap"
    )
)]
pub fn guest(work: impl FnOnce() -> u32) -> u32 {
    catch_unwind(AssertUnwindSafe(work)).unwrap_or(0)
}

#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        join,
        reason = "the join re-raises in its awaiting task a panic the runtime caught"
    )
)]
pub fn joined<T>(ended: Result<T, nervix_lint_fixtures::tokio::task::JoinError>) -> Option<T> {
    match ended {
        Ok(value) => Some(value),
        Err(ended) => match ended.try_into_panic() {
            Ok(payload) => resume_unwind(payload),
            Err(_cancelled) => None,
        },
    }
}
