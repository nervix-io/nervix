//! Only the process endpoint sets the panic hook: a client boundary installing one is refused.
#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        client,
        reason = "a binding's entry turns a panic into the host's fatal client error"
    )
)]
pub fn enter() {
    std::panic::set_hook(Box::new(|_| {}));
}
