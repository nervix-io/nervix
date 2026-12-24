//! Reading a task's panic out of its join error recovers from the panic.
pub fn finished<T>(ended: Result<T, nervix_lint_fixtures::tokio::task::JoinError>) -> Option<T> {
    match ended {
        Ok(value) => Some(value),
        Err(ended) if ended.is_panic() => None,
        Err(_cancelled) => None,
    }
}
