//! A future's catch adapter contains the panic of the task it polls.
use nervix_lint_fixtures::futures_util::FutureExt as _;

pub async fn run(work: impl Future<Output = u32>) -> Option<u32> {
    std::panic::AssertUnwindSafe(work).catch_unwind().await.ok()
}
