//! Resolution sees a browser timer through its WebAssembly binding.

pub fn unmarked(window: &nervix_lint_fixtures::web_sys::Window, delay_ms: i32) {
    let _timer = window.set_timeout_with_str_and_timeout_and_unused_0("", delay_ms);
}
