//! One expectation cannot excuse two existing polls.

pub async fn wide(delay: std::time::Duration) {
    nervix_lint_fixtures::expect_lint!(
        nervix::undeclared_timer, "The fixture groups unrelated waits. https://app.clickup.com/t/86bd9gmrq", {
            nervix_lint_fixtures::time::sleep(delay).await;
            nervix_lint_fixtures::time::sleep(delay).await;
        }
    );
}
