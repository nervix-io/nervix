//! Unit tests for password redaction and buffer clearing at the client-core boundary.

use crate::{ConnectOptions, tests::test_client};

#[nervix_primitives::test]
async fn connect_options_and_execution_handle_debug_redact_passwords() {
    let options = ConnectOptions::default().with_basic_auth("operator", "connect-secret-marker-77");
    let options_debug = format!("{options:?}");
    assert!(
        !options_debug.contains("connect-secret-marker-77"),
        "ConnectOptions Debug must not expose the password: {options_debug}"
    );
    assert!(options_debug.contains("<redacted>"));

    let mut cleared = options;
    cleared.clear_password();
    assert!(cleared.password.is_none());

    let client = test_client("tenant_a");
    let handle = client
        .prepare_execution("CREATE USER sam WITH PASSWORD 'handle-secret-marker-88';")
        .await;
    let handle_debug = format!("{handle:?}");
    assert!(
        !handle_debug.contains("handle-secret-marker-88"),
        "ExecutionHandle Debug must not expose a password literal: {handle_debug}"
    );
    assert!(handle_debug.contains("<redacted>"));
}
