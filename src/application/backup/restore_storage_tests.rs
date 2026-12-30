//! Restore staging maintenance while graph memory is full.

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{DataKind, Executor};
use nervix_primitives::time::timeout;
use nervix_recovery::Discarded as _;

use crate::application::test_fixtures::{TestService, build_test_service_with_executor};

#[nervix_primitives::test]
async fn a_full_node_reclaims_restore_staging_when_a_sweep_is_due() {
    let executor = Executor::default();
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service_with_executor(false, executor.clone()).await;
    let data = executor
        .try_reserve(DataKind::Source, executor.data_limits().data.as_u64())
        .assured("the fixture holds its Data limit");
    let before = executor.data_memory();

    timeout(
        Duration::from_secs(5),
        service.sweep_restore_checkpoint_staging(),
    )
    .await
    .assured("a sweeper completes on a node at Data");

    assert_eq!(completed_sweeps(&service), 1);
    let after = executor.data_memory();
    assert_eq!(after.total_bytes, before.total_bytes);
    assert_eq!(after.granted, before.granted);
    drop(data);
    std::fs::remove_dir_all(&path).discarded("the throwaway test database may already be gone");
}

/// The maintenance sweeps the service's node reports as completed.
fn completed_sweeps(service: &crate::application::session_service::SessionServiceImpl) -> u64 {
    let exposition = service.inner.runtime.metrics().prometheus_text();
    let sample = exposition
        .lines()
        .find_map(|line| line.strip_prefix("nervix_restore_staging_sweeps_total "))
        .assured("every node reports its completed restore maintenance sweeps");
    sample.parse().assured("a counter sample is a whole number")
}
