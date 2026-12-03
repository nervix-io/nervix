//! Blocking admission checks through the actual consensus store.
//!
//! Layer: test harness.
//! - **Owns.** Evidence that the consensus store and ordinary I/O make progress when every
//!   connector permit is occupied.
//! - **Depends on.** The store harness, the blocking executor and a temporary database.
//! - **Must not know.** Connector transport behavior or node startup.

use std::time::Duration;

use fjall::Database;
use nervix_execution::{ExecutionConfig, Executor, MemoryClass};
use nervix_primitives::{sync::oneshot, task, time::timeout};

use super::{Harness, TestResult};

#[nervix_primitives::test]
async fn full_connector_admission_leaves_durable_append_state_write_and_file_read_available()
-> TestResult {
    let executor = Executor::new(ExecutionConfig {
        connector_blocking_permits: Some(std::num::NonZeroUsize::MIN),
        ..ExecutionConfig::default()
    })?;
    let mut consensus = Harness::with_executor(executor.clone()).await?;
    let directory = tempfile::tempdir()?;
    let input = directory.path().join("file");
    std::fs::write(&input, b"readable")?;
    let state = Database::builder(directory.path().join("state")).open()?;
    let values = state.keyspace("records", fjall::KeyspaceCreateOptions::default)?;
    let write = values.clone();

    let (entered, started) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let connector = executor.clone();
    let stalled = task::spawn(async move {
        connector
            .connector_blocking_permit()
            .await
            .run(
                connector.charge_nothing(MemoryClass::Commands),
                move |_, _| {
                    entered.send(()).expect("the test observes connector entry");
                    released.blocking_recv()
                },
            )
            .await
    });
    timeout(Duration::from_secs(10), started).await??;
    assert_eq!(executor.connector_blocking().available, 0);

    timeout(Duration::from_secs(10), async {
        consensus.append(1).await?;
        executor
            .run_blocking(
                executor.charge_nothing(MemoryClass::Commands),
                move |_, _| {
                    write.insert(b"checkpoint", b"written")?;
                    state.persist(fjall::PersistMode::SyncAll)
                },
            )
            .await??;
        let file = executor
            .run_blocking(
                executor.charge_nothing(MemoryClass::Commands),
                move |_, _| std::fs::read(input),
            )
            .await??;
        assert_eq!(file, b"readable");
        assert_eq!(
            values.get(b"checkpoint")?.as_deref(),
            Some(b"written".as_slice())
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    assert_eq!(executor.connector_blocking().available, 0);
    release.send(()).expect("the connector is still waiting");
    stalled.await???;
    Ok(())
}
