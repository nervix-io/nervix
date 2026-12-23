//! Fault injection for the real-process fatal shutdown scenarios.
//!
//! Layer: edges.
//! - **Owns.** The fixture's process-local controls for ending a service, stalling shutdown and
//!   turning the process's log sink into a full pipe.
//! - **Depends on.** The testing process's environment, its private marker and the service owner.
//! - **Must not know.** How the node reacts to a service ending, or how the watchdog works.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "controls real test processes")
)]

use std::{future::pending, os::fd::OwnedFd, path::PathBuf, time::Duration};

use futures_util::{Stream, StreamExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::sync::Arc;
use nix::{
    errno::Errno,
    fcntl::{FcntlArg, OFlag, fcntl},
    unistd::{dup2_stderr, dup2_stdout, pipe2, write},
};

use crate::{
    cluster::{ClusterHandle, GossipServerEnd},
    node_files::{NodeFile, NodeFileOperation, NodeFiles},
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the process fixture checks its private marker regularly"
    )
)]
const TRIGGER_POLL: Duration = Duration::from_millis(10);

pub(super) async fn wait_for_trigger(variable: &str) {
    take_trigger(variable).await;
}

/// Waits for the private marker `variable` names, and returns what the test wrote into it.
async fn take_trigger(variable: &str) -> String {
    let Some(location) = std::env::var_os(variable) else {
        return pending().await;
    };
    let trigger = PathBuf::from(location);
    while !trigger.is_file() {
        nervix_primitives::declare_timer!(
            cadence,
            "test process waits for its private fatal service trigger",
            nervix_primitives::time::sleep(TRIGGER_POLL)
        )
        .await;
    }
    let request = std::fs::read_to_string(&trigger).assured("the test writes its trigger whole");
    std::fs::remove_file(trigger).assured("the test's service-ending trigger is used once");
    request
}

/// Arms one injected storage fault each time the test writes `<file> <operation>`, for example
/// `resource-manifest read`, into the process's private marker.
pub(super) async fn fail_node_files_when_asked(files: NodeFiles) {
    loop {
        let request = take_trigger("NERVIX_TEST_NODE_FILE_FAULT_TRIGGER").await;
        let mut words = request.split_whitespace();
        let file = words
            .next()
            .and_then(|file| file.parse::<NodeFile>().ok())
            .assured("the test names a node-owned file family");
        let operation = words
            .next()
            .and_then(|operation| operation.parse::<NodeFileOperation>().ok())
            .assured("the test names a storage operation");
        tracing::info!(%file, %operation, "node file fault test armed an I/O error");
        files.fail_next(file, operation);
    }
}

pub(super) fn public_connections<T>(connections: impl Stream<Item = T>) -> impl Stream<Item = T> {
    connections.take_until(wait_for_trigger("NERVIX_TEST_FATAL_LISTENER_TRIGGER"))
}

pub(super) fn block_log_sink_if_asked() {
    if std::env::var_os("NERVIX_TEST_FATAL_BLOCK_LOG").is_some() {
        block_log_sink();
    }
}

pub(super) async fn gossip_service(
    end: impl Future<Output = GossipServerEnd>,
    cluster: Arc<ClusterHandle>,
) -> GossipServerEnd {
    let mut end = std::pin::pin!(end);
    nervix_primitives::select! {
        biased;
        reason = &mut end => reason,
        _ = wait_for_trigger("NERVIX_TEST_FATAL_GOSSIP_TRIGGER") => {
            cluster.stop_gossip_server().await.assured("the test ends the real gossip server");
            end.await
        },
    }
}

pub(super) async fn hold_phase(phase: &str) {
    if std::env::var("NERVIX_TEST_FATAL_STOP_STALL").as_deref() == Ok(phase) {
        tracing::info!(phase, "fatal shutdown test is holding the phase");
        pending::<()>().await;
    }
}

pub(super) async fn report_immediate_failure() {
    wait_for_trigger("NERVIX_TEST_FATAL_IMMEDIATE_TRIGGER").await;
    super::process_exit::fatal::inject_generator_failure();
}

pub(super) fn block_log_sink() {
    let (reader, writer) = pipe2(OFlag::O_CLOEXEC | OFlag::O_NONBLOCK)
        .assured("the isolated process can create a diagnostic pipe");
    fill_pipe(&writer);
    fcntl(&writer, FcntlArg::F_SETFL(OFlag::empty())).assured("the pipe accepts blocking writes");
    dup2_stdout(&writer).assured("the test process redirects stdout to the full pipe");
    dup2_stderr(&writer).assured("the test process redirects stderr to the full pipe");
    // Keep the reader open and idle. A blocked write can now end only when the process exits.
    nervix_primitives::task::spawn(async move {
        let _reader = reader;
        pending::<()>().await;
    });
}

fn fill_pipe(writer: &OwnedFd) {
    let bytes = [0; 4096];
    loop {
        match write(writer, &bytes) {
            Ok(_) | Err(Errno::EINTR) => {}
            Err(Errno::EAGAIN) => break,
            Err(error) => panic!("the test could not fill its diagnostic pipe: {error}"),
        }
    }
}
