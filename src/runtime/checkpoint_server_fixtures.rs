//! A node that serves one checkpoint to another node and stops midway in every stream of it.
//!
//! Layer: test harness.
//!
//! - **Owns.** The checkpoint that node serves, the count and the hold of its streams, and the loss
//!   and the return of the connections between the two nodes.
//! - **Depends on.** Authenticated loopback transports with their stream handlers and membership,
//!   and the runtime's test fixtures.
//! - **Must not know.** Why the other node reads the checkpoint, or what it does once a stream
//!   breaks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, fmt::Debug, future::Future, pin::Pin, time::Duration};

use futures_util::{StreamExt as _, stream};
use meticulous::ResultExt as _;
use nervix_execution::Executor;
use nervix_interconnect::{
    FetchStateCheckpoint, InterconnectStreamRequest as _, StateSnapshotEnvelope,
    StreamHandlerError, StreamingResponse, Transport,
};
use nervix_models::CheckpointLineage;
use nervix_primitives::{sync::watch, time::timeout};

use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::test_fixtures::{connect_transports, named},
};

/// How long a test waits for something that has to happen. Far longer than any of it takes on a
/// loaded host.
pub(in crate::runtime) const PATIENCE: Duration = Duration::from_secs(30);

/// The checkpoint the node serves: the part it sends at once, and the part it holds.
const PARTS: [&[u8]; 2] = [b"what a reader gets at once, ", b"and what the node holds"];

/// A node that serves one checkpoint, and the node that reads it. Each lists the other as live,
/// until the test loses their connections.
pub(in crate::runtime) struct CheckpointServer {
    pub(in crate::runtime) transport: Transport,
    reader: Transport,
    /// How many streams of the checkpoint the reading node opened.
    opened: watch::Receiver<u64>,
    /// Whether the node sends the part it holds.
    finishing: watch::Sender<bool>,
}

impl CheckpointServer {
    /// Starts the node `name` and connects it with `reader`.
    pub(in crate::runtime) async fn start(
        authority: &TestCertificateAuthority,
        reader: &Transport,
        name: &str,
    ) -> Self {
        let transport = authority.interconnect("test", &named(name)).await;
        let (opening, opened) = watch::channel(0_u64);
        let (finishing, held) = watch::channel(false);
        let executor = Executor::default();
        transport
            .register_stream_handler::<FetchStateCheckpoint, _, _>(move |_context, _request| {
                let executor = executor.clone();
                let mut held = held.clone();
                opening.send_modify(|opened| *opened += 1);
                async move {
                    let [first, rest] = PARTS;
                    let first = executor
                        .charge_owned(nervix_execution::DataKind::Quiesce, first.to_vec())
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    let rest = executor
                        .charge_owned(nervix_execution::DataKind::Quiesce, rest.to_vec())
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    let rest = async move {
                        if held.wait_for(|finishing| *finishing).await.is_err() {
                            // The test is over, and so is this node.
                            std::future::pending::<()>().await;
                        }
                        Ok(rest)
                    };
                    let chunks =
                        stream::once(std::future::ready(Ok(first))).chain(stream::once(rest));
                    Ok(StreamingResponse::new(Self::description().length, chunks))
                }
            })
            .expect("the node serves its checkpoint once");
        connect_transports(reader, &transport);
        let server = Self {
            transport,
            reader: reader.clone(),
            opened,
            finishing,
        };
        server.connect();
        server
    }

    /// The bytes of the checkpoint.
    pub(in crate::runtime) fn checkpoint() -> Vec<u8> {
        PARTS.concat()
    }

    /// What the node says of its checkpoint, whose revision is 7.
    ///
    /// Non-security BLAKE3: describes a test checkpoint, so its reader can check what arrived.
    pub(in crate::runtime) fn description() -> StateSnapshotEnvelope {
        let checkpoint = Self::checkpoint();
        StateSnapshotEnvelope {
            lineage: CheckpointLineage::new(0),
            lsm: 7,
            length: u64::try_from(checkpoint.len()).assured("the checkpoint has a few bytes"),
            digest: *blake3::hash(&checkpoint).as_bytes(),
        }
    }

    /// Lists both nodes as live at both, so the reading node connects to this one.
    pub(in crate::runtime) fn connect(&self) {
        let both = BTreeSet::from([
            self.reader.node_id().clone(),
            self.transport.node_id().clone(),
        ]);
        self.reader.replace_live_nodes(&both);
        self.transport.replace_live_nodes(&both);
    }

    /// Loses the connections between the two nodes, as when this node no longer hears the other
    /// one, which goes on listing this node as live. This node refuses it every new connection
    /// until they [connect](Self::connect). Returns once the reading node has none left that could
    /// carry a stream.
    pub(in crate::runtime) async fn disconnect(&self) {
        let mut link = self.reader.link(self.transport.node_id());
        self.transport
            .replace_live_nodes(&BTreeSet::from([self.transport.node_id().clone()]));
        timeout(PATIENCE, async {
            while link.current().is_usable(FetchStateCheckpoint::CLASS) {
                nervix_primitives::task::consume_budget().await;
                assert!(
                    link.changed().await,
                    "the reading node's transport runs as long as the test"
                );
            }
        })
        .await
        .expect("the reading node notices that its connection is gone");
    }

    /// Takes this node out of the other one's live set, as membership does with a node that is gone.
    pub(in crate::runtime) fn leaves(&self) {
        self.reader
            .replace_live_nodes(&BTreeSet::from([self.reader.node_id().clone()]));
    }

    /// Lets the node send the rest of every stream from now on.
    pub(in crate::runtime) fn finish_streams(&self) {
        self.finishing.send_replace(true);
    }

    /// How many streams of the checkpoint the reading node opened so far.
    pub(in crate::runtime) fn opened_streams(&self) -> u64 {
        *self.opened.borrow()
    }

    /// Goes on with `reading` until it opened a stream of the checkpoint, which this node then
    /// holds midway.
    pub(in crate::runtime) async fn until_opened<T: Debug>(
        &self,
        reading: Pin<&mut impl Future<Output = T>>,
    ) {
        let mut opened = self.opened.clone();
        timeout(PATIENCE, async {
            nervix_primitives::select! {
                read = reading => panic!("the node holds its streams midway, found {read:?}"),
                opened = opened.wait_for(|opened| *opened > 0) => {
                    opened.expect("the node serves its checkpoint for as long as the test runs");
                }
            }
        })
        .await
        .expect("the reading node opens a stream of the checkpoint");
    }
}
