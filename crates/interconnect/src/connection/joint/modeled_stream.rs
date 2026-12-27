//! Joint streams without a network, for the Shuttle checks.
//!
//! Layer: test harness.
//!
//! - **Owns.** The two directions of a joint stream as bounded channels, the difference between a
//!   direction its writer ended and one it dropped, and the node that answers at the other end.
//! - **Depends on.** The production answering end, the production handler table and the frame
//!   directions both ends of a joint stream are written against.
//! - **Must not know.** What the requests ask for, or which invariant a check asserts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::Pin;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{ChargedBytes, Executor, Reservation};
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::TaskTracker,
};
use nervix_recovery::Discarded as _;

use super::{
    FrameSink, FrameSource, JointConnection, JointStream,
    answering::{JointResponder, RelayAdmissionHandled, RelayRetirement, answer_joint_requests},
};
use crate::{
    ControlEnvelope, PoolClass, TransportError,
    observation::TransportObservations,
    request::{HandledResponse, RemoteRequestFailure, RequestEnvelope, RequestState},
    wire::RelayAdmissionRequest,
};

/// The frames a direction holds that its reader has yet to take, so a writer waits for its reader as
/// on a stream whose window is full.
const UNREAD_FRAMES: usize = 1;

/// The end of a direction that writes. Dropping it without ending the direction resets the stream.
pub(in crate::connection) struct ModeledWriter {
    /// Gone once the direction ended.
    frames: Option<mpsc::Sender<Vec<u8>>>,
    ended: Arc<AtomicBool>,
}

/// The end of a direction that reads. Dropping it resets the stream.
pub(in crate::connection) struct ModeledReader {
    frames: mpsc::Receiver<Vec<u8>>,
    ended: Arc<AtomicBool>,
}

/// One node's end of a joint stream.
struct ModeledEnd {
    writes: ModeledWriter,
    reads: ModeledReader,
}

impl ModeledEnd {
    /// The two ends of one stream.
    fn pair() -> [Self; 2] {
        let [first, second] = [(); 2].map(|()| {
            let (frames, taken) = mpsc::channel(UNREAD_FRAMES);
            let ended = Arc::new(AtomicBool::new(false));
            let writer = ModeledWriter {
                frames: Some(frames),
                ended: Arc::clone(&ended),
            };
            let reader = ModeledReader {
                frames: taken,
                ended,
            };
            (writer, reader)
        });
        [
            Self {
                writes: first.0,
                reads: second.1,
            },
            Self {
                writes: second.0,
                reads: first.1,
            },
        ]
    }
}

fn reset() -> Report<TransportError> {
    Report::new(TransportError::from(h2::Error::from(h2::Reason::CANCEL)))
}

impl FrameSink for ModeledWriter {
    async fn send(&mut self, frame: ChargedBytes) -> Result<(), Report<TransportError>> {
        let frames = self
            .frames
            .as_ref()
            .assured("an end writes no frame after it ended its direction");
        let sent = frames.send(frame.as_ref().to_vec()).await;
        sent.map_err(|_unread| reset())
    }

    fn end(&mut self) -> Result<(), Report<TransportError>> {
        self.ended.store(true, Ordering::Release);
        self.frames = None;
        Ok(())
    }
}

impl FrameSource for ModeledReader {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, Report<TransportError>> {
        match self.frames.recv().await {
            Some(frame) => Ok(Some(frame)),
            None if self.ended.load(Ordering::Acquire) => Ok(None),
            None => Err(reset()),
        }
    }
}

/// A node that answers the requests of modeled joint streams with the handlers registered there.
pub(in crate::connection) struct ModeledPeer {
    pub(in crate::connection) requests: RequestState,
    executor: Executor,
    class: PoolClass,
    /// The answering ends of the streams other nodes opened here.
    answering: TaskTracker,
}

struct ModeledResponder<'a> {
    peer: &'a ModeledPeer,
    asking: ClusterNodeName,
}

impl JointResponder for ModeledResponder<'_> {
    fn handle_request(
        &self,
        request: RequestEnvelope,
    ) -> Pin<Box<dyn Future<Output = HandledResponse> + Send + '_>> {
        Box::pin(async move {
            self.peer
                .requests
                .handle(
                    &self.peer.executor,
                    self.asking.clone(),
                    "localhost".to_owned(),
                    1,
                    request,
                )
                .await
        })
    }

    fn deliver_control(
        &self,
        _control: ControlEnvelope,
        _charge: Reservation,
    ) -> Pin<Box<dyn Future<Output = Result<(), RemoteRequestFailure>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }

    fn handle_relay_admission(
        &self,
        _cancel: bool,
        _request: RelayAdmissionRequest,
    ) -> Pin<
        Box<dyn Future<Output = Result<RelayAdmissionHandled, RemoteRequestFailure>> + Send + '_>,
    > {
        Box::pin(async { Err(RemoteRequestFailure::HandlerNotRegistered) })
    }

    fn finish_relay_retirement(&self, _retirement: RelayRetirement) {}
}

impl ModeledPeer {
    pub(in crate::connection) fn new(class: PoolClass) -> Self {
        Self {
            requests: RequestState::new(Arc::new(TransportObservations::default())),
            executor: Executor::default(),
            class,
            answering: TaskTracker::new(),
        }
    }

    /// Opens a joint stream from `asking` to `peer` over `connection`, and starts the peer's end of
    /// it, which `broken` resets.
    pub(in crate::connection) fn accept<Connection: JointConnection>(
        peer: &Arc<Self>,
        asking: ClusterNodeName,
        connection: Connection,
        broken: CancellationToken,
    ) -> JointStream<ModeledWriter, ModeledReader, Connection> {
        let [asking_end, answering_end] = ModeledEnd::pair();
        let peer = Arc::clone(peer);
        let tasks = peer.answering.clone();
        tasks.spawn(async move {
            let responder = ModeledResponder {
                peer: &peer,
                asking,
            };
            let answering = answer_joint_requests(
                &peer.executor,
                peer.class,
                answering_end.reads,
                answering_end.writes,
                &responder,
            );
            nervix_primitives::select! {
                biased;
                _ = broken.cancelled() => {}
                answered = answering => answered
                    .discarded("the asking end reports a stream that broke to each of its callers"),
            }
        });
        JointStream {
            requests: asking_end.writes,
            answers: asking_end.reads,
            connection,
        }
    }

    /// Waits until this node's end of every stream has ended, once no node opens another.
    pub(in crate::connection) async fn answered_every_stream(&self) {
        self.answering.close();
        self.answering.wait().await;
    }
}

pub(in crate::connection) fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test node name follows the public node-name grammar")
}
