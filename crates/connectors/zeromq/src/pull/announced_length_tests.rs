//! A Bolero property over the frame lengths a peer announces to a ZeroMQ PULL ingestor.
//!
//! Layer: test harness.
//! - **Owns.** Generated messages of one to three frames whose announced lengths straddle the
//!   client's `max_message_size`, and the documented rule that decides which of them the ingestor
//!   reads: a message counts its frames' bytes and 32 bytes for each frame.
//! - **Depends on.** The production PULL ingestor on a loopback socket and the scripted peer.
//! - **Must not know.** The driver's decoder.

use std::{
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector_fake::FakeIngestorHost;
use nervix_primitives::{net::TcpListener, select, time::timeout};

use super::*;
use crate::scripted_peer::ScriptedPeer;

/// The client's `max_message_size` in every case: room for a peer's `READY` and a few frames.
const MAX_MESSAGE_SIZE: u64 = 1024;

/// What each frame counts towards `max_message_size` beyond its bytes, as the ZeroMQ manual states
/// it.
const FRAME_OVERHEAD: u64 = 32;

/// How long a case waits for its message, or for the ingestor to close its peer's connection.
const BOUND: Duration = Duration::from_secs(10);

/// The length a peer announces for one frame.
#[derive(Debug, bolero::TypeGenerator)]
enum Announced {
    /// A short frame of this many bytes.
    Short(u8),
    /// A frame announcing the largest length a lone frame may have, moved by this many bytes.
    NearTheLimit(i8),
    /// A frame announcing any length, most of them beyond every limit.
    Any(u64),
}

impl Announced {
    fn length(&self) -> u64 {
        match self {
            Self::Short(length) => u64::from(*length),
            Self::NearTheLimit(offset) => MAX_MESSAGE_SIZE
                .checked_sub(FRAME_OVERHEAD)
                .assured("the limit holds one frame's handle")
                .checked_add_signed(i64::from(*offset))
                .assured("an offset of at most 128 bytes stays above zero around the limit"),
            Self::Any(length) => *length,
        }
    }
}

/// One message a scripted peer sends: one to three frames.
#[derive(Debug, bolero::TypeGenerator)]
struct Message {
    #[generator(bolero::generator::produce_with::<Vec<Announced>>().len(1_usize..=3))]
    frames: Vec<Announced>,
}

impl Message {
    fn lengths(&self) -> Vec<u64> {
        self.frames.iter().map(Announced::length).collect()
    }

    /// The frame that takes the message past `max_message_size`, or `None` when the whole message
    /// fits: each frame counts its bytes and its handle.
    fn refused_at(lengths: &[u64]) -> Option<usize> {
        let mut size = 0u64;
        for (index, length) in lengths.iter().enumerate() {
            let grown = size
                .checked_add(FRAME_OVERHEAD)
                .and_then(|size| size.checked_add(*length));
            match grown {
                Some(grown) if grown <= MAX_MESSAGE_SIZE => size = grown,
                _ => return Some(index),
            }
        }
        None
    }

    /// The bytes a frame at `index` carries.
    fn body(index: usize, length: u64) -> Vec<u8> {
        let length = usize::try_from(length).assured("an admitted frame fits the limit");
        let byte = u8::try_from(index).assured("a message has at most three frames");
        vec![byte; length]
    }

    /// Sends the message from a new peer and checks that the ingestor reads its first frame when
    /// the message fits, and otherwise closes the peer's connection without reading anything of it.
    async fn check(&self, ingestor: &mut ZeroMqPullIngestor, host: &IngestorHost, at: SocketAddr) {
        let lengths = self.lengths();
        let refused_at = Self::refused_at(&lengths);
        let mut peer = ScriptedPeer::connect(at).await;
        peer.greet().await;
        peer.ready("PUSH").await;
        for (index, length) in lengths.iter().enumerate() {
            let more = index.checked_add(1).assured("at most three frames") < lengths.len();
            if refused_at == Some(index) {
                peer.announce_message_frame(more, *length).await;
                break;
            }
            peer.send_message_frame(more, &Self::body(index, *length))
                .await;
        }

        // The socket decodes a peer's frames only while the ingestor reads.
        let cancellation = IngestorReadCancellation::new();
        let mut read = ingestor.next_batch(
            host,
            IngestorBatchRequest {
                max_messages: NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &cancellation,
        );
        if refused_at.is_some() {
            select! {
                _ = &mut read => panic!("the ingestor read a message past its limit: {lengths:?}"),
                closed = peer.closed_within(BOUND) => assert!(
                    closed,
                    "the socket kept the connection of a peer whose message {lengths:?} exceeds \
                     its limit"
                ),
            }
            return;
        }
        let batch = timeout(BOUND, read)
            .await
            .assured("a message within the limit arrives")
            .assured("the read succeeds");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the read returns the message {lengths:?}");
        };
        let payloads: Vec<&[u8]> = messages.iter().map(IngestorMessage::payload).collect();
        let first = Self::body(0, *lengths.first().assured("a message has a frame"));
        assert_eq!(payloads, vec![first.as_slice()], "message {lengths:?}");
    }
}

/// One bound PULL ingestor that every case sends a message to from a peer of its own.
struct Fixture {
    runtime: nervix_primitives::runtime::Runtime,
    ingestor: std::cell::RefCell<ZeroMqPullIngestor>,
    host: IngestorHost,
    at: SocketAddr,
}

impl Fixture {
    fn bound() -> Self {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("property runtime opens");
        let host = FakeIngestorHost::default().host();
        let (ingestor, at) = runtime.block_on(async {
            let holder = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                .await
                .assured("loopback has a free port");
            let at = holder
                .local_addr()
                .assured("a bound listener has an address");
            drop(holder);
            let plan = ZeroMqPullIngestorPlan::new(vec![
                ClientConfigEntry {
                    key: "addr".to_string(),
                    value: format!("tcp://{at}"),
                },
                ClientConfigEntry {
                    key: "bind".to_string(),
                    value: "true".to_string(),
                },
                ClientConfigEntry {
                    key: "max_message_size".to_string(),
                    value: MAX_MESSAGE_SIZE.to_string(),
                },
            ]);
            let mut ingestor = ZeroMqPullIngestor::open(plan, &host, 0)
                .await
                .assured("the plan is valid");
            ingestor
                .resume(&host)
                .await
                .assured("the free loopback port binds");
            (ingestor, at)
        });
        Self {
            runtime,
            ingestor: std::cell::RefCell::new(ingestor),
            host,
            at,
        }
    }

    fn check(&self, message: &Message) {
        let mut ingestor = self.ingestor.borrow_mut();
        self.runtime
            .block_on(message.check(&mut ingestor, &self.host, self.at));
    }
}

#[test]
fn bolero_a_peer_message_is_read_only_within_max_message_size() {
    assert_eq!(
        u64::try_from(zeromq::SocketOptions::FRAME_OVERHEAD).assured("a handle's size fits u64"),
        FRAME_OVERHEAD,
        "the driver counts the per-frame handle the ZeroMQ manual states"
    );
    // A case that panics fails the property, so no later case relies on what it left behind, and
    // every case sends from a peer of its own.
    let fixture = std::panic::AssertUnwindSafe(Fixture::bound());

    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<Message>()
        .for_each(|message| fixture.check(message));
}
