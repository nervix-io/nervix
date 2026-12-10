//! A Bolero property over the frames a peer sends a ZeroMQ PULL ingestor once its handshake is
//! done.
//!
//! Layer: test harness.
//! - **Owns.** Generated sequences of messages with up to thousands of empty frames, second
//!   `READY` commands and commands of any bytes, and the rule that decides what the ingestor reads
//!   of them: every message before the peer's first command, while each fits the client's
//!   `max_message_size`, and then nothing more from that peer, whose connection the socket closes.
//! - **Depends on.** The production PULL ingestor on a loopback socket and the scripted peer.
//! - **Must not know.** The driver's decoder.

use std::{net::SocketAddr, num::NonZeroUsize, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{select, time::timeout};

use super::{
    property_ingestor::{FRAME_OVERHEAD, PropertyIngestor},
    *,
};
use crate::scripted_peer::ScriptedPeer;

/// The client's `max_message_size` in every case: room for a message of about 2,000 empty frames,
/// half of the most a generated message has.
const MAX_MESSAGE_SIZE: u64 = 65_536;

/// The most empty frames a generated message has after its first frame: 8 KiB of frames, as many as
/// one read of the socket holds.
const MOST_EMPTY_FRAMES: u16 = 4_096;

/// The most bytes a generated command holds.
const MOST_COMMAND_BYTES: usize = 64;

/// How long a case waits for a message, or for the socket to close its peer's connection.
const BOUND: Duration = Duration::from_secs(10);

/// A message whose first frame holds `first` bytes, followed by `empty_frames` empty frames.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedMessage {
    first: u8,
    #[generator(0_u16..=MOST_EMPTY_FRAMES)]
    empty_frames: u16,
}

impl GeneratedMessage {
    /// What the message counts against `max_message_size`: its first frame's bytes, and a frame's
    /// handle for the first frame and for each empty one.
    fn size(&self) -> u64 {
        let frames = u64::from(self.empty_frames)
            .checked_add(1)
            .assured("at most 4,097 frames");
        FRAME_OVERHEAD
            .checked_mul(frames)
            .and_then(|handles| handles.checked_add(u64::from(self.first)))
            .assured("at most 4,097 handles and 255 bytes")
    }

    /// Sends the message, its first frame holding `byte` throughout, and returns that frame.
    async fn send(&self, peer: &mut ScriptedPeer, byte: u8) -> Vec<u8> {
        let first = vec![byte; usize::from(self.first)];
        let Some(more_empty_frames) = self.empty_frames.checked_sub(1) else {
            peer.send_message_frame(false, &first).await;
            return first;
        };
        peer.send_message_frame(true, &first).await;
        peer.send_empty_frames(usize::from(more_empty_frames)).await;
        peer.send_message_frame(false, &[]).await;
        first
    }
}

/// The bytes of a command frame, whatever they say.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedCommand {
    #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=MOST_COMMAND_BYTES))]
    body: Vec<u8>,
}

/// One thing a peer sends once its handshake is done.
#[derive(Debug, bolero::TypeGenerator)]
enum Sent {
    Message(GeneratedMessage),
    /// A second `READY`, well formed.
    Ready,
    /// A command of any bytes: one the socket cannot parse, one it does not know, or a `READY`.
    Command(GeneratedCommand),
}

/// What a peer sends once its handshake is done: one to three messages or commands.
#[derive(Debug, bolero::TypeGenerator)]
struct Script {
    #[generator(bolero::generator::produce_with::<Vec<Sent>>().len(1_usize..=3))]
    sent: Vec<Sent>,
}

impl Script {
    /// Sends the script from a new peer and checks that the ingestor reads, in order, the first
    /// frame of every message that comes before the peer's first command and fits the limit, and
    /// that the socket then closes the peer's connection when the script has a command or a message
    /// past the limit, without the ingestor reading anything more.
    async fn check(&self, ingestor: &mut ZeroMqPullIngestor, host: &IngestorHost, at: SocketAddr) {
        let mut peer = ScriptedPeer::connect(at).await;
        peer.greet().await;
        peer.ready("PUSH").await;
        let mut arriving = Vec::new();
        let mut closes = false;
        // Everything is sent before the ingestor reads, and nothing after what closes the
        // connection: at most 25 KiB, which the socket buffers hold.
        for (index, sent) in self.sent.iter().enumerate() {
            match sent {
                Sent::Message(message) => {
                    let byte = u8::try_from(index).assured("a script sends at most three things");
                    let first = message.send(&mut peer, byte).await;
                    if message.size() > MAX_MESSAGE_SIZE {
                        closes = true;
                        break;
                    }
                    arriving.push(first);
                }
                Sent::Ready => {
                    peer.ready("PUSH").await;
                    closes = true;
                    break;
                }
                Sent::Command(command) => {
                    peer.send_command_frame(&command.body).await;
                    closes = true;
                    break;
                }
            }
        }

        // The socket decodes a peer's frames only while the ingestor reads.
        let cancellation = IngestorReadCancellation::new();
        for first in &arriving {
            let batch = timeout(
                BOUND,
                ingestor.next_batch(host, one_message(), &cancellation),
            )
            .await
            .assured("a message before the peer's first command and within the limit arrives")
            .assured("the read succeeds");
            let IngestorBatch::Messages(messages) = batch else {
                panic!("the read returns a message of {self:?}");
            };
            let payloads: Vec<&[u8]> = messages.iter().map(IngestorMessage::payload).collect();
            assert_eq!(payloads, vec![first.as_slice()], "script {self:?}");
        }
        if !closes {
            return;
        }
        let mut read = ingestor.next_batch(host, one_message(), &cancellation);
        select! {
            _ = &mut read => panic!("the ingestor read past what closes the connection: {self:?}"),
            closed = peer.closed_within(BOUND) => assert!(
                closed,
                "the socket kept the connection of a peer that sent {self:?}"
            ),
        }
    }
}

fn one_message() -> IngestorBatchRequest {
    IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    }
}

#[test]
fn bolero_a_peer_is_read_until_its_first_command_or_a_message_past_max_message_size() {
    assert_eq!(
        u64::try_from(zeromq::SocketOptions::FRAME_OVERHEAD).assured("a handle's size fits u64"),
        FRAME_OVERHEAD,
        "the driver counts the per-frame handle the ZeroMQ manual states"
    );
    // A case that panics fails the property, so no later case relies on what it left behind, and
    // every case sends from a peer of its own.
    let ingestor = std::panic::AssertUnwindSafe(PropertyIngestor::bound(MAX_MESSAGE_SIZE));

    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<Script>()
        .for_each(|script| {
            ingestor.run(async |ingestor, host, at| script.check(ingestor, host, at).await);
        });
}
