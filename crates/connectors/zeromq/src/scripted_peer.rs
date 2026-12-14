//! A scripted ZMTP peer that writes the exact bytes a hostile peer sends.
//!
//! Layer: test harness.
//!
//! - **Owns.** The ZMTP 3.0 greeting, `READY` and malformed commands, frame headers and bursts of
//!   empty frames a test peer writes, and reading a connection until the socket under test closes
//!   it.
//! - **Depends on.** Loopback sockets of the execution boundary and Tokio's I/O traits.
//! - **Must not know.** The driver's decoder, connectors or hosts.
//!
//! The driver never writes a frame header without the frame behind it, so only bytes written here
//! can announce a frame that never comes. They are exact test inputs, outside every product build.

use std::{net::SocketAddr, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// A frame length no machine can reserve: a socket that reserved it would abort the process.
pub(crate) const TERABYTE: u64 = 1 << 40;

/// The bytes of a ZMTP 3.0 greeting, which RFC 23 fixes.
const GREETING_BYTES: usize = 64;

/// The flags of a short command frame (RFC 23: bit 2 marks a command, and a clear bit 1 says its
/// length takes one byte).
const SHORT_COMMAND_FLAGS: u8 = 0b0000_0100;

/// An empty message frame that another frame of its message follows (RFC 23): flags with only the
/// MORE bit, then a one-byte length of zero.
const EMPTY_FRAME_WITH_MORE: [u8; 2] = [0b0000_0001, 0];

/// The kind of frame a scripted peer announces.
#[derive(Debug, Clone, Copy)]
pub(crate) enum AnnouncedFrame {
    /// A frame of a message, such as a payload.
    Message,
    /// A command frame, such as the `READY` of the opening handshake.
    Command,
}

impl AnnouncedFrame {
    /// The flags of a long frame of this kind that ends its message (RFC 23: bit 1 says the length
    /// takes eight bytes, bit 2 marks a command).
    fn long_flags(self) -> u8 {
        match self {
            Self::Message => 0b0000_0010,
            Self::Command => 0b0000_0110,
        }
    }
}

/// One end of a loopback connection to a ZeroMQ socket, whose bytes the test writes itself.
pub(crate) struct ScriptedPeer {
    stream: TcpStream,
}

impl ScriptedPeer {
    /// Connects to a socket bound at `address`.
    pub(crate) async fn connect(address: SocketAddr) -> Self {
        let stream = TcpStream::connect(address)
            .await
            .assured("a socket bound on loopback accepts connections");
        Self { stream }
    }

    /// Takes the next connection a socket makes to `listener`.
    pub(crate) async fn accept(listener: &TcpListener) -> Self {
        let (stream, _) = listener
            .accept()
            .await
            .assured("the socket under test connects to the listener");
        Self { stream }
    }

    /// Writes the ZMTP 3.0 greeting of a peer that uses the NULL mechanism.
    pub(crate) async fn greet(&mut self) {
        let mut greeting = [0u8; GREETING_BYTES];
        greeting[0] = 0xff;
        greeting[9] = 0x7f;
        greeting[10] = 3;
        greeting[12..16].copy_from_slice(b"NULL");
        self.write(&greeting).await;
    }

    /// Writes the `READY` command of a peer whose socket has type `socket_type`, such as `PUSH`.
    pub(crate) async fn ready(&mut self, socket_type: &str) {
        let mut body = vec![5];
        body.extend_from_slice(b"READY");
        body.push(11);
        body.extend_from_slice(b"Socket-Type");
        let length = u32::try_from(socket_type.len()).assured("a socket type is a short name");
        body.extend_from_slice(&length.to_be_bytes());
        body.extend_from_slice(socket_type.as_bytes());
        self.send_command_frame(&body).await;
    }

    /// Writes one short command frame whose whole body is `body`, whatever it says, so a test can
    /// send a command its peer cannot parse, such as an empty one.
    pub(crate) async fn send_command_frame(&mut self, body: &[u8]) {
        let length = u8::try_from(body.len()).assured("a scripted command is a short frame");
        let mut frame = vec![SHORT_COMMAND_FLAGS, length];
        frame.extend_from_slice(body);
        self.write(&frame).await;
    }

    /// Writes `count` empty frames of one message in a single write, each with the MORE flag, so the
    /// frames sent after them belong to the same message.
    pub(crate) async fn send_empty_frames(&mut self, count: usize) {
        self.write(&EMPTY_FRAME_WITH_MORE.repeat(count)).await;
    }

    /// Writes the header of a long `frame` that announces `announced` bytes, and none of the bytes.
    pub(crate) async fn announce(&mut self, frame: AnnouncedFrame, announced: u64) {
        let mut header = vec![frame.long_flags()];
        header.extend_from_slice(&announced.to_be_bytes());
        self.write(&header).await;
    }

    /// Writes the header of a long message frame announcing `announced` bytes, none of them sent,
    /// with the MORE flag when `more` says another frame of the message follows.
    pub(crate) async fn announce_message_frame(&mut self, more: bool, announced: u64) {
        let mut header = vec![AnnouncedFrame::Message.long_flags() | u8::from(more)];
        header.extend_from_slice(&announced.to_be_bytes());
        self.write(&header).await;
    }

    /// Writes one whole message frame holding `body`, short when its length fits one byte (RFC 23),
    /// with the MORE flag when `more` says another frame of the message follows.
    pub(crate) async fn send_message_frame(&mut self, more: bool, body: &[u8]) {
        let mut frame = match u8::try_from(body.len()) {
            Ok(short) => vec![u8::from(more), short],
            Err(_) => {
                let mut long = vec![AnnouncedFrame::Message.long_flags() | u8::from(more)];
                let length = u64::try_from(body.len()).assured("a test frame's length fits u64");
                long.extend_from_slice(&length.to_be_bytes());
                long
            }
        };
        frame.extend_from_slice(body);
        self.write(&frame).await;
    }

    /// Reads what the socket under test sends, its greeting and `READY` included, until it closes
    /// the connection, and says whether it did within `bound`.
    pub(crate) async fn closed_within(&mut self, bound: Duration) -> bool {
        let mut buffer = [0u8; 1024];
        let read_to_the_end = async {
            loop {
                match self.stream.read(&mut buffer).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        };
        timeout(bound, read_to_the_end).await.is_ok()
    }

    /// Reads what the socket under test sends until it closes the connection, and returns how
    /// many bytes it sent before, or `None` when it keeps the connection open past `bound`.
    pub(crate) async fn bytes_until_closed(&mut self, bound: Duration) -> Option<usize> {
        let mut buffer = [0u8; 1024];
        let mut received = 0usize;
        let read_to_the_end = async {
            loop {
                match self.stream.read(&mut buffer).await {
                    Ok(0) | Err(_) => return,
                    Ok(read) => {
                        received = received
                            .checked_add(read)
                            .assured("a test peer reads less than usize::MAX bytes");
                    }
                }
            }
        };
        match timeout(bound, read_to_the_end).await {
            Ok(()) => Some(received),
            Err(_) => None,
        }
    }

    async fn write(&mut self, bytes: &[u8]) {
        self.stream
            .write_all(bytes)
            .await
            .assured("the socket under test is still connected");
    }
}
