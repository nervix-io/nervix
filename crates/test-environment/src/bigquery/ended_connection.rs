//! Outside the layer order: an HTTP/2 server that ends its connection with a text of its choice.
//!
//! - **Owns.** The bytes of such an ending, which no server library lets a test choose.
//! - **Depends on.** The frames of RFC 9113 and the open stream it is given.
//! - **Must not know.** TLS, what the client asks for or who reads the text.

use std::io;

use nervix_primitives::task::consume_budget;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

/// What a client sends before its first frame.
const CLIENT_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// What comes before the payload of every frame: its length in 24 bits, its kind, its flags and
/// the request it belongs to.
const FRAME_HEAD_BYTES: usize = 9;
const HEADERS: u8 = 0x1;
const SETTINGS: u8 = 0x4;
const GOAWAY: u8 = 0x7;
/// The reason a server gives a client that sends more than it should.
const ENHANCE_YOUR_CALM: u32 = 0xb;

/// Waits for the first request on `stream`, and ends the connection with `text` instead of
/// answering it. Returns once the client has left as well.
pub async fn end_with_text<Stream>(mut stream: Stream, text: &str) -> io::Result<()>
where
    Stream: AsyncRead + AsyncWrite + Unpin,
{
    let mut preface = [0; CLIENT_PREFACE.len()];
    stream.read_exact(&mut preface).await?;
    if preface != CLIENT_PREFACE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the client does not speak HTTP/2",
        ));
    }
    stream.write_all(&connection_frame(SETTINGS, &[])?).await?;
    loop {
        consume_budget().await;
        let mut head = [0; FRAME_HEAD_BYTES];
        stream.read_exact(&mut head).await?;
        let [high, middle, low, kind, ..] = head;
        let length = usize::try_from(u32::from_be_bytes([0, high, middle, low]))
            .map_err(io::Error::other)?;
        let mut payload = vec![0; length];
        stream.read_exact(&mut payload).await?;
        if kind == HEADERS {
            break;
        }
    }
    // The server took none of the client's requests: the last one it names is the connection.
    let mut ending = 0_u32.to_be_bytes().to_vec();
    ending.extend_from_slice(&ENHANCE_YOUR_CALM.to_be_bytes());
    ending.extend_from_slice(text.as_bytes());
    stream
        .write_all(&connection_frame(GOAWAY, &ending)?)
        .await?;
    stream.shutdown().await?;
    // A connection that is dropped with bytes unread is reset, which could overtake the text.
    let mut unread = Vec::new();
    stream.read_to_end(&mut unread).await?;
    Ok(())
}

/// A frame that belongs to the connection rather than to one of its requests.
fn connection_frame(kind: u8, payload: &[u8]) -> io::Result<Vec<u8>> {
    let length = u32::try_from(payload.len()).map_err(io::Error::other)?;
    let [0, length @ ..] = length.to_be_bytes() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "no HTTP/2 frame is that long",
        ));
    };
    let mut frame = length.to_vec();
    frame.extend_from_slice(&[kind, 0]);
    frame.extend_from_slice(&0_u32.to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}
