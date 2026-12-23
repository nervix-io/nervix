//! What a sender learns when its stream ends before it took a whole frame.
//!
//! Layer: test harness.
//! - **Owns.** The checks that a refused opening, an answer that overtakes its opening and a lost
//!   connection each reach the sender as what they are, not as a stream that takes no more.
//! - **Depends on.** The frame writer, execution reservations, HTTP/2 and permitted in-memory I/O.
//! - **Must not know.** What the frames carry, or what a caller does after a failure.

use bytes::Bytes;
use h2::{client, server};
use http::{Request, Response};
use nervix_execution::{Executor, MemoryClass};
use nervix_primitives::task::spawn;

use super::*;

/// More than the receiver ever grants, so a writer still holds most of the frame as the stream
/// ends.
const FRAME_BYTES: usize = 64 * 1024;
const RECEIVE_WINDOW: u32 = 512;

/// How the receiver ends a stream it has read nothing of.
#[derive(Clone, Copy, Debug)]
enum Ending {
    /// It refuses the stream, as a connection whose every stream place is taken does.
    Refused,
    /// It answers that it cannot take the opening yet.
    NotYet,
    /// Its side of the connection is gone.
    Lost,
}

/// Accepts one stream and ends it as `ending` says.
async fn ending_receiver(io: tokio::io::DuplexStream, ending: Ending) {
    let mut builder = server::Builder::new();
    builder.initial_window_size(RECEIVE_WINDOW);
    let mut connection = builder
        .handshake::<_, Bytes>(io)
        .await
        .expect("the receiver handshakes");
    let (request, mut respond) = connection
        .accept()
        .await
        .expect("the test opens one stream")
        .expect("the stream opens");
    match ending {
        Ending::Refused => respond.send_reset(Reason::REFUSED_STREAM),
        Ending::NotYet => {
            let answer = Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(())
                .expect("the answer is valid");
            respond
                .send_response(answer, true)
                .expect("the open stream takes its answer");
        }
        Ending::Lost => return,
    }
    drop(request);
    drop(respond);
    // The sender ends the connection once it has seen how its stream ended.
    while connection.accept().await.is_some() {
        nervix_primitives::task::consume_budget().await;
    }
}

/// A stream to a receiver that ends it as `ending` says, the answer to it, and a frame the receiver
/// does not take whole.
async fn stream_that_ends(ending: Ending) -> (FrameWriter, ResponseFuture, ChargedBytes) {
    let (client_io, server_io) = tokio::io::duplex(1024);
    drop(spawn(ending_receiver(server_io, ending)));
    let (client, connection) = client::handshake(client_io)
        .await
        .expect("the sender handshakes");
    drop(spawn(connection));
    let mut client = client.ready().await.expect("the sender is ready");
    let request = Request::builder()
        .uri("https://localhost/frame")
        .body(())
        .expect("the request is valid");
    let (answer, stream) = client
        .send_request(request, false)
        .expect("the sender opens one stream");
    let charge = Executor::default()
        .reserve(
            MemoryClass::Commands,
            u64::try_from(FRAME_BYTES).expect("the frame's size fits in u64"),
        )
        .await
        .expect("the frame fits its memory class");
    let frame = ChargedBytes::from_owned(vec![0x5a; FRAME_BYTES], charge);
    (FrameWriter::new(stream), answer, frame)
}

/// A connection that carries as many streams as it has places for refuses the next one before it
/// takes anything of it. The opening is made again, however much of it was still unsent.
#[nervix_primitives::test]
async fn an_opening_that_a_full_connection_refuses_is_refused_until_later() {
    let (mut writer, answer, opening) = stream_that_ends(Ending::Refused).await;

    let refused = writer
        .send_opening(opening, false, answer)
        .await
        .expect_err("the receiver refuses the stream");

    assert!(
        refused.current_context().refused_until_later(),
        "{refused:?}"
    );
}

#[nervix_primitives::test]
async fn an_answer_that_overtakes_its_opening_is_the_outcome() {
    let (mut writer, answer, opening) = stream_that_ends(Ending::NotYet).await;

    let answered = writer
        .send_opening(opening, false, answer)
        .await
        .expect("the receiver answered the opening");

    assert_eq!(answered.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// An owner of several frames moves them onto another connection only when it learns that this one
/// is gone.
#[nervix_primitives::test]
async fn a_frame_that_a_lost_connection_cuts_off_reports_the_connection() {
    let (mut writer, _answer, frame) = stream_that_ends(Ending::Lost).await;

    let cut_off = writer
        .send_frame(frame, false)
        .await
        .expect_err("nobody takes the rest of the frame");

    assert!(
        matches!(
            cut_off.current_context(),
            TransportError::Http2(error) if error.is_io()
        ),
        "{cut_off:?}"
    );
}
