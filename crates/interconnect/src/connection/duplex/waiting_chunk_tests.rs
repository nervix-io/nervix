//! What a frame reader does with a chunk it has no memory for yet.
//!
//! Layer: test harness.
//! - **Owns.** The checks that a chunk which waits for memory is charged once, kept once and given
//!   back to its stream's flow control once, however many receives are dropped while it waits, that
//!   a reader which is dropped itself leaves nothing of its class behind, and that a chunk its class
//!   could never hold does not wait at all.
//! - **Depends on.** The frame reader and writer, execution reservations, HTTP/2 and permitted
//!   in-memory I/O.
//! - **Must not know.** What the frames carry, or why a receive is dropped.

use std::{fmt::Debug, pin::pin};

use h2::{client, server};
use http::Request;
use nervix_execution::{DataKind, DataLimits, ExecutionConfig, Executor, MemoryClass};
use nervix_primitives::{
    sync::oneshot,
    task::{spawn, yield_now},
    time::timeout,
};
use nervix_recovery::Discarded as _;
use ubyte::ByteUnit;

use super::*;

const CLASS: MemoryClass = MemoryClass::Commands;

/// What the in-memory pipe between the two ends holds, so the writer rarely waits on it.
const PIPE_BYTES: usize = 64 * 1024;

/// The most bytes one frame of these tests may carry.
const FRAME_LIMIT: u64 = 256 * 1024;

/// Bytes that cross in three chunks behind their prefix, well within the stream's window.
const FRAME_BYTES: usize = 40 * 1024;

/// What the class has free while that frame arrives: room for its prefix and its first chunk.
const ROOM_BYTES: u64 = 20 * 1024;

const TEST_DEADLINE: Duration = Duration::from_secs(10);

/// One direction of a stream over an in-memory connection. The reader charges `executor`, and the
/// writer an executor of its own.
async fn connected(executor: &Executor) -> (FrameWriter, FrameReader) {
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let (accepted, body) = oneshot::channel();
    drop(spawn(async move {
        let mut connection = server::handshake(server_io)
            .await
            .expect("the receiving end handshakes");
        let (request, respond) = connection
            .accept()
            .await
            .expect("the test opens one stream")
            .expect("the stream opens");
        accepted
            .send(request.into_body())
            .discarded("the test waits for the stream before it reads");
        // The connection moves its frames while it is asked for its next stream.
        while connection.accept().await.is_some() {
            nervix_primitives::task::consume_budget().await;
        }
        drop(respond);
    }));
    let (client, connection) = client::handshake(client_io)
        .await
        .expect("the sending end handshakes");
    drop(spawn(connection));
    let mut client = client.ready().await.expect("the sending end is ready");
    let request = Request::builder()
        .uri("https://localhost/frames")
        .body(())
        .expect("the test request is valid");
    let (_answer, stream) = client
        .send_request(request, false)
        .expect("the test opens one stream");
    let body = body.await.expect("the receiving end takes the stream");
    let reader = FrameReader::open(executor, CLASS.into(), FRAME_LIMIT, body)
        .await
        .expect("an idle class admits what a reader opens with");
    (FrameWriter::new(stream), reader)
}

/// Write one frame of `bytes` bytes.
async fn write(writer: &mut FrameWriter, bytes: usize, end_stream: bool) {
    let charge = Executor::default()
        .reserve(CLASS, bytes.arch_into())
        .await
        .expect("the frame fits its memory class");
    writer
        .send_frame(
            ChargedBytes::from_owned(vec![0x5a; bytes], charge),
            end_stream,
        )
        .await
        .expect("the frame fits the stream's window");
}

/// The length of the frame `receive` ends with, which nothing holds back any more.
async fn whole(
    receive: impl Future<Output = Result<Option<Vec<u8>>, Report<TransportError>>>,
) -> Option<usize> {
    let frame = timeout(TEST_DEADLINE, receive)
        .await
        .expect("the frame arrives before the test deadline")
        .expect("the stream stays healthy")?;
    assert!(frame.iter().all(|byte| *byte == 0x5a), "the frame is whole");
    Some(frame.len())
}

async fn read(reader: &mut FrameReader) -> Option<usize> {
    whole(reader.next_frame()).await
}

/// Poll `receive` until it waits for memory the class does not have.
async fn wait_for_room(executor: &Executor, mut receive: Pin<&mut impl Future<Output: Debug>>) {
    let waits = async {
        loop {
            if let Poll::Ready(received) = futures_util::poll!(receive.as_mut()) {
                panic!("the class has no room for the whole frame, but it arrived: {received:?}");
            }
            // A charge that waits takes whatever the class still has.
            if executor.memory(CLASS).available_bytes() == 0 {
                return;
            }
            yield_now().await;
        }
    };
    timeout(TEST_DEADLINE, waits)
        .await
        .expect("the frame needs more memory than the class has before the test deadline");
}

/// What a frame took from its class.
#[derive(Debug, PartialEq, Eq)]
struct Cost {
    /// How many charges the class granted it.
    grants: u64,
    /// The size of the charge its waiting chunk got once the class had room.
    waited_for: u64,
}

/// What a frame costs whose receive nobody drops. The reader doubles its charge as a frame outgrows
/// it, so the second chunk asks for twice what the prefix and the first chunk took. It waits for
/// that charge holding an empty one, and leaves another empty one behind the frame.
fn cost_of_an_undisturbed_frame() -> Cost {
    let first_charge = FRAME_HEADER_BYTES
        .checked_add(BODY_CHUNK_BYTES)
        .assured("a prefix and one chunk fit the address space");
    let waited_for: u64 = first_charge
        .checked_mul(2)
        .assured("twice one chunk fits the address space")
        .arch_into();
    Cost {
        grants: 3,
        waited_for,
    }
}

/// Everything the class has but [`ROOM_BYTES`], held.
fn hold_all_but_some_room(executor: &Executor) -> Reservation {
    let memory = executor.memory(CLASS);
    assert_eq!(
        memory.reserved_bytes, 0,
        "a reader between two frames holds nothing"
    );
    let held = memory
        .capacity_bytes
        .checked_sub(ROOM_BYTES)
        .assured("the class is larger than the room this test leaves in it");
    executor
        .try_reserve(CLASS, held)
        .expect("an idle class admits less than its capacity")
}

/// Receive a frame whose second chunk has to wait for memory, after `dropped` receives that were
/// dropped while it waited. It arrives whole and the next frame follows it, every byte of the two is
/// back in the stream's window, and the class holds nothing for them any more.
async fn receive_a_frame_that_waits(dropped: usize) -> Cost {
    let executor = Executor::default();
    let (mut writer, mut reader) = connected(&executor).await;
    let window = reader.body.flow_control().available_capacity();
    // The first frame uses up what the reader opened with.
    write(&mut writer, 1, false).await;
    assert_eq!(read(&mut reader).await, Some(1));
    write(&mut writer, FRAME_BYTES, false).await;
    write(&mut writer, 1, true).await;

    let held = hold_all_but_some_room(&executor);
    let granted = executor.memory(CLASS).granted;
    for _ in 0..dropped {
        wait_for_room(&executor, pin!(reader.next_frame())).await;
    }
    let (frame, waited_for) = {
        let mut receive = pin!(reader.next_frame());
        wait_for_room(&executor, receive.as_mut()).await;
        drop(held);
        // The charge that waited has its room at once, and nothing else holds any.
        let waited_for = executor.memory(CLASS).reserved_bytes;
        (whole(receive).await, waited_for)
    };
    let cost = Cost {
        grants: executor
            .memory(CLASS)
            .granted
            .checked_sub(granted)
            .assured("a class only counts its charges up"),
        waited_for,
    };
    assert_eq!(frame, Some(FRAME_BYTES), "the frame that waited arrives");
    assert_eq!(read(&mut reader).await, Some(1), "the next frame follows");
    assert_eq!(read(&mut reader).await, None, "the stream ends behind it");

    assert_eq!(
        reader.body.flow_control().used_capacity(),
        0,
        "every byte went back to the stream's window"
    );
    assert_eq!(
        reader.body.flow_control().available_capacity(),
        window,
        "the stream's window is whole again"
    );
    assert_eq!(
        executor.memory(CLASS).reserved_bytes,
        0,
        "a reader that handed every frame over holds nothing"
    );
    cost
}

/// What a stream pays whose receives nobody drops: one wait, for all the room its frame needs then.
#[nervix_primitives::test]
async fn a_chunk_that_waits_for_memory_waits_once() {
    assert_eq!(
        receive_a_frame_that_waits(0).await,
        cost_of_an_undisturbed_frame()
    );
}

/// Receives that are dropped while a chunk waits change nothing: the frame arrives whole, for the
/// same charges.
#[nervix_primitives::test]
async fn a_chunk_that_waits_for_memory_costs_the_same_however_many_receives_are_dropped() {
    for dropped in [1, 3] {
        assert_eq!(
            receive_a_frame_that_waits(dropped).await,
            cost_of_an_undisturbed_frame(),
            "{dropped} dropped receives neither add a charge nor change one"
        );
    }
}

/// A stream can be given up while its chunk waits. The reader takes its place in the class's queue
/// with it.
#[nervix_primitives::test]
async fn a_reader_dropped_while_its_chunk_waits_for_memory_gives_up_its_place() {
    let executor = Executor::default();
    let (mut writer, mut reader) = connected(&executor).await;
    write(&mut writer, 1, false).await;
    assert_eq!(read(&mut reader).await, Some(1));
    write(&mut writer, FRAME_BYTES, true).await;
    let held = hold_all_but_some_room(&executor);
    wait_for_room(&executor, pin!(reader.next_frame())).await;

    drop(reader);

    assert_eq!(
        executor.memory(CLASS).available_bytes(),
        ROOM_BYTES,
        "nobody waits in the queue of the class any more"
    );
    drop(held);
    assert_eq!(executor.memory(CLASS).reserved_bytes, 0);
}

/// A class smaller than the frame could never hold it. The receive says so at once, and neither
/// waits for room that cannot come nor leaves a wait behind.
#[nervix_primitives::test]
async fn a_chunk_its_class_could_never_hold_fails_instead_of_waiting() {
    let defaults = ExecutionConfig::default();
    let executor = Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Kibibyte(32),
            ..defaults.data
        },
        limits: nervix_execution::OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(4),
            relay_decoded_bytes: ByteUnit::Kibibyte(4),
            relay_scratch_bytes: ByteUnit::Kibibyte(4),
            ..defaults.limits
        },
        ..defaults
    })
    .expect("Data may be smaller than a frame");
    let (mut writer, reader) = connected(&executor).await;
    let mut reader =
        FrameReader::open(&executor, DataKind::Source.into(), FRAME_LIMIT, reader.body)
            .await
            .expect("Data has room for what a reader opens with");
    write(&mut writer, FRAME_BYTES, true).await;

    let refusal = timeout(TEST_DEADLINE, reader.next_frame())
        .await
        .expect("the receive ends before the test deadline")
        .expect_err("the frame is larger than all of Data");

    assert!(
        matches!(
            refusal.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::ExceedsBudget { .. })
        ),
        "the refusal says that the limit is too small: {refusal:#}"
    );
    assert_eq!(
        executor.data_memory().waiting.iter().sum::<u64>(),
        0,
        "nobody waits in line"
    );
}
