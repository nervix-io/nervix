//! Test harness for charged receive-side wire decoding.
//! Owns: held-input admission, release and complete-value regression checks.
//! Depends on: the production wire decoder, current envelopes and the execution budget.
//! Must not know: runtime graph semantics or network scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
#[cfg(not(feature = "shuttle"))]
use nervix_execution::BufferLimitExceeded;
use nervix_execution::{ADMISSION_TOKEN_BYTES, ChargedBytes, CpuSemaphore, Executor, MemoryClass};
use nervix_recovery::Discarded as _;

#[cfg(not(feature = "shuttle"))]
use crate::TransportError;
use crate::{PoolClass, request::RequestEnvelope};

/// Bytes of a fixture's payload: more than a cooperative unit, so its encoding and its decoding run
/// behind the data-path semaphore rather than inline.
const PAYLOAD_BYTES: u64 = 80 * 1024;

const _: () = assert!(PAYLOAD_BYTES > nervix_execution::INLINE_JOB_BYTES);

fn payload() -> Vec<u8> {
    vec![
        7;
        usize::try_from(PAYLOAD_BYTES).assured("eighty kibibytes fit every supported pointer width")
    ]
}

fn request() -> RequestEnvelope {
    RequestEnvelope {
        class: PoolClass::Bulk,
        request: "fetch_state_snapshot".to_owned(),
        payload: payload(),
    }
}

/// An executor whose data-path semaphore has one permit.
fn one_place_executor() -> Executor {
    use std::num::NonZeroUsize;

    use nervix_execution::{CpuPermitCounts, ExecutionConfig};

    let defaults = ExecutionConfig::default();
    Executor::new(ExecutionConfig {
        permits: CpuPermitCounts {
            data_path: NonZeroUsize::MIN,
            ..defaults.permits
        },
        ..defaults
    })
    .assured("the test changes only permit counts")
}

/// A body read together with the room its decoding takes decodes within that room: it takes no
/// further charge, so it never waits for room behind a waiter that needs more than the class has
/// left.
async fn a_decode_read_with_its_input_takes_no_charge_behind_a_waiter() {
    let executor = Executor::default();
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request())
        .assured("the current fixture envelope serializes")
        .to_vec();
    let length = u64::try_from(bytes.len()).assured("the bounded fixture length fits");
    let whole = length
        .checked_mul(2)
        .assured("the fixture and its decoding fit u64");
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    let read = executor
        .try_reserve(MemoryClass::Bulk, whole)
        .assured("the body and its decoding fit");
    let (input, decoding) = read
        .split(length)
        .assured("a charge splits at a size it holds");
    let held = executor
        .try_reserve(
            MemoryClass::Bulk,
            capacity
                .checked_sub(whole)
                .assured("the class holds the fixture"),
        )
        .assured("the rest of the class is held");
    let waiting = executor.reserve(MemoryClass::Bulk, 8192);
    let mut waiting = std::pin::pin!(waiting);
    assert!(waiting.as_mut().now_or_never().is_none());
    let decoded = super::decode_rkyv_within::<RequestEnvelope>(
        &executor,
        ChargedBytes::from_owned(bytes, input),
        decoding,
    )
    .await
    .assured("decoding within the room read with its input waits for nothing");
    assert_eq!(decoded.value, request());
    drop(decoded);
    drop(held);
    drop(
        waiting
            .await
            .assured("the waiter is granted once the class frees"),
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A nested payload's decoding waits for its copy and its decoded value as one charge, holding
/// nothing of the class meanwhile, and decodes once room frees.
async fn a_nested_decode_waits_for_its_whole_charge_holding_nothing() {
    let executor = Executor::default();
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request())
        .assured("the current fixture envelope serializes")
        .to_vec();
    let length = u64::try_from(bytes.len()).assured("the bounded fixture length fits");
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    // The class has room for the payload's copy, but not for its decoded value beside it.
    let held = executor
        .try_reserve(
            MemoryClass::Bulk,
            capacity
                .checked_sub(length)
                .assured("the class holds the fixture"),
        )
        .assured("the rest of the class is held");
    let mut decoding = Box::pin(super::decode_rkyv_payload::<RequestEnvelope>(
        &executor,
        MemoryClass::Bulk.into(),
        bytes,
    ));
    assert!(
        decoding.as_mut().now_or_never().is_none(),
        "a full class holds the nested decoding back instead of refusing it"
    );
    drop(held);
    let (value, charge) = decoding
        .await
        .assured("the nested decoding runs once its class has room")
        .into_parts();
    assert_eq!(value, request());
    assert_eq!(
        charge.bytes(),
        length,
        "the decoded value keeps only its own charge"
    );
    drop(value);
    drop(charge);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A nested decoding waiting for a data-path permit owns its payload's copy and its decoded value's
/// room once its caller's envelope ends, and dropping it gives back both and its place in line.
async fn nested_decode_cancellation_keeps_its_own_input_charge() {
    use nervix_primitives::sync::oneshot;

    let executor = one_place_executor();
    let (started, has_started) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let occupied = executor.clone();
    let occupying_charge = executor
        .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
        .assured("the occupying job holds one byte beside its permit");
    let occupying = nervix_primitives::task::spawn(async move {
        occupied
            .run_behind(CpuSemaphore::DataPath, occupying_charge, move |_, _| {
                started
                    .send(())
                    .assured("the fixture waits for its occupying job");
                released
                    .blocking_recv()
                    .discarded("sending or dropping the fixture's release frees its permit");
            })
            .await
            .assured("the occupying job completes after release");
    });
    has_started
        .await
        .assured("the sole data-path permit is occupied");
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request())
        .assured("the current fixture envelope serializes")
        .to_vec();
    let length = u64::try_from(bytes.len()).assured("the bounded fixture length fits");
    let envelope = executor
        .try_reserve(MemoryClass::Bulk, length)
        .assured("the caller owns the outer envelope");
    let mut decoding = Box::pin(super::decode_rkyv_payload::<RequestEnvelope>(
        &executor,
        MemoryClass::Bulk.into(),
        bytes,
    ));
    assert!(decoding.as_mut().now_or_never().is_none());
    assert_eq!(executor.snapshot().data_path.waiting, 1);
    drop(envelope);
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        length
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(1))
            .assured("two bounded allocations and the occupying byte fit"),
        "the queued decoder owns both input and output after its caller's envelope ends"
    );
    drop(decoding);
    assert_eq!(executor.snapshot().data_path.waiting, 0);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 1);
    release
        .send(())
        .assured("the occupying job is still waiting");
    occupying
        .await
        .assured("the fixture joins the occupying job");
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    let (value, charge) = super::decode_rkyv_payload::<RequestEnvelope>(
        &executor,
        MemoryClass::Bulk.into(),
        rkyv::to_bytes::<rkyv::rancor::Error>(&request())
            .assured("the current fixture serializes")
            .to_vec(),
    )
    .await
    .assured("fresh decode progresses after cancellation")
    .into_parts();
    assert_eq!(value, request());
    drop(value);
    drop(charge);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A held data-path semaphore is backpressure for every frame larger than a cooperative unit, in
/// both directions: when its one permit is held and another job waits behind it, a request frame's
/// encoding and decoding wait for the permit exactly as a response frame's do, and all of them
/// complete once it frees.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_held_data_path_semaphore_holds_large_frames_encoding_and_decoding_back_until_it_frees() {
    use crate::request::ResponseEnvelope;

    let executor = one_place_executor();
    let (release, held) = nervix_primitives::sync::blocking::mpsc::channel::<()>();
    let occupier = executor.clone();
    let charge = executor
        .try_reserve(MemoryClass::Bulk, 0)
        .assured("a zero charge is always admitted");
    let occupying = nervix_primitives::task::spawn(async move {
        occupier
            .run_behind(CpuSemaphore::DataPath, charge, move |_, _| {
                held.recv()
                    .expect_err("dropping the sender is how the test releases the permit");
            })
            .await
    });
    while executor.snapshot().data_path.running == 0 {
        nervix_primitives::task::yield_now().await;
    }
    let queued = executor.clone();
    let charge = executor
        .try_reserve(MemoryClass::Bulk, 0)
        .assured("a zero charge is always admitted");
    let queued = nervix_primitives::task::spawn(async move {
        queued
            .run_behind(CpuSemaphore::DataPath, charge, |_, _| ())
            .await
    });
    while executor.snapshot().data_path.waiting == 0 {
        nervix_primitives::task::yield_now().await;
    }
    // Each frame is read together with the room its decoding takes.
    let charged = |bytes: Vec<u8>| {
        let length = u64::try_from(bytes.len()).assured("the fixture envelope's length fits u64");
        let read = executor
            .try_reserve(
                MemoryClass::Bulk,
                length
                    .checked_mul(2)
                    .assured("the fixture and its decoding fit u64"),
            )
            .assured("the encoded envelope and its decoding fit");
        let (input, decoding) = read
            .split(length)
            .assured("a charge splits at a size it holds");
        (ChargedBytes::from_owned(bytes, input), decoding)
    };
    let request_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request())
        .assured("the current fixture envelope serializes")
        .to_vec();
    let response = || ResponseEnvelope {
        class: PoolClass::Bulk,
        request: "fetch_state_snapshot".to_owned(),
        result: Ok(payload()),
    };
    let response_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&response())
        .assured("the current fixture envelope serializes")
        .to_vec();

    let mut request_encoding = std::pin::pin!(super::encode_rkyv(
        &executor,
        MemoryClass::Bulk.into(),
        1024 * 1024,
        request(),
    ));
    let (request_input, request_room) = charged(request_bytes);
    let mut request_decoding = std::pin::pin!(super::decode_rkyv_within::<RequestEnvelope>(
        &executor,
        request_input,
        request_room,
    ));
    let (response_input, response_room) = charged(response_bytes);
    let mut response_decoding = std::pin::pin!(super::decode_rkyv_within::<ResponseEnvelope>(
        &executor,
        response_input,
        response_room,
    ));
    let mut response_encoding = std::pin::pin!(super::encode_rkyv(
        &executor,
        MemoryClass::Bulk.into(),
        1024 * 1024,
        response(),
    ));
    assert!(
        request_encoding.as_mut().now_or_never().is_none(),
        "a held permit holds a large request frame's encoding back instead of refusing it"
    );
    assert!(
        request_decoding.as_mut().now_or_never().is_none(),
        "a held permit holds a large request frame's decoding back instead of refusing it"
    );
    assert!(
        response_decoding.as_mut().now_or_never().is_none(),
        "a held permit holds a large response frame's decoding back"
    );
    assert!(
        response_encoding.as_mut().now_or_never().is_none(),
        "a held permit holds a large response frame's encoding back"
    );

    drop(release);
    let encoded_request = request_encoding
        .await
        .assured("the request frame's encoding runs once the permit frees");
    let decoded_request = request_decoding
        .await
        .assured("the request frame's decoding runs once the permit frees");
    let decoded = response_decoding
        .await
        .assured("the response frame's decoding runs once the permit frees");
    let encoded = response_encoding
        .await
        .assured("the response frame's encoding runs once the permit frees");
    assert!(!encoded_request.is_empty());
    assert!(!encoded.is_empty());
    assert_eq!(decoded_request.value.request, request().request);
    assert_eq!(decoded.value.request, response().request);
    assert_eq!(decoded.value.result, response().result);
    occupying
        .await
        .assured("the occupying job's supervisor is joined")
        .assured("the occupying job ran");
    queued
        .await
        .assured("the queued job's supervisor is joined")
        .assured("the queued job ran once the permit freed");
    drop(decoded_request);
    drop(decoded);
    drop(encoded_request);
    drop(encoded);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// The data-path semaphore of a [`one_place_executor`] held: its permit is held by a job that waits
/// for the test, and another job waits behind it, so the next job waits for the permit until the
/// hold is released.
struct HeldDataPath {
    release: nervix_primitives::sync::oneshot::Sender<()>,
    occupying: nervix_primitives::task::JoinHandle<()>,
    queued: nervix_primitives::task::JoinHandle<()>,
}

impl HeldDataPath {
    async fn hold(executor: &Executor) -> Self {
        let (started, has_started) = nervix_primitives::sync::oneshot::channel();
        let (release, released) = nervix_primitives::sync::oneshot::channel::<()>();
        // Each holding job takes the admission token, because a model checker's semaphore cannot
        // grant zero permits.
        let charge = executor
            .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
            .assured("the untouched bulk class has room for one byte");
        let occupier = executor.clone();
        let occupying = nervix_primitives::task::spawn(async move {
            occupier
                .run_behind(
                    CpuSemaphore::DataPath,
                    charge,
                    move |_charge, _cancellation| {
                        started
                            .send(())
                            .assured("the test awaits the occupying job");
                        released
                            .blocking_recv()
                            .assured("the test releases the occupying job before it exits");
                    },
                )
                .await
                .assured("the occupying job runs");
        });
        has_started
            .await
            .assured("the occupying job reports once it holds the permit");
        let charge = executor
            .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
            .assured("the bulk class has room for one more byte");
        let queuer = executor.clone();
        let queued = nervix_primitives::task::spawn(async move {
            queuer
                .run_behind(CpuSemaphore::DataPath, charge, |_charge, _cancellation| ())
                .await
                .assured("the queued job runs once the permit frees");
        });
        while executor.snapshot().data_path.waiting == 0 {
            nervix_primitives::task::yield_now().await;
        }
        Self {
            release,
            occupying,
            queued,
        }
    }

    /// Let the occupying job exit, so the job waiting behind it takes the permit, and wait for
    /// both.
    async fn release(self) {
        self.release
            .send(())
            .assured("the occupying job waits for the test to release it");
        self.occupying
            .await
            .assured("the occupying job's task is joined");
        self.queued.await.assured("the queued job's task is joined");
    }
}

fn answer() -> crate::request::ResponseEnvelope {
    crate::request::ResponseEnvelope {
        class: PoolClass::Bulk,
        request: "fetch_state_snapshot".to_owned(),
        result: Ok(payload()),
    }
}

/// Decodes what [`super::encode_answer`] encoded and checks that it is the complete answer.
async fn assert_complete_answer(executor: &Executor, encoded: ChargedBytes) {
    let decoding = executor
        .try_reserve(
            MemoryClass::Bulk,
            u64::try_from(encoded.len()).assured("an encoded answer's length fits u64"),
        )
        .assured("the class has room to decode the answer");
    let decoded =
        super::decode_rkyv_within::<crate::request::ResponseEnvelope>(executor, encoded, decoding)
            .await
            .assured("an encoded answer decodes once its class has room");
    let decoded = decoded.into_value();
    assert_eq!(decoded.class, answer().class);
    assert_eq!(decoded.request, answer().request);
    assert_eq!(decoded.result, answer().result);
}

/// The bulk class held full but for one message's first charge: an encoding starts within it, finds
/// no room to grow past it, gives it back and waits for the larger charge.
#[cfg(not(feature = "shuttle"))]
fn hold_all_but_a_first_charge(executor: &Executor) -> nervix_execution::Reservation {
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    let held = capacity
        .checked_sub(executor.memory(MemoryClass::Bulk).reserved_bytes)
        .and_then(|available| available.checked_sub(super::INITIAL_MESSAGE_CHARGE))
        .assured("the bulk class is larger than what the test holds and one first charge");
    executor
        .try_reserve(MemoryClass::Bulk, held)
        .assured("the bulk class holds all but one first charge")
}

/// A large answer's encoding that outgrows a class without room gives back its first charge and
/// waits for a larger one, and the end of its exchange ends the wait. Nothing is refused on the
/// answer's account, and the answer never takes a data-path permit.
#[cfg(not(feature = "shuttle"))]
async fn an_ended_exchange_ends_its_answers_wait_for_room() {
    let executor = Executor::default();
    let held = hold_all_but_a_first_charge(&executor);
    let reserved_before = executor.memory(MemoryClass::Bulk).reserved_bytes;
    let (end, ended) = nervix_primitives::sync::oneshot::channel::<()>();
    let mut encoding = std::pin::pin!(super::encode_answer(
        &executor,
        MemoryClass::Bulk.into(),
        1024 * 1024,
        answer(),
        async move {
            ended.await.assured("the test ends the exchange");
            Ok(())
        },
    ));
    assert!(
        encoding.as_mut().now_or_never().is_none(),
        "a class without room holds a large answer's encoding back"
    );
    let bulk = executor.memory(MemoryClass::Bulk);
    assert_eq!(
        bulk.reserved_bytes, bulk.capacity_bytes,
        "the encoding gave back its first charge, and its queued larger one takes the room left"
    );
    end.send(()).assured("the encoding waits for its exchange");
    let outcome = encoding
        .await
        .assured("an exchange that ends is not a failure");
    assert!(matches!(outcome, super::AnswerEncoding::Ended));
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        reserved_before,
        "the ended encoding gave back the room its queued charge took"
    );
    drop(held);
    assert_eq!(
        executor.snapshot().data_path.admitted,
        0,
        "an answer whose exchange ended never took a permit"
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A large answer's encoding that outgrows a class without room takes the room once it frees and
/// encodes the whole answer, without being refused.
#[cfg(not(feature = "shuttle"))]
async fn an_answer_takes_the_room_once_it_frees() {
    let executor = Executor::default();
    let held = hold_all_but_a_first_charge(&executor);
    let mut encoding = std::pin::pin!(super::encode_answer(
        &executor,
        MemoryClass::Bulk.into(),
        1024 * 1024,
        answer(),
        std::future::pending(),
    ));
    assert!(
        encoding.as_mut().now_or_never().is_none(),
        "a class without room holds a large answer's encoding back"
    );
    drop(held);
    let outcome = encoding
        .await
        .assured("the answer is encoded once room frees");
    let super::AnswerEncoding::Encoded(encoded) = outcome else {
        panic!("an exchange that never ends cannot end the answer's wait");
    };
    assert_complete_answer(&executor, encoded).await;
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A large answer's encoding behind a held data-path semaphore waits for the permit, keeping only
/// its own charge, and the end of its exchange ends the wait with that charge given back. Nothing
/// is refused on the answer's account, and the answer never takes the permit.
#[cfg(not(feature = "shuttle"))]
async fn an_ended_exchange_ends_its_answers_wait_for_a_permit() {
    let executor = one_place_executor();
    let full = HeldDataPath::hold(&executor).await;
    let before = executor.snapshot().data_path;
    let reserved_before = executor.memory(MemoryClass::Bulk).reserved_bytes;
    let (end, ended) = nervix_primitives::sync::oneshot::channel::<()>();
    let mut encoding = std::pin::pin!(super::encode_answer(
        &executor,
        MemoryClass::Bulk.into(),
        1024 * 1024,
        answer(),
        async move {
            ended.await.assured("the test ends the exchange");
            Ok(())
        },
    ));
    assert!(
        encoding.as_mut().now_or_never().is_none(),
        "a held permit holds a large answer's encoding back"
    );
    assert!(
        executor.memory(MemoryClass::Bulk).reserved_bytes > reserved_before,
        "the waiting encoding keeps its own charge"
    );
    end.send(()).assured("the encoding waits for its exchange");
    let outcome = encoding
        .await
        .assured("an exchange that ends is not a failure");
    assert!(matches!(outcome, super::AnswerEncoding::Ended));
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        reserved_before,
        "the ended encoding gave its charge back"
    );
    full.release().await;
    let after = executor.snapshot().data_path;
    let held_jobs = before
        .admitted
        .checked_add(1)
        .assured("a test's executor admits few jobs");
    assert_eq!(
        after.admitted, held_jobs,
        "an answer whose exchange ended never took the permit: only the job queued before it did"
    );
    assert_eq!(after.completed, held_jobs);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// A large answer's encoding behind a held data-path semaphore takes the permit once it frees and
/// encodes the whole answer, without being refused.
#[cfg(not(feature = "shuttle"))]
async fn an_answer_takes_the_permit_once_it_frees() {
    let executor = one_place_executor();
    let full = HeldDataPath::hold(&executor).await;
    let mut encoding = std::pin::pin!(super::encode_answer(
        &executor,
        MemoryClass::Bulk.into(),
        1024 * 1024,
        answer(),
        std::future::pending(),
    ));
    assert!(
        encoding.as_mut().now_or_never().is_none(),
        "a held permit holds a large answer's encoding back"
    );
    full.release().await;
    let outcome = encoding
        .await
        .assured("the answer is encoded once the permit frees");
    let super::AnswerEncoding::Encoded(encoded) = outcome else {
        panic!("an exchange that never ends cannot end the answer's wait");
    };
    assert_complete_answer(&executor, encoded).await;
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_large_answer_waiting_for_a_data_path_permit_ends_with_its_exchange() {
    an_ended_exchange_ends_its_answers_wait_for_a_permit().await;
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_large_answer_waiting_for_a_data_path_permit_takes_it_once_it_frees() {
    an_answer_takes_the_permit_once_it_frees().await;
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_large_answer_waiting_for_room_ends_with_its_exchange() {
    an_ended_exchange_ends_its_answers_wait_for_room().await;
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_large_answer_waiting_for_room_takes_it_once_it_frees() {
    an_answer_takes_the_room_once_it_frees().await;
}

/// A large answer's decoding behind a held data-path semaphore waits for the permit for as long as
/// it takes, holding nothing back from its memory class and refusing nothing: the answer carries
/// work its peer already did. Once the permit frees, the answer is decoded whole.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_large_answers_decoding_waits_for_a_data_path_permit_and_is_decoded_whole() {
    let executor = one_place_executor();
    // The answer is read together with the room its decoding takes.
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&answer())
        .assured("the current fixture envelope serializes")
        .to_vec();
    let length = u64::try_from(bytes.len()).assured("the fixture envelope's length fits u64");
    let read = executor
        .try_reserve(
            MemoryClass::Bulk,
            length
                .checked_mul(2)
                .assured("the fixture and its decoding fit u64"),
        )
        .assured("the encoded answer and its decoding fit");
    let (input, room) = read
        .split(length)
        .assured("a charge splits at a size it holds");
    let full = HeldDataPath::hold(&executor).await;
    let mut decoding = std::pin::pin!(
        super::decode_rkyv_within::<crate::request::ResponseEnvelope>(
            &executor,
            ChargedBytes::from_owned(bytes, input),
            room,
        )
    );
    assert!(
        decoding.as_mut().now_or_never().is_none(),
        "a held permit holds a large answer's decoding back"
    );
    full.release().await;
    let decoded = decoding
        .await
        .assured("the answer is decoded once the permit frees")
        .into_value();
    assert_eq!(decoded.request, answer().request);
    assert_eq!(decoded.result, answer().result);
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn an_outer_decode_takes_no_charge_beyond_the_room_read_with_its_input() {
    a_decode_read_with_its_input_takes_no_charge_behind_a_waiter().await;
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_nested_decode_waits_for_its_whole_charge_and_runs_once_room_frees() {
    a_nested_decode_waits_for_its_whole_charge_holding_nothing().await;
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn nested_decode_cancellation_returns_input_output_and_place_in_line() {
    nested_decode_cancellation_keeps_its_own_input_charge().await;
}

/// Invariant: a large answer that waits for a held data-path permit ends in exactly one of two
/// ways, whichever comes first: the permit frees and the whole answer is encoded, or the caller
/// ends the exchange and the encoding gives back its place in line and its charge. While the permit
/// stays held the end of the exchange alone ends the wait, so an encoding that ignored it would
/// never finish. In every interleaving of the permit freeing with an exchange ending, nothing is
/// refused, and every job gives back its permit with its charge: a job the end finds already
/// holding the permit finishes its bounded encoding first, as every running job does.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_an_answer_waiting_for_a_permit_ends_with_its_exchange_or_takes_the_freed_permit() {
    fn answering(
        executor: &Executor,
    ) -> (
        nervix_primitives::sync::oneshot::Sender<()>,
        nervix_primitives::task::JoinHandle<
            Result<super::AnswerEncoding, error_stack::Report<crate::TransportError>>,
        >,
    ) {
        let (end, ended) = nervix_primitives::sync::oneshot::channel::<()>();
        let executor = executor.clone();
        let encoding = nervix_primitives::task::spawn(async move {
            super::encode_answer(
                &executor,
                MemoryClass::Bulk.into(),
                1024 * 1024,
                answer(),
                async move {
                    ended
                        .await
                        .discarded("an encoding that finished first stops waiting for the end");
                    Ok(())
                },
            )
            .await
        });
        (end, encoding)
    }

    nervix_model_harness::shuttle::check_spinning_interleavings(|| {
        shuttle::future::block_on(async {
            let executor = one_place_executor();
            let full = HeldDataPath::hold(&executor).await;
            let held = executor.memory(MemoryClass::Bulk).reserved_bytes;

            // The permit stays held, so only the end of the exchange can end this wait.
            let (end, encoding) = answering(&executor);
            let ending = nervix_primitives::task::spawn(async move {
                end.send(())
                    .assured("the encoding waits for its exchange while the permit stays held");
            });
            let outcome = encoding
                .await
                .assured("the answering task is joined")
                .assured("an exchange that ends is not a failure");
            ending.await.assured("the ending task is joined");
            assert!(
                matches!(outcome, super::AnswerEncoding::Ended),
                "a permit that stays held frees nothing for the answer"
            );
            assert_eq!(
                executor.memory(MemoryClass::Bulk).reserved_bytes,
                held,
                "the ended encoding gave its charge back"
            );

            // A freed permit races the end of the next exchange.
            let (end, encoding) = answering(&executor);
            let ending = nervix_primitives::task::spawn(async move {
                end.send(())
                    .discarded("an encoding that finished first no longer waits for the end");
            });
            full.release().await;
            ending.await.assured("the ending task is joined");
            let outcome = encoding
                .await
                .assured("the answering task is joined")
                .assured("neither a freed permit nor an ended exchange is a failure");
            if let super::AnswerEncoding::Encoded(encoded) = outcome {
                assert_complete_answer(&executor, encoded).await;
            }
            // The end of an exchange can find the encoding's job already holding the permit.
            // Dropping the encoding cannot stop a running job: it finishes its bounded encoding and
            // only then gives back its permit and its charge, as every running job does. So the
            // executor is idle once a charge of the class's whole capacity is granted and a job
            // then runs behind the one permit.
            let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
            let whole_class = executor
                .reserve(MemoryClass::Bulk, capacity)
                .await
                .assured("every charge returns once the last job gives back its permit");
            executor
                .run_behind(
                    CpuSemaphore::DataPath,
                    whole_class,
                    |_charge, _cancellation| (),
                )
                .await
                .assured("the last job gives back its permit");
            let data_path = executor.snapshot().data_path;
            assert_eq!(data_path.waiting, 0, "no answer still waits for the permit");
            assert_eq!(data_path.running, 0, "every job gave back its permit");
            assert_eq!(
                executor.memory(MemoryClass::Bulk).reserved_bytes,
                0,
                "no charge remains"
            );
        });
    });
}

/// Invariant: a large received body whose decoding waits for a held data-path permit ends in exactly
/// one of two ways, whichever comes first: the permit frees and the whole body is decoded, or the
/// peer ends the exchange and the decoding gives back its place in line together with the body's
/// charge and the room its decoding took. While the permit stays held the end of the exchange alone
/// ends the wait, so a decoding that ignored it would never finish. In every interleaving of the
/// permit freeing with an exchange ending, nothing is refused, and every job gives back its permit
/// with its charge: a job the end finds already holding the permit finishes its bounded decoding
/// first, as every running job does.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_received_body_waiting_for_a_permit_ends_with_its_exchange_or_takes_the_freed_permit() {
    /// A body as a receiver holds it once it has read it: the encoded answer, charged, with room
    /// for its decoding as large as the body. Encoded while the permit is still free.
    struct ReceivedBody {
        bytes: ChargedBytes,
        decoding: nervix_execution::Reservation,
    }

    async fn received(executor: &Executor) -> ReceivedBody {
        let bytes = super::encode_rkyv(executor, MemoryClass::Bulk.into(), 1024 * 1024, answer())
            .await
            .assured("an idle executor encodes the answer");
        let decoding = executor
            .reserve(
                MemoryClass::Bulk,
                u64::try_from(bytes.len()).assured("an encoded answer's length fits u64"),
            )
            .await
            .assured("an idle class holds the answer's decoding room");
        ReceivedBody { bytes, decoding }
    }

    /// What a decoding reports: the decoded answer, nothing when the exchange ended first, or the
    /// transport's failure.
    type DecodingOutcome = Result<
        Option<super::Decoded<crate::request::ResponseEnvelope>>,
        error_stack::Report<crate::TransportError>,
    >;

    fn decoding(
        executor: &Executor,
        body: ReceivedBody,
    ) -> (
        nervix_primitives::sync::oneshot::Sender<()>,
        nervix_primitives::task::JoinHandle<DecodingOutcome>,
    ) {
        let (end, ended) = nervix_primitives::sync::oneshot::channel::<()>();
        let executor = executor.clone();
        let decoding = nervix_primitives::task::spawn(async move {
            super::until_ended(
                async move {
                    ended
                        .await
                        .discarded("a decoding that finished first stops waiting for the end");
                    Ok(())
                },
                super::decode_rkyv_within::<crate::request::ResponseEnvelope>(
                    &executor,
                    body.bytes,
                    body.decoding,
                ),
            )
            .await
        });
        (end, decoding)
    }

    nervix_model_harness::shuttle::check_spinning_interleavings(|| {
        shuttle::future::block_on(async {
            let executor = one_place_executor();
            let first = received(&executor).await;
            // The executor is fresh, so everything it counts is the first body's charge.
            let first_charge = executor.memory(MemoryClass::Bulk).reserved_bytes;
            let second = received(&executor).await;
            let full = HeldDataPath::hold(&executor).await;
            let held = executor.memory(MemoryClass::Bulk).reserved_bytes;

            // The permit stays held, so only the end of the exchange can end this wait.
            let (end, waiting) = decoding(&executor, first);
            let ending = nervix_primitives::task::spawn(async move {
                end.send(())
                    .assured("the decoding waits for its exchange while the permit stays held");
            });
            let outcome = waiting
                .await
                .assured("the decoding task is joined")
                .assured("an exchange that ends is not a failure");
            ending.await.assured("the ending task is joined");
            assert!(
                outcome.is_none(),
                "a permit that stays held frees nothing for the decoding"
            );
            let given_back = held
                .checked_sub(first_charge)
                .assured("the held class still counts the first body and its decoding room");
            assert_eq!(
                executor.memory(MemoryClass::Bulk).reserved_bytes,
                given_back,
                "the ended decoding gave back its body and its decoding room"
            );

            // A freed permit races the end of the next exchange.
            let (end, waiting) = decoding(&executor, second);
            let ending = nervix_primitives::task::spawn(async move {
                end.send(())
                    .discarded("a decoding that finished first no longer waits for the end");
            });
            full.release().await;
            ending.await.assured("the ending task is joined");
            let outcome = waiting
                .await
                .assured("the decoding task is joined")
                .assured("neither a freed permit nor an ended exchange is a failure");
            if let Some(decoded) = outcome {
                let decoded = decoded.into_value();
                assert_eq!(decoded.class, answer().class);
                assert_eq!(decoded.request, answer().request);
                assert_eq!(decoded.result, answer().result);
            }
            // The end of an exchange can find the decoding's job already holding the permit.
            // Dropping the decoding cannot stop a running job: it finishes its bounded decoding and
            // only then gives back its permit and its charge, as every running job does. So the
            // executor is idle once a charge of the class's whole capacity is granted and a job
            // then runs behind the one permit.
            let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
            let whole_class = executor
                .reserve(MemoryClass::Bulk, capacity)
                .await
                .assured("every charge returns once the last job gives back its permit");
            executor
                .run_behind(
                    CpuSemaphore::DataPath,
                    whole_class,
                    |_charge, _cancellation| (),
                )
                .await
                .assured("the last job gives back its permit");
            let data_path = executor.snapshot().data_path;
            assert_eq!(
                data_path.waiting, 0,
                "no decoding still waits for the permit"
            );
            assert_eq!(data_path.running, 0, "every job gave back its permit");
            assert_eq!(
                executor.memory(MemoryClass::Bulk).reserved_bytes,
                0,
                "no charge remains"
            );
        });
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_bulk_receive_admission_releases_held_input_and_cancelled_jobs() {
    nervix_model_harness::shuttle::check_random_and_pct(|| {
        shuttle::future::block_on(async {
            a_decode_read_with_its_input_takes_no_charge_behind_a_waiter().await;
            a_nested_decode_waits_for_its_whole_charge_holding_nothing().await;
            nested_decode_cancellation_keeps_its_own_input_charge().await;
        });
    });
}

/// An encoding whose output outgrows its first charge while its class has no room for more is
/// backpressure, not a failed frame: it gives back what it holds, waits for the larger charge, and
/// completes once room frees.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn an_encoding_that_outgrows_a_full_class_waits_for_room_and_completes() {
    let executor = Executor::default();
    let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
    // The class keeps exactly the first charge an encoding takes, so the encoding starts and then
    // finds no room to grow.
    let held = executor
        .try_reserve(
            MemoryClass::Bulk,
            capacity
                .checked_sub(super::INITIAL_MESSAGE_CHARGE)
                .assured("the bulk class is larger than one message's first charge"),
        )
        .assured("the empty bulk class holds all but one first charge");
    let granted_before = executor.memory(MemoryClass::Bulk).granted;
    let envelope = RequestEnvelope {
        class: PoolClass::Bulk,
        request: "fetch_state_snapshot".to_owned(),
        payload: vec![7; 64 * 1024],
    };
    let encoder = executor.clone();
    let encoding = nervix_primitives::task::spawn(async move {
        super::encode_rkyv(&encoder, MemoryClass::Bulk.into(), 1024 * 1024, envelope).await
    });
    // The first attempt is granted its charge and runs inline, then gives the charge back to wait
    // for a larger one.
    while executor.memory(MemoryClass::Bulk).granted == granted_before {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
    }
    for _ in 0..256 {
        nervix_primitives::task::yield_now().await;
    }
    assert!(
        !encoding.is_finished(),
        "an encoding that found its class full waits for room instead of failing its frame"
    );
    drop(held);
    let encoded = encoding
        .await
        .assured("the encoding task is joined")
        .assured("the encoding completes once its class has room");
    let decoding = executor
        .try_reserve(
            MemoryClass::Bulk,
            u64::try_from(encoded.len()).assured("the encoded envelope's length fits u64"),
        )
        .assured("the class has room to decode the envelope");
    let decoded = super::decode_rkyv_within::<RequestEnvelope>(&executor, encoded, decoding)
        .await
        .assured("the completed encoding decodes as an envelope");
    assert_eq!(decoded.value.payload, vec![7; 64 * 1024]);
    drop(decoded);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// An encoding whose output outgrows what its operation may produce fails at once, however much
/// room its class has. The failure says so in a typed cause, on which a sender decides whether less
/// of the same would go through, and the encoding keeps no charge.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn an_encoding_past_its_operations_limit_fails_with_that_limit_as_its_cause() {
    let executor = Executor::default();
    let limit = PAYLOAD_BYTES;
    let failure = super::encode_rkyv(&executor, MemoryClass::Bulk.into(), limit, request())
        .await
        .err()
        .assured("an envelope is longer than the payload it carries");
    assert!(
        matches!(failure.current_context(), TransportError::Encode(_)),
        "an envelope that cannot be encoded is an encoding failure, not {failure:?}"
    );
    let exceeded = failure
        .downcast_ref::<BufferLimitExceeded>()
        .assured("the limit the output outgrew is beneath the encoding failure");
    assert_eq!(exceeded.limit, limit);
    assert!(exceeded.required > limit);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
}
