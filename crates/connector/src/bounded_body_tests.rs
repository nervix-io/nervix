#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use nervix_execution::HeldMemory;
use nervix_models::HeldMemoryHolder;

use super::*;

/// The allocation a body holds, as its line counts it.
fn allocation(body: &BoundedBody) -> u64 {
    body.bytes.capacity().arch_into()
}

/// A body's allocation grows as its chunks arrive but never past the bound, a chunk that would take
/// the body past it is refused and changes nothing, and everything the body holds counts on its
/// line until it is dropped.
#[test]
fn a_body_holds_no_more_than_its_bound_however_its_chunks_arrive() {
    let memory = HeldMemory::new();
    let line = memory.line(HeldMemoryHolder::Ingest);
    let mut body = BoundedBody::empty(100, Some(&line));
    for (chunk, held) in [([1_u8; 30], 30), ([2; 30], 60), ([3; 30], 100)] {
        assert_eq!(body.take(&chunk), BodyChunk::Taken);
        assert_eq!(
            memory.report().total_bytes,
            held,
            "the allocation doubles, but never past the bound"
        );
    }
    assert_eq!(
        body.take(&[4; 11]),
        BodyChunk::PastBound,
        "a chunk that takes the body past its bound is refused"
    );
    assert_eq!(body.bytes().len(), 90, "a refused chunk changes nothing");
    assert_eq!(body.take(&[5; 10]), BodyChunk::Taken);
    assert_eq!(
        body.bytes().len(),
        100,
        "a chunk that reaches the bound exactly is taken"
    );
    assert_eq!(memory.report().total_bytes, 100);
    drop(body);
    assert_eq!(memory.report().total_bytes, 0);
}

/// Whatever the bound, around the powers of two where a doubling vector overshoots most, and
/// whatever the size of the chunks, the allocation never passes the bound, the line counts exactly
/// the allocation, the body is the chunks it took in order, and a body read to its bound fills its
/// allocation exactly.
#[test]
fn no_chunk_sequence_takes_the_allocation_past_the_bound() {
    for bound in [1_u64, 7, 8, 9, 63, 64, 65, 127, 128, 129, 1_000] {
        let bound_bytes: usize = bound.arch_into();
        for chunk_size in 1..=bound_bytes.min(70) {
            let memory = HeldMemory::new();
            let line = memory.line(HeldMemoryHolder::Ingest);
            let mut body = BoundedBody::empty(bound, Some(&line));
            let mut expected = Vec::new();
            let mut fill = 0_u8;
            loop {
                fill = fill.wrapping_add(1);
                let chunk = vec![fill; chunk_size];
                let taken = body.take(&chunk);
                assert!(
                    allocation(&body) <= bound,
                    "bound {bound}, chunks of {chunk_size}: an allocation of {} bytes",
                    allocation(&body)
                );
                assert_eq!(memory.report().total_bytes, allocation(&body));
                if taken == BodyChunk::PastBound {
                    break;
                }
                expected.extend_from_slice(&chunk);
            }
            assert_eq!(
                body.bytes(),
                expected,
                "bound {bound}, chunks of {chunk_size}"
            );
            let rest = bound_bytes
                .checked_sub(body.bytes().len())
                .assured("the body never holds more than its bound");
            assert_eq!(body.take(&vec![0; rest]), BodyChunk::Taken);
            assert_eq!(
                allocation(&body),
                bound,
                "bound {bound}, chunks of {chunk_size}: a body read to its bound fills its \
                 allocation exactly"
            );
        }
    }
}

/// Below the bound the allocation doubles each time it grows, so a body that arrives a byte at a
/// time moves to a larger allocation a logarithmic number of times, never once per chunk. Only the
/// last growth stops at the bound.
#[test]
fn growth_below_the_bound_doubles_the_allocation() {
    let mut body = BoundedBody::empty(1_000, None);
    let mut allocations = Vec::new();
    for _ in 0..1_000 {
        assert_eq!(body.take(&[7]), BodyChunk::Taken);
        let current = allocation(&body);
        if allocations.last() != Some(&current) {
            allocations.push(current);
        }
    }
    assert_eq!(
        allocations,
        [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1_000],
        "each growth doubles the allocation until the bound caps it"
    );
}

/// A read body keeps its bytes and the count of their allocation together, and the count stays on
/// the line until its owner drops it.
#[test]
fn a_read_body_keeps_its_count_until_its_owner_drops_it() {
    let memory = HeldMemory::new();
    let line = memory.line(HeldMemoryHolder::Ingest);
    let mut body = BoundedBody::empty(64, Some(&line));
    assert_eq!(body.take(b"an answer"), BodyChunk::Taken);
    let held_before = memory.report().total_bytes;

    let ReadBody { bytes, held } = body.into_read();

    assert_eq!(bytes, b"an answer");
    let capacity: u64 = bytes.capacity().arch_into();
    assert_eq!(held_before, capacity);
    assert_eq!(memory.report().total_bytes, capacity);
    assert_eq!(held.as_ref().map(HeldBytes::bytes), Some(capacity));
    drop((bytes, held));
    assert_eq!(memory.report().total_bytes, 0);
}
