//! Prove that a body takes a chunk exactly when it stays within its bound with it, and that the
//! allocation it grows to never passes the bound, for every size.

use super::Room;

#[kani::proof]
fn a_body_takes_exactly_the_chunks_that_fit_and_never_grows_past_its_bound() {
    let held: usize = kani::any();
    let capacity: usize = kani::any();
    let chunk: usize = kani::any();
    let bound: usize = kani::any();
    // Every chunk taken so far kept the body within its bound and within its allocation.
    kani::assume(held <= bound && held <= capacity);
    // An allocation and a slice never pass isize::MAX bytes.
    let longest = isize::MAX.cast_unsigned();
    kani::assume(capacity <= longest && chunk <= longest);

    let room = Room::for_chunk(held, capacity, chunk, bound);

    let wide = |bytes: usize| u128::try_from(bytes).expect("a size fits u128");
    let needed = wide(held) + wide(chunk);
    match room {
        Room::PastBound => assert!(needed > wide(bound)),
        Room::Held => {
            assert!(needed <= wide(bound));
            assert!(needed <= wide(capacity));
        }
        Room::Grown { additional } => {
            assert!(needed <= wide(bound));
            assert!(needed > wide(capacity));
            let doubled = wide(capacity) * 2;
            let wanted = if doubled > needed { doubled } else { needed };
            let allowed = if wanted > wide(bound) {
                wide(bound)
            } else {
                wanted
            };
            assert_eq!(wide(held) + wide(additional), allowed);
        }
    }
    kani::cover!(
        needed == wide(bound) && matches!(room, Room::Grown { .. }),
        "the chunk fills the body to its bound"
    );
    kani::cover!(
        needed == wide(bound) + 1 && room == Room::PastBound,
        "the chunk is one byte too long"
    );
    kani::cover!(
        needed == wide(capacity) && room == Room::Held,
        "the chunk fills the allocation"
    );
    kani::cover!(
        bound == usize::MAX && capacity == longest && matches!(room, Room::Grown { .. }),
        "the largest allocation has to grow"
    );
}
