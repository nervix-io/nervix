//! Prove that a write is settled only by what proves its outcome, against a model of the table.

use std::num::NonZeroU64;

use super::{Evidence, WriteState};

/// What Snowflake does with the request of one attempt.
#[derive(Clone, Copy, PartialEq, Eq, kani::Arbitrary)]
enum Course {
    /// The request does not get there, or is refused before its insert runs.
    NotTaken,
    /// The insert runs and appends its rows.
    Appends,
    /// The insert runs, and its guard lets no row through.
    Guarded,
    /// The insert runs and fails, or is cancelled.
    Fails,
}

/// What reaches the emitter of the answer to one attempt.
#[derive(Clone, Copy, PartialEq, Eq, kani::Arbitrary)]
enum Answer {
    Arrives,
    /// Nothing certain arrives, or nothing at all.
    IsLost,
    /// It states a number of appended rows that no insert of the write's rows can have.
    MakesNoSense,
}

/// One attempt from every state that earlier ones can leave, which covers any number of them.
#[kani::proof]
fn a_write_is_settled_only_by_what_proves_its_outcome() {
    let rows: NonZeroU64 = kani::any();
    let may_have: bool = kani::any();
    let stored_before: bool = kani::any();
    // Rows can only be in the table once Snowflake may have taken a request for them.
    kani::assume(!stored_before || may_have);

    let course: Course = kani::any();
    let answer: Answer = kani::any();
    // An insert that succeeded is not made again under its request ID. Its first outcome is given
    // again instead.
    let (stored, told) = match course {
        Course::NotTaken => (stored_before, Evidence::NotTaken),
        Course::Appends => (true, Evidence::Appended(rows.get())),
        Course::Guarded | Course::Fails if stored_before => (true, Evidence::Appended(rows.get())),
        Course::Guarded => (false, Evidence::Appended(0)),
        Course::Fails => (false, Evidence::Failed),
    };
    let evidence = match answer {
        Answer::Arrives => told,
        Answer::IsLost => Evidence::Unclear,
        Answer::MakesNoSense => {
            let stated: u64 = kani::any();
            kani::assume(stated != 0 && stated != rows.get());
            Evidence::Appended(stated)
        }
    };

    let state = WriteState::after(evidence, rows, may_have);
    if state == WriteState::Written {
        kani::assert(
            stored,
            "a write counts as made only when its rows are stored",
        );
    }
    if state == WriteState::NotWritten {
        kani::assert(
            !stored,
            "a write counts as not made only when its rows are missing",
        );
    }
    if answer == Answer::Arrives && (course != Course::NotTaken || !may_have) {
        kani::assert(
            state != WriteState::Open,
            "an answer about the insert settles the write, and so does the refusal of the only \
             request",
        );
    }

    kani::cover!(
        state == WriteState::Written && rows.get() == u64::MAX,
        "the largest write is made"
    );
    kani::cover!(
        state == WriteState::Written && stored_before && course == Course::Fails,
        "a repeat learns that the first request was made"
    );
    kani::cover!(
        state == WriteState::NotWritten && may_have && course == Course::Guarded,
        "a repeat learns that no request was made"
    );
    kani::cover!(
        state == WriteState::Open && evidence == Evidence::NotTaken && stored,
        "a refused repeat does not say that the rows are stored"
    );
    kani::cover!(
        state == WriteState::Open && evidence == Evidence::NotTaken && !stored,
        "a refused repeat does not say that the rows are missing"
    );
    kani::cover!(
        state == WriteState::NotWritten && evidence == Evidence::NotTaken,
        "the only request is refused"
    );
    kani::cover!(
        rows.get() < u64::MAX && evidence == Evidence::Appended(rows.get() + 1) && stored,
        "one row too many is stated"
    );
    kani::cover!(
        rows.get() > 1 && evidence == Evidence::Appended(rows.get() - 1) && !stored,
        "one row too few is stated"
    );
}
