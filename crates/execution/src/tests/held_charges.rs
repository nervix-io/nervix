//! Charges that show in a line of the node's held memory: a reservation or a charged allocation
//! held as a line keeps the line and the total equal to what it stands for, through every split,
//! merge, growth and narrowing, and gives it all back when it ends.

use meticulous::OptionExt as _;

use crate::{Executor, MemoryClass};

#[test]
fn a_charge_held_as_a_line_shows_its_bytes_wherever_the_charge_goes() {
    let executor = Executor::default();
    let held = executor.held_memory();
    let deliveries = held.line(nervix_models::HeldMemoryHolder::Deliveries);
    let figures = || {
        let report = held.report();
        (
            report.total_bytes,
            report
                .bytes_of(nervix_models::HeldMemoryHolder::Deliveries)
                .assured("a report lists every kind of holder"),
        )
    };
    let grant = executor
        .try_reserve(MemoryClass::Relay, 10_000)
        .expect("an empty relay budget takes a small operation")
        .held_as(&deliveries);
    assert_eq!(figures(), (10_000, 10_000));

    let (body, room) = grant.split(4_000).expect("the grant covers its first part");
    assert_eq!(
        figures(),
        (10_000, 10_000),
        "a split moves bytes and counts none twice"
    );
    drop(room);
    assert_eq!(
        figures(),
        (4_000, 4_000),
        "a part given back leaves the line"
    );

    let scratch = executor
        .try_reserve(MemoryClass::Relay, 1_000)
        .expect("the budget takes the scratch");
    let mut body = body.merge(scratch).expect("one class rejoins");
    assert_eq!(
        figures(),
        (5_000, 5_000),
        "a merged charge shows what it stands for"
    );

    body.grow_to(6_000).expect("the budget has room");
    assert_eq!(figures(), (6_000, 6_000));

    let mut charged = crate::ChargedBytes::from_owned(vec![7; 100], body);
    let lent = charged
        .lend(5_900)
        .expect("the body lends the room beyond its own bytes");
    assert_eq!(
        figures(),
        (6_000, 6_000),
        "a lent part keeps showing where its charge does"
    );
    charged
        .take_back(lent)
        .expect("the lent part joins the charge it came from");
    assert_eq!(figures(), (6_000, 6_000), "and is not counted twice");
    charged.keep_charge_for(400);
    assert_eq!(
        figures(),
        (500, 500),
        "narrowing the charge narrows the line"
    );
    assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 500);

    drop(charged);
    assert_eq!(figures(), (0, 0));
    assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
}

#[test]
fn an_encoded_body_shows_its_charge_once_however_many_destinations_share_it() {
    let executor = Executor::default();
    let held = executor.held_memory();
    let deliveries = held.line(nervix_models::HeldMemoryHolder::Deliveries);
    let charge = executor
        .try_reserve(MemoryClass::Relay, 100)
        .expect("an empty relay budget takes a small body");
    let body = crate::ChargedBytes::from_owned(vec![1; 100], charge).held_as(&deliveries);
    let shared = body.clone();
    let report = held.report();
    assert_eq!(report.total_bytes, 100);
    assert_eq!(
        report.bytes_of(nervix_models::HeldMemoryHolder::Deliveries),
        Some(100)
    );
    // A handle on an allocation another handle shares keeps showing where it was first shown.
    let again = shared
        .clone()
        .held_as(&held.line(nervix_models::HeldMemoryHolder::Emitters));
    assert_eq!(held.report().total_bytes, 100);
    drop(body);
    drop(shared);
    assert_eq!(
        held.report().total_bytes,
        100,
        "the last handle keeps the body"
    );
    drop(again);
    assert_eq!(held.report().total_bytes, 0);
}

#[test]
fn a_merge_shows_the_whole_charge_in_the_line_of_the_charge_it_joins() {
    let executor = Executor::default();
    let held = executor.held_memory();
    let deliveries = held.line(nervix_models::HeldMemoryHolder::Deliveries);
    let emitters = held.line(nervix_models::HeldMemoryHolder::Emitters);
    let line = |holder| {
        held.report()
            .bytes_of(holder)
            .assured("a report lists every kind of holder")
    };

    // A part shown in a line joins a charge shown in none: the whole charge shows in that line.
    let plain = executor
        .try_reserve(MemoryClass::Relay, 300)
        .expect("an empty relay budget takes a small charge");
    let shown = executor
        .try_reserve(MemoryClass::Relay, 200)
        .expect("the budget takes a second small charge")
        .held_as(&deliveries);
    let merged = plain.merge(shown).expect("one class rejoins");
    assert_eq!(held.report().total_bytes, 500);
    assert_eq!(line(nervix_models::HeldMemoryHolder::Deliveries), 500);

    // A part shown in another line leaves it as it joins this charge's line.
    let other = executor
        .try_reserve(MemoryClass::Relay, 50)
        .expect("the budget takes a third small charge")
        .held_as(&emitters);
    assert_eq!(line(nervix_models::HeldMemoryHolder::Emitters), 50);
    let merged = merged.merge(other).expect("one class rejoins");
    assert_eq!(line(nervix_models::HeldMemoryHolder::Emitters), 0);
    assert_eq!(line(nervix_models::HeldMemoryHolder::Deliveries), 550);
    assert_eq!(held.report().total_bytes, 550, "nothing counts twice");

    drop(merged);
    assert_eq!(held.report().total_bytes, 0);
    assert_eq!(line(nervix_models::HeldMemoryHolder::Deliveries), 0);
}
