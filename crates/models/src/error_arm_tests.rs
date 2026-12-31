//! Error arms: what a selector covers, which arm never runs, and what an alteration does to a list.
//!
//! Layer: test harness.
//! - **Owns.** The coverage of every selector over every class, the refusal of unreachable arms,
//!   and what each alteration changes in a list, leaves as it was, or refuses.
//! - **Depends on.** The error arm Models and the error classes.
//! - **Must not know.** The grammar, the registry or the statement that holds a list.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::collections::BTreeMap;

use super::*;
use crate::{AssignmentTarget, FieldName, FieldReference, Literal};

fn relay(name: &str) -> RelayName {
    RelayName::parse(name).assured("the test name satisfies the relay name grammar")
}

fn position(number: u64) -> ErrorArmPosition {
    ErrorArmPosition::new(NonZeroU64::new(number).assured("test positions count from one"))
}

fn send_to(name: &str) -> ErrorArmAction {
    ErrorArmAction::SendTo {
        relay: relay(name),
        assignments: vec![Assignment {
            target: AssignmentTarget::bare(
                FieldName::parse("reason")
                    .assured("the test name satisfies the field name grammar"),
            ),
            value: Expression::Literal(Literal::Bool(true)),
        }],
    }
}

fn arm(class: ErrorClassSelector, actions: Vec<ErrorArmAction>) -> ErrorArm {
    ErrorArm {
        class,
        where_clause: None,
        body: ErrorArmBody::new(actions, false).assured("the test writes at least one action"),
    }
}

fn conditional(class: ErrorClassSelector) -> ErrorArm {
    ErrorArm {
        where_clause: Some(Expression::Literal(Literal::Bool(true))),
        ..arm(class, vec![ErrorArmAction::Log])
    }
}

const CODEC: ErrorClassSelector = ErrorClassSelector::Class(MessageErrorClass::CODEC);
const LIMIT: ErrorClassSelector = ErrorClassSelector::Class(MessageErrorClass::LIMIT);
const DESTINATION_LIMIT: ErrorClassSelector =
    ErrorClassSelector::Class(MessageErrorClass::DESTINATION_LIMIT);
const REFUSED: ErrorClassSelector = ErrorClassSelector::Class(MessageErrorClass::REFUSED);
const REJECTED: ErrorClassSelector = ErrorClassSelector::Group(MessageErrorClassGroup::Rejected);
const FAILED: ErrorClassSelector = ErrorClassSelector::Group(MessageErrorClassGroup::Failed);

/// Three arms no one of which hides another.
fn written() -> ErrorArms {
    ErrorArms::new(vec![
        arm(CODEC, vec![ErrorArmAction::Drop]),
        arm(REFUSED, vec![ErrorArmAction::Log]),
        arm(ErrorClassSelector::Any, vec![send_to("errors")]),
    ])
}

fn altered(
    alteration: ErrorArmsAlteration,
) -> error_stack::Result<ErrorArms, ErrorArmsAlterationError> {
    let mut arms = written();
    arms.apply_alteration(&alteration)?;
    Ok(arms)
}

fn refusal(arms: &ErrorArms, alteration: ErrorArmsAlteration) -> ErrorArmsAlterationError {
    let mut candidate = arms.clone();
    let report = candidate
        .apply_alteration(&alteration)
        .expect_err("the alteration does not apply to the list");
    assert_eq!(&candidate, arms, "a refused alteration changes nothing");
    report.current_context().clone()
}

#[test]
fn every_class_has_its_own_selector_and_every_selector_its_own_keyword() {
    let mut keywords = BTreeMap::new();
    for selector in ErrorClassSelector::ALL {
        assert_eq!(keywords.insert(selector.keyword(), selector), None);
        assert_eq!(selector.to_string(), selector.keyword());
    }
    assert_eq!(keywords.len(), ErrorClassSelector::ALL.len());
    for class in MessageErrorClass::ALL {
        // A class is written with the words its name joins.
        let keyword = class.as_str().to_uppercase().replace('_', " ");
        assert_eq!(
            keywords.get(keyword.as_str()),
            Some(&ErrorClassSelector::Class(class))
        );
    }
}

#[test]
fn a_selector_covers_the_classes_of_its_part_of_the_class_tree() {
    for class in MessageErrorClass::ALL {
        assert!(ErrorClassSelector::Any.covers(class));
        assert_eq!(
            REJECTED.covers(class),
            class.group() == MessageErrorClassGroup::Rejected
        );
        assert_eq!(
            FAILED.covers(class),
            class.group() == MessageErrorClassGroup::Failed
        );
        for selected in MessageErrorClass::ALL {
            let covered = class == selected
                || (selected == MessageErrorClass::LIMIT
                    && class == MessageErrorClass::DESTINATION_LIMIT);
            assert_eq!(ErrorClassSelector::Class(selected).covers(class), covered);
        }
    }
}

#[test]
fn a_selector_covers_another_exactly_when_it_covers_its_every_class() {
    for wider in ErrorClassSelector::ALL {
        for narrower in ErrorClassSelector::ALL {
            let covers_classes = MessageErrorClass::ALL
                .into_iter()
                .filter(|class| narrower.covers(*class))
                .all(|class| wider.covers(class));
            assert_eq!(
                wider.covers_selector(narrower),
                covers_classes,
                "{wider} over {narrower}"
            );
        }
    }
}

#[test]
fn an_arm_acts_rethrows_or_both_and_never_does_neither() {
    assert_eq!(ErrorArmBody::new(Vec::new(), false), None);
    let actions = vec![send_to("errors"), ErrorArmAction::Log, ErrorArmAction::Drop];
    let handled = ErrorArmBody::new(actions.clone(), false)
        .assured("an arm that writes an action ends normally");
    assert!(!handled.rethrows());
    assert_eq!(handled.actions().cloned().collect::<Vec<_>>(), actions);
    let rethrown =
        ErrorArmBody::new(actions.clone(), true).assured("an arm may act before it rethrows");
    assert!(rethrown.rethrows());
    assert_eq!(rethrown.actions().cloned().collect::<Vec<_>>(), actions);
    let alone =
        ErrorArmBody::new(Vec::new(), true).assured("an arm may rethrow without doing anything");
    assert!(alone.rethrows());
    assert_eq!(alone.actions().count(), 0);
    assert_eq!(
        ErrorArmBody::Handle(ErrorArmAction::Drop.into()),
        ErrorArmBody::new(vec![ErrorArmAction::Drop], false)
            .assured("one action ends the arm normally")
    );
}

#[test]
fn an_arm_below_one_that_covers_it_without_a_condition_is_unreachable() {
    assert_eq!(ErrorArms::NONE.unreachable_arm(), None);
    assert_eq!(written().unreachable_arm(), None);
    for wider in ErrorClassSelector::ALL {
        for narrower in ErrorClassSelector::ALL {
            let arms = ErrorArms::new(vec![
                arm(wider, vec![ErrorArmAction::Log]),
                conditional(narrower),
            ]);
            let unreachable = wider
                .covers_selector(narrower)
                .then_some(UnreachableErrorArm {
                    position: position(2),
                    class: narrower,
                    covered_by: position(1),
                    covering_class: wider,
                });
            assert_eq!(arms.unreachable_arm(), unreachable);
            // A condition lets the errors it does not hold for reach the arm below.
            let arms = ErrorArms::new(vec![
                conditional(wider),
                arm(narrower, vec![ErrorArmAction::Log]),
            ]);
            assert_eq!(arms.unreachable_arm(), None);
        }
    }
    let arms = ErrorArms::new(vec![
        conditional(ErrorClassSelector::Any),
        arm(LIMIT, vec![ErrorArmAction::Drop]),
        arm(REFUSED, vec![ErrorArmAction::Drop]),
        arm(DESTINATION_LIMIT, vec![ErrorArmAction::Log]),
    ]);
    let unreachable = arms
        .unreachable_arm()
        .assured("a destination limit is a limit, which the second arm handles");
    assert_eq!(
        unreachable.to_string(),
        "error arm 4 (ON DESTINATION LIMIT ERROR) can never run, because error arm 2 (ON LIMIT \
         ERROR) above it covers every error it covers and has no WHERE"
    );
}

#[test]
fn arms_are_numbered_from_one_and_name_the_relays_they_send_to() {
    let numbers = written()
        .numbered()
        .map(|(position, arm)| (position.get().get(), arm.class))
        .collect::<Vec<_>>();
    assert_eq!(
        numbers,
        [(1, CODEC), (2, REFUSED), (3, ErrorClassSelector::Any)]
    );
    let mut arms = written();
    arms.apply_alteration(&ErrorArmsAlteration::Add {
        arm: ErrorArm {
            class: FAILED,
            where_clause: None,
            body: ErrorArmBody::Rethrow(vec![send_to("outages"), send_to("errors")]),
        },
        position: Some(position(1)),
    })
    .assured("an arm is added above the first");
    assert_eq!(
        arms.send_relays()
            .into_iter()
            .map(RelayName::as_str)
            .collect::<Vec<_>>(),
        ["errors", "outages"]
    );
    assert_eq!(
        arms.sends()
            .into_iter()
            .map(RelayName::as_str)
            .collect::<Vec<_>>(),
        ["outages", "errors", "errors"],
        "every SEND TO counts, in the order the list writes them"
    );
    assert!(ErrorArms::NONE.send_relays().is_empty());
}

#[test]
fn arms_read_the_row_they_handle_only_to_send_it_or_to_test_more_than_the_error() {
    let reading = |scope: FieldScope| {
        Some(Expression::Field(FieldReference::scoped(
            scope,
            FieldName::parse("flag").assured("the test name satisfies the field name grammar"),
        )))
    };
    for (arms, reads) in [
        (Vec::new(), false),
        (
            vec![
                arm(CODEC, vec![ErrorArmAction::Log, ErrorArmAction::Drop]),
                ErrorArm {
                    where_clause: reading(FieldScope::Error),
                    ..arm(REFUSED, vec![ErrorArmAction::Drop])
                },
                ErrorArm {
                    class: ErrorClassSelector::Any,
                    where_clause: None,
                    body: ErrorArmBody::Rethrow(Vec::new()),
                },
            ],
            false,
        ),
        (
            vec![ErrorArm {
                where_clause: reading(FieldScope::Input),
                ..arm(REFUSED, vec![ErrorArmAction::Drop])
            }],
            true,
        ),
        (
            vec![ErrorArm {
                where_clause: reading(FieldScope::PartialOutput),
                ..arm(REFUSED, vec![ErrorArmAction::Drop])
            }],
            true,
        ),
        (
            vec![ErrorArm {
                class: FAILED,
                where_clause: None,
                body: ErrorArmBody::Rethrow(vec![send_to("errors")]),
            }],
            true,
        ),
    ] {
        assert_eq!(ErrorArms::new(arms.clone()).read_rows(), reads, "{arms:?}");
    }
}

#[test]
fn an_added_arm_takes_its_position_and_moves_the_later_arms_down() {
    let added = arm(LIMIT, vec![ErrorArmAction::Drop]);
    for number in 1..=4 {
        let arms = altered(ErrorArmsAlteration::Add {
            arm: added.clone(),
            position: Some(position(number)),
        })
        .assured("the position is in the list or just past it");
        let mut expected = written().iter().cloned().collect::<Vec<_>>();
        let index = position(number)
            .index()
            .assured("the test position fits an index");
        expected.insert(index, added.clone());
        assert_eq!(arms, ErrorArms::new(expected));
    }
    assert_eq!(
        altered(ErrorArmsAlteration::Add {
            arm: added.clone(),
            position: None,
        })
        .assured("an arm is always appended"),
        altered(ErrorArmsAlteration::Add {
            arm: added.clone(),
            position: Some(position(4)),
        })
        .assured("the position is just past the list")
    );
    assert_eq!(
        refusal(
            &written(),
            ErrorArmsAlteration::Add {
                arm: added,
                position: Some(position(5)),
            }
        ),
        ErrorArmsAlterationError::AddOutsideList {
            position: position(5),
            written: 3,
        }
    );
}

#[test]
fn dropping_and_replacing_name_one_arm_by_its_position() {
    let arms = altered(ErrorArmsAlteration::Drop {
        position: position(2),
    })
    .assured("the list holds a second arm");
    assert_eq!(
        arms.iter().map(|arm| arm.class).collect::<Vec<_>>(),
        [CODEC, ErrorClassSelector::Any]
    );
    let replacement = conditional(FAILED);
    let arms = altered(ErrorArmsAlteration::Replace {
        position: position(2),
        arm: replacement.clone(),
    })
    .assured("the list holds a second arm");
    assert_eq!(
        arms.iter().map(|arm| arm.class).collect::<Vec<_>>(),
        [CODEC, FAILED, ErrorClassSelector::Any]
    );
    assert_eq!(arms.iter().nth(1), Some(&replacement));

    for number in [4, u64::MAX] {
        let absent = ErrorArmsAlterationError::ArmNotWritten {
            position: position(number),
            written: 3,
        };
        assert_eq!(
            refusal(
                &written(),
                ErrorArmsAlteration::Drop {
                    position: position(number),
                }
            ),
            absent
        );
        assert_eq!(
            refusal(
                &written(),
                ErrorArmsAlteration::Replace {
                    position: position(number),
                    arm: replacement.clone(),
                }
            ),
            absent
        );
    }
}

#[test]
fn the_whole_list_is_set_or_dropped_at_once() {
    let first = conditional(REJECTED);
    let second = arm(FAILED, vec![ErrorArmAction::Log]);
    assert_eq!(
        altered(ErrorArmsAlteration::Set {
            first: first.clone(),
            rest: vec![second.clone()],
        })
        .assured("a complete list replaces any list"),
        ErrorArms::new(vec![first, second])
    );
    assert_eq!(
        altered(ErrorArmsAlteration::DropAll).assured("the list holds arms to drop"),
        ErrorArms::NONE
    );
    assert_eq!(
        refusal(&ErrorArms::NONE, ErrorArmsAlteration::DropAll),
        ErrorArmsAlterationError::NoArmWritten
    );
}
