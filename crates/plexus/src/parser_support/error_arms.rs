//! The grammar of error arms and of the changes an `ALTER` makes to a list of them.
//!
//! Layer: language.
//! - **Owns.** An arm's class words, condition, actions and ending, the list of arms a route or a
//!   node writes, the positional and whole-list changes to one, and the operations that change the
//!   lists of a processor whose construction no `ALTER` changes.
//! - **Depends on.** Shared language tokens, the shared `SET` construction and `WHERE` grammars and
//!   vocabulary models.
//! - **Must not know.** Which statement holds a list, registry state or runtime execution.
//!
//! A route of every route-bearing node and an emitter write the same list, so this is the one
//! grammar of both.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    AlterErrorArmsOperation, AssignmentTargetScope, ErrorArm, ErrorArmAction, ErrorArmBody,
    ErrorArmPosition, ErrorArms, ErrorArmsAlteration, ErrorClassSelector, FailedErrorClass,
    MessageErrorClass, MessageErrorClassGroup, RejectedErrorClass, RouteConstruction,
};

use super::{
    ParseError, RelayRole, alter_op_separator, altered_route, kw, kw_phrase2, kw_phrase3,
    nonzero_u64_value, relay_in_role, set_only_alter_route_construction,
    set_only_route_construction, where_expression,
};
use crate::lexer::{Identifier, Token};

type Grammar<'src, Output> = Boxed<'src, 'src, &'src [Token], Output, extra::Err<ParseError<'src>>>;

/// The arms a route or an emitter of a `CREATE` writes, of which there may be none.
pub(crate) fn error_arms<'src>() -> Grammar<'src, ErrorArms> {
    written_arms(error_arm(set_only_route_construction()))
}

/// The arms a whole route inside an `ALTER` writes, whose lists end where the next operation
/// begins.
pub(crate) fn alter_error_arms<'src>() -> Grammar<'src, ErrorArms> {
    written_arms(error_arm(set_only_alter_route_construction()))
}

fn written_arms<'src>(arm: Grammar<'src, ErrorArm>) -> Grammar<'src, ErrorArms> {
    arm.repeated()
        .collect::<Vec<_>>()
        .map(ErrorArms::new)
        .boxed()
}

/// One change to a list of arms inside an `ALTER`: `ADD <arm> [AT <n>]`, `DROP ON ERROR <n>`,
/// `REPLACE ON ERROR <n> <arm>`, `SET <arm> …` for the complete list, or `DROP ON ERROR` for none.
pub(crate) fn error_arms_alteration<'src>() -> Grammar<'src, ErrorArmsAlteration> {
    let arm = error_arm(set_only_alter_route_construction());
    let add = kw(Identifier::Add)
        .ignore_then(arm.clone())
        .then(
            kw(Identifier::At)
                .ignore_then(error_arm_position())
                .or_not(),
        )
        .map(|(arm, position)| ErrorArmsAlteration::Add { arm, position });
    let drop = kw_phrase3(Identifier::Drop, Identifier::On, Identifier::Error)
        .ignore_then(error_arm_position().or_not())
        .map(|position| match position {
            Some(position) => ErrorArmsAlteration::Drop { position },
            None => ErrorArmsAlteration::DropAll,
        });
    let replace = kw_phrase3(Identifier::Replace, Identifier::On, Identifier::Error)
        .ignore_then(error_arm_position())
        .then(arm.clone())
        .map(|(position, arm)| ErrorArmsAlteration::Replace { position, arm });
    let set = kw(Identifier::Set)
        .ignore_then(arm.clone())
        .then(arm.repeated().collect::<Vec<_>>())
        .map(|(first, rest)| ErrorArmsAlteration::Set { first, rest });
    choice((add.boxed(), drop.boxed(), replace.boxed(), set.boxed())).boxed()
}

/// One change to the error arms of a processor whose construction no `ALTER` changes: to its own
/// list, or `ALTER ROUTE TO <relay> <change>` to the list of one of its routes.
pub(super) fn alter_error_arms_operation<'src>() -> Grammar<'src, AlterErrorArmsOperation> {
    let route = altered_route()
        .then(error_arms_alteration())
        .map(
            |(relay, alteration)| AlterErrorArmsOperation::AlterRouteErrorArms {
                relay,
                alteration,
            },
        );
    let node = error_arms_alteration()
        .map(|alteration| AlterErrorArmsOperation::AlterErrorArms { alteration });
    choice((route.boxed(), node.boxed())).boxed()
}

/// The operations of an `ALTER` that changes nothing but error arms, at least one, separated as
/// every `ALTER` separates them.
pub(crate) fn alter_error_arms_operations<'src>() -> Grammar<'src, Vec<AlterErrorArmsOperation>> {
    alter_error_arms_operation()
        .separated_by(alter_op_separator())
        .at_least(1)
        .collect::<Vec<_>>()
        .boxed()
}

/// The number `DESCRIBE` shows beside an arm.
fn error_arm_position<'src>() -> Grammar<'src, ErrorArmPosition> {
    nonzero_u64_value(
        "error_arm_number",
        "error arms are numbered from 1 in the order the list writes them",
    )
    .map(ErrorArmPosition::new)
    .boxed()
}

/// `ON <class> ERROR [WHERE <condition>] <action> … [RETHROW]`, whose `SEND TO` reads its `SET` as
/// `construction` does.
fn error_arm<'src, Construction>(construction: Construction) -> Grammar<'src, ErrorArm>
where
    Construction:
        Parser<'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> + Clone + 'src,
{
    kw(Identifier::On)
        .ignore_then(error_class_selector())
        .then_ignore(kw(Identifier::Error))
        .then(where_expression().or_not())
        .then(error_arm_body(construction))
        .map(|((class, where_clause), body)| ErrorArm {
            class,
            where_clause,
            body,
        })
        .boxed()
}

/// The words between `ON` and `ERROR`: a class, a group of the class tree, or its root.
fn error_class_selector<'src>() -> Grammar<'src, ErrorClassSelector> {
    choice(ErrorClassSelector::ALL.map(|selector| selector_words(selector).to(selector).boxed()))
        .boxed()
}

fn selector_words<'src>(selector: ErrorClassSelector) -> Grammar<'src, ()> {
    let word = match selector {
        ErrorClassSelector::Any => Identifier::Any,
        ErrorClassSelector::Group(MessageErrorClassGroup::Rejected) => Identifier::Rejected,
        ErrorClassSelector::Group(MessageErrorClassGroup::Failed) => Identifier::Failed,
        ErrorClassSelector::Class(MessageErrorClass::Rejected(class)) => match class {
            RejectedErrorClass::Codec => Identifier::Codec,
            RejectedErrorClass::Validation => Identifier::Validation,
            RejectedErrorClass::Evaluation => Identifier::Evaluation,
            RejectedErrorClass::Limit => Identifier::Limit,
            RejectedErrorClass::DestinationLimit => {
                return kw_phrase2(Identifier::Destination, Identifier::Limit)
                    .ignored()
                    .boxed();
            }
            RejectedErrorClass::Refused => Identifier::Refused,
        },
        ErrorClassSelector::Class(MessageErrorClass::Failed(class)) => match class {
            FailedErrorClass::Unavailable => Identifier::Unavailable,
            FailedErrorClass::Throttled => Identifier::Throttled,
            FailedErrorClass::Timeout => Identifier::Timeout,
            FailedErrorClass::Interrupted => Identifier::Interrupted,
            FailedErrorClass::Internal => Identifier::Internal,
        },
    };
    kw(word).ignored().boxed()
}

/// The actions an arm runs, at least one unless it ends with `RETHROW`.
fn error_arm_body<'src, Construction>(construction: Construction) -> Grammar<'src, ErrorArmBody>
where
    Construction:
        Parser<'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> + Clone + 'src,
{
    let acting = error_arm_action(construction)
        .repeated()
        .at_least(1)
        .collect::<Vec<_>>()
        .then(kw(Identifier::Rethrow).or_not())
        .map(|(actions, rethrow)| {
            ErrorArmBody::new(actions, rethrow.is_some())
                .verified("the grammar above reads at least one action")
        });
    let rethrowing = kw(Identifier::Rethrow).to(ErrorArmBody::Rethrow(Vec::new()));
    choice((acting.boxed(), rethrowing.boxed())).boxed()
}

fn error_arm_action<'src, Construction>(construction: Construction) -> Grammar<'src, ErrorArmAction>
where
    Construction:
        Parser<'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> + Clone + 'src,
{
    let send_to = kw_phrase2(Identifier::Send, Identifier::To)
        .ignore_then(relay_in_role(RelayRole::Error))
        .then(construction)
        .try_map(|(relay, construction), span| {
            let targets_are_bare = construction
                .assignments
                .iter()
                .all(|assignment| assignment.target.scope == AssignmentTargetScope::Bare);
            if construction.inherit.is_some()
                || construction.where_clause.is_some()
                || !construction.invocations.is_empty()
                || construction.assignments.is_empty()
                || !targets_are_bare
            {
                return Err(Rich::custom(
                    span,
                    "SEND TO of an error arm requires bare SET assignments only",
                ));
            }
            Ok(ErrorArmAction::SendTo {
                relay,
                assignments: construction.assignments,
            })
        });
    choice((
        send_to.boxed(),
        kw(Identifier::Log).to(ErrorArmAction::Log).boxed(),
        kw(Identifier::Drop).to(ErrorArmAction::Drop).boxed(),
    ))
    .boxed()
}

#[cfg(test)]
#[path = "error_arms_tests.rs"]
mod tests;
