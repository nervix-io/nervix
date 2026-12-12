//! Shared lexical clauses of emitter publication policies.
//!
//! Layer: language.
//! - **Owns.** NO ACK, acknowledged windows and request policies as reusable grammar units, and the
//!   `ON LOST IN FLIGHT` clause that follows a policy's retry policy where the entity declares that
//!   a transfer can break partway in that mode.
//! - **Depends on.** Shared language tokens, acknowledgement/retry vocabulary and each entity's
//!   declaration of where its transfers can break partway.
//! - **Must not know.** A connector's allowed policy set, clients or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use super::*;

pub(super) struct AcknowledgedPolicy {
    pub window: AckWindow,
    pub ack_timeout: String,
    pub retry_policy: EmitterRetryPolicy,
}

/// Whether a statement of one entity in one publishing mode may write `ON LOST IN FLIGHT` after the
/// mode's retry policy.
#[derive(Debug, Clone)]
pub(super) enum LostInFlightClause {
    /// The entity declares that a transfer can break partway in this mode, so the clause is offered
    /// and accepted. Whether the client's transport requires it is decided on the complete
    /// statement, against its client.
    Offered,
    /// The clause is refused by name and never offered.
    Refused(LostInFlightRefusal),
}

impl LostInFlightClause {
    /// The clause a statement of the entity `S` in the publishing mode `mode` may write, as the
    /// entity declares it.
    pub(super) fn of<S: EmitterDeclaration + EmitterEntityModel>(
        mode: EmitterPublishingModeKind,
    ) -> Self {
        match S::CAPABILITIES.lost_in_flight.refusal(S::KIND, mode) {
            Some(refusal) => Self::Refused(refusal),
            None => Self::Offered,
        }
    }
}

/// `ON LOST IN FLIGHT RESEND | ASSUME DELIVERED | FAIL`: the clause's composed keywords, offered as
/// one item, and the action that follows them.
fn lost_in_flight_action<'src>()
-> impl Parser<'src, &'src [Token], LostInFlightAction, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase([
        Identifier::On,
        Identifier::Lost,
        Identifier::In,
        Identifier::Flight,
    ])
    .ignore_then(lost_in_flight_actions())
    .boxed()
}

/// `RESEND`, `ASSUME DELIVERED` or `FAIL`: the action after `ON LOST IN FLIGHT`.
pub(super) fn lost_in_flight_actions<'src>()
-> impl Parser<'src, &'src [Token], LostInFlightAction, extra::Err<ParseError<'src>>> + Clone {
    choice((
        kw(Identifier::Resend).to(LostInFlightAction::Resend),
        kw_phrase2(Identifier::Assume, Identifier::Delivered)
            .to(LostInFlightAction::AssumeDelivered),
        kw(Identifier::Fail).to(LostInFlightAction::Fail),
    ))
    .boxed()
}

/// What follows a publishing mode's retry policy: an optional `ON LOST IN FLIGHT` where `clause`
/// offers it, and otherwise nothing, refusing one written by name.
fn lost_in_flight_after<'src>(
    clause: LostInFlightClause,
) -> impl Parser<'src, &'src [Token], Option<LostInFlightAction>, extra::Err<ParseError<'src>>> + Clone
{
    match clause {
        LostInFlightClause::Offered => lost_in_flight_action().or_not().boxed(),
        LostInFlightClause::Refused(refusal) => {
            refused_words(&[Identifier::On, Identifier::Lost], refusal)
                .to(None)
                .boxed()
        }
    }
}

pub(super) fn unconfirmed_policy<'src>(
    lost_in_flight: LostInFlightClause,
) -> impl Parser<'src, &'src [Token], EmitterRetryPolicy, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::No, Identifier::Ack)
        .ignore_then(emitter_retry_policy(lost_in_flight_after(lost_in_flight)))
        .boxed()
}

pub(super) fn acknowledged_policy<'src>(
    lost_in_flight: LostInFlightClause,
) -> impl Parser<'src, &'src [Token], AcknowledgedPolicy, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Ack)
        .ignore_then(acknowledged_policy_body(lost_in_flight))
        .boxed()
}

pub(super) fn acknowledged_policy_body<'src>(
    lost_in_flight: LostInFlightClause,
) -> impl Parser<'src, &'src [Token], AcknowledgedPolicy, extra::Err<ParseError<'src>>> + Clone {
    ack_window()
        .then(ack_timeout())
        .then(emitter_retry_policy(lost_in_flight_after(lost_in_flight)))
        .map(|((window, ack_timeout), retry_policy)| AcknowledgedPolicy {
            window,
            ack_timeout,
            retry_policy,
        })
        .boxed()
}

pub(super) fn request_policy<'src>(
    lost_in_flight: LostInFlightClause,
) -> impl Parser<'src, &'src [Token], EmitterRetryPolicy, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Ack)
        .ignore_then(emitter_retry_policy(lost_in_flight_after(lost_in_flight)))
        .boxed()
}
