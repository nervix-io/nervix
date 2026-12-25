//! Which replies end requests: their own outcomes, shared refusals and cancellations. Streamed
//! command records and individual producer row parts do not answer a request on their own.

use strum::IntoEnumIterator as _;

use crate::{ClientRequestKind, ReplyBodyKind};

/// The session contract's requests and the outcome each one is answered with, written out
/// independently of the mapping under test.
const OUTCOMES: [(ClientRequestKind, ReplyBodyKind); 20] = [
    (ClientRequestKind::Command, ReplyBodyKind::Command),
    (ClientRequestKind::Suggest, ReplyBodyKind::Suggest),
    (ClientRequestKind::Choice, ReplyBodyKind::Choice),
    (ClientRequestKind::ListDomains, ReplyBodyKind::DomainList),
    (
        ClientRequestKind::SelectDomain,
        ReplyBodyKind::DomainSelection,
    ),
    (ClientRequestKind::AttachTransaction, ReplyBodyKind::Attach),
    (
        ClientRequestKind::InspectTransaction,
        ReplyBodyKind::Inspection,
    ),
    (ClientRequestKind::Subscribe, ReplyBodyKind::Subscribe),
    (ClientRequestKind::Unsubscribe, ReplyBodyKind::Unsubscribe),
    (ClientRequestKind::Cancel, ReplyBodyKind::Cancel),
    (
        ClientRequestKind::AttachDomainClock,
        ReplyBodyKind::DomainClockAttach,
    ),
    (
        ClientRequestKind::DetachDomainClock,
        ReplyBodyKind::DomainClockDetach,
    ),
    (ClientRequestKind::OpenIngestor, ReplyBodyKind::OpenIngestor),
    (
        ClientRequestKind::ProducerCredit,
        ReplyBodyKind::ProducerCredit,
    ),
    (ClientRequestKind::SubmitBatch, ReplyBodyKind::Submission),
    (
        ClientRequestKind::CloseIngestor,
        ReplyBodyKind::CloseIngestor,
    ),
    (ClientRequestKind::OpenEmitter, ReplyBodyKind::OpenEmitter),
    (
        ClientRequestKind::ReadEmitterBatch,
        ReplyBodyKind::ReadEmitterBatch,
    ),
    (
        ClientRequestKind::SettleEmitterBatch,
        ReplyBodyKind::SettleEmitterBatch,
    ),
    (ClientRequestKind::CloseEmitter, ReplyBodyKind::CloseEmitter),
];

/// The requests no `RequestCancelled` ever ends: a cancellation is answered at once, and neither a
/// credit request nor a submitted batch can be withdrawn.
const UNCANCELLABLE: [ClientRequestKind; 3] = [
    ClientRequestKind::Cancel,
    ClientRequestKind::ProducerCredit,
    ClientRequestKind::SubmitBatch,
];

#[test]
fn the_table_names_every_request_and_gives_every_outcome_to_exactly_one_of_them() {
    let requests: Vec<ClientRequestKind> = OUTCOMES.iter().map(|(request, _)| *request).collect();
    let every_request: Vec<ClientRequestKind> = ClientRequestKind::iter().collect();
    assert_eq!(
        requests, every_request,
        "the table names every request, in the order the contract declares them"
    );

    // Both tables are fixed: every reply kind is compared with the twenty requests' outcomes.
    for reply in ReplyBodyKind::iter() {
        let mut answered = Vec::new();
        for (request, outcome) in OUTCOMES {
            if outcome == reply {
                answered.push(request);
            }
        }
        let owns_outcome = !matches!(
            reply,
            ReplyBodyKind::Cancelled
                | ReplyBodyKind::Rejected
                | ReplyBodyKind::WasmStateRecord
                | ReplyBodyKind::DescribeRecord
                | ReplyBodyKind::SubmissionRowsPart
        );
        assert_eq!(
            answered.len(),
            usize::from(owns_outcome),
            "a {reply} reply is the terminal outcome of {answered:?}. Shared replies and parts of \
             a streamed answer have no terminal outcome of their own"
        );
    }
}

#[test]
fn a_request_is_answered_by_its_outcome_a_rejection_or_a_cancellation_that_can_reach_it() {
    for (request, outcome) in OUTCOMES {
        assert_eq!(request.outcome(), outcome, "the outcome of {request:?}");
        let cancellable = !UNCANCELLABLE.contains(&request);
        assert_eq!(request.is_cancellable(), cancellable, "{request:?}");
        for reply in ReplyBodyKind::iter() {
            let answers = match reply {
                ReplyBodyKind::Rejected => true,
                ReplyBodyKind::Cancelled => cancellable,
                other => other == outcome,
            };
            assert_eq!(
                request.is_answered_by(reply),
                answers,
                "whether a {reply} reply answers {request:?}"
            );
        }
    }
}

#[test]
fn a_reply_kind_is_named_as_its_snake_case_variant() {
    assert_eq!(ReplyBodyKind::DomainList.to_string(), "domain_list");
    assert_eq!(ReplyBodyKind::Command.to_string(), "command");
    assert_eq!(
        <&'static str>::from(ReplyBodyKind::DomainClockAttach),
        "domain_clock_attach"
    );
}
