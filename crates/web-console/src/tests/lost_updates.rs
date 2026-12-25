//! An `UPDATE ... STATE` whose answer was lost with its connection, or leaves its outcome unknown:
//! the server keeps no outcome of it, and a second run computes its values from the ones the first
//! one wrote. The console says so and leaves the statement to the operator, while every other
//! command is sent again.

use leptos::prelude::Owner;

use super::*;

const UPDATE: &str = "UPDATE RELAY profiles MATERIALIZED STATE record SET quota = state.quota + 1;";
const DELETE: &str = "DELETE DEDUPLICATOR seen STATE keys;";

/// The texts of the terminal's lines.
fn shown(signals: WebConsoleSignals) -> Vec<String> {
    let lines = signals.terminal_lines.get_untracked().into_lines();
    lines.into_iter().map(|entry| entry.line.text).collect()
}

/// What the terminal says about the lost statement `query`.
fn loss_of(query: &str) -> Vec<String> {
    lost_update_lines(query)
        .into_iter()
        .map(|line| line.text)
        .collect()
}

#[test]
fn an_update_the_server_may_have_received_is_reported_and_not_sent_again() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Pending);
        let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
        requests.confirm_leader();
        let update = requests.issue(repl_command(UPDATE));
        let delete = requests.issue(repl_command(DELETE));
        let update = sent(requests.accept(update));
        let delete = sent(requests.accept(delete));
        requests.handed_to_socket(update.request_id);
        requests.handed_to_socket(delete.request_id);

        end_requests_of_connection(signals, &mut requests);
        assert_eq!(shown(signals), loss_of(UPDATE));
        requests.confirm_leader();
        let resent = requests.release_held();
        assert_eq!(
            sent_commands(&resent),
            sent_commands(&[delete]),
            "a second DELETE only removes what still matches"
        );

        end_requests_of_connection(signals, &mut requests);
        assert_eq!(shown(signals), loss_of(UPDATE), "a loss is reported once");
    });
}

#[test]
fn an_update_the_server_never_received_waits_for_the_next_connection() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Pending);
        let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
        requests.confirm_leader();
        let first = requests.issue(repl_command("SHOW CLUSTER STATUS;"));
        let update = requests.issue(repl_command(UPDATE));
        let first = sent(requests.accept(first));
        let update = sent(requests.accept(update));
        // The connection failed while the console wrote the first request, before the update.
        requests.handed_to_socket(first.request_id);

        end_requests_of_connection(signals, &mut requests);
        assert!(shown(signals).is_empty());
        requests.confirm_leader();
        let resent = requests.release_held();
        assert_eq!(sent_commands(&resent), sent_commands(&[first, update]));
    });
}

#[test]
fn an_update_whose_answer_leaves_it_unknown_is_reported_and_not_sent_again() {
    for cause in [
        nervix_client_wire::UnknownOutcomeCause::StillApplying,
        nervix_client_wire::UnknownOutcomeCause::LeadershipLost,
    ] {
        Owner::new().with(|| {
            let signals = subscription_signals(SubscriptionTabState::Pending);
            let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
            requests.confirm_leader();
            let update = requests.issue(repl_command(UPDATE));
            let next = requests.issue(repl_command("SHOW CLUSTER STATUS;"));
            let update = sent(requests.accept(update));
            let next = sent(requests.accept(next));
            requests.handed_to_socket(next.request_id);
            let ClientRequest::Command(command) = &update.request else {
                panic!("the console sends the update as a command");
            };
            let mut unknown = completed_outcome("the outcome is not known yet");
            unknown.execution_reference = command.execution_reference.clone();
            unknown.disposition = CommandDisposition::OutcomeUnknown(cause);
            unknown.diagnostics.push(Diagnostic {
                message: "no leader confirmed the statement".to_string(),
                span: None,
            });
            let answer = reply(update.request_id, ReplyBody::Command(Box::new(unknown)));
            let Routed::Reply(answered) = requests.route(answer) else {
                panic!("the reply's identity names the update in flight");
            };
            assert!(matches!(
                apply_reply(signals, &mut requests, *answered),
                SessionStep::Continue
            ));

            let reported = [
                TermLine::error("the outcome is not known yet").text,
                "- no leader confirmed the statement".to_string(),
                unrepeated_update_line().text,
            ];
            assert_eq!(shown(signals), reported);
            assert!(requests.release_held().is_empty());

            end_requests_of_connection(signals, &mut requests);
            assert_eq!(shown(signals), reported, "the update is settled");
            requests.confirm_leader();
            let resent = requests.release_held();
            assert_eq!(sent_commands(&resent), sent_commands(&[next]));
        });
    }
}

#[test]
fn an_update_answered_against_the_session_contract_is_reported_and_not_sent_again() {
    let foreign = |_: &ClientMessage| ReplyBody::Command(Box::new(completed_outcome("foreign")));
    let other_kind = |_: &ClientMessage| {
        ReplyBody::DomainList(DomainList {
            domains: Vec::new(),
        })
    };
    let answers: [fn(&ClientMessage) -> ReplyBody; 2] = [foreign, other_kind];
    for answer in answers {
        Owner::new().with(|| {
            let signals = subscription_signals(SubscriptionTabState::Pending);
            let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
            requests.confirm_leader();
            let update = requests.issue(repl_command(UPDATE));
            let update = sent(requests.accept(update));
            requests.handed_to_socket(update.request_id);
            let Routed::Reply(answered) = requests.route(reply(update.request_id, answer(&update)))
            else {
                panic!("the reply's identity names the update in flight");
            };
            assert!(matches!(
                apply_reply(signals, &mut requests, *answered),
                SessionStep::Abandon
            ));

            end_requests_of_connection(signals, &mut requests);
            let shown = shown(signals);
            let [violation, loss @ ..] = shown.as_slice() else {
                panic!("the terminal names the violation");
            };
            assert!(violation.contains("protocol violation"), "{violation}");
            assert_eq!(loss, loss_of(UPDATE));
            requests.confirm_leader();
            assert!(requests.release_held().is_empty());
        });
    }
}
