//! Relay-tab restoration through the production tab and reply owners.

use nervix_client_wire::{
    RefusalRecovery, RefusedOpenAvailable, RowParametrization, SubscriptionRefusal,
};
use nervix_models::{FieldName, ParametrizerName, ParseAsType, SchemaField};

use super::*;

/// The outcome of a restoration the server refused for now.
fn refused(refusal: SubscriptionRefusal, recovery: RefusalRecovery) -> SubscribeOutcome {
    SubscribeOutcome {
        disposition: SubscribeDisposition::Refused { refusal, recovery },
        message: "not available on this attempt".to_string(),
        diagnostics: Vec::new(),
    }
}

/// Answers the restoration of the one tab, sent as `request`, with `outcome`.
fn answer_restoration(
    signals: WebConsoleSignals,
    requests: &mut SessionRequests,
    request: RequestId,
    outcome: SubscribeOutcome,
) {
    apply_subscribe_outcome(
        signals,
        requests,
        SubscriptionStarted {
            request_id: request,
            tab_id: 1,
            statement: "CREATE SUBSCRIPTION live TO orders;",
            origin: SubscriptionOrigin::Restoration,
        },
        outcome,
    );
}

/// The wait of the one tab, which the server refused to restore for now.
fn refused_wait(signals: WebConsoleSignals) -> RestorationWait {
    signals.subscription_tabs.with_untracked(|tabs| {
        let SubscriptionTabState::Refused { wait, .. } = &tabs[0].state else {
            panic!("a transient refusal keeps the tab's contract and what it waits for");
        };
        *wait
    })
}

/// Fails the restoration of the one tab without an answer, as when its request was cancelled.
fn fail_restoration(signals: WebConsoleSignals) -> Option<TabPause> {
    fail_subscription_start(
        signals,
        1,
        SubscriptionOrigin::Restoration,
        RestorationFailure::Unanswered,
        vec![TermLine::error("request cancelled")],
    )
}

/// The console's status of an open transaction.
fn open_transaction() -> TransactionStatus {
    TransactionStatus::new(
        "transaction".to_string(),
        domain_name("tenant"),
        TransactionLifecycle::Open,
        TransactionPosition::new(1),
        0,
    )
    .assured("no operation of the open test transaction applied")
}

#[test]
fn restoring_a_tab_carries_the_schema_its_acknowledged_generation_announced() {
    Owner::new().with(|| {
        let mut stream = test_stream();
        stream.schema = RowSchema {
            fields: vec![
                SchemaField {
                    name: FieldName::parse("value").assured("a valid field name"),
                    ty: ParseAsType::I32,
                    optional: false,
                    sensitive: false,
                },
                SchemaField {
                    name: FieldName::parse("secret").assured("a valid field name"),
                    ty: ParseAsType::String,
                    optional: true,
                    sensitive: true,
                },
            ],
            parametrization: Some(
                RowParametrization::new(
                    ParametrizerName::parse("tenant").assured("a valid parametrizer name"),
                    vec![SchemaField {
                        name: FieldName::parse("tenant_id").assured("a valid key field name"),
                        ty: ParseAsType::String,
                        optional: false,
                        sensitive: false,
                    }],
                )
                .assured("the parametrization declares a nonempty key"),
            ),
        };
        let schema = stream.schema.clone();
        let signals = subscription_signals(SubscriptionTabState::Open(stream));
        interrupt_subscription_tabs(signals);
        let mut starts = signals.begin_restorations();
        let ConsoleRequest::SubscriptionStart {
            request, origin, ..
        } = starts.remove(0)
        else {
            panic!("the interrupted tab restores through a subscribe request");
        };
        assert_eq!(origin, SubscriptionOrigin::Restoration);
        assert_eq!(request.expected_schema, Some(schema));
    });
}

#[test]
fn a_terminal_restoration_refusal_keeps_the_tabs_rows_and_ends_its_attempts() {
    for refusal in [
        SubscriptionRefusal::DomainNotFound,
        SubscriptionRefusal::RelayNotFound,
        SubscriptionRefusal::RelayChanged,
    ] {
        Owner::new().with(|| {
            let signals = subscription_signals(SubscriptionTabState::Open(test_stream()));
            signals.subscription_tabs.update(|tabs| {
                tabs[0].lines.push(TermLine::output("{\"value\":1}"));
            });
            interrupt_subscription_tabs(signals);
            assert_eq!(signals.begin_restorations().len(), 1);
            let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
            let outcome = refused(refusal, RefusalRecovery::Retry);
            answer_restoration(signals, &mut requests, request_id(1), outcome);
            signals.subscription_tabs.with_untracked(|tabs| {
                assert!(matches!(tabs[0].state, SubscriptionTabState::Ended));
                assert_eq!(
                    tabs[0].lines.clone().into_lines()[0].line.text,
                    "{\"value\":1}"
                );
                assert!(tabs[0].state.can_resubscribe());
            });
            assert!(
                requests.tab_pauses.is_empty(),
                "an ended tab takes no pause"
            );
            interrupt_subscription_tabs(signals);
            assert!(!signals.has_interrupted_tab());
            assert!(signals.begin_restorations().is_empty());
            assert_eq!(signals.active_subscription_tab.get_untracked(), Some(1));
        });
    }
}

#[test]
fn a_restoration_refusal_preserves_the_operators_repl_history() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Open(test_stream()));
        signals.terminal_lines.update(|lines| {
            lines.push(TermLine::output("the operator's own output"));
        });
        interrupt_subscription_tabs(signals);
        assert_eq!(signals.begin_restorations().len(), 1);
        let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
        let outcome = refused(SubscriptionRefusal::Unavailable, RefusalRecovery::Retry);
        answer_restoration(signals, &mut requests, request_id(1), outcome);
        let history = signals.terminal_lines.get_untracked().into_lines();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].line.text, "the operator's own output");
    });
}

#[test]
fn the_announcement_of_its_own_request_restores_a_refused_tab_at_once() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Open(test_stream()));
        let state = RwSignal::new(ConsoleConnectionState::Connected);
        interrupt_subscription_tabs(signals);
        assert_eq!(signals.begin_restorations().len(), 1);
        let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
        let outcome = refused(SubscriptionRefusal::Unavailable, RefusalRecovery::Announced);
        answer_restoration(signals, &mut requests, request_id(7), outcome);
        assert_eq!(
            refused_wait(signals),
            RestorationWait::Announcement(request_id(7))
        );
        assert!(
            requests.tab_pauses.is_empty(),
            "a refusal whose end is announced takes no pause"
        );
        for (kind, request) in [
            (RefusedOpenKind::Subscription, request_id(6)),
            (RefusedOpenKind::Producer, request_id(7)),
        ] {
            let other = ServerEvent::RefusedOpenAvailable(RefusedOpenAvailable {
                request_id: request,
                kind,
            });
            let step = apply_event(signals, state, &mut requests, other);
            assert!(matches!(step, SessionStep::Continue));
            assert!(
                !signals.has_interrupted_tab(),
                "the announcement of another open restores nothing"
            );
        }
        let available = ServerEvent::RefusedOpenAvailable(RefusedOpenAvailable {
            request_id: request_id(7),
            kind: RefusedOpenKind::Subscription,
        });
        let step = apply_event(signals, state, &mut requests, available);
        assert!(matches!(step, SessionStep::Continue));
        assert!(signals.has_interrupted_tab());
        assert_eq!(signals.begin_restorations().len(), 1);
    });
}

#[test]
fn a_tab_the_consoles_transaction_holds_back_waits_for_that_transaction_alone() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Open(test_stream()));
        interrupt_subscription_tabs(signals);
        assert_eq!(signals.begin_restorations().len(), 1);
        signals.transaction_status.set(Some(open_transaction()));
        let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
        let outcome = refused(SubscriptionRefusal::InTransaction, RefusalRecovery::Retry);
        answer_restoration(signals, &mut requests, request_id(1), outcome);
        assert!(
            requests.tab_pauses.is_empty(),
            "the transaction's end is no timer's business"
        );
        assert!(signals.has_interrupted_tab());
        assert!(signals.holds_transaction());
        signals.subscription_tabs.with_untracked(|tabs| {
            let told = tabs[0].lines.clone().into_lines();
            assert!(
                told.iter().any(|entry| entry
                    .line
                    .text
                    .contains("restoring once the session's transaction ends")),
                "the tab says what it waits for"
            );
        });
        signals.transaction_status.set(Some(reverted_transaction()));
        assert!(!signals.holds_transaction());
        assert_eq!(signals.begin_restorations().len(), 1);
    });
}

#[test]
fn a_refusal_nothing_announces_pauses_the_tab_for_a_growing_time_of_its_own() {
    for refusal in [
        SubscriptionRefusal::InTransaction,
        SubscriptionRefusal::InvalidStatement,
        SubscriptionRefusal::NameInUse,
        SubscriptionRefusal::InvalidFilter,
        SubscriptionRefusal::Unavailable,
    ] {
        Owner::new().with(|| {
            let signals = subscription_signals(SubscriptionTabState::Open(test_stream()));
            interrupt_subscription_tabs(signals);
            assert_eq!(signals.begin_restorations().len(), 1);
            let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
            for seconds in [1, 2, 4, 5, 5] {
                let outcome = refused(refusal, RefusalRecovery::Retry);
                answer_restoration(signals, &mut requests, request_id(1), outcome);
                let taken = std::mem::take(&mut requests.tab_pauses);
                let [pause] = taken.as_slice() else {
                    panic!("each refusal hands the session loop one pause: {taken:?}");
                };
                assert_eq!(pause.pause.delay, Duration::from_secs(seconds));
                assert_eq!(refused_wait(signals), RestorationWait::Pause(pause.pause));
                signals.subscription_tabs.with_untracked(|tabs| {
                    assert_eq!(tabs[0].state.label(), "interrupted");
                    assert!(!tabs[0].state.can_resubscribe());
                });
                assert!(
                    signals.begin_restorations().is_empty(),
                    "nothing restores a tab that still pauses"
                );
                signals
                    .end_restoration_waits(|_, wait| wait == RestorationWait::Pause(pause.pause));
                assert_eq!(signals.begin_restorations().len(), 1);
                assert!(
                    signals.begin_restorations().is_empty(),
                    "a tab whose restoration is in flight is not restored twice"
                );
            }
            assert!(
                signals
                    .terminal_lines
                    .get_untracked()
                    .into_lines()
                    .is_empty()
            );
        });
    }
}

#[test]
fn a_pause_of_an_earlier_refusal_does_not_cut_a_later_one_short() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Open(test_stream()));
        interrupt_subscription_tabs(signals);
        assert_eq!(signals.begin_restorations().len(), 1);
        let first = fail_restoration(signals).assured("an unanswered restoration pauses");
        // The connection ended and its replacement refused the tab again, while the first pause
        // was still running.
        interrupt_subscription_tabs(signals);
        assert_eq!(signals.begin_restorations().len(), 1);
        let second = fail_restoration(signals).assured("an unanswered restoration pauses");
        assert_eq!(first.pause.delay, second.pause.delay);
        signals.end_restoration_waits(|_, wait| wait == RestorationWait::Pause(first.pause));
        assert_eq!(refused_wait(signals), RestorationWait::Pause(second.pause));
        signals.end_restoration_waits(|_, wait| wait == RestorationWait::Pause(second.pause));
        assert!(signals.has_interrupted_tab());
    });
}

#[test]
fn closing_a_waiting_tab_removes_it_and_releases_its_name() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Restoring(test_restoration()));
        let pause = fail_restoration(signals).assured("an unanswered restoration pauses");
        assert!(signals.begin_subscription_close(1).is_none());
        assert!(signals.subscription_tabs.get_untracked().is_empty());
        assert_eq!(signals.active_subscription_tab.get_untracked(), None);
        signals.end_restoration_waits(|_, wait| wait == RestorationWait::Pause(pause.pause));
        assert!(!signals.has_interrupted_tab());
        assert!(signals.begin_restorations().is_empty());
    });
}

#[test]
fn reconnect_retries_a_waiting_contract_immediately_and_resets_its_delay() {
    Owner::new().with(|| {
        let stream = test_stream();
        let schema = stream.schema.clone();
        let signals = subscription_signals(SubscriptionTabState::Open(stream));
        interrupt_subscription_tabs(signals);
        assert_eq!(signals.begin_restorations().len(), 1);
        fail_restoration(signals).assured("an unanswered restoration pauses");
        assert!(signals.begin_restorations().is_empty());
        interrupt_subscription_tabs(signals);
        let starts = signals.begin_restorations();
        let [ConsoleRequest::SubscriptionStart { request, .. }] = starts.as_slice() else {
            panic!("the replacement session immediately restores the desired tab");
        };
        assert_eq!(request.expected_schema, Some(schema));
        let pause = fail_restoration(signals).assured("the replacement keeps its retry policy");
        assert_eq!(
            pause.pause.delay,
            ConsolePacing::default().restoration().first()
        );
    });
}

#[test]
fn a_late_failed_restoration_of_a_closing_tab_does_not_enter_the_repl() {
    Owner::new().with(|| {
        let signals = subscription_signals(SubscriptionTabState::Restoring(test_restoration()));
        assert!(signals.begin_subscription_close(1).is_none());
        let mut requests = SessionRequests::new(Some(SESSION_LIMITS));
        let outcome = refused(SubscriptionRefusal::Unavailable, RefusalRecovery::Retry);
        answer_restoration(signals, &mut requests, request_id(1), outcome);
        assert!(signals.subscription_tabs.get_untracked().is_empty());
        assert!(requests.tab_pauses.is_empty());
        assert!(
            signals
                .terminal_lines
                .get_untracked()
                .into_lines()
                .is_empty()
        );
    });
}
