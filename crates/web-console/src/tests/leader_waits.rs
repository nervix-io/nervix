//! What the console's session does while its node knows no leader: it keeps the connection, holds
//! what needs the leader in its place, and goes on when the node leads or names the leader's
//! console. A leader that could not confirm its lease announces nothing, so there a request takes a
//! pause of its own.

use leptos::prelude::Owner;
use nervix_client_wire::{LeadershipObserved, NodeEndpoints, SessionEnding};
use nervix_models::ClusterNodeName;

use super::*;

const LEADER_CONSOLE: &str = "http://node-2:17420/console/";

fn node_name(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test names a valid node")
}

/// What discovery knows of the leader `node-2`: its console, or nothing yet.
fn leader_endpoints(console: Option<&str>) -> NodeEndpoints {
    NodeEndpoints {
        node: node_name("node-2"),
        grpc_uri: None,
        web_console_uri: console
            .map(|console| Url::parse(console).assured("the test's console address is a URL")),
    }
}

fn leader_console() -> Url {
    Url::parse(LEADER_CONSOLE).assured("the test's console address is a URL")
}

/// One connection of the console's session.
struct Session {
    signals: WebConsoleSignals,
    state: RwSignal<ConsoleConnectionState>,
    requests: SessionRequests,
}

impl Session {
    /// A connection that opened and was told nothing yet.
    fn opened() -> Self {
        Self {
            signals: subscription_signals(SubscriptionTabState::Pending),
            state: RwSignal::new(ConsoleConnectionState::Connecting),
            requests: SessionRequests::new(Some(SESSION_LIMITS)),
        }
    }

    /// A connection whose node said that it leads, which the terminal already showed.
    fn served() -> Self {
        let mut session = Self::opened();
        assert!(matches!(session.leads(), SessionStep::LeaderConfirmed));
        session
            .signals
            .terminal_lines
            .set(TermLineHistory::default());
        session
    }

    fn told(&mut self, leadership: Leadership) -> SessionStep {
        let event = ServerEvent::Leadership(LeadershipObserved { leadership });
        apply_event(self.signals, self.state, &mut self.requests, event)
    }

    /// The serving node says that it leads.
    fn leads(&mut self) -> SessionStep {
        self.told(Leadership::ServingNode(node_name("node-1")))
    }

    /// Sends `request` as the operator does, and returns its message when it goes out at once.
    fn send(&mut self, request: ConsoleRequest) -> Option<ClientMessage> {
        let issued = self.requests.issue(request);
        match self.requests.accept(issued) {
            Admission::Sent(message) => Some(message),
            Admission::Held => None,
            Admission::Refused(refused) => panic!("the session refused: {}", refused.refusal),
        }
    }

    fn answered(&mut self, request: RequestId, body: ReplyBody) -> SessionStep {
        let Routed::Reply(answered) = self.requests.route(reply(request, body)) else {
            panic!("the reply answers a request in flight");
        };
        apply_reply(self.signals, &mut self.requests, *answered)
    }

    /// The node refuses `sent`, a command, because it cannot act as the leader.
    fn refuses(&mut self, sent: &ClientMessage, redirect: LeaderRedirect) -> SessionStep {
        let ClientRequest::Command(command) = &sent.request else {
            panic!("the test refuses a command");
        };
        let mut outcome = completed_outcome("the node does not lead");
        outcome.execution_reference = command.execution_reference.clone();
        outcome.disposition = CommandDisposition::NotLeader(redirect);
        self.answered(sent.request_id, ReplyBody::Command(Box::new(outcome)))
    }

    fn lines(&self) -> Vec<String> {
        let mut texts = Vec::new();
        for entry in self.signals.terminal_lines.get_untracked().into_lines() {
            texts.push(entry.line.text);
        }
        texts
    }
}

fn no_leader() -> LeaderRedirect {
    LeaderRedirect { leader: None }
}

#[test]
fn a_session_that_opens_without_a_leader_stays_open_and_names_each_reason_once() {
    Owner::new().with(|| {
        let mut session = Session::opened();
        for leadership in [
            Leadership::Unknown,
            Leadership::Unknown,
            Leadership::Remote(leader_endpoints(None)),
            Leadership::Remote(leader_endpoints(None)),
        ] {
            assert!(matches!(session.told(leadership), SessionStep::Continue));
            assert_eq!(
                session.state.get_untracked(),
                ConsoleConnectionState::Waiting
            );
        }
        assert!(matches!(session.leads(), SessionStep::LeaderConfirmed));
        assert_eq!(
            session.state.get_untracked(),
            ConsoleConnectionState::Connected
        );
        assert_eq!(
            session.lines(),
            [
                "topology: not-a-leader",
                "topology: not-a-leader, retry on leader 'node-2'",
                "connected to leader 'node-1'",
            ]
        );
    });
}

#[test]
fn a_session_goes_to_the_leader_as_soon_as_its_node_can_name_the_leaders_console() {
    Owner::new().with(|| {
        let mut session = Session::opened();
        session.told(Leadership::Unknown);
        let named = Leadership::Remote(leader_endpoints(Some(LEADER_CONSOLE)));
        let step = session.told(named);
        assert!(matches!(step, SessionStep::Redirect(console) if console == leader_console()));
        assert!(
            !session.state.get_untracked().was_served(),
            "no leader served this connection, so being sent back here can mean that nodes \
             disagree"
        );
    });
}

#[test]
fn a_session_a_leader_served_stays_served_until_it_is_sent_to_the_next_leader() {
    Owner::new().with(|| {
        let mut session = Session::served();
        session.told(Leadership::Unknown);
        let named = Leadership::Remote(leader_endpoints(Some(LEADER_CONSOLE)));
        let step = session.told(named);
        assert!(matches!(step, SessionStep::Redirect(console) if console == leader_console()));
        assert!(session.state.get_untracked().was_served());
    });
}

#[test]
fn an_election_that_nothing_waits_for_leaves_no_line() {
    Owner::new().with(|| {
        let mut session = Session::served();
        assert!(matches!(
            session.told(Leadership::Unknown),
            SessionStep::Continue
        ));
        assert_eq!(
            session.state.get_untracked(),
            ConsoleConnectionState::Connected,
            "the session its node served stays open through the election"
        );
        assert!(matches!(session.leads(), SessionStep::LeaderConfirmed));
        assert!(session.lines().is_empty(), "{:?}", session.lines());
    });
}

#[test]
fn a_command_issued_during_an_election_waits_for_the_leader_and_says_so() {
    Owner::new().with(|| {
        let mut session = Session::served();
        session.told(Leadership::Unknown);
        assert!(
            session.send(repl_command("LIST DOMAINS;")).is_none(),
            "a node that knows no leader is asked nothing that needs one"
        );
        assert!(session.requests.holds_leader_work());
        report_missing_leader(session.signals, &mut session.requests);
        report_missing_leader(session.signals, &mut session.requests);
        assert!(session.requests.release_held().is_empty());
        assert!(matches!(session.leads(), SessionStep::LeaderConfirmed));
        let released = session.requests.release_held();
        assert_eq!(sent_queries(&released), ["LIST DOMAINS;"]);
        assert_eq!(
            session.lines(),
            ["topology: not-a-leader", "connected to leader 'node-1'"]
        );
    });
}

#[test]
fn a_command_refused_during_an_election_arms_no_pause_and_goes_out_again_as_itself() {
    Owner::new().with(|| {
        let mut session = Session::served();
        let sent = session
            .send(repl_command("CREATE DOMAIN tenant;"))
            .assured("a served session sends a command at once");
        session.told(Leadership::Unknown);
        assert!(
            matches!(session.refuses(&sent, no_leader()), SessionStep::Continue),
            "only an election can help, and the node announces its end"
        );
        assert!(session.requests.release_held().is_empty());
        session.leads();
        let repeated = session.requests.release_held();
        assert_eq!(sent_commands(&repeated), sent_commands(&[sent]));
    });
}

#[test]
fn a_command_whose_leader_could_not_confirm_its_lease_takes_a_pause_of_its_own() {
    Owner::new().with(|| {
        let mut session = Session::served();
        let sent = session
            .send(repl_command("CREATE DOMAIN tenant;"))
            .assured("a served session sends a command at once");
        let SessionStep::RetryCommand(wait) = session.refuses(&sent, no_leader()) else {
            panic!("nothing announces that a leader confirmed its lease");
        };
        assert_eq!(wait.delay, ConsolePacing::default().retry().first());
        assert!(
            !session.requests.command_retries.is_uncertain(wait.order),
            "a command the node refused to run has not run"
        );
        assert!(
            session.send(repl_command("LIST DOMAINS;")).is_none(),
            "later work keeps its place behind the command"
        );
        assert!(session.requests.release_held().is_empty());
        session.requests.command_retries.ready(wait.order);
        let repeated = session.requests.release_held();
        assert_eq!(
            sent_queries(&repeated),
            ["CREATE DOMAIN tenant;", "LIST DOMAINS;"]
        );
        assert_eq!(
            execution_references(&repeated)[0],
            execution_references(&[sent])[0]
        );
        assert_eq!(session.lines(), ["topology: not-a-leader"]);
    });
}

#[test]
fn a_node_that_leads_again_ends_the_pause_of_every_waiting_command() {
    Owner::new().with(|| {
        let mut session = Session::served();
        let sent = session
            .send(repl_command("CREATE DOMAIN tenant;"))
            .assured("a served session sends a command at once");
        let SessionStep::RetryCommand(_) = session.refuses(&sent, no_leader()) else {
            panic!("nothing announces that a leader confirmed its lease");
        };
        session.told(Leadership::Unknown);
        assert!(session.requests.release_held().is_empty());
        assert!(matches!(session.leads(), SessionStep::LeaderConfirmed));
        assert_eq!(
            sent_queries(&session.requests.release_held()),
            ["CREATE DOMAIN tenant;"]
        );
    });
}

#[test]
fn a_refusal_that_names_the_leaders_console_moves_the_session_and_keeps_the_command() {
    Owner::new().with(|| {
        let mut session = Session::served();
        let sent = session
            .send(repl_command("CREATE DOMAIN tenant;"))
            .assured("a served session sends a command at once");
        let redirect = LeaderRedirect {
            leader: Some(leader_endpoints(Some(LEADER_CONSOLE))),
        };
        let step = session.refuses(&sent, redirect);
        assert!(matches!(step, SessionStep::Redirect(console) if console == leader_console()));
        session.requests.end_connection();
        session.requests.install_limits(SESSION_LIMITS);
        session.leads();
        let repeated = session.requests.release_held();
        assert_eq!(sent_commands(&repeated), sent_commands(&[sent]));
    });
}

/// A connection that attached the session's transaction and was answered without a leader.
fn session_with_an_owed_attach(mut session: Session) -> (Session, SessionStep) {
    let attach = session.requests.issue(ConsoleRequest::AttachTransaction(
        AttachTransactionRequest {
            transaction_id: "transaction".to_string(),
        },
    ));
    let attach = sent(session.requests.accept_connection(attach));
    let refused = ReplyBody::Attach(AttachOutcome {
        disposition: AttachDisposition::NotLeader(no_leader()),
        message: "the node does not lead".to_string(),
        diagnostics: Vec::new(),
    });
    let step = session.answered(attach.request_id, refused);
    (session, step)
}

#[test]
fn a_transaction_attach_without_a_leader_goes_out_before_any_command_once_one_leads() {
    Owner::new().with(|| {
        let (mut session, step) = session_with_an_owed_attach(Session::opened());
        assert!(matches!(step, SessionStep::Continue));
        assert!(
            session.requests.is_attaching(),
            "a second attach cannot start while the first is owed"
        );
        assert!(session.send(repl_command("COMMIT;")).is_none());
        session.told(Leadership::Unknown);
        assert!(session.requests.take_owed_attach().is_none());
        session.leads();
        assert!(
            session.requests.release_held().is_empty(),
            "no command overtakes the transaction it belongs to"
        );
        let attach = session
            .requests
            .take_owed_attach()
            .assured("the node leads, so it can answer the attach");
        let attach = sent(session.requests.accept_connection(attach));
        assert!(session.requests.release_held().is_empty());
        assert!(matches!(
            session.answered(attach.request_id, attached()),
            SessionStep::Continue
        ));
        assert_eq!(sent_queries(&session.requests.release_held()), ["COMMIT;"]);
    });
}

#[test]
fn an_attach_whose_leader_could_not_confirm_its_lease_takes_a_pause() {
    Owner::new().with(|| {
        let (mut session, step) = session_with_an_owed_attach(Session::served());
        let SessionStep::RetryCommand(wait) = step else {
            panic!("nothing announces that a leader confirmed its lease");
        };
        assert!(session.requests.take_owed_attach().is_none());
        session.requests.command_retries.ready(wait.order);
        assert!(session.requests.take_owed_attach().is_some());
    });
}

#[test]
fn the_end_of_a_connection_forgets_the_attach_it_owes() {
    Owner::new().with(|| {
        let (mut session, _) = session_with_an_owed_attach(Session::opened());
        session.requests.end_connection();
        session.requests.install_limits(SESSION_LIMITS);
        session.leads();
        assert!(
            session.requests.take_owed_attach().is_none(),
            "the next connection attaches the transaction itself"
        );
        assert!(session.requests.is_ready());
    });
}

#[test]
fn a_session_that_is_over_drops_the_attach_it_owes_with_everything_it_holds() {
    Owner::new().with(|| {
        let (mut session, _) = session_with_an_owed_attach(Session::served());
        assert!(session.send(repl_command("COMMIT;")).is_none());
        session.requests.clear_held();
        assert!(!session.requests.holds_leader_work());
        assert!(session.requests.take_owed_attach().is_none());
        assert!(session.requests.release_held().is_empty());
    });
}

#[test]
fn a_session_the_server_ends_without_a_console_reconnects_and_names_the_reason_once() {
    Owner::new().with(|| {
        let mut session = Session::served();
        for _ in 0..2 {
            let ending = ServerEvent::SessionEnding(SessionEnding {
                reason: SessionEndReason::LeaderRedirect(no_leader()),
            });
            let step = apply_event(
                session.signals,
                session.state,
                &mut session.requests,
                ending,
            );
            assert!(matches!(step, SessionStep::Reconnect));
            session.requests.end_connection();
        }
        assert_eq!(session.lines(), ["topology: not-a-leader"]);
    });
}

#[test]
fn the_pages_transfers_learn_of_the_leader_from_the_session() {
    Owner::new().with(|| {
        let mut session = Session::served();
        let mut transfer = session.signals.leader.follow();
        transfer.begin_attempt();
        session.told(Leadership::Unknown);
        let mut waiting = std::pin::pin!(transfer.leader(|| async {
            panic!("an election needs no pause");
        }));
        assert!(waiting.as_mut().now_or_never().is_none());
        session.leads();
        assert_eq!(waiting.as_mut().now_or_never(), Some(LeaderWait::Named));
    });
}

#[test]
fn credentials_that_change_during_the_opening_end_it_at_once() {
    Owner::new().with(|| {
        let session = Session::opened();
        let page = session.signals.credentials;
        page.sign_in("operator".to_string());
        let mut credentials = page.follow();
        let mut silent =
            futures_util::stream::pending::<Result<WebSocketMessage, WebSocketError>>();
        let mut opening = std::pin::pin!(read_session_opening(
            &mut silent,
            session.signals,
            &mut credentials,
            "operator",
        ));
        assert!(opening.as_mut().now_or_never().is_none());
        page.sign_in("operator".to_string());
        assert!(
            opening.as_mut().now_or_never().is_none(),
            "the connection still uses the page's credentials"
        );
        page.sign_out();
        assert!(matches!(opening.as_mut().now_or_never(), Some(Ok(None))));
    });
}

#[test]
fn an_opening_installs_the_bounds_and_the_pacing_its_node_announced() {
    Owner::new().with(|| {
        let session = Session::opened();
        let page = session.signals.credentials;
        page.sign_in("operator".to_string());
        let mut credentials = page.follow();
        let opened = nervix_client_wire::SessionOpened {
            credential_revision: nervix_models::CredentialRevision::at_revision(1),
            limits: SESSION_LIMITS,
            pacing: nervix_client_wire::SessionPacing::default(),
        };
        let opening = opened
            .encode()
            .assured("the numeric opening fits")
            .into_bytes()
            .to_vec();
        for (message, limits) in [
            (WebSocketMessage::Bytes(opening), Some(SESSION_LIMITS)),
            (WebSocketMessage::Text("no frame".to_string()), None),
        ] {
            let mut messages = futures_util::stream::iter([Ok(message)]);
            let read =
                read_session_opening(&mut messages, session.signals, &mut credentials, "operator");
            let Some(Ok(announced_limits)) = read.now_or_never() else {
                panic!("the opening must finish without a connection error");
            };
            assert_eq!(announced_limits, limits);
        }
    });
}
