//! Routing a command when a leader is being elected or has yet to confirm its write lease.
//!
//! Layer: test harness.
//! - **Owns.** Leaderless routing fixtures served by hand over a loopback exchange, on a paused
//!   clock.
//! - **Depends on.** The production client, its connection capabilities and the wire contract.
//! - **Must not know.** How a server elects a leader.

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    AttachDisposition, AttachOutcome, ClientRequest, CommandDisposition, InspectionOutcome,
    LeaderRedirect, Leadership, ReplyBody, UnknownOutcomeCause,
};
use nervix_models::{ClusterNodeName, TransactionInspectionRejection, TransactionInspectionTarget};
use nervix_primitives::time::Instant;

use super::{Loopback, command_reply, completed, open_transaction, reference};
use crate::{
    ClientError, ConnectOptions, connection::ServerDirectory, leader_retry::LeadershipAnnouncements,
};

impl Loopback {
    async fn leadership_announcements(&self) -> LeadershipAnnouncements {
        self.client
            .inner
            .exchange
            .lock()
            .await
            .leadership_announcements
            .clone()
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn transaction_inspection_and_attach_resume_when_the_session_announces_a_leader() {
    let backoff = Duration::from_secs(30);
    let options = ConnectOptions {
        retry_backoff: backoff,
        retry_max_backoff: backoff,
        retry_timeout: backoff,
        ..ConnectOptions::default()
    };
    let mut loopback = Loopback::configured(None, ServerDirectory::default(), options);
    let client = loopback.client.clone();
    let leader = ClusterNodeName::parse("node-1").assured("a valid test node name");
    let target = TransactionInspectionTarget::Transaction {
        transaction_id: "tx-1".to_string(),
    };
    let inspection =
        nervix_primitives::task::spawn(
            async move { client.inspect_transaction(target, None).await },
        );
    let first = loopback.next_request().await;
    loopback
        .answer(
            first.request_id,
            ReplyBody::Inspection(InspectionOutcome::NotLeader(LeaderRedirect {
                leader: None,
            })),
        )
        .await;
    loopback
        .leadership_announcements()
        .await
        .publish_leadership(Leadership::ServingNode(leader.clone()));
    let retried = loopback.next_request().await;
    assert_eq!(retried.request, first.request);
    let rejected = InspectionOutcome::Rejected {
        rejection: TransactionInspectionRejection::TransactionNotFound,
        message: "transaction not found".to_string(),
    };
    loopback
        .answer(retried.request_id, ReplyBody::Inspection(rejected.clone()))
        .await;
    assert_eq!(
        inspection
            .await
            .assured("the inspection task finishes")
            .assured("the reply arrives"),
        rejected
    );

    let client = loopback.client.clone();
    let attach =
        nervix_primitives::task::spawn(async move { client.attach_transaction("tx-1").await });
    let first = loopback.next_request().await;
    loopback
        .answer(
            first.request_id,
            ReplyBody::Attach(AttachOutcome {
                disposition: AttachDisposition::NotLeader(LeaderRedirect { leader: None }),
                message: "no leader was known".to_string(),
                diagnostics: Vec::new(),
            }),
        )
        .await;
    loopback
        .leadership_announcements()
        .await
        .publish_leadership(Leadership::ServingNode(leader));
    let retried = loopback.next_request().await;
    assert_eq!(retried.request, first.request);
    loopback
        .answer(
            retried.request_id,
            ReplyBody::Attach(AttachOutcome {
                disposition: AttachDisposition::Attached(open_transaction("tx-1", 0)),
                message: "attached".to_string(),
                diagnostics: Vec::new(),
            }),
        )
        .await;
    assert!(
        attach
            .await
            .assured("the attach task finishes")
            .assured("the reply arrives")
            .succeeded()
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_leader_announcement_between_the_request_and_refusal_wakes_its_retry() {
    let retry_backoff = Duration::from_secs(30);
    let options = ConnectOptions {
        retry_backoff,
        retry_max_backoff: retry_backoff,
        ..ConnectOptions::default()
    };
    let mut loopback = Loopback::configured(None, ServerDirectory::default(), options);
    let client = loopback.client.clone();
    loopback
        .leadership_announcements()
        .await
        .publish_leadership(Leadership::Unknown);
    let execution = client
        .prepare_execution("CREATE DOMAIN orders;")
        .await
        .with_reference(reference("command-1"));
    let command =
        nervix_primitives::task::spawn(async move { client.execute_prepared(&execution).await });
    let first = loopback.next_request().await;

    let announced_at = Instant::now();
    let leader = ClusterNodeName::parse("node-1").assured("the test node name is valid");
    loopback
        .leadership_announcements()
        .await
        .publish_leadership(Leadership::ServingNode(leader));
    loopback
        .answer(
            first.request_id,
            command_reply(
                CommandDisposition::NotLeader(LeaderRedirect { leader: None }),
                "no leader was elected at admission",
            ),
        )
        .await;
    let second = loopback.next_request().await;
    assert!(
        announced_at.elapsed() < retry_backoff,
        "the command retries as soon as the leader is announced"
    );
    let ClientRequest::Command(retried) = second.request else {
        panic!("the client resends the command");
    };
    assert_eq!(retried.execution_reference, reference("command-1"));
    loopback
        .answer(
            second.request_id,
            command_reply(completed(), "created orders"),
        )
        .await;
    let result = command
        .await
        .assured("the command task runs to completion")
        .assured("the command's reply is valid");
    assert!(result.succeeded());
}

#[nervix_primitives::test(start_paused = true)]
async fn a_leaderless_command_waits_until_its_retry_deadline_without_resending() {
    let options = ConnectOptions {
        retry_backoff: Duration::from_millis(1),
        retry_max_backoff: Duration::from_millis(1),
        ..ConnectOptions::default()
    };
    let retry_timeout = options.retry_timeout;
    let mut loopback = Loopback::configured(None, ServerDirectory::default(), options);
    let client = loopback.client.clone();
    let execution = client
        .prepare_execution("CREATE DOMAIN orders;")
        .await
        .with_reference(reference("command-1"));
    let started = Instant::now();
    let mut command =
        nervix_primitives::task::spawn(async move { client.execute_prepared(&execution).await });

    let first = loopback.next_request().await;
    loopback
        .answer(
            first.request_id,
            command_reply(
                CommandDisposition::NotLeader(LeaderRedirect { leader: None }),
                "no leader is elected",
            ),
        )
        .await;
    let ended = nervix_primitives::select! {
        biased;
        ended = &mut command => ended.assured("the command's task runs to its end"),
        _ = loopback.requests.recv() => panic!("a command only retries when a usable leader is announced"),
    };

    assert_eq!(started.elapsed(), retry_timeout);
    match ended {
        Ok(outcome) => assert_eq!(
            outcome.disposition,
            CommandDisposition::NotLeader(LeaderRedirect { leader: None }),
            "a command no leader answered ends with the last answer it had"
        ),
        Err(failure) => assert!(
            failure.frames().any(|frame| matches!(
                frame.downcast_ref::<ClientError>(),
                Some(ClientError::RetryDeadline)
            )),
            "a leaderless command fails only at its retry deadline: {failure:?}"
        ),
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_same_leader_write_readiness_notice_recovers_the_original_command() {
    let retry_backoff = Duration::from_secs(30);
    let options = ConnectOptions {
        retry_timeout: retry_backoff,
        retry_backoff,
        retry_max_backoff: retry_backoff,
        ..ConnectOptions::default()
    };
    let mut loopback = Loopback::configured(None, ServerDirectory::default(), options);
    let client = loopback.client.clone();
    let leader = ClusterNodeName::parse("node-1").assured("the test node name is valid");
    loopback
        .leadership_announcements()
        .await
        .publish_leadership(Leadership::ServingNode(leader));
    let execution = client
        .prepare_execution("CREATE DOMAIN orders;")
        .await
        .with_reference(reference("command-1"));
    let command =
        nervix_primitives::task::spawn(async move { client.execute_prepared(&execution).await });

    let first = loopback.next_request().await;
    loopback
        .answer(
            first.request_id,
            command_reply(
                CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::LeadershipLost),
                "the leader could not confirm its lease",
            ),
        )
        .await;
    let announced_at = Instant::now();
    loopback
        .leadership_announcements()
        .await
        .publish_write_readiness();

    let retried = loopback.next_request().await;
    assert!(announced_at.elapsed() < retry_backoff);
    let ClientRequest::Command(request) = retried.request else {
        panic!("the client resends the command");
    };
    assert_eq!(request.execution_reference, reference("command-1"));
    loopback
        .answer(
            retried.request_id,
            command_reply(completed(), "created orders"),
        )
        .await;
    let result = command
        .await
        .assured("the command task runs to completion")
        .assured("the command's reply is valid");
    assert!(result.succeeded());
}

#[nervix_primitives::test(start_paused = true)]
async fn a_command_sends_one_request_during_a_fixed_election() {
    let backoff = Duration::from_millis(100);
    let options = ConnectOptions {
        retry_backoff: backoff,
        retry_max_backoff: backoff,
        ..ConnectOptions::default()
    };
    let mut loopback = Loopback::configured(None, ServerDirectory::default(), options);
    let client = loopback.client.clone();
    let execution = client
        .prepare_execution("CREATE DOMAIN orders;")
        .await
        .with_reference(reference("fixed-election"));
    let command =
        nervix_primitives::task::spawn(async move { client.execute_prepared(&execution).await });
    let mut election = std::pin::pin!(nervix_primitives::time::sleep(Duration::from_millis(250)));
    let mut sent = 0_u32;
    loop {
        let request = nervix_primitives::select! {
            biased;
            () = &mut election => break,
            request = loopback.next_request() => request,
        };
        sent = sent
            .checked_add(1)
            .assured("the fixed election sends only a few requests");
        loopback
            .answer(
                request.request_id,
                command_reply(
                    CommandDisposition::NotLeader(LeaderRedirect { leader: None }),
                    "no leader was elected",
                ),
            )
            .await;
    }

    let announced_at = Instant::now();
    let leader = ClusterNodeName::parse("node-1").assured("the test node name is valid");
    loopback
        .leadership_announcements()
        .await
        .publish_leadership(Leadership::ServingNode(leader));
    let request = loopback.next_request().await;
    let resend_delay = announced_at.elapsed();
    let ClientRequest::Command(request_body) = request.request else {
        panic!("the client resends its command");
    };
    assert_eq!(
        request_body.execution_reference,
        reference("fixed-election")
    );
    loopback
        .answer(
            request.request_id,
            command_reply(completed(), "created orders"),
        )
        .await;
    assert!(
        command
            .await
            .assured("the command exits")
            .assured("the client receives the command outcome")
            .succeeded()
    );

    println!("250 ms election: {sent} requests before announcement, resend after {resend_delay:?}");
    assert_eq!(sent, 1);
    assert_eq!(resend_delay, Duration::ZERO);
}
