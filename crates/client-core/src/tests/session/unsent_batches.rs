//! A batch the client still holds when its session is lost.
//!
//! Layer: test harness.
//! - **Owns.** Assertions that such a batch reopens the session and its producer without another
//!   call of the application, however long no server answers, that the recovery runs to its end
//!   when the producer is closed meanwhile, that a defect in the client, which no new session
//!   follows, ends the batch and refuses the next one, and that the reopened session holds the
//!   application's transaction again before it serves a statement of it.
//! - **Depends on.** The in-process session server of the parent tests, the producer descriptions
//!   of the loopback tests and the client's producer operations.
//! - **Must not know.** How the client paces its attempts to reach a server, or which task makes
//!   them.

use bytes::Bytes;
use nervix_models::{ClientProducerAdmission, ClientSubmissionOutcome, ClientSubmissionRefusal};

use super::{
    super::{open_transaction, producers},
    *,
};
use crate::{
    CommandOutcome, Producer, ProducerBatch, ProducerError, ProducerOutcome, SubmissionId,
    SubmissionUncertainty,
    wire::{
        AttachDisposition, AttachOutcome, OpenIngestorDisposition, OpenIngestorOutcome,
        ProducerCreditDisposition, ProducerCreditOutcome, ProducerOpened, SubmissionOutcome,
    },
};

/// The batch every test leaves with the client.
const UNSENT: &[u8] = b"unsent";

/// The statements the application runs in its transaction afterwards.
const FIRST: &str = "CREATE SCHEMA first_record (id I64);";
const SECOND: &str = "CREATE SCHEMA second_record (id I64);";

fn producer_opened() -> ReplyBody {
    let description = producers::description(1);
    assert_eq!(description.admission, ClientProducerAdmission::Open);
    ReplyBody::OpenIngestor(OpenIngestorOutcome {
        disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
            domain: domain("tenant"),
            ingestor: producers::ingestor(),
            description,
        })),
        message: "producer attached".to_string(),
    })
}

/// A client in an open transaction whose producer waits for the credit of a batch, and the
/// exchange its session runs on.
struct Waiting {
    client: Client,
    producer: Producer,
    submission: SubmissionId,
    exchange: ServerExchange,
}

impl Waiting {
    async fn start(server: &mut TestServer) -> Self {
        let client = server.connect().await;
        let mut exchange = server.next_exchange().await;
        let opening = client.clone();
        let open = nervix_primitives::task::spawn(async move {
            opening
                .open_ingestor(
                    domain("tenant"),
                    producers::ingestor(),
                    producers::description(1).fields,
                    producers::limits(1),
                )
                .await
        });
        reopen_producer(&mut exchange).await;
        let producer = within_deadline(open)
            .await
            .assured("the open task completes")
            .assured("an answered open attaches the producer");
        let submission = producer
            .submit(ProducerBatch::from_arrow_ipc(Bytes::from_static(UNSENT)))
            .await
            .assured("an open producer takes the batch");
        let asked = exchange.next_request().await;
        assert!(
            matches!(asked.request, ClientRequest::ProducerCredit(_)),
            "a producer asks for credit before it sends a batch"
        );
        client
            .adopt_transaction_status(open_transaction("tx", 0))
            .await;
        Self {
            client,
            producer,
            submission,
            exchange,
        }
    }
}

/// The task whose panic the tests inject.
const INJECTED: &str = "an injected session task";

/// A task of the client's session panics.
fn panic_in_a_session_task(client: &Client) {
    // Its handle is dropped, so nothing awaits its panic.
    drop(client.inner.events.emitters.poison.spawn(INJECTED, async {
        panic!("injected panic in a session task")
    }));
}

/// Answers the next request of `exchange`, which opens the producer there. A session that holds a
/// transaction refuses to open one, so a reopened session attaches none before.
async fn reopen_producer(exchange: &mut ServerExchange) {
    let open = exchange.next_request().await;
    assert!(
        matches!(open.request, ClientRequest::OpenIngestor(_)),
        "the session opens the producer first: {:?}",
        open.request
    );
    exchange
        .reply(open.request_id, producer_opened(), &limits())
        .await;
}

/// Admits the unsent batch, which asks for credit on `exchange` next, and receives it.
async fn receive_unsent(exchange: &mut ServerExchange, producer: &Producer) -> ClientMessage {
    let asked = exchange.next_request().await;
    let ClientRequest::ProducerCredit(credit) = asked.request else {
        panic!("the batch asks for credit again: {:?}", asked.request);
    };
    assert_eq!(credit.producer, producer.id());
    exchange
        .reply(
            asked.request_id,
            ReplyBody::ProducerCredit(ProducerCreditOutcome {
                disposition: ProducerCreditDisposition::Granted,
                message: String::new(),
            }),
            &limits(),
        )
        .await;
    let sent = exchange.next_request().await;
    let ClientRequest::SubmitBatch(batch) = &sent.request else {
        panic!("the granted batch is sent: {:?}", sent.request);
    };
    assert_eq!(batch.batch, Bytes::from_static(UNSENT));
    sent
}

/// Admits and completes the unsent batch, which asks for credit on `exchange` next.
async fn complete_unsent(
    exchange: &mut ServerExchange,
    producer: &Producer,
    submission: SubmissionId,
) {
    let sent = receive_unsent(exchange, producer).await;
    exchange
        .reply(
            sent.request_id,
            ReplyBody::Submission(SubmissionOutcome {
                outcome: ClientSubmissionOutcome::Completed,
                message: String::new(),
            }),
            &limits(),
        )
        .await;
    assert_eq!(
        within_deadline(producer.rejoin(submission))
            .await
            .assured("the producer holds the submission"),
        ProducerOutcome::Completed
    );
}

/// Runs `query` as the application does, in a task of its own.
fn execute(
    client: &Client,
    query: &'static str,
) -> JoinHandle<error_stack::Result<CommandOutcome, ClientError>> {
    let client = client.clone();
    nervix_primitives::task::spawn(async move { client.execute(query).await })
}

/// Answers the next request of `exchange`, which attaches the client's transaction again.
async fn answer_attach(exchange: &mut ServerExchange, disposition: AttachDisposition) {
    let request = exchange.next_request().await;
    let ClientRequest::AttachTransaction(attach) = request.request else {
        panic!(
            "the session attaches the transaction before it serves a statement of it: {:?}",
            request.request
        );
    };
    assert_eq!(attach.transaction_id, "tx");
    exchange
        .reply(
            request.request_id,
            ReplyBody::Attach(AttachOutcome {
                disposition,
                message: "the answer to the attach".to_string(),
                diagnostics: Vec::new(),
            }),
            &limits(),
        )
        .await;
}

/// Answers the next request of `exchange`, which is `query`, as run in the open transaction.
async fn complete_statement(exchange: &mut ServerExchange, query: &str) {
    let request = exchange.next_request().await;
    let ClientRequest::Command(command) = request.request else {
        panic!("the statement is sent: {:?}", request.request);
    };
    assert_eq!(command.query, query);
    let mut outcome = command_outcome(&command.execution_reference, completed(), "accepted");
    if let ReplyBody::Command(outcome) = &mut outcome {
        outcome.transaction = Some(open_transaction("tx", 1));
    }
    exchange.reply(request.request_id, outcome, &limits()).await;
}

/// Asserts that the application's statement succeeded.
async fn succeeded(statement: JoinHandle<error_stack::Result<CommandOutcome, ClientError>>) {
    let outcome = within_deadline(statement)
        .await
        .assured("the statement's task completes")
        .assured("the statement is answered");
    assert!(outcome.succeeded());
}

#[nervix_primitives::test]
async fn an_unsent_batch_reopens_its_session_and_is_sent_there_without_another_call() {
    let mut server = TestServer::start().await;
    let Waiting {
        client,
        producer,
        submission,
        exchange,
    } = Waiting::start(&mut server).await;
    drop(exchange);

    let mut reopened = server.next_exchange().await;
    reopen_producer(&mut reopened).await;
    complete_unsent(&mut reopened, &producer, submission).await;

    // The transaction is attached for the first statement that belongs to it, and only for that.
    let statement = execute(&client, FIRST);
    answer_attach(
        &mut reopened,
        AttachDisposition::Attached(open_transaction("tx", 0)),
    )
    .await;
    complete_statement(&mut reopened, FIRST).await;
    succeeded(statement).await;
    let statement = execute(&client, SECOND);
    complete_statement(&mut reopened, SECOND).await;
    succeeded(statement).await;
}

#[nervix_primitives::test]
async fn an_unsent_batch_waits_for_a_server_that_is_gone_for_a_while() {
    let mut server = TestServer::start().await;
    let address = server.address;
    let Waiting {
        client,
        producer,
        submission,
        exchange,
    } = Waiting::start(&mut server).await;
    server.stop().await;
    drop(exchange);

    // Nothing serves a session at the address for now: whoever connects is hung up on.
    let silent = TcpListener::bind(address)
        .await
        .assured("the stopped server released its address");
    for _ in 0..3 {
        let (connection, _) = within_deadline(silent.accept())
            .await
            .assured("the listener accepts connections");
        drop(connection);
    }
    drop(silent);
    assert_eq!(
        producer.pending_submissions(),
        [crate::PendingSubmission {
            id: submission,
            outcome: None,
        }],
        "the batch waits as long as the server is gone"
    );

    let mut server = TestServer::start_at(address).await;
    let mut reopened = server.next_exchange().await;
    reopen_producer(&mut reopened).await;
    complete_unsent(&mut reopened, &producer, submission).await;
    drop(client);
}

#[nervix_primitives::test]
async fn closing_a_producer_leaves_the_session_its_batch_reopens_to_the_application() {
    let mut server = TestServer::start().await;
    let Waiting {
        client,
        producer,
        submission,
        exchange,
    } = Waiting::start(&mut server).await;
    let hold = server.hold_next_exchange().await;
    drop(exchange);

    // The client is opening the next session when the application closes the producer.
    let mut reopened = server.next_exchange().await;
    within_deadline(producer.close())
        .await
        .assured("closing an interrupted producer succeeds");
    let ended = within_deadline(producer.rejoin(submission))
        .await
        .assured("the producer holds the submission");
    assert!(
        matches!(
            ended,
            ProducerOutcome::NotAdmitted {
                refusal: ClientSubmissionRefusal::ProducerEnded,
                ..
            }
        ),
        "the batch was never sent, and its producer is closed: {ended:?}"
    );
    hold.release();
    let statement = execute(&client, FIRST);
    answer_attach(
        &mut reopened,
        AttachDisposition::Attached(open_transaction("tx", 0)),
    )
    .await;
    complete_statement(&mut reopened, FIRST).await;
    succeeded(statement).await;
}

/// Asserts that the unsent batch ended because of the injected panic: the session is over for
/// good, and the application learns that the batch entered no graph and why.
async fn ended_by_the_panic(producer: &Producer, submission: SubmissionId) {
    let ended = within_deadline(producer.rejoin(submission))
        .await
        .assured("the producer holds the submission");
    let ProducerOutcome::NotAdmitted {
        refusal: ClientSubmissionRefusal::ProducerEnded,
        message,
    } = ended
    else {
        panic!("a batch that was never sent entered no graph: {ended:?}");
    };
    assert!(
        message.contains(INJECTED),
        "the outcome names the defect that ended the session: {message}"
    );
}

#[nervix_primitives::test]
async fn a_panic_in_the_client_ends_the_batch_that_waits_for_credit_and_refuses_the_next() {
    let mut server = TestServer::start().await;
    let Waiting {
        client,
        producer,
        submission,
        exchange,
    } = Waiting::start(&mut server).await;

    panic_in_a_session_task(&client);
    ended_by_the_panic(&producer, submission).await;
    drop(exchange);

    // The producer takes no further batch, and does not try to reach a server for one.
    let next = producer.submit(ProducerBatch::from_arrow_ipc(Bytes::from_static(b"next")));
    let Err(refused) = within_deadline(next).await else {
        panic!("a session that is over for good takes no batch");
    };
    assert!(
        matches!(refused.current_context(), ProducerError::Fatal),
        "the refusal says that no session follows: {refused:?}"
    );
    assert!(
        matches!(
            refused.downcast_ref::<ClientError>(),
            Some(ClientError::Fatal { work: INJECTED })
        ),
        "the failure beneath names the defect: {refused:?}"
    );
}

#[nervix_primitives::test]
async fn a_panic_in_the_client_ends_the_batch_that_waits_for_another_session() {
    let mut server = TestServer::start().await;
    let Waiting {
        client,
        producer,
        submission,
        exchange,
    } = Waiting::start(&mut server).await;
    let hold = server.hold_next_exchange().await;
    drop(exchange);

    // The client is opening the next session when the panic ends every one of its sessions.
    let _opening = server.next_exchange().await;
    panic_in_a_session_task(&client);
    ended_by_the_panic(&producer, submission).await;
    hold.release();
}

#[nervix_primitives::test]
async fn a_panic_in_the_client_leaves_a_sent_batch_uncertain() {
    let mut server = TestServer::start().await;
    let Waiting {
        client,
        producer,
        submission,
        exchange,
    } = Waiting::start(&mut server).await;
    drop(exchange);
    let mut reopened = server.next_exchange().await;
    reopen_producer(&mut reopened).await;
    receive_unsent(&mut reopened, &producer).await;

    panic_in_a_session_task(&client);
    let ended = within_deadline(producer.rejoin(submission))
        .await
        .assured("the producer holds the submission");
    assert!(
        matches!(
            ended,
            ProducerOutcome::OutcomeUnknown {
                cause: SubmissionUncertainty::SessionLost,
                ..
            }
        ),
        "the server holds the batch, and nobody learns what became of it: {ended:?}"
    );
}

#[nervix_primitives::test]
async fn a_statement_learns_that_its_transaction_did_not_outlive_the_session() {
    let mut server = TestServer::start().await;
    let Waiting {
        client,
        producer,
        submission,
        exchange,
    } = Waiting::start(&mut server).await;
    drop(exchange);

    let mut reopened = server.next_exchange().await;
    reopen_producer(&mut reopened).await;
    complete_unsent(&mut reopened, &producer, submission).await;

    let statement = execute(&client, FIRST);
    answer_attach(&mut reopened, AttachDisposition::Failed).await;
    let Err(refused) = within_deadline(statement)
        .await
        .assured("the statement's task completes")
    else {
        panic!("a statement of a transaction that is gone does not run");
    };
    assert!(
        matches!(refused.current_context(), ClientError::AttachTransaction(_)),
        "{refused:#}"
    );
    assert_eq!(client.transaction_status().await, None);
    // The refused statement was never sent: the next request is the next statement.
    let statement = execute(&client, SECOND);
    complete_statement(&mut reopened, SECOND).await;
    succeeded(statement).await;
}
