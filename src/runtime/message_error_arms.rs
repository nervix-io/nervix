//! Offering the error of one row to the arms of its route.
//!
//! Layer: data plane.
//! - **Owns.** Which arm handles an error, running its actions in order, and what becomes of the
//!   row: the acknowledgement it resolves with and the report an error no arm handled leaves.
//! - **Depends on.** Bound error arms, their programs and buffered error record delivery.
//! - **Must not know.** Scheduled Models, Plexus, or how an arm was declared.
//!
//! One arm sees one error, and error handling never recurses: an arm that fails is reported, its
//! row is refused, and no arm is offered that second failure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;

use super::{
    message_error::{MessageErrorHandlingError, preserved_message_error_branch},
    message_error_program::MessageErrorRemains,
    *,
};

/// A row an operation failed on, and whose arms the error is offered to.
pub(super) struct MessageErrorHandling<'a> {
    pub(super) routing: Option<&'a DomainRoutingSnapshot>,
    pub(super) domain: &'a DomainName,
    pub(super) node_kind: ModelKind,
    pub(super) node: &'a ModelName,
    /// The list of arms the error belongs to, or none for a failure that belongs to no route.
    pub(super) arms: Option<ErrorArmsSite>,
    pub(super) message: RelayMessage,
    /// The error the failed operation raised, which this handling attributes to the node.
    pub(super) error: RaisedMessageError,
    pub(super) partial_output: Option<RuntimeRecordBatch>,
    pub(super) materialized_state: HashMap<String, RuntimeValue>,
    pub(super) ingest_metadata: Option<IngestFilterMapMetadata>,
    pub(super) execution_now: Timestamp,
}

/// What became of a row once its error was offered to the arms of its route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MessageErrorOutcome {
    /// An arm handled the error, so the row resolves as handled once what the arm sends has been
    /// accepted.
    Handled,
    /// An arm rethrew the error or no arm handled it, so the row is refused with the error.
    Refused,
    /// The arm that would have handled the error failed, so the row is refused with that failure.
    ArmFailed,
    /// A drop of the node handling the row ended the handling where it waited, for a condition's
    /// program or for an error relay to take a record, so what the row still held was released as
    /// done and no further record was sent.
    Dropped,
}

/// One failed row with every fact an arm reads of it.
struct FailedRow<'a> {
    domain: &'a DomainName,
    message: RelayMessage,
    error: StructuredMessageError,
    partial_output: Option<RuntimeRecordBatch>,
    materialized_state: HashMap<String, RuntimeValue>,
    ingest_metadata: Option<IngestFilterMapMetadata>,
    execution_now: Timestamp,
}

impl FailedRow<'_> {
    fn scope(&self) -> MessageErrorProgramScope<'_> {
        MessageErrorProgramScope::new(
            &self.message,
            &self.error,
            MessageErrorRemains {
                partial_output: self.partial_output.as_ref(),
                materialized_state: &self.materialized_state,
                ingest_metadata: self.ingest_metadata.as_ref(),
            },
        )
    }

    /// Refuses the row with its own error, as its source reads it.
    fn refuse(&self, acks: &AckSet) -> MessageErrorOutcome {
        acks.no_ack(self.error.message.clone());
        MessageErrorOutcome::Refused
    }
}

/// What a drop of the node handling a row does to the waits of the arm that handles it.
///
/// The arms of most nodes are never ended by a drop, and each of their waits awaits its work as it
/// is, so it holds the work and nothing more. A node a drop can destroy while one of its arms waits
/// ends the wait there, through the drop's token. Each handling is built for one of the two, so a
/// node no drop ends carries none of what ending a wait takes.
trait ArmDrop: Copy {
    /// What a wait answers: the outcome of its work, or, where a drop can end it, that outcome
    /// once the work ended first and nothing once the drop did.
    type Answer<T>;

    /// Waits for the work `start` makes, unless the drop comes first: then the work is dropped
    /// where it waits. Work that ends in the poll that sees the drop keeps its outcome, so a step
    /// that already took effect is never answered as dropped.
    fn until_dropped<F: std::future::Future>(
        self,
        start: impl FnOnce() -> F,
    ) -> impl std::future::Future<Output = Self::Answer<F::Output>>;

    /// The outcome `answer` carries, or `None` once the drop ended the wait.
    fn outcome<T>(answer: Self::Answer<T>) -> Option<T>;
}

/// The arms of a node no drop ends while they wait.
#[derive(Clone, Copy)]
struct NoDrop;

impl ArmDrop for NoDrop {
    type Answer<T> = T;

    /// The work itself, awaited as it is.
    fn until_dropped<F: std::future::Future>(
        self,
        start: impl FnOnce() -> F,
    ) -> impl std::future::Future<Output = Self::Answer<F::Output>> {
        start()
    }

    fn outcome<T>(answer: T) -> Option<T> {
        Some(answer)
    }
}

/// The arms of a node a drop can destroy while one of them waits, which the drop's token ends.
impl ArmDrop for &CancellationToken {
    type Answer<T> = Option<T>;

    async fn until_dropped<F: std::future::Future>(
        self,
        start: impl FnOnce() -> F,
    ) -> Self::Answer<F::Output> {
        // The work is made where the wait keeps it, and the token's wait borrows it: handed to
        // `run_until_cancelled` by value, it would be kept twice, as that call's argument and
        // inside the future the call awaits.
        let mut work = std::pin::pin!(start());
        self.run_until_cancelled(work.as_mut()).await
    }

    fn outcome<T>(answer: Option<T>) -> Option<T> {
        answer
    }
}

/// Releases `shares`, what a dropped node still held of a failed row, as done.
fn release_dropped_row<'a>(shares: impl IntoIterator<Item = &'a AckSet>) -> MessageErrorOutcome {
    for share in shares {
        share.ack_success();
    }
    MessageErrorOutcome::Dropped
}

impl Runtime {
    /// Offers the error of one row to the arms of its route, from top to bottom, and resolves the
    /// row as the first that covers the error's class and whose condition holds decides.
    pub(in crate::runtime) fn handle_structured_message_error(
        &self,
        handling: MessageErrorHandling<'_>,
    ) -> impl std::future::Future<Output = MessageErrorOutcome> {
        self.handle_message_error(handling, NoDrop)
    }

    /// Offers the error of one row to the arms of its route as
    /// [`Runtime::handle_structured_message_error`] does, for a node a drop can destroy while one
    /// of its arms waits. Once `dropped` is cancelled, an arm that waits for its condition's
    /// program or for its error relay to take a record ends there: what the row still holds is
    /// released as done, no further record is sent, and the row answers
    /// [`MessageErrorOutcome::Dropped`].
    pub(in crate::runtime) fn handle_structured_message_error_until_dropped(
        &self,
        handling: MessageErrorHandling<'_>,
        dropped: &CancellationToken,
    ) -> impl std::future::Future<Output = MessageErrorOutcome> {
        self.handle_message_error(handling, dropped)
    }

    async fn handle_message_error<D: ArmDrop>(
        &self,
        handling: MessageErrorHandling<'_>,
        node_drop: D,
    ) -> MessageErrorOutcome {
        let MessageErrorHandling {
            routing,
            domain,
            node_kind,
            node,
            arms,
            message,
            error,
            partial_output,
            materialized_state,
            ingest_metadata,
            execution_now,
        } = handling;
        // The node that ran the operation names itself on the error it raised.
        let error = error.attributed_to(NodeRef::new(node_kind, node.clone()));
        // The domain's routing resolved every node's counters and arms when its revision was
        // installed, so one lookup finds both; a node without routing cannot run, so it handles no
        // error to count.
        let mut offered: &[BoundErrorArm] = &[];
        if let Some(routing) = routing
            && let Some(errors) = routing.error_arms.node(&error.node)
        {
            errors.count(error.class, error.operation);
            if let Some(site) = arms {
                offered = errors.list(site);
            }
        }
        let failed = FailedRow {
            domain,
            message,
            error,
            partial_output,
            materialized_state,
            ingest_metadata,
            execution_now,
        };
        self.offer_to_arms(failed, offered, node_drop).await
    }

    async fn offer_to_arms<D: ArmDrop>(
        &self,
        failed: FailedRow<'_>,
        arms: &[BoundErrorArm],
        node_drop: D,
    ) -> MessageErrorOutcome {
        // The scopes are gathered for the first program that reads them, so an arm that only logs,
        // drops or rethrows reads none.
        let mut scope = None;
        for arm in arms {
            nervix_primitives::task::consume_budget().await;
            if !arm.class.covers(failed.error.class) {
                continue;
            }
            if let Some(condition) = &arm.condition {
                let scope = scope.get_or_insert_with(|| failed.scope());
                let holds = node_drop
                    .until_dropped(|| scope.holds(self.error_program_run(&failed), condition));
                // The condition resolves nothing of the row, so a drop that ends its wait finds
                // the row whole.
                let Some(held) = D::outcome(holds.await) else {
                    return release_dropped_row([&failed.message.acks]);
                };
                match held {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(source) => {
                        let failure =
                            source.change_context(MessageErrorHandlingError::condition_evaluation(
                                &failed.error,
                                arm.position,
                            ));
                        return self.fail_arm(
                            &failed,
                            arm,
                            ErrorArmStep::Where,
                            &failure,
                            std::slice::from_ref(&failed.message.acks),
                        );
                    }
                }
            }
            return self.run_arm(&failed, arm, &mut scope, node_drop).await;
        }
        self.report_message_error(failed.domain, &failed.error);
        failed.refuse(&failed.message.acks)
    }

    /// Runs the actions of the arm that handles the row's error, in order, and resolves the row as
    /// the arm ends.
    async fn run_arm<'row, D: ArmDrop>(
        &self,
        failed: &'row FailedRow<'_>,
        arm: &BoundErrorArm,
        scope: &mut Option<MessageErrorProgramScope<'row>>,
        node_drop: D,
    ) -> MessageErrorOutcome {
        // Each record the arm sends resolves a share of the row once its relay accepted it, and an
        // arm that also rethrows keeps one more to refuse the row with. An arm that sends nothing
        // resolves the whole row.
        let mut shares = Vec::new();
        if arm.sends != 0 {
            let share_count = arm
                .sends
                .checked_add(usize::from(arm.rethrows))
                .assured("an arm holds its actions in memory, so it has fewer than usize::MAX");
            failed
                .message
                .acks
                .clone()
                .split_into(share_count, &mut shares);
        }
        let mut shares = std::collections::VecDeque::from(shares);
        for action in &arm.actions {
            nervix_primitives::task::consume_budget().await;
            match action {
                BoundErrorArmAction::Log => {
                    self.report_message_error(failed.domain, &failed.error);
                }
                BoundErrorArmAction::Drop => {}
                BoundErrorArmAction::SendTo(route) => {
                    let share = shares
                        .pop_front()
                        .verified("the row was split into one share per record the arm sends");
                    let scope = scope.get_or_insert_with(|| failed.scope());
                    let sending = node_drop.until_dropped(|| {
                        self.send_error_record(failed, scope, route, share.clone())
                    });
                    // A send resolves its share only as its relay takes the record, so a drop that
                    // ends its wait leaves the share, and every share after it, still the row's.
                    let Some(sent) = D::outcome(sending.await) else {
                        return release_dropped_row(std::iter::once(&share).chain(&shares));
                    };
                    if let Err(failure) = sent {
                        shares.push_front(share);
                        let refused = shares.make_contiguous();
                        return self.fail_arm(
                            failed,
                            arm,
                            ErrorArmStep::SendTo(&route.key.error_relay),
                            &failure,
                            refused,
                        );
                    }
                }
            }
        }
        if arm.rethrows {
            return match shares.pop_front() {
                Some(share) => failed.refuse(&share),
                None => failed.refuse(&failed.message.acks),
            };
        }
        if arm.sends == 0 {
            failed.message.acks.ack_success();
        }
        MessageErrorOutcome::Handled
    }

    /// Constructs the record one `SEND TO` of an arm sends and delivers it, which resolves `share`
    /// once the relay accepted the record.
    async fn send_error_record(
        &self,
        failed: &FailedRow<'_>,
        scope: &MessageErrorProgramScope<'_>,
        route: &Arc<BoundMessageErrorRoute>,
        share: AckSet,
    ) -> error_stack::Result<(), MessageErrorHandlingError> {
        let relay = &route.key.error_relay;
        let record = scope
            .record(self.error_program_run(failed), &route.program)
            .await
            .change_context_lazy(|| {
                MessageErrorHandlingError::record_construction(&failed.error)
            })?;
        let key = preserved_message_error_branch(
            &route.parametrization,
            &failed.message.key,
            relay,
            failed.error.reference,
        )?;
        let batch = RelayRecordBatch::single(route.schema.clone(), key, record, AckSet::empty())
            .map_err(|error| {
                Report::new(MessageErrorHandlingError::BatchConstruction {
                    domain: failed.domain.clone(),
                    node: failed.error.node.clone(),
                    relay: relay.clone(),
                    reason: format!("{error:#}"),
                })
            })?;
        let delivery = MessageErrorDelivery {
            batch,
            source_acks: vec![share],
        };
        match &route.delivery {
            Some(worker) => {
                self.buffer_message_error_delivery(route, worker, delivery)
                    .await
            }
            None => self.publish_message_error_delivery(route, delivery).await,
        }
    }

    /// Reports the error of a row as a runtime event and a warning: what `LOG` does, and what an
    /// error no arm handled leaves.
    fn report_message_error(&self, domain: &DomainName, error: &StructuredMessageError) {
        self.inner.events.report_node_error(
            format!(
                "{} '{}' message error in domain '{}': {}",
                error.node.kind.as_str(),
                error.node.identifier.as_str(),
                domain.as_str(),
                error.message
            ),
            error.reported(),
        );
        warn!(
            domain = domain.as_str(),
            node_kind = error.node.kind.as_str(),
            node = error.node.identifier.as_str(),
            error_reference = %error.reference,
            error_class = error.class.as_str(),
            error_operation = error.operation.as_ref(),
            reason = %error.message,
            "runtime node handled message error"
        );
    }

    /// Reports an arm that failed while it handled the row's error and refuses `shares`, the part
    /// of the row it had left.
    fn fail_arm(
        &self,
        failed: &FailedRow<'_>,
        arm: &BoundErrorArm,
        step: ErrorArmStep<'_>,
        failure: &Report<MessageErrorHandlingError>,
        shares: &[AckSet],
    ) -> MessageErrorOutcome {
        let error = &failed.error;
        let attempt = format!(
            "{} '{}' error arm {} failed to {step} for message error {}",
            error.node.kind.as_str(),
            error.node.identifier.as_str(),
            arm.position,
            error.reference,
        );
        // The event is the only witness left of the error the arm could not handle, so it carries
        // that error's class and node.
        self.inner.events.report_node_error(
            format!(
                "{attempt} in domain '{}': {failure:#}",
                failed.domain.as_str()
            ),
            error.reported(),
        );
        let refusal = format!("{attempt}: {failure:#}");
        for share in shares {
            share.no_ack(refusal.clone());
        }
        MessageErrorOutcome::ArmFailed
    }

    fn error_program_run(&self, failed: &FailedRow<'_>) -> ProgramRun<'_> {
        ProgramRun {
            executor: self.executor(),
            now: failed.execution_now,
            ack_timing: self.remote_ack_timing(),
        }
    }
}

/// The part of an arm that failed, as its report names it.
#[derive(Clone, Copy)]
enum ErrorArmStep<'a> {
    Where,
    SendTo(&'a RelayName),
}

impl std::fmt::Display for ErrorArmStep<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Where => formatter.write_str("evaluate its WHERE"),
            Self::SendTo(relay) => write!(formatter, "send to relay '{relay}'"),
        }
    }
}

#[cfg(test)]
#[path = "message_error_arms_tests.rs"]
mod tests;
