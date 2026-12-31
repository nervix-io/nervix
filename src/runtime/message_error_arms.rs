//! Offering a failure to the error arms of its route.
//!
//! Layer: data plane.
//! - **Owns.** Which arm handles an error, running its actions in order, resolving any source
//!   acknowledgement and reporting errors no arm handles.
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
    message_error_program::{MessageErrorProgramInput, MessageErrorRemains},
    *,
};

/// A row an operation failed on, and whose arms the error is offered to.
pub(super) struct MessageErrorHandling<'a> {
    /// The executor of the unit whose operation failed. What the arms' programs and the records
    /// they send take counts for that unit, and is admitted as the node's own work is, also while a
    /// quiesce holds the unit.
    pub(super) executor: &'a Executor,
    pub(super) routing: Option<&'a DomainRoutingSnapshot>,
    pub(super) domain: &'a DomainName,
    pub(super) node_kind: ModelKind,
    pub(super) node: &'a ModelName,
    /// The list of arms the error belongs to, or none for a failure no list of arms handles.
    pub(super) arms: Option<ErrorArmsSite>,
    pub(super) message: RelayMessage,
    /// The error the failed operation raised, which this handling attributes to the node.
    pub(super) error: RaisedMessageError,
    pub(super) partial_output: Option<RuntimeRecordBatch>,
    pub(super) materialized_state: HashMap<String, RuntimeValue>,
    pub(super) ingest_metadata: Option<IngestFilterMapMetadata>,
    pub(super) execution_now: Timestamp,
}

/// What becomes of the work an error no arm finished: no arm handled it, its arm rethrew it, or
/// its arm failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnfinishedErrorEnding {
    /// The work is refused with the error, as a row is.
    Refuse,
    /// The work is consumed all the same, as a payload its codec or its `RATE LIMIT` refused is:
    /// presenting it again would meet the same refusal, so the arms only keep what they send of
    /// it.
    Consume,
}

/// One failure as its arms read it, and what becomes of the work no arm finishes.
struct RaisedFailure<'a> {
    input: MessageErrorProgramInput<'a>,
    error: RaisedMessageError,
    remains: MessageErrorRemains<'a>,
    ending: UnfinishedErrorEnding,
}

/// A payload that failed before it became rows, and what its arms read of it.
pub(super) struct FailedPayload<'a> {
    /// What the payload's acknowledgement waits for: what its arms send of it.
    pub(super) acks: &'a AckSet,
    /// When the payload was taken in.
    pub(super) metadata: &'a RuntimeRecordMetadata,
    /// The payload's transport facts: its metadata fields and headers.
    pub(super) ingest_metadata: Option<&'a IngestFilterMapMetadata>,
    /// The payload's bytes, kept only where the node's arms read `error.payload`.
    pub(super) bytes: Option<&'a bytes::Bytes>,
}

/// The disposition after a failure is offered to its route's arms.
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

/// One failure with every fact an arm reads of it.
struct FailedMessage<'a> {
    executor: &'a Executor,
    domain: &'a DomainName,
    input: MessageErrorProgramInput<'a>,
    error: StructuredMessageError,
    remains: MessageErrorRemains<'a>,
    execution_now: Timestamp,
    ending: UnfinishedErrorEnding,
}

/// What the programs and the sends of the arms offered one failure work with. It is gathered for
/// the first of them, so an arm that only logs, drops or rethrows gathers nothing.
struct ArmWork<'a> {
    scope: MessageErrorProgramScope<'a>,
    /// Counts for the unit whose operation failed, outside whatever quiesce holds that unit.
    executor: Executor,
    now: Timestamp,
    ack_timing: &'a SharedRemoteAckTiming,
}

impl ArmWork<'_> {
    fn program_run(&self) -> ProgramRun<'_> {
        ProgramRun {
            executor: &self.executor,
            now: self.now,
            ack_timing: self.ack_timing,
        }
    }
}

impl FailedMessage<'_> {
    /// Ends the part of the work `acks` hold that no arm finished with `reason`: refused with it,
    /// or consumed where the work is never presented again.
    fn end_unfinished(&self, acks: &AckSet, reason: String) {
        match self.ending {
            UnfinishedErrorEnding::Refuse => acks.no_ack(reason),
            UnfinishedErrorEnding::Consume => acks.ack_success(),
        }
    }

    /// Ends the row with its own error, as its source reads it.
    fn refuse(&self, acks: &AckSet) -> MessageErrorOutcome {
        self.end_unfinished(acks, self.error.message.clone());
        MessageErrorOutcome::Refused
    }
}

/// What a drop of the node handling a row does to the waits of the arm that handles it: nothing,
/// for a node no drop ends while its arms wait, or its drop's token ends them.
///
/// Each handling is built for one of the two. A node no drop ends awaits each wait's work as it is.
/// Where a token can end a wait, the work waits on the heap: a handling keeps room for whichever of
/// its waits it reaches, so work kept beside the token's wait would enlarge the handling of every
/// node, and work handed to `run_until_cancelled` by value would be kept twice, as that call's
/// argument and inside the future it awaits.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "an arm of each failed row reads the token that ends its waits, without \
                  synchronization or lifecycle work"
    )
)]
trait ArmDrop: Copy {
    /// The token whose cancellation ends the arm's waits, or `None` where no drop ends them.
    fn token(&self) -> Option<&CancellationToken>;
}

/// The arms of a node no drop ends while they wait.
#[derive(Clone, Copy)]
struct NoDrop;

impl ArmDrop for NoDrop {
    fn token(&self) -> Option<&CancellationToken> {
        None
    }
}

/// The arms of a node a drop can destroy while one of them waits, which the drop's token ends.
impl ArmDrop for &CancellationToken {
    fn token(&self) -> Option<&CancellationToken> {
        Some(*self)
    }
}

/// Releases `shares`, what a dropped node still held of a failed row, as done.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the caller supplies iteration over the acknowledgement sets a dropped node \
                  still holds of one failed row"
    )
)]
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
        self.handle_failed_row(handling, NoDrop)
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
        self.handle_failed_row(handling, dropped)
    }

    /// Offers the error of one row to the arms of its route, whose waits end as `node_drop`
    /// decides.
    async fn handle_failed_row<D: ArmDrop>(
        &self,
        handling: MessageErrorHandling<'_>,
        node_drop: D,
    ) -> MessageErrorOutcome {
        let MessageErrorHandling {
            executor,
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
        self.handle_raised_message_error(
            MessageErrorSourceContext {
                executor,
                routing,
                domain,
                node_kind,
                node,
                execution_now,
            },
            arms,
            RaisedFailure {
                input: (&message).into(),
                error,
                remains: MessageErrorRemains {
                    partial_output: partial_output.as_ref(),
                    materialized_state: &materialized_state,
                    ingest_metadata: ingest_metadata.as_ref(),
                    payload: None,
                },
                ending: UnfinishedErrorEnding::Refuse,
            },
            node_drop,
        )
        .await
    }

    /// Offers the error of a payload that failed before it became rows to the node's own arms,
    /// which read no row of it. What no arm finishes ends as `ending` says.
    pub(super) async fn handle_payload_message_error(
        &self,
        source: MessageErrorSourceContext<'_>,
        payload: FailedPayload<'_>,
        error: RaisedMessageError,
        ending: UnfinishedErrorEnding,
    ) -> MessageErrorOutcome {
        let FailedPayload {
            acks,
            metadata,
            ingest_metadata,
            bytes,
        } = payload;
        let no_state = HashMap::default();
        self.handle_raised_message_error(
            source,
            Some(ErrorArmsSite::Node),
            RaisedFailure {
                input: MessageErrorProgramInput {
                    record: None,
                    key: &None,
                    metadata,
                    acks,
                },
                error,
                remains: MessageErrorRemains {
                    partial_output: None,
                    materialized_state: &no_state,
                    ingest_metadata,
                    payload: bytes,
                },
                ending,
            },
            NoDrop,
        )
        .await
    }

    /// Offers a failed output to its route's arms. A result can carry an input row and
    /// acknowledgement shares, or only its branch and timestamps.
    pub(super) async fn handle_result_message_error(
        &self,
        source: MessageErrorSourceContext<'_>,
        output_index: usize,
        input: MessageErrorProgramInput<'_>,
        error: RaisedMessageError,
        remains: MessageErrorRemains<'_>,
    ) -> MessageErrorOutcome {
        self.handle_raised_message_error(
            source,
            Some(ErrorArmsSite::Route(output_index)),
            RaisedFailure {
                input,
                error,
                remains,
                ending: UnfinishedErrorEnding::Refuse,
            },
            NoDrop,
        )
        .await
    }

    async fn handle_raised_message_error<D: ArmDrop>(
        &self,
        source: MessageErrorSourceContext<'_>,
        arms: Option<ErrorArmsSite>,
        failure: RaisedFailure<'_>,
        node_drop: D,
    ) -> MessageErrorOutcome {
        let RaisedFailure {
            input,
            error,
            remains,
            ending,
        } = failure;
        let MessageErrorSourceContext {
            executor,
            routing,
            domain,
            node_kind,
            node,
            execution_now,
        } = source;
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
        let failed = FailedMessage {
            executor,
            domain,
            input,
            error,
            remains,
            execution_now,
            ending,
        };
        self.offer_to_arms(failed, offered, node_drop).await
    }

    async fn offer_to_arms<D: ArmDrop>(
        &self,
        failed: FailedMessage<'_>,
        arms: &[BoundErrorArm],
        node_drop: D,
    ) -> MessageErrorOutcome {
        let mut work = None;
        for arm in arms {
            nervix_primitives::task::consume_budget().await;
            if !arm.class.covers(failed.error.class) {
                continue;
            }
            if let Some(condition) = &arm.condition {
                let work = work.get_or_insert_with(|| self.arm_work(&failed));
                let holds = work.scope.holds(work.program_run(), condition);
                let held = match node_drop.token() {
                    None => holds.await,
                    Some(dropped) => {
                        // The condition resolves nothing of the row, so a drop that ends its wait
                        // finds the row whole. The program waits on the heap, as `ArmDrop` says.
                        let Some(held) = dropped.run_until_cancelled(Box::pin(holds)).await else {
                            return release_dropped_row([failed.input.acks]);
                        };
                        held
                    }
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
                            std::slice::from_ref(failed.input.acks),
                        );
                    }
                }
            }
            return self.run_arm(&failed, arm, &mut work, node_drop).await;
        }
        self.report_message_error(failed.domain, &failed.error);
        failed.refuse(failed.input.acks)
    }

    /// Runs the actions of the arm that handles the row's error, in order, and resolves the row as
    /// the arm ends.
    async fn run_arm<'row, D: ArmDrop>(
        &'row self,
        failed: &'row FailedMessage<'_>,
        arm: &BoundErrorArm,
        work: &mut Option<ArmWork<'row>>,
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
            AckSet::clone(failed.input.acks).split_into(share_count, &mut shares);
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
                    let work = work.get_or_insert_with(|| self.arm_work(failed));
                    let sending = self.send_error_record(failed, work, route, share.clone());
                    let sent = match node_drop.token() {
                        None => sending.await,
                        Some(dropped) => {
                            // A send resolves its share only as its relay takes the record, so a
                            // drop that ends its wait leaves the share, and every share after it,
                            // still the row's. The send waits on the heap, as `ArmDrop` says.
                            let Some(sent) = dropped.run_until_cancelled(Box::pin(sending)).await
                            else {
                                return release_dropped_row(std::iter::once(&share).chain(&shares));
                            };
                            sent
                        }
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
                None => failed.refuse(failed.input.acks),
            };
        }
        if arm.sends == 0 {
            failed.input.acks.ack_success();
        }
        MessageErrorOutcome::Handled
    }

    /// Constructs the record one `SEND TO` of an arm sends and delivers it, which resolves `share`
    /// once the relay accepted the record.
    async fn send_error_record(
        &self,
        failed: &FailedMessage<'_>,
        work: &ArmWork<'_>,
        route: &Arc<BoundMessageErrorRoute>,
        share: AckSet,
    ) -> error_stack::Result<(), MessageErrorHandlingError> {
        let relay = &route.key.error_relay;
        let record = work
            .scope
            .record(work.program_run(), &route.program)
            .await
            .change_context_lazy(|| {
                MessageErrorHandlingError::record_construction(&failed.error)
            })?;
        let key = preserved_message_error_branch(
            &route.parametrization,
            failed.input.key,
            relay,
            failed.error.reference,
        )?;
        let mut acks = AckSet::empty();
        if key.is_some() {
            // A record that stays in its row's branch is counted there on its own, because the row
            // is answered as soon as the relay accepted the record.
            for hold in share.work().iter() {
                acks.hold(hold.clone());
            }
        }
        let batch =
            RelayRecordBatch::single(route.schema.clone(), key, record, acks).map_err(|error| {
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
            work: None,
        };
        match &route.delivery {
            Some(worker) => {
                self.buffer_message_error_delivery(&work.executor, route, worker, delivery)
                    .await
            }
            None => {
                self.publish_message_error_delivery(&work.executor, route, delivery)
                    .await
            }
        }
    }

    /// Reports an error as a runtime event and a warning: what `LOG` does, and what an
    /// error no arm handled leaves.
    pub(super) fn report_message_error(&self, domain: &DomainName, error: &StructuredMessageError) {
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
        if error.class == MessageErrorClass::THROTTLED {
            debug!(
                domain = domain.as_str(),
                node_kind = error.node.kind.as_str(),
                node = error.node.identifier.as_str(),
                error_reference = %error.reference,
                error_operation = error.operation.as_ref(),
                "runtime node reported throttled message error"
            );
        } else {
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
    }

    /// Reports an arm that failed while it handled the row's error and refuses `shares`, the part
    /// of the row it had left.
    fn fail_arm(
        &self,
        failed: &FailedMessage<'_>,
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
            failed.end_unfinished(share, refusal.clone());
        }
        MessageErrorOutcome::ArmFailed
    }

    fn arm_work<'a>(&'a self, failed: &'a FailedMessage<'_>) -> ArmWork<'a> {
        ArmWork {
            scope: MessageErrorProgramScope::new(failed.input, &failed.error, failed.remains),
            executor: failed.executor.outside_quiesce(),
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
