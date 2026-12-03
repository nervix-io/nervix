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
}

/// One failure with every fact an arm reads of it.
struct FailedMessage<'a> {
    domain: &'a DomainName,
    input: MessageErrorProgramInput<'a>,
    error: StructuredMessageError,
    remains: MessageErrorRemains<'a>,
    execution_now: Timestamp,
}

impl FailedMessage<'_> {
    fn scope(&self) -> MessageErrorProgramScope<'_> {
        MessageErrorProgramScope::new(self.input, &self.error, self.remains)
    }

    /// Refuses the row with its own error, as its source reads it.
    fn refuse(&self, acks: &AckSet) -> MessageErrorOutcome {
        acks.no_ack(self.error.message.clone());
        MessageErrorOutcome::Refused
    }
}

impl Runtime {
    /// Offers the error of one row to the arms of its route, from top to bottom, and resolves the
    /// row as the first that covers the error's class and whose condition holds decides.
    pub(in crate::runtime) async fn handle_structured_message_error(
        &self,
        handling: MessageErrorHandling<'_>,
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
        self.handle_raised_message_error(
            MessageErrorSourceContext {
                routing,
                domain,
                node_kind,
                node,
                execution_now,
            },
            arms,
            (&message).into(),
            error,
            MessageErrorRemains {
                partial_output: partial_output.as_ref(),
                materialized_state: &materialized_state,
                ingest_metadata: ingest_metadata.as_ref(),
            },
        )
        .await
    }

    /// Offers a failed output to its route's arms with its branch and timestamps. The result
    /// owns no input row or acknowledgement share.
    pub(super) async fn handle_result_message_error(
        &self,
        source: MessageErrorSourceContext<'_>,
        output_index: usize,
        key: &Option<BranchKey>,
        metadata: &RuntimeRecordMetadata,
        error: RaisedMessageError,
        remains: MessageErrorRemains<'_>,
    ) -> MessageErrorOutcome {
        let acks = AckSet::empty();
        self.handle_raised_message_error(
            source,
            Some(ErrorArmsSite::Route(output_index)),
            MessageErrorProgramInput {
                record: None,
                key,
                metadata,
                acks: &acks,
            },
            error,
            remains,
        )
        .await
    }

    async fn handle_raised_message_error(
        &self,
        source: MessageErrorSourceContext<'_>,
        arms: Option<ErrorArmsSite>,
        input: MessageErrorProgramInput<'_>,
        error: RaisedMessageError,
        remains: MessageErrorRemains<'_>,
    ) -> MessageErrorOutcome {
        let MessageErrorSourceContext {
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
            domain,
            input,
            error,
            remains,
            execution_now,
        };
        self.offer_to_arms(failed, offered).await
    }

    async fn offer_to_arms(
        &self,
        failed: FailedMessage<'_>,
        arms: &[BoundErrorArm],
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
                match scope
                    .holds(self.error_program_run(&failed), condition)
                    .await
                {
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
            return self.run_arm(&failed, arm, &mut scope).await;
        }
        self.report_message_error(failed.domain, &failed.error);
        failed.refuse(failed.input.acks)
    }

    /// Runs the actions of the arm that handles the row's error, in order, and resolves the row as
    /// the arm ends.
    async fn run_arm<'row>(
        &self,
        failed: &'row FailedMessage<'_>,
        arm: &BoundErrorArm,
        scope: &mut Option<MessageErrorProgramScope<'row>>,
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
                    let scope = scope.get_or_insert_with(|| failed.scope());
                    if let Err(failure) = self
                        .send_error_record(failed, scope, route, share.clone())
                        .await
                    {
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
            failed.input.key,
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

    /// Reports an error as a runtime event and a warning: what `LOG` does, and what an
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
            share.no_ack(refusal.clone());
        }
        MessageErrorOutcome::ArmFailed
    }

    fn error_program_run(&self, failed: &FailedMessage<'_>) -> ProgramRun<'_> {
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
