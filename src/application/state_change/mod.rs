//! Statements that change the rows of a state table while the graph keeps running.
//!
//! Layer: control plane.
//! - **Owns.** One such statement from its text to its answer: it is checked before anything
//!   changes, carried out at once on every node that keeps rows of the table, and answered with
//!   what each partition did. It is part of no transaction and holds nothing a transaction waits
//!   for.
//! - **Depends on.** The committed runtime state, the interconnect, and the data plane's change of
//!   one unit's rows.
//! - **Must not know.** How a branch keeps or publishes its state, or how a client reads the
//!   answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use nervix_models::{ChangeState, DomainName};

use self::coordinator::EarlyEnd;
use super::{
    command_result::CommandResult, model_mutation::command_error, session::admission::CallingOff,
    session_service::SessionServiceImpl,
};

mod columns;
mod coordinator;
mod outcome;
mod owner;
mod owners;
mod peer;
mod rounds;
mod runs;
mod target;

pub(in crate::application) use runs::StateChangeRuns;

impl SessionServiceImpl {
    /// Changes the rows `statement` selects in `domain`, and answers once the changed state is
    /// published. The statement ends early when it is called off, when its own limit passes, or
    /// when a commit changes its target; its answer then says what was changed until then.
    pub(in crate::application) async fn change_state(
        &self,
        domain: &DomainName,
        statement: ChangeState,
        calling_off: CallingOff<'_>,
    ) -> CommandResult {
        let early_end = EarlyEnd::of(calling_off, statement.cancel_after);
        // Until this node has caught up with a majority since it started, it cannot tell which
        // graph nodes the cluster declares.
        nervix_primitives::select! {
            biased;
            _ = self.read_view() => {}
            cause = early_end.cause() => {
                return command_error(format!(
                    "cancelled before anything was {}: {}",
                    outcome::past_tense(statement.change.operation()),
                    cause.describe()
                ));
            }
        }
        let planned = match self.plan_state_change(domain, statement).await {
            Ok(planned) => planned,
            Err(refusal) => return command_error(format!("{refusal:#}")),
        };
        let report = self.carry_out_state_change(planned, early_end).await;
        outcome::log_state_change(domain, &report);
        outcome::state_change_result(report)
    }
}
