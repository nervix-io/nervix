//! The waiting operation of the statement the CLI runs.
//!
//! Layer: edges.
//!
//! - **Owns.** Printing a statement's waiting operation once, when the server first reports that
//!   the statement waits, and remembering its id for Ctrl-C to call it off.
//! - **Depends on.** The client core's wait reports.
//! - **Must not know.** What the operation waits for, or how the server ends it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use nervix_client_core::{CommandExecutionReference, WaitingOperation};
use nervix_primitives::sync::{Arc, blocking::Mutex};

/// The id of the operation the running statement waits with, once the server reported one.
#[derive(Clone, Default)]
pub(super) struct OperationWait {
    reported: Arc<Mutex<Option<CommandExecutionReference>>>,
}

impl OperationWait {
    /// Takes one report of the server, and prints the first one that names an operation.
    pub(super) fn observe(&self, waiting: &WaitingOperation) {
        let Some(id) = &waiting.id else {
            return;
        };
        let first = {
            let mut reported = self.reported.lock();
            let first = reported.is_none();
            *reported = Some(id.clone());
            first
        };
        if first {
            println!("{}", waiting_line(waiting, id));
        }
    }

    /// The id Ctrl-C calls off: the operation the running statement waits with.
    pub(super) fn operation(&self) -> Option<CommandExecutionReference> {
        self.reported.lock().clone()
    }
}

fn waiting_line(waiting: &WaitingOperation, id: &CommandExecutionReference) -> String {
    let mut line = format!(
        "{} waits since {} under id '{id}': CANCEL '{id}' calls it off",
        waiting.kind.statement(),
        waiting.since.as_datetime().to_rfc3339()
    );
    if waiting.kind.can_be_enforced() {
        line.push_str(&format!(", ENFORCE '{id}' forces it through"));
    }
    line
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{Timestamp, WaitingOperationKind};

    use super::*;

    fn reported(id: Option<&str>) -> WaitingOperation {
        WaitingOperation {
            id: id.map(|id| {
                CommandExecutionReference::parse(id).assured("the test reference is valid")
            }),
            kind: WaitingOperationKind::Stop,
            since: Timestamp::from_unix_nanos(1_700_000_000_000_000_000),
        }
    }

    #[test]
    fn a_statement_has_no_operation_until_one_with_an_id_is_reported() {
        let wait = OperationWait::default();
        assert_eq!(wait.operation(), None);
        wait.observe(&reported(None));
        assert_eq!(
            wait.operation(),
            None,
            "a request without an id cannot be called off"
        );
        wait.observe(&reported(Some("stop-1")));
        let operation = wait.operation().map(|id| id.as_str().to_string());
        assert_eq!(operation.as_deref(), Some("stop-1"));
    }

    #[test]
    fn the_waiting_line_names_the_id_and_both_commands() {
        let waiting = reported(Some("stop-1"));
        let id = waiting
            .id
            .clone()
            .expect("the reported operation has an id");
        assert_eq!(
            waiting_line(&waiting, &id),
            "STOP waits since 2023-11-14T22:13:20+00:00 under id 'stop-1': CANCEL 'stop-1' calls \
             it off, ENFORCE 'stop-1' forces it through"
        );
    }

    #[test]
    fn the_waiting_line_of_a_sync_offers_no_enforcement() {
        let waiting = WaitingOperation {
            kind: WaitingOperationKind::Sync,
            ..reported(Some("sync-1"))
        };
        let id = waiting
            .id
            .clone()
            .expect("the reported operation has an id");
        assert_eq!(
            waiting_line(&waiting, &id),
            "SYNC waits since 2023-11-14T22:13:20+00:00 under id 'sync-1': CANCEL 'sync-1' calls \
             it off"
        );
    }
}
