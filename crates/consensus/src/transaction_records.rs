//! Replicated transactions and the indexes of their due work.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** One revision's transaction records and the indexes derived from them: open
//!   transactions by inactivity deadline, the committing set and finished transactions by the
//!   instant they finished. Every mutation keeps them in step, and loading rebuilds them.
//! - **Depends on.** Transaction states, the record map and the durable batch owner.
//! - **Must not know.** Sessions, leadership, maintenance cadence or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeMap, io};

use imbl::OrdSet;
use nervix_models::{DomainName, Timestamp};
use nervix_primitives::sync::Arc;

use crate::{
    ReplicatedTransaction, TransactionState, durable_batch::DurableBatch, records::Records,
};

/// The storage tag of transaction records in the state machine keyspace.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the persisted state machine layout stores transaction records under this tag"
    )
)]
const TRANSACTION_TAG: u8 = b't';

/// One transaction's place in a time-ordered index: the instant its state names, then its id.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TransactionInstant {
    at: Timestamp,
    id: String,
}

/// Where a transaction's state places it in the indexes.
enum Placement {
    Open(TransactionInstant),
    Committing(String),
    Finished(TransactionInstant),
}

impl Placement {
    fn of(id: &str, transaction: &ReplicatedTransaction) -> Self {
        match &transaction.state {
            TransactionState::Open(activity) => Self::Open(TransactionInstant {
                at: activity.inactivity_deadline(),
                id: id.to_string(),
            }),
            TransactionState::Committing(_) => Self::Committing(id.to_string()),
            TransactionState::Finished(finished) => Self::Finished(TransactionInstant {
                at: finished.finished_at,
                id: id.to_string(),
            }),
        }
    }
}

/// The transactions of one revision. A pass of the leader's maintenance reads what is due from the
/// indexes, so it costs the transactions that are active or due, never every retained tombstone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TransactionRecords {
    entries: Records<String, ReplicatedTransaction>,
    /// Open transactions, by the instant each becomes inactive.
    inactivity: OrdSet<TransactionInstant>,
    /// Transactions whose commit is in progress.
    committing: OrdSet<String>,
    /// Finished transactions, by the instant each finished.
    finished: OrdSet<TransactionInstant>,
}

impl TransactionRecords {
    pub(crate) fn load(
        keyspace: &fjall::Keyspace,
        failures: &nervix_models::LocalDatabaseFailures,
    ) -> io::Result<Self> {
        let entries: Records<String, ReplicatedTransaction> =
            Records::load(TRANSACTION_TAG, keyspace, failures)?;
        let mut records = Self::default();
        for (id, transaction) in entries.iter() {
            records.place(Placement::of(id, transaction));
        }
        records.entries = entries;
        Ok(records)
    }

    pub(crate) fn write_changes(
        &self,
        preceding: &Self,
        batch: &mut DurableBatch,
        keyspace: &fjall::Keyspace,
    ) -> io::Result<()> {
        self.entries
            .write_changes(&preceding.entries, TRANSACTION_TAG, batch, keyspace)
    }

    pub(crate) fn get(&self, id: &str) -> Option<&ReplicatedTransaction> {
        self.entries.get(id)
    }

    /// Retain one immutable record without retaining unrelated publication contents.
    pub(crate) fn get_shared(&self, id: &str) -> Option<Arc<ReplicatedTransaction>> {
        self.entries.get_shared(id)
    }

    pub(crate) fn contains_key(&self, id: &str) -> bool {
        self.entries.contains_key(id)
    }

    /// Every transaction with the identity it is stored under, as storage properties check them.
    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &ReplicatedTransaction)> {
        self.entries.iter()
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &ReplicatedTransaction> {
        self.entries.values()
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn insert(&mut self, id: String, transaction: ReplicatedTransaction) {
        if let Some(preceding) = self.entries.get(&id) {
            let placed = Placement::of(&id, preceding);
            self.displace(placed);
        }
        self.place(Placement::of(&id, &transaction));
        self.entries.insert(id, transaction);
    }

    pub(crate) fn remove(&mut self, id: &str) {
        let Some(preceding) = self.entries.get(id) else {
            return;
        };
        let placed = Placement::of(id, preceding);
        self.displace(placed);
        self.entries.remove(id);
    }

    /// Change one transaction in place and keep the indexes in step with what the change leaves,
    /// whether the change reports success or not, or `None` when no transaction has this id.
    pub(crate) fn update<T>(
        &mut self,
        id: &str,
        change: impl FnOnce(&mut ReplicatedTransaction) -> T,
    ) -> Option<T> {
        let placed_before = Placement::of(id, self.entries.get(id)?);
        let transaction = self.entries.get_mut(id)?;
        let outcome = change(transaction);
        let placed_after = Placement::of(id, transaction);
        self.displace(placed_before);
        self.place(placed_after);
        Some(outcome)
    }

    /// The open transactions whose inactivity deadline is at or before `now`, earliest first.
    pub(crate) fn inactive_at(&self, now: Timestamp) -> Vec<String> {
        self.inactivity
            .iter()
            .take_while(|open| open.at <= now)
            .map(|open| open.id.clone())
            .collect()
    }

    /// The earliest inactivity deadline after `now`: the next instant an open transaction expires.
    pub(crate) fn next_inactivity_after(&self, now: Timestamp) -> Option<Timestamp> {
        let mut later = self.inactivity.iter().skip_while(|open| open.at <= now);
        later.next().map(|open| open.at)
    }

    /// The transactions whose commit is in progress, in id order.
    pub(crate) fn committing(&self) -> Vec<String> {
        self.committing.iter().cloned().collect()
    }

    /// The transactions whose commit is in progress, in id order.
    pub(crate) fn committing_transactions(&self) -> impl Iterator<Item = &ReplicatedTransaction> {
        self.committing.iter().filter_map(|id| self.entries.get(id))
    }

    pub(crate) fn has_uncommitted_step_in(&self, domain: &DomainName) -> bool {
        self.committing
            .iter()
            .filter_map(|id| self.entries.get(id))
            .filter(|transaction| &transaction.domain == domain)
            .any(ReplicatedTransaction::has_uncommitted_step)
    }

    /// The finished transactions that finished at or before `finished_before`, earliest first.
    pub(crate) fn finished_through(
        &self,
        finished_before: Timestamp,
    ) -> impl Iterator<Item = &str> {
        self.finished
            .iter()
            .take_while(move |finished| finished.at <= finished_before)
            .map(|finished| finished.id.as_str())
    }

    /// The earliest instant after `finished_before` at which a retained transaction finished.
    pub(crate) fn next_finished_after(&self, finished_before: Timestamp) -> Option<Timestamp> {
        let mut later = self
            .finished
            .iter()
            .skip_while(|finished| finished.at <= finished_before);
        later.next().map(|finished| finished.at)
    }

    fn place(&mut self, placement: Placement) {
        match placement {
            Placement::Open(open) => {
                self.inactivity.insert(open);
            }
            Placement::Committing(id) => {
                self.committing.insert(id);
            }
            Placement::Finished(finished) => {
                self.finished.insert(finished);
            }
        }
    }

    fn displace(&mut self, placement: Placement) {
        match placement {
            Placement::Open(open) => {
                self.inactivity.remove(&open);
            }
            Placement::Committing(id) => {
                self.committing.remove(&id);
            }
            Placement::Finished(finished) => {
                self.finished.remove(&finished);
            }
        }
    }
}

impl From<&TransactionRecords> for BTreeMap<String, ReplicatedTransaction> {
    fn from(records: &TransactionRecords) -> Self {
        (&records.entries).into()
    }
}
