//! Whose account what this node's graphs hold is counted in.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The account of each part of a domain that holds memory on this node: every unit of a
//!   graph node, every buffer a unit's connector counts on its own, and what a domain's graph nodes
//!   hold together. It lends the same account to every copy of a unit, one after the other, and
//!   ends an account once nothing counts in it.
//! - **Depends on.** The accounts of the node's held memory, and the identity of a unit.
//! - **Must not know.** What a holder holds, when it takes or gives memory back, whether work is
//!   admitted, or how a figure is shown.
//!
//! A holder takes its account as it is bound: from the executor of its unit, whose quiesce scope
//! counts for the unit, or from here where the unit's work does not run through that executor. It
//! keeps the handle, so nothing that recurs comes back to the accounts.
//!
//! An account outlives the copy of a unit that opened it for as long as anything still counts in
//! it: a batch the unit brought into the node, or a checkpoint of it that is still being written.
//! What a unit left behind therefore stays visible until it is gone, and the next copy goes on
//! with the same account.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::BTreeMap;

use ahash::RandomState;
use meticulous::OptionExt as _;
use nervix_execution::{HeldAccount, HeldMemory};
use nervix_models::{BufferName, DomainName, NodeUnitRef};
use nervix_primitives::{collections::DashMap, sync::Arc};

/// A part of a domain that has an account of its own.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum AccountedPart {
    /// One unit of a graph node: everything it holds beside the buffers below.
    Unit(NodeUnitRef),
    /// One buffer of the connector a unit runs, by the name its entity declares it under.
    Buffer {
        unit: NodeUnitRef,
        buffer: BufferName,
    },
    /// What graph nodes of the domain hold together and no one of them alone, such as a loaded
    /// model that several inferencers run.
    Together,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AccountKey {
    domain: DomainName,
    part: AccountedPart,
}

/// What the open accounts of one domain count, each as it stood when it was read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DomainAccounts {
    /// Every unit with an open account of its own or of one of its buffers.
    pub(crate) units: BTreeMap<NodeUnitRef, UnitAccounts>,
    /// What graph nodes of the domain hold together and no one of them alone.
    pub(crate) together: HeldAccount,
}

/// What one unit of a graph node counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct UnitAccounts {
    /// Everything it holds beside the buffers below.
    pub(crate) unit: HeldAccount,
    /// Each buffer that its connector counts on its own.
    pub(crate) buffers: BTreeMap<BufferName, HeldAccount>,
}

impl DomainAccounts {
    /// What the domain adds to the total of its node. A buffer that several of its parts keep joined
    /// the total through one account, so it is in here once.
    pub(crate) fn total_bytes(&self) -> u64 {
        let mut domain = self.together;
        for unit in self.units.values() {
            domain = domain.plus(unit.all());
        }
        domain.total_bytes()
    }
}

impl UnitAccounts {
    /// Everything the unit holds, its connector's buffers included.
    pub(crate) fn all(&self) -> HeldAccount {
        let mut unit = self.unit;
        for buffer in self.buffers.values() {
            unit = unit.plus(*buffer);
        }
        unit
    }
}

/// The open accounts of this node's domains.
///
/// Every entry keeps a handle of its account, and only a handle of an account can make another. A
/// handle is lent out under the entry's shard guard, and an account is ended under the same guard
/// once the handle kept here is the only one left. So a holder never counts in an account that was
/// ended, and two holders of one part never count apart.
#[derive(Debug, Clone)]
pub(crate) struct MemoryAccounts(Arc<OpenAccounts>);

#[derive(Debug)]
struct OpenAccounts {
    /// The node's held memory, whose total every account is part of.
    node: HeldMemory,
    accounts: DashMap<AccountKey, HeldMemory, RandomState>,
}

impl MemoryAccounts {
    /// The accounts of a node that counts what it holds in `node`, none of them open yet.
    pub(crate) fn of_node(node: &HeldMemory) -> Self {
        Self(Arc::new(OpenAccounts {
            node: node.clone(),
            accounts: DashMap::default(),
        }))
    }

    /// Where what `unit` of `domain` holds counts, whichever copy of the unit holds it.
    pub(crate) fn of_unit(&self, domain: &DomainName, unit: &NodeUnitRef) -> HeldMemory {
        self.of(domain, AccountedPart::Unit(unit.clone()))
    }

    /// Where what the connector of `unit` keeps in its buffer `buffer` counts. The figure of the
    /// unit includes its buffers.
    pub(crate) fn of_buffer(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        buffer: BufferName,
    ) -> HeldMemory {
        self.of(
            domain,
            AccountedPart::Buffer {
                unit: unit.clone(),
                buffer,
            },
        )
    }

    /// Where what the graph nodes of `domain` hold together counts.
    pub(crate) fn of_domain(&self, domain: &DomainName) -> HeldMemory {
        self.of(domain, AccountedPart::Together)
    }

    /// What one connector buffer counts now, without creating or retaining an account.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "connector inspection reads one existing buffer account"
        )
    )]
    pub(crate) fn read_buffer(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        buffer: BufferName,
    ) -> Option<HeldAccount> {
        let key = AccountKey {
            domain: domain.clone(),
            part: AccountedPart::Buffer {
                unit: unit.clone(),
                buffer,
            },
        };
        self.0.accounts.get(&key)?.account()
    }

    /// The account of `part` of `domain`, opened unless it is open already.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder takes the account of its part once, as it is bound"
        )
    )]
    fn of(&self, domain: &DomainName, part: AccountedPart) -> HeldMemory {
        self.0
            .accounts
            .entry(AccountKey {
                domain: domain.clone(),
                part,
            })
            .or_insert_with(|| self.0.node.open_account())
            .clone()
    }

    /// What the open accounts of every domain that `includes` takes count now. An account that
    /// nothing counts in any more ends here instead of being read, and a domain without an open
    /// account is left out. The accounts are read one after the other while their parts go on.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "a report or a scrape reads what each part holds")
    )]
    pub(crate) fn read(
        &self,
        includes: impl Fn(&DomainName) -> bool,
    ) -> BTreeMap<DomainName, DomainAccounts> {
        self.end_unused();
        let mut domains = BTreeMap::<DomainName, DomainAccounts>::new();
        for account in self.0.accounts.iter() {
            let AccountKey { domain, part } = account.key();
            if !includes(domain) {
                continue;
            }
            let held = account
                .value()
                .account()
                .assured("only a handle with an account of its own is kept here");
            let accounts = domains.entry(domain.clone()).or_default();
            match part {
                AccountedPart::Unit(unit) => {
                    accounts.units.entry(unit.clone()).or_default().unit = held;
                }
                AccountedPart::Buffer { unit, buffer } => {
                    accounts
                        .units
                        .entry(unit.clone())
                        .or_default()
                        .buffers
                        .insert(*buffer, held);
                }
                AccountedPart::Together => accounts.together = held,
            }
        }
        domains
    }

    /// End every account that nothing counts in any more.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "accounts end when a domain's parts end, and before they are read"
        )
    )]
    pub(crate) fn end_unused(&self) {
        self.0
            .accounts
            .retain(|_, account| !account.is_sole_handle());
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the lending of an account against the ending of unused ones"
    )
)]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
