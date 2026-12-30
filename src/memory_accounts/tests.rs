//! Which account a part of a domain counts in, over the life of the copies of a unit.

use meticulous::ResultExt as _;
use nervix_models::{HeldMemoryHolder, ModelKind, ModelName, NodeRef, SYSLOG_FRAME_ASSEMBLY, Unit};

use super::*;

const BATCH: u64 = 8 << 20;

pub(super) fn domain(raw: &str) -> DomainName {
    DomainName::parse(raw).assured("a fixture domain is valid")
}

pub(super) fn relay(raw: &str, unit: Unit) -> NodeUnitRef {
    let name = ModelName::parse(raw).assured("a fixture name is valid");
    NodeUnitRef::new(NodeRef::new(ModelKind::Relay, name), unit)
}

pub(super) fn own(bytes: u64) -> HeldAccount {
    HeldAccount {
        own_bytes: bytes,
        ..HeldAccount::default()
    }
}

/// What the accounts of `domain` count, or nothing when none of them is open.
pub(super) fn read(accounts: &MemoryAccounts, domain: &DomainName) -> DomainAccounts {
    accounts
        .read(|owner| owner == domain)
        .remove(domain)
        .unwrap_or_default()
}

/// The accounts of a domain where one unit alone holds `held`.
pub(super) fn only(unit: &NodeUnitRef, held: HeldAccount) -> DomainAccounts {
    let accounts = UnitAccounts {
        unit: held,
        buffers: BTreeMap::new(),
    };
    DomainAccounts {
        units: BTreeMap::from([(unit.clone(), accounts)]),
        together: HeldAccount::default(),
    }
}

#[test]
fn every_copy_of_a_unit_counts_in_one_account() {
    let orders = domain("orders");
    let accounts = MemoryAccounts::of_node(&HeldMemory::new());
    let unit = relay("incoming", Unit::partition(2));
    let first_copy = accounts
        .of_unit(&orders, &unit)
        .line(HeldMemoryHolder::Relays)
        .hold(1000);
    let next_copy = accounts
        .of_unit(&orders, &unit)
        .line(HeldMemoryHolder::Relays)
        .hold(24);
    assert_eq!(read(&accounts, &orders), only(&unit, own(1024)));

    drop(first_copy);
    assert_eq!(read(&accounts, &orders), only(&unit, own(24)));
    drop(next_copy);
}

#[test]
fn an_account_lasts_until_the_last_batch_its_unit_brought_in_is_freed() {
    let orders = domain("orders");
    let accounts = MemoryAccounts::of_node(&HeldMemory::new());
    let unit = relay("incoming", Unit::SINGLE);
    let batch = accounts.of_unit(&orders, &unit).claim(BATCH);

    accounts.end_unused();
    let open = read(&accounts, &orders);
    let claimed = HeldAccount {
        claimed_bytes: BATCH,
        ..HeldAccount::default()
    };
    assert_eq!(
        open,
        only(&unit, claimed),
        "the batch outlives the unit that claimed it"
    );
    assert_eq!(open.total_bytes(), BATCH);

    drop(batch);
    assert!(accounts.read(|_| true).is_empty());
    assert_eq!(
        accounts.0.accounts.len(),
        0,
        "an account nothing counts in ended"
    );
}

#[test]
fn an_idle_holder_keeps_its_account_open() {
    let orders = domain("orders");
    let accounts = MemoryAccounts::of_node(&HeldMemory::new());
    let unit = relay("incoming", Unit::SINGLE);
    let line = accounts
        .of_unit(&orders, &unit)
        .line(HeldMemoryHolder::Relays);
    accounts.end_unused();
    let held = line.hold(7);
    assert_eq!(
        read(&accounts, &orders),
        only(&unit, own(7)),
        "the line still counts where it is read"
    );
    drop(held);
}

#[test]
fn units_buffers_and_domains_count_apart_and_add_up_to_the_total_of_the_node() {
    let node = HeldMemory::new();
    let accounts = MemoryAccounts::of_node(&node);
    let orders = domain("orders");
    let returns = domain("returns");
    let unit = relay("incoming", Unit::SINGLE);
    let partition = relay("incoming", Unit::partition(0));
    let holders = [
        (accounts.of_unit(&orders, &unit), 1),
        (accounts.of_unit(&orders, &partition), 2),
        (accounts.of_buffer(&orders, &unit, SYSLOG_FRAME_ASSEMBLY), 4),
        (accounts.of_domain(&orders), 8),
        (accounts.of_domain(&returns), 16),
    ];
    let mut kept = Vec::new();
    for (memory, bytes) in holders {
        kept.push(memory.line(HeldMemoryHolder::Buffers).hold(bytes));
    }

    let in_orders = DomainAccounts {
        units: BTreeMap::from([
            (
                unit,
                UnitAccounts {
                    unit: own(1),
                    buffers: BTreeMap::from([(SYSLOG_FRAME_ASSEMBLY, own(4))]),
                },
            ),
            (
                partition,
                UnitAccounts {
                    unit: own(2),
                    buffers: BTreeMap::new(),
                },
            ),
        ]),
        together: own(8),
    };
    assert_eq!(in_orders.total_bytes(), 15);
    let in_returns = DomainAccounts {
        units: BTreeMap::new(),
        together: own(16),
    };
    let every_domain = BTreeMap::from([(orders, in_orders), (returns, in_returns)]);
    assert_eq!(accounts.read(|_| true), every_domain);
    assert_eq!(node.report().total_bytes, 31);
    drop(kept);
}
