//! The account of a unit while its copies change over and reports end the accounts nothing counts
//! in, under Shuttle.
//!
//! Outside the layer order: a harness.
//!
//! - **Owns.** The interleavings of the last thing a copy held going away, the next copy taking the
//!   unit's account, and a report that ends unused accounts before it reads the others.
//! - **Depends on.** The production accounts and the held memory they are part of.
//! - **Must not know.** Which graph node a unit belongs to, or what it holds.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{HeldMemoryHolder, Unit};
use nervix_primitives::task;

use super::{
    tests::{domain, only, own, read, relay},
    *,
};

/// The next copy of a unit takes the unit's account around the moment the last thing the former
/// copy held goes away, while a report ends every account nothing counts in. In every order the
/// report shows what the unit held at one moment, and what the next copy holds is in each later
/// report, together with what comes after it: nobody counts in an account that was ended.
#[test]
fn shuttle_a_unit_that_takes_its_account_while_unused_ones_end_never_counts_apart() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let orders = domain("orders");
            let unit = relay("incoming", Unit::SINGLE);
            let accounts = MemoryAccounts::of_node(&HeldMemory::new());
            let former = accounts
                .of_unit(&orders, &unit)
                .line(HeldMemoryHolder::Relays)
                .hold(1000);

            let ending = task::spawn(async move { drop(former) });
            let taking = task::spawn({
                let accounts = accounts.clone();
                let orders = orders.clone();
                let unit = unit.clone();
                async move {
                    accounts
                        .of_unit(&orders, &unit)
                        .line(HeldMemoryHolder::Relays)
                        .hold(24)
                }
            });
            let reporting = task::spawn({
                let accounts = accounts.clone();
                let orders = orders.clone();
                async move { read(&accounts, &orders) }
            });
            ending
                .await
                .assured("dropping what a copy held never panics");
            let next = taking.await.assured("taking an account never panics");
            let reported = reporting.await.assured("reading the accounts never panics");

            assert!(
                [0, 24, 1000, 1024].contains(&reported.total_bytes()),
                "the unit never held {reported:?}"
            );
            assert_eq!(read(&accounts, &orders), only(&unit, own(24)));

            let after = accounts
                .of_unit(&orders, &unit)
                .line(HeldMemoryHolder::Relays)
                .hold(8);
            assert_eq!(read(&accounts, &orders), only(&unit, own(32)));

            drop(next);
            drop(after);
            assert_eq!(read(&accounts, &orders), DomainAccounts::default());
        });
    });
}
