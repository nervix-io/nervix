//! Publishes the part of a MongoDB operation spent checking out a connection.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The task-local scope each collection lookup, insert and bulk write runs in, the
//!   driver's checkout events that scope attributes to its operation, and the wait it publishes
//!   through the emitter's lease from the poll in which the operation yields with a checkout
//!   outstanding until the checkout is answered or fails, or the operation ends.
//! - **Depends on.** The shared client type beside it, the connector contract's pooled-client lease
//!   and its wait guard, the primitives boundary's unmodeled task-local storage, and the `mongodb`
//!   driver's connection-pool events.
//! - **Must not know.** What an operation sends or what its answer means, how a host shows or
//!   measures a wait, or the driver's checkout queue and connection limits.
//!
//! The driver does its own pool checkout. Its synchronous monitoring callback runs inside the
//! poll of the operation that owns the checkout, so a task-local scope can attribute it to that
//! operation's emitter even when emitters share the same driver client.

use std::{
    cell::RefCell,
    future::{Future, IntoFuture, poll_fn},
    pin::pin,
};

use mongodb::event::cmap::CmapEvent;
use nervix_connector::{ClientCapacityWait, PooledClientLease, PooledClientWait};

use super::MongoDbClient;

enum Checkout {
    Idle,
    Requested,
    Waiting {
        _guard: PooledClientWait<MongoDbClient>,
        _capacity_wait: ClientCapacityWait,
    },
}

nervix_primitives::unmodeled::task_local! {
    static CHECKOUT: RefCell<Checkout>;
}

pub(super) fn on_event(event: CmapEvent) {
    let next = match event {
        CmapEvent::ConnectionCheckoutStarted(_) => Checkout::Requested,
        CmapEvent::ConnectionCheckedOut(_) | CmapEvent::ConnectionCheckoutFailed(_) => {
            Checkout::Idle
        }
        _ => return,
    };
    // The initial client ping and any background activity have no emitter to report a wait for.
    if let Ok(previous) = CHECKOUT.try_with(|checkout| checkout.replace(next)) {
        drop(previous);
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "converts and polls the MongoDB driver's operation, whose \
                               connection checkout and command execution are owned by the driver")
)]
pub(super) async fn observe<O: IntoFuture>(
    lease: &PooledClientLease<MongoDbClient>,
    operation: O,
) -> O::Output {
    let mut operation = pin!(operation.into_future());
    CHECKOUT
        .scope(
            RefCell::new(Checkout::Idle),
            poll_fn(|context| {
                let result = operation.as_mut().poll(context);
                // A checkout that finishes within this poll has already cleared the request.
                // A command that yields after acquiring a connection is also outside the wait.
                if result.is_pending() {
                    CHECKOUT.with(|checkout| {
                        let mut checkout = checkout.borrow_mut();
                        if matches!(*checkout, Checkout::Requested) {
                            *checkout = Checkout::Waiting {
                                _guard: lease.begin_wait(),
                                _capacity_wait: ClientCapacityWait::begin(),
                            };
                        }
                    });
                }
                result
            }),
        )
        .await
}
