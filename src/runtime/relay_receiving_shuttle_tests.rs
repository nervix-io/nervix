//! Races of a delivery to a relay's owner with the graph change that its route came from.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a delivery this node holds for such a change ends with it, whatever the change
//!   makes of the relay, and that a batch its receiver gave back goes on once the route here stands
//!   under a later revision.
//! - **Depends on.** The production receiving side, the owner routes and the applied revisions of a
//!   node without a transport, and the primitive and model boundaries.
//! - **Must not know.** Sockets, how a payload travels, what a batch holds or how a change is
//!   planned.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the test harness creates and ends independent production owners"
    )
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::task;

use super::*;
use crate::runtime::relay_unit::RelayUnit;

const JOINS: &str = "Shuttle fails an execution when a model task panics";

/// The revision that installed the routes a check begins with.
const FIRST: u64 = 1;
/// The revision of the change a check races.
const NEXT: u64 = 2;

/// What a graph change makes of the relay.
#[derive(Clone, Copy)]
enum Change {
    /// This node owns the relay from then on.
    MovesTheRelayHere,
    /// Another node goes on owning it.
    KeepsTheOwner,
    /// Nothing of the relay's domain changes, so this node installs no route.
    LeavesTheDomainAsItIs,
}

impl Change {
    const ALL: [Self; 3] = [
        Self::MovesTheRelayHere,
        Self::KeepsTheOwner,
        Self::LeavesTheDomainAsItIs,
    ];
}

/// A relay that this node runs and another node owns.
struct RelayOwnedElsewhere {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    services: Arc<RelayBoundaryServices>,
}

impl RelayOwnedElsewhere {
    fn running() -> Self {
        let runtime = Runtime::default();
        let domain = named("default");
        let relay = named("orders");
        let services = receiving_relay(&runtime, &domain, &relay);
        let running = Self {
            runtime,
            domain,
            relay,
            services,
        };
        running.apply(Change::KeepsTheOwner, FIRST);
        running
    }

    /// Applies `change` as this node applies the committed revision that makes it.
    fn apply(&self, change: Change, revision: u64) {
        let owners = match change {
            // A node without a transport has no name, and neither has the owner a route leads to
            // here.
            Change::MovesTheRelayHere => Some(RelayOwnerRoutes::default()),
            Change::KeepsTheOwner => Some(RelayOwnerRoutes::single(named("node-2"))),
            Change::LeavesTheDomainAsItIs => None,
        };
        if let Some(owners) = owners {
            self.services
                .replace_owner_routes(&owners.at_revision(Some(revision)), RouteChange::Planned);
        }
        self.runtime.record_applied_runtime_revision(revision, []);
    }

    fn unit(&self) -> Arc<RelayUnit> {
        self.services
            .unit(Unit::SINGLE)
            .assured("an undivided relay has one unit")
            .clone()
    }

    /// What another node sends to the relay's owner along a route of `revision`.
    fn delivery_along(&self, revision: u64) -> RelayPayload {
        RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery: RelayDelivery {
                channel_incarnation: [5; 16],
                sequence: 0,
            },
            route: RelayPayloadRoute::Ingress {
                installed_by: Some(revision),
            },
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit: Unit::SINGLE,
            branch: None,
            key: BranchKey::to_remote_key(&None),
            batch_ipc: crate::runtime_schema::granted_relay_body(
                self.runtime.executor(),
                Vec::new(),
            ),
            metadata: Vec::new(),
            acks: Vec::new(),
            admission: None,
        }
    }
}

/// What became of a delivery, and the newest revision this node stood under by then.
struct Answered {
    outcome: error_stack::Result<Option<RemoteRelayTarget>, RuntimeError>,
    known: Option<u64>,
}

/// The change can come while the delivery looks at the route, between two looks and before the
/// first one. A node that was away installs a later revision than the one the delivery names.
#[test]
fn shuttle_a_held_delivery_ends_with_the_change_its_route_came_from() {
    for change in Change::ALL {
        for installed in [NEXT, NEXT + 1] {
            check_interleavings(move || {
                shuttle::future::block_on(async move {
                    let relay = RelayOwnedElsewhere::running();
                    let delivery = relay.delivery_along(NEXT);
                    let mut routing = relay
                        .runtime
                        .domain_routing_cache(&relay.domain)
                        .assured("the fixture's domain runs");
                    let runtime = relay.runtime.clone();
                    let unit = relay.unit();
                    let held = task::spawn(async move {
                        let outcome = HeldDelivery::new(
                            &runtime,
                            Sender::Producer(None),
                            delivery.ack_timing,
                        )
                        .relay_here(&delivery, &mut routing)
                        .await;
                        let applied = runtime.latest_applied_runtime_revision();
                        let known = unit.owner_route().installed_by().max(applied);
                        Answered { outcome, known }
                    });
                    relay.apply(change, installed);
                    let Answered { outcome, known } = held.await.assured(JOINS);

                    assert!(
                        known >= Some(NEXT),
                        "the delivery was answered before this node knew the change it came from"
                    );
                    assert_eq!(
                        relay
                            .runtime
                            .waiting_relay_senders(&relay.domain, &relay.relay),
                        0,
                        "the sender of a delivery that is held no longer waits no longer"
                    );
                    match (change, outcome) {
                        (Change::MovesTheRelayHere, Ok(Some(_))) => {}
                        (
                            Change::KeepsTheOwner | Change::LeavesTheDomainAsItIs,
                            Err(given_back),
                        ) => {
                            let Some(RelayRefusal::OwnedElsewhere) =
                                given_back.downcast_ref::<RelayRefusal>()
                            else {
                                panic!("the delivery failed instead: {given_back:#}");
                            };
                        }
                        (_, Ok(None)) => panic!("nobody took the batch back"),
                        (_, Ok(Some(_))) => panic!("another node owns the relay"),
                        (_, Err(error)) => panic!("this node owns the relay: {error:#}"),
                    }
                });
            });
        }
    }
}

/// The batches of two branches wait at the same route. Whether the change replaces the route,
/// confirms it or passes the domain by, neither batch misses it.
#[test]
fn shuttle_batches_given_back_go_on_with_the_next_revision() {
    for change in Change::ALL {
        check_interleavings(move || {
            shuttle::future::block_on(async move {
                let relay = RelayOwnedElsewhere::running();
                let mut given_back = Vec::new();
                for _ in 0..2 {
                    let runtime = relay.runtime.clone();
                    let unit = relay.unit();
                    given_back.push(task::spawn(async move {
                        runtime.later_owner_route(&unit, Some(FIRST)).await;
                        unit.owner_route().installed_by()
                    }));
                }
                relay.apply(change, NEXT);
                for batch in given_back {
                    assert_eq!(
                        batch.await.assured(JOINS),
                        Some(NEXT),
                        "the batch goes on along a route that names the change"
                    );
                }
            });
        });
    }
}
