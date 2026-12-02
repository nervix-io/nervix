//! Source-contract compiler fixture for decisions naming a concrete connector.

#![cfg_attr(nervix_lint, nervix::layer(decisions, reason = "produces a validated plan"))]

use callee::Plan as Resolved;
extern crate callee as named_connector;

#[cfg_attr(nervix_lint, nervix::connector(implementation, reason = "claims implementation ownership below the crate root"))]
mod misplaced_contract {}

pub struct Decision(pub Resolved);

pub fn decide() -> Decision {
    Decision(callee::plan())
}

pub fn vocabulary_capacity() -> usize {
    #[cfg_attr(nervix_lint, expect(nervix::connector_dependency, reason = "fixture checks an unneeded connector exception"))]
    let capacity = 1;
    capacity
}

pub fn two_connector_references() -> [fn() -> usize; 2] {
    #[cfg_attr(nervix_lint, expect(nervix::connector_dependency, reason = "fixture checks an exception over two connector references"))]
    let capacities: [fn() -> usize; 2] = [callee::capacity, named_connector::capacity];
    capacities
}
