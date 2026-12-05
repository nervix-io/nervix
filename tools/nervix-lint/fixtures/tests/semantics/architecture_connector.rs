//! Source-contract compiler fixture for the crate that owns a connector implementation.

#![cfg_attr(nervix_lint, nervix::layer(engine, reason = "implements the connector engine"))]
#![cfg_attr(nervix_lint, nervix::input(plans, reason = "receives a validated plan from the host"))]
#![cfg_attr(nervix_lint, nervix::connector(implementation, reason = "owns the connector implementation"))]

pub struct Plan;

pub fn plan() -> Plan {
    Plan
}

pub fn capacity() -> usize {
    1
}
