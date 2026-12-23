//! Tests of the hostnames vhosts serve across domains and of the claim of a served one.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the comparison in any letter case, of the server that answers for a
//!   hostname two domains serve, of what a domain's change claims, and of the order claims are
//!   judged in.
//! - **Depends on.** The vhost Model and the names of domains and vhosts.
//! - **Must not know.** Where Models are read, or what refuses a claim.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;

use super::{HostnameClaim, HostnameServer, ServedHostnames, vhosts_among};
use crate::{CreateVhost, DomainName, EntityLabels, Model, VhostName};

fn domain(raw: &str) -> DomainName {
    DomainName::parse(raw).assured("the test domain is an identifier-shaped literal")
}

fn vhost_name(raw: &str) -> VhostName {
    VhostName::parse(raw).assured("the test vhost is an identifier-shaped literal")
}

fn vhost(name: &str, hostnames: &[&str]) -> CreateVhost {
    CreateVhost {
        labels: EntityLabels::default(),
        name: vhost_name(name),
        hostnames: hostnames
            .iter()
            .map(|hostname| hostname.to_string())
            .collect(),
        tls: None,
    }
}

fn server(domain_name: &str, vhost: &str) -> HostnameServer {
    HostnameServer {
        domain: domain(domain_name),
        vhost: vhost_name(vhost),
    }
}

/// `orders` serving `shop.example.com` through its vhost `web`.
fn served_by_orders() -> ServedHostnames {
    let mut served = ServedHostnames::default();
    served.serve(&domain("orders"), [&vhost("web", &["shop.example.com"])]);
    served
}

#[test]
fn a_hostname_another_domain_serves_is_claimed_in_any_letter_case() {
    let claimed = vhost("edge", &["SHOP.Example.com"]);

    let claim = served_by_orders().first_claim([], [&claimed]);

    assert_eq!(
        claim,
        Some(HostnameClaim {
            vhost: vhost_name("edge"),
            hostname: "SHOP.Example.com".to_string(),
            server: server("orders", "web"),
        })
    );
}

#[test]
fn a_hostname_the_domain_served_before_is_no_claim() {
    let before = vhost("edge", &["shop.example.com"]);
    let renamed = vhost("front", &["Shop.Example.com"]);

    assert_eq!(served_by_orders().first_claim([&before], [&before]), None);
    assert_eq!(served_by_orders().first_claim([&before], [&renamed]), None);
}

#[test]
fn a_hostname_no_other_domain_serves_is_no_claim() {
    let claimed = vhost("edge", &["api.example.com"]);

    assert_eq!(served_by_orders().first_claim([], [&claimed]), None);
    assert_eq!(ServedHostnames::default().first_claim([], [&claimed]), None);
}

#[test]
fn a_hostname_two_domains_serve_answers_with_the_first_in_name_order() {
    let mut served = ServedHostnames::default();
    served.serve(&domain("alpha"), [&vhost("first", &["shop.example.com"])]);
    served.serve(&domain("beta"), [&vhost("second", &["SHOP.example.com"])]);

    assert_eq!(
        served.server_of("shop.EXAMPLE.com"),
        Some(&server("alpha", "first"))
    );
}

#[test]
fn claims_are_judged_by_vhost_name_then_in_written_order() {
    let mut served = ServedHostnames::default();
    served.serve(
        &domain("orders"),
        [&vhost(
            "web",
            &["a.example.com", "b.example.com", "c.example.com"],
        )],
    );
    let last = vhost("zeta", &["a.example.com"]);
    let first = vhost("alpha", &["c.example.com", "b.example.com"]);

    let claim = served.first_claim([], [&last, &first]);

    assert_eq!(
        claim,
        Some(HostnameClaim {
            vhost: vhost_name("alpha"),
            hostname: "c.example.com".to_string(),
            server: server("orders", "web"),
        })
    );
}

#[test]
fn vhosts_among_models_are_their_vhost_models() {
    let edge = vhost("edge", &["shop.example.com"]);
    let models = [Model::Vhost(edge.clone())];

    let vhosts = vhosts_among(&models).cloned().collect::<Vec<_>>();

    assert_eq!(vhosts, vec![edge]);
}
