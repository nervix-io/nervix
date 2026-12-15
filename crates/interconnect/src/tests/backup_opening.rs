//! Membership changes end pending backup section transfers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks a pending backup section opening")
)]

use std::{collections::BTreeSet, time::Duration};

use futures_util::FutureExt as _;
use nervix_models::DomainName;
use nervix_primitives::time::timeout;

use super::{ConnectedTransports, bound_transports_with_options};
use crate::{RequestError, TransportOptions, backup::FetchCapturedSection};

#[nervix_primitives::test]
async fn a_backup_section_opening_ends_when_its_owner_leaves_before_admission() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    let mut opening = Box::pin(
        transport_a.request_stream(
            &node_b,
            FetchCapturedSection {
                coordination: transport_a
                    .next_coordination_identity()
                    .expect("the coordinator should allocate an identity"),
                domain: DomainName::parse("default").expect("the scenario domain should be valid"),
                path: "domains/default/state/section".to_string(),
            },
        ),
    );
    assert!(opening.as_mut().now_or_never().is_none());

    transport_a.replace_live_nodes(&BTreeSet::from([node_a]));
    let failure = timeout(Duration::from_secs(2), opening)
        .await
        .expect("membership departure must end the wait for a stream slot")
        .err()
        .expect("the departed member cannot serve the backup section");
    assert!(
        matches!(failure.current_context(), RequestError::TargetLeft { node, .. } if node == &node_b)
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
