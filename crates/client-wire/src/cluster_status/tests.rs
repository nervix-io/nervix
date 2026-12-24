//! Whole-value properties and canonical fixtures for typed cluster statuses.
//!
//! Layer: test harness.
//! - **Owns.** Round trips of the answering node with its loaded and refused revisions, and the
//!   JSON projection of each.
//! - **Depends on.** Existing wire fixtures, the vocabulary's generators and the status codec.
//! - **Must not know.** How a node loads its graphs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the cluster status boundary")
)]

use nervix_arbitrary::{Arbitrary, Domain};

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody,
    tests::{
        fixtures::{name, request, round_trip_reply},
        samples::command_outcome,
    },
};

/// The status of a node that loaded `loaded_revision` and, when `refused` says so, could not load
/// a newer one.
pub(crate) fn example(loaded_revision: Option<u64>, refused: bool) -> ClusterStatus {
    let refused = if refused {
        Some(RefusedGraphs {
            revision: u64::MAX,
            domain: name("orders"),
            reason: "relay 'paid' names schema \"payment\", which does not exist\nµ".to_string(),
        })
    } else {
        None
    };
    ClusterStatus {
        node: name("node-3"),
        graphs: NodeGraphs {
            loaded_revision,
            refused,
        },
    }
}

fn round_trip(status: ClusterStatus) {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.cluster_status = Some(Box::new(status));
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    assert_eq!(round_trip_reply(&reply), reply);
}

/// A revision of zero is one the node loaded, so it must not read back as an absent one.
#[test]
fn a_loaded_revision_and_a_refusal_travel_beside_each_other_and_alone() {
    for loaded_revision in [None, Some(0), Some(u64::MAX)] {
        for refused in [false, true] {
            round_trip(example(loaded_revision, refused));
        }
    }
}

#[test]
fn the_projection_names_the_node_the_loaded_revision_and_the_refusal() {
    assert_eq!(
        cluster_status_json(&example(None, true)),
        concat!(
            r#"{"node":"node-3","graphs":{"loaded_revision":null,"refused":"#,
            r#"{"revision":18446744073709551615,"domain":"orders","#,
            r#""reason":"relay 'paid' names schema \"payment\", which does not exist\nµ"}}}"#,
        )
    );
    assert_eq!(
        cluster_status_json(&example(Some(7), false)),
        r#"{"node":"node-3","graphs":{"loaded_revision":7,"refused":null}}"#
    );
}

#[test]
fn bolero_a_cluster_status_keeps_every_revision_domain_and_reason() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .for_each(|input: &[u8]| {
            round_trip(Arbitrary::new(input, Domain::Vocabulary).cluster_status());
        });
}
