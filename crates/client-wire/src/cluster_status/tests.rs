//! Whole-value properties and canonical fixtures for typed cluster statuses.
//!
//! Layer: test harness.
//! - **Owns.** Round trips of the answering node with its loaded and refused revisions and its
//!   under-replicated stateful units, and the JSON projection of each.
//! - **Depends on.** Existing wire fixtures, the vocabulary's generators and the status codec.
//! - **Must not know.** How a node loads its graphs or how the scheduler places units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the cluster status boundary")
)]

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{ModelKind, NodeRef, Unit};

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody,
    tests::{
        fixtures::{name, request, round_trip_reply},
        samples::command_outcome,
    },
};

/// The status of a node that loaded `loaded_revision` and, when `refused` says so, could not load
/// a newer one and also reports under-replicated stateful units covering all unit shapes.
pub(crate) fn example(loaded_revision: Option<u64>, refused: bool) -> ClusterStatus {
    let (refused, under_replicated_units) = if refused {
        (
            Some(RefusedGraphs {
                revision: u64::MAX,
                domain: name("orders"),
                reason: "relay 'paid' names schema \"payment\", which does not exist\nµ"
                    .to_string(),
            }),
            vec![
                UnderReplicatedUnit {
                    domain: name("orders"),
                    node: NodeRef::new(
                        ModelKind::Deduplicator,
                        name::<nervix_models::ModelName>("ledger"),
                    ),
                    unit: Unit::SINGLE,
                    replicas: 0,
                    requested_replicas: 1,
                },
                UnderReplicatedUnit {
                    domain: name("orders"),
                    node: NodeRef::new(
                        ModelKind::Ingestor,
                        name::<nervix_models::ModelName>("payments_in"),
                    ),
                    unit: Unit::try_instance(0).assured("instance 0 is valid"),
                    replicas: 1,
                    requested_replicas: 2,
                },
                UnderReplicatedUnit {
                    domain: name("orders"),
                    node: NodeRef::new(
                        ModelKind::Relay,
                        name::<nervix_models::ModelName>("latest"),
                    ),
                    unit: Unit::partition(3),
                    replicas: 0,
                    requested_replicas: 2,
                },
            ],
        )
    } else {
        (None, Vec::new())
    };
    ClusterStatus {
        node: name("node-3"),
        graphs: NodeGraphs {
            loaded_revision,
            refused,
        },
        under_replicated_units,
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
fn encoding_rejects_an_under_replicated_unit_that_is_not_short_of_replicas() {
    let mut status = example(Some(7), false);
    status.under_replicated_units.push(UnderReplicatedUnit {
        domain: name("orders"),
        node: NodeRef::new(
            ModelKind::Deduplicator,
            name::<nervix_models::ModelName>("ledger"),
        ),
        unit: Unit::SINGLE,
        replicas: 1,
        requested_replicas: 1,
    });
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.cluster_status = Some(Box::new(status));
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    let error = reply
        .encode(&crate::SessionLimits::default())
        .expect_err("replicas == requested_replicas is not under-replicated");
    assert_eq!(
        error.current_context(),
        &WireEncodeError::InvalidValue {
            field: "UnderReplicatedUnit.replicas",
            kind: "replica count strictly below requested_replicas",
        }
    );
}

#[test]
fn the_projection_names_the_node_the_loaded_revision_the_refusal_and_under_replicated_units() {
    assert_eq!(
        cluster_status_json(&example(None, true)),
        concat!(
            r#"{"node":"node-3","graphs":{"loaded_revision":null,"refused":"#,
            r#"{"revision":18446744073709551615,"domain":"orders","#,
            r#""reason":"relay 'paid' names schema \"payment\", which does not exist\nµ"}},"#,
            r#""under_replicated_units":["#,
            r#"{"domain":"orders","node":{"kind":"Deduplicator","identifier":"ledger"},"unit":"Single","replicas":0,"requested_replicas":1},"#,
            r#"{"domain":"orders","node":{"kind":"Ingestor","identifier":"payments_in"},"unit":{"Instance":0},"replicas":1,"requested_replicas":2},"#,
            r#"{"domain":"orders","node":{"kind":"Relay","identifier":"latest"},"unit":{"Partition":3},"replicas":0,"requested_replicas":2}"#,
            r#"]}"#,
        )
    );
    assert_eq!(
        cluster_status_json(&example(Some(7), false)),
        r#"{"node":"node-3","graphs":{"loaded_revision":7,"refused":null},"under_replicated_units":[]}"#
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
