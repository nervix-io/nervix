//! Retained cluster statuses through the exported C ABI.

use nervix_models::{
    ClusterNodeName, DomainName, ModelKind, ModelName, NodeGraphs, NodeRef, RefusedGraphs,
    UnderReplicatedUnit, Unit,
};

use super::*;
use crate::{
    ClusterStatus, NxUnitKind, nx_cluster_status_free, nx_cluster_status_json,
    nx_cluster_status_loaded_revision, nx_cluster_status_node, nx_cluster_status_refused_graphs,
    nx_cluster_status_under_replicated_unit, nx_cluster_status_under_replicated_unit_count,
    nx_outcome_cluster_status,
};

/// A completed command, with the status of `node-3` that says `graphs` and `under_replicated_units`,
/// or with none.
fn answered(
    graphs: Option<NodeGraphs>,
    under_replicated_units: Vec<UnderReplicatedUnit>,
) -> *mut Outcome {
    let mut outcome = command_outcome(
        CommandDisposition::Completed {
            already_existed: false,
        },
        false,
    );
    outcome.cluster_status = graphs.map(|graphs| {
        Box::new(nervix_models::ClusterStatus {
            node: name::<ClusterNodeName>("node-3"),
            graphs,
            under_replicated_units,
        })
    });
    Box::into_raw(Box::new(Outcome::new(outcome)))
}

/// # Safety
/// `data` and `len` came from one accessor of a handle that is still live.
unsafe fn borrowed<'a>(data: *const u8, len: usize) -> &'a [u8] {
    // SAFETY: the caller passes one accessor's bytes, which its live handle owns.
    unsafe { slice::from_raw_parts(data, len) }
}

#[test]
fn a_status_names_the_refused_graphs_and_under_replicated_units_after_its_outcome_is_freed() {
    let outcome = answered(
        Some(NodeGraphs {
            loaded_revision: None,
            refused: Some(RefusedGraphs {
                revision: u64::MAX,
                domain: name::<DomainName>("orders"),
                reason: "relay 'paid' names no schema".to_string(),
            }),
        }),
        vec![
            UnderReplicatedUnit {
                domain: name::<DomainName>("orders"),
                node: NodeRef::new(ModelKind::Deduplicator, name::<ModelName>("ledger")),
                unit: Unit::SINGLE,
                replicas: 0,
                requested_replicas: 1,
            },
            UnderReplicatedUnit {
                domain: name::<DomainName>("orders"),
                node: NodeRef::new(ModelKind::Relay, name::<ModelName>("latest")),
                unit: Unit::partition(3),
                replicas: 1,
                requested_replicas: 2,
            },
        ],
    );
    let mut status: *mut ClusterStatus = ptr::null_mut();
    let mut revision = 7;
    let mut data = ptr::null();
    let mut len = 0;
    let mut reason = ptr::null();
    let mut reason_len = 0;
    let mut kind = ptr::null();
    let mut kind_len = 0;
    let mut entity = ptr::null();
    let mut entity_len = 0;
    let mut unit_kind = NxUnitKind::Single;
    let mut has_unit_index = false;
    let mut unit_index = 99;
    let mut replicas = 0;
    let mut requested = 0;
    // SAFETY: handles are live, outputs writable, and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_cluster_status(outcome, &mut status));
        nx_outcome_free(outcome);

        nx_cluster_status_node(status, &mut data, &mut len);
        assert_eq!(borrowed(data, len), b"node-3");
        assert!(!nx_cluster_status_loaded_revision(status, &mut revision));
        assert_eq!(revision, 7, "an absent revision wrote its out-parameter");
        assert!(nx_cluster_status_refused_graphs(
            status,
            &mut revision,
            &mut data,
            &mut len,
            &mut reason,
            &mut reason_len,
        ));
        assert_eq!(revision, u64::MAX);
        assert_eq!(borrowed(data, len), b"orders");
        assert_eq!(
            borrowed(reason, reason_len),
            b"relay 'paid' names no schema"
        );
        assert_eq!(nx_cluster_status_under_replicated_unit_count(status), 2);
        assert!(nx_cluster_status_under_replicated_unit(
            status,
            0,
            &mut data,
            &mut len,
            &mut kind,
            &mut kind_len,
            &mut entity,
            &mut entity_len,
            &mut unit_kind,
            &mut has_unit_index,
            &mut unit_index,
            &mut replicas,
            &mut requested,
        ));
        assert_eq!(borrowed(data, len), b"orders");
        assert_eq!(borrowed(kind, kind_len), b"DEDUPLICATOR");
        assert_eq!(borrowed(entity, entity_len), b"ledger");
        assert_eq!(unit_kind, NxUnitKind::Single);
        assert!(!has_unit_index);
        assert_eq!(unit_index, 0);
        assert_eq!((replicas, requested), (0, 1));
        assert!(nx_cluster_status_under_replicated_unit(
            status,
            1,
            &mut data,
            &mut len,
            &mut kind,
            &mut kind_len,
            &mut entity,
            &mut entity_len,
            &mut unit_kind,
            &mut has_unit_index,
            &mut unit_index,
            &mut replicas,
            &mut requested,
        ));
        assert_eq!(borrowed(kind, kind_len), b"RELAY");
        assert_eq!(borrowed(entity, entity_len), b"latest");
        assert_eq!(unit_kind, NxUnitKind::Partition);
        assert!(has_unit_index);
        assert_eq!(unit_index, 3);
        assert_eq!((replicas, requested), (1, 2));
        assert!(!nx_cluster_status_under_replicated_unit(
            status,
            2,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        ));
        nx_cluster_status_json(status, &mut data, &mut len);
        assert_eq!(
            borrowed(data, len),
            concat!(
                r#"{"node":"node-3","graphs":{"loaded_revision":null,"refused":"#,
                r#"{"revision":18446744073709551615,"domain":"orders","#,
                r#""reason":"relay 'paid' names no schema"}},"under_replicated_units":["#,
                r#"{"domain":"orders","node":{"kind":"Deduplicator","identifier":"ledger"},"unit":"Single","replicas":0,"requested_replicas":1},"#,
                r#"{"domain":"orders","node":{"kind":"Relay","identifier":"latest"},"unit":{"Partition":3},"replicas":1,"requested_replicas":2}"#,
                r#"]}"#,
            )
            .as_bytes()
        );
        nx_cluster_status_free(status);
        nx_cluster_status_free(ptr::null_mut());
    }
}

#[test]
fn a_status_names_the_loaded_revision_and_another_command_has_none() {
    let outcome = answered(
        Some(NodeGraphs {
            loaded_revision: Some(u64::MAX),
            refused: None,
        }),
        Vec::new(),
    );
    let other = answered(None, Vec::new());
    let mut status: *mut ClusterStatus = ptr::null_mut();
    let mut revision = 0;
    // SAFETY: handles are live, outputs writable or null, and each returned handle is freed once
    // below.
    unsafe {
        assert_eq!(
            failure_kind(nx_outcome_cluster_status(other, &mut status)),
            FailureKind::InvalidArgument
        );
        assert!(status.is_null());
        nx_outcome_free(other);

        succeeded(nx_outcome_cluster_status(outcome, &mut status));
        nx_outcome_free(outcome);
        assert!(nx_cluster_status_loaded_revision(status, &mut revision));
        assert_eq!(revision, u64::MAX);
        assert_eq!(nx_cluster_status_under_replicated_unit_count(status), 0);
        assert!(!nx_cluster_status_refused_graphs(
            status,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        ));
        nx_cluster_status_free(status);
    }
}
