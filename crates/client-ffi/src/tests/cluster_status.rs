//! Retained cluster statuses through the exported C ABI.

use nervix_models::{ClusterNodeName, DomainName, NodeGraphs, RefusedGraphs};

use super::*;
use crate::{
    ClusterStatus, nx_cluster_status_free, nx_cluster_status_json,
    nx_cluster_status_loaded_revision, nx_cluster_status_node, nx_cluster_status_refused_graphs,
    nx_outcome_cluster_status,
};

/// A completed command, with the status of `node-3` that says `graphs`, or with none.
fn answered(graphs: Option<NodeGraphs>) -> *mut Outcome {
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
fn a_status_names_the_refused_graphs_after_its_outcome_is_freed() {
    let outcome = answered(Some(NodeGraphs {
        loaded_revision: None,
        refused: Some(RefusedGraphs {
            revision: u64::MAX,
            domain: name::<DomainName>("orders"),
            reason: "relay 'paid' names no schema".to_string(),
        }),
    }));
    let mut status: *mut ClusterStatus = ptr::null_mut();
    let mut revision = 7;
    let mut data = ptr::null();
    let mut len = 0;
    let mut reason = ptr::null();
    let mut reason_len = 0;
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
        nx_cluster_status_json(status, &mut data, &mut len);
        assert_eq!(
            borrowed(data, len),
            concat!(
                r#"{"node":"node-3","graphs":{"loaded_revision":null,"refused":"#,
                r#"{"revision":18446744073709551615,"domain":"orders","#,
                r#""reason":"relay 'paid' names no schema"}}}"#,
            )
            .as_bytes()
        );
        nx_cluster_status_free(status);
        nx_cluster_status_free(ptr::null_mut());
    }
}

#[test]
fn a_status_names_the_loaded_revision_and_another_command_has_none() {
    let outcome = answered(Some(NodeGraphs {
        loaded_revision: Some(u64::MAX),
        refused: None,
    }));
    let other = answered(None);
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
