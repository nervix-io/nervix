//! Layer: vocabulary.
//! Owns: typed inference state and session counts and observed revision summaries.
//! Depends on: node identities and serialization.
//! Must not know: tensor values, state owners, collection or transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "names observed inference state facts")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::ClusterNodeName;

/// Progress observed by an execution owner for one currently assigned replica.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerReplicaProgress {
    pub node: ClusterNodeName,
    /// A maximum over branch-local revisions, not a common checkpoint. Zero is a known baseline.
    pub replicated_revision: Option<u64>,
}

/// Counts from current immutable tensor publications and loaded model sessions, without inspecting
/// tensor or key values.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerStateSummary {
    pub branches: u64,
    pub state_bytes: u64,
    /// Loaded model sessions the unit's branches run, each once: a node loads one session of a
    /// model for every branch that runs it, of any unit or inferencer.
    pub sessions: u64,
    /// Native memory those sessions hold: the model, its graph and kernels and, for a session that
    /// keeps its working memory, its pool, with the state tensors its runs returned. A session
    /// that other units or inferencers run too counts in each of their summaries.
    pub session_bytes: u64,
    /// Working memory of the unit's model runs in progress.
    pub run_bytes: u64,
    /// Maximum branch-local revision observed at this stage; absent when there was no state.
    pub published_revision: Option<u64>,
    pub persisted_revision: Option<u64>,
    /// In the schedule's replica order, including a replica that has not reported progress.
    pub replicas: Vec<InferencerReplicaProgress>,
}
