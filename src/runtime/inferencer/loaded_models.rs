//! The models a node has loaded for its inferencers, each once for every session that runs it.
//!
//! Layer: data plane.
//! Owns: which model a session runs, the one copy this node keeps of each model's weights and of
//! the packed copies ONNX Runtime makes of them, that copy's count in the node's held memory, and
//! the ONNX schema the weights are read by.
//! Depends on: the shared loads, the weights reader, ONNX Runtime's prepacked-weights container and
//! the node's held memory.
//! Must not know: branches, a session's ports or runs, Models or how the counts are shown.
//!
//! Every inference session of a model on this node is built on the same copy: the first session's
//! load reads the model's weights and packs what ONNX Runtime packs, and every later session is
//! given them in place of copies of its own. Each session still has its own graph, kernels and
//! working memory, so a branch's runs stay its own. The copy lives as long as a session that runs
//! the model, and leaves the node's held memory with the last of them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "keeps the one loaded copy of each model the node's sessions run"
    )
)]

use nervix_execution::{HeldBytes, HeldLine, HeldMemory};
use nervix_models::{HeldMemoryHolder, ResourceId};
use nervix_primitives::sync::{StdArc, blocking::OnceLock};
use ort::session::builder::PrepackedWeights;

use super::model_weights::{ModelWeights, OnnxSchema};
use crate::runtime::shared_loads::{Acquired, Loading, Shared, SharedLoads};

/// The model a session runs: one file of one pinned resource version. Every session of the same
/// identity on a node runs the same copy.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ModelIdentity {
    pub(crate) resource: ResourceId,
    pub(crate) file: String,
}

/// What a node keeps of one model for every session that runs it.
pub(in crate::runtime) struct LoadedModel {
    weights: ModelWeights,
    prepacked: PrepackedWeights,
    /// What the copy holds, on the node's line for models.
    held: HeldBytes,
}

/// The one copy of a model, shared by the sessions that run it.
pub(in crate::runtime) type SharedModel = Shared<ModelIdentity, LoadedModel>;

/// What the first session's load of a model read and packed, and what that load left allocated.
pub(super) struct ModelParts {
    pub(super) weights: ModelWeights,
    pub(super) prepacked: PrepackedWeights,
    pub(super) bytes: u64,
}

impl LoadedModel {
    pub(super) fn weights(&self) -> &ModelWeights {
        &self.weights
    }

    pub(super) fn prepacked(&self) -> &PrepackedWeights {
        &self.prepacked
    }

    /// What the copy holds: the model's weights, the packed copies and the graph and kernels of
    /// the session whose load read them.
    pub(in crate::runtime) fn bytes(&self) -> u64 {
        self.held.bytes()
    }
}

/// The models this node has loaded, at most one copy of each.
#[derive(Clone)]
pub(crate) struct LoadedModels {
    loads: SharedLoads<ModelIdentity, LoadedModel>,
    /// Compiled by the first load that reads a model's weights.
    schema: StdArc<OnceLock<OnnxSchema>>,
    models: HeldLine,
}

impl LoadedModels {
    /// No model loaded yet, counting the copies it loads on the line for models of `held`.
    pub(crate) fn new(held: &HeldMemory) -> Self {
        Self {
            loads: SharedLoads::default(),
            schema: StdArc::new(OnceLock::new()),
            models: held.line(HeldMemoryHolder::Models),
        }
    }

    /// The copy of the model `identity` names, or the duty to load it. Waits while another
    /// session's load of it runs.
    pub(super) async fn acquire(
        &self,
        identity: &ModelIdentity,
    ) -> Acquired<ModelIdentity, LoadedModel> {
        self.loads.acquire(identity).await
    }

    /// The schema a model's weights are read by, which the loading thread compiles once.
    pub(super) fn schema(&self) -> StdArc<OnceLock<OnnxSchema>> {
        StdArc::clone(&self.schema)
    }

    /// Publishes what the first session's load of a model left as the node's copy of it.
    pub(super) fn complete(
        &self,
        loading: Loading<ModelIdentity, LoadedModel>,
        parts: ModelParts,
    ) -> StdArc<SharedModel> {
        let ModelParts {
            weights,
            prepacked,
            bytes,
        } = parts;
        loading.complete(LoadedModel {
            weights,
            prepacked,
            held: self.models.hold(bytes),
        })
    }
}
