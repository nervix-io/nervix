//! The model sessions a node has loaded for its inferencers: one ONNX Runtime session of each
//! model for every working memory, which every branch on the node that runs the model runs.
//!
//! Layer: data plane.
//! Owns: which loaded session a branch runs, the load of a session on the thread its admitted job
//! runs on, and that session's count in the held memory of its domain.
//! Depends on: the shared loads, ONNX Runtime, the session options every Nervix session takes and
//! the count of what a session holds.
//! Must not know: branches, a branch's ports or runs, Models or how the counts are shown.
//!
//! The first branch on this node that needs a model loads its session, and every later branch that
//! runs the model, of any inferencer, runs the same session: ONNX Runtime runs one session for
//! several callers at once, each run with its own inputs, outputs and temporary tensors, so a
//! branch's runs stay its own. Sessions that keep different working memory are configured apart,
//! so each kind has a session of its own. A model belongs to a resource of one domain, and its
//! sessions count for that domain rather than for one of the inferencers that share them. A session
//! lives as long as a branch that runs it, and leaves the held memory with the last of them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "keeps the one loaded session of each model the node's branches run"
    )
)]

use std::path::Path;

use error_stack::ResultExt as _;
use nervix_execution::{Cancellation, HeldMemory};
use nervix_models::{InferencerWorkingMemory, ResourceId};
use nervix_primitives::sync::StdArc;
use ort::session::Session;

use super::{
    InferencerError, OnnxSessionOptions, onnx_environment,
    session_memory::{LoadMeasure, SessionMemory},
};
use crate::runtime::shared_loads::{Acquired, Loading, Shared, SharedLoads};

/// The model a session runs: one file of one pinned resource version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ModelIdentity {
    pub(crate) resource: ResourceId,
    pub(crate) file: String,
}

/// What one loaded session serves: the model it runs and the working memory it keeps. Every
/// branch of the same key on a node runs the same session.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct SessionKey {
    model: ModelIdentity,
    working_memory: InferencerWorkingMemory,
}

impl SessionKey {
    pub(in crate::runtime) fn new(
        model: ModelIdentity,
        working_memory: InferencerWorkingMemory,
    ) -> Self {
        Self {
            model,
            working_memory,
        }
    }
}

/// The one session of a model this node keeps for every branch that runs it, and the count of
/// what it holds.
pub(in crate::runtime) struct LoadedModel {
    session: Session,
    memory: SessionMemory,
}

/// The one loaded session of a model, shared by the branches that run it.
pub(in crate::runtime) type SharedModel = Shared<SessionKey, LoadedModel>;

impl LoadedModel {
    /// Loads the session of the model at `path` on the calling thread, keeping `working_memory`,
    /// with the options [`OnnxSessionOptions`] sets on every session, and counts what the load left
    /// on the `sessions` line of `held`.
    pub(super) fn load(
        path: &Path,
        working_memory: InferencerWorkingMemory,
        held: &HeldMemory,
        cancellation: &Cancellation,
    ) -> error_stack::Result<Self, InferencerError> {
        cancellation
            .check()
            .change_context(InferencerError::Cancelled)?;
        let environment = onnx_environment().change_context(InferencerError::InitializeSession)?;
        let measure = LoadMeasure::begin(working_memory);
        let session = Self::commit(path, environment, working_memory)?;
        let memory = measure.end(&session, held);
        Ok(Self { session, memory })
    }

    /// Builds the session from the file; the builder is gone before the load's measure ends.
    fn commit(
        path: &Path,
        environment: &ort::environment::Environment,
        working_memory: InferencerWorkingMemory,
    ) -> error_stack::Result<Session, InferencerError> {
        let mut builder = OnnxSessionOptions::inference(environment, working_memory)
            .change_context(InferencerError::InitializeSession)?;
        builder
            .commit_from_file(path)
            .change_context_lazy(|| InferencerError::LoadModel {
                path: path.to_path_buf(),
            })
    }

    pub(super) fn session(&self) -> &Session {
        &self.session
    }

    pub(super) fn memory(&self) -> &SessionMemory {
        &self.memory
    }
}

/// The sessions this node has loaded, at most one of each key, and where a session loaded through
/// this handle counts.
#[derive(Clone)]
pub(crate) struct LoadedModels {
    loads: SharedLoads<SessionKey, LoadedModel>,
    held: HeldMemory,
}

impl LoadedModels {
    /// No session loaded yet, counting the sessions it loads in `held`.
    pub(crate) fn new(held: &HeldMemory) -> Self {
        Self {
            loads: SharedLoads::default(),
            held: held.clone(),
        }
    }

    /// The same sessions, counting the ones it loads in `held`.
    pub(in crate::runtime) fn counting_in(&self, held: &HeldMemory) -> Self {
        Self {
            loads: self.loads.clone(),
            held: held.clone(),
        }
    }

    /// The session `key` names, or the duty to load it. Waits while another branch's load of it
    /// runs.
    pub(super) async fn acquire(&self, key: &SessionKey) -> Acquired<SessionKey, LoadedModel> {
        self.loads.acquire(key).await
    }

    /// Where a loaded session counts.
    pub(super) fn held(&self) -> &HeldMemory {
        &self.held
    }

    /// Publishes the session a load left as the node's session of its key.
    pub(super) fn complete(
        &self,
        loading: Loading<SessionKey, LoadedModel>,
        model: LoadedModel,
    ) -> StdArc<SharedModel> {
        loading.complete(model)
    }
}
