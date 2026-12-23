//! Python access to what a cluster status says of the node that answered it.
//!
//! Layer: edges.
//! - **Owns.** The independently retained Python status and the refused graphs it names.
//! - **Depends on.** The shared host status and PyO3.
//! - **Must not know.** Command text, or how a node loads its graphs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster statuses to Python")
)]

use nervix_client_host as host;
use pyo3::prelude::*;

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<ClusterStatus>()?;
    module.add_class::<RefusedGraphs>()
}

/// What a cluster status says of the node that answered it.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct ClusterStatus {
    owner: host::ClusterStatus,
}

impl ClusterStatus {
    pub(crate) fn new(owner: host::ClusterStatus) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl ClusterStatus {
    /// The node that answered.
    #[getter]
    fn node(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.node())
    }

    /// The runtime revision whose graphs the node loaded last, or `None` while it has loaded none
    /// since it started and runs no graph.
    #[getter]
    fn loaded_revision(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.loaded_revision())
    }

    /// The newest revision whose graphs the node could not load, or `None`.
    #[getter]
    fn refused(&self) -> PyResult<Option<RefusedGraphs>> {
        crate::errors::guarded_value(None, || {
            let refused = self.owner.refused_graphs()?.clone();
            Some(RefusedGraphs { refused })
        })
    }

    #[getter]
    fn json(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.json())
    }
}

/// A committed revision whose graphs a node could not load.
#[pyclass(frozen, module = "nervix_client")]
struct RefusedGraphs {
    refused: nervix_client_core::RefusedGraphs,
}

#[pymethods]
impl RefusedGraphs {
    /// The runtime revision.
    #[getter]
    fn revision(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.refused.revision)
    }

    /// The domain that does not build on the node.
    #[getter]
    fn domain(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.refused.domain.as_str())
    }

    /// Why it does not, as the node describes it.
    #[getter]
    fn reason(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.refused.reason.as_str())
    }
}
