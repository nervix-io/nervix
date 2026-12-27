//! Python access to what a cluster status says of the node that answered it and the cluster
//! schedule.
//!
//! Layer: edges.
//! - **Owns.** The independently retained Python status, its refused graphs, and its
//!   under-replicated stateful units.
//! - **Depends on.** The shared host status and PyO3.
//! - **Must not know.** Command text, how a node loads its graphs, or how the scheduler places
//!   units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster statuses to Python")
)]

use nervix_client_host as host;
use pyo3::prelude::*;

use crate::enums::InspectionUnitKind;

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<ClusterStatus>()?;
    module.add_class::<RefusedGraphs>()?;
    module.add_class::<UnderReplicatedUnit>()
}

/// What a cluster status says of the node that answered it and the cluster schedule.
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

    /// Every scheduled stateful unit that currently has fewer assigned replicas than the cluster
    /// asks for, in domain, entity, and unit order.
    #[getter]
    fn under_replicated_units(&self) -> PyResult<Vec<UnderReplicatedUnit>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .under_replicated_units()
                .iter()
                .cloned()
                .map(|unit| UnderReplicatedUnit { unit })
                .collect()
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

/// One scheduled stateful unit that currently has fewer assigned replicas than the cluster asks
/// for.
#[pyclass(frozen, module = "nervix_client")]
struct UnderReplicatedUnit {
    unit: host::UnderReplicatedUnit,
}

#[pymethods]
impl UnderReplicatedUnit {
    #[getter]
    fn domain(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.unit.domain())
    }

    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.unit.entity_kind())
    }

    #[getter]
    fn entity(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.unit.entity())
    }

    #[getter]
    fn unit_kind(&self) -> PyResult<InspectionUnitKind> {
        crate::errors::guarded_value(None, || self.unit.unit_kind().into())
    }

    #[getter]
    fn unit_index(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.unit.unit_index())
    }

    #[getter]
    fn replicas(&self) -> PyResult<u32> {
        crate::errors::guarded_value(None, || self.unit.replicas())
    }

    #[getter]
    fn requested_replicas(&self) -> PyResult<u32> {
        crate::errors::guarded_value(None, || self.unit.requested_replicas())
    }
}
