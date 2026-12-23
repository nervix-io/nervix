//! Python access to the independently retained reports of a command.
//!
//! Layer: edges.
//! - **Owns.** Read-only Python views of what dropping entities discarded, and of how a stop ended
//!   and what it cut.
//! - **Depends on.** The shared host reports and PyO3.
//! - **Must not know.** Command text, or how a report was collected.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects command reports to Python")
)]

use nervix_client_host as host;
use pyo3::{prelude::*, types::PyDict};

use crate::enums::{DiscardedWorkKind, StopCutKind, StopCutReason, StopEnding};

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<DropReport>()?;
    module.add_class::<DroppedEntity>()?;
    module.add_class::<StopReport>()?;
    module.add_class::<StopNode>()?;
    module.add_class::<StopCut>()
}

/// What the nodes discarded for the entities a command dropped.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct DropReport {
    owner: host::DropReport,
}

impl DropReport {
    pub(crate) fn new(owner: host::DropReport) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl DropReport {
    #[getter]
    fn entities(&self) -> PyResult<Vec<DroppedEntity>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .entities()
                .iter()
                .map(|entity| DroppedEntity {
                    entity: entity.clone(),
                })
                .collect()
        })
    }

    #[getter]
    fn unreported(&self) -> PyResult<Vec<&str>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .unreported()
                .iter()
                .map(|node| node.as_str())
                .collect()
        })
    }
}

/// One dropped entity and what was discarded for it, by kind of work.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct DroppedEntity {
    entity: host::DroppedEntity,
}

#[pymethods]
impl DroppedEntity {
    #[getter]
    fn kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.entity.kind())
    }

    #[getter]
    fn name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.entity.name())
    }

    #[getter]
    fn discarded<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        crate::errors::guarded(None, || {
            let discarded = PyDict::new(py);
            for work in self.entity.discarded() {
                discarded.set_item(DiscardedWorkKind::from(work.kind), work.items)?;
            }
            Ok(discarded)
        })
    }
}

/// How a stop ended and what its teardown cut.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct StopReport {
    owner: host::StopReport,
}

impl StopReport {
    pub(crate) fn new(owner: host::StopReport) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl StopReport {
    #[getter]
    fn domain(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.domain())
    }

    #[getter]
    fn ending(&self) -> PyResult<StopEnding> {
        crate::errors::guarded_value(None, || self.owner.ending().into())
    }

    #[getter]
    fn enforcing_request(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .enforcing_request()
                .map(|reference| reference.as_str())
        })
    }

    #[getter]
    fn nodes(&self) -> PyResult<Vec<StopNode>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .nodes()
                .iter()
                .map(|node| StopNode { node: node.clone() })
                .collect()
        })
    }
}

/// What one node's teardown cut, or `None` cuts when that is not known.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct StopNode {
    node: host::StopNode,
}

#[pymethods]
impl StopNode {
    #[getter]
    fn node(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.node.node())
    }

    #[getter]
    fn cuts(&self) -> PyResult<Option<Vec<StopCut>>> {
        crate::errors::guarded_value(None, || {
            let cuts = self.node.cuts()?;
            Some(
                cuts.iter()
                    .map(|cut| StopCut { cut: cut.clone() })
                    .collect(),
            )
        })
    }
}

/// One cut of one entity's work on one node.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct StopCut {
    cut: host::StopCut,
}

#[pymethods]
impl StopCut {
    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.cut.entity_kind())
    }

    #[getter]
    fn entity(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.cut.entity())
    }

    #[getter]
    fn kind(&self) -> PyResult<StopCutKind> {
        crate::errors::guarded_value(None, || self.cut.kind.into())
    }

    #[getter]
    fn reason(&self) -> PyResult<StopCutReason> {
        crate::errors::guarded_value(None, || self.cut.reason.into())
    }

    #[getter]
    fn items(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.cut.items)
    }
}
