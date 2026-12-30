//! Python access to the independently retained warnings about the memory a change is planned to
//! need.
//!
//! Layer: edges.
//! - **Owns.** Read-only Python views of the servers that lack the room, of the graph nodes they get
//!   and of the inputs and parametrizers a change is warned about.
//! - **Depends on.** The shared host view and PyO3.
//! - **Must not know.** Command text, or how a figure is calculated.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects memory warnings to Python")
)]

use nervix_client_host as host;
use pyo3::prelude::*;

use crate::enums::{MemoryRoomBound, PlanBasis};

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<MemoryWarnings>()?;
    module.add_class::<ServerShortfall>()?;
    module.add_class::<MemoryRoom>()?;
    module.add_class::<NodeShortfall>()?;
    module.add_class::<AwaitingMemory>()?;
    module.add_class::<CrowdedParametrizer>()?;
    module.add_class::<PlannedMemory>()
}

/// What a change is warned about. No warning refuses the change.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct MemoryWarnings {
    owner: host::MemoryWarnings,
}

impl MemoryWarnings {
    pub(crate) fn new(owner: host::MemoryWarnings) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl MemoryWarnings {
    #[getter]
    fn shortfalls(&self) -> PyResult<Vec<ServerShortfall>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .shortfalls()
                .iter()
                .map(|shortfall| ServerShortfall {
                    shortfall: shortfall.clone(),
                })
                .collect()
        })
    }

    #[getter]
    fn awaiting(&self) -> PyResult<Vec<AwaitingMemory>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .awaiting()
                .iter()
                .map(|awaiting| AwaitingMemory {
                    awaiting: awaiting.clone(),
                })
                .collect()
        })
    }

    #[getter]
    fn crowded(&self) -> PyResult<Vec<CrowdedParametrizer>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .crowded()
                .iter()
                .cloned()
                .map(CrowdedParametrizer::new)
                .collect()
        })
    }
}

/// A server that lacks the room for what the change adds to it.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct ServerShortfall {
    shortfall: host::ServerShortfall,
}

#[pymethods]
impl ServerShortfall {
    #[getter]
    fn server(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.shortfall.server())
    }

    #[getter]
    fn room(&self) -> PyResult<MemoryRoom> {
        crate::errors::guarded_value(None, || MemoryRoom::new(self.shortfall.room().clone()))
    }

    #[getter]
    fn planned(&self) -> PyResult<PlannedMemory> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.shortfall.planned()))
    }

    #[getter]
    fn short_by(&self) -> PyResult<PlannedMemory> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.shortfall.short_by()))
    }

    #[getter]
    fn nodes(&self) -> PyResult<Vec<NodeShortfall>> {
        crate::errors::guarded_value(None, || {
            self.shortfall
                .nodes()
                .iter()
                .map(|node| NodeShortfall { node: node.clone() })
                .collect()
        })
    }
}

/// The room a server had for more memory when it was read.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct MemoryRoom {
    room: host::MemoryRoom,
}

impl MemoryRoom {
    pub(crate) fn new(room: host::MemoryRoom) -> Self {
        Self { room }
    }
}

#[pymethods]
impl MemoryRoom {
    #[getter]
    fn bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.room.bytes())
    }

    #[getter]
    fn bound(&self) -> PyResult<MemoryRoomBound> {
        crate::errors::guarded_value(None, || self.room.bound().into())
    }

    /// The path of the control group that bounds the room, or `None` for every other bound.
    #[getter]
    fn control_group(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.room.control_group())
    }

    /// Whether the server read every figure its room depends on.
    #[getter]
    fn complete(&self) -> PyResult<bool> {
        crate::errors::guarded_value(None, || self.room.is_complete())
    }
}

/// A graph node the change adds to a server that lacks the room.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct NodeShortfall {
    node: host::NodeShortfall,
}

#[pymethods]
impl NodeShortfall {
    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.node.entity_kind())
    }

    #[getter]
    fn entity(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.node.entity())
    }

    #[getter]
    fn units(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.node.units())
    }

    #[getter]
    fn planned(&self) -> PyResult<PlannedMemory> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.node.planned()))
    }

    #[getter]
    fn basis(&self) -> PyResult<PlanBasis> {
        crate::errors::guarded_value(None, || self.node.basis().into())
    }

    /// Another server that has the room and that the placement rules allow, or `None`.
    #[getter]
    fn elsewhere(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.node.elsewhere())
    }
}

/// A graph node that is planned before its input has reported how many partitions it has.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct AwaitingMemory {
    awaiting: host::AwaitingMemory,
}

#[pymethods]
impl AwaitingMemory {
    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.awaiting.entity_kind())
    }

    #[getter]
    fn entity(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.awaiting.entity())
    }

    #[getter]
    fn planned(&self) -> PyResult<PlannedMemory> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.awaiting.planned()))
    }

    #[getter]
    fn basis(&self) -> PyResult<PlanBasis> {
        crate::errors::guarded_value(None, || self.awaiting.basis().into())
    }
}

/// A parametrizer whose input has more partitions than `MAX BRANCHES`.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct CrowdedParametrizer {
    crowded: host::CrowdedParametrizer,
}

impl CrowdedParametrizer {
    pub(crate) fn new(crowded: host::CrowdedParametrizer) -> Self {
        Self { crowded }
    }
}

#[pymethods]
impl CrowdedParametrizer {
    #[getter]
    fn parametrizer(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.crowded.parametrizer())
    }

    #[getter]
    fn partitions(&self) -> PyResult<u32> {
        crate::errors::guarded_value(None, || self.crowded.partitions())
    }

    #[getter]
    fn max_branches(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.crowded.max_branches())
    }
}

/// An amount of memory a graph is planned to need, only a lower bound when `at_least` is true.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct PlannedMemory {
    planned: host::PlannedMemory,
}

impl PlannedMemory {
    pub(crate) fn new(planned: host::PlannedMemory) -> Self {
        Self { planned }
    }
}

#[pymethods]
impl PlannedMemory {
    #[getter]
    fn bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.planned.bytes())
    }

    #[getter]
    fn at_least(&self) -> PyResult<bool> {
        crate::errors::guarded_value(None, || self.planned.at_least())
    }
}
