//! Native access to an independently retained entity metadata view.
//!
//! Layer: edges.
//! - **Owns.** Typed host metadata getters and independent value ownership.
//! - **Depends on.** The shared host snapshot and the host binding library.
//! - **Must not know.** Display parsing, registry storage or execution behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns native metadata views")
)]

use std::collections::BTreeMap;

use nervix_client_host as host;
use pyo3::{prelude::*, types::PyBytes};

use crate::enums::EntityLabelViewKind;

#[pyclass(frozen, module = "nervix_client", weakref)]
pub(crate) struct EntityLabelsInspection {
    owner: host::EntityLabelsInspection,
}
impl EntityLabelsInspection {
    pub(crate) fn new(owner: host::EntityLabelsInspection) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl EntityLabelsInspection {
    #[getter]
    fn domain(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.domain())
    }
    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.entity_kind())
    }
    #[getter]
    fn entity_name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.entity_name())
    }
    #[getter]
    fn revision(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.revision())
    }
    #[getter]
    fn transaction_id(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.transaction_id())
    }
    #[getter]
    fn position(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.position())
    }
    #[getter]
    fn policy_revision(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.owner.policy_revision())
    }
    #[getter]
    fn max_count(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.owner.max_count())
    }
    #[getter]
    fn max_key_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.owner.max_key_bytes())
    }
    #[getter]
    fn max_value_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.owner.max_value_bytes())
    }
    #[getter]
    fn max_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.owner.max_bytes())
    }
    #[getter]
    fn labels(&self) -> PyResult<BTreeMap<String, String>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .labels()
                .iter()
                .map(|(key, value)| (key.as_str().to_owned(), value.to_owned()))
                .collect()
        })
    }
    #[getter]
    fn view(&self) -> PyResult<EntityLabelViewKind> {
        crate::errors::guarded_value(None, || self.owner.view().into())
    }
    #[getter]
    fn planning_basis<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .planning_basis()
                .map(|bytes| PyBytes::new(py, bytes))
        })
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<EntityLabelsInspection>()
}
