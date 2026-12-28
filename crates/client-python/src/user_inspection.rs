//! Python access to an independently retained typed cluster user inspection.
//!
//! Layer: edges.
//! - **Owns.** Typed Python inspection classes (`UserInspection`, `UserDirectoryEntry`) and
//!   independent value ownership.
//! - **Depends on.** The shared host user inspection and PyO3.
//! - **Must not know.** Command display text, password credentials or storage internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster user inspections to Python")
)]

use std::collections::BTreeMap;

use nervix_client_host as host;
use pyo3::prelude::*;

use crate::enums::{UserAccessStatus, UserInspectionKind, UserInspectionRefusal};

#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct UserDirectoryEntry {
    name: String,
    status: UserAccessStatus,
}

#[pymethods]
impl UserDirectoryEntry {
    #[getter]
    fn name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.name.as_str())
    }

    #[getter]
    fn status(&self) -> PyResult<UserAccessStatus> {
        crate::errors::guarded_value(None, || self.status)
    }
}

#[pyclass(frozen, module = "nervix_client", weakref)]
pub(crate) struct UserInspection {
    owner: host::UserInspection,
}

impl UserInspection {
    pub(crate) fn new(owner: host::UserInspection) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl UserInspection {
    #[getter]
    fn kind(&self) -> PyResult<UserInspectionKind> {
        crate::errors::guarded_value(None, || self.owner.kind().into())
    }

    #[getter]
    fn json(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.json())
    }

    #[getter]
    fn revision(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.revision())
    }

    #[getter]
    fn current_user(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.current_user())
    }

    #[getter]
    fn name(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.name())
    }

    #[getter]
    fn status(&self) -> PyResult<Option<UserAccessStatus>> {
        crate::errors::guarded_value(None, || self.owner.status().map(Into::into))
    }

    #[getter]
    fn declaration(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.declaration())
    }

    #[getter]
    fn next_after(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.next_after())
    }

    #[getter]
    fn users(&self) -> PyResult<Vec<UserDirectoryEntry>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .users()
                .iter()
                .map(|entry| UserDirectoryEntry {
                    name: entry.name.as_str().to_owned(),
                    status: host::UserAccessStatus::from(entry.status).into(),
                })
                .collect()
        })
    }

    #[getter]
    fn labels(&self) -> PyResult<Option<BTreeMap<String, String>>> {
        crate::errors::guarded_value(None, || {
            self.owner.labels().map(|labels| {
                labels
                    .iter()
                    .map(|(key, value)| (key.as_str().to_owned(), value.to_owned()))
                    .collect()
            })
        })
    }

    #[getter]
    fn policy_revision(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.policy_revision())
    }

    #[getter]
    fn max_count(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.count))
    }

    #[getter]
    fn max_key_bytes(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.key_bytes))
    }

    #[getter]
    fn max_value_bytes(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.value_bytes))
    }

    #[getter]
    fn max_bytes(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.bytes))
    }

    #[getter]
    fn refusal(&self) -> PyResult<Option<UserInspectionRefusal>> {
        crate::errors::guarded_value(None, || self.owner.refusal().map(Into::into))
    }

    #[getter]
    fn refusal_detail(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.refusal_detail())
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<UserDirectoryEntry>()?;
    module.add_class::<UserInspection>()
}
