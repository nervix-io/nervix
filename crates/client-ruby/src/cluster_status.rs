//! Ruby access to what a cluster status says of the node that answered it.
//!
//! Layer: edges.
//! - **Owns.** The independently retained Ruby status and the refused graphs it names.
//! - **Depends on.** The shared host status and Magnus.
//! - **Must not know.** Command text, or how a node loads its graphs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster statuses to Ruby")
)]

use magnus::{DataTypeFunctions, Error, RModule, Ruby, TypedData, method, prelude::*};
use nervix_client_host as host;

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::ClusterStatus", free_immediately)]
pub(crate) struct ClusterStatus {
    owner: host::ClusterStatus,
}

impl ClusterStatus {
    pub(crate) fn new(owner: host::ClusterStatus) -> Self {
        Self { owner }
    }

    fn node(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.node())
    }

    fn loaded_revision(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.loaded_revision())
    }

    fn refused(&self) -> Result<Option<RefusedGraphs>, Error> {
        crate::errors::guarded_value(None, || {
            let refused = self.owner.refused_graphs()?;
            Some(RefusedGraphs {
                revision: refused.revision,
                domain: refused.domain.to_string(),
                reason: refused.reason.clone(),
            })
        })
    }

    fn json(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.json())
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::RefusedGraphs", free_immediately)]
struct RefusedGraphs {
    revision: u64,
    domain: String,
    reason: String,
}

impl RefusedGraphs {
    fn revision(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.revision)
    }

    fn domain(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.domain.as_str())
    }

    fn reason(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.reason.as_str())
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    let status = crate::class(ruby, module, "ClusterStatus")?;
    status.define_method("node", method!(ClusterStatus::node, 0))?;
    status.define_method(
        "loaded_revision",
        method!(ClusterStatus::loaded_revision, 0),
    )?;
    status.define_method("refused", method!(ClusterStatus::refused, 0))?;
    status.define_method("json", method!(ClusterStatus::json, 0))?;
    let refused = crate::class(ruby, module, "RefusedGraphs")?;
    refused.define_method("revision", method!(RefusedGraphs::revision, 0))?;
    refused.define_method("domain", method!(RefusedGraphs::domain, 0))?;
    refused.define_method("reason", method!(RefusedGraphs::reason, 0))?;
    Ok(())
}
