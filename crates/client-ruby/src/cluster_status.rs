//! Ruby access to what a cluster status says of the node that answered it and the cluster
//! schedule.
//!
//! Layer: edges.
//! - **Owns.** The independently retained Ruby status, its refused graphs, and its
//!   under-replicated stateful units.
//! - **Depends on.** The shared host status and Magnus.
//! - **Must not know.** Command text, how a node loads its graphs, or how the scheduler places
//!   units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster statuses to Ruby")
)]

use magnus::{DataTypeFunctions, Error, RArray, RModule, Ruby, TypedData, method, prelude::*};
use meticulous::ResultExt as _;
use nervix_client_host as host;

use crate::enums;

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

    fn under_replicated_units(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .under_replicated_units()
                    .iter()
                    .cloned()
                    .map(|unit| UnderReplicatedUnit { unit }),
            )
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

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::UnderReplicatedUnit", free_immediately)]
struct UnderReplicatedUnit {
    unit: host::UnderReplicatedUnit,
}

impl UnderReplicatedUnit {
    fn domain(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.unit.domain())
    }

    fn entity_kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.unit.entity_kind())
    }

    fn entity(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.unit.entity())
    }

    fn unit_kind(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::InspectionUnitKind::code(self.unit.unit_kind())
        })
    }

    fn unit_index(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.unit.unit_index())
    }

    fn replicas(&self) -> Result<u32, Error> {
        crate::errors::guarded_value(None, || self.unit.replicas())
    }

    fn requested_replicas(&self) -> Result<u32, Error> {
        crate::errors::guarded_value(None, || self.unit.requested_replicas())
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
    status.define_method(
        "under_replicated_units",
        method!(ClusterStatus::under_replicated_units, 0),
    )?;
    status.define_method("json", method!(ClusterStatus::json, 0))?;
    let refused = crate::class(ruby, module, "RefusedGraphs")?;
    refused.define_method("revision", method!(RefusedGraphs::revision, 0))?;
    refused.define_method("domain", method!(RefusedGraphs::domain, 0))?;
    refused.define_method("reason", method!(RefusedGraphs::reason, 0))?;
    let under_replicated = crate::class(ruby, module, "UnderReplicatedUnit")?;
    under_replicated.define_method("domain", method!(UnderReplicatedUnit::domain, 0))?;
    under_replicated.define_method("entity_kind", method!(UnderReplicatedUnit::entity_kind, 0))?;
    under_replicated.define_method("entity", method!(UnderReplicatedUnit::entity, 0))?;
    under_replicated.define_method("unit_kind", method!(UnderReplicatedUnit::unit_kind, 0))?;
    under_replicated.define_method("unit_index", method!(UnderReplicatedUnit::unit_index, 0))?;
    under_replicated.define_method("replicas", method!(UnderReplicatedUnit::replicas, 0))?;
    under_replicated.define_method(
        "requested_replicas",
        method!(UnderReplicatedUnit::requested_replicas, 0),
    )?;
    Ok(())
}
