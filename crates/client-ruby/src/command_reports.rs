//! Ruby access to the independently retained reports of a command.
//!
//! Layer: edges.
//! - **Owns.** Read-only Ruby views of what dropping entities discarded, and of how a stop ended
//!   and what it cut. The module below this one owns the views of a sync report.
//! - **Depends on.** The shared host reports and Magnus.
//! - **Must not know.** Command text, or how a report was collected.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects command reports to Ruby")
)]

mod sync_report;

use magnus::{
    DataTypeFunctions, Error, RArray, RHash, RModule, Ruby, TypedData, method, prelude::*,
};
use meticulous::ResultExt as _;
use nervix_client_host as host;
pub(crate) use sync_report::SyncReport;

use crate::enums;

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::DropReport", free_immediately)]
pub(crate) struct DropReport {
    owner: host::DropReport,
}

impl DropReport {
    pub(crate) fn new(owner: host::DropReport) -> Self {
        Self { owner }
    }

    fn entities(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(self.owner.entities().iter().map(|entity| DroppedEntity {
                entity: entity.clone(),
            }))
        })
    }

    fn unreported(&self) -> Result<Vec<String>, Error> {
        crate::errors::guarded_value(None, || {
            self.owner
                .unreported()
                .iter()
                .map(|node| node.to_string())
                .collect()
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::DroppedEntity", free_immediately)]
struct DroppedEntity {
    entity: host::DroppedEntity,
}

impl DroppedEntity {
    fn kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.entity.kind())
    }

    fn name(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.entity.name())
    }

    fn discarded(&self) -> Result<RHash, Error> {
        crate::errors::guarded(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            let discarded = ruby.hash_new();
            for work in self.entity.discarded() {
                discarded.aset(enums::DiscardedWorkKind::code(work.kind), work.items)?;
            }
            Ok(discarded)
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::StopReport", free_immediately)]
pub(crate) struct StopReport {
    owner: host::StopReport,
}

impl StopReport {
    pub(crate) fn new(owner: host::StopReport) -> Self {
        Self { owner }
    }

    fn domain(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.domain())
    }

    fn ending(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::StopEnding::code(self.owner.ending()))
    }

    fn enforcing_request(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || {
            self.owner
                .enforcing_request()
                .map(|reference| reference.as_str())
        })
    }

    fn nodes(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .nodes()
                    .iter()
                    .map(|node| StopNode { node: node.clone() }),
            )
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::StopNode", free_immediately)]
struct StopNode {
    node: host::StopNode,
}

impl StopNode {
    fn node(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.node.node())
    }

    fn cuts(&self) -> Result<Option<RArray>, Error> {
        crate::errors::guarded_value(None, || {
            let cuts = self.node.cuts()?;
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            Some(ruby.ary_from_iter(cuts.iter().map(|cut| StopCut { cut: cut.clone() })))
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::StopCut", free_immediately)]
struct StopCut {
    cut: host::StopCut,
}

impl StopCut {
    fn entity_kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.cut.entity_kind())
    }

    fn entity(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.cut.entity())
    }

    fn kind(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::StopCutKind::code(self.cut.kind))
    }

    fn reason(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::StopCutReason::code(self.cut.reason))
    }

    fn items(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.cut.items)
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    let drop_report = crate::class(ruby, module, "DropReport")?;
    drop_report.define_method("entities", method!(DropReport::entities, 0))?;
    drop_report.define_method("unreported", method!(DropReport::unreported, 0))?;
    let dropped = crate::class(ruby, module, "DroppedEntity")?;
    dropped.define_method("kind", method!(DroppedEntity::kind, 0))?;
    dropped.define_method("name", method!(DroppedEntity::name, 0))?;
    dropped.define_method("discarded", method!(DroppedEntity::discarded, 0))?;
    let stop_report = crate::class(ruby, module, "StopReport")?;
    stop_report.define_method("domain", method!(StopReport::domain, 0))?;
    stop_report.define_method("ending", method!(StopReport::ending, 0))?;
    stop_report.define_method(
        "enforcing_request",
        method!(StopReport::enforcing_request, 0),
    )?;
    stop_report.define_method("nodes", method!(StopReport::nodes, 0))?;
    let node = crate::class(ruby, module, "StopNode")?;
    node.define_method("node", method!(StopNode::node, 0))?;
    node.define_method("cuts", method!(StopNode::cuts, 0))?;
    let cut = crate::class(ruby, module, "StopCut")?;
    cut.define_method("entity_kind", method!(StopCut::entity_kind, 0))?;
    cut.define_method("entity", method!(StopCut::entity, 0))?;
    cut.define_method("kind", method!(StopCut::kind, 0))?;
    cut.define_method("reason", method!(StopCut::reason, 0))?;
    cut.define_method("items", method!(StopCut::items, 0))?;
    sync_report::register(ruby, module)
}
