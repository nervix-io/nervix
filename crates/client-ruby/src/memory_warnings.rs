//! Ruby access to the independently retained warnings about the memory a change is planned to need.
//!
//! Layer: edges.
//! - **Owns.** Read-only Ruby views of the servers that lack the room, of the graph nodes they get
//!   and of the inputs and parametrizers a change is warned about.
//! - **Depends on.** The shared host view and Magnus.
//! - **Must not know.** Command text, or how a figure is calculated.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects memory warnings to Ruby")
)]

use magnus::{DataTypeFunctions, Error, RArray, RModule, Ruby, TypedData, method, prelude::*};
use meticulous::ResultExt as _;
use nervix_client_host as host;

use crate::enums;

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::MemoryWarnings", free_immediately)]
pub(crate) struct MemoryWarnings {
    owner: host::MemoryWarnings,
}

impl MemoryWarnings {
    pub(crate) fn new(owner: host::MemoryWarnings) -> Self {
        Self { owner }
    }

    fn shortfalls(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .shortfalls()
                    .iter()
                    .map(|shortfall| ServerShortfall {
                        shortfall: shortfall.clone(),
                    }),
            )
        })
    }

    fn awaiting(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(self.owner.awaiting().iter().map(|awaiting| AwaitingMemory {
                awaiting: awaiting.clone(),
            }))
        })
    }

    fn crowded(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .crowded()
                    .iter()
                    .cloned()
                    .map(CrowdedParametrizer::new),
            )
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::ServerShortfall", free_immediately)]
struct ServerShortfall {
    shortfall: host::ServerShortfall,
}

impl ServerShortfall {
    fn server(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.shortfall.server())
    }

    fn room(&self) -> Result<MemoryRoom, Error> {
        crate::errors::guarded_value(None, || MemoryRoom::new(self.shortfall.room().clone()))
    }

    fn planned(&self) -> Result<PlannedMemory, Error> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.shortfall.planned()))
    }

    fn short_by(&self) -> Result<PlannedMemory, Error> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.shortfall.short_by()))
    }

    fn nodes(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.shortfall
                    .nodes()
                    .iter()
                    .map(|node| NodeShortfall { node: node.clone() }),
            )
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::MemoryRoom", free_immediately)]
pub(crate) struct MemoryRoom {
    room: host::MemoryRoom,
}

impl MemoryRoom {
    pub(crate) fn new(room: host::MemoryRoom) -> Self {
        Self { room }
    }

    fn bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.room.bytes())
    }

    fn bound(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::MemoryRoomBound::code(self.room.bound()))
    }

    fn control_group(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.room.control_group())
    }

    fn complete(&self) -> Result<bool, Error> {
        crate::errors::guarded_value(None, || self.room.is_complete())
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::NodeShortfall", free_immediately)]
struct NodeShortfall {
    node: host::NodeShortfall,
}

impl NodeShortfall {
    fn entity_kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.node.entity_kind())
    }

    fn entity(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.node.entity())
    }

    fn units(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.node.units())
    }

    fn planned(&self) -> Result<PlannedMemory, Error> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.node.planned()))
    }

    fn basis(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::PlanBasis::code(self.node.basis()))
    }

    fn elsewhere(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.node.elsewhere())
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::AwaitingMemory", free_immediately)]
struct AwaitingMemory {
    awaiting: host::AwaitingMemory,
}

impl AwaitingMemory {
    fn entity_kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.awaiting.entity_kind())
    }

    fn entity(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.awaiting.entity())
    }

    fn planned(&self) -> Result<PlannedMemory, Error> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.awaiting.planned()))
    }

    fn basis(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::PlanBasis::code(self.awaiting.basis()))
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::CrowdedParametrizer", free_immediately)]
pub(crate) struct CrowdedParametrizer {
    crowded: host::CrowdedParametrizer,
}

impl CrowdedParametrizer {
    pub(crate) fn new(crowded: host::CrowdedParametrizer) -> Self {
        Self { crowded }
    }

    fn parametrizer(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.crowded.parametrizer())
    }

    fn partitions(&self) -> Result<u32, Error> {
        crate::errors::guarded_value(None, || self.crowded.partitions())
    }

    fn max_branches(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.crowded.max_branches())
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::PlannedMemory", free_immediately)]
pub(crate) struct PlannedMemory {
    planned: host::PlannedMemory,
}

impl PlannedMemory {
    pub(crate) fn new(planned: host::PlannedMemory) -> Self {
        Self { planned }
    }

    fn bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.planned.bytes())
    }

    fn at_least(&self) -> Result<bool, Error> {
        crate::errors::guarded_value(None, || self.planned.at_least())
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    MemoryWarnings::register(ruby, module)?;
    ServerShortfall::register(ruby, module)?;
    MemoryRoom::register(ruby, module)?;
    NodeShortfall::register(ruby, module)?;
    AwaitingMemory::register(ruby, module)?;
    CrowdedParametrizer::register(ruby, module)?;
    PlannedMemory::register(ruby, module)?;
    Ok(())
}

impl MemoryWarnings {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let warnings = crate::class(ruby, module, "MemoryWarnings")?;
        warnings.define_method("shortfalls", method!(MemoryWarnings::shortfalls, 0))?;
        warnings.define_method("awaiting", method!(MemoryWarnings::awaiting, 0))?;
        warnings.define_method("crowded", method!(MemoryWarnings::crowded, 0))?;
        Ok(())
    }
}

impl ServerShortfall {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let shortfall = crate::class(ruby, module, "ServerShortfall")?;
        shortfall.define_method("server", method!(ServerShortfall::server, 0))?;
        shortfall.define_method("room", method!(ServerShortfall::room, 0))?;
        shortfall.define_method("planned", method!(ServerShortfall::planned, 0))?;
        shortfall.define_method("short_by", method!(ServerShortfall::short_by, 0))?;
        shortfall.define_method("nodes", method!(ServerShortfall::nodes, 0))?;
        Ok(())
    }
}

impl MemoryRoom {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let room = crate::class(ruby, module, "MemoryRoom")?;
        room.define_method("bytes", method!(MemoryRoom::bytes, 0))?;
        room.define_method("bound", method!(MemoryRoom::bound, 0))?;
        room.define_method("control_group", method!(MemoryRoom::control_group, 0))?;
        room.define_method("complete", method!(MemoryRoom::complete, 0))?;
        Ok(())
    }
}

impl NodeShortfall {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let node = crate::class(ruby, module, "NodeShortfall")?;
        node.define_method("entity_kind", method!(NodeShortfall::entity_kind, 0))?;
        node.define_method("entity", method!(NodeShortfall::entity, 0))?;
        node.define_method("units", method!(NodeShortfall::units, 0))?;
        node.define_method("planned", method!(NodeShortfall::planned, 0))?;
        node.define_method("basis", method!(NodeShortfall::basis, 0))?;
        node.define_method("elsewhere", method!(NodeShortfall::elsewhere, 0))?;
        Ok(())
    }
}

impl AwaitingMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let awaiting = crate::class(ruby, module, "AwaitingMemory")?;
        awaiting.define_method("entity_kind", method!(AwaitingMemory::entity_kind, 0))?;
        awaiting.define_method("entity", method!(AwaitingMemory::entity, 0))?;
        awaiting.define_method("planned", method!(AwaitingMemory::planned, 0))?;
        awaiting.define_method("basis", method!(AwaitingMemory::basis, 0))?;
        Ok(())
    }
}

impl CrowdedParametrizer {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let crowded = crate::class(ruby, module, "CrowdedParametrizer")?;
        crowded.define_method(
            "parametrizer",
            method!(CrowdedParametrizer::parametrizer, 0),
        )?;
        crowded.define_method("partitions", method!(CrowdedParametrizer::partitions, 0))?;
        crowded.define_method(
            "max_branches",
            method!(CrowdedParametrizer::max_branches, 0),
        )?;
        Ok(())
    }
}

impl PlannedMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let planned = crate::class(ruby, module, "PlannedMemory")?;
        planned.define_method("bytes", method!(PlannedMemory::bytes, 0))?;
        planned.define_method("at_least", method!(PlannedMemory::at_least, 0))?;
        Ok(())
    }
}
