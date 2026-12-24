//! Ruby access to the independently retained report of a statement that changed a state table.
//!
//! Layer: edges.
//! - **Owns.** Read-only Ruby views of what the statement changed in each partition and of the
//!   branches on which it went wrong.
//! - **Depends on.** The shared host report and Magnus.
//! - **Must not know.** Command text, or how a change runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects state change reports to Ruby")
)]

use magnus::{
    DataTypeFunctions, Error, RArray, RModule, RString, Ruby, TypedData, method, prelude::*,
};
use meticulous::ResultExt as _;
use nervix_client_host as host;

use crate::enums;

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::StateChangeReport", free_immediately)]
pub(crate) struct StateChangeReport {
    owner: host::StateChangeReport,
}

impl StateChangeReport {
    pub(crate) fn new(owner: host::StateChangeReport) -> Self {
        Self { owner }
    }

    fn entity_kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.entity_kind())
    }

    fn entity(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.entity())
    }

    fn table(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.table())
    }

    fn operation(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::StateChangeOperation::code(self.owner.operation())
        })
    }

    fn partitions(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .partitions()
                    .iter()
                    .map(|change| PartitionStateChange { change: *change }),
            )
        })
    }

    fn failed_branches(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .failed_branches()
                    .iter()
                    .map(|failed| FailedBranchChange { failed: *failed }),
            )
        })
    }

    fn failed_branches_not_shown(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.owner.failed_branches_not_shown())
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::PartitionStateChange", free_immediately)]
struct PartitionStateChange {
    change: host::PartitionStateChange,
}

impl PartitionStateChange {
    fn partition(&self) -> Result<Option<u32>, Error> {
        crate::errors::guarded_value(None, || self.change.partition())
    }

    fn branches_examined(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.change.branches_examined())
    }

    fn branches_changed(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.change.branches_changed())
    }

    fn rows_changed(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.change.rows_changed())
    }

    fn rows_in_flight(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.change.rows_in_flight())
    }

    fn outcome(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::PartitionChangeOutcome::code(self.change.outcome())
        })
    }

    fn cancellation(&self) -> Result<Option<i32>, Error> {
        crate::errors::guarded_value(None, || {
            self.change
                .cancellation()
                .map(enums::StateChangeCancellation::code)
        })
    }

    fn failure(&self) -> Result<Option<i32>, Error> {
        crate::errors::guarded_value(None, || {
            self.change.failure().map(enums::StateChangeFailure::code)
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::FailedBranchChange", free_immediately)]
struct FailedBranchChange {
    failed: host::FailedBranchChange,
}

impl FailedBranchChange {
    fn partition(&self) -> Result<Option<u32>, Error> {
        crate::errors::guarded_value(None, || self.failed.partition())
    }

    fn branch(&self) -> Result<Option<RString>, Error> {
        crate::errors::guarded_value(None, || {
            let branch = self.failed.branch()?;
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            Some(ruby.str_from_slice(branch))
        })
    }

    fn failure(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::StateChangeFailure::code(self.failed.failure())
        })
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    let report = crate::class(ruby, module, "StateChangeReport")?;
    report.define_method("entity_kind", method!(StateChangeReport::entity_kind, 0))?;
    report.define_method("entity", method!(StateChangeReport::entity, 0))?;
    report.define_method("table", method!(StateChangeReport::table, 0))?;
    report.define_method("operation", method!(StateChangeReport::operation, 0))?;
    report.define_method("partitions", method!(StateChangeReport::partitions, 0))?;
    report.define_method(
        "failed_branches",
        method!(StateChangeReport::failed_branches, 0),
    )?;
    report.define_method(
        "failed_branches_not_shown",
        method!(StateChangeReport::failed_branches_not_shown, 0),
    )?;
    let partition = crate::class(ruby, module, "PartitionStateChange")?;
    partition.define_method("partition", method!(PartitionStateChange::partition, 0))?;
    partition.define_method(
        "branches_examined",
        method!(PartitionStateChange::branches_examined, 0),
    )?;
    partition.define_method(
        "branches_changed",
        method!(PartitionStateChange::branches_changed, 0),
    )?;
    partition.define_method(
        "rows_changed",
        method!(PartitionStateChange::rows_changed, 0),
    )?;
    partition.define_method(
        "rows_in_flight",
        method!(PartitionStateChange::rows_in_flight, 0),
    )?;
    partition.define_method("outcome", method!(PartitionStateChange::outcome, 0))?;
    partition.define_method(
        "cancellation",
        method!(PartitionStateChange::cancellation, 0),
    )?;
    partition.define_method("failure", method!(PartitionStateChange::failure, 0))?;
    let failed = crate::class(ruby, module, "FailedBranchChange")?;
    failed.define_method("partition", method!(FailedBranchChange::partition, 0))?;
    failed.define_method("branch", method!(FailedBranchChange::branch, 0))?;
    failed.define_method("failure", method!(FailedBranchChange::failure, 0))?;
    Ok(())
}
