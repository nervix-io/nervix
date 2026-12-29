//! The parts a generator unit keeps in its branches.
//!
//! Layer: data plane.
//!
//! - **Owns.** Instantiating, reaching and ending one generator unit's part of each branch, and
//!   the single part of an unparametrized generator.
//! - **Depends on.** The parametrizer partition's view on this node, whose entries hold the parts.
//! - **Must not know.** How a generator evaluates its routes, or how the partition decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use imbl::ordmap::DiffItem;
use nervix_interconnect::BranchTableStanding;

use super::*;
use crate::runtime::{
    branch_work::BranchWork,
    materialized_read::MaterializedGenerationRead,
    parametrizer_partition::{BranchParts, BranchTableView, FollowedPartition, NodePart},
};

/// How one generator unit reaches its parts. It keeps no branch: a branch's part is found through
/// the partition's view, and unparametrized work has one part that belongs to no branch.
pub(super) struct GeneratorParts {
    runtime: Runtime,
    domain: DomainName,
    node: NodeRef,
    routes: usize,
    held: HeldGeneratorParts,
}

enum HeldGeneratorParts {
    Unparametrized(BranchParts),
    Parametrized {
        parametrizer: ParametrizerName,
        partition: FollowedPartition,
        /// The view whose decisions this unit has applied to its parts.
        followed: StdArc<BranchTableView>,
    },
}

/// The branches one pass of the unit visits: the view it last followed, or the one unparametrized
/// part. It shares the view, so a pass may wait between two branches.
pub(super) enum GeneratorBranches {
    Unparametrized(BranchParts),
    Parametrized(StdArc<BranchTableView>),
}

/// One branch a pass visits, or unparametrized work.
pub(super) struct GeneratorBranch {
    pub(super) key: Option<BranchKey>,
    parts: BranchParts,
    /// Whether this unit's partition still holds the branch. One that moved to another partition
    /// keeps its part here until its materialized row has moved too.
    decided: bool,
}

impl GeneratorBranches {
    pub(super) fn iter(&self) -> impl Iterator<Item = GeneratorBranch> + '_ {
        let (single, view) = match self {
            Self::Unparametrized(parts) => (Some(parts), None),
            Self::Parametrized(view) => (None, Some(view)),
        };
        let single = single.into_iter().map(|parts| GeneratorBranch {
            key: None,
            parts: parts.clone(),
            decided: true,
        });
        let branches = view.into_iter().flat_map(|view| {
            view.branches.held().map(|branch| GeneratorBranch {
                key: Some(branch.key().clone()),
                parts: branch.parts().clone(),
                decided: branch.is_decided(),
            })
        });
        single.chain(branches)
    }
}

impl GeneratorParts {
    pub(super) fn new(
        runtime: &Runtime,
        domain: &DomainName,
        generator: &GeneratorName,
        unit: Unit,
        parametrizer: Option<&ParametrizerName>,
        routes: usize,
    ) -> Self {
        let held = match parametrizer {
            Some(parametrizer) => HeldGeneratorParts::Parametrized {
                parametrizer: parametrizer.clone(),
                partition: FollowedPartition::new(runtime, domain, parametrizer, unit),
                followed: StdArc::new(BranchTableView::unfollowed()),
            },
            None => HeldGeneratorParts::Unparametrized(BranchParts::new(0, None)),
        };
        Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Generator, generator),
            routes,
            held,
        }
    }

    /// The branches of the view this unit last followed.
    pub(super) fn branches(&self) -> GeneratorBranches {
        match &self.held {
            HeldGeneratorParts::Unparametrized(parts) => {
                GeneratorBranches::Unparametrized(parts.clone())
            }
            HeldGeneratorParts::Parametrized { followed, .. } => {
                GeneratorBranches::Parametrized(followed.clone())
            }
        }
    }

    /// Wait until the partition decided something this unit has not followed.
    pub(super) async fn changed(&mut self) {
        match &mut self.held {
            HeldGeneratorParts::Unparametrized(_) => std::future::pending().await,
            HeldGeneratorParts::Parametrized { partition, .. } => partition.changed().await,
        }
    }

    /// Apply what the partition decided since the last call: each branch it created gets this
    /// unit's part, empty, and a removed branch's part ends with what it buffered. Only the
    /// entries that differ between the two views are visited.
    pub(super) async fn follow(&mut self) {
        let HeldGeneratorParts::Parametrized {
            parametrizer,
            partition,
            followed,
        } = &mut self.held
        else {
            return;
        };
        let Some(view) = partition.view() else {
            return;
        };
        if StdArc::ptr_eq(&view, followed) {
            return;
        }
        let previous = std::mem::replace(followed, view.clone());
        for change in previous.branches.diff(&view.branches) {
            nervix_primitives::task::consume_budget().await;
            let (key, entry) = match change {
                DiffItem::Add(_, entry)
                | DiffItem::Update {
                    new: (_, entry), ..
                } => (entry.key(), entry),
                DiffItem::Remove(..) => continue,
            };
            if let Some(decision) = entry.decision() {
                if end_earlier_parts(&self.node, entry.parts()) {
                    partition.release_removed(key);
                }
                if decision.standing == BranchTableStanding::Living {
                    let work = view.work(key, decision.incarnation).cloned();
                    entry.parts().with_part_or_install(
                        &self.node,
                        || {
                            NodePart::Generator(GeneratorBranchTaskState::new(
                                work.clone(),
                                self.routes,
                            ))
                        },
                        |part| {
                            if part.generator().work.is_none() {
                                part.generator().work = work.clone();
                            }
                        },
                    );
                }
            } else if !holds_rows(&self.node, entry.parts())
                && !held_by_another_partition(&self.runtime, &self.domain, parametrizer, key)
            {
                end_parts(&self.node, entry.parts());
                partition.release_removed(key);
            }
        }
    }

    /// Give every branch's newest materialized row among `records` to its part, where the pass
    /// that evaluates the routes takes it.
    pub(super) async fn offer_sources(
        &mut self,
        records: &mut MaterializedGenerationRead,
        events: &RuntimeEvents,
    ) {
        for record in records.by_ref() {
            nervix_primitives::task::consume_budget().await;
            let Some((parts, work)) = self.sampled(record.branch, events).await else {
                continue;
            };
            parts.with_part_or_install(
                &self.node,
                || NodePart::Generator(GeneratorBranchTaskState::new(work.clone(), self.routes)),
                |part| {
                    let generator = part.generator();
                    if generator.work.is_none() {
                        generator.work = work.clone();
                    }
                    generator.offer_source(record.row);
                },
            );
        }
        self.follow().await;
    }

    /// The parts of the branch a materialized row belongs to, or nothing when the partition no
    /// longer runs that branch. A branch this node's view does not name yet is looked up at the
    /// partition's owner once.
    async fn sampled(
        &mut self,
        key: Option<BranchKey>,
        events: &RuntimeEvents,
    ) -> Option<(BranchParts, Option<BranchWork>)> {
        let HeldGeneratorParts::Parametrized {
            parametrizer,
            partition,
            ..
        } = &mut self.held
        else {
            let HeldGeneratorParts::Unparametrized(parts) = &self.held else {
                return None;
            };
            return Some((parts.clone(), None));
        };
        let key = key?;
        let mut current = || {
            let view = partition.view()?;
            match view.entry(&key) {
                Some(entry) if !entry.is_living() => None,
                Some(entry) => {
                    let parts = view.parts(&key)?;
                    let work = view.work(&key, entry.incarnation).cloned();
                    Some((parts, work))
                }
                // The branch moved to another partition before its materialized row did. This unit
                // keeps generating from the row it still reads, also when it has just started and
                // holds nothing of the branch yet.
                None => match self.runtime.entrypoint_branch_incarnation(
                    &self.domain,
                    parametrizer,
                    &key,
                ) {
                    Ok(Some(incarnation)) => {
                        let parts = partition.hold(&key, incarnation)?;
                        let work =
                            self.runtime
                                .living_branch_work(&self.domain, parametrizer, &key);
                        Some((parts, work))
                    }
                    Ok(None) => None,
                    // A table this node cannot read never ends what the unit holds.
                    Err(_) => {
                        let parts = view.parts(&key)?;
                        let work =
                            self.runtime
                                .living_branch_work(&self.domain, parametrizer, &key);
                        Some((parts, work))
                    }
                },
            }
        };
        if let Some(found) = current() {
            return Some(found);
        }
        if let Err(error) = self
            .runtime
            .refresh_branch_partition_view(&self.domain, parametrizer, &key)
            .await
        {
            events.report_error(format!(
                "generator branch table refresh in domain '{}' will retry: {error:#}",
                self.domain.as_str(),
            ));
        }
        current()
    }

    /// Forget the rows offered for an occurrence the unit does not evaluate, so that the next
    /// occurrence samples its own.
    pub(super) async fn withdraw_sources(&self) {
        for branch in self.branches().iter() {
            nervix_primitives::task::consume_budget().await;
            branch.with_state(self, |state| state.source = None);
        }
    }

    /// End the part of a branch that moved to another partition, once its materialized row moved
    /// too and everything it buffered was flushed.
    pub(super) fn end_moved(&self, branch: &GeneratorBranch) {
        let (HeldGeneratorParts::Parametrized { partition, .. }, Some(key)) =
            (&self.held, branch.key.as_ref())
        else {
            return;
        };
        if branch.decided || branch.with_state(self, |state| state.holds_rows()) == Some(true) {
            return;
        }
        end_parts(&self.node, &branch.parts);
        partition.release_removed(key);
    }

    /// End the part of a branch whose partition is draining or removed it, once any buffered rows
    /// have been flushed or discarded.
    pub(super) fn end_ending(&self, branch: &GeneratorBranch) {
        let (HeldGeneratorParts::Parametrized { partition, .. }, Some(key)) =
            (&self.held, branch.key.as_ref())
        else {
            return;
        };
        end_parts(&self.node, &branch.parts);
        if !branch.decided {
            partition.release_removed(key);
        }
    }
}

impl Drop for GeneratorParts {
    /// The unit's parts end with it, however its task ends, so that no branch keeps a part nothing
    /// runs.
    fn drop(&mut self) {
        let HeldGeneratorParts::Parametrized { partition, .. } = &mut self.held else {
            return;
        };
        let Some(view) = partition.view() else {
            return;
        };
        for branch in view.branches.held() {
            end_parts(&self.node, branch.parts());
            if !branch.is_decided() {
                partition.release_removed(branch.key());
            }
        }
    }
}

impl GeneratorBranch {
    /// Run `visit` with the unit's state of this branch, if it holds any. The branch's parts are
    /// locked while it runs, so it must not wait.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the generator unit's synchronous visit of its own branch state")
    )]
    pub(super) fn with_state<T>(
        &self,
        unit: &GeneratorParts,
        visit: impl FnOnce(&mut GeneratorBranchTaskState) -> T,
    ) -> Option<T> {
        self.parts
            .with_part(&unit.node, |part| part.map(|part| visit(part.generator())))
    }

    /// The part of `route`'s relay that takes the rows of this branch. The branch keeps the one it
    /// found, so only its first flush looks for it.
    pub(super) fn output_part(
        &self,
        unit: &GeneratorParts,
        route: usize,
        services: &RelayBoundaryServices,
    ) -> error_stack::Result<PartUse, RelayRefusal> {
        // The partition the branch moved to counts the branch's lifetimes for itself.
        if !self.decided {
            return services.bind_part(&self.key, None);
        }
        let kept = self.with_state(unit, |state| state.route(route).output.clone());
        if let Some(Some(part)) = kept {
            return Ok(part);
        }
        let lifetime = if self.key.is_some() {
            Some(self.parts.incarnation())
        } else {
            None
        };
        let part = services.bind_part(&self.key, lifetime)?;
        // A replaced part ends after the lock on the branch's parts.
        let replaced = self.with_state(unit, |state| {
            state.route(route).output.replace(part.clone())
        });
        drop(replaced);
        Ok(part)
    }
}

/// Whether a branch this unit's partition no longer holds lives on in the partition its key
/// belongs to now. A table this node cannot read never ends a part.
fn held_by_another_partition(
    runtime: &Runtime,
    domain: &DomainName,
    parametrizer: &ParametrizerName,
    key: &BranchKey,
) -> bool {
    !matches!(
        runtime.entrypoint_branch_incarnation(domain, parametrizer, key),
        Ok(None)
    )
}

/// Whether `node` still holds buffered route rows for this branch, so `follow` keeps its part
/// until the generator loop flushes those rows and ends it.
fn holds_rows(node: &NodeRef, parts: &BranchParts) -> bool {
    parts.holding(node).is_some_and(|holding| {
        holding.with_part(node, |part| {
            part.is_some_and(|part| part.generator().holds_rows())
        })
    })
}

/// End every part `node` holds of one key, in this incarnation and earlier ones.
fn end_parts(node: &NodeRef, parts: &BranchParts) {
    drop(parts.take(node));
    end_earlier_parts(node, parts);
}

/// End the parts `node` holds in incarnations before the one `parts` holds, and tell whether there
/// were any.
fn end_earlier_parts(node: &NodeRef, parts: &BranchParts) -> bool {
    let mut ended = false;
    while let Some(earlier) = parts.earlier_holding(node) {
        drop(earlier.take(node));
        ended = true;
    }
    ended
}

#[cfg(test)]
#[path = "parts_tests.rs"]
mod tests;
