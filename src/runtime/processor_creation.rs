//! A processor unit's parts of the branches its partition creates.
//!
//! Layer: data plane.
//!
//! - **Owns.** Building this unit's empty part of every branch the partition created since the unit
//!   last followed its view, beside the unit's loop, and letting the new part read.
//! - **Depends on.** The partition's view on this node, the unit's relays and the building of one
//!   processor branch.
//! - **Must not know.** How the partition decides, or what the unit's loop does meanwhile.
//!
//! The partition's decision creates a branch whole, so a unit builds its part without waiting for
//! the branch's first batch. A batch that arrives first makes the unit open the branch itself;
//! whichever installs first wins, and the other build is dropped before it starts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use imbl::ordmap::DiffItem;

use super::{
    parametrizer_partition::{BranchParts, BranchTableView, NodePart},
    processor_branch_activity::{BranchActivity, LifecycleRevision},
    processor_branch_task::{
        PreparedProcessorBranch, ProcessorBranchLifetime, ProcessorBranchStopMode, UnitRelays,
        stop_processor_branch_task,
    },
    processor_partition_moves::{ProcessorBranchPart, ProcessorBranchSlot},
    processor_unit_steps::leave_unit,
    *,
};

/// The decisions one pass follows: what changed between the view the unit last followed and the
/// current one.
pub(super) struct FollowedDecisions {
    pub(super) previous: StdArc<BranchTableView>,
    pub(super) view: StdArc<BranchTableView>,
    /// The revision of the unit's branch lifecycle, which each new branch advances with its input.
    pub(super) revision: LifecycleRevision,
}

/// What a pass over the partition's decisions found and did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct Followed {
    /// The latest lifetime among the parts the pass installed, if it installed any. The unit's
    /// branch lifecycle changed, and its revision must cover that lifetime.
    pub(super) created: Option<u64>,
    /// The partition drained, removed or replaced at least one branch, so the unit checks the parts
    /// it holds. A pass that only met creations asks for no such check, which visits every part.
    pub(super) ended: bool,
}

impl FollowedDecisions {
    /// Builds and installs this unit's part of every branch the partition created, visiting only
    /// the entries in which the two views differ.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each branch the partition creates instantiates the unit's part once"
        )
    )]
    pub(super) async fn instantiate(
        self,
        context: ProcessorRuntimeContext,
        template: Arc<BranchTemplate>,
        relays: Arc<UnitRelays>,
        created_at: Timestamp,
    ) -> Followed {
        let Self {
            previous,
            view,
            revision,
        } = self;
        let node = &template.owner.node;
        let mut followed = Followed {
            created: None,
            ended: view.has_undecided(),
        };
        for change in previous.branches.diff(&view.branches) {
            nervix_primitives::task::consume_budget().await;
            let (key, entry) = match change {
                DiffItem::Add(_, entry) => (entry.key(), entry),
                DiffItem::Update {
                    old: (_, old),
                    new: (_, entry),
                } => {
                    followed.ended = true;
                    let reachable = |parts: &BranchParts| {
                        let linked = entry.parts().lifetime(parts.incarnation());
                        linked.is_some_and(|linked| linked.same(parts))
                    };
                    if let Some(parts) = old.parts().holding(node)
                        && !reachable(&parts)
                    {
                        end_unreachable(&context, &template, entry.key(), &parts).await;
                    }
                    (entry.key(), entry)
                }
                DiffItem::Remove(_, old) => {
                    followed.ended = true;
                    if let Some(parts) = old.parts().holding(node) {
                        end_unreachable(&context, &template, old.key(), &parts).await;
                    }
                    continue;
                }
            };
            let Some(decision) = entry.decision() else {
                followed.ended = true;
                continue;
            };
            let parts = entry.parts();
            // A key whose state may still lie in another unit is claimed with that state by its
            // first batch; an empty part would hide the state it has yet to receive. A part an
            // earlier lifetime of the key still holds ends before the new lifetime begins.
            let branch = Some(key.clone());
            let claimed = match template.partition_transition.as_ref() {
                Some(transition) => transition.may_lie_elsewhere(&branch),
                None => false,
            };
            if decision.standing != nervix_interconnect::BranchTableStanding::Living
                || claimed
                || parts.holding(node).is_some()
            {
                continue;
            }
            let prepared = PreparedProcessorBranch::prepare(
                context.clone(),
                &template,
                branch.clone(),
                ProcessorBranchLifetime::Appeared,
                decision.incarnation,
                BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await;
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    // The branch's first batch opens the branch again and answers for a failure.
                    warn!(
                        domain = context.domain.as_str(),
                        processor = node.identifier.as_str(),
                        scope = %BranchScope::from(&branch),
                        error = %format_args!("{error:#}"),
                        "failed to build a created branch's processor; its first batch builds it"
                    );
                    continue;
                }
            };
            let mut prepared = Some(prepared);
            parts.with_part_or_install(
                node,
                || {
                    let prepared = prepared
                        .take()
                        .verified("the container asks for a part at most once");
                    NodePart::Processor(ProcessorBranchPart {
                        slot: Arc::new(ProcessorBranchSlot::Live(
                            prepared.start(std::collections::VecDeque::new(), None),
                        )),
                        activity: BranchActivity::begin(branch.clone(), created_at, &revision),
                        claimed_in: None,
                    })
                },
                |_| (),
            );
            if prepared.is_some() {
                continue;
            }
            followed.created = followed.created.max(Some(decision.incarnation));
            // What the relays already hold of the branch waits with the unit. The branch takes it
            // over, outside the container's lock.
            let installed = parts.with_part(node, |part| {
                let part = part?.processor();
                Some((part.slot.clone(), part.activity.clone()))
            });
            if let Some((slot, activity)) = installed
                && let Some(task) = slot.live()
            {
                relays.begin_reading(&branch, decision.incarnation, activity, task);
            }
        }
        followed
    }
}

/// Ends the part a pass built for a branch that left the view while the pass built it. The view the
/// unit last followed still holds that part, and nothing else does, so the unit's own removals
/// cannot find it.
async fn end_unreachable(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    key: &BranchKey,
    parts: &BranchParts,
) {
    let Some(NodePart::Processor(part)) = parts.take(&template.owner.node) else {
        return;
    };
    let branch = Some(key.clone());
    if let Some(task) = part.slot.live() {
        stop_processor_branch_task(
            &context.domain,
            template.owner.node.identifier.clone(),
            &branch,
            task,
            ProcessorBranchStopMode::Evict,
            context.runtime_handle.graceful_task_stop(),
        )
        .await;
    }
    leave_unit(context, template, &branch, part.slot.wasm_generation());
}

#[cfg(test)]
#[path = "processor_creation_tests.rs"]
mod tests;
