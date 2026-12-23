//! How many keys and windows the branches of one unit publish, and what they take.
//!
//! Layer: data plane.
//! - **Owns.** Counting what a deduplicator or window processor unit published last, one branch
//!   after another.
//! - **Depends on.** Published generations, installed processor plans, the opening of sealed
//!   windows, the production window charge and the bounded executor.
//! - **Must not know.** Rows, columns, positions, which units a description asks, or how a count
//!   travels.
//!
//! What a branch keeps past its time is none of its state any more, but takes memory until the
//! branch lets go of it. So a count leaves such keys out of the rows and keeps them in the memory.

use nervix_primitives::collections::DashMap;

use super::{
    tables::{PreparedPlan, PublishedUnit},
    *,
};
use crate::runtime::{
    RandomState,
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    state_count::StateCount,
};

impl Runtime {
    /// Counts what the branches of `unit`, a deduplicator's or a window processor's, published
    /// last. A unit that has not loaded every branch yet is refused instead of counted in part.
    pub(in crate::runtime) async fn count_published_state(
        &self,
        executor: &Executor,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> ReadResult<StateCount> {
        let published = PublishedUnit::of(self, domain, unit)?;
        let PreparedPlan {
            plan,
            memory: _plan,
        } = self
            .prepared_read_plan(executor, domain, unit.clone())
            .await?;
        let count = match plan {
            ReadPlan::Keys {
                masked_widths,
                max_time,
                ..
            } => {
                let now = self
                    .state_inspection_domain_time(domain)
                    .change_context(ProcessorStatePageError::Unavailable)?;
                let keys = RememberedKeys {
                    masked_widths,
                    max_time,
                    now,
                };
                published.count_keys(executor, keys).await?
            }
            ReadPlan::Window {
                input,
                arguments,
                plan,
                width,
            } => {
                let windows = WindowPlan {
                    input,
                    arguments,
                    plan,
                    width,
                };
                published.count_windows(executor, windows).await?
            }
        };
        published.restored.confirm()?;
        Ok(count)
    }
}

/// What tells the keys a deduplicator still remembers from those past their time.
struct RememberedKeys {
    masked_widths: Vec<u64>,
    max_time: std::time::Duration,
    now: Timestamp,
}

/// What a count needs of a window processor's plan.
struct WindowPlan {
    input: StdArc<ArrowSchema>,
    arguments: StdArc<ArrowSchema>,
    plan: WindowAccumulatorPlan,
    width: Option<std::time::Duration>,
}

/// What one branch published last.
struct PublishedBranch<T> {
    key: Option<BranchKey>,
    generation: StdArc<Generation<T>>,
}

type PublishedWindow = PublishedBranch<Option<WindowPublishedSnapshot>>;

/// The windows of one unit once those that hold their rows are counted.
struct WindowsToOpen {
    count: StateCount,
    /// The windows still sealed, which are opened one after another.
    sealed: Vec<PublishedWindow>,
    _memory: Reservation,
}

/// What each branch of the unit at `placement` published last.
///
/// The list is complete before the first branch is counted. A branch that begins or ends waits for
/// the walk over the node's states, and never for a count.
fn published_branches<C: BranchSnapshotCodec>(
    states: &DashMap<RuntimeStatePlacement, Arc<ReplicatedBranchState<C>>, RandomState>,
    placement: &RuntimeStatePlacement,
    memory: &mut Reservation,
    cancellation: &Cancellation,
) -> ReadResult<Vec<PublishedBranch<C::Published>>> {
    let mut branches = Vec::new();
    for state in states.iter() {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        if !state.key().is_of_unit(placement) {
            continue;
        }
        page_memory::VecGrowth::reserve(memory, &mut branches)?;
        branches.push(PublishedBranch {
            key: state.key().branch_key.clone(),
            generation: state.value().generations.load(),
        });
    }
    Ok(branches)
}

impl PublishedUnit {
    async fn count_keys(
        &self,
        executor: &Executor,
        keys: RememberedKeys,
    ) -> ReadResult<StateCount> {
        let memory = executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        let runtime = self.runtime.clone();
        let placement = self.placement.clone();
        executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                memory,
                move |mut memory, cancellation| {
                    let states = &runtime.inner.replicated_deduplicator_states;
                    let branches =
                        published_branches(states, &placement, &mut memory, cancellation)?;
                    let mut count = StateCount::default();
                    for branch in branches {
                        count.add_branch(&branch.key);
                        count.add_keys(&branch.generation, &keys, cancellation)?;
                    }
                    Ok(count)
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)?
    }

    async fn count_windows(
        &self,
        executor: &Executor,
        windows: WindowPlan,
    ) -> ReadResult<StateCount> {
        let memory = executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        let runtime = self.runtime.clone();
        let placement = self.placement.clone();
        let windows = StdArc::new(windows);
        let plan = windows.clone();
        let WindowsToOpen {
            mut count,
            sealed,
            _memory,
        } = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                memory,
                move |mut memory, cancellation| {
                    let states = &runtime.inner.replicated_window_processor_states;
                    let branches =
                        published_branches(states, &placement, &mut memory, cancellation)?;
                    let mut count = StateCount::default();
                    let mut sealed = Vec::new();
                    for branch in branches {
                        // A branch that withdrew its window, or has published none yet, keeps none.
                        let Some(published) = &branch.generation.value else {
                            continue;
                        };
                        match published.rows() {
                            Some(rows) => {
                                memory =
                                    count.add_window(&branch, rows, &plan, memory, cancellation)?;
                            }
                            None => {
                                page_memory::VecGrowth::reserve(&mut memory, &mut sealed)?;
                                sealed.push(branch);
                            }
                        }
                    }
                    Ok::<_, Report<ProcessorStatePageError>>(WindowsToOpen {
                        count,
                        sealed,
                        _memory: memory,
                    })
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)??;
        for branch in sealed {
            nervix_primitives::task::consume_budget().await;
            let schemas = WindowSnapshotSchemas {
                input: &windows.input,
                arguments: &windows.arguments,
            };
            let opened =
                opening::open_sealed_window(executor, branch.generation.clone(), schemas).await?;
            let memory = executor
                .reserve_admission(MemoryClass::Bulk)
                .await
                .change_context(ProcessorStatePageError::Admission)?;
            let plan = windows.clone();
            count = executor
                .run(
                    CpuForm::Behind(CpuSemaphore::Control),
                    memory,
                    move |memory, cancellation| {
                        count.add_window(&branch, &opened.snapshot, &plan, memory, cancellation)?;
                        Ok::<_, Report<ProcessorStatePageError>>(count)
                    },
                )
                .await
                .change_context(ProcessorStatePageError::Admission)??;
        }
        Ok(count)
    }
}

impl StateCount {
    /// Adds the keys one branch still remembers, and the memory of all it keeps.
    fn add_keys(
        &mut self,
        published: &Generation<PublishedKeys>,
        remembered: &RememberedKeys,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        self.memory.add_private(published.index_bytes());
        // A branch forgets its keys from the front, and none before the one ahead of it.
        let mut forgotten = true;
        for key in &published.value.keys {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            self.memory.add_private(key.key.state_allocation_bytes());
            let ends_at = checked_add_duration_to_timestamp(key.seen_at, remembered.max_time);
            forgotten = forgotten && ends_at <= remembered.now;
            if forgotten {
                continue;
            }
            let bytes = key
                .key
                .estimated_bytes(&remembered.masked_widths)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
            self.add_rows(1, bytes);
        }
        Ok(())
    }

    /// Adds the window of one branch, whose rows are `rows`, and returns `memory` as it was. What
    /// measuring one window took goes back before the next one is measured.
    fn add_window(
        &mut self,
        branch: &PublishedWindow,
        rows: &WindowProcessorStateSnapshot,
        plan: &WindowPlan,
        mut memory: Reservation,
        cancellation: &Cancellation,
    ) -> ReadResult<Reservation> {
        let kept = memory.bytes();
        let window = WindowBranch {
            key: &branch.key,
            revision: branch.generation.revision,
            snapshot: rows,
            plan: &plan.plan,
            width: plan.width,
        };
        let bytes = window
            .charge(Charging::Required, &mut memory, cancellation)?
            .assured("a required charge is admitted or refused with an error");
        self.add_branch(&branch.key);
        self.add_rows(rows.entries.len(), bytes);
        branch.generation.measure_memory(&mut self.memory);
        let (kept, _spent) = memory
            .split(kept)
            .change_context(ProcessorStatePageError::Admission)?;
        Ok(kept)
    }
}
