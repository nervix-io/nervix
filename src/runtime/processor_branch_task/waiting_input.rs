//! What a processor unit does about a batch that no branch reads for itself.
//!
//! Layer: data plane.
//!
//! - **Owns.** The decision about each batch that waits with a processor unit: its branch begins to
//!   read, the unit opens the branch for it, it goes on waiting, or the unit refuses it. The opening
//!   of a branch, from the question about its lifetime over its build to its entry into the unit.
//! - **Depends on.** The unit's relays, parts, running steps and partition moves, the question to the
//!   parametrizer partition's owner and the building of one processor branch.
//! - **Must not know.** The unit's commands, how a relay keeps a batch, or how a branch runs its
//!   input.
//!
//! A batch stays in its relay while the unit decides about it and while its branch opens, so nothing
//! is lost when the unit ends meanwhile: the batch waits for the unit's next task, or is refused with
//! the end of the unit's registration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit decides about a batch only while no task reads the batch's branch, which \
                  ends as the branch begins to read"
    )
)]

use std::{future::Future, pin::Pin};

use super::{
    reset_backlog::{InputFate, RESET_STOPPED, ResetBacklog, ResetCover},
    *,
};
use crate::runtime::{
    parametrizer_partition::PartBuildGuard, processor_parts::BeginProcessorBuild,
};

/// What a unit decides with about the batches that wait with it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit decides about a batch only while no task reads the batch's branch, which \
                  ends as the branch begins to read"
    )
)]
pub(super) struct WaitingInput<'a> {
    pub(super) context: &'a ProcessorRuntimeContext,
    pub(super) template: &'a Arc<BranchTemplate>,
    pub(super) relays: &'a UnitRelays,
}

/// What a waiting batch still needs of its unit.
pub(super) enum Attention {
    /// Its branch reads it from here on, or it waits for something whose end makes the unit look
    /// again.
    Settled,
    /// Its key has to be found or claimed, and the unit does so for as many keys as it may.
    NoClaimFree,
    /// The unit has to learn the lifetime it belongs to, and may have to open its branch.
    Unopened,
    /// Its branch's task ended without being told to.
    TaskEnded,
}

/// What a fresh-branch opening completed with: either this batch built the branch under its
/// exclusive reservation, or it waited for the unit's concurrent branch creation to finish.
pub(super) enum NewBranchBuild {
    Built {
        guard: PartBuildGuard,
        result: error_stack::Result<Box<PreparedProcessorBranch>, ProcessorBranchTaskError>,
    },
    WaitedForCreation,
}

/// The opening of the branch of `found`, a batch the unit accepted at `accepted_at`.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a waiting batch's branch is opened once in its lifetime"
    )
)]
pub(super) struct BranchOpening {
    found: FoundInput,
    accepted_at: Timestamp,
    stage: OpeningStage,
}

enum OpeningStage {
    Asking(Pin<Box<dyn Future<Output = BatchBranch> + Send>>),
    Building {
        incarnation: u64,
        build: DetachedAttempt<NewBranchBuild>,
    },
}

/// What an opening waited for.
pub(super) enum OpeningProgress {
    Learned(BatchBranch),
    /// The build ended, or the runtime ended it as it shut down. Boxed, since a prepared branch is
    /// far larger than an event.
    Built {
        incarnation: u64,
        built: Option<Box<NewBranchBuild>>,
    },
}

/// What one turn of an opening left to do.
pub(super) enum OpeningTurn {
    GoesOn(BranchOpening),
    /// The unit has decided about the batch.
    Over(FoundInput),
    /// The unit still holds another lifetime of the key, which ends first.
    Superseded(FoundInput),
}

impl BranchOpening {
    /// The key of the branch that is being opened.
    pub(super) fn key(&self) -> &Option<BranchKey> {
        &self.found.key
    }

    /// Whether this in-flight branch opening is for the key with `fingerprint`.
    pub(super) fn matches_fingerprint(&self, fingerprint: BranchKeyFingerprint) -> bool {
        self.found
            .key
            .as_ref()
            .is_some_and(|key| key.fingerprint() == fingerprint)
    }

    /// Waits for what the opening does now. Dropping the wait loses nothing.
    pub(super) async fn progress(&mut self) -> OpeningProgress {
        match &mut self.stage {
            OpeningStage::Asking(answer) => OpeningProgress::Learned(answer.as_mut().await),
            OpeningStage::Building { incarnation, build } => OpeningProgress::Built {
                incarnation: *incarnation,
                built: build.ended().await.map(Box::new),
            },
        }
    }
}

impl WaitingInput<'_> {
    /// Decides about `found` without waiting for anything.
    pub(super) fn attend(
        &self,
        parts: &ProcessorParts,
        steps: &UnitSteps,
        reset_cover: ResetCover,
        reset_backlog: &ResetBacklog,
        moves: Option<&mut ProcessorPartitionMoves>,
        found: &FoundInput,
    ) -> Attention {
        let key = &found.key;
        if self.template.owner.node.kind != ModelKind::WasmProcessor
            && UnitTenure::loses_state(&self.context.tenure)
        {
            self.refuse(
                found,
                &Report::new(ProcessorBranchTaskError::StateLeftBehind {
                    branch: BranchScope::from(key),
                }),
            );
            return Attention::Settled;
        }
        match reset_backlog.fate_of(reset_cover, key) {
            InputFate::Runs => {}
            InputFate::Waits => return Attention::Settled,
            InputFate::Refused => {
                self.turn_away(found, RESET_STOPPED);
                return Attention::Settled;
            }
        }
        // A step that holds the unit's input back ends before the batch runs.
        if steps.pauses_input() {
            return Attention::Settled;
        }
        if let Some(moves) = moves {
            let admission = moves.admit(
                &self.context.runtime_handle,
                &self.context.domain,
                self.template,
                parts,
                key,
            );
            match admission {
                KeyAdmission::Here => {}
                KeyAdmission::Awaited => return Attention::Settled,
                KeyAdmission::Later => return Attention::NoClaimFree,
            }
        }
        let Some(part) = parts.part(key) else {
            return Attention::Unopened;
        };
        let task = match part.slot.as_ref() {
            ProcessorBranchSlot::Live(task) => task,
            ProcessorBranchSlot::Changing { .. } => return Attention::Settled,
            // The key's state moved to another unit, unless the owner names a newer lifetime of the
            // key here.
            ProcessorBranchSlot::Released(_) => return Attention::Unopened,
        };
        if task.reads_for_itself() {
            // The batch came through an earlier lifetime of the key, or while the branch's task is
            // being attached, which takes it over. When the relay no longer holds a part for the
            // branch's lifetime, ask the partition so a superseded lifetime can give way to the
            // renewed one.
            return match self.relays.hand_on(found, part.incarnation) {
                HandOn::HandedOn => Attention::Settled,
                HandOn::NotReading if task.commands.is_closed() => Attention::TaskEnded,
                HandOn::NotReading => Attention::Settled,
                HandOn::MissingPart if task.commands.is_closed() => Attention::TaskEnded,
                HandOn::MissingPart => Attention::Unopened,
            };
        }
        if task.commands.is_closed() {
            return Attention::TaskEnded;
        }
        if part.follows_earlier {
            return Attention::Settled;
        }
        if task.has_let_go() {
            return Attention::Unopened;
        }
        if !self
            .relays
            .begin_reading(key, part.incarnation, part.activity.clone(), task)
        {
            return Attention::Unopened;
        }
        Attention::Settled
    }

    /// Begins to open the branch of `found`, a batch the unit accepts at `accepted_at`.
    pub(super) fn open(
        &self,
        parts: &ProcessorParts,
        found: FoundInput,
        accepted_at: Timestamp,
    ) -> BranchOpening {
        let answer: Pin<Box<dyn Future<Output = BatchBranch> + Send>> =
            match (self.relays.question(), &found.key) {
                (Some(question), Some(key)) => {
                    let question = Arc::clone(question);
                    let key = key.clone();
                    let work = found.work.clone();
                    Box::pin(async move { question.learn_branch(&key, work.as_ref()).await })
                }
                // Unparametrized work has nobody to ask: its one branch begins in the unit's next
                // lifetime.
                (None, _) | (Some(_), None) => {
                    let incarnation = parts.next_lifetime();
                    Box::pin(async move { BatchBranch::Held(incarnation) })
                }
            };
        BranchOpening {
            found,
            accepted_at,
            stage: OpeningStage::Asking(answer),
        }
    }

    /// Goes on with an `opening` that waited for `progress`.
    pub(super) async fn go_on(
        &self,
        parts: &mut ProcessorParts,
        opening: BranchOpening,
        progress: OpeningProgress,
    ) -> OpeningTurn {
        let BranchOpening {
            found,
            accepted_at,
            stage,
        } = opening;
        drop(stage);
        match progress {
            OpeningProgress::Learned(BatchBranch::Held(incarnation)) => {
                return self.enter(parts, found, incarnation, accepted_at).await;
            }
            OpeningProgress::Learned(BatchBranch::Ended(error)) => self.refuse(&found, &error),
            OpeningProgress::Learned(BatchBranch::UnnamedAtStop(error)) => {
                debug!(
                    domain = self.context.domain.as_str(),
                    processor = self.template.owner.node.identifier.as_str(),
                    scope = %BranchScope::from(&found.key),
                    error = %format_args!("{error:#}"),
                    "a stopping processor unit refused a batch of a branch it does not know"
                );
                self.turn_away(
                    &found,
                    "the processor unit stopped before it knew the batch's branch",
                );
            }
            OpeningProgress::Built {
                incarnation,
                built: Some(built),
            } => match *built {
                NewBranchBuild::Built { guard, result } => {
                    self.install(parts, &found, incarnation, accepted_at, guard, result);
                }
                NewBranchBuild::WaitedForCreation => {
                    return self.enter(parts, found, incarnation, accepted_at).await;
                }
            },
            // The unit is ending with its runtime: the batch's source sends it again.
            OpeningProgress::Built { built: None, .. } => self.turn_away(
                &found,
                "the processor unit stopped before its key's branch was built",
            ),
        }
        OpeningTurn::Over(found)
    }

    /// Lets the branch of `found` read in the lifetime `incarnation`, which the owner named, and
    /// builds the unit's part of it when the unit has none.
    async fn enter(
        &self,
        parts: &mut ProcessorParts,
        found: FoundInput,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> OpeningTurn {
        let Some(part) = parts.part(&found.key) else {
            return self.build(parts, found, incarnation, accepted_at).await;
        };
        match part.slot.as_ref() {
            // The end of the step makes the unit look again.
            ProcessorBranchSlot::Changing { .. } => {}
            ProcessorBranchSlot::Live(_) | ProcessorBranchSlot::Released(_)
                if part.incarnation != incarnation =>
            {
                return OpeningTurn::Superseded(found);
            }
            // The pass over the partition's decisions created it meanwhile, or it let go of a lifetime
            // that goes on.
            ProcessorBranchSlot::Live(_) => self.relays.let_read(parts, &found.key),
            // The key was released to the unit its parametrizer's partition count places it in, which
            // receives its input from here on. The batch's source sends it again.
            ProcessorBranchSlot::Released(_) => self.turn_away(
                &found,
                "the key moved to the partition its parametrizer's count places it in",
            ),
        }
        OpeningTurn::Over(found)
    }

    /// Builds the branch of `found` alone while the build makes progress. A build that waits for
    /// capacity, or waits for a concurrent pass over the partition's decisions to finish building
    /// the same branch, goes on on a task of its own.
    async fn build(
        &self,
        parts: &mut ProcessorParts,
        found: FoundInput,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> OpeningTurn {
        let guard = match parts.begin_building(&found.key, incarnation) {
            BeginProcessorBuild::Claimed(guard) => guard,
            BeginProcessorBuild::InProgress(done) => {
                let attempt = CapacityAttempt::start(CapacityWaits::new(), async move {
                    done.cancelled().await;
                    NewBranchBuild::WaitedForCreation
                });
                return OpeningTurn::GoesOn(BranchOpening {
                    found,
                    accepted_at,
                    stage: OpeningStage::Building {
                        incarnation,
                        build: attempt.detach(),
                    },
                });
            }
            BeginProcessorBuild::AlreadyHeld => {
                self.relays.let_read(parts, &found.key);
                return OpeningTurn::Over(found);
            }
            // A key reaches only a unit that follows its parametrizer's partition, and an absent
            // key only an unparametrized unit. A batch that breaks this finds no part to install
            // into and is refused rather than run outside any branch.
            BeginProcessorBuild::Unavailable => {
                self.refuse(
                    &found,
                    &Report::new(ProcessorBranchTaskError::OwnerDecision {
                        branch: BranchScope::from(&found.key),
                    }),
                );
                return OpeningTurn::Over(found);
            }
        };
        let waits = CapacityWaits::new();
        let executor = self.context.runtime_handle.executor();
        let opening = RetainedStateOpening::ReportingWaits(executor.reporting_waits_to(&waits));
        // The branch follows its unit's held-row ordering, so a change that ends the key reaches every
        // branch of the unit, whether a waiting batch or a restore built it.
        let context = self.context.clone();
        let template = Arc::clone(self.template);
        let key = found.key.clone();
        let mut attempt = CapacityAttempt::start(waits, async move {
            let result = PreparedProcessorBranch::prepare(
                context,
                &template,
                key,
                ProcessorBranchLifetime::Appeared,
                incarnation,
                BranchWasmGeneration::Recorded,
                &opening,
            )
            .await
            .map(Box::new);
            NewBranchBuild::Built { guard, result }
        });
        match attempt.run_until_waiting().await {
            AttemptProgress::Ended => {
                let built = attempt
                    .into_outcome()
                    .verified("the attempt whose build just ended holds its outcome");
                match built {
                    NewBranchBuild::Built { guard, result } => {
                        self.install(parts, &found, incarnation, accepted_at, guard, result);
                    }
                    NewBranchBuild::WaitedForCreation => {
                        unreachable!("a claimed build completes with NewBranchBuild::Built");
                    }
                }
                OpeningTurn::Over(found)
            }
            AttemptProgress::Waiting => OpeningTurn::GoesOn(BranchOpening {
                found,
                accepted_at,
                stage: OpeningStage::Building {
                    incarnation,
                    build: attempt.detach(),
                },
            }),
        }
    }

    /// Starts the branch built for `found`, records it in the lifetime it was built for, and lets it
    /// read.
    fn install(
        &self,
        parts: &mut ProcessorParts,
        found: &FoundInput,
        incarnation: u64,
        accepted_at: Timestamp,
        guard: PartBuildGuard,
        built: error_stack::Result<Box<PreparedProcessorBranch>, ProcessorBranchTaskError>,
    ) {
        let ProcessorRuntimeContext {
            runtime_handle,
            domain,
            ..
        } = self.context;
        let template = self.template;
        let prepared = match built {
            Ok(prepared) => *prepared,
            Err(error) => {
                drop(guard);
                parts.release_unbuilt(&found.key);
                parts.follow_again(&found.key);
                self.refuse(found, &error);
                return;
            }
        };
        // The partition may have advanced to a newer lifetime while this build waited for
        // capacity. Leave the batch to the present lifetime and drop the late-built part unstarted.
        if parts.contains_key(&found.key) {
            drop(guard);
            self.relays.let_read(parts, &found.key);
            return;
        }
        // Nothing but the opening of its one branch changes which branches an unparametrized unit has
        // while that branch is away.
        if template.parametrizer.is_none() {
            debug_assert_eq!(
                parts.next_lifetime(),
                incarnation,
                "the unit's branches changed while its one branch was built"
            );
        }
        parts.finish_building(
            guard,
            &found.key,
            incarnation,
            accepted_at,
            ProcessorBranchSlot::Live(Box::new(prepared.start(VecDeque::new(), None))),
        );
        // The branch creation transition registers its one metric identity.
        if template.parametrizer.is_none() {
            runtime_handle.observe_branch_created(domain, None, &found.key);
        }
        debug!(
            domain = domain.as_str(),
            processor = template.owner.node.identifier.as_str(),
            scope = %BranchScope::from(&found.key),
            "created processor branch task"
        );
        template.offer_appeared_lifecycle(runtime_handle, domain, parts);
        self.relays.let_read(parts, &found.key);
    }

    /// Refuses `found` as a failure of the processor, so that its source sends it again.
    fn refuse(&self, found: &FoundInput, error: &Report<ProcessorBranchTaskError>) {
        let Some(input) = self.relays.take(found) else {
            return;
        };
        let node = &self.template.owner.node;
        self.context
            .runtime_handle
            .handle_internal_processor_error_for_acks(
                &self.context.domain,
                node.kind,
                &node.identifier,
                input.batch.acks.iter(),
                error,
            );
        drop(input.work);
    }

    /// Refuses `found` because the unit is not where it runs, so that its source sends it again.
    fn turn_away(&self, found: &FoundInput, reason: &'static str) {
        let Some(input) = self.relays.take(found) else {
            return;
        };
        for ack in input.batch.acks.iter() {
            ack.no_ack(reason);
        }
        drop(input.work);
    }

    /// Ends the branch of `found`, whose task ended without being told to, and refuses the batch.
    pub(super) async fn end_unavailable(&self, parts: &mut ProcessorParts, found: &FoundInput) {
        self.refuse(
            found,
            &Report::new(ProcessorBranchTaskError::Unavailable {
                branch: BranchScope::from(&found.key),
            }),
        );
        let Some(slot) = parts.remove(&found.key) else {
            return;
        };
        let ProcessorRuntimeContext {
            runtime_handle,
            domain,
            ..
        } = self.context;
        runtime_handle.observe_branch_removed(
            domain,
            self.template.parametrizer.as_ref(),
            &found.key,
            None,
        );
        if let Some(task) = slot.live() {
            // The task took its last command, so it is ending rather than holding input it took, and
            // is waited for until it has ended.
            stop_processor_branch_task(
                domain,
                &self.template.owner.node.identifier,
                &found.key,
                task,
                ProcessorBranchStopMode::Detach,
                runtime_handle.graceful_task_stop(),
            )
            .await;
        }
    }
}

impl BranchTemplate {
    /// Whether a new branch of this processor offers the processor's lifecycle to its replicas as
    /// the branch is installed: an unparametrized processor's, whose one branch is all of its work.
    /// The unit of every other processor offers the branches that appeared from its loop.
    pub(super) fn offers_lifecycle_as_branches_appear(&self) -> bool {
        self.parametrizer.is_none()
    }

    /// Offer the lifecycle that names the branches just installed among `parts`, when this
    /// processor offers them as they appear.
    ///
    /// An unparametrized processor's one branch is all of its work, and its replicas copy that
    /// branch's state before they hold any lifecycle. A forced recovery continues only the branches
    /// a surviving lifecycle names, so the branch is offered as it appears, and a promoted replica
    /// continues from the copy it holds. The unit's loop stores and offers the new branches of every
    /// other processor whose branches publish state, at most once every publication interval.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an unparametrized processor offers its one branch as the branch is installed"
        )
    )]
    pub(in crate::runtime) fn offer_appeared_lifecycle(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        parts: &ProcessorParts,
    ) {
        if !self.offers_lifecycle_as_branches_appear() {
            return;
        }
        if let Err(error) = publish_branch_lru_snapshot(runtime, domain, self, parts) {
            warn!(
                domain = domain.as_str(),
                processor = self.owner.node.identifier.as_str(),
                error = %format_args!("{error:#}"),
                "failed to offer a new processor branch to its replicas"
            );
        }
    }
}

#[cfg(test)]
#[path = "waiting_input_tests.rs"]
mod tests;
