//! Running a restore's steps in order, from the first one not recorded.
//!
//! Layer: control plane.
//!
//! - **Owns.** The order a restore applies its steps in, skipping every step an earlier attempt
//!   recorded, stopping at the first failure, and telling a failure that leaves the restore for
//!   the next leader, or for a run with more room, from one that ends it.
//! - **Depends on.** Where a step takes effect, through [`RestoreSteps`].
//! - **Must not know.** What a step changes, or how it is recorded.
//!
//! A step's record is what makes it happen once: an attempt skips the steps recorded when it
//! began, and a step another attempt recorded since is recorded again without taking effect,
//! because recording is where the effect is decided. So attempts that race, or a new leader that
//! resumes after an old one's proposal still committed, never apply one step's effect twice.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, future::Future};

use nervix_models::{RestoreStep, RestoreStepOutcome, RestoreStepReport};

use crate::application::command_result::{CommandDisposition, CommandResult};

/// Why a step of a restore did not apply.
pub(in crate::application) enum StepFailure {
    /// This node cannot write as the leader: leadership moved, or the leader could not confirm its
    /// lease. The restore stays applying for whichever node leads next, and this is the redirect to
    /// answer with.
    LeadershipLost(Box<CommandResult>),
    /// The step found no room for the memory it needs beside what the restore holds, and recorded
    /// nothing. The restore gives back everything it holds, and runs this step again within `room`
    /// bytes it waited for while holding nothing.
    MissingRoom { room: u64 },
    /// The step failed definitively, for this reason. The steps before it stay applied.
    Failed(String),
    /// The step was refused with a typed command disposition. The steps before it stay applied.
    Rejected {
        disposition: Box<CommandDisposition>,
        reason: String,
    },
}

/// Where a restore's steps take effect.
pub(in crate::application) trait RestoreSteps {
    /// Applies `step` and records it; a step already recorded is recorded again without effect.
    fn apply(&mut self, step: &RestoreStep)
    -> impl Future<Output = Result<(), StepFailure>> + Send;
}

/// How running a restore's steps ended.
pub(in crate::application) enum RestoreRunEnd {
    /// Every step is applied.
    Completed,
    /// This node cannot write as the leader; the restore stays applying.
    LeadershipLost(Box<CommandResult>),
    /// The first step not applied needs `room` bytes of memory the restore waits for before it runs
    /// again.
    MissingRoom { room: u64 },
    /// A step failed definitively, for this reason.
    Failed { step: RestoreStep, reason: String },
    /// A step was refused with a typed command disposition.
    Rejected {
        step: RestoreStep,
        disposition: CommandDisposition,
        reason: String,
    },
}

/// What became of every step, and how the run ended.
pub(in crate::application) struct RestoreRun {
    pub(in crate::application) steps: Vec<RestoreStepReport>,
    pub(in crate::application) end: RestoreRunEnd,
}

/// The steps a run's `reports` show applied, in that run or an earlier one.
pub(in crate::application) fn applied_steps(
    reports: &[RestoreStepReport],
) -> BTreeSet<RestoreStep> {
    let mut applied = BTreeSet::new();
    for report in reports {
        if report.outcome == RestoreStepOutcome::Applied {
            applied.insert(report.step.clone());
        }
    }
    applied
}

/// Applies every step of `steps` not in `recorded`, in order, through `effects`.
pub(in crate::application) async fn run_restore_steps<S: RestoreSteps>(
    steps: &[RestoreStep],
    recorded: &BTreeSet<RestoreStep>,
    effects: &mut S,
) -> RestoreRun {
    let mut reports = Vec::with_capacity(steps.len());
    for step in steps {
        let outcome = if recorded.contains(step) {
            RestoreStepOutcome::Applied
        } else {
            RestoreStepOutcome::NotAttempted
        };
        reports.push(RestoreStepReport {
            step: step.clone(),
            outcome,
        });
    }
    for report in &mut reports {
        nervix_primitives::task::consume_budget().await;
        if report.outcome == RestoreStepOutcome::Applied {
            continue;
        }
        match effects.apply(&report.step).await {
            Ok(()) => report.outcome = RestoreStepOutcome::Applied,
            Err(StepFailure::LeadershipLost(redirect)) => {
                return RestoreRun {
                    steps: reports,
                    end: RestoreRunEnd::LeadershipLost(redirect),
                };
            }
            Err(StepFailure::MissingRoom { room }) => {
                return RestoreRun {
                    steps: reports,
                    end: RestoreRunEnd::MissingRoom { room },
                };
            }
            Err(StepFailure::Failed(reason)) => {
                report.outcome = RestoreStepOutcome::Failed;
                let step = report.step.clone();
                return RestoreRun {
                    steps: reports,
                    end: RestoreRunEnd::Failed { step, reason },
                };
            }
            Err(StepFailure::Rejected {
                disposition,
                reason,
            }) => {
                report.outcome = RestoreStepOutcome::Failed;
                let step = report.step.clone();
                return RestoreRun {
                    steps: reports,
                    end: RestoreRunEnd::Rejected {
                        step,
                        disposition: *disposition,
                        reason,
                    },
                };
            }
        }
    }
    RestoreRun {
        steps: reports,
        end: RestoreRunEnd::Completed,
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::DomainName;

    use super::*;
    use crate::application::model_mutation::command_error;

    fn domain(name: &str) -> DomainName {
        DomainName::parse(name).assured("the test domain is valid")
    }

    fn steps() -> Vec<RestoreStep> {
        vec![
            RestoreStep::Users,
            RestoreStep::CreateDomain(domain("prod")),
            RestoreStep::ImportResources(domain("prod")),
            RestoreStep::ApplyModels(domain("prod")),
        ]
    }

    /// How the one step a recording is told to fail fails.
    #[derive(Clone, Copy)]
    enum Failure {
        LeadershipLost,
        MissingRoom,
        Definitive,
    }

    /// Records every step it applies, and fails the one it is told to.
    struct Recording {
        applied: Vec<RestoreStep>,
        failing: Option<(RestoreStep, Failure)>,
        attempts: usize,
    }

    impl RestoreSteps for Recording {
        async fn apply(&mut self, step: &RestoreStep) -> Result<(), StepFailure> {
            self.attempts += 1;
            if let Some((failing, failure)) = &self.failing
                && failing == step
            {
                return Err(match failure {
                    Failure::LeadershipLost => StepFailure::LeadershipLost(Box::new(
                        command_error("leadership moved".to_string()),
                    )),
                    Failure::MissingRoom => StepFailure::MissingRoom { room: 4096 },
                    Failure::Definitive => StepFailure::Failed("the step failed".to_string()),
                });
            }
            self.applied.push(step.clone());
            Ok(())
        }
    }

    fn recording(failing: Option<(RestoreStep, Failure)>) -> Recording {
        Recording {
            applied: Vec::new(),
            failing,
            attempts: 0,
        }
    }

    fn outcomes(run: &RestoreRun) -> Vec<RestoreStepOutcome> {
        run.steps.iter().map(|report| report.outcome).collect()
    }

    #[nervix_primitives::test]
    async fn a_run_applies_only_the_steps_not_recorded_in_order() {
        let mut effects = recording(None);
        let recorded = BTreeSet::from([RestoreStep::Users]);
        let run = run_restore_steps(&steps(), &recorded, &mut effects).await;
        assert!(matches!(run.end, RestoreRunEnd::Completed));
        assert_eq!(effects.applied, steps()[1..]);
        assert_eq!(outcomes(&run), [RestoreStepOutcome::Applied; 4]);
    }

    #[nervix_primitives::test]
    async fn a_failed_step_ends_the_run_and_leaves_the_rest_unattempted() {
        let failing = RestoreStep::ImportResources(domain("prod"));
        let mut effects = recording(Some((failing.clone(), Failure::Definitive)));
        let run = run_restore_steps(&steps(), &BTreeSet::new(), &mut effects).await;
        assert_eq!(
            outcomes(&run),
            [
                RestoreStepOutcome::Applied,
                RestoreStepOutcome::Applied,
                RestoreStepOutcome::Failed,
                RestoreStepOutcome::NotAttempted,
            ]
        );
        let RestoreRunEnd::Failed { step, reason } = run.end else {
            panic!("the run fails at the failing step");
        };
        assert_eq!(step, failing);
        assert_eq!(reason, "the step failed");
        assert_eq!(effects.attempts, 3);
    }

    #[nervix_primitives::test]
    async fn lost_leadership_leaves_the_restore_for_the_next_leader() {
        let failing = RestoreStep::CreateDomain(domain("prod"));
        let mut effects = recording(Some((failing, Failure::LeadershipLost)));
        let run = run_restore_steps(&steps(), &BTreeSet::new(), &mut effects).await;
        assert!(matches!(run.end, RestoreRunEnd::LeadershipLost(_)));
        assert_eq!(effects.applied, [RestoreStep::Users]);
    }

    #[nervix_primitives::test]
    async fn a_step_without_room_is_the_first_one_the_next_run_applies() {
        let failing = RestoreStep::ApplyModels(domain("prod"));
        let mut effects = recording(Some((failing.clone(), Failure::MissingRoom)));
        let recorded = BTreeSet::from([RestoreStep::Users]);
        let run = run_restore_steps(&steps(), &recorded, &mut effects).await;
        assert!(matches!(run.end, RestoreRunEnd::MissingRoom { room: 4096 }));
        assert_eq!(
            outcomes(&run),
            [
                RestoreStepOutcome::Applied,
                RestoreStepOutcome::Applied,
                RestoreStepOutcome::Applied,
                RestoreStepOutcome::NotAttempted,
            ]
        );
        let recorded = applied_steps(&run.steps);
        assert_eq!(recorded, BTreeSet::from_iter(steps()[..3].iter().cloned()));

        let mut effects = recording(None);
        let run = run_restore_steps(&steps(), &recorded, &mut effects).await;
        assert!(matches!(run.end, RestoreRunEnd::Completed));
        assert_eq!(effects.applied, [failing]);
        assert_eq!(outcomes(&run), [RestoreStepOutcome::Applied; 4]);
    }
}
