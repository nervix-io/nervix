//! Jobs whose charge grows while they run, and the rule that none of them waits for room while it
//! holds any.
//!
//! A synchronous job cannot wait for memory: it runs on a thread, and a thread blocked on a charge
//! held by work queued behind it would never be released. Waiting while holding part of a class is
//! no better on the async side, because a queued charge takes every byte its class frees until it
//! is satisfied, so it can stall behind the very bytes it holds. A job that outgrows its charge
//! therefore gives everything back and reports what it needs; its owner waits for that charge
//! while holding nothing, and runs the job again under it.

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_recovery::Discarded as _;

#[cfg(doc)]
use crate::AdmissionError;
use crate::{
    Cancellation, Charge, CpuForm, DataKind, ExecutionFailure, Executor, INLINE_JOB_BYTES,
    Reservation, Shortfall, memory::GrowthCeiling,
};

/// How one attempt of a job run through [`Executor::run_growing`] ended.
#[derive(Debug)]
pub enum Attempt<T, I> {
    /// The job ran to its end and produced its outcome, which may itself be a failure of the job.
    Finished(T),
    /// The job's budget had no room for the growth it needed. The job hands back its input, which
    /// the attempt left as it found it, and the whole charge it needs, at least, to get further.
    Short { input: I, needed: u64 },
}

impl<T, C, I> Attempt<Result<T, Report<C>>, I> {
    /// The attempt a job's outcome makes: short of room when a growth refusal beneath its failure
    /// says what the job needed (a [`Shortfall`]), and finished with the outcome otherwise.
    pub fn of(outcome: Result<T, Report<C>>, input: I) -> Self {
        let Err(failure) = &outcome else {
            return Self::Finished(outcome);
        };
        match Shortfall::of(failure) {
            Some(needed) => Self::Short { input, needed },
            None => Self::Finished(outcome),
        }
    }
}

/// What a job run through [`Executor::run_growing_beside`] takes of its class.
#[derive(Clone, Copy, Debug)]
pub struct ChargeBeside {
    /// What the job's owner goes on with once the job has ended.
    pub kept: u64,
    /// What the job's first attempt runs under.
    pub initial: u64,
    /// The largest charge the job waits for, with what its owner keeps. It takes a larger one only
    /// when the class has the room at once. Without a limit it waits for any charge that the class
    /// can grant.
    pub longest_wait: Option<u64>,
}

/// What a job run through [`Executor::run_growing_beside`] left to its owner.
#[derive(Debug)]
pub struct GrownBeside<T> {
    /// The job's outcome, which may itself be a failure of the job.
    pub outcome: T,
    /// The charge the owner goes on with.
    pub kept: Reservation,
}

/// What an attempt hands back across the worker boundary: its outcome, and the job itself so the
/// next attempt can run it again.
struct RanAttempt<T, I, J> {
    attempt: Attempt<T, I>,
    job: J,
}

impl Executor {
    /// Run `operation` within an allowance of `charge` ([`Self::reserve_allowance`]), starting from
    /// a share of `initial` bytes.
    ///
    /// An operation that runs short of its share gives everything back, and runs again within a
    /// share of everything it needed and at least twice its last share, which it waits for while
    /// holding nothing. So the operation never waits behind its own charges, a full budget only
    /// holds it back, and an operation that grows step by step runs a few times rather than once
    /// per step. It returns the operation's own outcome, or the refusal of a share larger than the
    /// whole budget.
    pub async fn within_allowance<T, C, F, Fut>(
        &self,
        charge: impl Into<Charge>,
        initial: u64,
        mut operation: F,
    ) -> Result<Result<T, Report<C>>, Report<crate::AdmissionError>>
    where
        F: FnMut(Executor) -> Fut,
        Fut: std::future::Future<Output = Result<T, Report<C>>>,
    {
        let charge = charge.into();
        let mut share = initial;
        loop {
            nervix_primitives::task::consume_budget().await;
            let allowance = self.reserve_allowance(charge, share).await?;
            let watch = allowance.clone();
            let outcome = operation(allowance).await;
            // A charge the operation needed and its share had no room for means the attempt ran
            // short, however the operation reported it: a degraded answer is not the operation's
            // answer. Only a shortfall of the allowance's own kind is one a larger share can end.
            let needed = match watch.allowance_shortfall(charge) {
                Some(needed) => needed,
                None => {
                    let Err(failure) = &outcome else {
                        return Ok(outcome);
                    };
                    let Some(shortfall) = Shortfall::beneath(failure) else {
                        return Ok(outcome);
                    };
                    if shortfall.charge != charge {
                        return Ok(outcome);
                    }
                    shortfall.needed
                }
            };
            outcome.discarded(
                "an attempt that ran short runs again within a larger share; its own outcome is \
                 not the operation's answer",
            );
            drop(watch);
            share = next_charge(share, needed, self.budget_capacity(charge));
        }
    }

    /// The charge of `charge` an operation that ran short of `current` bytes, and was found to
    /// need `needed`, runs again under: everything it needed and at least twice what it had, up to
    /// the most its budget can grant. It is [`Self::within_allowance`]'s own rule, for an owner that
    /// runs its attempts itself.
    pub fn next_share(&self, charge: impl Into<Charge>, current: u64, needed: u64) -> u64 {
        next_charge(current, needed, self.budget_capacity(charge))
    }

    /// Run a CPU job whose charge grows while it runs, without ever waiting for room while holding
    /// any.
    ///
    /// The first attempt runs under a charge of `initial` bytes of `memory`. When the job's budget
    /// has no room for the growth it needs, the job returns [`Attempt::Short`] with its input and
    /// the charge it needs: everything the attempt held goes back to the budget, the executor waits
    /// for the larger charge while holding nothing, and runs the job again under it. A budget that
    /// is full is backpressure for the job, never its failure.
    ///
    /// Under [`CpuForm::BySize`], an attempt whose charge is no larger than an inline job runs
    /// inline, and may not grow beyond [`INLINE_JOB_BYTES`] while it runs: a job that needs more
    /// is short, and its next attempt, under the larger charge, runs behind the semaphore.
    ///
    /// It fails only for a charge larger than its whole budget, which no wait could grant, and once
    /// the executor admits no more work. The caller bounds the waits by dropping the future.
    pub async fn run_growing<I, T, J>(
        &self,
        form: CpuForm,
        memory: impl Into<Charge>,
        initial: u64,
        input: I,
        job: J,
    ) -> Result<T, Report<ExecutionFailure>>
    where
        I: Send + 'static,
        T: Send + 'static,
        J: FnMut(I, Reservation, &Cancellation) -> Attempt<T, I> + Send + 'static,
    {
        let memory = memory.into();
        let mut charge = initial;
        let mut input = input;
        let mut job = job;
        loop {
            nervix_primitives::task::consume_budget().await;
            let reservation = self
                .reserve(memory, charge)
                .await
                .change_context(ExecutionFailure::Admission)?;
            let ran = self.attempt_growing(form, reservation, input, job).await?;
            match ran.attempt {
                Attempt::Finished(outcome) => return Ok(outcome),
                Attempt::Short {
                    input: returned,
                    needed,
                } => {
                    charge = next_charge(charge, needed, self.budget_capacity(memory));
                    input = returned;
                    job = ran.job;
                }
            }
        }
    }

    /// [`Self::run_growing`] for a job whose owner goes on with more bytes of `memory` once the job
    /// has ended, such as the records that wait for the answer to an encoded message.
    ///
    /// Each attempt takes both in one charge, so the owner never waits for room for one of them
    /// while it holds the other. The job runs under its own part of the charge alone: what its
    /// owner keeps is no work of the job, so it decides neither where the job runs nor how far the
    /// job may grow while it runs inline.
    ///
    /// An owner that can go on with less instead, such as a sender with fewer rows, says how large a
    /// charge the job waits for. The charge at the head of a class's line takes every byte that
    /// comes back until it has them all, so a large one holds up everything behind it, and some of
    /// that has to finish before it gives back what it holds. A charge beyond the limit that finds
    /// no room at once fails with [`AdmissionError::BudgetExhausted`] and leaves nothing in line.
    pub async fn run_growing_beside<I, T, J>(
        &self,
        form: CpuForm,
        memory: DataKind,
        charge: ChargeBeside,
        input: I,
        job: J,
    ) -> Result<GrownBeside<T>, Report<ExecutionFailure>>
    where
        I: Send + 'static,
        T: Send + 'static,
        J: FnMut(I, Reservation, &Cancellation) -> Attempt<T, I> + Send + 'static,
    {
        let ChargeBeside {
            kept,
            initial,
            longest_wait,
        } = charge;
        let mut charge = initial;
        let mut input = input;
        let mut job = job;
        loop {
            nervix_primitives::task::consume_budget().await;
            let both = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "a sum past what u64 holds is asked for as the largest share, which no class \
                 grants",
                kept.saturating_add(charge)
            );
            let reserved = match longest_wait {
                Some(longest) if both > longest => self.try_reserve(memory, both),
                Some(_) | None => self.reserve(memory, both).await,
            };
            let reservation = reserved.change_context(ExecutionFailure::Admission)?;
            let (kept, reservation) = reservation
                .split(kept)
                .assured("the charge was taken for what is kept and the job together");
            let ran = self.attempt_growing(form, reservation, input, job).await?;
            match ran.attempt {
                Attempt::Finished(outcome) => return Ok(GrownBeside { outcome, kept }),
                Attempt::Short {
                    input: returned,
                    needed,
                } => {
                    // Whatever the job may grow to shares the class with what its owner keeps.
                    let capacity = self
                        .budget_capacity(memory)
                        .checked_sub(kept.bytes())
                        .assured("the class granted what is kept within its capacity");
                    charge = next_charge(charge, needed, capacity);
                    input = returned;
                    job = ran.job;
                }
            }
        }
    }

    /// One attempt of a growing job under `reservation`.
    ///
    /// An attempt that runs inline because its charge is small may not grow beyond an inline job
    /// while it runs: past that it is short, and runs again behind its semaphore under the larger
    /// charge.
    async fn attempt_growing<I, T, J>(
        &self,
        form: CpuForm,
        mut reservation: Reservation,
        input: I,
        mut job: J,
    ) -> Result<RanAttempt<T, I, J>, Report<ExecutionFailure>>
    where
        I: Send + 'static,
        T: Send + 'static,
        J: FnMut(I, Reservation, &Cancellation) -> Attempt<T, I> + Send + 'static,
    {
        let ceiling = form
            .inline_by_size(reservation.bytes())
            .then(|| GrowthCeiling::new(INLINE_JOB_BYTES));
        if let Some(ceiling) = &ceiling {
            reservation.bound_growth(ceiling);
        }
        let ran = self
            .run(form, reservation, move |reservation, cancellation| {
                let attempt = job(input, reservation, cancellation);
                RanAttempt { attempt, job }
            })
            .await;
        if let Some(ceiling) = &ceiling {
            ceiling.end();
        }
        ran.change_context(ExecutionFailure::Execution)
    }
}

/// The charge an attempt that ran short under `current` bytes runs again under: everything it was
/// found to `need`, and at least twice what it had, up to the `capacity` of the budget it draws
/// from.
///
/// Doubling bounds how often an operation that grows one step at a time runs again: a charge that
/// covered only the step where the attempt ran short would end the next attempt one step later,
/// so the operation would run once per step. A job that reports a need no larger than what it
/// held would meet the same shortfall again, so each attempt asks for more than the last; a need
/// beyond the capacity is asked for as it is, and refused as larger than the budget.
fn next_charge(current: u64, needed: u64, capacity: u64) -> u64 {
    let doubled = match current.checked_mul(2) {
        Some(doubled) => doubled.min(capacity),
        None => capacity,
    };
    let more = current.checked_add(1).assured(
        "a granted charge is at most its budget, which a node's memory bounds far below u64::MAX",
    );
    needed.max(doubled).max(more)
}
