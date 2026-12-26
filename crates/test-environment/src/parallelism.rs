//! Outside the layer order: what a test run may use, as the repository's sizing owner decides it.
//!
//! - **Owns.** The questions a test run asks the sizing owner, `scripts/build_parallelism.py`, as
//!   it starts and while its work waits, and the reading of the owner's answers.
//! - **Depends on.** The owner's answers on its standard output, the workspace root and Tokio's
//!   processes.
//! - **Must not know.** How the owner measures the machine, or what a run does with its grant.

use std::{
    env,
    ffi::{OsStr, OsString},
    io,
    num::{NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use error_stack::Report;
use thiserror::Error;

use crate::workspace_root;

/// The sizing owner every build, lint and test runner of the repository asks how much it may start,
/// relative to the workspace root.
const SIZING_OWNER: &str = "scripts/build_parallelism.py";
/// The interpreter the recipes run the sizing owner with, when the caller names one.
const SIZING_INTERPRETER_ENV: &str = "NERVIX_PARALLELISM_PYTHON";

/// What a test run may use, as the sizing owner decided right before the run started: the CPUs it
/// granted the run in the mode the caller chose, the CPUs the process may run on at all, and
/// whether that grant followed the machine's load.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TestParallelism {
    granted_cpus: NonZeroUsize,
    usable_cpus: NonZeroUsize,
    follows_load: bool,
}

/// A question a test runner asks the sizing owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SizingQuestion {
    /// What the runner may use as it starts.
    Start,
    /// What a running runner whose work waits may add now.
    Growth,
}

impl SizingQuestion {
    /// The owner's operation that answers the question.
    const fn operation(self) -> &'static str {
        match self {
            Self::Start => "cpus",
            Self::Growth => "grow",
        }
    }

    /// The form the owner answers in.
    pub const fn answer_form(self) -> &'static str {
        match self {
            Self::Start => "cpus=<count> usable_cpus=<count> follows_load=<yes|no>",
            Self::Growth => "cpus=<count>",
        }
    }
}

/// Why a test run could not learn what it may use.
#[derive(Debug, Error)]
pub enum SizingError {
    #[error("could not start the sizing owner {owner}")]
    Start { owner: PathBuf },
    #[error("the sizing owner {owner} failed: {status}")]
    Failed {
        owner: PathBuf,
        status: std::process::ExitStatus,
    },
    #[error(
        "the sizing owner {owner} answered {answer:?} instead of `{}`",
        .question.answer_form()
    )]
    Answer {
        owner: PathBuf,
        question: SizingQuestion,
        answer: String,
    },
}

impl TestParallelism {
    /// Ask the sizing owner what the runner `step` may use, right before it starts, given the
    /// memory its work takes for each CPU it is granted. The owner measures the machine in the
    /// mode `NERVIX_PARALLELISM` names, grants a measured run no more CPUs than that memory fits
    /// in, and prints its readings and decision on this process's standard error.
    pub fn from_owner(
        step: &str,
        memory_per_cpu_bytes: NonZeroU64,
    ) -> error_stack::Result<Self, SizingError> {
        Self::ask(
            &sizing_interpreter(),
            &workspace_root().join(SIZING_OWNER),
            step,
            memory_per_cpu_bytes,
        )
    }

    /// Ask the sizing owner how many more CPUs the running runner `step` may add now, while its
    /// work waits: at most one idle beside it, while the checks that admit more measured work pass
    /// and the memory its work takes for that CPU fits, and none otherwise. Only a runner whose
    /// grant follows the load asks.
    pub async fn added_cpus(
        step: &str,
        memory_per_cpu_bytes: NonZeroU64,
    ) -> error_stack::Result<usize, SizingError> {
        Self::ask_added(
            &sizing_interpreter(),
            &workspace_root().join(SIZING_OWNER),
            step,
            memory_per_cpu_bytes,
        )
        .await
    }

    fn ask(
        interpreter: &OsStr,
        owner: &Path,
        step: &str,
        memory_per_cpu_bytes: NonZeroU64,
    ) -> error_stack::Result<Self, SizingError> {
        let question = SizingQuestion::Start;
        let output = sizing_command(interpreter, owner, question, step, memory_per_cpu_bytes)
            .output()
            .map_err(|source| sizing_start_failed(source, owner))?;
        let answer = sizing_answer(owner, &output)?;
        Self::from_answer(&answer).ok_or_else(|| sizing_answer_refused(owner, question, &answer))
    }

    async fn ask_added(
        interpreter: &OsStr,
        owner: &Path,
        step: &str,
        memory_per_cpu_bytes: NonZeroU64,
    ) -> error_stack::Result<usize, SizingError> {
        let question = SizingQuestion::Growth;
        let mut command = tokio::process::Command::from(sizing_command(
            interpreter,
            owner,
            question,
            step,
            memory_per_cpu_bytes,
        ));
        let output = command
            .kill_on_drop(true)
            .output()
            .await
            .map_err(|source| sizing_start_failed(source, owner))?;
        let answer = sizing_answer(owner, &output)?;
        Self::added_from_answer(&answer)
            .ok_or_else(|| sizing_answer_refused(owner, question, &answer))
    }

    fn from_answer(answer: &str) -> Option<Self> {
        let (mut granted_cpus, mut usable_cpus, mut follows_load) = (None, None, None);
        for field in answer.split_whitespace() {
            let (name, value) = field.split_once('=')?;
            let first = match name {
                "cpus" => granted_cpus
                    .replace(value.parse::<NonZeroUsize>().ok()?)
                    .is_none(),
                "usable_cpus" => usable_cpus
                    .replace(value.parse::<NonZeroUsize>().ok()?)
                    .is_none(),
                "follows_load" => follows_load.replace(yes_or_no(value)?).is_none(),
                _ => return None,
            };
            if !first {
                return None;
            }
        }
        Some(Self {
            granted_cpus: granted_cpus?,
            usable_cpus: usable_cpus?,
            follows_load: follows_load?,
        })
    }

    fn added_from_answer(answer: &str) -> Option<usize> {
        let mut fields = answer.split_whitespace();
        let count = fields
            .next()?
            .strip_prefix("cpus=")?
            .parse::<usize>()
            .ok()?;
        if fields.next().is_some() {
            return None;
        }
        Some(count)
    }

    /// The CPUs the sizing owner granted the run.
    pub const fn granted_cpus(self) -> NonZeroUsize {
        self.granted_cpus
    }

    /// Whether the grant followed the machine's load, so the run may ask for more while its work
    /// waits. Only the owner's `measured` mode reads the load; its `full` and `cautious` grants
    /// stay what they were.
    pub const fn follows_load(self) -> bool {
        self.follows_load
    }

    /// The runtime runs one worker on every CPU the process may run on, whatever the owner
    /// granted: the grant sizes how much the suite starts, not the threads that serve it.
    pub const fn tokio_worker_threads(self) -> usize {
        self.usable_cpus.get()
    }

    /// The CPUs the process may run on at all, which bound what the run may ever take.
    pub const fn usable_cpus(self) -> NonZeroUsize {
        self.usable_cpus
    }
}

/// The interpreter the recipes run the sizing owner with.
fn sizing_interpreter() -> OsString {
    env::var_os(SIZING_INTERPRETER_ENV).unwrap_or_else(|| OsString::from("python3"))
}

/// The owner's command that answers `question` for the runner `step`, whose work takes
/// `memory_per_cpu_bytes` for each CPU. Its readings and decision go to this process's standard
/// error.
fn sizing_command(
    interpreter: &OsStr,
    owner: &Path,
    question: SizingQuestion,
    step: &str,
    memory_per_cpu_bytes: NonZeroU64,
) -> Command {
    let mut command = Command::new(interpreter);
    command
        .arg(owner)
        .args([question.operation(), step, "--memory-per-cpu"])
        .arg(memory_per_cpu_bytes.to_string())
        .stdin(Stdio::null())
        .stderr(Stdio::inherit());
    command
}

fn sizing_start_failed(source: io::Error, owner: &Path) -> Report<SizingError> {
    Report::new(source).change_context(SizingError::Start {
        owner: owner.to_path_buf(),
    })
}

/// The answer an owner that ran to completion printed.
fn sizing_answer(
    owner: &Path,
    output: &std::process::Output,
) -> error_stack::Result<String, SizingError> {
    if !output.status.success() {
        return Err(Report::new(SizingError::Failed {
            owner: owner.to_path_buf(),
            status: output.status,
        }));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn sizing_answer_refused(
    owner: &Path,
    question: SizingQuestion,
    answer: &str,
) -> Report<SizingError> {
    Report::new(SizingError::Answer {
        owner: owner.to_path_buf(),
        question,
        answer: answer.to_owned(),
    })
}

/// A yes-or-no field of the owner's answer.
fn yes_or_no(value: &str) -> Option<bool> {
    match value {
        "yes" => Some(true),
        "no" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        ffi::OsStr,
        fs, io,
        num::{NonZeroU64, NonZeroUsize},
        path::PathBuf,
    };

    use super::{SIZING_OWNER, SizingError, SizingQuestion, TestParallelism};
    use crate::workspace_root;

    fn count(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).expect("a test count is non-zero")
    }

    /// The memory a stand-in runner declares for each CPU: 3 GiB.
    const MEMORY_PER_CPU: NonZeroU64 = NonZeroU64::new(3 << 30).expect("three GiB is not zero");

    #[test]
    fn the_owner_answer_names_the_granted_and_usable_cpus_and_whether_they_follow_the_load() {
        let measured = TestParallelism::from_answer("cpus=16 usable_cpus=24 follows_load=yes\n")
            .expect("a complete answer is read");
        let fixed = TestParallelism::from_answer("follows_load=no usable_cpus=24 cpus=24")
            .expect("the fields may come in any order");

        assert_eq!(measured.granted_cpus(), count(16));
        assert_eq!(measured.usable_cpus(), count(24));
        assert_eq!(measured.tokio_worker_threads(), 24);
        assert!(measured.follows_load());
        assert_eq!(fixed.granted_cpus(), count(24));
        assert!(!fixed.follows_load());
        for answer in [
            "",
            "cpus=16 usable_cpus=24",
            "cpus=16 follows_load=yes",
            "usable_cpus=24 follows_load=yes",
            "cpus=0 usable_cpus=24 follows_load=yes",
            "cpus=16 usable_cpus=24 follows_load=maybe",
            "cpus=16 usable_cpus=24 follows_load=yes cpus=8",
            "cpus=16 usable_cpus=24 follows_load=yes follows_load=no",
            "cpus=16 usable_cpus=24 follows_load=yes mode=full",
            "cpus=many usable_cpus=24 follows_load=yes",
            "cpus16 usable_cpus=24 follows_load=yes",
        ] {
            assert_eq!(TestParallelism::from_answer(answer), None, "{answer:?}");
        }
    }

    #[test]
    fn the_owner_growth_answer_names_the_cpus_a_running_run_may_add_and_nothing_else() {
        assert_eq!(TestParallelism::added_from_answer("cpus=5\n"), Some(5));
        assert_eq!(TestParallelism::added_from_answer("cpus=0"), Some(0));
        for answer in [
            "",
            "cpus=",
            "cpus=-1",
            "cpus=many",
            "usable_cpus=5",
            "cpus=5 cpus=6",
            "cpus=5 usable_cpus=24",
            "cpus5",
        ] {
            assert_eq!(
                TestParallelism::added_from_answer(answer),
                None,
                "{answer:?}"
            );
        }
    }

    #[test]
    fn a_run_reads_the_owner_process_answer_and_refuses_any_other_outcome() {
        let directory = tempfile::tempdir().expect("a temporary directory is available");
        let owner = |name: &str, script: &str| -> PathBuf {
            let path = directory.path().join(name);
            fs::write(&path, script).expect("the stand-in owner is written");
            path
        };
        let shell = OsStr::new("sh");
        let answering = owner(
            "answering.sh",
            "test \"$1\" = cpus && test \"$2\" = 'unit step' && test \"$3\" = --memory-per-cpu && \
             test \"$4\" = 3221225472 && echo cpus=3 usable_cpus=8 follows_load=yes\n",
        );
        let parallelism = TestParallelism::ask(shell, &answering, "unit step", MEMORY_PER_CPU)
            .expect("the answer is read");

        assert_eq!(parallelism.granted_cpus(), count(3));
        assert_eq!(parallelism.tokio_worker_threads(), 8);
        assert!(parallelism.follows_load());
        let failed = TestParallelism::ask(
            shell,
            &owner("failing.sh", "exit 3\n"),
            "step",
            MEMORY_PER_CPU,
        )
        .expect_err("an owner that fails gives no answer");
        assert!(matches!(
            failed.current_context(),
            SizingError::Failed { status, .. } if status.code() == Some(3)
        ));
        let garbled = TestParallelism::ask(
            shell,
            &owner("garbled.sh", "echo all of them\n"),
            "step",
            MEMORY_PER_CPU,
        )
        .expect_err("an answer in another form is refused");
        assert!(matches!(
            garbled.current_context(),
            SizingError::Answer { answer, .. } if answer == "all of them\n"
        ));
        let unstarted = TestParallelism::ask(
            OsStr::new("/nonexistent/interpreter"),
            &answering,
            "step",
            MEMORY_PER_CPU,
        )
        .expect_err("an interpreter that cannot start gives no answer");
        assert!(matches!(
            unstarted.current_context(),
            SizingError::Start { .. }
        ));
        assert!(
            unstarted.downcast_ref::<io::Error>().is_some(),
            "the start failure keeps its cause beneath the context: {unstarted:?}"
        );
    }

    #[nervix_primitives::test]
    async fn a_running_run_reads_the_owner_growth_answer_and_refuses_any_other_outcome() {
        let directory = tempfile::tempdir().expect("a temporary directory is available");
        let owner = |name: &str, script: &str| -> PathBuf {
            let path = directory.path().join(name);
            fs::write(&path, script).expect("the stand-in owner is written");
            path
        };
        let shell = OsStr::new("sh");
        let answering = owner(
            "answering.sh",
            "test \"$1\" = grow && test \"$2\" = 'unit step' && test \"$3\" = --memory-per-cpu && \
             test \"$4\" = 3221225472 && echo cpus=4\n",
        );

        let added = TestParallelism::ask_added(shell, &answering, "unit step", MEMORY_PER_CPU)
            .await
            .expect("the answer is read");
        assert_eq!(added, 4);
        let failed = TestParallelism::ask_added(
            shell,
            &owner("failing.sh", "exit 3\n"),
            "step",
            MEMORY_PER_CPU,
        )
        .await
        .expect_err("an owner that fails gives no answer");
        assert!(matches!(
            failed.current_context(),
            SizingError::Failed { status, .. } if status.code() == Some(3)
        ));
        let garbled = TestParallelism::ask_added(
            shell,
            &owner("garbled.sh", "echo cpus=3 usable_cpus=8 follows_load=yes\n"),
            "step",
            MEMORY_PER_CPU,
        )
        .await
        .expect_err("the start answer is not a growth answer");
        assert!(matches!(
            garbled.current_context(),
            SizingError::Answer { question: SizingQuestion::Growth, answer, .. }
                if answer == "cpus=3 usable_cpus=8 follows_load=yes\n"
        ));
        assert!(
            garbled.to_string().ends_with("instead of `cpus=<count>`"),
            "{garbled}"
        );
        let unstarted = TestParallelism::ask_added(
            OsStr::new("/nonexistent/interpreter"),
            &answering,
            "step",
            MEMORY_PER_CPU,
        )
        .await
        .expect_err("an interpreter that cannot start gives no answer");
        assert!(matches!(
            unstarted.current_context(),
            SizingError::Start { .. }
        ));
        assert!(
            unstarted.downcast_ref::<io::Error>().is_some(),
            "the start failure keeps its cause beneath the context: {unstarted:?}"
        );
    }

    #[nervix_primitives::test]
    async fn the_repository_sizing_owner_answers_in_the_forms_a_run_reads() {
        let owner = workspace_root().join(SIZING_OWNER);
        let parallelism = TestParallelism::ask(
            OsStr::new("python3"),
            &owner,
            "test-environment unit test",
            MEMORY_PER_CPU,
        )
        .expect("the sizing owner answers a test run");
        let added = TestParallelism::ask_added(
            OsStr::new("python3"),
            &owner,
            "test-environment unit test",
            MEMORY_PER_CPU,
        )
        .await
        .expect("the sizing owner answers a running test run");

        assert!(parallelism.granted_cpus().get() <= parallelism.tokio_worker_threads());
        assert!(added <= parallelism.usable_cpus().get());
    }
}
