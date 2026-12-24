//! Prove the order of revisions over every short sequence of passes at full width.

use super::{Outstanding, RevisionInstallation};

const MAX_PASSES: u8 = 4;

/// How one pass ends.
#[derive(Clone, Copy, PartialEq, Eq, kani::Arbitrary)]
enum End {
    Complete,
    Prepare,
    Fail,
}

/// What a sequence of passes did, recorded apart from the production state.
#[derive(Default)]
struct History {
    /// The revision of the last pass that finished.
    installed: Option<u64>,
    /// The revision of the last pass that completed its revision.
    completed: Option<u64>,
    /// How the last pass that began ended.
    last: Option<LastPass>,
}

#[derive(Clone, Copy)]
struct LastPass {
    revision: u64,
    end: End,
}

impl History {
    /// Whether the pass that may switch hostnames of `revision` is the last one that began.
    fn prepared_last(&self, revision: u64) -> bool {
        match self.last {
            Some(last) => last.end == End::Prepare && last.revision == revision,
            None => false,
        }
    }
}

/// Runs up to [`MAX_PASSES`] arbitrary passes, handing `check` the state after each one.
fn run(mut check: impl FnMut(&RevisionInstallation, &History)) -> (RevisionInstallation, History) {
    let mut installation = RevisionInstallation::default();
    let mut history = History::default();
    let passes: u8 = kani::any_where(|passes| *passes <= MAX_PASSES);
    for _ in 0..passes {
        let revision: u64 = kani::any();
        let end: End = kani::any();
        let Some(pass) = installation.begin(revision) else {
            check(&installation, &history);
            continue;
        };
        match end {
            End::Complete => {
                pass.complete();
                history.installed = Some(revision);
                history.completed = Some(revision);
            }
            End::Prepare => {
                pass.prepare();
                history.installed = Some(revision);
            }
            End::Fail => drop(pass),
        }
        history.last = Some(LastPass { revision, end });
        check(&installation, &history);
    }
    (installation, history)
}

#[kani::proof]
#[kani::unwind(6)]
fn a_node_never_goes_back_to_a_revision_it_passed() {
    let mut installed: Option<u64> = None;
    let mut repeated = false;
    let mut advanced_to_max = false;
    let (installation, history) = run(|_, history| {
        if let (Some(before), Some(now)) = (installed, history.installed) {
            kani::assert(before <= now, "the installed revision never falls");
            repeated |= before == now;
            advanced_to_max |= before < now && now == u64::MAX;
        }
        installed = history.installed;
    });

    let asked: u64 = kani::any();
    let admitted = installation.admits(asked);
    match history.installed {
        None => kani::assert(
            admitted,
            "a node that installed nothing admits every revision",
        ),
        Some(installed) => {
            let expected = if history.completed == Some(installed) {
                asked > installed
            } else {
                asked >= installed
            };
            kani::assert(
                admitted == expected,
                "a revision is admitted when something of it is left to install",
            );
        }
    }

    kani::cover!(repeated, "a revision is installed again to complete it");
    kani::cover!(advanced_to_max, "a newer revision is the largest one");
    kani::cover!(
        history.installed.is_none() && asked == 0,
        "revision zero is an ordinary first revision"
    );
    kani::cover!(
        history.installed == Some(u64::MAX) && history.completed.is_none() && admitted,
        "the largest revision is installed again while its hostnames wait"
    );
}

/// The node switches the hostnames of a revision only while the last pass prepared them, and takes a
/// revision for one it runs only when nothing of it is left: never after a pass of it that failed.
#[kani::proof]
#[kani::unwind(6)]
fn only_the_last_pass_lets_its_own_hostnames_switch() {
    let mut refused_kept = false;
    let mut previous: Option<u64> = None;
    let (installation, history) = run(|installation, history| {
        if let Some(LastPass {
            revision,
            end: End::Prepare,
        }) = history.last
        {
            kani::assert(
                installation.outstanding(revision) == Outstanding::Switch,
                "the hostnames the last pass prepared may be switched",
            );
            refused_kept |= previous == Some(revision);
            previous = Some(revision);
        }
    });

    let asked: u64 = kani::any();
    let outstanding = installation.outstanding(asked);
    kani::assert(
        (outstanding == Outstanding::Switch) == history.prepared_last(asked),
        "hostnames are switched only for the revision the last pass prepared them for",
    );
    kani::assert(
        (outstanding == Outstanding::Nothing) != installation.admits(asked),
        "nothing is outstanding exactly for a revision that no pass installs any more",
    );
    if let Some(LastPass {
        revision,
        end: End::Fail,
    }) = history.last
    {
        kani::assert(
            installation.outstanding(revision) == Outstanding::Installation,
            "a revision whose last pass failed is installed again",
        );
    }

    let failed_last = matches!(history.last, Some(LastPass { end: End::Fail, .. }));
    kani::cover!(
        outstanding == Outstanding::Switch,
        "prepared hostnames are switched"
    );
    kani::cover!(
        failed_last && history.installed == Some(asked) && outstanding == Outstanding::Installation,
        "a failed pass leaves a revision whose hostnames were prepared to be installed again"
    );
    kani::cover!(
        history.completed.is_some() && outstanding == Outstanding::Switch,
        "hostnames are prepared after a completed revision"
    );
    kani::cover!(refused_kept, "a refused revision leaves prepared hostnames");
}
