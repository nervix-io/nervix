//! The order in which one node installs committed revisions.

#[cfg(kani)]
mod kani_proofs;

/// The newest committed revision a node's runtime installed, and what is left of it.
///
/// A node installs a revision in one pass over all of its domains. A hostname can pass to another
/// domain in that revision, and its next owner cannot answer yet: then the pass prepares the
/// hostname, its previous owner goes on answering, and the node switches the hostname once the next
/// owner is bound. The same revision is installed again to complete it.
///
/// A pass that ends without [`RevisionPass::complete`] or [`RevisionPass::prepare`] failed. It
/// records nothing, so its revision is installed again, but it may have changed what an earlier
/// pass prepared its hostnames from, so none of those is switched any more.
///
/// Before the first pass there is no installed revision, which absence states directly: every value
/// a revision can take, zero and the largest one included, is an ordinary revision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RevisionInstallation {
    installed: Option<InstalledRevision>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InstalledRevision {
    revision: u64,
    hostnames: WaitingHostnames,
}

/// The hostnames an installed revision hands to another domain that the node has not switched yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitingHostnames {
    /// None is left: the node runs everything the revision holds.
    None,
    /// They are prepared from what the node runs now.
    Prepared,
    /// A later pass began and did not finish, so they may no longer match what the node runs.
    Outdated,
}

/// What a node still has to do for one revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outstanding {
    /// Nothing: it runs everything the revision holds, or a newer revision took its place.
    Nothing,
    /// To switch hostnames, which the last pass that began prepared for this very revision, and to
    /// install the revision again afterwards.
    Switch,
    /// To install the revision: no pass has finished it, or a pass that began since failed.
    Installation,
}

/// One pass that installs an admitted revision over all of the node's domains.
///
/// Dropping it records the pass as failed.
#[derive(Debug)]
#[must_use = "a pass that is dropped is recorded as failed"]
pub struct RevisionPass<'a> {
    installation: &'a mut RevisionInstallation,
    revision: u64,
}

impl RevisionInstallation {
    /// Whether the node has something of `revision` left to install: it is newer than the installed
    /// one, or it is the installed one and hostnames of it still wait. An older revision never has.
    pub fn admits(&self, revision: u64) -> bool {
        match self.installed {
            None => true,
            Some(installed) => match installed.hostnames {
                WaitingHostnames::None => revision > installed.revision,
                WaitingHostnames::Prepared | WaitingHostnames::Outdated => {
                    revision >= installed.revision
                }
            },
        }
    }

    /// Begins the pass that installs `revision`, or answers none when [`Self::admits`] refuses it.
    /// Hostnames an earlier pass prepared are not switched from here on.
    pub fn begin(&mut self, revision: u64) -> Option<RevisionPass<'_>> {
        if !self.admits(revision) {
            return None;
        }
        if let Some(installed) = &mut self.installed
            && let WaitingHostnames::Prepared = installed.hostnames
        {
            installed.hostnames = WaitingHostnames::Outdated;
        }
        Some(RevisionPass {
            installation: self,
            revision,
        })
    }

    /// What the node still has to do for `revision`. A failed pass leaves its revision outstanding,
    /// also where an earlier pass had prepared it, so nobody takes it for one the node runs.
    pub fn outstanding(&self, revision: u64) -> Outstanding {
        if !self.admits(revision) {
            return Outstanding::Nothing;
        }
        match self.installed {
            Some(InstalledRevision {
                revision: installed,
                hostnames: WaitingHostnames::Prepared,
            }) if installed == revision => Outstanding::Switch,
            Some(_) | None => Outstanding::Installation,
        }
    }
}

impl RevisionPass<'_> {
    /// Records that the node runs everything the revision holds.
    pub fn complete(self) {
        self.finish(WaitingHostnames::None);
    }

    /// Records that the node runs the revision except for hostnames it prepared, whose previous
    /// owners go on answering until the node switches them.
    pub fn prepare(self) {
        self.finish(WaitingHostnames::Prepared);
    }

    fn finish(self, hostnames: WaitingHostnames) {
        self.installation.installed = Some(InstalledRevision {
            revision: self.revision,
            hostnames,
        });
    }
}

#[cfg(test)]
#[path = "installation_tests.rs"]
mod tests;
