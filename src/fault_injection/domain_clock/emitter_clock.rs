//! Withdrawing the domain clock a running emitter reads and installing it again, for scenarios of
//! an emitter whose clock cannot be read for a while.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The clock each running emitter registered under its name, and the installation a
//!   withdrawal replaced until it is installed again.
//! - **Depends on.** The runtime's bound clock handle and its testing withdrawal.
//! - **Must not know.** Emitter cadences, publication or authority selection.

use nervix_models::EmitterName;

use crate::{
    fault_injection::FaultInjection,
    runtime::{DomainClock, WithdrawnDomainClock},
};

/// The clock one running emitter reads, and the installation a withdrawal replaced.
#[derive(Debug)]
pub(super) struct EmitterClock {
    clock: DomainClock,
    withdrawn: Option<WithdrawnDomainClock>,
}

impl FaultInjection {
    /// Records the clock the emitter task of `emitter` bound, replacing the clock an earlier task
    /// of the emitter registered.
    pub(crate) fn register_emitter_clock(&self, emitter: &EmitterName, clock: &DomainClock) {
        self.inner.domain_clock_hooks.emitter_clocks.insert(
            emitter.as_str().to_ascii_lowercase(),
            EmitterClock {
                clock: clock.clone(),
                withdrawn: None,
            },
        );
    }

    /// Withdraws the clock `emitter` reads on the node that runs it, as a clock whose authority
    /// is unassigned is, until [`Self::install_emitter_clock_again`].
    pub fn withdraw_emitter_clock(&self, emitter: &str) {
        let Some(mut registered) = self
            .inner
            .domain_clock_hooks
            .emitter_clocks
            .get_mut(&emitter.to_ascii_lowercase())
        else {
            panic!("emitter '{emitter}' registered no domain clock");
        };
        assert!(
            registered.withdrawn.is_none(),
            "the clock of emitter '{emitter}' is already withdrawn"
        );
        let withdrawn = registered.clock.withdraw_for_test();
        registered.withdrawn = Some(withdrawn);
    }

    /// Installs the clock withdrawn from `emitter` again.
    pub fn install_emitter_clock_again(&self, emitter: &str) {
        // The map's guard ends with this block, before the clock is installed again.
        let withdrawn = {
            let Some(mut registered) = self
                .inner
                .domain_clock_hooks
                .emitter_clocks
                .get_mut(&emitter.to_ascii_lowercase())
            else {
                panic!("emitter '{emitter}' registered no domain clock");
            };
            registered.withdrawn.take()
        };
        let Some(withdrawn) = withdrawn else {
            panic!("the clock of emitter '{emitter}' is not withdrawn");
        };
        withdrawn.install_again();
    }
}
