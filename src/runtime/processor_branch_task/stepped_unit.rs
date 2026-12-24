//! A processor unit without its loop, for a test that looks after the unit's input itself.
//!
//! Layer: test harness.
//!
//! - **Owns.** The parts, steps and relays of one unit, and the look through the batches that wait
//!   with it, which goes on only when the test asks for it.
//! - **Depends on.** The production decisions about a waiting batch, the opening of its branch and the
//!   steps that change a unit.
//! - **Must not know.** The unit's commands, its restore, the keys it claims and its end, which its
//!   own loop looks after.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::task::{Context, Poll, Waker};

use super::{
    branch_inputs::WaitingLook,
    waiting_input::{Attention, OpeningTurn, WaitingInput},
    *,
};
use crate::runtime::test_fixtures::processor_feed::ProcessorFeed;

pub(in crate::runtime) struct SteppedUnit {
    pub(in crate::runtime) context: ProcessorRuntimeContext,
    pub(in crate::runtime) template: Arc<BranchTemplate>,
    pub(in crate::runtime) parts: ProcessorParts,
    pub(in crate::runtime) steps: UnitSteps,
    pub(in crate::runtime) clock: DomainClock,
    pub(in crate::runtime) relays: Arc<UnitRelays>,
    /// Tells the unit's questions, and those of its branches, that the unit stops.
    pub(in crate::runtime) stop: Arc<watch::Sender<bool>>,
    look: WaitingLook,
}

impl SteppedUnit {
    /// The unit of the unparametrized junction `route_orders`, which reads `orders` and has no branch
    /// yet.
    pub(in crate::runtime) fn of_junction(
        runtime: &Runtime,
        domain: &DomainName,
        orders: &ProcessorFeed,
    ) -> Self {
        let template = Arc::new(junction_branch_template("route_orders", "orders"));
        let parts = ProcessorParts::new(runtime, domain, &template);
        let inputs = vec![orders.input(&template.owner)];
        let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
        Self::new(context, template, parts, inputs)
    }

    /// A unit of `template` that holds `parts` and reads `inputs`.
    pub(in crate::runtime) fn new(
        context: ProcessorRuntimeContext,
        template: Arc<BranchTemplate>,
        parts: ProcessorParts,
        inputs: Vec<(RelayName, RelayBranchReaders)>,
    ) -> Self {
        let ProcessorRuntimeContext {
            runtime_handle,
            domain,
            ..
        } = &context;
        let (stop, stopped) = watch::channel(false);
        let question = match &template.parametrizer {
            Some(parametrizer) => Some(Arc::new(BranchQuestion {
                runtime: runtime_handle.clone(),
                domain: domain.clone(),
                parametrizer: parametrizer.clone(),
                stop: stopped,
            })),
            None => None,
        };
        let counters = runtime_handle.unit_quiesce_counters(domain, template.owner.clone());
        let relays = Arc::new(UnitRelays::new(inputs, counters, question));
        let clock = runtime_handle
            .bind_domain_clock(domain)
            .assured("the test installs the domain's running clock");
        Self {
            look: relays.look(),
            context,
            template,
            parts,
            steps: UnitSteps::new(),
            clock,
            relays,
            stop: Arc::new(stop),
        }
    }

    /// Counts the work of the unit's node.
    pub(in crate::runtime) fn counters(&self) -> Arc<NodeQuiesceCounters> {
        self.context
            .runtime_handle
            .unit_quiesce_counters(&self.context.domain, self.template.owner.clone())
    }

    /// Looks after every batch that waits with the unit now, as the unit's loop does when it has
    /// nothing else to do: a branch that may read begins to, and a missing branch is opened. A unit
    /// whose steps pause its input looks after none.
    pub(in crate::runtime) async fn look_after_input(&mut self) {
        if self.steps.pauses_input() {
            return;
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let polled = self
                .relays
                .poll_waiting(&self.look, &Context::from_waker(Waker::noop()));
            let Poll::Ready(Some(found)) = polled else {
                return;
            };
            let input = WaitingInput {
                context: &self.context,
                template: &self.template,
                relays: &self.relays,
            };
            match input.attend(&self.parts, &self.steps, None, None, &found) {
                Attention::Settled => {}
                Attention::NoClaimFree => {
                    panic!("only a unit that claims keys runs out of claims")
                }
                Attention::Unopened => {
                    let accepted_at = self
                        .clock
                        .snapshot()
                        .assured("the test keeps the domain running while it opens a branch")
                        .now();
                    let mut opening = input.open(&self.parts, found.clone(), accepted_at);
                    loop {
                        nervix_primitives::task::consume_budget().await;
                        let progress = opening.progress().await;
                        match input.go_on(&mut self.parts, opening, progress).await {
                            OpeningTurn::GoesOn(next) => opening = next,
                            OpeningTurn::Over(_) => break,
                            OpeningTurn::Superseded(_) => {
                                panic!(
                                    "the test ends a replaced lifetime before the next one opens"
                                )
                            }
                        }
                    }
                }
                Attention::TaskEnded => input.end_unavailable(&mut self.parts, &found).await,
            }
            self.look.pass(&found);
        }
    }

    /// Looks after everything that waits once more, as the unit's loop does once something that held
    /// a batch back has changed.
    pub(in crate::runtime) async fn look_again(&mut self) {
        self.look.start_over();
        self.look_after_input().await;
    }
}
