//! The step each running scenario is in, published as Cucumber starts and ends it.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The Cucumber writer that publishes the start and the end of every step to the
//!   active-scenario registry, before it hands the event on unchanged.
//! - **Depends on.** Cucumber's event stream and the active-scenario registry.
//! - **Must not know.** What a step does, or how the writers behind it render what they are handed.

use cucumber::{Event, World, Writer, event, parser, writer};

use super::scenario_phase::{ActiveScenario, ScenarioIdentity};

/// A Cucumber writer that publishes which step each scenario is running, and hands every event on
/// to the writer behind it unchanged.
///
/// The writers behind it print scenarios whole and in order, so they hold a scenario's events back
/// until it has ended. The step a scenario never returns from is therefore never printed, and this
/// is the only place that still knows it.
pub(crate) struct StepPublisher<Wr> {
    writer: Wr,
}

impl<Wr> StepPublisher<Wr> {
    /// Publishes the steps of every event `writer` is about to be handed.
    pub(crate) fn new(writer: Wr) -> Self {
        Self { writer }
    }
}

/// Publishes the step `event` starts or ends. Every other event leaves the registry as it is.
fn publish<W>(event: &event::Cucumber<W>) {
    let event::Cucumber::Feature(feature, within) = event else {
        return;
    };
    let (scenario, happened) = match within {
        event::Feature::Scenario(scenario, happened)
        | event::Feature::Rule(_, event::Rule::Scenario(scenario, happened)) => {
            (scenario, happened)
        }
        event::Feature::Started
        | event::Feature::Finished
        | event::Feature::Rule(_, event::Rule::Started | event::Rule::Finished) => return,
    };
    let (step, progress) = match &happened.event {
        event::Scenario::Background(step, progress) | event::Scenario::Step(step, progress) => {
            (step, progress)
        }
        event::Scenario::Started
        | event::Scenario::Hook(..)
        | event::Scenario::Log(_)
        | event::Scenario::Finished => return,
    };
    let identity = ScenarioIdentity {
        feature: feature.name.clone(),
        scenario: scenario.name.clone(),
        line: scenario.position.line,
    };
    match progress {
        event::Step::Started => {
            let text = format!("{}{}", step.keyword, step.value);
            ActiveScenario::step_started(&identity, text, step.position.line);
        }
        event::Step::Passed(..) | event::Step::Skipped | event::Step::Failed(..) => {
            ActiveScenario::step_ended(&identity);
        }
    }
}

impl<W, Wr> Writer<W> for StepPublisher<Wr>
where
    W: World,
    Wr: Writer<W>,
{
    type Cli = Wr::Cli;

    async fn handle_event(
        &mut self,
        event: parser::Result<Event<event::Cucumber<W>>>,
        cli: &Self::Cli,
    ) {
        if let Ok(event) = &event {
            publish(&event.value);
        }
        self.writer.handle_event(event, cli).await;
    }
}

impl<W, Wr> writer::Stats<W> for StepPublisher<Wr>
where
    W: World,
    Wr: writer::Stats<W>,
{
    fn passed_steps(&self) -> usize {
        self.writer.passed_steps()
    }

    fn skipped_steps(&self) -> usize {
        self.writer.skipped_steps()
    }

    fn failed_steps(&self) -> usize {
        self.writer.failed_steps()
    }

    fn retried_steps(&self) -> usize {
        self.writer.retried_steps()
    }

    fn parsing_errors(&self) -> usize {
        self.writer.parsing_errors()
    }

    fn hook_errors(&self) -> usize {
        self.writer.hook_errors()
    }

    fn execution_has_failed(&self) -> bool {
        self.writer.execution_has_failed()
    }
}

/// Every event reaches the writer behind it unchanged and in the order it came in, so this writer
/// is normalized exactly when that one is.
impl<Wr: writer::Normalized> writer::Normalized for StepPublisher<Wr> {}
