//! Conformance tests generated from every ingestor entity's declaration.
//!
//! Layer: test harness.
//!
//! - **Owns.** The statements each ingestor entity's declaration says the grammar accepts, refuses
//!   and completes, rendered from the declaration alone and checked through the composed grammar.
//! - **Depends on.** The connector vocabulary's declarations and the composed statement grammar.
//! - **Must not know.** Any one connector's grammar module, or a Model's fields beyond what a
//!   declaration names.
//!
//! A grammar module that accepts more or less than its entity declares fails here: a mode, a
//! quiesce mode or an option it accepts without a declaration, one it refuses although declared,
//! or completion that offers anything else at a declared position.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{
    ChoiceRequirement, CreateIngestor, DeclaredDelivery, IngestDeliveryKind, IngestQuiesceKind,
    IngestorEntityCapabilities, IngestorEntityKind, IngestorInput, IngestorInstances,
    IngestorInstancingCapability, IngestorReferenceKind, LocatorDeclaration, LocatorName, Model,
    OptionDeclaration, OptionForm, OptionValue,
};
use strum::IntoEnumIterator as _;

use crate::{
    conformance_support::{assert_offers_exactly, created_model, refused},
    parser_support::ParseFromSourceError,
    statement::{parse_statement, suggest_statement},
};

/// The choice a generated statement makes for each option a requirement names, by the option's
/// keywords.
type Chosen = BTreeMap<&'static str, &'static str>;

#[test]
fn every_declared_ingestor_entity_accepts_the_common_metadata_tail() {
    for kind in IngestorEntityKind::all() {
        crate::conformance_support::assert_entity_labels_tail(&Generated::of(kind).text());
    }
}

/// One ingestor statement of an entity, rendered from what its entity declares.
#[derive(Clone)]
struct Generated {
    kind: IngestorEntityKind,
    declared: IngestorEntityCapabilities,
    /// The choices the statement makes for options a requirement names.
    chosen: Chosen,
    /// One option written in full in place of the option's own rendering, by its keywords.
    written: Option<(&'static str, String)>,
    /// One required option the statement leaves out, by its keywords.
    omitted: Option<&'static str>,
    /// Text written after the declared options and before `MODE`.
    foreign: Option<&'static str>,
    /// The locator as the statement writes it, where the entity declares one.
    locator: Option<String>,
    delivery: &'static str,
    /// The `RATE LIMIT` clauses written after the delivery mode, where a test writes any.
    rate_limit: Option<&'static str>,
    quiesce: &'static str,
}

impl Generated {
    /// A statement of `kind` in its first delivery and quiesce modes that require no choice, with
    /// every required option in its first form.
    fn of(kind: IngestorEntityKind) -> Self {
        let declared = IngestorEntityCapabilities::of(kind);
        let delivery = unconditional_delivery(&declared);
        let quiesce = unconditional_quiesce(&declared);
        Self {
            kind,
            declared,
            chosen: Chosen::new(),
            written: None,
            omitted: None,
            foreign: None,
            locator: declared.locator.as_ref().map(LocatorDeclaration::example),
            delivery: delivery.example,
            rate_limit: None,
            quiesce: quiesce.example(),
        }
    }

    /// This statement, making the first choice each of `requirements` accepts.
    fn choosing(mut self, requirements: &[ChoiceRequirement]) -> Self {
        for requirement in requirements {
            let Some(first) = requirement.choices.first() else {
                panic!("{} requires no choice of {}", self.kind, requirement.option);
            };
            self.chosen.insert(requirement.option, first);
        }
        self
    }

    /// The text of each option the statement writes, in the order its entity declares them.
    fn option_texts(&self) -> Vec<&str> {
        let mut texts = Vec::new();
        for option in self.declared.options {
            if self.omitted == Some(option.keywords) {
                continue;
            }
            if let Some((keywords, example)) = &self.written
                && *keywords == option.keywords
            {
                texts.push(example.as_str());
                continue;
            }
            if let Some(choice) = self.chosen.get(option.keywords) {
                let declared = option
                    .choice(choice)
                    .unwrap_or_else(|| panic!("{} declares no {choice}", option.keywords));
                texts.push(declared.example);
                continue;
            }
            if option.is_required() {
                texts.push(first_example(option));
            }
        }
        texts
    }

    /// Everything the statement writes before `MODE`: its head, its name, the body's reference,
    /// locator and options.
    fn through_options(&self) -> String {
        let mut words = vec![
            format!("CREATE {} INGESTOR generated FROM", self.kind.phrase()),
            reference(&self.declared).to_owned(),
        ];
        if let Some(locator) = &self.locator {
            words.push(locator.clone());
        }
        for text in self.option_texts() {
            words.push(text.to_owned());
        }
        if let Some(foreign) = self.foreign {
            words.push(foreign.to_owned());
        }
        words.join(" ")
    }

    /// The statement up to the instancing form its `INSTANCES` option introduces.
    fn through_instances(&self) -> String {
        const CUT: &str = "INSTANCES __completion__";
        let mut completing = Self {
            written: Some((OptionDeclaration::INSTANCES.keywords, CUT.to_owned())),
            ..self.clone()
        };
        completing.omitted = None;
        let through = completing.through_options();
        let Some(position) = through.find(CUT) else {
            panic!("{} writes its INSTANCES option: {through}", self.kind);
        };
        through[..position + "INSTANCES ".len()].to_owned()
    }

    /// This statement, writing its `INSTANCES` option as `instances`, such as `INSTANCES 2`.
    fn writing_instances(&self, instances: &str) -> Self {
        Self {
            written: Some((OptionDeclaration::INSTANCES.keywords, instances.to_owned())),
            ..self.clone()
        }
    }

    /// The statement up to the delivery mode `MODE` introduces.
    fn through_mode(&self) -> String {
        format!("{} MODE ", self.through_options())
    }

    /// The statement up to the quiesce mode `ON QUIESCE` introduces.
    fn through_quiesce(&self) -> String {
        match self.rate_limit {
            Some(rate_limit) => format!(
                "{}{} {rate_limit} ON QUIESCE ",
                self.through_mode(),
                self.delivery
            ),
            None => format!("{}{} ON QUIESCE ", self.through_mode(), self.delivery),
        }
    }

    fn text(&self) -> String {
        let decode = if decodes(&self.declared) {
            " DECODE USING events_codec"
        } else {
            ""
        };
        format!(
            "{}{}{decode} TO events UNPARAMETRIZED FLUSH IMMEDIATE;",
            self.through_quiesce(),
            self.quiesce
        )
    }

    /// The ingestor the statement declares, which the grammar must accept.
    fn parse(&self) -> CreateIngestor {
        let text = self.text();
        let Some(Model::Ingestor(ingestor)) = created_model(&text) else {
            panic!("the grammar refuses what {} declares: {text}", self.kind);
        };
        assert_eq!(ingestor.input.entity_kind(), self.kind, "{text}");
        ingestor
    }

    /// Checks that the grammar refuses the statement with a diagnostic that says `expected`.
    fn assert_refused_with(&self, expected: &str) {
        let text = self.text();
        let Err(error) = parse_statement(&text) else {
            panic!("the grammar accepts what {} refuses: {text}", self.kind);
        };
        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected a parse error for {text}, got {error:?}");
        };
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message == expected),
            "{expected:?} in {diagnostics:?} for {text}"
        );
    }

    /// Checks that the grammar refuses the statement, which its entity does not declare.
    fn assert_refused(&self, what: &str) {
        let text = self.text();
        assert!(
            refused(&text),
            "the grammar accepts {what}, which {} does not declare: {text}",
            self.kind
        );
    }
}

/// The reference a generated body names: a client, an endpoint, or the schema a producer's
/// batches carry.
fn reference(declared: &IngestorEntityCapabilities) -> &'static str {
    match declared.reference {
        IngestorReferenceKind::Client(_) => "source_client",
        IngestorReferenceKind::Endpoint(_) => "intake",
        IngestorReferenceKind::Schema => "SCHEMA batches",
    }
}

/// Whether the entity's payloads are decoded by a codec. A producer's batches already carry the
/// ingestor's input schema, so the body that names a schema names no codec.
fn decodes(declared: &IngestorEntityCapabilities) -> bool {
    match declared.reference {
        IngestorReferenceKind::Client(_) | IngestorReferenceKind::Endpoint(_) => true,
        IngestorReferenceKind::Schema => false,
    }
}

/// The option written in its first declared form.
fn first_example(option: &OptionDeclaration) -> &'static str {
    match option.form {
        OptionForm::Value { example, .. } => example,
        OptionForm::Choice(choices) => {
            let Some(first) = choices.first() else {
                panic!("{} declares no choice", option.keywords);
            };
            first.example
        }
    }
}

/// The first delivery mode the entity declares that needs no choice written beside it.
fn unconditional_delivery(declared: &IngestorEntityCapabilities) -> &'static DeclaredDelivery {
    let Some(delivery) = declared
        .delivery
        .iter()
        .find(|delivery| delivery.requires.is_empty())
    else {
        panic!("every entity declares a delivery mode that requires no choice");
    };
    delivery
}

/// The first quiesce mode the entity declares that needs no choice written beside it.
fn unconditional_quiesce(declared: &IngestorEntityCapabilities) -> IngestQuiesceKind {
    let Some(quiesce) = declared
        .quiesce
        .iter()
        .find(|quiesce| quiesce.requires.is_empty())
    else {
        panic!("every entity declares a quiesce mode that requires no choice");
    };
    quiesce.kind
}

/// The delivery mode an input's statement names.
fn delivery_kind(input: &IngestorInput) -> IngestDeliveryKind {
    match input {
        IngestorInput::Transport(transport) => transport.source.acknowledgement().kind(),
        IngestorInput::Client(source) => source.mode.kind(),
    }
}

/// Every delivery mode any entity declares, once per spelling, and the three shared spellings.
fn every_delivery_spelling() -> Vec<DeclaredDelivery> {
    let mut spellings = BTreeMap::new();
    for shared in [
        DeclaredDelivery::NO_ACK,
        DeclaredDelivery::ACK_SEQUENTIAL,
        DeclaredDelivery::ACK_PARALLEL,
    ] {
        spellings.insert(shared.example, shared);
    }
    for kind in IngestorEntityKind::all() {
        for delivery in IngestorEntityCapabilities::of(kind).delivery {
            spellings.insert(delivery.example, *delivery);
        }
    }
    spellings.into_values().collect()
}

/// Every combination of choices a statement of the entity can write for the options its delivery
/// modes require, and one combination of no choices for an entity whose modes require none.
fn every_choosing_of_delivery_options(declared: &IngestorEntityCapabilities) -> Vec<Chosen> {
    let mut options = BTreeSet::new();
    for delivery in declared.delivery {
        for requirement in delivery.requires {
            options.insert(requirement.option);
        }
    }
    every_choosing_of(declared, options)
}

/// Every combination of choices a statement of the entity can write for the options its
/// instancing forms require, and one combination of no choices for an entity whose forms require
/// none.
fn every_choosing_of_instancing_options(declared: &IngestorEntityCapabilities) -> Vec<Chosen> {
    let mut options = BTreeSet::new();
    let partitioned = declared
        .instancing
        .requires(IngestorInstances::PerTransportPartition);
    for requirement in partitioned
        .iter()
        .chain(declared.instancing.competing_requires())
    {
        options.insert(requirement.option);
    }
    every_choosing_of(declared, options)
}

/// Every combination of the choices the entity declares for the options opened by `options`.
fn every_choosing_of(
    declared: &IngestorEntityCapabilities,
    options: BTreeSet<&'static str>,
) -> Vec<Chosen> {
    let mut choosings = vec![Chosen::new()];
    for keywords in options {
        let Some(option) = declared.option(keywords) else {
            panic!("a requirement names the undeclared option {keywords}");
        };
        let OptionForm::Choice(choices) = option.form else {
            panic!("a requirement names {keywords}, which declares no choice");
        };
        let mut extended = Vec::new();
        for chosen in &choosings {
            for choice in choices {
                let mut choosing = chosen.clone();
                choosing.insert(keywords, choice.name);
                extended.push(choosing);
            }
        }
        choosings = extended;
    }
    choosings
}

/// Every option any entity declares, written in each of its forms, by its keywords.
fn every_option_example() -> BTreeMap<&'static str, Vec<&'static str>> {
    let mut examples: BTreeMap<&'static str, Vec<&'static str>> = BTreeMap::new();
    for kind in IngestorEntityKind::all() {
        for option in IngestorEntityCapabilities::of(kind).options {
            let written = examples.entry(option.keywords).or_default();
            for example in option.examples() {
                if !written.contains(&example) {
                    written.push(example);
                }
            }
        }
    }
    examples
}

#[test]
fn every_declared_delivery_and_quiesce_mode_parses_into_its_kind() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for delivery in declared.delivery {
            for quiesce in declared.quiesce {
                let generated = Generated {
                    delivery: delivery.example,
                    quiesce: quiesce.kind.example(),
                    ..Generated::of(kind)
                }
                .choosing(delivery.requires)
                .choosing(quiesce.requires);
                if !quiesce.allows_delivery(delivery.kind) {
                    generated.assert_refused("a quiesce mode this delivery cannot honor");
                    continue;
                }
                let ingestor = generated.parse();
                let text = generated.text();
                assert_eq!(delivery_kind(&ingestor.input), delivery.kind, "{text}");
                assert_eq!(ingestor.input.quiesce().kind(), quiesce.kind, "{text}");
                assert!(
                    ingestor.input.supports_quiesce(ingestor.input.quiesce()),
                    "the vocabulary refuses the quiesce mode the grammar accepted: {text}"
                );
                let Some(source) = ingestor.input.transport_entity() else {
                    continue;
                };
                for requirement in delivery.requires.iter().chain(quiesce.requires) {
                    let Some(chosen) = source.chosen(requirement.option) else {
                        panic!("the source answers for {}: {text}", requirement.option);
                    };
                    assert!(requirement.accepts(chosen), "{text}");
                }
            }
        }
    }
}

#[test]
fn every_declared_locator_parses_into_its_kind() {
    for kind in IngestorEntityKind::all() {
        for locator in IngestorEntityCapabilities::locators_of(kind) {
            let generated = Generated {
                locator: Some(locator.example()),
                ..Generated::of(kind)
            };
            generated.parse();
        }
    }
}

#[test]
fn every_declared_option_parses_in_each_of_its_forms() {
    for kind in IngestorEntityKind::all() {
        for option in IngestorEntityCapabilities::of(kind).options {
            for example in option.examples() {
                let generated = Generated {
                    written: Some((option.keywords, example.to_owned())),
                    ..Generated::of(kind)
                };
                generated.parse();
            }
        }
    }
}

#[test]
fn a_delivery_mode_the_entity_does_not_declare_is_refused() {
    let spellings = every_delivery_spelling();
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for spelling in &spellings {
            if declared.declared_delivery(spelling.kind).is_some() {
                continue;
            }
            let generated = Generated {
                delivery: spelling.example,
                ..Generated::of(kind)
            }
            .choosing(spelling.requires);
            generated.assert_refused(&format!("MODE {}", spelling.kind.phrase()));
        }
    }
}

#[test]
fn a_quiesce_mode_the_entity_does_not_declare_is_refused() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for quiesce in IngestQuiesceKind::iter() {
            if declared.declared_quiesce(quiesce).is_some() {
                continue;
            }
            let generated = Generated {
                quiesce: quiesce.example(),
                ..Generated::of(kind)
            };
            generated.assert_refused(&format!("ON QUIESCE {}", quiesce.example()));
        }
    }
}

#[test]
fn a_mode_whose_required_choices_are_not_written_is_refused() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for delivery in declared.delivery {
            if delivery.requires.is_empty() {
                continue;
            }
            let generated = Generated {
                delivery: delivery.example,
                ..Generated::of(kind)
            };
            generated.assert_refused(&format!(
                "MODE {} without {:?}",
                delivery.kind.phrase(),
                delivery.requires
            ));
        }
        for quiesce in declared.quiesce {
            if quiesce.requires.is_empty() {
                continue;
            }
            let generated = Generated {
                quiesce: quiesce.kind.example(),
                ..Generated::of(kind)
            };
            generated.assert_refused(&format!(
                "ON QUIESCE {} without {:?}",
                quiesce.kind.example(),
                quiesce.requires
            ));
        }
    }
}

#[test]
fn an_option_only_another_entity_declares_is_refused() {
    let examples = every_option_example();
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for (keywords, written) in &examples {
            if declared.option(keywords).is_some() {
                continue;
            }
            for example in written {
                let generated = Generated {
                    foreign: Some(example),
                    ..Generated::of(kind)
                };
                generated.assert_refused(example);
            }
        }
    }
}

#[test]
fn a_required_option_cannot_be_left_out() {
    for kind in IngestorEntityKind::all() {
        for option in IngestorEntityCapabilities::of(kind).options {
            if !option.is_required() {
                continue;
            }
            let generated = Generated {
                omitted: Some(option.keywords),
                ..Generated::of(kind)
            };
            generated.assert_refused(&format!("a statement without {}", option.keywords));
        }
    }
}

#[test]
fn an_empty_external_name_is_refused_where_a_name_is_declared() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for locator in IngestorEntityCapabilities::locators_of(kind) {
            let LocatorName::External(_) = locator.name else {
                continue;
            };
            let generated = Generated {
                locator: Some(format!("{} ''", locator.keywords)),
                ..Generated::of(kind)
            };
            generated.assert_refused(&format!("an empty {} name", locator.keywords));
        }
        for option in declared.options {
            for example in empty_names(option) {
                let generated = Generated {
                    written: Some((option.keywords, example)),
                    ..Generated::of(kind)
                };
                generated.assert_refused(&format!("an empty {} name", option.keywords));
            }
        }
    }
}

/// Each form of `option` that writes an external name, with the name left empty.
fn empty_names(option: &OptionDeclaration) -> Vec<String> {
    let mut emptied = Vec::new();
    match option.form {
        OptionForm::Value {
            value: OptionValue::Name(name),
            example,
        } => emptied.push(example.replace(&format!("'{}'", name.example), "''")),
        OptionForm::Value { .. } => {}
        OptionForm::Choice(choices) => {
            for choice in choices {
                if let Some(OptionValue::Name(name)) = choice.value {
                    emptied.push(choice.example.replace(&format!("'{}'", name.example), "''"));
                }
            }
        }
    }
    emptied
}

#[test]
fn completion_offers_exactly_the_delivery_modes_the_written_choices_keep() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for chosen in every_choosing_of_delivery_options(&declared) {
            let mut spellings = Vec::new();
            for delivery in declared.delivery {
                let kept = ChoiceRequirement::all_met(delivery.requires, &|option| {
                    chosen.get(option).copied()
                });
                if kept {
                    spellings.push(delivery.example);
                }
            }
            let generated = Generated {
                chosen,
                ..Generated::of(kind)
            };
            assert_offers_exactly(&generated.through_mode(), &spellings);

            let mut acknowledged = Vec::new();
            for spelling in &spellings {
                if let Some(rest) = spelling.strip_prefix("ACK ") {
                    acknowledged.push(rest);
                }
            }
            if !acknowledged.is_empty() {
                assert_offers_exactly(&format!("{}ACK ", generated.through_mode()), &acknowledged);
            }
        }
    }
}

#[test]
fn completion_offers_exactly_the_quiesce_modes_a_statement_can_name() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        let mut unconditional = Vec::new();
        let mut every = Vec::new();
        let mut requirements = Vec::new();
        for quiesce in declared.quiesce {
            every.push(quiesce.kind.example());
            if quiesce.requires.is_empty() {
                unconditional.push(quiesce.kind.example());
            }
            requirements.extend_from_slice(quiesce.requires);
        }
        assert_offers_exactly(&Generated::of(kind).through_quiesce(), &unconditional);
        if !requirements.is_empty() {
            let meeting = Generated::of(kind).choosing(&requirements);
            assert_offers_exactly(&meeting.through_quiesce(), &every);
        }
    }
}

#[test]
fn completion_names_the_declared_locator_then_the_declared_options() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        let head = format!(
            "CREATE {} INGESTOR generated FROM {} ",
            kind.phrase(),
            reference(&declared)
        );
        let mut after_locator = head.clone();
        let locators = IngestorEntityCapabilities::locators_of(kind);
        if !locators.is_empty() {
            let written: Vec<String> = locators.iter().map(LocatorDeclaration::example).collect();
            let examples: Vec<&str> = written.iter().map(String::as_str).collect();
            assert_offers_exactly(&head, &examples);
        }
        for locator in &locators {
            let label = match locator.name {
                LocatorName::External(name) => name.label,
                LocatorName::Unquoted { label } => label,
            };
            assert_offers_exactly(&format!("{head}{} ", locator.keywords), &[label]);
        }
        if let Some(locator) = declared.locator {
            after_locator = format!("{head}{} ", locator.example());
        }

        let mut first = Vec::new();
        let mut required_seen = false;
        for option in declared.options {
            first.extend(option.examples());
            if option.is_required() {
                required_seen = true;
                break;
            }
        }
        if !required_seen {
            first.push("MODE NO ACK");
        }
        assert_offers_exactly(&after_locator, &first);

        let mut last = Vec::new();
        for option in declared.options.iter().rev() {
            if option.is_required() {
                break;
            }
            last.extend(option.examples());
        }
        last.push("MODE NO ACK");
        assert_offers_exactly(
            &format!("{} ", Generated::of(kind).through_options()),
            &last,
        );
    }
}

#[path = "alter_conformance_tests.rs"]
mod alter;

/// The clauses a generated statement writes after its delivery mode where a test writes one.
const COUNTING_PAUSE: &str = "RATE LIMIT 10 PER 1s BURST 10 PAUSE";
const COUNTING_SKIP: &str = "RATE LIMIT 10 PER 1s BURST 10 SKIP";
const MEASURED_PAUSE: &str = "RATE LIMIT 10 OF payload.bytes PER 1s BURST 10 PAUSE";
const MEASURED_SKIP: &str = "RATE LIMIT 10 OF payload.bytes PER 1s BURST 10 SKIP";
const CLIENT_MEASURED_PAUSE: &str = "RATE LIMIT 10 OF CAST::<U64>(1) PER 1s BURST 10 PAUSE";
const CLIENT_MEASURED_SKIP: &str = "RATE LIMIT 10 OF CAST::<U64>(1) PER 1s BURST 10 SKIP";
const MISSING_BEHAVIOR: &str = "RATE LIMIT 10 PER 1s BURST 10";

#[test]
fn every_declared_delivery_mode_takes_a_rate_limit_exactly_where_it_can_honor_one() {
    use nervix_models::RateLimitBehavior;

    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        let is_client_producer =
            kind == IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer);
        let (measured_pause, measured_skip) = if is_client_producer {
            (CLIENT_MEASURED_PAUSE, CLIENT_MEASURED_SKIP)
        } else {
            (MEASURED_PAUSE, MEASURED_SKIP)
        };
        for delivery in declared.delivery {
            for (clause_text, behavior, measured) in [
                (COUNTING_PAUSE, RateLimitBehavior::Pause, false),
                (COUNTING_SKIP, RateLimitBehavior::Skip, false),
                (measured_pause, RateLimitBehavior::Pause, true),
                (measured_skip, RateLimitBehavior::Skip, true),
            ] {
                let generated = Generated {
                    delivery: delivery.example,
                    rate_limit: Some(clause_text),
                    ..Generated::of(kind)
                }
                .choosing(delivery.requires);
                let Some(refusal) =
                    declared
                        .rate_limit
                        .behavior_refusal(kind, delivery.kind, behavior, measured)
                else {
                    let ingestor = generated.parse();
                    let text = generated.text();
                    let clauses = ingestor.input.rate_limits().clauses();
                    assert_eq!(clauses.len(), 1, "{text}");
                    let clause = &clauses[0];
                    assert_eq!(clause.count.as_str(), "10", "{text}");
                    assert_eq!(clause.measure.is_some(), measured, "{text}");
                    assert_eq!(clause.period, "1s", "{text}");
                    assert_eq!(clause.burst.as_str(), "10", "{text}");
                    assert_eq!(clause.behavior, behavior, "{text}");
                    assert_eq!(ingestor.input.rate_limit_refusal(), None, "{text}");
                    continue;
                };
                generated.assert_refused_with(&refusal.to_string());
            }

            if declared.rate_limit.accepts_in_mode(delivery.kind) {
                let missing = Generated {
                    delivery: delivery.example,
                    rate_limit: Some(MISSING_BEHAVIOR),
                    ..Generated::of(kind)
                }
                .choosing(delivery.requires);
                missing.assert_refused("RATE LIMIT without PAUSE or SKIP");
            }
        }
    }
}

#[test]
fn completion_offers_a_rate_limit_after_exactly_the_modes_that_can_honor_one() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        for delivery in declared.delivery {
            let generated = Generated {
                delivery: delivery.example,
                ..Generated::of(kind)
            }
            .choosing(delivery.requires);
            let prefix = format!("{}{} ", generated.through_mode(), delivery.example);
            let suggestions = suggest_statement(&prefix, prefix.len());
            let accepts = declared.rate_limit.accepts_in_mode(delivery.kind);
            assert_eq!(
                suggestions
                    .iter()
                    .any(|suggestion| suggestion == "RATE LIMIT"),
                accepts,
                "completion of `{prefix}` offers {suggestions:?}"
            );
            assert!(
                suggestions
                    .iter()
                    .any(|suggestion| suggestion == "ON QUIESCE"),
                "completion of `{prefix}` still offers the quiesce clause: {suggestions:?}"
            );
            if accepts {
                let expected_counting: Vec<&str> = declared
                    .rate_limit
                    .allowed_behaviors(delivery.kind)
                    .iter()
                    .map(|behavior| behavior.keyword())
                    .collect();
                assert_offers_exactly(
                    &format!("{prefix}RATE LIMIT 10 PER 1s BURST 10 "),
                    &expected_counting,
                );
                let measure = if kind
                    == IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer)
                {
                    "CAST::<U64>(1)"
                } else {
                    "payload.bytes"
                };
                let expected_measured: &[&str] =
                    if declared.rate_limit.supports_return(delivery.kind) {
                        &["PAUSE", "SKIP"]
                    } else {
                        &["SKIP"]
                    };
                assert_offers_exactly(
                    &format!("{prefix}RATE LIMIT 10 OF {measure} PER 1s BURST 10 "),
                    expected_measured,
                );
            }
        }
        if declared.rate_limit.accepts_in_some_mode() {
            let expected_alter: Vec<&str> = declared
                .rate_limit
                .allowed_behaviors_in_any_mode()
                .iter()
                .map(|behavior| behavior.keyword())
                .collect();
            let alter_head = format!("ALTER {} INGESTOR generated SET RATE LIMIT ", kind.phrase());
            assert_offers_exactly(&format!("{alter_head}10 PER 1s BURST 10 "), &expected_alter);
            let measure = if kind
                == IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer)
            {
                "CAST::<U64>(1)"
            } else {
                "payload.bytes"
            };
            let expected_alter_measured: &[&str] =
                if declared.rate_limit.supports_return_in_some_mode() {
                    &["PAUSE", "SKIP"]
                } else {
                    &["SKIP"]
                };
            assert_offers_exactly(
                &format!("{alter_head}10 OF {measure} PER 1s BURST 10 "),
                expected_alter_measured,
            );
        }
    }
}

/// `INSTANCES` offers the transport-partition form only where the entity's transport keeps
/// partitions, and there only beside the choices the entity declares the form requires. It offers a
/// count beside the choices the entity declares a count above one requires, and wherever it would
/// offer nothing else, since one instance needs no choice. Every other instance-capable entity
/// offers and accepts a count only, and the grammar refuses the transport-partition form there
/// before the registry sees the statement. Beside choices that leave a form's requirement unmet
/// the grammar refuses the form naming the requirement, which is the vocabulary's own refusal, and
/// it reads one instance beside every choice.
#[test]
fn instances_offer_a_partition_form_only_where_the_transport_has_partitions() {
    let competing = IngestorInstances::Count(nonzero_ext::nonzero!(2u64));
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        if declared
            .option(OptionDeclaration::INSTANCES.keywords)
            .is_none()
        {
            continue;
        }
        if !matches!(
            declared.instancing,
            IngestorInstancingCapability::PerTransportPartition { .. }
        ) {
            let completing = Generated::of(kind);
            assert_offers_exactly(&completing.through_instances(), &["instance_count"]);
            completing
                .writing_instances("INSTANCES PER TRANSPORT PARTITION")
                .assert_refused("`INSTANCES PER TRANSPORT PARTITION`");
            continue;
        }
        for chosen in every_choosing_of_instancing_options(&declared) {
            let unmet_beside_chosen = |instances| {
                declared.unmet_instancing(kind, instances, &|option| chosen.get(option).copied())
            };
            let partitioned_unmet = unmet_beside_chosen(IngestorInstances::PerTransportPartition);
            let competing_unmet = unmet_beside_chosen(competing);
            let generated = Generated {
                chosen,
                ..Generated::of(kind)
            };
            let mut offered = Vec::new();
            if partitioned_unmet.is_none() {
                offered.push("PER TRANSPORT PARTITION");
            }
            if competing_unmet.is_none() || partitioned_unmet.is_some() {
                offered.push("instance_count");
            }
            assert_offers_exactly(&generated.through_instances(), &offered);
            for (written, instances, unmet) in [
                (
                    "INSTANCES PER TRANSPORT PARTITION",
                    IngestorInstances::PerTransportPartition,
                    partitioned_unmet,
                ),
                ("INSTANCES 2", competing, competing_unmet),
                ("INSTANCES 1", IngestorInstances::ONE, None),
            ] {
                let statement = generated.writing_instances(written);
                if let Some(unmet) = unmet {
                    statement.assert_refused_with(&unmet.to_string());
                    continue;
                }
                assert_eq!(
                    statement.parse().input.instances(),
                    Some(instances),
                    "{kind} reads `{written}`: {}",
                    statement.text()
                );
            }
        }
    }
}
