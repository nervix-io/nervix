//! Conformance tests generated from every emitter entity's declaration.
//!
//! Layer: test harness.
//!
//! - **Owns.** The statements each emitter entity's declaration says the grammar accepts, refuses
//!   and completes: its publishing modes, how its body is formed, whether it batches and how
//!   large a batch may grow, its options and its envelope clauses.
//! - **Depends on.** The connector vocabulary's declarations and the composed statement grammar.
//! - **Must not know.** Connector-specific grammar dispatch or runtime planning.
//!
//! Heads, references, locators, options, policies and payload forms all come from the declarations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_models::{
    ChoiceRequirement, CreateEmitter, EmitterBatchContractError, EmitterBatchLegality, EmitterBody,
    EmitterBodyForm, EmitterEntityCapabilities, EmitterEntityKind, EmitterPublishingModeKind,
    EmitterReference, EmitterReferenceKind, EnvelopeClauseKind, Model, OptionDeclaration,
    OptionForm, OptionValue, defined_names,
};
use strum::IntoEnumIterator as _;

use crate::{
    conformance_support::{assert_offers_exactly, created_model, refused},
    statement::suggest_statement,
};

/// The batching clause a generated emitter writes where its entity batches.
const BATCH: &str = "BATCH MAX MESSAGES 10 MAX SIZE 64KiB";

/// The mapping a generated open-column `VALUES` emitter writes.
const QUOTED_VALUES: &str = "VALUES {'id' = id, 'name' = name}";

/// The `VALUES` clause an emitter of `kind` writes for its default (or option-selected) shape:
/// unquoted lower-case keys when the connector declares a closed `VALUES` contract, and quoted
/// column names otherwise.
fn values_body(kind: EmitterEntityKind, option: Option<WrittenOption>) -> String {
    let Some(values) = defined_names(kind.connector()).values_for(kind) else {
        return QUOTED_VALUES.to_owned();
    };
    let shape = match option {
        Some(written) if written.example.contains("HISTOGRAM") && values.shapes.len() > 1 => {
            &values.shapes[1]
        }
        _ => &values.shapes[0],
    };
    let first = shape
        .fields
        .first()
        .expect("every declared closed VALUES shape lists at least one field");
    format!("VALUES {{{} = id}}", first.key)
}

#[test]
fn every_declared_emitter_entity_accepts_the_common_metadata_tail() {
    for kind in EmitterEntityKind::all() {
        crate::conformance_support::assert_entity_labels_tail(&Generated::of(kind).text());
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

/// The option written in the first form `requires` admits: a mode's requirement decides which
/// choice of a required option stands beside it.
fn first_admitted_example(
    option: &OptionDeclaration,
    requires: &[ChoiceRequirement],
) -> &'static str {
    let OptionForm::Choice(choices) = option.form else {
        return first_example(option);
    };
    let Some(requirement) = requires
        .iter()
        .find(|requirement| requirement.option == option.keywords)
    else {
        return first_example(option);
    };
    let Some(admitted) = choices
        .iter()
        .find(|choice| requirement.accepts(choice.name))
    else {
        panic!("{} declares no choice its mode admits", option.keywords);
    };
    admitted.example
}

/// An option a generated statement writes besides its required ones: its keywords and the option
/// written in full.
#[derive(Debug, Clone, Copy)]
struct WrittenOption {
    keywords: &'static str,
    example: &'static str,
}

/// The declared reference, locator and required entity options, before MODE.
fn reference(kind: EmitterEntityKind) -> String {
    destination(kind, None, &[])
}

/// The declared reference and locator, then the entity's options in declared order: every required
/// one in the first form `requires` admits, and `written` in its declared place, or after them
/// where only another entity declares it.
fn destination(
    kind: EmitterEntityKind,
    written: Option<WrittenOption>,
    requires: &[ChoiceRequirement],
) -> String {
    let declared = EmitterEntityCapabilities::of(kind);
    let mut words = vec![through_locator(kind)];
    let mut placed = false;
    for option in declared.options {
        if let Some(written) = written
            && written.keywords == option.keywords
        {
            words.push(written.example.to_owned());
            placed = true;
            continue;
        }
        if option.is_required() {
            words.push(first_admitted_example(option, requires).to_owned());
        }
    }
    if let Some(written) = written
        && !placed
    {
        words.push(written.example.to_owned());
    }
    words.join(" ")
}

/// The bodies an emitter of `kind` may write after its publishing mode.
fn bodies(kind: EmitterEntityKind, option: Option<WrittenOption>) -> Vec<String> {
    match EmitterEntityCapabilities::of(kind).body {
        EmitterBodyForm::Codec => vec!["ENCODE USING events_codec".to_owned()],
        EmitterBodyForm::CodecOrWithoutBody => {
            vec![
                "ENCODE USING events_codec".to_owned(),
                "WITHOUT BODY".to_owned(),
            ]
        }
        EmitterBodyForm::Values => vec![values_body(kind, option)],
        EmitterBodyForm::Native => vec![String::new()],
    }
}

/// The bodies no emitter of `form` may write.
fn refused_bodies(form: EmitterBodyForm) -> Vec<&'static str> {
    match form {
        EmitterBodyForm::Codec => vec!["", "WITHOUT BODY"],
        EmitterBodyForm::CodecOrWithoutBody => vec![""],
        EmitterBodyForm::Values | EmitterBodyForm::Native => {
            vec!["ENCODE USING events_codec", "WITHOUT BODY"]
        }
    }
}

/// Whether an emitter whose batching is `legality` may write the batching clause, and whether it
/// may leave it out.
fn batching(legality: EmitterBatchLegality) -> Vec<bool> {
    match legality {
        EmitterBatchLegality::Required { .. } => vec![true],
        EmitterBatchLegality::Optional { .. } => vec![false, true],
        EmitterBatchLegality::Unavailable { .. } => vec![false],
    }
}

/// One emitter statement of an entity, rendered from what its entity declares.
struct Generated {
    kind: EmitterEntityKind,
    /// An option written besides the destination's required options.
    option: Option<WrittenOption>,
    mode: Option<&'static str>,
    /// The option choices `mode` needs written beside it.
    requires: &'static [ChoiceRequirement],
    body: String,
    /// An envelope clause or a property set written after the body.
    envelope: Option<&'static str>,
    batch: Option<String>,
}

impl Generated {
    /// An emitter of `kind` in its first declared publishing mode (if any) and its first body.
    fn of(kind: EmitterEntityKind) -> Self {
        let declared = EmitterEntityCapabilities::of(kind);
        let mode = declared.publishing_modes.first();
        let Some(body) = bodies(kind, None).into_iter().next() else {
            panic!("every body form writes some body");
        };
        let batch = match declared.batch {
            EmitterBatchLegality::Required { .. } => Some(BATCH.to_owned()),
            EmitterBatchLegality::Optional { .. } | EmitterBatchLegality::Unavailable { .. } => {
                None
            }
        };
        Self {
            kind,
            option: None,
            mode: mode.map(|mode| mode.kind.example()),
            requires: mode.map_or(&[], |mode| mode.requires),
            body,
            envelope: None,
            batch,
        }
    }

    /// The statement up to the end of its destination (before `MODE` or its body).
    fn through_destination(&self) -> String {
        let before_mode = self
            .option
            .filter(|option| !self.written_after_body(option));
        format!(
            "CREATE {} EMITTER generated FROM events TO {}",
            self.kind.phrase(),
            destination(self.kind, before_mode, self.requires)
        )
    }

    /// The statement up to the publishing mode `MODE` introduces.
    fn through_mode(&self) -> String {
        format!("{} MODE ", self.through_destination())
    }

    /// Whether the statement writes `option` after its body: a direct `VALUES` emitter writes its
    /// optional options there, and every required option before `MODE`.
    fn written_after_body(&self, option: &WrittenOption) -> bool {
        let declared = EmitterEntityCapabilities::of(self.kind);
        if declared.body != EmitterBodyForm::Values {
            return false;
        }
        let Some(declaration) = declared.option(option.keywords) else {
            return true;
        };
        !declaration.is_required()
    }

    fn text(&self) -> String {
        let mut words = match self.mode {
            Some(mode) => vec![format!("{}{mode}", self.through_mode())],
            None => vec![self.through_destination()],
        };
        if !self.body.is_empty() {
            words.push(self.body.to_owned());
        }
        if let Some(option) = self.option.filter(|option| self.written_after_body(option)) {
            words.push(option.example.to_owned());
        }
        if let Some(envelope) = self.envelope {
            words.push(envelope.to_owned());
        }
        if let Some(batch) = &self.batch {
            words.push(batch.clone());
        }
        words.push("FLUSH IMMEDIATE;".to_owned());
        words.join(" ")
    }

    /// The emitter the statement declares, which the grammar must accept.
    fn parse(&self) -> CreateEmitter {
        let text = self.text();
        let Some(Model::Emitter(emitter)) = created_model(&text) else {
            panic!("the grammar refuses what {} declares: {text}", self.kind);
        };
        assert_eq!(emitter.connector.kind(), self.kind, "{text}");
        emitter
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

/// Whether `body` is the body the statement wrote.
fn wrote(body: &EmitterBody, written: &str) -> bool {
    match body {
        EmitterBody::Codec { .. } => written.starts_with("ENCODE USING"),
        EmitterBody::WithoutBody => written == "WITHOUT BODY",
        EmitterBody::Values => written.starts_with("VALUES"),
        EmitterBody::Client => written.is_empty(),
    }
}

/// Every option any emitter entity declares, written in each of its forms, by its keywords.
fn every_option_example() -> BTreeMap<&'static str, Vec<&'static str>> {
    let mut examples: BTreeMap<&'static str, Vec<&'static str>> = BTreeMap::new();
    for kind in EmitterEntityKind::all() {
        for option in EmitterEntityCapabilities::of(kind).options {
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
fn every_destination_writes_the_declared_locator_and_required_options() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        let destination = reference(kind);
        if let Some(locator) = declared.locator {
            assert!(
                destination.contains(&locator.example()),
                "{kind}: {destination} misses {}",
                locator.example()
            );
        }
        for option in declared.options {
            if option.is_required() {
                assert!(
                    destination.contains(first_example(option)),
                    "{kind}: {destination} misses {}",
                    option.keywords
                );
            }
        }
    }
}

#[test]
fn every_declared_mode_body_and_batching_parses_into_its_kind() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        if declared.publishing_modes.is_empty() {
            for body in bodies(kind, None) {
                for batched in batching(declared.batch) {
                    let generated = Generated {
                        mode: None,
                        requires: &[],
                        body: body.clone(),
                        batch: batched.then(|| BATCH.to_owned()),
                        ..Generated::of(kind)
                    };
                    let emitter = generated.parse();
                    let text = generated.text();
                    assert_eq!(emitter.connector.publishing().kind(), None, "{text}");
                    assert!(wrote(&emitter.body, &body), "{text}");
                    assert_eq!(emitter.batch.is_some(), batched, "{text}");
                    assert!(emitter.validate_batch().is_ok(), "{text}");
                }
            }
            continue;
        }
        for mode in declared.publishing_modes {
            for body in bodies(kind, None) {
                for batched in batching(declared.batch) {
                    let generated = Generated {
                        mode: Some(mode.kind.example()),
                        requires: mode.requires,
                        body: body.clone(),
                        batch: batched.then(|| BATCH.to_owned()),
                        ..Generated::of(kind)
                    };
                    let emitter = generated.parse();
                    let text = generated.text();
                    assert_eq!(
                        emitter.connector.publishing().kind(),
                        Some(mode.kind),
                        "{text}"
                    );
                    assert!(wrote(&emitter.body, &body), "{text}");
                    assert_eq!(emitter.batch.is_some(), batched, "{text}");
                    assert!(emitter.validate_batch().is_ok(), "{text}");
                }
            }
        }
    }
}

#[test]
fn a_declared_storage_reference_is_preserved_for_planning() {
    for kind in EmitterEntityKind::all() {
        if let EmitterReferenceKind::StorageClient(_) =
            EmitterEntityCapabilities::of(kind).reference
        {
            let emitter = Generated::of(kind).parse();
            let EmitterReference::StorageClient(client) = emitter.connector.reference() else {
                panic!("{kind} must retain a storage client reference");
            };
            assert_eq!(client.as_str(), "destination_client");
        }
    }
}

#[test]
fn every_declared_option_parses_in_each_of_its_forms() {
    for kind in EmitterEntityKind::all() {
        for option in EmitterEntityCapabilities::of(kind).options {
            if option.is_required() {
                continue;
            }
            for example in option.examples() {
                let generated = Generated {
                    option: Some(WrittenOption {
                        keywords: option.keywords,
                        example,
                    }),
                    ..Generated::of(kind)
                };
                generated.parse();
            }
        }
    }
}

#[test]
fn a_batch_larger_than_the_declared_maximum_is_refused_by_the_batching_contract() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        let (EmitterBatchLegality::Required {
            maximum: Some(maximum),
        }
        | EmitterBatchLegality::Optional {
            maximum: Some(maximum),
        }) = declared.batch
        else {
            continue;
        };
        let at_maximum = Generated {
            batch: Some(format!("BATCH MAX MESSAGES 10 MAX SIZE {maximum}")),
            ..Generated::of(kind)
        };
        assert!(at_maximum.parse().validate_batch().is_ok());
        let above = Generated {
            batch: Some(format!(
                "BATCH MAX MESSAGES 10 MAX SIZE {}B",
                maximum.bytes().get() + 1
            )),
            ..Generated::of(kind)
        };
        let error = above
            .parse()
            .validate_batch()
            .expect_err("a batch above the destination's maximum breaks the contract");
        assert!(
            matches!(
                error.current_context(),
                EmitterBatchContractError::SizeAboveEmitterMaximum { .. }
            ),
            "{error:?}"
        );
    }
}

#[test]
fn a_publishing_mode_the_entity_does_not_declare_is_refused() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        let mut declared_spellings = Vec::new();
        for mode in declared.publishing_modes {
            declared_spellings.push(mode.kind.example());
        }
        for mode in EmitterPublishingModeKind::iter() {
            // A kind spelled as a declared one, such as an application acknowledgement written
            // like a broker's, reads as the declared one.
            if declared_spellings.contains(&mode.example()) {
                continue;
            }
            let generated = Generated {
                mode: Some(mode.example()),
                ..Generated::of(kind)
            };
            generated.assert_refused(&format!("MODE {}", mode.label()));
        }
    }
}

#[test]
fn a_publishing_mode_beside_a_choice_it_does_not_admit_is_refused() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        for mode in declared.publishing_modes {
            for requirement in mode.requires {
                let Some(option) = declared.option(requirement.option) else {
                    panic!("{kind} requires an option it does not declare");
                };
                let OptionForm::Choice(choices) = option.form else {
                    panic!("{kind} requires a choice of {}", option.keywords);
                };
                for choice in choices {
                    if requirement.accepts(choice.name) {
                        continue;
                    }
                    let generated = Generated {
                        mode: Some(mode.kind.example()),
                        requires: mode.requires,
                        option: Some(WrittenOption {
                            keywords: option.keywords,
                            example: choice.example,
                        }),
                        ..Generated::of(kind)
                    };
                    generated.assert_refused(&format!(
                        "MODE {} beside {}",
                        mode.kind.label(),
                        choice.example
                    ));
                }
            }
        }
    }
}

#[test]
fn a_body_the_entity_does_not_declare_is_refused() {
    for kind in EmitterEntityKind::all() {
        for body in refused_bodies(EmitterEntityCapabilities::of(kind).body) {
            let generated = Generated {
                body: body.to_owned(),
                ..Generated::of(kind)
            };
            generated.assert_refused(&format!("the body `{body}`"));
        }
    }
}

#[test]
fn a_batching_clause_the_entity_does_not_admit_is_refused() {
    for kind in EmitterEntityKind::all() {
        match EmitterEntityCapabilities::of(kind).batch {
            EmitterBatchLegality::Required { .. } => Generated {
                batch: None,
                ..Generated::of(kind)
            }
            .assert_refused("an emitter without BATCH"),
            EmitterBatchLegality::Unavailable { .. } => Generated {
                batch: Some(BATCH.to_owned()),
                ..Generated::of(kind)
            }
            .assert_refused("BATCH"),
            EmitterBatchLegality::Optional { .. } => {}
        }
    }
}

#[test]
fn an_option_only_another_entity_declares_is_refused() {
    let examples = every_option_example();
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        for (&keywords, written) in &examples {
            if declared.option(keywords).is_some() {
                continue;
            }
            for &example in written {
                let generated = Generated {
                    option: Some(WrittenOption { keywords, example }),
                    ..Generated::of(kind)
                };
                generated.assert_refused(example);
            }
        }
    }
}

#[test]
fn an_envelope_clause_or_property_the_entity_does_not_declare_is_refused() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        for clause in EnvelopeClauseKind::iter() {
            if declared.envelope.contains(&clause) {
                continue;
            }
            let generated = Generated {
                envelope: Some(clause.example()),
                ..Generated::of(kind)
            };
            generated.assert_refused(clause.keywords());
        }
        if defined_names(kind.connector())
            .properties_for(kind)
            .is_empty()
        {
            let generated = Generated {
                envelope: Some("PROPERTIES {'content_type' = 'application/json'}"),
                ..Generated::of(kind)
            };
            generated.assert_refused("PROPERTIES");
        }
    }
}

#[test]
fn every_declared_envelope_clause_is_read_into_the_envelope() {
    for kind in EmitterEntityKind::all() {
        for clause in EmitterEntityCapabilities::of(kind).envelope {
            let emitter = Generated {
                envelope: Some(clause.example()),
                ..Generated::of(kind)
            }
            .parse();
            let mut written = Vec::new();
            for envelope_clause in emitter.envelope.clauses() {
                written.push(envelope_clause.kind());
            }
            assert_eq!(
                written,
                vec![*clause],
                "{kind} declares {}, which its statement writes",
                clause.keywords()
            );
        }
    }
}

#[test]
fn completion_after_the_body_offers_exactly_the_declared_envelope_clauses() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        let generated = Generated::of(kind);
        let mut words = match generated.mode {
            Some(mode) => vec![format!("{}{mode}", generated.through_mode())],
            None => vec![generated.through_destination()],
        };
        if !generated.body.is_empty() {
            words.push(generated.body.to_owned());
        }
        let prefix = format!("{} ", words.join(" "));
        let suggestions = suggest_statement(&prefix, prefix.len());
        for clause in EnvelopeClauseKind::iter() {
            let offered = suggestions
                .iter()
                .any(|suggestion| clause.keywords().starts_with(suggestion.as_str()));
            assert_eq!(
                offered,
                declared.envelope.contains(&clause),
                "completion of `{prefix}` offers {} only where {kind} declares it; it offered \
                 {suggestions:?}",
                clause.keywords()
            );
        }
    }
}

#[test]
fn completion_offers_exactly_the_declared_publishing_modes_the_written_choices_admit() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        for mode in declared.publishing_modes {
            let mut spellings = Vec::new();
            for other in declared.publishing_modes {
                if other.requires == mode.requires {
                    spellings.push(other.kind.example());
                }
            }
            let generated = Generated {
                mode: Some(mode.kind.example()),
                requires: mode.requires,
                ..Generated::of(kind)
            };
            assert_offers_exactly(&generated.through_mode(), &spellings);
        }
    }
}

#[test]
fn completion_after_the_destination_offers_exactly_the_options_that_may_come_next_and_the_mode() {
    for kind in EmitterEntityKind::all() {
        let declared = EmitterEntityCapabilities::of(kind);
        // The destination written so far holds the reference, the locator and the required options
        // before `position`; completion offers every option from there to the next required one,
        // and `MODE` once no required option remains.
        let mut written_destination = through_locator(kind);
        let mut position = 0;
        let mut ends_in_expression = false;
        loop {
            let mut continuations = Vec::new();
            let mut next_required = None;
            for (index, option) in declared.options.iter().enumerate().skip(position) {
                if option.is_required() {
                    continuations.extend(option.examples());
                    next_required = Some(index);
                    break;
                }
                // A direct `VALUES` emitter writes its options after the body.
                if declared.body != EmitterBodyForm::Values {
                    continuations.extend(option.examples());
                }
            }
            if next_required.is_none() {
                if !declared.publishing_modes.is_empty() {
                    continuations.push("MODE");
                } else if declared.body == EmitterBodyForm::Values {
                    continuations.push("VALUES");
                }
            }
            // An expression can go on after its last word, so completion after one offers the
            // expression's continuations too.
            if !ends_in_expression {
                let prefix = format!(
                    "CREATE {} EMITTER generated FROM events TO {written_destination} ",
                    kind.phrase()
                );
                assert_offers_exactly(&prefix, &continuations);
            }
            let Some(index) = next_required else {
                break;
            };
            let option = &declared.options[index];
            written_destination = format!("{written_destination} {}", first_example(option));
            ends_in_expression = matches!(
                option.form,
                OptionForm::Value {
                    value: OptionValue::Expression,
                    ..
                }
            );
            position = index + 1;
        }
        assert_eq!(written_destination, reference(kind), "{kind}");
    }
}

/// The declared reference and locator of `kind`, before any option.
fn through_locator(kind: EmitterEntityKind) -> String {
    let declared = EmitterEntityCapabilities::of(kind);
    let reference = match declared.reference {
        EmitterReferenceKind::Schema => "SCHEMA outgoing".to_owned(),
        EmitterReferenceKind::Endpoint(_) => "destination_endpoint".to_owned(),
        EmitterReferenceKind::Client(_) | EmitterReferenceKind::StorageClient(_) => {
            "destination_client".to_owned()
        }
    };
    match declared.locator {
        Some(locator) => format!("{reference} {}", locator.example()),
        None => reference,
    }
}

#[test]
fn closed_values_and_open_column_values_follow_the_connectors_declaration() {
    for kind in EmitterEntityKind::all() {
        if EmitterEntityCapabilities::of(kind).body != EmitterBodyForm::Values {
            continue;
        }
        match defined_names(kind.connector()).values_for(kind) {
            Some(values) => {
                let first = values.shapes[0]
                    .fields
                    .first()
                    .expect("every closed VALUES shape lists at least one field")
                    .key;
                // Unquoted lower-case declared key parses.
                Generated {
                    body: format!("VALUES {{{first} = id}}"),
                    ..Generated::of(kind)
                }
                .parse();
                // Quoted and upper-case forms are refused.
                Generated {
                    body: format!("VALUES {{'{first}' = id}}"),
                    ..Generated::of(kind)
                }
                .assert_refused("a quoted key in a closed VALUES block");
                Generated {
                    body: format!("VALUES {{{} = id}}", first.to_ascii_uppercase()),
                    ..Generated::of(kind)
                }
                .assert_refused("an upper-case key in a closed VALUES block");
            }
            None => {
                // Database column VALUES stays quoted and refuses unquoted keys.
                Generated {
                    body: QUOTED_VALUES.to_owned(),
                    ..Generated::of(kind)
                }
                .parse();
                Generated {
                    body: "VALUES {id = id}".to_owned(),
                    ..Generated::of(kind)
                }
                .assert_refused("an unquoted key in an open-column VALUES block");
            }
        }
    }
}

#[path = "alter_conformance_tests.rs"]
mod alter;
