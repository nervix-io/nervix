//! Export the current connector declarations for the Plexus manual generator.
//!
//! Layer: tooling.
//! - **Owns.** A one-way JSON projection of the vocabulary for documentation.
//! - **Depends on.** Public connector declarations and their spelling methods.
//! - **Must not know.** Drivers, registry validation or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "exports public declarations for documentation tooling"
    )
)]

use nervix_models::{
    BufferBound, BufferOverflow, ChoiceRequirement, ClientConfigEntity, ClientConfigFile,
    ClientConfigKey, ClientConfigNamespace, ClientConfigOwner, ClientConfigPresence,
    ClientConfigReaders, ClientConfigValue, ClientDeclaration, ClientPooling, ConnectorKind,
    DeclaredBounds, DeclaredPolls, EmitterBatchLegality, EmitterBodyForm,
    EmitterEntityCapabilities, EmitterEntityKind, EmitterInstancingCapability,
    EmitterReferenceKind, ExternalAnswers, ExternalCodeDeclaration, ExternalOutcomeDeclaration,
    HeaderModel, IngestorDrive, IngestorEntityCapabilities, IngestorEntityKind, IngestorHostPolicy,
    IngestorInstances, IngestorInstancingCapability, IngestorReferenceKind, LocatorDeclaration,
    LocatorName, LostInFlightAction, LostInFlightDeclaration, LostInFlightTransports,
    OmittedDeadline, OptionDeclaration, OptionForm, OptionPresence, OptionValue, PollIntakeBatch,
    RateLimitBehavior, RateLimitDeclaration, RateLimitReturn, SYSLOG_FRAME_LIMITS,
    SyslogEmitterEntity, WaitBound, defined_names,
};
use serde_json::{Value, json};
use strum::IntoEnumIterator as _;

#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        library,
        reason = "the documentation command reports output failures through its process exit"
    )
)]
fn main() -> std::io::Result<()> {
    let ingest: Vec<_> = IngestorEntityKind::all().map(ingestor).collect();
    let emit: Vec<_> = EmitterEntityKind::all().map(emitter).collect();
    let mut clients = Vec::new();
    for kind in ConnectorKind::iter() {
        if let Some(declaration) = client(kind) {
            clients.push(declaration);
        }
    }
    let surface = json!({ "ingest": ingest, "emit": emit, "clients": clients });
    serde_json::to_writer_pretty(std::io::stdout().lock(), &surface).map_err(std::io::Error::other)
}

fn locator(declaration: Option<LocatorDeclaration>) -> Option<String> {
    let declaration = declaration?;
    Some(locator_with_label(declaration))
}

/// Every locator a body may write, the declared one first and each alternative after it, or none.
fn locators(declarations: &[LocatorDeclaration]) -> Option<String> {
    if declarations.is_empty() {
        return None;
    }
    let described: Vec<String> = declarations
        .iter()
        .copied()
        .map(locator_with_label)
        .collect();
    Some(described.join(" | "))
}

/// What a synopsis writes after the reference: the one locator a body writes, or its alternatives,
/// of which a body writes exactly one.
fn locator_template(declarations: &[LocatorDeclaration]) -> String {
    let examples: Vec<String> = declarations
        .iter()
        .map(LocatorDeclaration::example)
        .collect();
    match examples.as_slice() {
        [] => String::new(),
        [only] => format!(" {only}"),
        alternatives => format!(" ({})", alternatives.join(" | ")),
    }
}

/// The locator written in full, with the label completion offers for its name.
fn locator_with_label(declaration: LocatorDeclaration) -> String {
    let label = match declaration.name {
        LocatorName::External(name) => name.label,
        LocatorName::Unquoted { label } => label,
    };
    format!("{} ({label})", declaration.example())
}

fn option_value(value: OptionValue) -> String {
    match value {
        OptionValue::Count => "positive count".to_owned(),
        OptionValue::Duration => "duration".to_owned(),
        OptionValue::Text => "string literal".to_owned(),
        OptionValue::Name(name) => format!("string literal checked by {}", name.label),
        OptionValue::Expression => "expression".to_owned(),
        OptionValue::DocumentId => "required STRING expression".to_owned(),
        OptionValue::Marker => "required keyword".to_owned(),
        OptionValue::Mapping => "named expressions".to_owned(),
        OptionValue::RequestHeaders => "named string literals or client secrets".to_owned(),
        OptionValue::Client(connector) => format!("{connector} client"),
        OptionValue::Clause => "composed clause".to_owned(),
        OptionValue::Size => "byte size".to_owned(),
        OptionValue::ResponseArms => "ordered status arms ending with ANY".to_owned(),
        OptionValue::ResponseBodyArms => "how a body is read, then ordered arms ending with ANY, \
                                          some testing the body"
            .to_owned(),
    }
}

fn option(declaration: &OptionDeclaration) -> Value {
    let presence = match declaration.presence {
        OptionPresence::Required => "required".to_owned(),
        OptionPresence::Optional {
            default: Some(value),
        } => format!("optional; default {value}"),
        OptionPresence::Optional { default: None } => "optional; omitted when unset".to_owned(),
    };
    let forms: Vec<_> = match declaration.form {
        OptionForm::Value { value, example } => vec![json!({
            "example": example, "type": option_value(value),
        })],
        OptionForm::Choice(choices) => {
            let mut forms = Vec::new();
            for choice in choices {
                let ty = match choice.value {
                    Some(value) => option_value(value),
                    None => "keyword choice".to_owned(),
                };
                forms.push(json!({ "example": choice.example, "type": ty }));
            }
            forms
        }
    };
    json!({ "keywords": declaration.keywords, "presence": presence, "forms": forms })
}

fn requirements(requirements: &[ChoiceRequirement]) -> String {
    if requirements.is_empty() {
        return String::new();
    }
    format!(
        " (requires {})",
        ChoiceRequirement::conjunction(requirements)
    )
}

/// The choices each instancing form of `instancing` requires, named by its form, such as
/// ` (PER TRANSPORT PARTITION requires OFFSET BY DOMAIN)`. Empty where no form requires any.
fn instancing_requirements(instancing: IngestorInstancingCapability) -> String {
    let forms = [
        ("a count above one", instancing.competing_requires()),
        (
            IngestorInstances::PerTransportPartition.choice(),
            instancing.requires(IngestorInstances::PerTransportPartition),
        ),
    ];
    let mut phrases = Vec::new();
    for (form, requires) in forms {
        if requires.is_empty() {
            continue;
        }
        phrases.push(format!(
            "{form} requires {}",
            ChoiceRequirement::conjunction(requires)
        ));
    }
    if phrases.is_empty() {
        return String::new();
    }
    format!(" ({})", phrases.join("; "))
}

fn ingestor(kind: IngestorEntityKind) -> Value {
    let IngestorEntityCapabilities {
        external_partitions,
        events,
        instancing,
        headers,
        metadata,
        payload,
        host,
        reference: source_reference,
        position_class,
        acknowledgement_confirmation,
        delivery,
        quiesce,
        rate_limit,
        // Read with the entity's alternatives through `IngestorEntityCapabilities::locators_of` below.
        locator: _,
        options: declared_options,
        bounds: declared_bounds,
    } = IngestorEntityCapabilities::of(kind);
    let external_partitions = match external_partitions {
        nervix_models::IngestorExternalPartitions::None => Value::Null,
        nervix_models::IngestorExternalPartitions::Enumerated(field) => json!({
            "metadata": field.name(), "type": field.ty().to_string(),
        }),
    };
    let reference = match source_reference {
        IngestorReferenceKind::Client(connector) => format!("{connector} client"),
        IngestorReferenceKind::Endpoint(endpoint) => format!("{endpoint:?} endpoint"),
        IngestorReferenceKind::Schema => "SCHEMA <schema>".to_owned(),
    };
    // The client kind the entity's statements reference, which reads the client's keys.
    let client = match source_reference {
        IngestorReferenceKind::Client(connector) => json!(connector.keyword()),
        IngestorReferenceKind::Endpoint(_) | IngestorReferenceKind::Schema => Value::Null,
    };
    let declared_locators = IngestorEntityCapabilities::locators_of(kind);
    let modes: Vec<_> = delivery
        .iter()
        .map(|delivery| format!("{}{}", delivery.example, requirements(delivery.requires)))
        .collect();
    let quiesce: Vec<_> = quiesce
        .iter()
        .map(|mode| format!("{}{}", mode.kind.example(), requirements(mode.requires)))
        .collect();
    let metadata: Vec<_> = metadata
        .fields()
        .iter()
        .map(|field| format!("metadata.{}: {} OPTIONAL", field.name(), field.ty()))
        .collect();
    let options: Vec<_> = declared_options.iter().map(option).collect();
    let mut pause = Vec::new();
    let mut skip = Vec::new();
    let mut refused = Vec::new();
    for declared in delivery {
        let behaviors = rate_limit.allowed_behaviors(declared.kind);
        if behaviors.is_empty() {
            refused.push(declared.kind.phrase());
            continue;
        }
        if behaviors.contains(&RateLimitBehavior::Pause) {
            pause.push(declared.kind.phrase());
        }
        if behaviors.contains(&RateLimitBehavior::Skip) {
            skip.push(declared.kind.phrase());
        }
    }
    let rate_limit = json!({
        "class": match rate_limit {
            RateLimitDeclaration::PauseAndSkip {
                returns: RateLimitReturn::Return { .. },
            } => "pause_and_skip_return",
            RateLimitDeclaration::PauseAndSkip {
                returns: RateLimitReturn::BudgetedRead,
            } => "pause_and_skip",
            RateLimitDeclaration::PauseIn {
                returns: RateLimitReturn::Return { .. },
                ..
            } => "pause_in_return",
            RateLimitDeclaration::PauseIn {
                returns: RateLimitReturn::BudgetedRead,
                ..
            } => "pause_in",
            RateLimitDeclaration::SkipOnly { .. } => "skip_only",
            RateLimitDeclaration::Unheld => "unheld",
            RateLimitDeclaration::Paced => "paced",
        },
        "pause": pause,
        "skip": skip,
        "refused": refused,
        "pause_refusal": rate_limit.pause_refusal().map(|reason| reason.reason()),
        "return_guarantee": rate_limit.return_guarantee_in_some_mode(),
    });
    let mut payload_facts = Vec::new();
    for field in payload.fields() {
        let fact = format!("payload.{}: {}", field.name(), field.ty());
        // A fact the entity offers with every codec reads alone; one a codec reading the payload
        // value by value withholds says so.
        if payload.offers_with(*field, true) {
            payload_facts.push(fact);
        } else {
            payload_facts.push(format!(
                "{fact}; refused with a codec that reads the payload value by value"
            ));
        }
    }
    let payload = payload_facts;
    let from = match source_reference {
        IngestorReferenceKind::Schema => "SCHEMA <schema>",
        IngestorReferenceKind::Client(_) => "<client>",
        IngestorReferenceKind::Endpoint(_) => "<endpoint>",
    };
    let decode = match source_reference {
        IngestorReferenceKind::Schema => "",
        IngestorReferenceKind::Client(_) | IngestorReferenceKind::Endpoint(_) => {
            "\n  DECODE USING <codec>"
        }
    };
    let location = locator_template(&declared_locators);
    let template = format!(
        "CREATE {} INGESTOR <name>\n  FROM {from}{location}{}\n  MODE <mode>\n  ON QUIESCE \
         <quiesce>{decode}\n  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;",
        kind.phrase(),
        option_template(declared_options),
    );
    // Each instancing form names the choices it requires, as a mode does.
    let instancing = format!(
        "{}{}",
        instancing.as_ref(),
        instancing_requirements(instancing)
    );
    json!({
        "entity": kind.phrase(), "connector": kind.connector().keyword(), "events": events,
        "instancing": instancing, "external_partitions": external_partitions,
        "payload": payload,
        "reference": reference, "client": client, "locator": locators(&declared_locators),
        "options": options,
        "modes": modes, "quiesce": quiesce, "rate_limit": rate_limit, "metadata": metadata,
        "headers": header_model(headers), "host": host_policy(kind, host),
        "position": position_class.as_ref(),
        "confirmation": acknowledgement_confirmation.as_ref(),
        "external_outcomes": external_outcomes(IngestorEntityCapabilities::external_outcomes_of(kind)),
        "answers": external_answers(IngestorEntityCapabilities::external_answers_of(kind)),
        "bounds": bounds(declared_bounds), "template": template,
    })
}

/// How the host runs every ingestor of `kind`, each part as the matrix states it.
fn host_policy(kind: IngestorEntityKind, policy: IngestorHostPolicy) -> Value {
    let IngestorHostPolicy {
        execution,
        drive,
        resolver,
    } = policy;
    let mut parts = vec![drive.meaning().to_owned()];
    match drive {
        IngestorDrive::Reads { flush } => {
            parts.push(format!("unacknowledged intake flushes {}", flush.meaning()));
        }
        IngestorDrive::Polls(DeclaredPolls { first, batch }) => {
            parts.push(first.meaning().to_owned());
            parts.push(match batch {
                PollIntakeBatch::OneMessage => "a poll answers at most one message".to_owned(),
                PollIntakeBatch::Declared(intake) => format!(
                    "a poll's messages enter in batches of at most {} {}, or of one ingest group \
                     where that holds fewer",
                    intake.messages, intake.unit
                ),
            });
        }
        IngestorDrive::Requests | IngestorDrive::Sessions => {}
    }
    parts.push(format!(
        "input taken in while paused {}",
        IngestorEntityCapabilities::of(kind)
            .quiesced_intake()
            .meaning()
    ));
    json!({
        "every_node": execution.is_every_node(), "drive": drive.as_ref(), "runs": parts,
        "resolver": resolver.meaning(),
    })
}

/// The header model of one side as the matrix states it, or `null` for a side whose messages carry
/// no transport headers. `values` states what carries each typed value, and is `null` for text.
fn header_model(model: Option<HeaderModel>) -> Value {
    let Some(HeaderModel {
        layout,
        names,
        values,
        value_reading,
    }) = model
    else {
        return Value::Null;
    };
    json!({
        "layout": layout.as_ref(), "names": names.as_ref(),
        "layout_meaning": layout.meaning(), "names_meaning": names.meaning(),
        "values": values.carried(), "value_reading": value_reading,
    })
}

/// What an entity's connector holds and how long it waits, each bound written as the matrix
/// states it.
fn bounds(declared: DeclaredBounds) -> Value {
    let DeclaredBounds {
        buffers,
        waits,
        driver_limits,
    } = declared;
    let buffers: Vec<_> = buffers
        .iter()
        .map(|buffer| {
            json!({
                "name": buffer.name.as_str(), "counting": buffer.counting.meaning(),
                "owner": buffer.owner.in_words(),
                "holds": buffer.holds, "bound": buffer_bound(buffer.bound),
            })
        })
        .collect();
    let waits: Vec<_> = waits
        .iter()
        .map(|wait| json!({ "wait": wait.wait, "bound": wait_bound(wait.bound) }))
        .collect();
    let deadline_keys: Vec<_> = declared
        .deadline_keys()
        .into_iter()
        .map(|key| key.name)
        .collect();
    json!({
        "buffers": buffers, "waits": waits, "driver_limits": driver_limits,
        "deadline_keys": deadline_keys,
    })
}

fn buffer_bound(bound: BufferBound) -> String {
    let capacity = bound.capacity_in_words();
    let BufferBound::Bounded {
        capacity: _,
        overflow,
    } = bound
    else {
        return capacity;
    };
    let overflow = match overflow {
        BufferOverflow::Backpressure => "when full, holds back what fills it",
        BufferOverflow::DropAndCount => "when full, drops and counts what does not fit",
        BufferOverflow::DropUncounted => "when full, drops what does not fit without counting it",
        BufferOverflow::FailPublish => "when full, fails the publish for the host to retry",
        BufferOverflow::FailExport => {
            "when exceeded, reports the export's records as unavailable without resending them"
        }
        BufferOverflow::PeerDiscards => {
            "when full, its peer, told this capacity, discards what does not fit instead of \
             sending it"
        }
        BufferOverflow::RefuseRequest => {
            "when full, immediately refuses the request for its sender to retry"
        }
        BufferOverflow::RefuseOversized => {
            "when exceeded, refuses the request as too large; the same request sent again is \
             refused again"
        }
        BufferOverflow::FailPoll => "when exceeded, fails the poll; the next poll reads again",
        BufferOverflow::RefuseUnjudged => {
            "when exceeded, refuses the record or the poll it answers with a limit error"
        }
        BufferOverflow::OmitPayload => {
            "when exceeded, the error reaches its arms without a payload"
        }
        BufferOverflow::RejectValue => {
            "when exceeded, ends the payload at that value as a decode rejection; the values \
             before it stay sent and nothing after it is read"
        }
        BufferOverflow::FailRead => {
            "when exceeded, fails the read and reconnects on the retry policy"
        }
        BufferOverflow::CloseSession => "when exceeded, closes only that peer's session",
        BufferOverflow::StopClient => {
            "when exceeded, stops the instance using the client with a client error"
        }
        BufferOverflow::RejectNewSeries => {
            "when full, rejects a row that would create a new series under the emitter's \
             message-error policy; existing series keep updating"
        }
    };
    format!("{capacity}; {overflow}")
}

fn wait_bound(bound: WaitBound) -> String {
    match bound {
        WaitBound::Key { key, omitted } => {
            let omitted = match omitted {
                OmittedDeadline::Required => "required".to_owned(),
                OmittedDeadline::Default(default) => {
                    format!("{} when omitted", humantime::format_duration(default))
                }
                OmittedDeadline::Unbounded => "unbounded when omitted".to_owned(),
                OmittedDeadline::Derived(rule) => format!("when omitted, {rule}"),
            };
            format!("`{}`; {omitted}", key.name)
        }
        WaitBound::Clause(clause) => format!("`{clause}`"),
        WaitBound::ClientKey { key, rule } => format!("client key `{key}`; {rule}"),
        WaitBound::Fixed(bound) => format!("fixed {}", humantime::format_duration(bound)),
        WaitBound::NodeSetting { setting, expiry } => {
            format!("node setting `--{setting}`; at the bound, {expiry}")
        }
        WaitBound::Driver(default) => format!("driver default, {default}"),
        WaitBound::HostCancellation => "the host's cancellation of the read".to_owned(),
        WaitBound::Unbounded => "unbounded".to_owned(),
    }
}

fn option_template(options: &[OptionDeclaration]) -> String {
    let mut text = String::new();
    for declaration in options {
        let examples = declaration.examples().join(" | ");
        if matches!(
            declaration.form,
            OptionForm::Value {
                value: OptionValue::Marker,
                ..
            }
        ) {
            text.push_str(&format!(" {examples}"));
        } else if declaration.is_required() {
            text.push_str(&format!("\n  ({examples})"));
        } else {
            text.push_str(&format!("\n  [{examples}]"));
        }
    }
    text
}

fn emitter(kind: EmitterEntityKind) -> Value {
    let EmitterEntityCapabilities {
        events,
        instancing,
        headers,
        reference,
        body,
        payload: _,
        batch,
        requires_batch_transformation,
        publishing_modes,
        lost_in_flight,
        locator: declared_locator,
        options,
        envelope,
        external_code,
        bounds: declared_bounds,
    } = EmitterEntityCapabilities::of(kind);
    let properties = defined_names(kind.connector()).properties_for(kind);
    // The client kind the entity's statements reference, which reads the client's keys.
    let client = match reference {
        EmitterReferenceKind::Client(connector) => json!(connector.keyword()),
        EmitterReferenceKind::Endpoint(_)
        | EmitterReferenceKind::Schema
        | EmitterReferenceKind::StorageClient(_) => Value::Null,
    };
    let reference = match reference {
        EmitterReferenceKind::Client(connector) => format!("{connector} client"),
        EmitterReferenceKind::Endpoint(endpoint) => format!("{endpoint} endpoint"),
        EmitterReferenceKind::Schema => "SCHEMA <schema>".to_owned(),
        EmitterReferenceKind::StorageClient(stores) => {
            let names: Vec<_> = stores.iter().map(ToString::to_string).collect();
            format!("{} store and catalog clients", names.join(" | "))
        }
    };
    let (batch, maximum) = match batch {
        EmitterBatchLegality::Required { maximum } => ("required".to_owned(), maximum),
        EmitterBatchLegality::Optional { maximum } => ("optional".to_owned(), maximum),
        EmitterBatchLegality::Unavailable { reason } => (format!("unavailable: {reason}"), None),
    };
    let maximum = maximum.map(|limit| limit.to_string());
    let instancing = match instancing {
        EmitterInstancingCapability::Instances => {
            "INSTANCES <count> | INSTANCES PER PARTITION".to_owned()
        }
        EmitterInstancingCapability::Single { reason } => format!("single: {reason}"),
    };
    let mut modes = Vec::with_capacity(publishing_modes.len());
    for mode in publishing_modes {
        let mut example = format!("{}{}", mode.kind.example(), requirements(mode.requires));
        if lost_in_flight.requires_in_every_transport(mode.kind) {
            let action = LostInFlightAction::Resend.keywords();
            example = format!("{example} ON LOST IN FLIGHT {action}");
        }
        modes.push(example);
    }
    let options: Vec<_> = options.iter().map(option).collect();
    let envelope: Vec<_> = envelope.iter().map(|clause| clause.example()).collect();
    let properties: Vec<_> = properties
        .iter()
        .map(|property| format!("{}: {}", property.name, property.ty))
        .collect();
    let body = match body {
        EmitterBodyForm::Codec => "ENCODE USING <codec>",
        EmitterBodyForm::CodecOrWithoutBody => "ENCODE USING <codec> | WITHOUT BODY",
        EmitterBodyForm::Values => {
            if defined_names(kind.connector()).values_for(kind).is_some() {
                "VALUES { <field> = <expression>, ... }"
            } else {
                "VALUES { '<field>' = <expression>, ... }"
            }
        }
        EmitterBodyForm::Native => "native Arrow output; no codec",
    };
    json!({
        "entity": kind.phrase(), "connector": kind.connector().keyword(), "events": events,
        "reference": reference, "client": client, "locator": locator(declared_locator),
        "options": options,
        "modes": modes, "headers": header_model(headers),
        "instancing": instancing,
        "batch": batch, "batch_maximum": maximum, "body": body,
        "batch_transformation": requires_batch_transformation,
        "envelope": envelope, "properties": properties,
        "external_code": external_code.map(external_code_declaration),
        "external_outcomes": external_outcomes(EmitterEntityCapabilities::external_outcomes_of(kind)),
        "lost_in_flight": lost_in_flight_declaration(lost_in_flight),
        "answers": external_answers(EmitterEntityCapabilities::external_answers_of(kind)),
        "bounds": bounds(declared_bounds), "template": emitter_template(kind, body),
        "value_contract": closed_value_contract(kind), "frame_limits": frame_limits(kind),
        "store_encodings": EmitterEntityCapabilities::store_encodings_of(kind).map(store_encodings),
    })
}

/// How a row store holds each mapped value: every scalar type at the top level and as a list
/// element, successive types with the same encoding stated once.
fn store_encodings(declaration: &'static nervix_models::StoreEncodings) -> Value {
    let list = match declaration.maximum_list_levels() {
        Some(levels) => format!(
            "{}, with at most {levels} lists inside one another",
            declaration.list()
        ),
        None => declaration.list().to_string(),
    };
    json!({
        "top_level": scalar_encodings(declaration.top_levels()),
        "list": list,
        "elements": scalar_encodings(declaration.elements()),
    })
}

fn scalar_encodings(table: &[nervix_models::ScalarEncoding]) -> Vec<String> {
    let mut lines: Vec<(Vec<String>, nervix_models::StoreEncoding)> = Vec::new();
    for entry in table {
        if let Some((scalars, encoding)) = lines.last_mut()
            && *encoding == entry.encoding
        {
            scalars.push(format!("`{}`", entry.scalar));
            continue;
        }
        lines.push((vec![format!("`{}`", entry.scalar)], entry.encoding));
    }
    let mut rendered = Vec::with_capacity(lines.len());
    for (scalars, encoding) in lines {
        let held = match encoding {
            nervix_models::StoreEncoding::Native {
                representation,
                precision,
            } => format!("{representation}; {}", precision.description()),
            nervix_models::StoreEncoding::Rejected { reason } => {
                format!("refused when the statement is created: {reason}")
            }
        };
        rendered.push(format!("{}: {held}", scalars.join(", ")));
    }
    rendered
}

/// Where an emitter entity's transfers can break partway, so that its statements say with `ON LOST
/// IN FLIGHT` what happens to the messages they wrote, or nothing where they take no clause.
fn lost_in_flight_declaration(declared: LostInFlightDeclaration) -> Value {
    let partial = match declared {
        LostInFlightDeclaration::Refused => return Value::Null,
        LostInFlightDeclaration::Partial(partial) => partial,
    };
    let modes: Vec<_> = partial.modes.iter().map(|mode| mode.label()).collect();
    let transports = match partial.transports {
        LostInFlightTransports::Any => Value::Null,
        LostInFlightTransports::Choice { key, choices } => json!({"key": key, "choices": choices}),
    };
    let actions: Vec<_> = LostInFlightAction::ALL
        .iter()
        .map(|action| action.keywords())
        .collect();
    json!({
        "unit": partial.unit.description(), "modes": modes, "transports": transports,
        "actions": actions,
    })
}

/// What an emitter entity declares its `error.external_code` holds. The outcomes declared beside
/// the code are the entity's `external_outcomes`, which every emitter states whether or not its
/// outside system answers with a code.
fn external_code_declaration(declared: ExternalCodeDeclaration) -> Value {
    json!({
        "space": declared.space, "form": declared.form, "example": declared.example,
    })
}

/// Whether an entity's outside system answers its connector at all, with what that means for a
/// failure as the matrix states it.
fn external_answers(declared: ExternalAnswers) -> Value {
    json!({"class": declared.as_ref(), "meaning": declared.meaning()})
}

/// The outcomes an entity declares for specific answers of its outside system, in their order.
fn external_outcomes(declared: &[ExternalOutcomeDeclaration]) -> Value {
    declared
        .iter()
        .map(|rule| json!({"answer": rule.answer.to_string(), "outcome": rule.outcome.as_ref()}))
        .collect()
}

/// The frames an entity's transport carries, for an entity whose declaration states them.
fn frame_limits(kind: EmitterEntityKind) -> Option<Vec<String>> {
    let EmitterEntityKind::Syslog(SyslogEmitterEntity::Collector) = kind else {
        return None;
    };
    let limits = SYSLOG_FRAME_LIMITS;
    let trailer = char::from(limits.non_transparent_trailer()).escape_default();
    Some(vec![
        format!(
            "udp: one datagram carries at most {} payload bytes",
            limits.datagram_payload()
        ),
        format!(
            "tcp and tls with octet-counting framing: an octet count has at most {} digits, so a \
             frame carries at most {} payload bytes",
            limits.octet_count_digits(),
            limits.largest_octet_count()
        ),
        format!(
            "tcp with non-transparent framing: a payload cannot contain `{trailer}`, which ends \
             each frame"
        ),
    ])
}

/// Any emitter entity that declares closed `VALUES` projects its unified declaration table, with
/// no per-connector case in the renderer.
fn closed_value_contract(kind: EmitterEntityKind) -> Option<Value> {
    let declared = defined_names(kind.connector()).values_for(kind)?;
    let (Some(attributes_type), Some(resource_type)) =
        (declared.attributes_type, declared.resource_type)
    else {
        return None;
    };
    let mut fields = Vec::new();
    for shape in declared.shapes {
        for field in shape.fields {
            fields.push(format!(
                "{} `{}`: {}; {}; {}",
                shape.shape,
                field.key,
                field.rule.value_type(),
                field.presence,
                field.rule.constraint()
            ));
        }
    }
    let unsupported: Vec<_> = declared
        .unsupported
        .iter()
        .map(|item| format!("{}: {}", item.feature, item.reason))
        .collect();
    Some(json!({
        "fields": fields,
        "unsupported": unsupported,
        "attributes": format!("{}; {}", attributes_type, declared.attributes_encoding),
        "resource": format!("{}; {}", resource_type, declared.resource_encoding),
    }))
}

/// Synopses use the current destination grammar; all clauses and choices come from declarations.
fn emitter_template(kind: EmitterEntityKind, body: &str) -> String {
    let declared = EmitterEntityCapabilities::of(kind);
    let mut destination = match declared.reference {
        EmitterReferenceKind::Schema => "SCHEMA <schema>".to_owned(),
        EmitterReferenceKind::Endpoint(_) => "<endpoint>".to_owned(),
        EmitterReferenceKind::StorageClient(_) => "<storage_client>".to_owned(),
        EmitterReferenceKind::Client(_) => "<client>".to_owned(),
    };
    if let Some(locator) = declared.locator {
        destination.push_str(&format!(" {}", locator.example()));
    }
    let mut payload_options = Vec::new();
    let mut entity_options = Vec::new();
    for option in declared.options {
        if declared.option_precedes_mode(option) {
            entity_options.push(*option);
        } else {
            payload_options.push(*option);
        }
    }
    destination.push_str(&option_template(&entity_options));
    let mut body_clause = match declared.body {
        EmitterBodyForm::Codec | EmitterBodyForm::CodecOrWithoutBody | EmitterBodyForm::Values => {
            format!("\n    {body}")
        }
        EmitterBodyForm::Native => String::new(),
    };
    body_clause.push_str(&option_template(&payload_options));
    // Each envelope clause the entity declares follows the payload, written at most once.
    for clause in declared.envelope {
        body_clause.push_str(&format!("\n    [{}]", clause.example()));
    }
    if !defined_names(kind.connector())
        .properties_for(kind)
        .is_empty()
    {
        body_clause.push_str("\n    [PROPERTIES { <key> = <expression>, ... }]");
    }
    let batch = match declared.batch {
        EmitterBatchLegality::Required { .. } => "\n  BATCH MAX MESSAGES <count> MAX SIZE <bytes>",
        EmitterBatchLegality::Optional { .. } => {
            "\n  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]"
        }
        EmitterBatchLegality::Unavailable { .. } => "",
    };
    let lost_in_flight = match declared.lost_in_flight {
        LostInFlightDeclaration::Refused => "",
        LostInFlightDeclaration::Partial(partial) => {
            let every_mode = declared
                .publishing_modes
                .iter()
                .all(|mode| partial.modes.contains(&mode.kind));
            if every_mode && partial.transports == LostInFlightTransports::Any {
                "\n    ON LOST IN FLIGHT <action>"
            } else {
                "\n    [ON LOST IN FLIGHT <action>]"
            }
        }
    };
    let mode = if declared.publishing_modes.is_empty() {
        ""
    } else {
        "\n    MODE <mode>"
    };
    format!(
        "CREATE {} EMITTER <name>\n  FROM <relay>\n  TO \
         {destination}{mode}{lost_in_flight}{body_clause}\n  <construction>{batch}\n  FLUSH \
         IMMEDIATE;",
        kind.phrase()
    )
}

fn client(kind: ConnectorKind) -> Option<Value> {
    let ClientDeclaration {
        pooling,
        config,
        options,
    } = ClientDeclaration::of(kind)?;
    let pool = match pooling {
        ClientPooling::Pooled => "pooled; explicit POOL SIZE MIN <minimum> MAX <maximum>",
        ClientPooling::Unpooled => "unpooled",
    };
    let config_owner = config.ownership_label();
    let keys: Vec<_> = config.keys().iter().map(client_key).collect();
    let namespaces: Vec<_> = config
        .namespaces()
        .iter()
        .map(|namespace| match namespace {
            ClientConfigNamespace::All => "all driver property names".to_owned(),
            ClientConfigNamespace::Prefix(prefix) => format!("{prefix}*"),
        })
        .collect();
    let options: Vec<_> = options.iter().map(option).collect();
    let aliases: Vec<_> = config
        .aliases()
        .iter()
        .map(|alias| json!({ "alias": alias.alias, "accepted": alias.accepted }))
        .collect();
    let statement_keys: Vec<_> = config
        .statement_keys()
        .iter()
        .map(|statement_key| json!({ "key": statement_key.key, "clause": statement_key.clause }))
        .collect();
    let stripped_prefix = match config.stripped_prefix() {
        Some(stripped) => json!({ "prefix": stripped.prefix, "properties": stripped.properties }),
        None => Value::Null,
    };
    let declared_constraints: &[&str] = defined_names(kind).client_constraints(kind);
    let mut constraints: Vec<String> = declared_constraints
        .iter()
        .map(|value| (*value).to_owned())
        .collect();
    if let Some(keys) = config.mutually_exclusive_keys() {
        constraints.push(format!(
            "Mutually exclusive CONFIG keys: {}.",
            keys.join(", ")
        ));
    }
    if let Some(groups) = config.required_key_groups() {
        let formatted: Vec<String> = groups
            .iter()
            .map(|group| match group {
                [single] => format!("`{single}`"),
                many => {
                    let quoted: Vec<String> = many.iter().map(|key| format!("`{key}`")).collect();
                    format!("({})", quoted.join(" + "))
                }
            })
            .collect();
        constraints.push(format!(
            "Required CONFIG choice (exactly one complete group): {}.",
            formatted.join(" or ")
        ));
    }
    if let Some(uses) = config.single_use() {
        let uses: Vec<_> = uses.iter().map(|block| block.keyword()).collect();
        constraints.push(format!(
            "Written for one use, with exactly one of these blocks: {}.",
            uses.join(", ")
        ));
    }
    Some(
        json!({ "kind": kind.keyword(), "pool": pool, "config_owner": config_owner, "options": options,
            "keys": keys, "namespaces": namespaces, "reserved": config.reserved(),
            "statement_keys": statement_keys, "aliases": aliases,
            "stripped_prefix": stripped_prefix,
            "secret_keys": config.secret_key_prefix().map(|prefix| format!("{prefix}*")),
            "constraints": constraints }),
    )
}

fn client_key(key: &ClientConfigKey) -> Value {
    let ClientConfigKey {
        name,
        presence,
        value: declared_value,
        owner,
        confidential,
        block,
        readers,
        choice,
        mounted,
    } = *key;
    let presence = match presence {
        ClientConfigPresence::Required => "required".to_owned(),
        ClientConfigPresence::Optional => "optional".to_owned(),
        ClientConfigPresence::Defaulted(value) => format!("optional; default `{value}`"),
        ClientConfigPresence::RequiredForScheme { address, scheme } => {
            format!("required when `{address}` uses `{scheme}`")
        }
        ClientConfigPresence::OptionalForScheme { address, scheme } => {
            format!("optional; requires `{address}` to use `{scheme}`")
        }
        ClientConfigPresence::ExactlyForScheme { address, scheme } => {
            format!("required when `{address}` uses `{scheme}`; refused otherwise")
        }
        ClientConfigPresence::OptionalForQuery {
            address,
            option,
            value,
        } => format!("optional; requires `{address}` to set `{option}={value}`"),
    };
    let presence = if let Some(choice) = choice {
        format!(
            "{presence} when `{}` is {}",
            choice.selector,
            choice.choices.join(" or ")
        )
    } else {
        presence
    };
    let owner = match owner {
        ClientConfigOwner::Nervix => "Nervix; strict",
        ClientConfigOwner::Driver => "driver; best effort",
    };
    let value = match declared_value {
        ClientConfigValue::Url(schemes) => format!("URL ({})", schemes.join(" or ")),
        ClientConfigValue::HostPortUrl(schemes) => format!(
            "URL naming only a host and a port ({})",
            schemes.join(" or ")
        ),
        ClientConfigValue::Origin(schemes) => {
            format!("{} ({})", declared_value.label(), schemes.join(" or "))
        }
        ClientConfigValue::DriverUrl(url) => {
            let mut owned_options = Vec::with_capacity(url.owned.len());
            for option in url.owned {
                owned_options.push(format!(
                    "`{}` set once to {}",
                    option.name,
                    option.choices.join(" or ")
                ));
            }
            format!(
                "driver URL ({}); Nervix owns {}; the driver reads its other query options",
                url.schemes.join(" or "),
                owned_options.join(", ")
            )
        }
        ClientConfigValue::Choice(choices) => choices.join(" or "),
        value => value.label().to_owned(),
    };
    let readers = match readers {
        ClientConfigReaders::All => None,
        ClientConfigReaders::Only(entities) => Some(
            entities
                .iter()
                .map(|entity| match entity {
                    ClientConfigEntity::Ingestor(kind) => {
                        json!({"side": "ingest", "entity": kind.to_string()})
                    }
                    ClientConfigEntity::Emitter(kind) => {
                        json!({"side": "emit", "entity": kind.to_string()})
                    }
                })
                .collect::<Vec<_>>(),
        ),
    };
    let file = match declared_value {
        ClientConfigValue::File(ClientConfigFile::CertificateAuthority) => {
            "TLS trust; follows the connector's documented root policy"
        }
        ClientConfigValue::File(ClientConfigFile::Certificate) => {
            "TLS certificate; requires tls_key_file"
        }
        ClientConfigValue::File(ClientConfigFile::PrivateKey) => {
            "TLS private key; requires tls_cert_file"
        }
        ClientConfigValue::File(ClientConfigFile::MountedFile) => "driver file",
        ClientConfigValue::File(ClientConfigFile::AccessToken) => {
            "access token; one line and nothing else"
        }
        _ => "none",
    };
    let file = if mounted {
        format!("{file}; only from the resource the client mounts with MOUNT")
    } else {
        file.to_owned()
    };
    json!({ "name": name, "written": key.written_form().label(), "presence": presence,
        "type": value, "owner": owner, "confidential": confidential, "file": file,
        "block": block.keyword(), "readers": readers })
}
