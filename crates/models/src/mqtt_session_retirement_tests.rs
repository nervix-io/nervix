use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};

use super::OwedSessionRetirements;
use crate::{
    CreateIngestor, DomainName, DomainSchedule, GeneralErrorPolicy, IngestQuiesceMode,
    IngestorEntity, IngestorInstances, Model, ModelKind, ModelName, MqttIngestMode, MqttIngestor,
    MqttQos, MqttSession, MqttTopicFilter, MqttTopicIngestor, NodeRef, NodeUnitRef,
    ProcessorOutputs, RecordGeneration, ScheduledNode, SchemaFingerprint, Unit,
};

fn generation(number: u64) -> RecordGeneration {
    RecordGeneration::new(NonZeroU64::new(number).assured("a check's generation is not zero"))
}

fn topic_input(
    topic: &str,
    instances: u64,
    session: MqttSession,
    qos: MqttQos,
) -> MqttTopicIngestor {
    MqttTopicIngestor {
        client: "broker".try_into().assured("a valid client name"),
        topic: MqttTopicFilter::parse(topic).assured("a valid topic filter"),
        instances: IngestorInstances::Count(
            NonZeroU64::new(instances).assured("a check's ingestor has an instance"),
        ),
        session,
        qos,
        mode: MqttIngestMode::NoAck,
        rate_limits: crate::RateLimits::NONE,
        quiesce: IngestQuiesceMode::Suspend,
    }
}

fn persistent(topic: &str, instances: u64) -> MqttTopicIngestor {
    topic_input(topic, instances, MqttSession::Persistent, MqttQos::Qos1)
}

/// The Models of a domain whose one ingestor, `events`, reads `input`.
fn schedule(input: MqttTopicIngestor) -> DomainSchedule {
    let ingestor = Model::Ingestor(CreateIngestor {
        labels: Default::default(),
        name: "events".try_into().assured("a valid ingestor name"),
        output_routes: ProcessorOutputs::new(Vec::new()),
        input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
            source: IngestorEntity::Mqtt(MqttIngestor::Topic(input)),
            codec: "codec".try_into().assured("a valid codec name"),
        }),
        timestamp_source: None,
        general_error_policy: GeneralErrorPolicy::Log,
        filter_where: None,
    });
    let domain = DomainName::try_from("orders").assured("a valid domain");
    DomainSchedule::new(
        domain,
        [ScheduledNode::new(
            ingestor,
            SchemaFingerprint::from_digest([1; 32]),
        )],
        Vec::new(),
    )
}

fn instance(index: u64) -> NodeUnitRef {
    let node = NodeRef::new(
        ModelKind::Ingestor,
        ModelName::try_from("events").assured("a valid model name"),
    );
    NodeUnitRef::new(
        node,
        Unit::try_instance(index).assured("a small instance index"),
    )
}

fn owed(debts: &OwedSessionRetirements) -> Vec<(NodeUnitRef, RecordGeneration)> {
    debts
        .iter()
        .map(|(unit, owed)| (unit.clone(), owed))
        .collect()
}

#[test]
fn a_changed_topic_owes_a_retirement_for_every_instance_the_preceding_input_had() {
    let preceding = schedule(persistent("orders", 3));
    let written = schedule(persistent("invoices", 1));
    let debts = OwedSessionRetirements::default().after_models(
        Some(&preceding),
        Some(&written),
        generation(4),
    );
    assert_eq!(
        owed(&debts),
        [
            (instance(0), generation(4)),
            (instance(1), generation(4)),
            (instance(2), generation(4)),
        ],
        "an index the replacement no longer runs keeps the session it left owing"
    );
}

#[test]
fn a_changed_quality_of_service_owes_a_retirement() {
    let preceding = schedule(persistent("orders", 1));
    let written = schedule(topic_input(
        "orders",
        1,
        MqttSession::Persistent,
        MqttQos::Qos2,
    ));
    let debts = OwedSessionRetirements::default().after_models(
        Some(&preceding),
        Some(&written),
        generation(2),
    );
    assert_eq!(owed(&debts), [(instance(0), generation(2))]);
}

#[test]
fn an_unchanged_input_keeps_what_it_owes_and_owes_nothing_new() {
    let preceding = schedule(persistent("orders", 1));
    let owing = OwedSessionRetirements::default().after_models(
        Some(&schedule(persistent("earlier", 1))),
        Some(&preceding),
        generation(2),
    );
    let written = schedule(persistent("orders", 2));
    let debts = owing.after_models(Some(&preceding), Some(&written), generation(3));
    assert_eq!(
        owed(&debts),
        [(instance(0), generation(2))],
        "a change that keeps the topic and quality of service adds no debt and clears none"
    );
}

#[test]
fn a_clean_session_or_a_removed_ingestor_owes_nothing() {
    let preceding = schedule(persistent("orders", 2));
    let owing = OwedSessionRetirements::default().after_models(
        Some(&schedule(persistent("earlier", 2))),
        Some(&preceding),
        generation(2),
    );
    assert!(!owing.is_empty());

    let clean = schedule(topic_input("orders", 2, MqttSession::Clean, MqttQos::Qos1));
    let debts = owing.after_models(Some(&preceding), Some(&clean), generation(3));
    assert!(
        debts.is_empty(),
        "a clean start discards whatever the session held"
    );

    let debts = owing.after_models(Some(&preceding), None, generation(3));
    assert!(
        debts.is_empty(),
        "a domain without Models resumes no session"
    );
}

#[test]
fn a_payment_clears_only_the_debt_it_was_owed_under() {
    let preceding = schedule(persistent("orders", 1));
    let written = schedule(persistent("invoices", 1));
    let mut debts = OwedSessionRetirements::default().after_models(
        Some(&preceding),
        Some(&written),
        generation(5),
    );
    assert!(
        !debts.pay(&instance(0), generation(4)),
        "a payment of an earlier debt leaves a later one owed"
    );
    assert_eq!(debts.owed(&instance(0)), Some(generation(5)));
    assert!(debts.pay(&instance(0), generation(5)));
    assert!(debts.is_empty());
    assert!(
        !debts.pay(&instance(0), generation(5)),
        "a payment is recorded once"
    );
}

#[test]
fn a_new_ingestor_owes_nothing() {
    let written = schedule(persistent("orders", 2));
    let debts = OwedSessionRetirements::default().after_models(None, Some(&written), generation(1));
    assert!(debts.is_empty());
    let empty = DomainSchedule::new(
        DomainName::try_from("orders").assured("a valid domain"),
        Vec::new(),
        Vec::new(),
    );
    let debts =
        OwedSessionRetirements::default().after_models(Some(&empty), Some(&written), generation(2));
    assert!(debts.is_empty());
    assert!(debts.owed(&instance(0)).is_none());
}
