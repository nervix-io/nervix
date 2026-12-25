//! What a Kafka broker knows about one scenario's consumer groups, for a step that fails because a
//! record did not arrive.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The state and members of each consumer group a scenario uses, the offset the group
//!   committed for each partition of the scenario's topics, the records those partitions hold, and
//!   how a failing step words them.
//! - **Depends on.** rust-rdkafka through the Kafka connector's testing re-export, and the deadline
//!   of the failing step's diagnostics.
//! - **Must not know.** Nervix, its ingestors, or which record the step missed.
//!
//! The shared Kafka test broker serves every scenario at once. A scenario names its groups and
//! topics after its test id, which no other scenario's names contain, so the id selects them.

use nervix_connector_kafka::testing_rdkafka::{
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer},
    error::KafkaResult,
    topic_partition_list::TopicPartitionList,
};

use super::phase_deadline::PhaseDeadline;

/// The group of the consumer that asks the broker. It subscribes to nothing, so it never joins.
const OBSERVER_GROUP: &str = "nervix-cucumber-group-report";

/// Describes the topics and consumer groups whose names contain `test_id`, one fact per line. The
/// broker has until `answers` passes for all of it, and a question it does not answer ends the
/// report, after the facts it gave before.
pub(crate) fn describe_scenario_groups(
    config: &ClientConfig,
    test_id: &str,
    answers: PhaseDeadline,
) -> String {
    let mut report = Vec::new();
    if let Err(error) = append_scenario_groups(config, test_id, answers, &mut report) {
        report.push(format!(
            "the Kafka broker answered no further question about the scenario's groups: {error}"
        ));
    }
    if report.is_empty() {
        report.push("the Kafka broker knows no topic or consumer group of the scenario".to_owned());
    }
    report.join("\n")
}

fn append_scenario_groups(
    config: &ClientConfig,
    test_id: &str,
    answers: PhaseDeadline,
    report: &mut Vec<String>,
) -> KafkaResult<()> {
    let observer = consumer_of(config, OBSERVER_GROUP)?;
    let mut partitions = TopicPartitionList::new();
    for topic in observer.fetch_metadata(None, answers.remaining())?.topics() {
        if topic.name().contains(test_id) {
            for partition in topic.partitions() {
                partitions.add_partition(topic.name(), partition.id());
            }
        }
    }

    for partition in partitions.elements() {
        let (topic, partition) = (partition.topic(), partition.partition());
        let (first, next) = observer.fetch_watermarks(topic, partition, answers.remaining())?;
        report.push(format!(
            "Kafka topic '{topic}' partition {partition}: first offset {first}, next offset {next}"
        ));
    }
    let groups = observer.fetch_group_list(None, answers.remaining())?;
    for group in groups.groups() {
        if !group.name().contains(test_id) {
            continue;
        }
        report.push(format!(
            "Kafka consumer group '{}': state {:?}, {} members",
            group.name(),
            group.state(),
            group.members().len()
        ));
        for member in group.members() {
            report.push(format!(
                "  member '{}' of client '{}' at {}",
                member.id(),
                member.client_id(),
                member.client_host()
            ));
        }
        let committed = consumer_of(config, group.name())?
            .committed_offsets(partitions.clone(), answers.remaining())?;
        for committed in committed.elements() {
            report.push(format!(
                "  committed next offset of topic '{}' partition {}: {:?}",
                committed.topic(),
                committed.partition(),
                committed.offset()
            ));
        }
    }
    Ok(())
}

fn consumer_of(config: &ClientConfig, group: &str) -> KafkaResult<BaseConsumer> {
    config
        .clone()
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
}
