Feature: Kafka domain-offset assignment
  A Kafka ingestor that keeps its positions in its domain (OFFSET BY DOMAIN) reads the partitions the
  cluster commits for its units. Until the leader has committed them, a unit asks its broker nothing:
  it waits until its node announces them, or until it is replaced.

  Background:
    Given Kafka is running

  @kafka_domain_assignment
  Scenario Outline: A domain-offset Kafka unit asks its broker nothing while its partitions are uncommitted, and reads once the leader commits them, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Kafka topic "assignment_{{test_id}}" exists with 2 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the leader holds the partition topology it observes for domain "{{domain}}"
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR assigned
        FROM kafka_main TOPIC 'assignment_{{test_id}}' OFFSET BY DOMAIN
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then the leader holds the partition topology it observed for domain "{{domain}}"
    And cluster observability metric "nervix_ingestor_resumes_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      ingestor="assigned"
      outcome="waiting"
      """
    # A unit that rechecked its assignment on a timer resumed ten times a second while it waited,
    # asking its broker for the topic's partitions each time.
    And cluster observability metric "nervix_ingestor_resumes_total" with labels totals 1 throughout "2s"
      """
      domain="{{domain}}"
      ingestor="assigned"
      outcome="waiting"
      """
    When the leader publishes the partition topology it observed for domain "{{domain}}"
    And Kafka message is published to topic "assignment_{{test_id}}" partition 1
      """
      {"user_id":1}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":1
      """
    Given the leader holds the partition topology it observes for domain "{{domain}}"
    When Kafka topic "assignment_{{test_id}}" partition count is changed to 3
    Then the leader holds the partition topology it observed for domain "{{domain}}"
    When the leader publishes the partition topology it observed for domain "{{domain}}"
    And Kafka message is published to topic "assignment_{{test_id}}" partition 2
      """
      {"user_id":2}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
