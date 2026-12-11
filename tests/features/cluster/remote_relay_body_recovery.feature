@remote_relay_body_recovery
Feature: Remote relay delivery continues after a body transfer breaks
  A body stream that breaks before admission leaves the batch at its sender. The sender offers the
  held batch again after the receiver confirms it did not take it, and later input keeps moving.

  Scenario: A three-node graph delivers every record once after its relay-to-emitter body breaks
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "body_recovery_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "body_recovery_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA body_recovery_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA body_recovery_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC body_recovery_codec
        FROM WIRE SCHEMA body_recovery_wire TO SCHEMA body_recovery_event;
      CREATE RELAY body_recovery_records SCHEMA body_recovery_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT body_recovery_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR body_recovery_ingestor
        FROM body_recovery_kafka TOPIC 'body_recovery_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'body_recovery_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING body_recovery_codec
        TO body_recovery_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 1s MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER body_recovery_emitter
        FROM body_recovery_records
        TO body_recovery_kafka TOPIC 'body_recovery_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING body_recovery_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And these Plexus statements are executed on the leader node
      """
      RELOCATE INGESTOR body_recovery_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY body_recovery_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER body_recovery_emitter ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=body_recovery_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=body_recovery_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=body_recovery_emitter owner=node-3
      """
    Given the next relay body sent by node "node-2" for domain "{{domain}}" is interrupted
    When these Kafka messages are rapidly published to topic "body_recovery_in_{{test_id}}"
      """
      {"event_id":"recovered-1"}
      {"event_id":"recovered-2"}
      {"event_id":"recovered-3"}
      {"event_id":"recovered-4"}
      """
    Then within "30s" node "node-3" observability metric "nervix_interconnect_relay_admissions_total" with labels eventually reaches at least 1
      """
      outcome="rejected"
      """
    And within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"recovered-1"}
      {"event_id":"recovered-2"}
      {"event_id":"recovered-3"}
      {"event_id":"recovered-4"}
      """
    When these Kafka messages are rapidly published to topic "body_recovery_in_{{test_id}}"
      """
      {"event_id":"later-1"}
      {"event_id":"later-2"}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"later-1"}
      {"event_id":"later-2"}
      """
