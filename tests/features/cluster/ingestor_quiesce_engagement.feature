Feature: Ingestor quiesce engagement during dispatch

  @retained_task_handles
  Scenario Outline: Entity gate engagement during ingestor dispatch stops new intake on a <nodes> node cluster
    Given Kafka is running
    And the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And Kafka topic "quiesce_dispatch_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA quiesce_event ( id I64 );
      CREATE WIRE JSON SCHEMA quiesce_event_wire MODE STRICT ( id integer );
      CREATE WIRE JSON CODEC quiesce_event_codec
        FROM WIRE SCHEMA quiesce_event_wire
        TO SCHEMA quiesce_event;
      CREATE WIRE JSON CODEC quiesce_event_codec_alt
        FROM WIRE SCHEMA quiesce_event_wire
        TO SCHEMA quiesce_event;
      CREATE RELAY quiesce_output SCHEMA quiesce_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT quiesce_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR quiesce_ingestor
        FROM quiesce_kafka TOPIC 'quiesce_dispatch_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_quiesce_dispatch_{{test_id}}' START AT EARLIEST
          MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING quiesce_event_codec
        TO quiesce_output INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "quiesce_ingestor" is saved as placeholder "source_owner"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION quiesce_seen TO quiesce_output;
      """
    Given ingestor "quiesce_ingestor" pauses inside dispatch
    When Kafka message is published to topic "quiesce_dispatch_{{test_id}}"
      """
      {"id":1}
      """
    Then ingestor "quiesce_ingestor" reaches the dispatch pause
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      <operation>
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When Kafka message is published to topic "quiesce_dispatch_{{test_id}}"
      """
      {"id":2}
      """
    And ingestor "quiesce_ingestor" leaves the dispatch pause
    Then within "20s" the relay subscription receives a payload
      """
      "id":1
      """
    And the relay subscription does not receive a payload within "2s"
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds

    Examples:
      | nodes | operation                                                                             |
      | 1     | ALTER KAFKA TOPIC INGESTOR quiesce_ingestor SET DECODE USING quiesce_event_codec_alt; |
      | 3     | DRAIN NODE {{source_owner}};                                                          |

  # The pause holds the ingestor between its read and the hold, when nothing but its loop knows of
  # the record. The queue hands each record over once, so a change that replaced the ingestor
  # without waiting for its loop would lose the record.
  @ingestor_read_before_hold
  Scenario Outline: An alteration and a move wait for the record an ingestor read just before they held it on a <nodes> node cluster
    Given unacknowledged source "rabbitmq" is running
    And the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the unacknowledged source "rabbitmq" ingestor is created
    And these Plexus commands are executed
      """
      CREATE JAQ JSON CODEC alternate_codec TO SCHEMA unacknowledged_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "unacknowledged_source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "source_owner"
    Given ingestor "unacknowledged_source" pauses before it takes in what it reads next
    When the unacknowledged source "rabbitmq" delivers the payload of user 42
    Then ingestor "unacknowledged_source" reaches the intake pause
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      <operation>
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution is still running after "3s"
    When ingestor "unacknowledged_source" leaves the intake pause
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | operation                                                                             |
      | 1     | ALTER RABBITMQ QUEUE INGESTOR unacknowledged_source SET DECODE USING alternate_codec; |
      | 3     | DRAIN NODE {{source_owner}};                                                          |
