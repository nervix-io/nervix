Feature: Attached acknowledgements across consumer moves

  Scenario: A Kafka record admitted on a node whose attached emitter moved away is emitted by the new owner
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "moved_sink_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "moved_sink_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA moved_sink_event ( event_id STRING, branch_name STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA moved_sink_wire MODE STRICT (
        event_id string, branch_name string, sequence integer
      );
      CREATE WIRE JSON CODEC moved_sink_codec
        FROM WIRE SCHEMA moved_sink_wire TO SCHEMA moved_sink_event;
      CREATE SCHEMA moved_sink_key ( branch_name STRING );
      CREATE PARAMETRIZER moved_sink_branch SCHEMA moved_sink_key TTL 5m;
      CREATE RELAY moved_sink_records SCHEMA moved_sink_event
        PARAMETRIZED BY moved_sink_branch CAPACITY 1;
      CREATE KAFKA CLIENT moved_sink_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR moved_emitter_ingestor
        FROM moved_sink_kafka TOPIC 'moved_sink_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'moved_sink_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING moved_sink_codec
        TO moved_sink_records INHERIT ALL
          PARAMETRIZED BY moved_sink_branch SET branch_name = message.branch_name
          FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER moved_emitter
        FROM moved_sink_records
        ATTACHED
        TO moved_sink_kafka TOPIC 'moved_sink_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING moved_sink_codec
        INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR moved_emitter_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY moved_sink_records ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER moved_emitter ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=moved_emitter_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=moved_sink_records owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=moved_emitter owner=node-3
      """
    When Kafka message is published to topic "moved_sink_in_{{test_id}}"
      """
      {"event_id":"before","branch_name":"a","sequence":1}
      """
    Then within "30s" the observed broker receives payloads
      """
      "event_id":"before","branch_name":"a","sequence":1
      """
    And within "30s" Kafka consumer group "moved_sink_group_{{test_id}}" next offset for topic "moved_sink_in_{{test_id}}" partition 0 is "at least 1"
    Given admitted remote relay dispatch for domain "{{domain}}" is paused
    When Kafka message is published to topic "moved_sink_in_{{test_id}}"
      """
      {"event_id":"routed","branch_name":"a","sequence":2}
      """
    Then the admitted remote relay dispatch pause for domain "{{domain}}" is reached
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      RELOCATE EMITTER moved_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    # Admission owns this batch until dispatch finishes. Close the handoff gate before releasing
    # it, so the former owner rejects it and the sender retries against the destination's route.
    When the admitted remote relay dispatch pause for domain "{{domain}}" is released
    And the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=emitter name=moved_emitter owner=node-2
      """
    Then within "60s" Kafka consumer group "moved_sink_group_{{test_id}}" next offset for topic "moved_sink_in_{{test_id}}" partition 0 is "at least 2"
    And within "30s" the observed broker receives payloads
      """
      "event_id":"routed","branch_name":"a","sequence":2
      """
    When Kafka message is published to topic "moved_sink_in_{{test_id}}"
      """
      {"event_id":"after","branch_name":"a","sequence":3}
      """
    Then within "30s" the observed broker receives payloads
      """
      "event_id":"after","branch_name":"a","sequence":3
      """
    And within "30s" Kafka consumer group "moved_sink_group_{{test_id}}" next offset for topic "moved_sink_in_{{test_id}}" partition 0 is "at least 3"

  # The owner holds a buffered batch while a move changes the routes it fans out on. The batch waits
  # for the move and then reaches every attached emitter where it runs then: it is never refused,
  # so its source never hears a negative acknowledgement and sends nothing again.
  Scenario: A relay owner fans out to every attached emitter when one moves away from its sibling
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "owner_move_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "owner_move_sibling_{{test_id}}" exists with 1 partitions
    And Kafka topic "owner_move_target_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA owner_move_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA owner_move_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC owner_move_codec
        FROM WIRE SCHEMA owner_move_wire TO SCHEMA owner_move_event;
      CREATE RELAY owner_move_records SCHEMA owner_move_event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT owner_move_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR owner_move_ingestor
        FROM owner_move_kafka TOPIC 'owner_move_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'owner_move_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING owner_move_codec
        TO owner_move_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER owner_move_sibling
        FROM owner_move_records
        ATTACHED
        TO owner_move_kafka TOPIC 'owner_move_sibling_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING owner_move_codec
        INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER owner_move_target
        FROM owner_move_records
        ATTACHED
        TO owner_move_kafka TOPIC 'owner_move_target_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING owner_move_codec
        INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR owner_move_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY owner_move_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER owner_move_sibling ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER owner_move_target ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=owner_move_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=owner_move_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=owner_move_sibling owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=owner_move_target owner=node-2
      """
    And the last cluster status owner for scheduled "emitter" "owner_move_target" is saved as placeholder "former_target_owner"
    When Kafka message is published to topic "owner_move_in_{{test_id}}"
      """
      {"event_id":"before"}
      """
    Then within "30s" the observed broker receives payloads
      """
      "event_id":"before"
      """
    And within "30s" Kafka consumer group "owner_move_group_{{test_id}}" next offset for topic "owner_move_in_{{test_id}}" partition 0 is "at least 1"
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    And emitter "owner_move_target" in domain "{{domain}}" pauses its swap after detaching
    And entity drain on node "node-2" reports no buffered relay batches in domain "{{domain}}"
    When Kafka message is published to topic "owner_move_in_{{test_id}}"
      """
      {"event_id":"during"}
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When these Plexus commands begin executing in the background
      """
      RELOCATE EMITTER owner_move_target ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then the swap of emitter "owner_move_target" in domain "{{domain}}" has detached it
    When the relay owner fan-out pause for domain "{{domain}}" is released
    And the swap of emitter "owner_move_target" in domain "{{domain}}" is released
    Then relay owner fan-out for domain "{{domain}}" has finished
    And the background Plexus execution succeeds
    Then within "60s" node "node-1" eventually reports scheduled "emitter" "owner_move_target" owner different from placeholder "former_target_owner"
    Then within "60s" Kafka consumer group "owner_move_group_{{test_id}}" next offset for topic "owner_move_in_{{test_id}}" partition 0 is "at least 2"
    And within "30s" the observed broker receives payloads
      """
      "event_id":"during"
      """
    Given Kafka topic "owner_move_sibling_{{test_id}}" is observed
    Then within "30s" the observed broker receives payloads
      """
      "event_id":"during"
      """
    Given Kafka topic "owner_move_target_{{test_id}}" is observed
    When Kafka message is published to topic "owner_move_in_{{test_id}}"
      """
      {"event_id":"after"}
      """
    Then within "30s" the observed broker receives payloads
      """
      "event_id":"after"
      """
    And within "30s" Kafka consumer group "owner_move_group_{{test_id}}" next offset for topic "owner_move_in_{{test_id}}" partition 0 is "at least 3"
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0
      """
      domain="{{domain}}"
      ingestor="owner_move_ingestor"
      outcome="failed"
      """
