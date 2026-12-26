@remote_relay_memory_hold
Feature: Remote relay delivery while the room for transfers is full

  Scenario: A granted delivery needs no more of the relay owner's memory and arrives while that memory is full
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "remote_hold_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "remote_hold_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA remote_hold_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA remote_hold_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC remote_hold_codec
        FROM WIRE SCHEMA remote_hold_wire TO SCHEMA remote_hold_event;
      CREATE RELAY remote_hold_records SCHEMA remote_hold_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT remote_hold_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR remote_hold_ingestor
        FROM remote_hold_kafka TOPIC 'remote_hold_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'remote_hold_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING remote_hold_codec
        TO remote_hold_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER remote_hold_emitter
        FROM remote_hold_records
        TO remote_hold_kafka TOPIC 'remote_hold_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING remote_hold_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR remote_hold_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY remote_hold_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER remote_hold_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=remote_hold_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=remote_hold_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=remote_hold_emitter owner=node-2
      """
    When node "node-2" fills the room for its transfers before it decodes its next delivery
    And these Kafka messages are rapidly published to topic "remote_hold_in_{{test_id}}"
      """
      {"event_id":"granted-1"}
      """
    Then within "60s" node "node-2" has filled the room for its transfers
    And within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"granted-1"}
      """
    When node "node-2" releases the room it filled
    Then within "30s" node "node-2" observability metric "nervix_interconnect_relay_attempts" with labels eventually equals 0
      """
      """
    And node "node-2" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

  Scenario: A batch with more rows than the relay owner's memory can follow at once arrives in parts
    Given Kafka is running
    And the production sticky scheduler is configured
    And node-2 starts with execution-data-memory-bytes = 1MiB
    And node-2 starts with execution-relay-encoded-bytes = 192KiB
    And node-2 starts with execution-relay-decoded-bytes = 192KiB
    And node-2 starts with execution-relay-scratch-bytes = 96KiB
    And a 3 node nervix cluster is started
    And Kafka topic "many_rows_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "many_rows_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA many_rows_event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA many_rows_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC many_rows_codec
        FROM WIRE SCHEMA many_rows_wire TO SCHEMA many_rows_event;
      CREATE RELAY many_rows_records SCHEMA many_rows_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT many_rows_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR many_rows_ingestor
        FROM many_rows_kafka TOPIC 'many_rows_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'many_rows_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING many_rows_codec
        TO many_rows_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 3s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER many_rows_emitter
        FROM many_rows_records
        TO many_rows_kafka TOPIC 'many_rows_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING many_rows_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR many_rows_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY many_rows_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER many_rows_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=many_rows_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=many_rows_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=many_rows_emitter owner=node-2
      """
    When 1200 Kafka messages with distinct tenants and sequence 1 are published to topic "many_rows_in_{{test_id}}"
    Then within "60s" the observed broker receives every generated payload exactly once
    And node "node-2" observability metric "nervix_interconnect_relay_grant_refusals_total" with labels eventually reaches at least 1
      """
      direction="inbound"
      reason="receive_bounds"
      """

  Scenario Outline: A batch of <rows> rows whose description <node> has no room for arrives in parts from a source <name>
    Given Kafka is running
    And the production sticky scheduler is configured
    And <node> starts with execution-relay-encoded-bytes = <limit>
    And a 3 node nervix cluster is started
    And Kafka topic "long_list_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "long_list_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA long_list_event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA long_list_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC long_list_codec
        FROM WIRE SCHEMA long_list_wire TO SCHEMA long_list_event;
      CREATE RELAY long_list_records SCHEMA long_list_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT long_list_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR long_list_ingestor
        FROM long_list_kafka TOPIC 'long_list_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'long_list_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE <mode>
          ON QUIESCE SUSPEND DECODE USING long_list_codec
        TO long_list_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 3s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER long_list_emitter
        FROM long_list_records
        TO long_list_kafka TOPIC 'long_list_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING long_list_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR long_list_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY long_list_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER long_list_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=long_list_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=long_list_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=long_list_emitter owner=node-2
      """
    When <rows> Kafka messages with distinct tenants and sequence 1 are published to topic "long_list_in_{{test_id}}"
    Then within "60s" the observed broker receives every generated payload exactly once

    # A row takes 48 bytes to describe, more than it takes itself. The last example's description is
    # longer than what a stream carries before the relay's owner reads it, so the owner answers while
    # node-1 still sends.
    Examples:
      | node   | limit | rows | name                     | mode                                                                                    |
      | node-1 | 48KiB | 1200 | without acknowledgements | NO ACK                                                                                  |
      | node-1 | 48KiB | 1200 | with acknowledgements    | ACK PARALLEL MAX 2048 BATCH TIMEOUT 3s ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s |
      | node-2 | 48KiB | 1200 | without acknowledgements | NO ACK                                                                                  |
      | node-2 | 48KiB | 1200 | with acknowledgements    | ACK PARALLEL MAX 2048 BATCH TIMEOUT 3s ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s |
      | node-2 | 72KiB | 2000 | without acknowledgements | NO ACK                                                                                  |

  @long_running
  Scenario: A grant asked while the relay owner's memory is entirely full is refused for capacity and delivered once room returns
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "full_hold_first_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "full_hold_second_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "full_hold_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA full_hold_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA full_hold_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC full_hold_codec
        FROM WIRE SCHEMA full_hold_wire TO SCHEMA full_hold_event;
      CREATE RELAY full_hold_first SCHEMA full_hold_event UNPARAMETRIZED;
      CREATE RELAY full_hold_second SCHEMA full_hold_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT full_hold_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR full_hold_first_ingestor
        FROM full_hold_kafka TOPIC 'full_hold_first_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'full_hold_first_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING full_hold_codec
        TO full_hold_first INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC INGESTOR full_hold_second_ingestor
        FROM full_hold_kafka TOPIC 'full_hold_second_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'full_hold_second_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING full_hold_codec
        TO full_hold_second INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER full_hold_first_emitter
        FROM full_hold_first
        TO full_hold_kafka TOPIC 'full_hold_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING full_hold_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER full_hold_second_emitter
        FROM full_hold_second
        TO full_hold_kafka TOPIC 'full_hold_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING full_hold_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR full_hold_first_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE INGESTOR full_hold_second_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY full_hold_first ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY full_hold_second ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER full_hold_first_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER full_hold_second_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=full_hold_first_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=ingestor name=full_hold_second_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_hold_first owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_hold_second owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=full_hold_first_emitter owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=full_hold_second_emitter owner=node-2
      """
    When node "node-2" fills the room for its transfers before it decodes its next delivery
    And these Kafka messages are rapidly published to topic "full_hold_first_in_{{test_id}}"
      """
      {"event_id":"first-1"}
      {"event_id":"first-2"}
      """
    Then within "60s" node "node-2" has filled the room for its transfers
    When these Kafka messages are rapidly published to topic "full_hold_second_in_{{test_id}}"
      """
      {"event_id":"second-1"}
      {"event_id":"second-2"}
      """
    Then within "60s" node "node-2" observability metric "nervix_interconnect_relay_grant_refusals_total" with labels eventually reaches at least 1
      """
      direction="inbound"
      reason="memory"
      """
    When node "node-2" keeps the room it filled for "8s" before releasing it
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"first-1"}
      {"event_id":"first-2"}
      {"event_id":"second-1"}
      {"event_id":"second-2"}
      """
    And within "30s" node "node-2" observability metric "nervix_interconnect_relay_attempts" with labels eventually equals 0
      """
      """
