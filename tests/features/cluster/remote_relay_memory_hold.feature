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
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-2 starts with execution-relay-encoded-bytes = 192KiB
    And node-2 starts with execution-relay-decoded-bytes = 192KiB
    And node-2 starts with execution-relay-scratch-bytes = 96KiB
    And node-2 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-2 starts with public-listener-http1-buffer-bytes = 8KiB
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
      reason="row_descriptions"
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

  Scenario Outline: A batch longer than what the sending node encodes at once arrives in parts from a source <name>
    Given Kafka is running
    And the production sticky scheduler is configured
    And node-1 starts with execution-relay-encoded-bytes = 16KiB
    And a 3 node nervix cluster is started
    And Kafka topic "long_body_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "long_body_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA long_body_event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA long_body_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC long_body_codec
        FROM WIRE SCHEMA long_body_wire TO SCHEMA long_body_event;
      CREATE RELAY long_body_records SCHEMA long_body_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT long_body_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR long_body_ingestor
        FROM long_body_kafka TOPIC 'long_body_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'long_body_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE <mode>
          ON QUIESCE SUSPEND DECODE USING long_body_codec
        TO long_body_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 3s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER long_body_emitter
        FROM long_body_records
        TO long_body_kafka TOPIC 'long_body_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING long_body_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR long_body_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY long_body_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER long_body_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=long_body_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=long_body_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=long_body_emitter owner=node-2
      """
    When 1200 Kafka messages with distinct tenants and sequence 1 are published to topic "long_body_in_{{test_id}}"
    Then within "60s" the observed broker receives every generated payload exactly once

    # A row of these messages is longer than 20 bytes, so the whole batch is longer than 16 KiB.
    Examples:
      | name                     | mode                                                                                    |
      | without acknowledgements | NO ACK                                                                                  |
      | with acknowledgements    | ACK PARALLEL MAX 2048 BATCH TIMEOUT 3s ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s |

  Scenario Outline: A batch of <rows> rows whose records the sending node has no room for arrives in parts from a source <name>
    Given Kafka is running
    And the production sticky scheduler is configured
    And node-1 starts with execution-data-memory-bytes = 1MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-1 starts with execution-transfer-extra-bytes = 192KiB
    And node-1 starts with interconnect-bulk-receive-window = 16KiB
    And node-1 starts with interconnect-bulk-chunk-bytes = 16KiB
    And node-1 starts with execution-relay-encoded-bytes = 384KiB
    And node-1 starts with execution-relay-decoded-bytes = 64KiB
    And node-1 starts with execution-relay-scratch-bytes = 64KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And a 3 node nervix cluster is started
    And Kafka topic "many_records_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "many_records_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA many_records_event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA many_records_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC many_records_codec
        FROM WIRE SCHEMA many_records_wire TO SCHEMA many_records_event;
      CREATE RELAY many_records_relay SCHEMA many_records_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT many_records_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR many_records_ingestor
        FROM many_records_kafka TOPIC 'many_records_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'many_records_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE <mode>
          ON QUIESCE SUSPEND DECODE USING many_records_codec
        TO many_records_relay INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 10s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER many_records_emitter
        FROM many_records_relay
        TO many_records_kafka TOPIC 'many_records_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING many_records_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR many_records_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY many_records_relay ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER many_records_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=many_records_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=many_records_relay owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=many_records_emitter owner=node-2
      """
    When <rows> Kafka messages with distinct tenants and sequence 1 are published to topic "many_records_in_{{test_id}}"
    Then within "120s" the observed broker receives every generated payload exactly once
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

    # node-1 keeps about 100 bytes about each row until the row is answered, for a source without
    # acknowledgements too, so its 1 MiB of relay memory never holds the records of all these rows.
    Examples:
      | rows  | name                     | mode                                                                                      |
      | 12000 | without acknowledgements | NO ACK                                                                                    |
      | 12000 | with acknowledgements    | ACK PARALLEL MAX 16384 BATCH TIMEOUT 10s ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s |

  # The junction hands its first route a whole batch before it hands the second any of it, so no row
  # finds its partner in the correlator until the first route is done. A batch in parts sends two
  # parts ahead of the answers, and here nothing answers them: once a whole
  # REMOTE_RELAY_TOTAL_TIMEOUT passed so, the rows after them are refused and the junction goes on.
  #
  # The pairs then come back to node-1, whose emitter publishes them. node-1 still keeps the records
  # of the rows they are made of, and the pairs of one part need more room there than those records
  # leave. Those records come back only once the pairs are through, so node-1 asks for fewer pairs
  # at once instead of waiting for them.
  #
  # A batch goes in parts only when all of it at once would never fit into node-1's 1 MiB. Half of
  # the messages would fit, and then node-1 doesn't ask for fewer pairs. It holds them back until
  # their deliveries fail, and no pair comes through. So all messages wait in Kafka before the domain
  # starts, and one ingest group takes up to 11,000 of them. The route's 10 seconds begin with its
  # first group, which leaves time for the last 1,000 to join the batch.
  Scenario: A batch in parts whose rows wait for rows behind them holds up its route no longer than a delivery may take
    Given Kafka is running
    And the production sticky scheduler is configured
    And node-1 starts with execution-data-memory-bytes = 1MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-1 starts with execution-transfer-extra-bytes = 192KiB
    And node-1 starts with interconnect-bulk-receive-window = 16KiB
    And node-1 starts with interconnect-bulk-chunk-bytes = 16KiB
    And node-1 starts with execution-relay-encoded-bytes = 384KiB
    And node-1 starts with execution-relay-decoded-bytes = 64KiB
    And node-1 starts with execution-relay-scratch-bytes = 64KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And node-1 starts with runtime-ingest-group-max-rows = 11000
    And node-1 starts with runtime-ingest-group-idle-flush = 5s
    And a 3 node nervix cluster is started
    And Kafka topic "paired_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "paired_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET REMOTE_RELAY_TOTAL_TIMEOUT = 10s;
      """
    Then node "node-1" eventually reports status containing "node=node-1 remote-relay-total-timeout running=10s"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA paired_event ( tenant STRING, seq I64 );
      CREATE SCHEMA paired_key ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA paired_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC paired_codec
        FROM WIRE SCHEMA paired_wire TO SCHEMA paired_event;
      CREATE RELAY paired_records SCHEMA paired_event UNPARAMETRIZED;
      CREATE RELAY paired_first SCHEMA paired_event UNPARAMETRIZED;
      CREATE RELAY paired_second SCHEMA paired_event UNPARAMETRIZED;
      CREATE RELAY paired_results SCHEMA paired_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT paired_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR paired_ingestor
        FROM paired_kafka TOPIC 'paired_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'paired_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING paired_codec
        TO paired_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 10s MAX BATCH SIZE 1MiB;
      CREATE JUNCTION paired_split
        FROM paired_records
        UNPARAMETRIZED
        TO paired_first INHERIT ALL FLUSH IMMEDIATE
        TO paired_second INHERIT ALL FLUSH IMMEDIATE;
      CREATE CORRELATOR paired_match
        LEFT FROM paired_first
        RIGHT FROM paired_second
        CORRELATE BY SCHEMA paired_key LEFT INHERIT ALL RIGHT INHERIT ALL
        MATCH EARLIEST
        MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO paired_results
          SET tenant = left.tenant,
              seq = right.seq
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER paired_emitter
        FROM paired_results
        TO paired_kafka TOPIC 'paired_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING paired_codec
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR paired_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY paired_records ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION paired_split ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY paired_first ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY paired_second ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE CORRELATOR paired_match ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY paired_results ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE EMITTER paired_emitter ONTO NODE node-1 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=paired_split owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=paired_first owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=paired_second owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=correlator name=paired_match owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=paired_results owner=node-3
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=paired_emitter owner=node-1
      """
    When 12000 Kafka messages with distinct tenants and sequence 1 are published to topic "paired_in_{{test_id}}"
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    Then within "120s" node "node-1" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 12000
      """
      domain="{{domain}}"
      ingestor="paired_ingestor"
      """
    And within "60s" the observed broker receives payloads
      """
      {"tenant":"tenant-0000","seq":1}
      """
    When these Kafka messages are rapidly published to topic "paired_in_{{test_id}}"
      """
      {"tenant":"next","seq":2}
      """
    Then within "60s" the observed broker receives payloads
      """
      {"tenant":"next","seq":2}
      """

  Scenario Outline: A batch whose lists the relay's owner cannot decode at once arrives in parts from a source <name>
    Given Kafka is running
    And the production sticky scheduler is configured
    And node-2 starts with interconnect-relay-decoded-bytes = 512B
    And a 3 node nervix cluster is started
    And Kafka topic "long_lists_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "long_lists_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA long_lists_event ( event_id STRING, history <list_type> );
      CREATE WIRE JSON SCHEMA long_lists_wire MODE STRICT ( event_id string, history array );
      CREATE WIRE JSON CODEC long_lists_codec
        FROM WIRE SCHEMA long_lists_wire TO SCHEMA long_lists_event;
      CREATE RELAY long_lists_records SCHEMA long_lists_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT long_lists_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR long_lists_ingestor
        FROM long_lists_kafka TOPIC 'long_lists_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'long_lists_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE <mode>
          ON QUIESCE SUSPEND DECODE USING long_lists_codec
        TO long_lists_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 3s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER long_lists_emitter
        FROM long_lists_records
        TO long_lists_kafka TOPIC 'long_lists_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING long_lists_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR long_lists_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY long_lists_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER long_lists_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=long_lists_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=long_lists_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=long_lists_emitter owner=node-2
      """
    When these Kafka messages are rapidly published to topic "long_lists_in_{{test_id}}"
      """
      {"event_id":"listed-1","history":[101,102,103,104,105,106,107,108,109,110,111,112,113,114,115,116]}
      {"event_id":"listed-2","history":[201,202,203,204,205,206,207,208,209,210,211,212,213,214,215,216]}
      {"event_id":"listed-3","history":[301,302,303,304,305,306,307,308,309,310,311,312,313,314,315,316]}
      {"event_id":"listed-4","history":[401,402,403,404,405,406,407,408,409,410,411,412,413,414,415,416]}
      {"event_id":"listed-5","history":[501,502,503,504,505,506,507,508,509,510,511,512,513,514,515,516]}
      {"event_id":"listed-6","history":[601,602,603,604,605,606,607,608,609,610,611,612,613,614,615,616]}
      {"event_id":"listed-7","history":[701,702,703,704,705,706,707,708,709,710,711,712,713,714,715,716]}
      {"event_id":"listed-8","history":[801,802,803,804,805,806,807,808,809,810,811,812,813,814,815,816]}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"listed-1","history":[101,102,103,104,105,106,107,108,109,110,111,112,113,114,115,116]}
      {"event_id":"listed-2","history":[201,202,203,204,205,206,207,208,209,210,211,212,213,214,215,216]}
      {"event_id":"listed-3","history":[301,302,303,304,305,306,307,308,309,310,311,312,313,314,315,316]}
      {"event_id":"listed-4","history":[401,402,403,404,405,406,407,408,409,410,411,412,413,414,415,416]}
      {"event_id":"listed-5","history":[501,502,503,504,505,506,507,508,509,510,511,512,513,514,515,516]}
      {"event_id":"listed-6","history":[601,602,603,604,605,606,607,608,609,610,611,612,613,614,615,616]}
      {"event_id":"listed-7","history":[701,702,703,704,705,706,707,708,709,710,711,712,713,714,715,716]}
      {"event_id":"listed-8","history":[801,802,803,804,805,806,807,808,809,810,811,812,813,814,815,816]}
      """

    # A row takes 144 bytes, 132 of them for its list, so node-2 decodes three rows at once. All the
    # lists together take twice what it decodes, so no part arrives that is measured with them all.
    Examples:
      | list_type | name                     | mode                                                                                    |
      | VEC<I64>  | without acknowledgements | NO ACK                                                                                  |
      | VEC<I64>  | with acknowledgements    | ACK PARALLEL MAX 2048 BATCH TIMEOUT 3s ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s |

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
