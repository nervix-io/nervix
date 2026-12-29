@remote_relay_sender_hold
Feature: Remote relay senders held back while the room for transfers is full

  Scenario: A delivery whose grant finds the relay owner's memory full is held past the dispatch bound and delivered once room returns
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "grant_hold_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "grant_hold_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA grant_hold_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA grant_hold_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC grant_hold_codec
        FROM WIRE SCHEMA grant_hold_wire TO SCHEMA grant_hold_event;
      CREATE RELAY grant_hold_records SCHEMA grant_hold_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT grant_hold_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR grant_hold_ingestor
        FROM grant_hold_kafka TOPIC 'grant_hold_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'grant_hold_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING grant_hold_codec
        TO grant_hold_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER grant_hold_emitter
        FROM grant_hold_records
        TO grant_hold_kafka TOPIC 'grant_hold_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING grant_hold_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus statements are executed on the leader node
      """
      RELOCATE INGESTOR grant_hold_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY grant_hold_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER grant_hold_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=grant_hold_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=grant_hold_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=grant_hold_emitter owner=node-2
      """
    When node "node-2" fills its Data, leaving room for no relay grant
    And these Kafka messages are rapidly published to topic "grant_hold_in_{{test_id}}"
      """
      {"event_id":"held-1"}
      {"event_id":"held-2"}
      {"event_id":"held-3"}
      {"event_id":"held-4"}
      {"event_id":"held-5"}
      {"event_id":"held-6"}
      {"event_id":"held-7"}
      {"event_id":"held-8"}
      """
    # The grant waits for relay room for as long as its sender lets the receiver hold it, half the
    # delivery's dispatch timeout, and is then answered with the capacity refusal the delivery is
    # held back on.
    Then within "60s" node "node-2" observability metric "nervix_interconnect_relay_grant_refusals_total" with labels eventually reaches at least 1
      """
      direction="inbound"
      reason="memory"
      """
    When node "node-2" keeps the room it filled for "8s" before releasing it
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"held-1"}
      {"event_id":"held-2"}
      {"event_id":"held-3"}
      {"event_id":"held-4"}
      {"event_id":"held-5"}
      {"event_id":"held-6"}
      {"event_id":"held-7"}
      {"event_id":"held-8"}
      """
    And node "node-2" observability metric "nervix_interconnect_relay_grant_refusals_total" with labels eventually reaches at least 1
      """
      direction="inbound"
      reason="memory"
      """
    And node "node-1" observability metric "nervix_interconnect_relay_grant_refusals_total" with labels eventually reaches at least 1
      """
      direction="outbound"
      reason="memory"
      """
    And within "30s" node "node-2" observability metric "nervix_interconnect_relay_attempts" with labels eventually equals 0
      """
      """

  Scenario: A delivery whose sender has no room for its record storage is held and delivered once room returns
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "storage_hold_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "storage_hold_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA storage_hold_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA storage_hold_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC storage_hold_codec
        FROM WIRE SCHEMA storage_hold_wire TO SCHEMA storage_hold_event;
      CREATE RELAY storage_hold_records SCHEMA storage_hold_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT storage_hold_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR storage_hold_ingestor
        FROM storage_hold_kafka TOPIC 'storage_hold_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'storage_hold_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING storage_hold_codec
        TO storage_hold_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER storage_hold_emitter
        FROM storage_hold_records
        TO storage_hold_kafka TOPIC 'storage_hold_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING storage_hold_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus statements are executed on the leader node
      """
      RELOCATE INGESTOR storage_hold_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY storage_hold_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER storage_hold_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=storage_hold_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=storage_hold_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=storage_hold_emitter owner=node-2
      """
    When node "node-1" fills the room for its transfers before it stores the records of its next delivery
    And these Kafka messages are rapidly published to topic "storage_hold_in_{{test_id}}"
      """
      {"event_id":"stored-1"}
      {"event_id":"stored-2"}
      {"event_id":"stored-3"}
      {"event_id":"stored-4"}
      {"event_id":"stored-5"}
      {"event_id":"stored-6"}
      {"event_id":"stored-7"}
      {"event_id":"stored-8"}
      """
    Then within "60s" node "node-1" has filled the room for its transfers
    When node "node-1" keeps the room it filled for "2s" before releasing it
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"stored-1"}
      {"event_id":"stored-2"}
      {"event_id":"stored-3"}
      {"event_id":"stored-4"}
      {"event_id":"stored-5"}
      {"event_id":"stored-6"}
      {"event_id":"stored-7"}
      {"event_id":"stored-8"}
      """
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

  # A sender keeps every delivery a receiver held back, with its encoded body, until it asks again.
  # Node-1's Data and Transfer Extra hold the batches in motion beside some of their encoded bodies,
  # and the remaining deliveries wait for room for theirs. The held-back deliveries may never wait
  # for room to ask again behind them: once node-2 has room, they ask, the receiver takes them in
  # turn, and every batch arrives.
  Scenario: A sender whose transfer room is full of held-back deliveries asks again once the receiver has room
    Given Kafka is running
    And the production sticky scheduler is configured
    And node-1 starts with execution-data-memory-bytes = 2MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-1 starts with execution-transfer-extra-bytes = 256KiB
    And node-1 starts with interconnect-bulk-receive-window = 64KiB
    And node-1 starts with execution-relay-encoded-bytes = 384KiB
    And node-1 starts with execution-relay-decoded-bytes = 384KiB
    And node-1 starts with execution-relay-scratch-bytes = 192KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And a 3 node nervix cluster is started
    And Kafka topic "full_sender_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "full_sender_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA full_sender_input ( event_id STRING, lane I64 );
      CREATE SCHEMA full_sender_event ( event_id STRING, lane I64, padding STRING );
      CREATE SCHEMA full_sender_output ( event_id STRING );
      CREATE WIRE JSON SCHEMA full_sender_input_wire MODE STRICT ( event_id string, lane integer );
      CREATE WIRE JSON SCHEMA full_sender_output_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC full_sender_input_codec
        FROM WIRE SCHEMA full_sender_input_wire TO SCHEMA full_sender_input;
      CREATE WIRE JSON CODEC full_sender_output_codec
        FROM WIRE SCHEMA full_sender_output_wire TO SCHEMA full_sender_output;
      CREATE RELAY full_sender_relay_1 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE RELAY full_sender_relay_2 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE RELAY full_sender_relay_3 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE RELAY full_sender_relay_4 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE RELAY full_sender_relay_5 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE RELAY full_sender_relay_6 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE RELAY full_sender_relay_7 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE RELAY full_sender_relay_8 SCHEMA full_sender_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT full_sender_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR full_sender_ingestor
        FROM full_sender_kafka TOPIC 'full_sender_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'full_sender_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE ACK PARALLEL MAX 64 BATCH TIMEOUT 100ms ACK TIMEOUT 3m RETRY POLICY BACKOFF 200ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING full_sender_input_codec
        TO full_sender_relay_1 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 1
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB
        TO full_sender_relay_2 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 2
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB
        TO full_sender_relay_3 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 3
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB
        TO full_sender_relay_4 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 4
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB
        TO full_sender_relay_5 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 5
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB
        TO full_sender_relay_6 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 6
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB
        TO full_sender_relay_7 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 7
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB
        TO full_sender_relay_8 INHERIT ALL SET padding = repeat('x', 50000) WHERE lane = 8
          UNPARAMETRIZED FLUSH EACH 1s MAX BATCH SIZE 160KiB;
      CREATE KAFKA TOPIC EMITTER full_sender_emitter
        FROM full_sender_relay_1, full_sender_relay_2, full_sender_relay_3, full_sender_relay_4, full_sender_relay_5, full_sender_relay_6, full_sender_relay_7, full_sender_relay_8
        TO full_sender_kafka TOPIC 'full_sender_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING full_sender_output_codec
        INHERIT event_id FLUSH IMMEDIATE;
      START;
      """
    And these Plexus statements are executed on the leader node
      """
      RELOCATE INGESTOR full_sender_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY full_sender_relay_1, RELAY full_sender_relay_2, RELAY full_sender_relay_3, RELAY full_sender_relay_4, RELAY full_sender_relay_5, RELAY full_sender_relay_6, RELAY full_sender_relay_7, RELAY full_sender_relay_8, EMITTER full_sender_emitter ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=full_sender_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_1 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_2 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_3 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_4 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_5 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_6 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_7 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=full_sender_relay_8 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=full_sender_emitter owner=node-2
      """
    When node "node-2" fills its Data, leaving room for no relay grant
    # Three records of 50,000 characters for every relay make one batch of about 150 KB each, so
    # node-1 holds them in Data and fills the Transfer Extra with the first deliveries' charges.
    And these Kafka messages are rapidly published to topic "full_sender_in_{{test_id}}"
      """
      {"event_id":"held-1-0","lane":1}
      {"event_id":"held-2-0","lane":2}
      {"event_id":"held-3-0","lane":3}
      {"event_id":"held-4-0","lane":4}
      {"event_id":"held-5-0","lane":5}
      {"event_id":"held-6-0","lane":6}
      {"event_id":"held-7-0","lane":7}
      {"event_id":"held-8-0","lane":8}
      {"event_id":"held-1-1","lane":1}
      {"event_id":"held-2-1","lane":2}
      {"event_id":"held-3-1","lane":3}
      {"event_id":"held-4-1","lane":4}
      {"event_id":"held-5-1","lane":5}
      {"event_id":"held-6-1","lane":6}
      {"event_id":"held-7-1","lane":7}
      {"event_id":"held-8-1","lane":8}
      {"event_id":"held-1-2","lane":1}
      {"event_id":"held-2-2","lane":2}
      {"event_id":"held-3-2","lane":3}
      {"event_id":"held-4-2","lane":4}
      {"event_id":"held-5-2","lane":5}
      {"event_id":"held-6-2","lane":6}
      {"event_id":"held-7-2","lane":7}
      {"event_id":"held-8-2","lane":8}
      """
    Then within "60s" node "node-1" observability metric "nervix_interconnect_relay_grant_refusals_total" with labels eventually reaches at least 6
      """
      direction="outbound"
      reason="memory"
      """
    When node "node-2" keeps the room it filled for "8s" before releasing it
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"held-1-0"}
      {"event_id":"held-2-0"}
      {"event_id":"held-3-0"}
      {"event_id":"held-4-0"}
      {"event_id":"held-5-0"}
      {"event_id":"held-6-0"}
      {"event_id":"held-7-0"}
      {"event_id":"held-8-0"}
      {"event_id":"held-1-1"}
      {"event_id":"held-2-1"}
      {"event_id":"held-3-1"}
      {"event_id":"held-4-1"}
      {"event_id":"held-5-1"}
      {"event_id":"held-6-1"}
      {"event_id":"held-7-1"}
      {"event_id":"held-8-1"}
      {"event_id":"held-1-2"}
      {"event_id":"held-2-2"}
      {"event_id":"held-3-2"}
      {"event_id":"held-4-2"}
      {"event_id":"held-5-2"}
      {"event_id":"held-6-2"}
      {"event_id":"held-7-2"}
      {"event_id":"held-8-2"}
      """
    # The source settles what it read in batches, so it counts no outcome per record: its consumer
    # group commits past all 24 positions only once every record was acknowledged.
    And within "60s" Kafka consumer group "full_sender_group_{{test_id}}" next offset for topic "full_sender_in_{{test_id}}" partition 0 is "at least 24"
    And node "node-1" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 0
      """
      ingestor="full_sender_ingestor"
      outcome="failed"
      """
    And node "node-1" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 0
      """
      ingestor="full_sender_ingestor"
      outcome="timed_out"
      """
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """
