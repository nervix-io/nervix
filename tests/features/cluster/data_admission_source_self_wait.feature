@data_admission
Feature: A source never waits for room in Data that its own read holds
  A source admits each payload into Data once, while holding nothing of Data that only its own
  progress could give back. A single message between half of Data and Data, several sources
  reading at once, and one multi-message read larger than Data all make progress and deliver
  every record, while a single message larger than Data is refused once.

  Scenario Outline: A <delivery> broker source delivers a message above half of Data and lets another source read behind it on a cluster of <cluster_size>
    Given Kafka is running
    And node-1 starts with execution-data-memory-bytes = 512KiB
    And node-1 starts with execution-relay-encoded-bytes = 96KiB
    And node-1 starts with execution-relay-decoded-bytes = 96KiB
    And node-1 starts with execution-relay-scratch-bytes = 48KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "big_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "small_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "big_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA padded_event ( tenant STRING, event_id STRING, pad STRING );
      CREATE SCHEMA summary_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA padded_wire MODE STRICT ( tenant string, event_id string, pad string );
      CREATE WIRE JSON SCHEMA summary_wire MODE STRICT ( tenant string, event_id string );
      CREATE WIRE JSON CODEC padded_codec FROM WIRE SCHEMA padded_wire TO SCHEMA padded_event;
      CREATE WIRE JSON CODEC summary_codec FROM WIRE SCHEMA summary_wire TO SCHEMA summary_event;
      CREATE SCHEMA branch_key ( tenant STRING );
      CREATE PARAMETRIZER branch_part SCHEMA branch_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY big_records SCHEMA padded_event PARAMETRIZED BY branch_part;
      CREATE RELAY small_records SCHEMA summary_event PARAMETRIZED BY branch_part;
      CREATE KAFKA CLIENT self_wait_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR big_ingestor
        FROM self_wait_kafka TOPIC 'big_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'big_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          <mode>
          ON QUIESCE SUSPEND DECODE USING padded_codec
        TO big_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR small_ingestor
        FROM self_wait_kafka TOPIC 'small_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'small_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING summary_codec
        TO small_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER big_emitter FROM big_records
        TO self_wait_kafka TOPIC 'big_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING summary_codec
        SET tenant = input.tenant, event_id = input.event_id FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER small_emitter FROM small_records
        TO self_wait_kafka TOPIC 'big_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING summary_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the leader node is configured with these Plexus statements
      """
      RELOCATE INGESTOR big_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE INGESTOR small_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY big_records ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER big_emitter ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When these Kafka messages padded to 320000 bytes are rapidly published to topic "big_in_{{test_id}}"
      """
      {"tenant":"a","event_id":"big-a-1"}
      {"tenant":"b","event_id":"big-b-1"}
      """
    And these Kafka messages are rapidly published to topic "small_in_{{test_id}}"
      """
      {"tenant":"a","event_id":"small-a-1"}
      {"tenant":"b","event_id":"small-b-1"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"a","event_id":"big-a-1"}
      {"tenant":"b","event_id":"big-b-1"}
      {"tenant":"a","event_id":"small-a-1"}
      {"tenant":"b","event_id":"small-b-1"}
      """
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

    Examples:
      | cluster_size | delivery       | mode                                                                                         |
      | 1            | unacknowledged | MODE NO ACK                                                                                  |
      | 3            | unacknowledged | MODE NO ACK                                                                                  |
      | 1            | sequential     | MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s                         |
      | 3            | sequential     | MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s                         |
      | 1            | parallel       | MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 100ms ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s |
      | 3            | parallel       | MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 100ms ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s |

  Scenario Outline: A polling source delivers a message above half of Data and lets another source read behind it on a cluster of <cluster_size>
    Given Kafka is running
    And HTTP receiver "poll_big" is running
    And HTTP receiver "poll_big" answers unscripted requests with "respond 204"
    And node-1 starts with execution-data-memory-bytes = 512KiB
    And node-1 starts with execution-relay-encoded-bytes = 96KiB
    And node-1 starts with execution-relay-decoded-bytes = 96KiB
    And node-1 starts with execution-relay-scratch-bytes = 48KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "poll_small_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "poll_big_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA padded_event ( tenant STRING, event_id STRING, pad STRING );
      CREATE SCHEMA summary_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA padded_wire MODE STRICT ( tenant string, event_id string, pad string );
      CREATE WIRE JSON SCHEMA summary_wire MODE STRICT ( tenant string, event_id string );
      CREATE WIRE JSON CODEC padded_codec FROM WIRE SCHEMA padded_wire TO SCHEMA padded_event;
      CREATE WIRE JSON CODEC summary_codec FROM WIRE SCHEMA summary_wire TO SCHEMA summary_event;
      CREATE SCHEMA branch_key ( tenant STRING );
      CREATE PARAMETRIZER branch_part SCHEMA branch_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY poll_records SCHEMA padded_event PARAMETRIZED BY branch_part;
      CREATE RELAY small_records SCHEMA summary_event PARAMETRIZED BY branch_part;
      CREATE HTTP CLIENT poll_api CONFIG {
        endpoint = '{{http_receiver.poll_big}}/events', timeout_ms = 30000
      };
      CREATE KAFKA CLIENT poll_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE HTTP REQUEST INGESTOR poll_ingestor
        FROM poll_api METHOD 'GET' MAX BODY SIZE 512KiB
          ON RESPONSE 2xx OK
          ON RESPONSE ANY RETRY
          EVERY 200ms
          MODE NO ACK ON QUIESCE SUSPEND DECODE USING padded_codec
        TO poll_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR small_ingestor
        FROM poll_kafka TOPIC 'poll_small_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'poll_small_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE NO ACK ON QUIESCE SUSPEND DECODE USING summary_codec
        TO small_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER poll_emitter FROM poll_records
        TO poll_kafka TOPIC 'poll_big_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING summary_codec
        SET tenant = input.tenant, event_id = input.event_id FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER small_emitter FROM small_records
        TO poll_kafka TOPIC 'poll_big_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING summary_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the leader node is configured with these Plexus statements
      """
      RELOCATE INGESTOR poll_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE INGESTOR small_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY poll_records ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER poll_emitter ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When HTTP receiver "poll_big" answers with
      """
      respond 200; part {"tenant":"a","event_id":"poll-big-1","pad":"; part bytes 320000; part "}
      """
    And these Kafka messages are rapidly published to topic "poll_small_in_{{test_id}}"
      """
      {"tenant":"b","event_id":"small-b-1"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"a","event_id":"poll-big-1"}
      {"tenant":"b","event_id":"small-b-1"}
      """
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Several sources whose reads together exceed Data never block each other on a cluster of <cluster_size>
    Given Kafka is running
    And node-1 starts with execution-data-memory-bytes = 512KiB
    And node-1 starts with execution-relay-encoded-bytes = 96KiB
    And node-1 starts with execution-relay-decoded-bytes = 96KiB
    And node-1 starts with execution-relay-scratch-bytes = 48KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "peer_in_1_{{test_id}}" exists with 1 partitions
    And Kafka topic "peer_in_2_{{test_id}}" exists with 1 partitions
    And Kafka topic "peer_in_3_{{test_id}}" exists with 1 partitions
    And Kafka topic "peer_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA padded_event ( tenant STRING, event_id STRING, pad STRING );
      CREATE SCHEMA summary_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA padded_wire MODE STRICT ( tenant string, event_id string, pad string );
      CREATE WIRE JSON SCHEMA summary_wire MODE STRICT ( tenant string, event_id string );
      CREATE WIRE JSON CODEC padded_codec FROM WIRE SCHEMA padded_wire TO SCHEMA padded_event;
      CREATE WIRE JSON CODEC summary_codec FROM WIRE SCHEMA summary_wire TO SCHEMA summary_event;
      CREATE SCHEMA branch_key ( tenant STRING );
      CREATE PARAMETRIZER branch_part SCHEMA branch_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY peer_records SCHEMA padded_event PARAMETRIZED BY branch_part;
      CREATE KAFKA CLIENT peer_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR peer_1
        FROM peer_kafka TOPIC 'peer_in_1_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'peer_group_1_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING padded_codec
        TO peer_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR peer_2
        FROM peer_kafka TOPIC 'peer_in_2_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'peer_group_2_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING padded_codec
        TO peer_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR peer_3
        FROM peer_kafka TOPIC 'peer_in_3_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'peer_group_3_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING padded_codec
        TO peer_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER peer_emitter FROM peer_records
        TO peer_kafka TOPIC 'peer_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING summary_codec
        SET tenant = input.tenant, event_id = input.event_id FLUSH IMMEDIATE;
      START;
      """
    And the leader node is configured with these Plexus statements
      """
      RELOCATE INGESTOR peer_1 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE INGESTOR peer_2 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE INGESTOR peer_3 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY peer_records ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER peer_emitter ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When node "node-1" fills its Data
    And these Kafka messages padded to 220000 bytes are rapidly published to topic "peer_in_1_{{test_id}}"
      """
      {"tenant":"a","event_id":"peer-1"}
      """
    And these Kafka messages padded to 220000 bytes are rapidly published to topic "peer_in_2_{{test_id}}"
      """
      {"tenant":"b","event_id":"peer-2"}
      """
    And these Kafka messages padded to 220000 bytes are rapidly published to topic "peer_in_3_{{test_id}}"
      """
      {"tenant":"a","event_id":"peer-3"}
      """
    Then within "30s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually reaches at least 3
      """
      kind="source"
      """
    When node "node-1" releases the room it filled
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"a","event_id":"peer-1"}
      {"tenant":"b","event_id":"peer-2"}
      {"tenant":"a","event_id":"peer-3"}
      """
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: One MODE ACK PARALLEL read whose messages together exceed Data delivers all of them on a cluster of <cluster_size>
    Given Kafka is running
    And every node starts with execution-data-memory-bytes = 1MiB
    And every node starts with execution-relay-encoded-bytes = 192KiB
    And every node starts with execution-relay-decoded-bytes = 192KiB
    And every node starts with execution-relay-scratch-bytes = 96KiB
    And every node starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And every node starts with public-listener-http1-buffer-bytes = 8KiB
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "parallel_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "parallel_out_{{test_id}}" is observed
    When these Kafka messages padded to 150000 bytes are rapidly published to topic "parallel_in_{{test_id}}"
      """
      {"tenant":"a","event_id":"p-1"}
      {"tenant":"b","event_id":"p-2"}
      {"tenant":"a","event_id":"p-3"}
      {"tenant":"b","event_id":"p-4"}
      {"tenant":"a","event_id":"p-5"}
      {"tenant":"b","event_id":"p-6"}
      {"tenant":"a","event_id":"p-7"}
      {"tenant":"b","event_id":"p-8"}
      """
    And these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA padded_event ( tenant STRING, event_id STRING, pad STRING );
      CREATE SCHEMA summary_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA padded_wire MODE STRICT ( tenant string, event_id string, pad string );
      CREATE WIRE JSON SCHEMA summary_wire MODE STRICT ( tenant string, event_id string );
      CREATE WIRE JSON CODEC padded_codec FROM WIRE SCHEMA padded_wire TO SCHEMA padded_event;
      CREATE WIRE JSON CODEC summary_codec FROM WIRE SCHEMA summary_wire TO SCHEMA summary_event;
      CREATE SCHEMA branch_key ( tenant STRING );
      CREATE PARAMETRIZER branch_part SCHEMA branch_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY parallel_records SCHEMA padded_event PARAMETRIZED BY branch_part;
      CREATE KAFKA CLIENT parallel_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR parallel_ingestor
        FROM parallel_kafka TOPIC 'parallel_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'parallel_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING padded_codec
        TO parallel_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER parallel_emitter FROM parallel_records
        TO parallel_kafka TOPIC 'parallel_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING summary_codec
        SET tenant = input.tenant, event_id = input.event_id FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_local
        FROM parallel_ingestor
        TO parallel_emitter
        REQUIRE COLOCATION RANK 1;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "parallel_ingestor" is saved as placeholder "parallel_owner"
    And within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"a","event_id":"p-1"}
      {"tenant":"b","event_id":"p-2"}
      {"tenant":"a","event_id":"p-3"}
      {"tenant":"b","event_id":"p-4"}
      {"tenant":"a","event_id":"p-5"}
      {"tenant":"b","event_id":"p-6"}
      {"tenant":"a","event_id":"p-7"}
      {"tenant":"b","event_id":"p-8"}
      """
    And node "{{parallel_owner}}" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A single message larger than Data is refused once and messages after it are delivered on a cluster of <cluster_size>
    Given Kafka is running
    And node-1 starts with execution-data-memory-bytes = 512KiB
    And node-1 starts with execution-relay-encoded-bytes = 96KiB
    And node-1 starts with execution-relay-decoded-bytes = 96KiB
    And node-1 starts with execution-relay-scratch-bytes = 48KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "oversized_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "oversized_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA padded_event ( tenant STRING, event_id STRING, pad STRING );
      CREATE SCHEMA summary_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA padded_wire MODE STRICT ( tenant string, event_id string, pad string );
      CREATE WIRE JSON SCHEMA summary_wire MODE STRICT ( tenant string, event_id string );
      CREATE WIRE JSON CODEC padded_codec FROM WIRE SCHEMA padded_wire TO SCHEMA padded_event;
      CREATE WIRE JSON CODEC summary_codec FROM WIRE SCHEMA summary_wire TO SCHEMA summary_event;
      CREATE SCHEMA branch_key ( tenant STRING );
      CREATE PARAMETRIZER branch_part SCHEMA branch_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY oversized_records SCHEMA padded_event PARAMETRIZED BY branch_part;
      CREATE KAFKA CLIENT oversized_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR oversized_ingestor
        FROM oversized_kafka TOPIC 'oversized_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'oversized_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING padded_codec
        TO oversized_records INHERIT ALL
          PARAMETRIZED BY branch_part SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER oversized_emitter FROM oversized_records
        TO oversized_kafka TOPIC 'oversized_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING summary_codec
        SET tenant = input.tenant, event_id = input.event_id FLUSH IMMEDIATE;
      START;
      """
    And the leader node is configured with these Plexus statements
      """
      RELOCATE INGESTOR oversized_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY oversized_records ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER oversized_emitter ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When these Kafka messages padded to 600000 bytes are rapidly published to topic "oversized_in_{{test_id}}"
      """
      {"tenant":"a","event_id":"too-big-1"}
      """
    And these Kafka messages padded to 320000 bytes are rapidly published to topic "oversized_in_{{test_id}}"
      """
      {"tenant":"b","event_id":"after-1"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"b","event_id":"after-1"}
      """
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 1
      """
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
