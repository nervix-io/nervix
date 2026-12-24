Feature: Kafka ingestion
  Background:
    Given Kafka is running

  Scenario Outline: Kafka ingestor delivers JSON payloads to a subscribed relay
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST INSTANCES <instances> MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    When Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":42}
      """
    Then Kafka consumer group "nervix_cucumber_{{test_id}}" eventually has <instances> consumers
    And the relay subscription receives a payload
      """
      "user_id":42
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | instances | replica_count |
      | 1            | 1         | 0             |
      | 1            | 2         | 0             |
      | 3            | 1         | 0             |
      | 3            | 2         | 0             |
      | 3            | 1         | 1             |
      | 3            | 2         | 1             |

  @kafka_group_worker
  Scenario Outline: Kafka takes up a changed group assignment on connector workers and keeps reading
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "group_worker_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      } INGESTOR {
        'session.timeout.ms' = '6000',
        'heartbeat.interval.ms' = '500'
      };
      CREATE KAFKA TOPIC INGESTOR incoming
        FROM kafka_main TOPIC 'group_worker_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'group_worker_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" Kafka consumer group "group_worker_{{test_id}}" eventually has 1 consumers
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR incoming;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    # Opening the consumer, subscribing, and accepting the assignment each use the connector executor.
    And within "10s" node "{{ingestor_owner}}" sees at least 3 connector calls completed
    When Kafka message is published to topic "group_worker_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "15s" the relay subscription receives a payload
      """
      "seq":1
      """
    And within "10s" Kafka consumer group "group_worker_{{test_id}}" next offset for topic "group_worker_{{test_id}}" partition 0 is "at least 1"
    When an external member joins Kafka consumer group "group_worker_{{test_id}}" on topic "group_worker_{{test_id}}"
    Then within "15s" the external member of Kafka consumer group "group_worker_{{test_id}}" holds topic "group_worker_{{test_id}}" partition 0
    When the external member leaves Kafka consumer group "group_worker_{{test_id}}"
    Then within "10s" Kafka consumer group "group_worker_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "group_worker_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "15s" the relay subscription receives a payload
      """
      "seq":2
      """
    And within "10s" Kafka consumer group "group_worker_{{test_id}}" next offset for topic "group_worker_{{test_id}}" partition 0 is "at least 2"
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka emitter forwards a multi-chunk unparametrized batch with exact count parity
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "forwarding_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "forwarding_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "forwarding_output_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA forwarding_event (
        user_id I64
      );
      CREATE WIRE JSON SCHEMA forwarding_event_wire MODE STRICT (
        user_id integer
      );
      CREATE WIRE JSON CODEC forwarding_event_codec
        FROM WIRE SCHEMA forwarding_event_wire
        TO SCHEMA forwarding_event;
      CREATE RELAY forwarding_events SCHEMA forwarding_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR kafka_forwarding_ingestor
        FROM kafka_main TOPIC 'forwarding_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_forwarding_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING forwarding_event_codec
        TO forwarding_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER kafka_forward
        FROM forwarding_events
        ATTACHED
        TO kafka_main TOPIC 'forwarding_output_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING forwarding_event_codec
        INHERIT ALL
        FLUSH EACH 500ms MAX BATCH SIZE 1MiB;
      START;
      """
    And 4096 JSON messages with user id 42 are rapidly published to "KAFKA" input "forwarding_input_{{test_id}}"
    Then within "30s" the observed broker receives exactly 4096 messages

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The consumer's read-ahead is bounded far below the backlog: librdkafka holds at most
  # queued.max.messages.kbytes (here 1,000 bytes) plus one fetch of at most
  # max.partition.fetch.bytes per partition, and fetches again only as the ingestor drains it.
  Scenario Outline: A Kafka ingestor whose client bounds its read-ahead far below the backlog reads all of it on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "bounded_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "bounded_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "bounded_output_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA bounded_event (
        user_id I64
      );
      CREATE WIRE JSON SCHEMA bounded_event_wire MODE STRICT (
        user_id integer
      );
      CREATE WIRE JSON CODEC bounded_event_codec
        FROM WIRE SCHEMA bounded_event_wire
        TO SCHEMA bounded_event;
      CREATE RELAY bounded_events SCHEMA bounded_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_bounded
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        } INGESTOR { 'queued.max.messages.kbytes' = '1', 'queued.min.messages' = '1', 'max.partition.fetch.bytes' = '1024' };
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR kafka_bounded_ingestor
        FROM kafka_bounded TOPIC 'bounded_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_bounded_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING bounded_event_codec
        TO bounded_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER kafka_bounded_forward
        FROM bounded_events
        ATTACHED
        TO kafka_main TOPIC 'bounded_output_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING bounded_event_codec
        INHERIT ALL
        FLUSH EACH 500ms MAX BATCH SIZE 1MiB;
      START;
      """
    And 4096 JSON messages with user id 42 are rapidly published to "KAFKA" input "bounded_input_{{test_id}}"
    Then within "60s" the observed broker receives exactly 4096 messages

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @ingestor_group_programs
  Scenario Outline: Kafka NO ACK executes ingestor programs once for a collected ingest group
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    # Close the group on the sixteenth row, allowing delays between one-message polls.
    And node-1 starts with runtime-ingest-group-max-rows = 16
    And node-1 starts with runtime-ingest-group-idle-flush = 30s
    And node-1 starts with runtime-unacknowledged-poll-batch = 1
    And node-2 starts with runtime-ingest-group-max-rows = 16
    And node-2 starts with runtime-ingest-group-idle-flush = 30s
    And node-2 starts with runtime-unacknowledged-poll-batch = 1
    And node-3 starts with runtime-ingest-group-max-rows = 16
    And node-3 starts with runtime-ingest-group-idle-flush = 30s
    And node-3 starts with runtime-unacknowledged-poll-batch = 1
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "grouped_program_input_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA grouped_event (
        user_id I64
      );
      CREATE SCHEMA routed_grouped_event (
        user_id I64,
        group_clock DATETIME
      );
      CREATE WIRE JSON SCHEMA grouped_event_wire MODE STRICT (
        user_id integer
      );
      CREATE WIRE JSON CODEC grouped_event_codec
        FROM WIRE SCHEMA grouped_event_wire
        TO SCHEMA grouped_event;
      CREATE RELAY grouped_events SCHEMA routed_grouped_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR grouped_event_ingestor
        FROM kafka_main TOPIC 'grouped_program_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_grouped_program_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING grouped_event_codec
        FILTER WHERE now() = now()
        TO grouped_events
        INHERIT ALL
        SET group_clock = now()
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION grouped_events_subscription TO grouped_events;
      """
    And 16 JSON messages with user id 42 are rapidly published to "KAFKA" input "grouped_program_input_{{test_id}}"
    And these Plexus commands are executed
      """
      START;
      """
    Then within "20s" 16 relay subscription payloads share field "group_clock"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka NO ACK keeps the rest of a collected ingest group when one message fails to decode
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "mixed_group_input_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA mixed_event (
        tenant STRING,
        user_id I64
      );
      CREATE WIRE JSON SCHEMA mixed_event_wire MODE STRICT (
        tenant string,
        user_id integer
      );
      CREATE WIRE JSON CODEC mixed_event_codec
        FROM WIRE SCHEMA mixed_event_wire
        TO SCHEMA mixed_event;
      CREATE RELAY mixed_events SCHEMA mixed_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR mixed_event_ingestor
        FROM kafka_main TOPIC 'mixed_group_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_mixed_group_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING mixed_event_codec
        TO mixed_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION mixed_events_subscription TO mixed_events;
      """
    And these Kafka messages are rapidly published to topic "mixed_group_input_{{test_id}}"
      """
      {"tenant":"acme","user_id":1}
      {"tenant":"acme","user_id":"two"}
      {"tenant":"beta","user_id":3}
      {"tenant":"beta","user_id":4}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then within "20s" the relay subscription receives payloads
      """
      "tenant":"acme","user_id":1
      "tenant":"beta","user_id":3
      "tenant":"beta","user_id":4
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka NO ACK keeps the nested lists of a collected ingest group exact when a <wire_format> message is refused inside one
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "nested_group_input_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA nested_event (
        tenant STRING,
        matrix <matrix_type>
      );
      CREATE WIRE <wire_format> SCHEMA nested_event_wire MODE STRICT (
        tenant <tenant_wire_type>,
        matrix array
      );
      CREATE WIRE <wire_format> CODEC nested_event_codec
        FROM WIRE SCHEMA nested_event_wire
        TO SCHEMA nested_event;
      CREATE SCHEMA nested_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_nested_tenant SCHEMA nested_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY nested_events SCHEMA nested_event PARAMETRIZED BY by_nested_tenant;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR nested_event_ingestor
        FROM kafka_main TOPIC 'nested_group_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_nested_group_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING nested_event_codec
        TO nested_events
        INHERIT ALL
        PARAMETRIZED BY by_nested_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION nested_events_subscription TO nested_events;
      """
    And these Kafka messages encoded as "<wire_format>" are rapidly published to topic "nested_group_input_{{test_id}}"
      """
      {"tenant":"acme","matrix":[[1,2],[3]]}
      {"tenant":"beta","matrix":[[4],[5,300]]}
      {"tenant":"acme","matrix":[[6],[7,8]]}
      {"tenant":"beta","matrix":[[9],[10,11]]}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then within "20s" the relay subscription receives payloads
      """
      payload={"matrix":[[1,2],[3]],"tenant":"acme"}
      payload={"matrix":[[6],[7,8]],"tenant":"acme"}
      payload={"matrix":[[9],[10,11]],"tenant":"beta"}
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | wire_format | tenant_wire_type | matrix_type  |
      | 1            | JSON        | string           | VEC<VEC<U8>> |
      | 3            | JSON        | string           | VEC<VEC<U8>> |
      | 1            | CBOR        | text             | VEC<VEC<U8>> |
      | 3            | CBOR        | text             | VEC<VEC<U8>> |

  @decode_rejection
  Scenario Outline: A Kafka <mode_name> ingestor consumes a payload its codec refuses, reports its record and delivers the next one
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "poison_input_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA poison_event (
        tenant STRING,
        user_id I64
      );
      CREATE WIRE JSON SCHEMA poison_event_wire MODE STRICT (
        tenant string,
        user_id integer
      );
      CREATE WIRE JSON CODEC poison_event_codec
        FROM WIRE SCHEMA poison_event_wire
        TO SCHEMA poison_event;
      CREATE RELAY poison_events SCHEMA poison_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR poison_ingestor
        FROM kafka_main TOPIC 'poison_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_poison_{{test_id}}' START AT EARLIEST
        MODE <mode>
        ON QUIESCE SUSPEND DECODE USING poison_event_codec
        TO poison_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION poison_events_subscription TO poison_events;
      """
    And these Kafka messages are rapidly published to topic "poison_input_{{test_id}}"
      """
      {"tenant":"acme","user_id":"one"}
      {"tenant":"acme","user_id":2}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" the relay subscription receives a payload
      """
      "tenant":"acme","user_id":2
      """
    And within "30s" the active session observes a server error containing
      """
      ingestor 'poison_ingestor' message error in domain '{{domain}}': decode rejection
      """
    And the last server error contains
      """
      codec 'poison_event_codec' refused the payload from Kafka topic 'poison_input_{{test_id}}' partition 0 offset 0: codec 'poison_event_codec' failed to parse field 'user_id'
      """
    And within "30s" DESCRIBE INGESTOR "poison_ingestor" on the leader node contains
      """
      nervix_ingestor_decode_rejections_total: 1
      """
    And within "30s" DESCRIBE INGESTOR "poison_ingestor" on the leader node contains
      """
      codec 'poison_event_codec' refused the payload from Kafka topic 'poison_input_{{test_id}}' partition 0 offset 0
      """
    And within "30s" Kafka consumer group "nervix_cucumber_poison_{{test_id}}" next offset for topic "poison_input_{{test_id}}" partition 0 is "at least 2"

    Examples:
      | cluster_size | mode_name      | mode                                                                                     |
      | 1            | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 3            | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 1            | ACK PARALLEL   | ACK PARALLEL MAX 8 BATCH TIMEOUT 500ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 3            | ACK PARALLEL   | ACK PARALLEL MAX 8 BATCH TIMEOUT 500ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |

  @decode_rejection
  Scenario Outline: A Kafka ingestor whose own arm drops a codec error consumes a payload its codec refuses without reporting it, and counts it
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "ignored_poison_input_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA poison_event (
        tenant STRING,
        user_id I64
      );
      CREATE WIRE JSON SCHEMA poison_event_wire MODE STRICT (
        tenant string,
        user_id integer
      );
      CREATE WIRE JSON CODEC poison_event_codec
        FROM WIRE SCHEMA poison_event_wire
        TO SCHEMA poison_event;
      CREATE RELAY poison_events SCHEMA poison_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR ignored_poison_ingestor
        FROM kafka_main TOPIC 'ignored_poison_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_ignored_poison_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING poison_event_codec
        ON ANY ERROR DROP
        TO poison_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION poison_events_subscription TO poison_events;
      """
    And these Kafka messages are rapidly published to topic "ignored_poison_input_{{test_id}}"
      """
      {"tenant":"acme","user_id":"one"}
      {"tenant":"acme","user_id":2}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" the relay subscription receives a payload
      """
      "tenant":"acme","user_id":2
      """
    And within "30s" DESCRIBE INGESTOR "ignored_poison_ingestor" on the leader node contains
      """
      nervix_ingestor_decode_rejections_total: 1
      """
    And within "30s" DESCRIBE INGESTOR "ignored_poison_ingestor" on the leader node contains
      """
      codec 'poison_event_codec' refused the payload from Kafka topic 'ignored_poison_input_{{test_id}}' partition 0 offset 0
      """
    And within "30s" Kafka consumer group "nervix_cucumber_ignored_poison_{{test_id}}" next offset for topic "ignored_poison_input_{{test_id}}" partition 0 is "at least 2"
    And the active session observes no server error containing "decode rejection" within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka ingestor reports transient source failures and recovers
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When ingestor "kafka_notifications" enters fault mode
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_reconnect_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_reconnect_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "5s" DESCRIBE INGESTOR "kafka_notifications" on the leader node contains
      """
      transient error: ingestor fault injector failed intake
      """
    When ingestor "kafka_notifications" leaves fault mode
    And Kafka message is published to topic "notifications_reconnect_{{test_id}}"
      """
      {"user_id":43}
      """
    Then the relay subscription receives a payload
      """
      "user_id":43
      """
    And within "5s" DESCRIBE INGESTOR "kafka_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @kafka_no_ack_reconnect
  Scenario Outline: A NO ACK Kafka ingestor whose broker is down reconnects on the doubling reconnect cadence on <cluster_size> nodes
    Given a mock Kafka broker serves topic "no_ack_down_{{test_id}}"
    And the mock Kafka broker goes down
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    # The broker is down when the ingestor starts, so every attempt to take up the topic's
    # partitions fails within the client's half-second socket timeout.
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA down_event ( seq I64 );
      CREATE WIRE JSON SCHEMA down_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC down_codec FROM WIRE SCHEMA down_wire TO SCHEMA down_event;
      CREATE RELAY down_events SCHEMA down_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT down_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'socket.timeout.ms' = '500'
      };
      CREATE KAFKA TOPIC INGESTOR down_ingestor
        FROM down_kafka TOPIC 'no_ack_down_{{test_id}}'
        OFFSET BY DOMAIN MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING down_codec
        TO down_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION down_subscription TO down_events;
      START;
      """
    # Without a declared retry policy the ingestor waits 250 ms after its first failure and doubles
    # the wait after each one, so the wait reaches two seconds after four failures.
    Then within "60s" DESCRIBE INGESTOR "down_ingestor" on the leader node reports a reconnect backoff of at least "2s"
    When the mock Kafka broker comes back up
    And mock Kafka message is published to topic "no_ack_down_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_refused_commit
  Scenario Outline: A Kafka ingestor on <cluster_size> nodes reports a refused group authorization and reports progress only once the broker commits
    Given a mock Kafka broker serves topic "refused_commit_{{test_id}}"
    And the mock Kafka broker refuses every offset commit
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA refused_commit_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA refused_commit_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC refused_commit_codec
        FROM WIRE SCHEMA refused_commit_wire TO SCHEMA refused_commit_event;
      CREATE RELAY refused_commit_records SCHEMA refused_commit_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT refused_commit_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR refused_commit_ingestor
        FROM refused_commit_kafka TOPIC 'refused_commit_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'refused_commit_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING refused_commit_codec
        TO refused_commit_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION refused_commit_subscription TO refused_commit_records;
      START;
      """
    And mock Kafka message is published to topic "refused_commit_{{test_id}}"
      """
      {"event_id":1}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "event_id":1
      """
    And within "30s" DESCRIBE INGESTOR "refused_commit_ingestor" on the leader node contains
      """
      misconfigured: GroupAuthorizationFailed (Broker: Group authorization failed)
      """
    And within "2s" mock Kafka consumer group "refused_commit_group_{{test_id}}" next offset for topic "refused_commit_{{test_id}}" partition 0 is "below 1"
    When the mock Kafka broker accepts offset commits again
    Then within "30s" mock Kafka consumer group "refused_commit_group_{{test_id}}" next offset for topic "refused_commit_{{test_id}}" partition 0 is "at least 1"
    And within "30s" DESCRIBE INGESTOR "refused_commit_ingestor" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The stalled emitter keeps every record unacknowledged until the mock broker holds its answers, so
  # the commit of every group is on its way when the broker goes down. The driver sends such a commit
  # again once it found the group's coordinator. If that search got in the commit's own way, which is a
  # race between two of the driver's threads, the commit would keep its group's next record back for
  # up to the forty-five seconds of the group's session, and the ingestor, which gives up on a commit
  # after thirty, would read the first record again. Eight groups read the topic, so that a driver
  # whose commits can lose that race fails more of its runs.
  @kafka_commit_restart
  Scenario Outline: A Kafka broker restart while commits are on their way delays no later record and repeats none on <cluster_size> nodes
    Given Kafka is running
    And a mock Kafka broker serves topic "restart_in_{{test_id}}"
    And node-1 starts with execution-connector-blocking-permits = 16
    And node-2 starts with execution-connector-blocking-permits = 16
    And node-3 starts with execution-connector-blocking-permits = 16
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "restart_out_{{test_id}}" is observed
    And the active domain is "{{domain}}"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA restart_input ( seq I64 );
      CREATE SCHEMA restart_event ( seq I64, reader I64 );
      CREATE WIRE JSON SCHEMA restart_input_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON SCHEMA restart_event_wire MODE STRICT ( seq integer, reader integer );
      CREATE WIRE JSON CODEC restart_input_codec
        FROM WIRE SCHEMA restart_input_wire TO SCHEMA restart_input;
      CREATE WIRE JSON CODEC restart_event_codec
        FROM WIRE SCHEMA restart_event_wire TO SCHEMA restart_event;
      CREATE RELAY restart_events SCHEMA restart_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT restarting_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      };
      CREATE KAFKA CLIENT output_kafka CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR restart_reader_1
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_1_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 1 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR restart_reader_2
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_2_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 2 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR restart_reader_3
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_3_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 3 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR restart_reader_4
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_4_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 4 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR restart_reader_5
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_5_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 5 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR restart_reader_6
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_6_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 6 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR restart_reader_7
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_7_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 7 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR restart_reader_8
        FROM restarting_kafka TOPIC 'restart_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'restart_group_8_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING restart_input_codec
        TO restart_events INHERIT ALL SET reader = 8 UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER restart_output
        FROM restart_events
        ATTACHED
        TO output_kafka TOPIC 'restart_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING restart_event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And emitter "restart_output" enters stall mode
    And mock Kafka message is published to topic "restart_in_{{test_id}}"
      """
      {"seq":1}
      """
    Then cluster observability metric "nervix_ingestor_reads_total" with labels eventually totals 8
      """
      domain="{{domain}}"
      outcome="delivered"
      """
    Given the mock Kafka broker holds every answer
    When emitter "restart_output" leaves stall mode
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":1,"reader":1}
      {"seq":1,"reader":2}
      {"seq":1,"reader":3}
      {"seq":1,"reader":4}
      {"seq":1,"reader":5}
      {"seq":1,"reader":6}
      {"seq":1,"reader":7}
      {"seq":1,"reader":8}
      """
    And within "30s" the nodes together see at least 8 connector calls running
    # A commit that its driver has only begun would find no coordinator from the start.
    When physical time passes for "500ms"
    And the mock Kafka broker goes down
    And the mock Kafka broker releases its answers
    And the mock Kafka broker comes back up
    And mock Kafka message is published to topic "restart_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "20s" the observed broker receives exactly these payloads
      """
      {"seq":2,"reader":1}
      {"seq":2,"reader":2}
      {"seq":2,"reader":3}
      {"seq":2,"reader":4}
      {"seq":2,"reader":5}
      {"seq":2,"reader":6}
      {"seq":2,"reader":7}
      {"seq":2,"reader":8}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The broker is lost for good while the commit is on its way. The commit can then never be sent, and
  # it must not keep its connector worker for as long as the node runs: the driver gives it up with
  # the group's session, six seconds here, and the dropped ingestor's consumer is destroyed after it.
  @kafka_commit_lost_broker
  Scenario Outline: A Kafka ingestor dropped after its broker was lost during a commit gives its connector worker back on <cluster_size> nodes
    Given Kafka is running
    And a mock Kafka broker serves topic "lost_in_{{test_id}}"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "lost_out_{{test_id}}" is observed
    And the active domain is "{{domain}}"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA lost_event ( seq I64 );
      CREATE WIRE JSON SCHEMA lost_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC lost_codec FROM WIRE SCHEMA lost_wire TO SCHEMA lost_event;
      CREATE RELAY lost_events SCHEMA lost_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT lost_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'socket.timeout.ms' = '6000'
      } INGESTOR { 'session.timeout.ms' = '6000', 'heartbeat.interval.ms' = '1000' };
      CREATE KAFKA CLIENT output_kafka CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR lost_reader
        FROM lost_kafka TOPIC 'lost_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'lost_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING lost_codec
        TO lost_events INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER lost_output
        FROM lost_events
        ATTACHED
        TO output_kafka TOPIC 'lost_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING lost_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And emitter "lost_output" enters stall mode
    And mock Kafka message is published to topic "lost_in_{{test_id}}"
      """
      {"seq":1}
      """
    Then cluster observability metric "nervix_ingestor_reads_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      ingestor="lost_reader"
      outcome="delivered"
      """
    When these Plexus statements are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "lost_reader" is saved as placeholder "reader_owner"
    Given the mock Kafka broker holds every answer
    When emitter "lost_output" leaves stall mode
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """
    And within "30s" node "{{reader_owner}}" sees at least 1 connector calls running
    # A commit that its driver has only begun would find no coordinator from the start.
    When physical time passes for "500ms"
    And the mock Kafka broker goes down
    And these Plexus statements are executed on the leader node
      """
      DROP INGESTOR lost_reader;
      """
    Then within "60s" node "{{reader_owner}}" sees exactly 0 connector calls waiting
    And within "60s" node "{{reader_owner}}" sees exactly 0 connector calls running

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Each of the eight instances joined the group, so destroying its consumer waits for an answer to
  # its LeaveGroup request, which librdkafka gives five seconds. The retirements hold the node's two
  # connector workers for as long as the broker holds that answer.
  # The local mock's rebalance delay is its session timeout minus one second. A six-second session
  # bounds eight staggered joins inside the unchanged sixty-second delivery wait; the driver's
  # forty-five-second default can spend most of that wait on just one rebalance. Heartbeats every
  # second keep these live members present. LeaveGroup still has its independent five-second wait.
  # Held heartbeats also lapse that six-second session, after which a consumer closes without a
  # LeaveGroup. DROP returns only once every instance has stopped, which an instance that waits on its
  # consumer's close can take that long to do. The worker observation therefore runs while DROP is
  # retiring the consumers, not after it returns.
  @kafka_consumer_retirement
  Scenario Outline: A Kafka ingestor dropped on <cluster_size> nodes retires its consumers on the connector workers while another ingestor delivers
    Given a mock Kafka broker serves topic "retired_{{test_id}}"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA retired_event ( seq I64 );
      CREATE WIRE JSON SCHEMA retired_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC retired_event_codec
        FROM WIRE SCHEMA retired_event_wire TO SCHEMA retired_event;
      CREATE RELAY retired_events SCHEMA retired_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT retiring_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      } INGESTOR { 'session.timeout.ms' = '6000', 'heartbeat.interval.ms' = '1000' };
      CREATE KAFKA TOPIC INGESTOR retiring_ingestor
        FROM retiring_kafka TOPIC 'retired_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'retired_group_{{test_id}}' START AT EARLIEST INSTANCES 8
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING retired_event_codec
        TO retired_events INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE VHOST edge retire-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR healthy_ingestor
        FROM intake MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING retired_event_codec
        TO retired_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION retirement_subscription TO retired_events;
      START;
      """
    And mock Kafka message is published to topic "retired_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":1
      """
    When these Plexus statements are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "retiring_ingestor" is saved as placeholder "kafka_owner"
    Given the mock Kafka broker holds every answer
    When these Plexus statements begin executing in the background
      """
      DROP INGESTOR retiring_ingestor;
      """
    Then within "30s" node "{{kafka_owner}}" sees at least 1 connector calls running
    And the background Plexus execution succeeds
    When http payload is posted to host "retire-{{test_id}}.example.com" path "/events"
      """
      {"seq":42}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "seq":42
      """
    When the mock Kafka broker releases its answers
    Then within "60s" node "{{kafka_owner}}" sees exactly 0 connector calls waiting
    And within "60s" node "{{kafka_owner}}" sees exactly 0 connector calls running

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka ACK PARALLEL applies FILTER WHERE and route WHERE across a whole batch of interleaved branches
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (
        user_id I64,
        tenant I64,
        level I64
      );
        CREATE SCHEMA routed_event (
        user_id I64,
        tenant I64,
        level I64,
        source_offset I64 OPTIONAL
      );
        CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        user_id integer,
        tenant integer,
        level integer
      );
        CREATE WIRE JSON CODEC event_codec
        FROM WIRE SCHEMA event_wire
        TO SCHEMA event;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY events SCHEMA routed_event PARAMETRIZED BY by_tenant;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR event_ingestor
        FROM kafka_main TOPIC 'events_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 500ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        FILTER WHERE input.level > 0
        TO events
        INHERIT ALL
        SET source_offset = metadata.offset
        WHERE message.user_id > 10
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION events_subscription TO events;
      """
    And Kafka message is published to topic "events_{{test_id}}" partition 0
      """
      {"user_id":11,"tenant":1,"level":1}
      """
    And Kafka message is published to topic "events_{{test_id}}" partition 0
      """
      {"user_id":12,"tenant":2,"level":1}
      """
    And Kafka message is published to topic "events_{{test_id}}" partition 0
      """
      {"user_id":13,"tenant":1,"level":0}
      """
    And Kafka message is published to topic "events_{{test_id}}" partition 0
      """
      {"user_id":5,"tenant":2,"level":1}
      """
    And Kafka message is published to topic "events_{{test_id}}" partition 0
      """
      {"user_id":14,"tenant":2,"level":1}
      """
    And Kafka message is published to topic "events_{{test_id}}" partition 0
      """
      {"user_id":15,"tenant":1,"level":1}
      """
    # The whole corpus is already on the topic when the consumer joins, so the first
    # ACK PARALLEL poll fills one batch of six rather than six batches of one. That is
    # what puts records from both branches, both filter stages and both surviving and
    # dropped rows into a single dispatched group.
    And these Plexus commands are executed
      """
      START;
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "user_id":11 | "tenant":1 | "level":1 | "source_offset":0
      "user_id":12 | "tenant":2 | "level":1 | "source_offset":1
      "user_id":14 | "tenant":2 | "level":1 | "source_offset":4
      "user_id":15 | "tenant":1 | "level":1 | "source_offset":5
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Kafka ACK PARALLEL reads source metadata and headers for every message of a batch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "sourced_events_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA sourced_event (
        user_id I64
      );
      CREATE SCHEMA routed_sourced_event (
        user_id I64,
        source_topic STRING OPTIONAL,
        source_partition I32 OPTIONAL,
        source_offset I64 OPTIONAL,
        first_route STRING,
        route_count I64
      );
      CREATE WIRE JSON SCHEMA sourced_event_wire MODE STRICT (
        user_id integer
      );
      CREATE WIRE JSON CODEC sourced_event_codec
        FROM WIRE SCHEMA sourced_event_wire
        TO SCHEMA sourced_event;
      CREATE RELAY sourced_events SCHEMA routed_sourced_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR sourced_event_ingestor
        FROM kafka_main TOPIC 'sourced_events_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_sourced_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 500ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING sourced_event_codec
        TO sourced_events
        INHERIT ALL
        SET source_topic = metadata.topic,
            source_partition = metadata.partition,
            source_offset = metadata.offset,
            first_route = coalesce(read_header('route'), 'absent'),
            route_count = count(read_headers('route'))
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION sourced_events_subscription TO sourced_events;
      """
    And Kafka message with headers "route=primary,route=secondary,tenant=acme" is published to topic "sourced_events_{{test_id}}" partition 0
      """
      {"user_id":11}
      """
    And Kafka message with headers "" is published to topic "sourced_events_{{test_id}}" partition 0
      """
      {"user_id":12}
      """
    And Kafka message with headers "route=backup" is published to topic "sourced_events_{{test_id}}" partition 0
      """
      {"user_id":13}
      """
    # The whole corpus is already on the topic when the consumer joins, so one ACK PARALLEL
    # poll holds all three messages at once and every metadata row is appended from the
    # batch of source messages the group still owns.
    And these Plexus commands are executed
      """
      START;
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "user_id":11 | "source_topic":"sourced_events_{{test_id}}" | "source_partition":0 | "source_offset":0 | "first_route":"primary" | "route_count":2
      "user_id":12 | "source_topic":"sourced_events_{{test_id}}" | "source_partition":0 | "source_offset":1 | "first_route":"absent" | "route_count":0
      "user_id":13 | "source_topic":"sourced_events_{{test_id}}" | "source_partition":0 | "source_offset":2 | "first_route":"backup" | "route_count":1
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # A header name is length-prefixed in a Kafka record, so it may hold a zero byte, and Kafka does
  # not check that it is UTF-8. The names are written in hexadecimal: 74656e616e74006964 is
  # tenant, a zero byte, then id; 74656e616e74 is tenant; 00726f757465 is a zero byte, then route;
  # ff726f757465 is a byte that is not UTF-8, then route; 726f757465 is route.
  Scenario Outline: Kafka reads a header name whole, zero bytes included, and skips a name that is not UTF-8
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "named_headers_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA tenant_event ( user_id I64 );
      CREATE WIRE JSON SCHEMA tenant_event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC tenant_event_codec
        FROM WIRE SCHEMA tenant_event_wire
        TO SCHEMA tenant_event;
      CREATE SCHEMA named_header_event (
        user_id I64,
        first_tenant_id STRING OPTIONAL,
        last_tenant_id STRING OPTIONAL,
        tenant_ids I64,
        tenant STRING OPTIONAL,
        tenants I64,
        zero_route STRING OPTIONAL,
        route STRING OPTIONAL,
        routes I64
      );
      CREATE RELAY named_header_events SCHEMA named_header_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR named_header_ingestor
        FROM kafka_main TOPIC 'named_headers_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_named_headers_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO named_header_events
        INHERIT ALL
        SET first_tenant_id = first(read_headers(bytes_to_utf8(hex_decode('74656e616e74006964')))),
            last_tenant_id = last(read_headers(bytes_to_utf8(hex_decode('74656e616e74006964')))),
            tenant_ids = count(read_headers(bytes_to_utf8(hex_decode('74656e616e74006964')))),
            tenant = read_header('tenant'),
            tenants = count(read_headers('tenant')),
            zero_route = read_header(bytes_to_utf8(hex_decode('00726f757465'))),
            route = read_header('route'),
            routes = count(read_headers('route'))
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION named_header_events_subscription TO named_header_events;
      START;
      """
    And Kafka message with hex-named headers "74656e616e74006964=orders,74656e616e74=acme,74656e616e74006964=invoices,00726f757465=lead,ff726f757465=hidden,726f757465=primary" is published to topic "named_headers_{{test_id}}" partition 0
      """
      {"user_id":21}
      """
    And Kafka message with hex-named headers "" is published to topic "named_headers_{{test_id}}" partition 0
      """
      {"user_id":22}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "user_id":21 | "first_tenant_id":"orders" | "last_tenant_id":"invoices" | "tenant_ids":2 | "tenant":"acme" | "tenants":1 | "zero_route":"lead" | "route":"primary" | "routes":1
      "user_id":22 | "tenant_ids":0 | "tenants":0 | "routes":0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka ACK PARALLEL blocks downstream publish after immediate NoAck
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "notifications_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":41}
      """
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
  Scenario Outline: Kafka ACK PARALLEL blocks downstream publish after ack timeout
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "notifications_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 500ms RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And emitter "kafka_forward" enters stall mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":51}
      """
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":52}
      """
    Then the observed broker does not receive a payload within "700ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Kafka ACK ingestor waits while an attached emitter is stalled
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "notifications_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 500ms RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And emitter "kafka_forward" enters stall mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":77}
      """
    Then the observed broker does not receive a payload within "1200ms"
    When emitter "kafka_forward" leaves fault mode
    Then the observed broker receives a payload
      """
      "user_id":77
      """
    And the observed broker does not receive a payload within "1200ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Kafka ACK PARALLEL waits for batch timeout before dispatching a partial batch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 3s ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    # BATCH TIMEOUT bounds the wait for a partial batch from above only: a node that applies a newer
    # runtime revision during the wait, as every node does after a failover, can end the read and
    # hand over what it gathered.
    And the runtime revision each node applied is recorded
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":61}
      """
    Then the relay subscription receives a payload no sooner than "3s" after it was published, unless a node applied a newer runtime revision
      """
      "user_id":61
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
  Scenario Outline: Kafka ACK SEQUENTIAL ignores detached emitter failures
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "notifications_out_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications DETACHED TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
  Scenario Outline: Kafka ACK SEQUENTIAL replays on attached emitter failure
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "notifications_out_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":43}
      """
    Then the relay subscription receives a payload
      """
      "user_id":43
      """
    And within "2s" the relay subscription receives payloads
      """
      "user_id":43
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
  Scenario Outline: Kafka ACK SEQUENTIAL ignores detached deduplicator branch failures
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "notifications_out_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE RELAY forwarded_notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE DEDUPLICATOR passthrough FROM notifications
        DETACHED
        DEDUPLICATE ON SCHEMA notification INHERIT ALL
        MAX TIME 10m
        PARAMETRIZED BY by_kafka_notifications
        TO forwarded_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM forwarded_notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":51}
      """
    And emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":52}
      """
    Then the relay subscription receives a payload
      """
      "user_id":52
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
  Scenario Outline: Kafka ACK SEQUENTIAL replays on attached deduplicator branch failure
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "notifications_out_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE RELAY forwarded_notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE DEDUPLICATOR passthrough FROM notifications
        DEDUPLICATE ON SCHEMA notification INHERIT ALL
        MAX TIME 10m
        PARAMETRIZED BY by_kafka_notifications
        TO forwarded_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM forwarded_notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION forwarded_notifications_subscription TO forwarded_notifications;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":51}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":51}
      """
    When emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":53}
      """
    Then the relay subscription receives a payload
      """
      "user_id":53
      """
    And within "2s" the relay subscription receives payloads
      """
      "user_id":53
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @kafka_owned_broker_state
  Scenario Outline: Kafka ingestor reports a missing topic by name, never creates it, and starts once it is provisioned
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'unprovisioned_{{test_id}}' OFFSET BY <offsets> MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "30s" DESCRIBE INGESTOR "kafka_notifications" on the leader node contains
      """
      misconfigured: KAFKA topic 'unprovisioned_{{test_id}}' does not exist
      """
    And Kafka topic "unprovisioned_{{test_id}}" does not exist
    When the operator provisions Kafka topic "unprovisioned_{{test_id}}" with 1 partitions
    And Kafka message is published to topic "unprovisioned_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size | offsets                                                             |
      | 1            | CONSUMER GROUP 'nervix_unprovisioned_{{test_id}}' START AT EARLIEST |
      | 1            | DOMAIN                                                              |
      | 3            | CONSUMER GROUP 'nervix_unprovisioned_{{test_id}}' START AT EARLIEST |
      | 3            | DOMAIN                                                              |

  @kafka_owned_broker_state
  Scenario Outline: CREATE KAFKA CLIENT accepts a Kafka CONFIG that lets a consumer ask its broker to create topics
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE KAFKA CLIENT kafka_main
      CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'allow.auto.create.topics' = 'true'
      };
      """
    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_owned_broker_state
  Scenario Outline: A Kafka ingestor with domain-owned offsets keeps no consumer group on the broker, running or dropped
    Given a <cluster_size> node nervix cluster is started
    And Kafka topic "dropped_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_dropped
        FROM kafka_main TOPIC 'dropped_{{test_id}}' OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
        CREATE KAFKA TOPIC INGESTOR kafka_grouped
        FROM kafka_main TOPIC 'dropped_{{test_id}}' OFFSET BY CONSUMER GROUP 'operator_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And Kafka message is published to topic "dropped_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" Kafka lists these consumer groups
      """
      operator_{{test_id}}
      """
    And Kafka lists none of these consumer groups
      """
      nervix_domain_{{domain}}_kafka_dropped
      nervix_domain_watch_{{domain}}_kafka_dropped
      nervix_schedule_watch_{{domain}}_kafka_dropped
      """
    When these Plexus statements are executed on the leader node
      """
      DROP INGESTOR kafka_dropped;
      """
    Then Kafka lists none of these consumer groups
      """
      nervix_domain_{{domain}}_kafka_dropped
      nervix_domain_watch_{{domain}}_kafka_dropped
      nervix_schedule_watch_{{domain}}_kafka_dropped
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A position the domain keeps is committed once the ingestor's replica holds it, and the ingestor
  # reads its next record after that. What a node kept for the dropped ingestor is gone with it, so the
  # ingestor created again offers its own positions to the replica.
  @state_identity_changes
  Scenario Outline: A Kafka ingestor with domain-owned offsets goes on committing after it was dropped and created again while its domain was stopped, on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "returned_offsets_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE PLACEMENT one_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA metric (value I32, tenant STRING);
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (value integer, tenant string);
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_main TOPIC 'returned_offsets_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And Kafka message is published to topic "returned_offsets_{{test_id}}"
      """
      {"value":1,"tenant":"acme"}
      """
    Then cluster observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      ingestor="metric_ingestor"
      operation="acknowledge"
      outcome="succeeded"
      """
    When these Plexus statements are executed on the leader node
      """
      STOP;
      DROP INGESTOR metric_ingestor;
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_main TOPIC 'returned_offsets_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION raw_metrics_subscription TO raw_metrics;
      """
    And these Kafka messages are rapidly published to topic "returned_offsets_{{test_id}}"
      """
      {"value":2,"tenant":"acme"}
      {"value":3,"tenant":"beta"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "value":2
      "value":3
      """
    When the CLI backs up "domain {{domain}} --timeout 60s" from node "node-1" into "offsets.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "offsets.nvxb" as json
    Then the described backup records Kafka domain offset 3 for ingestor "metric_ingestor"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
