@ingestor_rate_limit
Feature: Ingestor rate limits
  An unkeyed RATE LIMIT caps how fast an ingestor admits payloads, counted one each or measured by
  an expression over what the transport knows before decoding. Every clause is one allowance that
  holds at most its BURST and refills at its count per period, starting full when the ingestor's
  execution starts. An ingestor that can hold its source back uses the allowance to budget its
  next read. A measured limit can judge the exact charge once it reads the payload. An ingestor
  consumes an already-read payload that exceeds the current allowance as a THROTTLED error. A
  payload whose cost exceeds a clause's BURST, or whose measure fails, is also refused. The
  ingestor offers each refusal to its own error arms with operation rate_limit.

  Every timing check records an instant before the ingestor could admit its first payload and
  requires the n-th arrival no sooner than the allowance permits after it, which a loaded host can
  only make later.

  Scenario Outline: A NATS subject consumes excess payloads through its own THROTTLED arm
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE SCHEMA throttled_event (class STRING, operation STRING, clause U32 OPTIONAL, subject STRING OPTIONAL,
        tenant STRING OPTIONAL, wait_is_bounded BOOL OPTIONAL, body BYTES OPTIONAL);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY throttled SCHEMA throttled_event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_throttled_{{test_id}}' QUEUE GROUP 'rate_throttled_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1
        ON QUIESCE DROP DECODE USING event_codec
        ON THROTTLED ERROR WHERE error.retry_after > 10s SEND TO throttled
          SET class = error.class, operation = error.operation, clause = error.operation_index,
              subject = metadata.subject, tenant = read_header('tenant'),
              wait_is_bounded = error.retry_after <= 1h,
              body = leak_sensitive(error.payload)
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION admitted TO events;
      CREATE SUBSCRIPTION rejected TO throttled;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      ready: true
      """
    And within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      rate limit: 1 PER 1h BURST 1 (throttles excess payloads)
      """
    When One NATS message is published to subject "rate_throttled_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1
      """
    When NATS message with headers "tenant=gold" is published to subject "rate_throttled_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "class":"throttled" | "operation":"rate_limit" | "clause":1 | "subject":"rate_throttled_{{test_id}}" | "tenant":"gold" | "wait_is_bounded":true | "body":"Cnsic2VxIjoyfQo="
      """
    And within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A NATS throttle arm cannot expose payload bytes without an explicit leak
    Given NATS is running
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE SCHEMA exposed (body BYTES OPTIONAL);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY exposed SCHEMA exposed UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      """
    When these Plexus commands fail with "ingestor 'limited' in domain '{{domain}}' has an invalid SEND TO 'exposed' in error arm 1"
      """
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_sensitive_{{test_id}}' QUEUE GROUP 'rate_sensitive_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1
        ON QUIESCE DROP DECODE USING event_codec
        ON THROTTLED ERROR SEND TO exposed SET body = error.payload
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "error arm 1 reads input"
      """
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_sensitive_{{test_id}}' QUEUE GROUP 'rate_sensitive_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1
        ON QUIESCE DROP DECODE USING event_codec
        ON THROTTLED ERROR WHERE input.seq = 1
          SEND TO exposed SET body = leak_sensitive(error.payload)
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """

  Scenario Outline: A NATS subject flood admits only its burst and counts every dropped payload
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_flood_{{test_id}}' QUEUE GROUP 'rate_flood_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1
        ON QUIESCE DROP DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION admitted TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      ready: true
      """
    When 20 sequential NATS messages are published to subject "rate_flood_{{test_id}}"
      """
      {"seq":{{sequence}}}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1
      """
    And within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 19
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 19 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="ingestor"
      node="limited"
      class="throttled"
      operation="rate_limit"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A NATS subject reports an over-burst payload as LIMIT with its bytes
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE SCHEMA exceeded_event (class STRING, body BYTES OPTIONAL);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY exceeded SCHEMA exceeded_event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_overburst_{{test_id}}' QUEUE GROUP 'rate_overburst_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 OF payload.bytes PER 1h BURST 32
        ON QUIESCE DROP DECODE USING event_codec
        ON LIMIT ERROR SEND TO exceeded SET class = error.class, body = leak_sensitive(error.payload)
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION admitted TO events;
      CREATE SUBSCRIPTION rejected TO exceeded;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      ready: true
      """
    When One NATS message is published to subject "rate_overburst_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1
      """
    When One NATS message is published to subject "rate_overburst_{{test_id}}"
      """
      {"seq":2,"padding":"abcdefghijklmnopqrstuvwxyz"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "class":"limit" | "body":"Cnsic2VxIjoyLCJwYWRkaW5nIjoiYWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXoifQo="
      """
    And within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_rejected_total: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A buffered NATS payload is replayed without a second rate-limit charge
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON SCHEMA event_wire_next MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_buffered_{{test_id}}' QUEUE GROUP 'rate_buffered_{{test_id}}'
        INSTANCES 1 MODE NO ACK RATE LIMIT 1 PER 1h BURST 1
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS SUBJECT INGESTOR trigger
        FROM nats_main SUBJECT 'rate_trigger_{{test_id}}' QUEUE GROUP 'rate_trigger_{{test_id}}'
        INSTANCES 1 MODE NO ACK ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT sink CONFIG {
        'addr' = '{{zeromq_emit_addr}}', 'bind' = 'false', 'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER output FROM events
        TO sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When emitter "output" enters stall mode
    And One NATS message is published to subject "rate_trigger_{{test_id}}"
      """
      {"seq":0}
      """
    And these Plexus commands begin executing in the background
      """
      BEGIN;
      DROP CODEC event_codec;
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire_next TO SCHEMA event;
      COMMIT;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Paused"
    When One NATS message is published to subject "rate_buffered_{{test_id}}"
      """
      {"seq":1}
      """
    And emitter "output" leaves stall mode
    Then the background Plexus execution succeeds
    And the observed broker receives a payload
      """
      "seq":0
      """
    And the observed broker receives a payload
      """
      "seq":1
      """
    And within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # RabbitMQ sends a NO ACK consumer every message the moment it is queued, but the driver stops
  # reading the connection once it holds the client's no_ack_buffer_messages, so a held payload
  # holds the broker back and NO ACK takes a RATE LIMIT like the acknowledged modes.
  Scenario Outline: A RabbitMQ NO ACK ingestor admits its payloads no faster than its allowance and loses none
    Given RabbitMQ is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_no_ack_{{test_id}}" exists
    When RabbitMQ messages are published to queue "rate_no_ack_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = '{{rabbitmq_addr}}' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR no_ack_limited
        FROM rabbit_main QUEUE 'rate_no_ack_{{test_id}}' MODE NO ACK
        RATE LIMIT 1 PER 5s BURST 1
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      START;
      """
    # The first payload spends the burst, and each next one waits five seconds for it to refill.
    Then within "90s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      """
    And arrival 2 came no sooner than "5s" after the recorded rate limit start
    And arrival 3 came no sooner than "10s" after the recorded rate limit start
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR no_ack_limited;
      """
    Then the last command output contains
      """
      rate limit: 1 PER 5s BURST 1 (holds source)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A RabbitMQ ingestor refuses an already-read excess payload before <operation> on <cluster_size> nodes
    Given RabbitMQ is running
    And Kafka is running
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_refused_{{test_id}}" exists
    And Kafka topic "rate_refused_out_{{test_id}}" exists with 1 partitions
    And Kafka topic "rate_refused_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA order_row (seq I64);
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_row;
      CREATE RELAY orders SCHEMA order_row UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = '{{rabbitmq_addr}}' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE RABBITMQ QUEUE INGESTOR limited
        FROM rabbit_main QUEUE 'rate_refused_{{test_id}}' MODE NO ACK
        RATE LIMIT 1 OF payload.bytes PER 1m BURST 14
        ON QUIESCE SUSPEND DECODE USING order_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM orders ATTACHED
        TO kafka_main TOPIC 'rate_refused_out_{{test_id}}'
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "rate_source_owner"
    And <select_destination>
    # Each payload uses nine bytes. The first leaves five, so the source can read the second,
    # but it would take another four minutes before the allowance could admit it.
    When RabbitMQ messages are published to queue "rate_refused_{{test_id}}"
      """
      [{"seq":1},{"seq":2}]
      """
    Then node "{{rate_source_owner}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually equals 2
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{rate_source_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    When these Plexus commands are executed on the leader node
      """
      <change>
      """
    Then the last command output contains
      """
      <confirmed_change>
      """
    When these Plexus commands are executed on the leader node
      """
      <after_change>
      """
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      ready: true
      """
    When RabbitMQ messages are published to queue "rate_refused_{{test_id}}"
      """
      [{"seq":3}]
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      {"seq":3}
      """

    Examples:
      | cluster_size | operation     | select_destination                                                                             | change                                                                                                                 | confirmed_change                                              | after_change     |
      | 1            | a stop        | the last command output owner is saved as placeholder "rate_followup_node"                     | STOP;                                                                                                                  | stopped domain '{{domain}}': every message in motion finished | START;           |
      | 3            | a stop        | the last command output owner is saved as placeholder "rate_followup_node"                     | STOP;                                                                                                                  | stopped domain '{{domain}}': every message in motion finished | START;           |
      | 1            | an alteration | the last command output owner is saved as placeholder "rate_followup_node"                     | ALTER RABBITMQ QUEUE INGESTOR limited SET RATE LIMIT 1 OF payload.bytes PER 1m BURST 15; SHOW CREATE INGESTOR limited; | RATE LIMIT 1 OF payload.bytes PER 1m BURST 15                 | DESCRIBE DOMAIN; |
      | 3            | an alteration | the last command output owner is saved as placeholder "rate_followup_node"                     | ALTER RABBITMQ QUEUE INGESTOR limited SET RATE LIMIT 1 OF payload.bytes PER 1m BURST 15; SHOW CREATE INGESTOR limited; | RATE LIMIT 1 OF payload.bytes PER 1m BURST 15                 | DESCRIBE DOMAIN; |
      | 3            | a move        | a node other than placeholder "rate_source_owner" is saved as placeholder "rate_followup_node" | RELOCATE INGESTOR limited ONTO NODE {{rate_followup_node}} IGNORE PREFERENCES; DESCRIBE INGESTOR limited;              | {{rate_followup_node}}                                        | DESCRIBE DOMAIN; |

  Scenario Outline: An MQTT topic in NO ACK consumes an unhandled throttled payload
    Given MQTT is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_main CONFIG {
        'addr' = '{{mqtt_addr}}', 'client_id' = 'rate-throttle-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR limited
        FROM mqtt_main TOPIC 'rate_mqtt_throttle_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        RATE LIMIT 1 PER 5s BURST 1
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION admitted TO events;
      START;
      """
    When MQTT message is published to topic "rate_mqtt_throttle_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1
      """
    When MQTT message is published to topic "rate_mqtt_throttle_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 1
      """
    And within "30s" the active session observes a server error containing
      """
      rate limit rejection
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="ingestor"
      node="limited"
      class="throttled"
      operation="rate_limit"
      """
    And the relay subscription does not receive a payload within "6s"
    When MQTT message is published to topic "rate_mqtt_throttle_{{test_id}}"
      """
      {"seq":3}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":3
      """
    When these Plexus commands are executed
      """
      ALTER MQTT TOPIC INGESTOR limited DROP RATE LIMIT;
      """
    And MQTT message is published to topic "rate_mqtt_throttle_{{test_id}}"
      """
      {"seq":4}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":4
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Kafka ingestor in ACK PARALLEL confirms the positions of a mixed rate-limited batch on <cluster_size> nodes
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_mixed_{{test_id}}" exists with 1 partitions
    And Kafka topic "rate_mixed_out_{{test_id}}" exists with 1 partitions
    And Kafka topic "rate_mixed_out_{{test_id}}" is observed
    When these Kafka messages are rapidly published to topic "rate_mixed_{{test_id}}"
      """
      {"seq":1}
      {"seq":20}
      {"seq":3}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SCHEMA rate_error (class STRING, clause U32 OPTIONAL, retry_is_positive BOOL OPTIONAL);
      CREATE RELAY refusals SCHEMA rate_error UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_mixed_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_mixed_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 1 OF payload.bytes PER 1h BURST 18
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR SEND TO refusals
          SET class = error.class, clause = error.operation_index, retry_is_positive = error.retry_after > 1s
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events ATTACHED
        TO kafka_main TOPIC 'rate_mixed_out_{{test_id}}'
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION reported TO refusals;
      START;
      """
    # The first and last records cost nine bytes each. The middle record costs ten and the first
    # left only nine, so the middle record is refused without spending what the last one needs.
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 1
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "class":"throttled" | "clause":1 | "retry_is_positive":true
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And within "30s" Kafka consumer group "rate_mixed_{{test_id}}" next offset for topic "rate_mixed_{{test_id}}" partition 0 is "at least 3"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Kafka messages are rapidly published to topic "rate_mixed_{{test_id}}"
      """
      {"seq":4}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      {"seq":3}
      {"seq":4}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Kafka <mode_name> ingestor admits its payloads no faster than its allowance and loses none
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_count_{{test_id}}" exists with 1 partitions
    When these Kafka messages are rapidly published to topic "rate_count_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      {"seq":5}
      {"seq":6}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_count_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_count_{{test_id}}' START AT EARLIEST
        MODE <mode>
        RATE LIMIT 2 PER 1s BURST 2
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      START;
      """
    Then within "60s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      "seq":5
      "seq":6
      """
    And arrival 3 came no sooner than "500ms" after the recorded rate limit start
    And arrival 6 came no sooner than "2s" after the recorded rate limit start
    And within "30s" Kafka consumer group "rate_count_{{test_id}}" next offset for topic "rate_count_{{test_id}}" partition 0 is "at least 6"
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 2 PER 1s BURST 2 (holds source)
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_held_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      connector="KAFKA"
      entity="TOPIC"
      """

    Examples:
      | cluster_size | mode_name    | mode                                                                                     |
      | 1            | NO ACK       | NO ACK                                                                                   |
      | 3            | NO ACK       | NO ACK                                                                                   |
      | 1            | ACK PARALLEL | ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 3            | ACK PARALLEL | ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |

  Scenario Outline: A rate-limited Kafka ingestor keeps its group membership past the poll deadline
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_group_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'max.poll.interval.ms' = '6000'
      } INGESTOR { 'session.timeout.ms' = '6000', 'heartbeat.interval.ms' = '500' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_group_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_group_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT <allowance>
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" Kafka consumer group "rate_group_{{test_id}}" eventually has 1 consumers
    When the rate limit start is recorded
    And these Kafka messages are rapidly published to topic "rate_group_{{test_id}}"
      """
      {"seq":10}
      {"seq":2}
      """
    Then Kafka consumer group "rate_group_{{test_id}}" keeps its single stable member for "9s"
    And within "45s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":10
      "seq":2
      """
    And arrival 2 came no sooner than "15s" after the recorded rate limit start
    And within "30s" Kafka consumer group "rate_group_{{test_id}}" next offset for topic "rate_group_{{test_id}}" partition 0 is "at least 2"
    And the relay subscription does not receive a payload within "1s"

    # For the measured limit the ten-byte first payload costs two units, exhausting the burst.
    # The nine-byte second payload costs one and fits when the next read becomes possible.
    Examples:
      | cluster_size | allowance                                               |
      | 1            | 1 PER 15s BURST 1                                       |
      | 3            | 1 PER 15s BURST 1                                       |
      | 1            | 1 OF payload.bytes - (CAST::< U64 >(8)) PER 15s BURST 2 |
      | 3            | 1 OF payload.bytes - (CAST::< U64 >(8)) PER 15s BURST 2 |

  # A held consumer's group service is due half of max.poll.interval.ms after its last poll, the
  # cadence on which the Kafka driver wakes a consumer that waits for records. The 7.5-second hold
  # before the second record ends before the 10 seconds half of the 20-second interval leaves, so
  # the consumer runs no control job: it never pauses fetching, polls the group or resumes. In MODE
  # NO ACK the driver commits on its own cadence, so nothing else runs a control job meanwhile.
  Scenario Outline: A rate-limited Kafka ingestor whose hold ends within half its poll interval never pauses fetching
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_short_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'max.poll.interval.ms' = '20000'
      } INGESTOR { 'session.timeout.ms' = '6000', 'heartbeat.interval.ms' = '500' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_short_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_short_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        RATE LIMIT 2 PER 15s BURST 1
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" Kafka consumer group "rate_short_{{test_id}}" eventually has 1 consumers
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" saves the number of connector calls as placeholder "control_jobs"
    When the rate limit start is recorded
    And these Kafka messages are rapidly published to topic "rate_short_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      """
    Then within "45s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    And arrival 2 came no sooner than "7500ms" after the recorded rate limit start
    And node "{{ingestor_owner}}" still has the number of connector calls in placeholder "control_jobs"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The held consumer calls its driver once to pause fetching, once for each rebalance it takes part
  # in and once to resume. A driver told to log writes lines while the consumer waits, and each one
  # wakes the consumer, so a wait that called the driver at each wake would call it without end and
  # never reach the group's request.
  @kafka_allowance_rebalance @deloxide_stress
  Scenario Outline: A rate-limited Kafka ingestor pauses a partition that leaves and returns during a hold
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_rebalance_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'max.poll.interval.ms' = '6000'<driver_logging>
      } INGESTOR { 'session.timeout.ms' = '6000', 'heartbeat.interval.ms' = '500' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_rebalance_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_rebalance_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 30s BURST 1
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" Kafka consumer group "rate_rebalance_{{test_id}}" eventually has 1 consumers
    When the rate limit start is recorded
    And these Kafka messages are rapidly published to topic "rate_rebalance_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      """
    Then within "5s" Kafka consumer group "rate_rebalance_{{test_id}}" next offset for topic "rate_rebalance_{{test_id}}" partition 0 is "at least 1"
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" saves the number of connector calls as placeholder "calls_before_rebalance"
    When an external member joins Kafka consumer group "rate_rebalance_{{test_id}}" on topic "rate_rebalance_{{test_id}}"
    Then within "10s" the external member of Kafka consumer group "rate_rebalance_{{test_id}}" holds topic "rate_rebalance_{{test_id}}" partition 0
    And within "5s" Kafka consumer group "rate_rebalance_{{test_id}}" eventually has 2 consumers
    When the external member leaves Kafka consumer group "rate_rebalance_{{test_id}}"
    Then within "5s" Kafka consumer group "rate_rebalance_{{test_id}}" eventually has 1 consumers
    And Kafka consumer group "rate_rebalance_{{test_id}}" keeps its single stable member for "9s"
    And node "{{ingestor_owner}}" submitted at most 20 connector calls since it saved placeholder "calls_before_rebalance"
    And within "45s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    And arrival 2 came no sooner than "30s" after the recorded rate limit start
    And within "30s" Kafka consumer group "rate_rebalance_{{test_id}}" next offset for topic "rate_rebalance_{{test_id}}" partition 0 is "at least 2"
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | driver_logging                 |
      | 1            |                                |
      | 3            |                                |
      | 1            | , 'debug' = 'cgrp,topic,fetch' |
      | 3            | , 'debug' = 'cgrp,topic,fetch' |

  Scenario Outline: Layered per-second and per-minute clauses each hold a Kafka ingestor to their own allowance
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_layered_{{test_id}}" exists with 1 partitions
    When these Kafka messages are rapidly published to topic "rate_layered_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      {"seq":5}
      {"seq":6}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR layered
        FROM kafka_main TOPIC 'rate_layered_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_layered_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 4 PER 1s BURST 1
        RATE LIMIT 60 PER 1m BURST 3
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      START;
      """
    Then within "60s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      "seq":5
      "seq":6
      """
    # The per-second clause admits one payload every 250ms, so the second waits for it.
    And arrival 2 came no sooner than "250ms" after the recorded rate limit start
    # The per-minute clause admits three at once and then one a second, so the sixth waits for it.
    And arrival 6 came no sooner than "3s" after the recorded rate limit start
    When these Plexus commands are executed
      """
      SHOW CREATE INGESTOR layered;
      """
    Then the last command output contains
      """
      RATE LIMIT 4 PER 1s BURST 1
      """
    And the last command output contains
      """
      RATE LIMIT 60 PER 1m BURST 3
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A RabbitMQ ACK SEQUENTIAL ingestor settles excess byte charges after a pre-read allowance wait
    Given RabbitMQ is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_bytes_{{test_id}}" exists
    When RabbitMQ messages are published to queue "rate_bytes_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE SCHEMA measured (seq I64, bytes U64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA measured UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = '{{rabbitmq_addr}}' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR byte_limited
        FROM rabbit_main QUEUE 'rate_bytes_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 3s RETRY POLICY BACKOFF 200ms MAX 1s
        RATE LIMIT 1 OF payload.bytes PER 5s BURST 9
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL SET bytes = payload.bytes UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      """
    And these Plexus commands are executed
      """
      START;
      """
    # The first payload spends the entire burst. Even one byte takes longer to refill than the
    # ACK timeout. The next read can start after that refill, and both excess payloads are refused.
    Then within "30s" DESCRIBE INGESTOR "byte_limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 2
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "bytes":9 | "seq":1
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_held_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      ingestor="byte_limited"
      connector="RABBITMQ"
      entity="QUEUE"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      ingestor="byte_limited"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="acknowledged"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="byte_limited"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="timed_out"
      """
    And RabbitMQ queue "rate_bytes_{{test_id}}" eventually has 0 unacknowledged deliveries

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An SQS ingestor whose allowance is spent leaves the rest of its queue unreceived
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_budget_{{test_id}}" exists with a visibility timeout of "600s"
    When SQS messages are published to queue "rate_budget_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4},{"seq":5},{"seq":6}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        'endpoint' = '{{sqs_endpoint}}',
        'region' = 'us-east-1',
        'access_key_id' = 'scenario-key',
        'secret_access_key' = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR budgeted
        FROM sqs_main QUEUE 'rate_budget_{{test_id}}'
        MODE ACK PARALLEL MAX 10 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1h BURST 2
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    # The burst admits two payloads, and the allowance returns only after half an hour. A receive
    # that took more than two would keep the rest in flight for the queue's ten-minute visibility
    # timeout; asked only for what the allowance admits, it leaves them in the queue.
    Then within "60s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":
      "seq":
      """
    And SQS queue "rate_budget_{{test_id}}" eventually has 0 messages in flight
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR budgeted;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_held_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="budgeted"
      connector="SQS"
      entity="QUEUE"
      """
    And within "30s" DESCRIBE INGESTOR "budgeted" on the leader node contains
      """
      status: running
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A client producer refuses an excess batch while its admission stays open on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (region STRING, order_id STRING, amount I64);
      CREATE RELAY events SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR row_limited FROM SCHEMA order_in
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 1 OF payload.rows PER 1m BURST 4
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "orders" on ingestor "row_limited" expecting fields "region STRING, order_id STRING, amount I64"
    And producer "orders" submits batch "first" with rows
      | region | order_id | amount |
      | eu     | o-1      | 1      |
      | eu     | o-2      | 2      |
      | eu     | o-3      | 3      |
      | eu     | o-4      | 4      |
    Then batch "first" completes
    When producer "orders" submits batch "second" with rows
      | region | order_id | amount |
      | us     | o-5      | 5      |
      | us     | o-6      | 6      |
      | us     | o-7      | 7      |
      | us     | o-8      | 8      |
    Then batch "second" reports only rows "1, 2, 3, 4" rejected
    And producer "orders" eventually reports admission "open"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "order_id":"o-1"
      "order_id":"o-2"
      "order_id":"o-3"
      "order_id":"o-4"
      """
    And within "30s" DESCRIBE INGESTOR "row_limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A client producer batch whose rows exceed its clause's burst fails processing as rejected and the next batch is delivered
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (region STRING, order_id STRING, amount I64);
      CREATE RELAY events SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR burst_limited FROM SCHEMA order_in
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 2 OF payload.rows PER 1s BURST 2
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "orders" on ingestor "burst_limited" expecting fields "region STRING, order_id STRING, amount I64"
    # Three rows cost more than the burst of two can ever hold, so no wait admits the batch.
    And producer "orders" submits batch "oversized" with rows
      | region | order_id | amount |
      | eu     | o-1      | 1      |
      | eu     | o-2      | 2      |
      | eu     | o-3      | 3      |
    Then batch "oversized" reports only rows "1, 2, 3" rejected
    # The refused batch spent nothing, so the full allowance admits the next one at once.
    When producer "orders" submits batch "fitting" with rows
      | region | order_id | amount |
      | us     | o-4      | 4      |
    Then batch "fitting" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "order_id":"o-4"
      """
    And within "30s" DESCRIBE INGESTOR "burst_limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_rejected_total: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A payload whose cost exceeds its clause's burst is consumed as a rate_limit rejection and the next one is delivered
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_oversized_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, note STRING OPTIONAL);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, note string OPTIONAL);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR oversized_in
        FROM kafka_main TOPIC 'rate_oversized_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_oversized_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1KiB OF payload.bytes PER 1s BURST 16
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      """
    And these Kafka messages are rapidly published to topic "rate_oversized_{{test_id}}"
      """
      {"seq":1}
      {"seq":2,"note":"thirty-two bytes long"}
      {"seq":3}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      "seq":3
      """
    And within "30s" the active session observes a server error containing
      """
      ingestor 'oversized_in' message error in domain '{{domain}}': rate limit rejection
      """
    And the last server error contains
      """
      a payload costing 40 exceeds the burst 16 of RATE LIMIT clause 1 from Kafka topic 'rate_oversized_{{test_id}}' partition 0 offset 1
      """
    And within "30s" DESCRIBE INGESTOR "oversized_in" on the leader node contains
      """
      nervix_ingestor_rate_limit_rejected_total: 1
      """
    And within "30s" Kafka consumer group "rate_oversized_{{test_id}}" next offset for topic "rate_oversized_{{test_id}}" partition 0 is "at least 3"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A payload whose measure fails is consumed as a rate_limit rejection without quoting a value
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_measure_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, note STRING OPTIONAL);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, note string OPTIONAL);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR measured_in
        FROM kafka_main TOPIC 'rate_measure_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_measure_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1KiB OF payload.bytes - (CAST::< U64 >(10)) PER 1s BURST 1KiB
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      """
    And these Kafka messages are rapidly published to topic "rate_measure_{{test_id}}"
      """
      {"seq":1,"note":"long enough"}
      {"seq":2}
      {"seq":3,"note":"long enough"}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      "seq":3
      """
    And within "30s" the active session observes a server error containing
      """
      ingestor 'measured_in' message error in domain '{{domain}}': rate limit rejection
      """
    And the last server error contains
      """
      the measure of RATE LIMIT clause 1 failed for the payload from Kafka topic 'rate_measure_{{test_id}}' partition 0 offset 1
      """
    And within "30s" DESCRIBE INGESTOR "measured_in" on the leader node contains
      """
      nervix_ingestor_rate_limit_program_rejections_total: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: SET RATE LIMIT, DROP RATE LIMIT and SET FROM change a running Kafka ingestor's allowance
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_altered_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR altered_in
        FROM kafka_main TOPIC 'rate_altered_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_altered_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And these Kafka messages are rapidly published to topic "rate_altered_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in SET RATE LIMIT 1 PER 1h BURST 1;
      SHOW CREATE INGESTOR altered_in;
      """
    Then the last command output contains
      """
      RATE LIMIT 1 PER 1h BURST 1
      """
    # One payload spends the burst, and the next one waits an hour for it.
    When these Kafka messages are rapidly published to topic "rate_altered_{{test_id}}"
      """
      {"seq":2}
      {"seq":3}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":2
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR altered_in;
      """
    Then the last command output contains
      """
      rate limit: 1 PER 1h BURST 1
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_held_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="altered_in"
      """
    # The held payload was never admitted, so it is read again once the limit is gone.
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in DROP RATE LIMIT;
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":3
      """
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in SET FROM kafka_main TOPIC 'rate_altered_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_altered_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 1
        ON QUIESCE SUSPEND;
      DESCRIBE INGESTOR altered_in;
      """
    Then the last command output contains
      """
      rate limit: 1 PER 1h BURST 1
      """
    When these Kafka messages are rapidly published to topic "rate_altered_{{test_id}}"
      """
      {"seq":4}
      {"seq":5}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":4
      """
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in SET FROM kafka_main TOPIC 'rate_altered_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_altered_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND;
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":5
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An endpoint or paced ingestor refuses RATE LIMIT where it is written
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-rate-refusal.example.com;
      CREATE HTTP ENDPOINT http_ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT ws_ingress ON edge PATH '/stream';
      CREATE HTTP CLIENT http_main CONFIG { 'endpoint' = 'http://127.0.0.1:9', 'timeout_ms' = 5000 };
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = 'amqp://127.0.0.1:5672' };
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = 'redis://127.0.0.1:6379', 'max_message_size' = '1048576', 'idle_timeout_ms' = '30000' };
      CREATE MQTT CLIENT mqtt_main CONFIG { 'addr' = 'mqtt://127.0.0.1:1883' };
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = 'nats://127.0.0.1:4222', 'max_message_size' = 1048576 };
      CREATE PROMETHEUS CLIENT prom_main CONFIG { 'addr' = 'http://127.0.0.1:9090', 'timeout_ms' = 5000 };
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = 'ws://127.0.0.1:9/stream' };
      """
    When these Plexus commands fail with "<refusal>"
      """
      CREATE <entity> INGESTOR refused FROM <body> RATE LIMIT 10 PER 1s BURST 10 ON QUIESCE <quiesce>
        DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """

    Examples:
      | entity              | body                                                                                 | quiesce                                | refusal                                                                                                |
      | HTTP ENDPOINT       | http_ingress MODE NO ACK                                                             | BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE | HTTP ENDPOINT ingestors in MODE NO ACK cannot hold their source back, so they take no RATE LIMIT       |
      | HTTP ENDPOINT       | http_ingress MODE ACK MAX 8 ACK TIMEOUT 5s                                           | REJECT RETRY AFTER 5s                  | HTTP ENDPOINT ingestors in MODE ACK cannot hold their source back, so they take no RATE LIMIT          |
      | WEBSOCKETS ENDPOINT | ws_ingress MODE NO ACK                                                               | REJECT RETRY AFTER 5s                  | WEBSOCKETS ENDPOINT ingestors in MODE NO ACK cannot hold their source back, so they take no RATE LIMIT |
      | HTTP REQUEST        | http_main METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s MODE NO ACK | SUSPEND                                | HTTP REQUEST ingestors read on their EVERY cadence, so they take no RATE LIMIT                         |
      | PROMETHEUS QUERY    | prom_main QUERY 'up' EVERY 15s MODE NO ACK                                           | SUSPEND                                | PROMETHEUS QUERY ingestors read on their EVERY cadence, so they take no RATE LIMIT                     |

  Scenario: An alteration keeps a RATE LIMIT when RabbitMQ switches to MODE NO ACK
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = 'amqp://127.0.0.1:5672' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR held_queue FROM rabbit_main QUEUE 'orders'
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 200ms MAX 1s
        RATE LIMIT 10 PER 1s BURST 10
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed
      """
      ALTER RABBITMQ QUEUE INGESTOR held_queue SET MODE NO ACK;
      SHOW CREATE INGESTOR held_queue;
      """
    Then the last command output contains
      """
      RATE LIMIT 10 PER 1s BURST 10
      """
    When these Plexus commands are executed
      """
      ALTER RABBITMQ QUEUE INGESTOR held_queue DROP RATE LIMIT, SET MODE NO ACK;
      SHOW CREATE INGESTOR held_queue;
      """
    Then the last command output contains
      """
      MODE NO ACK
      """
