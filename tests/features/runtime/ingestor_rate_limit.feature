@ingestor_rate_limit
Feature: Ingestor rate limits
  An unkeyed RATE LIMIT caps how fast an ingestor admits payloads, counted one each or measured by
  an expression over what the transport knows before decoding. Every clause ends with PAUSE or
  SKIP, holds at most its BURST and refills at its count per period, starting full when the
  ingestor's execution starts. Clauses are judged in written order and the first clause that
  refuses decides with its own word. SKIP consumes an excess payload as a THROTTLED error and
  settles it with its batch; PAUSE leaves excess messages at the source until the allowance
  refills. A payload whose cost exceeds a clause's BURST, or whose measure fails, is also refused.
  The ingestor offers each refusal to its own error arms with operation rate_limit.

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
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_throttled_{{test_id}}' QUEUE GROUP 'rate_throttled_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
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
      rate limit: 1 PER 1h BURST 1 SKIP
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
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 };
      """
    When these Plexus commands fail with "ingestor 'limited' in domain '{{domain}}' has an invalid SEND TO 'exposed' in error arm 1"
      """
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_sensitive_{{test_id}}' QUEUE GROUP 'rate_sensitive_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE DROP DECODE USING event_codec
        ON THROTTLED ERROR SEND TO exposed SET body = error.payload
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "error arm 1 reads input"
      """
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_sensitive_{{test_id}}' QUEUE GROUP 'rate_sensitive_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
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
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_flood_{{test_id}}' QUEUE GROUP 'rate_flood_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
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
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_overburst_{{test_id}}' QUEUE GROUP 'rate_overburst_{{test_id}}'
        INSTANCES 1 MODE NO ACK
        RATE LIMIT 1 OF payload.bytes PER 1h BURST 32 SKIP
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
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 };
      CREATE NATS SUBJECT INGESTOR limited
        FROM nats_main SUBJECT 'rate_buffered_{{test_id}}' QUEUE GROUP 'rate_buffered_{{test_id}}'
        INSTANCES 1 MODE NO ACK RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS SUBJECT INGESTOR trigger
        FROM nats_main SUBJECT 'rate_trigger_{{test_id}}' QUEUE GROUP 'rate_trigger_{{test_id}}'
        INSTANCES 1 MODE NO ACK ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT sink CONFIG {
        addr = '{{zeromq_emit_addr}}', bind = 'false', max_message_size = '16777216'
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

  Scenario Outline: A RabbitMQ ACK SEQUENTIAL ingestor with PAUSE admits its payloads no faster than its allowance and loses none
    Given RabbitMQ is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_ack_pause_{{test_id}}" exists
    When RabbitMQ messages are published to queue "rate_ack_pause_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR ack_paused
        FROM rabbit_main QUEUE 'rate_ack_pause_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 5s BURST 1 PAUSE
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
      DESCRIBE INGESTOR ack_paused;
      """
    Then the last command output contains
      """
      rate limit: 1 PER 5s BURST 1 PAUSE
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
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE RABBITMQ QUEUE INGESTOR limited
        FROM rabbit_main QUEUE 'rate_refused_{{test_id}}' MODE NO ACK
        RATE LIMIT 1 OF payload.bytes PER 1m BURST 14 SKIP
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
      | cluster_size | operation     | select_destination                                                                             | change                                                                                                                      | confirmed_change                                              | after_change     |
      | 1            | a stop        | the last command output owner is saved as placeholder "rate_followup_node"                     | STOP;                                                                                                                       | stopped domain '{{domain}}': every message in motion finished | START;           |
      | 3            | a stop        | the last command output owner is saved as placeholder "rate_followup_node"                     | STOP;                                                                                                                       | stopped domain '{{domain}}': every message in motion finished | START;           |
      | 1            | an alteration | the last command output owner is saved as placeholder "rate_followup_node"                     | ALTER RABBITMQ QUEUE INGESTOR limited SET RATE LIMIT 1 OF payload.bytes PER 1m BURST 15 SKIP; SHOW CREATE INGESTOR limited; | RATE LIMIT 1 OF payload.bytes PER 1m BURST 15 SKIP            | DESCRIBE DOMAIN; |
      | 3            | an alteration | the last command output owner is saved as placeholder "rate_followup_node"                     | ALTER RABBITMQ QUEUE INGESTOR limited SET RATE LIMIT 1 OF payload.bytes PER 1m BURST 15 SKIP; SHOW CREATE INGESTOR limited; | RATE LIMIT 1 OF payload.bytes PER 1m BURST 15 SKIP            | DESCRIBE DOMAIN; |
      | 3            | a move        | a node other than placeholder "rate_source_owner" is saved as placeholder "rate_followup_node" | RELOCATE INGESTOR limited ONTO NODE {{rate_followup_node}} IGNORE PREFERENCES; DESCRIBE INGESTOR limited;                   | {{rate_followup_node}}                                        | DESCRIBE DOMAIN; |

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
        addr = '{{mqtt_addr}}', client_id = 'rate-throttle-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR limited
        FROM mqtt_main TOPIC 'rate_mqtt_throttle_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        RATE LIMIT 1 PER 5s BURST 1 SKIP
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
        RATE LIMIT 1 OF payload.bytes PER 1h BURST 18 SKIP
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
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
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
      rate limit: 2 PER 1s BURST 2 PAUSE
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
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

    Examples:
      | cluster_size | allowance               |
      | 1            | 1 PER 15s BURST 1 PAUSE |
      | 3            | 1 PER 15s BURST 1 PAUSE |

  # When a PAUSE clause stops a batch on Kafka, return_positions pauses fetching of the returned
  # partitions immediately (rather than waiting for half of max.poll.interval.ms) and resumes them
  # before the next read, using a small bounded number of connector calls.
  Scenario Outline: A rate-limited Kafka ingestor pauses fetching immediately on return and bounds its control calls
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
        RATE LIMIT 2 PER 15s BURST 1 PAUSE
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
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" submitted at most 8 connector calls since it saved placeholder "control_jobs"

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
        RATE LIMIT 1 PER 30s BURST 1 PAUSE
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
        RATE LIMIT 4 PER 1s BURST 1 PAUSE
        RATE LIMIT 60 PER 1m BURST 3 PAUSE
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
      RATE LIMIT 4 PER 1s BURST 1 PAUSE
      """
    And the last command output contains
      """
      RATE LIMIT 60 PER 1m BURST 3 PAUSE
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A RabbitMQ ACK SEQUENTIAL ingestor with SKIP acknowledges skipped excess messages and empties the queue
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
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR byte_limited
        FROM rabbit_main QUEUE 'rate_bytes_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 3s RETRY POLICY BACKOFF 200ms MAX 1s
        RATE LIMIT 1 OF payload.bytes PER 5s BURST 9 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL SET bytes = payload.bytes UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      """
    And these Plexus commands are executed
      """
      START;
      """
    # The first payload spends the burst. SKIP reads and skips the next two at once without pausing,
    # acknowledging all three deliveries so the queue empties.
    Then within "30s" DESCRIBE INGESTOR "byte_limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 2
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "bytes":9 | "seq":1
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually equals 0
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
    And RabbitMQ queue "rate_bytes_{{test_id}}" holds 0 messages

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
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR budgeted
        FROM sqs_main QUEUE 'rate_budget_{{test_id}}'
        MODE ACK PARALLEL MAX 10 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    # The burst admits two payloads, and the allowance returns only after half an hour. The excess
    # messages read in the mode's batch are made visible again at once instead of staying in flight
    # for the queue's ten-minute visibility timeout, and nothing further is received during the
    # pause.
    Then within "60s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":
      "seq":
      """
    And SQS queue "rate_budget_{{test_id}}" eventually has 4 visible messages and 0 messages in flight
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR budgeted;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="budgeted"
      connector="SQS"
      entity="QUEUE"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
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

  Scenario Outline: A client producer with SKIP admits rows within its burst and reports excess rows throttled with a wait on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR skip_limited FROM SCHEMA seq_row
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 5 PER 1s BURST 5 SKIP
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And <setup_owner>
    When these Plexus commands are executed on the leader node
      """
      <relocate_cmd>
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "ingestor" "skip_limited" owner equals placeholder "owner"
    Given client "app" is connected to node "{{entry}}"
    When within "30s" client "app" opens producer "orders" on ingestor "skip_limited" expecting fields "seq I64"
    And producer "orders" submits batch "twenty" with 20 sequential rows starting at 1
    Then batch "twenty" reports only rows 6 through 20 throttled with a positive wait
    And producer "orders" eventually reports admission "open"
    And within "30s" the relay subscription receives sequential "seq" values 1 through 5 in order
    And within "30s" DESCRIBE INGESTOR "skip_limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 15
      """

    Examples:
      | cluster_size | setup_owner                                                           | relocate_cmd                                                           |
      | 1            | the current leader node is saved as placeholder "owner"               | DESCRIBE INGESTOR skip_limited;                                        |
      | 3            | a node other than placeholder "entry" is saved as placeholder "owner" | RELOCATE INGESTOR skip_limited ONTO NODE {{owner}} IGNORE PREFERENCES; |

  Scenario Outline: A client producer with PAUSE keeps rows over the limit with the client library and delivers all 20 once in order on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR pause_limited FROM SCHEMA seq_row
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 5 PER 1s BURST 5 PAUSE
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And <setup_owner>
    When these Plexus commands are executed on the leader node
      """
      <relocate_cmd>
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "ingestor" "pause_limited" owner equals placeholder "owner"
    Given client "app" is connected to node "{{entry}}"
    When within "30s" client "app" opens producer "orders" on ingestor "pause_limited" expecting fields "seq I64"
    And the rate limit start is recorded
    And producer "orders" submits batch "twenty" with 20 sequential rows starting at 1
    Then producer "orders" eventually reports admission "suspended"
    And batch "twenty" completes no sooner than "2500ms" after the recorded rate limit start
    And producer "orders" eventually reports admission "open"
    And within "30s" the relay subscription receives sequential "seq" values 1 through 20 in order
    And within "30s" the leader node describes ingestor "pause_limited" with
      """
      nervix_ingestor_rate_limit_throttled_total: 0
      outstanding batches: 0
      outstanding bytes: 0
      """

    Examples:
      | cluster_size | setup_owner                                                           | relocate_cmd                                                            |
      | 1            | the current leader node is saved as placeholder "owner"               | DESCRIBE INGESTOR pause_limited;                                        |
      | 3            | a node other than placeholder "entry" is saved as placeholder "owner" | RELOCATE INGESTOR pause_limited ONTO NODE {{owner}} IGNORE PREFERENCES; |

  Scenario Outline: Two client producers share one PAUSE allowance and both deliver every row on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR shared_pause FROM SCHEMA seq_row
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 4 PER 1s BURST 4 PAUSE
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And client "first" is connected to the leader node
    And client "second" is connected to the leader node
    When within "30s" client "first" opens producer "p1" on ingestor "shared_pause" expecting fields "seq I64"
    And within "30s" client "second" opens producer "p2" on ingestor "shared_pause" expecting fields "seq I64"
    And the rate limit start is recorded
    And producer "p2" submits batch "b2" with 6 sequential rows starting at 101
    And producer "p1" submits batch "b1" with 6 sequential rows starting at 1
    Then batch "b1" completes
    And batch "b2" completes
    And batches "b1, b2" complete no sooner than "400ms, 1800ms" after the recorded rate limit start, in completion order
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1}
      "seq":2}
      "seq":3}
      "seq":4}
      "seq":5}
      "seq":6}
      "seq":101}
      "seq":102}
      "seq":103}
      "seq":104}
      "seq":105}
      "seq":106}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A STOP during a client producer PAUSE releases credit, reports rows not taken, and reopening after START delivers them with no loss or repetition on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR stop_pause FROM SCHEMA seq_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And client "app" is connected to the leader node
    When within "30s" client "app" opens producer "before_stop" on ingestor "stop_pause" expecting fields "seq I64"
    And producer "before_stop" submits batch "paused" with 4 sequential rows starting at 1
    Then within "30s" the relay subscription receives sequential "seq" values 1 through 2 in order
    And producer "before_stop" eventually reports admission "suspended"
    And within "30s" the leader node describes ingestor "stop_pause" with
      """
      outstanding batches: 0
      outstanding bytes: 0
      nervix_ingestor_rate_limit_returned_total: 2
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then producer "before_stop" eventually ends because "domain stopped"
    And batch "paused" reports only rows 3 through 4 not taken
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And within "30s" client "app" opens producer "after_start" on ingestor "stop_pause" expecting fields "seq I64"
    And producer "after_start" submits batch "remaining" with 2 sequential rows starting at 3
    Then batch "remaining" completes
    And within "30s" the relay subscription receives sequential "seq" values 3 through 4 in order

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A later batch of the same client producer never overtakes rows not taken on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR ordered_pause FROM SCHEMA seq_row
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And client "app" is connected to the leader node
    When within "30s" client "app" opens producer "orders" on ingestor "ordered_pause" expecting fields "seq I64"
    And producer "orders" submits batch "first" with 6 sequential rows starting at 1
    And producer "orders" submits batch "second" with 4 sequential rows starting at 7
    Then batch "first" completes
    And batch "second" completes
    And within "30s" the relay subscription receives sequential "seq" values 1 through 10 in order

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A client producer ON THROTTLED ERROR arm stores each throttled row on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE SCHEMA throttled_row (
        class STRING,
        operation STRING,
        clause U32 OPTIONAL,
        wait_positive BOOL OPTIONAL
      );
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE RELAY throttled SCHEMA throttled_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR routed_skip FROM SCHEMA seq_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 2 PER 1m BURST 2 SKIP
        ON QUIESCE SUSPEND TIMESTAMP NOW
        ON THROTTLED ERROR SEND TO throttled
          SET class = error.class, operation = error.operation, clause = error.operation_index,
              wait_positive = error.retry_after > 1s
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION rejected TO throttled;
      START;
      """
    And client "app" is connected to the leader node
    When within "30s" client "app" opens producer "orders" on ingestor "routed_skip" expecting fields "seq I64"
    And producer "orders" submits batch "five" with 5 sequential rows starting at 1
    Then batch "five" reports only rows 3 through 5 throttled with a positive wait
    And within "30s" the relay subscription receives 3 payloads containing all fragments
      """
      "class":"throttled"
      "operation":"rate_limit"
      "clause":1
      "wait_positive":true
      """
    And within "30s" DESCRIBE INGESTOR "routed_skip" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 3
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A client producer evaluates counting PAUSE and counting SKIP clauses in written order on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR mixed_clauses FROM SCHEMA seq_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        <clauses>
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And client "app" is connected to the leader node
    When within "30s" client "app" opens producer "orders" on ingestor "mixed_clauses" expecting fields "seq I64"
    And producer "orders" submits batch "six" with 6 sequential rows starting at 1
    Then <outcome_step>
    And within "30s" DESCRIBE INGESTOR "mixed_clauses" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: <expected_throttled>
      """

    Examples:
      | cluster_size | clauses                                                              | outcome_step                                                             | expected_throttled |
      | 1            | RATE LIMIT 2 PER 1s BURST 2 PAUSE RATE LIMIT 10 PER 1m BURST 10 SKIP | batch "six" completes                                                    | 0                  |
      | 3            | RATE LIMIT 2 PER 1s BURST 2 PAUSE RATE LIMIT 10 PER 1m BURST 10 SKIP | batch "six" completes                                                    | 0                  |
      | 1            | RATE LIMIT 2 PER 1m BURST 2 SKIP RATE LIMIT 10 PER 1s BURST 10 PAUSE | batch "six" reports only rows 3 through 6 throttled with a positive wait | 4                  |
      | 3            | RATE LIMIT 2 PER 1m BURST 2 SKIP RATE LIMIT 10 PER 1s BURST 10 PAUSE | batch "six" reports only rows 3 through 6 throttled with a positive wait | 4                  |

  Scenario Outline: A client producer row whose cost exceeds its clause's burst fails as rejected and the next batch is delivered on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA seq_row (seq I64);
      CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR burst_limited FROM SCHEMA seq_row
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 2 OF <measure> PER 1s BURST 2 SKIP
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    And client "app" is connected to the leader node
    When within "30s" client "app" opens producer "orders" on ingestor "burst_limited" expecting fields "seq I64"
    And producer "orders" submits batch "oversized" with 3 sequential rows starting at 1
    Then batch "oversized" reports only rows "1, 2, 3" rejected
    And within "30s" DESCRIBE INGESTOR "burst_limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_rejected_total: 3
      """

    Examples:
      | cluster_size | measure        |
      | 1            | CAST::<U64>(5) |
      | 3            | CAST::<U64>(5) |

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
        RATE LIMIT 1KiB OF payload.bytes PER 1s BURST 16 SKIP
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
        RATE LIMIT 1KiB OF payload.bytes - (CAST::< U64 >(10)) PER 1s BURST 1KiB SKIP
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
      ALTER KAFKA TOPIC INGESTOR altered_in SET RATE LIMIT 1 PER 1h BURST 1 PAUSE;
      SHOW CREATE INGESTOR altered_in;
      """
    Then the last command output contains
      """
      RATE LIMIT 1 PER 1h BURST 1 PAUSE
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
      rate limit: 1 PER 1h BURST 1 PAUSE
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="altered_in"
      """
    # Switching from PAUSE to SKIP lets the waiting record and an excess one read through: one
    # spends the new burst and the next is skipped.
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in SET RATE LIMIT 1 PER 1h BURST 1 SKIP;
      SHOW CREATE INGESTOR altered_in;
      """
    Then the last command output contains
      """
      RATE LIMIT 1 PER 1h BURST 1 SKIP
      """
    And within "60s" the relay subscription receives a payload
      """
      "seq":3
      """
    When these Kafka messages are rapidly published to topic "rate_altered_{{test_id}}"
      """
      {"seq":30}
      """
    Then within "30s" DESCRIBE INGESTOR "altered_in" on the leader node contains
      """
      rate limit: 1 PER 1h BURST 1 SKIP
      """
    And within "30s" DESCRIBE INGESTOR "altered_in" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 1
      """
    # Switching back to PAUSE resumes holding excess records at the broker, and DROP releases them.
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in SET RATE LIMIT 1 PER 1h BURST 1 PAUSE;
      """
    And these Kafka messages are rapidly published to topic "rate_altered_{{test_id}}"
      """
      {"seq":31}
      {"seq":32}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":31
      """
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in DROP RATE LIMIT;
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":32
      """
    When these Plexus commands are executed
      """
      ALTER KAFKA TOPIC INGESTOR altered_in SET FROM kafka_main TOPIC 'rate_altered_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_altered_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 1 PAUSE
        ON QUIESCE SUSPEND;
      DESCRIBE INGESTOR altered_in;
      """
    Then the last command output contains
      """
      rate limit: 1 PER 1h BURST 1 PAUSE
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
      CREATE HTTP CLIENT http_main CONFIG { endpoint = 'http://127.0.0.1:9', timeout_ms = 5000 };
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = 'amqp://127.0.0.1:5672' };
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 4 CONFIG { addr = 'redis://127.0.0.1:6379', max_message_size = '1048576', idle_timeout_ms = '30000' };
      CREATE MQTT CLIENT mqtt_main CONFIG { addr = 'mqtt://127.0.0.1:1883' };
      CREATE NATS CLIENT nats_main CONFIG { addr = 'nats://127.0.0.1:4222', max_message_size = 1048576 };
      CREATE PROMETHEUS CLIENT prom_main CONFIG { addr = 'http://127.0.0.1:9090', timeout_ms = 5000 };
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { endpoint = 'ws://127.0.0.1:9/stream' };
      """
    When these Plexus commands fail with "<refusal>"
      """
      CREATE <entity> INGESTOR refused FROM <body> RATE LIMIT 10 PER 1s BURST 10 SKIP ON QUIESCE <quiesce>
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

  Scenario: An alteration refuses PAUSE when RabbitMQ switches to MODE NO ACK and keeps SKIP
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = 'amqp://127.0.0.1:5672' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR held_queue FROM rabbit_main QUEUE 'orders'
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 200ms MAX 1s
        RATE LIMIT 10 PER 1s BURST 10 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "In NO ACK the broker deletes a delivery when it sends it, so it cannot take one back"
      """
      ALTER RABBITMQ QUEUE INGESTOR held_queue SET MODE NO ACK;
      """
    When these Plexus commands are executed
      """
      ALTER RABBITMQ QUEUE INGESTOR held_queue SET RATE LIMIT 10 PER 1s BURST 10 SKIP, SET MODE NO ACK;
      SHOW CREATE INGESTOR held_queue;
      """
    Then the last command output contains
      """
      RATE LIMIT 10 PER 1s BURST 10 SKIP
      """
    When these Plexus commands are executed
      """
      ALTER RABBITMQ QUEUE INGESTOR held_queue DROP RATE LIMIT;
      SHOW CREATE INGESTOR held_queue;
      """
    Then the last command output contains
      """
      MODE NO ACK
      """

  Scenario Outline: A Kafka ACK PARALLEL ingestor with SKIP under a flood commits past skipped records and delivers admitted records once
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_kafka_skip_{{test_id}}" exists with 1 partitions
    And Kafka topic "rate_kafka_skip_out_{{test_id}}" exists with 1 partitions
    And Kafka topic "rate_kafka_skip_out_{{test_id}}" is observed
    When these Kafka messages are rapidly published to topic "rate_kafka_skip_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      {"seq":5}
      {"seq":6}
      {"seq":7}
      {"seq":8}
      {"seq":9}
      {"seq":10}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_kafka_skip_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_kafka_skip_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 1 PER 1h BURST 2 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events ATTACHED
        TO kafka_main TOPIC 'rate_kafka_skip_out_{{test_id}}'
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      rate limit: 1 PER 1h BURST 2 SKIP
      """
    And within "30s" DESCRIBE INGESTOR "limited" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 8
      """
    And within "30s" Kafka consumer group "rate_kafka_skip_{{test_id}}" next offset for topic "rate_kafka_skip_{{test_id}}" partition 0 is "at least 10"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Kafka messages are rapidly published to topic "rate_kafka_skip_{{test_id}}"
      """
      {"seq":11}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      {"seq":2}
      {"seq":11}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An SQS ingestor with SKIP acknowledges skipped messages and empties the queue
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_sqs_skip_{{test_id}}" exists with a visibility timeout of "600s"
    When SQS messages are published to queue "rate_sqs_skip_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4},{"seq":5}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR skipped_sqs
        FROM sqs_main QUEUE 'rate_sqs_skip_{{test_id}}'
        MODE ACK PARALLEL MAX 10 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "60s" DESCRIBE INGESTOR "skipped_sqs" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 3
      """
    And SQS queue "rate_sqs_skip_{{test_id}}" eventually has 0 messages in flight
    And SQS queue "rate_sqs_skip_{{test_id}}" eventually holds no messages
    And within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":
      "seq":
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A NATS stream ingestor with SKIP acknowledges skipped messages and empties the stream consumer
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "rate_stream_skip_{{test_id}}" exists for subject "rate_stream_skip_{{test_id}}.events"
    And NATS JetStream durable pull consumer "reader_{{test_id}}" exists on stream "rate_stream_skip_{{test_id}}"
    And NATS JetStream message is published to subject "rate_stream_skip_{{test_id}}.events"
      """
      {"seq":1}
      """
    And NATS JetStream message is published to subject "rate_stream_skip_{{test_id}}.events"
      """
      {"seq":2}
      """
    And NATS JetStream message is published to subject "rate_stream_skip_{{test_id}}.events"
      """
      {"seq":3}
      """
    And NATS JetStream message is published to subject "rate_stream_skip_{{test_id}}.events"
      """
      {"seq":4}
      """
    And NATS JetStream message is published to subject "rate_stream_skip_{{test_id}}.events"
      """
      {"seq":5}
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 }
        INGESTOR { max_pull_bytes = 65536 };
      CREATE NATS STREAM INGESTOR skipped_stream
        FROM nats_main STREAM 'rate_stream_skip_{{test_id}}' CONSUMER 'reader_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 1 PER 1h BURST 2 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "skipped_stream" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 3
      """
    And within "30s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_stream_skip_{{test_id}}" acknowledges through stream sequence 5 with nothing pending
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      "seq":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: ZeroMQ PULL with SKIP reads every message and counts excess as throttled
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        addr = '{{zeromq_ingest_addr}}',
        bind = 'true',
        handshake_timeout_ms = '30000',
        max_connections = '16',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PULL INGESTOR limited_zmq
        FROM zeromq_main MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited_zmq" on the leader node contains
      """
      ready: true
      """
    When ZeroMQ message is published
      """
      {"seq":1}
      """
    And ZeroMQ message is published
      """
      {"seq":2}
      """
    And ZeroMQ message is published
      """
      {"seq":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      """
    And within "30s" DESCRIBE INGESTOR "limited_zmq" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Syslog TCP with SKIP reads every message and counts excess as throttled
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA log_entry (message STRING);
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA log_entry;
      CREATE RELAY logs SCHEMA log_entry UNPARAMETRIZED;
      CREATE SYSLOG CLIENT syslog_main CONFIG {
        protocol = 'tcp',
        addr = '{{syslog_ingest_addr}}'
      } INGESTOR { max_connections = '16' };
      CREATE SYSLOG LISTENER INGESTOR limited_syslog
        FROM syslog_main MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE SUSPEND DECODE USING syslog_codec
        ON THROTTLED ERROR DROP
        TO logs INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO logs;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited_syslog" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "syslog_owner"
    When a Syslog TCP sender publishes 4 numbered frames to node "{{syslog_owner}}" at "{{syslog_ingest_addr}}"
    Then within "30s" DESCRIBE INGESTOR "limited_syslog" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 3
      """
    And within "30s" the relay subscription receives 1 numbered Syslog frames once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: RabbitMQ NO ACK and MQTT ACK SEQUENTIAL with SKIP read every message and count excess as throttled
    Given RabbitMQ is running
    And MQTT is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_rmq_no_ack_skip_{{test_id}}" exists
    When RabbitMQ messages are published to queue "rate_rmq_no_ack_skip_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events_rmq SCHEMA event UNPARAMETRIZED;
      CREATE RELAY events_mqtt SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR rmq_skip
        FROM rabbit_main QUEUE 'rate_rmq_no_ack_skip_{{test_id}}' MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events_rmq INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT CLIENT mqtt_main CONFIG {
        addr = '{{mqtt_addr}}', client_id = 'rate-mqtt-ack-skip-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_skip
        FROM mqtt_main TOPIC 'rate_mqtt_ack_skip_{{test_id}}' SESSION PERSISTENT QOS 1
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events_mqtt INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION obs_rmq TO events_rmq;
      CREATE SUBSCRIPTION obs_mqtt TO events_mqtt;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "rmq_skip" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 2
      """
    And RabbitMQ queue "rate_rmq_no_ack_skip_{{test_id}}" holds 0 messages
    And within "30s" DESCRIBE INGESTOR "mqtt_skip" on the leader node contains
      """
      ready: true
      """
    When MQTT QoS 1 message is published to topic "rate_mqtt_ack_skip_{{test_id}}"
      """
      {"seq":10}
      """
    And MQTT QoS 1 message is published to topic "rate_mqtt_ack_skip_{{test_id}}"
      """
      {"seq":11}
      """
    And MQTT QoS 1 message is published to topic "rate_mqtt_ack_skip_{{test_id}}"
      """
      {"seq":12}
      """
    Then within "30s" DESCRIBE INGESTOR "mqtt_skip" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Two clauses on one Kafka ingestor let the first refusing clause decide between PAUSE and SKIP
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_order_{{test_id}}" exists with 1 partitions
    When these Kafka messages are rapidly published to topic "rate_order_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ordered_limit
        FROM kafka_main TOPIC 'rate_order_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_order_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        <clauses>
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      """
    And within "30s" DESCRIBE INGESTOR "ordered_limit" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: <expected_throttled>
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually <paused_check>
      """
      domain="{{domain}}"
      ingestor="ordered_limit"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually <returned_check>
      """
      domain="{{domain}}"
      ingestor="ordered_limit"
      """

    Examples:
      | cluster_size | clauses                                                                              | expected_throttled | paused_check       | returned_check     |
      | 1            | RATE LIMIT 1 PER 1h BURST 1 PAUSE RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP | 0                  | reaches at least 1 | reaches at least 1 |
      | 3            | RATE LIMIT 1 PER 1h BURST 1 PAUSE RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP | 0                  | reaches at least 1 | reaches at least 1 |
      | 1            | RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP RATE LIMIT 1 PER 1h BURST 2 PAUSE | 2                  | equals 0           | equals 0           |
      | 3            | RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP RATE LIMIT 1 PER 1h BURST 2 PAUSE | 2                  | equals 0           | equals 0           |

  Scenario Outline: Entities that cannot pause refuse PAUSE with their declared reason
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = 'amqp://127.0.0.1:5672' }
        INGESTOR { max_message_size = 1048576 };
      CREATE MQTT CLIENT mqtt_main CONFIG { addr = 'mqtt://127.0.0.1:1883' };
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        addr = 'tcp://127.0.0.1:15555', bind = 'true',
        handshake_timeout_ms = '30000', max_connections = '16', max_message_size = '16777216'
      };
      CREATE SYSLOG CLIENT syslog_main CONFIG {
        protocol = 'tcp', addr = '127.0.0.1:15514'
      } INGESTOR { max_connections = '16' };
      CREATE NATS CLIENT nats_main CONFIG { addr = 'nats://127.0.0.1:4222', max_message_size = 1048576 };
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 4 CONFIG {
        addr = 'redis://127.0.0.1:6379', max_message_size = '1048576', idle_timeout_ms = '30000'
      };
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { endpoint = 'ws://127.0.0.1:9/stream' };
      """
    When these Plexus commands fail with "<refusal>"
      """
      <statement>
      """

    Examples:
      | statement                                                                                                                                                                                                                                                                                       | refusal                                                                              |
      | CREATE RABBITMQ QUEUE INGESTOR refused FROM rabbit_main QUEUE 'q' MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE SUSPEND DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;                                                                             | In NO ACK the broker deletes a delivery when it sends it, so it cannot take one back |
      | CREATE MQTT TOPIC INGESTOR refused FROM mqtt_main TOPIC 't' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE SUSPEND DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE; | A message that was read cannot go back to its sender                                 |
      | CREATE ZEROMQ PULL INGESTOR refused FROM zeromq_main MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE SUSPEND DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;                                                                                          | A message that was read cannot go back to its sender                                 |
      | CREATE SYSLOG LISTENER INGESTOR refused FROM syslog_main MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE SUSPEND DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;                                                                                      | A message that was read cannot go back to its sender                                 |
      | CREATE NATS SUBJECT INGESTOR refused FROM nats_main SUBJECT 's' QUEUE GROUP 'g' INSTANCES 1 MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE DROP DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;                                                      | The server pushes every message and keeps none                                       |
      | CREATE REDIS PUBSUB INGESTOR refused FROM redis_main CHANNEL 'c' MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE DROP DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;                                                                                 | The server pushes every message and keeps none                                       |
      | CREATE WEBSOCKETS CONNECTION INGESTOR refused FROM ws_main MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE DROP DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;                                                                                       | The server pushes every message and keeps none                                       |

  @kafka_pause_return
  Scenario Outline: A Kafka ACK PARALLEL ingestor with counting PAUSE reads full mode batches, returns the excess and delivers every record once in order
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_kafka_count_return_{{test_id}}" exists with 1 partitions
    When these Kafka messages are rapidly published to topic "rate_kafka_count_return_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      {"seq":5}
      {"seq":6}
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_kafka_count_return_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_kafka_count_return_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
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
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 2 PER 1s BURST 2 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 7
      """
      domain="{{domain}}"
      ingestor="limited"
      connector="KAFKA"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_pause_return
  Scenario Outline: A Kafka ingestor honors a measured bytes PAUSE clause across delivery and offset modes without losing or throttling records
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_kafka_bytes_pause_{{test_id}}" exists with 1 partitions
    When these Kafka messages are rapidly published to topic "rate_kafka_bytes_pause_{{test_id}}"
      """
      {"seq":1,"pad":"aaaaaaaaaaaaaaaaaaaa"}
      {"seq":2,"pad":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
      {"seq":3,"pad":"cccccccccc"}
      {"seq":4,"pad":"dddddddddddddddddddddddddddddddddddddddd"}
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, pad STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, pad string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_kafka_bytes_pause_{{test_id}}'
        <offset_clause>
        MODE <mode>
        RATE LIMIT 60 OF payload.bytes PER 1s BURST 90 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      """
    And arrival 4 came no sooner than "1500ms" after the recorded rate limit start
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 60 OF payload.bytes PER 1s BURST 90 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | offset_clause                                                       | mode                                                                                     |
      | 1            | OFFSET BY CONSUMER GROUP 'rate_bytes_{{test_id}}' START AT EARLIEST | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 3            | OFFSET BY CONSUMER GROUP 'rate_bytes_{{test_id}}' START AT EARLIEST | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 1            | OFFSET BY CONSUMER GROUP 'rate_bytes_{{test_id}}' START AT EARLIEST | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 1            | OFFSET BY CONSUMER GROUP 'rate_bytes_{{test_id}}' START AT EARLIEST | NO ACK                                                                                   |
      | 1            | OFFSET BY DOMAIN                                                    | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 3            | OFFSET BY DOMAIN                                                    | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 1            | OFFSET BY DOMAIN                                                    | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 1            | OFFSET BY DOMAIN                                                    | NO ACK                                                                                   |

  @kafka_pause_return
  Scenario Outline: STOP during a Kafka rate-limit pause leaves the offset at the first returned record and START delivers the rest once
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_kafka_stop_pause_{{test_id}}" exists with 1 partitions
    When these Kafka messages are rapidly published to topic "rate_kafka_stop_pause_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_kafka_stop_pause_{{test_id}}'
        <offset_clause>
        MODE <mode>
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    When these Plexus commands are executed
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And <offset_lower>
    And <offset_upper>
    When these Plexus commands are executed
      """
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":3
      "seq":4
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | offset_clause                                                            | mode                                                                                     | offset_lower                                                                                                                                          | offset_upper                                                                                                                                       |
      | 1            | OFFSET BY CONSUMER GROUP 'rate_stop_pause_{{test_id}}' START AT EARLIEST | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s | within "15s" Kafka consumer group "rate_stop_pause_{{test_id}}" next offset for topic "rate_kafka_stop_pause_{{test_id}}" partition 0 is "at least 2" | within "15s" Kafka consumer group "rate_stop_pause_{{test_id}}" next offset for topic "rate_kafka_stop_pause_{{test_id}}" partition 0 is "below 3" |
      | 3            | OFFSET BY CONSUMER GROUP 'rate_stop_pause_{{test_id}}' START AT EARLIEST | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s | within "15s" Kafka consumer group "rate_stop_pause_{{test_id}}" next offset for topic "rate_kafka_stop_pause_{{test_id}}" partition 0 is "at least 2" | within "15s" Kafka consumer group "rate_stop_pause_{{test_id}}" next offset for topic "rate_kafka_stop_pause_{{test_id}}" partition 0 is "below 3" |
      | 1            | OFFSET BY CONSUMER GROUP 'rate_stop_pause_{{test_id}}' START AT EARLIEST | NO ACK                                                                                   | within "15s" Kafka consumer group "rate_stop_pause_{{test_id}}" next offset for topic "rate_kafka_stop_pause_{{test_id}}" partition 0 is "at least 2" | within "15s" Kafka consumer group "rate_stop_pause_{{test_id}}" next offset for topic "rate_kafka_stop_pause_{{test_id}}" partition 0 is "below 3" |
      | 1            | OFFSET BY DOMAIN                                                         | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s | the relay subscription does not receive a payload within "1s"                                                                                         | the relay subscription does not receive a payload within "100ms"                                                                                   |
      | 3            | OFFSET BY DOMAIN                                                         | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s | the relay subscription does not receive a payload within "1s"                                                                                         | the relay subscription does not receive a payload within "100ms"                                                                                   |

  @kafka_pause_return
  Scenario Outline: ALTER SET RATE LIMIT and a planned move during a Kafka pause end the wait at once and deliver the returned records once
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rate_kafka_pause_interrupt_{{test_id}}" exists with 1 partitions
    When these Kafka messages are rapidly published to topic "rate_kafka_pause_interrupt_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR limited
        FROM kafka_main TOPIC 'rate_kafka_pause_interrupt_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'rate_pause_interrupt_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    Then <prepare_target>
    When these Plexus commands are executed
      """
      <operation>
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":3
      "seq":4
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | prepare_target                                                                       | operation                                                                     |
      | 1            | the last command output owner is saved as placeholder "target_node"                  | ALTER KAFKA TOPIC INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | the last command output owner is saved as placeholder "target_node"                  | ALTER KAFKA TOPIC INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | a node other than placeholder "ingestor_owner" is saved as placeholder "target_node" | RELOCATE INGESTOR limited ONTO NODE {{target_node}} IGNORE PREFERENCES;       |

  @sqs_pause_return
  Scenario Outline: An SQS ACK PARALLEL ingestor with counting PAUSE reads full mode batches, returns the excess and delivers every message once
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_sqs_count_return_{{test_id}}" exists with a visibility timeout of "600s"
    When SQS messages are published to queue "rate_sqs_count_return_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4},{"seq":5},{"seq":6}]
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR limited
        FROM sqs_main QUEUE 'rate_sqs_count_return_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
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
    And SQS queue "rate_sqs_count_return_{{test_id}}" eventually holds no messages
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 2 PER 1s BURST 2 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 7
      """
      domain="{{domain}}"
      ingestor="limited"
      connector="SQS"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @sqs_pause_return
  Scenario Outline: An SQS ingestor honors a measured bytes PAUSE clause without losing or throttling messages
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_sqs_bytes_pause_{{test_id}}" exists with a visibility timeout of "600s"
    When SQS messages are published to queue "rate_sqs_bytes_pause_{{test_id}}"
      """
      [
        {"seq":1,"pad":"aaaaaaaaaaaaaaaaaaaa"},
        {"seq":2,"pad":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
        {"seq":3,"pad":"cccccccccc"},
        {"seq":4,"pad":"dddddddddddddddddddddddddddddddddddddddd"}
      ]
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, pad STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, pad string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR limited
        FROM sqs_main QUEUE 'rate_sqs_bytes_pause_{{test_id}}'
        MODE <mode>
        RATE LIMIT 60 OF payload.bytes PER 1s BURST 90 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      """
    And arrival 4 came no sooner than "1500ms" after the recorded rate limit start
    And SQS queue "rate_sqs_bytes_pause_{{test_id}}" eventually holds no messages
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 60 OF payload.bytes PER 1s BURST 90 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | mode                                                                                     |
      | 1            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 1            | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 3            | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |

  @sqs_pause_return
  Scenario Outline: An SQS queue with a dead-letter rule and ACK SEQUENTIAL delivers every message across pauses without moving any to the dead-letter queue
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_sqs_dlq_src_{{test_id}}" exists with dead-letter queue "rate_sqs_dlq_{{test_id}}", max receive count 3, and visibility timeout "600s"
    When SQS messages are published to queue "rate_sqs_dlq_src_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR limited
        FROM sqs_main QUEUE 'rate_sqs_dlq_src_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 500ms BURST 1 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      """
    And SQS queue "rate_sqs_dlq_src_{{test_id}}" eventually holds no messages
    And SQS queue "rate_sqs_dlq_{{test_id}}" eventually holds no messages
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @sqs_pause_return
  Scenario Outline: An SQS FIFO queue preserves message-group order across rate-limit pauses
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_sqs_fifo_{{test_id}}.fifo" exists with a visibility timeout of "600s"
    When SQS FIFO messages are published to queue "rate_sqs_fifo_{{test_id}}.fifo" in group "orders-a"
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
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR limited
        FROM sqs_main QUEUE 'rate_sqs_fifo_{{test_id}}.fifo'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives payloads in order
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      "seq":5
      "seq":6
      """
    And SQS queue "rate_sqs_fifo_{{test_id}}.fifo" eventually holds no messages
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @sqs_pause_return
  Scenario Outline: STOP during an SQS rate-limit pause leaves returned messages visible and START delivers the rest once
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_sqs_stop_pause_{{test_id}}" exists with a visibility timeout of "600s"
    When SQS messages are published to queue "rate_sqs_stop_pause_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR limited
        FROM sqs_main QUEUE 'rate_sqs_stop_pause_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":
      "seq":
      """
    And SQS queue "rate_sqs_stop_pause_{{test_id}}" eventually has 2 visible messages and 0 messages in flight
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    When these Plexus commands are executed
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And SQS queue "rate_sqs_stop_pause_{{test_id}}" eventually has 2 visible messages and 0 messages in flight
    When these Plexus commands are executed
      """
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":
      "seq":
      """
    And SQS queue "rate_sqs_stop_pause_{{test_id}}" eventually holds no messages
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @sqs_pause_return
  Scenario Outline: ALTER SET RATE LIMIT and a planned move during an SQS pause end the wait at once and deliver the returned messages once
    Given SQS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And SQS queue "rate_sqs_pause_interrupt_{{test_id}}" exists with a visibility timeout of "600s"
    When SQS messages are published to queue "rate_sqs_pause_interrupt_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        endpoint = '{{sqs_endpoint}}',
        region = 'us-east-1',
        access_key_id = 'scenario-key',
        secret_access_key = 'scenario-secret'
      };
      CREATE SQS QUEUE INGESTOR limited
        FROM sqs_main QUEUE 'rate_sqs_pause_interrupt_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":
      "seq":
      """
    And SQS queue "rate_sqs_pause_interrupt_{{test_id}}" eventually has 2 visible messages and 0 messages in flight
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    Then <prepare_target>
    When these Plexus commands are executed
      """
      <operation>
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":
      "seq":
      """
    And SQS queue "rate_sqs_pause_interrupt_{{test_id}}" eventually holds no messages
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | prepare_target                                                                       | operation                                                                   |
      | 1            | the last command output owner is saved as placeholder "target_node"                  | ALTER SQS QUEUE INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | the last command output owner is saved as placeholder "target_node"                  | ALTER SQS QUEUE INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | a node other than placeholder "ingestor_owner" is saved as placeholder "target_node" | RELOCATE INGESTOR limited ONTO NODE {{target_node}} IGNORE PREFERENCES;     |

  @pulsar_pause_return
  Scenario Outline: A Pulsar ACK PARALLEL ingestor with counting PAUSE reads full mode batches, returns the excess and delivers every message once
    Given Pulsar is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Pulsar messages are rapidly published to topic "rate_pulsar_count_return_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      {"seq":5}
      {"seq":6}
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_main CONFIG {
        addr = '{{pulsar_addr}}', max_message_size = 1048576
      };
      CREATE PULSAR TOPIC INGESTOR limited
        FROM pulsar_main TOPIC 'rate_pulsar_count_return_{{test_id}}'
        SUBSCRIPTION 'rate_pulsar_count_return_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE <subscription_type>
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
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
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 2 PER 1s BURST 2 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 7
      """
      domain="{{domain}}"
      ingestor="limited"
      connector="PULSAR"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"
    And within "30s" Pulsar subscription "rate_pulsar_count_return_{{test_id}}" of topic "rate_pulsar_count_return_{{test_id}}" holds 0 unacknowledged messages

    Examples:
      | cluster_size | subscription_type |
      | 1            | FAILOVER          |
      | 3            | FAILOVER          |
      | 1            | EXCLUSIVE         |
      | 3            | EXCLUSIVE         |
      | 1            | SHARED            |
      | 3            | SHARED            |
      | 1            | KEY_SHARED        |
      | 3            | KEY_SHARED        |

  @pulsar_pause_return
  Scenario Outline: A Pulsar ingestor honors a measured bytes PAUSE clause across delivery modes without losing or throttling messages
    Given Pulsar is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Pulsar messages are rapidly published to topic "rate_pulsar_bytes_pause_{{test_id}}"
      """
      {"seq":1,"pad":"aaaaaaaaaaaaaaaaaaaa"}
      {"seq":2,"pad":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
      {"seq":3,"pad":"cccccccccc"}
      {"seq":4,"pad":"dddddddddddddddddddddddddddddddddddddddd"}
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, pad STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, pad string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_main CONFIG {
        addr = '{{pulsar_addr}}', max_message_size = 1048576
      };
      CREATE PULSAR TOPIC INGESTOR limited
        FROM pulsar_main TOPIC 'rate_pulsar_bytes_pause_{{test_id}}'
        SUBSCRIPTION 'rate_pulsar_bytes_pause_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE <subscription_type>
        MODE <mode>
        RATE LIMIT 60 OF payload.bytes PER 1s BURST 90 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      """
    And arrival 4 came no sooner than "1500ms" after the recorded rate limit start
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 60 OF payload.bytes PER 1s BURST 90 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"
    And within "30s" Pulsar subscription "rate_pulsar_bytes_pause_{{test_id}}" of topic "rate_pulsar_bytes_pause_{{test_id}}" holds 0 unacknowledged messages

    Examples:
      | cluster_size | subscription_type | mode                                                                                     |
      | 1            | FAILOVER          | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 3            | FAILOVER          | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 1            | EXCLUSIVE         | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 3            | EXCLUSIVE         | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 1            | FAILOVER          | NO ACK                                                                                   |
      | 3            | FAILOVER          | NO ACK                                                                                   |

  @pulsar_pause_return
  Scenario Outline: STOP during a Pulsar rate-limit pause keeps unaccepted messages on the subscription and START delivers the rest once
    Given Pulsar is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Pulsar messages are rapidly published to topic "rate_pulsar_stop_pause_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_main CONFIG {
        addr = '{{pulsar_addr}}', max_message_size = 1048576
      };
      CREATE PULSAR TOPIC INGESTOR limited
        FROM pulsar_main TOPIC 'rate_pulsar_stop_pause_{{test_id}}'
        SUBSCRIPTION 'rate_pulsar_stop_pause_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE <subscription_type>
        MODE <mode>
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    When these Plexus commands are executed
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    When these Plexus commands are executed
      """
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":3
      "seq":4
      """
    And the relay subscription does not receive a payload within "1s"
    And within "30s" Pulsar subscription "rate_pulsar_stop_pause_{{test_id}}" of topic "rate_pulsar_stop_pause_{{test_id}}" holds 0 unacknowledged messages

    Examples:
      | cluster_size | subscription_type | mode                                                                                     |
      | 1            | FAILOVER          | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 3            | FAILOVER          | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 1            | EXCLUSIVE         | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |
      | 1            | FAILOVER          | NO ACK                                                                                   |

  @pulsar_pause_return
  Scenario Outline: ALTER SET RATE LIMIT and a planned move during a Pulsar pause end the wait at once and deliver the returned messages once
    Given Pulsar is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Pulsar messages are rapidly published to topic "rate_pulsar_pause_interrupt_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_main CONFIG {
        addr = '{{pulsar_addr}}', max_message_size = 1048576
      };
      CREATE PULSAR TOPIC INGESTOR limited
        FROM pulsar_main TOPIC 'rate_pulsar_pause_interrupt_{{test_id}}'
        SUBSCRIPTION 'rate_pulsar_pause_interrupt_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE <subscription_type>
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    Then <prepare_target>
    When these Plexus commands are executed
      """
      <operation>
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":3
      "seq":4
      """
    And the relay subscription does not receive a payload within "1s"
    And within "30s" Pulsar subscription "rate_pulsar_pause_interrupt_{{test_id}}" of topic "rate_pulsar_pause_interrupt_{{test_id}}" holds 0 unacknowledged messages

    Examples:
      | cluster_size | subscription_type | prepare_target                                                                       | operation                                                                      |
      | 1            | FAILOVER          | the last command output owner is saved as placeholder "target_node"                  | ALTER PULSAR TOPIC INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | FAILOVER          | the last command output owner is saved as placeholder "target_node"                  | ALTER PULSAR TOPIC INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | EXCLUSIVE         | a node other than placeholder "ingestor_owner" is saved as placeholder "target_node" | RELOCATE INGESTOR limited ONTO NODE {{target_node}} IGNORE PREFERENCES;        |
      | 3            | FAILOVER          | a node other than placeholder "ingestor_owner" is saved as placeholder "target_node" | RELOCATE INGESTOR limited ONTO NODE {{target_node}} IGNORE PREFERENCES;        |

  @pulsar_pause_return
  Scenario Outline: Two clauses on one Pulsar ingestor let the first refusing clause decide between PAUSE and SKIP
    Given Pulsar is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Pulsar messages are rapidly published to topic "rate_pulsar_order_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_main CONFIG {
        addr = '{{pulsar_addr}}', max_message_size = 1048576
      };
      CREATE PULSAR TOPIC INGESTOR ordered_limit
        FROM pulsar_main TOPIC 'rate_pulsar_order_{{test_id}}'
        SUBSCRIPTION 'rate_pulsar_order_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE FAILOVER
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        <clauses>
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      """
    And within "30s" DESCRIBE INGESTOR "ordered_limit" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: <expected_throttled>
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually <paused_check>
      """
      domain="{{domain}}"
      ingestor="ordered_limit"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually <returned_check>
      """
      domain="{{domain}}"
      ingestor="ordered_limit"
      """

    Examples:
      | cluster_size | clauses                                                                              | expected_throttled | paused_check       | returned_check     |
      | 1            | RATE LIMIT 1 PER 1h BURST 1 PAUSE RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP | 0                  | reaches at least 1 | reaches at least 1 |
      | 3            | RATE LIMIT 1 PER 1h BURST 1 PAUSE RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP | 0                  | reaches at least 1 | reaches at least 1 |
      | 1            | RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP RATE LIMIT 1 PER 1h BURST 2 PAUSE | 2                  | equals 0           | equals 0           |
      | 3            | RATE LIMIT 1 OF payload.bytes PER 1h BURST 10 SKIP RATE LIMIT 1 PER 1h BURST 2 PAUSE | 2                  | equals 0           | equals 0           |

  @nats_pause_return
  Scenario Outline: A NATS STREAM ACK PARALLEL ingestor with counting PAUSE reads full mode batches, returns the excess and delivers every message once
    Given NATS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "rate_nats_count_{{test_id}}" exists for subject "rate_nats_count_{{test_id}}.events"
    And NATS JetStream durable pull consumer "reader_{{test_id}}" exists on stream "rate_nats_count_{{test_id}}"
    And NATS JetStream message is published to subject "rate_nats_count_{{test_id}}.events"
      """
      {"seq":1}
      """
    And NATS JetStream message is published to subject "rate_nats_count_{{test_id}}.events"
      """
      {"seq":2}
      """
    And NATS JetStream message is published to subject "rate_nats_count_{{test_id}}.events"
      """
      {"seq":3}
      """
    And NATS JetStream message is published to subject "rate_nats_count_{{test_id}}.events"
      """
      {"seq":4}
      """
    And NATS JetStream message is published to subject "rate_nats_count_{{test_id}}.events"
      """
      {"seq":5}
      """
    And NATS JetStream message is published to subject "rate_nats_count_{{test_id}}.events"
      """
      {"seq":6}
      """
    When the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 }
        INGESTOR { max_pull_bytes = 65536 };
      CREATE NATS STREAM INGESTOR limited
        FROM nats_main STREAM 'rate_nats_count_{{test_id}}' CONSUMER 'reader_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1}
      "seq":2}
      "seq":3}
      "seq":4}
      "seq":5}
      "seq":6}
      """
    And arrival 3 came no sooner than "500ms" after the recorded rate limit start
    And arrival 6 came no sooner than "2s" after the recorded rate limit start
    And within "30s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_nats_count_{{test_id}}" acknowledges through stream sequence 6 with nothing pending
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 2 PER 1s BURST 2 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 7
      """
      domain="{{domain}}"
      ingestor="limited"
      connector="NATS"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @nats_pause_return
  Scenario Outline: A NATS STREAM ingestor honors a measured bytes PAUSE clause without losing or throttling messages
    Given NATS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "rate_nats_bytes_{{test_id}}" exists for subject "rate_nats_bytes_{{test_id}}.events"
    And NATS JetStream durable pull consumer "reader_{{test_id}}" exists on stream "rate_nats_bytes_{{test_id}}"
    And NATS JetStream message is published to subject "rate_nats_bytes_{{test_id}}.events"
      """
      {"seq":1,"pad":"aaaaaaaaaaaaaaaaaaaa"}
      """
    And NATS JetStream message is published to subject "rate_nats_bytes_{{test_id}}.events"
      """
      {"seq":2,"pad":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
      """
    And NATS JetStream message is published to subject "rate_nats_bytes_{{test_id}}.events"
      """
      {"seq":3,"pad":"cccccccccc"}
      """
    And NATS JetStream message is published to subject "rate_nats_bytes_{{test_id}}.events"
      """
      {"seq":4,"pad":"dddddddddddddddddddddddddddddddddddddddd"}
      """
    When the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, pad STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, pad string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 }
        INGESTOR { max_pull_bytes = 65536 };
      CREATE NATS STREAM INGESTOR limited
        FROM nats_main STREAM 'rate_nats_bytes_{{test_id}}' CONSUMER 'reader_{{test_id}}'
        MODE <mode>
        RATE LIMIT 60 OF payload.bytes PER 1s BURST 90 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1}
      "seq":2}
      "seq":3}
      "seq":4}
      """
    And arrival 4 came no sooner than "1500ms" after the recorded rate limit start
    And within "30s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_nats_bytes_{{test_id}}" acknowledges through stream sequence 4 with nothing pending
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 60 OF payload.bytes PER 1s BURST 90 PAUSE
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | mode                                                                                     |
      | 1            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 1            | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |

  @nats_pause_return
  Scenario Outline: During a NATS STREAM rate-limit pause the server holds no waiting pull and only deliveries still in the graph
    Given NATS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "rate_nats_pending_{{test_id}}" exists for subject "rate_nats_pending_{{test_id}}.events"
    And NATS JetStream durable pull consumer "reader_{{test_id}}" exists on stream "rate_nats_pending_{{test_id}}"
    And NATS JetStream message is published to subject "rate_nats_pending_{{test_id}}.events"
      """
      {"seq":1}
      """
    And NATS JetStream message is published to subject "rate_nats_pending_{{test_id}}.events"
      """
      {"seq":2}
      """
    And NATS JetStream message is published to subject "rate_nats_pending_{{test_id}}.events"
      """
      {"seq":3}
      """
    And NATS JetStream message is published to subject "rate_nats_pending_{{test_id}}.events"
      """
      {"seq":4}
      """
    And NATS JetStream message is published to subject "rate_nats_pending_{{test_id}}.events"
      """
      {"seq":5}
      """
    And NATS JetStream message is published to subject "rate_nats_pending_{{test_id}}.events"
      """
      {"seq":6}
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 }
        INGESTOR { max_pull_bytes = 65536 };
      CREATE NATS STREAM INGESTOR limited
        FROM nats_main STREAM 'rate_nats_pending_{{test_id}}' CONSUMER 'reader_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1}
      "seq":2}
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And within "15s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_nats_pending_{{test_id}}" acknowledges through stream sequence 2 with 0 undelivered, 4 awaiting acknowledgement, and no waiting pull request
    When NATS JetStream message is published to subject "rate_nats_pending_{{test_id}}.events"
      """
      {"seq":7}
      """
    Then within "15s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_nats_pending_{{test_id}}" acknowledges through stream sequence 2 with 1 undelivered, 4 awaiting acknowledgement, and no waiting pull request
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @nats_pause_return
  Scenario Outline: A NATS STREAM ACK SEQUENTIAL ingestor with MaxDeliver delivers every message through pauses without hitting the bound
    Given NATS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "rate_nats_max_deliver_{{test_id}}" exists for subject "rate_nats_max_deliver_{{test_id}}.events"
    And NATS JetStream durable pull consumer "reader_{{test_id}}" exists on stream "rate_nats_max_deliver_{{test_id}}" with a delivery limit of 3
    And NATS JetStream message is published to subject "rate_nats_max_deliver_{{test_id}}.events"
      """
      {"seq":1}
      """
    And NATS JetStream message is published to subject "rate_nats_max_deliver_{{test_id}}.events"
      """
      {"seq":2}
      """
    And NATS JetStream message is published to subject "rate_nats_max_deliver_{{test_id}}.events"
      """
      {"seq":3}
      """
    And NATS JetStream message is published to subject "rate_nats_max_deliver_{{test_id}}.events"
      """
      {"seq":4}
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 }
        INGESTOR { max_pull_bytes = 65536 };
      CREATE NATS STREAM INGESTOR limited
        FROM nats_main STREAM 'rate_nats_max_deliver_{{test_id}}' CONSUMER 'reader_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1}
      "seq":2}
      "seq":3}
      "seq":4}
      """
    And within "30s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_nats_max_deliver_{{test_id}}" acknowledges through stream sequence 4 with nothing pending
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @nats_pause_return
  Scenario Outline: STOP, ALTER SET RATE LIMIT, and a planned move during a NATS STREAM pause deliver every returned message once
    Given NATS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "rate_nats_interrupt_{{test_id}}" exists for subject "rate_nats_interrupt_{{test_id}}.events"
    And NATS JetStream durable pull consumer "reader_{{test_id}}" exists on stream "rate_nats_interrupt_{{test_id}}"
    And NATS JetStream message is published to subject "rate_nats_interrupt_{{test_id}}.events"
      """
      {"seq":1}
      """
    And NATS JetStream message is published to subject "rate_nats_interrupt_{{test_id}}.events"
      """
      {"seq":2}
      """
    And NATS JetStream message is published to subject "rate_nats_interrupt_{{test_id}}.events"
      """
      {"seq":3}
      """
    And NATS JetStream message is published to subject "rate_nats_interrupt_{{test_id}}.events"
      """
      {"seq":4}
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { addr = '{{nats_addr}}', max_message_size = 1048576 }
        INGESTOR { max_pull_bytes = 65536 };
      CREATE NATS STREAM INGESTOR limited
        FROM nats_main STREAM 'rate_nats_interrupt_{{test_id}}' CONSUMER 'reader_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1}
      "seq":2}
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And within "15s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_nats_interrupt_{{test_id}}" acknowledges through stream sequence 2 with 0 undelivered, 2 awaiting acknowledgement, and no waiting pull request
    Then <prepare_target>
    When these Plexus commands are executed
      """
      <operation>
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":3}
      "seq":4}
      """
    And within "30s" NATS JetStream consumer "reader_{{test_id}}" of stream "rate_nats_interrupt_{{test_id}}" acknowledges through stream sequence 4 with nothing pending
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | prepare_target                                                                       | operation                                                                     |
      | 1            | the last command output owner is saved as placeholder "target_node"                  | STOP; START;                                                                  |
      | 3            | the last command output owner is saved as placeholder "target_node"                  | STOP; START;                                                                  |
      | 1            | the last command output owner is saved as placeholder "target_node"                  | ALTER NATS STREAM INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | the last command output owner is saved as placeholder "target_node"                  | ALTER NATS STREAM INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | a node other than placeholder "ingestor_owner" is saved as placeholder "target_node" | RELOCATE INGESTOR limited ONTO NODE {{target_node}} IGNORE PREFERENCES;       |

  @rabbitmq_pause_return
  Scenario Outline: A RabbitMQ ACK PARALLEL ingestor with counting PAUSE reads full mode batches, returns the excess and delivers every message once
    Given RabbitMQ is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_rabbit_count_{{test_id}}" exists
    When RabbitMQ messages are published to queue "rate_rabbit_count_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4},{"seq":5},{"seq":6}]
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA delivered_event (seq I64, redelivered BOOL OPTIONAL);
      CREATE RELAY events SCHEMA delivered_event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR limited
        FROM rabbit_main QUEUE 'rate_rabbit_count_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 1s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL SET redelivered = metadata.redelivered UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1 | "redelivered":false
      "seq":2 | "redelivered":false
      "seq":3 | "redelivered":true
      "seq":4 | "redelivered":true
      "seq":5 | "redelivered":true
      "seq":6 | "redelivered":true
      """
    And arrival 3 came no sooner than "500ms" after the recorded rate limit start
    And arrival 6 came no sooner than "2s" after the recorded rate limit start
    And RabbitMQ queue "rate_rabbit_count_{{test_id}}" eventually has 0 ready and 0 unacknowledged deliveries
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 2 PER 1s BURST 2 PAUSE
      """
    And the last command output contains
      """
      nervix_ingestor_rate_limit_returned_total:
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 7
      """
      domain="{{domain}}"
      ingestor="limited"
      connector="RABBITMQ"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @rabbitmq_pause_return
  Scenario Outline: A RabbitMQ ingestor honors a measured bytes PAUSE clause without losing or throttling messages
    Given RabbitMQ is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_rabbit_bytes_{{test_id}}" exists
    When RabbitMQ messages are published to queue "rate_rabbit_bytes_{{test_id}}"
      """
      [{"seq":1,"pad":"aaaaaaaaaaaaaaaaaaaa"},{"seq":2,"pad":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},{"seq":3,"pad":"cccccccccc"},{"seq":4,"pad":"dddddddddddddddddddddddddddddddddddddddd"}]
      """
    And the rate limit start is recorded
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, pad STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, pad string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR limited
        FROM rabbit_main QUEUE 'rate_rabbit_bytes_{{test_id}}'
        MODE <mode>
        RATE LIMIT 60 OF payload.bytes PER 1s BURST 90 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      """
    And arrival 4 came no sooner than "1500ms" after the recorded rate limit start
    And RabbitMQ queue "rate_rabbit_bytes_{{test_id}}" eventually has 0 ready and 0 unacknowledged deliveries
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output contains
      """
      rate limit: 60 OF payload.bytes PER 1s BURST 90 PAUSE
      """
    And the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_returned_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_throttled_total" with labels eventually equals 0
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | mode                                                                                     |
      | 1            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s                         |
      | 1            | ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s |

  @rabbitmq_pause_return
  Scenario Outline: During a RabbitMQ rate-limit pause the queue holds only deliveries still in the graph as unacknowledged and the returned ones as ready
    Given RabbitMQ is running
    And MQTT is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_rabbit_pending_{{test_id}}" exists
    And MQTT topic "rate_rabbit_pending_out_{{test_id}}" is observed
    When RabbitMQ messages are published to queue "rate_rabbit_pending_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4},{"seq":5},{"seq":6}]
      """
    And emitter "mqtt_forward" enters stall mode
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE MQTT CLIENT mqtt_out CONFIG {
        addr = '{{mqtt_addr}}',
        client_id = 'rabbit-rate-pending-{{test_id}}'
      };
      CREATE RABBITMQ QUEUE INGESTOR limited
        FROM rabbit_main QUEUE 'rate_rabbit_pending_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC EMITTER mqtt_forward FROM events
        TO mqtt_out TOPIC 'rate_rabbit_pending_out_{{test_id}}'
        QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    And RabbitMQ queue "rate_rabbit_pending_{{test_id}}" eventually has 0 consumers
    And RabbitMQ queue "rate_rabbit_pending_{{test_id}}" eventually has 4 ready and 2 unacknowledged deliveries
    When emitter "mqtt_forward" leaves stall mode
    Then within "30s" the observed broker receives payloads
      """
      {"seq":1}
      {"seq":2}
      """
    And RabbitMQ queue "rate_rabbit_pending_{{test_id}}" eventually has 4 ready and 0 unacknowledged deliveries
    And RabbitMQ queue "rate_rabbit_pending_{{test_id}}" eventually has 0 consumers
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @rabbitmq_pause_return
  Scenario Outline: STOP, ALTER SET RATE LIMIT, and a planned move during a RabbitMQ pause deliver every returned message once
    Given RabbitMQ is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "rate_rabbit_interrupt_{{test_id}}" exists
    When RabbitMQ messages are published to queue "rate_rabbit_interrupt_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{rabbitmq_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR limited
        FROM rabbit_main QUEUE 'rate_rabbit_interrupt_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And RabbitMQ queue "rate_rabbit_interrupt_{{test_id}}" eventually has 0 consumers
    And RabbitMQ queue "rate_rabbit_interrupt_{{test_id}}" eventually has 2 ready and 0 unacknowledged deliveries
    Then <prepare_target>
    When these Plexus commands are executed
      """
      <operation>
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":3
      "seq":4
      """
    And RabbitMQ queue "rate_rabbit_interrupt_{{test_id}}" eventually has 0 ready and 0 unacknowledged deliveries
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | prepare_target                                                                       | operation                                                                        |
      | 1            | the last command output owner is saved as placeholder "target_node"                  | STOP; START;                                                                     |
      | 3            | the last command output owner is saved as placeholder "target_node"                  | STOP; START;                                                                     |
      | 1            | the last command output owner is saved as placeholder "target_node"                  | ALTER RABBITMQ QUEUE INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | the last command output owner is saved as placeholder "target_node"                  | ALTER RABBITMQ QUEUE INGESTOR limited SET RATE LIMIT 100 PER 1s BURST 100 PAUSE; |
      | 3            | a node other than placeholder "ingestor_owner" is saved as placeholder "target_node" | RELOCATE INGESTOR limited ONTO NODE {{target_node}} IGNORE PREFERENCES;          |

  @rabbitmq_pause_return
  Scenario Outline: A RabbitMQ ingestor reconnects and delivers returned messages after a broker restart during a pause
    Given a scenario-owned RabbitMQ broker is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And durable RabbitMQ queue "rate_rabbit_restart_{{test_id}}" exists
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When persistent RabbitMQ messages are published to queue "rate_rabbit_restart_{{test_id}}"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4}]
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = '{{envelope_broker_addr}}' }
        INGESTOR { max_message_size = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR limited
        FROM rabbit_main QUEUE 'rate_rabbit_restart_{{test_id}}'
        MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 200ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 2 PER 40s BURST 2 PAUSE
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR limited;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_rate_limit_paused_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="limited"
      """
    And RabbitMQ envelope queue "rate_rabbit_restart_{{test_id}}" holds 2 ready messages
    When the scenario-owned RabbitMQ application is stopped
    And the scenario-owned RabbitMQ application is started again
    Then within "60s" the relay subscription receives one payload for each fragment set and records their arrivals
      """
      "seq":3
      "seq":4
      """
    And RabbitMQ envelope queue "rate_rabbit_restart_{{test_id}}" holds 0 ready messages
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Pulsar ingestor with SKIP acknowledges skipped messages and empties the subscription
    Given Pulsar is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Pulsar messages are rapidly published to topic "rate_pulsar_skip_{{test_id}}"
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      {"seq":5}
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_main CONFIG {
        addr = '{{pulsar_addr}}', max_message_size = 1048576
      };
      CREATE PULSAR TOPIC INGESTOR skipped_pulsar
        FROM pulsar_main TOPIC 'rate_pulsar_skip_{{test_id}}'
        SUBSCRIPTION 'rate_pulsar_skip_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE FAILOVER
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1 PER 1h BURST 2 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "skipped_pulsar" on the leader node contains
      """
      rate limit: 1 PER 1h BURST 2 SKIP
      """
    And within "30s" DESCRIBE INGESTOR "skipped_pulsar" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 3
      """
    And within "30s" Pulsar subscription "rate_pulsar_skip_{{test_id}}" of topic "rate_pulsar_skip_{{test_id}}" holds 0 unacknowledged messages
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      "seq":2
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Redis PubSub with SKIP drops excess messages and counts them as throttled
    Given Redis is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 4 CONFIG {
        addr = '{{redis_addr}}',
        max_message_size = '1048576',
        idle_timeout_ms = '30000'
      };
      CREATE REDIS PUBSUB INGESTOR limited_redis
        FROM redis_main CHANNEL 'rate_redis_skip_{{test_id}}' MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE DROP DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then Redis channel "rate_redis_skip_{{test_id}}" eventually has 1 subscribers
    When Redis message is published to channel "rate_redis_skip_{{test_id}}"
      """
      {"seq":1}
      """
    And Redis message is published to channel "rate_redis_skip_{{test_id}}"
      """
      {"seq":2}
      """
    And Redis message is published to channel "rate_redis_skip_{{test_id}}"
      """
      {"seq":3}
      """
    Then within "30s" DESCRIBE INGESTOR "limited_redis" on the leader node contains
      """
      rate limit: 1 PER 1h BURST 1 SKIP
      """
    And within "30s" DESCRIBE INGESTOR "limited_redis" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 2
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: WebSockets connection with SKIP drops excess frames and counts them as throttled
    Given a WebSocket declaration peer verifies upgrade headers and sends text and binary frames
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { endpoint = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR limited_ws
        FROM ws_main HEADERS { 'authorization' = 'Bearer fixture' }
        MODE NO ACK
        RATE LIMIT 1 PER 1h BURST 1 SKIP
        ON QUIESCE DROP DECODE USING event_codec
        ON THROTTLED ERROR DROP
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observations TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "limited_ws" on the leader node contains
      """
      ready: true
      """
    When the WebSocket lifecycle peer sends its payload
    Then within "30s" DESCRIBE INGESTOR "limited_ws" on the leader node contains
      """
      rate limit: 1 PER 1h BURST 1 SKIP
      """
    And within "30s" DESCRIBE INGESTOR "limited_ws" on the leader node contains
      """
      nervix_ingestor_rate_limit_throttled_total: 1
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "user_id":42
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
