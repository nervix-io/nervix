Feature: MQTT emission
  Scenario Outline: MQTT TOPIC emitter publishes JSON payloads from a relay
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "notifications_out_{{test_id}}" is observed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingress-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-emitter-{{test_id}}'
        };
        CREATE MQTT TOPIC EMITTER mqtt_notifications_out FROM notifications TO mqtt_main TOPIC 'notifications_out_{{test_id}}' QOS 1 MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        START;
      """
    And emitter "mqtt_notifications_out" enters stall mode
    And MQTT message is published to topic "notifications_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "5s" DESCRIBE EMITTER "mqtt_notifications_out" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "mqtt_notifications_out" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # An attached emitter holds its input's offset until a record completes, and the quality of service
  # says where it completes. The paused endpoint carries nothing either way, so a QOS 0 record
  # completes once the client takes it, while a QOS 1 or 2 record waits for the broker's answer.
  @mqtt_emitter_boundary
  Scenario Outline: An attached MQTT <qos> emitter completes a record at <boundary>
    Given Kafka is running
    And MQTT is running
    And a stallable MQTT endpoint is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "mqtt_boundary_in_{{test_id}}" exists with 1 partitions
    And MQTT topic "mqtt_boundary_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE SCHEMA emitter_error (
        error_code STRING,
        source_user_id I64
      );
      CREATE SCHEMA user_id_branch ( user_id I64 );
      CREATE PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
      CREATE RELAY emitter_errors SCHEMA emitter_error PARAMETRIZED BY by_kafka_notifications;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'mqtt_boundary_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'mqtt_boundary_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_kafka_notifications
          SET user_id = message.user_id
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE MQTT CLIENT mqtt_sink CONFIG {
        'addr' = '{{mqtt_stallable_addr}}',
        'client_id' = 'nervix-mqtt-boundary-{{test_id}}'
      };
      CREATE MQTT TOPIC EMITTER mqtt_boundary FROM notifications
        ATTACHED
        TO mqtt_sink TOPIC 'mqtt_boundary_out_{{test_id}}'
          <qos> MODE <mode>
          ENCODE USING notification_codec
        INHERIT ALL
        <batch>
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO emitter_errors
          SET error_code = error.class,
              source_user_id = input.user_id
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION emitter_errors_subscription TO emitter_errors;
      START;
      """
    Then Kafka consumer group "mqtt_boundary_group_{{test_id}}" eventually has 1 consumers
    When the stallable endpoint "mqtt" is paused
    And Kafka message is published to topic "mqtt_boundary_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "<while_paused>" Kafka consumer group "mqtt_boundary_group_{{test_id}}" next offset for topic "mqtt_boundary_in_{{test_id}}" partition 0 is "<offset_while_paused>"
    And the relay subscription does not receive a payload within "500ms"
    When the stallable endpoint "mqtt" is resumed
    Then the observed broker receives a payload
      """
      <payload>
      """
    And within "5s" Kafka consumer group "mqtt_boundary_group_{{test_id}}" next offset for topic "mqtt_boundary_in_{{test_id}}" partition 0 is "at least 1"

    # A batch payload is one PUBLISH packet, so its answer is the completion point.
    Examples:
      | cluster_size | qos   | mode                                                                      | boundary            | while_paused | offset_while_paused | batch                              | payload          |
      | 1            | QOS 0 | NO ACK RETRY POLICY BACKOFF 100ms MAX 200ms                               | client accept       | 30s          | at least 1          |                                    | {"user_id":42}   |
      | 3            | QOS 0 | NO ACK RETRY POLICY BACKOFF 100ms MAX 200ms                               | client accept       | 30s          | at least 1          |                                    | {"user_id":42}   |
      | 1            | QOS 1 | ACK SEQUENTIAL ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms     | PUBACK              | 2s           | below 1             |                                    | {"user_id":42}   |
      | 3            | QOS 1 | ACK SEQUENTIAL ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms     | PUBACK              | 2s           | below 1             |                                    | {"user_id":42}   |
      | 1            | QOS 1 | ACK SEQUENTIAL ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms     | PUBACK              | 2s           | below 1             | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"user_id":42}] |
      | 3            | QOS 1 | ACK SEQUENTIAL ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms     | PUBACK              | 2s           | below 1             | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"user_id":42}] |
      | 1            | QOS 2 | ACK PARALLEL MAX 2 ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms | the broker's answer | 2s           | below 1             |                                    | {"user_id":42}   |
      | 3            | QOS 2 | ACK PARALLEL MAX 2 ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms | the broker's answer | 2s           | below 1             |                                    | {"user_id":42}   |

  # The broker delivers a QOS 2 publish and answers PUBREC once it took the publish, and PUBCOMP only
  # for the client's PUBREL. The endpoint drops every PUBREL, so the record is delivered and its
  # exchange never completes: the emitter keeps the offset until a retry's exchange reaches PUBCOMP.
  @mqtt_emitter_pubcomp_boundary @deloxide_stress
  Scenario Outline: An attached MQTT QOS 2 emitter holds the input offset until PUBCOMP
    Given Kafka is running
    And MQTT is running
    And an MQTT endpoint that drops chosen publishes is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "pubcomp_in_{{test_id}}" exists with 1 partitions
    And MQTT topic "pubcomp_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'pubcomp_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'pubcomp_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 120s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE MQTT CLIENT mqtt_sink CONFIG {
        'addr' = '{{mqtt_filtered_addr}}',
        'client_id' = 'nervix-pubcomp-{{test_id}}'
      };
      CREATE MQTT TOPIC EMITTER pubcomp_out FROM notifications
        ATTACHED
        TO mqtt_sink TOPIC 'pubcomp_out_{{test_id}}'
          QOS 2 MODE ACK SEQUENTIAL ACK TIMEOUT 1s
            RETRY POLICY BACKOFF 100ms MAX 200ms
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then Kafka consumer group "pubcomp_group_{{test_id}}" eventually has 1 consumers
    When the MQTT endpoint drops every PUBREL
    And Kafka message is published to topic "pubcomp_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """
    And within "60s" DESCRIBE EMITTER "pubcomp_out" on the leader node contains
      """
      transient error: the broker did not answer within ACK TIMEOUT 1s
      """
    And within "2s" Kafka consumer group "pubcomp_group_{{test_id}}" next offset for topic "pubcomp_in_{{test_id}}" partition 0 is "below 1"
    When the MQTT endpoint forwards every publish
    Then within "60s" Kafka consumer group "pubcomp_group_{{test_id}}" next offset for topic "pubcomp_in_{{test_id}}" partition 0 is "at least 1"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A QoS 2 subscription lets the broker deliver each publish at the quality of service the emitter
  # published it with, so the observed level is the one the statement wrote.
  @mqtt_emitter_pairings
  Scenario Outline: An MQTT <qos> emitter in MODE <mode_name> publishes at that quality of service
    Given MQTT is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "pairing_out_{{test_id}}" is observed at the quality of service it is published with
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-pairing-ingress-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'pairing_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE MQTT CLIENT mqtt_sink CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-pairing-emitter-{{test_id}}'
      };
      CREATE MQTT TOPIC EMITTER pairing_out FROM notifications
        TO mqtt_sink TOPIC 'pairing_out_{{test_id}}'
          <qos> MODE <mode>
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And MQTT message is published to topic "pairing_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """
    And the last observed broker message has headers
      """
      qos=<level>
      """

    Examples:
      | cluster_size | qos   | level | mode_name      | mode                                                                 |
      | 1            | QOS 0 | 0     | NO ACK         | NO ACK RETRY POLICY BACKOFF 250ms MAX 30s                            |
      | 3            | QOS 0 | 0     | NO ACK         | NO ACK RETRY POLICY BACKOFF 250ms MAX 30s                            |
      | 1            | QOS 1 | 1     | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s     |
      | 3            | QOS 1 | 1     | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s     |
      | 1            | QOS 1 | 1     | ACK PARALLEL   | ACK PARALLEL MAX 8 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s |
      | 3            | QOS 1 | 1     | ACK PARALLEL   | ACK PARALLEL MAX 8 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s |
      | 1            | QOS 2 | 2     | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s     |
      | 3            | QOS 2 | 2     | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s     |
      | 1            | QOS 2 | 2     | ACK PARALLEL   | ACK PARALLEL MAX 8 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s |
      | 3            | QOS 2 | 2     | ACK PARALLEL   | ACK PARALLEL MAX 8 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s |

  # One MQTT message carries four records, which the ingest codec splits into one batch, so the
  # emitter hands all four to its client in one publish. The endpoint drops the first record's
  # PUBLISH: the broker confirms the other three and never sees or answers the first. When the
  # first record's answer misses ACK TIMEOUT, the confirmation window settles the answers the
  # broker gave, so the emitter sends again only the first record.
  @mqtt_emitter_confirmation_window
  Scenario Outline: An MQTT <qos> emitter sends again only the record its broker never answered
    Given MQTT is running
    And an MQTT endpoint that drops chosen publishes is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "window_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE JAQ JSON CODEC notification_batch_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-window-ingress-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'window_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_batch_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE MQTT CLIENT mqtt_sink CONFIG {
        'addr' = '{{mqtt_filtered_addr}}',
        'client_id' = 'nervix-window-emitter-{{test_id}}'
      };
      CREATE MQTT TOPIC EMITTER window_out FROM notifications
        TO mqtt_sink TOPIC 'window_out_{{test_id}}'
          <qos> MODE ACK PARALLEL MAX 8 ACK TIMEOUT 10s
            RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And the MQTT endpoint drops every publish carrying
      """
      {"user_id":1}
      """
    And MQTT message is published to topic "window_in_{{test_id}}"
      """
      [{"user_id":1},{"user_id":2},{"user_id":3},{"user_id":4}]
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"user_id":2}
      {"user_id":3}
      {"user_id":4}
      """
    And within "60s" DESCRIBE EMITTER "window_out" on the leader node contains
      """
      transient error: the broker did not answer within ACK TIMEOUT 10s
      """
    When the MQTT endpoint forwards every publish
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"user_id":1}
      """
    And within "60s" DESCRIBE EMITTER "window_out" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | qos   |
      | 1            | QOS 1 |
      | 3            | QOS 1 |
      | 1            | QOS 2 |
      | 3            | QOS 2 |

  # A QOS 0 emitter delivers a record once its client takes it. The endpoint holds the client's
  # CONNECT, so the client still holds the record it took when STOP finishes the emitter: the finish
  # waits for the client to send it, which it can only do once the endpoint resumes.
  @mqtt_finish_at_stop @emitter_finish_at_stop @deloxide_stress
  Scenario Outline: STOP waits for the publish a QOS 0 MQTT TOPIC emitter's client holds
    Given MQTT is running
    And a stallable MQTT endpoint is configured
    And schema change drain timeout is configured as "60s"
    And entity gate deadline is configured as "60s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "held_out_{{test_id}}" is observed
    When the stallable endpoint "mqtt" is paused
    And these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA held_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA held_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC held_codec FROM WIRE SCHEMA held_wire TO SCHEMA held_event;
      CREATE RELAY held_events SCHEMA held_event UNPARAMETRIZED;
      CREATE VHOST edge mqtt-held-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT held_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR held_ingestor
        FROM held_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING held_codec
        TIMESTAMP NOW
        TO held_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE MQTT CLIENT mqtt_held CONFIG {
        'addr' = '{{mqtt_stallable_addr}}',
        'client_id' = 'nervix-cucumber-held-{{test_id}}'
      };
      CREATE MQTT TOPIC EMITTER held_output FROM held_events
        TO mqtt_held TOPIC 'held_out_{{test_id}}'
          QOS 0 MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING held_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to node "node-1" with host "mqtt-held-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    Then within "30s" DESCRIBE EMITTER "held_output" on the leader node contains
      """
      messages_total sent relay=held_events
      """
    And the last command output owner is saved as placeholder "held_owner"
    And within "30s" DESCRIBE EMITTER "held_output" on the leader node contains
      """
      messages_total sent relay=held_events physical_node={{held_owner}} total=1
      """
    When STOP runs while the stallable endpoint "mqtt" resumes after "2s"
    Then STOP completed after the stallable endpoint resumed
    And within "30s" the observed broker receives exactly these payloads
      """
      {"sequence":1}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @mqtt_publish_refusal
  Scenario Outline: An unauthorized MQTT publish is misconfigured and keeps the broker code when it gives up
    Given MQTT is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT client "refused_publisher_{{test_id}}" is denied publishing
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA rejected_event (
        seq I64,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge mqtt-refusal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE MQTT CLIENT mqtt_main CONFIG {
        'addr' = '{{mqtt_addr}}', 'client_id' = 'refused_publisher_{{test_id}}'
      };
      CREATE MQTT TOPIC EMITTER refused FROM events
        TO mqtt_main TOPIC 'refused_{{test_id}}' <qos>
          MODE <mode> RETRY POLICY BACKOFF 50ms MAX 1s GIVE UP AFTER 10s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    # The broker answers every publish of the client as Not authorized, MQTT 5 reason code 135: in
    # the PUBACK of a QOS 1 publish and in the PUBREC of a QOS 2 one.
    And http payload is posted to host "mqtt-refusal-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1}]
      """
    Then within "30s" DESCRIBE EMITTER "refused" on the leader node contains
      """
      misconfigured: MQTT publish failed: v5 pub<answer> returned non-success reason: NotAuthorized
      """
    And within "30s" DESCRIBE EMITTER "refused" on the leader node contains
      """
      reconnect backoff: 1s
      """
    And the last command output owner is saved as placeholder "mqtt_refusal_owner"
    And node "{{mqtt_refusal_owner}}" observability metric "nervix_emitter_publish_attempts_total" with labels eventually reaches at least 2
      """
      emitter="refused"
      connector="MQTT"
      entity="TOPIC"
      operation="publish"
      outcome="misconfigured"
      """
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1 | "error_code":"unavailable" | "operation":"publish" | "external_code":"135"
      """

    Examples:
      | cluster_size | qos   | mode                               | answer |
      | 1            | QOS 1 | ACK SEQUENTIAL ACK TIMEOUT 30s     | ack    |
      | 3            | QOS 1 | ACK SEQUENTIAL ACK TIMEOUT 30s     | ack    |
      | 1            | QOS 2 | ACK PARALLEL MAX 2 ACK TIMEOUT 30s | rec    |
      | 3            | QOS 2 | ACK PARALLEL MAX 2 ACK TIMEOUT 30s | rec    |
