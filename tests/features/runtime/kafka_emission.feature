Feature: Kafka emission
  @kafka_emitter_topic_verification
  Scenario Outline: Kafka emitter lets its broker create a missing topic before delivering a record
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge kafka-missing-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'socket.timeout.ms' = '5000'
      };
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_main TOPIC 'missing_output_{{test_id}}'
          MODE <mode> RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to host "kafka-missing-{{test_id}}.example.com" path "/events"
      """
      {"seq":42}
      """
    Then within "30s" Kafka topic "missing_output_{{test_id}}" exists
    Given Kafka topic "missing_output_{{test_id}}" is observed
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":42}
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node reports "messages_total" "sent" relay "events" totalling "1"

    Examples:
      | cluster_size | mode                           |
      | 1            | NO ACK                         |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s |

  @kafka_emitter_topic_verification
  Scenario Outline: Kafka emitter reports a missing topic when its broker refuses to create it
    Given a scenario-owned Kafka broker with topic auto-creation disabled is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge kafka-no-create-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{owned_kafka_addr}}',
        'socket.timeout.ms' = '2000',
        'allow.auto.create.topics' = 'true'
      };
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_main TOPIC 'missing_output_{{test_id}}'
          MODE <mode> RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: topic 'missing_output_{{test_id}}' does not exist
      """
    And scenario-owned Kafka topic "missing_output_{{test_id}}" does not exist
    When http payload is posted to host "kafka-no-create-{{test_id}}.example.com" path "/events"
      """
      {"seq":42}
      """
    Then within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: topic 'missing_output_{{test_id}}' does not exist
      """
    And scenario-owned Kafka topic "missing_output_{{test_id}}" does not exist

    Examples:
      | cluster_size | mode                           |
      | 1            | NO ACK                         |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s |

  @kafka_emitter_topic_verification
  Scenario Outline: Kafka client setting controls whether an emitter asks its broker to create a topic
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge kafka-config-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'allow.auto.create.topics' = 'false'
      };
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_main TOPIC 'configured_output_{{test_id}}'
          MODE <mode> RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: topic 'configured_output_{{test_id}}' does not exist
      """
    And Kafka topic "configured_output_{{test_id}}" does not exist
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT kafka_main SET CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'allow.auto.create.topics' = 'true'
      };
      """
    And http payload is posted to host "kafka-config-{{test_id}}.example.com" path "/events"
      """
      {"seq":42}
      """
    Then within "30s" Kafka topic "configured_output_{{test_id}}" exists
    Given Kafka topic "configured_output_{{test_id}}" is observed
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":42}
      """

    Examples:
      | cluster_size | mode                           |
      | 1            | NO ACK                         |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s |

  # A topic deleted while an emitter writes to it fails the write that reaches it with the driver's
  # own answer. Before its next attempt the emitter looks the topic up again, as it does before it
  # first publishes, and reports the missing topic by name. The broker creates no topic, so neither
  # the producer nor that lookup brings the deleted one back.
  @kafka_emitter_topic_verification
  Scenario Outline: Kafka emitter reports a topic deleted while it writes to it as missing
    Given a scenario-owned Kafka broker with topic auto-creation disabled is running
    And the scenario-owned Kafka broker has topic "vanishing_{{test_id}}"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge kafka-vanishing-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{owned_kafka_addr}}',
        'socket.timeout.ms' = '2000'
      };
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_main TOPIC 'vanishing_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "kafka-vanishing-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "30s" the scenario-owned Kafka broker has stored these payloads of topic "vanishing_{{test_id}}", each at least once
      """
      {"seq":1}
      """
    When the scenario-owned Kafka broker deletes topic "vanishing_{{test_id}}"
    And http payload is posted to host "kafka-vanishing-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then within "120s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: topic 'vanishing_{{test_id}}' does not exist
      """
    And within "60s" client "observer" receives a runtime error containing "failed to flush KAFKA rows for emitter 'publishing'"
    And scenario-owned Kafka topic "vanishing_{{test_id}}" does not exist

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_client_authentication
  Scenario Outline: Kafka connectors report a refused password and recover when the operator changes just the password
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "authenticated_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "authenticated_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "authenticated_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_sasl_addr}}',
        'security.protocol' = 'sasl_plaintext',
        'sasl.mechanism' = 'PLAIN',
        'sasl.username' = 'scenario',
        'sasl.password' = 'refused-fixture-password',
        'socket.timeout.ms' = '2000'
      };
      CREATE KAFKA TOPIC INGESTOR reading
        FROM kafka_main TOPIC 'authenticated_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'authentication_{{test_id}}' START AT EARLIEST
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_main TOPIC 'authenticated_output_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: Authentication (Local: Authentication failure)
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: access to topic 'authenticated_output_{{test_id}}' was refused
      """
    When Kafka message is published to topic "authenticated_input_{{test_id}}"
      """
      {"seq":42}
      """
    And these Plexus commands fail with "client config key 'delivery.report.only.error' is reserved for Nervix"
      """
      ALTER CLIENT kafka_main SET CONFIG {
        'sasl.password' = 'kafka-fixture-password',
        'client.id' = 'rejected-edit',
        'delivery.report.only.error' = 'true'
      };
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT kafka_main;
      """
    Then the last command output does not contain
      """
      'rejected-edit'
      """
    Then within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: Authentication (Local: Authentication failure)
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT kafka_main SET CONFIG { 'sasl.password' = 'kafka-fixture-password' };
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":42}
      """
    And within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: -
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: -
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT kafka_main;
      """
    Then the last command output contains
      """
      'security.protocol' = 'sasl_plaintext'
      """
    And the last command output does not contain
      """
      kafka-fixture-password
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_producer_queue_backpressure
  Scenario Outline: A confirmed Kafka emitter delivers its whole window once through a smaller producer queue
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "small_queue_{{test_id}}" exists with 1 partitions
    And Kafka topic "small_queue_{{test_id}}" is observed
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA queue_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA queue_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC queue_codec FROM WIRE SCHEMA queue_wire TO SCHEMA queue_event;
      CREATE JAQ JSON CODEC queue_ingest_codec TO SCHEMA queue_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY queue_events SCHEMA queue_event UNPARAMETRIZED;
      CREATE VHOST edge small-queue-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT queue_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR queue_ingestor
        FROM queue_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING queue_ingest_codec
        TO queue_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT small_queue CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      } EMITTER { 'queue.buffering.max.messages' = '2', 'linger.ms' = '200' };
      CREATE KAFKA TOPIC EMITTER queue_output FROM queue_events
        TO small_queue TOPIC 'small_queue_{{test_id}}'
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING queue_codec
        INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to node "node-1" with host "small-queue-{{test_id}}.example.com" path "/events"
      """
      [{"sequence":1},{"sequence":2},{"sequence":3},{"sequence":4},{"sequence":5},{"sequence":6},{"sequence":7},{"sequence":8}]
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"sequence":1}
      {"sequence":2}
      {"sequence":3}
      {"sequence":4}
      {"sequence":5}
      {"sequence":6}
      {"sequence":7}
      {"sequence":8}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @json_columnar_emission
  Scenario Outline: Kafka JSON emission preserves exact bytes for escaped and clean columns
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "columnar_json_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA incoming_event (
        clean STRING,
        escaped STRING,
        secret STRING SENSITIVE,
        note STRING OPTIONAL,
        occurred_at DATETIME,
        blob BYTES
      );
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (
        clean string,
        escaped string,
        secret string,
        note string OPTIONAL,
        occurred_at string,
        blob string
      );
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming_event
        ENCODE occurred_at AS RFC3339, blob AS BASE64;
      CREATE SCHEMA outgoing_event (
        clean STRING,
        escaped STRING,
        note STRING OPTIONAL,
        occurred_at DATETIME,
        blob BYTES
      );
      CREATE WIRE JSON SCHEMA outgoing_wire MODE STRICT (
        clean string,
        escaped string,
        note string OPTIONAL,
        occurred_at string,
        blob string
      );
      CREATE WIRE JSON CODEC outgoing_codec FROM WIRE SCHEMA outgoing_wire TO SCHEMA outgoing_event
        ENCODE occurred_at AS RFC3339, blob AS BASE64;
      CREATE RELAY events SCHEMA incoming_event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING incoming_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER kafka_events FROM events
        TO kafka_main TOPIC 'columnar_json_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING outgoing_codec
        INHERIT ALL EXCEPT secret
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/events"
      """
      {"clean":"plain café","escaped":"quote \" slash \\ newline \n","secret":"hidden","note":null,"occurred_at":"2023-11-14T22:13:20.123456789+00:00","blob":"AP8="}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/events"
      """
      {"clean":"second","escaped":"no escapes","secret":"also hidden","note":"present","occurred_at":"2023-11-14T22:13:20+00:00","blob":""}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"clean":"plain café","escaped":"quote \" slash \\ newline \n","occurred_at":"2023-11-14T22:13:20.123456789+00:00","blob":"AP8="}
      {"clean":"second","escaped":"no escapes","note":"present","occurred_at":"2023-11-14T22:13:20+00:00","blob":""}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka emitter filter-map publishes message fields and headers
    Given Kafka is running
    And MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "notifications_headers_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        amount I64,
        raw STRING,
        active BOOL
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        amount integer,
        raw string,
        active boolean
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA emitted_notification (
        tenant STRING,
        amount I64,
        normalized STRING
      );

      CREATE WIRE JSON SCHEMA emitted_notification_wire MODE STRICT (
        tenant string,
        amount integer,
        normalized string
      );

      CREATE WIRE JSON CODEC emitted_notification_codec
        FROM WIRE SCHEMA emitted_notification_wire
        TO SCHEMA emitted_notification;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;

      CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingress-{{test_id}}'
        };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress
        TOPIC 'notifications_headers_in_{{test_id}}'
        SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_mqtt_notifications
          SET tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;

      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };

      CREATE KAFKA TOPIC EMITTER kafka_notifications
        FROM notifications
        TO kafka_main TOPIC 'notifications_headers_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING emitted_notification_codec
        INHERIT ALL EXCEPT raw, active
        SET amount = amount + 1,
            normalized = lower(input.raw)
        WHERE input.active
        INVOKE write_header(lower("TENANT"), output.tenant),
               write_header(lower("ROUTE"), "primary"),
               write_header(lower("ROUTE"), output.normalized)
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      START;
      """
    And MQTT message is published to topic "notifications_headers_in_{{test_id}}"
      """
      {"tenant":"acme","amount":42,"raw":"FAST-LANE","active":true}
      """
    Then the observed broker receives a payload
      """
      {"tenant":"acme","amount":43,"normalized":"fast-lane"}
      """
    And the last observed broker message has headers
      """
      tenant=acme
      route=primary
      route=fast-lane
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Kafka emitter publishes JSON payloads from a relay
    Given Kafka is running
    And MQTT is running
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
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC EMITTER kafka_notifications FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 2s MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        START;
      """
    And emitter "kafka_notifications" enters stall mode
    And MQTT message is published to topic "notifications_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the observed broker does not receive a payload within "500ms"
    And within "5s" DESCRIBE EMITTER "kafka_notifications" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "kafka_notifications" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @kafka_emitter_ack_boundary
  Scenario Outline: Kafka emitter mode controls when the input offset is committed
    Given Kafka is running
    And a mock Kafka broker serves topic "mode_boundary_out_{{test_id}}"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "mode_boundary_in_{{test_id}}" exists with 1 partitions
    And mock Kafka topic "mode_boundary_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE SCHEMA user_id_branch ( user_id I64 );
      CREATE PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA CLIENT kafka_sink CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'socket.timeout.ms' = '1000'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'mode_boundary_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'mode_boundary_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_kafka_notifications
          SET user_id = message.user_id
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER kafka_mode_boundary FROM notifications
        ATTACHED
        TO kafka_sink TOPIC 'mode_boundary_out_{{test_id}}'
          MODE <publishing_mode>
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then Kafka consumer group "mode_boundary_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "mode_boundary_in_{{test_id}}"
      """
      {"user_id":1}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"user_id":1}
      """
    And within "30s" Kafka consumer group "mode_boundary_group_{{test_id}}" next offset for topic "mode_boundary_in_{{test_id}}" partition 0 is "at least 1"
    When the mock Kafka broker goes down
    And Kafka message is published to topic "mode_boundary_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "3s" Kafka consumer group "mode_boundary_group_{{test_id}}" next offset for topic "mode_boundary_in_{{test_id}}" partition 0 is "<offset_condition>"
    When the mock Kafka broker comes back up
    Then within "30s" Kafka consumer group "mode_boundary_group_{{test_id}}" next offset for topic "mode_boundary_in_{{test_id}}" partition 0 is "at least 2"

    Examples:
      | cluster_size | publishing_mode                                                       | offset_condition |
      | 1            | NO ACK RETRY POLICY BACKOFF 100ms MAX 200ms                           | at least 2       |
      | 3            | NO ACK RETRY POLICY BACKOFF 100ms MAX 200ms                           | at least 2       |
      | 1            | ACK SEQUENTIAL ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms | below 2          |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms | below 2          |

  @detached_confirming_mode
  Scenario Outline: A DETACHED confirming emitter commits upstream while retaining publish retries
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "detached_confirming_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "detached_confirming_out_{{test_id}}" exists with 1 partitions
    And Kafka topic "detached_confirming_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
      FROM kafka_main TOPIC 'detached_confirming_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'detached_confirming_group_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
      ON QUIESCE SUSPEND DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH IMMEDIATE
      ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER kafka_detached_confirming
      FROM notifications
      DETACHED
      TO kafka_main TOPIC 'detached_confirming_out_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 300ms RETRY POLICY BACKOFF 100ms MAX 200ms
        ENCODE USING notification_codec
      INHERIT ALL
      FLUSH IMMEDIATE
      ON GENERAL ERROR LOG;
      START;
      """
    Then Kafka consumer group "detached_confirming_group_{{test_id}}" eventually has 1 consumers
    When emitter "kafka_detached_confirming" enters stall mode
    And Kafka message is published to topic "detached_confirming_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "10s" Kafka consumer group "detached_confirming_group_{{test_id}}" next offset for topic "detached_confirming_in_{{test_id}}" partition 0 is "at least 1"
    And the observed broker does not receive a payload within "500ms"
    And within "5s" DESCRIBE EMITTER "kafka_detached_confirming" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And emitter "kafka_detached_confirming" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_emitter_stale_copy_recovery
  Scenario Outline: A Kafka emitter whose broker refused its records leaves no stale copy, so recovery delivers each record once
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "stale_copy_in_{{test_id}}" exists with 1 partitions
    And a mock Kafka broker serves topic "stale_copy_out_{{test_id}}"
    And the mock Kafka broker refuses every write
    And mock Kafka topic "stale_copy_out_{{test_id}}" is observed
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
      CREATE KAFKA CLIENT kafka_sink CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      } EMITTER { 'queue.buffering.max.messages' = '1' };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
      FROM kafka_ingress TOPIC 'stale_copy_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'stale_copy_group_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
      ON QUIESCE SUSPEND DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH IMMEDIATE
      ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER kafka_stale_copy
      FROM notifications
      DETACHED
      TO kafka_sink TOPIC 'stale_copy_out_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 10s MAX 10s
        ENCODE USING notification_codec
      INHERIT ALL
      FLUSH IMMEDIATE
      ON GENERAL ERROR LOG;
      START;
      """
    Then Kafka consumer group "stale_copy_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "stale_copy_in_{{test_id}}"
      """
      {"user_id":1}
      """
    And Kafka message is published to topic "stale_copy_in_{{test_id}}"
      """
      {"user_id":2}
      """
    # The broker refuses the first record, which fills the producer queue of one record, until the
    # emitter stops waiting for it at ACK TIMEOUT. The emitter then gives up the copy its producer
    # holds before it reports the record unresolved, so no copy is left for the broker's recovery to
    # deliver beside the one the emitter's next attempt sends.
    Then within "60s" DESCRIBE EMITTER "kafka_stale_copy" on the leader node reports a transient error with its next attempt at most "8s" away
    When the mock Kafka broker accepts writes again
    Then within "60s" DESCRIBE EMITTER "kafka_stale_copy" on the leader node contains
      """
      transient error: -
      """
    And within "30s" the observed broker receives exactly these payloads
      """
      {"user_id":1}
      {"user_id":2}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The client sends a refused record again every hundredth of a second, and the broker takes writes
  # again the moment the emitter stops waiting for the record at ACK TIMEOUT. The emitter gives up
  # the copy its producer holds before it reports the record unresolved, so the broker stores only
  # the copy the emitter's next attempt sends.
  @kafka_emitter_given_up_copy @emitter_outcomes
  Scenario Outline: A Kafka record its broker refused until ACK TIMEOUT reaches the broker once when the broker takes writes again at that moment
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a mock Kafka broker serves topic "given_up_{{test_id}}"
    And the mock Kafka broker refuses every write
    And mock Kafka topic "given_up_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge given-up-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_sink CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'retry.backoff.ms' = '10',
        'retry.backoff.max.ms' = '10'
      };
      CREATE KAFKA TOPIC EMITTER given_up FROM events
        TO kafka_sink TOPIC 'given_up_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 2s RETRY POLICY BACKOFF 5s MAX 5s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "given-up-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "60s" DESCRIBE EMITTER "given_up" on the leader node reports a transient error with its next attempt at most "5s" away
    And the last command output owner is saved as placeholder "confirmation_owner"
    And node "{{confirmation_owner}}" observability metric "nervix_emitter_confirmation_timeouts_total" with labels eventually reaches at least 1
      """
      emitter="given_up"
      """
    When the mock Kafka broker accepts writes again
    Then within "60s" DESCRIBE EMITTER "given_up" on the leader node contains
      """
      transient error: -
      """
    And within "30s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A NO ACK emitter delivers a record once its producer takes it, so a record can still be queued in
  # the producer when the domain stops. The client lingers for two minutes, so the producer holds the
  # records the emitter already delivered until STOP finishes the emitter and its producer sends them.
  @emitter_finish_at_stop @deloxide_stress
  Scenario Outline: STOP sends the records a NO ACK Kafka emitter's producer still holds
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "held_out_{{test_id}}" exists with 1 partitions
    And Kafka topic "held_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA held_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA held_event_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC held_event_codec FROM WIRE SCHEMA held_event_wire TO SCHEMA held_event;
      CREATE RELAY held_events SCHEMA held_event UNPARAMETRIZED;
      CREATE VHOST edge held-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT held_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR held_ingestor
        FROM held_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING held_event_codec
        TIMESTAMP NOW
        TO held_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT lingering_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      } EMITTER { 'linger.ms' = '120000' };
      CREATE KAFKA TOPIC EMITTER held_output FROM held_events
        TO lingering_kafka TOPIC 'held_out_{{test_id}}' MODE NO ACK
          RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING held_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to node "node-1" with host "held-stop-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And http payload is posted to node "node-1" with host "held-stop-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    And http payload is posted to node "node-1" with host "held-stop-{{test_id}}.example.com" path "/events"
      """
      {"sequence":3}
      """
    Then within "30s" DESCRIBE EMITTER "held_output" on the leader node contains
      """
      messages_total sent relay=held_events
      """
    And the last command output owner is saved as placeholder "held_owner"
    And within "30s" DESCRIBE EMITTER "held_output" on the leader node contains
      """
      messages_total sent relay=held_events physical_node={{held_owner}} total=3
      """
    # The producer holds the three delivered records for the rest of its two-minute linger.
    And the observed broker does not receive a payload within "2s"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"sequence":1}
      {"sequence":2}
      {"sequence":3}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A finish waits for its producer's last record, and a topic without a leader keeps it waiting for
  # the domain drain timeout. The process gives synchronous connector work one permit, and several
  # emitters wait for their asynchronous finish. Meanwhile
  # another domain on the node delivers what it takes in and the node opens sessions. The records that
  # waited leave as soon as their topic has a leader again. The threads are one process's own, so one
  # server process shows it.
  @emitter_finish_threads
  Scenario: Kafka emitters whose stop waits for their broker hold up nothing else on their node
    Given a mock Kafka broker serves topic "waiting_out_{{test_id}}"
    And the mock Kafka broker supports a temporary leader outage
    And the mock Kafka broker also serves topic "flowing_out_{{test_id}}"
    And mock Kafka topic "flowing_out_{{test_id}}" is observed
    And a nervix-server process is started with these command-line options
      | option                                 | value |
      | --execution-control-cpu-workers        | 1     |
      | --execution-data-cpu-workers           | 1     |
      | --execution-bulk-cpu-workers           | 1     |
      | --execution-data-path-permits          | 1     |
      | --execution-password-permits           | 1     |
      | --execution-connector-blocking-permits | 1     |
      | --domain-drain-timeout                 | 60s   |
    And the server process is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UNPACED DOMAIN {{domain}}_waiting;
      """
    And the server process is configured with these Plexus commands
      """
      CREATE SCHEMA flowing_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA flowing_event_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC flowing_event_codec FROM WIRE SCHEMA flowing_event_wire TO SCHEMA flowing_event;
      CREATE RELAY flowing_events SCHEMA flowing_event UNPARAMETRIZED;
      CREATE VHOST edge flowing-threads-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT flowing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR flowing_ingestor
        FROM flowing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING flowing_event_codec
        TIMESTAMP NOW
        TO flowing_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT flowing_kafka CONFIG { 'bootstrap.servers' = '{{mock_kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER flowing_output FROM flowing_events
        TO flowing_kafka TOPIC 'flowing_out_{{test_id}}' MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING flowing_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "waiting" is connected to the server process
    When client "waiting" selects domain "{{domain}}_waiting"
    And client "waiting" executes these Plexus commands
      """
      CREATE SCHEMA waiting_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA waiting_event_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC waiting_event_codec FROM WIRE SCHEMA waiting_event_wire TO SCHEMA waiting_event;
      CREATE RELAY waiting_events SCHEMA waiting_event UNPARAMETRIZED;
      CREATE VHOST edge waiting-threads-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT waiting_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR waiting_ingestor
        FROM waiting_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING waiting_event_codec
        TIMESTAMP NOW
        TO waiting_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT waiting_kafka CONFIG { 'bootstrap.servers' = '{{mock_kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER waiting_1 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_2 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_3 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_4 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_5 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_6 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_7 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_8 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER waiting_9 FROM waiting_events
        TO waiting_kafka TOPIC 'waiting_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING waiting_event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And mock Kafka topic "waiting_out_{{test_id}}" loses its leader
    And http payload is posted to the server process with host "waiting-threads-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And client "waiting" begins executing these Plexus commands in the background
      """
      STOP;
      """
    Then the background Plexus execution is still running after "2s"
    When http payload is posted to the server process with host "flowing-threads-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    Then within "20s" the observed broker receives exactly these payloads
      """
      {"sequence":2}
      """
    And within "20s" DESCRIBE EMITTER "flowing_output" on the server process contains
      """
      messages_total sent relay=flowing_events physical_node=node-1 total=1
      """
    And the background Plexus execution is still running after "1s"
    When mock Kafka topic "waiting_out_{{test_id}}" regains its leader
    Then within "30s" the background Plexus execution reaches a successful outcome
    Given mock Kafka topic "waiting_out_{{test_id}}" is observed
    Then within "10s" the observed broker receives exactly these payloads
      """
      {"sequence":1}
      {"sequence":1}
      {"sequence":1}
      {"sequence":1}
      {"sequence":1}
      {"sequence":1}
      {"sequence":1}
      {"sequence":1}
      {"sequence":1}
      """

  # A NO ACK emitter delivers a record once its producer takes it. The broker refuses every write
  # with an answer the producer retries, so the producer still holds the three records when STOP
  # tears the domain down. The finish counts the records the producer holds without a served
  # delivery report, never the events librdkafka queues beside them.
  @emitter_unsent_at_stop @emitter_outcomes
  Scenario Outline: STOP reports exactly how many records a NO ACK Kafka emitter's producer still holds
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And schema change drain timeout is configured as "5s"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a mock Kafka broker serves topic "unsent_out_{{test_id}}"
    And the mock Kafka broker refuses every write
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA unsent_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA unsent_event_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC unsent_event_codec FROM WIRE SCHEMA unsent_event_wire TO SCHEMA unsent_event;
      CREATE RELAY unsent_events SCHEMA unsent_event UNPARAMETRIZED;
      CREATE VHOST edge unsent-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT unsent_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR unsent_ingestor
        FROM unsent_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING unsent_event_codec
        TIMESTAMP NOW
        TO unsent_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT refusing_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      };
      CREATE KAFKA TOPIC EMITTER unsent_output FROM unsent_events
        TO refusing_kafka TOPIC 'unsent_out_{{test_id}}' MODE NO ACK
          RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING unsent_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to node "node-1" with host "unsent-stop-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And http payload is posted to node "node-1" with host "unsent-stop-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    And http payload is posted to node "node-1" with host "unsent-stop-{{test_id}}.example.com" path "/events"
      """
      {"sequence":3}
      """
    Then within "30s" DESCRIBE EMITTER "unsent_output" on the leader node contains
      """
      messages_total sent relay=unsent_events
      """
    And the last command output owner is saved as placeholder "unsent_owner"
    And within "30s" DESCRIBE EMITTER "unsent_output" on the leader node contains
      """
      messages_total sent relay=unsent_events physical_node={{unsent_owner}} total=3
      """
    # The broker refuses every write, so the producer still holds all three records when STOP gives
    # the emitter's finish the five-second domain drain timeout. STOP runs on the session that is
    # already open, which therefore observes the error the teardown reports while STOP runs.
    When these Plexus statements are executed on the active session
      """
      STOP;
      """
    Then within "30s" the active session observes a server error containing
      """
      KAFKA emitter's transport client still held 3 records when its finish deadline passed
      """

    And node "{{unsent_owner}}" observability metric "nervix_emitter_finishes_total" with labels eventually equals 1
      """
      emitter="unsent_output"
      outcome="unsent"
      """
    And node "{{unsent_owner}}" observability metric "nervix_emitter_unsent_records_total" with labels eventually equals 3
      """
      emitter="unsent_output"
      """
    And node "{{unsent_owner}}" observability metric "nervix_emitter_transient_failure" with labels eventually equals 0
      """
      emitter="unsent_output"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Replacing the emitter stops its task without tearing the domain down. The failed swap must
  # carry the finish's count through the transaction failure on both cluster sizes.
  @emitter_unsent_at_swap
  Scenario Outline: A Kafka emitter swap reports the records its producer still holds
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And schema change drain timeout is configured as "5s"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a mock Kafka broker serves topic "swap_out_{{test_id}}"
    And the mock Kafka broker refuses every write
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA swap_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA swap_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC swap_codec FROM WIRE SCHEMA swap_wire TO SCHEMA swap_event;
      CREATE RELAY swap_events SCHEMA swap_event UNPARAMETRIZED;
      CREATE VHOST edge swap-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT swap_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR swap_ingestor
        FROM swap_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING swap_codec
        TIMESTAMP NOW
        TO swap_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT refusing_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      };
      CREATE KAFKA CLIENT replacement_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      };
      CREATE KAFKA TOPIC EMITTER swap_output FROM swap_events
        TO refusing_kafka TOPIC 'swap_out_{{test_id}}' MODE NO ACK
          RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING swap_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then the current leader node is saved as placeholder "swap_leader"
    When these Plexus statements are executed on the leader node
      """
      RELOCATE EMITTER swap_output ONTO NODE {{swap_leader}} IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "swap-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And http payload is posted to node "node-1" with host "swap-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    And http payload is posted to node "node-1" with host "swap-{{test_id}}.example.com" path "/events"
      """
      {"sequence":3}
      """
    Then within "30s" DESCRIBE EMITTER "swap_output" on the leader node contains
      """
      messages_total sent relay=swap_events
      """
    And within "30s" DESCRIBE EMITTER "swap_output" on the leader node contains
      """
      messages_total sent relay=swap_events physical_node={{swap_leader}} total=3
      """
    Given client "owner" is connected to the leader node
    When client "owner" executes these Plexus statements
      """
      BEGIN;
      ALTER KAFKA TOPIC EMITTER swap_output
        SET CLIENT replacement_kafka, SET DETACHED;
      """
    Then client "owner" transaction id is saved as placeholder "swap_transaction"
    When client "owner" attempts to commit its transaction
    Then the last command error contains
      """
      KAFKA emitter's transport client still held 3 records when its finish deadline passed
      """
    And transaction "{{swap_transaction}}" eventually has state "FAILED"
    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Opening the producer and verifying the topic each use one connector call. After its one
  # acknowledged record, the producer is empty and the finish returns at once. Destroying the
  # producer while the broker holds its answers adds one connector call on the emitter's owner.
  # The HTTP ingestor continues delivering.
  @kafka_producer_retirement
  Scenario Outline: A Kafka emitter dropped on <cluster_size> nodes retires its producer on a connector worker while another ingestor delivers
    Given a mock Kafka broker serves topic "retired_out_{{test_id}}"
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
      CREATE VHOST edge retire-out-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR healthy_ingestor
        FROM intake MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING retired_event_codec
        TO retired_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT retiring_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      };
      CREATE KAFKA TOPIC EMITTER retiring_output FROM retired_events
        TO retiring_kafka TOPIC 'retired_out_{{test_id}}' MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING retired_event_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION retirement_subscription TO retired_events;
      START;
      """
    And http payload is posted to host "retire-out-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":1
      """
    And within "30s" DESCRIBE EMITTER "retiring_output" on the leader node contains
      """
      messages_total sent relay=retired_events
      """
    And the last command output owner is saved as placeholder "kafka_owner"
    And within "30s" DESCRIBE EMITTER "retiring_output" on the leader node contains
      """
      messages_total sent relay=retired_events physical_node={{kafka_owner}} total=1
      """
    And within "30s" node "{{kafka_owner}}" sees exactly 2 connector calls submitted
    Given the mock Kafka broker holds every answer
    When these Plexus statements are executed on the leader node
      """
      DROP EMITTER retiring_output;
      """
    And http payload is posted to host "retire-out-{{test_id}}.example.com" path "/events"
      """
      {"seq":42}
      """
    Then within "120s" the relay subscription receives a payload
      """
      "seq":42
      """
    And within "120s" node "{{kafka_owner}}" sees exactly 3 connector calls completed
    When the mock Kafka broker releases its answers
    Then within "60s" node "{{kafka_owner}}" sees exactly 0 connector calls waiting
    And within "60s" node "{{kafka_owner}}" sees exactly 0 connector calls running

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A record's TIMESTAMP is the CreateTime its Kafka record carries. Kafka counts whole milliseconds,
  # so a finer DATETIME is written as the millisecond that contains it. librdkafka reads a zero
  # timestamp as the time of sending, and a Kafka record has no time before the Unix epoch, so a
  # TIMESTAMP whose millisecond is not after the epoch rejects its record and no other.
  @kafka_emitter_record_timestamp
  Scenario Outline: A Kafka emitter writes each record's TIMESTAMP as the time its record was created
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "timestamped_{{test_id}}" exists with 1 partitions
    And Kafka topic "timestamped_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, event_at DATETIME );
      CREATE SCHEMA rejected_event (
        seq I64,
        error_code STRING,
        operation STRING,
        error_message STRING
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer, event_at string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event
        ENCODE event_at AS RFC3339;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge timestamped-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER timestamped FROM events
        TO kafka_main TOPIC 'timestamped_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
          TIMESTAMP input.event_at
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              operation = error.operation,
              error_message = error.message
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "timestamped-{{test_id}}.example.com" path "/events"
      """
      {"seq":1,"event_at":"2001-02-03T04:05:06.789+00:00"}
      """
    And http payload is posted to host "timestamped-{{test_id}}.example.com" path "/events"
      """
      {"seq":2,"event_at":"2001-02-03T04:05:06.789999999+00:00"}
      """
    And http payload is posted to host "timestamped-{{test_id}}.example.com" path "/events"
      """
      {"seq":3,"event_at":"1970-01-01T00:00:00.001+00:00"}
      """
    And http payload is posted to host "timestamped-{{test_id}}.example.com" path "/events"
      """
      {"seq":4,"event_at":"1970-01-01T00:00:00.000999999+00:00"}
      """
    And http payload is posted to host "timestamped-{{test_id}}.example.com" path "/events"
      """
      {"seq":5,"event_at":"1969-12-31T23:59:59.999+00:00"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":4 | "error_code":"validation" | "operation":"publish" | "error_message":"KAFKA record timestamp 1970-01-01T00:00:00.000999999Z precedes 1970-01-01T00:00:00.001Z
      "seq":5 | "error_code":"validation" | "operation":"publish" | "error_message":"KAFKA record timestamp 1969-12-31T23:59:59.999Z precedes 1970-01-01T00:00:00.001Z
      """
    And within "30s" the observed broker receives exactly these timed messages
      | payload                                                    | created at               |
      | {"seq":1,"event_at":"2001-02-03T04:05:06.789+00:00"}       | 2001-02-03T04:05:06.789Z |
      | {"seq":2,"event_at":"2001-02-03T04:05:06.789999999+00:00"} | 2001-02-03T04:05:06.789Z |
      | {"seq":3,"event_at":"1970-01-01T00:00:00.001+00:00"}       | 1970-01-01T00:00:00.001Z |
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER timestamped;
      """
    Then the last command output contains
      """
      envelope: TIMESTAMP input.event_at
      """
    And SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter     | clause                   |
      | timestamped | ENCODE USING event_codec |
      | timestamped | TIMESTAMP input.event_at |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The broker refuses the record until the emitter stops waiting for it at ACK TIMEOUT, and the
  # emitter gives up the copy its producer holds, as the stale-copy scenario above describes. The
  # host keeps the envelope it evaluated when it admitted the record, so the attempt after the
  # broker accepts writes again carries the same record time.
  @kafka_emitter_record_timestamp @emitter_outcomes
  Scenario Outline: A Kafka record its broker refused keeps its TIMESTAMP when the emitter sends it again
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a mock Kafka broker serves topic "timestamp_retry_{{test_id}}"
    And the mock Kafka broker refuses every write
    And mock Kafka topic "timestamp_retry_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, event_at DATETIME );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer, event_at string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event
        ENCODE event_at AS RFC3339;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge timestamp-retry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_sink CONFIG { 'bootstrap.servers' = '{{mock_kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER timestamped FROM events
        TO kafka_sink TOPIC 'timestamp_retry_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 10s MAX 10s
          ENCODE USING event_codec
          TIMESTAMP input.event_at
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "timestamp-retry-{{test_id}}.example.com" path "/events"
      """
      {"seq":1,"event_at":"2001-02-03T04:05:06.789+00:00"}
      """
    Then within "60s" DESCRIBE EMITTER "timestamped" on the leader node reports a transient error with its next attempt at most "8s" away
    And the last command output owner is saved as placeholder "confirmation_owner"
    And node "{{confirmation_owner}}" observability metric "nervix_emitter_confirmation_timeouts_total" with labels eventually reaches at least 1
      """
      emitter="timestamped"
      """
    When the mock Kafka broker accepts writes again
    Then within "60s" DESCRIBE EMITTER "timestamped" on the leader node contains
      """
      transient error: -
      """
    And within "30s" the observed broker receives exactly these timed messages
      | payload                                              | created at               |
      | {"seq":1,"event_at":"2001-02-03T04:05:06.789+00:00"} | 2001-02-03T04:05:06.789Z |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # ALTER … SET TO replaces the whole destination body, so a body that writes no TIMESTAMP removes
  # it, and the producer gives each later record the time it creates the record.
  @kafka_emitter_record_timestamp
  Scenario Outline: ALTER SET TO without TIMESTAMP returns a Kafka emitter's records to the time their producer creates them
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "timestamp_altered_{{test_id}}" exists with 1 partitions
    And Kafka topic "timestamp_altered_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, event_at DATETIME );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer, event_at string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event
        ENCODE event_at AS RFC3339;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge timestamp-altered-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER timestamped FROM events
        TO kafka_main TOPIC 'timestamp_altered_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
          TIMESTAMP input.event_at
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "timestamp-altered-{{test_id}}.example.com" path "/events"
      """
      {"seq":1,"event_at":"2001-02-03T04:05:06.789+00:00"}
      """
    Then within "30s" the observed broker receives exactly these timed messages
      | payload                                              | created at               |
      | {"seq":1,"event_at":"2001-02-03T04:05:06.789+00:00"} | 2001-02-03T04:05:06.789Z |
    When these Plexus commands are executed on the leader node
      """
      ALTER KAFKA TOPIC EMITTER timestamped SET TO kafka_main TOPIC 'timestamp_altered_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
        ENCODE USING event_codec;
      DESCRIBE EMITTER timestamped;
      """
    Then the last command output contains
      """
      envelope: none
      """
    When http payload is posted to host "timestamp-altered-{{test_id}}.example.com" path "/events"
      """
      {"seq":2,"event_at":"2001-02-03T04:05:06.789+00:00"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":2,"event_at":"2001-02-03T04:05:06.789+00:00"}
      """
    And the last observed broker message was created by its producer at most "5m" before the step observed it

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_broker_refusal
  Scenario Outline: A record the Kafka broker refuses reaches the error arms with the broker's error name and the rest are written
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "limited_{{test_id}}" exists and accepts record batches of at most 1000 bytes
    And Kafka topic "limited_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE SCHEMA rejected_event (
        seq I64,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer, note string );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge kafka-refusal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER limited FROM events
        TO kafka_main TOPIC 'limited_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL EXCEPT note
        SET note = repeat(input.note, 1000)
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
    # The second record grows to 2000 bytes, which the producer takes but the topic does not: the
    # broker refuses its record batch as larger than the topic's max.message.bytes of 1000 bytes,
    # with the error librdkafka names MSG_SIZE_TOO_LARGE. A sequential window sends each record in
    # a batch of its own, so the records around it are written.
    And http payload is posted to host "kafka-refusal-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":""},{"seq":2,"note":"xy"},{"seq":3,"note":""}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":2 | "error_code":"destination_limit" | "operation":"publish" | "external_code":"MSG_SIZE_TOO_LARGE"
      """
    And within "30s" the observed broker receives exactly these payloads
      """
      {"seq":1,"note":""}
      {"seq":3,"note":""}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A Kafka client connects again by itself, so a broker that ends and starts again meets the producer
  # it knew: the emitter creates its producer once, and no resume replaces it. The client asks for an
  # idempotent producer, whose records carry the id the broker gave that producer, so another producer
  # would be a second one to the broker, which keeps the ones it knows across its restart. Records that
  # arrive meanwhile wait in the emitter, whose attempts fail once ACK TIMEOUT passes.
  @kafka_emitter_resume @slots_2
  Scenario Outline: A Kafka emitter goes on with the same producer after its broker restarts
    Given a scenario-owned Kafka broker is running
    And the scenario-owned Kafka broker has topic "restarted_{{test_id}}"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge restarted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT restarting_kafka CONFIG {
        'bootstrap.servers' = '{{owned_kafka_addr}}',
        'enable.idempotence' = 'true',
        'socket.timeout.ms' = '2000',
        'reconnect.backoff.max.ms' = '500'
      };
      CREATE KAFKA TOPIC EMITTER restarted FROM events
        TO restarting_kafka TOPIC 'restarted_{{test_id}}'
          MODE <mode>
        ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "restarted-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "30s" DESCRIBE EMITTER "restarted" on the leader node reports "messages_total" "sent" relay "events" totalling "1"
    And the last command output owner is saved as placeholder "kafka_owner"
    And within "30s" the scenario-owned Kafka broker knows one producer of topic "restarted_{{test_id}}", remembered as "the emitter's"
    When the scenario-owned Kafka broker stops
    And http payload is posted to host "restarted-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    And http payload is posted to host "restarted-{{test_id}}.example.com" path "/events"
      """
      {"seq":3}
      """
    Then within "30s" DESCRIBE EMITTER "restarted" on the leader node reports a transient error with its next attempt at most "1s" away
    When the scenario-owned Kafka broker starts again
    And http payload is posted to host "restarted-{{test_id}}.example.com" path "/events"
      """
      {"seq":4}
      """
    Then within "60s" the scenario-owned Kafka broker has stored these payloads of topic "restarted_{{test_id}}", each at least once
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      """
    And within "30s" DESCRIBE EMITTER "restarted" on the leader node reports "messages_total" "sent" relay "events" totalling "4"
    # The host resumed the emitter after the attempts that failed, and the broker knows one producer.
    And within "30s" node "{{kafka_owner}}" observability metric "nervix_emitter_opens_total" with labels eventually reaches at least 2
      """
      emitter="restarted"
      outcome="succeeded"
      """
    And the scenario-owned Kafka broker still knows only the producer "the emitter's" of topic "restarted_{{test_id}}"

    Examples:
      | cluster_size | mode                                                               |
      | 1            | ACK SEQUENTIAL ACK TIMEOUT 3s RETRY POLICY BACKOFF 50ms MAX 1s     |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 3s RETRY POLICY BACKOFF 50ms MAX 1s     |
      | 1            | ACK PARALLEL MAX 4 ACK TIMEOUT 3s RETRY POLICY BACKOFF 50ms MAX 1s |
      | 3            | ACK PARALLEL MAX 4 ACK TIMEOUT 3s RETRY POLICY BACKOFF 50ms MAX 1s |

  # Kafka can end an idempotent producer for good: a broker that lost records it had confirmed answers
  # the producer's next record out of sequence, and a producer ended that way takes no record any more.
  # The mock broker answers one write so and stores nothing of it. The emitter keeps that record with
  # the one that arrives while it waits, says why its producer ended, and opens another producer at its
  # next attempt, so both arrive without a STOP, each once.
  @kafka_emitter_ended_producer
  Scenario Outline: A Kafka emitter opens another producer once its broker ended the one it had
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a mock Kafka broker serves topic "ended_{{test_id}}"
    And mock Kafka topic "ended_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge ended-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT ending_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'enable.idempotence' = 'true'
      };
      CREATE KAFKA TOPIC EMITTER ended FROM events
        TO ending_kafka TOPIC 'ended_{{test_id}}'
          MODE <mode>
        ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "ended-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """
    When the mock Kafka broker answers the next write out of sequence
    And http payload is posted to host "ended-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then within "60s" DESCRIBE EMITTER "ended" on the leader node contains
      """
      transient error: KAFKA producer ended for good: ProduceRequest for ended_{{test_id}} [0]
      """
    And the last command output owner is saved as placeholder "kafka_owner"
    When http payload is posted to host "ended-{{test_id}}.example.com" path "/events"
      """
      {"seq":3}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":2}
      {"seq":3}
      """
    And within "30s" DESCRIBE EMITTER "ended" on the leader node reports "messages_total" "sent" relay "events" totalling "3"
    And within "30s" DESCRIBE EMITTER "ended" on the leader node contains
      """
      transient error: -
      """
    # Each resume that acquired a producer counts as an open: the first, and the one after the end.
    And within "30s" node "{{kafka_owner}}" observability metric "nervix_emitter_opens_total" with labels eventually reaches at least 2
      """
      emitter="ended"
      outcome="succeeded"
      """

    Examples:
      | cluster_size | mode                                                              |
      | 1            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 3s MAX 3s     |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 3s MAX 3s     |
      | 1            | ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 3s MAX 3s |
      | 3            | ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 3s MAX 3s |

  # A broker that does not let the client write idempotently refuses its producer an id, which ends the
  # producer before it sends a record. The emitter keeps its records, reports that its setup is at fault
  # with the broker's reason, and opens a producer at every attempt, so what waited leaves as soon as
  # the operator grants the right, without a STOP.
  @kafka_emitter_ended_producer
  Scenario Outline: A Kafka emitter whose broker refuses its producer an id delivers what waited once the broker grants one
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a mock Kafka broker serves topic "refused_{{test_id}}"
    And the mock Kafka broker refuses every producer an id
    And mock Kafka topic "refused_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge refused-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT refused_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'enable.idempotence' = 'true'
      };
      CREATE KAFKA TOPIC EMITTER refused FROM events
        TO refused_kafka TOPIC 'refused_{{test_id}}'
          MODE <mode>
        ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "refused-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    And http payload is posted to host "refused-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then within "60s" DESCRIBE EMITTER "refused" on the leader node contains
      """
      misconfigured: KAFKA producer ended for good: Failed to acquire idempotence PID from broker
      """
    And the last command output contains
      """
      Cluster authorization failed
      """
    And the last command output owner is saved as placeholder "kafka_owner"
    # Every attempt opens a producer of its own, which the broker refuses as it refused the last.
    And within "60s" node "{{kafka_owner}}" observability metric "nervix_emitter_opens_total" with labels eventually reaches at least 3
      """
      emitter="refused"
      outcome="succeeded"
      """
    And node "{{kafka_owner}}" observability metric "nervix_emitter_publish_attempts_total" with labels eventually reaches at least 1
      """
      emitter="refused"
      outcome="misconfigured"
      """
    When the mock Kafka broker grants producers their ids again
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      {"seq":2}
      """
    And within "30s" DESCRIBE EMITTER "refused" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size | mode                                                                    |
      | 1            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 500ms     |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 500ms     |
      | 1            | ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 500ms |
      | 3            | ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 500ms |

  # A NO ACK emitter lets a record go once its producer took it, and the broker refuses a producer its
  # id a moment after the emitter opened it, so handing a new producer everything would lose it all at
  # each attempt. A producer opened in place of an ended one is trusted with no more once the broker
  # answered a record of it, so the emitter keeps what it publishes while the broker refuses every
  # producer, and delivers it as soon as the broker grants one.
  @kafka_emitter_ended_producer
  Scenario Outline: A NO ACK Kafka emitter loses nothing it publishes while its broker refuses every producer
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a mock Kafka broker serves topic "untrusted_{{test_id}}"
    And the mock Kafka broker refuses every producer an id
    And mock Kafka topic "untrusted_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge untrusted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT untrusted_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'enable.idempotence' = 'true'
      };
      CREATE KAFKA TOPIC EMITTER untrusted FROM events
        TO untrusted_kafka TOPIC 'untrusted_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 500ms
        ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payloads are posted to host "untrusted-{{test_id}}.example.com" path "/events" until DESCRIBE EMITTER "untrusted" on the leader node reports it misconfigured
      """
      {"seq":0}
      """
    And http payload is posted to host "untrusted-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    And http payload is posted to host "untrusted-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the last command output contains
      """
      misconfigured: KAFKA producer ended for good: Failed to acquire idempotence PID from broker
      """
    And the last command output contains
      """
      Cluster authorization failed
      """
    When the mock Kafka broker grants producers their ids again
    Then within "60s" the observed broker receives payloads
      """
      {"seq":1}
      {"seq":2}
      """
    And within "30s" DESCRIBE EMITTER "untrusted" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
