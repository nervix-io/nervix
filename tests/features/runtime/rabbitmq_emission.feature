Feature: RabbitMQ emission
  Scenario Outline: RabbitMQ emitter publishes JSON payloads from a relay
    Given RabbitMQ is running
    And MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "notifications_out_{{test_id}}" is observed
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
        CREATE RABBITMQ CLIENT rabbit_main
        CONFIG {
          'addr' = '{{rabbitmq_addr}}'
        };
        CREATE RABBITMQ QUEUE EMITTER rabbit_notifications FROM notifications TO rabbit_main QUEUE 'notifications_out_{{test_id}}' MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        START;
      """
    And emitter "rabbit_notifications" enters stall mode
    And MQTT message is published to topic "notifications_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "5s" DESCRIBE EMITTER "rabbit_notifications" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "rabbit_notifications" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @rabbitmq_emitter_ack_boundary
  Scenario Outline: RabbitMQ publisher confirms hold the input offset until confirmation
    Given Kafka is running
    And RabbitMQ is running
    And a stallable RabbitMQ endpoint is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "rabbitmq_boundary_in_{{test_id}}" exists with 1 partitions
    And RabbitMQ queue "rabbitmq_boundary_out_{{test_id}}" is observed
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
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'rabbitmq_boundary_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'rabbitmq_boundary_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_kafka_notifications
          SET user_id = message.user_id
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE RABBITMQ CLIENT rabbitmq_sink CONFIG {
        'addr' = '{{rabbitmq_stallable_addr}}'
      };
      CREATE RABBITMQ QUEUE EMITTER rabbitmq_boundary FROM notifications
        ATTACHED
        TO rabbitmq_sink QUEUE 'rabbitmq_boundary_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 300ms
            RETRY POLICY BACKOFF 100ms MAX 200ms
          ENCODE USING notification_codec
        INHERIT ALL
        <batch>
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then Kafka consumer group "rabbitmq_boundary_group_{{test_id}}" eventually has 1 consumers
    And within "30s" DESCRIBE EMITTER "rabbitmq_boundary" on the leader node contains
      """
      destination:
      """
    And the last command output owner is saved as placeholder "confirmation_owner"
    And node "{{confirmation_owner}}" observability metric "nervix_emitter_opens_total" with labels eventually reaches at least 1
      """
      emitter="rabbitmq_boundary"
      outcome="succeeded"
      """
    When the stallable endpoint "rabbitmq" is paused
    And Kafka message is published to topic "rabbitmq_boundary_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then node "{{confirmation_owner}}" observability metric "nervix_emitter_confirmation_timeouts_total" with labels eventually reaches at least 1
      """
      emitter="rabbitmq_boundary"
      """
    And within "2s" Kafka consumer group "rabbitmq_boundary_group_{{test_id}}" next offset for topic "rabbitmq_boundary_in_{{test_id}}" partition 0 is "below 1"
    When the stallable endpoint "rabbitmq" is resumed
    Then the observed broker receives a payload
      """
      <payload>
      """
    And within "5s" Kafka consumer group "rabbitmq_boundary_group_{{test_id}}" next offset for topic "rabbitmq_boundary_in_{{test_id}}" partition 0 is "at least 1"

    # A batch payload is one message, so its publisher confirm is the completion point.
    Examples:
      | cluster_size | batch                              | payload          |
      | 1            |                                    | {"user_id":42}   |
      | 3            |                                    | {"user_id":42}   |
      | 1            | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"user_id":42}] |
      | 3            | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"user_id":42}] |

  @rabbitmq_publisher_recovery @deloxide_stress
  Scenario Outline: A RabbitMQ publisher resumes after the broker restarts and reuses its connection
    Given a scenario-owned RabbitMQ broker is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And durable RabbitMQ queue "publisher_recovery_{{test_id}}" exists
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
      CREATE VHOST edge publisher-recovery-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT incoming ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR incoming FROM incoming MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE RABBITMQ CLIENT broker CONFIG { 'addr' = '{{envelope_broker_addr}}' };
      CREATE RABBITMQ QUEUE EMITTER outgoing FROM events
        TO broker QUEUE 'publisher_recovery_{{test_id}}'
        MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec PERSISTENT INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "publisher-recovery-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then RabbitMQ envelope queue "publisher_recovery_{{test_id}}" holds 1 ready messages
    And within "30s" DESCRIBE EMITTER "outgoing" on the leader node contains
      """
      destination:
      """
    And the last command output owner is saved as placeholder "publisher_node"
    And within "30s" DESCRIBE EMITTER "outgoing" on the leader node contains
      """
      messages_total sent relay=events physical_node={{publisher_node}} total=1
      """
    When the scenario-owned RabbitMQ application is stopped
    And http payload is posted to host "publisher-recovery-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then within "30s" DESCRIBE EMITTER "outgoing" on the leader node contains
      """
      reconnect backoff:
      """
    When the scenario-owned RabbitMQ application is started again
    Then RabbitMQ envelope queue "publisher_recovery_{{test_id}}" holds 2 ready messages
    And the resumed RabbitMQ publisher connection is recorded
    When http payload is posted to host "publisher-recovery-{{test_id}}.example.com" path "/events"
      """
      {"seq":3}
      """
    Then RabbitMQ envelope queue "publisher_recovery_{{test_id}}" holds 3 ready messages
    And within "30s" DESCRIBE EMITTER "outgoing" on the leader node contains
      """
      messages_total sent relay=events physical_node={{publisher_node}} total=3
      """
    And RabbitMQ still shows the same publisher connection
    And RabbitMQ queue "publisher_recovery_{{test_id}}" yields these payloads in order
      """
      [{"seq":1},{"seq":2},{"seq":3}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Lapin logs each message a broker returns at warn with the whole message, its body included. The
  # node is one process with one log, so a single server process shows what an operator's filter
  # lets into it. The first record proves the emitter checked its queue at open; the second is
  # published MANDATORY and returned because the queue was deleted after that check, and the
  # emitter's own report of that return, the record's rejection, names the reply without the record.
  Scenario Outline: A message RabbitMQ returns stays out of the node log under the trace filter "<filter>"
    Given RabbitMQ is running
    And RabbitMQ queue "returned_{{test_id}}" exists
    And a nervix-server process is started with trace filter "<filter>"
    And the server process is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the server process is configured with these Plexus commands
      """
      CREATE SCHEMA returned_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA returned_event_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC returned_event_codec
        FROM WIRE SCHEMA returned_event_wire
        TO SCHEMA returned_event;
      CREATE RELAY returned_events SCHEMA returned_event UNPARAMETRIZED;
      CREATE VHOST edge returned-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT returned_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR returned_ingestor
        FROM returned_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING returned_event_codec
        TIMESTAMP NOW
        TO returned_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE RABBITMQ CLIENT rabbit_main
      CONFIG {
        'addr' = '{{rabbitmq_addr}}'
      };
      CREATE RABBITMQ QUEUE EMITTER returned_output FROM returned_events
        TO rabbit_main QUEUE 'returned_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 30s MAX 30s
        ENCODE USING returned_event_codec
        MANDATORY
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    When the server process eventually accepts http payload with host "returned-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    Then RabbitMQ queue "returned_{{test_id}}" eventually has 1 outstanding deliveries in total
    When RabbitMQ queue "returned_{{test_id}}" is deleted
    And http payload is posted to the server process with host "returned-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    Then the server process log eventually contains "RABBITMQ returned the message unrouted with reply code 312: NO_ROUTE"
    When the server process receives SIGKILL
    Then the server process is terminated by SIGKILL within "30s" of the last signal
    And the server process log does not contain "Server returned us a message"

    Examples:
      | filter                             |
      | info                               |
      | info,lapin::returned_messages=warn |

  # The emitter checks its queue with a passive declaration before it publishes. Publishing through
  # the default exchange to a queue that does not exist would lose the record without an answer.
  @rabbitmq_outcomes
  Scenario Outline: A RabbitMQ queue emitter names its missing queue, keeps its record and publishes it once the operator provisions the queue
    Given RabbitMQ is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge unprovisioned-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE RABBITMQ CLIENT broker CONFIG { 'addr' = '{{rabbitmq_addr}}' };
      CREATE RABBITMQ QUEUE EMITTER queued FROM events
        TO broker QUEUE 'unprovisioned_{{test_id}}'
          MODE <mode> RETRY POLICY BACKOFF 100ms MAX 2s <lost_in_flight>
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "unprovisioned-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "30s" DESCRIBE EMITTER "queued" on the leader node contains
      """
      misconfigured: RABBITMQ QUEUE 'unprovisioned_{{test_id}}' does not exist
      """
    And within "30s" DESCRIBE EMITTER "queued" on the leader node contains
      """
      reconnect backoff: 2s
      """
    When the operator recreates RabbitMQ queue "unprovisioned_{{test_id}}" and observes it
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """
    And within "30s" DESCRIBE EMITTER "queued" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size | mode                           | lost_in_flight           |
      | 1            | NO ACK                         | ON LOST IN FLIGHT RESEND |
      | 3            | ACK SEQUENTIAL ACK TIMEOUT 30s |                          |

  # The broker refuses a login by closing the connection, and a publish its user may not make by
  # closing the channel, both with ACCESS_REFUSED. It took no message either way, so the record is
  # published exactly once when the operator repairs it.
  @rabbitmq_outcomes
  Scenario Outline: A RabbitMQ emitter the broker refuses access keeps its record, is shown as misconfigured and publishes it once the operator repairs it
    Given RabbitMQ is running
    And RabbitMQ user "writer-{{test_id}}" connects at placeholder "rabbitmq_writer_addr"
    And RabbitMQ user "writer-{{test_id}}" <standing>
    And RabbitMQ exchange "guarded_{{test_id}}" of type direct exists
    And RabbitMQ queue "guarded_{{test_id}}" is bound to exchange "guarded_{{test_id}}" with routing key "order.created"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "guarded_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64, category STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, category string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge guarded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE RABBITMQ CLIENT broker CONFIG { 'addr' = '{{rabbitmq_writer_addr}}' };
      CREATE RABBITMQ <entity> EMITTER guarded FROM events
        TO broker <destination>
          MODE <mode> RETRY POLICY BACKOFF 100ms MAX 2s <lost_in_flight>
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "guarded-{{test_id}}.example.com" path "/events"
      """
      {"seq":1,"category":"order.created"}
      """
    Then within "30s" DESCRIBE EMITTER "guarded" on the leader node contains
      """
      misconfigured: <refusal>
      """
    And within "30s" DESCRIBE EMITTER "guarded" on the leader node contains
      """
      reconnect backoff: 2s
      """
    When the operator lets RabbitMQ user "writer-{{test_id}}" access everything
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":1,"category":"order.created"}
      """
    And within "30s" DESCRIBE EMITTER "guarded" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size | entity   | destination                                               | mode                               | standing                 | refusal                                                                                                             | lost_in_flight                     |
      | 1            | QUEUE    | QUEUE 'guarded_{{test_id}}'                               | ACK SEQUENTIAL ACK TIMEOUT 30s     | is unknown to the broker | the AMQP handshake with RABBITMQ host '127.0.0.1' failed: RABBITMQ answered 403: ACCESS_REFUSED - Login was refused |                                    |
      | 3            | EXCHANGE | EXCHANGE 'guarded_{{test_id}}' ROUTING KEY input.category | NO ACK                             | is unknown to the broker | the AMQP handshake with RABBITMQ host '127.0.0.1' failed: RABBITMQ answered 403: ACCESS_REFUSED - Login was refused | ON LOST IN FLIGHT ASSUME DELIVERED |
      | 1            | QUEUE    | QUEUE 'guarded_{{test_id}}'                               | NO ACK                             | may access nothing       | RABBITMQ answered 403: ACCESS_REFUSED - write access to exchange 'amq.default' in vhost '/' refused                 | ON LOST IN FLIGHT ASSUME DELIVERED |
      | 3            | QUEUE    | QUEUE 'guarded_{{test_id}}'                               | ACK PARALLEL MAX 2 ACK TIMEOUT 30s | may access nothing       | RABBITMQ answered 403: ACCESS_REFUSED - write access to exchange 'amq.default' in vhost '/' refused                 |                                    |
      | 1            | EXCHANGE | EXCHANGE 'guarded_{{test_id}}' ROUTING KEY input.category | ACK SEQUENTIAL ACK TIMEOUT 30s     | may access nothing       | RABBITMQ answered 403: ACCESS_REFUSED - write access to exchange 'guarded_{{test_id}}' in vhost '/' refused         |                                    |
      | 3            | EXCHANGE | EXCHANGE 'guarded_{{test_id}}' ROUTING KEY input.category | NO ACK                             | may access nothing       | RABBITMQ answered 403: ACCESS_REFUSED - write access to exchange 'guarded_{{test_id}}' in vhost '/' refused         | ON LOST IN FLIGHT ASSUME DELIVERED |

  # Every attempt ends in an answer of the broker, so its reply code is what the emitter knows of the
  # failure once it gives the record up, whether a login or the queue's lookup was answered.
  @rabbitmq_outcomes
  Scenario Outline: A RabbitMQ emitter that gives a record up reports the reply code the broker answered it with
    Given RabbitMQ is running
    And RabbitMQ user "writer-{{test_id}}" connects at placeholder "rabbitmq_writer_addr"
    And RabbitMQ user "writer-{{test_id}}" <standing>
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE SCHEMA failed_event (
        seq I64, error_code STRING, operation STRING, external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY failed_events SCHEMA failed_event UNPARAMETRIZED;
      CREATE VHOST edge abandoned-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE RABBITMQ CLIENT broker CONFIG { 'addr' = '{{rabbitmq_writer_addr}}' };
      CREATE RABBITMQ QUEUE EMITTER abandoned FROM events
        TO broker QUEUE 'abandoned_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 50ms MAX 200ms GIVE UP AFTER 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET seq = input.seq,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_events_subscription TO failed_events;
      START;
      """
    And http payload is posted to host "abandoned-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1 | "error_code":"unavailable" | "operation":"publish" | "external_code":"<reply_code>"
      """

    Examples:
      | cluster_size | standing                 | reply_code |
      | 1            | is unknown to the broker | 403        |
      | 3            | is unknown to the broker | 403        |
      | 1            | may access everything    | 404        |
      | 3            | may access everything    | 404        |
