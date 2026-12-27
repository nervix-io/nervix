Feature: Emitters write envelope clauses only where their entity declares them

  An emitter's envelope clauses follow its payload and set what its transport carries beside each
  payload. A clause or PROPERTIES key the emitter's entity does not declare is refused where it is
  written. KAFKA TOPIC declares TIMESTAMP, PULSAR TOPIC declares TIMESTAMP and DELIVER AFTER, SQS QUEUE declares DELAY and DEDUPLICATION ID, and the
  RabbitMQ entities declare PERSISTENT, MANDATORY, TIMESTAMP and their AMQP properties. A node
  refuses each clause form on an entity that does not declare it, and a declared clause refuses
  a value that is not exactly the type it carries.

  @emitter_envelope
  Scenario Outline: Every emitter entity refuses the envelope clauses it does not declare
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "found PERSISTENT"
      """
      CREATE CLIENT CONSUMER EMITTER generated FROM events TO SCHEMA outgoing
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s
        PERSISTENT
        BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found MANDATORY"
      """
      CREATE HTTP REQUEST EMITTER generated FROM events TO destination_client
        METHOD 'POST' PATH '/events' ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED MODE ACK RETRY POLICY BACKOFF 1s MAX 30s
        ENCODE USING events_codec
        MANDATORY
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found RETAIN"
      """
      CREATE KAFKA TOPIC EMITTER generated FROM events TO destination_client TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        RETAIN
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found PERSISTENT"
      """
      CREATE PULSAR TOPIC EMITTER generated FROM events TO destination_client TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        PERSISTENT
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found DELAY"
      """
      CREATE PULSAR TOPIC EMITTER generated FROM events TO destination_client TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        DELAY 5s
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found DELIVER"
      """
      CREATE RABBITMQ QUEUE EMITTER generated FROM events TO destination_client QUEUE 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND ENCODE USING events_codec
        DELIVER AFTER 5s
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found DELAY"
      """
      CREATE REDIS PUBSUB EMITTER generated FROM events TO destination_client CHANNEL 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        DELAY 5s
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found REPLY"
      """
      CREATE MQTT TOPIC EMITTER generated FROM events TO destination_client TOPIC 'devices/Orders'
        QOS 0 MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        REPLY TO reply_queue
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found MESSAGE"
      """
      CREATE NATS SUBJECT EMITTER generated FROM events TO destination_client SUBJECT 'orders.Created'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND ENCODE USING events_codec
        MESSAGE ID id
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found DEDUPLICATION"
      """
      CREATE ZEROMQ PUSH EMITTER generated FROM events TO destination_client
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        DEDUPLICATION ID id
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found PROPERTIES"
      """
      CREATE SQS QUEUE EMITTER generated FROM events TO destination_client QUEUE 'orders'
        SEND SINGLE MODE ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        PROPERTIES {content_type = 'application/json'}
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found PERSISTENT"
      """
      CREATE SENTRY EVENT EMITTER generated FROM events TO destination_client
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        PERSISTENT
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found MANDATORY"
      """
      CREATE SYSLOG COLLECTOR EMITTER generated FROM events TO destination_client
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING events_codec
        MANDATORY
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found RETAIN"
      """
      CREATE OTEL LOGS EMITTER generated FROM events TO destination_client
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s VALUES { time = occurred_at, body = name }
        RETAIN
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found TIMESTAMP"
      """
      CREATE OTEL TRACES EMITTER generated FROM events TO destination_client
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s VALUES { trace_id = id, span_id = name, name = name, start_time = occurred_at, end_time = occurred_at }
        TIMESTAMP occurred_at
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found DELIVER"
      """
      CREATE OTEL METRICS EMITTER generated FROM events TO destination_client
        METRIC 'temperature' UNIT 'Cel' GAUGE
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s VALUES { time = occurred_at, value = 1 }
        DELIVER AFTER 5s
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found DELAY"
      """
      CREATE CLICKHOUSE TABLE EMITTER generated FROM events TO destination_client TABLE 'sales.Orders'
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND VALUES {'id' = id, 'name' = name}
        DELAY 5s
        BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found REPLY"
      """
      CREATE POSTGRES TABLE EMITTER generated FROM events TO destination_client TABLE 'Orders'
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s VALUES {'id' = id, 'name' = name}
        REPLY TO reply_queue
        BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found MESSAGE"
      """
      CREATE MYSQL TABLE EMITTER generated FROM events TO destination_client TABLE 'Orders'
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s VALUES {'id' = id, 'name' = name}
        MESSAGE ID id
        BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found DEDUPLICATION"
      """
      CREATE MONGODB COLLECTION EMITTER generated FROM events TO destination_client COLLECTION 'Orders'
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s VALUES {'id' = id, 'name' = name}
        DEDUPLICATION ID id
        BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found PROPERTIES"
      """
      CREATE ICEBERG TABLE EMITTER generated FROM events TO destination_client TABLE 'Orders'
        NAMESPACE 'Analytics.Events' LOCATION 's3://warehouse/orders' CATALOG catalog
        COMMIT EACH 10s MAX SIZE 64MiB
        MODE ACK RETRY POLICY BACKOFF 1s MAX 30s VALUES {'id' = id, 'name' = name}
        PROPERTIES {content_type = 'application/json'}
        FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      found PROPERTIES
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @emitter_envelope
  Scenario Outline: A declared TIMESTAMP refuses a value that is not an exact, non-null and non-sensitive DATETIME
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (
        seq I64,
        event_at DATETIME,
        maybe_at DATETIME OPTIONAL,
        secret_at DATETIME SENSITIVE,
        label STRING
      );
      CREATE SCHEMA published ( seq I64 );
      CREATE WIRE JSON SCHEMA published_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC published_codec FROM WIRE SCHEMA published_wire TO SCHEMA published;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      """
    When these Plexus commands fail with "envelope TIMESTAMP requires an exact, non-null, non-sensitive DATETIME value"
      """
      CREATE KAFKA TOPIC EMITTER labelled FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING published_codec
        TIMESTAMP input.label
        SET seq = input.seq
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "envelope TIMESTAMP requires an exact, non-null, non-sensitive DATETIME value"
      """
      CREATE KAFKA TOPIC EMITTER optional_time FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING published_codec
        TIMESTAMP input.maybe_at
        SET seq = input.seq
        FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "envelope TIMESTAMP requires an exact, non-null, non-sensitive DATETIME value"
      """
      CREATE KAFKA TOPIC EMITTER secret_time FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING published_codec
        TIMESTAMP input.secret_at
        SET seq = input.seq
        FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE KAFKA TOPIC EMITTER leaked_time FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING published_codec
        TIMESTAMP leak_sensitive(input.secret_at)
        SET seq = input.seq
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER event_time FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING published_codec
        TIMESTAMP input.event_at
        SET seq = input.seq
        FLUSH IMMEDIATE;
      SHOW CREATE EMITTER leaked_time;
      """
    Then the last command output contains
      """
      TIMESTAMP leak_sensitive(input.secret_at)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @emitter_envelope
  Scenario Outline: A declared DELIVER AFTER refuses a delay that is not a duration greater than zero
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE PULSAR CLIENT broker CONFIG { 'addr' = 'pulsar://127.0.0.1:6650', 'max_message_size' = 1048576 };
      """
    When these Plexus commands fail with "DELIVER AFTER must be greater than zero"
      """
      CREATE PULSAR TOPIC EMITTER immediate FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING event_codec
        DELIVER AFTER 0s
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "invalid DELIVER AFTER duration 'soon'"
      """
      CREATE PULSAR TOPIC EMITTER unreadable FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING event_codec
        DELIVER AFTER soon
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "expected duration"
      """
      CREATE PULSAR TOPIC EMITTER unitless FROM events TO broker TOPIC 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ENCODE USING event_codec
        DELIVER AFTER 5
        INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      expected duration
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @emitter_envelope
  Scenario Outline: Declared PROPERTIES keys are written unquoted in lower case and refuse quotes or other cases
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (
        message_id STRING,
        user_id STRING,
        priority U8
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        message_id string,
        user_id string,
        priority integer
      );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rmq_broker CONFIG { 'addr' = 'amqp://127.0.0.1:5672' };
      CREATE MQTT CLIENT mqtt_broker CONFIG { 'addr' = 'mqtt://127.0.0.1:1883' };
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RABBITMQ QUEUE EMITTER rmq_queue FROM events
        TO rmq_broker QUEUE 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 50ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec
        PROPERTIES {
          content_type = 'application/json',
          message_id = input.message_id,
          priority = input.priority,
          type = 'order',
          user_id = input.user_id
        }
        INHERIT ALL FLUSH IMMEDIATE;
      SHOW CREATE EMITTER rmq_queue;
      """
    Then the last command output contains
      """
      content_type = 'application/json'
      """
    And the last command output contains
      """
      message_id = input.message_id
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER rmq_queue;
      """
    Then the last command output contains
      """
      envelope: PROPERTIES {content_type = 'application/json', message_id = input.message_id, priority = input.priority, type = 'order', user_id = input.user_id}
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER RABBITMQ QUEUE EMITTER rmq_queue
        SET PROPERTIES { correlation_id = input.message_id, app_id = 'nervix' };
      DESCRIBE EMITTER rmq_queue;
      """
    Then the last command output contains
      """
      envelope: PROPERTIES {correlation_id = input.message_id, app_id = 'nervix'}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RABBITMQ EXCHANGE EMITTER rmq_exchange FROM events
        TO rmq_broker EXCHANGE 'orders' ROUTING KEY input.user_id
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 50ms MAX 1s
        ENCODE USING event_codec
        PROPERTIES { content_encoding = 'utf-8', reply_to = 'replies', expiration = '60000' }
        INHERIT ALL FLUSH IMMEDIATE;
      ALTER RABBITMQ EXCHANGE EMITTER rmq_exchange
        SET PROPERTIES { content_type = 'text/plain' };
      DESCRIBE EMITTER rmq_exchange;
      """
    Then the last command output contains
      """
      envelope: PROPERTIES {content_type = 'text/plain'}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE MQTT TOPIC EMITTER mqtt_out FROM events
        TO mqtt_broker TOPIC 'orders/events'
        QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 50ms MAX 1s
        ENCODE USING event_codec
        PROPERTIES {
          content_type = 'application/json',
          message_expiry = CAST::< U32 >(600),
          response_topic = 'replies/orders',
          correlation_data = hex_decode('00ff')
        }
        INHERIT ALL FLUSH IMMEDIATE;
      SHOW CREATE EMITTER mqtt_out;
      """
    Then the last command output contains
      """
      response_topic = 'replies/orders'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER MQTT TOPIC EMITTER mqtt_out
        SET PROPERTIES { content_type = 'text/plain' };
      DESCRIBE EMITTER mqtt_out;
      """
    Then the last command output contains
      """
      envelope: PROPERTIES {content_type = 'text/plain'}
      """
    When these Plexus commands fail with "found \"content_type\""
      """
      CREATE RABBITMQ QUEUE EMITTER quoted_rmq FROM events
        TO rmq_broker QUEUE 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 50ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec
        PROPERTIES { 'content_type' = 'application/json' }
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found \"content_type\""
      """
      ALTER RABBITMQ QUEUE EMITTER rmq_queue
        SET PROPERTIES { 'content_type' = 'application/json' };
      """
    And these Plexus commands fail with "found \"content_type\""
      """
      CREATE MQTT TOPIC EMITTER quoted_mqtt FROM events
        TO mqtt_broker TOPIC 'orders/events'
        QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 50ms MAX 1s
        ENCODE USING event_codec
        PROPERTIES { 'content_type' = 'application/json' }
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found CONTENT_TYPE"
      """
      CREATE RABBITMQ QUEUE EMITTER upper_rmq FROM events
        TO rmq_broker QUEUE 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 50ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec
        PROPERTIES { CONTENT_TYPE = 'application/json' }
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found Content_Type"
      """
      ALTER RABBITMQ EXCHANGE EMITTER rmq_exchange
        SET PROPERTIES { Content_Type = 'application/json' };
      """
    And these Plexus commands fail with "found RESPONSE_TOPIC"
      """
      CREATE MQTT TOPIC EMITTER upper_mqtt FROM events
        TO mqtt_broker TOPIC 'orders/events'
        QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 50ms MAX 1s
        ENCODE USING event_codec
        PROPERTIES { RESPONSE_TOPIC = 'replies/orders' }
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "found unknown_key"
      """
      CREATE MQTT TOPIC EMITTER unknown_mqtt FROM events
        TO mqtt_broker TOPIC 'orders/events'
        QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 50ms MAX 1s
        ENCODE USING event_codec
        PROPERTIES { unknown_key = 'value' }
        INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "PROPERTIES sets key 'content_type' more than once"
      """
      CREATE RABBITMQ QUEUE EMITTER dup_rmq FROM events
        TO rmq_broker QUEUE 'orders'
        MODE NO ACK RETRY POLICY BACKOFF 50ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec
        PROPERTIES { content_type = 'application/json', content_type = 'text/plain' }
        INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      PROPERTIES sets key 'content_type' more than once
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
