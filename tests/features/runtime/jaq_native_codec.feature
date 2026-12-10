Feature: JAQ native codec
  Scenario: JAQ codecs reject a transformation without an explicit direction
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail
      """
      CREATE SCHEMA notification (
        user_id I64,
        payload STRING
      );

      CREATE JAQ JSON CODEC notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATION '.';
      """

  Scenario Outline: HTTP endpoint ingestor decodes JAQ native payload formats
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        payload STRING
      );
        CREATE JAQ <format> CODEC notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '<transformation>';
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And JAQ native payload fixture "<payload_fixture>" is posted to host "http-{{test_id}}.example.com" path "/ingest"
    Then the relay subscription receives a payload
      """
      {"payload":"aligned","user_id":42}
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | replica_count | format | payload_fixture           | transformation                                                                                                 |
      | 1            | 0             | JSON   | json_wrapped_notification | .payload                                                                                                       |
      | 3            | 0             | JSON   | json_wrapped_notification | .payload                                                                                                       |
      | 1            | 0             | YAML   | yaml_wrapped_notification | .payload                                                                                                       |
      | 3            | 0             | YAML   | yaml_wrapped_notification | .payload                                                                                                       |
      | 1            | 0             | TOML   | toml_wrapped_notification | .payload                                                                                                       |
      | 3            | 0             | TOML   | toml_wrapped_notification | .payload                                                                                                       |
      | 1            | 0             | XML    | xml_wrapped_notification  | {user_id: (.c[] \| select(.t == "user_id").c[0] \| tonumber), payload: (.c[] \| select(.t == "payload").c[0])} |
      | 3            | 0             | XML    | xml_wrapped_notification  | {user_id: (.c[] \| select(.t == "user_id").c[0] \| tonumber), payload: (.c[] \| select(.t == "payload").c[0])} |
      | 1            | 0             | CBOR   | cbor_wrapped_notification | .payload                                                                                                       |
      | 3            | 0             | CBOR   | cbor_wrapped_notification | .payload                                                                                                       |

  Scenario Outline: Kafka emitter serializes XML through JAQ native codec
    Given Kafka is running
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
        user_id I64,
        payload STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        payload string
      );
        CREATE WIRE JSON CODEC json_notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE JAQ XML CODEC xml_notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS
          ON EMITTING '{t: "notification", c: [{t: "user_id", c: [(.user_id | tostring)]}, {t: "payload", c: [.payload]}]}';
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING json_notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC EMITTER kafka_notifications FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING xml_notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42,"payload":"aligned"}
      """
    Then the observed broker receives a payload
      """
      user_id>42
      """
    And the last observed broker payload contains
      """
      notification>
      /user_id>
      payload>aligned
      /payload>
      /notification>
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Ingestor rejects emitting-only JAQ native codec
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "codec 'xml_notification_codec' cannot be used for decoding because it does not declare an ON INGESTION transformation"
      """
      CREATE SCHEMA notification (
        user_id I64,
        payload STRING
      );

      CREATE JAQ XML CODEC xml_notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS
          ON EMITTING '{t: "notification", c: [{t: "user_id", c: [(.user_id | tostring)]}, {t: "payload", c: [.payload]}]}';

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE VHOST edge http-invalid-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING xml_notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Emitter rejects ingestion-only JAQ native codec
    Given Kafka is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "codec 'json_notification_codec' cannot be used for encoding because it does not declare an ON EMITTING transformation"
      """
      CREATE SCHEMA notification (
        user_id I64,
        payload STRING
      );

      CREATE JAQ JSON CODEC json_notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };

      CREATE KAFKA TOPIC EMITTER kafka_notifications FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING json_notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka emitter and ingestor keep every digit of an F64 through a JAQ native <format> codec
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "readings_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( sensor I64, level F64, levels <levels_type> );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( sensor integer, level number, levels array );
      CREATE WIRE JSON CODEC exact_reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE JAQ <format> CODEC transforming_reading_codec TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.' ON EMITTING '.';
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY echoed_readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_endpoint ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR http_readings
        FROM readings_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING exact_reading_codec
        TO readings
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC EMITTER emitted_readings FROM readings
        TO kafka_main TOPIC 'readings_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING transforming_reading_codec
        INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC INGESTOR kafka_readings
        FROM kafka_main TOPIC 'readings_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'nervix_cucumber_readings_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING transforming_reading_codec
        TO echoed_readings
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION echoed_subscription TO echoed_readings;
      START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/readings"
      """
      {"sensor":7,"level":1.4000000000000001,"levels":[0.9999999999999999,90.33333333333333]}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "sensor":7 | "level":1.4000000000000001 | "levels":[0.9999999999999999,90.33333333333333]
      """

    Examples:
      | cluster_size | format | levels_type |
      | 1            | JSON   | VEC<F64>    |
      | 3            | JSON   | VEC<F64>    |
      | 1            | CBOR   | VEC<F64>    |
      | 3            | CBOR   | VEC<F64>    |

  # The decode rejection names the codec, then the format and the reader's failure once each. A YAML
  # scalar its tag cannot type is described by its position and tag, never by the scalar itself.
  Scenario Outline: A JAQ <format> codec that cannot read a payload names its format and the reader's failure once on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA reading ( user_id I64 );
      CREATE JAQ <format> CODEC reading_codec
        TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge jaq-read-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_endpoint ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor
        FROM readings_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION readings_subscription TO readings;
      START;
      """
    And http payload is posted to host "jaq-read-{{test_id}}.example.com" path "/readings"
      """
      <payload>
      """
    Then within "10s" the active session observes a server error
    And the last server error contains
      """
      codec 'reading_codec' refused the payload: failed to parse payload for codec 'reading_codec': failed to decode <format> payload: <cause> (input value 0)
      """
    And the last server error does not contain
      """
      secret
      """

    # A docstring starts with a line break, so the reader places the failure one byte and one line
    # after the payload's first character.
    Examples:
      | cluster_size | format | payload               | cause                                       |
      | 1            | JSON   | {"user_id": secret}   | byte offset 13: value expected              |
      | 3            | JSON   | {"user_id": secret}   | byte offset 13: value expected              |
      | 1            | YAML   | user_id: !!int secret | scalar at 2:15 is incompatible with tag int |
      | 3            | YAML   | user_id: !!int secret | scalar at 2:15 is incompatible with tag int |

  # The record's error names the emitter, the codec, then the format and the writer's failure once
  # each. The other record is still sent.
  Scenario Outline: A JAQ TOML codec that cannot write a record names its format and the writer's failure once on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (reading_id STRING, level I64);
      CREATE JAQ JSON CODEC readings_codec TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ TOML CODEC reading_body_codec TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS
          ON EMITTING 'if .reading_id == "2" then [.level] else {reading_id: .reading_id, level: .level} end';
      CREATE SCHEMA rejected_reading (
        reading_id STRING,
        error_code STRING,
        error_message STRING,
        operation STRING
      );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY rejected_readings SCHEMA rejected_reading UNPARAMETRIZED;
      CREATE VHOST edge jaq-write-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor
        FROM readings_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING readings_codec
        TO readings
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER readings_out FROM readings
        TO api
          METHOD 'POST'
          PATH '/readings'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING reading_body_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_readings
          SET reading_id = input.reading_id,
              error_code = error.class,
              error_message = error.message,
              operation = error.operation
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_readings_subscription TO rejected_readings;
      START;
      """
    And http payload is posted to host "jaq-write-{{test_id}}.example.com" path "/readings"
      """
      [{"reading_id":"1","level":3},{"reading_id":"2","level":41}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "reading_id":"2" | "error_code":"codec" | "operation":"encode" | emitter 'readings_out' failed to encode record: failed to encode payload for codec 'reading_body_codec': failed to encode TOML payload: TOML root must be an object
      """
    And HTTP receiver "api" eventually receives at least 1 requests
    And HTTP receiver "api" has captured exactly 1 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
