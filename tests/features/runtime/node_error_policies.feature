Feature: Emitter message errors
  Scenario Outline: Emitter message errors can be sent to an error relay
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE SCHEMA error_record (
        error_reference STRING,
        error_code STRING,
        error_message STRING,
        operation STRING,
        source_user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE RELAY error_stream SCHEMA error_record PARAMETRIZED BY by_http_notifications;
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
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PUSH EMITTER zeromq_notifications
        FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO error_stream
        SET error_reference = error.reference,
            error_code = error.class,
            error_message = error.message,
            operation = error.operation,
            source_user_id = input.user_id;
        CREATE SUBSCRIPTION error_stream_subscription TO error_stream;
        START;
      """
    And emitter "zeromq_notifications" enters fault mode
    And http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "error_message":"fault injector failed emitter 'zeromq_notifications'"
      """
    And the last relay subscription payload contains
      """
      "operation":"publish","source_user_id":42
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Route filter evaluation errors retain their structured operation
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA calculation (
        id STRING,
        numerator I64,
        denominator I64
      );
      CREATE SCHEMA calculation_error (
        source_id STRING,
        operation STRING
      );
      CREATE WIRE JSON SCHEMA calculation_wire MODE STRICT (
        id string,
        numerator integer,
        denominator integer
      );
      CREATE WIRE JSON CODEC calculation_codec
        FROM WIRE SCHEMA calculation_wire
        TO SCHEMA calculation;
      CREATE RELAY calculations SCHEMA calculation UNPARAMETRIZED;
      CREATE RELAY accepted_calculations SCHEMA calculation UNPARAMETRIZED;
      CREATE RELAY calculation_errors SCHEMA calculation_error UNPARAMETRIZED;
      CREATE VHOST edge filter-operation-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT calculation_ingress ON edge PATH '/calculations';
      CREATE HTTP ENDPOINT INGESTOR calculation_ingestor
        FROM calculation_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING calculation_codec
        TO calculations
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE JUNCTION filter_calculations
        FROM calculations
        UNPARAMETRIZED
        TO accepted_calculations
          INHERIT ALL
          WHERE output.numerator / output.denominator > 0
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO calculation_errors
            SET source_id = input.id,
                operation = error.operation;
      CREATE SUBSCRIPTION calculation_errors_subscription TO calculation_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "filter-operation-{{test_id}}.example.com" path "/calculations"
      """
      {"id":"divide-by-zero","numerator":10,"denominator":0}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "source_id":"divide-by-zero" | "operation":"route_where"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Attached emitter message errors can be ignored without replaying the source message
    Given Kafka is running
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
        CREATE KAFKA TOPIC EMITTER kafka_forward
        FROM notifications
        TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR DROP;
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
