Feature: Domain-paced emitter cadence
  @domain_emitter_cadence
  Scenario Outline: Emitter cadence follows logical time while retry and ACK deadlines remain physical
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And Kafka topic "emitter_cadence_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge emitter-cadence-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT emitter_cadence_endpoint
        ON edge
        PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR emitter_cadence_ingestor
        FROM emitter_cadence_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC EMITTER kafka_cadence FROM notifications TO kafka_main TOPIC 'emitter_cadence_out_{{test_id}}' MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 20s MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START AT '2000-01-01T00:00:00Z' TIME RATE 20.0;
      """
    And http payload is posted to host "emitter-cadence-{{test_id}}.example.com" path "/events"
      """
      {"user_id":1,"action":"paced"}
      """
    Then within "4s" the observed broker receives payloads
      """
      {"user_id":1,"action":"paced"}
      """
    When emitter "kafka_cadence" enters stall mode
    And http payload is posted to host "emitter-cadence-{{test_id}}.example.com" path "/events"
      """
      {"user_id":2,"action":"retried"}
      """
    Then within "5s" DESCRIBE EMITTER "kafka_cadence" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the observed broker does not receive a payload within "500ms"
    When emitter "kafka_cadence" leaves stall mode
    Then within "4s" the observed broker receives payloads
      """
      {"user_id":2,"action":"retried"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_emitter_cadence
  Scenario Outline: Slow domain time holds an emitter flush until a force flush drains it
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And Kafka topic "emitter_hold_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge emitter-hold-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT emitter_hold_endpoint
        ON edge
        PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR emitter_hold_ingestor
        FROM emitter_hold_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC EMITTER kafka_hold FROM notifications TO kafka_main TOPIC 'emitter_hold_out_{{test_id}}' MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START AT '2000-01-01T00:00:00Z' TIME RATE 0.01;
      """
    And http payload is posted to host "emitter-hold-{{test_id}}.example.com" path "/events"
      """
      {"user_id":7,"action":"held"}
      """
    Then the observed broker does not receive a payload within "2s"
    When these Plexus commands are executed
      """
      ALTER HTTP ENDPOINT INGESTOR emitter_hold_ingestor SET QUIESCE BUFFER MAX SIZE 2MiB RESPOND IMMEDIATE;
      """
    Then within "10s" the observed broker receives payloads
      """
      {"user_id":7,"action":"held"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_emitter_cadence
  Scenario Outline: Emitter FLUSH IMMEDIATE keeps its physical minimum in a slow domain
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And Kafka topic "emitter_immediate_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge emitter-immediate-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT emitter_immediate_endpoint
        ON edge
        PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR emitter_immediate_ingestor
        FROM emitter_immediate_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC EMITTER kafka_immediate FROM notifications TO kafka_main TOPIC 'emitter_immediate_out_{{test_id}}' MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START AT '2000-01-01T00:00:00Z' TIME RATE 0.01;
      """
    And http payload is posted to host "emitter-immediate-{{test_id}}.example.com" path "/events"
      """
      {"user_id":9,"action":"immediate"}
      """
    Then within "5s" the observed broker receives payloads
      """
      {"user_id":9,"action":"immediate"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_emitter_cadence
  Scenario Outline: Iceberg commits one COMMIT EACH after the flush that staged the rows, on domain logical time
    Given Iceberg dependencies are running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "cadence_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/cadence_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge iceberg-cadence-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT iceberg_cadence_endpoint
        ON edge
        PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR iceberg_cadence_ingestor
        FROM iceberg_cadence_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_cadence FROM notifications TO s3_main TABLE 'cadence_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/cadence_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 40s MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } <batch> FLUSH EACH 40s MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START AT '2000-01-01T00:00:00Z' TIME RATE 20.0;
      """
    # The flush and the commit cadence bound the emitter's hold from above only: a node that
    # applies a newer runtime revision during the hold, as every node does after a failover,
    # flushes the emitter early.
    And the runtime revision each node applied is recorded
    And http payload is posted to host "iceberg-cadence-{{test_id}}.example.com" path "/events"
      """
      {"user_id":11,"action":"paced"}
      """
    # At TIME RATE 20 each 40s boundary lasts two physical seconds. The flush stages the row two
    # seconds after it arrives and its commit cadence starts there, so the row reaches the table no
    # sooner than four seconds after it was posted, and long before the 80 seconds the two
    # boundaries would take on the physical clock. BATCH divides the staged rows into data files
    # and leaves both boundaries where they are.
    Then within "30s" the Iceberg table "cadence_notifications_{{test_id}}" contains a row no sooner than "4s" after it was published, unless a node applied a newer runtime revision
      """
      {"user_id":11,"action":"paced"}
      """

    Examples:
      | cluster_size | batch                              |
      | 1            |                                    |
      | 3            |                                    |
      | 1            | BATCH MAX MESSAGES 2 MAX SIZE 1MiB |
      | 3            | BATCH MAX MESSAGES 2 MAX SIZE 1MiB |

  @domain_emitter_cadence
  Scenario Outline: A stalled emitter keeps its upstream acknowledgement alive on the physical clock
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And Kafka topic "ack_keepalive_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "ack_keepalive_out_{{test_id}}" is observed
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
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'ack_keepalive_in_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 500ms RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications TO kafka_main TOPIC 'ack_keepalive_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START AT '2000-01-01T00:00:00Z' TIME RATE 0.01;
      """
    And emitter "kafka_forward" enters stall mode
    And Kafka message is published to topic "ack_keepalive_in_{{test_id}}"
      """
      {"user_id":77}
      """
    # The stalled emitter reports this only once it holds the record, so the stall below outlasts
    # the source's ACK TIMEOUT with the record in the emitter rather than still on its way there.
    Then within "5s" DESCRIBE EMITTER "kafka_forward" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the observed broker does not receive a payload within "1200ms"
    When emitter "kafka_forward" leaves stall mode
    Then within "4s" the observed broker receives payloads
      """
      {"user_id":77}
      """
    And the observed broker does not receive a payload within "1200ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
