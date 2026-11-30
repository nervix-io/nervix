Feature: Domain lifecycle
  Scenario Outline: Explicit transactions execute multiple commands as one request
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When this Plexus command request is executed on the leader node
      """
      BEGIN;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE SCHEMA notification (
        user_id I64
      );
      COMMIT
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY notifications
      """
    Then the last command output contains
      """
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA notification
      """
    Then the last command output contains
      """
      CREATE SCHEMA notification (
        user_id I64
      );
      """
    When this Plexus command request is executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA zip_code (
        zip_code U64,
        latitude F64,
        longitude F64,
        city STRING,
        state STRING,
        county STRING
      );
      CREATE SCHEMA zip_code2 (
        zip_code U64,
        latitude F64,
        longitude F64,
        city STRING,
        state STRING,
        county STRING
      );
      COMMIT
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Domain commands isolate session context and drive a replicated clock
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 200ms SKEW 1s;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64
      );
      SHOW CREATE SCHEMA notification;
      """
    Then the last command output contains
      """
      CREATE SCHEMA notification (
        user_id I64
      );
      """
    When these Plexus commands are executed on the leader node
      """
      START AT '2026-04-07T00:00:00Z' TIME RATE 4.0;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Running"
    And node "node-1" eventually reports status containing "{{domain}} status=Running pace=PACED period=200ms skew=1s"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Stopped pace=PACED"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Unpaced domains ingest without a domain clock
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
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
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m;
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
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Stopped pace=UNPACED"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ingest" and fails
      """
      {"user_id":42}
      """
    Then the relay subscription does not receive a payload within "1s"
    And node "node-1" eventually reports status containing "{{domain}} status=Stopped pace=UNPACED"
    When these Plexus commands are executed
      """
      START;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Running pace=UNPACED"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":42}
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Stopped unpaced domains do not start implicitly from Kafka traffic
    Given Kafka is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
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
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Stopped pace=UNPACED"
    When Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the relay subscription does not receive a payload within "1s"
    And node "node-1" eventually reports status containing "{{domain}} status=Stopped pace=UNPACED"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Stopped unpaced domains do not start implicitly from websocket traffic
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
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
        CREATE IF NOT EXISTS PARAMETRIZER by_ws_notifications SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_ws_notifications;
        CREATE VHOST edge ws-{{test_id}}.example.com;
        CREATE WEBSOCKETS ENDPOINT ws_notifications_endpoint
        ON edge
        PATH '/ws';
        CREATE WEBSOCKETS ENDPOINT INGESTOR ws_notifications
        FROM ws_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_ws_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Stopped pace=UNPACED"
    When websocket message is published to host "ws-{{test_id}}.example.com" path "/ws" and fails
      """
      {"user_id":42}
      """
    Then the relay subscription does not receive a payload within "1s"
    And node "node-1" eventually reports status containing "{{domain}} status=Stopped pace=UNPACED"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Stopping without an active domain is rejected instead of aborting the request
    Given a <cluster_size> node nervix cluster is started
    And the active domain is ""
    When these Plexus commands fail with "no active domain selected"
      """
      STOP
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
