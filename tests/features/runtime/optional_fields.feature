Feature: Optional fields
  Scenario Outline: HTTP endpoint ingestor preserves optional fields when omitted or null
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        active BOOL OPTIONAL,
        amount I64 OPTIONAL,
        raw STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        active boolean OPTIONAL,
        amount integer OPTIONAL,
        raw string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      <payload>
      """
    Then the relay subscription receives a payload
      """
      <expected_fragment>
      """
    And the last relay subscription payload contains key fragment '<expected_key>'
    And the last relay subscription payload does not contain "active\""
    And the last relay subscription payload does not contain "amount\""
    And the last relay subscription payload does not contain "raw\""

    Examples:
      | cluster_size | replica_count | payload                                                  | expected_fragment | expected_key      |
      | 1            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 1             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 1            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 1             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |

  Scenario Outline: Kafka ingestor preserves optional fields when omitted or null
    Given Kafka is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        active BOOL OPTIONAL,
        amount I64 OPTIONAL,
        raw STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        active boolean OPTIONAL,
        amount integer OPTIONAL,
        raw string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST INSTANCES 1 MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    When Kafka message is published to topic "notifications_{{test_id}}"
      """
      <payload>
      """
    Then Kafka consumer group "nervix_cucumber_{{test_id}}" eventually has 1 consumers
    And the relay subscription receives a payload
      """
      <expected_fragment>
      """
    And the last relay subscription payload contains key fragment '<expected_key>'
    And the last relay subscription payload does not contain "active\""
    And the last relay subscription payload does not contain "amount\""
    And the last relay subscription payload does not contain "raw\""

    Examples:
      | cluster_size | replica_count | payload                                                  | expected_fragment | expected_key      |
      | 1            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 1             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 1            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 1             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |

  Scenario Outline: Websocket endpoint ingestor preserves optional fields when omitted or null
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        active BOOL OPTIONAL,
        amount I64 OPTIONAL,
        raw STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        active boolean OPTIONAL,
        amount integer OPTIONAL,
        raw string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_ws_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And websocket message is published to host "ws-{{test_id}}.example.com" path "/ws"
      """
      <payload>
      """
    Then the relay subscription receives a payload
      """
      <expected_fragment>
      """
    And the last relay subscription payload contains key fragment '<expected_key>'
    And the last relay subscription payload does not contain "active\""
    And the last relay subscription payload does not contain "amount\""
    And the last relay subscription payload does not contain "raw\""

    Examples:
      | cluster_size | replica_count | payload                                                  | expected_fragment | expected_key      |
      | 1            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 1             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 1            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 1             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |

  Scenario Outline: ZeroMQ ingestor preserves optional fields when omitted or null
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        active BOOL OPTIONAL,
        amount I64 OPTIONAL,
        raw STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        active boolean OPTIONAL,
        amount integer OPTIONAL,
        raw string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_zeromq_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_zeromq_notifications;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_ingest_addr}}',
          'bind' = 'true',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_zeromq_notifications
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And ZeroMQ message is published
      """
      <payload>
      """
    Then the relay subscription receives a payload
      """
      <expected_fragment>
      """
    And the last relay subscription payload contains key fragment '<expected_key>'
    And the last relay subscription payload does not contain "active\""
    And the last relay subscription payload does not contain "amount\""
    And the last relay subscription payload does not contain "raw\""

    Examples:
      | cluster_size | replica_count | payload                                                  | expected_fragment | expected_key      |
      | 1            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 0             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 3            | 1             | {"tenant":"acme"}                                        | "tenant":"acme"   | {"tenant":"acme"} |
      | 1            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 0             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
      | 3            | 1             | {"tenant":"beta","active":null,"amount":null,"raw":null} | "tenant":"beta"   | {"tenant":"beta"} |
