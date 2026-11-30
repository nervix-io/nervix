Feature: Reingestor repartitioning
  @reingestor_parametrization
  Scenario Outline: A reingestor cannot send records back into any input parametrization
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER web_by_tenant SCHEMA tenant_key TTL 5m;
      CREATE PARAMETRIZER store_by_tenant SCHEMA tenant_key TTL 5m;
      CREATE RELAY web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      CREATE RELAY store_orders SCHEMA order_event PARAMETRIZED BY store_by_tenant;
      CREATE RELAY routed_web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      """
    When these Plexus commands fail with "reingestor 'route_orders' cannot use parametrization 'web_by_tenant' for both input relay 'web_orders' and output relay 'routed_web_orders'"
      """
      CREATE REINGESTOR route_orders FROM <inputs>
        TO routed_web_orders INHERIT ALL
        PARAMETRIZED BY web_by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG;
      """

    Examples:
      | cluster_size | inputs                   |
      | 1            | web_orders               |
      | 3            | web_orders               |
      | 1            | store_orders, web_orders |
      | 3            | store_orders, web_orders |

  @reingestor_parametrization
  Scenario Outline: Reingestor alterations cannot introduce an input and output parametrization match
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER web_by_tenant SCHEMA tenant_key TTL 5m;
      CREATE PARAMETRIZER store_by_tenant SCHEMA tenant_key TTL 5m;
      CREATE RELAY web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      CREATE RELAY store_orders SCHEMA order_event PARAMETRIZED BY store_by_tenant;
      CREATE RELAY routed_web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      CREATE RELAY routed_store_orders SCHEMA order_event PARAMETRIZED BY store_by_tenant;
      CREATE REINGESTOR route_orders FROM store_orders
        TO routed_web_orders INHERIT ALL
        PARAMETRIZED BY web_by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG;
      """
    When these Plexus commands fail with "reingestor 'route_orders' cannot use parametrization 'web_by_tenant' for both input relay 'web_orders' and output relay 'routed_web_orders'"
      """
      ALTER REINGESTOR route_orders ADD FROM web_orders;
      """
    And these Plexus commands fail with "reingestor 'route_orders' cannot use parametrization 'store_by_tenant' for both input relay 'store_orders' and output relay 'routed_store_orders'"
      """
      ALTER REINGESTOR route_orders
        ADD ROUTE TO routed_store_orders INHERIT ALL
          PARAMETRIZED BY store_by_tenant SET tenant = input.tenant
          FLUSH IMMEDIATE ON MESSAGE ERROR LOG,
        DROP ROUTE TO routed_web_orders;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE REINGESTOR route_orders;
      """
    Then the last command output contains
      """
      CREATE REINGESTOR route_orders
        FROM store_orders
        ATTACHED
        TO routed_web_orders
          INHERIT ALL
          PARAMETRIZED BY web_by_tenant SET tenant = input.tenant
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @reingestor_parametrization
  Scenario Outline: Distinct parametrizations with equal schemas compute keys for interleaved inputs
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (tenant STRING, marker STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER web_by_tenant SCHEMA tenant_key TTL 5m;
      CREATE PARAMETRIZER store_by_tenant SCHEMA tenant_key TTL 5m;
      CREATE PARAMETRIZER combined_by_tenant SCHEMA tenant_key TTL 5m;
      CREATE RELAY web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      CREATE RELAY store_orders SCHEMA order_event PARAMETRIZED BY store_by_tenant;
      CREATE RELAY combined_orders SCHEMA order_event PARAMETRIZED BY combined_by_tenant;
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (tenant string, marker string);
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE VHOST edge http-{{test_id}}-reingestor-orders.example.com;
      CREATE HTTP ENDPOINT web_endpoint ON edge PATH '/web';
      CREATE HTTP ENDPOINT store_endpoint ON edge PATH '/store';
      CREATE HTTP ENDPOINT INGESTOR web_ingest FROM web_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO web_orders INHERIT ALL
        PARAMETRIZED BY web_by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR store_ingest FROM store_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO store_orders INHERIT ALL
        PARAMETRIZED BY store_by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE REINGESTOR combine_orders FROM web_orders, store_orders
        TO combined_orders INHERIT ALL
        PARAMETRIZED BY combined_by_tenant SET tenant = LOWER(input.tenant)
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION combined_subscription TO combined_orders;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-reingestor-orders.example.com" path "/web"
      """
      {"tenant":"acme","marker":"first"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"marker":"first","tenant":"acme"}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    When http payload is posted to host "http-{{test_id}}-reingestor-orders.example.com" path "/store"
      """
      {"tenant":"BETA","marker":"second"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"marker":"second","tenant":"BETA"}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"beta"}'
    When http payload is posted to host "http-{{test_id}}-reingestor-orders.example.com" path "/web"
      """
      {"tenant":"GAMMA","marker":"third"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"marker":"third","tenant":"GAMMA"}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"gamma"}'
    When http payload is posted to host "http-{{test_id}}-reingestor-orders.example.com" path "/store"
      """
      {"tenant":"acme","marker":"fourth"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"marker":"fourth","tenant":"acme"}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Reingestor evaluates branch construction through the VM and changes grouping
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m;
        CREATE RELAY tenant_notifications SCHEMA notification PARAMETRIZED BY by_tenant_partition;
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
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = LOWER(CASE
          WHEN message.user_id = 42 THEN message.tenant
          ELSE 'fallback'
        END)
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION tenant_notifications_subscription TO tenant_notifications;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"ACME","user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "tenant":"ACME","user_id":42
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @reingestor_fan_in
  Scenario Outline: Branch collapse feeds subscriptions, reingestors, and emitters
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_user_id_branch TTL 5m;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;

      CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m;
      CREATE RELAY tenant_notifications SCHEMA notification PARAMETRIZED BY by_tenant_partition;

      CREATE VHOST edge http-{{test_id}}-fan-in.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest'; CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG; CREATE REINGESTOR tenant_partition FROM notifications
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;

      CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false'
        };

      CREATE ZEROMQ PUSH EMITTER ingestor_notifications_out FROM notifications TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE SUBSCRIPTION notifications_subscription TO notifications WHERE user_id = 1;
      CREATE SUBSCRIPTION tenant_notifications_subscription TO tenant_notifications WHERE user_id = 2;
      START;
      """
    And http payload is posted to host "http-{{test_id}}-fan-in.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":1}
      """
    And http payload is posted to host "http-{{test_id}}-fan-in.example.com" path "/ingest"
      """
      {"tenant":"beta","user_id":2}
      """
    And http payload is posted to host "http-{{test_id}}-fan-in.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":2}
      """
    Then the observed broker receives a payload
      """
      "user_id":
      """
    Then within "5s" the relay subscription receives payloads
      """
      "tenant":"acme","user_id":1
      "tenant":"beta","user_id":2
      "tenant":"acme","user_id":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @unparametrized_direct_fanout
  Scenario Outline: Unparametrized relay fan-out feeds subscriptions, reingestors, and emitters directly
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY copied_notifications SCHEMA notification UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}-direct-fanout.example.com;
      CREATE HTTP ENDPOINT http_notifications_endpoint ON edge PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE REINGESTOR copy_notifications FROM notifications
        TO copied_notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;

      CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false'
        };

      CREATE ZEROMQ PUSH EMITTER ingestor_notifications_out FROM notifications TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE SUBSCRIPTION copied_notifications_subscription TO copied_notifications;
      START;
      """
    And http payload is posted to host "http-{{test_id}}-direct-fanout.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":7}
      """
    Then the observed broker receives a payload
      """
      "tenant":"acme","user_id":7
      """
    Then the relay subscription receives a payload
      """
      "tenant":"acme","user_id":7
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Kafka ACK SEQUENTIAL replays on default attached reingestor branch failure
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
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA tenant_user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m;
        CREATE RELAY tenant_notifications SCHEMA notification PARAMETRIZED BY by_tenant_partition;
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
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM tenant_notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"tenant":"acme","user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "tenant":"acme","user_id":42
      """
    And within "2s" the relay subscription receives payloads
      """
      "tenant":"acme","user_id":42
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Kafka ACK SEQUENTIAL ignores detached reingestor branch failures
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
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA tenant_user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m;
        CREATE RELAY tenant_notifications SCHEMA notification PARAMETRIZED BY by_tenant_partition;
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
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        DETACHED
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM tenant_notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "notifications_{{test_id}}"
      """
      {"tenant":"acme","user_id":43}
      """
    Then the relay subscription receives a payload
      """
      "tenant":"acme","user_id":43
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Reingestor routes read defaulted materialized state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64,
        note STRING OPTIONAL
      );
        CREATE SCHEMA preference (
        tenant STRING,
        user_id I64,
        theme STRING,
        hint STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        note string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_reingest_default SCHEMA tenant_user_id_branch TTL 5m;
        CREATE RELAY default_preferences
        SCHEMA preference PARAMETRIZED BY by_reingest_default
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_reingest_default;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_reingest_default_out SCHEMA tenant_branch TTL 5m;
        CREATE RELAY tenant_notifications SCHEMA notification PARAMETRIZED BY by_reingest_default_out;
        CREATE VHOST edge http-reingest-default-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/reingest-default';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_reingest_default
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        USING MATERIALIZED STATE default_preferences DEFAULT { tenant = "unknown", user_id = 0, theme = "system", hint = "unset" }
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_reingest_default_out
        SET tenant = relay_state.default_preferences.theme
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION tenant_notifications_subscription TO tenant_notifications;
        START;
      """
    When http payload is posted to node "node-1" with host "http-reingest-default-{{test_id}}.example.com" path "/reingest-default"
      """
      {"tenant":"ACME","user_id":42,"note":"incoming"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"note":"incoming","tenant":"ACME","user_id":42}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"system"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @reingestor_node_filter
  Scenario Outline: Reingestor source and node filters drop input before its routes construct a branch
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, sensor STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, sensor string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_reading_tenant SCHEMA tenant_branch TTL 5m;
      CREATE IF NOT EXISTS SCHEMA sensor_branch ( sensor STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_reading_sensor SCHEMA sensor_branch TTL 5m;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY sensor_readings SCHEMA reading PARAMETRIZED BY by_reading_sensor;
      CREATE VHOST edge http-{{test_id}}-reingestor-filters.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings
        INHERIT ALL
        PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE REINGESTOR sensor_partition
        FROM readings WHERE input.sensor != 'ignored'
        FILTER WHERE input.value > 10
        TO sensor_readings
        INHERIT ALL
        PARAMETRIZED BY by_reading_sensor
        SET sensor = message.sensor
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION sensor_readings_subscription TO sensor_readings;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-reingestor-filters.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"s1","value":1}
      """
    And http payload is posted to host "http-{{test_id}}-reingestor-filters.example.com" path "/readings"
      """
      {"tenant":"beta","sensor":"ignored","value":50}
      """
    Then the relay subscription does not receive a payload within "3s"
    When http payload is posted to host "http-{{test_id}}-reingestor-filters.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"s2","value":20}
      """
    And http payload is posted to host "http-{{test_id}}-reingestor-filters.example.com" path "/readings"
      """
      {"tenant":"beta","sensor":"s1","value":30}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "sensor":"s2" | "tenant":"acme" | "value":20
      "sensor":"s1" | "tenant":"beta" | "value":30
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
