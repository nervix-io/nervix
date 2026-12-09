Feature: Reingestor repartitioning
  @reingestor_parametrization
  Scenario Outline: A reingestor cannot send records back into any input parametrization
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER web_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER store_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      CREATE RELAY store_orders SCHEMA order_event PARAMETRIZED BY store_by_tenant;
      CREATE RELAY routed_web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      """
    When these Plexus commands fail with "reingestor 'route_orders' cannot use parametrization 'web_by_tenant' for both input relay 'web_orders' and output relay 'routed_web_orders'"
      """
      CREATE REINGESTOR route_orders FROM <inputs>
        TO routed_web_orders INHERIT ALL
        PARAMETRIZED BY web_by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE;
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
      CREATE PARAMETRIZER web_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER store_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      CREATE RELAY store_orders SCHEMA order_event PARAMETRIZED BY store_by_tenant;
      CREATE RELAY routed_web_orders SCHEMA order_event PARAMETRIZED BY web_by_tenant;
      CREATE RELAY routed_store_orders SCHEMA order_event PARAMETRIZED BY store_by_tenant;
      CREATE REINGESTOR route_orders FROM store_orders
        TO routed_web_orders INHERIT ALL
        PARAMETRIZED BY web_by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE;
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
          FLUSH IMMEDIATE,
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
          FLUSH IMMEDIATE;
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
      CREATE PARAMETRIZER web_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER store_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER combined_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR store_ingest FROM store_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO store_orders INHERIT ALL
        PARAMETRIZED BY store_by_tenant SET tenant = input.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE REINGESTOR combine_orders FROM web_orders, store_orders
        TO combined_orders INHERIT ALL
        PARAMETRIZED BY combined_by_tenant SET tenant = LOWER(input.tenant)
        FLUSH IMMEDIATE;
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

  @reingestor_parametrization
  Scenario Outline: A reingestor reports only the row whose parametrization fails
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_row (id STRING, tenant STRING, amount I64, divisor I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA bucket_key (bucket I64);
      CREATE SCHEMA key_failure (
        failed_id STRING, error_class STRING, operation STRING, reason STRING, amount I64 OPTIONAL
      );
      CREATE PARAMETRIZER orders_by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER orders_by_bucket SCHEMA bucket_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming_orders SCHEMA order_row PARAMETRIZED BY orders_by_tenant;
      CREATE RELAY routed_orders SCHEMA order_row PARAMETRIZED BY orders_by_bucket;
      CREATE RELAY failed_keys SCHEMA key_failure PARAMETRIZED BY orders_by_tenant;
      CREATE JAQ JSON CODEC orders_codec TO SCHEMA order_row
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE VHOST routes_host routes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_endpoint ON routes_host PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR orders_ingestor
        FROM orders_endpoint MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING orders_codec
        TO incoming_orders INHERIT ALL
        PARAMETRIZED BY orders_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE REINGESTOR route_orders FROM incoming_orders ATTACHED
        TO routed_orders INHERIT id, tenant, divisor SET amount = input.amount * 2
        PARAMETRIZED BY orders_by_bucket SET bucket = message.amount / message.divisor
        FLUSH IMMEDIATE
        ON EVALUATION ERROR SEND TO failed_keys
          SET failed_id = input.id, error_class = error.class, operation = error.operation,
              reason = error.message, amount = partial_output.amount;
      CREATE SUBSCRIPTION routed_orders_subscription TO routed_orders;
      CREATE SUBSCRIPTION failed_keys_subscription TO failed_keys;
      START;
      """
    And endpoint request "mixed orders" is posted on node "node-1" host "routes-{{test_id}}.example.com" path "/orders"
      """
      [
        {"id":"north-first","tenant":"north","amount":5,"divisor":5},
        {"id":"south","tenant":"south","amount":8,"divisor":4},
        {"id":"north-bad","tenant":"north","amount":9,"divisor":0},
        {"id":"north-last","tenant":"north","amount":9,"divisor":3}
      ]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"bucket":2} | "id":"north-first" | "amount":10
      key={"bucket":4} | "id":"south" | "amount":16
      key={"tenant":"north"} | "failed_id":"north-bad" | "error_class":"evaluation" | "operation":"parametrization" | "reason":"parametrization failed with division_by_zero | "amount":18
      key={"bucket":6} | "id":"north-last" | "amount":18
      """
    And endpoint request "mixed orders" answers HTTP 200 with "completed" cause "none"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="reingestor"
      node="route_orders"
      class="evaluation"
      operation="parametrization"
      """
    And the relay subscription does not receive a payload within "1s"
    When endpoint request "mixed errors" is posted on node "node-1" host "routes-{{test_id}}.example.com" path "/orders"
      """
      [
        {"id":"north-key-error","tenant":"north","amount":9,"divisor":0},
        {"id":"north-value-error","tenant":"north","amount":9223372036854775807,"divisor":1}
      ]
      """
    Then within "30s" the relay subscription receives payloads in order
      """
      "failed_id":"north-key-error"
      "failed_id":"north-value-error"
      """
    And the last relay subscription payload contains
      """
      "operation":"set"
      """
    And endpoint request "mixed errors" answers HTTP 200 with "completed" cause "none"
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Reingestor computes new branch keys through the VM and changes grouping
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
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = LOWER(CASE
          WHEN message.user_id = 42 THEN message.tenant
          ELSE 'fallback'
        END)
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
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

      CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;

      CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        ON GENERAL ERROR LOG; CREATE REINGESTOR tenant_partition FROM notifications
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };

      CREATE ZEROMQ PUSH EMITTER ingestor_notifications_out FROM notifications TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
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
        ON GENERAL ERROR LOG;

      CREATE REINGESTOR copy_notifications FROM notifications
        TO copied_notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };

      CREATE ZEROMQ PUSH EMITTER ingestor_notifications_out FROM notifications TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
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
    And Kafka topic "notifications_out_{{test_id}}" exists with 1 partitions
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
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA tenant_user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM tenant_notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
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
    And Kafka topic "notifications_out_{{test_id}}" exists with 1 partitions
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
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA tenant_user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant_partition SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        DETACHED
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant_partition
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM tenant_notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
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
        CREATE IF NOT EXISTS PARAMETRIZER by_reingest_default SCHEMA tenant_user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY default_preferences
        SCHEMA preference PARAMETRIZED BY by_reingest_default
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_reingest_default;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_reingest_default_out SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        ON GENERAL ERROR LOG;
        CREATE REINGESTOR tenant_partition FROM notifications
        USING MATERIALIZED STATE default_preferences DEFAULT { tenant = "unknown", user_id = 0, theme = "system", hint = "unset" }
        TO tenant_notifications
        INHERIT ALL
        PARAMETRIZED BY by_reingest_default_out
        SET tenant = relay_state.default_preferences.theme
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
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
      CREATE IF NOT EXISTS PARAMETRIZER by_reading_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE IF NOT EXISTS SCHEMA sensor_branch ( sensor STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_reading_sensor SCHEMA sensor_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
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
        ON GENERAL ERROR LOG;
      CREATE REINGESTOR sensor_partition
        FROM readings WHERE input.sensor != 'ignored'
        FILTER WHERE input.value > 10
        TO sensor_readings
        INHERIT ALL
        PARAMETRIZED BY by_reading_sensor
        SET sensor = message.sensor
        FLUSH IMMEDIATE;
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
