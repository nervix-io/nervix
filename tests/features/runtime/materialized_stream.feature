Feature: Materialized relay state
  Scenario Outline: Unparametrized materialized reports render the root branch locally and remotely
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA root_event (
        value STRING
      );

      CREATE WIRE JSON SCHEMA root_event_wire MODE STRICT (
        value string
      );

      CREATE WIRE JSON CODEC root_event_codec
        FROM WIRE SCHEMA root_event_wire
        TO SCHEMA root_event;

      CREATE RELAY root_state
        SCHEMA root_event
        UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE VHOST edge root-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT root_state_ingress
        ON edge
        PATH '/state';

      CREATE HTTP ENDPOINT INGESTOR root_state_ingestor
        FROM root_state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING root_event_codec
        TO root_state
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      START;
      """
    When http payload is posted to node "node-1" with host "root-state-{{test_id}}.example.com" path "/state"
      """
      {"value":"root-value"}
      """
    Then within "5s" node "<report_node>" eventually reports materialized state for relay "root_state" containing
      """
      {"branch":null,"fields":{"value":"root-value"}}
      """

    Examples:
      | cluster_size | report_node |
      | 1            | node-1      |
      | 3            | node-1      |
      | 3            | node-2      |
      | 3            | node-3      |

  Scenario Outline: Materialized reports spell the infinite floats a payload's numbers round to
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, value F32 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value number );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA reading_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_reading_tenant SCHEMA reading_tenant TTL 5m;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge readings-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM readings_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to node "node-1" with host "readings-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1e39}
      """
    And http payload is posted to node "node-1" with host "readings-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":-1e39}
      """
    And http payload is posted to node "node-1" with host "readings-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":0.5}
      """
    Then within "10s" node "<report_node>" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","value":"inf"}}
      """
    And within "10s" node "<report_node>" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","value":"-inf"}}
      """
    And within "10s" node "<report_node>" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","value":0.5}}
      """

    Examples:
      | cluster_size | report_node |
      | 1            | node-1      |
      | 3            | node-1      |
      | 3            | node-2      |

  Scenario Outline: Materialized relay state is resolved from the current branch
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
        tenant STRING,
        user_id I64,
        source STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        source string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_state_notifications SCHEMA tenant_branch TTL 5m;
        CREATE RELAY tenant_state
        SCHEMA notification
        PARAMETRIZED BY by_state_notifications
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_state_notifications;
        CREATE RELAY enriched_notifications SCHEMA notification PARAMETRIZED BY by_state_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT state_ingress
        ON edge
        PATH '/state';
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR state_notifications
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO tenant_state
        INHERIT ALL
        PARAMETRIZED BY by_state_notifications
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_notifications
        INHERIT ALL
        PARAMETRIZED BY by_state_notifications
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE DEDUPLICATOR enrich_notifications FROM incoming_notifications
        DEDUPLICATE ON input.user_id
        MAX TIME 10m
        PARAMETRIZED BY by_state_notifications
        USING MATERIALIZED STATE tenant_state REQUIRED WAIT
        TO enriched_notifications
        INHERIT ALL
        SET source = relay_state.tenant_state.source
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION enriched_notifications_subscription TO enriched_notifications;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-state"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"beta","user_id":2,"source":"beta-state"}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "tenant_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"source":"acme-state","tenant":"acme","user_id":1}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "tenant_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"source":"beta-state","tenant":"beta","user_id":2}}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":10,"source":"input"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"source":"acme-state","tenant":"acme","user_id":10}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","user_id":20,"source":"input"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"source":"beta-state","tenant":"beta","user_id":20}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"beta"}'
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":30,"source":"input"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"source":"acme-state","tenant":"acme","user_id":30}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Materialized dependencies resolve in written order after REQUIRED WAIT wakes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA dependency_event (
        tenant STRING,
        value STRING,
        first_value STRING OPTIONAL,
        second_value STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA dependency_event_wire MODE STRICT (
        tenant string,
        value string,
        first_value string OPTIONAL,
        second_value string OPTIONAL
      );
      CREATE WIRE JSON CODEC dependency_event_codec
        FROM WIRE SCHEMA dependency_event_wire
        TO SCHEMA dependency_event;
      CREATE SCHEMA dependency_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_dependency_tenant SCHEMA dependency_tenant TTL 5m;
      CREATE RELAY first_dependency_state
        SCHEMA dependency_event
        PARAMETRIZED BY by_dependency_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY second_dependency_state
        SCHEMA dependency_event
        PARAMETRIZED BY by_dependency_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY dependency_input
        SCHEMA dependency_event
        PARAMETRIZED BY by_dependency_tenant;
      CREATE RELAY dependency_output
        SCHEMA dependency_event
        PARAMETRIZED BY by_dependency_tenant;
      CREATE VHOST edge http-materialized-order-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT first_state_ingress ON edge PATH '/first-state';
      CREATE HTTP ENDPOINT second_state_ingress ON edge PATH '/second-state';
      CREATE HTTP ENDPOINT dependency_ingress ON edge PATH '/dependency-input';
      CREATE HTTP ENDPOINT INGESTOR first_state_ingestor
        FROM first_state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING dependency_event_codec
        TO first_dependency_state
          INHERIT ALL
          PARAMETRIZED BY by_dependency_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR second_state_ingestor
        FROM second_state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING dependency_event_codec
        TO second_dependency_state
          INHERIT ALL
          PARAMETRIZED BY by_dependency_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR dependency_ingestor
        FROM dependency_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING dependency_event_codec
        TO dependency_input
          INHERIT ALL
          PARAMETRIZED BY by_dependency_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE CLIENT PRODUCER INGESTOR dependency_acknowledged_ingestor
        FROM SCHEMA dependency_event
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TO dependency_input
          INHERIT ALL
          PARAMETRIZED BY by_dependency_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION resolve_dependencies
        FROM dependency_input
        PARAMETRIZED BY by_dependency_tenant
        USING MATERIALIZED STATE first_dependency_state REQUIRED WAIT
        USING MATERIALIZED STATE second_dependency_state REQUIRED SKIP
        TO dependency_output
          INHERIT ALL
          SET first_value = relay_state.first_dependency_state.value,
              second_value = relay_state.second_dependency_state.value
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION dependency_output_subscription TO dependency_output;
      START;
      """
    Given client "dependencies" is connected to the leader node
    When client "dependencies" opens producer "dependency-input" on ingestor "dependency_acknowledged_ingestor" expecting fields "tenant STRING, value STRING, first_value STRING OPTIONAL, second_value STRING OPTIONAL"
    When http payload is posted to node "node-1" with host "http-materialized-order-{{test_id}}.example.com" path "/dependency-input"
      """
      {"tenant":"acme","value":"input-acme"}
      """
    Then the relay subscription does not receive a payload within "300ms"
    When http payload is posted to node "node-1" with host "http-materialized-order-{{test_id}}.example.com" path "/second-state"
      """
      {"tenant":"acme","value":"second-acme"}
      """
    Then the relay subscription does not receive a payload within "300ms"
    When http payload is posted to node "node-1" with host "http-materialized-order-{{test_id}}.example.com" path "/first-state"
      """
      {"tenant":"acme","value":"first-acme"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"first_value":"first-acme","second_value":"second-acme","tenant":"acme","value":"input-acme"}
      """
    When producer "dependency-input" submits batch "beta-wait" with rows
      | tenant | value      | first_value | second_value |
      | beta   | input-beta |             |              |
    Then the relay subscription does not receive a payload within "300ms"
    When http payload is posted to node "node-1" with host "http-materialized-order-{{test_id}}.example.com" path "/first-state"
      """
      {"tenant":"beta","value":"first-beta"}
      """
    # Completion acknowledges REQUIRED SKIP before the later dependency is published.
    Then batch "beta-wait" completes
    Then the relay subscription does not receive a payload within "300ms"
    When http payload is posted to node "node-1" with host "http-materialized-order-{{test_id}}.example.com" path "/second-state"
      """
      {"tenant":"beta","value":"second-beta"}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is posted to node "node-1" with host "http-materialized-order-{{test_id}}.example.com" path "/dependency-input"
      """
      {"tenant":"acme","value":"input-acme-again"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"first_value":"first-acme","second_value":"second-acme","tenant":"acme","value":"input-acme-again"}
      """
    When producer "dependency-input" submits batch "beta-ready" with rows
      | tenant | value            | first_value | second_value |
      | beta   | input-beta-again |             |              |
    Then batch "beta-ready" completes
    And within "5s" the relay subscription receives a payload
      """
      {"first_value":"first-beta","second_value":"second-beta","tenant":"beta","value":"input-beta-again"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Materialized relays keep the latest value by message watermark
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
        user_id I64,
        amount I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        amount integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications
        SCHEMA notification PARAMETRIZED BY by_http_notifications
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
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
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42,"amount":1}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"user_id":42},"fields":{"amount":1,"user_id":42}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      kind: RELAY
      entity: notifications
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      owner: node-
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      replicas:
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42,"amount":2}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"user_id":42},"fields":{"amount":2,"user_id":42}}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: START resets materialized relay state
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
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications
        SCHEMA notification PARAMETRIZED BY by_http_notifications
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"user_id":42},"fields":{"user_id":42}}
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      START;
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      rows: 0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Expiration and recreation publish isolated materialized branch lifetimes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64,
        note STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        note string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 30s;
        CREATE RELAY notifications
        SCHEMA notification PARAMETRIZED BY by_http_notifications
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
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
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"note":"first","user_id":42}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"user_id":42},"fields":{"note":"first","user_id":42}}
      """
    And within "60s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      rows: 0
      """

    When http payloads are posted concurrently to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"note":"recreated-acme","user_id":42}
      {"note":"recreated-beta","user_id":43}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"user_id":42},"fields":{"note":"recreated-acme","user_id":42}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"user_id":43},"fields":{"note":"recreated-beta","user_id":43}}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Concurrent branch updates recover from one consistent columnar snapshot
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And a repeated text placeholder "bulk_blob" of 1500000 bytes is prepared
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64,
        source STRING,
        zblob STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        source string,
        zblob string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_tenant_notifications SCHEMA tenant_branch TTL 5m;
        CREATE RELAY tenant_state
        SCHEMA notification
        PARAMETRIZED BY by_tenant_notifications
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT state_ingress
        ON edge
        PATH '/state';
        CREATE HTTP ENDPOINT INGESTOR state_notifications
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 32MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO tenant_state
        INHERIT ALL
        PARAMETRIZED BY by_tenant_notifications
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-first","zblob":"x"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"globex","user_id":2,"source":"globex-first","zblob":"x"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","user_id":3,"source":"acme-second","zblob":"{{bulk_blob}}"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"globex","user_id":4,"source":"globex-second","zblob":"y"}
      """
    Then within "10s" node "node-1" eventually reports materialized state for relay "tenant_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"source":"acme-second","tenant":"acme","user_id":3},"field_prefixes":{"zblob":"aaaaaaaaaa"}}
      """
    And within "10s" node "node-1" eventually reports materialized state for relay "tenant_state" containing
      """
      {"branch":{"tenant":"globex"},"fields":{"source":"globex-second","tenant":"globex","user_id":4,"zblob":"y"}}
      """
    When the cluster is restarted
    Then within "30s" node "node-1" eventually reports materialized state for relay "tenant_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"source":"acme-second","tenant":"acme","user_id":3},"field_prefixes":{"zblob":"aaaaaaaaaa"}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "tenant_state" containing
      """
      {"branch":{"tenant":"globex"},"fields":{"source":"globex-second","tenant":"globex","user_id":4,"zblob":"y"}}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
