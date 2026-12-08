Feature: Reorderer
  Scenario Outline: Reorderer preserves ordered output while fanning batches across routes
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
        sequence I64,
        payload STRING
      );
        CREATE JAQ JSON CODEC notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE RELAY ordered_notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE RELAY filtered_notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
        CREATE REORDERER order_notifications
        FROM incoming_notifications
        BY input.sequence
        MAX TIME 10s
        PARAMETRIZED BY by_http_notifications
        TO ordered_notifications
        INHERIT ALL
        FLUSH EACH 2s MAX BATCH SIZE 1MiB
        TO filtered_notifications
        INHERIT ALL
        WHERE sequence < 0
        FLUSH EACH 2s MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ordered_notifications_subscription TO ordered_notifications WHERE tenant = 'acme';
        CREATE SUBSCRIPTION filtered_notifications_subscription TO filtered_notifications WHERE tenant = 'acme';
        START;
      """
    # Keep every ordering key in one unfolded input batch.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      [
        {"tenant":"acme","sequence":3,"payload":"third"},
        {"tenant":"acme","sequence":1,"payload":"first"},
        {"tenant":"acme","sequence":2,"payload":"second"}
      ]
      """
    Then within "5s" the relay subscription receives a payload
      """
      "payload":"first"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    Then the relay subscription receives a payload
      """
      "payload":"second"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    Then the relay subscription receives a payload
      """
      "payload":"third"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Reorderer evaluates BY function calls through the VM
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
        category STRING,
        priority I32,
        payload STRING
      );
        CREATE JAQ JSON CODEC notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE RELAY ordered_notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
        CREATE REORDERER order_notifications
        FROM incoming_notifications
        BY lower(trim(input.category)), abs(input.priority)
        MAX TIME 10s
        PARAMETRIZED BY by_http_notifications
        TO ordered_notifications
        INHERIT ALL
        FLUSH EACH 2s MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ordered_notifications_subscription TO ordered_notifications WHERE tenant = 'acme';
        START;
      """
    # Keep every ordering key in one unfolded input batch.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      [
        {"tenant":"acme","category":" B ","priority":-1,"payload":"b-low"},
        {"tenant":"acme","category":"a","priority":-5,"payload":"a-high"},
        {"tenant":"acme","category":" A ","priority":-2,"payload":"a-low"},
        {"tenant":"acme","category":"b","priority":-3,"payload":"b-high"}
      ]
      """
    Then within "5s" the relay subscription receives a payload
      """
      "payload":"a-low"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    Then the relay subscription receives a payload
      """
      "payload":"a-high"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    Then the relay subscription receives a payload
      """
      "payload":"b-low"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    Then the relay subscription receives a payload
      """
      "payload":"b-high"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario: Reorderer rejects global error policy
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "found GENERAL"
      """
      CREATE SCHEMA notification (
        tenant STRING,
        sequence I64
      );
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_order_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_order_notifications;
        CREATE RELAY ordered_notifications SCHEMA notification PARAMETRIZED BY by_order_notifications;
        CREATE REORDERER order_notifications
        FROM incoming_notifications
        BY input.sequence
        MAX TIME 10s
        PARAMETRIZED BY by_order_notifications
        TO ordered_notifications
        INHERIT ALL
        FLUSH EACH 2s MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      """

  Scenario Outline: Reorderer routes read defaulted materialized state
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
        sequence I64,
        payload STRING,
        note STRING OPTIONAL
      );
        CREATE SCHEMA preference (
        tenant STRING,
        theme STRING,
        hint STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        sequence integer,
        payload string,
        note string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_reorder_default SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY default_preferences
        SCHEMA preference PARAMETRIZED BY by_reorder_default
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_reorder_default;
        CREATE RELAY ordered_notifications SCHEMA notification PARAMETRIZED BY by_reorder_default;
        CREATE VHOST edge http-reorder-default-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/reorder-default';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_notifications
        INHERIT ALL
        PARAMETRIZED BY by_reorder_default
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
        CREATE REORDERER order_notifications
        FROM incoming_notifications
        BY input.sequence
        MAX TIME 10s
        PARAMETRIZED BY by_reorder_default
        USING MATERIALIZED STATE default_preferences DEFAULT { tenant = "unknown", theme = "system", hint = "unset" }
        TO ordered_notifications
        INHERIT ALL
        SET payload = relay_state.default_preferences.theme,
            note = relay_state.default_preferences.hint
        FLUSH EACH 2s MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ordered_notifications_subscription TO ordered_notifications;
        START;
      """
    When http payload is posted to node "node-1" with host "http-reorder-default-{{test_id}}.example.com" path "/reorder-default"
      """
      {"tenant":"acme","sequence":1,"payload":"first","note":"incoming"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"note":"unset","payload":"system","sequence":1,"tenant":"acme"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  # A BY key that cannot be computed is an error of that row alone: the row is reported, counted
  # and not acknowledged, and never held, while the rows around it keep their order. Before, every
  # failed key sorted as the same empty key and its row was released as if it had one.
  @key_failures
  Scenario Outline: A row whose BY key cannot be computed fails alone and the rows around it keep their order
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA ordered_event (
        tenant STRING,
        sequence I64,
        step I64,
        note STRING
      );
      CREATE JAQ JSON CODEC ordered_event_codec
        TO SCHEMA ordered_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming_events SCHEMA ordered_event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered_events SCHEMA ordered_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge key-order-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ordered_event_codec
        TO incoming_events
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE REORDERER order_events
        FROM incoming_events
        BY input.sequence / input.step
        MAX TIME 10s
        PARAMETRIZED BY by_tenant
        TO ordered_events
        INHERIT ALL
        FLUSH EACH 2s MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_alpha_subscription TO ordered_events WHERE tenant = 'alpha';
      START;
      """
    # One payload holds both branches' rows, interleaved and out of order, so each branch's rows
    # reach the reorderer in one batch. A zero step fails a row's order key.
    When http payload is posted to node "node-1" with host "key-order-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"alpha","sequence":3,"step":1,"note":"alpha-third"},
        {"tenant":"beta","sequence":2,"step":1,"note":"beta-second"},
        {"tenant":"alpha","sequence":9,"step":0,"note":"alpha-failing"},
        {"tenant":"beta","sequence":9,"step":0,"note":"beta-failing"},
        {"tenant":"alpha","sequence":1,"step":1,"note":"alpha-first"},
        {"tenant":"beta","sequence":1,"step":1,"note":"beta-first"},
        {"tenant":"alpha","sequence":2,"step":1,"note":"alpha-second"},
        {"tenant":"beta","sequence":3,"step":1,"note":"beta-third"}
      ]
      """
    Then within "10s" the relay subscription receives payloads in order
      """
      "note":"alpha-first"
      "note":"alpha-second"
      "note":"alpha-third"
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 2 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="reorderer"
      node="order_events"
      class="evaluation"
      operation="reorder"
      """
    And within "10s" the active session observes a server error containing
      """
      reorderer 'order_events' message error in domain '{{domain}}': reorderer 'order_events' BY side error division_by_zero
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
