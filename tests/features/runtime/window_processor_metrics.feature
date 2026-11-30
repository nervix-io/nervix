Feature: Window processor metrics

  Scenario Outline: DESCRIBE WINDOW PROCESSOR and Prometheus report window traffic metrics
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        adjusted_total I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_window_metrics_source SCHEMA tenant_branch TTL 5m;
        CREATE RELAY metrics_input SCHEMA metric PARAMETRIZED BY by_window_metrics_source;
        CREATE RELAY metrics_summary SCHEMA metric_summary PARAMETRIZED BY by_window_metrics_source;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT window_metrics_ingress ON edge PATH '/window-metrics';
        CREATE HTTP ENDPOINT INGESTOR window_metrics_ingestor
        FROM window_metrics_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics_input
        INHERIT ALL
        PARAMETRIZED BY by_window_metrics_source
        SET tenant = message.tenant
        FLUSH EACH 2s MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR window_metrics_node FROM metrics_input
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_window_metrics_source
        TO metrics_summary
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), adjusted_total = SUM(input.latency * 2)
        ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION metrics_summary_subscription TO metrics_summary;
        START;
      """
    When http payloads are posted concurrently to host "http-{{test_id}}.example.com" path "/window-metrics"
      """
      {"tenant":"acme","latency":10}
      {"tenant":"acme","latency":20}
      {"tenant":"acme","latency":30}
      """
    Then within "20s" the relay subscription receives a payload
      """
      "adjusted_total":120
      """
    And the last relay subscription payload contains
      """
      "sample_count":3
      """
    When http payloads are posted concurrently to host "http-{{test_id}}.example.com" path "/window-metrics"
      """
      {"tenant":"acme","latency":40}
      {"tenant":"acme","latency":50}
      {"tenant":"acme","latency":60}
      """
    Then within "20s" the relay subscription receives a payload
      """
      "adjusted_total":300
      """
    And the last relay subscription payload contains
      """
      "sample_count":3
      """
    And the last relay subscription payload contains
      """
      "tenant":"acme"
      """
    When these Plexus commands are executed
      """
      DESCRIBE WINDOW PROCESSOR window_metrics_node;
      """
    Then the last command output contains
      """
      window processor: window_metrics_node
      """
    And the last command output owner is saved as placeholder "window_metrics_owner"
    And the last command output contains
      """
      messages_total received relay=metrics_input physical_node={{window_metrics_owner}} total=6
      """
    And the last command output contains
      """
      messages_total sent relay=metrics_summary physical_node={{window_metrics_owner}} total=2
      """
    And the last command output contains
      """
      batches_total received relay=metrics_input physical_node={{window_metrics_owner}} total=2
      """
    And the last command output contains
      """
      batches_total sent relay=metrics_summary physical_node={{window_metrics_owner}} total=2
      """
    And the last command output contains
      """
      delivery_latency_seconds received relay=metrics_input physical_node={{window_metrics_owner}}
      """
    And the last command output metric "messages_total" "received" relay "metrics_input" physical node "{{window_metrics_owner}}" has values
      """
      total=6
      """
    And the last command output metric "messages_total" "sent" relay "metrics_summary" physical node "{{window_metrics_owner}}" has values
      """
      total=2
      """
    And the last command output metric "batches_total" "received" relay "metrics_input" physical node "{{window_metrics_owner}}" has values
      """
      total=2
      """
    And the last command output metric "batches_total" "sent" relay "metrics_summary" physical node "{{window_metrics_owner}}" has values
      """
      total=2
      """
    And node "{{window_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains 'target_kind="WINDOW_PROCESSOR"'
    And node "{{window_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains 'target="window_metrics_node"'
    And node "{{window_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_batches_total"
    And node "{{window_metrics_owner}}" observability metric "nervix_messages_total" with labels eventually equals 6
      """
      target_kind="WINDOW_PROCESSOR"
      target="window_metrics_node"
      direction="received"
      relay="metrics_input"
      """
    And node "{{window_metrics_owner}}" observability metric "nervix_messages_total" with labels eventually equals 2
      """
      target_kind="WINDOW_PROCESSOR"
      target="window_metrics_node"
      direction="sent"
      relay="metrics_summary"
      """
    And node "{{window_metrics_owner}}" observability metric "nervix_delivery_latency_seconds_count" with labels eventually equals 6
      """
      target_kind="WINDOW_PROCESSOR"
      target="window_metrics_node"
      direction="received"
      relay="metrics_input"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
