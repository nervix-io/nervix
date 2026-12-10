Feature: Window processor runtime behavior
  @metrics_checkpoint_handoff @deloxide_stress_restore
  Scenario: Graceful owner drain retains incomplete branch windows without emitting them early
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And graceful shutdown drain is enabled
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA window_input (tenant STRING, value I64);
      CREATE SCHEMA window_output (tenant STRING, first_value I64, samples I64, collected VEC<I64>);
      CREATE WIRE JSON SCHEMA window_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC window_codec FROM WIRE SCHEMA window_wire TO SCHEMA window_input;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY window_inputs SCHEMA window_input PARAMETRIZED BY by_tenant;
      CREATE RELAY window_outputs SCHEMA window_output PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-drain-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR window_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING window_codec
        TO window_inputs INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR moving_window FROM window_inputs
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO window_outputs
          SET tenant = FIRST(input.tenant),
              first_value = FIRST(input.value),
              samples = COUNT(input.value), collected = COLLECT_VEC(input.value);
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "moving_window" is saved as placeholder "window_owner"
    And the first replica for scheduled "window_processor" "moving_window" in the last cluster status is saved as placeholder "window_destination"
    When these Plexus commands are executed on node "{{window_destination}}"
      """
      CREATE SUBSCRIPTION window_subscription TO window_outputs;
      """
    When http payload is posted to node "node-1" with host "window-drain-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":10}
      """
    And http payload is posted to node "node-1" with host "window-drain-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":100}
      """
    When node "{{window_owner}}" is gracefully stopped
    Then node "{{window_destination}}" eventually observes a stable leader
    And within "60s" node "{{window_destination}}" eventually reports scheduled "window_processor" "moving_window" owner equals placeholder "window_destination"
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "{{window_destination}}" with host "window-drain-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":20}
      """
    And http payload is posted to node "{{window_destination}}" with host "window-drain-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":200}
      """
    And http payload is posted to node "{{window_destination}}" with host "window-drain-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to node "{{window_destination}}" with host "window-drain-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":300}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_value":10 | "samples":3 | "collected":[10,20,30]
      key={"tenant":"beta"} | "first_value":100 | "samples":3 | "collected":[100,200,300]
      """

  @metrics_checkpoint_handoff @deloxide_stress_restore
  Scenario: Relocating a window owner preserves incomplete branch-local exact aggregates
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA window_input (tenant STRING, value I64);
      CREATE SCHEMA window_output (tenant STRING, first_value I64, samples I64, collected VEC<I64>);
      CREATE WIRE JSON SCHEMA window_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC window_codec FROM WIRE SCHEMA window_wire TO SCHEMA window_input;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY window_inputs SCHEMA window_input PARAMETRIZED BY by_tenant;
      CREATE RELAY window_outputs SCHEMA window_output PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR window_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING window_codec
        TO window_inputs INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR moving_window FROM window_inputs
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO window_outputs
          SET tenant = FIRST(input.tenant),
              first_value = FIRST(input.value),
              samples = COUNT(input.value), collected = COLLECT_VEC(input.value);
      CREATE SUBSCRIPTION window_subscription TO window_outputs;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "moving_window" is saved as placeholder "window_owner"
    And the first replica for scheduled "window_processor" "moving_window" in the last cluster status is saved as placeholder "window_destination"
    When http payload is posted to node "node-1" with host "window-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":10}
      """
    And http payload is posted to node "node-1" with host "window-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":100}
      """
    When these Plexus commands are executed on the active session
      """
      RELOCATE WINDOW PROCESSOR moving_window ONTO NODE {{window_destination}} IGNORE PREFERENCES;
      """
    Then within "60s" node "{{window_destination}}" eventually reports scheduled "window_processor" "moving_window" owner equals placeholder "window_destination"
    When http payload is posted to node "node-1" with host "window-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":20}
      """
    And http payload is posted to node "node-1" with host "window-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":200}
      """
    And http payload is posted to node "node-1" with host "window-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to node "node-1" with host "window-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","value":300}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_value":10 | "samples":3 | "collected":[10,20,30]
      key={"tenant":"beta"} | "first_value":100 | "samples":3 | "collected":[100,200,300]
      """

  Scenario Outline: Tumbling message windows emit non-overlapping aggregates per branch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        adjusted_sample_count I64,
        first_latency I64,
        last_latency I64,
        total_latency I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries_copy SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR tumbling_latency FROM metrics
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), adjusted_sample_count = COUNT(input.latency) + 2, first_latency = FIRST(input.latency), last_latency = LAST(input.latency), total_latency = SUM(input.latency)
        TO metric_summaries_copy
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), adjusted_sample_count = COUNT(input.latency) + 2, first_latency = FIRST(input.latency), last_latency = LAST(input.latency), total_latency = SUM(input.latency);
        CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries_copy WHERE tenant = 'acme';
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":20}
      """
    Then the relay subscription receives a payload
      """
      "total_latency":30
      """
    And the last relay subscription payload contains
      """
      "sample_count":2
      "adjusted_sample_count":4
      "first_latency":10
      "last_latency":20
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":30}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":40}
      """
    Then the relay subscription receives a payload
      """
      "total_latency":70
      """
    And the last relay subscription payload contains
      """
      "first_latency":30
      "last_latency":40
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Sliding message windows delete stepped entries from online aggregate state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        first_latency I64,
        last_latency I64,
        min_latency I64,
        max_latency I64,
        total_latency I64,
        latency_p50 F64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR sliding_latency FROM metrics
        WIDTH 3 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), first_latency = FIRST(input.latency), last_latency = LAST(input.latency), min_latency = MIN(input.latency), max_latency = MAX(input.latency), total_latency = SUM(input.latency), latency_p50 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 50, 10, 0, 100, '0ms');
        CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries WHERE tenant = 'acme';
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":20}
      """
    Then the relay subscription receives a payload
      """
      "total_latency":60
      """
    And the last relay subscription payload contains
      """
      "first_latency":30
      "last_latency":20
      "min_latency":10
      "max_latency":30
      "latency_p50":25.0
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":40}
      """
    Then the relay subscription receives a payload
      """
      "total_latency":70
      """
    And the last relay subscription payload contains
      """
      "first_latency":10
      "last_latency":40
      "min_latency":10
      "max_latency":40
      "latency_p50":25.0
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Window processor restores branch-local state after cluster restart
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        total_latency I64,
        collected <collected_type>
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR restart_latency FROM metrics
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), total_latency = SUM(input.latency), collected = COLLECT_VEC(input.latency);
        START;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":200}
      """
    Then within "5s" DESCRIBE DOMAIN section "processed" metric "messages_total" "received" relay "metrics" across physical nodes totals 4
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":300}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":30}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "sample_count":3 | "total_latency":60 | "collected":[10,20,30]
      key={"tenant":"beta"} | "tenant":"beta" | "sample_count":3 | "total_latency":600 | "collected":[100,200,300]
      """
    And the relay subscription does not receive a payload within "500ms"

    Examples:
      | cluster_size | replica_count | collected_type |
      | 1            | 0             | VEC<I64>       |
      | 3            | 0             | VEC<I64>       |
      | 3            | 1             | VEC<I64>       |

  Scenario Outline: Linear histogram percentiles are configured declaratively in aggregate expressions
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        latency_p50 F64,
        latency_p90 F64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR histogram_latency FROM metrics
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), latency_p50 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 50, 10, 0, 100, '2s'), latency_p90 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 90, 10, 0, 100, '2s');
        CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries WHERE tenant = 'acme';
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":20}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":30}
      """
    Then the relay subscription receives a payload
      """
      "latency_p50":25.0
      """
    And the last relay subscription payload contains
      """
      "latency_p90":35.0
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Linear histogram invalid configuration is rejected before runtime starts
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        latency_p90 F64
      );
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_invalid_histogram_latency
        SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_invalid_histogram_latency;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_invalid_histogram_latency;
      """
    When these Plexus commands fail with "invalid PERCENTILE_LINEAR_HISTOGRAM delay duration 'not-a-duration': expected number at 0"
      """
      CREATE WINDOW PROCESSOR invalid_histogram_latency FROM metrics
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_invalid_histogram_latency
        TO metric_summaries
        SET tenant = FIRST(input.tenant), latency_p90 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 90, 10, 0, 100, 'not-a-duration');
      """
    And these Plexus commands fail with "invalid PERCENTILE_LINEAR_HISTOGRAM delay duration '18446744073709551615s 1000000000ns': it is longer than a duration can be"
      """
      CREATE WINDOW PROCESSOR invalid_histogram_latency FROM metrics
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_invalid_histogram_latency
        TO metric_summaries
        SET tenant = FIRST(input.tenant), latency_p90 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 90, 10, 0, 100, '18446744073709551615s 1000000000ns');
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Describe window processor reports deduplicated aggregate structures
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        first_latency I64,
        last_latency I64,
        min_latency I64,
        max_latency I64,
        latency_p50 F64,
        latency_p90 F64,
        sample_count I64,
        total_latency I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR described_latency FROM metrics
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), first_latency = FIRST(input.latency), last_latency = LAST(input.latency), min_latency = MIN(input.latency), max_latency = MAX(input.latency), latency_p50 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 50, 10, 0, 100, '2s'), latency_p90 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 90, 10, 0, 100, '2s'), sample_count = COUNT(input.latency), total_latency = SUM(input.latency);
        DESCRIBE WINDOW PROCESSOR described_latency;
      """
    Then the last command output contains
      """
      window processor: described_latency
      kind: WINDOW PROCESSOR
      """
    And the last command output contains
      """
      owner: node-
      """
    And the last command output contains
      """
      replicas:
      """
    And the last command output contains
      """
      aggregate structures: 6
      """
    And the last command output contains
      """
      structure 1:
        functions: FIRST, LAST
        storage: sequence
        references: 2
        input: input.latency
      """
    And the last command output contains
      """
      structure 2:
        functions: MAX, MIN
        storage: extremes
        references: 2
        input: input.latency
      """
    And the last command output contains
      """
      structure 3:
        functions: PERCENTILE_LINEAR_HISTOGRAM
        storage: linear_histogram
        references: 2
        input: input.latency
        buckets: 10
        min: 0.0
        max: 100.0
        delay: 2s
      """
    And the last command output contains
      """
      functions: COUNT
      """
    And the last command output contains
      """
      functions: SUM
      """
    And the last command output does not contain
      """
      structure 6:
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Linear histogram delay retains removed step buckets for later windows
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        latency_p0 F64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR delayed_histogram_latency FROM metrics
        WIDTH 2 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), latency_p0 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '2s');
        CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries WHERE tenant = 'acme';
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":90}
      """
    Then the relay subscription receives a payload
      """
      "latency_p0":15.0
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":90}
      """
    Then the relay subscription receives a payload
      """
      "latency_p0":15.0
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Linear histogram delay expires on a scheduled timeout without new records
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        latency_p0 F64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR delayed_histogram_timeout FROM metrics
        WIDTH 2 MESSAGES 5s DURATION
        STEP 1 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), latency_p0 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '1s');
        CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries WHERE tenant = 'acme';
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":90}
      """
    Then the relay subscription receives a payload
      """
      "latency_p0":15.0
      """
    And the relay subscription does not receive a payload within "500ms"
    Then the relay subscription receives a payload
      """
      "latency_p0":95.0
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @parametrized_deadline_cache
  Scenario Outline: Duration-only windows flush on a scheduled timeout
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        total_latency I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR duration_latency FROM metrics
        WIDTH 2s DURATION
        STEP 2s DURATION
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), total_latency = SUM(input.latency);
        CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries WHERE tenant = 'acme';
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    Then the relay subscription receives a payload no sooner than "2s" after it was published
      """
      "total_latency":10
      """
    And the last relay subscription payload contains
      """
      "sample_count":1
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @slots_2
  Scenario Outline: Combined width conditions flush when either messages or duration expires
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        total_latency I64
      );
        CREATE JAQ JSON CODEC metric_codec
        TO SCHEMA metric
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR combined_latency FROM metrics
        WIDTH 3 MESSAGES 3s DURATION
        STEP 3 MESSAGES 3s DURATION
        PARAMETRIZED BY by_metric_ingestor
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), total_latency = SUM(input.latency);
        CREATE SUBSCRIPTION metric_summaries_subscription TO metric_summaries;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      [
        {"tenant":"acme","latency":1},
        {"tenant":"beta","latency":100},
        {"tenant":"acme","latency":2},
        {"tenant":"beta","latency":200},
        {"tenant":"acme","latency":3},
        {"tenant":"beta","latency":300}
      ]
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | payload={"sample_count":3,"tenant":"acme","total_latency":6}
      key={"tenant":"beta"} | payload={"sample_count":3,"tenant":"beta","total_latency":600}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      [{"tenant":"acme","latency":10},{"tenant":"beta","latency":1000}]
      """
    Then within "10s" the relay subscription receives payloads no sooner than "3s" after they were published
      """
      key={"tenant":"acme"} | payload={"sample_count":1,"tenant":"acme","total_latency":10}
      key={"tenant":"beta"} | payload={"sample_count":1,"tenant":"beta","total_latency":1000}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @slots_3
  Scenario Outline: Parametrized window chains preserve branch keys through output routes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_summary (
        tenant STRING,
        sample_count I64,
        total_latency I64
      );
        CREATE SCHEMA chain_summary (
        tenant STRING,
        high_window_count I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY high_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY low_summaries SCHEMA metric_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY chain_summaries SCHEMA chain_summary PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR first_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO high_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), total_latency = SUM(input.latency)
        WHERE total_latency >= 100
        TO low_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), total_latency = SUM(input.latency);
        CREATE WINDOW PROCESSOR second_window FROM high_summaries
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO chain_summaries
        SET tenant = FIRST(input.tenant), high_window_count = COUNT(input.total_latency);
        START;
        CREATE SUBSCRIPTION chain_summaries_subscription TO chain_summaries WHERE tenant = 'acme';
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":60}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":70}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":80}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":90}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":50}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":60}
      """
    Then the relay subscription receives a payload
      """
      "high_window_count":2
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @slots_2
  Scenario Outline: Window output routes read the aggregates their own route declared
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        tenant STRING,
        latency I64
      );
        CREATE SCHEMA metric_total (
        tenant STRING,
        sample_count I64,
        first_latency I64,
        total_latency I64
      );
        CREATE SCHEMA metric_extreme (
        tenant STRING,
        max_latency I64,
        min_latency I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metric_ingestor SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_totals SCHEMA metric_total PARAMETRIZED BY by_metric_ingestor;
        CREATE RELAY metric_extremes SCHEMA metric_extreme PARAMETRIZED BY by_metric_ingestor;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
        CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_metric_ingestor
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR route_scoped_latency FROM metrics
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_metric_ingestor
        TO metric_totals
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), first_latency = FIRST(input.latency), total_latency = SUM(input.latency)
        TO metric_extremes
        SET tenant = LAST(input.tenant), max_latency = MAX(input.latency), min_latency = MIN(input.latency);
        DESCRIBE WINDOW PROCESSOR route_scoped_latency;
      """
    Then the last command output contains
      """
      aggregate structures: 6
      """
    And the last command output contains
      """
      structure 0:
        functions: FIRST
        storage: sequence
        references: 1
        input: input.tenant
      structure 1:
        functions: COUNT
        storage: counter
        references: 1
        input: input.latency
      structure 2:
        functions: FIRST
        storage: sequence
        references: 1
        input: input.latency
      structure 3:
        functions: SUM
        storage: sum
        references: 1
        input: input.latency
      structure 4:
        functions: LAST
        storage: sequence
        references: 1
        input: input.tenant
      structure 5:
        functions: MAX, MIN
        storage: extremes
        references: 2
        input: input.latency
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION metric_extremes_subscription TO metric_extremes;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":5}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":50}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":20}
      """
    Then the relay subscription receives a payload
      """
      "max_latency":30
      """
    And the last relay subscription payload contains
      """
      "min_latency":10
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":15}
      """
    Then the relay subscription receives a payload
      """
      "max_latency":50
      """
    And the last relay subscription payload contains
      """
      "min_latency":5
      """
    And the last relay subscription payload contains key fragment '{"tenant":"beta"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # An attached window confirms each row once it accepts it, and its results start fresh: a result
  # that fails downstream carries no share of the rows it was computed from, so their source sends
  # nothing again.
  @slots_3
  Scenario Outline: Kafka ACK PARALLEL does not replay when an attached window branch output fails
    Given Kafka is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "metrics_{{test_id}}" exists with 1 partitions
    And Kafka topic "metric_summaries_out_{{test_id}}" exists with 1 partitions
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
        sample_count I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON SCHEMA metric_summary_wire MODE STRICT (
        tenant string,
        sample_count integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE WIRE JSON CODEC metric_summary_codec
        FROM WIRE SCHEMA metric_summary_wire
        TO SCHEMA metric_summary;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_metrics SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_kafka_metrics;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_kafka_metrics;
        CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
        CREATE KAFKA TOPIC INGESTOR kafka_metrics
        FROM kafka_main TOPIC 'metrics_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 30s ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_kafka_metrics
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR attached_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_kafka_metrics
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency);
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM metric_summaries TO kafka_main TOPIC 'metric_summaries_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING metric_summary_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION metrics_subscription TO metrics;
        START;
      """
    Then Kafka consumer group "nervix_cucumber_{{test_id}}" eventually has 1 consumers
    And within "10s" DESCRIBE INGESTOR "kafka_metrics" on the leader node contains
      """
      ready: true
      """
    When emitter "kafka_forward" enters fault mode
    And these Kafka messages are rapidly published to topic "metrics_{{test_id}}"
      """
      {"tenant":"acme","latency":10}
      {"tenant":"globex","latency":100}
      {"tenant":"acme","latency":20}
      {"tenant":"globex","latency":200}
      """
    Then within "8s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "latency":10
      key={"tenant":"globex"} | "latency":100
      key={"tenant":"acme"} | "latency":20
      key={"tenant":"globex"} | "latency":200
      """
    # Each window's result fails at the emitter. A window that passed its rows' shares on to the
    # result would have them refused, and the source would read the four messages again.
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @slots_3
  Scenario Outline: Kafka ACK PARALLEL does not replay when a detached window branch output fails
    Given Kafka is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "metrics_{{test_id}}" exists with 1 partitions
    And Kafka topic "metric_summaries_out_{{test_id}}" exists with 1 partitions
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
        sample_count I64
      );
        CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        tenant string,
        latency integer
      );
        CREATE WIRE JSON SCHEMA metric_summary_wire MODE STRICT (
        tenant string,
        sample_count integer
      );
        CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
        CREATE WIRE JSON CODEC metric_summary_codec
        FROM WIRE SCHEMA metric_summary_wire
        TO SCHEMA metric_summary;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_metrics SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_kafka_metrics;
        CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_kafka_metrics;
        CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
        CREATE KAFKA TOPIC INGESTOR kafka_metrics
        FROM kafka_main TOPIC 'metrics_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO metrics
        INHERIT ALL
        PARAMETRIZED BY by_kafka_metrics
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE WINDOW PROCESSOR detached_window FROM metrics
        DETACHED
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_kafka_metrics
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency);
        CREATE KAFKA TOPIC EMITTER kafka_forward FROM metric_summaries TO kafka_main TOPIC 'metric_summaries_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING metric_summary_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION metrics_subscription TO metrics;
        START;
      """
    Then Kafka consumer group "nervix_cucumber_{{test_id}}" eventually has 1 consumers
    And within "10s" DESCRIBE INGESTOR "kafka_metrics" on the leader node contains
      """
      ready: true
      """
    When emitter "kafka_forward" enters fault mode
    And Kafka message is published to topic "metrics_{{test_id}}"
      """
      {"tenant":"acme","latency":10}
      """
    And Kafka message is published to topic "metrics_{{test_id}}"
      """
      {"tenant":"acme","latency":20}
      """
    Then within "2s" the relay subscription receives payloads
      """
      "latency":10
      "latency":20
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # A window answers each row's acknowledgement once it accepts the row into its state, so a
  # source that waits for every message before it reads the next one keeps feeding a window that
  # needs two rows. Each branch's window counts its two messages once.
  @slots_3
  Scenario Outline: A Kafka ACK SEQUENTIAL source keeps feeding a two-row window, each message confirmed once the window accepts it on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "sequential_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA metric ( tenant STRING, latency I64 );
      CREATE SCHEMA metric_summary ( tenant STRING, sample_count I64, total I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, latency integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR sequential_metrics
        FROM kafka_main TOPIC 'sequential_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'sequential_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 1h RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR pairing FROM metrics
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency),
          total = SUM(input.latency);
      CREATE SUBSCRIPTION summaries_subscription TO metric_summaries;
      START;
      """
    Then Kafka consumer group "sequential_{{test_id}}" eventually has 1 consumers
    And within "10s" DESCRIBE INGESTOR "sequential_metrics" on the leader node contains
      """
      ready: true
      """
    When these Kafka messages are rapidly published to topic "sequential_{{test_id}}"
      """
      {"tenant":"acme","latency":10}
      {"tenant":"globex","latency":100}
      {"tenant":"acme","latency":20}
      {"tenant":"globex","latency":200}
      """
    # Each message waits for the one before it to be confirmed. A window that confirmed a row only
    # when it stepped past it would hold the first message of each branch until the hour-long
    # ACK TIMEOUT, so no result would arrive.
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sample_count":2 | "total":30
      key={"tenant":"globex"} | "sample_count":2 | "total":300
      """
    And within "30s" Kafka consumer group "sequential_{{test_id}}" next offset for topic "sequential_{{test_id}}" partition 0 is "at least 4"
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR sequential_metrics;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 4
      """
      ingestor="sequential_metrics"
      connector="KAFKA"
      entity="TOPIC"
      outcome="acknowledged"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A window's half-filled rows are accepted state: STOP writes them and START continues from them,
  # and each row was confirmed to its source when the window took it in, so the source sends none
  # of them again. Each window counts its three rows once.
  @slots_3
  Scenario Outline: A Kafka-fed window counts every row once through STOP and START on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "window_stop_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( tenant STRING, latency I64 );
      CREATE SCHEMA metric_summary ( tenant STRING, sample_count I64, first_latency I64, last_latency I64, total I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, latency integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR kafka_metrics
        FROM kafka_main TOPIC 'window_stop_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'window_stop_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 100ms ACK TIMEOUT 1h RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR collecting FROM metrics
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency),
          first_latency = FIRST(input.latency), last_latency = LAST(input.latency),
          total = SUM(input.latency);
      CREATE SUBSCRIPTION input_subscription TO metrics;
      START;
      """
    Then Kafka consumer group "window_stop_{{test_id}}" eventually has 1 consumers
    When these Kafka messages are rapidly published to topic "window_stop_{{test_id}}"
      """
      {"tenant":"acme","latency":10}
      {"tenant":"globex","latency":100}
      {"tenant":"acme","latency":20}
      {"tenant":"globex","latency":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "latency":10
      key={"tenant":"globex"} | "latency":100
      key={"tenant":"acme"} | "latency":20
      key={"tenant":"globex"} | "latency":200
      """
    # The windows hold two of their three rows, and each row was confirmed as the window took it in.
    And within "30s" Kafka consumer group "window_stop_{{test_id}}" next offset for topic "window_stop_{{test_id}}" partition 0 is "at least 4"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION input_subscription;
      CREATE SUBSCRIPTION summaries_subscription TO metric_summaries;
      """
    Then Kafka consumer group "window_stop_{{test_id}}" eventually has 1 consumers
    When these Kafka messages are rapidly published to topic "window_stop_{{test_id}}"
      """
      {"tenant":"acme","latency":30}
      {"tenant":"globex","latency":300}
      """
    # A row sent again after START would fill its window early and appear in it twice.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sample_count":3 | "first_latency":10 | "last_latency":30 | "total":60
      key={"tenant":"globex"} | "sample_count":3 | "first_latency":100 | "last_latency":300 | "total":600
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A planned move carries the window's accepted rows to the new owner, and each row was confirmed
  # to its source when the window took it in, so the source sends none of them again.
  @slots_3
  Scenario: A Kafka-fed window counts every row once when RELOCATE moves its owner
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "window_move_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( tenant STRING, latency I64 );
      CREATE SCHEMA metric_summary ( tenant STRING, sample_count I64, first_latency I64, last_latency I64, total I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, latency integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR kafka_metrics
        FROM kafka_main TOPIC 'window_move_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'window_move_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 100ms ACK TIMEOUT 1h RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR moving_window FROM metrics
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency),
          first_latency = FIRST(input.latency), last_latency = LAST(input.latency),
          total = SUM(input.latency);
      CREATE SUBSCRIPTION input_subscription TO metrics;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "moving_window" is saved as placeholder "window_owner"
    And the first replica for scheduled "window_processor" "moving_window" in the last cluster status is saved as placeholder "window_destination"
    And Kafka consumer group "window_move_{{test_id}}" eventually has 1 consumers
    When these Kafka messages are rapidly published to topic "window_move_{{test_id}}"
      """
      {"tenant":"acme","latency":10}
      {"tenant":"globex","latency":100}
      {"tenant":"acme","latency":20}
      {"tenant":"globex","latency":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "latency":10
      key={"tenant":"globex"} | "latency":100
      key={"tenant":"acme"} | "latency":20
      key={"tenant":"globex"} | "latency":200
      """
    # The windows hold two of their three rows, and each row was confirmed as the window took it in.
    And within "30s" Kafka consumer group "window_move_{{test_id}}" next offset for topic "window_move_{{test_id}}" partition 0 is "at least 4"
    When these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION input_subscription;
      CREATE SUBSCRIPTION summaries_subscription TO metric_summaries;
      RELOCATE WINDOW PROCESSOR moving_window ONTO NODE {{window_destination}} IGNORE PREFERENCES;
      """
    Then within "60s" node "{{window_destination}}" eventually reports scheduled "window_processor" "moving_window" owner equals placeholder "window_destination"
    When these Kafka messages are rapidly published to topic "window_move_{{test_id}}"
      """
      {"tenant":"acme","latency":30}
      {"tenant":"globex","latency":300}
      """
    # A row sent again after the move would fill its window early and appear in it twice.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sample_count":3 | "first_latency":10 | "last_latency":30 | "total":60
      key={"tenant":"globex"} | "sample_count":3 | "first_latency":100 | "last_latency":300 | "total":600
      """

  # A quiesced backup cuts the domain once its work rests, so the window it archives holds every row
  # the window confirmed, and the archived source positions follow those rows.
  Scenario Outline: A Kafka-fed window counts every row once through a quiesced backup and restore on <cluster_size> nodes
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "window_backup_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( tenant STRING, latency I64 );
      CREATE SCHEMA metric_summary ( tenant STRING, sample_count I64, first_latency I64, last_latency I64, total I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, latency integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR kafka_metrics
        FROM kafka_main TOPIC 'window_backup_{{test_id}}'
        OFFSET BY DOMAIN
        MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 100ms ACK TIMEOUT 1h RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR archived_window FROM metrics
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO metric_summaries
        SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency),
          first_latency = FIRST(input.latency), last_latency = LAST(input.latency),
          total = SUM(input.latency);
      CREATE SUBSCRIPTION input_subscription TO metrics;
      START;
      """
    When these Kafka messages are rapidly published to topic "window_backup_{{test_id}}"
      """
      {"tenant":"acme","latency":10}
      {"tenant":"globex","latency":100}
      {"tenant":"acme","latency":20}
      {"tenant":"globex","latency":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "latency":10
      key={"tenant":"globex"} | "latency":100
      key={"tenant":"acme"} | "latency":20
      key={"tenant":"globex"} | "latency":200
      """
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 30s" from node "{{leader}}" into "window.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored-"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "domain {{domain}} --as {{domain}}_copy" from "window.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 0 resource versions and 11 models
    Given the active domain is "{{domain}}_copy"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION summaries_subscription TO metric_summaries;
      START;
      """
    And these Kafka messages are rapidly published to topic "window_backup_{{test_id}}"
      """
      {"tenant":"acme","latency":30}
      {"tenant":"globex","latency":300}
      """
    # A row the source sent again after the restore would fill its window early and appear in it
    # twice.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sample_count":3 | "first_latency":10 | "last_latency":30 | "total":60
      key={"tenant":"globex"} | "sample_count":3 | "first_latency":100 | "last_latency":300 | "total":600
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
