Feature: Prometheus exposition emitter lifecycle guarantees across failover, drain, ALTER, DROP, STOP/START, restart, and DESCRIBE

  @prometheus_exposition_lifecycle
  Scenario: Owner failover moves the Prometheus exposition family to a surviving node and resets its counters
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        count I64
      );
      CREATE WIRE JSON SCHEMA order_event_wire MODE STRICT (
        region string,
        count integer
      );
      CREATE WIRE JSON CODEC order_event_codec
        FROM WIRE SCHEMA order_event_wire
        TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-failover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_in ON edge PATH '/orders';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_orders
        FROM orders_in MODE ACK MAX 64 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING order_event_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_total
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      DESCRIBE EMITTER orders_total;
      """
    Then the last command output owner is saved as placeholder "emitter_owner"
    And a node other than placeholder "emitter_owner" is saved as placeholder "other_node"
    When http payload is acknowledged within "10s" by node "{{other_node}}" with host "prom-failover-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":3}
      """
    And http payload is acknowledged within "10s" by node "{{other_node}}" with host "prom-failover-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":2}
      """
    Then within "15s" node "{{emitter_owner}}" serves Prometheus exposition lines for host "prom-failover-{{test_id}}.example.com" path "/metrics" and all other running nodes serve empty exposition
      """
      # HELP orders_total Completed orders
      # TYPE orders_total counter
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 5
      """
    And within "15s" DESCRIBE EMITTER "orders_total" on the leader node contains
      """
      exposition_series: 1/100
      """
    When node "{{emitter_owner}}" is stopped
    Then within "30s" DESCRIBE EMITTER "orders_total" on the leader node reports an owner other than "{{emitter_owner}}" saved as placeholder "new_owner"
    And every running node serves an empty Prometheus exposition for host "prom-failover-{{test_id}}.example.com" path "/metrics"
    When http payload is acknowledged within "10s" by node "{{new_owner}}" with host "prom-failover-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":4}
      """
    Then within "15s" node "{{new_owner}}" serves Prometheus exposition lines for host "prom-failover-{{test_id}}.example.com" path "/metrics" and all other running nodes serve empty exposition
      """
      # HELP orders_total Completed orders
      # TYPE orders_total counter
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 4
      """
    When node "{{emitter_owner}}" is started
    Then within "15s" node "{{new_owner}}" serves Prometheus exposition lines for host "prom-failover-{{test_id}}.example.com" path "/metrics" and all other running nodes serve empty exposition
      """
      # HELP orders_total Completed orders
      # TYPE orders_total counter
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 4
      """
    And within "15s" DESCRIBE EMITTER "orders_total" on the leader node contains
      """
      exposition_series: 1/100
      """

  @prometheus_exposition_lifecycle
  Scenario: Node drain finishes the Prometheus exposition emitter with nothing held and unregisters its family before the next scrape
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        count I64
      );
      CREATE WIRE JSON SCHEMA order_event_wire MODE STRICT (
        region string,
        count integer
      );
      CREATE WIRE JSON CODEC order_event_codec
        FROM WIRE SCHEMA order_event_wire
        TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-drain-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_in ON edge PATH '/orders';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_orders
        FROM orders_in MODE ACK MAX 64 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING order_event_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_total
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      DESCRIBE EMITTER orders_total;
      """
    Then the last command output owner is saved as placeholder "emitter_owner"
    And a node other than placeholder "emitter_owner" is saved as placeholder "other_node"
    When http payload is acknowledged within "10s" by node "{{other_node}}" with host "prom-drain-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":7}
      """
    Then within "15s" node "{{emitter_owner}}" serves Prometheus exposition lines for host "prom-drain-{{test_id}}.example.com" path "/metrics" and all other running nodes serve empty exposition
      """
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 7
      """
    When these Plexus commands are executed on node "{{other_node}}"
      """
      DRAIN NODE {{emitter_owner}};
      """
    Then node "{{emitter_owner}}" serves an empty Prometheus exposition for host "prom-drain-{{test_id}}.example.com" path "/metrics"
    And cluster observability metric "nervix_emitter_finishes_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      emitter="orders_total"
      outcome="nothing_held"
      """
    And within "15s" DESCRIBE EMITTER "orders_total" on the leader node reports an owner other than "{{emitter_owner}}" saved as placeholder "new_owner"
    When http payload is acknowledged within "10s" by node "{{other_node}}" with host "prom-drain-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":2}
      """
    Then within "15s" node "{{new_owner}}" serves Prometheus exposition lines for host "prom-drain-{{test_id}}.example.com" path "/metrics" and all other running nodes serve empty exposition
      """
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 2
      """

  @prometheus_exposition_lifecycle
  Scenario Outline: ALTER replaces the series set from empty and DROP removes only the dropped emitter's family on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        status STRING,
        count I64
      );
      CREATE WIRE JSON SCHEMA order_event_wire MODE STRICT (
        region string,
        status string,
        count integer
      );
      CREATE WIRE JSON CODEC order_event_codec
        FROM WIRE SCHEMA order_event_wire
        TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE RELAY sibling_events SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-alter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_in ON edge PATH '/orders';
      CREATE HTTP ENDPOINT sibling_in ON edge PATH '/sibling';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_orders
        FROM orders_in MODE ACK MAX 64 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING order_event_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR ingest_sibling
        FROM sibling_in MODE ACK MAX 64 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING order_event_codec
        TO sibling_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_total
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      CREATE PROMETHEUS EXPOSITION EMITTER sibling_gauge
        FROM sibling_events
        TO metrics_out
        METRIC 'sibling_depth' HELP 'Sibling gauge' GAUGE
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-alter-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","status":"ok","count":5}
      """
    And http payload is acknowledged within "10s" by node "node-1" with host "prom-alter-{{test_id}}.example.com" path "/sibling"
      """
      {"region":"us","status":"ok","count":42}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      # HELP orders_total Completed orders
      # TYPE orders_total counter
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 5
      # HELP sibling_depth Sibling gauge
      # TYPE sibling_depth gauge
      sibling_depth{domain="{{domain}}",emitter="sibling_gauge",region="us"} 42
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET METRIC 'orders_renamed_total' HELP 'Renamed orders' COUNTER;
      """
    Then the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" does not contain "orders_total"
    And the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" does not contain "orders_renamed_total"
    And within "15s" the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      sibling_depth{domain="{{domain}}",emitter="sibling_gauge",region="us"} 42
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-alter-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","status":"ok","count":3}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      # HELP orders_renamed_total Renamed orders
      # TYPE orders_renamed_total counter
      orders_renamed_total{domain="{{domain}}",emitter="orders_total",region="us"} 3
      sibling_depth{domain="{{domain}}",emitter="sibling_gauge",region="us"} 42
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET METRIC 'orders_renamed_total' HELP 'Updated help' COUNTER;
      """
    Then the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" does not contain "orders_renamed_total"
    When these Plexus commands are executed on the leader node
      """
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET LABELS { 'status' = input.status };
      """
    And http payload is acknowledged within "10s" by node "node-1" with host "prom-alter-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","status":"ok","count":9}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      # HELP orders_renamed_total Updated help
      # TYPE orders_renamed_total counter
      orders_renamed_total{domain="{{domain}}",emitter="orders_total",status="ok"} 9
      sibling_depth{domain="{{domain}}",emitter="sibling_gauge",region="us"} 42
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET METRIC 'orders_latency' HELP 'Order latency' HISTOGRAM BUCKETS (5, 20);
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET MAX SERIES 50;
      """
    Then the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" does not contain "orders_renamed_total"
    And the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" does not contain "orders_latency"
    And within "15s" DESCRIBE EMITTER "orders_total" on the leader node contains
      """
      exposition_series: 0/50
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-alter-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","status":"ok","count":10}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      # HELP orders_latency Order latency
      # TYPE orders_latency histogram
      orders_latency_bucket{domain="{{domain}}",emitter="orders_total",status="ok",le="5"} 0
      orders_latency_bucket{domain="{{domain}}",emitter="orders_total",status="ok",le="20"} 1
      orders_latency_bucket{domain="{{domain}}",emitter="orders_total",status="ok",le="+Inf"} 1
      orders_latency_sum{domain="{{domain}}",emitter="orders_total",status="ok"} 10
      orders_latency_count{domain="{{domain}}",emitter="orders_total",status="ok"} 1
      sibling_depth{domain="{{domain}}",emitter="sibling_gauge",region="us"} 42
      """
    And within "15s" DESCRIBE EMITTER "orders_total" on the leader node contains
      """
      exposition_series: 1/50
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET METRIC 'orders_latency' HELP 'Order latency' HISTOGRAM BUCKETS (1, 10, 100);
      """
    Then the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" does not contain "orders_latency"
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-alter-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","status":"ok","count":8}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      orders_latency_bucket{domain="{{domain}}",emitter="orders_total",status="ok",le="1"} 0
      orders_latency_bucket{domain="{{domain}}",emitter="orders_total",status="ok",le="10"} 1
      orders_latency_bucket{domain="{{domain}}",emitter="orders_total",status="ok",le="100"} 1
      orders_latency_bucket{domain="{{domain}}",emitter="orders_total",status="ok",le="+Inf"} 1
      sibling_depth{domain="{{domain}}",emitter="sibling_gauge",region="us"} 42
      """
    When these Plexus commands are executed on the leader node
      """
      DROP EMITTER orders_total;
      """
    Then the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" does not contain "orders_latency"
    And within "15s" the Prometheus exposition across all nodes for host "prom-alter-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      sibling_depth{domain="{{domain}}",emitter="sibling_gauge",region="us"} 42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_lifecycle
  Scenario Outline: Domain STOP withdraws the Prometheus endpoint with 404 and START republishes it from zero on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        count I64
      );
      CREATE WIRE JSON SCHEMA order_event_wire MODE STRICT (
        region string,
        count integer
      );
      CREATE WIRE JSON CODEC order_event_codec
        FROM WIRE SCHEMA order_event_wire
        TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_in ON edge PATH '/orders';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_orders
        FROM orders_in MODE ACK MAX 64 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING order_event_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_total
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-stop-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":5}
      """
    Then within "15s" exactly one node serves Prometheus exposition lines for host "prom-stop-{{test_id}}.example.com" path "/metrics" and all other nodes serve empty exposition
      """
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 5
      """
    And within "15s" DESCRIBE EMITTER "orders_total" on the leader node contains
      """
      exposition_series: 1/100
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node answers "GET" for host "prom-stop-{{test_id}}.example.com" path "/metrics" with status 404
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then every node serves an empty Prometheus exposition for host "prom-stop-{{test_id}}.example.com" path "/metrics"
    And within "15s" DESCRIBE EMITTER "orders_total" on the leader node contains
      """
      exposition_series: 0/100
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-stop-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":2}
      """
    Then within "15s" exactly one node serves Prometheus exposition lines for host "prom-stop-{{test_id}}.example.com" path "/metrics" and all other nodes serve empty exposition
      """
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_lifecycle
  Scenario: A restarted non-owner answers 503 before routes install and an empty 200 exposition afterwards
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        count I64
      );
      CREATE WIRE JSON SCHEMA order_event_wire MODE STRICT (
        region string,
        count integer
      );
      CREATE WIRE JSON CODEC order_event_codec
        FROM WIRE SCHEMA order_event_wire
        TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-restart-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_in ON edge PATH '/orders';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_orders
        FROM orders_in MODE ACK MAX 64 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING order_event_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_total
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      DESCRIBE EMITTER orders_total;
      """
    Then the last command output owner is saved as placeholder "emitter_owner"
    And a node other than placeholder "emitter_owner" is saved as placeholder "non_owner"
    When http payload is acknowledged within "10s" by node "{{emitter_owner}}" with host "prom-restart-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","count":6}
      """
    Then within "15s" node "{{emitter_owner}}" serves Prometheus exposition lines for host "prom-restart-{{test_id}}.example.com" path "/metrics" and all other running nodes serve empty exposition
      """
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 6
      """
    When node "{{non_owner}}" is stopped
    And runtime installation on node "{{non_owner}}" is paused
    And node "{{non_owner}}" is started until public observation is available
    Then node "{{non_owner}}" answers "GET" for host "prom-restart-{{test_id}}.example.com" path "/metrics" with status 503
    When runtime installation on node "{{non_owner}}" is released
    Then within "15s" node "{{non_owner}}" serves an empty Prometheus exposition for host "prom-restart-{{test_id}}.example.com" path "/metrics"
    And within "15s" node "{{emitter_owner}}" serves Prometheus exposition lines for host "prom-restart-{{test_id}}.example.com" path "/metrics" and all other running nodes serve empty exposition
      """
      orders_total{domain="{{domain}}",emitter="orders_total",region="us"} 6
      """

  @prometheus_exposition_lifecycle
  Scenario Outline: Host metrics count delivered and rejected rows and DESCRIBE EMITTER reports series count against MAX SERIES on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric_row (
        region STRING,
        amount I64
      );
      CREATE WIRE JSON SCHEMA metric_row_wire MODE STRICT (
        region string,
        amount integer
      );
      CREATE WIRE JSON CODEC metric_row_codec
        FROM WIRE SCHEMA metric_row_wire
        TO SCHEMA metric_row;
      CREATE RELAY metric_rows SCHEMA metric_row UNPARAMETRIZED;
      CREATE VHOST edge prom-describe-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT rows_in ON edge PATH '/rows';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_rows
        FROM rows_in MODE ACK MAX 64 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING metric_row_codec
        TO metric_rows INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER bounded_counter
        FROM metric_rows
        TO metrics_out
        METRIC 'bounded_orders_total' HELP 'Bounded orders' COUNTER
        MAX SERIES 2
        VALUES { value = input.amount }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      """
    Then within "15s" DESCRIBE EMITTER "bounded_counter" on the leader node contains
      """
      exposition_series: 0/2
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-describe-{{test_id}}.example.com" path "/rows"
      """
      {"region":"us","amount":2}
      """
    And http payload is acknowledged within "10s" by node "node-1" with host "prom-describe-{{test_id}}.example.com" path "/rows"
      """
      {"region":"eu","amount":3}
      """
    And http payload is acknowledged within "10s" by node "node-1" with host "prom-describe-{{test_id}}.example.com" path "/rows"
      """
      {"region":"us","amount":4}
      """
    Then within "15s" DESCRIBE EMITTER "bounded_counter" on the leader node contains
      """
      exposition_series: 2/2
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "prom-describe-{{test_id}}.example.com" path "/rows"
      """
      {"region":"ap","amount":1}
      """
    And http payload is acknowledged within "10s" by node "node-1" with host "prom-describe-{{test_id}}.example.com" path "/rows"
      """
      {"region":"us","amount":-5}
      """
    Then within "15s" DESCRIBE EMITTER "bounded_counter" on the leader node contains
      """
      exposition_series: 2/2
      """
    And cluster observability metric "nervix_messages_total" with labels eventually totals 3
      """
      domain="{{domain}}"
      target_kind="EMITTER"
      target="bounded_counter"
      direction="sent"
      relay="metric_rows"
      """
    And cluster observability metric "nervix_emitter_records_rejected_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      emitter="bounded_counter"
      code="limit"
      """
    And cluster observability metric "nervix_emitter_records_rejected_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      emitter="bounded_counter"
      code="validation"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
