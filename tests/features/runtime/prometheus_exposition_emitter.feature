Feature: A PROMETHEUS EXPOSITION EMITTER serves COUNTER, GAUGE, and HISTOGRAM families on a Prometheus endpoint

  @prometheus_exposition_emitter
  Scenario Outline: Counter and gauge series are served on the owning node and empty on non-owners on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        status STRING,
        count I64,
        depth F64
      );
      CREATE WIRE JSON SCHEMA order_event_wire MODE STRICT (
        region string,
        status string,
        count integer,
        depth number
      );
      CREATE WIRE JSON CODEC order_event_codec
        FROM WIRE SCHEMA order_event_wire
        TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-emit-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_in ON edge PATH '/orders';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_orders
        FROM orders_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING order_event_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_total
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 10000
        VALUES { value = input.count }
        LABELS { 'region' = input.region, 'status' = input.status }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      CREATE PROMETHEUS EXPOSITION EMITTER queue_depth
        FROM orders
        TO metrics_out
        METRIC 'queue_depth' HELP 'Current queue depth' GAUGE
        MAX SERIES 10000
        VALUES { value = input.depth }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      """
    When http payload is posted to host "prom-emit-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","status":"ok","count":2,"depth":10.5}
      """
    And http payload is posted to host "prom-emit-{{test_id}}.example.com" path "/orders"
      """
      {"region":"eu","status":"ok","count":1,"depth":4.0}
      """
    And http payload is posted to host "prom-emit-{{test_id}}.example.com" path "/orders"
      """
      {"region":"us","status":"ok","count":3,"depth":7.25}
      """
    And http payload is posted to host "prom-emit-{{test_id}}.example.com" path "/orders"
      """
      {"region":"eu","status":"ok","count":4,"depth":2.5}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-emit-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      # HELP orders_total Completed orders
      # TYPE orders_total counter
      orders_total{domain="{{domain}}",emitter="orders_total",region="eu",status="ok"} 5
      orders_total{domain="{{domain}}",emitter="orders_total",region="us",status="ok"} 5
      # HELP queue_depth Current queue depth
      # TYPE queue_depth gauge
      queue_depth{domain="{{domain}}",emitter="queue_depth",region="eu"} 2.5
      queue_depth{domain="{{domain}}",emitter="queue_depth",region="us"} 7.25
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_emitter
  Scenario Outline: MAX SERIES and negative counter increments are reported as message errors on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric_row (
        region STRING OPTIONAL,
        amount I64
      );
      CREATE WIRE JSON SCHEMA metric_row_wire MODE STRICT (
        region string optional,
        amount integer
      );
      CREATE WIRE JSON CODEC metric_row_codec
        FROM WIRE SCHEMA metric_row_wire
        TO SCHEMA metric_row;
      CREATE SCHEMA rejected_row (
        region STRING OPTIONAL,
        amount I64,
        error_class STRING
      );
      CREATE RELAY metric_rows SCHEMA metric_row UNPARAMETRIZED;
      CREATE RELAY rejected_rows SCHEMA rejected_row UNPARAMETRIZED;
      CREATE VHOST edge prom-err-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT rows_in ON edge PATH '/rows';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_rows
        FROM rows_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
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
        ON ANY ERROR SEND TO rejected_rows
          SET region = input.region, amount = input.amount, error_class = error.class;
      CREATE SUBSCRIPTION rejected_sub TO rejected_rows;
      START;
      """
    When http payload is posted to host "prom-err-{{test_id}}.example.com" path "/rows"
      """
      {"region":"us","amount":2}
      """
    And http payload is posted to host "prom-err-{{test_id}}.example.com" path "/rows"
      """
      {"region":"eu","amount":3}
      """
    And http payload is posted to host "prom-err-{{test_id}}.example.com" path "/rows"
      """
      {"region":"ap","amount":1}
      """
    And http payload is posted to host "prom-err-{{test_id}}.example.com" path "/rows"
      """
      {"region":"us","amount":-5}
      """
    Then within "15s" exactly one node serves Prometheus exposition lines for host "prom-err-{{test_id}}.example.com" path "/metrics" and all other nodes serve empty exposition
      """
      bounded_orders_total{domain="{{domain}}",emitter="bounded_counter",region="eu"} 3
      bounded_orders_total{domain="{{domain}}",emitter="bounded_counter",region="us"} 2
      """
    And the relay subscription receives a payload
      """
      "region":"ap"
      """
    And the relay subscription receives a payload
      """
      "amount":-5
      """
    And the Prometheus exposition across all nodes for host "prom-err-{{test_id}}.example.com" path "/metrics" does not contain "region=\"ap\""

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_emitter
  Scenario Outline: Two emitters in one domain share a Prometheus metric family on <cluster_size> nodes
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
      CREATE RELAY web_orders SCHEMA order_event UNPARAMETRIZED;
      CREATE RELAY api_orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-shared-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT web_in ON edge PATH '/web';
      CREATE HTTP ENDPOINT api_in ON edge PATH '/api';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_web
        FROM web_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING order_event_codec
        TO web_orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR ingest_api
        FROM api_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING order_event_codec
        TO api_orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_web
        FROM web_orders
        TO metrics_out
        METRIC 'shared_orders_total' HELP 'Shared orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      CREATE PROMETHEUS EXPOSITION EMITTER orders_api
        FROM api_orders
        TO metrics_out
        METRIC 'shared_orders_total' HELP 'Shared orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      """
    When http payload is posted to host "prom-shared-{{test_id}}.example.com" path "/web"
      """
      {"region":"us","count":4}
      """
    And http payload is posted to host "prom-shared-{{test_id}}.example.com" path "/api"
      """
      {"region":"us","count":6}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-shared-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      shared_orders_total{domain="{{domain}}",emitter="orders_web",region="us"} 4
      shared_orders_total{domain="{{domain}}",emitter="orders_api",region="us"} 6
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_emitter
  Scenario: Invalid Prometheus exposition emitter declarations are refused at CREATE
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        secret_tag STRING SENSITIVE,
        count I64
      );
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-invalid-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT http_only ON edge PATH '/http';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE PROMETHEUS EXPOSITION EMITTER orders_a
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      """
    When these Plexus statements fail with "PROMETHEUS"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER wrong_endpoint
        FROM orders
        TO http_only
        METRIC 'wrong_endpoint_total' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "orders_total"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER mismatched_kind
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' GAUGE
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "orders_total"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER mismatched_help
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Different help' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "orders_total"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER mismatched_labels
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'status' = input.region }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "domain"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER reserved_domain_label
        FROM orders
        TO metrics_out
        METRIC 'bad_domain_label' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'domain' = input.region }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "emitter"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER reserved_emitter_label
        FROM orders
        TO metrics_out
        METRIC 'bad_emitter_label' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'emitter' = input.region }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "__reserved"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER dunder_label
        FROM orders
        TO metrics_out
        METRIC 'bad_dunder_label' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { '__reserved' = input.region }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "leak_sensitive"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER sensitive_label
        FROM orders
        TO metrics_out
        METRIC 'sensitive_label_total' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'tag' = input.secret_tag }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "INSTANCES"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER multi_instance
        FROM orders
        INSTANCES 2
        TO metrics_out
        METRIC 'multi_instance_total' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        FLUSH IMMEDIATE;
      """

  @prometheus_exposition_emitter
  Scenario Outline: Prometheus exposition VALUES accepts unquoted value and rejects wrong, upper-case, repeated, and quoted keys on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (
        region STRING,
        count I64
      );
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST edge prom-values-{{test_id}}.example.com;
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE PROMETHEUS EXPOSITION EMITTER orders_total
        FROM orders
        TO metrics_out
        METRIC 'orders_total' HELP 'Completed orders' COUNTER
        MAX SERIES 100
        VALUES { value = input.count }
        LABELS { 'region' = input.region }
        FLUSH IMMEDIATE;
      SHOW CREATE EMITTER orders_total;
      """
    Then the last command output contains
      """
      value = input.count
      """
    And the last command output contains
      """
      'region' = input.region
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET VALUES { value = input.count };
      """
    And these Plexus statements fail with "found count"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER bad_key
        FROM orders
        TO metrics_out
        METRIC 'bad_key_total' COUNTER
        MAX SERIES 100
        VALUES { count = input.count }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "found VALUE"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER upper_key
        FROM orders
        TO metrics_out
        METRIC 'upper_key_total' COUNTER
        MAX SERIES 100
        VALUES { VALUE = input.count }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "duplicate VALUES key 'value'"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER dup_key
        FROM orders
        TO metrics_out
        METRIC 'dup_key_total' COUNTER
        MAX SERIES 100
        VALUES { value = input.count, value = 1 }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "found \"value\""
      """
      ALTER PROMETHEUS EXPOSITION EMITTER orders_total
        SET VALUES { 'value' = input.count };
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_emitter
  Scenario Outline: Histogram families with explicit BUCKETS are served on the owning node and empty on non-owners on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA latency_event (
        route STRING,
        status STRING,
        latency_ms I64
      );
      CREATE WIRE JSON SCHEMA latency_event_wire MODE STRICT (
        route string,
        status string,
        latency_ms integer
      );
      CREATE WIRE JSON CODEC latency_event_codec
        FROM WIRE SCHEMA latency_event_wire
        TO SCHEMA latency_event;
      CREATE RELAY latencies SCHEMA latency_event UNPARAMETRIZED;
      CREATE VHOST edge prom-hist-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT latency_in ON edge PATH '/latencies';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_latencies
        FROM latency_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING latency_event_codec
        TO latencies INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER request_latency
        FROM latencies
        TO metrics_out
        METRIC 'request_latency_ms' HELP 'Request latency in ms' HISTOGRAM BUCKETS (10, 50, 100)
        MAX SERIES 1000
        VALUES { value = input.latency_ms }
        LABELS { 'route' = input.route, 'status' = input.status }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      """
    When http payload is posted to host "prom-hist-{{test_id}}.example.com" path "/latencies"
      """
      {"route":"checkout","status":"ok","latency_ms":5}
      """
    And http payload is posted to host "prom-hist-{{test_id}}.example.com" path "/latencies"
      """
      {"route":"search","status":"ok","latency_ms":25}
      """
    And http payload is posted to host "prom-hist-{{test_id}}.example.com" path "/latencies"
      """
      {"route":"checkout","status":"ok","latency_ms":10}
      """
    And http payload is posted to host "prom-hist-{{test_id}}.example.com" path "/latencies"
      """
      {"route":"checkout","status":"ok","latency_ms":75}
      """
    And http payload is posted to host "prom-hist-{{test_id}}.example.com" path "/latencies"
      """
      {"route":"search","status":"ok","latency_ms":100}
      """
    And http payload is posted to host "prom-hist-{{test_id}}.example.com" path "/latencies"
      """
      {"route":"checkout","status":"ok","latency_ms":120}
      """
    Then within "15s" exactly one node serves Prometheus exposition lines for host "prom-hist-{{test_id}}.example.com" path "/metrics" and all other nodes serve empty exposition
      """
      # HELP request_latency_ms Request latency in ms
      # TYPE request_latency_ms histogram
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="checkout",status="ok",le="10"} 2
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="checkout",status="ok",le="50"} 2
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="checkout",status="ok",le="100"} 3
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="checkout",status="ok",le="+Inf"} 4
      request_latency_ms_sum{domain="{{domain}}",emitter="request_latency",route="checkout",status="ok"} 210
      request_latency_ms_count{domain="{{domain}}",emitter="request_latency",route="checkout",status="ok"} 4
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="search",status="ok",le="10"} 0
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="search",status="ok",le="50"} 1
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="search",status="ok",le="100"} 2
      request_latency_ms_bucket{domain="{{domain}}",emitter="request_latency",route="search",status="ok",le="+Inf"} 2
      request_latency_ms_sum{domain="{{domain}}",emitter="request_latency",route="search",status="ok"} 125
      request_latency_ms_count{domain="{{domain}}",emitter="request_latency",route="search",status="ok"} 2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_emitter
  Scenario Outline: Two histogram emitters in one domain share a Prometheus metric family on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA duration_event (
        route STRING,
        seconds F64
      );
      CREATE WIRE JSON SCHEMA duration_event_wire MODE STRICT (
        route string,
        seconds number
      );
      CREATE WIRE JSON CODEC duration_event_codec
        FROM WIRE SCHEMA duration_event_wire
        TO SCHEMA duration_event;
      CREATE RELAY web_durations SCHEMA duration_event UNPARAMETRIZED;
      CREATE RELAY api_durations SCHEMA duration_event UNPARAMETRIZED;
      CREATE VHOST edge prom-hist-shared-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT web_in ON edge PATH '/web';
      CREATE HTTP ENDPOINT api_in ON edge PATH '/api';
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR ingest_web
        FROM web_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING duration_event_codec
        TO web_durations INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR ingest_api
        FROM api_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING duration_event_codec
        TO api_durations INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE PROMETHEUS EXPOSITION EMITTER latency_web
        FROM web_durations
        TO metrics_out
        METRIC 'latency_seconds' HELP 'Request duration' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
        MAX SERIES 100
        VALUES { value = input.seconds }
        LABELS { 'route' = input.route }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      CREATE PROMETHEUS EXPOSITION EMITTER latency_api
        FROM api_durations
        TO metrics_out
        METRIC 'latency_seconds' HELP 'Request duration' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
        MAX SERIES 100
        VALUES { value = input.seconds }
        LABELS { 'route' = input.route }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      START;
      """
    When http payload is posted to host "prom-hist-shared-{{test_id}}.example.com" path "/web"
      """
      {"route":"home","seconds":0.02}
      """
    And http payload is posted to host "prom-hist-shared-{{test_id}}.example.com" path "/api"
      """
      {"route":"orders","seconds":1.5}
      """
    Then within "15s" the Prometheus exposition across all nodes for host "prom-hist-shared-{{test_id}}.example.com" path "/metrics" serves each series on one owning node
      """
      # HELP latency_seconds Request duration
      # TYPE latency_seconds histogram
      latency_seconds_bucket{domain="{{domain}}",emitter="latency_web",route="home",le="0.01"} 0
      latency_seconds_bucket{domain="{{domain}}",emitter="latency_web",route="home",le="0.025"} 1
      latency_seconds_bucket{domain="{{domain}}",emitter="latency_web",route="home",le="+Inf"} 1
      latency_seconds_sum{domain="{{domain}}",emitter="latency_web",route="home"} 0.02
      latency_seconds_count{domain="{{domain}}",emitter="latency_web",route="home"} 1
      latency_seconds_bucket{domain="{{domain}}",emitter="latency_api",route="orders",le="1"} 0
      latency_seconds_bucket{domain="{{domain}}",emitter="latency_api",route="orders",le="2.5"} 1
      latency_seconds_bucket{domain="{{domain}}",emitter="latency_api",route="orders",le="+Inf"} 1
      latency_seconds_sum{domain="{{domain}}",emitter="latency_api",route="orders"} 1.5
      latency_seconds_count{domain="{{domain}}",emitter="latency_api",route="orders"} 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @prometheus_exposition_emitter
  Scenario: Invalid Prometheus histogram bucket and family declarations are refused at CREATE
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA latency_event (
        route STRING,
        seconds F64
      );
      CREATE RELAY latencies SCHEMA latency_event UNPARAMETRIZED;
      CREATE VHOST edge prom-hist-invalid-{{test_id}}.example.com;
      CREATE PROMETHEUS ENDPOINT metrics_out ON edge PATH '/metrics';
      CREATE PROMETHEUS EXPOSITION EMITTER latency_a
        FROM latencies
        TO metrics_out
        METRIC 'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
        MAX SERIES 100
        VALUES { value = input.seconds }
        LABELS { 'route' = input.route }
        FLUSH IMMEDIATE
        ON ANY ERROR LOG;
      """
    When these Plexus statements fail with "BUCKETS"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER missing_buckets
        FROM latencies
        TO metrics_out
        METRIC 'missing_buckets_seconds' HISTOGRAM
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "BUCKETS"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER counter_with_buckets
        FROM latencies
        TO metrics_out
        METRIC 'counter_with_buckets_total' COUNTER BUCKETS (1, 5)
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "BUCKETS"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER gauge_with_buckets
        FROM latencies
        TO metrics_out
        METRIC 'gauge_with_buckets' GAUGE BUCKETS (1, 5)
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "bucket"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER empty_buckets
        FROM latencies
        TO metrics_out
        METRIC 'empty_buckets_seconds' HISTOGRAM BUCKETS ()
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "increasing"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER decreasing_buckets
        FROM latencies
        TO metrics_out
        METRIC 'decreasing_buckets_seconds' HISTOGRAM BUCKETS (1, 0.5)
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "increasing"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER duplicate_buckets
        FROM latencies
        TO metrics_out
        METRIC 'duplicate_buckets_seconds' HISTOGRAM BUCKETS (1, 1)
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "finite"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER non_finite_buckets
        FROM latencies
        TO metrics_out
        METRIC 'non_finite_buckets_seconds' HISTOGRAM BUCKETS (0.1, 1e309)
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "+Inf"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER explicit_inf_buckets
        FROM latencies
        TO metrics_out
        METRIC 'explicit_inf_buckets_seconds' HISTOGRAM BUCKETS (0.1, +Inf)
        MAX SERIES 100
        VALUES { value = input.seconds }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "latency_seconds"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER mismatched_buckets
        FROM latencies
        TO metrics_out
        METRIC 'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.1, 1, 10)
        MAX SERIES 100
        VALUES { value = input.seconds }
        LABELS { 'route' = input.route }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "le"
      """
      CREATE PROMETHEUS EXPOSITION EMITTER reserved_le_label
        FROM latencies
        TO metrics_out
        METRIC 'reserved_le_seconds' HISTOGRAM BUCKETS (0.1, 1)
        MAX SERIES 100
        VALUES { value = input.seconds }
        LABELS { 'le' = input.route }
        FLUSH IMMEDIATE;
      """
