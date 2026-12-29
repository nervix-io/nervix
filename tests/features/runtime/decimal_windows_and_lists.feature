Feature: Decimal window aggregates and list functions
  Window aggregates and list functions accept DECIMAL<p, s> of both storage widths (up to 38 digits
  in 128 bits and 39 to 76 digits in 256 bits). SUM, sum, decimal AVG/mean, MIN, MAX, ARG_MIN,
  ARG_MAX, FIRST, LAST, COLLECT_VEC, COLLECT_ARRAY, APPROX_COUNT_DISTINCT, APPROX_TOP_K,
  list_add/sub/mul/div (and _scalar), list_abs, dot, list_argmin and list_argmax stay exact;
  variances, standard deviations, covariances, CORR, APPROX_QUANTILE, PERCENTILE_LINEAR_HISTOGRAM,
  distance, list_median, list_quantile and float AVG/mean read decimals as their closest F64.
  See docs/src/filter-map-functions.md.

  @client_ingestor
  Scenario Outline: Sliding windows compute exact decimal totals, averages, extremes, collections and float statistics across interleaved branches
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (
        tenant STRING,
        id STRING,
        price DECIMAL< 5, 2 >,
        notional DECIMAL< 40, 4 >,
        weight DECIMAL< 5, 2 >,
        units I64
      );
      CREATE SCHEMA payment_summary (
        tenant STRING,
        total DECIMAL< 15, 2 >,
        wide_total DECIMAL< 50, 6 >,
        average DECIMAL< 9, 6 >,
        wide_average DECIMAL< 45, 4 >,
        avg_units DECIMAL< 9, 4 >,
        float_avg F64,
        narrow_avg F32,
        lowest DECIMAL< 5, 2 >,
        highest DECIMAL< 5, 2 >,
        wide_highest DECIMAL< 40, 4 >,
        first_price DECIMAL< 5, 2 >,
        last_price DECIMAL< 5, 2 >,
        cheapest_id STRING,
        priciest_id STRING,
        first_by_weight DECIMAL< 5, 2 >,
        prices_vec VEC< DECIMAL< 5, 2 > >,
        prices_arr ARRAY< DECIMAL< 5, 2 >, 3 >,
        price_var_pop F64,
        price_var_samp F64 OPTIONAL,
        price_stddev_pop F64,
        price_stddev_samp F64 OPTIONAL,
        price_covar_pop F64,
        price_covar_samp F64 OPTIONAL,
        price_corr F64 OPTIONAL,
        price_hist F64
      );
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA payment_summary PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR payments_in
        FROM SCHEMA payment
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 3 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant),
              total = SUM(input.price),
              wide_total = SUM(input.notional),
              average = AVG(input.price),
              wide_average = AVG(input.notional),
              avg_units = AVG(input.units),
              float_avg = AVG(input.price),
              narrow_avg = AVG(input.price),
              lowest = MIN(input.price),
              highest = MAX(input.price),
              wide_highest = MAX(input.notional),
              first_price = FIRST(input.price),
              last_price = LAST(input.price),
              cheapest_id = ARG_MIN(input.id, input.price),
              priciest_id = ARG_MAX(input.id, input.price),
              first_by_weight = ARG_MIN(input.price, input.weight),
              prices_vec = COLLECT_VEC(input.price),
              prices_arr = COLLECT_ARRAY(input.price),
              price_var_pop = VAR_POP(input.price),
              price_var_samp = VAR_SAMP(input.price),
              price_stddev_pop = STDDEV_POP(input.price),
              price_stddev_samp = STDDEV_SAMP(input.price),
              price_covar_pop = COVAR_POP(input.price, input.weight),
              price_covar_samp = COVAR_SAMP(input.price, input.weight),
              price_corr = CORR(input.price, input.weight),
              price_hist = PERCENTILE_LINEAR_HISTOGRAM(input.price, 50, 10, 0, 1000, '0s');
      CREATE SUBSCRIPTION summaries_subscription TO summaries;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WINDOW PROCESSOR payment_window;
      """
    Then the last command output contains
      """
      storage: sum
      """
    Given client "app" is connected to the leader node
    When client "app" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, id STRING, price DECIMAL< 5, 2 >, notional DECIMAL< 40, 4 >, weight DECIMAL< 5, 2 >, units I64"
    And producer "payments" submits batch "first" with rows
      | tenant | id | price  | notional                               | weight | units |
      | acme   | p1 | 500.00 | 100000000000000000000000000000000.1000 | 10.00  | 1     |
      | beta   | b1 | 10.00  | 1.0000                                 | 2.00   | 2     |
      | acme   | p2 | 400.00 | 200000000000000000000000000000000.2000 | 8.00   | 2     |
      | beta   | b2 | 20.00  | 2.0000                                 | 4.00   | 5     |
      | acme   | p3 | 301.00 | 300000000000000000000000000000000.3000 | 6.00   | 4     |
      | beta   | b3 | 30.00  | 3.0000                                 | 6.00   | 8     |
    Then batch "first" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "total":1201.00 | "wide_total":600000000000000000000000000000000.600000 | "average":400.333333 | "wide_average":200000000000000000000000000000000.2000 | "avg_units":2.3333 | "lowest":301.00 | "highest":500.00 | "wide_highest":300000000000000000000000000000000.3000 | "first_price":500.00 | "last_price":301.00 | "cheapest_id":"p3" | "priciest_id":"p1" | "first_by_weight":301.00 | "prices_vec":[500.00,400.00,301.00] | "prices_arr":[500.00,400.00,301.00]
      key={"tenant":"beta"} | "total":60.00 | "wide_total":6.000000 | "average":20.000000 | "wide_average":2.0000 | "avg_units":5.0000 | "float_avg":20.0 | "narrow_avg":20.0 | "lowest":10.00 | "highest":30.00 | "first_price":10.00 | "last_price":30.00 | "cheapest_id":"b1" | "priciest_id":"b3" | "first_by_weight":10.00 | "prices_vec":[10.00,20.00,30.00] | "prices_arr":[10.00,20.00,30.00] | "price_var_samp":100.0 | "price_stddev_samp":10.0 | "price_covar_samp":20.0 | "price_corr":1.0
      """
    # Stepping subtracts p1 (500.00) exactly and admits p4 (100.00), giving 400.00 + 301.00 + 100.00 = 801.00, avg = 267.000000.
    When producer "payments" submits batch "step" with rows
      | tenant | id | price  | notional                               | weight | units |
      | acme   | p4 | 100.00 | 100000000000000000000000000000000.4000 | 2.00   | 6     |
    Then batch "step" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "total":801.00 | "wide_total":600000000000000000000000000000000.900000 | "average":267.000000 | "wide_average":200000000000000000000000000000000.3000 | "avg_units":4.0000 | "lowest":100.00 | "highest":400.00 | "first_price":400.00 | "last_price":100.00 | "cheapest_id":"p4" | "priciest_id":"p2" | "prices_vec":[400.00,301.00,100.00] | "prices_arr":[400.00,301.00,100.00]
      """
    # The aggregates can arrive before the window publishes the rows that its state read sees.
    And within "30s" client "app" sees window "payment_window" hold 4 rows
    When client "app" submits this Plexus command request
      """
      SHOW WINDOW PROCESSOR payment_window STATE rows WHERE branch.tenant = 'beta' FORMAT JSON;
      """
    Then the last processor state section "rows" rows match
      """
      {"branch":{"tenant":"beta"},"fields":{"argument_0":"beta","argument_1":"20.00","argument_10":"20.00","argument_11":"4.00","argument_12":"20.00","argument_13":"4.00","argument_14":"20.00","argument_2":"2.0000","argument_3":5,"argument_4":"20.00","argument_5":"20.00","argument_6":"2.0000","argument_7":"20.00","argument_8":"b2","argument_9":"20.00","id":"b2","notional":"2.0000","price":"20.00","sequence":1,"tenant":"beta","units":5,"weight":"4.00"}}
      {"branch":{"tenant":"beta"},"fields":{"argument_0":"beta","argument_1":"30.00","argument_10":"30.00","argument_11":"6.00","argument_12":"30.00","argument_13":"6.00","argument_14":"30.00","argument_2":"3.0000","argument_3":8,"argument_4":"30.00","argument_5":"30.00","argument_6":"3.0000","argument_7":"30.00","argument_8":"b3","argument_9":"30.00","id":"b3","notional":"3.0000","price":"30.00","sequence":2,"tenant":"beta","units":8,"weight":"6.00"}}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @client_ingestor
  Scenario Outline: Duration windows compute APPROX_COUNT_DISTINCT, APPROX_TOP_K and APPROX_QUANTILE on decimals of both widths
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tick (tenant STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >);
      CREATE SCHEMA tick_sketch (
        tenant STRING,
        distinct_prices I64,
        distinct_notionals I64,
        top_prices VEC< DECIMAL< 10, 2 > >,
        top_notionals VEC< DECIMAL< 40, 4 > >,
        median_price F64 OPTIONAL,
        median_notional F64 OPTIONAL
      );
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY ticks SCHEMA tick PARAMETRIZED BY by_tenant;
      CREATE RELAY sketches SCHEMA tick_sketch PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR ticks_in
        FROM SCHEMA tick
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO ticks INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR sketch_window FROM ticks
        WIDTH 2s DURATION
        STEP 1s DURATION
        MAX STATE SIZE 1MiB
        PARAMETRIZED BY by_tenant
        TO sketches
          SET tenant = FIRST(input.tenant),
              distinct_prices = APPROX_COUNT_DISTINCT(input.price, 8),
              distinct_notionals = APPROX_COUNT_DISTINCT(input.notional, 8),
              top_prices = APPROX_TOP_K(input.price, 2, 32),
              top_notionals = APPROX_TOP_K(input.notional, 1, 32),
              median_price = APPROX_QUANTILE(input.price, 50, 32),
              median_notional = APPROX_QUANTILE(input.notional, 50, 32);
      CREATE SUBSCRIPTION sketches_subscription TO sketches;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "ticks" on ingestor "ticks_in" expecting fields "tenant STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >"
    And producer "ticks" submits batch "first" with rows
      | tenant | price | notional |
      | acme   | 10.00 | 100.0000 |
      | beta   | 50.00 | 500.0000 |
      | acme   | 10.00 | 100.0000 |
      | acme   | 20.00 | 200.0000 |
      | beta   | 50.00 | 500.0000 |
    Then batch "first" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "distinct_prices":2 | "distinct_notionals":2 | "top_prices":[10.00,20.00] | "top_notionals":[100.0000] | "median_price":10.0 | "median_notional":100.0
      key={"tenant":"beta"} | "distinct_prices":1 | "distinct_notionals":1 | "top_prices":[50.00] | "top_notionals":[500.0000] | "median_price":50.0 | "median_notional":500.0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor
  Scenario Outline: Window decimal overflow fails only its own emission, branch eviction drops stale state, and invalid total result types are refused at creation
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tiny_payment (tenant STRING, price DECIMAL< 4, 2 >);
      CREATE SCHEMA tiny_summary (tenant STRING, total DECIMAL< 4, 2 >);
      CREATE SCHEMA bad_scale_summary (tenant STRING, total DECIMAL< 6, 1 >);
      CREATE SCHEMA bad_int_summary (tenant STRING, total I64);
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE WIRE JSON SCHEMA tiny_payment_wire MODE STRICT (tenant string, price number);
      CREATE WIRE JSON CODEC tiny_payment_codec FROM WIRE SCHEMA tiny_payment_wire TO SCHEMA tiny_payment;
      CREATE RELAY tiny_payments SCHEMA tiny_payment PARAMETRIZED BY by_tenant;
      CREATE RELAY tiny_summaries SCHEMA tiny_summary PARAMETRIZED BY by_tenant;
      CREATE RELAY bad_scale_summaries SCHEMA bad_scale_summary PARAMETRIZED BY by_tenant;
      CREATE RELAY bad_int_summaries SCHEMA bad_int_summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge tiny-decimal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/tiny';
      CREATE HTTP ENDPOINT INGESTOR tiny_in
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tiny_payment_codec
        TO tiny_payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR tiny_window FROM tiny_payments
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_tenant
        TO tiny_summaries
          SET tenant = FIRST(input.tenant),
              total = SUM(input.price);
      """
    When each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                                          | diagnostic |
      | CREATE WINDOW PROCESSOR bad_scale FROM tiny_payments WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant TO bad_scale_summaries SET tenant = FIRST(input.tenant), total = SUM(input.price); | DECIMAL    |
      | CREATE WINDOW PROCESSOR bad_int FROM tiny_payments WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant TO bad_int_summaries SET tenant = FIRST(input.tenant), total = SUM(input.price);     | CAST       |
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION tiny_summaries_subscription TO tiny_summaries;
      START;
      """
    # Branch "overflow" totals 150.00 which does not fit DECIMAL<4, 2>; branch "ok" totals 30.50;
    # branch "third" evicts the least-recently-used branch and still totals cleanly.
    When http payload is posted to node "node-1" with host "tiny-decimal-{{test_id}}.example.com" path "/tiny"
      """
      {"tenant":"overflow","price":80.00}
      """
    And http payload is posted to node "node-1" with host "tiny-decimal-{{test_id}}.example.com" path "/tiny"
      """
      {"tenant":"ok","price":10.25}
      """
    And http payload is posted to node "node-1" with host "tiny-decimal-{{test_id}}.example.com" path "/tiny"
      """
      {"tenant":"overflow","price":70.00}
      """
    And http payload is posted to node "node-1" with host "tiny-decimal-{{test_id}}.example.com" path "/tiny"
      """
      {"tenant":"ok","price":20.25}
      """
    And http payload is posted to node "node-1" with host "tiny-decimal-{{test_id}}.example.com" path "/tiny"
      """
      {"tenant":"third","price":11.10}
      """
    And http payload is posted to node "node-1" with host "tiny-decimal-{{test_id}}.example.com" path "/tiny"
      """
      {"tenant":"third","price":22.20}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"ok"} | "total":30.50
      key={"tenant":"third"} | "total":33.30
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      key={"tenant":"overflow"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor @slots_2
  Scenario Outline: Moved, restarted and backed-up decimal windows keep exact retained state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_amt (tenant STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >);
      CREATE SCHEMA order_total (
        tenant STRING,
        total DECIMAL< 15, 2 >,
        average DECIMAL< 12, 4 >,
        wide_total DECIMAL< 50, 4 >,
        highest DECIMAL< 10, 2 >
      );
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY order_amts SCHEMA order_amt PARAMETRIZED BY by_tenant;
      CREATE RELAY order_totals SCHEMA order_total PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_amt
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO order_amts INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR durable_window FROM order_amts
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_tenant
        TO order_totals
          SET tenant = FIRST(input.tenant),
              total = SUM(input.price),
              average = AVG(input.price),
              wide_total = SUM(input.notional),
              highest = MAX(input.price);
      CREATE SUBSCRIPTION order_totals_subscription TO order_totals;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "tenant STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >"
    And producer "orders" submits batch "part1" with rows
      | tenant | price  | notional                               |
      | acme   | 100.00 | 100000000000000000000000000000000.1000 |
      | beta   | 50.00  | 5.0000                                 |
    Then batch "part1" completes
    And within "30s" client "app" sees window "durable_window" section "rows" rows matching
      """
      {"branch":{"tenant":"acme"},"fields":{"argument_0":"acme","argument_1":"100.00","argument_2":"100000000000000000000000000000000.1000","argument_3":"100.00","notional":"100000000000000000000000000000000.1000","price":"100.00","sequence":0,"tenant":"acme"}}
      {"branch":{"tenant":"beta"},"fields":{"argument_0":"beta","argument_1":"50.00","argument_2":"5.0000","argument_3":"50.00","notional":"5.0000","price":"50.00","sequence":0,"tenant":"beta"}}
      """
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 30s" from node "{{leader}}" into "decimal_window.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the cluster is restarted
    Given client "restarted_app" is connected to the leader node
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted_totals_subscription TO order_totals;
      """
    And client "restarted_app" opens producer "orders_after_restart" on ingestor "orders_in" expecting fields "tenant STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >"
    And producer "orders_after_restart" submits batch "part2" with rows
      | tenant | price  | notional                               |
      | acme   | 200.00 | 200000000000000000000000000000000.2000 |
      | beta   | 75.00  | 7.5000                                 |
      | acme   | 301.00 | 300000000000000000000000000000000.3000 |
      | beta   | 25.00  | 2.5000                                 |
    Then batch "part2" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "total":601.00 | "average":200.3333 | "wide_total":600000000000000000000000000000000.6000 | "highest":301.00
      key={"tenant":"beta"} | "total":150.00 | "average":50.0000 | "wide_total":15.0000 | "highest":75.00
      """
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored-"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "domain {{domain}} --as {{domain}}_restored" from "decimal_window.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_restored" with 0 resource versions and 8 models
    Given the active domain is "{{domain}}_restored"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_totals_subscription TO order_totals;
      START;
      """
    Given client "restored_app" is connected to the leader node
    When client "restored_app" opens producer "orders_restored" on ingestor "orders_in" expecting fields "tenant STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >"
    And producer "orders_restored" submits batch "part2_restored" with rows
      | tenant | price | notional |
      | acme   | 10.00 | 1.0000   |
      | acme   | 20.00 | 2.0000   |
      | beta   | 10.00 | 1.0000   |
      | beta   | 40.00 | 4.0000   |
    Then batch "part2_restored" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "total":130.00 | "average":43.3333 | "wide_total":100000000000000000000000000000003.1000 | "highest":100.00
      key={"tenant":"beta"} | "total":100.00 | "average":33.3333 | "wide_total":10.0000 | "highest":50.00
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @slots_2
  Scenario: Relocating a decimal window on three nodes preserves exact retained state
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_amt (tenant STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >);
      CREATE SCHEMA order_total (
        tenant STRING,
        total DECIMAL< 15, 2 >,
        average DECIMAL< 12, 4 >,
        wide_total DECIMAL< 50, 4 >
      );
      CREATE WIRE JSON SCHEMA order_amt_wire MODE STRICT (tenant string, price number, notional number);
      CREATE WIRE JSON CODEC order_amt_codec FROM WIRE SCHEMA order_amt_wire TO SCHEMA order_amt;
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY order_amts SCHEMA order_amt PARAMETRIZED BY by_tenant;
      CREATE RELAY order_totals SCHEMA order_total PARAMETRIZED BY by_tenant;
      CREATE VHOST edge relocate-decimal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR orders_in
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_amt_codec
        TO order_amts INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR moving_decimal_window FROM order_amts
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_tenant
        TO order_totals
          SET tenant = FIRST(input.tenant),
              total = SUM(input.price),
              average = AVG(input.price),
              wide_total = SUM(input.notional);
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "moving_decimal_window" is saved as placeholder "window_owner"
    And the first replica for scheduled "window_processor" "moving_decimal_window" in the last cluster status is saved as placeholder "window_destination"
    When http payload is posted to node "{{window_destination}}" with host "relocate-decimal-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","price":500.00,"notional":100000000000000000000000000000000.1000}
      """
    And http payload is posted to node "{{window_destination}}" with host "relocate-decimal-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","price":10.00,"notional":1.0000}
      """
    Given window processor "moving_decimal_window" has complete checkpoints for both branches on replica "{{window_destination}}" of owner "{{window_owner}}"
    When these Plexus commands are executed on node "{{window_destination}}"
      """
      RELOCATE WINDOW PROCESSOR moving_decimal_window ONTO NODE {{window_destination}} IGNORE PREFERENCES;
      """
    Then within "90s" node "{{window_destination}}" eventually reports scheduled "window_processor" "moving_decimal_window" owner equals placeholder "window_destination"
    And node "{{window_destination}}" observability metric "nervix_graph_node_shared_state_input_bytes" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      kind="window_processor"
      node="moving_decimal_window"
      """
    Then node "{{window_destination}}" eventually observes a stable leader
    When these Plexus commands are executed on node "{{window_destination}}"
      """
      CREATE SUBSCRIPTION relocated_totals_subscription TO order_totals;
      """
    And http payload is posted to node "{{window_destination}}" with host "relocate-decimal-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","price":400.00,"notional":200000000000000000000000000000000.2000}
      """
    And http payload is posted to node "{{window_destination}}" with host "relocate-decimal-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","price":20.00,"notional":2.0000}
      """
    And http payload is posted to node "{{window_destination}}" with host "relocate-decimal-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","price":301.00,"notional":300000000000000000000000000000000.3000}
      """
    And http payload is posted to node "{{window_destination}}" with host "relocate-decimal-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","price":30.00,"notional":3.0000}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "total":1201.00 | "average":400.3333 | "wide_total":600000000000000000000000000000000.6000
      key={"tenant":"beta"} | "total":60.00 | "average":20.0000 | "wide_total":6.0000
      """

  Scenario Outline: List arithmetic, dot, distance, sum, mean and statistics work on decimals of both widths
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA basket (
        id STRING,
        prices VEC< DECIMAL< 5, 2 > >,
        rates VEC< DECIMAL< 5, 4 > >,
        wide_prices VEC< DECIMAL< 40, 4 > >,
        counts VEC< I64 >,
        factor DECIMAL< 5, 4 >,
        divisor DECIMAL< 5, 2 >
      );
      CREATE WIRE JSON SCHEMA basket_wire MODE STRICT (
        id string,
        prices array,
        rates array,
        wide_prices array,
        counts array,
        factor number,
        divisor number
      );
      CREATE WIRE JSON CODEC basket_codec FROM WIRE SCHEMA basket_wire TO SCHEMA basket;
      CREATE SCHEMA basket_result (
        id STRING,
        total DECIMAL< 15, 2 > OPTIONAL,
        wide_total DECIMAL< 50, 6 > OPTIONAL,
        avg_dec DECIMAL< 9, 6 > OPTIONAL,
        avg_int_dec DECIMAL< 9, 4 > OPTIONAL,
        avg_f64 F64 OPTIONAL,
        added VEC< DECIMAL< 8, 4 > > OPTIONAL,
        subbed VEC< DECIMAL< 8, 4 > > OPTIONAL,
        multiplied VEC< DECIMAL< 11, 6 > > OPTIONAL,
        divided VEC< DECIMAL< 13, 6 > > OPTIONAL,
        add_s VEC< DECIMAL< 8, 4 > > OPTIONAL,
        sub_s VEC< DECIMAL< 8, 4 > > OPTIONAL,
        mul_s VEC< DECIMAL< 11, 6 > > OPTIONAL,
        div_s VEC< DECIMAL< 11, 6 > > OPTIONAL,
        abs_prices VEC< DECIMAL< 5, 2 > > OPTIONAL,
        dot_val DECIMAL< 11, 6 > OPTIONAL,
        dist_val F64 OPTIONAL,
        var_pop F64 OPTIONAL,
        var_samp F64 OPTIONAL,
        stddev_pop F64 OPTIONAL,
        stddev_samp F64 OPTIONAL,
        median F64 OPTIONAL,
        q75 F64 OPTIONAL,
        min_idx I64 OPTIONAL,
        max_idx I64 OPTIONAL
      );
      CREATE RELAY baskets SCHEMA basket UNPARAMETRIZED;
      CREATE RELAY basket_results SCHEMA basket_result UNPARAMETRIZED;
      CREATE VHOST edge decimal-lists-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/baskets';
      CREATE HTTP ENDPOINT INGESTOR baskets_in
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING basket_codec
        TO baskets INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION compute_baskets FROM baskets UNPARAMETRIZED
        TO basket_results
          SET id = input.id,
              total = sum(input.prices),
              wide_total = sum(input.wide_prices),
              avg_dec = mean(input.prices),
              avg_int_dec = mean(input.counts),
              avg_f64 = mean(input.prices),
              added = list_add(input.prices, input.rates),
              subbed = list_sub(input.prices, input.rates),
              multiplied = list_mul(input.prices, input.rates),
              divided = list_div(input.prices, input.rates),
              add_s = list_add_scalar(input.prices, input.factor),
              sub_s = list_sub_scalar(input.prices, input.factor),
              mul_s = list_mul_scalar(input.prices, input.factor),
              div_s = list_div_scalar(input.prices, input.divisor),
              abs_prices = list_abs(input.prices),
              dot_val = dot(input.prices, input.rates),
              dist_val = distance(input.prices, input.rates),
              var_pop = list_var_pop(input.prices),
              var_samp = list_var_samp(input.prices),
              stddev_pop = list_stddev_pop(input.prices),
              stddev_samp = list_stddev_samp(input.prices),
              median = list_median(input.prices),
              q75 = list_quantile(input.prices, 75),
              min_idx = list_argmin(input.prices),
              max_idx = list_argmax(input.prices)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION basket_results_subscription TO basket_results;
      START;
      """
    When http payload is posted to node "node-1" with host "decimal-lists-{{test_id}}.example.com" path "/baskets"
      """
      {
        "id": "b1",
        "prices": [500.00, 400.00, 301.00],
        "rates": [0.5000, 0.2500, 1.0000],
        "wide_prices": [100000000000000000000000000000000.1000, 200000000000000000000000000000000.2000],
        "counts": [1, 2, 4],
        "factor": 0.1000,
        "divisor": 2.00
      }
      """
    And http payload is posted to node "node-1" with host "decimal-lists-{{test_id}}.example.com" path "/baskets"
      """
      {
        "id": "b2",
        "prices": [-10.00, 20.00, 30.00],
        "rates": [1.0000, 2.0000, 3.0000],
        "wide_prices": [-1.5000, 2.5000],
        "counts": [2, 4],
        "factor": 0.5000,
        "divisor": 4.00
      }
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"b1" | "total":1201.00 | "wide_total":300000000000000000000000000000000.300000 | "avg_dec":400.333333 | "avg_int_dec":2.3333 | "added":[500.5000,400.2500,302.0000] | "subbed":[499.5000,399.7500,300.0000] | "multiplied":[250.000000,100.000000,301.000000] | "divided":[1000.000000,1600.000000,301.000000] | "add_s":[500.1000,400.1000,301.1000] | "sub_s":[499.9000,399.9000,300.9000] | "mul_s":[50.000000,40.000000,30.100000] | "div_s":[250.000000,200.000000,150.500000] | "abs_prices":[500.00,400.00,301.00] | "dot_val":651.000000 | "median":400.0 | "min_idx":2 | "max_idx":0
      "id":"b2" | "total":40.00 | "wide_total":1.000000 | "avg_dec":13.333333 | "avg_int_dec":3.0000 | "abs_prices":[10.00,20.00,30.00] | "dot_val":120.000000 | "median":20.0 | "min_idx":0 | "max_idx":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
