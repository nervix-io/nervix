@correlator_restart
Feature: The records a correlator holds survive a crash of their only server, and nothing else brings them back
  A correlator saves the records it holds on its own disk as well as on its replicas. A server that
  crashes and starts again continues from its last save, so an order placed before the crash still
  meets a payment made after it, or still gets the action of its ON CORRELATION TIMEOUT.

  An operation that an operator plans, such as a STOP or a move, cuts the records a correlator holds
  and reports them as cut. A record that was reported as cut, or that left with its branch, never
  comes back from a saved copy: a later partner waits for a new one instead.

  Scenario Outline: A server that crashed pairs every saved order as MATCH <match_policy> chooses and times out the unpaid ones
    Given HTTP receiver "shop" is running
    And a 1 node nervix-server process cluster is started with state snapshot interval "100ms"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placed_order (tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA received_payment (tenant STRING, order_id STRING, amount I64);
      CREATE SCHEMA paid_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA order_key (order_id STRING);
      CREATE JAQ JSON CODEC placed_orders_codec TO SCHEMA placed_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC received_payments_codec TO SCHEMA received_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA placed_order_wire MODE STRICT (tenant string, order_id string, item string);
      CREATE WIRE JSON CODEC placed_order_codec FROM WIRE SCHEMA placed_order_wire TO SCHEMA placed_order;
      CREATE WIRE JSON SCHEMA paid_order_wire MODE STRICT (tenant string, order_id string, item string, amount integer);
      CREATE WIRE JSON CODEC paid_order_codec FROM WIRE SCHEMA paid_order_wire TO SCHEMA paid_order;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE RELAY open_orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA received_payment PARAMETRIZED BY by_tenant;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_tenant;
      CREATE RELAY unpaid_orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE VHOST shop_host correlator-crash-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_endpoint ON shop_host PATH '/orders';
      CREATE HTTP ENDPOINT open_orders_endpoint ON shop_host PATH '/open-orders';
      CREATE HTTP ENDPOINT payments_endpoint ON shop_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR orders_ingestor FROM orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placed_orders_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR open_orders_ingestor FROM open_orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placed_orders_codec
        TO open_orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payments_ingestor FROM payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING received_payments_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_orders
        LEFT FROM orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH <match_policy>
        MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO paid_orders
          SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      CREATE CORRELATOR remind_orders
        LEFT FROM open_orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 60s
        ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP
        PARAMETRIZED BY by_tenant
        TO paid_orders
          SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT shop_api CONFIG {
        'endpoint' = '{{http_receiver.shop}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER paid_orders_output FROM paid_orders
        TO shop_api METHOD 'POST' PATH '/paid'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING paid_order_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER unpaid_orders_output FROM unpaid_orders
        TO shop_api METHOD 'POST' PATH '/unpaid'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING placed_order_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And client "before" is connected to server process node "node-1"
    # Each tenant places order o-1 twice, so the match policy decides which of the two a payment
    # meets.
    When http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"acme","order_id":"o-1","item":"early lamp"},
        {"tenant":"beta","order_id":"o-1","item":"early desk"},
        {"tenant":"acme","order_id":"o-2","item":"rug"},
        {"tenant":"beta","order_id":"o-2","item":"vase"}
      ]
      """
    Then within "30s" client "before" sees correlator "settle_orders" hold 4 rows
    When http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"beta","order_id":"o-1","item":"late desk"},
        {"tenant":"acme","order_id":"o-1","item":"late lamp"}
      ]
      """
    And http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/open-orders"
      """
      [
        {"tenant":"acme","order_id":"o-9","item":"chair"},
        {"tenant":"beta","order_id":"o-9","item":"table"}
      ]
      """
    Then within "30s" client "before" sees correlator "settle_orders" hold 6 rows
    And within "30s" client "before" sees correlator "remind_orders" hold 2 rows
    # A branch publishes what it holds once a second, and the server saves it 100 ms later.
    When physical time passes for "4s"
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And server process node "node-1" eventually accepts http payload with host "correlator-crash-{{test_id}}.example.com" path "/payments"
      """
      [
        {"tenant":"beta","order_id":"o-1","amount":20},
        {"tenant":"acme","order_id":"o-1","amount":10},
        {"tenant":"beta","order_id":"o-2","amount":200},
        {"tenant":"acme","order_id":"o-2","amount":100}
      ]
      """
    Then within "120s" HTTP receiver "shop" receives at least 6 requests
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-1","item":"<chosen> lamp","amount":10}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-1","item":"<chosen> desk","amount":20}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-2","item":"rug","amount":100}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-2","item":"vase","amount":200}
      """
    # Nobody pays the orders o-9, so each leaves through the action of its timeout.
    And HTTP receiver "shop" captured one request that is
      """
      POST /unpaid

      {"tenant":"acme","order_id":"o-9","item":"chair"}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /unpaid

      {"tenant":"beta","order_id":"o-9","item":"table"}
      """
    And HTTP receiver "shop" has captured exactly 6 requests

    Examples:
      | match_policy | chosen |
      | EARLIEST     | early  |
      | LATEST       | late   |

  Scenario: An order of an evicted branch never returns when its server crashes and starts again
    Given HTTP receiver "shop" is running
    And a 1 node nervix-server process cluster is started with state snapshot interval "100ms"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placed_order (tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA received_payment (tenant STRING, order_id STRING, amount I64);
      CREATE SCHEMA paid_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA order_key (order_id STRING);
      CREATE JAQ JSON CODEC placed_orders_codec TO SCHEMA placed_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC received_payments_codec TO SCHEMA received_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA paid_order_wire MODE STRICT (tenant string, order_id string, item string, amount integer);
      CREATE WIRE JSON CODEC paid_order_codec FROM WIRE SCHEMA paid_order_wire TO SCHEMA paid_order;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA received_payment PARAMETRIZED BY by_tenant;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_tenant;
      CREATE VHOST shop_host correlator-crash-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_endpoint ON shop_host PATH '/orders';
      CREATE HTTP ENDPOINT payments_endpoint ON shop_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR orders_ingestor FROM orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placed_orders_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payments_ingestor FROM payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING received_payments_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_orders
        LEFT FROM orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO paid_orders
          SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT shop_api CONFIG {
        'endpoint' = '{{http_receiver.shop}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER paid_orders_output FROM paid_orders
        TO shop_api METHOD 'POST' PATH '/paid'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING paid_order_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And client "before" is connected to server process node "node-1"
    When http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"acme","order_id":"o-1","item":"evicted lamp"}]
      """
    Then within "30s" client "before" sees correlator "settle_orders" hold 1 rows
    # The least recently active branch gives way to a new one, so beta has to be active after acme.
    When physical time passes for "1s"
    And http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"beta","order_id":"o-1","item":"desk"}]
      """
    Then within "30s" client "before" sees correlator "settle_orders" hold 2 rows
    # The order of acme is saved before gamma takes the place of its branch.
    When physical time passes for "4s"
    And http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"gamma","order_id":"o-1","item":"vase"}]
      """
    And physical time passes for "4s"
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And client "after" is connected to server process node "node-1"
    Then within "60s" client "after" sees correlator "settle_orders" hold 2 rows
    When server process node "node-1" eventually accepts http payload with host "correlator-crash-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"beta","order_id":"o-1","amount":2},{"tenant":"gamma","order_id":"o-1","amount":3}]
      """
    Then within "60s" HTTP receiver "shop" receives at least 2 requests
    # acme returns as a new branch. Its payment finds no order and waits, until acme orders again.
    When http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"acme","order_id":"o-1","amount":1}]
      """
    Then within "30s" client "after" sees correlator "settle_orders" hold 1 rows
    When http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"acme","order_id":"o-1","item":"new lamp"}]
      """
    Then within "60s" HTTP receiver "shop" receives at least 3 requests
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-1","item":"desk","amount":2}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"gamma","order_id":"o-1","item":"vase","amount":3}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-1","item":"new lamp","amount":1}
      """
    And HTTP receiver "shop" has captured exactly 3 requests

  # Every change here ends the correlator's branch tasks on purpose, and what they hold is cut. The
  # copies saved while the orders waited must not bring one back.
  Scenario Outline: Orders that a planned change cut never return on <cluster_size> nodes after <change>
    Given HTTP receiver "shop" is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placed_order (tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA received_payment (tenant STRING, order_id STRING, amount I64);
      CREATE SCHEMA paid_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA failed_pair (reason STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA order_key (order_id STRING);
      CREATE JAQ JSON CODEC placed_orders_codec TO SCHEMA placed_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC received_payments_codec TO SCHEMA received_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA paid_order_wire MODE STRICT (tenant string, order_id string, item string, amount integer);
      CREATE WIRE JSON CODEC paid_order_codec FROM WIRE SCHEMA paid_order_wire TO SCHEMA paid_order;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA received_payment PARAMETRIZED BY by_tenant;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_tenant;
      CREATE RELAY failed_pairs SCHEMA failed_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST shop_host correlator-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_endpoint ON shop_host PATH '/orders';
      CREATE HTTP ENDPOINT payments_endpoint ON shop_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR orders_ingestor FROM orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placed_orders_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payments_ingestor FROM payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING received_payments_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_orders
        LEFT FROM orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO paid_orders
          SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT shop_api CONFIG {
        'endpoint' = '{{http_receiver.shop}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER paid_orders_output FROM paid_orders
        TO shop_api METHOD 'POST' PATH '/paid'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING paid_order_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE CORRELATOR settle_orders ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Given client "reader" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "correlator-change-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"acme","order_id":"o-1","item":"cut lamp"},
        {"tenant":"beta","order_id":"o-1","item":"cut desk"}
      ]
      """
    Then within "30s" client "reader" sees correlator "settle_orders" hold 2 rows
    # Long enough for a copy of the waiting orders to be published, saved and replicated.
    When physical time passes for "3s"
    And these Plexus commands are executed on the leader node
      """
      <change>
      """
    Then node "node-1" eventually accepts http traffic for host "correlator-change-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"beta","order_id":"o-1","amount":2},{"tenant":"acme","order_id":"o-1","amount":1}]
      """
    # Neither payment meets an order, so both wait until each tenant orders again.
    And within "60s" client "reader" sees correlator "settle_orders" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    When http payload is posted to node "node-1" with host "correlator-change-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"beta","order_id":"o-1","item":"new desk"},
        {"tenant":"acme","order_id":"o-1","item":"new lamp"}
      ]
      """
    Then within "60s" HTTP receiver "shop" receives at least 2 requests
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-1","item":"new lamp","amount":1}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-1","item":"new desk","amount":2}
      """
    And HTTP receiver "shop" has captured exactly 2 requests

    Examples:
      | cluster_size | replica_count | change                                                                                      |
      | 1            | 0             | STOP; START;                                                                                |
      | 3            | 1             | STOP; START;                                                                                |
      | 1            | 0             | STOP ENFORCE AFTER 0s; START;                                                               |
      | 3            | 1             | STOP ENFORCE AFTER 0s; START;                                                               |
      | 1            | 0             | ALTER CORRELATOR settle_orders ADD ON ANY ERROR SEND TO failed_pairs SET reason = error.message; |
      | 3            | 1             | ALTER CORRELATOR settle_orders ADD ON ANY ERROR SEND TO failed_pairs SET reason = error.message; |
      | 3            | 1             | RELOCATE CORRELATOR settle_orders ONTO NODE node-2 IGNORE PREFERENCES;                      |
