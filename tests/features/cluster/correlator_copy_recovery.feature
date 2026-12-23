@correlator_copy_recovery
Feature: The records a correlator holds survive the loss of its server
  A correlator pairs records of two inputs, for example an order with its payment. It holds a record
  until the partner arrives or MAX TIME passes. It copies the records it holds to the replicas of
  its unit, so when its server is lost, the node that takes over still has them: a partner that
  arrives later meets its record, and a record that nobody matches still gets the action of its ON
  CORRELATION TIMEOUT. No source here can send a record again, so what the copy lacks is lost.

  # Promotion needs a lost owner and a surviving replica, so these run on three nodes only.
  Background:
    Given HTTP receiver "shop" is running
    And runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    # The correlators run on node-3, which each scenario loses. The leader stays on node-1, which
    # serves every read and takes every record.
    When leadership is transferred to node "node-1"

  Scenario Outline: A promoted replica pairs every held order as MATCH <match_policy> chooses and times out the unpaid ones
    When these Plexus commands are executed on the leader node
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
      CREATE VHOST shop_host correlator-copy-{{test_id}}.example.com;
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
        LEFT FROM orders WHERE left.item != ''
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
        LEFT FROM open_orders WHERE left.item != ''
        RIGHT FROM payments
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 90s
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
      RELOCATE CORRELATOR settle_orders ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE CORRELATOR remind_orders ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "correlator" "settle_orders" owner "node-3"
    And within "60s" node "node-1" eventually reports scheduled "correlator" "remind_orders" owner "node-3"
    And the first replica for scheduled "correlator" "settle_orders" in the last cluster status is saved as placeholder "settle_replica"
    And the first replica for scheduled "correlator" "remind_orders" in the last cluster status is saved as placeholder "remind_replica"
    # An order that names no item is filtered out. It opens its tenant's branch and leaves nothing
    # waiting there, so a backup, which would wait for a held order, can name both branches.
    When http payload is posted to node "node-1" with host "correlator-copy-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"acme","order_id":"o-0","item":""},{"tenant":"beta","order_id":"o-0","item":""}]
      """
    And http payload is posted to node "node-1" with host "correlator-copy-{{test_id}}.example.com" path "/open-orders"
      """
      [{"tenant":"acme","order_id":"o-0","item":""},{"tenant":"beta","order_id":"o-0","item":""}]
      """
    Given within "60s" a backup names both branches of correlator "settle_orders"
    And within "60s" a backup names both branches of correlator "remind_orders"
    # Each tenant places order o-1 twice, so the match policy decides which of the two a payment
    # meets. Each request holds the records of both tenants, and each tenant's records of one request
    # reach the correlator together, so the first copy of a branch holds all of them.
    When http payload is posted to node "node-1" with host "correlator-copy-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"acme","order_id":"o-1","item":"early lamp"},
        {"tenant":"beta","order_id":"o-1","item":"early desk"},
        {"tenant":"acme","order_id":"o-2","item":"rug"},
        {"tenant":"beta","order_id":"o-2","item":"vase"},
        {"tenant":"acme","order_id":"o-1","item":"late lamp"},
        {"tenant":"beta","order_id":"o-1","item":"late desk"}
      ]
      """
    And http payload is posted to node "node-1" with host "correlator-copy-{{test_id}}.example.com" path "/open-orders"
      """
      [
        {"tenant":"acme","order_id":"o-9","item":"chair"},
        {"tenant":"beta","order_id":"o-9","item":"table"}
      ]
      """
    Then within "30s" a client of every node sees correlator "settle_orders" hold 6 rows
    And within "30s" a client of every node sees correlator "remind_orders" hold 2 rows
    Given correlator "settle_orders" has complete checkpoints for both branches on replica "{{settle_replica}}" of owner "node-3"
    And correlator "remind_orders" has complete checkpoints for both branches on replica "{{remind_replica}}" of owner "node-3"
    When node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "90s" node "node-1" eventually reports scheduled "correlator" "settle_orders" taken over from "node-3" with no reset of "correlator_records"
    And within "90s" node "node-1" eventually reports scheduled "correlator" "remind_orders" taken over from "node-3" with no reset of "correlator_records"
    # Every payment arrives only now, on the node that took over.
    And node "node-1" eventually accepts http traffic for host "correlator-copy-{{test_id}}.example.com" path "/payments"
      """
      [
        {"tenant":"beta","order_id":"o-1","amount":20},
        {"tenant":"acme","order_id":"o-1","amount":10},
        {"tenant":"beta","order_id":"o-2","amount":200},
        {"tenant":"acme","order_id":"o-2","amount":100}
      ]
      """
    And within "180s" HTTP receiver "shop" receives at least 6 requests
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

  Scenario: A held payment keeps the discount it read when it arrived, after the loss of its server as before it
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placed_order (tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA received_payment (tenant STRING, order_id STRING, amount I64);
      CREATE SCHEMA tenant_discount (tenant STRING, percent I64);
      CREATE SCHEMA paid_order (tenant STRING, order_id STRING, amount I64, percent I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA order_key (order_id STRING);
      CREATE JAQ JSON CODEC placed_orders_codec TO SCHEMA placed_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC received_payments_codec TO SCHEMA received_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC tenant_discounts_codec TO SCHEMA tenant_discount
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA paid_order_wire MODE STRICT (tenant string, order_id string, amount integer, percent integer);
      CREATE WIRE JSON CODEC paid_order_codec FROM WIRE SCHEMA paid_order_wire TO SCHEMA paid_order;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA received_payment PARAMETRIZED BY by_tenant;
      CREATE RELAY discounts SCHEMA tenant_discount PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_tenant;
      CREATE VHOST shop_host correlator-discount-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_endpoint ON shop_host PATH '/orders';
      CREATE HTTP ENDPOINT payments_endpoint ON shop_host PATH '/payments';
      CREATE HTTP ENDPOINT discounts_endpoint ON shop_host PATH '/discounts';
      CREATE HTTP ENDPOINT INGESTOR orders_ingestor FROM orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placed_orders_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payments_ingestor FROM payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING received_payments_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR discounts_ingestor FROM discounts_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tenant_discounts_codec
        TO discounts INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_orders
        LEFT FROM orders
        RIGHT FROM payments WHERE right.amount > 0
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE discounts REQUIRED WAIT
        TO paid_orders
          SET tenant = left.tenant, order_id = left.order_id, amount = right.amount,
            percent = relay_state.discounts.percent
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
      RELOCATE CORRELATOR settle_orders ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "correlator" "settle_orders" owner "node-3"
    And the first replica for scheduled "correlator" "settle_orders" in the last cluster status is saved as placeholder "settle_replica"
    # Every payment waits for its tenant's first discount, so each reads it when it arrives.
    When http payload is posted to node "node-1" with host "correlator-discount-{{test_id}}.example.com" path "/discounts"
      """
      [{"tenant":"acme","percent":10},{"tenant":"beta","percent":20}]
      """
    # A payment of nothing is filtered out. It opens its tenant's branch and leaves nothing waiting
    # there, so a backup, which would wait for a held payment, can name both branches.
    And http payload is posted to node "node-1" with host "correlator-discount-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"acme","order_id":"o-0","amount":0},{"tenant":"beta","order_id":"o-0","amount":0}]
      """
    Given within "60s" a backup names both branches of correlator "settle_orders"
    When http payload is posted to node "node-1" with host "correlator-discount-{{test_id}}.example.com" path "/payments"
      """
      [
        {"tenant":"acme","order_id":"o-1","amount":1},
        {"tenant":"beta","order_id":"o-1","amount":2},
        {"tenant":"acme","order_id":"o-2","amount":100},
        {"tenant":"beta","order_id":"o-2","amount":200}
      ]
      """
    Then within "30s" a client of every node sees correlator "settle_orders" hold 4 rows
    Given correlator "settle_orders" has complete checkpoints for both branches on replica "{{settle_replica}}" of owner "node-3"
    # The discounts change while the payments wait. Every order arrives after the change.
    When http payload is posted to node "node-1" with host "correlator-discount-{{test_id}}.example.com" path "/discounts"
      """
      [{"tenant":"acme","percent":11},{"tenant":"beta","percent":22}]
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "discounts" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"percent":11,"tenant":"acme"}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "discounts" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"percent":22,"tenant":"beta"}}
      """
    # Without a failover, each pair shows the discount its payment read.
    When http payload is posted to node "node-1" with host "correlator-discount-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"beta","order_id":"o-1","item":"desk"},{"tenant":"acme","order_id":"o-1","item":"lamp"}]
      """
    Then HTTP receiver "shop" eventually captures one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-1","amount":1,"percent":10}
      """
    And HTTP receiver "shop" eventually captures one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-1","amount":2,"percent":20}
      """
    When node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "90s" node "node-1" eventually reports scheduled "correlator" "settle_orders" taken over from "node-3" with no reset of "correlator_records"
    And node "node-1" eventually accepts http traffic for host "correlator-discount-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"beta","order_id":"o-2","item":"vase"},{"tenant":"acme","order_id":"o-2","item":"rug"}]
      """
    # The other payments met their orders on the node that took over, with the same discounts.
    And within "60s" HTTP receiver "shop" receives at least 4 requests
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-2","amount":100,"percent":10}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-2","amount":200,"percent":20}
      """
    And HTTP receiver "shop" has captured exactly 4 requests

  Scenario: An order of an evicted branch never returns with the copy the promoted replica continues from
    When these Plexus commands are executed on the leader node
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
      CREATE VHOST shop_host correlator-eviction-{{test_id}}.example.com;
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
        LEFT FROM orders WHERE left.item != ''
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
      RELOCATE CORRELATOR settle_orders ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "correlator" "settle_orders" owner "node-3"
    And the first replica for scheduled "correlator" "settle_orders" in the last cluster status is saved as placeholder "settle_replica"
    # An order that names no item is filtered out. It opens or renews its tenant's branch and leaves
    # nothing waiting there, so a backup, which would wait for a held order, can name both branches.
    When http payload is posted to node "node-1" with host "correlator-eviction-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"acme","order_id":"o-0","item":""},{"tenant":"beta","order_id":"o-0","item":""}]
      """
    Given within "60s" a backup names both branches of correlator "settle_orders"
    When http payload is posted to node "node-1" with host "correlator-eviction-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"acme","order_id":"o-1","item":"evicted lamp"}]
      """
    Then within "30s" a client of every node sees correlator "settle_orders" hold 1 rows
    Given correlator "settle_orders" has a complete checkpoint for its only branch with records on replica "{{settle_replica}}" of owner "node-3"
    # The least recently active branch gives way to a new one. That is acme once beta was active
    # after it, so gamma takes the place of acme, whose order leaves with its branch.
    When physical time passes for "1s"
    And http payload is posted to node "node-1" with host "correlator-eviction-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"beta","order_id":"o-0","item":""}]
      """
    And physical time passes for "1s"
    And http payload is posted to node "node-1" with host "correlator-eviction-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"gamma","order_id":"o-0","item":""}]
      """
    Then within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY orders WHERE (tenant = 'acme');
      """
    And within "30s" a client of every node sees correlator "settle_orders" hold 0 rows
    Given within "60s" a backup names both branches of correlator "settle_orders"
    When http payload is posted to node "node-1" with host "correlator-eviction-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"beta","order_id":"o-1","item":"desk"},{"tenant":"gamma","order_id":"o-1","item":"vase"}]
      """
    Then within "30s" a client of every node sees correlator "settle_orders" hold 2 rows
    Given correlator "settle_orders" has complete checkpoints for both branches on replica "{{settle_replica}}" of owner "node-3"
    When node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "90s" node "node-1" eventually reports scheduled "correlator" "settle_orders" taken over from "node-3" with no reset of "correlator_records"
    And node "node-1" eventually accepts http traffic for host "correlator-eviction-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"beta","order_id":"o-1","amount":2},{"tenant":"gamma","order_id":"o-1","amount":3}]
      """
    And within "60s" HTTP receiver "shop" receives at least 2 requests
    # acme returns as a new branch. Its payment finds no order and waits, until acme orders again.
    Given client "reader" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "correlator-eviction-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"acme","order_id":"o-1","amount":1}]
      """
    Then within "30s" client "reader" sees correlator "settle_orders" hold 1 rows
    When http payload is posted to node "node-1" with host "correlator-eviction-{{test_id}}.example.com" path "/orders"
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
