@correlator_restart
Feature: The records a correlator holds survive a crash of their only server, and no saved copy repeats one
  A correlator saves the records it holds on its own disk as well as on its replicas. A server that
  crashes and starts again continues from its last save, so an order placed before the crash still
  meets a payment made after it, or still gets the action of its ON CORRELATION TIMEOUT. A STOP that
  an operator enforces ends the correlator at once, so its START continues from the last save too.

  A change that an operator plans, such as a graceful STOP or a move, gives the records a correlator
  holds back to their source, which sends them again. The saved copy must not bring them back as
  well: each record waits once. A record that left with its branch doesn't come back either.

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
        endpoint = '{{http_receiver.shop}}', timeout_ms = 60000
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
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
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
        endpoint = '{{http_receiver.shop}}', timeout_ms = 60000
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
    # Save the order from acme so a stale copy could bring it back after eviction.
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And http payload is posted to server process node "node-1" with host "correlator-crash-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"gamma","order_id":"o-1","item":"vase"}]
      """
    Then within "30s" client "before" sees correlator "settle_orders" section "left" rows matching
      """
      {"branch":{"tenant":"beta"},"correlation_key":{"order_id":"o-1"},"fields":{"tenant":"beta","order_id":"o-1","item":"desk"}}
      {"branch":{"tenant":"gamma"},"correlation_key":{"order_id":"o-1"},"fields":{"tenant":"gamma","order_id":"o-1","item":"vase"}}
      """
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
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

  Scenario Outline: An enforced STOP leaves the orders of the last copy, which continue after START on <cluster_size> nodes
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
      CREATE VHOST shop_host correlator-enforced-{{test_id}}.example.com;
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
        endpoint = '{{http_receiver.shop}}', timeout_ms = 60000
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
    # An order that names no item is filtered out. It opens its tenant's branch and leaves nothing
    # waiting there, so a backup, which would wait for a held order, can name both branches.
    And http payload is posted to node "node-1" with host "correlator-enforced-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"acme","order_id":"o-0","item":""},{"tenant":"beta","order_id":"o-0","item":""}]
      """
    Given within "60s" a backup names both branches of correlator "settle_orders"
    When http payload is posted to node "node-1" with host "correlator-enforced-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"acme","order_id":"o-1","item":"lamp"},{"tenant":"beta","order_id":"o-1","item":"desk"}]
      """
    Given client "reader" is connected to node "node-1" with cluster seeds
    Then within "30s" client "reader" sees correlator "settle_orders" hold 2 rows
    Given correlator "settle_orders" has stored checkpoints for both branches on owner "node-1"
    When these Plexus commands are executed on the leader node
      """
      STOP ENFORCE AFTER 0s;
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "correlator-enforced-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"beta","order_id":"o-1","amount":2},{"tenant":"acme","order_id":"o-1","amount":1}]
      """
    And within "60s" HTTP receiver "shop" receives at least 2 requests
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-1","item":"lamp","amount":1}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-1","item":"desk","amount":2}
      """
    And HTTP receiver "shop" has captured exactly 2 requests

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Every change here ends the correlators' branch tasks on purpose, and Kafka sends the orders they
  # held again. An order that a saved copy brought back as well would wait twice, and nobody pays the
  # orders o-9, so its timeout would be reported twice. A replacement keeps what a waiting order means,
  # so the new correlator finds the copy of the one before it. A redefinition waits for a cancellation
  # instead of a payment, on a relay of another schema, so a copy made before it no longer applies.
  Scenario Outline: An order that a planned change gives back to its source waits once more, and only once, after <operation> on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "shop" is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "correlator_orders_{{test_id}}" exists with 1 partitions
    And Kafka topic "correlator_open_orders_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placed_order (tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA received_payment (tenant STRING, order_id STRING, amount I64);
      CREATE SCHEMA paid_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA cancelled_order (tenant STRING, order_id STRING, reason STRING);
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
      CREATE RELAY cancellations SCHEMA cancelled_order PARAMETRIZED BY by_tenant;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_tenant;
      CREATE RELAY unpaid_orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_ingestor
        FROM kafka_main TOPIC 'correlator_orders_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'correlator_orders_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING placed_orders_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR open_orders_ingestor
        FROM kafka_main TOPIC 'correlator_open_orders_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'correlator_open_orders_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING placed_orders_codec
        TO open_orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE VHOST shop_host correlator-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payments_endpoint ON shop_host PATH '/payments';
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
      CREATE CORRELATOR remind_orders
        LEFT FROM open_orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 30s
        ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP
        PARAMETRIZED BY by_tenant
        TO paid_orders
          SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT shop_api CONFIG {
        endpoint = '{{http_receiver.shop}}', timeout_ms = 60000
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
      RELOCATE CORRELATOR settle_orders ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE CORRELATOR remind_orders ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then Kafka consumer group "correlator_orders_group_{{test_id}}" eventually has 1 consumers
    And Kafka consumer group "correlator_open_orders_group_{{test_id}}" eventually has 1 consumers
    Given client "reader" is connected to node "node-1" with cluster seeds
    When Kafka message is published to topic "correlator_orders_{{test_id}}"
      """
      [{"tenant":"acme","order_id":"o-1","item":"lamp"},{"tenant":"beta","order_id":"o-1","item":"desk"}]
      """
    Then within "30s" client "reader" sees correlator "settle_orders" hold 2 rows
    When Kafka message is published to topic "correlator_open_orders_{{test_id}}"
      """
      [{"tenant":"acme","order_id":"o-9","item":"chair"},{"tenant":"beta","order_id":"o-9","item":"table"}]
      """
    Then within "30s" client "reader" sees correlator "remind_orders" hold 2 rows
    # A saved copy has the waiting orders before the change gives them back to the source.
    When these Plexus commands are executed on the leader node
      """
      SYNC <saved_level> CANCEL AFTER 60s;
      """
    And these Plexus commands are executed on the leader node
      """
      <change>
      """
    Then node "node-1" eventually accepts http traffic for host "correlator-change-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"beta","order_id":"o-1","amount":2},{"tenant":"acme","order_id":"o-1","amount":1}]
      """
    And within "120s" HTTP receiver "shop" receives at least 4 requests
    # An order that a copy brought back would have waited longer than the one Kafka sent again, so
    # both have been reported once nothing waits any more.
    And within "90s" client "reader" sees correlator "remind_orders" hold 0 rows
    When physical time passes for "2s"
    Then HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"acme","order_id":"o-1","item":"lamp","amount":1}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /paid

      {"tenant":"beta","order_id":"o-1","item":"desk","amount":2}
      """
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
    And HTTP receiver "shop" has captured exactly 4 requests

    Examples:
      | cluster_size | replica_count | saved_level             | operation       | change                                                                                                                                                                                                                                                                                                                                                                                                                                  |
      | 1            | 0             | DURABLE TO OWNER        | a graceful STOP | STOP; START;                                                                                                                                                                                                                                                                                                                                                                                                                            |
      | 3            | 1             | IN MEMORY TO 1 REPLICAS | a graceful STOP | STOP; START;                                                                                                                                                                                                                                                                                                                                                                                                                            |
      | 3            | 1             | IN MEMORY TO 1 REPLICAS | a move          | RELOCATE CORRELATOR settle_orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE CORRELATOR remind_orders ONTO NODE node-2 IGNORE PREFERENCES;                                                                                                                                                                                                                                                                                           |
      | 1            | 0             | DURABLE TO OWNER        | a replacement   | BEGIN; DROP CORRELATOR remind_orders; CREATE CORRELATOR remind_orders LEFT FROM open_orders RIGHT FROM payments CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id MATCH EARLIEST MAX TIME 40s ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP PARAMETRIZED BY by_tenant TO paid_orders SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount FLUSH IMMEDIATE; COMMIT; |
      | 3            | 1             | IN MEMORY TO 1 REPLICAS | a replacement   | BEGIN; DROP CORRELATOR remind_orders; CREATE CORRELATOR remind_orders LEFT FROM open_orders RIGHT FROM payments CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id MATCH EARLIEST MAX TIME 40s ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP PARAMETRIZED BY by_tenant TO paid_orders SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount FLUSH IMMEDIATE; COMMIT; |
      | 1            | 0             | DURABLE TO OWNER        | a redefinition  | BEGIN; DROP CORRELATOR remind_orders; CREATE CORRELATOR remind_orders LEFT FROM open_orders RIGHT FROM cancellations CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id MATCH LATEST MAX TIME 40s ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP PARAMETRIZED BY by_tenant TO paid_orders SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = 0 FLUSH IMMEDIATE; COMMIT;         |
      | 3            | 1             | IN MEMORY TO 1 REPLICAS | a redefinition  | BEGIN; DROP CORRELATOR remind_orders; CREATE CORRELATOR remind_orders LEFT FROM open_orders RIGHT FROM cancellations CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id MATCH LATEST MAX TIME 40s ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP PARAMETRIZED BY by_tenant TO paid_orders SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = 0 FLUSH IMMEDIATE; COMMIT;         |

  # A new partition count waits until no correlator holds an order, so both orders reach their
  # timeout before the count changes. Under two partitions both tenants lie in partition 1, so their
  # next order moves their branches there, each with its copy. A copy that still named the first
  # order would report it a second time.
  Scenario Outline: An order that was reported before its branch moved to another partition is reported only once on <cluster_size> nodes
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
      CREATE RELAY open_orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA received_payment PARAMETRIZED BY by_tenant;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_tenant;
      CREATE RELAY unpaid_orders SCHEMA placed_order PARAMETRIZED BY by_tenant;
      CREATE VHOST shop_host correlator-repartition-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT open_orders_endpoint ON shop_host PATH '/open-orders';
      CREATE HTTP ENDPOINT payments_endpoint ON shop_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR open_orders_ingestor FROM open_orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placed_orders_codec
        TO open_orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payments_ingestor FROM payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING received_payments_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR remind_orders
        LEFT FROM open_orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP
        PARAMETRIZED BY by_tenant
        TO paid_orders
          SET tenant = left.tenant, order_id = left.order_id, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT shop_api CONFIG {
        endpoint = '{{http_receiver.shop}}', timeout_ms = 60000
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
    And http payload is posted to node "node-1" with host "correlator-repartition-{{test_id}}.example.com" path "/open-orders"
      """
      [{"tenant":"acme","order_id":"o-1","item":"chair"},{"tenant":"beta","order_id":"o-1","item":"table"}]
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 2;
      """
    And http payload is posted to node "node-1" with host "correlator-repartition-{{test_id}}.example.com" path "/open-orders"
      """
      [{"tenant":"beta","order_id":"o-2","item":"vase"},{"tenant":"acme","order_id":"o-2","item":"lamp"}]
      """
    Then within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And within "120s" HTTP receiver "shop" receives at least 4 requests
    # An order that a copy brought back would be reported as soon as its branch starts, because its
    # time has passed.
    When physical time passes for "2s"
    Then HTTP receiver "shop" captured one request that is
      """
      POST /unpaid

      {"tenant":"acme","order_id":"o-1","item":"chair"}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /unpaid

      {"tenant":"beta","order_id":"o-1","item":"table"}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /unpaid

      {"tenant":"acme","order_id":"o-2","item":"lamp"}
      """
    And HTTP receiver "shop" captured one request that is
      """
      POST /unpaid

      {"tenant":"beta","order_id":"o-2","item":"vase"}
      """
    And HTTP receiver "shop" has captured exactly 4 requests

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
