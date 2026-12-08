Feature: Correlator comparison failures
  A correlator pairs a record that arrives on one side with a record waiting on the other side when
  its CORRELATE WHERE holds. When that comparison cannot be computed for the incoming record, against
  every waiting record or against one of them, the incoming record alone fails with an EVALUATION
  error of the operation correlate. It emits no pair, not even with a waiting record it compared true
  with, and every waiting record stays where it was, with its own timeout, for the records that come
  after it. The failure comes before any route, so no arm is offered it: it is reported, counted and
  not acknowledged.

  @correlator_comparison_failure
  Scenario Outline: A payment whose comparison cannot be computed fails alone, and the orders it met still meet their own payments
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA settle_order (tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA settle_payment (tenant STRING, order_id STRING, amount I64, units I64);
      CREATE SCHEMA settled_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA settle_tenant (tenant STRING);
      CREATE PARAMETRIZER settle_by_tenant SCHEMA settle_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC settle_order_codec TO SCHEMA settle_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA settle_payment_wire MODE STRICT (
        tenant string, order_id string, amount integer, units integer
      );
      CREATE WIRE JSON CODEC settle_payment_codec FROM WIRE SCHEMA settle_payment_wire
        TO SCHEMA settle_payment;
      CREATE RELAY settle_orders SCHEMA settle_order PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settle_payments SCHEMA settle_payment PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settled_orders SCHEMA settled_order PARAMETRIZED BY settle_by_tenant;
      CREATE VHOST settle_host settle-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settle_orders_endpoint ON settle_host PATH '/orders';
      CREATE HTTP ENDPOINT settle_payments_endpoint ON settle_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR settle_orders_ingestor FROM settle_orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING settle_order_codec
        TO settle_orders INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR settle_payments_ingestor
        FROM settle_payments_endpoint MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING settle_payment_codec
        TO settle_payments INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE CORRELATOR settle_payments_to_orders
        LEFT FROM settle_orders
        RIGHT FROM settle_payments
        ATTACHED
        CORRELATE WHERE left.order_id = right.order_id AND right.amount / right.units > 0
        MATCH EARLIEST
        MAX TIME 5m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY settle_by_tenant
        TO settled_orders
          SET tenant = left.tenant,
              order_id = left.order_id,
              item = left.item,
              amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION settled_orders_subscription TO settled_orders;
      START;
      """
    # Both tenants order o1 and o2, and the orders wait for their payments.
    And http payload is posted to host "settle-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"a","order_id":"o1","item":"lamp"},
        {"tenant":"b","order_id":"o1","item":"desk"},
        {"tenant":"a","order_id":"o2","item":"rug"},
        {"tenant":"b","order_id":"o2","item":"chair"}
      ]
      """
    Then cluster observability metric "nervix_messages_total" with labels eventually totals 4 across the nodes that count it
      """
      domain="{{domain}}"
      target_kind="CORRELATOR"
      target="settle_payments_to_orders"
      direction="received"
      relay="settle_orders"
      """
    # A payment of zero units divides by zero against every order of its tenant, so its comparison
    # cannot be computed.
    When endpoint request "unpayable a o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"a","order_id":"o1","amount":999,"units":0}
      """
    And endpoint request "paid b o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"b","order_id":"o1","amount":200,"units":2}
      """
    And endpoint request "paid a o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"a","order_id":"o1","amount":100,"units":1}
      """
    And endpoint request "paid b o2" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"b","order_id":"o2","amount":80,"units":4}
      """
    And endpoint request "paid a o2" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"a","order_id":"o2","amount":50,"units":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"a"} | "order_id":"o1" | "item":"lamp" | "amount":100
      key={"tenant":"b"} | "order_id":"o1" | "item":"desk" | "amount":200
      key={"tenant":"a"} | "order_id":"o2" | "item":"rug" | "amount":50
      key={"tenant":"b"} | "order_id":"o2" | "item":"chair" | "amount":80
      """
    And the relay subscription does not receive a payload within "1s"
    And endpoint request "paid a o1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "paid b o1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "paid a o2" answers HTTP 200 with "completed" cause "none"
    And endpoint request "paid b o2" answers HTTP 200 with "completed" cause "none"
    And endpoint request "unpayable a o1" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      correlator 'settle_payments_to_orders' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the correlator "settle_payments_to_orders"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="correlator"
      node="settle_payments_to_orders"
      class="evaluation"
      operation="correlate"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @correlator_comparison_failure
  Scenario Outline: A payment whose comparison fails against one waiting order fails alone, and every waiting order keeps its own timeout
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA settle_order (tenant STRING, order_id STRING, item STRING, boxes I64);
      CREATE SCHEMA settle_payment (tenant STRING, order_id STRING, amount I64);
      CREATE SCHEMA settled_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA settle_tenant (tenant STRING);
      CREATE PARAMETRIZER settle_by_tenant SCHEMA settle_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC settle_order_codec TO SCHEMA settle_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA settle_payment_wire MODE STRICT (
        tenant string, order_id string, amount integer
      );
      CREATE WIRE JSON CODEC settle_payment_codec FROM WIRE SCHEMA settle_payment_wire
        TO SCHEMA settle_payment;
      CREATE RELAY settle_orders SCHEMA settle_order PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settle_payments SCHEMA settle_payment PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settled_orders SCHEMA settled_order PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY unpaid_orders SCHEMA settle_order PARAMETRIZED BY settle_by_tenant;
      CREATE VHOST settle_host settle-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settle_orders_endpoint ON settle_host PATH '/orders';
      CREATE HTTP ENDPOINT settle_payments_endpoint ON settle_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR settle_orders_ingestor FROM settle_orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING settle_order_codec
        TO settle_orders INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR settle_payments_ingestor
        FROM settle_payments_endpoint MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING settle_payment_codec
        TO settle_payments INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE CORRELATOR settle_payments_to_orders
        LEFT FROM settle_orders
        RIGHT FROM settle_payments
        ATTACHED
        CORRELATE WHERE left.order_id = right.order_id AND right.amount / left.boxes > 0
        MATCH EARLIEST
        MAX TIME 10s
        ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP
        PARAMETRIZED BY settle_by_tenant
        TO settled_orders
          SET tenant = left.tenant,
              order_id = left.order_id,
              item = left.item,
              amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION settled_orders_subscription TO settled_orders;
      CREATE SUBSCRIPTION unpaid_orders_subscription TO unpaid_orders;
      START;
      """
    # Tenant a's order o2 comes in no boxes, so every payment of tenant a divides by zero against it.
    And http payload is posted to host "settle-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"a","order_id":"o1","item":"lamp","boxes":1},
        {"tenant":"b","order_id":"o1","item":"desk","boxes":2},
        {"tenant":"a","order_id":"o2","item":"rug","boxes":0},
        {"tenant":"b","order_id":"o2","item":"chair","boxes":1}
      ]
      """
    Then cluster observability metric "nervix_messages_total" with labels eventually totals 4 across the nodes that count it
      """
      domain="{{domain}}"
      target_kind="CORRELATOR"
      target="settle_payments_to_orders"
      direction="received"
      relay="settle_orders"
      """
    # Tenant a's payment compares true with its order o1 and cannot be compared with its order o2.
    When endpoint request "paid a o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"a","order_id":"o1","amount":100}
      """
    And endpoint request "paid b o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"b","order_id":"o1","amount":200}
      """
    # No payment comes for any other order, so each leaves through its timeout, once, unchanged.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"b"} | "order_id":"o1" | "item":"desk" | "amount":200
      key={"tenant":"a"} | "order_id":"o1" | "item":"lamp" | "boxes":1
      key={"tenant":"a"} | "order_id":"o2" | "item":"rug" | "boxes":0
      key={"tenant":"b"} | "order_id":"o2" | "item":"chair" | "boxes":1
      """
    And the relay subscription does not receive a payload within "1s"
    And endpoint request "paid b o1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "paid a o1" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      correlator 'settle_payments_to_orders' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the correlator "settle_payments_to_orders"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="correlator"
      node="settle_payments_to_orders"
      class="evaluation"
      operation="correlate"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
