Feature: Correlator keys
  A correlator pairs a record that arrives on one side with a record waiting on the other side of
  its branch when the keys both sides construct are equal. Each side builds its key on its own, from
  its own record only, as a record of one named schema: it can inherit fields, rename them or
  compute them. The key is computed once, when the record arrives, and an arrival looks only at the
  waiting records with an equal key. SHOW CORRELATOR STATE lists every waiting record with the key
  it waits under.

  Scenario Outline: An order and a payment pair when the keys each side builds are equal, and only inside their branch
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pay_order (region STRING, tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA pay_payment (region STRING, tenant STRING, order_ref STRING, amount I64);
      CREATE SCHEMA paid_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA order_key (tenant STRING, order_id STRING);
      CREATE SCHEMA pay_region (region STRING);
      CREATE PARAMETRIZER by_region SCHEMA pay_region TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC pay_order_codec TO SCHEMA pay_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC pay_payment_codec TO SCHEMA pay_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY pay_orders SCHEMA pay_order PARAMETRIZED BY by_region;
      CREATE RELAY pay_payments SCHEMA pay_payment PARAMETRIZED BY by_region;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_region;
      CREATE VHOST pay_host pay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_endpoint ON pay_host PATH '/orders';
      CREATE HTTP ENDPOINT acknowledged_orders_endpoint ON pay_host PATH '/acknowledged-orders';
      CREATE HTTP ENDPOINT payments_endpoint ON pay_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR orders_ingestor FROM orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING pay_order_codec
        TO pay_orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR acknowledged_orders_ingestor
        FROM acknowledged_orders_endpoint MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING pay_order_codec
        TO pay_orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payments_ingestor
        FROM payments_endpoint MODE ACK MAX 32 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING pay_payment_codec
        TO pay_payments INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE CORRELATOR pay_orders_by_key
        LEFT FROM pay_orders
        RIGHT FROM pay_payments
        ATTACHED
        CORRELATE BY SCHEMA order_key
          LEFT INHERIT tenant SET order_id = lower(left.order_id)
          RIGHT INHERIT tenant SET order_id = lower(right.order_ref)
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_region
        TO paid_orders
          SET tenant = left.tenant,
              order_id = left.order_id,
              item = left.item,
              amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION paid_orders_subscription TO paid_orders;
      START;
      """
    And client "reader" connects to node "node-1"
    # Tenant north orders AbC in both regions, and tenant south orders XyZ in eu.
    And http payload is posted to host "pay-{{test_id}}.example.com" path "/orders"
      """
      [
        {"region":"eu","tenant":"north","order_id":"AbC","item":"lamp"},
        {"region":"eu","tenant":"south","order_id":"XyZ","item":"rug"},
        {"region":"us","tenant":"north","order_id":"AbC","item":"desk"}
      ]
      """
    Then within "30s" client "reader" sees correlator "pay_orders_by_key" hold 3 rows
    # Each payment lowercases its own reference. North's eu payment meets north's eu order, never
    # the us one, and south's payment for abc has no order of its own yet.
    When endpoint request "north eu payment" is posted on node "node-1" host "pay-{{test_id}}.example.com" path "/payments"
      """
      [{"region":"eu","tenant":"north","order_ref":"abc","amount":10}]
      """
    And endpoint request "south eu payment" is posted on node "node-1" host "pay-{{test_id}}.example.com" path "/payments"
      """
      [{"region":"eu","tenant":"south","order_ref":"abc","amount":20}]
      """
    And endpoint request "north us payment" is posted on node "node-1" host "pay-{{test_id}}.example.com" path "/payments"
      """
      [{"region":"us","tenant":"north","order_ref":"ABC","amount":30}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"region":"eu"} | "tenant":"north" | "order_id":"AbC" | "item":"lamp" | "amount":10
      key={"region":"us"} | "tenant":"north" | "order_id":"AbC" | "item":"desk" | "amount":30
      """
    And endpoint request "north eu payment" answers HTTP 200 with "completed" cause "none"
    And endpoint request "north us payment" answers HTTP 200 with "completed" cause "none"
    And within "30s" client "reader" sees correlator "pay_orders_by_key" hold 2 rows
    # Both waiting records are eu's; the us branch still runs, holding nothing, until its TTL.
    And the last processor state counts 2 rows in 2 branches
    # Each waiting record shows the key it waits under beside its own fields.
    And the last processor state section "left" rows match
      """
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"south","order_id":"xyz"},"fields":{"region":"eu","tenant":"south","order_id":"XyZ","item":"rug"}}
      """
    And the last processor state section "right" rows match
      """
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"south","order_id":"abc"},"fields":{"region":"eu","tenant":"south","order_ref":"abc","amount":20}}
      """
    # The key's fields keep their declared names, in key schema order, after the record's own.
    And the last processor state section "right" ends with the correlation key fields "tenant, order_id"
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR pay_orders_by_key STATE right WHERE branch.region = 'eu' AND correlation_key.order_id = 'abc' FORMAT JSON;
      """
    Then the typed inspection used its unit owner and a remote page when the cluster permits it
    And the last processor state section "right" rows match
      """
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"south","order_id":"abc"},"fields":{"region":"eu","tenant":"south","order_ref":"abc","amount":20}}
      """
    # South's order arrives after its payment and meets it; both records' sources hear that the pair
    # was processed.
    When endpoint request "south eu order" is posted on node "node-1" host "pay-{{test_id}}.example.com" path "/acknowledged-orders"
      """
      [{"region":"eu","tenant":"south","order_id":"ABC","item":"chair"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"region":"eu"} | "tenant":"south" | "order_id":"ABC" | "item":"chair" | "amount":20
      """
    And endpoint request "south eu order" answers HTTP 200 with "completed" cause "none"
    And endpoint request "south eu payment" answers HTTP 200 with "completed" cause "none"
    And within "30s" client "reader" sees correlator "pay_orders_by_key" hold 1 rows
    And the last processor state has no "right" rows
    And the relay subscription does not receive a payload within "1s"
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CORRELATOR pay_orders_by_key;
      """
    Then the last command output contains
      """
      CORRELATE BY SCHEMA order_key
      """
    And the last command output contains
      """
      LEFT INHERIT tenant SET order_id = lower(left.order_id)
      """
    And the last command output contains
      """
      RIGHT INHERIT tenant SET order_id = lower(right.order_ref)
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CORRELATOR pay_orders_by_key;
      """
    Then the last command output contains
      """
      correlate by: SCHEMA order_key LEFT INHERIT tenant SET order_id = lower(left.order_id) RIGHT INHERIT tenant SET order_id = lower(right.order_ref)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Of several waiting orders with one key, MATCH <match_policy> pairs the <position> and acknowledges the others
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pay_order (region STRING, tenant STRING, order_id STRING, item STRING);
      CREATE SCHEMA pay_payment (region STRING, tenant STRING, order_id STRING, amount I64);
      CREATE SCHEMA paid_order (tenant STRING, order_id STRING, item STRING, amount I64);
      CREATE SCHEMA order_key (tenant STRING, order_id STRING);
      CREATE SCHEMA pay_region (region STRING);
      CREATE PARAMETRIZER by_region SCHEMA pay_region TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC pay_order_codec TO SCHEMA pay_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC pay_payment_codec TO SCHEMA pay_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY pay_orders SCHEMA pay_order PARAMETRIZED BY by_region;
      CREATE RELAY pay_payments SCHEMA pay_payment PARAMETRIZED BY by_region;
      CREATE RELAY paid_orders SCHEMA paid_order PARAMETRIZED BY by_region;
      CREATE VHOST pay_host pay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders_endpoint ON pay_host PATH '/orders';
      CREATE HTTP ENDPOINT payments_endpoint ON pay_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR orders_ingestor FROM orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING pay_order_codec
        TO pay_orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payments_ingestor FROM payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING pay_payment_codec
        TO pay_payments INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE CORRELATOR pay_orders_by_key
        LEFT FROM pay_orders
        RIGHT FROM pay_payments
        CORRELATE BY SCHEMA order_key
          LEFT INHERIT tenant, order_id
          RIGHT INHERIT tenant, order_id
        MATCH <match_policy>
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_region
        TO paid_orders
          SET tenant = left.tenant,
              order_id = left.order_id,
              item = left.item,
              amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION paid_orders_subscription TO paid_orders;
      START;
      """
    And client "reader" connects to node "node-1"
    # Three orders wait under one key, in the order they arrived, and one waits under another key.
    And http payload is posted to host "pay-{{test_id}}.example.com" path "/orders"
      """
      [
        {"region":"eu","tenant":"north","order_id":"o1","item":"lamp"},
        {"region":"eu","tenant":"north","order_id":"o1","item":"desk"},
        {"region":"eu","tenant":"north","order_id":"o2","item":"chair"},
        {"region":"eu","tenant":"north","order_id":"o1","item":"rug"}
      ]
      """
    Then within "30s" client "reader" sees correlator "pay_orders_by_key" hold 4 rows
    When http payload is posted to host "pay-{{test_id}}.example.com" path "/payments"
      """
      [{"region":"eu","tenant":"north","order_id":"o1","amount":10}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "order_id":"o1" | "item":"<paired_item>" | "amount":10
      """
    # The other orders of that key are acknowledged without a pair, and the order of the other key
    # still waits.
    And within "30s" client "reader" sees correlator "pay_orders_by_key" hold 1 rows
    And the last processor state section "left" rows match
      """
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"north","order_id":"o2"},"fields":{"region":"eu","tenant":"north","order_id":"o2","item":"chair"}}
      """
    When http payload is posted to host "pay-{{test_id}}.example.com" path "/payments"
      """
      [{"region":"eu","tenant":"north","order_id":"o1","amount":11}]
      """
    Then within "30s" client "reader" sees correlator "pay_orders_by_key" hold 2 rows
    And the last processor state section "right" rows match
      """
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"north","order_id":"o1"},"fields":{"region":"eu","tenant":"north","order_id":"o1","amount":11}}
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | match_policy | position | paired_item |
      | 1            | EARLIEST     | earliest | lamp        |
      | 3            | EARLIEST     | earliest | lamp        |
      | 1            | LATEST       | latest   | rug         |
      | 3            | LATEST       | latest   | rug         |

  @correlator_key_failure
  Scenario Outline: A record whose key cannot be computed fails alone, and the records waiting on the other side keep waiting for their partners
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA settle_order (tenant STRING, order_no I64, cap I64, item STRING);
      CREATE SCHEMA settle_payment (tenant STRING, order_no I64, cap I64, amount I64);
      CREATE SCHEMA settled_order (tenant STRING, order_no I64, item STRING, amount I64);
      CREATE SCHEMA order_number_key (tenant STRING, order_no I64);
      CREATE SCHEMA settle_tenant (tenant STRING);
      CREATE PARAMETRIZER settle_by_tenant SCHEMA settle_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC settle_order_codec TO SCHEMA settle_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC settle_payment_codec TO SCHEMA settle_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY settle_orders SCHEMA settle_order PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settle_payments SCHEMA settle_payment PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settled_orders SCHEMA settled_order PARAMETRIZED BY settle_by_tenant;
      CREATE VHOST settle_host settle-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settle_orders_endpoint ON settle_host PATH '/orders';
      CREATE HTTP ENDPOINT settle_payments_endpoint ON settle_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR settle_orders_ingestor
        FROM settle_orders_endpoint MODE ACK MAX 32 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING settle_order_codec
        TO settle_orders INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR settle_payments_ingestor
        FROM settle_payments_endpoint MODE ACK MAX 32 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING settle_payment_codec
        TO settle_payments INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_payments_to_orders
        LEFT FROM settle_orders
        RIGHT FROM settle_payments
        ATTACHED
        CORRELATE BY SCHEMA order_number_key
          LEFT INHERIT tenant SET order_no = clamp(left.order_no, 0, left.cap)
          RIGHT INHERIT tenant SET order_no = clamp(right.order_no, 0, right.cap)
        MATCH EARLIEST
        MAX TIME 5m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY settle_by_tenant
        TO settled_orders
          SET tenant = left.tenant,
              order_no = left.order_no,
              item = left.item,
              amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION settled_orders_subscription TO settled_orders;
      START;
      """
    And client "reader" connects to node "node-1"
    # A cap below zero puts clamp's lower bound above its upper bound, so that record has no key. With
    # nothing waiting, each side's failure is its record's alone.
    When endpoint request "unkeyable lonely order" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"a","order_no":9,"cap":-1,"item":"vase"}]
      """
    Then endpoint request "unkeyable lonely order" answers HTTP 503 with "processing_failed" cause "rejected"
    When endpoint request "unkeyable lonely payment" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"a","order_no":9,"cap":-1,"amount":90}]
      """
    Then endpoint request "unkeyable lonely payment" answers HTTP 503 with "processing_failed" cause "rejected"
    And the relay subscription does not receive a payload within "1s"
    # Orders o1 and o2 wait. A payment without a key fails alone, and both orders keep waiting.
    When endpoint request "order o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"a","order_no":1,"cap":100,"item":"lamp"},{"tenant":"a","order_no":2,"cap":100,"item":"rug"}]
      """
    Then within "30s" client "reader" sees correlator "settle_payments_to_orders" hold 2 rows
    When endpoint request "unkeyable payment" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"a","order_no":1,"cap":-1,"amount":999}]
      """
    Then endpoint request "unkeyable payment" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "30s" client "reader" sees correlator "settle_payments_to_orders" hold 2 rows
    # A payment for order 3 waits. An order without a key fails alone, and the payment keeps waiting.
    When endpoint request "payment o3" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"a","order_no":3,"cap":100,"amount":30}]
      """
    Then within "30s" client "reader" sees correlator "settle_payments_to_orders" hold 3 rows
    When endpoint request "unkeyable order" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"a","order_no":3,"cap":-1,"item":"desk"}]
      """
    Then endpoint request "unkeyable order" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "30s" client "reader" sees correlator "settle_payments_to_orders" hold 3 rows
    # Later valid arrivals still meet the right partners.
    When endpoint request "payment o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"a","order_no":1,"cap":100,"amount":10}]
      """
    And endpoint request "order o3" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"a","order_no":3,"cap":100,"item":"chair"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"a"} | "order_no":1 | "item":"lamp" | "amount":10
      key={"tenant":"a"} | "order_no":3 | "item":"chair" | "amount":30
      """
    And the relay subscription does not receive a payload within "1s"
    And endpoint request "payment o1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "payment o3" answers HTTP 200 with "completed" cause "none"
    And endpoint request "order o3" answers HTTP 200 with "completed" cause "none"
    And within "30s" client "reader" sees correlator "settle_payments_to_orders" hold 1 rows
    And the last processor state section "left" rows match
      """
      {"branch":{"tenant":"a"},"correlation_key":{"tenant":"a","order_no":2},"fields":{"tenant":"a","order_no":2,"cap":100,"item":"rug"}}
      """
    And within "10s" the active session observes a server error containing
      """
      correlator 'settle_payments_to_orders' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the correlator "settle_payments_to_orders"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 4 across the nodes that count it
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

  @correlator_key_failure
  Scenario Outline: The correlator's own arms receive a record whose key cannot be computed, with only its own side set
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA settle_order (tenant STRING, order_no I64, cap I64, item STRING);
      CREATE SCHEMA settle_payment (tenant STRING, order_no I64, cap I64, amount I64);
      CREATE SCHEMA settled_order (tenant STRING, order_no I64, item STRING, amount I64);
      CREATE SCHEMA unkeyable_order (tenant STRING, order_no I64, item STRING, operation STRING);
      CREATE SCHEMA unkeyable_payment (tenant STRING, order_no I64, amount I64, operation STRING);
      CREATE SCHEMA order_number_key (tenant STRING, order_no I64);
      CREATE SCHEMA settle_tenant (tenant STRING);
      CREATE PARAMETRIZER settle_by_tenant SCHEMA settle_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC settle_order_codec TO SCHEMA settle_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC settle_payment_codec TO SCHEMA settle_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY settle_orders SCHEMA settle_order PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settle_payments SCHEMA settle_payment PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY settled_orders SCHEMA settled_order PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY unkeyable_orders SCHEMA unkeyable_order PARAMETRIZED BY settle_by_tenant;
      CREATE RELAY unkeyable_payments SCHEMA unkeyable_payment PARAMETRIZED BY settle_by_tenant;
      CREATE VHOST settle_host settle-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settle_orders_endpoint ON settle_host PATH '/orders';
      CREATE HTTP ENDPOINT settle_payments_endpoint ON settle_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR settle_orders_ingestor
        FROM settle_orders_endpoint MODE ACK MAX 32 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING settle_order_codec
        TO settle_orders INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR settle_payments_ingestor
        FROM settle_payments_endpoint MODE ACK MAX 32 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING settle_payment_codec
        TO settle_payments INHERIT ALL PARAMETRIZED BY settle_by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_payments_to_orders
        LEFT FROM settle_orders
        RIGHT FROM settle_payments
        ATTACHED
        CORRELATE BY SCHEMA order_number_key
          LEFT INHERIT tenant SET order_no = clamp(left.order_no, 0, left.cap)
          RIGHT INHERIT tenant SET order_no = clamp(right.order_no, 0, right.cap)
        MATCH EARLIEST
        MAX TIME 5m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY settle_by_tenant
        ON EVALUATION ERROR WHERE is_null(right.amount)
          SEND TO unkeyable_orders SET tenant = coalesce(left.tenant, ''),
            order_no = coalesce(left.order_no, 0), item = coalesce(left.item, ''),
            operation = error.operation
        ON EVALUATION ERROR WHERE is_null(left.item)
          SEND TO unkeyable_payments SET tenant = coalesce(right.tenant, ''),
            order_no = coalesce(right.order_no, 0), amount = coalesce(right.amount, 0),
            operation = error.operation
        TO settled_orders
          SET tenant = left.tenant,
              order_no = left.order_no,
              item = left.item,
              amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unkeyable_orders_subscription TO unkeyable_orders;
      CREATE SUBSCRIPTION unkeyable_payments_subscription TO unkeyable_payments;
      START;
      """
    And client "reader" connects to node "node-1"
    And endpoint request "order o1" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"a","order_no":1,"cap":100,"item":"lamp"}]
      """
    Then within "30s" client "reader" sees correlator "settle_payments_to_orders" hold 1 rows
    # An order's failed key reaches the arms with no right record set, and a payment's with no left
    # record set, so each lands in its own side's relay, and the waiting order stays.
    When endpoint request "unkeyable order" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/orders"
      """
      [{"tenant":"a","order_no":9,"cap":-1,"item":"vase"}]
      """
    And endpoint request "unkeyable payment" is posted on node "node-1" host "settle-{{test_id}}.example.com" path "/payments"
      """
      [{"tenant":"a","order_no":1,"cap":-1,"amount":90}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"a"} | "order_no":9 | "item":"vase" | "operation":"correlate"
      key={"tenant":"a"} | "order_no":1 | "amount":90 | "operation":"correlate"
      """
    And the relay subscription does not receive a payload within "1s"
    And endpoint request "unkeyable order" answers HTTP 200 with "completed" cause "none"
    And endpoint request "unkeyable payment" answers HTTP 200 with "completed" cause "none"
    And within "30s" client "reader" sees correlator "settle_payments_to_orders" hold 1 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A key field a side leaves out is a typed NULL that meets only another NULL of the same tenant
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA ref_order (region STRING, tenant STRING, item STRING);
      CREATE SCHEMA ref_payment (region STRING, tenant STRING, ref STRING OPTIONAL, amount I64);
      CREATE SCHEMA ref_paid (tenant STRING, item STRING, amount I64);
      CREATE SCHEMA ref_key (tenant STRING, ref STRING OPTIONAL);
      CREATE SCHEMA ref_region (region STRING);
      CREATE PARAMETRIZER by_region SCHEMA ref_region TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC ref_order_codec TO SCHEMA ref_order
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC ref_payment_codec TO SCHEMA ref_payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY ref_orders SCHEMA ref_order PARAMETRIZED BY by_region;
      CREATE RELAY ref_payments SCHEMA ref_payment PARAMETRIZED BY by_region;
      CREATE RELAY ref_paid_orders SCHEMA ref_paid PARAMETRIZED BY by_region;
      CREATE VHOST ref_host ref-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ref_orders_endpoint ON ref_host PATH '/orders';
      CREATE HTTP ENDPOINT ref_payments_endpoint ON ref_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR ref_orders_ingestor FROM ref_orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ref_order_codec
        TO ref_orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR ref_payments_ingestor FROM ref_payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ref_payment_codec
        TO ref_payments INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      """
    # A side that never initializes a required key field is refused before anything runs.
    When these Plexus commands fail with "CORRELATE BY"
      """
      CREATE CORRELATOR ref_pairs
        LEFT FROM ref_orders
        RIGHT FROM ref_payments
        CORRELATE BY SCHEMA ref_key
          LEFT INHERIT tenant
          RIGHT SET ref = right.ref
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_region
        TO ref_paid_orders
          SET tenant = left.tenant, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE CORRELATOR ref_pairs
        LEFT FROM ref_orders
        RIGHT FROM ref_payments
        CORRELATE BY SCHEMA ref_key
          LEFT INHERIT tenant
          RIGHT INHERIT tenant SET ref = right.ref
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_region
        TO ref_paid_orders
          SET tenant = left.tenant, item = left.item, amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION ref_paid_subscription TO ref_paid_orders;
      START;
      """
    And client "reader" connects to node "node-1"
    # The left side writes no ref, so every order waits under its tenant and a NULL ref.
    And http payload is posted to host "ref-{{test_id}}.example.com" path "/orders"
      """
      [
        {"region":"eu","tenant":"north","item":"lamp"},
        {"region":"eu","tenant":"south","item":"desk"}
      ]
      """
    Then within "30s" client "reader" sees correlator "ref_pairs" hold 2 rows
    When http payload is posted to host "ref-{{test_id}}.example.com" path "/payments"
      """
      [
        {"region":"eu","tenant":"north","ref":"r1","amount":1},
        {"region":"eu","tenant":"east","ref":null,"amount":2}
      ]
      """
    Then within "30s" client "reader" sees correlator "ref_pairs" hold 4 rows
    And the relay subscription does not receive a payload within "1s"
    When http payload is posted to host "ref-{{test_id}}.example.com" path "/payments"
      """
      [{"region":"eu","tenant":"north","ref":null,"amount":3}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"north" | "item":"lamp" | "amount":3
      """
    And within "30s" client "reader" sees correlator "ref_pairs" hold 3 rows
    And the last processor state section "left" rows match
      """
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"south"},"fields":{"region":"eu","tenant":"south","item":"desk"}}
      """
    And the last processor state section "right" rows match
      """
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"north","ref":"r1"},"fields":{"region":"eu","tenant":"north","ref":"r1","amount":1}}
      {"branch":{"region":"eu"},"correlation_key":{"tenant":"east"},"fields":{"region":"eu","tenant":"east","amount":2}}
      """
    And the last processor state section "left" has 1 null cells in correlation key field "ref"
    And the last processor state section "right" has 1 null cells in correlation key field "ref"
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: List keys meet only when every element is equal, in order, at every level
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA trail_order (tenant STRING, trail <trail_type> OPTIONAL, item STRING);
      CREATE SCHEMA trail_payment (tenant STRING, path <trail_type> OPTIONAL, attempt STRING);
      CREATE SCHEMA trail_paid (tenant STRING, item STRING, attempt STRING);
      CREATE SCHEMA trail_key (tenant STRING, trail <trail_type> OPTIONAL);
      CREATE WIRE JSON SCHEMA trail_order_wire MODE STRICT (
        tenant string, trail array OPTIONAL, item string
      );
      CREATE WIRE JSON SCHEMA trail_payment_wire MODE STRICT (
        tenant string, path array OPTIONAL, attempt string
      );
      CREATE WIRE JSON CODEC trail_order_codec FROM WIRE SCHEMA trail_order_wire TO SCHEMA trail_order;
      CREATE WIRE JSON CODEC trail_payment_codec FROM WIRE SCHEMA trail_payment_wire
        TO SCHEMA trail_payment;
      CREATE SCHEMA trail_tenant (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA trail_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY trail_orders SCHEMA trail_order PARAMETRIZED BY by_tenant;
      CREATE RELAY trail_payments SCHEMA trail_payment PARAMETRIZED BY by_tenant;
      CREATE RELAY trail_paid_orders SCHEMA trail_paid PARAMETRIZED BY by_tenant;
      CREATE VHOST trail_host trail-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT trail_orders_endpoint ON trail_host PATH '/orders';
      CREATE HTTP ENDPOINT trail_payments_endpoint ON trail_host PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR trail_orders_ingestor FROM trail_orders_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING trail_order_codec
        TO trail_orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR trail_payments_ingestor FROM trail_payments_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING trail_payment_codec
        TO trail_payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR trail_pairs
        LEFT FROM trail_orders
        RIGHT FROM trail_payments
        CORRELATE BY SCHEMA trail_key
          LEFT INHERIT tenant, trail
          RIGHT INHERIT tenant SET trail = right.path
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO trail_paid_orders
          SET tenant = left.tenant, item = left.item, attempt = right.attempt
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION trail_paid_subscription TO trail_paid_orders;
      START;
      """
    And client "reader" connects to node "node-1"
    And http payload is posted to host "trail-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"east","trail":[[1,2],[3]],"item":"lamp"}
      """
    Then within "30s" client "reader" sees correlator "trail_pairs" hold 1 rows
    # A changed element, a shorter list, a permuted list and an empty list each build another key.
    When http payload is posted to host "trail-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"east","path":[[1,9],[3]],"attempt":"changed-leaf"}
      """
    And http payload is posted to host "trail-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"east","path":[[1,2]],"attempt":"shorter"}
      """
    And http payload is posted to host "trail-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"east","path":[[3],[1,2]],"attempt":"permuted"}
      """
    And http payload is posted to host "trail-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"east","path":[],"attempt":"empty"}
      """
    Then within "30s" client "reader" sees correlator "trail_pairs" hold 5 rows
    And the relay subscription does not receive a payload within "1s"
    When http payload is posted to host "trail-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"east","path":[[1,2],[3]],"attempt":"equal"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "item":"lamp" | "attempt":"equal"
      """
    And within "30s" client "reader" sees correlator "trail_pairs" hold 4 rows
    And the last processor state section "right" rows match
      """
      {"branch":{"tenant":"east"},"correlation_key":{"tenant":"east","trail":[[1,9],[3]]},"fields":{"tenant":"east","path":[[1,9],[3]],"attempt":"changed-leaf"}}
      {"branch":{"tenant":"east"},"correlation_key":{"tenant":"east","trail":[[1,2]]},"fields":{"tenant":"east","path":[[1,2]],"attempt":"shorter"}}
      {"branch":{"tenant":"east"},"correlation_key":{"tenant":"east","trail":[[3],[1,2]]},"fields":{"tenant":"east","path":[[3],[1,2]],"attempt":"permuted"}}
      {"branch":{"tenant":"east"},"correlation_key":{"tenant":"east","trail":[]},"fields":{"tenant":"east","path":[],"attempt":"empty"}}
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | trail_type    |
      | 1            | VEC<VEC<I64>> |
      | 3            | VEC<VEC<I64>> |
