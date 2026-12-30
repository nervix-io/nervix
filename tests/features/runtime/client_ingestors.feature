Feature: Client ingestors
  An application publishes typed Arrow batches to a client ingestor through producers it opens on
  a native gRPC session or a console WebSocket session. One submitted batch is one acknowledgement
  unit: it completes once every route and acknowledging emitter its rows reached confirmed them. See
  docs/src/ingestors.md#client-ingestors and docs/src/client-library.md#producers.

  @client_ingestor @listener_data_admission
  Scenario Outline: A client producer waits for batch memory while its session remains usable on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received_events TO events;
      START;
      """
    And <session> is connected to node "node-1"
    When <session> opens producer "input" on ingestor "intake" expecting fields "value STRING"
    And node "node-1" fills its Data
    And producer "input" starts submitting batch "waiting" with rows
      | value             |
      | after-credit-wait |
    Then within "10s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually reaches at least 1
      """
      kind="source"
      """
    When within "10s" <session> opens producer "control" on ingestor "intake" expecting fields "value STRING"
    Then the relay subscription does not receive a payload within "1s"
    When node "node-1" releases the room it filled
    Then batch "waiting" completes
    And within "15s" the relay subscription receives exactly one payload for each fragment set
      """
      "value":"after-credit-wait"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | session                 |
      | 1            | client "app"            |
      | 3            | client "app"            |
      | 1            | WebSocket session "app" |
      | 3            | WebSocket session "app" |

  @client_ingestor
  Scenario Outline: Producers publish typed batches through transforming and parametrized routes to an acknowledging emitter
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers with
      """
      respond 200; after 2s
      """
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE SCHEMA order_record (
        region STRING, order_id STRING, amount_cents I64, card STRING SENSITIVE
      );
      CREATE SCHEMA region_key (region STRING);
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders_by_region SCHEMA order_record PARAMETRIZED BY by_region;
      CREATE RELAY orders_deduped SCHEMA order_record PARAMETRIZED BY by_region;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders_by_region
          INHERIT region, order_id, card
          SET amount_cents = input.amount * 100
          PARAMETRIZED BY by_region SET region = message.region
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedupe_orders_key (order_id STRING);
      CREATE DEDUPLICATOR dedupe_orders
        FROM orders_by_region
        DEDUPLICATE ON SCHEMA dedupe_orders_key INHERIT order_id
        MAX TIME 5m
        PARAMETRIZED BY by_region
        TO orders_deduped
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE SCHEMA order_body (order_id STRING, amount_cents I64, card STRING SENSITIVE);
      CREATE WIRE JSON SCHEMA order_body_wire MODE STRICT (
        order_id string, amount_cents integer, card string
      );
      CREATE WIRE JSON CODEC order_body_codec FROM WIRE SCHEMA order_body_wire TO SCHEMA order_body;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders_deduped
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_body_codec
        INHERIT order_id, amount_cents
        SET card = leak_sensitive(input.card)
        FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR orders_in;
      """
    Then the last command output contains
      """
      FROM SCHEMA order_in MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
      """
    And <session> cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING" because "schema mismatch"
    When <session> opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    Then within "30s" the leader node describes ingestor "orders_in" with
      """
      from: CLIENT PRODUCER
      schema: order_in
      mode: ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
      admission: open
      producers: 1
      """
    When producer "orders" submits batch "first" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 12     | 4111-1 |
      | us     | o-1      | 7      | 4111-2 |
      | eu     | o-2      | 5      | 4111-3 |
    # The receiver delays its first answer, so the batch completes only after its slowest row
    # reached the emitter's success boundary.
    Then batch "first" completed at least "2s" after HTTP receiver "emitter" request 1 arrived
    When producer "orders" submits batch "second" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 12     | 4111-9 |
      | us     | o-3      | 9      | 4111-4 |
    Then batch "second" completes
    # The repeated order o-1 is a duplicate only inside the eu branch.
    And HTTP receiver "emitter" has captured exactly 4 requests
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"order_id":"o-1","amount_cents":1200,"card":"4111-1"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"order_id":"o-1","amount_cents":700,"card":"4111-2"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"order_id":"o-2","amount_cents":500,"card":"4111-3"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"order_id":"o-3","amount_cents":900,"card":"4111-4"}
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW INGESTORS;
      """
    Then the last command output contains
      """
      orders_in from=CLIENT PRODUCER schema=order_in
      """
    When producer "orders" is closed
    Then within "30s" the leader node describes ingestor "orders_in" with
      """
      producers: 0
      outstanding batches: 0
      admitted batches: 0
      """

    Examples:
      | session                 | cluster_size |
      | client "app"            | 1            |
      | client "app"            | 3            |
      | WebSocket session "app" | 1            |
      | WebSocket session "app" | 3            |

  @client_ingestor
  Scenario Outline: A batch that is not the ingestor's canonical Arrow stream is refused whole, and an admitted row error follows its route policy
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE SCHEMA order_ref (region STRING, order_id STRING);
      CREATE JAQ JSON CODEC order_ref_codec TO SCHEMA order_ref
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA order_error (order_id STRING, code STRING);
      CREATE JAQ JSON CODEC order_error_codec TO SCHEMA order_error
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE RELAY order_errors SCHEMA order_error UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders
          INHERIT ALL
          SET amount = input.amount * 100
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR routed_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders
          INHERIT ALL
          SET amount = input.amount * 100
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO order_errors
            SET order_id = input.order_id,
                code = error.class;
      CREATE CLIENT PRODUCER INGESTOR lenient_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders
          INHERIT ALL
          SET amount = input.amount * 100
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON ANY ERROR DROP;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_ref_codec
        INHERIT region, order_id
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER diverted FROM order_errors
        TO sink_api
          METHOD 'POST' PATH '/errors'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_error_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When <session> opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "orders" submits batch "garbage" that is "not an Arrow stream"
    Then batch "garbage" is not admitted because "invalid batch: malformed"
    When producer "orders" submits batch "foreign" that is "of another schema"
    Then batch "foreign" is not admitted because "invalid batch: schema mismatch"
    When producer "orders" submits batch "doubled" that is "two record batches"
    Then batch "doubled" is not admitted because "invalid batch: not one batch"
    # The second row's amount overflows its route assignment. The route writes no error arm, so the
    # error is uncaught. The producer is told that the second row was rejected, and the first
    # row is still published.
    When producer "orders" submits batch "overflowing" with rows
      | region | order_id | amount              | card   |
      | eu     | o-1      | 3                   | 4111-1 |
      | eu     | o-2      | 9223372036854775807 | 4111-2 |
    Then batch "overflowing" reports only row 2 rejected
    And HTTP receiver "emitter" eventually receives at least 1 request
    And HTTP receiver "emitter" request 1 is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """
    # IGNORE acknowledges the failed row instead, so the same batch completes once the emitter
    # acknowledges its other row.
    When <session> opens producer "lenient" on ingestor "lenient_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "lenient" submits batch "forgiven" with rows
      | region | order_id | amount              | card   |
      | eu     | o-3      | 4                   | 4111-3 |
      | eu     | o-4      | 9223372036854775807 | 4111-4 |
    Then batch "forgiven" completes
    And HTTP receiver "emitter" has captured exactly 2 requests
    And HTTP receiver "emitter" request 2 is
      """
      POST /orders

      {"region": "eu", "order_id": "o-3"}
      """
    # SEND TO acknowledges the failed row once its error record is published to the error relay,
    # whose own emitter delivers it like any other record.
    When <session> opens producer "routed" on ingestor "routed_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "routed" submits batch "diverted" with rows
      | region | order_id | amount              | card   |
      | eu     | o-5      | 5                   | 4111-5 |
      | eu     | o-6      | 9223372036854775807 | 4111-6 |
    Then batch "diverted" completes
    And HTTP receiver "emitter" eventually receives at least 4 requests
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-5"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /errors

      {"order_id": "o-6", "code": "evaluation"}
      """

    Examples:
      | session                 | cluster_size |
      | client "app"            | 1            |
      | WebSocket session "app" | 3            |

  @client_ingestor
  Scenario Outline: A producer is refused what it cannot attach to and ends with its ingestor's lifecycle
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (
        region string, order_id string, amount integer, card string
      );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_in;
      CREATE VHOST edge orders-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR orders_http
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    Then <session> cannot open a producer on ingestor "missing" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" because "ingestor not found"
    And <session> cannot open a producer on ingestor "orders_http" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" because "not a client ingestor"
    And <session> cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING" because "schema mismatch"
    And <session> cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" with a window of 1 batch and "33MiB" because "invalid limits"
    When <session> opens producer "large" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" with a window of 1 batch and "32MiB"
    Then <session> cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" because "session capacity exhausted"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then producer "large" eventually ends because "domain stopped"
    And <session> cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" because "domain stopped"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And within "30s" <session> opens producer "restarted" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "restarted" submits batch "after start" with rows
      | region | order_id | amount | card   |
      | us     | o-9      | 4      | 4111-9 |
    Then batch "after start" completes
    When these Plexus commands are executed on the leader node
      """
      DROP INGESTOR orders_in;
      """
    Then producer "restarted" eventually ends because "endpoint removed"

    Examples:
      | session                 | cluster_size |
      | client "app"            | 3            |
      | WebSocket session "app" | 1            |

  # A node limited to 1 GiB of memory once allowed its producers 32 MiB of windows in total, and
  # refused every producer beyond that. A window reserves nothing now: each batch is granted
  # credit once the node has reserved memory for it in Data, as new work from a source, here a
  # small Data of 192 MiB, just above the two largest relay operations Data must hold. The scenario
  # sets Data rather than the node's memory, whose memory-pressure watermark in-process nodes would
  # compare with the whole test process, and would then suspend the ingestor.
  @client_ingestor
  Scenario Outline: Producers whose windows together exceed what a small node once allowed all open and deliver
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And every node starts with execution-data-memory-bytes = 192MiB
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (region STRING, order_id STRING, amount I64);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    And <first> is connected to the leader node
    And <second> is connected to the leader node
    When <first> opens producer "whole window" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64" with a window of 1 batch and "32MiB"
    And <second> opens producer "beside it" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64" with a window of 1 batch and "1MiB"
    And producer "whole window" submits batch "from the first" with rows
      | region | order_id | amount |
      | eu     | o-1      | 1      |
    And producer "beside it" submits batch "from the second" with rows
      | region | order_id | amount |
      | us     | o-2      | 2      |
    Then batch "from the first" completes
    And batch "from the second" completes

    Examples:
      | cluster_size | first                     | second                     |
      | 1            | client "first"            | client "second"            |
      | 3            | WebSocket session "first" | WebSocket session "second" |

  @client_ingestor
  Scenario Outline: Producers of one ingestor share its one acknowledgement window
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    And client "first" is connected to node "node-1"
    And client "second" is connected to node "node-1"
    And client "third" is connected to node "node-1"
    When client "first" opens producer "one" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And client "second" opens producer "two" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And client "third" opens producer "three" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "one" submits batch "b1" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    And producer "two" submits batch "b2" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    And producer "three" submits batch "b3" with rows
      | region | order_id | amount | card   |
      | eu     | o-3      | 3      | 4111-3 |
    Then HTTP receiver "emitter" eventually receives at least 1 request
    # Three producers hold three batches, and only the declared window of two is ever admitted.
    And within "30s" the leader node describes ingestor "orders_in" with
      """
      producers: 3
      outstanding batches: 3
      admitted batches: 2
      """
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then batch "b1" completes
    And batch "b2" completes
    And batch "b3" completes
    And HTTP receiver "emitter" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor
  Scenario Outline: A saturated producer keeps its session's commands and clock moving, and a cancelled wait loses nothing
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START AT '2030-01-01T00:00:00Z' TIME RATE 2.0;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" with a window of 2 batches and "1MiB"
    And client "app" executes these Plexus commands
      """
      ATTACH DOMAIN CLOCK;
      """
    # Establish the two held submissions before the third task competes for credit.
    # Independently spawned submit tasks can acquire credit in a different order.
    And producer "orders" submits batch "b1" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    # Establish the first two admissions before the third task waits for credit.
    Then producer "orders" holds batches "b1"
    When producer "orders" submits batch "b2" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then producer "orders" holds batches "b1, b2"
    When producer "orders" submits batch "b3" with rows
      | region | order_id | amount | card   |
      | eu     | o-3      | 3      | 4111-3 |
    Then HTTP receiver "emitter" eventually receives at least 1 request
    And producer "orders" holds batches "b1, b2"
    And within "30s" the leader node describes ingestor "orders_in" with
      """
      outstanding batches: 2
      admitted batches: 1
      """
    # The producer's credit is spent and its batches wait for the graph, while the same session
    # still answers commands and delivers its attached domain clock.
    And within "10s" client "app" receives a tick for its attached domain clock
    When client "app" executes these Plexus commands
      """
      SHOW INGESTORS;
      """
    Then the last command output contains
      """
      orders_in from=CLIENT PRODUCER schema=order_in
      """
    # Cancelling the wait for credit sends nothing; cancelling the wait for an outcome keeps the
    # batch with the producer.
    When the wait for batch "b3" is cancelled
    And the wait for batch "b1" is cancelled
    Then producer "orders" holds batches "b1, b2"
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then batch "b2" completes
    When producer "orders" rejoins batch "b1"
    Then batch "b1" completes
    And producer "orders" holds no batches
    And HTTP receiver "emitter" has captured exactly 2 requests
    When client "app" executes these Plexus commands
      """
      BEGIN;
      """
    Then client "app" cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" because "in transaction"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor @client_ingestor_alter_drain @deloxide_stress
  Scenario Outline: An alteration drains buffered branches on a shared relay before replacing its client contract
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers with
      """
      hold response until released
      """
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE SCHEMA order_ref (region STRING, order_id STRING);
      CREATE JAQ JSON CODEC order_ref_codec TO SCHEMA order_ref
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA region_key (region STRING);
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA order_in PARAMETRIZED BY by_region;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CLIENT PRODUCER INGESTOR other_orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_ref_codec
        INHERIT region, order_id
        FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When <session> opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And <session> opens producer "other orders" on ingestor "other_orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "orders" submits batch "held" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
      | us     | o-2      | 2      | 4111-2 |
      | eu     | o-3      | 3      | 4111-3 |
    Then within "30s" the leader node describes ingestor "orders_in" with
      """
      outstanding batches: 1
      admitted batches: 1
      """
    # Both branches have partial batches at a cadence much longer than the test. The hold must
    # force them through the shared relay while it remains open, then wait for the emitter's ACK.
    Given client "alter owner" is connected to the leader node
    When client "alter owner" executes these Plexus commands
      """
      BEGIN;
      ALTER CLIENT PRODUCER INGESTOR orders_in REPLACE ROUTE TO orders
        INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH EACH 10ms MAX BATCH SIZE 1MiB;
      """
    Then client "alter owner" transaction id is saved as placeholder "alter_transaction"
    When client "alter owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then producer "orders" eventually reports admission "suspended"
    And within "30s" the leader node describes ingestor "other_orders_in" with
      """
      admission: open
      producers: 1
      """
    And HTTP receiver "emitter" eventually receives at least 1 request
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR orders_in;
      """
    Then the last command output contains
      """
      FLUSH EACH 1h
      """
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then the background Plexus execution succeeds
    And transaction "{{alter_transaction}}" eventually has state "COMMITTED"
    And transaction "{{alter_transaction}}" report step 1 eventually records planned quiesce "ENTITY_PAUSE", actual quiesce "ENTITY_PAUSE", execution "APPLIED", and outcomes "REQUESTED,CONFIRMED,RELEASED|REQUESTED,CONFIRMED,RELEASED"
    And batch "held" completes
    And producer "orders" eventually reports admission "open"
    When producer "orders" submits batch "after flush change" with rows
      | region | order_id | amount | card   |
      | us     | o-4      | 4      | 4111-4 |
      | eu     | o-5      | 5      | 4111-5 |
    Then batch "after flush change" completes
    # A new acknowledgement window is a new endpoint contract.
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT PRODUCER INGESTOR orders_in SET FROM SCHEMA order_in
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND;
      """
    Then producer "orders" eventually ends because "endpoint changed"
    When within "30s" <session> opens producer "reopened" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "reopened" submits batch "after contract change" with rows
      | region | order_id | amount | card   |
      | eu     | o-6      | 6      | 4111-6 |
      | us     | o-7      | 7      | 4111-7 |
    Then batch "after contract change" completes
    And HTTP receiver "emitter" has captured exactly 7 requests
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "us", "order_id": "o-2"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-3"}
      """

    Examples:
      | session                 | cluster_size |
      | client "app"            | 1            |
      | client "app"            | 3            |
      | WebSocket session "app" | 1            |
      | WebSocket session "app" | 3            |

  @client_ingestor @client_ingestor_alter_drain @deloxide_stress
  Scenario Outline: A rejected <failure> releases buffered client admission and retains its committed contract
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers with
      """
      hold response until released
      """
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE SCHEMA order_ref (region STRING, order_id STRING);
      CREATE JAQ JSON CODEC order_ref_codec TO SCHEMA order_ref
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA region_key (region STRING);
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA order_in PARAMETRIZED BY by_region;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CLIENT PRODUCER INGESTOR other_orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_ref_codec
        INHERIT region, order_id
        FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When <session> opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And <session> opens producer "other orders" on ingestor "other_orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "orders" submits batch "held" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
      | us     | o-2      | 2      | 4111-2 |
      | eu     | o-3      | 3      | 4111-3 |
    Then within "30s" the leader node describes ingestor "orders_in" with
      """
      outstanding batches: 1
      admitted batches: 1
      """
    Given client "alter owner" is connected to the leader node
    When client "alter owner" executes these Plexus commands
      """
      BEGIN;
      ALTER CLIENT PRODUCER INGESTOR orders_in SET FROM SCHEMA order_in
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND;
      """
    Then client "alter owner" transaction id is saved as placeholder "alter_transaction"
    When client "alter owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then producer "orders" eventually reports admission "suspended"
    And within "30s" the leader node describes ingestor "other_orders_in" with
      """
      admission: open
      producers: 1
      """
    And HTTP receiver "emitter" eventually receives at least 1 request
    Given the next <failure> in domain "{{domain}}" <disposition>
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then the background Plexus execution fails with "<error>"
    And transaction "{{alter_transaction}}" eventually has state "FAILED"
    And transaction "{{alter_transaction}}" report step 1 eventually records planned quiesce "ENTITY_PAUSE", actual quiesce "ENTITY_PAUSE", execution "FAILED", and outcomes "<outcomes>"
    And the last command error contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR orders_in;
      """
    Then the last command output contains
      """
      MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s
      """
    And producer "orders" eventually reports admission "open"
    When producer "orders" submits batch "after rollback" with rows
      | region | order_id | amount | card   |
      | us     | o-4      | 4      | 4111-4 |
      | eu     | o-5      | 5      | 4111-5 |
    And these Plexus commands are executed on the leader node
      """
      ALTER CLIENT PRODUCER INGESTOR orders_in REPLACE ROUTE TO orders
        INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH EACH 10ms MAX BATCH SIZE 1MiB;
      """
    Then batch "held" completes
    And batch "after rollback" completes
    And HTTP receiver "emitter" has captured exactly 5 requests
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "us", "order_id": "o-2"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-3"}
      """

    Examples:
      | session                 | cluster_size | failure                | disposition           | error                                            | outcomes                                       |
      | client "app"            | 1            | pending entity drain   | is forced to time out | timed out draining domain                        | REQUESTED,CONFIRMED,FAILED,RELEASED            |
      | client "app"            | 3            | pending entity drain   | is forced to time out | timed out draining domain                        | REQUESTED,CONFIRMED,FAILED,RELEASED            |
      | WebSocket session "app" | 1            | pending entity drain   | is forced to time out | timed out draining domain                        | REQUESTED,CONFIRMED,FAILED,RELEASED            |
      | WebSocket session "app" | 3            | pending entity drain   | is forced to time out | timed out draining domain                        | REQUESTED,CONFIRMED,FAILED,RELEASED            |
      | client "app"            | 1            | entity gate engagement | is rejected           | injected entity gate rejection before engagement | REQUESTED,CONFIRMED,RELEASED\|REQUESTED,FAILED |
      | client "app"            | 3            | entity gate engagement | is rejected           | injected entity gate rejection before engagement | REQUESTED,CONFIRMED,RELEASED\|REQUESTED,FAILED |
      | WebSocket session "app" | 1            | entity gate engagement | is rejected           | injected entity gate rejection before engagement | REQUESTED,CONFIRMED,RELEASED\|REQUESTED,FAILED |
      | WebSocket session "app" | 3            | entity gate engagement | is rejected           | injected entity gate rejection before engagement | REQUESTED,CONFIRMED,RELEASED\|REQUESTED,FAILED |

  @client_ingestor @client_ingestor_placement
  Scenario Outline: A producer entering through another node is forwarded to the owner, and a planned relocation ends it
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    # Only the leader serves a console session, so the producer enters through the leader while
    # the ingestor executes on another node.
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "ingestor" "orders_in" owner equals placeholder "owner"
    Given <session> is connected to node "{{entry}}"
    When within "30s" <session> opens producer "forwarded" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "forwarded" submits batch "through entry" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then batch "through entry" completes
    And within "30s" the leader node describes ingestor "orders_in" with
      """
      owner: {{owner}}
      producers: 1
      forwarded producers: 1
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{entry}} IGNORE PREFERENCES;
      """
    Then producer "forwarded" is interrupted because "relocated"
    When within "30s" <session> opens producer "local" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "local" submits batch "on the new owner" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then batch "on the new owner" completes
    And within "30s" the leader node describes ingestor "orders_in" with
      """
      owner: {{entry}}
      producers: 1
      forwarded producers: 0
      """

    Examples:
      | session                 |
      | client "app"            |
      | WebSocket session "app" |

  @client_ingestor @client_ingestor_placement
  Scenario: A forwarded producer keeps working across a leadership change
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR orders_in;
      """
    Then the last command output owner is saved as placeholder "owner"
    And the current leader node is saved as placeholder "leader"
    And a node other than placeholders "owner" and "leader" is saved as placeholder "entry"
    Given client "app" is connected to node "{{entry}}"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "orders" submits batch "before" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then batch "before" completes
    When leadership is transferred to node "{{entry}}"
    Then node "{{owner}}" eventually reports leader "{{entry}}"
    When producer "orders" submits batch "after" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then batch "after" completes
    And HTTP receiver "emitter" has captured exactly 2 requests

  @client_ingestor @client_ingestor_placement
  Scenario: Stopping the node that executes an ingestor ends its forwarded producers and leaves their unresolved batches unknown
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "entry"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{leader}}" eventually reports scheduled "ingestor" "orders_in" owner equals placeholder "owner"
    Given client "app" is connected to node "{{entry}}"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "orders" submits batch "in flight" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then HTTP receiver "emitter" eventually receives at least 1 request
    When node "{{owner}}" is stopped
    Then producer "orders" is interrupted because "shutting down"
    And batch "in flight" reports only row 1 interrupted
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    And within "60s" client "app" opens producer "failed over" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "failed over" submits batch "after failover" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then batch "after failover" completes

  @client_ingestor @client_ingestor_placement @client_io_03_producer @client_io_03_forwarder
  Scenario: Losing the node that forwards a producer leaves its batches unknown to the client and lets admitted work finish
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "entry"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE RELAY orders ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{leader}}" eventually reports scheduled "ingestor" "orders_in" owner equals placeholder "owner"
    Given client "app" is connected to node "{{entry}}"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "orders" submits batch "in flight" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then HTTP receiver "emitter" eventually receives at least 1 request
    And within "30s" the leader node describes ingestor "orders_in" with
      """
      forwarded producers: 1
      admitted batches: 1
      """
    When node "{{entry}}" is stopped
    Then producer "orders" is interrupted because "session lost"
    And batch "in flight" has an unknown outcome because "session_lost"
    And within "30s" the leader node describes ingestor "orders_in" with
      """
      producers: 0
      admitted batches: 1
      """
    # The detached batch was admitted, so it still reaches its emitter and leaves the window.
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then within "30s" the leader node describes ingestor "orders_in" with
      """
      producers: 0
      admitted batches: 0
      """
    And HTTP receiver "emitter" has captured exactly 1 request

    When producer "orders" submits batch "after entry loss" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then batch "after entry loss" completes

  @client_ingestor @client_io_03_producer @client_io_03_restore
  Scenario Outline: A producer restores its attachment across a full restart and publishes again
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE"
    And producer "orders" submits batch "before restart" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then batch "before restart" completes
    When the cluster is restarted
    And producer "orders" submits batch "after restart" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then batch "after restart" completes
    And HTTP receiver "emitter" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The open reaches the node that executes the ingestor before that node has installed any domain
  # again, which only a producer entering through another node can observe.
  @client_ingestor @client_io_03_producer @client_io_03_restore
  Scenario: A producer restored across a full restart waits for the node that executes its ingestor to install it again
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "ingestor" "orders_in" owner equals placeholder "owner"
    Given client "app" is connected to node "{{entry}}"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" with a window of 1 batch and "1MiB"
    And producer "orders" submits batch "before restart" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then batch "before restart" completes
    When the cluster is restarted while runtime installation on node "{{owner}}" waits
    Then node "{{owner}}" reaches its runtime installation pause
    And client "app" cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" with a window of 1 batch and "1MiB" because "endpoint unavailable"
    When producer "orders" submits batch "after restart" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    And runtime installation on node "{{owner}}" is released
    Then batch "after restart" completes
    And HTTP receiver "emitter" has captured exactly 2 requests

  @client_ingestor @client_io_03_producer @client_io_03_socket_loss
  Scenario Outline: A producer restores its attachment after its session socket is lost
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (region STRING, order_id STRING);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in FROM SCHEMA order_in
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    Given the gRPC endpoint of node "{{leader}}" is forwarded from fixture address "127.0.0.1"
    And client "app" is connected to "{{forwarded_grpc}}" with cluster seeds
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING"
    And producer "orders" submits batch "before socket loss" with rows
      | region | order_id |
      | eu     | o-1      |
    Then batch "before socket loss" completes
    When the TCP forwarder at "127.0.0.1" stops
    Then producer "orders" is interrupted because "session lost"
    When producer "orders" submits batch "after socket loss" with rows
      | region | order_id |
      | us     | o-2      |
    Then batch "after socket loss" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The alteration waits for the response the receiver holds, and the ingestor admits nothing
  # meanwhile. When the session ends, the first batch was sent and has no outcome, and the client
  # still holds the second. The alteration keeps the ingestor's contract, so the producer goes on.
  @client_ingestor @client_io_03_producer @client_io_03_socket_loss
  Scenario Outline: A batch that was not sent before its session was lost is sent once by the restored producer
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers with
      """
      hold response until released
      """
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (region STRING, order_id STRING);
      CREATE JAQ JSON CODEC order_codec TO SCHEMA order_in
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in FROM SCHEMA order_in
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    Given the gRPC endpoint of node "{{leader}}" is forwarded from fixture address "127.0.0.1"
    And client "app" is connected to "{{forwarded_grpc}}" with cluster seeds
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING"
    And producer "orders" submits batch "sent" with rows
      | region | order_id |
      | eu     | o-1      |
    Then within "30s" the leader node describes ingestor "orders_in" with
      """
      admitted batches: 1
      """
    Given client "alter owner" is connected to the leader node
    When client "alter owner" executes these Plexus commands
      """
      BEGIN;
      ALTER CLIENT PRODUCER INGESTOR orders_in REPLACE ROUTE TO orders
        INHERIT ALL UNPARAMETRIZED FLUSH EACH 10ms MAX BATCH SIZE 1MiB;
      """
    And client "alter owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then producer "orders" eventually reports admission "suspended"
    When producer "orders" submits batch "waiting" with rows
      | region | order_id |
      | us     | o-2      |
    And the TCP forwarder at "127.0.0.1" stops
    Then batch "sent" has an unknown outcome because "session_lost"
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then the background Plexus execution succeeds
    And batch "waiting" completes
    And HTTP receiver "emitter" has captured exactly 2 requests
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """
    And HTTP receiver "emitter" captured one request that is
      """
      POST /orders

      {"region": "us", "order_id": "o-2"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor @client_io_03_producer @client_io_03_relocation
  Scenario: A producer follows planned relocation without a new application open
    Given a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (region STRING, order_id STRING);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in FROM SCHEMA order_in
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "next_owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{leader}} IGNORE PREFERENCES;
      """
    Given client "app" is connected to node "{{leader}}"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING"
    And producer "orders" submits batch "before relocation" with rows
      | region | order_id |
      | eu     | o-1      |
    Then batch "before relocation" completes
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{next_owner}} IGNORE PREFERENCES;
      """
    Then producer "orders" is interrupted because "relocated"
    When producer "orders" submits batch "after relocation" with rows
      | region | order_id |
      | us     | o-2      |
    Then batch "after relocation" completes

  # A batch names the granted credit it uses, once, and fits it. Breaking that is a protocol
  # violation: the batch never reaches the graph, the producer ends, and the batches it already
  # sent keep their outcomes.
  @client_ingestor @slots_2
  Scenario Outline: A batch without granted credit, or larger than its credit, is refused without graph effect and ends the producer
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE SCHEMA order_ref (region STRING, order_id STRING);
      CREATE JAQ JSON CODEC order_ref_codec TO SCHEMA order_ref
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_ref_codec
        INHERIT region, order_id
        FLUSH IMMEDIATE;
      START;
      """
    And WebSocket session "app" is connected to the leader node
    When WebSocket session "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" with a window of 2 batches and "1MiB"
    And producer "orders" submits batch "within" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then HTTP receiver "emitter" eventually captures one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """
    When producer "orders" submits batch "beyond" <credit> with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then batch "beyond" is not admitted because "credit exceeded"
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then batch "within" completes
    And producer "orders" eventually ends because "protocol violated"
    And HTTP receiver "emitter" has captured exactly 1 request
    And HTTP receiver "emitter" request 1 is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """

    Examples:
      | cluster_size | credit                   |
      | 1            | naming no granted credit |
      | 3            | naming no granted credit |
      | 1            | larger than its credit   |
      | 3            | larger than its credit   |

  # The window bounds what a producer asks for, as it once bounded what it sent: a credit request
  # beyond it is not granted and ends the producer, holding nothing.
  @client_ingestor @slots_2
  Scenario Outline: A credit request beyond a producer's window is not granted, and ends the producer without graph effect
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (
        region STRING, order_id STRING, amount I64, card STRING SENSITIVE
      );
      CREATE SCHEMA order_ref (region STRING, order_id STRING);
      CREATE JAQ JSON CODEC order_ref_codec TO SCHEMA order_ref
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.emitter}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM orders
        TO sink_api
          METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING order_ref_codec
        INHERIT region, order_id
        FLUSH IMMEDIATE;
      START;
      """
    And WebSocket session "app" is connected to the leader node
    When WebSocket session "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING, amount I64, card STRING SENSITIVE" with a window of 1 batch and "1MiB"
    And producer "orders" submits batch "within" with rows
      | region | order_id | amount | card   |
      | eu     | o-1      | 1      | 4111-1 |
    Then HTTP receiver "emitter" eventually captures one request that is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """
    When producer "orders" submits batch "beyond" with rows
      | region | order_id | amount | card   |
      | us     | o-2      | 2      | 4111-2 |
    Then batch "beyond" is not admitted because "producer ended"
    When HTTP receiver "emitter" releases its held responses with "respond 200"
    Then batch "within" completes
    And producer "orders" eventually ends because "protocol violated"
    And HTTP receiver "emitter" has captured exactly 1 request
    And HTTP receiver "emitter" request 1 is
      """
      POST /orders

      {"region": "eu", "order_id": "o-1"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
