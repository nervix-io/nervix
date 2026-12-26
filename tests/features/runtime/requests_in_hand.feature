@requests_in_hand
Feature: Planned operations and the requests Nervix has in hand
  A request whose sender waits for its outcome is in hand from the moment Nervix admits it until its
  rows are in the graph: an acknowledged HTTP request or WebSocket frame while its body is decoded
  and routed, a request a pause kept while it is delivered after the pause, a client batch while its
  route is computed or its error is handled. A STOP and every other planned operation waits for it
  however long that takes, so its sender hears what became of its records. Only an enforced stop cuts
  it, and its answer lists it.

  # Every data-path permit is held, so the request waits for one after its endpoint admitted it. The
  # domain and its waiting operation name the ingestor the stop waits for.
  @requests_in_hand_http
  Scenario Outline: A STOP waits for an acknowledged HTTP request in hand, and the request gets its real answer on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge in-hand-http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT acknowledged ON edge PATH '/acked';
      CREATE HTTP ENDPOINT INGESTOR acknowledged_intake FROM acknowledged
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_seen TO outgoing;
      START;
      """
    And data-path execution is saturated on every node
    And endpoint request "admitted" is posted on node "<request_node>" host "in-hand-http-{{test_id}}.example.com" path "/acked"
      """
      {"id":"before"}
      """
    Then within "30s" a data-path job waits for a place on node "<request_node>"
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'acknowledged_intake': work a node has in hand or still releases (1)
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW OPERATIONS;
      """
    Then the last command output contains
      """
      entity=acknowledged_intake waits_for=work a node has in hand or still releases items=1
      """
    And endpoint request "admitted" has not answered within "3s"
    When data-path execution is released on every node
    Then endpoint request "admitted" answers HTTP 200 with "completed" cause "none"
    And the background Plexus execution succeeds
    And the last command output contains
      """
      every message in motion finished
      """
    And within "30s" the relay subscription receives a payload
      """
      "id":"before"
      """

    Examples:
      | cluster_size | request_node |
      | 1            | node-1       |
      | 3            | node-3       |

  # The first frame's answer shows that the connection's signaling has ended, so the frame after it is
  # the only work that can wait for a place.
  @requests_in_hand_websocket
  Scenario Outline: A STOP waits for an acknowledged WebSocket frame in hand, and the frame gets its real answer on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge in-hand-frames-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL ready_frames FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 30s;
      CREATE WEBSOCKETS ENDPOINT acknowledged ON edge PATH '/frames' WITH SIGNALING PROTOCOL ready_frames;
      CREATE WEBSOCKETS ENDPOINT INGESTOR acknowledged_frames FROM acknowledged
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_seen TO outgoing;
      START;
      """
    And an endpoint websocket is opened on node "<request_node>" host "in-hand-frames-{{test_id}}.example.com" path "/frames"
    Then the endpoint websocket receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on the endpoint websocket
      """
      {"ready":true}
      """
    And a payload is sent on the endpoint websocket
      """
      {"id":"first"}
      """
    Then the endpoint websocket acknowledges with "completed" cause "none"
    And within "30s" the relay subscription receives a payload
      """
      "id":"first"
      """
    When data-path execution is saturated on every node
    And a payload is sent on the endpoint websocket
      """
      {"id":"before"}
      """
    Then within "30s" a data-path job waits for a place on node "<request_node>"
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'acknowledged_frames': work a node has in hand or still releases (1)
      """
    And the endpoint websocket stays open and silent for "3s"
    When data-path execution is released on every node
    Then the endpoint websocket acknowledges with "completed" cause "none"
    And the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "id":"before"
      """

    Examples:
      | cluster_size | request_node |
      | 1            | node-1       |
      | 3            | node-3       |

  # The pause has ended, and the ingestor delivers the request it kept for its end. From then on the
  # request is in hand again, until its row is in the graph.
  @requests_in_hand_kept_request
  Scenario Outline: A STOP waits for <kind> request a pause kept while it is delivered, and the request gets its real answer on <cluster_size> nodes
    Given entity gate deadline is configured as "30s"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge in-hand-kept-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT kept ON edge PATH '/kept';
      CREATE HTTP ENDPOINT INGESTOR kept_intake FROM kept
        <mode>
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_seen TO outgoing;
      START;
      """
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER HTTP ENDPOINT INGESTOR kept_intake SET FILTER WHERE input.id != 'none';
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When endpoint request "kept" is posted on node "<request_node>" host "in-hand-kept-{{test_id}}.example.com" path "/kept"
      """
      {"id":"before"}
      """
    Then within "30s" node "<request_node>" eventually reports describe ingestor "kept_intake" as "nervix_ingestor_quiesce_buffered_records: 1"
    Given ingestor "kept_intake" pauses inside dispatch
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And ingestor "kept_intake" reaches the dispatch pause
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'kept_intake': work a node has in hand or still releases (1)
      """
    And endpoint request "kept" has not answered within "3s"
    When ingestor "kept_intake" leaves the dispatch pause
    Then <answer>
    And the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "id":"before"
      """

    Examples:
      | kind              | mode                          | answer                                                                 | cluster_size | request_node |
      | an acknowledged   | MODE ACK MAX 8 ACK TIMEOUT 5m | endpoint request "kept" answers HTTP 200 with "completed" cause "none" | 1            | node-1       |
      | an acknowledged   | MODE ACK MAX 8 ACK TIMEOUT 5m | endpoint request "kept" answers HTTP 200 with "completed" cause "none" | 3            | node-3       |
      | an unacknowledged | MODE NO ACK                   | endpoint request "kept" answers HTTP 202                               | 1            | node-1       |
      | an unacknowledged | MODE NO ACK                   | endpoint request "kept" answers HTTP 202                               | 3            | node-3       |

  # The batch is admitted, and its ingestor holds it before its route takes it.
  @requests_in_hand_client_batch @client_ingestor
  Scenario Outline: A STOP waits for a client batch in hand, and the batch gets its real answer on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (order_id STRING, amount I64);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION orders_seen TO orders;
      START;
      """
    And <session> is connected to the leader node
    And ingestor "orders_in" pauses inside dispatch
    When within "30s" <session> opens producer "source" on ingestor "orders_in" expecting fields "order_id STRING, amount I64"
    And producer "source" submits batch "admitted" with rows
      | order_id | amount |
      | o-1      | 1      |
    Then ingestor "orders_in" reaches the dispatch pause
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'orders_in': work a node has in hand or still releases (1)
      """
    And batch "admitted" remains pending for "3s"
    When ingestor "orders_in" leaves the dispatch pause
    Then batch "admitted" completes
    And the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "order_id":"o-1"
      """

    Examples:
      | session                 | cluster_size |
      | client "app"            | 1            |
      | WebSocket session "app" | 3            |

  # The enforcement ends both requests before their rows reached the graph. The answer lists them
  # under their ingestors, and their senders hear that the outcome is unknown, never that the records
  # failed.
  @requests_in_hand_enforced @client_ingestor
  Scenario Outline: STOP ENFORCE AFTER cuts the requests its ingestors have in hand and lists them on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge in-hand-cut-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT acknowledged ON edge PATH '/acked';
      CREATE HTTP ENDPOINT INGESTOR acknowledged_intake FROM acknowledged
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR batch_intake
        FROM SCHEMA event
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    And ingestor "acknowledged_intake" pauses inside dispatch
    And ingestor "batch_intake" pauses inside dispatch
    When within "30s" client "app" opens producer "source" on ingestor "batch_intake" expecting fields "id STRING"
    And producer "source" submits batch "cut batch" with rows
      | id    |
      | batch |
    And endpoint request "cut request" is posted on node "<request_node>" host "in-hand-cut-{{test_id}}.example.com" path "/acked"
      """
      {"id":"request"}
      """
    Then ingestor "batch_intake" reaches the dispatch pause
    And ingestor "acknowledged_intake" reaches the dispatch pause
    When these Plexus commands begin executing in the background
      """
      STOP ENFORCE AFTER 5s;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      enforced
      """
    And the last command output contains
      """
      ingestor 'acknowledged_intake': steps and batches in hand (1)
      """
    And the last command output contains
      """
      ingestor 'batch_intake': steps and batches in hand (1)
      """
    # Neither pause was released, so the enforcement alone ended the work and answered its senders.
    And endpoint request "cut request" answers HTTP 503 with "outcome_unknown" cause "interrupted"
    And batch "cut batch" has an unknown outcome because "interrupted"

    Examples:
      | cluster_size | request_node |
      | 1            | node-1       |
      | 3            | node-3       |

  # The pause has ended, and the ingestor delivers the request it kept for its end. The enforcement
  # ends that delivery before the request's row reached the graph.
  @requests_in_hand_enforced_kept_request
  Scenario Outline: STOP ENFORCE AFTER cuts <kind> request a pause kept while it is delivered and lists it on <cluster_size> nodes
    Given entity gate deadline is configured as "30s"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge in-hand-cut-kept-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT kept ON edge PATH '/kept';
      CREATE HTTP ENDPOINT INGESTOR kept_intake FROM kept
        <mode>
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER HTTP ENDPOINT INGESTOR kept_intake SET FILTER WHERE input.id != 'none';
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When endpoint request "kept" is posted on node "<request_node>" host "in-hand-cut-kept-{{test_id}}.example.com" path "/kept"
      """
      {"id":"before"}
      """
    Then within "30s" node "<request_node>" eventually reports describe ingestor "kept_intake" as "nervix_ingestor_quiesce_buffered_records: 1"
    Given ingestor "kept_intake" pauses inside dispatch
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And ingestor "kept_intake" reaches the dispatch pause
    When these Plexus commands begin executing in the background
      """
      STOP ENFORCE AFTER 5s;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      ingestor 'kept_intake': steps and batches in hand (1)
      """
    And endpoint request "kept" answers HTTP 503 with "outcome_unknown" cause "interrupted"

    Examples:
      | kind              | mode                          | cluster_size | request_node |
      | an acknowledged   | MODE ACK MAX 8 ACK TIMEOUT 5m | 1            | node-1       |
      | an acknowledged   | MODE ACK MAX 8 ACK TIMEOUT 5m | 3            | node-3       |
      | an unacknowledged | MODE NO ACK                   | 1            | node-1       |
      | an unacknowledged | MODE NO ACK                   | 3            | node-3       |

  # The node has no place to decode the batch, or to compute what it costs its ingestor's allowance, so
  # Nervix has not admitted it, and no stop waits for it. The ingestor leaves it to its producer and
  # ends without waiting for a place. The lowered limit makes the cost of a single batch wait for a
  # place too, as a larger computation does. A raw session reads the refusal itself. The Rust client
  # keeps a batch refused for now, and reports it once the stop has ended its producer.
  @requests_in_hand_undecoded_client_batch @client_ingestor
  Scenario Outline: A STOP leaves a client batch that still waits to be <step> to its producer and finishes on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (order_id STRING, amount I64);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          <rate_limit>
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When within "30s" <session> opens producer "source" on ingestor "orders_in" expecting fields "order_id STRING, amount I64"
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR orders_in;
      """
    Then the last command output owner is saved as placeholder "batch_owner"
    When data-path execution is saturated on every node
    And producer "source" submits batch "undecoded" with rows
      | order_id | amount |
      | o-1      | 1      |
    Then within "30s" a data-path job waits for a place on node "{{batch_owner}}"
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And batch "undecoded" is not admitted because "<cause>"

    Examples:
      | step    | rate_limit                                                   | session                 | cause          | cluster_size |
      | decoded |                                                              | client "app"            | producer ended | 1            |
      | decoded |                                                              | WebSocket session "app" | suspended      | 3            |
      | costed  | RATE LIMIT 8 OF payload.rows + CAST::<U64>(1) PER 1s BURST 8 SKIP | client "app"            | producer ended | 1            |
      | costed  | RATE LIMIT 8 OF payload.rows + CAST::<U64>(1) PER 1s BURST 8 SKIP | WebSocket session "app" | suspended      | 3            |

  # The batch costs more than its ingestor's allowance ever holds, so Nervix takes it in only to reject
  # it, and the ingestor's own arm sends its error into the graph. The node has no place to compute what
  # the arm sends. The producer hears of the rejection once the arm is done.
  @requests_in_hand_rejected_client_batch @client_ingestor
  Scenario Outline: A STOP waits for the error of a rejected client batch to reach the graph on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (order_id STRING, amount I64);
      CREATE SCHEMA refusal (reason STRING);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          RATE LIMIT 1 OF payload.rows PER 1s BURST 1 SKIP
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        ON LIMIT ERROR SEND TO refusals SET reason = error.message
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION refusals_seen TO refusals;
      START;
      """
    And <session> is connected to the leader node
    When within "30s" <session> opens producer "source" on ingestor "orders_in" expecting fields "order_id STRING, amount I64"
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR orders_in;
      """
    Then the last command output owner is saved as placeholder "batch_owner"
    When data-path execution is saturated on every node
    And producer "source" submits batch "oversized" with rows
      | order_id | amount |
      | o-1      | 1      |
      | o-2      | 2      |
    Then within "30s" a data-path job waits for a place on node "{{batch_owner}}"
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'orders_in': work a node has in hand or still releases (1)
      """
    And batch "oversized" remains pending for "3s"
    When data-path execution is released on every node
    Then batch "oversized" fails processing because "rejected"
    And the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      a payload costing 2 exceeds the burst 1
      """

    Examples:
      | session                 | cluster_size |
      | client "app"            | 1            |
      | WebSocket session "app" | 3            |

  # The enforcement ends what the arm sends. Nervix had rejected the batch before that, so its producer
  # hears of the rejection, not of an unknown outcome.
  @requests_in_hand_enforced_rejected_client_batch @client_ingestor
  Scenario Outline: STOP ENFORCE AFTER cuts the error of a rejected client batch on its way into the graph and lists it on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (order_id STRING, amount I64);
      CREATE SCHEMA refusal (reason STRING);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          RATE LIMIT 1 OF payload.rows PER 1s BURST 1 SKIP
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        ON LIMIT ERROR SEND TO refusals SET reason = error.message
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When within "30s" <session> opens producer "source" on ingestor "orders_in" expecting fields "order_id STRING, amount I64"
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR orders_in;
      """
    Then the last command output owner is saved as placeholder "batch_owner"
    When data-path execution is saturated on every node
    And producer "source" submits batch "oversized" with rows
      | order_id | amount |
      | o-1      | 1      |
      | o-2      | 2      |
    Then within "30s" a data-path job waits for a place on node "{{batch_owner}}"
    When these Plexus commands begin executing in the background
      """
      STOP ENFORCE AFTER 5s;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      ingestor 'orders_in': steps and batches in hand (1)
      """
    And batch "oversized" fails processing because "rejected"

    Examples:
      | session                 | cluster_size |
      | client "app"            | 1            |
      | WebSocket session "app" | 3            |

  # The alteration of the ingestor pauses the ingestor; the alteration of the parametrizer pauses the
  # whole domain while its execution is rebuilt. Each waits for the request and then goes through.
  @requests_in_hand_statements
  Scenario Outline: A statement that pauses the <pause> waits for an acknowledged HTTP request in hand and goes through on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge in-hand-paused-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT acknowledged ON edge PATH '/acked';
      CREATE HTTP ENDPOINT INGESTOR acknowledged_intake FROM acknowledged
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_seen TO outgoing;
      START;
      """
    And ingestor "acknowledged_intake" pauses inside dispatch
    When endpoint request "admitted" is posted on node "<request_node>" host "in-hand-paused-{{test_id}}.example.com" path "/acked"
      """
      {"tenant":"acme","id":"before"}
      """
    Then ingestor "acknowledged_intake" reaches the dispatch pause
    When these Plexus commands begin executing in the background
      """
      <statement>
      """
    Then the background Plexus execution is still running after "3s"
    When ingestor "acknowledged_intake" leaves the dispatch pause
    Then endpoint request "admitted" answers HTTP 200 with "completed" cause "none"
    And within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      quiesce level: <level>
      """
    And within "30s" the relay subscription receives a payload
      """
      "id":"before"
      """

    Examples:
      | pause    | level        | statement                                                                             | cluster_size | request_node |
      | ingestor | ENTITY_PAUSE | ALTER HTTP ENDPOINT INGESTOR acknowledged_intake SET FILTER WHERE input.id != 'none'; | 1            | node-1       |
      | ingestor | ENTITY_PAUSE | ALTER HTTP ENDPOINT INGESTOR acknowledged_intake SET FILTER WHERE input.id != 'none'; | 3            | node-3       |
      | domain   | DOMAIN_PAUSE | ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 1025;                                   | 1            | node-1       |
      | domain   | DOMAIN_PAUSE | ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 1025;                                   | 3            | node-3       |

  @requests_in_hand_backup
  Scenario Outline: A backup waits for an acknowledged HTTP request in hand and completes on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge in-hand-backup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT acknowledged ON edge PATH '/acked';
      CREATE HTTP ENDPOINT INGESTOR acknowledged_intake FROM acknowledged
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_seen TO outgoing;
      START;
      """
    And ingestor "acknowledged_intake" pauses inside dispatch
    When endpoint request "admitted" is posted on node "<request_node>" host "in-hand-backup-{{test_id}}.example.com" path "/acked"
      """
      {"id":"before"}
      """
    Then ingestor "acknowledged_intake" reaches the dispatch pause
    And the current leader node is saved as placeholder "leader"
    When the CLI begins backing up "domain {{domain}}" from node "{{leader}}" into "in-hand.nvxb" in the background
    Then the background CLI backup remains pending for "3s"
    When ingestor "acknowledged_intake" leaves the dispatch pause
    Then endpoint request "admitted" answers HTTP 200 with "completed" cause "none"
    And within "60s" the background CLI backup finishes
    And within "30s" the relay subscription receives a payload
      """
      "id":"before"
      """

    Examples:
      | cluster_size | request_node |
      | 1            | node-1       |
      | 3            | node-3       |

  # A move needs another node to move to. The producer enters through the node the ingestor moves to,
  # and hears the outcome from the node that has the batch in hand.
  @requests_in_hand_move @client_ingestor
  Scenario: The planned move of an ingestor waits for a client batch in hand, and the batch gets its real answer
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (order_id STRING, amount I64);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION orders_seen TO orders;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{leader}}" eventually reports scheduled "ingestor" "orders_in" owner equals placeholder "owner"
    Given client "app" is connected to node "{{leader}}"
    And ingestor "orders_in" pauses inside dispatch
    When within "30s" client "app" opens producer "source" on ingestor "orders_in" expecting fields "order_id STRING, amount I64"
    And producer "source" submits batch "admitted" with rows
      | order_id | amount |
      | o-1      | 1      |
    Then ingestor "orders_in" reaches the dispatch pause
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{leader}} IGNORE PREFERENCES;
      """
    Then the background Plexus execution is still running after "3s"
    And batch "admitted" remains pending for "1s"
    When ingestor "orders_in" leaves the dispatch pause
    Then batch "admitted" completes
    And within "60s" the background Plexus execution reaches a successful outcome
    And within "30s" node "{{leader}}" eventually reports scheduled "ingestor" "orders_in" owner equals placeholder "leader"
    And within "30s" the relay subscription receives a payload
      """
      "order_id":"o-1"
      """

  # The node saves what it holds and hands its work over once the batch has moved on. Its listeners
  # close first, so an HTTP request in hand there is told at once that its outcome is unknown.
  @requests_in_hand_node_stop @client_ingestor
  Scenario: A stopping node waits for a client batch in hand, and an HTTP request in hand does not hold it
    Given graceful shutdown drain is enabled
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge in-hand-node-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT acknowledged ON edge PATH '/acked';
      CREATE HTTP ENDPOINT INGESTOR acknowledged_intake FROM acknowledged
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR batch_intake
        FROM SCHEMA event
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_seen TO outgoing;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR batch_intake ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{leader}}" eventually reports scheduled "ingestor" "batch_intake" owner equals placeholder "owner"
    Given client "app" is connected to node "{{leader}}"
    And ingestor "batch_intake" pauses inside dispatch
    And ingestor "acknowledged_intake" pauses inside dispatch
    When within "30s" client "app" opens producer "source" on ingestor "batch_intake" expecting fields "id STRING"
    And producer "source" submits batch "admitted" with rows
      | id    |
      | batch |
    And endpoint request "cut" is posted on node "{{owner}}" host "in-hand-node-{{test_id}}.example.com" path "/acked"
      """
      {"id":"request"}
      """
    Then ingestor "batch_intake" reaches the dispatch pause
    And ingestor "acknowledged_intake" reaches the dispatch pause
    When node "{{owner}}" begins stopping
    Then endpoint request "cut" answers HTTP 503 with "outcome_unknown" cause "interrupted"
    And batch "admitted" remains pending for "3s"
    When ingestor "batch_intake" leaves the dispatch pause
    Then batch "admitted" completes
    When node "{{owner}}" is stopped
    Then the last shutdown of node "{{owner}}" reports its moves "Moved"
    And within "30s" the relay subscription receives a payload
      """
      "id":"batch"
      """
