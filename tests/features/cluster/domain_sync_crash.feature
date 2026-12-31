@domain_sync @domain_sync_crash
Feature: SYNC DURABLE keeps what a domain remembers when every server crashes
  Nervix saves what a graph remembers on its own schedule, so a crash loses whatever changed since
  the last save. SYNC runs that save at once, and answers when every partition has reached the
  safety it asks for. Here the schedule never comes due, so only a SYNC can have saved anything.

  # The rows whose statement saves nothing are the control: the same run without a SYNC loses it all.
  # The sources send nothing again, so nothing but a saved state can bring it back. Readings of both
  # tenants keep arriving while the statement runs, and until the crash ends them.
  Scenario Outline: After "<statement>" a crash of every server leaves <kept> of 6 payments remembered on <cluster_size> servers
    Given an ONNX fixture resource directory "onnx_model" exists
    And a state-counting WASM processor fixture resource directory "guest_module" exists
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "entry"
    # A slow restart of one server must not count as its loss, which would move its partitions.
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0, NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE RESOURCE guests;
      UPLOAD RESOURCE guests VERSION '{{guest_module}}';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING, vector <vector_type>);
      CREATE SCHEMA reading (tenant STRING, reading_id I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE SCHEMA reading_key (reading_id I64);
      CREATE SCHEMA tenant_count (tenant STRING, count I64);
      CREATE SCHEMA scored (tenant STRING, score <score_type>);
      CREATE SCHEMA running_state (total <vector_type>);
      CREATE SCHEMA counted_event (tenant STRING OPTIONAL, note STRING OPTIONAL);
      CREATE SCHEMA event_count (count I64);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string, vector array);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, reading_id integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 24h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY confirmations SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY settled_payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY ordered_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA tenant_count PARAMETRIZED BY tenants;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY tenants;
      CREATE RELAY counted_events SCHEMA counted_event PARAMETRIZED BY tenants;
      CREATE RELAY event_counts SCHEMA event_count PARAMETRIZED BY tenants;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY tenants;
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY tenants;
      CREATE RELAY reading_counts SCHEMA tenant_count PARAMETRIZED BY tenants;
      CREATE VHOST edge sync-crash-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT confirmation_ingress ON edge PATH '/confirmations';
      CREATE HTTP ENDPOINT INGESTOR confirmations_in FROM confirmation_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO confirmations INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_in FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 24h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_payments
        LEFT FROM unique_payments WHERE left.payment_id = 'paid-2'
        RIGHT FROM confirmations DETACHED
        CORRELATE BY SCHEMA payment_key LEFT INHERIT payment_id RIGHT INHERIT payment_id
        MATCH EARLIEST MAX TIME 1h ON CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY tenants
        TO settled_payments SET tenant = left.tenant, payment_id = left.payment_id, vector = left.vector
        FLUSH IMMEDIATE;
      CREATE REORDERER held_payments FROM unique_payments BY SCHEMA payment_key INHERIT payment_id
        MAX TIME 24h PARAMETRIZED BY tenants
        TO ordered_payments INHERIT ALL FLUSH EACH 24h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR payment_window FROM unique_payments
        WIDTH 100 MESSAGES 24h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      CREATE INFERENCER running FROM unique_payments
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY tenants
        TO scored SET tenant = branch.tenant, score = score FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR counting_guest FROM unique_payments
        USING RESOURCE guests VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY tenants
        TO counted_events SET tenant = branch.tenant, note = coalesce(note, "even");
      CREATE WINDOW PROCESSOR guest_window FROM counted_events
        WIDTH 100 MESSAGES 24h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO event_counts SET count = COUNT(input.note);
      CREATE DEDUPLICATOR reading_ledger FROM readings
        DEDUPLICATE ON SCHEMA reading_key INHERIT reading_id
        MAX TIME 24h PARAMETRIZED BY tenants TO unique_readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR reading_window FROM readings
        WIDTH 100000 MESSAGES 24h DURATION STEP 100000 MESSAGES MAX STATE SIZE 16MiB PARAMETRIZED BY tenants
        TO reading_counts SET tenant = FIRST(input.tenant), count = COUNT(input.reading_id);
      START;
      """
    And client "app" is connected to server process node "{{entry}}"
    When server process node "{{entry}}" eventually accepts http payload with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1","vector":[1.0,10.0]}
      """
    And HTTP load on server process node "{{entry}}" begins at id 1 with host "sync-crash-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","reading_id":{{load_id}}}
      {"tenant":"beta","reading_id":{{load_id}}}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1","vector":[100.0,1000.0]}
      """
    Then within "60s" client "app" sees deduplicator "ledger" hold 2 rows
    When http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2","vector":[2.0,20.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-2","vector":[200.0,2000.0]}
      """
    Then within "60s" client "app" sees deduplicator "ledger" hold 4 rows
    When http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-3","vector":[3.0,30.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-3","vector":[300.0,3000.0]}
      """
    Then within "60s" client "app" sees deduplicator "ledger" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    And within "60s" client "app" sees window "payment_window" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    And within "60s" client "app" sees reorderer "held_payments" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    And within "60s" client "app" sees correlator "settle_payments" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    And within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[6.0,60.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[600.0,6000.0]}}
      """
    # The guest reports every second payment of a tenant.
    And within "60s" client "app" sees window "guest_window" hold 2 rows
    And within "60s" client "app" sees relay "payments" hold 2 materialized rows
    And the HTTP load admits at least 100 payloads
    And the rows client "app" sees deduplicator "reading_ledger" hold are saved as placeholder "readings_in_ledger"
    And the rows client "app" sees window "reading_window" hold are saved as placeholder "readings_in_window"
    When these Plexus commands are executed on the server process cluster
      """
      <statement>;
      """
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And client "after-restart" is connected to server process node "{{entry}}"
    Then within "60s" client "after-restart" sees deduplicator "ledger" hold <kept> rows
    And the last processor state counts <kept> rows in <branches> branches
    And within "60s" client "after-restart" sees window "payment_window" hold <kept> rows
    And the last processor state counts <kept> rows in <branches> branches
    And within "60s" client "after-restart" sees reorderer "held_payments" hold <kept> rows
    And the last processor state counts <kept> rows in <branches> branches
    And within "60s" client "after-restart" sees correlator "settle_payments" hold <branches> rows
    And the last processor state counts <branches> rows in <branches> branches
    And within "60s" client "after-restart" sees inferencer "running" hold <branches> rows
    And within "60s" client "after-restart" sees relay "payments" hold <branches> materialized rows
    And within "60s" client "after-restart" sees deduplicator "reading_ledger" hold <ledger_readings> rows
    And within "60s" client "after-restart" sees window "reading_window" hold <window_readings> rows
    # The two confirmations have the same payment ID in different branches. They arrive only after
    # recovery, and the paid records are never sent again before checking the matches.
    When server process node "{{entry}}" eventually accepts http payload with host "sync-crash-{{test_id}}.example.com" path "/confirmations"
      """
      {"tenant":"beta","payment_id":"paid-2","vector":[0.0,0.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/confirmations"
      """
      {"tenant":"alpha","payment_id":"paid-2","vector":[0.0,0.0]}
      """
    Then within "60s" client "after-restart" sees relay "settled_payments" hold <branches> materialized rows
    # What came back also goes on from there: the repeated payment is known, and the new ones add to
    # what each tenant had. The guest reports every second payment of a tenant, so it reports the one
    # new payment of beta only where it still knows the three before it.
    When server process node "{{entry}}" eventually accepts http payload with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1","vector":[1.0,10.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-4","vector":[4.0,40.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-4","vector":[400.0,4000.0]}
      """
    Then within "60s" client "after-restart" sees deduplicator "ledger" hold <payments> rows
    And the last processor state counts <payments> rows in 2 branches
    And within "60s" client "after-restart" sees window "payment_window" hold <payments> rows
    And the last processor state counts <payments> rows in 2 branches
    And within "60s" client "after-restart" sees reorderer "held_payments" hold <payments> rows
    And the last processor state counts <payments> rows in 2 branches
    And within "60s" client "after-restart" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":<alpha_total>}}
      {"branch":{"tenant":"beta"},"fields":{"total":<beta_total>}}
      """
    And within "60s" client "after-restart" sees window "guest_window" hold <guest_reports> rows
    And within "60s" client "after-restart" sees relay "payments" hold 2 materialized rows
    When these Plexus commands are executed on the server process cluster
      """
      DESCRIBE DEDUPLICATOR ledger;
      """
    Then the last command output owner is saved as placeholder "ledger_owner"
    And within "60s" the server process cluster describes the deduplicator "ledger" with
      """
      messages_total received relay=payments physical_node={{ledger_owner}} total=<received>
      messages_total sent relay=unique_payments physical_node={{ledger_owner}} total=<sent>
      """

    Examples:
      | cluster_size | statement             | kept | branches | ledger_readings                   | window_readings                   | payments | alpha_total  | beta_total       | guest_reports | received | sent | vector_type   | score_type    | tensor_type       |
      | 1            | SYNC DURABLE TO OWNER | 6    | 2        | at least "{{readings_in_ledger}}" | at least "{{readings_in_window}}" | 8        | [10.0,100.0] | [1000.0,10000.0] | 4             | 9        | 8    | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | SYNC DURABLE TO OWNER | 6    | 2        | at least "{{readings_in_ledger}}" | at least "{{readings_in_window}}" | 8        | [10.0,100.0] | [1000.0,10000.0] | 4             | 9        | 8    | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 1            | SHOW OPERATIONS       | 0    | 0        | 0                                 | 0                                 | 3        | [5.0,50.0]   | [400.0,4000.0]   | 1             | 3        | 3    | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | SHOW OPERATIONS       | 0    | 0        | 0                                 | 0                                 | 3        | [5.0,50.0]   | [400.0,4000.0]   | 1             | 3        | 3    | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |

  # The domain keeps the offset it reads next in memory until it is saved, and the topic still holds
  # every order. So a domain that forgot its offset reads them all again, before the newest one.
  Scenario Outline: After "<statement>" a crash of every server makes a domain deliver 5 orders of a topic <requests> times in all on <cluster_size> servers
    Given Kafka is running
    And Kafka topic "sync_crash_{{test_id}}" exists with 1 partitions
    And HTTP receiver "orders" is running
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0, NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_order (tenant STRING, order_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (tenant string, order_id string);
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA tenant_order;
      CREATE JAQ JSON CODEC order_body TO SCHEMA tenant_order
        WITH JAQ TRANSFORMATIONS ON EMITTING '{tenant: .tenant, order_id: .order_id}';
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 24h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA tenant_order PARAMETRIZED BY tenants;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'sync_crash_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING order_codec
        TO orders INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT order_api CONFIG {
        endpoint = '{{http_receiver.orders}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders
        ATTACHED
        TO order_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING order_body
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When Kafka message is published to topic "sync_crash_{{test_id}}"
      """
      {"tenant":"alpha","order_id":"order-1"}
      """
    And Kafka message is published to topic "sync_crash_{{test_id}}"
      """
      {"tenant":"beta","order_id":"order-2"}
      """
    And Kafka message is published to topic "sync_crash_{{test_id}}"
      """
      {"tenant":"alpha","order_id":"order-3"}
      """
    And Kafka message is published to topic "sync_crash_{{test_id}}"
      """
      {"tenant":"beta","order_id":"order-4"}
      """
    Then within "60s" the server process cluster describes ingestor "orders_in" with
      """
      operation="acknowledge",outcome="succeeded"} total=4
      """
    And HTTP receiver "orders" has captured exactly 4 requests
    When these Plexus commands are executed on the server process cluster
      """
      <statement>;
      """
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And Kafka message is published to topic "sync_crash_{{test_id}}"
      """
      {"tenant":"alpha","order_id":"order-5"}
      """
    Then HTTP receiver "orders" eventually captures one request that is
      """
      POST /orders

      {"tenant": "alpha", "order_id": "order-5"}
      """
    And HTTP receiver "orders" has captured exactly <requests> requests

    Examples:
      | cluster_size | statement             | requests |
      | 1            | SYNC DURABLE TO OWNER | 5        |
      | 3            | SYNC DURABLE TO OWNER | 5        |
      | 1            | SHOW OPERATIONS       | 9        |
      | 3            | SHOW OPERATIONS       | 9        |
