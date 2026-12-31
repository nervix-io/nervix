@domain_sync @domain_sync_owner_loss
Feature: SYNC IN MEMORY keeps what a domain remembers when the server that runs it is lost
  Nervix copies what a graph remembers to other servers on its own schedule. A server that is lost
  between two copies takes along whatever changed since the last one. SYNC runs that copy at once,
  and answers when enough servers hold it.

  # The schedules for saving and for copying never come due here. A tenant's first change is copied
  # at once, so without the SYNC the other servers would know little more than that. The endpoints
  # answer once the whole graph has completed a payload, so nothing is on its way any more when the
  # statement is sent, except for the readings of two tenants that keep arriving while it runs. The
  # reorderer would hold each answer back for a day, so it takes its payments apart from the answers,
  # and the scenario waits until it has them.
  Scenario: After "SYNC IN MEMORY TO 1 REPLICAS" the servers that take over remember every payment
    Given an ONNX fixture resource directory "onnx_model" exists
    And a state-counting WASM processor fixture resource directory "guest_module" exists
    And node-1 starts with runtime-state-publication-interval = 10h
    And node-2 starts with runtime-state-publication-interval = 10h
    And node-3 starts with runtime-state-publication-interval = 10h
    And a 3 node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "entry"
    And a server process cluster node other than placeholder "entry" is saved as placeholder "owner"
    And a server process cluster node other than placeholders "entry" and "owner" is saved as placeholder "spare"
    # The whole graph starts on the one server that takes work, and the other two keep its copies
    # once they take work again. A slow step must not count as the loss of a server.
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1, NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CORDON NODE {{entry}};
      CORDON NODE {{spare}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE RESOURCE guests;
      UPLOAD RESOURCE guests VERSION '{{guest_module}}';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING, vector ARRAY<F32, 2>);
      CREATE SCHEMA reading (tenant STRING, reading_id I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE SCHEMA reading_key (reading_id I64);
      CREATE SCHEMA tenant_count (tenant STRING, count I64);
      CREATE SCHEMA scored (tenant STRING, score ARRAY<F32, 1>);
      CREATE SCHEMA running_state (total ARRAY<F32, 2>);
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
      CREATE VHOST edge sync-loss-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT confirmation_ingress ON edge PATH '/confirmations';
      CREATE HTTP ENDPOINT INGESTOR confirmations_in FROM confirmation_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO confirmations INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM payment_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_in FROM reading_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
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
      CREATE REORDERER held_payments FROM unique_payments DETACHED
        BY SCHEMA payment_key INHERIT payment_id MAX TIME 24h PARAMETRIZED BY tenants
        TO ordered_payments INHERIT ALL FLUSH EACH 24h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR payment_window FROM unique_payments
        WIDTH 100 MESSAGES 24h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      CREATE INFERENCER running FROM unique_payments
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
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
      UNCORDON NODE {{entry}};
      UNCORDON NODE {{spare}};
      """
    And client "app" is connected to server process node "{{entry}}"
    Then within "60s" the server process cluster reports status with
      """
      kind=relay name=payments owner={{owner}} replicas=node-
      kind=deduplicator name=ledger owner={{owner}} replicas=node-
      kind=reorderer name=held_payments owner={{owner}} replicas=node-
      kind=correlator name=settle_payments owner={{owner}} replicas=node-
      kind=window_processor name=payment_window owner={{owner}} replicas=node-
      kind=inferencer name=running owner={{owner}} replicas=node-
      kind=wasm_processor name=counting_guest owner={{owner}} replicas=node-
      kind=window_processor name=guest_window owner={{owner}} replicas=node-
      kind=deduplicator name=reading_ledger owner={{owner}} replicas=node-
      kind=window_processor name=reading_window owner={{owner}} replicas=node-
      """
    When server process node "{{entry}}" eventually acknowledges http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1","vector":[1.0,10.0]}
      """
    And acknowledged HTTP load on server process node "{{entry}}" begins at id 1 with host "sync-loss-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","reading_id":{{load_id}}}
      {"tenant":"beta","reading_id":{{load_id}}}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1","vector":[100.0,1000.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2","vector":[2.0,20.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-2","vector":[200.0,2000.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-3","vector":[3.0,30.0]}
      """
    Then the HTTP load admits at least 100 payloads
    # The third tenant's branch begins just before the statement. A relay shows a payment shortly
    # after its answer, and a SYNC covers what the relay shows.
    When server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"gamma","payment_id":"paid-1","vector":[5.0,50.0]}
      """
    Then within "60s" client "app" sees relay "payments" hold 3 materialized rows
    And within "60s" client "app" sees reorderer "held_payments" hold 6 rows
    And within "60s" client "app" sees correlator "settle_payments" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    And the number of payloads the HTTP load got admitted is saved as placeholder "readings"
    When client "app" executes these Plexus commands
      """
      SYNC IN MEMORY TO 1 REPLICAS;
      """
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    And the typed sync report is
      """
      domain: {{domain}}
      level: IN MEMORY TO 1 REPLICAS
      ending: reached
      ingestor payments_in: reached, 0 asked, on 3 servers
      ingestor confirmations_in: reached, 0 asked, on 3 servers
      ingestor readings_in: reached, 0 asked, on 3 servers
      parametrizer tenants: reached, 1 asked
      relay payments: reached, 1 asked
      relay settled_payments: reached, 1 asked
      deduplicator ledger: reached, 1 asked
      reorderer held_payments: reached, 1 asked
      correlator settle_payments: reached, 1 asked
      window_processor payment_window: reached, 1 asked
      inferencer running: reached, 1 asked
      wasm_processor counting_guest: reached, 1 asked
      window_processor guest_window: reached, 1 asked
      deduplicator reading_ledger: reached, 1 asked
      window_processor reading_window: reached, 1 asked
      """
    When these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    Then within "60s" client "app" sees deduplicator "ledger" hold 6 rows
    And the last processor state counts 6 rows in 3 branches
    And within "60s" client "app" sees reorderer "held_payments" hold 6 rows
    And the last processor state counts 6 rows in 3 branches
    And within "60s" client "app" sees correlator "settle_payments" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    And within "60s" client "app" sees window "payment_window" hold 6 rows
    And the last processor state counts 6 rows in 3 branches
    And within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[6.0,60.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[300.0,3000.0]}}
      {"branch":{"tenant":"gamma"},"fields":{"total":[5.0,50.0]}}
      """
    # The guest reports every second payment of a tenant.
    And within "60s" client "app" sees window "guest_window" hold 2 rows
    And within "60s" client "app" sees relay "payments" hold 3 materialized rows
    And within "60s" client "app" sees deduplicator "reading_ledger" hold at least "{{readings}}" rows
    And within "60s" client "app" sees window "reading_window" hold at least "{{readings}}" rows
    # The two confirmations have the same payment ID in different branches. They arrive only after
    # recovery, and the paid records are never sent again before checking the matches.
    When server process node "{{entry}}" eventually accepts http payload with host "sync-loss-{{test_id}}.example.com" path "/confirmations"
      """
      {"tenant":"beta","payment_id":"paid-2","vector":[0.0,0.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-loss-{{test_id}}.example.com" path "/confirmations"
      """
      {"tenant":"alpha","payment_id":"paid-2","vector":[0.0,0.0]}
      """
    Then within "60s" client "app" sees relay "settled_payments" hold 2 materialized rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"alpha"},"fields":{"payment_id":"paid-2","tenant":"alpha","vector":[2.0,20.0]}}
      {"branch":{"tenant":"beta"},"fields":{"payment_id":"paid-2","tenant":"beta","vector":[200.0,2000.0]}}
      """
    # What the others took over also goes on from there: the repeated payments are known, and the
    # new ones add to what each tenant had. A read shows what was published last, which the second
    # SYNC does at once.
    When server process node "{{entry}}" eventually acknowledges http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1","vector":[1.0,10.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1","vector":[100.0,1000.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"gamma","payment_id":"paid-1","vector":[5.0,50.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-4","vector":[4.0,40.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-3","vector":[400.0,4000.0]}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-loss-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"gamma","payment_id":"paid-2","vector":[6.0,60.0]}
      """
    And client "app" executes these Plexus commands
      """
      SYNC IN MEMORY TO 1 REPLICAS;
      """
    Then the last command output contains
      """
      synced domain '{{domain}}' IN MEMORY TO 1 REPLICAS: 18 partitions reached it
      """
    And within "60s" client "app" sees deduplicator "ledger" hold 9 rows
    And the last processor state counts 9 rows in 3 branches
    And within "60s" client "app" sees reorderer "held_payments" hold 9 rows
    And the last processor state counts 9 rows in 3 branches
    And within "60s" client "app" sees window "payment_window" hold 9 rows
    And the last processor state counts 9 rows in 3 branches
    And within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[10.0,100.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[700.0,7000.0]}}
      {"branch":{"tenant":"gamma"},"fields":{"total":[11.0,110.0]}}
      """
    And within "60s" client "app" sees window "guest_window" hold 4 rows
    And within "60s" the server process cluster describes the deduplicator "ledger" with
      """
      messages_total received relay=payments physical_node={{owner}} total=6
      messages_total sent relay=unique_payments physical_node={{owner}} total=6
      """
    # A record of each statement names no tenant.
    And the log of server process node "{{entry}}" eventually contains "a SYNC of a domain ended" 2 times
    And the log of server process node "{{entry}}" does not contain "gamma"
