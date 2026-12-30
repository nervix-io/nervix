@checkpoint_owner_run
Feature: Checkpoints belong to the owner run that wrote them
  A restarted server can make a new checkpoint with the same local number as a checkpoint
  its replica already holds. A later takeover must use the state the restarted owner published.

  Background:
    Given HTTP receiver "payments" is running
    And an ONNX fixture resource directory "onnx_model" exists
    And a 3 node nervix-server process cluster is started
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "owner"
    And a server process cluster node other than placeholders "leader" and "owner" is saved as placeholder "spare"
    # The scenarios pause and kill the server that keeps the copies, and rows still have to pass.
    # So that server is neither the leader nor runs anything itself: it is cordoned until the
    # relays and the parametrizer have their servers, and the leader is while the copies get theirs.
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1,
        RUNTIME_STATE_SNAPSHOT_INTERVAL = 100ms, NODE_UNAVAILABILITY_TIMEOUT = 2m;
      CORDON NODE {{spare}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING, attempt STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE SCHEMA payment_count (tenant STRING, count I64);
      CREATE SCHEMA features (tenant STRING, vector ARRAY<F32, 2>);
      CREATE SCHEMA scored (tenant STRING, score ARRAY<F32, 1>);
      CREATE SCHEMA running_state (total ARRAY<F32, 2>);
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT (tenant string, vector array);
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 10m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY tenants;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY tenants;
      CREATE VHOST inference_edge owner-run-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT inference_ingress ON inference_edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor FROM inference_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CORDON NODE {{leader}};
      UNCORDON NODE {{spare}};
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 10m PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM unique_payments
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
        PARAMETRIZED BY tenants
        TO scored SET tenant = branch.tenant, score = score FLUSH IMMEDIATE;
      CREATE JAQ JSON CODEC payment_body TO SCHEMA payment
        WITH JAQ TRANSFORMATIONS ON EMITTING '{tenant: .tenant, payment_id: .payment_id, attempt: .attempt}';
      CREATE HTTP CLIENT payment_api CONFIG {
        endpoint = '{{http_receiver.payments}}', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER payments_out FROM unique_payments
        ATTACHED
        TO payment_api METHOD 'POST' PATH '/payments'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING payment_body
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE INFERENCER running ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR payment_window ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR ledger ONTO NODE {{owner}} IGNORE PREFERENCES;
      UNCORDON NODE {{leader}};
      DESCRIBE DEDUPLICATOR ledger;
      """
    Then the last command output contains
      """
      owner: {{owner}}
      replicas: {{spare}}
      """
    And the first replica in the last command output is saved as placeholder "replica"
    Given the server process cluster is configured with these Plexus commands
      """
      DESCRIBE WINDOW PROCESSOR payment_window;
      """
    Then the first replica in the last command output is saved as placeholder "window_replica"
    Given the server process cluster is configured with these Plexus commands
      """
      DESCRIBE INFERENCER running;
      """
    Then the first replica in the last command output is saved as placeholder "inferencer_replica"
    Given a server process cluster node other than placeholders "owner" and "replica" is saved as placeholder "entry"
    And the server process cluster is configured with these Plexus commands
      """
      RELOCATE INGESTOR payments_in ONTO NODE {{entry}} IGNORE PREFERENCES;
      RELOCATE EMITTER payments_out ONTO NODE {{entry}} IGNORE PREFERENCES;
      """
    And client "app" is connected to server process node "{{entry}}"
    When http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[1.0,10.0]}
      """
    Then within "30s" client "app" observes a new publication of inferencer "running" for tenant "alpha"
    When http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    Then within "30s" client "app" observes a new publication of inferencer "running" for tenant "beta"
    When within "60s" client "app" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And producer "payments" submits batch "saved" with rows
      | tenant | payment_id | attempt |
      | alpha  | paid-0     | saved   |
      | beta   | paid-0     | saved   |
    Then batch "saved" completes
    And HTTP receiver "payments" eventually receives at least 2 requests
    Then within "60s" client "app" sees window "payment_window" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    And within "60s" client "app" sees inferencer "running" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    When these Plexus commands are executed on the server process cluster
      """
      SYNC DURABLE TO 1 REPLICAS CANCEL AFTER 60s;
      """

  Scenario: A replica remembers both branches after their owner crashes, returns and is lost
    # Stop once to save the seed, then start with a long save interval. This prevents the
    # policy change itself from flushing the next two branch publications.
    When these Plexus commands are executed on the server process cluster
      """
      STOP;
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 10m;
      START;
      """
    Then within "60s" the server process cluster describes the cluster with
      """
      node={{owner}} runtime-state-snapshot-interval running=10m
      """
    When within "60s" client "app" opens producer "resumed-payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And producer "resumed-payments" submits batch "ahead" with rows
      | tenant | payment_id | attempt |
      | alpha  | paid-1     | ahead   |
      | beta   | paid-1     | ahead   |
    Then batch "ahead" completes
    When http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[2.0,20.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[200.0,2000.0]}
      """
    # Keep the two ordinary publications distinct while the long interval keeps the owner's seed
    # copy on disk.
    When physical time passes for "4s"
    And producer "resumed-payments" submits batch "still-ahead" with rows
      | tenant | payment_id | attempt     |
      | alpha  | paid-2     | still-ahead |
      | beta   | paid-2     | still-ahead |
    Then batch "still-ahead" completes
    When http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[3.0,30.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[300.0,3000.0]}
      """
    Then within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[6.0,60.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[600.0,6000.0]}}
      """
    # Wait for the ordinary replica publication while the owner's disk still holds the seed used
    # at restart.
    When physical time passes for "4s"
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    When server process node "{{owner}}" restarts from its existing database
    Then within "60s" client "app" sees deduplicator "ledger" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    And within "60s" client "app" sees window "payment_window" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    And within "60s" client "app" sees inferencer "running" hold 2 rows
    Then within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[6.0,60.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[600.0,6000.0]}}
      """
    When these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    And producer "resumed-payments" submits batch "after-restart" with rows
      | tenant | payment_id | attempt       |
      | alpha  | paid-3     | after-restart |
      | beta   | paid-3     | after-restart |
    Then batch "after-restart" completes
    When http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[4.0,40.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[400.0,4000.0]}
      """
    Then HTTP receiver "payments" eventually receives at least 8 requests
    And within "60s" client "app" sees window "payment_window" hold 8 rows
    And the last processor state counts 8 rows in 2 branches
    And within "60s" client "app" sees inferencer "running" hold 2 rows
    Then within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[10.0,100.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[1000.0,10000.0]}}
      """
    When these Plexus commands are executed on the server process cluster
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    And within "60s" the server process cluster describes the deduplicator "ledger" with
      """
      owner: {{replica}}
      """
    When producer "resumed-payments" submits batch "after-promotion" with rows
      | tenant | payment_id | attempt        |
      | alpha  | paid-3     | repeated       |
      | beta   | paid-3     | repeated       |
      | alpha  | paid-4     | after-takeover |
      | beta   | paid-4     | after-takeover |
    Then batch "after-promotion" completes
    And HTTP receiver "payments" eventually receives at least 10 requests
    And HTTP receiver "payments" captured no request whose body contains "repeated"
    And HTTP receiver "payments" has captured exactly 10 requests
    And within "60s" client "app" sees window "payment_window" hold 10 rows
    And the last processor state counts 10 rows in 2 branches
    And within "60s" client "app" sees inferencer "running" hold 2 rows
    Then within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[10.0,100.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[1000.0,10000.0]}}
      """

  Scenario: A whole-cluster crash restores the latest payment keys from either disk or a replica
    When these Plexus commands are executed on the server process cluster
      """
      STOP;
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 10m;
      START;
      """
    Then within "60s" the server process cluster describes the cluster with
      """
      node={{owner}} runtime-state-snapshot-interval running=10m
      """
    When within "60s" client "app" opens producer "resumed-payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And producer "resumed-payments" submits batch "ahead" with rows
      | tenant | payment_id | attempt |
      | alpha  | paid-1     | ahead   |
      | beta   | paid-1     | ahead   |
    Then batch "ahead" completes
    # Leave time for an ordinary publication of this intermediate revision without saving it on
    # the owner.
    When physical time passes for "4s"
    And producer "resumed-payments" submits batch "still-ahead" with rows
      | tenant | payment_id | attempt     |
      | alpha  | paid-2     | still-ahead |
      | beta   | paid-2     | still-ahead |
    Then batch "still-ahead" completes
    And HTTP receiver "payments" eventually receives at least 6 requests
    When http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[2.0,20.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[200.0,2000.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[3.0,30.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[300.0,3000.0]}
      """
    Then within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[6.0,60.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[600.0,6000.0]}}
      """
    # Let replicas receive the newer revision without advancing the owner's seed copy before the
    # crash.
    When physical time passes for "4s"
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And client "after-restart" is connected to server process node "{{entry}}"
    Then within "60s" client "after-restart" sees deduplicator "ledger" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    And within "60s" client "after-restart" sees window "payment_window" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    Then within "60s" client "after-restart" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[6.0,60.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[600.0,6000.0]}}
      """

  Scenario: A returning former owner cannot replace the state its successor published
    # Keep the replica behind for two publications. The owner saves both generations locally.
    When server process node "{{replica}}" receives SIGSTOP
    And producer "payments" submits batch "former-ahead" with rows
      | tenant | payment_id | attempt      |
      | alpha  | paid-1     | former-ahead |
      | beta   | paid-1     | former-ahead |
    Then batch "former-ahead" completes
    # The replica is paused. The owner saves this first generation on its own before the second
    # arrives.
    When physical time passes for "4s"
    And producer "payments" submits batch "former-last" with rows
      | tenant | payment_id | attempt     |
      | alpha  | paid-2     | former-last |
      | beta   | paid-2     | former-last |
    Then batch "former-last" completes
    # The replica is still paused. Let the owner save its second generation without copying it to
    # that replica.
    When physical time passes for "4s"
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    When server process node "{{replica}}" receives SIGCONT
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    Then within "60s" the server process cluster describes the deduplicator "ledger" with
      """
      owner: {{replica}}
      """
    When producer "payments" submits batch "successor" with rows
      | tenant | payment_id | attempt   |
      | alpha  | paid-3     | successor |
      | beta   | paid-3     | successor |
    Then batch "successor" completes
    And HTTP receiver "payments" eventually receives at least 8 requests
    When server process node "{{owner}}" restarts from its existing database
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;
      """
    # The production scheduler keeps the returning former owner out of the replica set. The
    # surviving assigned replica must continue from the successor's state instead.
    Then within "60s" the server process cluster describes the deduplicator "ledger" with
      """
      owner: {{replica}}
      replicas: {{entry}}
      """
    And the last command output does not contain
      """
      replicas: {{entry}}, {{owner}}
      replicas: {{owner}}, {{entry}}
      """
    When these Plexus commands are executed on the server process cluster
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And server process node "{{replica}}" receives SIGKILL
    Then server process node "{{replica}}" is terminated by SIGKILL
    And within "60s" the server process cluster reports status with
      """
      kind=deduplicator | name=ledger | transition_from={{replica}}
      """
    When producer "payments" submits batch "after-successor" with rows
      | tenant | payment_id | attempt        |
      | alpha  | paid-3     | repeated       |
      | beta   | paid-3     | repeated       |
      | alpha  | paid-4     | after-takeover |
      | beta   | paid-4     | after-takeover |
    Then batch "after-successor" completes
    And HTTP receiver "payments" eventually receives at least 10 requests
    And HTTP receiver "payments" captured no request whose body contains "repeated"
    And HTTP receiver "payments" has captured exactly 10 requests

  Scenario: A former inferencer owner cannot replace its successor's two branch sums
    Given a server process cluster node other than placeholders "owner" and "inferencer_replica" is saved as placeholder "inferencer_survivor"
    And client "inferencer_owner" is connected to server process node "{{owner}}"
    When server process node "{{inferencer_replica}}" receives SIGSTOP
    And http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[2.0,20.0]}
      """
    And http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[200.0,2000.0]}
      """
    And http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[3.0,30.0]}
      """
    And http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[300.0,3000.0]}
      """
    Then within "60s" client "inferencer_owner" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[6.0,60.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[600.0,6000.0]}}
      """
    # The inferencer's replica is paused while the owner's local copy gets ahead of it.
    When physical time passes for "4s"
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    When server process node "{{inferencer_replica}}" receives SIGCONT
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    Then within "60s" the server process cluster describes the inferencer "running" with
      """
      owner: {{inferencer_replica}}
      """
    Given client "inferencer_reader" is connected to server process node "{{inferencer_survivor}}"
    When http payload is posted to server process node "{{inferencer_survivor}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[4.0,40.0]}
      """
    And http payload is posted to server process node "{{inferencer_survivor}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[400.0,4000.0]}
      """
    Then within "60s" client "inferencer_reader" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[5.0,50.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[500.0,5000.0]}}
      """

    When server process node "{{owner}}" restarts from its existing database
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;
      """
    When these Plexus commands are executed on the server process cluster
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And server process node "{{inferencer_replica}}" receives SIGKILL
    Then server process node "{{inferencer_replica}}" is terminated by SIGKILL
    And within "60s" client "inferencer_reader" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[5.0,50.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[500.0,5000.0]}}
      """

  Scenario: A former window owner cannot replace its successor's retained rows
    Given a server process cluster node other than placeholders "owner" and "window_replica" is saved as placeholder "window_survivor"
    And client "window_owner" is connected to server process node "{{owner}}"
    When these Plexus commands are executed on the server process cluster
      """
      RELOCATE INGESTOR payments_in ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE EMITTER payments_out ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE RELAY payments, RELAY unique_payments, RELAY payment_counts
        ONTO NODE {{window_survivor}} IGNORE PREFERENCES;
      """
    # The paused window replica must not also hold a relay needed to feed the window owner.
    Then within "60s" the server process cluster reports status with
      """
      kind=relay | name=payments | owner={{window_survivor}}
      kind=relay | name=unique_payments | owner={{window_survivor}}
      kind=relay | name=payment_counts | owner={{window_survivor}}
      """
    When within "60s" client "window_owner" opens producer "window_payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And server process node "{{window_replica}}" receives SIGSTOP
    And producer "window_payments" submits batch "window-former-ahead" with rows
      | tenant | payment_id | attempt      |
      | alpha  | paid-1     | former-ahead |
      | beta   | paid-1     | former-ahead |
    Then batch "window-former-ahead" completes
    # The window's replica is paused. This interval lets the owner save the first newer
    # generation.
    When physical time passes for "4s"
    And producer "window_payments" submits batch "window-former-last" with rows
      | tenant | payment_id | attempt     |
      | alpha  | paid-2     | former-last |
      | beta   | paid-2     | former-last |
    Then batch "window-former-last" completes
    And within "60s" client "window_owner" sees window "payment_window" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    # Let the owner save its second newer generation while its replica still keeps the older
    # state.
    When physical time passes for "4s"
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    When server process node "{{window_replica}}" receives SIGCONT
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    Then within "60s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{window_replica}}
      """
    Given client "window_reader" is connected to server process node "{{window_survivor}}"
    When within "60s" client "window_reader" opens producer "window_successor" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And producer "window_successor" submits batch "window-next" with rows
      | tenant | payment_id | attempt   |
      | alpha  | paid-3     | successor |
      | beta   | paid-3     | successor |
    Then batch "window-next" completes
    And within "60s" client "window_reader" sees window "payment_window" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    When server process node "{{owner}}" restarts from its existing database
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;
      """
    When these Plexus commands are executed on the server process cluster
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And server process node "{{window_replica}}" receives SIGKILL
    Then server process node "{{window_replica}}" is terminated by SIGKILL
    And within "60s" client "window_reader" sees window "payment_window" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
