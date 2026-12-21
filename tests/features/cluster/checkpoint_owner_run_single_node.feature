@checkpoint_owner_run
Feature: A single server keeps both branches' payment keys after a whole-cluster crash
  A checkpoint saved before a crash must still protect both branches from repeats when the
  cluster has only one server and no replica to take over.

  Scenario: A single server restarts from its saved payment keys
    Given HTTP receiver "payments" is running
    And an ONNX fixture resource directory "onnx_model" exists
    And a 1 node nervix-server process cluster is started with state snapshot interval "100ms"
    And the server process cluster leader is saved as placeholder "owner"
    And the server process cluster is configured with these Plexus commands
      """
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
        'endpoint' = '{{http_receiver.payments}}', 'timeout_ms' = 60000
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
      """
    And client "app" is connected to server process node "{{owner}}"
    When http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[1.0,10.0]}
      """
    And http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    When within "60s" client "app" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And producer "payments" submits batch "before-crash" with rows
      | tenant | payment_id | attempt      |
      | alpha  | paid-0     | before-crash |
      | beta   | paid-0     | before-crash |
      | alpha  | paid-1     | before-crash |
      | beta   | paid-1     | before-crash |
    Then batch "before-crash" completes
    And HTTP receiver "payments" eventually receives at least 4 requests
    Then within "60s" client "app" sees inferencer "running" section "tensor_1" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"input":"state_in","output":"state_out","shape":[2],"values":[1.0,10.0]}}
      {"branch":{"tenant":"beta"},"fields":{"input":"state_in","output":"state_out","shape":[2],"values":[100.0,1000.0]}}
      """
    When physical time passes for "4s"
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And client "after-restart" is connected to server process node "{{owner}}"
    Then within "60s" client "after-restart" sees deduplicator "ledger" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And within "60s" client "after-restart" sees window "payment_window" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    Then within "60s" client "after-restart" sees inferencer "running" section "tensor_1" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"input":"state_in","output":"state_out","shape":[2],"values":[1.0,10.0]}}
      {"branch":{"tenant":"beta"},"fields":{"input":"state_in","output":"state_out","shape":[2],"values":[100.0,1000.0]}}
      """
    When within "60s" client "after-restart" opens producer "resumed-payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And producer "resumed-payments" submits batch "after-crash" with rows
      | tenant | payment_id | attempt     |
      | alpha  | paid-1     | repeated    |
      | beta   | paid-1     | repeated    |
      | alpha  | paid-2     | after-crash |
      | beta   | paid-2     | after-crash |
    Then batch "after-crash" completes
    And HTTP receiver "payments" eventually receives at least 6 requests
    And HTTP receiver "payments" captured no request whose body contains "repeated"
    And HTTP receiver "payments" has captured exactly 6 requests
    When http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[2.0,20.0]}
      """
    And http payload is posted to server process node "{{owner}}" with host "owner-run-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[200.0,2000.0]}
      """
    Then within "60s" client "after-restart" sees inferencer "running" section "tensor_1" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"input":"state_in","output":"state_out","shape":[2],"values":[3.0,30.0]}}
      {"branch":{"tenant":"beta"},"fields":{"input":"state_in","output":"state_out","shape":[2],"values":[300.0,3000.0]}}
      """
    And within "60s" client "after-restart" sees window "payment_window" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
