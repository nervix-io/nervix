@domain_sync @domain_sync_crash
Feature: SYNC DURABLE keeps what a domain remembers when every server crashes
  Nervix saves what a graph remembers on its own schedule, so a crash loses whatever changed since
  the last save. SYNC runs that save at once, and answers when every partition has reached the
  safety it asks for. Here the schedule never comes due, so only a SYNC can have saved anything.

  # The rows whose statement saves nothing are the control: the same run without a SYNC loses it all.
  # The source does not send its payments again, so nothing but a saved state can bring them back.
  Scenario Outline: After "<statement>" a crash of every server leaves <kept> of 4 payments remembered on <cluster_size> servers
    Given an ONNX fixture resource directory "onnx_model" exists
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "entry"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING, vector <vector_type>);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE SCHEMA payment_count (tenant STRING, count I64);
      CREATE SCHEMA scored (tenant STRING, score <score_type>);
      CREATE SCHEMA running_state (total <vector_type>);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string, vector array);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 24h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY tenants;
      CREATE VHOST edge sync-crash-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 24h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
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
      START;
      """
    And client "app" is connected to server process node "{{entry}}"
    When server process node "{{entry}}" eventually accepts http payload with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1","vector":[1.0,10.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1","vector":[100.0,1000.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2","vector":[2.0,20.0]}
      """
    And http payload is posted to server process node "{{entry}}" with host "sync-crash-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-2","vector":[200.0,2000.0]}
      """
    Then within "60s" client "app" sees deduplicator "ledger" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And within "60s" client "app" sees window "payment_window" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And within "60s" client "app" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"alpha"},"fields":{"total":[3.0,30.0]}}
      {"branch":{"tenant":"beta"},"fields":{"total":[300.0,3000.0]}}
      """
    And within "60s" client "app" sees relay "payments" hold 2 materialized rows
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
    And within "60s" client "after-restart" sees inferencer "running" hold <branches> rows
    And within "60s" client "after-restart" sees relay "payments" hold <branches> materialized rows

    Examples:
      | cluster_size | statement             | kept | branches | vector_type   | score_type    | tensor_type       |
      | 1            | SYNC DURABLE TO OWNER | 4    | 2        | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | SYNC DURABLE TO OWNER | 4    | 2        | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 1            | SHOW OPERATIONS       | 0    | 0        | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | SHOW OPERATIONS       | 0    | 0        | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
