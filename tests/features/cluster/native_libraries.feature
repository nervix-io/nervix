Feature: Native libraries a node loads before it serves
  Every node loads ONNX Runtime when it starts, whether or not it runs an inferencer, and a node
  whose ONNX Runtime does not load does not start. What startup loaded stays fixed for the node's
  run: nothing a graph does afterwards opens a native library, and a library installed later is
  found by the next start.

  Scenario: A node whose ONNX Runtime library is missing refuses to start, and its next start loads the library installed meanwhile
    When a nervix-server process is started whose ONNX Runtime library is missing
    Then the server process exits with status 1
    And the server process refused its start because its ONNX Runtime library is missing
    And the server process log does not contain "the startup preflight passed"
    And the server process log does not contain "panicked"
    When the ONNX Runtime library is installed where the server process looked for it
    And the server process is restarted
    And these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      onnx.version: 1.
      """

  Scenario: A FIPS server refuses a replacement model library and does not start
    When a nervix-server process enforcing the FIPS model library policy is started with a replacement library
    Then the server process exits with status 1
    And the server process log contains "the startup preflight refused this node"
    And the server process log contains "this node cannot start without ONNX Runtime, which every node loads before it serves: ONNX Runtime did not load: the FIPS image refuses to load an unqualified ONNX Runtime library. Use the packaged library at /usr/local/lib/libonnxruntime.so"
    And the server process log does not contain "the startup preflight passed"
    And the server process log does not contain "Loaded ONNX Runtime dylib from"

  Scenario: A node opens no native library once it is ready, while it validates, runs, inspects and rebinds an inferencer
    Given a nervix-server process is started with its dynamic loader's activity recorded
    And an ONNX fixture resource directory "onnx_model" exists
    When the server process's loader activity so far is noted
    And these Plexus commands are executed on the server process
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge native-libraries-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total ARRAY<F32, 2> );
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      START;
      """
    Given client "reader" is connected to the server process
    When http payload is posted to the server process with host "native-libraries-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "acme"
    When http payload is posted to the server process with host "native-libraries-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "beta"
    When client "reader" executes these Plexus commands
      """
      SHOW INFERENCER running STATE state FORMAT JSON;
      """
    Then the last processor state counts 2 rows in 2 branches
    When these Plexus commands are executed on the server process
      """
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      REBIND RESOURCE inference TO VERSION 2 FOR INFERENCER running;
      DESCRIBE INFERENCER running;
      """
    And http payload is posted to the server process with host "native-libraries-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[2.0,20.0]}
      """
    Then within "30s" client "reader" observes a new publication of inferencer "running" for tenant "gamma"
    And the server process opened no library since its loader activity was noted
    When the server process receives SIGTERM
    Then the server process exits with status 0
