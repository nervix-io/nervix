@stateful_inferencer_replicas
Feature: Both replicas of a busy stateful inferencer keep up with it

  An inferencer with STATE publishes its tensors after every batch that advanced them. A replica
  asks the owner what to copy and fetches that copy a little later, and under constant traffic the
  branch has gone on by then. The owner keeps the copy it told a replica of until that replica has
  it, whatever it stores for the other replica meanwhile.

  # `node-3` asks 200ms after `node-2`: some batches of both branches later, and before `node-2`
  # fetches the copy it was told of. The owner stores a newer copy for `node-3` then, so in every
  # round `node-2` fetches a copy that the owner's store has replaced.
  #
  # The owner tells its replicas what changed once every publication interval. Eight copies take a
  # replica about 24 seconds when it gets one in each interval of three seconds, and at least 42
  # when it gets one only in every second interval.
  Scenario: Two replicas take a copy of both branches in every publication interval of an inferencer that takes batches all the time, on 3 nodes
    Given runtime replication is configured with replica count 2 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And node-1 starts with runtime-state-publication-interval = 3s
    And node-2 starts with runtime-state-publication-interval = 3s
    And node-3 starts with runtime-state-publication-interval = 3s
    And a 3 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA features ( tenant STRING, vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( tenant STRING, score ARRAY<F32, 1> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY latest SCHEMA features PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-replicas-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO latest INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR traffic USING MATERIALIZED STATE latest EACH 50ms PARAMETRIZED BY by_tenant
        TO features SET tenant = relay_state.latest.tenant, vector = relay_state.latest.vector
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total ARRAY<F32, 2> );
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET tenant = branch.tenant, score = score FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY latest, GENERATOR traffic, RELAY features, INFERENCER running, RELAY scored ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "inferencer" "running" owner "node-1"
    When http payload is posted to node "node-1" with host "infer-replicas-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-replicas-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    Then within "60s" replicas "node-2" and "node-3" of owner "node-1" each take 2 newer copies of both branches of inferencer "running"
    Given replica "node-3" asks for inferencer state "200ms" late
    And replica "node-2" fetches the inferencer state it was told of "400ms" late
    And replica "node-3" fetches the inferencer state it was told of "400ms" late
    Then node "node-2" observability metric "nervix_interconnect_stream_resets_total" with labels is saved as placeholder "refused_node_2"
      """
      class="bulk"
      reason="peer"
      """
    And node "node-3" observability metric "nervix_interconnect_stream_resets_total" with labels is saved as placeholder "refused_node_3"
      """
      class="bulk"
      reason="peer"
      """
    And within "40s" replicas "node-2" and "node-3" of owner "node-1" each take 8 newer copies of both branches of inferencer "running"
    And node "node-2" observability metric "nervix_interconnect_stream_resets_total" with labels equals saved placeholder "refused_node_2"
      """
      class="bulk"
      reason="peer"
      """
    And node "node-3" observability metric "nervix_interconnect_stream_resets_total" with labels equals saved placeholder "refused_node_3"
      """
      class="bulk"
      reason="peer"
      """
