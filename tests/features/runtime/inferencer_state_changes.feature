@state_table_changes @inferencer_state_changes
Feature: Deleting and updating the state an inferencer carries while the graph keeps running
  An operator clears or corrects one branch's carried inferencer state without rebinding the model
  or touching any other branch. Deleting a branch's state leaves it without a carried record so its
  next accepted message starts from INITIALIZE; updating it writes exact F32 values between model
  calls and publishes the next generation for snapshots, replicas, restarts and planned moves.

  # Eta lies in partition 0 and gamma in partition 1.
  Scenario Outline: Deleting resets one branch to INITIALIZE and updating continues with exact float bits, across <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <pair_type> );
      CREATE SCHEMA scored ( score <score_type> );
      CREATE SCHEMA running_state ( total <pair_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-state-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' <tensor_type>[2] = input.vector,
          'state_in' <tensor_type>[2] = state.total
        }
        STATE SCHEMA running_state
          INITIALIZE { total = [1.0, 10.0] }
          SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores_before TO scored;
      START;
      """
    # Interleave both branches so each carries a distinct running total starting from [1, 10].
    When http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[2.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[200.0,2000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "score":[22.0]
      key={"tenant":"gamma"} | "score":[1111.0]
      key={"tenant":"eta"} | "score":[44.0]
      key={"tenant":"gamma"} | "score":[3311.0]
      """
    Given client "operator" is connected to node "node-1"
    Then within "30s" client "operator" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"eta"},"fields":{"total":[4.0,40.0]}}
      {"branch":{"tenant":"gamma"},"fields":{"total":[301.0,3010.0]}}
      """
    # Deleting eta's carried state leaves eta without a record while gamma keeps [301, 3010].
    When client "operator" executes these Plexus commands
      """
      DELETE INFERENCER running STATE state WHERE branch.tenant = 'eta';
      """
    Then the typed state change report is
      """
      delete state of inferencer running
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 0, changed 0, rows 0, in flight 0
      """
    And within "30s" client "operator" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"gamma"},"fields":{"total":[301.0,3010.0]}}
      """
    # Eta's next message starts from INITIALIZE [1, 10] (+ [5, 50] => [6, 60], score 66), while gamma continues (+ [3, 30] => [304, 3040], score 3344).
    When http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[5.0,50.0]}
      """
    And http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[3.0,30.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "score":[66.0]
      key={"tenant":"gamma"} | "score":[3344.0]
      """
    # Updating eta with a list function and bare F32 literals sets exact float bits; gamma stays untouched.
    When client "operator" executes these Plexus commands
      """
      UPDATE INFERENCER running STATE state
        SET total = list_add(state.total, [0.25, 0.5])
        WHERE branch.tenant = 'eta';
      """
    Then the typed state change report is
      """
      update state of inferencer running
      partition 0: applied, examined 1, changed 1, rows 1, in flight 0
      partition 1: applied, examined 0, changed 0, rows 0, in flight 0
      """
    And within "30s" client "operator" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"eta"},"fields":{"total":[6.25,60.5]}}
      {"branch":{"tenant":"gamma"},"fields":{"total":[304.0,3040.0]}}
      """
    # Graceful restart preserves the updated state of eta and the untouched state of gamma.
    When these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION scores_before;
      """
    And the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores_after TO scored;
      """
    And http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[1.0,2.0]}
      """
    And http payload is posted to node "node-1" with host "infer-state-change-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[1.0,2.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "score":[69.75]
      key={"tenant":"gamma"} | "score":[3347.0]
      """

    Examples:
      | cluster_size | replica_count | pair_type     | score_type    | tensor_type       |
      | 1            | 0             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | 1             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |

  Scenario Outline: Wrong type, wrong shape, read-only header and stateless inferencers are refused before anything changes, across <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <pair_type> );
      CREATE SCHEMA scored ( score <score_type> );
      CREATE SCHEMA running_state ( total <pair_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE RELAY stateless_scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-state-refuse-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' <tensor_type>[2] = input.vector,
          'state_in' <tensor_type>[2] = state.total
        }
        STATE SCHEMA running_state
          INITIALIZE { total = ZEROS }
          SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      CREATE INFERENCER stateless FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO stateless_scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And http payload is posted to node "node-1" with host "infer-state-refuse-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[1.0,10.0]}
      """
    Given client "operator" is connected to node "node-1"
    Then within "30s" client "operator" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"eta"},"fields":{"total":[1.0,10.0]}}
      """
    # Stateless inferencer keeps no carried state.
    When client "operator" submits this Plexus command request
      """
      DELETE INFERENCER stateless STATE state;
      """
    Then the last command error contains
      """
      stateless
      """
    When client "operator" submits this Plexus command request
      """
      UPDATE INFERENCER stateless STATE state SET total = [1.0, 2.0];
      """
    Then the last command error contains
      """
      stateless
      """
    # Header stays read-only.
    When client "operator" submits this Plexus command request
      """
      DELETE INFERENCER running STATE header;
      """
    Then the last command error contains
      """
      table 'header' of inferencer 'running' does not accept DELETE
      """
    When client "operator" submits this Plexus command request
      """
      UPDATE INFERENCER running STATE header SET incarnation = 1;
      """
    Then the last command error contains
      """
      table 'header' of inferencer 'running' does not accept UPDATE
      """
    # Wrong shape is refused before anything changes.
    When client "operator" submits this Plexus command request
      """
      UPDATE INFERENCER running STATE state SET total = [1.0];
      """
    Then the last command error contains
      """
      the SET list of the statement is not valid
      """
    # Wrong type is refused before anything changes.
    When client "operator" submits this Plexus command request
      """
      UPDATE INFERENCER running STATE state SET total = ['bad', 'type'];
      """
    Then the last command error contains
      """
      the SET list of the statement is not valid
      """
    # State stayed untouched.
    Then within "30s" client "operator" sees inferencer "running" section "state" rows matching
      """
      {"branch":{"tenant":"eta"},"fields":{"total":[1.0,10.0]}}
      """

    Examples:
      | cluster_size | pair_type     | score_type    | tensor_type       |
      | 1            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |

  Scenario: Updated and deleted inferencer state survives a planned move and replica failover on 3 nodes
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1> );
      CREATE SCHEMA running_state ( total ARRAY<F32, 2> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge infer-state-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' DENSE TENSOR<F32>[2] = input.vector,
          'state_in' DENSE TENSOR<F32>[2] = state.total
        }
        STATE SCHEMA running_state
          INITIALIZE { total = [1.0, 10.0] }
          SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Then within "60s" node "node-1" eventually reports scheduled "inferencer" "running" owner "node-1"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores_before TO scored;
      """
    And http payload is posted to node "node-1" with host "infer-state-move-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "infer-state-move-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[22.0]
      key={"tenant":"beta"} | "score":[1111.0]
      """
    Given client "operator" is connected to node "node-1"
    When client "operator" executes these Plexus commands
      """
      DELETE INFERENCER running STATE state WHERE branch.tenant = 'acme';
      UPDATE INFERENCER running STATE state SET total = [50.0, 500.0] WHERE branch.tenant = 'beta';
      """
    And these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION scores_before;
      RELOCATE INFERENCER running ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "inferencer" "running" owner "node-2"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores_after TO scored;
      """
    # Acme starts from INITIALIZE [1, 10] (+ [2, 20] => score 33); beta continues from [50, 500] (+ [5, 50] => score 605).
    And http payload is posted to node "node-1" with host "infer-state-move-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[2.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "infer-state-move-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[5.0,50.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[33.0]
      key={"tenant":"beta"} | "score":[605.0]
      """
    # Now update both branches on node-2, wait for the replica to confirm both checkpoints, stop the owner,
    # and verify the promoted replica continues from the updated values.
    When client "operator" executes these Plexus commands
      """
      UPDATE INFERENCER running STATE state SET total = [20.0, 200.0] WHERE branch.tenant = 'acme';
      UPDATE INFERENCER running STATE state SET total = [70.0, 700.0] WHERE branch.tenant = 'beta';
      """
    And these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION scores_after;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "inferencer" "running" is saved as placeholder "infer_owner"
    And the first replica for scheduled "inferencer" "running" in the last cluster status is saved as placeholder "infer_replica"
    Given inferencer "running" has complete checkpoints for both branches on replica "{{infer_replica}}" of owner "{{infer_owner}}"
    When node "{{infer_owner}}" is stopped
    Then node "{{infer_replica}}" eventually observes a stable leader
    And within "60s" node "{{infer_replica}}" eventually reports scheduled "inferencer" "running" owner equals placeholder "infer_replica"
    And within "90s" node "{{infer_replica}}" eventually reports status containing "raft member '{{infer_owner}}' is not currently visible in gossip"
    When these Plexus commands are executed on node "{{infer_replica}}"
      """
      CREATE SUBSCRIPTION scores_recovered TO scored;
      """
    And http payload is posted to node "{{infer_replica}}" with host "infer-state-move-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"acme","vector":[1.0,10.0]}
      """
    And http payload is posted to node "{{infer_replica}}" with host "infer-state-move-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[1.0,10.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "score":[231.0]
      key={"tenant":"beta"} | "score":[781.0]
      """

  Scenario: Multi-field partial UPDATE, sensitivity rules, exact float bits, and unparametrized DELETE
    Given a 1 node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( id STRING, vector ARRAY<F32, 2> );
      CREATE SCHEMA scored ( score ARRAY<F32, 1>, seen F32 );
      CREATE SCHEMA paired_state ( total ARRAY<F32, 2> SENSITIVE, count F32 );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( id string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE RELAY features SCHEMA features UNPARAMETRIZED;
      CREATE RELAY scored SCHEMA scored UNPARAMETRIZED;
      CREATE VHOST edge infer-paired-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/paired_running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {
          'features' DENSE TENSOR<F32>[2] = input.vector,
          'carry_total' DENSE TENSOR<F32>[2] = state.total,
          'carry-count' DENSE TENSOR<F32>[] = state.count
        }
        STATE SCHEMA paired_state
          INITIALIZE { total = [1.0, 10.0], count = 0.0 }
          SAVE {
            total = 'next_total' DENSE TENSOR<F32>[2],
            count = 'next-count' DENSE TENSOR<F32>[]
          }
        OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1], 'seen' DENSE TENSOR<F32>[] }
        UNPARAMETRIZED
        TO scored SET score = leak_sensitive(score), seen = leak_sensitive(seen) FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      """
    And http payload is posted to node "node-1" with host "infer-paired-change-{{test_id}}.example.com" path "/features"
      """
      {"id":"m1","vector":[1.0,10.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[22.0] | "seen":1.0
      """
    Given client "operator" is connected to node "node-1"
    # SHOW redacts the SENSITIVE field total while keeping count visible.
    Then within "30s" client "operator" sees inferencer "running" section "state" rows matching
      """
      {"branch":null,"fields":{"total":"<masked>","count":1.0}}
      """
    # Writing sensitive state.total into non-sensitive count without leak_sensitive is refused.
    When client "operator" submits this Plexus command request
      """
      UPDATE INFERENCER running STATE state SET count = coalesce(first(state.total), 0.0);
      """
    Then the last command error contains
      """
      would store sensitive data in a non-sensitive
      """
    # Partial UPDATE of count preserves total ([2.0, 20.0]) untouched, and leak_sensitive works.
    When client "operator" executes these Plexus commands
      """
      UPDATE INFERENCER running STATE state SET count = state.count + coalesce(first(leak_sensitive(state.total)), 0.0) + 0.5;
      """
    Then within "30s" client "operator" sees inferencer "running" section "state" rows matching
      """
      {"branch":null,"fields":{"total":"<masked>","count":3.5}}
      """
    # Next message adds [1.0, 10.0] to untouched total [2.0, 20.0] => score 33.0, and increments count 3.5 => 4.5.
    When http payload is posted to node "node-1" with host "infer-paired-change-{{test_id}}.example.com" path "/features"
      """
      {"id":"m2","vector":[1.0,10.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[33.0] | "seen":4.5
      """
    # WHERE may test the sensitive field total; DELETE resets both fields back to INITIALIZE ([1, 10], 0).
    When client "operator" executes these Plexus commands
      """
      DELETE INFERENCER running STATE state WHERE max(state.total) > 25.0;
      """
    And http payload is posted to node "node-1" with host "infer-paired-change-{{test_id}}.example.com" path "/features"
      """
      {"id":"m3","vector":[1.0,10.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "score":[22.0] | "seen":1.0
      """
